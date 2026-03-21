package count

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"strconv"
	"strings"
	"sync"
	"time"

	"github.com/IBM/sarama"
	lunakafka "github.com/tsumida/lunaship/kafka"
	"github.com/tsumida/lunaship/log"
	"go.opentelemetry.io/otel"
	oteltrace "go.opentelemetry.io/otel/trace"
	"go.uber.org/zap"
)

type NoopProducer struct{}

func (NoopProducer) Publish(context.Context, lunakafka.Message) (int32, int64, error) {
	return -1, -1, nil
}

func (NoopProducer) Close() error { return nil }

const (
	defaultBatchSize          = 500
	defaultBatchFlushInterval = time.Second
	defaultBatchQueueSize     = defaultBatchSize * 10
)

const (
	// These keys are for the *in-process* click event messages published by /map into the batcher.
	// The batcher turns them into a JSON Batch payload before publishing to Kafka.
	clickHeaderReqID = "req_id"
	clickHeaderTSMS  = "ts_ms"
)

// NewClickEventMessage builds an in-process message for a single click event.
//
// The batcher will extract `req_id`, `short_code` and `ts_ms` and later publish a JSON Batch to Kafka.
func NewClickEventMessage(reqID string, shortCode string, tsMS uint64) lunakafka.Message {
	return lunakafka.Message{
		Key: []byte(strings.TrimSpace(shortCode)),
		Headers: map[string]string{
			clickHeaderReqID: strings.TrimSpace(reqID),
			clickHeaderTSMS:  strconv.FormatUint(tsMS, 10),
		},
	}
}

type queuedEvent struct {
	ev Event
}

type BatchPublisher interface {
	PublishBatch(ctx context.Context, events []Event) error
	Close() error
}

type KafkaBatchPublisher struct {
	p lunakafka.Producer
}

func (p *KafkaBatchPublisher) PublishBatch(ctx context.Context, events []Event) error {
	if p == nil || p.p == nil {
		return errors.New("nil kafka batch publisher")
	}
	if len(events) == 0 {
		return nil
	}

	payload, err := json.Marshal(&Batch{Events: events})
	if err != nil {
		return err
	}

	key := batchKey(events)
	_, _, err = p.p.Publish(ctx, lunakafka.Message{
		Key:     key,
		Payload: payload,
	})
	return err
}

func (p *KafkaBatchPublisher) Close() error {
	if p == nil || p.p == nil {
		return nil
	}
	return p.p.Close()
}

// EventBatcher batches click events and flushes them into an injected BatchPublisher.
// It is intentionally unaware of Kafka details (topic, headers, partitions, etc.).
type EventBatcher struct {
	publisher     BatchPublisher
	enqueueCh     chan queuedEvent
	batchLoopDone chan struct{}
	closeOnce     sync.Once
	mu            sync.RWMutex
	closed        bool
	batchSize     int
	flushInterval time.Duration
}

// ClickEventProducer adapts in-process click messages (one per request) into EventBatcher.Enqueue.
//
// It implements lunakafka.Producer so /map can switch from Enqueue() to Publish(), while
// keeping the actual Kafka payload schema as a JSON Batch.
type ClickEventProducer struct {
	batcher *EventBatcher
}

func (p *ClickEventProducer) Publish(ctx context.Context, msg lunakafka.Message) (int32, int64, error) {
	if p == nil || p.batcher == nil {
		return -1, -1, errors.New("nil click event producer")
	}
	ev, err := parseClickEventMessage(msg)
	if err != nil {
		return -1, -1, err
	}
	if err := p.batcher.PublishBatch(ctx, []Event{ev}); err != nil {
		return -1, -1, err
	}
	// The batcher is asynchronous; partition/offset are only known when the batch is flushed.
	return -1, -1, nil
}

func (p *ClickEventProducer) Close() error {
	if p == nil || p.batcher == nil {
		return nil
	}
	return p.batcher.Close()
}

func parseClickEventMessage(msg lunakafka.Message) (Event, error) {
	// Fallback: allow callers to send a JSON-encoded Event directly.
	if len(msg.Payload) > 0 {
		var ev Event
		if err := json.Unmarshal(msg.Payload, &ev); err != nil {
			return Event{}, fmt.Errorf("decode click event payload: %w", err)
		}
		return ev, nil
	}

	shortCode := strings.TrimSpace(string(msg.Key))
	if shortCode == "" {
		if v := strings.TrimSpace(msg.Headers["short_code"]); v != "" {
			shortCode = v
		}
	}
	reqID := strings.TrimSpace(msg.Headers[clickHeaderReqID])
	tsRaw := strings.TrimSpace(msg.Headers[clickHeaderTSMS])
	if shortCode == "" || reqID == "" || tsRaw == "" {
		return Event{}, errors.New("invalid click event message (missing short_code/req_id/ts_ms)")
	}
	tsMS, err := strconv.ParseUint(tsRaw, 10, 64)
	if err != nil {
		return Event{}, fmt.Errorf("invalid click event ts_ms: %w", err)
	}
	return Event{
		ReqID:     reqID,
		ShortCode: shortCode,
		TSMS:      tsMS,
	}, nil
}

func NewKafkaBatcher(brokers string, cfg *sarama.Config, topic string) (*EventBatcher, error) {
	brokers = strings.TrimSpace(brokers)
	if brokers == "" {
		return nil, errors.New("empty kafka brokers")
	}
	if strings.TrimSpace(topic) == "" {
		return nil, errors.New("empty kafka topic")
	}

	kp, err := lunakafka.NewKafkaProducer(brokers, cfg, topic)
	if err != nil {
		return nil, err
	}

	publisher := &KafkaBatchPublisher{p: kp}
	batcher := &EventBatcher{
		publisher:     publisher,
		enqueueCh:     make(chan queuedEvent, defaultBatchQueueSize),
		batchLoopDone: make(chan struct{}),
		batchSize:     defaultBatchSize,
		flushInterval: defaultBatchFlushInterval,
	}
	batcher.startBatchLoop()
	return batcher, nil
}

func NewKafkaProducer(brokers string, cfg *sarama.Config, topic string) (*ClickEventProducer, error) {
	batcher, err := NewKafkaBatcher(brokers, cfg, topic)
	if err != nil {
		return nil, err
	}
	return &ClickEventProducer{batcher: batcher}, nil
}

func (p *EventBatcher) startBatchLoop() {
	go func() {
		defer close(p.batchLoopDone)

		ticker := time.NewTicker(p.flushInterval)
		defer ticker.Stop()

		batch := make([]Event, 0, p.batchSize)
		flush := func() {
			if len(batch) == 0 {
				return
			}
			ctx, span := newAsyncBatchContext()
			defer span.End()
			logger := log.Logger(ctx).With(zap.String("component", "click_event_batcher"))
			if err := p.publisher.PublishBatch(ctx, batch); err != nil {
				logger.Warn("failed to flush kafka producer batch", zap.Error(err), zap.Int("events", len(batch)))
			}
			batch = batch[:0]
		}

		for {
			select {
			case qe, ok := <-p.enqueueCh:
				if !ok {
					log.GlobalLog().Warn("click event batch loop stopping", zap.String("component", "click_event_batcher"))
					flush()
					return
				}
				batch = append(batch, qe.ev)
				if len(batch) >= p.batchSize {
					flush()
				}
			case <-ticker.C:
				flush()
			}
		}
	}()
}

func newAsyncBatchContext() (context.Context, oteltrace.Span) {
	ctx, span := otel.Tracer("github.com/tsumida/surl/internal/surl/count").Start(
		context.Background(),
		"click_event_batch.flush",
	)
	sc := span.SpanContext()
	if sc.IsValid() {
		ctx = log.WithTrace(ctx, sc.TraceID().String(), sc.SpanID().String(), "", sc.TraceFlags().IsSampled())
	}
	return ctx, span
}

func batchKey(events []Event) []byte {
	if len(events) == 0 {
		return nil
	}

	shortCode := strings.TrimSpace(events[0].ShortCode)
	if shortCode == "" {
		return nil
	}
	for _, ev := range events[1:] {
		if strings.TrimSpace(ev.ShortCode) != shortCode {
			return nil
		}
	}
	return []byte(shortCode)
}

func (p *EventBatcher) PublishBatch(ctx context.Context, events []Event) error {
	if len(events) == 0 {
		return nil
	}
	for _, ev := range events {
		if err := p.Enqueue(ctx, ev); err != nil {
			return err
		}
	}
	return nil
}

func (p *EventBatcher) Enqueue(ctx context.Context, ev Event) error {
	_ = ctx
	if p == nil || p.publisher == nil {
		return errors.New("nil batcher")
	}
	p.mu.RLock()
	if p.closed {
		p.mu.RUnlock()
		return errors.New("producer closed")
	}

	select {
	case p.enqueueCh <- queuedEvent{ev: ev}:
		p.mu.RUnlock()
		return nil
	default:
		p.mu.RUnlock()
		// Keep /map reliable: drop when the local batch queue is congested (bounded loss).
		return errors.New("kafka producer queue full")
	}
}

func (p *EventBatcher) Close() error {
	if p == nil {
		return nil
	}

	var err error
	p.closeOnce.Do(func() {
		p.mu.Lock()
		p.closed = true
		close(p.enqueueCh)
		p.mu.Unlock()
		<-p.batchLoopDone
		if p.publisher != nil {
			err = p.publisher.Close()
		}
	})
	return err
}
