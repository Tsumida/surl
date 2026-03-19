package count

import (
	"context"
	"encoding/json"
	"errors"
	"strings"
	"sync"
	"time"

	"github.com/IBM/sarama"
	"github.com/tsumida/lunaship/log"
	"go.uber.org/zap"
)

type Producer interface {
	Enqueue(ctx context.Context, ev Event) error
	Close() error
}

type NoopProducer struct{}

func (NoopProducer) Enqueue(context.Context, Event) error { return nil }
func (NoopProducer) Close() error                         { return nil }

const (
	defaultBatchSize          = 500
	defaultBatchFlushInterval = time.Second
	defaultBatchQueueSize     = defaultBatchSize * 10
)

type KafkaProducer struct {
	topic         string
	p             sarama.AsyncProducer
	enqueueCh     chan Event
	batchLoopDone chan struct{}
	closeOnce     sync.Once
	mu            sync.RWMutex
	closed        bool
	batchSize     int
	flushInterval time.Duration
}

func NewKafkaProducer(brokers string, cfg *sarama.Config, topic string) (*KafkaProducer, error) {
	brokers = strings.TrimSpace(brokers)
	if brokers == "" {
		return nil, errors.New("empty kafka brokers")
	}
	if strings.TrimSpace(topic) == "" {
		return nil, errors.New("empty kafka topic")
	}
	if cfg == nil {
		return nil, errors.New("nil sarama config")
	}
	// We don't block /map on acknowledgements, but we must drain these channels.
	cfg.Producer.Return.Successes = true
	cfg.Producer.Return.Errors = true

	p, err := sarama.NewAsyncProducer(strings.Split(brokers, ","), cfg)
	if err != nil {
		return nil, err
	}
	kp := &KafkaProducer{
		topic:         topic,
		p:             p,
		enqueueCh:     make(chan Event, defaultBatchQueueSize),
		batchLoopDone: make(chan struct{}),
		batchSize:     defaultBatchSize,
		flushInterval: defaultBatchFlushInterval,
	}
	kp.startDrainLoops()
	kp.startBatchLoop()
	return kp, nil
}

func (p *KafkaProducer) startDrainLoops() {
	logger := log.GlobalLog()
	if logger == nil {
		logger = zap.NewNop()
	}
	l := logger.With(zap.String("topic", p.topic))
	go func() {
		for msg := range p.p.Successes() {
			_ = msg
		}
	}()
	go func() {
		for err := range p.p.Errors() {
			if err == nil {
				continue
			}
			l.Warn("kafka async produce error", zap.Error(err.Err))
		}
	}()
}

func (p *KafkaProducer) startBatchLoop() {
	logger := log.GlobalLog()
	if logger == nil {
		logger = zap.NewNop()
	}
	l := logger.With(zap.String("topic", p.topic))
	go func() {
		defer close(p.batchLoopDone)

		ticker := time.NewTicker(p.flushInterval)
		defer ticker.Stop()

		batch := make([]Event, 0, p.batchSize)
		flush := func() {
			if len(batch) == 0 {
				return
			}
			if err := p.flushBatch(batch); err != nil {
				l.Warn("failed to flush kafka producer batch", zap.Error(err), zap.Int("events", len(batch)))
			}
			batch = batch[:0]
		}

		for {
			select {
			case ev, ok := <-p.enqueueCh:
				if !ok {
					l.Warn("kafka producer batch loop stopping")
					flush()
					return
				}
				batch = append(batch, ev)
				if len(batch) >= p.batchSize {
					flush()
				}
			case <-ticker.C:
				flush()
			}
		}
	}()
}

func (p *KafkaProducer) flushBatch(events []Event) error {
	payload, err := json.Marshal(&Batch{Events: events})
	if err != nil {
		return err
	}

	msg := &sarama.ProducerMessage{
		Topic: p.topic,
		Key:   p.batchKey(events),
		Value: sarama.ByteEncoder(payload),
	}
	p.p.Input() <- msg
	return nil
}

func (p *KafkaProducer) batchKey(events []Event) sarama.Encoder {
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
	return sarama.StringEncoder(shortCode)
}

func (p *KafkaProducer) Enqueue(ctx context.Context, ev Event) error {
	if p == nil || p.p == nil {
		return errors.New("nil producer")
	}
	if err := ctx.Err(); err != nil {
		return err
	}
	p.mu.RLock()
	if p.closed {
		p.mu.RUnlock()
		return errors.New("producer closed")
	}

	select {
	case p.enqueueCh <- ev:
		p.mu.RUnlock()
		return nil
	default:
		p.mu.RUnlock()
		// Keep /map reliable: drop when the local batch queue is congested (bounded loss).
		return errors.New("kafka producer queue full")
	case <-ctx.Done():
		p.mu.RUnlock()
		return ctx.Err()
	}
}

func (p *KafkaProducer) Close() error {
	if p == nil || p.p == nil {
		return nil
	}

	var err error
	p.closeOnce.Do(func() {
		p.mu.Lock()
		p.closed = true
		close(p.enqueueCh)
		p.mu.Unlock()
		<-p.batchLoopDone
		err = p.p.Close()
	})
	return err
}
