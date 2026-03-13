package count

import (
	"context"
	"encoding/json"
	"errors"
	"strings"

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

type KafkaProducer struct {
	topic string
	p     sarama.AsyncProducer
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
	kp := &KafkaProducer{topic: topic, p: p}
	kp.startDrainLoops()
	return kp, nil
}

func (p *KafkaProducer) startDrainLoops() {
	l := log.GlobalLog().With(zap.String("topic", p.topic))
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

func (p *KafkaProducer) Enqueue(ctx context.Context, ev Event) error {
	if p == nil || p.p == nil {
		return errors.New("nil producer")
	}
	payload, err := json.Marshal(&Batch{Events: []Event{ev}})
	if err != nil {
		return err
	}

	msg := &sarama.ProducerMessage{
		Topic: p.topic,
		Key:   sarama.StringEncoder(ev.ShortCode),
		Value: sarama.ByteEncoder(payload),
	}
	select {
	case p.p.Input() <- msg:
		return nil
	default:
		// Keep /map reliable: drop when producer queue is congested (bounded loss).
		return errors.New("kafka producer queue full")
	case <-ctx.Done():
		return ctx.Err()
	}
}

func (p *KafkaProducer) Close() error {
	if p == nil || p.p == nil {
		return nil
	}
	return p.p.Close()
}
