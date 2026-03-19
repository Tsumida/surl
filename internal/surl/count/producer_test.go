package count

import (
	"context"
	"encoding/json"
	"testing"
	"time"

	"github.com/IBM/sarama"
	"github.com/IBM/sarama/mocks"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
)

func TestKafkaProducerFlushesOnBatchSize(t *testing.T) {
	cfg := mocks.NewTestConfig()
	cfg.Producer.Return.Successes = true
	cfg.Producer.Return.Errors = true

	flushed := make(chan struct{}, 1)
	mp := mocks.NewAsyncProducer(t, cfg)
	mp.ExpectInputWithMessageCheckerFunctionAndSucceed(func(msg *sarama.ProducerMessage) error {
		assert.Equal(t, "count-topic", msg.Topic, "batch flush should target configured topic")
		assert.Equal(t, "short-code", encodeProducerKey(t, msg), "single-short-code batch should keep keyed partitioning")

		batch := decodeBatchValue(t, msg)
		assert.Len(t, batch.Events, 3, "batch size flush should emit all buffered events in one kafka message")
		assert.Equal(t, "req-1", batch.Events[0].ReqID, "first event should remain in batch order")
		assert.Equal(t, "req-3", batch.Events[2].ReqID, "last event should remain in batch order")

		select {
		case flushed <- struct{}{}:
		default:
		}
		return nil
	})
	kp := newTestKafkaProducer(mp, 3, time.Hour)
	kp.startDrainLoops()
	kp.startBatchLoop()
	defer func() {
		require.NoError(t, kp.Close())
	}()

	require.NoError(t, kp.Enqueue(context.Background(), Event{ReqID: "req-1", ShortCode: "short-code", TSMS: 1}))
	require.NoError(t, kp.Enqueue(context.Background(), Event{ReqID: "req-2", ShortCode: "short-code", TSMS: 2}))
	require.NoError(t, kp.Enqueue(context.Background(), Event{ReqID: "req-3", ShortCode: "short-code", TSMS: 3}))

	require.Eventually(t, func() bool {
		select {
		case <-flushed:
			return true
		default:
			return false
		}
	}, time.Second, 10*time.Millisecond, "batch size threshold should trigger an immediate flush")
}

func TestKafkaProducerFlushesOnInterval(t *testing.T) {
	cfg := mocks.NewTestConfig()
	cfg.Producer.Return.Successes = true
	cfg.Producer.Return.Errors = true

	flushed := make(chan struct{}, 1)
	mp := mocks.NewAsyncProducer(t, cfg)
	mp.ExpectInputWithMessageCheckerFunctionAndSucceed(func(msg *sarama.ProducerMessage) error {
		assert.Equal(t, "count-topic", msg.Topic, "timer flush should target configured topic")
		assert.Equal(t, "short-code", encodeProducerKey(t, msg), "single event timer flush should keep keyed partitioning")

		batch := decodeBatchValue(t, msg)
		assert.Len(t, batch.Events, 1, "timer flush should emit partial batches after the flush interval")
		assert.Equal(t, "req-1", batch.Events[0].ReqID, "timer flush should carry the enqueued event")

		select {
		case flushed <- struct{}{}:
		default:
		}
		return nil
	})
	kp := newTestKafkaProducer(mp, 10, 20*time.Millisecond)
	kp.startDrainLoops()
	kp.startBatchLoop()
	defer func() {
		require.NoError(t, kp.Close())
	}()

	require.NoError(t, kp.Enqueue(context.Background(), Event{ReqID: "req-1", ShortCode: "short-code", TSMS: 1}))

	require.Eventually(t, func() bool {
		select {
		case <-flushed:
			return true
		default:
			return false
		}
	}, time.Second, 10*time.Millisecond, "flush interval should release partial batches without waiting for batch size")
}

func newTestKafkaProducer(asyncProducer sarama.AsyncProducer, batchSize int, flushInterval time.Duration) *KafkaProducer {
	return &KafkaProducer{
		topic:         "count-topic",
		p:             asyncProducer,
		enqueueCh:     make(chan Event, 32),
		batchLoopDone: make(chan struct{}),
		batchSize:     batchSize,
		flushInterval: flushInterval,
	}
}

func decodeBatchValue(t *testing.T, msg *sarama.ProducerMessage) *Batch {
	t.Helper()

	raw, err := msg.Value.Encode()
	require.NoError(t, err)

	batch := &Batch{}
	require.NoError(t, json.Unmarshal(raw, batch))
	return batch
}

func encodeProducerKey(t *testing.T, msg *sarama.ProducerMessage) string {
	t.Helper()

	if msg.Key == nil {
		return ""
	}

	raw, err := msg.Key.Encode()
	require.NoError(t, err)
	return string(raw)
}
