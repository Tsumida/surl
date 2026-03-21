package count

import (
	"context"
	"os"
	"sync"
	"testing"
	"time"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
	"github.com/tsumida/lunaship/log"
	"github.com/tsumida/lunaship/utils"
	"go.opentelemetry.io/otel"
	sdktrace "go.opentelemetry.io/otel/sdk/trace"
	oteltrace "go.opentelemetry.io/otel/trace"
	"go.uber.org/zap/zapcore"
)

type recordedBatchCall struct {
	ctx    context.Context
	events []Event
}

type captureBatchPublisher struct {
	mu     sync.Mutex
	calls  []recordedBatchCall
	called chan struct{}
}

func newCaptureBatchPublisher() *captureBatchPublisher {
	return &captureBatchPublisher{called: make(chan struct{}, 4)}
}

func (p *captureBatchPublisher) PublishBatch(ctx context.Context, events []Event) error {
	p.mu.Lock()
	defer p.mu.Unlock()
	p.calls = append(p.calls, recordedBatchCall{
		ctx:    ctx,
		events: append([]Event(nil), events...),
	})
	select {
	case p.called <- struct{}{}:
	default:
	}
	return nil
}

func (p *captureBatchPublisher) Close() error { return nil }

func (p *captureBatchPublisher) snapshotCalls() []recordedBatchCall {
	p.mu.Lock()
	defer p.mu.Unlock()
	out := make([]recordedBatchCall, 0, len(p.calls))
	for _, call := range p.calls {
		out = append(out, recordedBatchCall{
			ctx:    call.ctx,
			events: append([]Event(nil), call.events...),
		})
	}
	return out
}

func TestEventBatcherPublishBatchBatchesSingleEventCalls(t *testing.T) {
	// Description: multiple single-event publish calls should be coalesced into one flushed batch.
	// Procedure: enqueue two single-event batches into a batcher with size threshold 2.
	// Expectation: the underlying publisher is called once with both events.
	_ = log.InitLog(
		utils.StrOrDefault(os.Getenv("LOG_FILE"), "../../../../tmp/log.log"),
		utils.StrOrDefault(os.Getenv("ERR_FILE"), "../../../../tmp/err.log"),
		zapcore.InfoLevel,
	)

	publisher := newCaptureBatchPublisher()
	batcher := &EventBatcher{
		publisher:     publisher,
		enqueueCh:     make(chan queuedEvent, 4),
		batchLoopDone: make(chan struct{}),
		batchSize:     2,
		flushInterval: time.Hour,
	}
	batcher.startBatchLoop()
	t.Cleanup(func() { _ = batcher.Close() })

	require.NoError(t, batcher.PublishBatch(context.Background(), []Event{{ReqID: "req-1", ShortCode: "AAA", TSMS: 1}}))
	require.NoError(t, batcher.PublishBatch(context.Background(), []Event{{ReqID: "req-2", ShortCode: "BBB", TSMS: 2}}))

	select {
	case <-publisher.called:
	case <-time.After(time.Second):
		t.Fatal("expected a flushed batch")
	}

	calls := publisher.snapshotCalls()
	require.Len(t, calls, 1)
	assert.Equal(t, []Event{
		{ReqID: "req-1", ShortCode: "AAA", TSMS: 1},
		{ReqID: "req-2", ShortCode: "BBB", TSMS: 2},
	}, calls[0].events)
}

func TestEventBatcherFlushUsesFreshAsyncTraceContext(t *testing.T) {
	// Description: flushed Kafka batches should run under a detached async trace context.
	// Procedure: create a request span, enqueue one event, then inspect the context seen by the underlying publisher.
	// Expectation: publish context has a valid trace/span and does not reuse the caller trace_id.
	provider := sdktrace.NewTracerProvider()
	previous := otel.GetTracerProvider()
	otel.SetTracerProvider(provider)
	t.Cleanup(func() {
		_ = provider.Shutdown(context.Background())
		otel.SetTracerProvider(previous)
	})

	requestCtx, requestSpan := otel.Tracer("test/request").Start(context.Background(), "map-request")
	defer requestSpan.End()
	requestTraceID := oteltrace.SpanContextFromContext(requestCtx).TraceID().String()

	publisher := newCaptureBatchPublisher()
	batcher := &EventBatcher{
		publisher:     publisher,
		enqueueCh:     make(chan queuedEvent, 4),
		batchLoopDone: make(chan struct{}),
		batchSize:     1,
		flushInterval: time.Hour,
	}
	batcher.startBatchLoop()
	t.Cleanup(func() { _ = batcher.Close() })

	require.NoError(t, batcher.PublishBatch(requestCtx, []Event{{ReqID: "req-1", ShortCode: "AAA", TSMS: 1}}))

	select {
	case <-publisher.called:
	case <-time.After(time.Second):
		t.Fatal("expected a flushed batch")
	}

	calls := publisher.snapshotCalls()
	require.Len(t, calls, 1)
	publishCtx := calls[0].ctx
	publishSC := oteltrace.SpanContextFromContext(publishCtx)
	require.True(t, publishSC.IsValid())
	assert.NotEqual(t, requestTraceID, publishSC.TraceID().String())

	traceID, spanID, ok := log.TraceFromContext(publishCtx)
	require.True(t, ok)
	assert.Equal(t, publishSC.TraceID().String(), traceID)
	assert.Equal(t, publishSC.SpanID().String(), spanID)
}
