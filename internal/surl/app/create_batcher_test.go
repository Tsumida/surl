package app

import (
	"context"
	"testing"
	"time"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
	"github.com/tsumida/surl/internal/surl/domain"
	"go.opentelemetry.io/otel"
	sdktrace "go.opentelemetry.io/otel/sdk/trace"
	"go.opentelemetry.io/otel/sdk/trace/tracetest"
	oteltrace "go.opentelemetry.io/otel/trace"
)

func TestCreateBatcherEnqueueCreatesChildSpanPerRequest(t *testing.T) {
	// Description: enqueue should create a normal request-scoped span for each create request.
	// Procedure: start one request span, enqueue one mapping directly, then inspect the recorded enqueue span.
	// Expectation: the enqueue span stays on the request trace and uses the request span as its parent.
	recorder := tracetest.NewSpanRecorder()
	provider := sdktrace.NewTracerProvider()
	provider.RegisterSpanProcessor(recorder)
	previous := otel.GetTracerProvider()
	otel.SetTracerProvider(provider)
	t.Cleanup(func() {
		_ = provider.Shutdown(context.Background())
		otel.SetTracerProvider(previous)
	})

	batcher := newCreateBatcher(&Service{repo: newFakeRepo(), cache: newFakeCache()}, 1, time.Hour)
	requestCtx, requestSpan := otel.Tracer("test/request").Start(context.Background(), "create-request")
	requestSC := oteltrace.SpanContextFromContext(requestCtx)

	created, err := batcher.enqueue(requestCtx, &domain.Mapping{
		ShortCode: "ABC123",
		Status:    domain.StatusWorking,
		LongURL:   "https://example.com/trace",
		Version:   1,
	})
	require.NoError(t, err)
	require.NotNil(t, created)
	requestSpan.End()

	spans := recorder.Ended()
	require.Len(t, spans, 2)

	var enqueueSpan sdktrace.ReadOnlySpan
	for _, span := range spans {
		if span.Name() == "create_batch.enqueue" {
			enqueueSpan = span
			break
		}
	}
	require.NotNil(t, enqueueSpan)
	assert.Equal(t, requestSC.TraceID(), enqueueSpan.SpanContext().TraceID())
	assert.Equal(t, requestSC.SpanID(), enqueueSpan.Parent().SpanID())
	assert.Len(t, enqueueSpan.Links(), 0)
}
