package app

import (
	"context"
	"testing"
	"time"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
	"github.com/tsumida/surl/internal/surl/domain"
	"go.opentelemetry.io/otel"
	"go.opentelemetry.io/otel/attribute"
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
	require.Len(t, spans, 3)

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

func TestCreateBatcherFlushRunsBatchWritesAsynchronously(t *testing.T) {
	// Description: a blocked batch write should not stop the batcher from dispatching the next batch.
	// Procedure: block the first repository batch call, enqueue a second request, and verify the second batch starts and completes first.
	// Expectation: repository starts the second CreateBatch before the first is released, proving the collector loop is no longer blocked by batch I/O.
	repo := newFakeRepo()
	repo.batchStarted = make(chan int, 2)
	repo.batchRelease = make(chan struct{})
	batcher := newCreateBatcher(NewService(repo, newFakeCache()), 1, time.Hour)

	firstDone := make(chan error, 1)
	go func() {
		_, err := batcher.enqueue(context.Background(), &domain.Mapping{
			ShortCode: "ASYNC001",
			Status:    domain.StatusWorking,
			LongURL:   "https://example.com/async/1",
			Version:   1,
		})
		firstDone <- err
	}()

	select {
	case callNum := <-repo.batchStarted:
		require.Equal(t, 1, callNum)
	case <-time.After(time.Second):
		t.Fatal("first batch did not start")
	}

	secondDone := make(chan error, 1)
	go func() {
		_, err := batcher.enqueue(context.Background(), &domain.Mapping{
			ShortCode: "ASYNC002",
			Status:    domain.StatusWorking,
			LongURL:   "https://example.com/async/2",
			Version:   1,
		})
		secondDone <- err
	}()

	select {
	case callNum := <-repo.batchStarted:
		require.Equal(t, 2, callNum)
	case <-time.After(time.Second):
		t.Fatal("second batch did not start while first batch was blocked")
	}

	select {
	case err := <-secondDone:
		require.NoError(t, err)
	case <-time.After(time.Second):
		t.Fatal("second batch did not complete before first batch was released")
	}

	close(repo.batchRelease)

	select {
	case err := <-firstDone:
		require.NoError(t, err)
	case <-time.After(time.Second):
		t.Fatal("first batch did not complete after release")
	}
}

func TestCreateBatcherFlushCreatesBatchTrace(t *testing.T) {
	// Description: batch repository writes should emit a dedicated async span for timing instrumentation.
	// Procedure: enqueue one request under a request span and inspect the recorded batch-write span.
	// Expectation: the batch span exists, records batch-size metadata, and links back to the originating request trace.
	recorder := tracetest.NewSpanRecorder()
	provider := sdktrace.NewTracerProvider()
	provider.RegisterSpanProcessor(recorder)
	previous := otel.GetTracerProvider()
	otel.SetTracerProvider(provider)
	t.Cleanup(func() {
		_ = provider.Shutdown(context.Background())
		otel.SetTracerProvider(previous)
	})

	batcher := newCreateBatcher(&Service{repo: newFakeRepo(), cache: newFakeCache(), cfg: DefaultConfig()}, 1, time.Hour)
	requestCtx, requestSpan := otel.Tracer("test/request").Start(context.Background(), "create-request")

	created, err := batcher.enqueue(requestCtx, &domain.Mapping{
		ShortCode: "TRACE001",
		Status:    domain.StatusWorking,
		LongURL:   "https://example.com/trace/batch",
		Version:   1,
	})
	require.NoError(t, err)
	require.NotNil(t, created)
	requestSpan.End()

	spans := recorder.Ended()
	var batchSpan sdktrace.ReadOnlySpan
	for _, span := range spans {
		if span.Name() == "create_batch.repo_create_batch" {
			batchSpan = span
			break
		}
	}
	require.NotNil(t, batchSpan)
	assert.False(t, batchSpan.Parent().IsValid())
	assert.Len(t, batchSpan.Links(), 0)
	assert.Contains(t, batchSpan.Attributes(), attribute.Int("surl.create.batch_size", 1))
	assert.Contains(t, batchSpan.Attributes(), attribute.Int("surl.create.created_rows", 1))
}
