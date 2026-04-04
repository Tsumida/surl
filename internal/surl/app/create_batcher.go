package app

import (
	"context"
	"fmt"
	"time"

	"github.com/tsumida/surl/internal/surl/bizerr"
	"github.com/tsumida/surl/internal/surl/domain"
	"github.com/tsumida/surl/internal/surl/store"
	"go.opentelemetry.io/otel"
	"go.opentelemetry.io/otel/attribute"
	"go.opentelemetry.io/otel/codes"
	oteltrace "go.opentelemetry.io/otel/trace"
)

const createBatchTracerName = "github.com/tsumida/surl/internal/surl/app"

type createRequest struct {
	ctx       context.Context
	candidate *domain.Mapping
	resultCh  chan createResult
}

type createResult struct {
	mapping *domain.Mapping
	err     error
}

type createBatcher struct {
	svc           *Service
	enqueueCh     chan createRequest
	flushSize     int
	flushInterval time.Duration
}

func newCreateBatcher(svc *Service, flushSize int, flushInterval time.Duration) *createBatcher {
	b := &createBatcher{
		svc:           svc,
		enqueueCh:     make(chan createRequest, flushSize*4),
		flushSize:     flushSize,
		flushInterval: flushInterval,
	}
	b.start()
	return b
}

func (b *createBatcher) enqueue(ctx context.Context, candidate *domain.Mapping) (*domain.Mapping, error) {
	if b == nil {
		return nil, fmt.Errorf("nil create batcher")
	}
	spanCtx, span := otel.Tracer(createBatchTracerName).Start(
		ctx,
		"create_batch.enqueue",
		oteltrace.WithAttributes(attribute.String("surl.create.short_code", candidate.ShortCode)),
	)
	defer span.End()

	req := createRequest{
		ctx:       ctx,
		candidate: candidate,
		resultCh:  make(chan createResult, 1),
	}

	select {
	case b.enqueueCh <- req:
	case <-spanCtx.Done():
		err := spanCtx.Err()
		span.RecordError(err)
		span.SetStatus(codes.Error, err.Error())
		return nil, err
	}

	select {
	case result := <-req.resultCh:
		if result.err != nil {
			span.RecordError(result.err)
			span.SetStatus(codes.Error, result.err.Error())
		}
		return result.mapping, result.err
	case <-spanCtx.Done():
		err := spanCtx.Err()
		span.RecordError(err)
		span.SetStatus(codes.Error, err.Error())
		return nil, err
	}
}

func (b *createBatcher) start() {
	go func() {
		var (
			batch   []createRequest
			timer   *time.Timer
			timerCh <-chan time.Time
		)

		stopTimer := func() {
			if timer == nil {
				return
			}
			if !timer.Stop() {
				select {
				case <-timer.C:
				default:
				}
			}
			timer = nil
			timerCh = nil
		}

		flush := func() {
			if len(batch) == 0 {
				return
			}
			pending := append([]createRequest(nil), batch...)
			batch = batch[:0]
			stopTimer()
			go b.flush(pending)
		}

		for {
			select {
			case req := <-b.enqueueCh:
				batch = append(batch, req)
				if len(batch) == 1 {
					timer = time.NewTimer(b.flushInterval)
					timerCh = timer.C
				}
				if len(batch) >= b.flushSize {
					flush()
				}
			case <-timerCh:
				flush()
			}
		}
	}()
}

// Try batch write first.
// If there is duplicate mapping, try to create one by one.
func (b *createBatcher) flush(batch []createRequest) {
	alive := make([]createRequest, 0, len(batch))
	seen := make(map[string]struct{}, len(batch))
	for _, req := range batch {
		if err := req.ctx.Err(); err != nil {
			req.resultCh <- createResult{err: err}
			continue
		}
		if _, ok := seen[req.candidate.ShortCode]; ok {
			req.resultCh <- createResult{err: bizerr.NewConflict("short_code already exists")}
			continue
		}
		seen[req.candidate.ShortCode] = struct{}{}
		alive = append(alive, req)
	}
	if len(alive) == 0 {
		return
	}

	candidates := make([]*domain.Mapping, 0, len(alive))
	for _, req := range alive {
		candidates = append(candidates, req.candidate)
	}

	batchCtx, batchSpan := b.startCreateBatchSpan(len(alive))
	created, err := b.svc.repo.CreateBatch(batchCtx, candidates)
	batchSpan.SetAttributes(attribute.Int("surl.create.created_rows", len(created)))
	if err == nil {
		if len(created) != len(alive) {
			err = fmt.Errorf("create batch returned %d rows for %d requests", len(created), len(alive))
		} else {
			batchSpan.SetStatus(codes.Ok, "")
			batchSpan.End()
			for i, mapping := range created {
				b.svc.cacheCreatedMapping(context.WithoutCancel(alive[i].ctx), mapping)
				alive[i].resultCh <- createResult{mapping: mapping}
			}
			return
		}
	}
	if err != nil {
		batchSpan.RecordError(err)
		batchSpan.SetStatus(codes.Error, err.Error())
	}
	if err == store.ErrConflict {
		batchSpan.SetAttributes(attribute.Bool("surl.create.fallback_single", true))
	}
	batchSpan.End()

	if err == store.ErrConflict {
		for _, req := range alive {
			mapping, createErr := b.svc.createOne(req.ctx, req.candidate)
			req.resultCh <- createResult{mapping: mapping, err: createErr}
		}
		return
	}

	for _, req := range alive {
		req.resultCh <- createResult{err: err}
	}
}

func (b *createBatcher) startCreateBatchSpan(batchSize int) (context.Context, oteltrace.Span) {
	return otel.Tracer(createBatchTracerName).Start(
		context.Background(),
		"create_batch.repo_create_batch",
		oteltrace.WithAttributes(attribute.Int("surl.create.batch_size", batchSize)),
	)
}
