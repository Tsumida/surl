package app

import (
	"context"
	"fmt"
	"regexp"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"github.com/tsumida/surl/internal/surl/bizerr"
	"github.com/tsumida/surl/internal/surl/cache"
	"github.com/tsumida/surl/internal/surl/count"
	"github.com/tsumida/surl/internal/surl/domain"
	"github.com/tsumida/surl/internal/surl/ready"
	"github.com/tsumida/surl/internal/surl/shortcode"
	"github.com/tsumida/surl/internal/surl/store"
)

type fixedClock struct {
	now atomic.Int64
}

func newFixedClock(ms int64) *fixedClock {
	c := &fixedClock{}
	c.now.Store(ms)
	return c
}

func (c *fixedClock) Now() time.Time {
	return time.UnixMilli(c.now.Load()).UTC()
}

func (c *fixedClock) Set(ms int64) {
	c.now.Store(ms)
}

type fakeRepo struct {
	mu           sync.Mutex
	nextID       uint64
	active       map[uint64]*domain.Mapping
	deleted      map[uint64]*domain.Mapping
	createErr    error
	createCalls  atomic.Int64
	batchErr     error
	batchCalls   atomic.Int64
	batchDelay   time.Duration
	batchStarted chan int
	batchRelease chan struct{}
	lookupCount  atomic.Int64
	lookupDelay  time.Duration
}

func newFakeRepo() *fakeRepo {
	return &fakeRepo{
		nextID:  1,
		active:  map[uint64]*domain.Mapping{},
		deleted: map[uint64]*domain.Mapping{},
	}
}

func (r *fakeRepo) Create(_ context.Context, mapping *domain.Mapping) (*domain.Mapping, error) {
	r.createCalls.Add(1)
	if r.createErr != nil {
		return nil, r.createErr
	}
	r.mu.Lock()
	defer r.mu.Unlock()
	for _, item := range r.active {
		if item.ShortCode == mapping.ShortCode {
			return nil, store.ErrConflict
		}
	}
	cp := mapping.Clone()
	cp.ID = r.nextID
	r.nextID++
	r.active[cp.ID] = cp.Clone()
	return cp, nil
}

func (r *fakeRepo) CreateBatch(_ context.Context, mappings []*domain.Mapping) ([]*domain.Mapping, error) {
	callNum := int(r.batchCalls.Add(1))
	if r.batchStarted != nil {
		select {
		case r.batchStarted <- callNum:
		default:
		}
	}
	if callNum == 1 && r.batchRelease != nil {
		<-r.batchRelease
	}
	if r.batchDelay > 0 {
		time.Sleep(r.batchDelay)
	}
	if r.batchErr != nil {
		return nil, r.batchErr
	}

	r.mu.Lock()
	defer r.mu.Unlock()

	seen := make(map[string]struct{}, len(mappings))
	for _, mapping := range mappings {
		if mapping == nil {
			return nil, assert.AnError
		}
		if _, ok := seen[mapping.ShortCode]; ok {
			return nil, store.ErrConflict
		}
		seen[mapping.ShortCode] = struct{}{}
		for _, item := range r.active {
			if item.ShortCode == mapping.ShortCode {
				return nil, store.ErrConflict
			}
		}
	}

	created := make([]*domain.Mapping, 0, len(mappings))
	for _, mapping := range mappings {
		cp := mapping.Clone()
		cp.ID = r.nextID
		r.nextID++
		r.active[cp.ID] = cp.Clone()
		created = append(created, cp)
	}
	return created, nil
}

func (r *fakeRepo) GetByID(_ context.Context, id uint64) (*domain.Mapping, error) {
	r.mu.Lock()
	defer r.mu.Unlock()
	item, ok := r.active[id]
	if !ok {
		return nil, store.ErrNotFound
	}
	return item.Clone(), nil
}

func (r *fakeRepo) GetDeletedByOriginID(_ context.Context, originID uint64) (*domain.Mapping, error) {
	r.mu.Lock()
	defer r.mu.Unlock()
	item, ok := r.deleted[originID]
	if !ok {
		return nil, store.ErrNotFound
	}
	return item.Clone(), nil
}

func (r *fakeRepo) GetByShortCode(_ context.Context, shortCode string) (*domain.Mapping, error) {
	r.lookupCount.Add(1)
	if r.lookupDelay > 0 {
		time.Sleep(r.lookupDelay)
	}
	r.mu.Lock()
	defer r.mu.Unlock()
	for _, item := range r.active {
		if item.ShortCode == shortCode {
			return item.Clone(), nil
		}
	}
	return nil, store.ErrNotFound
}

func (r *fakeRepo) GetMetaByShortCode(ctx context.Context, shortCode string) (*domain.Mapping, error) {
	return r.GetByShortCode(ctx, shortCode)
}

func (r *fakeRepo) UpdateStatus(_ context.Context, id uint64, status domain.Status, updatedAt uint64) (*domain.Mapping, error) {
	r.mu.Lock()
	defer r.mu.Unlock()
	item, ok := r.active[id]
	if !ok {
		return nil, store.ErrNotFound
	}
	item.Status = status
	item.UpdatedAt = updatedAt
	item.Version++
	return item.Clone(), nil
}

func (r *fakeRepo) Delete(_ context.Context, id uint64, deletedAt uint64) error {
	r.mu.Lock()
	defer r.mu.Unlock()
	item, ok := r.active[id]
	if !ok {
		return store.ErrNotFound
	}
	deleted := item.Clone()
	deleted.Status = domain.StatusDeleted
	deleted.DeletedAt = deletedAt
	deleted.UpdatedAt = deletedAt
	deleted.Version++
	delete(r.active, id)
	r.deleted[id] = deleted
	return nil
}

type fakeCache struct {
	mu      sync.Mutex
	entries map[string]*cache.Entry
}

func newFakeCache() *fakeCache {
	return &fakeCache{entries: map[string]*cache.Entry{}}
}

func (c *fakeCache) Get(_ context.Context, shortCode string) (*cache.Entry, bool, error) {
	c.mu.Lock()
	defer c.mu.Unlock()
	entry, ok := c.entries[shortCode]
	if !ok {
		return nil, false, nil
	}
	return cloneEntry(entry), true, nil
}

func (c *fakeCache) SetMapping(_ context.Context, shortCode string, mapping *domain.Mapping, _ time.Duration) error {
	c.mu.Lock()
	defer c.mu.Unlock()
	c.entries[shortCode] = &cache.Entry{
		Dummy:     false,
		LongURL:   mapping.LongURL,
		Status:    uint8(mapping.Status),
		ExpireAt:  mapping.ExpireAt,
		UpdatedAt: mapping.UpdatedAt,
	}
	return nil
}

func (c *fakeCache) SetDummy(_ context.Context, shortCode string, _ time.Duration) error {
	c.mu.Lock()
	defer c.mu.Unlock()
	c.entries[shortCode] = &cache.Entry{Dummy: true}
	return nil
}

func (c *fakeCache) Delete(_ context.Context, shortCode string) error {
	c.mu.Lock()
	defer c.mu.Unlock()
	delete(c.entries, shortCode)
	return nil
}

func cloneEntry(in *cache.Entry) *cache.Entry {
	if in == nil {
		return nil
	}
	return &cache.Entry{
		Dummy:     in.Dummy,
		LongURL:   in.LongURL,
		Status:    in.Status,
		ExpireAt:  in.ExpireAt,
		UpdatedAt: in.UpdatedAt,
	}
}

type fakeReqDeduper struct {
	marked  bool
	err     error
	lastID  string
	lastTTL time.Duration
}

func (d *fakeReqDeduper) Mark(_ context.Context, reqID string, ttl time.Duration) (bool, error) {
	d.lastID = reqID
	d.lastTTL = ttl
	if d.err != nil {
		return false, d.err
	}
	return d.marked, nil
}

type fakeBatchPublisher struct {
	mu     sync.Mutex
	calls  [][]count.Event
	err    error
	called chan struct{}
}

func newFakeBatchPublisher() *fakeBatchPublisher {
	return &fakeBatchPublisher{called: make(chan struct{}, 4)}
}

func (p *fakeBatchPublisher) PublishBatch(_ context.Context, events []count.Event) error {
	p.mu.Lock()
	defer p.mu.Unlock()
	p.calls = append(p.calls, append([]count.Event(nil), events...))
	select {
	case p.called <- struct{}{}:
	default:
	}
	return p.err
}

func (p *fakeBatchPublisher) Close() error { return nil }

func (p *fakeBatchPublisher) snapshotCalls() [][]count.Event {
	p.mu.Lock()
	defer p.mu.Unlock()
	out := make([][]count.Event, 0, len(p.calls))
	for _, call := range p.calls {
		out = append(out, append([]count.Event(nil), call...))
	}
	return out
}

func TestRegexShortCode(t *testing.T) {
	assert.True(t, shortcode.IsValidPattern("1005C93D07A2460B"))
}

func TestServiceCreateGetMapFlow(t *testing.T) {
	// Description: create + get + map basic flow should work, and created short_code should be deterministic from long_url.
	// Procedure: create a mapping, fetch it by id, then call /map once.
	// Expectation: mapping long_url is returned, generated short_code matches uppercase hex hash, and click_count remains 0 (async counting).
	ready.Set(true)
	repo := newFakeRepo()
	fcache := newFakeCache()
	clock := newFixedClock(1700000000000)
	svc := NewService(repo, fcache)
	svc.SetClock(clock)

	created, err := svc.Create(context.Background(), "www.baidu.com?k=v", 0)
	require.NoError(t, err)
	assert.Equal(t, domain.StatusWorking, created.Status)
	assert.NotZero(t, created.ID)
	assert.NotEmpty(t, created.ShortCode)
	assert.Equal(t, svc.nextShortCode("www.baidu.com?k=v"), created.ShortCode)
	assert.Regexp(t, regexp.MustCompile(`^[0-9A-F]{16}$`), created.ShortCode)

	got, err := svc.Get(context.Background(), created.ID)
	require.NoError(t, err)
	assert.Equal(t, created.ShortCode, got.ShortCode)
	assert.Equal(t, uint64(0), got.ClickCount)

	mapped, err := svc.Map(context.Background(), created.ShortCode, "req-1")
	require.NoError(t, err)
	assert.Equal(t, "www.baidu.com?k=v", mapped.LongURL)
	assert.Equal(t, uint64(0), mapped.ClickCount)
}

func TestServiceCreateRejectsDuplicateLongURL(t *testing.T) {
	// Description: duplicate long_url should map to the same short_code and be rejected on create.
	// Procedure: create one mapping, then create the same long_url again.
	// Expectation: the second create returns conflict because deterministic uppercase hex short_code already exists.
	ready.Set(true)
	repo := newFakeRepo()
	fcache := newFakeCache()
	svc := NewService(repo, fcache)
	svc.SetClock(newFixedClock(1700000000000))

	created, err := svc.Create(context.Background(), "www.baidu.com", 0)
	require.NoError(t, err)
	assert.Equal(t, svc.nextShortCode("www.baidu.com"), created.ShortCode)

	_, err = svc.Create(context.Background(), "www.baidu.com", 0)
	require.Error(t, err)
	assert.Equal(t, bizerr.CodeConflict, bizCode(t, err))
}

func TestServiceCreateUsesBatchInsert(t *testing.T) {
	// Description: concurrent create requests should be coalesced into one repository batch when size threshold is reached.
	// Procedure: start four create requests together and configure batch size to four.
	// Expectation: repository batch create is called once, single-row create is not used, and all requests succeed.
	ready.Set(true)
	repo := newFakeRepo()
	fcache := newFakeCache()
	svc := NewService(repo, fcache)
	svc.SetClock(newFixedClock(1700000000000))
	svc.SetConfig(Config{CreateBatchSize: 4, CreateBatchFlush: time.Second})

	urls := []string{
		"https://example.com/create/1",
		"https://example.com/create/2",
		"https://example.com/create/3",
		"https://example.com/create/4",
	}
	results := make([]*domain.Mapping, len(urls))
	errs := make([]error, len(urls))
	start := make(chan struct{})

	var wg sync.WaitGroup
	for i, longURL := range urls {
		wg.Add(1)
		go func(idx int, raw string) {
			defer wg.Done()
			<-start
			results[idx], errs[idx] = svc.Create(context.Background(), raw, 0)
		}(i, longURL)
	}

	close(start)
	wg.Wait()

	for i := range errs {
		require.NoError(t, errs[i])
		require.NotNil(t, results[i])
		assert.NotZero(t, results[i].ID)
		assert.Equal(t, svc.nextShortCode(urls[i]), results[i].ShortCode)
	}
	assert.Equal(t, int64(1), repo.batchCalls.Load())
	assert.Equal(t, int64(0), repo.createCalls.Load())
	assert.Len(t, repo.active, len(urls))
}

func TestServiceCreateBatchConflictFallsBackToSingleCreate(t *testing.T) {
	// Description: when a repository batch create conflicts, service should retry each request individually.
	// Procedure: force repository batch create to return conflict for two unique create requests.
	// Expectation: both creates still succeed via single-row fallback and repository records one batch attempt plus two single creates.
	ready.Set(true)
	repo := newFakeRepo()
	repo.batchErr = store.ErrConflict
	fcache := newFakeCache()
	svc := NewService(repo, fcache)
	svc.SetClock(newFixedClock(1700000000000))
	svc.SetConfig(Config{CreateBatchSize: 2, CreateBatchFlush: time.Second})

	urls := []string{
		"https://example.com/fallback/1",
		"https://example.com/fallback/2",
	}
	results := make([]*domain.Mapping, len(urls))
	errs := make([]error, len(urls))
	start := make(chan struct{})

	var wg sync.WaitGroup
	for i, longURL := range urls {
		wg.Add(1)
		go func(idx int, raw string) {
			defer wg.Done()
			<-start
			results[idx], errs[idx] = svc.Create(context.Background(), raw, 0)
		}(i, longURL)
	}

	close(start)
	wg.Wait()

	for i := range errs {
		require.NoError(t, errs[i])
		require.NotNil(t, results[i])
		assert.NotZero(t, results[i].ID)
	}
	assert.Equal(t, int64(1), repo.batchCalls.Load())
	assert.Equal(t, int64(2), repo.createCalls.Load())
}

func TestNextShortCodeDeterministicHex(t *testing.T) {
	// Description: nextShortCode should return deterministic uppercase hex for the same long_url.
	// Procedure: call nextShortCode repeatedly with same/different input.
	// Expectation: same input gets same output; output matches uppercase hex format.
	ready.Set(true)
	svc := NewService(newFakeRepo(), newFakeCache())

	code1 := svc.nextShortCode("https://example.com/a")
	code2 := svc.nextShortCode("https://example.com/a")
	code3 := svc.nextShortCode("https://example.com/b")

	assert.Equal(t, code1, code2)
	assert.NotEqual(t, code1, code3)
	assert.Regexp(t, regexp.MustCompile(`^[0-9A-F]{16}$`), code1)
}

func TestServiceDisableEnableAndMapContract(t *testing.T) {
	// Description: /map should return not-found when mapping is disabled, and succeed after re-enabled.
	// Procedure: create a mapping, disable it, call /map (expect not-found), enable it, call /map again.
	// Expectation: disabled mapping is not mappable; enabled mapping is mappable.
	ready.Set(true)
	repo := newFakeRepo()
	fcache := newFakeCache()
	svc := NewService(repo, fcache)
	svc.SetClock(newFixedClock(1700000000000))

	created, err := svc.Create(context.Background(), "www.baidu.com", 0)
	require.NoError(t, err)

	disabled, err := svc.Disable(context.Background(), created.ID)
	require.NoError(t, err)
	assert.Equal(t, domain.StatusDisabled, disabled.Status)

	_, err = svc.Map(context.Background(), created.ShortCode, "req-1")
	require.Error(t, err)
	assert.Equal(t, bizerr.CodeNotFound, bizCode(t, err))

	enabled, err := svc.Enable(context.Background(), created.ID)
	require.NoError(t, err)
	assert.Equal(t, domain.StatusWorking, enabled.Status)

	_, err = svc.Map(context.Background(), created.ShortCode, "req-2")
	require.NoError(t, err)
}

func TestServiceDeleteAndGetDeletedHistory(t *testing.T) {
	// Description: delete should move the mapping into deleted history and Get should return deleted mapping.
	// Procedure: create a mapping, delete it, then Get by the same id.
	// Expectation: Get returns mapping with StatusDeleted and non-zero deleted_at.
	ready.Set(true)
	repo := newFakeRepo()
	fcache := newFakeCache()
	clock := newFixedClock(1700000000000)
	svc := NewService(repo, fcache)
	svc.SetClock(clock)

	created, err := svc.Create(context.Background(), "www.baidu.com", 0)
	require.NoError(t, err)

	err = svc.Delete(context.Background(), created.ID)
	require.NoError(t, err)

	deleted, err := svc.Get(context.Background(), created.ID)
	require.NoError(t, err)
	assert.Equal(t, domain.StatusDeleted, deleted.Status)
	assert.NotZero(t, deleted.DeletedAt)
}

func TestServiceMapCacheHitPositiveAndNegative(t *testing.T) {
	// Description: /map should use write-through positive cache and negative cache for not-found.
	// Procedure: map an existing short_code twice, then map a missing short_code twice.
	// Expectation: existing short_code does not trigger DB lookup; missing short_code triggers only one DB lookup.
	ready.Set(true)
	repo := newFakeRepo()
	repo.lookupDelay = 10 * time.Millisecond
	fcache := newFakeCache()
	svc := NewService(repo, fcache)
	svc.SetClock(newFixedClock(1700000000000))
	missingShortCode := "DEADBEEFDEADBEEF"

	created, err := svc.Create(context.Background(), "www.baidu.com", 0)
	require.NoError(t, err)

	_, err = svc.Map(context.Background(), created.ShortCode, "req-1")
	require.NoError(t, err)
	_, err = svc.Map(context.Background(), created.ShortCode, "req-2")
	require.NoError(t, err)
	assert.Equal(t, int64(0), repo.lookupCount.Load(), "write-through cache should avoid DB lookup on /map")

	_, err = svc.Map(context.Background(), missingShortCode, "req-3")
	require.Error(t, err)
	assert.Equal(t, bizerr.CodeNotFound, bizCode(t, err))
	_, err = svc.Map(context.Background(), missingShortCode, "req-4")
	require.Error(t, err)
	assert.Equal(t, bizerr.CodeNotFound, bizCode(t, err))
	assert.Equal(t, int64(1), repo.lookupCount.Load(), "negative cache should avoid repeated DB lookups")
}

func TestServiceCreateConflictRepairsStaleNegativeCache(t *testing.T) {
	// Description: duplicate create should repair stale negative cache for an existing short_code.
	// Procedure: create a mapping, poison cache with a dummy entry, then create the same long_url again.
	// Expectation: create still returns conflict, but the stale negative cache is replaced so /map works again.
	ready.Set(true)
	repo := newFakeRepo()
	fcache := newFakeCache()
	svc := NewService(repo, fcache)
	svc.SetClock(newFixedClock(1700000000000))

	created, err := svc.Create(context.Background(), "www.baidu.com", 0)
	require.NoError(t, err)

	require.NoError(t, fcache.SetDummy(context.Background(), created.ShortCode, time.Minute))

	_, err = svc.Map(context.Background(), created.ShortCode, "req-before-repair")
	require.Error(t, err)
	assert.Equal(t, bizerr.CodeNotFound, bizCode(t, err))

	_, err = svc.Create(context.Background(), "www.baidu.com", 0)
	require.Error(t, err)
	assert.Equal(t, bizerr.CodeConflict, bizCode(t, err))
	// lookupCountAfterRepair := repo.lookupCount.Load()

	mapping, err := svc.Map(context.Background(), created.ShortCode, "req-after-repair")
	require.NoError(t, err)
	assert.Equal(t, created.ShortCode, mapping.ShortCode)
	assert.Equal(t, created.LongURL, mapping.LongURL)
	// assert.Equal(t, lookupCountAfterRepair, repo.lookupCount.Load(), "cache repair should avoid an additional DB lookup on the next /map")
}

func TestServiceMapSingleflightOnMiss(t *testing.T) {
	// Description: concurrent /map calls on cache-miss should be collapsed by singleflight.
	// Procedure: delete cache entry, then call /map concurrently from multiple goroutines.
	// Expectation: only one DB lookup is performed.
	ready.Set(true)
	repo := newFakeRepo()
	repo.lookupDelay = 80 * time.Millisecond
	fcache := newFakeCache()
	clock := newFixedClock(1700000000000)
	svc := NewService(repo, fcache)
	svc.SetClock(clock)

	created, err := svc.Create(context.Background(), "www.baidu.com", 0)
	require.NoError(t, err)
	_ = fcache.Delete(context.Background(), created.ShortCode)

	var wg sync.WaitGroup
	workers := 8
	errCh := make(chan error, workers)
	for i := 0; i < workers; i++ {
		wg.Add(1)
		go func() {
			defer wg.Done()
			_, callErr := svc.Map(context.Background(), created.ShortCode, "req-worker")
			errCh <- callErr
		}()
	}
	wg.Wait()
	close(errCh)

	for callErr := range errCh {
		require.NoError(t, callErr)
	}
	assert.Equal(t, int64(1), repo.lookupCount.Load(), "singleflight should dedupe concurrent cache misses")
}

func TestServiceMapExpiredAndValidation(t *testing.T) {
	// Description: create input validation and expired mapping behavior.
	// Procedure: create with empty url (expect bad request); create with near-future expire_at, advance clock beyond expire, call /map.
	// Expectation: invalid create is rejected; expired mapping is not mappable.
	ready.Set(true)
	repo := newFakeRepo()
	fcache := newFakeCache()
	clock := newFixedClock(1700000000000)
	svc := NewService(repo, fcache)
	svc.SetClock(clock)

	_, err := svc.Create(context.Background(), "", 0)
	require.Error(t, err)
	assert.Equal(t, bizerr.CodeBadRequest, bizCode(t, err))

	created, err := svc.Create(context.Background(), "www.baidu.com", uint64(1700000000100))
	require.NoError(t, err)
	clock.Set(1700000000200)

	_, err = svc.Map(context.Background(), created.ShortCode, "req-1")
	require.Error(t, err)
	assert.Equal(t, bizerr.CodeNotFound, bizCode(t, err))
	assert.Equal(t, fmt.Sprintf("map short_code=%s: expired at=%d now=%d", created.ShortCode, created.ExpireAt, uint64(1700000000200)), err.Error())
}

func TestServiceMapReturnsPreciseNotFoundMessages(t *testing.T) {
	// Description: /map not-found responses should explain the specific reason for the miss.
	// Procedure: exercise a missing short_code and a disabled mapping.
	// Expectation: both errors keep not-found biz code but expose distinct messages.
	ready.Set(true)
	repo := newFakeRepo()
	fcache := newFakeCache()
	svc := NewService(repo, fcache)
	svc.SetClock(newFixedClock(1700000000000))

	_, err := svc.Map(context.Background(), "DEADBEEFDEADBEEF", "req-miss")
	require.Error(t, err)
	assert.Equal(t, bizerr.CodeNotFound, bizCode(t, err))
	assert.Equal(t, "map short_code=DEADBEEFDEADBEEF: not found in store", err.Error())

	created, err := svc.Create(context.Background(), "https://example.com/disabled", 0)
	require.NoError(t, err)
	_, err = svc.Disable(context.Background(), created.ID)
	require.NoError(t, err)

	_, err = svc.Map(context.Background(), created.ShortCode, "req-disabled")
	require.Error(t, err)
	assert.Equal(t, bizerr.CodeNotFound, bizCode(t, err))
	assert.Equal(t, fmt.Sprintf("map short_code=%s: status=disabled", created.ShortCode), err.Error())
}

func TestServiceMapPublishesSingleEventBatchAfterDedup(t *testing.T) {
	// Description: /map should publish one click event through the batch-oriented sink after req_id dedupe succeeds.
	// Procedure: configure a deduper and batch publisher, then map an existing short_code once.
	// Expectation: publisher receives exactly one batch containing the expected event payload.
	ready.Set(true)
	repo := newFakeRepo()
	fcache := newFakeCache()
	clock := newFixedClock(1700000000123)
	svc := NewService(repo, fcache)
	svc.SetClock(clock)

	deduper := &fakeReqDeduper{marked: true}
	publisher := newFakeBatchPublisher()
	svc.SetReqDeduper(deduper)
	svc.SetClickPublisher(publisher)

	created, err := svc.Create(context.Background(), "https://example.com/publish", 0)
	require.NoError(t, err)

	_, err = svc.Map(context.Background(), created.ShortCode, "req-publish-1")
	require.NoError(t, err)

	select {
	case <-publisher.called:
	case <-time.After(time.Second):
		t.Fatal("expected click event batch to be published")
	}

	assert.Equal(t, "req-publish-1", deduper.lastID)
	assert.Greater(t, deduper.lastTTL, defaultReqDedupTTL)

	calls := publisher.snapshotCalls()
	require.Len(t, calls, 1)
	require.Len(t, calls[0], 1)
	assert.Equal(t, count.Event{
		ReqID:     "req-publish-1",
		ShortCode: created.ShortCode,
		TSMS:      uint64(1700000000123),
	}, calls[0][0])
}

func bizCode(t *testing.T, err error) int32 {
	t.Helper()
	var biz *bizerr.Error
	require.ErrorAs(t, err, &biz, fmt.Sprintf("expect biz error, got %T", err))
	return biz.BizCode
}
