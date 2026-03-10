package app

import (
	"context"
	"fmt"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"github.com/tsumida/surl/internal/surl/bizerr"
	"github.com/tsumida/surl/internal/surl/cache"
	"github.com/tsumida/surl/internal/surl/domain"
	"github.com/tsumida/surl/internal/surl/ready"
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
	mu          sync.Mutex
	nextID      uint64
	active      map[uint64]*domain.Mapping
	deleted     map[uint64]*domain.Mapping
	lookupCount atomic.Int64
	lookupDelay time.Duration
}

func newFakeRepo() *fakeRepo {
	return &fakeRepo{
		nextID:  1,
		active:  map[uint64]*domain.Mapping{},
		deleted: map[uint64]*domain.Mapping{},
	}
}

func (r *fakeRepo) Create(_ context.Context, mapping *domain.Mapping) (*domain.Mapping, error) {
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

func (r *fakeRepo) IncrementClickByShortCode(_ context.Context, shortCode string, nowMS uint64) (bool, error) {
	r.mu.Lock()
	defer r.mu.Unlock()
	for _, item := range r.active {
		if item.ShortCode != shortCode {
			continue
		}
		if item.Status != domain.StatusWorking {
			return false, nil
		}
		if item.ExpireAt != 0 && item.ExpireAt <= nowMS {
			return false, nil
		}
		item.ClickCount++
		item.UpdatedAt = nowMS
		item.Version++
		return true, nil
	}
	return false, nil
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
	c.entries[shortCode] = &cache.Entry{Dummy: false, Mapping: mapping.Clone()}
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
	return &cache.Entry{Dummy: in.Dummy, Mapping: in.Mapping.Clone()}
}

func TestServiceCreateGetMapFlow(t *testing.T) {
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

	got, err := svc.Get(context.Background(), created.ID)
	require.NoError(t, err)
	assert.Equal(t, created.ShortCode, got.ShortCode)
	assert.Equal(t, uint64(0), got.ClickCount)

	mapped, err := svc.Map(context.Background(), created.ShortCode)
	require.NoError(t, err)
	assert.Equal(t, "www.baidu.com?k=v", mapped.LongURL)
	assert.Equal(t, uint64(1), mapped.ClickCount)
}

func TestServiceDisableEnableAndMapContract(t *testing.T) {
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

	_, err = svc.Map(context.Background(), created.ShortCode)
	require.Error(t, err)
	assert.Equal(t, bizerr.CodeNotFound, bizCode(t, err))

	enabled, err := svc.Enable(context.Background(), created.ID)
	require.NoError(t, err)
	assert.Equal(t, domain.StatusWorking, enabled.Status)

	_, err = svc.Map(context.Background(), created.ShortCode)
	require.NoError(t, err)
}

func TestServiceDeleteAndGetDeletedHistory(t *testing.T) {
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
	ready.Set(true)
	repo := newFakeRepo()
	repo.lookupDelay = 10 * time.Millisecond
	fcache := newFakeCache()
	svc := NewService(repo, fcache)
	svc.SetClock(newFixedClock(1700000000000))

	created, err := svc.Create(context.Background(), "www.baidu.com", 0)
	require.NoError(t, err)

	_, err = svc.Map(context.Background(), created.ShortCode)
	require.NoError(t, err)
	_, err = svc.Map(context.Background(), created.ShortCode)
	require.NoError(t, err)
	assert.Equal(t, int64(1), repo.lookupCount.Load(), "positive cache should avoid second DB lookup")

	_, err = svc.Map(context.Background(), "NotExist88")
	require.Error(t, err)
	_, err = svc.Map(context.Background(), "NotExist88")
	require.Error(t, err)
	assert.Equal(t, int64(2), repo.lookupCount.Load(), "negative cache should avoid repeated DB lookups")
}

func TestServiceMapSingleflightOnMiss(t *testing.T) {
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
			_, callErr := svc.Map(context.Background(), created.ShortCode)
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

	_, err = svc.Map(context.Background(), created.ShortCode)
	require.Error(t, err)
	assert.Equal(t, bizerr.CodeNotFound, bizCode(t, err))
}

func bizCode(t *testing.T, err error) int32 {
	t.Helper()
	var biz *bizerr.Error
	require.ErrorAs(t, err, &biz, fmt.Sprintf("expect biz error, got %T", err))
	return biz.BizCode
}
