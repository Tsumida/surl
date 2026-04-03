package app

import (
	"context"
	"fmt"
	"net/url"
	"strings"
	"sync"
	"sync/atomic"
	"time"

	"github.com/cespare/xxhash/v2"
	"github.com/tsumida/lunaship/log"
	"github.com/tsumida/surl/internal/surl/bizerr"
	"github.com/tsumida/surl/internal/surl/cache"
	"github.com/tsumida/surl/internal/surl/count"
	"github.com/tsumida/surl/internal/surl/domain"
	"github.com/tsumida/surl/internal/surl/metrics"
	"github.com/tsumida/surl/internal/surl/ready"
	"github.com/tsumida/surl/internal/surl/shortcode"
	"github.com/tsumida/surl/internal/surl/store"
	"go.uber.org/zap"
	"golang.org/x/sync/singleflight"
)

const (
	defaultPositiveCacheTTL  = 30 * time.Minute
	defaultNegativeBaseTTL   = 30 * time.Second
	defaultNegativeMaxJitter = 5 * time.Second
	defaultReqDedupTTL       = 5 * time.Minute
	defaultCreateBatchSize   = 128
	defaultCreateBatchFlush  = 10 * time.Millisecond
)

type Config struct {
	PositiveCacheTTL  time.Duration
	NegativeBaseTTL   time.Duration
	NegativeMaxJitter time.Duration
	ReqDedupTTL       time.Duration
	CreateBatchSize   int
	CreateBatchFlush  time.Duration
}

func DefaultConfig() Config {
	return Config{
		PositiveCacheTTL:  defaultPositiveCacheTTL,
		NegativeBaseTTL:   defaultNegativeBaseTTL,
		NegativeMaxJitter: defaultNegativeMaxJitter,
		ReqDedupTTL:       defaultReqDedupTTL,
		CreateBatchSize:   defaultCreateBatchSize,
		CreateBatchFlush:  defaultCreateBatchFlush,
	}
}

func (c Config) withDefaults() Config {
	d := DefaultConfig()
	if c.PositiveCacheTTL <= 0 {
		c.PositiveCacheTTL = d.PositiveCacheTTL
	}
	if c.NegativeBaseTTL <= 0 {
		c.NegativeBaseTTL = d.NegativeBaseTTL
	}
	if c.NegativeMaxJitter <= 0 {
		c.NegativeMaxJitter = d.NegativeMaxJitter
	}
	if c.ReqDedupTTL <= 0 {
		c.ReqDedupTTL = d.ReqDedupTTL
	}
	if c.CreateBatchSize <= 0 {
		c.CreateBatchSize = d.CreateBatchSize
	}
	if c.CreateBatchFlush <= 0 {
		c.CreateBatchFlush = d.CreateBatchFlush
	}
	return c
}

type Clock interface {
	Now() time.Time
}

type realClock struct{}

func (realClock) Now() time.Time {
	return time.Now().UTC()
}

type Service struct {
	repo           store.Repository
	cache          cache.Cache
	deduper        cache.ReqDeduper
	cleaner        cache.RuntimeCleaner
	clickPublisher count.BatchPublisher
	cfg            Config
	clock          Clock
	sf             singleflight.Group
	seq            atomic.Uint64
	createBatcher  *createBatcher
	createOnce     sync.Once
}

func NewService(repo store.Repository, cache cache.Cache) *Service {
	return &Service{
		repo:           repo,
		cache:          cache,
		deduper:        nil,
		cleaner:        nil,
		clickPublisher: nil,
		cfg:            DefaultConfig(),
		clock:          realClock{},
	}
}

func (s *Service) SetConfig(cfg Config) {
	s.cfg = cfg.withDefaults()
}

func (s *Service) SetClock(clock Clock) {
	if clock != nil {
		s.clock = clock
	}
}

func (s *Service) SetReqDeduper(deduper cache.ReqDeduper) {
	s.deduper = deduper
}

func (s *Service) SetRuntimeCleaner(cleaner cache.RuntimeCleaner) {
	s.cleaner = cleaner
}

func (s *Service) SetClickPublisher(p count.BatchPublisher) {
	s.clickPublisher = p
}

func (s *Service) Create(ctx context.Context, longURL string, expireAt uint64) (*domain.Mapping, error) {
	if !ready.Get() {
		return nil, bizerr.NewNotReady("service not ready")
	}
	if err := validateLongURL(longURL); err != nil {
		return nil, err
	}
	now := uint64(s.clock.Now().UnixMilli())
	if expireAt != 0 && expireAt <= now {
		return nil, bizerr.NewBadRequest("expire_at must be greater than now")
	}

	candidate := &domain.Mapping{
		ShortCode:  s.nextShortCode(longURL),
		Status:     domain.StatusWorking,
		LongURL:    longURL,
		ExpireAt:   expireAt,
		ClickCount: 0,
		CreatedAt:  now,
		UpdatedAt:  now,
		Version:    1,
	}
	if !s.createBatchingEnabled() {
		return s.createOne(ctx, candidate)
	}
	created, err := s.getCreateBatcher().enqueue(ctx, candidate)
	if err != nil {
		return nil, err
	}
	return created, nil
}

func (s *Service) createBatchingEnabled() bool {
	return s.cfg.CreateBatchSize > 1 && s.cfg.CreateBatchFlush > 0
}

func (s *Service) getCreateBatcher() *createBatcher {
	s.createOnce.Do(func() {
		s.createBatcher = newCreateBatcher(s, s.cfg.CreateBatchSize, s.cfg.CreateBatchFlush)
	})
	return s.createBatcher
}

func (s *Service) createOne(ctx context.Context, candidate *domain.Mapping) (*domain.Mapping, error) {
	created, err := s.repo.Create(ctx, candidate)
	if err != nil {
		if err == store.ErrConflict {
			s.repairCreateConflictCache(context.WithoutCancel(ctx), candidate.ShortCode)
			return nil, bizerr.NewConflict("short_code already exists")
		}
		return nil, err
	}

	s.cacheCreatedMapping(context.WithoutCancel(ctx), created)
	return created, nil
}

func (s *Service) cacheCreatedMapping(ctx context.Context, created *domain.Mapping) {
	if created == nil {
		return
	}
	_ = s.cache.SetMapping(ctx, created.ShortCode, created, s.cfg.PositiveCacheTTL)
}

func (s *Service) repairCreateConflictCache(ctx context.Context, shortCode string) {
	if strings.TrimSpace(shortCode) == "" {
		return
	}
	existing, err := s.repo.GetMetaByShortCode(ctx, shortCode)
	if err != nil || existing == nil {
		return
	}
	s.cacheCreatedMapping(ctx, existing)
}

func (s *Service) Enable(ctx context.Context, id uint64) (*domain.Mapping, error) {
	if !ready.Get() {
		return nil, bizerr.NewNotReady("service not ready")
	}
	if id == 0 {
		return nil, bizerr.NewBadRequest("id must be positive")
	}
	current, err := s.repo.GetByID(ctx, id)
	if err != nil {
		if err == store.ErrNotFound {
			return nil, bizerr.NewNotFound(fmt.Sprintf("enable mapping id=%d: not found", id))
		}
		return nil, err
	}

	if current.Status == domain.StatusDeleted || current.Status == domain.StatusDraft {
		return nil, bizerr.NewForbidden("operation is not allowed for current state")
	}
	if current.Status == domain.StatusWorking {
		return current, nil
	}

	now := uint64(s.clock.Now().UnixMilli())
	updated, err := s.repo.UpdateStatus(ctx, id, domain.StatusWorking, now)
	if err != nil {
		if err == store.ErrNotFound {
			return nil, bizerr.NewNotFound(fmt.Sprintf("enable mapping id=%d: not found during status update", id))
		}
		return nil, err
	}
	_ = s.cache.SetMapping(ctx, updated.ShortCode, updated, s.cfg.PositiveCacheTTL)
	return updated, nil
}

func (s *Service) Disable(ctx context.Context, id uint64) (*domain.Mapping, error) {
	if !ready.Get() {
		return nil, bizerr.NewNotReady("service not ready")
	}
	if id == 0 {
		return nil, bizerr.NewBadRequest("id must be positive")
	}
	current, err := s.repo.GetByID(ctx, id)
	if err != nil {
		if err == store.ErrNotFound {
			return nil, bizerr.NewNotFound(fmt.Sprintf("disable mapping id=%d: not found", id))
		}
		return nil, err
	}

	if current.Status == domain.StatusDeleted || current.Status == domain.StatusDraft {
		return nil, bizerr.NewForbidden("operation is not allowed for current state")
	}
	if current.Status == domain.StatusDisabled {
		return current, nil
	}

	now := uint64(s.clock.Now().UnixMilli())
	updated, err := s.repo.UpdateStatus(ctx, id, domain.StatusDisabled, now)
	if err != nil {
		if err == store.ErrNotFound {
			return nil, bizerr.NewNotFound(fmt.Sprintf("disable mapping id=%d: not found during status update", id))
		}
		return nil, err
	}
	_ = s.cache.SetMapping(ctx, updated.ShortCode, updated, s.cfg.PositiveCacheTTL)
	return updated, nil
}

func (s *Service) Delete(ctx context.Context, id uint64) error {
	if !ready.Get() {
		return bizerr.NewNotReady("service not ready")
	}
	if id == 0 {
		return bizerr.NewBadRequest("id must be positive")
	}
	current, err := s.repo.GetByID(ctx, id)
	if err != nil {
		if err == store.ErrNotFound {
			return bizerr.NewNotFound(fmt.Sprintf("delete mapping id=%d: not found", id))
		}
		return err
	}

	now := uint64(s.clock.Now().UnixMilli())
	if err := s.repo.Delete(ctx, id, now); err != nil {
		if err == store.ErrNotFound {
			return bizerr.NewNotFound(fmt.Sprintf("delete mapping id=%d: not found during delete", id))
		}
		if err == store.ErrConflict {
			return bizerr.NewConflict("version conflict")
		}
		return err
	}
	if s.cleaner != nil {
		_ = s.cleaner.DeleteRuntime(ctx, current.ShortCode)
	} else {
		_ = s.cache.Delete(ctx, current.ShortCode)
	}
	return nil
}

func (s *Service) Get(ctx context.Context, id uint64) (*domain.Mapping, error) {
	if !ready.Get() {
		return nil, bizerr.NewNotReady("service not ready")
	}
	if id == 0 {
		return nil, bizerr.NewBadRequest("id must be positive")
	}

	mapping, err := s.repo.GetByID(ctx, id)
	if err == nil {
		return mapping, nil
	}
	if err != store.ErrNotFound {
		return nil, err
	}

	deleted, derr := s.repo.GetDeletedByOriginID(ctx, id)
	if derr == nil {
		return deleted, nil
	}
	if derr == store.ErrNotFound {
		return nil, bizerr.NewNotFound(fmt.Sprintf("get mapping id=%d: not found in active or deleted records", id))
	}
	return nil, derr
}

func (s *Service) Map(ctx context.Context, shortCode string, reqID string) (*domain.Mapping, error) {
	if !ready.Get() {
		return nil, bizerr.NewNotReady("service not ready")
	}
	if !shortcode.IsValidPattern(shortCode) {
		return nil, bizerr.NewBadRequest("malformed short_code")
	}

	mapping, err := s.resolveWorkingMapping(ctx, shortCode)
	if err != nil {
		return nil, err
	}
	s.tryProduceClickEvent(ctx, shortCode, reqID)
	return mapping, nil
}

func (s *Service) resolveWorkingMapping(ctx context.Context, shortCode string) (*domain.Mapping, error) {
	now := uint64(s.clock.Now().UnixMilli())
	entry, hit, err := s.cache.Get(ctx, shortCode)
	if err == nil && hit {
		if entry == nil || entry.Dummy {
			return nil, bizerr.NewNotFound(fmt.Sprintf("map short_code=%s: cached negative entry", shortCode))
		}
		mapping := entry.ToDomainMapping(shortCode)
		if mapping == nil {
			return nil, bizerr.NewNotFound(fmt.Sprintf("map short_code=%s: cached entry is invalid", shortCode))
		}
		if err := workingMappingUnavailableErr(shortCode, mapping, now); err != nil {
			return nil, err
		}
		return mapping.Clone(), nil
	}

	result, err, _ := s.sf.Do(shortCode, func() (any, error) {
		resolved, loadErr := s.repo.GetMetaByShortCode(ctx, shortCode)
		if loadErr == store.ErrNotFound {
			_ = s.cache.SetDummy(ctx, shortCode, s.negativeTTL())
			return nil, bizerr.NewNotFound(fmt.Sprintf("map short_code=%s: not found in store", shortCode))
		}
		if loadErr != nil {
			return nil, loadErr
		}
		if err := workingMappingUnavailableErr(shortCode, resolved, now); err != nil {
			_ = s.cache.SetDummy(ctx, shortCode, s.negativeTTL())
			return nil, err
		}
		_ = s.cache.SetMapping(ctx, shortCode, resolved, s.cfg.PositiveCacheTTL)
		return resolved.Clone(), nil
	})
	if err != nil {
		return nil, err
	}
	mapping, ok := result.(*domain.Mapping)
	if !ok || mapping == nil {
		return nil, bizerr.NewNotFound(fmt.Sprintf("map short_code=%s: resolution returned empty mapping", shortCode))
	}
	return mapping.Clone(), nil
}

func workingMappingUnavailableErr(shortCode string, mapping *domain.Mapping, now uint64) error {
	if mapping == nil {
		return bizerr.NewNotFound(fmt.Sprintf("map short_code=%s: mapping is nil", shortCode))
	}
	if mapping.Status != domain.StatusWorking {
		return bizerr.NewNotFound(fmt.Sprintf("map short_code=%s: status=%s", shortCode, mappingStatusString(mapping.Status)))
	}
	if mapping.IsExpired(now) {
		return bizerr.NewNotFound(fmt.Sprintf("map short_code=%s: expired at=%d now=%d", shortCode, mapping.ExpireAt, now))
	}
	return nil
}

func mappingStatusString(status domain.Status) string {
	switch status {
	case domain.StatusDraft:
		return "draft"
	case domain.StatusWorking:
		return "working"
	case domain.StatusDisabled:
		return "disabled"
	case domain.StatusDeleted:
		return "deleted"
	default:
		return fmt.Sprintf("unknown(%d)", status)
	}
}

func (s *Service) tryProduceClickEvent(ctx context.Context, shortCode string, reqID string) {
	if s.clickPublisher == nil || s.deduper == nil {
		return
	}
	reqID = strings.TrimSpace(reqID)
	if reqID == "" {
		return
	}

	jitterSeconds := 1 + s.seq.Add(1)%30
	marked, err := s.deduper.Mark(ctx, reqID, s.cfg.ReqDedupTTL+time.Duration(jitterSeconds)*time.Second)
	if err != nil {
		log.GlobalLog().Warn("failed to mark req_id dedupe; skip click event", zap.String("req_id", reqID), zap.String("short_code", shortCode), zap.Error(err))
		return
	}
	if !marked {
		metrics.MapReqDedupHitTotal.Inc()
		return
	}
	now := uint64(s.clock.Now().UnixMilli())
	err = s.clickPublisher.PublishBatch(ctx, []count.Event{{
		ReqID:     reqID,
		ShortCode: shortCode,
		TSMS:      now,
	}})
	if err != nil {
		log.GlobalLog().Error("failed to enqueue click event; skip", zap.String("req_id", reqID), zap.String("short_code", shortCode), zap.Error(err))
	}
}

func (s *Service) nextShortCode(longURL string) string {
	value := xxhash.Sum64String(longURL)
	return fmt.Sprintf("%016X", value)
}

func (s *Service) negativeTTL() time.Duration {
	jitterMS := s.seq.Add(1) % uint64(s.cfg.NegativeMaxJitter.Milliseconds()+1)
	return s.cfg.NegativeBaseTTL + time.Duration(jitterMS)*time.Millisecond
}

func validateLongURL(raw string) error {
	if raw == "" {
		return bizerr.NewBadRequest("long_url is required")
	}
	if len(raw) > 1024 {
		return bizerr.NewBadRequest("long_url too long")
	}
	if _, err := url.Parse(raw); err != nil {
		return bizerr.NewBadRequest("invalid long_url")
	}
	return nil
}
