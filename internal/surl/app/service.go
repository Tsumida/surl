package app

import (
	"context"
	"net/url"
	"regexp"
	"strings"
	"sync/atomic"
	"time"

	"golang.org/x/sync/singleflight"

	"github.com/tsumida/lunaship/log"
	"github.com/tsumida/surl/internal/surl/bizerr"
	"github.com/tsumida/surl/internal/surl/cache"
	"github.com/tsumida/surl/internal/surl/count"
	"github.com/tsumida/surl/internal/surl/domain"
	"github.com/tsumida/surl/internal/surl/metrics"
	"github.com/tsumida/surl/internal/surl/ready"
	"github.com/tsumida/surl/internal/surl/store"
	"go.uber.org/zap"
)

var shortCodePattern = regexp.MustCompile(`^[A-Za-z0-9]{1,12}$`)

const (
	maxCreateRetry           = 6
	defaultPositiveCacheTTL  = 5 * time.Minute
	defaultNegativeBaseTTL   = 30 * time.Second
	defaultNegativeMaxJitter = 5 * time.Second
	defaultReqDedupTTL       = 24 * time.Hour
	defaultTombstoneTTL      = 7 * 24 * time.Hour
)

type Config struct {
	PositiveCacheTTL  time.Duration
	NegativeBaseTTL   time.Duration
	NegativeMaxJitter time.Duration
	ReqDedupTTL       time.Duration
	TombstoneTTL      time.Duration
}

func DefaultConfig() Config {
	return Config{
		PositiveCacheTTL:  defaultPositiveCacheTTL,
		NegativeBaseTTL:   defaultNegativeBaseTTL,
		NegativeMaxJitter: defaultNegativeMaxJitter,
		ReqDedupTTL:       defaultReqDedupTTL,
		TombstoneTTL:      defaultTombstoneTTL,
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
	if c.TombstoneTTL <= 0 {
		c.TombstoneTTL = d.TombstoneTTL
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
	repo     store.Repository
	cache    cache.Cache
	deduper  cache.ReqDeduper
	cleaner  cache.RuntimeCleaner
	producer count.Producer
	cfg      Config
	clock    Clock
	sf       singleflight.Group
	seq      atomic.Uint64
}

func NewService(repo store.Repository, cache cache.Cache) *Service {
	return &Service{
		repo:     repo,
		cache:    cache,
		deduper:  nil,
		cleaner:  nil,
		producer: nil,
		cfg:      DefaultConfig(),
		clock:    realClock{},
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

func (s *Service) SetClickProducer(p count.Producer) {
	s.producer = p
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

	var created *domain.Mapping
	for i := 0; i < maxCreateRetry; i++ {
		candidate := &domain.Mapping{
			ShortCode:  s.nextShortCode(),
			Status:     domain.StatusWorking,
			LongURL:    longURL,
			ExpireAt:   expireAt,
			ClickCount: 0,
			CreatedAt:  now,
			UpdatedAt:  now,
			Version:    1,
		}
		result, err := s.repo.Create(ctx, candidate)
		if err == nil {
			created = result
			break
		}
		if err != store.ErrConflict {
			return nil, err
		}
	}
	if created == nil {
		return nil, bizerr.NewConflict("failed to generate unique short_code")
	}

	_ = s.cache.SetMapping(ctx, created.ShortCode, created, s.cfg.PositiveCacheTTL)
	return created, nil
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
			return nil, bizerr.NewNotFound("not-found")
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
			return nil, bizerr.NewNotFound("not-found")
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
			return nil, bizerr.NewNotFound("not-found")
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
			return nil, bizerr.NewNotFound("not-found")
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
			return bizerr.NewNotFound("not-found")
		}
		return err
	}

	now := uint64(s.clock.Now().UnixMilli())
	if err := s.repo.Delete(ctx, id, now); err != nil {
		if err == store.ErrNotFound {
			return bizerr.NewNotFound("not-found")
		}
		if err == store.ErrConflict {
			return bizerr.NewConflict("version conflict")
		}
		return err
	}
	if s.cleaner != nil {
		_ = s.cleaner.DeleteRuntime(ctx, current.ShortCode, now, s.cfg.TombstoneTTL)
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
		return nil, bizerr.NewNotFound("not-found")
	}
	return nil, derr
}

func (s *Service) Map(ctx context.Context, shortCode string, reqID string) (*domain.Mapping, error) {
	if !ready.Get() {
		return nil, bizerr.NewNotReady("service not ready")
	}
	if !shortCodePattern.MatchString(shortCode) {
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
			return nil, bizerr.NewNotFound("not-found")
		}
		mapping := entry.ToDomainMapping(shortCode)
		if mapping == nil {
			return nil, bizerr.NewNotFound("not-found")
		}
		if mapping.Status != domain.StatusWorking || mapping.IsExpired(now) {
			return nil, bizerr.NewNotFound("not-found")
		}
		return mapping.Clone(), nil
	}

	result, err, _ := s.sf.Do(shortCode, func() (any, error) {
		resolved, loadErr := s.repo.GetMetaByShortCode(ctx, shortCode)
		if loadErr == store.ErrNotFound {
			_ = s.cache.SetDummy(ctx, shortCode, s.negativeTTL())
			return nil, bizerr.NewNotFound("not-found")
		}
		if loadErr != nil {
			return nil, loadErr
		}
		if resolved.Status != domain.StatusWorking || resolved.IsExpired(now) {
			_ = s.cache.SetDummy(ctx, shortCode, s.negativeTTL())
			return nil, bizerr.NewNotFound("not-found")
		}
		_ = s.cache.SetMapping(ctx, shortCode, resolved, s.cfg.PositiveCacheTTL)
		return resolved.Clone(), nil
	})
	if err != nil {
		return nil, err
	}
	mapping, ok := result.(*domain.Mapping)
	if !ok || mapping == nil {
		return nil, bizerr.NewNotFound("not-found")
	}
	return mapping.Clone(), nil
}

func (s *Service) tryProduceClickEvent(ctx context.Context, shortCode string, reqID string) {
	if s.producer == nil || s.deduper == nil {
		return
	}
	reqID = strings.TrimSpace(reqID)
	if reqID == "" {
		return
	}
	marked, err := s.deduper.Mark(ctx, reqID, s.cfg.ReqDedupTTL)
	if err != nil {
		log.GlobalLog().Warn("failed to mark req_id dedupe; skip click event", zap.String("req_id", reqID), zap.String("short_code", shortCode), zap.Error(err))
		return
	}
	if !marked {
		metrics.MapReqDedupHitTotal.Inc()
		return
	}
	now := uint64(s.clock.Now().UnixMilli())
	if err := s.producer.Enqueue(ctx, count.Event{ReqID: reqID, ShortCode: shortCode, TSMS: now}); err != nil {
		log.GlobalLog().Warn("failed to enqueue click event; skip", zap.String("req_id", reqID), zap.String("short_code", shortCode), zap.Error(err))
	}
}

func (s *Service) nextShortCode() string {
	alphabet := "0123456789ABCDEFGHIJKLMNOPQRSTUVWXYZabcdefghijklmnopqrstuvwxyz"
	value := uint64(s.clock.Now().UnixNano()) + s.seq.Add(1)
	if value == 0 {
		value = s.seq.Add(1)
	}
	buf := make([]byte, 0, 12)
	for value > 0 {
		buf = append(buf, alphabet[value%62])
		value /= 62
	}
	if len(buf) == 0 {
		buf = append(buf, '0')
	}
	for len(buf) < 8 {
		buf = append(buf, alphabet[s.seq.Add(1)%62])
	}
	if len(buf) > 12 {
		buf = buf[:12]
	}
	for i, j := 0, len(buf)-1; i < j; i, j = i+1, j-1 {
		buf[i], buf[j] = buf[j], buf[i]
	}
	return string(buf)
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
