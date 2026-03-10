package app

import (
	"context"
	"net/url"
	"regexp"
	"sync/atomic"
	"time"

	"golang.org/x/sync/singleflight"

	"github.com/tsumida/surl/internal/surl/bizerr"
	"github.com/tsumida/surl/internal/surl/cache"
	"github.com/tsumida/surl/internal/surl/domain"
	"github.com/tsumida/surl/internal/surl/ready"
	"github.com/tsumida/surl/internal/surl/store"
)

var shortCodePattern = regexp.MustCompile(`^[A-Za-z0-9]{1,12}$`)

const (
	positiveCacheTTL  = 5 * time.Minute
	negativeBaseTTL   = 30 * time.Second
	negativeMaxJitter = 5 * time.Second
	maxCreateRetry    = 6
)

type Clock interface {
	Now() time.Time
}

type realClock struct{}

func (realClock) Now() time.Time {
	return time.Now().UTC()
}

type Service struct {
	repo  store.Repository
	cache cache.Cache
	clock Clock
	sf    singleflight.Group
	seq   atomic.Uint64
}

func NewService(repo store.Repository, cache cache.Cache) *Service {
	return &Service{
		repo:  repo,
		cache: cache,
		clock: realClock{},
	}
}

func (s *Service) SetClock(clock Clock) {
	if clock != nil {
		s.clock = clock
	}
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

	_ = s.cache.Delete(ctx, created.ShortCode)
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
	_ = s.cache.Delete(ctx, updated.ShortCode)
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
	_ = s.cache.Delete(ctx, updated.ShortCode)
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
	_ = s.cache.Delete(ctx, current.ShortCode)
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

func (s *Service) Map(ctx context.Context, shortCode string) (*domain.Mapping, error) {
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
	now := uint64(s.clock.Now().UnixMilli())
	updated, err := s.repo.IncrementClickByShortCode(ctx, shortCode, now)
	if err != nil {
		return nil, err
	}
	if !updated {
		_ = s.cache.Delete(ctx, shortCode)
		return nil, bizerr.NewNotFound("not-found")
	}
	mapping.ClickCount++
	mapping.UpdatedAt = now
	mapping.Version++
	_ = s.cache.SetMapping(ctx, shortCode, mapping, positiveCacheTTL)
	return mapping, nil
}

func (s *Service) resolveWorkingMapping(ctx context.Context, shortCode string) (*domain.Mapping, error) {
	now := uint64(s.clock.Now().UnixMilli())
	entry, hit, err := s.cache.Get(ctx, shortCode)
	if err == nil && hit {
		if entry.Dummy || entry.Mapping == nil {
			return nil, bizerr.NewNotFound("not-found")
		}
		if entry.Mapping.Status != domain.StatusWorking || entry.Mapping.IsExpired(now) {
			return nil, bizerr.NewNotFound("not-found")
		}
		return entry.Mapping.Clone(), nil
	}

	result, err, _ := s.sf.Do(shortCode, func() (any, error) {
		resolved, loadErr := s.repo.GetByShortCode(ctx, shortCode)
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
		_ = s.cache.SetMapping(ctx, shortCode, resolved, positiveCacheTTL)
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
	jitterMS := s.seq.Add(1) % uint64(negativeMaxJitter.Milliseconds()+1)
	return negativeBaseTTL + time.Duration(jitterMS)*time.Millisecond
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
