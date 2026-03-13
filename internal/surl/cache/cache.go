package cache

import (
	"context"
	"time"

	"github.com/tsumida/surl/internal/surl/domain"
)

type Entry struct {
	Dummy     bool   `json:"dummy_flag"`
	LongURL   string `json:"long_url,omitempty"`
	Status    uint8  `json:"status,omitempty"`
	ExpireAt  uint64 `json:"expire_at,omitempty"`
	UpdatedAt uint64 `json:"updated_at,omitempty"`
}

func (e *Entry) ToDomainMapping(shortCode string) *domain.Mapping {
	if e == nil || e.Dummy {
		return nil
	}
	return &domain.Mapping{
		ShortCode: shortCode,
		Status:    domain.Status(e.Status),
		LongURL:   e.LongURL,
		ExpireAt:  e.ExpireAt,
		UpdatedAt: e.UpdatedAt,
	}
}

// Cache is the mapping metadata cache used by /map read path.
type Cache interface {
	Get(ctx context.Context, shortCode string) (*Entry, bool, error)
	SetMapping(ctx context.Context, shortCode string, mapping *domain.Mapping, ttl time.Duration) error
	SetDummy(ctx context.Context, shortCode string, ttl time.Duration) error
	Delete(ctx context.Context, shortCode string) error
}

// ReqDeduper provides cross-pod deduplication for /map retries.
type ReqDeduper interface {
	// Mark returns (true, nil) if reqID was not seen and is now marked.
	// It returns (false, nil) if reqID was already marked.
	Mark(ctx context.Context, reqID string, ttl time.Duration) (bool, error)
}

// RuntimeCleaner removes runtime Redis keys and sets a tombstone on delete.
type RuntimeCleaner interface {
	DeleteRuntime(ctx context.Context, shortCode string, deletedAtMS uint64, tombstoneTTL time.Duration) error
}

// CountCache is a derived cache for click counts (rebuilt from MySQL by preheat).
type CountCache interface {
	SetCount(ctx context.Context, shortCode string, count uint64, tsMS uint64) error
}

// TombstoneCache provides best-effort deletion guard for late events.
type TombstoneCache interface {
	GetTombstone(ctx context.Context, shortCode string) (deletedAtMS uint64, ok bool, err error)
}
