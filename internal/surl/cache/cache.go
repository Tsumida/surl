package cache

import (
	"context"
	"time"

	"github.com/tsumida/surl/internal/surl/domain"
)

type Entry struct {
	Dummy   bool            `json:"dummy_flag"`
	Mapping *domain.Mapping `json:"mapping,omitempty"`
}

type Cache interface {
	Get(ctx context.Context, shortCode string) (*Entry, bool, error)
	SetMapping(ctx context.Context, shortCode string, mapping *domain.Mapping, ttl time.Duration) error
	SetDummy(ctx context.Context, shortCode string, ttl time.Duration) error
	Delete(ctx context.Context, shortCode string) error
}
