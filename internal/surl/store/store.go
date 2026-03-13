package store

import (
	"context"
	"errors"

	"github.com/tsumida/surl/internal/surl/domain"
)

var (
	ErrNotFound = errors.New("not-found")
	ErrConflict = errors.New("conflict")
)

type Repository interface {
	Create(ctx context.Context, mapping *domain.Mapping) (*domain.Mapping, error)
	GetByID(ctx context.Context, id uint64) (*domain.Mapping, error)
	GetDeletedByOriginID(ctx context.Context, originID uint64) (*domain.Mapping, error)
	GetByShortCode(ctx context.Context, shortCode string) (*domain.Mapping, error)
	// GetMetaByShortCode is used by /map read path and must not join click count.
	GetMetaByShortCode(ctx context.Context, shortCode string) (*domain.Mapping, error)
	UpdateStatus(ctx context.Context, id uint64, status domain.Status, updatedAt uint64) (*domain.Mapping, error)
	Delete(ctx context.Context, id uint64, deletedAt uint64) error
}
