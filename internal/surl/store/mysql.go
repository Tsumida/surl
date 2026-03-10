package store

import (
	"context"
	"errors"
	"fmt"
	"strings"

	mysqlDriver "github.com/go-sql-driver/mysql"
	"github.com/tsumida/surl/internal/surl/domain"
	"gorm.io/gorm"
	"gorm.io/gorm/clause"
)

type mysqlRepository struct {
	db *gorm.DB
}

func NewMySQLRepository(db *gorm.DB) Repository {
	return &mysqlRepository{db: db}
}

type mappingRow struct {
	ID         uint64 `gorm:"column:id;primaryKey;autoIncrement"`
	ShortCode  string `gorm:"column:short_code"`
	Status     uint8  `gorm:"column:status"`
	LongURL    string `gorm:"column:long_url"`
	ExpireAt   uint64 `gorm:"column:expire_at"`
	ClickCount uint64 `gorm:"column:click_count"`
	Version    uint64 `gorm:"column:version"`
	CreatedAt  uint64 `gorm:"column:created_at"`
	UpdatedAt  uint64 `gorm:"column:updated_at"`
}

func (mappingRow) TableName() string {
	return "mapping"
}

type mappingDeletedRow struct {
	ID         uint64 `gorm:"column:id;primaryKey;autoIncrement"`
	OriginID   uint64 `gorm:"column:origin_id"`
	ShortCode  string `gorm:"column:short_code"`
	Status     uint8  `gorm:"column:status"`
	LongURL    string `gorm:"column:long_url"`
	ExpireAt   uint64 `gorm:"column:expire_at"`
	ClickCount uint64 `gorm:"column:click_count"`
	Version    uint64 `gorm:"column:version"`
	CreatedAt  uint64 `gorm:"column:created_at"`
	UpdatedAt  uint64 `gorm:"column:updated_at"`
	DeletedAt  uint64 `gorm:"column:deleted_at"`
}

func (mappingDeletedRow) TableName() string {
	return "mapping_deleted"
}

func (r *mysqlRepository) Create(ctx context.Context, mapping *domain.Mapping) (*domain.Mapping, error) {
	if r.db == nil {
		return nil, fmt.Errorf("nil db")
	}
	row := fromDomain(mapping)
	// SQL: INSERT INTO mapping (...) VALUES (...);
	if err := r.db.WithContext(ctx).Create(&row).Error; err != nil {
		if isDuplicate(err) {
			return nil, ErrConflict
		}
		return nil, err
	}
	return toDomain(row), nil
}

func (r *mysqlRepository) GetByID(ctx context.Context, id uint64) (*domain.Mapping, error) {
	var row mappingRow
	// SQL: SELECT * FROM mapping WHERE id = ?;
	err := r.db.WithContext(ctx).Where("id = ?", id).Take(&row).Error
	if errors.Is(err, gorm.ErrRecordNotFound) {
		return nil, ErrNotFound
	}
	if err != nil {
		return nil, err
	}
	return toDomain(row), nil
}

func (r *mysqlRepository) GetDeletedByOriginID(ctx context.Context, originID uint64) (*domain.Mapping, error) {
	var row mappingDeletedRow
	// SQL: SELECT * FROM mapping_deleted WHERE origin_id = ?;
	err := r.db.WithContext(ctx).Where("origin_id = ?", originID).Take(&row).Error
	if errors.Is(err, gorm.ErrRecordNotFound) {
		return nil, ErrNotFound
	}
	if err != nil {
		return nil, err
	}
	return toDomainDeleted(row), nil
}

func (r *mysqlRepository) GetByShortCode(ctx context.Context, shortCode string) (*domain.Mapping, error) {
	var row mappingRow
	// SQL: SELECT * FROM mapping WHERE short_code = ?;
	err := r.db.WithContext(ctx).Where("short_code = ?", shortCode).Take(&row).Error
	if errors.Is(err, gorm.ErrRecordNotFound) {
		return nil, ErrNotFound
	}
	if err != nil {
		return nil, err
	}
	return toDomain(row), nil
}

func (r *mysqlRepository) UpdateStatus(ctx context.Context, id uint64, status domain.Status, updatedAt uint64) (*domain.Mapping, error) {
	updates := map[string]any{
		"status":     uint8(status),
		"updated_at": updatedAt,
		"version":    gorm.Expr("version + 1"),
	}
	// SQL: UPDATE mapping SET status=?, updated_at=?, version=version+1 WHERE id=?;
	res := r.db.WithContext(ctx).Model(&mappingRow{}).Where("id = ?", id).Updates(updates)
	if res.Error != nil {
		return nil, res.Error
	}
	if res.RowsAffected == 0 {
		return nil, ErrNotFound
	}
	return r.GetByID(ctx, id)
}

func (r *mysqlRepository) Delete(ctx context.Context, id uint64, deletedAt uint64) error {
	// SQL (txn):
	//   1) SELECT ... FROM mapping WHERE id=? FOR UPDATE;
	//   2) INSERT INTO mapping_deleted (...) VALUES (..., status=Deleted);
	//   3) DELETE FROM mapping WHERE id=?;
	return r.db.WithContext(ctx).Transaction(func(tx *gorm.DB) error {
		var current mappingRow
		err := tx.Clauses(clause.Locking{Strength: "UPDATE"}).Where("id = ?", id).Take(&current).Error
		if errors.Is(err, gorm.ErrRecordNotFound) {
			return ErrNotFound
		}
		if err != nil {
			return err
		}

		deleted := mappingDeletedRow{
			OriginID:   current.ID,
			ShortCode:  current.ShortCode,
			Status:     uint8(domain.StatusDeleted),
			LongURL:    current.LongURL,
			ExpireAt:   current.ExpireAt,
			ClickCount: current.ClickCount,
			Version:    current.Version + 1,
			CreatedAt:  current.CreatedAt,
			UpdatedAt:  deletedAt,
			DeletedAt:  deletedAt,
		}
		if err := tx.Create(&deleted).Error; err != nil {
			if isDuplicate(err) {
				return ErrConflict
			}
			return err
		}

		if err := tx.Delete(&mappingRow{}, "id = ?", id).Error; err != nil {
			return err
		}
		return nil
	})
}

func (r *mysqlRepository) IncrementClickByShortCode(ctx context.Context, shortCode string, nowMS uint64) (bool, error) {
	updates := map[string]any{
		"click_count": gorm.Expr("click_count + 1"),
		"updated_at":  nowMS,
		"version":     gorm.Expr("version + 1"),
	}
	// SQL: UPDATE mapping SET click_count=click_count+1, updated_at=?, version=version+1
	//      WHERE short_code=? AND status=Working AND (expire_at=0 OR expire_at>?);
	res := r.db.WithContext(ctx).Model(&mappingRow{}).
		Where("short_code = ? AND status = ? AND (expire_at = 0 OR expire_at > ?)", shortCode, uint8(domain.StatusWorking), nowMS).
		Updates(updates)
	if res.Error != nil {
		return false, res.Error
	}
	return res.RowsAffected > 0, nil
}

func fromDomain(m *domain.Mapping) mappingRow {
	return mappingRow{
		ID:         m.ID,
		ShortCode:  m.ShortCode,
		Status:     uint8(m.Status),
		LongURL:    m.LongURL,
		ExpireAt:   m.ExpireAt,
		ClickCount: m.ClickCount,
		Version:    m.Version,
		CreatedAt:  m.CreatedAt,
		UpdatedAt:  m.UpdatedAt,
	}
}

func toDomain(r mappingRow) *domain.Mapping {
	return &domain.Mapping{
		ID:         r.ID,
		ShortCode:  r.ShortCode,
		Status:     domain.Status(r.Status),
		LongURL:    r.LongURL,
		ExpireAt:   r.ExpireAt,
		ClickCount: r.ClickCount,
		CreatedAt:  r.CreatedAt,
		UpdatedAt:  r.UpdatedAt,
		DeletedAt:  0,
		Version:    r.Version,
	}
}

func toDomainDeleted(r mappingDeletedRow) *domain.Mapping {
	return &domain.Mapping{
		ID:         r.OriginID,
		ShortCode:  r.ShortCode,
		Status:     domain.StatusDeleted,
		LongURL:    r.LongURL,
		ExpireAt:   r.ExpireAt,
		ClickCount: r.ClickCount,
		CreatedAt:  r.CreatedAt,
		UpdatedAt:  r.UpdatedAt,
		DeletedAt:  r.DeletedAt,
		Version:    r.Version,
	}
}

func isDuplicate(err error) bool {
	var mysqlErr *mysqlDriver.MySQLError
	if errors.As(err, &mysqlErr) {
		return mysqlErr.Number == 1062
	}
	return strings.Contains(strings.ToLower(err.Error()), "duplicate")
}
