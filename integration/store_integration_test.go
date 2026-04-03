//go:build integration

package integration

import (
	"context"
	"testing"
	"time"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
	"github.com/tsumida/surl/internal/surl/domain"
	"github.com/tsumida/surl/internal/surl/store"
	"gorm.io/driver/mysql"
	"gorm.io/gorm"
)

func TestMySQLRepositoryCreateReadAndUpdateStatusIntegration(t *testing.T) {
	// Description: repository should persist a mapping, initialize count state, and expose the right read behavior.
	// Procedure: create one mapping, raise its click_count in MySQL, then read it by id, by short code, by meta path, and update status.
	// Expectation: create initializes the count row, normal reads include click_count, meta read skips click_count, and status update increments version.
	env := mustInitStoreEnv(t)
	repo := store.NewMySQLRepository(env.db)

	createdAt := uint64(time.Now().UnixMilli())
	created, err := repo.Create(context.Background(), &domain.Mapping{
		ShortCode: "itstore001",
		Status:    domain.StatusWorking,
		LongURL:   "https://example.com/store-read",
		ExpireAt:  0,
		Version:   1,
		CreatedAt: createdAt,
		UpdatedAt: createdAt,
	})
	require.NoError(t, err)
	require.NotNil(t, created)
	require.NotZero(t, created.ID)

	assert.Equal(t, uint64(0), mustReadClickCount(t, env.db, created.ShortCode))

	mustSetClickCount(t, env.db, created.ShortCode, 7)

	byID, err := repo.GetByID(context.Background(), created.ID)
	require.NoError(t, err)
	assert.Equal(t, created.ID, byID.ID)
	assert.Equal(t, created.ShortCode, byID.ShortCode)
	assert.Equal(t, domain.StatusWorking, byID.Status)
	assert.Equal(t, uint64(7), byID.ClickCount)

	byShortCode, err := repo.GetByShortCode(context.Background(), created.ShortCode)
	require.NoError(t, err)
	assert.Equal(t, created.ID, byShortCode.ID)
	assert.Equal(t, uint64(7), byShortCode.ClickCount)

	meta, err := repo.GetMetaByShortCode(context.Background(), created.ShortCode)
	require.NoError(t, err)
	assert.Equal(t, created.ID, meta.ID)
	assert.Equal(t, uint64(0), meta.ClickCount)
	assert.Equal(t, domain.StatusWorking, meta.Status)

	updatedAt := createdAt + 100
	updated, err := repo.UpdateStatus(context.Background(), created.ID, domain.StatusDisabled, updatedAt)
	require.NoError(t, err)
	assert.Equal(t, created.ID, updated.ID)
	assert.Equal(t, domain.StatusDisabled, updated.Status)
	assert.Equal(t, uint64(7), updated.ClickCount)
	assert.Equal(t, updatedAt, updated.UpdatedAt)
	assert.Equal(t, created.Version+1, updated.Version)
}

func TestMySQLRepositoryCreateBatchIntegration(t *testing.T) {
	// Description: repository batch create should persist multiple mappings and initialize count state for each row.
	// Procedure: create three mappings through the batch API, then verify ids and count rows.
	// Expectation: all mappings are inserted in one call, each gets an id, and each count row starts at zero.
	env := mustInitStoreEnv(t)
	repo := store.NewMySQLRepository(env.db)

	createdAt := uint64(time.Now().UnixMilli())
	created, err := repo.CreateBatch(context.Background(), []*domain.Mapping{
		{
			ShortCode: "itbatch001",
			Status:    domain.StatusWorking,
			LongURL:   "https://example.com/store-batch-1",
			Version:   1,
			CreatedAt: createdAt,
			UpdatedAt: createdAt,
		},
		{
			ShortCode: "itbatch002",
			Status:    domain.StatusWorking,
			LongURL:   "https://example.com/store-batch-2",
			Version:   1,
			CreatedAt: createdAt,
			UpdatedAt: createdAt,
		},
		{
			ShortCode: "itbatch003",
			Status:    domain.StatusWorking,
			LongURL:   "https://example.com/store-batch-3",
			Version:   1,
			CreatedAt: createdAt,
			UpdatedAt: createdAt,
		},
	})
	require.NoError(t, err)
	require.Len(t, created, 3)

	for _, mapping := range created {
		assert.NotZero(t, mapping.ID)
		assert.Equal(t, uint64(0), mustReadClickCount(t, env.db, mapping.ShortCode))
		assert.Equal(t, 1, mustCountRows(t, env.db, "mapping", "short_code = ?", mapping.ShortCode))
		assert.Equal(t, 1, mustCountRows(t, env.db, "surl_count", "short_code = ?", mapping.ShortCode))
	}
}

func TestMySQLRepositoryDeleteArchivesAndRemovesActiveRowsIntegration(t *testing.T) {
	// Description: repository delete should archive the mapping and remove active/count rows.
	// Procedure: create one mapping, set a non-zero count, delete it, then check active reads, deleted history, and underlying table rows.
	// Expectation: active lookups return not-found, deleted history preserves the mapping data, and active/count rows are removed.
	env := mustInitStoreEnv(t)
	repo := store.NewMySQLRepository(env.db)

	createdAt := uint64(time.Now().UnixMilli())
	created, err := repo.Create(context.Background(), &domain.Mapping{
		ShortCode: "itstore002",
		Status:    domain.StatusWorking,
		LongURL:   "https://example.com/store-delete",
		ExpireAt:  123456789,
		Version:   1,
		CreatedAt: createdAt,
		UpdatedAt: createdAt,
	})
	require.NoError(t, err)

	mustSetClickCount(t, env.db, created.ShortCode, 9)

	deletedAt := createdAt + 200
	err = repo.Delete(context.Background(), created.ID, deletedAt)
	require.NoError(t, err)

	_, err = repo.GetByID(context.Background(), created.ID)
	assert.ErrorIs(t, err, store.ErrNotFound)

	_, err = repo.GetByShortCode(context.Background(), created.ShortCode)
	assert.ErrorIs(t, err, store.ErrNotFound)

	deleted, err := repo.GetDeletedByOriginID(context.Background(), created.ID)
	require.NoError(t, err)
	assert.Equal(t, created.ID, deleted.ID)
	assert.Equal(t, created.ShortCode, deleted.ShortCode)
	assert.Equal(t, domain.StatusDeleted, deleted.Status)
	assert.Equal(t, created.LongURL, deleted.LongURL)
	assert.Equal(t, created.ExpireAt, deleted.ExpireAt)
	assert.Equal(t, created.CreatedAt, deleted.CreatedAt)
	assert.Equal(t, deletedAt, deleted.UpdatedAt)
	assert.Equal(t, deletedAt, deleted.DeletedAt)
	assert.Equal(t, created.Version+1, deleted.Version)

	assert.Equal(t, 0, mustCountRows(t, env.db, "mapping", "short_code = ?", created.ShortCode))
	assert.Equal(t, 0, mustCountRows(t, env.db, "surl_count", "short_code = ?", created.ShortCode))
	assert.Equal(t, 1, mustCountRows(t, env.db, "mapping_deleted", "origin_id = ?", created.ID))
}

type storeTestEnv struct {
	db *gorm.DB
}

func mustInitStoreEnv(t *testing.T) *storeTestEnv {
	t.Helper()

	dsn := envOrDefault("SURL_IT_MYSQL_DSN", defaultMySQLDSN)

	db, err := gorm.Open(mysql.Open(dsn), &gorm.Config{})
	require.NoError(t, err)

	sqlDB, err := db.DB()
	require.NoError(t, err)
	t.Cleanup(func() { _ = sqlDB.Close() })

	require.Eventually(t, func() bool {
		ctx, cancel := context.WithTimeout(context.Background(), time.Second)
		defer cancel()
		return sqlDB.PingContext(ctx) == nil
	}, 20*time.Second, 250*time.Millisecond)

	mustResetStoreTables(t, db)
	t.Cleanup(func() { mustResetStoreTables(t, db) })

	return &storeTestEnv{db: db}
}

func mustResetStoreTables(t *testing.T, db *gorm.DB) {
	t.Helper()

	require.NoError(t, db.Exec("DELETE FROM mapping_deleted").Error)
	require.NoError(t, db.Exec("DELETE FROM surl_count").Error)
	require.NoError(t, db.Exec("DELETE FROM mapping").Error)
}

func mustSetClickCount(t *testing.T, db *gorm.DB, shortCode string, clickCount uint64) {
	t.Helper()

	res := db.Exec("UPDATE surl_count SET click_count = ?, version = version + 1 WHERE short_code = ?", clickCount, shortCode)
	require.NoError(t, res.Error)
	require.Equal(t, int64(1), res.RowsAffected)
}

func mustReadClickCount(t *testing.T, db *gorm.DB, shortCode string) uint64 {
	t.Helper()

	var count uint64
	err := db.Raw("SELECT click_count FROM surl_count WHERE short_code = ?", shortCode).Scan(&count).Error
	require.NoError(t, err)
	return count
}

func mustCountRows(t *testing.T, db *gorm.DB, table string, where string, args ...any) int {
	t.Helper()

	var count int64
	err := db.Table(table).Where(where, args...).Count(&count).Error
	require.NoError(t, err)
	return int(count)
}
