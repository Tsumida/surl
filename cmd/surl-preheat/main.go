package main

import (
	"context"
	"fmt"
	"os"
	"time"

	"github.com/tsumida/lunaship/log"
	lunamysql "github.com/tsumida/lunaship/mysql"
	lunaredis "github.com/tsumida/lunaship/redis"
	"github.com/tsumida/surl/internal/surl/cache"
	"github.com/tsumida/surl/internal/surl/domain"
	"go.uber.org/zap"
	"gorm.io/gorm"
)

type mappingRow struct {
	ID        uint64 `gorm:"column:id"`
	ShortCode string `gorm:"column:short_code"`
	Status    uint8  `gorm:"column:status"`
	LongURL   string `gorm:"column:long_url"`
	ExpireAt  uint64 `gorm:"column:expire_at"`
	UpdatedAt uint64 `gorm:"column:updated_at"`
	CreatedAt uint64 `gorm:"column:created_at"`
	Version   uint64 `gorm:"column:version"`
}

func (mappingRow) TableName() string { return "mapping" }

type surlCountRow struct {
	ID         uint64 `gorm:"column:id"`
	ShortCode  string `gorm:"column:short_code"`
	ClickCount uint64 `gorm:"column:click_count"`
	UpdatedAt  uint64 `gorm:"column:updated_at"`
}

func (surlCountRow) TableName() string { return "surl_count" }

const batchSize = 1000

func main() {
	if os.Getenv("LOG_FILE") == "" {
		_ = os.Setenv("LOG_FILE", "./tmp/log.log")
	}
	if os.Getenv("ERR_FILE") == "" {
		_ = os.Setenv("ERR_FILE", "./tmp/err.log")
	}

	if err := run(); err != nil {
		log.GlobalLog().Error("preheat exited with error", zap.Error(err))
		os.Exit(1)
	}
}

func run() error {
	mysqlConf := lunamysql.LoadMySQLConfFromEnv(false)
	redisConf := lunaredis.LoadRedisConfigFromEnv()

	if err := lunamysql.InitMySQL(mysqlConf, gorm.Config{Logger: lunamysql.NewMySQLGormLogger(mysqlConf)}, func(db *gorm.DB) error {
		if db == nil {
			return fmt.Errorf("nil mysql db")
		}
		return nil
	}); err != nil {
		return fmt.Errorf("init mysql: %w", err)
	}
	if err := lunaredis.InitRedis(context.Background(), redisConf, time.Second, 2); err != nil {
		return fmt.Errorf("init redis: %w", err)
	}

	db := lunamysql.GlobalMySQL()
	if db == nil {
		return fmt.Errorf("mysql not initialized")
	}
	redisCache := cache.NewRedisCache()
	ctx := context.Background()

	l := log.GlobalLog()
	l.Info("preheat started")

	if err := preheatMappings(ctx, db, redisCache); err != nil {
		return fmt.Errorf("preheat mappings: %w", err)
	}
	if err := preheatCounts(ctx, db, redisCache); err != nil {
		return fmt.Errorf("preheat counts: %w", err)
	}
	l.Info("preheat finished")
	return nil
}

func preheatMappings(ctx context.Context, db *gorm.DB, c cache.Cache) error {
	l := log.GlobalLog().With(zap.String("phase", "mapping"))
	var lastID uint64
	for {
		var rows []mappingRow
		err := db.WithContext(ctx).
			Where("id > ?", lastID).
			Order("id ASC").
			Limit(batchSize).
			Find(&rows).Error
		if err != nil {
			return err
		}
		if len(rows) == 0 {
			return nil
		}
		for _, r := range rows {
			m := &domain.Mapping{
				ID:        r.ID,
				ShortCode: r.ShortCode,
				Status:    domain.Status(r.Status),
				LongURL:   r.LongURL,
				ExpireAt:  r.ExpireAt,
				UpdatedAt: r.UpdatedAt,
				CreatedAt: r.CreatedAt,
				Version:   r.Version,
			}
			// No TTL: preheat aims to rebuild Redis after loss; admin endpoints are write-through.
			if err := c.SetMapping(ctx, r.ShortCode, m, 0); err != nil {
				l.Warn("set mapping cache failed", zap.String("short_code", r.ShortCode), zap.Error(err))
			}
			lastID = r.ID
		}
	}
}

func preheatCounts(ctx context.Context, db *gorm.DB, c cache.CountCache) error {
	l := log.GlobalLog().With(zap.String("phase", "count"))
	var lastID uint64
	for {
		var rows []surlCountRow
		err := db.WithContext(ctx).
			Where("id > ?", lastID).
			Order("id ASC").
			Limit(batchSize).
			Find(&rows).Error
		if err != nil {
			return err
		}
		if len(rows) == 0 {
			return nil
		}
		for _, r := range rows {
			if err := c.SetCount(ctx, r.ShortCode, r.ClickCount, r.UpdatedAt); err != nil {
				l.Warn("set count cache failed", zap.String("short_code", r.ShortCode), zap.Error(err))
			}
			lastID = r.ID
		}
	}
}
