package main

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"net/http"
	"os"
	"strings"
	"time"

	"github.com/IBM/sarama"
	redis "github.com/redis/go-redis/v9"
	"github.com/tsumida/lunaship/infra"
	lunakafka "github.com/tsumida/lunaship/kafka"
	"github.com/tsumida/lunaship/log"
	lunamysql "github.com/tsumida/lunaship/mysql"
	lunaredis "github.com/tsumida/lunaship/redis"
	"github.com/tsumida/lunaship/service"
	"github.com/tsumida/lunaship/utils"
	"github.com/tsumida/surl/internal/surl/cache"
	"github.com/tsumida/surl/internal/surl/count"
	"github.com/tsumida/surl/internal/surl/metrics"
	"go.uber.org/zap"
	"gorm.io/driver/mysql"
	"gorm.io/gorm"
	"gorm.io/gorm/clause"
)

type surlCountRow struct {
	ShortCode  string `gorm:"column:short_code"`
	ClickCount uint64 `gorm:"column:click_count"`
	UpdatedAt  uint64 `gorm:"column:updated_at"`
}

func (surlCountRow) TableName() string { return "surl_count" }

type progressRow struct {
	ID                uint64 `gorm:"column:id;primaryKey;autoIncrement"`
	ConsumerGroup     string `gorm:"column:consumer_group"`
	Topic             string `gorm:"column:topic"`
	PartitionID       uint32 `gorm:"column:partition_id"`
	LastAppliedOffset uint64 `gorm:"column:last_applied_offset"`
	Version           uint64 `gorm:"column:version"`
	CreatedAt         uint64 `gorm:"column:created_at"`
	UpdatedAt         uint64 `gorm:"column:updated_at"`
}

func (progressRow) TableName() string { return "surl_consumer_progress" }

type mappingDeletedRow struct {
	ShortCode string `gorm:"column:short_code"`
}

func (mappingDeletedRow) TableName() string { return "mapping_deleted" }

type mappingActiveRow struct {
	ShortCode string `gorm:"column:short_code"`
}

func (mappingActiveRow) TableName() string { return "mapping" }

type appConfig struct {
	bindAddr      string
	brokers       string
	consumerGroup string
	topic         string
}

type appRuntime struct {
	cfg        appConfig
	db         *gorm.DB
	countCache cache.CountCache
}

func main() {
	if os.Getenv("LOG_FILE") == "" {
		_ = os.Setenv("LOG_FILE", "./tmp/log.log")
	}
	if os.Getenv("ERR_FILE") == "" {
		_ = os.Setenv("ERR_FILE", "./tmp/err.log")
	}

	if err := run(); err != nil {
		log.GlobalLog().Error("count consumer exited with error", zap.Error(err))
		os.Exit(1)
	}
}

func run() error {
	cfg, mysqlConf, redisConf, err := prepareConfig()
	if err != nil {
		return err
	}

	bootstrap := func() error {
		runtime, err := prepareRuntime(cfg)
		if err != nil {
			return err
		}

		go func() {
			if err := startConsumer(context.Background(), runtime); err != nil {
				log.GlobalLog().Panic("count consumer exited with error", zap.Error(err))
			}
		}()
		return nil
	}

	svc := service.Service{
		Path:           "/",
		BindingAddress: cfg.bindAddr,
		Handler: http.HandlerFunc(func(w http.ResponseWriter, _ *http.Request) {
			w.WriteHeader(http.StatusNoContent)
		}),
	}

	svc.RunAfterInit(context.Background(), 10*time.Second,
		func() error {
			infra.InitMetricAsync(infra.PROMETHEUS_LISTEN_ADDR)
			return nil
		},
		func() error {
			return lunamysql.InitMySQL(
				mysqlConf,
				gorm.Config{Logger: lunamysql.NewMySQLGormLogger(mysqlConf)},
				func(db *gorm.DB) error {
					if db == nil {
						return fmt.Errorf("nil mysql db")
					}
					return nil
				},
			)
		},
		func() error {
			return lunaredis.InitRedis(context.Background(), redisConf, time.Second, 2)
		},
		bootstrap,
	)

	return nil
}

func startConsumer(ctx context.Context, runtime *appRuntime) error {
	l := log.GlobalLog().With(
		zap.String("consumer_group", runtime.cfg.consumerGroup),
		zap.String("topic", runtime.cfg.topic),
	)
	cfg := sarama.NewConfig()
	cfg.Version = sarama.V4_1_0_0

	kc := &lunakafka.KafkaConsumer{
		Brokers:       runtime.cfg.brokers,
		ConsumerGroup: runtime.cfg.consumerGroup,
		Topic:         runtime.cfg.topic,
	}

	wrapper := lunakafka.NewConsumerWrapper("surl-count-consumer", func(session sarama.ConsumerGroupSession, msg *sarama.ConsumerMessage) error {
		start := time.Now()
		defer func() {
			metrics.ConsumerApplyLatencyMS.Observe(float64(time.Since(start).Milliseconds()))
		}()

		if err := handleMessage(session, msg, runtime); err != nil {
			return err
		}
		return nil
	})

	l.Info("starting consumer")
	if err := kc.Start(ctx, cfg, wrapper); err != nil {
		return fmt.Errorf("start kafka consumer: %w", err)
	}

	return nil
}

func prepareConfig() (appConfig, mysql.Config, *redis.UniversalOptions, error) {
	bindingAddr := utils.StrOrDefault(os.Getenv("SURL_COUNT_CONSUMER_BIND_ADDR"), "127.0.0.1:0")
	brokers := strings.TrimSpace(os.Getenv("KAFKA_BROKERS"))
	if brokers == "" {
		return appConfig{}, mysql.Config{}, nil, fmt.Errorf("KAFKA_BROKERS is required")
	}
	consumerGroup := utils.StrOrDefault(os.Getenv("KAFKA_CONSUMER_GROUP"), "surl-count-consumer")
	topic := utils.StrOrDefault(os.Getenv("KAFKA_COUNT_TOPIC"), "surl-count-event")

	mysqlConf := lunamysql.LoadMySQLConfFromEnv(false)
	redisConf := lunaredis.LoadRedisConfigFromEnv()

	return appConfig{
		bindAddr:      bindingAddr,
		brokers:       brokers,
		consumerGroup: consumerGroup,
		topic:         topic,
	}, mysqlConf, redisConf, nil
}

func prepareRuntime(cfg appConfig) (*appRuntime, error) {
	db := lunamysql.GlobalMySQL()
	if db == nil {
		return nil, fmt.Errorf("mysql not initialized")
	}

	return &appRuntime{
		cfg:        cfg,
		db:         db,
		countCache: cache.NewRedisCache(),
	}, nil
}

func handleMessage(session sarama.ConsumerGroupSession, msg *sarama.ConsumerMessage, runtime *appRuntime) error {
	l := log.GlobalLog().With(
		zap.String("consumer_group", runtime.cfg.consumerGroup),
		zap.String("topic", runtime.cfg.topic),
	)

	batch := &count.Batch{}
	if err := json.Unmarshal(msg.Value, batch); err != nil {
		l.Error("invalid kafka message payload", zap.Error(err))
		// Poison messages should not block the partition forever.
		session.MarkMessage(msg, "")
		session.Commit()
		return nil
	}

	incByShortCode, maxTSByShortCode := aggregateBatch(batch)
	if len(incByShortCode) == 0 {
		session.MarkMessage(msg, "")
		session.Commit()
		return nil
	}

	shortCodes := make([]string, 0, len(incByShortCode))
	for sc := range incByShortCode {
		shortCodes = append(shortCodes, sc)
	}

	deleted, err := loadDeletedShortCodes(session.Context(), runtime.db, shortCodes)
	if err != nil {
		metrics.ConsumerDBTxErrorsTotal.Inc()
		return err
	}
	for sc := range deleted {
		delete(incByShortCode, sc)
		delete(maxTSByShortCode, sc)
	}
	if len(incByShortCode) == 0 {
		session.MarkMessage(msg, "")
		session.Commit()
		return nil
	}

	appliedShortCodes := make([]string, 0, len(incByShortCode))
	for sc := range incByShortCode {
		appliedShortCodes = append(appliedShortCodes, sc)
	}

	applied, replay, err := applyInTx(
		session.Context(),
		runtime.db,
		runtime.cfg.consumerGroup,
		runtime.cfg.topic,
		uint32(msg.Partition),
		uint64(msg.Offset),
		incByShortCode,
		maxTSByShortCode,
	)
	if err != nil {
		metrics.ConsumerDBTxErrorsTotal.Inc()
		return fmt.Errorf("apply in tx: %w", err)
	}
	if replay {
		metrics.ConsumerReplaySkippedTotal.Inc()
	}

	session.MarkMessage(msg, "")
	session.Commit()

	if applied {
		if err := applyCountsToRedisBestEffort(session.Context(), runtime.db, runtime.countCache, appliedShortCodes); err != nil {
			metrics.ConsumerRedisApplyErrorsTotal.Inc()
			l.Warn("failed to apply counts to redis", zap.Error(err))
		}
	}
	return nil
}

func aggregateBatch(batch *count.Batch) (map[string]uint64, map[string]uint64) {
	incByShortCode := map[string]uint64{}
	maxTSByShortCode := map[string]uint64{}
	if batch == nil {
		return incByShortCode, maxTSByShortCode
	}
	for _, ev := range batch.Events {
		if strings.TrimSpace(ev.ShortCode) == "" {
			continue
		}
		incByShortCode[ev.ShortCode]++
		if ev.TSMS > maxTSByShortCode[ev.ShortCode] {
			maxTSByShortCode[ev.ShortCode] = ev.TSMS
		}
	}
	return incByShortCode, maxTSByShortCode
}

func loadDeletedShortCodes(ctx context.Context, db *gorm.DB, shortCodes []string) (map[string]struct{}, error) {
	if len(shortCodes) == 0 {
		return map[string]struct{}{}, nil
	}
	var rows []mappingDeletedRow
	if err := db.WithContext(ctx).Select("short_code").Where("short_code IN ?", shortCodes).Find(&rows).Error; err != nil {
		return nil, err
	}
	out := make(map[string]struct{}, len(rows))
	for _, r := range rows {
		out[r.ShortCode] = struct{}{}
	}
	return out, nil
}

func applyInTx(
	ctx context.Context,
	db *gorm.DB,
	consumerGroup string,
	topic string,
	partitionID uint32,
	offset uint64,
	incByShortCode map[string]uint64,
	maxTSByShortCode map[string]uint64,
) (applied bool, replay bool, err error) {
	now := uint64(time.Now().UTC().UnixMilli())
	err = db.WithContext(ctx).Transaction(func(tx *gorm.DB) error {
		var prog progressRow
		pErr := tx.Clauses(clause.Locking{Strength: "UPDATE"}).
			Where("consumer_group = ? AND topic = ? AND partition_id = ?", consumerGroup, topic, partitionID).
			Take(&prog).Error
		if pErr != nil && !errors.Is(pErr, gorm.ErrRecordNotFound) {
			return pErr
		}
		if pErr == nil && offset <= prog.LastAppliedOffset {
			replay = true
			applied = false
			return nil
		}

		// Lock mapping rows to serialize with /delete, preventing "resurrection" by late events.
		// This is a best-effort guard: if a mapping is already gone, we skip applying counts
		// but still advance progress to avoid partition stalls.
		shortCodes := make([]string, 0, len(incByShortCode))
		for sc := range incByShortCode {
			shortCodes = append(shortCodes, sc)
		}
		var active []mappingActiveRow
		if err := tx.Clauses(clause.Locking{Strength: "UPDATE"}).
			Select("short_code").
			Where("short_code IN ?", shortCodes).
			Find(&active).Error; err != nil {
			return err
		}
		activeSet := make(map[string]struct{}, len(active))
		for _, r := range active {
			activeSet[r.ShortCode] = struct{}{}
		}
		for sc := range incByShortCode {
			if _, ok := activeSet[sc]; ok {
				continue
			}
			delete(incByShortCode, sc)
			delete(maxTSByShortCode, sc)
		}

		for sc, inc := range incByShortCode {
			maxTS := maxTSByShortCode[sc]
			// SQL: INSERT ... ON DUPLICATE KEY UPDATE click_count += inc, updated_at = GREATEST(updated_at, maxTS), version++
			sql := `
INSERT INTO surl_count (short_code, click_count, version, created_at, updated_at)
VALUES (?, ?, 1, ?, ?)
ON DUPLICATE KEY UPDATE
  click_count = click_count + VALUES(click_count),
  updated_at = GREATEST(updated_at, VALUES(updated_at)),
  version = version + 1
`
			if err := tx.Exec(sql, sc, inc, now, maxTS).Error; err != nil {
				return err
			}
		}

		if errors.Is(pErr, gorm.ErrRecordNotFound) {
			newProg := progressRow{
				ConsumerGroup:     consumerGroup,
				Topic:             topic,
				PartitionID:       partitionID,
				LastAppliedOffset: offset,
				Version:           1,
				CreatedAt:         now,
				UpdatedAt:         now,
			}
			if err := tx.Create(&newProg).Error; err != nil {
				return err
			}
		} else {
			updates := map[string]any{
				"last_applied_offset": offset,
				"updated_at":          now,
				"version":             gorm.Expr("version + 1"),
			}
			if err := tx.Model(&progressRow{}).Where("id = ?", prog.ID).Updates(updates).Error; err != nil {
				return err
			}
		}

		applied = true
		return nil
	})
	return applied, replay, err
}

func applyCountsToRedisBestEffort(ctx context.Context, db *gorm.DB, c cache.CountCache, shortCodes []string) error {
	if c == nil || len(shortCodes) == 0 {
		return nil
	}
	var rows []surlCountRow
	if err := db.WithContext(ctx).Where("short_code IN ?", shortCodes).Find(&rows).Error; err != nil {
		return err
	}
	var firstErr error
	for _, r := range rows {
		if err := c.SetCount(ctx, r.ShortCode, r.ClickCount, r.UpdatedAt); err != nil && firstErr == nil {
			firstErr = err
		}
	}
	return firstErr
}
