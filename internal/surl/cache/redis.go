package cache

import (
	"context"
	"encoding/json"
	"fmt"
	"time"

	redis "github.com/redis/go-redis/v9"
	lunaredis "github.com/tsumida/lunaship/redis"
	"github.com/tsumida/surl/internal/surl/domain"
)

const (
	mappingKeyPrefix  = "surl:map:"
	countKeyPrefix    = "surl:count:"
	reqDedupKeyPrefix = "surl:req_dedup:"
)

type redisCache struct{}

func NewRedisCache() *redisCache {
	return &redisCache{}
}

func (c *redisCache) Get(ctx context.Context, shortCode string) (*Entry, bool, error) {
	cli := lunaredis.GlobalRedis()
	if cli == nil {
		return nil, false, nil
	}

	val, err := cli.Get(ctx, mappingKey(shortCode)).Result()
	if err != nil {
		if isRedisNil(err) {
			return nil, false, nil
		}
		return nil, false, err
	}
	entry := &Entry{}
	if err := json.Unmarshal([]byte(val), entry); err != nil {
		return nil, false, err
	}
	return entry, true, nil
}

func (c *redisCache) SetMapping(ctx context.Context, shortCode string, mapping *domain.Mapping, ttl time.Duration) error {
	cli := lunaredis.GlobalRedis()
	if cli == nil {
		return nil
	}
	entry := &Entry{
		Dummy:     false,
		LongURL:   mapping.LongURL,
		Status:    uint8(mapping.Status),
		ExpireAt:  mapping.ExpireAt,
		UpdatedAt: mapping.UpdatedAt,
	}
	payload, err := json.Marshal(entry)
	if err != nil {
		return err
	}
	return cli.Set(ctx, mappingKey(shortCode), payload, ttl).Err()
}

func (c *redisCache) SetDummy(ctx context.Context, shortCode string, ttl time.Duration) error {
	cli := lunaredis.GlobalRedis()
	if cli == nil {
		return nil
	}
	payload, err := json.Marshal(&Entry{Dummy: true})
	if err != nil {
		return err
	}
	return cli.Set(ctx, mappingKey(shortCode), payload, ttl).Err()
}

func (c *redisCache) Delete(ctx context.Context, shortCode string) error {
	cli := lunaredis.GlobalRedis()
	if cli == nil {
		return nil
	}
	return cli.Del(ctx, mappingKey(shortCode)).Err()
}

func (c *redisCache) Mark(ctx context.Context, reqID string, ttl time.Duration) (bool, error) {
	cli := lunaredis.GlobalRedis()
	if cli == nil {
		return false, nil
	}
	ok, err := cli.SetNX(ctx, reqDedupKey(reqID), 1, ttl).Result()
	if err != nil {
		return false, err
	}
	return ok, nil
}

type countEntry struct {
	Count uint64 `json:"count"`
	TSMS  uint64 `json:"ts_ms"`
}

func (c *redisCache) SetCount(ctx context.Context, shortCode string, count uint64, tsMS uint64) error {
	cli := lunaredis.GlobalRedis()
	if cli == nil {
		return nil
	}
	payload, err := json.Marshal(&countEntry{Count: count, TSMS: tsMS})
	if err != nil {
		return err
	}
	// No TTL: derived cache can be rebuilt by preheat.
	return cli.Set(ctx, countKey(shortCode), payload, 0).Err()
}

func (c *redisCache) DeleteRuntime(ctx context.Context, shortCode string) error {
	cli := lunaredis.GlobalRedis()
	if cli == nil {
		return nil
	}
	return cli.Del(ctx, mappingKey(shortCode), countKey(shortCode)).Err()
}

func mappingKey(shortCode string) string {
	return fmt.Sprintf("%s%s", mappingKeyPrefix, shortCode)
}

func countKey(shortCode string) string {
	return fmt.Sprintf("%s%s", countKeyPrefix, shortCode)
}

func reqDedupKey(reqID string) string {
	return fmt.Sprintf("%s%s", reqDedupKeyPrefix, reqID)
}

func isRedisNil(err error) bool {
	return err == redis.Nil
}
