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

const keyPrefix = "surl:url:"

type redisCache struct{}

func NewRedisCache() Cache {
	return &redisCache{}
}

func (c *redisCache) Get(ctx context.Context, shortCode string) (*Entry, bool, error) {
	cli := lunaredis.GlobalRedis()
	if cli == nil {
		return nil, false, nil
	}

	val, err := cli.Get(ctx, cacheKey(shortCode)).Result()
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
	if entry.Mapping != nil {
		entry.Mapping = entry.Mapping.Clone()
	}
	return entry, true, nil
}

func (c *redisCache) SetMapping(ctx context.Context, shortCode string, mapping *domain.Mapping, ttl time.Duration) error {
	cli := lunaredis.GlobalRedis()
	if cli == nil {
		return nil
	}
	entry := &Entry{Dummy: false, Mapping: mapping.Clone()}
	payload, err := json.Marshal(entry)
	if err != nil {
		return err
	}
	return cli.Set(ctx, cacheKey(shortCode), payload, ttl).Err()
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
	return cli.Set(ctx, cacheKey(shortCode), payload, ttl).Err()
}

func (c *redisCache) Delete(ctx context.Context, shortCode string) error {
	cli := lunaredis.GlobalRedis()
	if cli == nil {
		return nil
	}
	return cli.Del(ctx, cacheKey(shortCode)).Err()
}

func cacheKey(shortCode string) string {
	return fmt.Sprintf("%s%s", keyPrefix, shortCode)
}

func isRedisNil(err error) bool {
	return err == redis.Nil
}
