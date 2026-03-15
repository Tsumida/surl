//go:build integration

package integration

import (
	"context"
	"database/sql"
	"encoding/json"
	"fmt"
	"io"
	"net/http"
	"os"
	"strings"
	"testing"
	"time"

	"connectrpc.com/connect"
	"github.com/redis/go-redis/v9"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
	surlv1 "github.com/tsumida/surl/gen/surlv1"
	"github.com/tsumida/surl/gen/surlv1/surlv1connect"
	_ "gorm.io/driver/mysql"
)

const (
	defaultBaseURL   = "http://127.0.0.1:8080"
	defaultMySQLDSN  = "root:helloworld@tcp(127.0.0.1:3306)/surl?charset=utf8mb4&parseTime=true&loc=UTC"
	defaultRedisAddr = "127.0.0.1:6379"
)

type itEnv struct {
	baseURL string
	db      *sql.DB
	redis   *redis.Client
	client  surlv1connect.SurlServiceClient
	http    *http.Client
}

type redisCountEntry struct {
	Count uint64 `json:"count"`
	TSMS  uint64 `json:"ts_ms"`
}

func TestLifecycleIntegration(t *testing.T) {
	// Description: mapping lifecycle should be reflected consistently in API, MySQL and Redis runtime keys.
	// Procedure: create -> map -> disable -> enable -> delete, then verify deleted history and Redis cleanup.
	// Expectation: map behavior follows status changes, mapping is removed from active table, history exists, runtime keys are gone.
	env := mustInitEnv(t)

	mapping := mustCreateMapping(t, env, "https://example.com/lifecycle")

	status, location := mustMap(t, env, mapping.ShortCode, "it-lifecycle-1")
	assert.Equal(t, http.StatusFound, status)
	assert.Equal(t, "https://example.com/lifecycle", location)

	_, err := env.client.Disable(context.Background(), connect.NewRequest(&surlv1.DisableReq{Id: mapping.Id}))
	require.NoError(t, err)

	status, _ = mustMap(t, env, mapping.ShortCode, "it-lifecycle-2")
	assert.Equal(t, http.StatusNotFound, status)

	_, err = env.client.Enable(context.Background(), connect.NewRequest(&surlv1.EnableReq{Id: mapping.Id}))
	require.NoError(t, err)

	status, location = mustMap(t, env, mapping.ShortCode, "it-lifecycle-3")
	assert.Equal(t, http.StatusFound, status)
	assert.Equal(t, "https://example.com/lifecycle", location)

	_, err = env.client.Delete(context.Background(), connect.NewRequest(&surlv1.DeleteReq{Id: mapping.Id}))
	require.NoError(t, err)

	status, _ = mustMap(t, env, mapping.ShortCode, "it-lifecycle-4")
	assert.Equal(t, http.StatusNotFound, status)

	require.Eventually(t, func() bool {
		return mappingActiveRowCount(t, env, mapping.ShortCode) == 0
	}, 10*time.Second, 200*time.Millisecond)

	deletedCount := mappingDeletedRowCount(t, env, mapping.Id, mapping.ShortCode)
	assert.Equal(t, 1, deletedCount)

	mapExists, err := env.redis.Exists(context.Background(), fmt.Sprintf("surl:map:%s", mapping.ShortCode)).Result()
	require.NoError(t, err)
	assert.Equal(t, int64(0), mapExists)

	countExists, err := env.redis.Exists(context.Background(), fmt.Sprintf("surl:count:%s", mapping.ShortCode)).Result()
	require.NoError(t, err)
	assert.Equal(t, int64(0), countExists)
}

func TestCountConsistencyIntegration(t *testing.T) {
	// Description: click count should be eventually consistent and req_id dedupe should prevent double counting.
	// Procedure: send 1000 unique req_id map requests, wait for consumer apply, then replay same req_ids.
	// Expectation: MySQL/Redis count becomes 1000 and stays 1000 after duplicate replay.
	env := mustInitEnv(t)

	mapping := mustCreateMapping(t, env, "https://example.com/consistency")

	reqIDs := make([]string, 0, 1000)
	for i := 0; i < 1000; i++ {
		reqID := fmt.Sprintf("it-consistency-%04d", i)
		reqIDs = append(reqIDs, reqID)
		status, location := mustMap(t, env, mapping.ShortCode, reqID)
		require.Equal(t, http.StatusFound, status)
		require.Equal(t, "https://example.com/consistency", location)
	}

	require.Eventually(t, func() bool {
		dbCount := dbClickCountByShortCode(t, env, mapping.ShortCode)
		redisCount := redisClickCountByShortCode(t, env, mapping.ShortCode)
		return dbCount == 1000 && redisCount == 1000
	}, 40*time.Second, 250*time.Millisecond)

	for _, reqID := range reqIDs {
		status, _ := mustMap(t, env, mapping.ShortCode, reqID)
		require.Equal(t, http.StatusFound, status)
	}

	require.Eventually(t, func() bool {
		dbCount := dbClickCountByShortCode(t, env, mapping.ShortCode)
		redisCount := redisClickCountByShortCode(t, env, mapping.ShortCode)
		return dbCount == 1000 && redisCount == 1000
	}, 20*time.Second, 250*time.Millisecond)
}

func mustInitEnv(t *testing.T) *itEnv {
	t.Helper()

	baseURL := strings.TrimRight(envOrDefault("SURL_IT_BASE_URL", defaultBaseURL), "/")
	dsn := envOrDefault("SURL_IT_MYSQL_DSN", defaultMySQLDSN)
	redisAddr := envOrDefault("SURL_IT_REDIS_ADDR", defaultRedisAddr)

	db, err := sql.Open("mysql", dsn)
	require.NoError(t, err)
	t.Cleanup(func() { _ = db.Close() })

	rdb := redis.NewClient(&redis.Options{Addr: redisAddr})
	t.Cleanup(func() { _ = rdb.Close() })

	httpClient := &http.Client{
		Timeout: 5 * time.Second,
		CheckRedirect: func(_ *http.Request, _ []*http.Request) error {
			return http.ErrUseLastResponse
		},
	}

	env := &itEnv{
		baseURL: baseURL,
		db:      db,
		redis:   rdb,
		client:  surlv1connect.NewSurlServiceClient(http.DefaultClient, baseURL),
		http:    httpClient,
	}

	require.Eventually(t, func() bool {
		return healthOK(t, env)
	}, 25*time.Second, 250*time.Millisecond)

	return env
}

func mustCreateMapping(t *testing.T, env *itEnv, longURL string) *surlv1.UrlMapping {
	t.Helper()

	rsp, err := env.client.Create(context.Background(), connect.NewRequest(&surlv1.CreateReq{
		LongUrl:  longURL,
		ExpireAt: 0,
	}))
	require.NoError(t, err)
	require.NotNil(t, rsp.Msg.GetMapping())
	require.NotEmpty(t, rsp.Msg.GetMapping().GetShortCode())
	require.NotZero(t, rsp.Msg.GetMapping().GetId())
	return rsp.Msg.GetMapping()
}

func mustMap(t *testing.T, env *itEnv, shortCode string, reqID string) (statusCode int, location string) {
	t.Helper()

	req, err := http.NewRequest(http.MethodGet, fmt.Sprintf("%s/%s", env.baseURL, shortCode), nil)
	require.NoError(t, err)
	req.Header.Set("X-Request-Id", reqID)

	resp, err := env.http.Do(req)
	require.NoError(t, err)
	defer func() { _ = resp.Body.Close() }()
	_, _ = io.Copy(io.Discard, resp.Body)

	return resp.StatusCode, resp.Header.Get("Location")
}

func healthOK(t *testing.T, env *itEnv) bool {
	t.Helper()

	req, err := http.NewRequest(http.MethodGet, env.baseURL+"/health", nil)
	if err != nil {
		return false
	}
	resp, err := env.http.Do(req)
	if err != nil {
		return false
	}
	defer func() { _ = resp.Body.Close() }()
	return resp.StatusCode == http.StatusOK
}

func dbClickCountByShortCode(t *testing.T, env *itEnv, shortCode string) uint64 {
	t.Helper()

	var count uint64
	err := env.db.QueryRow("SELECT click_count FROM surl_count WHERE short_code = ?", shortCode).Scan(&count)
	if err == sql.ErrNoRows {
		return 0
	}
	require.NoError(t, err)
	return count
}

func redisClickCountByShortCode(t *testing.T, env *itEnv, shortCode string) uint64 {
	t.Helper()

	raw, err := env.redis.Get(context.Background(), fmt.Sprintf("surl:count:%s", shortCode)).Result()
	if err == redis.Nil {
		return 0
	}
	require.NoError(t, err)

	var payload redisCountEntry
	require.NoError(t, json.Unmarshal([]byte(raw), &payload))
	return payload.Count
}

func mappingActiveRowCount(t *testing.T, env *itEnv, shortCode string) int {
	t.Helper()

	var cnt int
	err := env.db.QueryRow("SELECT COUNT(1) FROM mapping WHERE short_code = ?", shortCode).Scan(&cnt)
	require.NoError(t, err)
	return cnt
}

func mappingDeletedRowCount(t *testing.T, env *itEnv, originID uint64, shortCode string) int {
	t.Helper()

	var cnt int
	err := env.db.QueryRow("SELECT COUNT(1) FROM mapping_deleted WHERE origin_id = ? AND short_code = ?", originID, shortCode).Scan(&cnt)
	require.NoError(t, err)
	return cnt
}

func envOrDefault(k string, d string) string {
	if v := strings.TrimSpace(os.Getenv(k)); v != "" {
		return v
	}
	return d
}
