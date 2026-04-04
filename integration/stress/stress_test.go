package stress

import (
	"context"
	"database/sql"
	"errors"
	"fmt"
	"io"
	"net"
	"net/http"
	"net/url"
	"os"
	"strconv"
	"strings"
	"sync/atomic"
	"syscall"
	"testing"
	"time"

	"connectrpc.com/connect"
	"github.com/cespare/xxhash/v2"
	"github.com/stretchr/testify/require"
	surlv1 "github.com/tsumida/surl/gen/surlv1"
	"github.com/tsumida/surl/gen/surlv1/surlv1connect"
	"github.com/tsumida/surl/internal/surl/bizerr"
	"golang.org/x/sync/errgroup"
	_ "gorm.io/driver/mysql"
)

const (
	defaultTmpBaseURL           = "http://surl.test.tinyinfra.dev"
	defaultTmpMySQLDSN          = "root:helloworld@tcp(192.168.0.120:3306)/surl?charset=utf8mb4&parseTime=true&loc=UTC"
	defaultTmpCreateTotal       = 100000
	defaultTmpCreateConcurrency = 256
	defaultTmpMapConcurrency    = 256
	defaultTmpRedirectSamples   = 1
	defaultTmpRequestTimeout    = 10 * time.Second
	defaultTmpOverallTimeout    = 15 * time.Minute
	defaultTmpCreateRetries     = 6
	maxTmpCreateTotal           = 100000
)

type perfConfig struct {
	BaseURL           string
	MySQLDSN          string
	CreateTotal       int
	CreateConcurrency int
	MapConcurrency    int
	RedirectSamples   int
	RunID             string
	Seed              int64
	RequestTimeout    time.Duration
	OverallTimeout    time.Duration
	CreateRetries     int
}

type perfEnv struct {
	baseURL        string
	db             *sql.DB
	createClient   surlv1connect.SurlServiceClient
	redirectClient *http.Client
	healthClient   *http.Client
}

type mappingRecord struct {
	ShortCode string
	LongURL   string
}

type ensuredMappingDataset struct {
	results             []mappingRecord
	expectedByShortCode map[string]string
	createdCount        int
	reusedCount         int
	createDuration      time.Duration
}

func TestBulkCreateMappings(t *testing.T) {
	// Description: bulk create mappings against the deployed service.
	// Procedure: create or reuse deterministic Baidu mappings with bounded concurrency.
	// Expectation: every create call returns or resolves to the deterministic short code for the long URL.
	cfg := loadPerfConfig(t)
	env := mustInitPerfEnv(t, cfg)

	ctx, cancel := context.WithTimeout(context.Background(), cfg.OverallTimeout)
	defer cancel()

	dataset := mustEnsureMappings(t, ctx, cfg, env)
	t.Logf(
		"bulk create finished: total=%d created=%d reused=%d concurrency=%d duration=%s throughput=%.2f req/s",
		cfg.CreateTotal,
		dataset.createdCount,
		dataset.reusedCount,
		cfg.CreateConcurrency,
		dataset.createDuration,
		float64(cfg.CreateTotal)/dataset.createDuration.Seconds(),
	)
	require.Len(t, dataset.results, cfg.CreateTotal)
	require.Len(t, dataset.expectedByShortCode, cfg.CreateTotal)
}

func TestConcurrentMap(t *testing.T) {
	// Description: verify redirect correctness and measure redirect throughput for active mappings already stored in MySQL.
	// Procedure: load working mappings from MySQL, then GET /{short_code} with bounded concurrency and compare the location header.
	// Expectation: every active mapping returns 302 and redirects to the stored long_url.
	cfg := loadPerfConfig(t)
	env := mustInitPerfEnv(t, cfg)

	ctx, cancel := context.WithTimeout(context.Background(), cfg.OverallTimeout)
	defer cancel()

	mappings := mustLoadWorkingMappings(t, ctx, env.db)

	var completed atomic.Int64
	peakQPS, stopSampler := startQPSSampler(&completed)
	defer stopSampler()

	startedAt := time.Now()
	g, gctx := errgroup.WithContext(ctx)
	g.SetLimit(cfg.MapConcurrency)

	for _, mapping := range mappings {
		mapping := mapping
		g.Go(func() error {
			statusCode, location, err := fetchRedirect(gctx, env, mapping.ShortCode, "tmp-map-"+mapping.ShortCode)
			if err != nil {
				return fmt.Errorf("fetch redirect for short_code=%s: %w", mapping.ShortCode, err)
			}
			if statusCode != http.StatusFound {
				return fmt.Errorf("unexpected status for short_code=%s: expected=%d actual=%d", mapping.ShortCode, http.StatusFound, statusCode)
			}
			if !sameLocationSemantics(location, mapping.LongURL) {
				return fmt.Errorf("unexpected location for short_code=%s: expected=%s actual=%s", mapping.ShortCode, mapping.LongURL, location)
			}

			completed.Add(1)
			return nil
		})
	}

	require.NoError(t, g.Wait())
	duration := time.Since(startedAt)
	t.Logf(
		"concurrent map finished: total=%d concurrency=%d duration=%s throughput=%.2f req/s peak_qps=%d",
		len(mappings),
		cfg.MapConcurrency,
		duration,
		float64(len(mappings))/duration.Seconds(),
		peakQPS(),
	)
}

func loadPerfConfig(t *testing.T) perfConfig {
	t.Helper()

	cfg := perfConfig{
		BaseURL:           strings.TrimRight(envOrDefault("SURL_TMP_BASE_URL", defaultTmpBaseURL), "/"),
		MySQLDSN:          envOrDefault("SURL_TMP_MYSQL_DSN", defaultTmpMySQLDSN),
		CreateTotal:       envIntOrDefault(t, "SURL_TMP_CREATE_TOTAL", defaultTmpCreateTotal),
		CreateConcurrency: envIntOrDefault(t, "SURL_TMP_CREATE_CONCURRENCY", defaultTmpCreateConcurrency),
		MapConcurrency:    envIntOrDefault(t, "SURL_TMP_MAP_CONCURRENCY", defaultTmpMapConcurrency),
		RedirectSamples:   envIntOrDefault(t, "SURL_TMP_REDIRECT_SAMPLES", defaultTmpRedirectSamples),
		RunID:             strings.TrimSpace(os.Getenv("SURL_TMP_RUN_ID")),
		Seed:              envInt64OrDefault(t, "SURL_TMP_RANDOM_SEED", time.Now().UnixNano()),
		RequestTimeout:    defaultTmpRequestTimeout,
		OverallTimeout:    defaultTmpOverallTimeout,
		CreateRetries:     envIntOrDefault(t, "SURL_TMP_CREATE_RETRIES", defaultTmpCreateRetries),
	}

	require.NotEmpty(t, cfg.BaseURL, "SURL_TMP_BASE_URL must not be empty")
	require.NotEmpty(t, cfg.MySQLDSN, "SURL_TMP_MYSQL_DSN must not be empty")
	require.Positive(t, cfg.CreateTotal, "SURL_TMP_CREATE_TOTAL must be positive")
	require.LessOrEqual(t, cfg.CreateTotal, maxTmpCreateTotal, "SURL_TMP_CREATE_TOTAL must be <= %d", maxTmpCreateTotal)
	require.Positive(t, cfg.CreateConcurrency, "SURL_TMP_CREATE_CONCURRENCY must be positive")
	require.Positive(t, cfg.MapConcurrency, "SURL_TMP_MAP_CONCURRENCY must be positive")
	require.Positive(t, cfg.RedirectSamples, "SURL_TMP_REDIRECT_SAMPLES must be positive")
	require.Positive(t, cfg.CreateRetries, "SURL_TMP_CREATE_RETRIES must be positive")

	return cfg
}

func mustInitPerfEnv(t *testing.T, cfg perfConfig) *perfEnv {
	t.Helper()

	baseTransport := http.DefaultTransport.(*http.Transport).Clone()
	baseTransport.MaxIdleConns = cfg.CreateConcurrency * 4
	baseTransport.MaxIdleConnsPerHost = cfg.CreateConcurrency * 2
	baseTransport.MaxConnsPerHost = cfg.CreateConcurrency * 2
	baseTransport.IdleConnTimeout = 90 * time.Second
	baseTransport.DialContext = (&net.Dialer{
		Timeout:   5 * time.Second,
		KeepAlive: 30 * time.Second,
	}).DialContext

	createHTTPClient := &http.Client{
		Timeout:   cfg.RequestTimeout,
		Transport: baseTransport,
	}
	redirectTransport := baseTransport.Clone()
	redirectHTTPClient := &http.Client{
		Timeout:   cfg.RequestTimeout,
		Transport: redirectTransport,
		CheckRedirect: func(_ *http.Request, _ []*http.Request) error {
			return http.ErrUseLastResponse
		},
	}
	healthTransport := baseTransport.Clone()
	healthHTTPClient := &http.Client{
		Timeout:   cfg.RequestTimeout,
		Transport: healthTransport,
	}
	db, err := sql.Open("mysql", cfg.MySQLDSN)
	require.NoError(t, err)
	db.SetMaxOpenConns(cfg.MapConcurrency + 4)
	db.SetMaxIdleConns(cfg.MapConcurrency + 4)
	db.SetConnMaxLifetime(5 * time.Minute)
	t.Cleanup(func() { _ = db.Close() })
	require.Eventually(t, func() bool {
		pingCtx, cancel := context.WithTimeout(context.Background(), time.Second)
		defer cancel()
		return db.PingContext(pingCtx) == nil
	}, 20*time.Second, 250*time.Millisecond)

	env := &perfEnv{
		baseURL:        cfg.BaseURL,
		db:             db,
		createClient:   surlv1connect.NewSurlServiceClient(createHTTPClient, cfg.BaseURL),
		redirectClient: redirectHTTPClient,
		healthClient:   healthHTTPClient,
	}

	return env
}

func mustEnsureMappings(t *testing.T, ctx context.Context, cfg perfConfig, env *perfEnv) ensuredMappingDataset {
	t.Helper()

	results := make([]mappingRecord, cfg.CreateTotal)
	var createdCount atomic.Int64
	var reusedCount atomic.Int64
	startedAt := time.Now()

	g, gctx := errgroup.WithContext(ctx)
	g.SetLimit(cfg.CreateConcurrency)

	for i := 0; i < cfg.CreateTotal; i++ {
		index := i
		g.Go(func() error {
			longURL := buildLongURL(index, cfg.RunID)
			shortCode, created, err := createOrReuseMappingWithRetry(gctx, env, longURL, cfg.CreateRetries)
			if err != nil {
				return fmt.Errorf("ensure mapping %d: %w", index, err)
			}

			results[index] = mappingRecord{
				ShortCode: shortCode,
				LongURL:   longURL,
			}
			if created {
				createdCount.Add(1)
			} else {
				reusedCount.Add(1)
			}
			return nil
		})
	}

	require.NoError(t, g.Wait())

	expectedByShortCode := make(map[string]string, len(results))
	for _, result := range results {
		require.NotEmpty(t, result.ShortCode)
		require.NotEmpty(t, result.LongURL)
		expectedByShortCode[result.ShortCode] = result.LongURL
	}

	return ensuredMappingDataset{
		results:             results,
		expectedByShortCode: expectedByShortCode,
		createdCount:        int(createdCount.Load()),
		reusedCount:         int(reusedCount.Load()),
		createDuration:      time.Since(startedAt),
	}
}

func mustLoadWorkingMappings(t *testing.T, ctx context.Context, db *sql.DB) []mappingRecord {
	t.Helper()

	rows, err := db.QueryContext(ctx, `
		SELECT short_code, long_url
		FROM mapping
		WHERE status = 1
		ORDER BY id ASC
	`)
	require.NoError(t, err)
	defer func() { _ = rows.Close() }()

	mappings := make([]mappingRecord, 0, 1024)
	for rows.Next() {
		var mapping mappingRecord
		require.NoError(t, rows.Scan(&mapping.ShortCode, &mapping.LongURL))
		mappings = append(mappings, mapping)
	}
	require.NoError(t, rows.Err())
	require.NotEmpty(t, mappings, "no active mappings found in MySQL")

	return mappings
}

func createOrReuseMapping(ctx context.Context, env *perfEnv, longURL string) (string, bool, error) {
	expectedShortCode := deterministicShortCode(longURL)

	resp, err := env.createClient.Create(ctx, connect.NewRequest(&surlv1.CreateReq{
		LongUrl:  longURL,
		ExpireAt: 0,
	}))
	if err == nil {
		if resp.Msg == nil || resp.Msg.GetMapping() == nil {
			return "", false, fmt.Errorf("create returned empty mapping")
		}
		actualShortCode := resp.Msg.GetMapping().GetShortCode()
		if actualShortCode == "" {
			return "", false, fmt.Errorf("create returned empty short_code")
		}
		if actualShortCode != expectedShortCode {
			return "", false, fmt.Errorf("unexpected short_code: expected=%s actual=%s", expectedShortCode, actualShortCode)
		}
		return actualShortCode, true, nil
	}

	var connectErr *connect.Error
	if errors.As(err, &connectErr) && (connectErr.Code() == connect.CodeAborted || bizerr.ExtractBizCode(err) == bizerr.CodeConflict) {
		return expectedShortCode, false, nil
	}

	return "", false, err
}

func createOrReuseMappingWithRetry(ctx context.Context, env *perfEnv, longURL string, maxRetries int) (string, bool, error) {
	var lastErr error
	for attempt := 1; attempt <= maxRetries; attempt++ {
		shortCode, created, err := createOrReuseMapping(ctx, env, longURL)
		if err == nil {
			return shortCode, created, nil
		}

		lastErr = err
		if !isRetryableCreateErr(err) || attempt == maxRetries {
			break
		}

		backoff := time.Duration(attempt*50) * time.Millisecond
		select {
		case <-ctx.Done():
			return "", false, ctx.Err()
		case <-time.After(backoff):
		}
	}

	return "", false, lastErr
}

func isRetryableCreateErr(err error) bool {
	var connectErr *connect.Error
	if errors.As(err, &connectErr) {
		if connectErr.Code() == connect.CodeUnavailable || connectErr.Code() == connect.CodeDeadlineExceeded {
			return true
		}
	}

	var opErr *net.OpError
	if errors.As(err, &opErr) {
		if errors.Is(opErr.Err, syscall.EADDRNOTAVAIL) {
			return true
		}
	}

	if errors.Is(err, syscall.EADDRNOTAVAIL) || errors.Is(err, context.DeadlineExceeded) {
		return true
	}

	return false
}

func fetchRedirect(ctx context.Context, env *perfEnv, shortCode string, reqID string) (int, string, error) {
	url := fmt.Sprintf("%s/%s", env.baseURL, shortCode)
	req, err := http.NewRequestWithContext(ctx, http.MethodGet, url, nil)
	if err != nil {
		return 0, "", err
	}
	req.Header.Set("X-Request-Id", reqID)
	// fmt.Printf("req=%s\n", url)

	resp, err := env.redirectClient.Do(req)
	if err != nil {
		return 0, "", err
	}
	defer func() { _ = resp.Body.Close() }()
	_, _ = io.Copy(io.Discard, resp.Body)

	return resp.StatusCode, resp.Header.Get("Location"), nil
}

func startQPSSampler(completed *atomic.Int64) (func() int64, func()) {
	var peak atomic.Int64
	done := make(chan struct{})
	stopped := make(chan struct{})

	go func() {
		defer close(stopped)

		ticker := time.NewTicker(time.Second)
		defer ticker.Stop()

		var previous int64
		for {
			select {
			case <-ticker.C:
				current := completed.Load()
				updatePeak(&peak, current-previous)
				previous = current
			case <-done:
				current := completed.Load()
				updatePeak(&peak, current-previous)
				return
			}
		}
	}()

	return peak.Load, func() {
		close(done)
		<-stopped
	}
}

func updatePeak(peak *atomic.Int64, candidate int64) {
	for {
		current := peak.Load()
		if candidate <= current {
			return
		}
		if peak.CompareAndSwap(current, candidate) {
			return
		}
	}
}

func buildLongURL(i int, runID string) string {
	longURL := fmt.Sprintf("www.baidu.com?k%d=v%d", i, i)
	if strings.TrimSpace(runID) == "" {
		return longURL
	}
	return longURL + "&run_id=" + url.QueryEscape(runID)
}

func deterministicShortCode(longURL string) string {
	return fmt.Sprintf("%016X", xxhash.Sum64String(longURL)) // 补0
}

func sameLocationSemantics(actual string, expected string) bool {
	if actual == expected {
		return true
	}

	actualURL, actualErr := url.Parse(actual)
	expectedURL, expectedErr := url.Parse(expected)
	if actualErr != nil || expectedErr != nil {
		return false
	}

	actualPath := strings.TrimPrefix(actualURL.Path, "/")
	expectedPath := strings.TrimPrefix(expectedURL.Path, "/")
	if actualPath != expectedPath {
		return false
	}
	return actualURL.RawQuery == expectedURL.RawQuery
}

func envOrDefault(key string, defaultValue string) string {
	if value := strings.TrimSpace(os.Getenv(key)); value != "" {
		return value
	}
	return defaultValue
}

func envIntOrDefault(t *testing.T, key string, defaultValue int) int {
	t.Helper()

	raw := strings.TrimSpace(os.Getenv(key))
	if raw == "" {
		return defaultValue
	}

	value, err := strconv.Atoi(raw)
	require.NoError(t, err, "%s must be a valid integer", key)
	return value
}

func envInt64OrDefault(t *testing.T, key string, defaultValue int64) int64 {
	t.Helper()

	raw := strings.TrimSpace(os.Getenv(key))
	if raw == "" {
		return defaultValue
	}

	value, err := strconv.ParseInt(raw, 10, 64)
	require.NoError(t, err, "%s must be a valid int64", key)
	return value
}
