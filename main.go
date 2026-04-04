package main

import (
	"context"
	"fmt"
	"net/http"
	"os"
	"strconv"
	"strings"
	"time"

	"connectrpc.com/connect"
	"github.com/IBM/sarama"
	"github.com/tsumida/lunaship/infra"
	"github.com/tsumida/lunaship/interceptor"
	"github.com/tsumida/lunaship/log"
	"github.com/tsumida/lunaship/module"
	lunamysql "github.com/tsumida/lunaship/mysql"
	"github.com/tsumida/lunaship/service"
	"github.com/tsumida/lunaship/utils"
	"github.com/tsumida/surl/gen/surlv1/surlv1connect"
	"github.com/tsumida/surl/internal/surl/app"
	"github.com/tsumida/surl/internal/surl/cache"
	"github.com/tsumida/surl/internal/surl/count"
	"github.com/tsumida/surl/internal/surl/ready"
	"github.com/tsumida/surl/internal/surl/store"
	"github.com/tsumida/surl/internal/surl/transport"
	"go.uber.org/zap"
)

func main() {
	if os.Getenv("LOG_FILE") == "" {
		_ = os.Setenv("LOG_FILE", "./tmp/log.log")
	}
	if os.Getenv("ERR_FILE") == "" {
		_ = os.Setenv("ERR_FILE", "./tmp/err.log")
	}
	if os.Getenv("APP_CONFIG_PATH") == "" {
		_ = os.Setenv("APP_CONFIG_PATH", "./config/app-surl.toml")
	}

	bindAddr := utils.StrOrDefault(os.Getenv("BIND_ADDR"), ":8080")

	ready.Set(false)

	var appService *app.Service
	var rootHandler http.Handler
	bootstrap := func(_ context.Context) error {
		db := lunamysql.GlobalMySQL()
		if db == nil {
			return fmt.Errorf("mysql not initialized")
		}

		repo := store.NewMySQLRepository(db)
		redisCache := cache.NewRedisCache()
		appService = app.NewService(repo, redisCache)
		appService.SetConfig(loadAppConfigFromEnv())
		appService.SetReqDeduper(redisCache)
		appService.SetRuntimeCleaner(redisCache)

		kafkaBrokers := strings.TrimSpace(os.Getenv("KAFKA_BROKERS"))
		if kafkaBrokers != "" {
			topic := utils.StrOrDefault(os.Getenv("KAFKA_COUNT_TOPIC"), "surl-count-event")
			kafkaCfg := sarama.NewConfig()
			batcher, err := count.NewKafkaBatcher(kafkaBrokers, kafkaCfg, topic)
			if err != nil {
				log.GlobalLog().Warn("failed to init kafka producer; /map will be lossy", zap.Error(err))
			} else {
				appService.SetClickPublisher(batcher)
			}
		}

		rpcPath, rpcHandler := transport.NewConnectHandler(
			appService,
			connect.WithRecover(infra.RecoverFn),
			connect.WithInterceptors(
				interceptor.NewMetricsInterceptor(),
				interceptor.NewTraceInterceptor(),
				interceptor.NewLoggerInterceptor(),
			),
		)

		client := surlv1connect.NewSurlServiceClient(
			http.DefaultClient,
			localBaseURL(bindAddr),
			connect.WithInterceptors(interceptor.NewTraceClientInterceptor()),
		)

		rootHandler = transport.NewRootHandler(rpcPath, rpcHandler, client)
		ready.Set(true)
		return nil
	}

	s := service.Service{
		Path:           "/",
		BindingAddress: bindAddr,
		Handler: http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
			if rootHandler == nil {
				w.WriteHeader(http.StatusServiceUnavailable)
				return
			}
			rootHandler.ServeHTTP(w, r)
		}),
	}

	s.Run(
		context.Background(),
		module.NewModuleWrapper(
			"app",
			"Initialize surl application services",
			bootstrap,
			"log",
			"redis",
			"mysql",
			"tracing",
		),
	)
}

func loadAppConfigFromEnv() app.Config {
	cfg := app.DefaultConfig()
	parse := func(key string, dst *time.Duration) {
		raw := strings.TrimSpace(os.Getenv(key))
		if raw == "" {
			return
		}
		d, err := time.ParseDuration(raw)
		if err != nil {
			log.GlobalLog().Warn("invalid duration env, using default", zap.String("key", key), zap.String("value", raw), zap.Error(err))
			return
		}
		*dst = d
	}
	parseInt := func(key string, dst *int) {
		raw := strings.TrimSpace(os.Getenv(key))
		if raw == "" {
			return
		}
		v, err := strconv.Atoi(raw)
		if err != nil {
			log.GlobalLog().Warn("invalid int env, using default", zap.String("key", key), zap.String("value", raw), zap.Error(err))
			return
		}
		*dst = v
	}

	parse("SURL_POSITIVE_CACHE_TTL", &cfg.PositiveCacheTTL)
	parse("SURL_NEGATIVE_BASE_TTL", &cfg.NegativeBaseTTL)
	parse("SURL_NEGATIVE_MAX_JITTER", &cfg.NegativeMaxJitter)
	parse("SURL_REQ_DEDUP_TTL", &cfg.ReqDedupTTL)
	parseInt("SURL_CREATE_BATCH_SIZE", &cfg.CreateBatchSize)
	parse("SURL_CREATE_BATCH_FLUSH", &cfg.CreateBatchFlush)
	return cfg
}

func localBaseURL(bindAddr string) string {
	bindAddr = strings.TrimSpace(bindAddr)
	if bindAddr == "" {
		return "http://127.0.0.1:8080"
	}
	if strings.HasPrefix(bindAddr, "http://") || strings.HasPrefix(bindAddr, "https://") {
		return strings.TrimRight(bindAddr, "/")
	}
	if strings.HasPrefix(bindAddr, ":") {
		return "http://127.0.0.1" + bindAddr
	}
	if strings.HasPrefix(bindAddr, "0.0.0.0:") {
		return "http://127.0.0.1:" + strings.TrimPrefix(bindAddr, "0.0.0.0:")
	}
	if strings.Contains(bindAddr, ":") {
		return "http://" + bindAddr
	}
	return "http://" + bindAddr + ":8080"
}
