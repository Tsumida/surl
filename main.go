package main

import (
	"context"
	"fmt"
	"net/http"
	"os"
	"strings"
	"time"

	"connectrpc.com/connect"
	"github.com/IBM/sarama"
	"github.com/tsumida/lunaship/infra"
	"github.com/tsumida/lunaship/interceptor"
	"github.com/tsumida/lunaship/log"
	lunamysql "github.com/tsumida/lunaship/mysql"
	lunaredis "github.com/tsumida/lunaship/redis"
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
	"gorm.io/gorm"
)

func main() {
	if os.Getenv("LOG_FILE") == "" {
		_ = os.Setenv("LOG_FILE", "./tmp/log.log")
	}
	if os.Getenv("ERR_FILE") == "" {
		_ = os.Setenv("ERR_FILE", "./tmp/err.log")
	}

	bindAddr := utils.StrOrDefault(os.Getenv("BIND_ADDR"), ":8080")
	mysqlConf := lunamysql.LoadMySQLConfFromEnv(false)
	redisConf := lunaredis.LoadRedisConfigFromEnv()

	ready.Set(false)

	var appService *app.Service
	var rootHandler http.Handler
	bootstrap := func() error {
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

	s.RunAfterInit(context.Background(), 10*time.Second,
		func() error {
			infra.InitMetricAsync(infra.PROMETHEUS_LISTEN_ADDR)
			return nil
		},
		func() error {
			// todo: PProf
			return infra.InitGopprof(":6060")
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

	parse("SURL_POSITIVE_CACHE_TTL", &cfg.PositiveCacheTTL)
	parse("SURL_NEGATIVE_BASE_TTL", &cfg.NegativeBaseTTL)
	parse("SURL_NEGATIVE_MAX_JITTER", &cfg.NegativeMaxJitter)
	parse("SURL_REQ_DEDUP_TTL", &cfg.ReqDedupTTL)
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
