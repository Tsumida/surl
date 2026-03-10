package main

import (
	"context"
	"os"
	"time"

	"connectrpc.com/connect"
	"github.com/tsumida/lunaship/example/logs/gen/logsv1connect"
	"github.com/tsumida/lunaship/infra"
	"github.com/tsumida/lunaship/interceptor"
	"github.com/tsumida/lunaship/service"
	"github.com/tsumida/lunaship/utils"
)

func main() {
	// init logger
	if os.Getenv("LOG_FILE") == "" {
		_ = os.Setenv("LOG_FILE", "./tmp/log.log")
	}
	if os.Getenv("ERR_FILE") == "" {
		_ = os.Setenv("ERR_FILE", "./tmp/err.log")
	}
	bindAddr := utils.StrOrDefault(os.Getenv("BIND_ADDR"), ":8080")

	// todo: replace DummyService with SurlService
	path, handler := logsv1connect.NewDummyServiceHandler(
		NewDummyService(),
		connect.WithRecover(infra.RecoverFn),
		connect.WithInterceptors(
			interceptor.NewTraceInterceptor(),
			interceptor.NewLoggerInterceptor(),
		),
	)

	s := service.Service{
		Handler:        handler,
		Path:           path,
		BindingAddress: bindAddr,
	}

	// Start lunaship service
	s.RunAfterInit(context.Background(), 10*time.Second)
}
