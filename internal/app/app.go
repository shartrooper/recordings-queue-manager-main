package app

import (
	"context"
	"fmt"
	"log"
	"sync"

	"github.com/theccdocs/recordings-queue-manager/internal/callback"
	"github.com/theccdocs/recordings-queue-manager/internal/config"
	"github.com/theccdocs/recordings-queue-manager/internal/dialer"
	"github.com/theccdocs/recordings-queue-manager/internal/queue"
	httptransport "github.com/theccdocs/recordings-queue-manager/internal/transport/http"
	"github.com/theccdocs/recordings-queue-manager/internal/worker"
)

// Application wires together the transport and background processing layers.
type Application struct {
	cfg            config.Config
	logger         *log.Logger
	queue          *queue.Manager
	httpServer     *httptransport.Server
	ensureDailyLog func()
}

// New constructs an Application with the provided configuration and logger.
func New(cfg config.Config, logger *log.Logger, ensureDailyLog func()) (*Application, error) {
	dialers, err := dialer.LoadConfig(cfg.DialerConfigPath)
	if err != nil {
		return nil, fmt.Errorf("load dialer config: %w", err)
	}

	executor, err := worker.NewHTTPExecutor(worker.HTTPExecutorConfig{
		Timeout:          cfg.RequestTimeout,
		AllowInsecureTLS: cfg.AllowInsecureTLS,
	})
	if err != nil {
		return nil, fmt.Errorf("create attempt executor: %w", err)
	}

	var completion queue.CompletionHandler
	if cfg.CallbackURL != "" {
		completion, err = callback.NewHTTPHandler(callback.HTTPHandlerConfig{
			Endpoint:         cfg.CallbackURL,
			Timeout:          cfg.CallbackTimeout,
			AllowInsecureTLS: cfg.AllowInsecureTLS,
		}, logger)
		if err != nil {
			return nil, fmt.Errorf("create completion handler: %w", err)
		}
	} else {
		logger.Println("callback URL not configured; using noop completion handler")
		completion = callback.NewNoopHandler()
	}

	queueCfg := queue.ManagerConfig{
		WorkerCount:       cfg.WorkerCount,
		QueueSize:         512,
		AttemptInterval:   cfg.AttemptInterval,
		MaxAttemptWindow:  cfg.MaxAttemptWindow,
		Dialers:           dialers,
		CompletionTimeout: cfg.CallbackTimeout,
	}

	queueManager, err := queue.NewManager(queueCfg, executor, completion, logger)
	if err != nil {
		return nil, fmt.Errorf("create queue manager: %w", err)
	}

	if ensureDailyLog == nil {
		ensureDailyLog = func() {}
	}

	httpServer := httptransport.New(cfg, queueManager, logger, ensureDailyLog)

	return &Application{
		cfg:            cfg,
		logger:         logger,
		queue:          queueManager,
		httpServer:     httpServer,
		ensureDailyLog: ensureDailyLog,
	}, nil
}

// Run starts the service and blocks until shutdown is completed.
func (a *Application) Run(ctx context.Context) error {
	a.ensureDailyLog()
	a.logger.Printf("queue manager service starting on %s", a.cfg.HTTPAddr)

	var wg sync.WaitGroup
	wg.Add(1)

	queueCtx, queueCancel := context.WithCancel(ctx)

	go func() {
		defer wg.Done()
		a.queue.Run(queueCtx)
	}()

	err := a.httpServer.Start(ctx)
	queueCancel()
	wg.Wait()

	if err != nil {
		a.logger.Printf("queue manager service encountered error: %v", err)
		return err
	}

	a.logger.Printf("queue manager service stopped")
	return nil
}
