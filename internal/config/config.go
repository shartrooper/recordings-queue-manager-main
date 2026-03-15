package config

import (
	"fmt"
	"log"
	"os"
	"strconv"
	"strings"
	"sync"
	"time"
)

const (
	defaultHTTPAddr          = ":7080"
	defaultWorkerCount       = 4
	defaultRequestTimeout    = 2 * time.Second
	defaultCallbackTimeout   = 5 * time.Second
	defaultAttemptInterval   = time.Minute
	defaultMaxAttemptWindow  = 15 * time.Minute
	defaultDialerConfigPath  = "config/dialers.yaml"
	envHTTPAddr              = "HTTP_ADDR"
	envWorkerCount           = "WORKER_COUNT"
	envRequestTimeout        = "REQUEST_TIMEOUT"
	envCallbackURL           = "CALLBACK_URL"
	envCallbackTimeout       = "CALLBACK_TIMEOUT"
	envAttemptInterval       = "ATTEMPT_INTERVAL"
	envMaxAttemptWindow      = "MAX_ATTEMPT_WINDOW"
	envDialerConfigPath      = "DIALER_CONFIG_PATH"
	envAllowInsecureTLS      = "ALLOW_INSECURE_TLS"
	envShutdownGraceDuration = "SHUTDOWN_GRACE"
	defaultShutdownGrace     = 15 * time.Second
)

var (
	allEnvKeys = []string{
		envHTTPAddr,
		envWorkerCount,
		envRequestTimeout,
		envCallbackURL,
		envCallbackTimeout,
		envAttemptInterval,
		envMaxAttemptWindow,
		envDialerConfigPath,
		envAllowInsecureTLS,
		envShutdownGraceDuration,
	}

	warnOnce sync.Once
)

// Config captures runtime configuration for the queue manager service.
type Config struct {
	HTTPAddr         string
	WorkerCount      int
	RequestTimeout   time.Duration
	CallbackURL      string
	CallbackTimeout  time.Duration
	AttemptInterval  time.Duration
	MaxAttemptWindow time.Duration
	DialerConfigPath string
	AllowInsecureTLS bool
	ShutdownGrace    time.Duration
}

// Load reads configuration values from environment variables, applying defaults
// when the values are not provided.
func Load() (Config, error) {
	warnOnce.Do(func() {
		var missing []string
		for _, key := range allEnvKeys {
			if _, ok := os.LookupEnv(key); !ok {
				missing = append(missing, key)
			}
		}
		if len(missing) > 0 {
			log.Printf("warning: missing environment variables: %s (defaults will be used where applicable)", strings.Join(missing, ", "))
		}
	})

	cfg := Config{
		HTTPAddr:         getString(envHTTPAddr, defaultHTTPAddr),
		WorkerCount:      getInt(envWorkerCount, defaultWorkerCount),
		RequestTimeout:   getDuration(envRequestTimeout, defaultRequestTimeout),
		CallbackURL:      os.Getenv(envCallbackURL),
		CallbackTimeout:  getDuration(envCallbackTimeout, defaultCallbackTimeout),
		AttemptInterval:  getDuration(envAttemptInterval, defaultAttemptInterval),
		MaxAttemptWindow: getDuration(envMaxAttemptWindow, defaultMaxAttemptWindow),
		DialerConfigPath: getString(envDialerConfigPath, defaultDialerConfigPath),
		AllowInsecureTLS: getBool(envAllowInsecureTLS, false),
		ShutdownGrace:    getDuration(envShutdownGraceDuration, defaultShutdownGrace),
	}

	if cfg.WorkerCount <= 0 {
		return Config{}, fmt.Errorf("worker count must be positive: %d", cfg.WorkerCount)
	}

	if cfg.AttemptInterval <= 0 {
		return Config{}, fmt.Errorf("attempt interval must be positive: %s", cfg.AttemptInterval)
	}

	if cfg.MaxAttemptWindow < cfg.AttemptInterval {
		return Config{}, fmt.Errorf("max attempt window (%s) must be >= attempt interval (%s)", cfg.MaxAttemptWindow, cfg.AttemptInterval)
	}

	if cfg.RequestTimeout <= 0 {
		return Config{}, fmt.Errorf("request timeout must be positive: %s", cfg.RequestTimeout)
	}

	if cfg.CallbackTimeout <= 0 {
		return Config{}, fmt.Errorf("callback timeout must be positive: %s", cfg.CallbackTimeout)
	}

	if cfg.ShutdownGrace < 0 {
		return Config{}, fmt.Errorf("shutdown grace must be non-negative: %s", cfg.ShutdownGrace)
	}

	return cfg, nil
}

func getString(key, fallback string) string {
	if value, ok := os.LookupEnv(key); ok {
		return value
	}
	return fallback
}

func getInt(key string, fallback int) int {
	if value, ok := os.LookupEnv(key); ok {
		if parsed, err := strconv.Atoi(value); err == nil {
			return parsed
		}
	}
	return fallback
}

func getDuration(key string, fallback time.Duration) time.Duration {
	if value, ok := os.LookupEnv(key); ok {
		if parsed, err := time.ParseDuration(value); err == nil {
			return parsed
		}
	}
	return fallback
}

func getBool(key string, fallback bool) bool {
	if value, ok := os.LookupEnv(key); ok {
		if parsed, err := strconv.ParseBool(value); err == nil {
			return parsed
		}
	}
	return fallback
}
