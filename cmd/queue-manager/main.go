package main

import (
	"context"
	"errors"
	"fmt"
	"io"
	"io/fs"
	"log"
	"os"
	"os/signal"
	"path/filepath"
	"sync"
	"syscall"
	"time"

	"github.com/joho/godotenv"

	"github.com/theccdocs/recordings-queue-manager/internal/app"
	"github.com/theccdocs/recordings-queue-manager/internal/config"
)

func main() {
	ctx, stop := signal.NotifyContext(context.Background(), os.Interrupt, syscall.SIGTERM)
	defer stop()

	if err := godotenv.Load(); err != nil && !errors.Is(err, fs.ErrNotExist) {
		log.Printf("warning: unable to load .env file: %v", err)
	}

	cfg, err := config.Load()
	if err != nil {
		log.Fatalf("failed to load config: %v", err)
	}

	logger, ensureDailyLog := setupLogger()

	application, err := app.New(cfg, logger, ensureDailyLog)
	if err != nil {
		logger.Fatalf("failed to construct application: %v", err)
	}
	if err := application.Run(ctx); err != nil {
		logger.Fatalf("service error: %v", err)
	}
}

func setupLogger() (*log.Logger, func()) {
	outputs := []io.Writer{os.Stdout}
	ensure := func() {}

	logDir := "logs"
	if err := os.MkdirAll(logDir, 0o755); err != nil {
		log.Printf("warning: unable to create log directory %s: %v", logDir, err)
	} else {
		dailyWriter, err := newDailyLogWriter(logDir)
		if err != nil {
			log.Printf("warning: unable to configure daily log writer: %v", err)
		} else {
			if err := dailyWriter.EnsureCurrent(); err != nil {
				log.Printf("warning: unable to initialize log file: %v", err)
			}
			outputs = append(outputs, dailyWriter)
			ensure = func() {
				if err := dailyWriter.EnsureCurrent(); err != nil {
					fmt.Fprintf(os.Stderr, "warning: unable to rotate log file: %v\n", err)
				}
			}
		}
	}

	return log.New(io.MultiWriter(outputs...), "", log.LstdFlags|log.LUTC), ensure
}

type dailyLogWriter struct {
	dir         string
	mu          sync.Mutex
	currentDate string
	file        *os.File
}

func newDailyLogWriter(dir string) (*dailyLogWriter, error) {
	if dir == "" {
		return nil, fmt.Errorf("log directory is required")
	}
	return &dailyLogWriter{dir: dir}, nil
}

func (w *dailyLogWriter) EnsureCurrent() error {
	w.mu.Lock()
	defer w.mu.Unlock()

	return w.ensureCurrentLocked()
}

func (w *dailyLogWriter) ensureCurrentLocked() error {
	today := time.Now().UTC().Format("2006-01-02")
	if w.currentDate == today && w.file != nil {
		return nil
	}

	if w.file != nil {
		_ = w.file.Close()
		w.file = nil
	}

	logFilePath := filepath.Join(w.dir, today+".log")
	file, err := os.OpenFile(logFilePath, os.O_APPEND|os.O_CREATE|os.O_WRONLY, 0o644)
	if err != nil {
		return err
	}

	w.file = file
	w.currentDate = today
	return nil
}

func (w *dailyLogWriter) Write(p []byte) (int, error) {
	w.mu.Lock()
	defer w.mu.Unlock()

	if err := w.ensureCurrentLocked(); err != nil {
		fmt.Fprintf(os.Stderr, "warning: unable to rotate log file: %v\n", err)
		return len(p), nil
	}

	n, err := w.file.Write(p)
	if err != nil {
		fmt.Fprintf(os.Stderr, "warning: unable to write to log file: %v\n", err)
		return n, nil
	}

	return n, nil
}

func (w *dailyLogWriter) Close() error {
	w.mu.Lock()
	defer w.mu.Unlock()

	if w.file != nil {
		err := w.file.Close()
		w.file = nil
		return err
	}
	return nil
}
