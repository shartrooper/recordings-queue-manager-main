package worker_test

import (
	"context"
	"net/http"
	"net/http/httptest"
	"strings"
	"testing"
	"time"

	"github.com/theccdocs/recordings-queue-manager/internal/dialer"
	"github.com/theccdocs/recordings-queue-manager/internal/queue"
	"github.com/theccdocs/recordings-queue-manager/internal/worker"
)

func TestHTTPExecutorSuccessWithHead(t *testing.T) {
	srv := httptest.NewTLSServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if r.Method != http.MethodHead {
			t.Fatalf("expected HEAD method, got %s", r.Method)
		}
		w.WriteHeader(http.StatusOK)
	}))
	defer srv.Close()

	exec, err := worker.NewHTTPExecutor(worker.HTTPExecutorConfig{
		Timeout:          time.Second,
		AllowInsecureTLS: true,
	})
	if err != nil {
		t.Fatalf("new executor: %v", err)
	}

	domain := strings.TrimPrefix(srv.URL, "https://")
	attempt := queue.Attempt{
		Job: queue.Job{
			RecordingPath: "/recordings/file.mp3",
		},
		Host: dialer.Entry{
			Domain: domain,
		},
	}

	result := exec.Execute(context.Background(), attempt)
	if !result.Success {
		t.Fatalf("expected success, got %+v", result)
	}

	expected := "https://" + domain + "/recordings/file.mp3"
	if result.ResolvedURL != expected {
		t.Fatalf("expected resolved URL %q, got %q", expected, result.ResolvedURL)
	}
}

func TestHTTPExecutorFallsBackToGet(t *testing.T) {
	srv := httptest.NewTLSServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		switch r.Method {
		case http.MethodHead:
			w.WriteHeader(http.StatusMethodNotAllowed)
		case http.MethodGet:
			if r.Header.Get("Range") != "bytes=0-0" {
				t.Fatalf("expected Range header, got %q", r.Header.Get("Range"))
			}
			w.WriteHeader(http.StatusOK)
			_, _ = w.Write([]byte{0})
		default:
			t.Fatalf("unexpected method %s", r.Method)
		}
	}))
	defer srv.Close()

	exec, err := worker.NewHTTPExecutor(worker.HTTPExecutorConfig{
		Timeout:          time.Second,
		AllowInsecureTLS: true,
	})
	if err != nil {
		t.Fatalf("new executor: %v", err)
	}

	domain := strings.TrimPrefix(srv.URL, "https://")
	attempt := queue.Attempt{
		Job: queue.Job{
			RecordingPath: "/recordings/file.mp3",
		},
		Host: dialer.Entry{
			Domain: domain,
		},
	}

	result := exec.Execute(context.Background(), attempt)
	if !result.Success {
		t.Fatalf("expected success, got %+v", result)
	}
}

func TestHTTPExecutorFailure(t *testing.T) {
	srv := httptest.NewTLSServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		w.WriteHeader(http.StatusNotFound)
	}))
	defer srv.Close()

	exec, err := worker.NewHTTPExecutor(worker.HTTPExecutorConfig{
		Timeout:          time.Second,
		AllowInsecureTLS: true,
	})
	if err != nil {
		t.Fatalf("new executor: %v", err)
	}

	domain := strings.TrimPrefix(srv.URL, "https://")
	attempt := queue.Attempt{
		Job: queue.Job{
			RecordingPath: "/recordings/file.mp3",
		},
		Host: dialer.Entry{
			Domain: domain,
		},
	}

	result := exec.Execute(context.Background(), attempt)
	if result.Success {
		t.Fatalf("expected failure, got success")
	}
	if !result.Retryable {
		t.Fatalf("expected retryable failure, got %+v", result)
	}
	if result.Err == nil {
		t.Fatal("expected error to be set")
	}
}
