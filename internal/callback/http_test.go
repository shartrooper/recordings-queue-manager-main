package callback_test

import (
	"context"
	"encoding/json"
	"net/http"
	"net/http/httptest"
	"sync"
	"testing"
	"time"

	"github.com/theccdocs/recordings-queue-manager/internal/callback"
	"github.com/theccdocs/recordings-queue-manager/internal/queue"
)

func TestHTTPHandlerSendsPayload(t *testing.T) {
	var (
		mu      sync.Mutex
		payload map[string]any
	)

	server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		defer r.Body.Close()
		if r.Method != http.MethodPost {
			t.Fatalf("expected POST, got %s", r.Method)
		}
		if ct := r.Header.Get("Content-Type"); ct != "application/json" {
			t.Fatalf("expected JSON content type, got %s", ct)
		}
		if err := json.NewDecoder(r.Body).Decode(&payload); err != nil {
			t.Fatalf("decode payload: %v", err)
		}
		mu.Lock()
		defer mu.Unlock()
	}))
	defer server.Close()

	handler, err := callback.NewHTTPHandler(callback.HTTPHandlerConfig{
		Endpoint: server.URL,
		Timeout:  time.Second,
	}, nil)
	if err != nil {
		t.Fatalf("new handler: %v", err)
	}

	jobPayload := map[string]any{
		"recording_url": "/relative/path.mp3",
		"name":          "Test Lead",
	}
	job := queue.Job{
		Payload: jobPayload,
	}
	result := queue.Result{
		Success:     true,
		ResolvedURL: "https%3A%2F%2Fdomain%2Fpath.mp3",
	}

	if err := handler.Handle(context.Background(), job, result); err != nil {
		t.Fatalf("handle callback: %v", err)
	}

	mu.Lock()
	defer mu.Unlock()

	if payload == nil {
		t.Fatal("expected payload to be captured")
	}
	if payload["recording_url"] != result.ResolvedURL {
		t.Fatalf("expected recording_url %q, got %q", result.ResolvedURL, payload["recording_url"])
	}
	if payload["name"] != jobPayload["name"] {
		t.Fatalf("expected field passthrough")
	}
	if jobPayload["recording_url"] != "/relative/path.mp3" {
		t.Fatalf("expected original payload to remain unchanged")
	}
}

func TestHTTPHandlerPropagatesErrors(t *testing.T) {
	server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		w.WriteHeader(http.StatusInternalServerError)
	}))
	defer server.Close()

	handler, err := callback.NewHTTPHandler(callback.HTTPHandlerConfig{
		Endpoint: server.URL,
		Timeout:  time.Second,
	}, nil)
	if err != nil {
		t.Fatalf("new handler: %v", err)
	}

	err = handler.Handle(context.Background(), queue.Job{Payload: map[string]any{}}, queue.Result{})
	if err == nil {
		t.Fatal("expected error from callback handler")
	}
}
