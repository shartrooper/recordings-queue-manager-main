package callback

import (
	"bytes"
	"context"
	"crypto/tls"
	"encoding/json"
	"fmt"
	"io"
	"log"
	"net"
	"net/http"
	"net/url"
	"time"

	"github.com/theccdocs/recordings-queue-manager/internal/queue"
)

// HTTPHandlerConfig configures the HTTP callback handler.
type HTTPHandlerConfig struct {
	Endpoint         string
	Timeout          time.Duration
	AllowInsecureTLS bool
}

// HTTPHandler delivers job results to a downstream HTTP endpoint.
type HTTPHandler struct {
	endpoint string
	client   *http.Client
	logger   *log.Logger
}

// NewHTTPHandler constructs a HTTPHandler with the provided configuration.
func NewHTTPHandler(cfg HTTPHandlerConfig, logger *log.Logger) (*HTTPHandler, error) {
	if cfg.Endpoint == "" {
		return nil, fmt.Errorf("callback endpoint must be provided")
	}
	if _, err := url.ParseRequestURI(cfg.Endpoint); err != nil {
		return nil, fmt.Errorf("invalid callback endpoint: %w", err)
	}
	if cfg.Timeout <= 0 {
		cfg.Timeout = 5 * time.Second
	}
	if logger == nil {
		logger = log.Default()
	}

	transport := &http.Transport{
		Proxy:                 http.ProxyFromEnvironment,
		DialContext:           (&net.Dialer{Timeout: 5 * time.Second, KeepAlive: 30 * time.Second}).DialContext,
		ForceAttemptHTTP2:     true,
		MaxIdleConns:          100,
		IdleConnTimeout:       90 * time.Second,
		TLSHandshakeTimeout:   5 * time.Second,
		ExpectContinueTimeout: 1 * time.Second,
	}
	if cfg.AllowInsecureTLS {
		transport.TLSClientConfig = &tls.Config{InsecureSkipVerify: true} // #nosec G402
	}

	client := &http.Client{
		Timeout:   cfg.Timeout,
		Transport: transport,
	}

	return &HTTPHandler{
		endpoint: cfg.Endpoint,
		client:   client,
		logger:   logger,
	}, nil
}

// Handle posts the job payload, updating the recording URL with the resolved value.
func (h *HTTPHandler) Handle(ctx context.Context, job queue.Job, result queue.Result) error {
	payload := cloneMap(job.Payload)
	if payload == nil {
		payload = make(map[string]any)
	}

	resolved := ""
	if result.Success {
		resolved = result.ResolvedURL
	}
	payload["recording_url"] = resolved

	body, err := json.Marshal(payload)
	if err != nil {
		return fmt.Errorf("marshal callback payload: %w", err)
	}

	req, err := http.NewRequestWithContext(ctx, http.MethodPost, h.endpoint, bytes.NewReader(body))
	if err != nil {
		return fmt.Errorf("build callback request: %w", err)
	}
	req.Header.Set("Content-Type", "application/json")

	resp, err := h.client.Do(req)
	if err != nil {
		return fmt.Errorf("send callback request: %w", err)
	}
	defer resp.Body.Close()
	if _, copyErr := io.CopyN(io.Discard, resp.Body, 1024); copyErr != nil && copyErr != io.EOF {
		h.logger.Printf("callback body discard error: %v", copyErr)
	}

	if resp.StatusCode < 200 || resp.StatusCode >= 300 {
		return fmt.Errorf("callback responded with status %d", resp.StatusCode)
	}

	return nil
}

func cloneMap(src map[string]any) map[string]any {
	if src == nil {
		return nil
	}
	dst := make(map[string]any, len(src))
	for k, v := range src {
		dst[k] = cloneValue(v)
	}
	return dst
}

func cloneValue(v any) any {
	switch typed := v.(type) {
	case map[string]any:
		return cloneMap(typed)
	case []any:
		out := make([]any, len(typed))
		for i, elem := range typed {
			out[i] = cloneValue(elem)
		}
		return out
	default:
		return typed
	}
}

var _ queue.CompletionHandler = (*HTTPHandler)(nil)
