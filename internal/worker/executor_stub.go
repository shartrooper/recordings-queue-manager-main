package worker

import (
	"context"
	"crypto/tls"
	"errors"
	"fmt"
	"io"
	"net"
	"net/http"
	"net/url"
	"strings"
	"time"

	"github.com/theccdocs/recordings-queue-manager/internal/queue"
)

// HTTPExecutorConfig configures the HTTP attempt executor.
type HTTPExecutorConfig struct {
	Timeout          time.Duration
	AllowInsecureTLS bool
}

// HTTPExecutor verifies recording availability via HTTP requests against dialer hosts.
type HTTPExecutor struct {
	client  *http.Client
	timeout time.Duration
}

// NewHTTPExecutor constructs an HTTPExecutor with the provided configuration.
func NewHTTPExecutor(cfg HTTPExecutorConfig) (*HTTPExecutor, error) {
	if cfg.Timeout <= 0 {
		cfg.Timeout = 2 * time.Second
	}

	transport := &http.Transport{
		Proxy:                 http.ProxyFromEnvironment,
		DialContext:           (&net.Dialer{Timeout: 5 * time.Second, KeepAlive: 30 * time.Second}).DialContext,
		ForceAttemptHTTP2:     true,
		MaxIdleConns:          200,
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

	return &HTTPExecutor{
		client:  client,
		timeout: cfg.Timeout,
	}, nil
}

// Execute performs the verification attempt for the provided host.
func (h *HTTPExecutor) Execute(ctx context.Context, attempt queue.Attempt) queue.Result {
	resolvedURL, err := resolveURL(attempt.Host.Domain, attempt.Job.RecordingPath)
	if err != nil {
		return queue.Result{
			Success:   false,
			Retryable: false,
			Err:       err,
		}
	}

	result := queue.Result{
		Success:     false,
		Retryable:   true,
		ResolvedURL: resolvedURL,
	}

	status, err := h.probe(ctx, http.MethodHead, resolvedURL)
	if err != nil {
		if errors.Is(err, context.Canceled) || errors.Is(err, context.DeadlineExceeded) {
			result.Retryable = false
		}
		result.Err = err
		return result
	}

	if isSuccessStatus(status) {
		result.Success = true
		result.Retryable = false
		return result
	}

	// Some dialers may not support HEAD; fall back to a ranged GET.
	status, err = h.probe(ctx, http.MethodGet, resolvedURL)
	if err != nil {
		if errors.Is(err, context.Canceled) || errors.Is(err, context.DeadlineExceeded) {
			result.Retryable = false
		}
		result.Err = err
		return result
	}

	if isSuccessStatus(status) {
		result.Success = true
		result.Retryable = false
		return result
	}

	result.Err = fmt.Errorf("unexpected status code %d", status)
	return result
}

func (h *HTTPExecutor) probe(ctx context.Context, method, target string) (int, error) {
	req, err := http.NewRequestWithContext(ctx, method, target, nil)
	if err != nil {
		return 0, err
	}

	if method == http.MethodGet {
		req.Header.Set("Range", "bytes=0-0")
	}

	resp, err := h.client.Do(req)
	if err != nil {
		if errors.Is(err, context.Canceled) || errors.Is(err, context.DeadlineExceeded) {
			return 0, err
		}
		if netErr, ok := err.(net.Error); ok && netErr.Timeout() {
			return 0, err
		}
		return 0, err
	}
	defer resp.Body.Close()

	if method == http.MethodGet {
		if _, copyErr := io.CopyN(io.Discard, resp.Body, 1); copyErr != nil && copyErr != io.EOF {
			return resp.StatusCode, copyErr
		}
	}

	return resp.StatusCode, nil
}

func resolveURL(domain, path string) (string, error) {
	if domain == "" {
		return "", fmt.Errorf("attempt domain cannot be empty")
	}

	path = strings.TrimSpace(path)
	if path == "" {
		return "", fmt.Errorf("recording path cannot be empty")
	}

	if strings.HasPrefix(strings.ToLower(path), "http://") || strings.HasPrefix(strings.ToLower(path), "https://") {
		if _, err := url.Parse(path); err != nil {
			return "", fmt.Errorf("invalid recording URL %q: %w", path, err)
		}
		return path, nil
	}

	if !strings.HasPrefix(path, "/") {
		path = "/" + path
	}

	raw := fmt.Sprintf("https://%s%s", domain, path)

	if _, err := url.Parse(raw); err != nil {
		return "", fmt.Errorf("invalid recording URL %q: %w", raw, err)
	}

	return raw, nil
}

func isSuccessStatus(status int) bool {
	return status == http.StatusOK || status == http.StatusPartialContent
}

var _ queue.AttemptExecutor = (*HTTPExecutor)(nil)
