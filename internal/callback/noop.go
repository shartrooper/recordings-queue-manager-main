package callback

import (
	"context"

	"github.com/theccdocs/recordings-queue-manager/internal/queue"
)

// NoopHandler is a placeholder completion handler that performs no action.
type NoopHandler struct{}

// NewNoopHandler constructs a new NoopHandler.
func NewNoopHandler() *NoopHandler {
	return &NoopHandler{}
}

// Handle satisfies the queue.CompletionHandler interface without performing any work.
func (n *NoopHandler) Handle(ctx context.Context, job queue.Job, result queue.Result) error {
	return nil
}

var _ queue.CompletionHandler = (*NoopHandler)(nil)
