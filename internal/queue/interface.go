package queue

import "context"

// IngressQueue defines the minimal behaviour required to accept incoming jobs.
type IngressQueue interface {
	Enqueue(ctx context.Context, job Job) error
}

// AttemptExecutor performs a single verification attempt against a dialer host.
type AttemptExecutor interface {
	Execute(ctx context.Context, attempt Attempt) Result
}

// CompletionHandler delivers the result for a completed job.
type CompletionHandler interface {
	Handle(ctx context.Context, job Job, result Result) error
}
