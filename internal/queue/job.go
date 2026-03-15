package queue

import (
	"time"

	"github.com/theccdocs/recordings-queue-manager/internal/dialer"
)

// Job represents an inbound verification job captured from the ingress API.
type Job struct {
	ID            string
	Payload       map[string]any
	RecordingPath string
	ReceivedAt    time.Time
}

// Attempt describes an individual verification attempt against a dialer host.
type Attempt struct {
	Job           Job
	Host          dialer.Entry
	HostIndex     int
	AttemptNumber int
	Deadline      time.Time
}

// Result captures the outcome returned by an attempt executor.
type Result struct {
	Success     bool
	Retryable   bool
	ResolvedURL string
	Err         error
	Attempts    int
}
