package queue

import (
	"context"

	"github.com/distributed-queue/internal/models"
)

// Queue is the interface that wraps queue operations.
// All implementations must be safe for concurrent use by multiple goroutines.
type Queue interface {
	// Enqueue adds a job to the appropriate priority queue.
	Enqueue(ctx context.Context, job *models.Job) error

	// Dequeue atomically removes and returns the highest-priority pending job.
	// Returns nil, nil when no jobs are available.
	Dequeue(ctx context.Context) (*models.Job, error)

	// Requeue places a job back into its priority queue (used on retry).
	Requeue(ctx context.Context, job *models.Job) error

	// MoveToDead moves a job to the dead-letter queue after all retries exhausted.
	MoveToDead(ctx context.Context, job *models.Job) error

	// AckProcessing removes a job from the in-flight tracking set on success.
	AckProcessing(ctx context.Context, jobID string) error

	// Depths returns the current item count for each queue (high, low, processing, dead).
	Depths(ctx context.Context) (map[string]int64, error)

	// RecoverStale re-enqueues jobs stuck in the processing set beyond the stale timeout.
	RecoverStale(ctx context.Context) error
}
