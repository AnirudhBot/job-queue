package worker

import (
	"context"
	"time"

	"go.uber.org/zap"
	"golang.org/x/time/rate"

	"github.com/distributed-queue/internal/metrics"
	"github.com/distributed-queue/internal/models"
	"github.com/distributed-queue/internal/queue"
	"github.com/distributed-queue/internal/store"
)

// Worker is a single consumer goroutine. Multiple Workers form a Pool.
type Worker struct {
	id       string
	queue    queue.Queue
	store    store.Store
	registry *Registry
	limiter  *rate.Limiter
	log      *zap.Logger
}

func newWorker(id string, q queue.Queue, s store.Store, reg *Registry, ratePerSec float64, log *zap.Logger) *Worker {
	return &Worker{
		id:       id,
		queue:    q,
		store:    s,
		registry: reg,
		limiter:  rate.NewLimiter(rate.Limit(ratePerSec), 1),
		log:      log.With(zap.String("worker_id", id)),
	}
}

// Run blocks until ctx is cancelled, continuously dequeuing and processing jobs.
func (w *Worker) Run(ctx context.Context) {
	for {
		select {
		case <-ctx.Done():
			return
		default:
		}

		// Rate limiting: wait for a token before each dequeue attempt.
		if err := w.limiter.Wait(ctx); err != nil {
			return // ctx cancelled
		}

		job, err := w.queue.Dequeue(ctx)
		if err != nil {
			w.log.Error("dequeue error", zap.Error(err))
			time.Sleep(time.Second)
			continue
		}
		if job == nil {
			// Empty queue — back off to avoid busy-looping.
			time.Sleep(500 * time.Millisecond)
			continue
		}

		w.process(ctx, job)
	}
}

func (w *Worker) process(ctx context.Context, job *models.Job) {
	start := time.Now()

	job.Status = models.StatusProcessing
	job.WorkerID = w.id
	job.Attempts++
	job.UpdatedAt = time.Now()
	_ = w.store.Save(ctx, job)

	metrics.JobsProcessing.Inc()
	w.log.Info("processing job",
		zap.String("job_id", job.ID),
		zap.String("type", job.Type),
		zap.Int("attempt", job.Attempts),
		zap.Int("max_retries", job.MaxRetries),
	)

	result, err := w.registry.Process(ctx, job)

	metrics.JobsProcessing.Dec()
	metrics.JobDuration.WithLabelValues(job.Type).Observe(time.Since(start).Seconds())

	if err != nil {
		w.handleFailure(ctx, job, err)
		return
	}

	job.Status = models.StatusCompleted
	job.Result = result
	job.Error = ""
	job.UpdatedAt = time.Now()
	_ = w.store.Save(ctx, job)
	_ = w.queue.AckProcessing(ctx, job.ID)

	metrics.JobsTotal.WithLabelValues(job.Type, "completed").Inc()
	w.log.Info("job completed",
		zap.String("job_id", job.ID),
		zap.String("type", job.Type),
		zap.Duration("duration", time.Since(start)),
	)
}

func (w *Worker) handleFailure(ctx context.Context, job *models.Job, err error) {
	job.Error = err.Error()
	job.UpdatedAt = time.Now()

	w.log.Warn("job failed",
		zap.String("job_id", job.ID),
		zap.String("type", job.Type),
		zap.Int("attempt", job.Attempts),
		zap.Int("max_retries", job.MaxRetries),
		zap.Error(err),
	)

	if job.Attempts < job.MaxRetries {
		job.Status = models.StatusFailed
		_ = w.store.Save(ctx, job)

		// Exponential backoff before re-enqueue
		backoff := time.Duration(job.Attempts) * 2 * time.Second
		time.Sleep(backoff)

		job.Status = models.StatusPending
		_ = w.queue.Requeue(ctx, job)
		metrics.JobsTotal.WithLabelValues(job.Type, "retried").Inc()
		return
	}

	// All retries exhausted → dead-letter queue
	job.Status = models.StatusDead
	_ = w.store.Save(ctx, job)
	_ = w.queue.MoveToDead(ctx, job)
	metrics.JobsTotal.WithLabelValues(job.Type, "dead").Inc()

	w.log.Error("job dead-lettered",
		zap.String("job_id", job.ID),
		zap.String("type", job.Type),
		zap.String("error", job.Error),
	)
}
