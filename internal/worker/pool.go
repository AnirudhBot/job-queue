package worker

import (
	"context"
	"fmt"
	"sync"
	"time"

	"go.uber.org/zap"

	"github.com/distributed-queue/internal/metrics"
	"github.com/distributed-queue/internal/queue"
	"github.com/distributed-queue/internal/store"
)

// PoolConfig controls the worker pool behaviour.
type PoolConfig struct {
	// Concurrency is the number of worker goroutines to run.
	Concurrency int

	// RateLimit is the maximum jobs-per-second each individual worker will attempt.
	// Across the pool the effective rate is Concurrency × RateLimit.
	RateLimit float64

	// WorkerIDPrefix is prepended to each worker's numeric ID (e.g. "worker-pod-1").
	// Set this to the pod/hostname so logs are distinguishable in distributed deployments.
	WorkerIDPrefix string
}

// Pool manages a fixed-size set of Worker goroutines and a stale-job recovery loop.
type Pool struct {
	cfg      PoolConfig
	queue    queue.Queue
	store    store.Store
	registry *Registry
	log      *zap.Logger

	cancel context.CancelFunc
	wg     sync.WaitGroup
}

func NewPool(cfg PoolConfig, q queue.Queue, s store.Store, reg *Registry, log *zap.Logger) *Pool {
	return &Pool{
		cfg:      cfg,
		queue:    q,
		store:    s,
		registry: reg,
		log:      log,
	}
}

// Start launches all worker goroutines and the recovery loop. It is non-blocking.
func (p *Pool) Start(ctx context.Context) {
	ctx, p.cancel = context.WithCancel(ctx)

	for i := 0; i < p.cfg.Concurrency; i++ {
		workerID := fmt.Sprintf("%s-%d", p.cfg.WorkerIDPrefix, i)
		w := newWorker(workerID, p.queue, p.store, p.registry, p.cfg.RateLimit, p.log)

		p.wg.Add(1)
		go func(w *Worker) {
			defer p.wg.Done()
			w.Run(ctx)
		}(w)
	}

	// Recovery loop: re-enqueue jobs stuck in the processing set.
	p.wg.Add(1)
	go func() {
		defer p.wg.Done()
		p.runRecovery(ctx)
	}()

	// Metrics updater: keep queue depth gauges current.
	p.wg.Add(1)
	go func() {
		defer p.wg.Done()
		p.runMetricsUpdater(ctx)
	}()

	p.log.Info("worker pool started",
		zap.Int("concurrency", p.cfg.Concurrency),
		zap.Float64("rate_limit_per_worker", p.cfg.RateLimit),
		zap.String("prefix", p.cfg.WorkerIDPrefix),
	)
}

// Stop signals all goroutines to exit and waits for them to finish.
func (p *Pool) Stop() {
	p.cancel()
	p.wg.Wait()
	p.log.Info("worker pool stopped")
}

func (p *Pool) runRecovery(ctx context.Context) {
	ticker := time.NewTicker(time.Minute)
	defer ticker.Stop()

	for {
		select {
		case <-ctx.Done():
			return
		case <-ticker.C:
			if err := p.queue.RecoverStale(ctx); err != nil {
				p.log.Error("stale job recovery error", zap.Error(err))
			}
		}
	}
}

func (p *Pool) runMetricsUpdater(ctx context.Context) {
	ticker := time.NewTicker(5 * time.Second)
	defer ticker.Stop()

	for {
		select {
		case <-ctx.Done():
			return
		case <-ticker.C:
			depths, err := p.queue.Depths(ctx)
			if err != nil {
				continue
			}
			for name, depth := range depths {
				metrics.QueueDepth.WithLabelValues(name).Set(float64(depth))
			}
		}
	}
}
