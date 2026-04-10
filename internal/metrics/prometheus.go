package metrics

import (
	"github.com/prometheus/client_golang/prometheus"
	"github.com/prometheus/client_golang/prometheus/promauto"
)

var (
	// JobsTotal counts completed/retried/dead jobs by type and outcome.
	JobsTotal = promauto.NewCounterVec(prometheus.CounterOpts{
		Name: "jobqueue_jobs_total",
		Help: "Total number of jobs by type and terminal status.",
	}, []string{"type", "status"})

	// JobsProcessing tracks currently in-flight jobs.
	JobsProcessing = promauto.NewGauge(prometheus.GaugeOpts{
		Name: "jobqueue_jobs_processing",
		Help: "Number of jobs currently being processed.",
	})

	// JobDuration observes end-to-end processing time per job type.
	JobDuration = promauto.NewHistogramVec(prometheus.HistogramOpts{
		Name:    "jobqueue_job_duration_seconds",
		Help:    "Job processing duration in seconds.",
		Buckets: prometheus.DefBuckets,
	}, []string{"type"})

	// QueueDepth tracks the backlog in each queue (high, low, processing, dead).
	QueueDepth = promauto.NewGaugeVec(prometheus.GaugeOpts{
		Name: "jobqueue_queue_depth",
		Help: "Number of jobs waiting in each queue.",
	}, []string{"queue"})

	// HTTPRequestDuration measures API handler latency.
	HTTPRequestDuration = promauto.NewHistogramVec(prometheus.HistogramOpts{
		Name:    "jobqueue_http_request_duration_seconds",
		Help:    "HTTP request duration in seconds.",
		Buckets: prometheus.DefBuckets,
	}, []string{"method", "path", "status"})
)
