package api

import (
	"encoding/json"
	"net/http"
	"time"

	"github.com/gin-gonic/gin"
	"github.com/google/uuid"
	"go.uber.org/zap"

	"github.com/distributed-queue/internal/models"
	"github.com/distributed-queue/internal/queue"
	"github.com/distributed-queue/internal/store"
)

// Handler holds the dependencies shared across all HTTP handlers.
type Handler struct {
	queue queue.Queue
	store store.Store
	log   *zap.Logger
}

func NewHandler(q queue.Queue, s store.Store, log *zap.Logger) *Handler {
	return &Handler{queue: q, store: s, log: log}
}

// submitJobRequest is the JSON body for POST /api/v1/jobs.
type submitJobRequest struct {
	Type       string          `json:"type"        binding:"required"`
	Payload    json.RawMessage `json:"payload"`
	Priority   int             `json:"priority"`    // 0 = low (default), 1 = high
	MaxRetries int             `json:"max_retries"` // default 3
}

// SubmitJob handles POST /api/v1/jobs
func (h *Handler) SubmitJob(c *gin.Context) {
	var req submitJobRequest
	if err := c.ShouldBindJSON(&req); err != nil {
		c.JSON(http.StatusBadRequest, gin.H{"error": err.Error()})
		return
	}

	maxRetries := req.MaxRetries
	if maxRetries <= 0 {
		maxRetries = 3
	}

	if req.Priority != int(models.PriorityHigh) {
		req.Priority = int(models.PriorityLow)
	}

	now := time.Now()
	job := &models.Job{
		ID:         uuid.New().String(),
		Type:       req.Type,
		Payload:    req.Payload,
		Status:     models.StatusPending,
		Priority:   models.Priority(req.Priority),
		MaxRetries: maxRetries,
		CreatedAt:  now,
		UpdatedAt:  now,
	}

	if err := h.queue.Enqueue(c.Request.Context(), job); err != nil {
		h.log.Error("enqueue failed", zap.String("type", job.Type), zap.Error(err))
		c.JSON(http.StatusInternalServerError, gin.H{"error": "failed to enqueue job"})
		return
	}

	h.log.Info("job submitted",
		zap.String("job_id", job.ID),
		zap.String("type", job.Type),
		zap.Int("priority", int(job.Priority)),
	)
	c.JSON(http.StatusCreated, job)
}

// GetJob handles GET /api/v1/jobs/:id
func (h *Handler) GetJob(c *gin.Context) {
	job, err := h.store.Get(c.Request.Context(), c.Param("id"))
	if err != nil {
		c.JSON(http.StatusNotFound, gin.H{"error": "job not found"})
		return
	}
	c.JSON(http.StatusOK, job)
}

// ListDeadJobs handles GET /api/v1/jobs/dead — returns queue depths and a note.
// A full dead-job listing endpoint can be added later; for MVP this surfaces stats.
func (h *Handler) Dashboard(c *gin.Context) {
	depths, err := h.queue.Depths(c.Request.Context())
	if err != nil {
		c.JSON(http.StatusInternalServerError, gin.H{"error": err.Error()})
		return
	}
	c.JSON(http.StatusOK, gin.H{
		"queues":    depths,
		"timestamp": time.Now().UTC(),
	})
}

// Health handles GET /health
func (h *Handler) Health(c *gin.Context) {
	c.JSON(http.StatusOK, gin.H{"status": "ok", "timestamp": time.Now().UTC()})
}
