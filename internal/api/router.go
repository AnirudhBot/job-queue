package api

import (
	"github.com/gin-gonic/gin"
	"github.com/prometheus/client_golang/prometheus/promhttp"
	"go.uber.org/zap"

	"github.com/distributed-queue/internal/queue"
	"github.com/distributed-queue/internal/store"
)

// NewRouter wires up all routes and middleware.
func NewRouter(q queue.Queue, s store.Store, log *zap.Logger) *gin.Engine {
	gin.SetMode(gin.ReleaseMode)
	r := gin.New()

	r.Use(gin.Recovery())
	r.Use(RequestLogger(log))
	r.Use(PrometheusMiddleware())

	h := NewHandler(q, s, log)

	// Infra endpoints (not versioned)
	r.GET("/health", h.Health)
	r.GET("/metrics", gin.WrapH(promhttp.Handler()))
	r.GET("/dashboard", h.Dashboard)

	// Public API
	v1 := r.Group("/api/v1")
	{
		v1.POST("/jobs", h.SubmitJob)
		v1.GET("/jobs/:id", h.GetJob)
	}

	return r
}
