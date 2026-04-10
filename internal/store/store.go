package store

import (
	"context"

	"github.com/distributed-queue/internal/models"
)

// Store persists and retrieves job records (status + results).
type Store interface {
	Save(ctx context.Context, job *models.Job) error
	Get(ctx context.Context, id string) (*models.Job, error)
}
