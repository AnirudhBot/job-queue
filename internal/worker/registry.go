package worker

import (
	"context"
	"encoding/json"
	"fmt"
	"time"

	"github.com/distributed-queue/internal/models"
)

// HandlerFunc processes a job payload and returns a result or an error.
type HandlerFunc func(ctx context.Context, payload json.RawMessage) (json.RawMessage, error)

// Registry maps job types to their handler functions.
type Registry struct {
	handlers map[string]HandlerFunc
}

func NewRegistry() *Registry {
	r := &Registry{handlers: make(map[string]HandlerFunc)}
	r.registerBuiltins()
	return r
}

// Register adds or replaces the handler for a job type.
func (r *Registry) Register(jobType string, fn HandlerFunc) {
	r.handlers[jobType] = fn
}

// Process dispatches the job to its registered handler.
func (r *Registry) Process(ctx context.Context, job *models.Job) (json.RawMessage, error) {
	fn, ok := r.handlers[job.Type]
	if !ok {
		return nil, fmt.Errorf("no handler registered for job type %q", job.Type)
	}
	return fn(ctx, job.Payload)
}

// registerBuiltins wires up example job types for demonstration purposes.
func (r *Registry) registerBuiltins() {
	// email — simulate sending an email
	r.Register("email", func(ctx context.Context, payload json.RawMessage) (json.RawMessage, error) {
		var p struct {
			To      string `json:"to"`
			Subject string `json:"subject"`
		}
		if err := json.Unmarshal(payload, &p); err != nil {
			return nil, fmt.Errorf("invalid email payload: %w", err)
		}
		if p.To == "" {
			return nil, fmt.Errorf("email: missing 'to' field")
		}
		time.Sleep(50 * time.Millisecond) // simulate I/O
		result, _ := json.Marshal(map[string]string{
			"status": "sent",
			"to":     p.To,
		})
		return result, nil
	})

	// image_resize — simulate an image transformation
	r.Register("image_resize", func(ctx context.Context, payload json.RawMessage) (json.RawMessage, error) {
		var p struct {
			URL    string `json:"url"`
			Width  int    `json:"width"`
			Height int    `json:"height"`
		}
		if err := json.Unmarshal(payload, &p); err != nil {
			return nil, fmt.Errorf("invalid image_resize payload: %w", err)
		}
		time.Sleep(100 * time.Millisecond)
		result, _ := json.Marshal(map[string]interface{}{
			"status": "resized",
			"url":    p.URL,
			"size":   fmt.Sprintf("%dx%d", p.Width, p.Height),
		})
		return result, nil
	})

	// data_export — simulate a CSV export
	r.Register("data_export", func(ctx context.Context, payload json.RawMessage) (json.RawMessage, error) {
		time.Sleep(200 * time.Millisecond)
		result, _ := json.Marshal(map[string]string{
			"status": "exported",
			"file":   fmt.Sprintf("export_%d.csv", time.Now().Unix()),
		})
		return result, nil
	})

	// noop — useful for testing without side effects
	r.Register("noop", func(ctx context.Context, payload json.RawMessage) (json.RawMessage, error) {
		return json.RawMessage(`{"status":"ok"}`), nil
	})
}
