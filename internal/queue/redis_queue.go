package queue

import (
	"context"
	"encoding/json"
	"fmt"
	"time"

	"github.com/redis/go-redis/v9"

	"github.com/distributed-queue/internal/models"
)

const (
	keyQueueHigh       = "queue:high"
	keyQueueLow        = "queue:low"
	keyQueueProcessing = "queue:processing"
	keyQueueDead       = "queue:dead"
	staleTimeout       = 5 * time.Minute
)

// RedisQueue implements Queue using Redis sorted sets.
//
// Priority queues (queue:high, queue:low) are sorted sets where the score is the
// enqueue timestamp (nanoseconds). Lower score = older = dequeued first (FIFO within priority).
//
// queue:processing is a sorted set (score = enqueue unix seconds) used to track
// in-flight jobs so a recovery goroutine can re-enqueue stale ones.
//
// queue:dead is a Redis list holding IDs of permanently failed jobs.
type RedisQueue struct {
	client *redis.Client
}

func NewRedisQueue(client *redis.Client) *RedisQueue {
	return &RedisQueue{client: client}
}

// Enqueue stores the job payload and pushes its ID into the right sorted set.
func (q *RedisQueue) Enqueue(ctx context.Context, job *models.Job) error {
	data, err := json.Marshal(job)
	if err != nil {
		return fmt.Errorf("marshal job: %w", err)
	}

	if err := q.client.Set(ctx, jobKey(job.ID), data, 0).Err(); err != nil {
		return fmt.Errorf("store job data: %w", err)
	}

	queueName := keyQueueLow
	if job.Priority == models.PriorityHigh {
		queueName = keyQueueHigh
	}

	return q.client.ZAdd(ctx, queueName, redis.Z{
		Score:  float64(time.Now().UnixNano()),
		Member: job.ID,
	}).Err()
}

// Dequeue atomically pops the oldest job from the highest non-empty priority queue.
// High priority is always drained before low priority.
func (q *RedisQueue) Dequeue(ctx context.Context) (*models.Job, error) {
	for _, queueName := range []string{keyQueueHigh, keyQueueLow} {
		results, err := q.client.ZPopMin(ctx, queueName, 1).Result()
		if err != nil && err != redis.Nil {
			return nil, fmt.Errorf("zpopmin %s: %w", queueName, err)
		}
		if len(results) == 0 {
			continue
		}

		jobID := results[0].Member.(string)

		// Track as in-flight
		if err := q.client.ZAdd(ctx, keyQueueProcessing, redis.Z{
			Score:  float64(time.Now().Unix()),
			Member: jobID,
		}).Err(); err != nil {
			// Non-fatal: job was already popped; best-effort tracking
			_ = err
		}

		data, err := q.client.Get(ctx, jobKey(jobID)).Bytes()
		if err != nil {
			return nil, fmt.Errorf("get job data %s: %w", jobID, err)
		}

		var job models.Job
		if err := json.Unmarshal(data, &job); err != nil {
			return nil, fmt.Errorf("unmarshal job %s: %w", jobID, err)
		}
		return &job, nil
	}

	return nil, nil
}

// Requeue moves a job back into its priority queue (e.g., for retry).
func (q *RedisQueue) Requeue(ctx context.Context, job *models.Job) error {
	q.client.ZRem(ctx, keyQueueProcessing, job.ID) //nolint:errcheck
	return q.Enqueue(ctx, job)
}

// MoveToDead persists the dead state and pushes the job ID onto the DLQ list.
func (q *RedisQueue) MoveToDead(ctx context.Context, job *models.Job) error {
	data, _ := json.Marshal(job)
	q.client.Set(ctx, jobKey(job.ID), data, 0) //nolint:errcheck
	q.client.ZRem(ctx, keyQueueProcessing, job.ID) //nolint:errcheck
	return q.client.LPush(ctx, keyQueueDead, job.ID).Err()
}

// AckProcessing removes a job ID from the in-flight tracking set.
func (q *RedisQueue) AckProcessing(ctx context.Context, jobID string) error {
	return q.client.ZRem(ctx, keyQueueProcessing, jobID).Err()
}

// Depths returns current item counts for all queues.
func (q *RedisQueue) Depths(ctx context.Context) (map[string]int64, error) {
	high, _ := q.client.ZCard(ctx, keyQueueHigh).Result()
	low, _ := q.client.ZCard(ctx, keyQueueLow).Result()
	processing, _ := q.client.ZCard(ctx, keyQueueProcessing).Result()
	dead, _ := q.client.LLen(ctx, keyQueueDead).Result()

	return map[string]int64{
		"high":       high,
		"low":        low,
		"processing": processing,
		"dead":       dead,
	}, nil
}

// RecoverStale finds jobs that have been processing longer than staleTimeout and
// re-enqueues them. This handles worker crashes without message loss.
func (q *RedisQueue) RecoverStale(ctx context.Context) error {
	cutoff := fmt.Sprintf("%d", time.Now().Add(-staleTimeout).Unix())

	staleIDs, err := q.client.ZRangeByScore(ctx, keyQueueProcessing, &redis.ZRangeBy{
		Min: "-inf",
		Max: cutoff,
	}).Result()
	if err != nil {
		return fmt.Errorf("scan processing set: %w", err)
	}

	for _, jobID := range staleIDs {
		data, err := q.client.Get(ctx, jobKey(jobID)).Bytes()
		if err != nil {
			// Job data gone — clean up tracking entry
			q.client.ZRem(ctx, keyQueueProcessing, jobID) //nolint:errcheck
			continue
		}

		var job models.Job
		if err := json.Unmarshal(data, &job); err != nil {
			continue
		}

		q.client.ZRem(ctx, keyQueueProcessing, jobID) //nolint:errcheck
		job.Status = models.StatusPending
		_ = q.Enqueue(ctx, &job)
	}

	return nil
}

func jobKey(id string) string {
	return "job:" + id
}
