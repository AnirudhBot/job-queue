.PHONY: all build run-server run-worker docker-up docker-down tidy test

# ── Local development ──────────────────────────────────────────────────────────

all: build

tidy:
	go mod tidy

build:
	go build ./...

run-server:
	go run ./cmd/server

run-worker:
	go run ./cmd/worker

test:
	go test ./... -v -race -timeout 60s

# ── Docker Compose ─────────────────────────────────────────────────────────────

docker-up:
	docker compose up --build -d

docker-down:
	docker compose down -v

docker-logs:
	docker compose logs -f

# Scale workers: make docker-scale N=3
docker-scale:
	docker compose up --scale worker=$(N) -d

# ── Smoke tests (requires server running on :8080) ─────────────────────────────

smoke-submit:
	curl -s -X POST http://localhost:8080/api/v1/jobs \
	  -H 'Content-Type: application/json' \
	  -d '{"type":"email","payload":{"to":"test@example.com","subject":"Hello"},"priority":1}' | jq .

smoke-status:
	@echo "Usage: make smoke-status ID=<job-id>"
	curl -s http://localhost:8080/api/v1/jobs/$(ID) | jq .

smoke-dashboard:
	curl -s http://localhost:8080/dashboard | jq .

smoke-health:
	curl -s http://localhost:8080/health | jq .
