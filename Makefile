BASE_URL  ?= http://localhost:8080
ADMIN_KEY ?= dev-admin-key

.PHONY: up down logs test burst build

up:            ## build and start the service and Redis
	docker compose up --build -d

down:
	docker compose down

logs:          ## follow the structured JSON logs
	docker compose logs -f app

test:          ## needs redis-server on PATH, or REDIS_TEST_URL=redis://host:port
	go vet ./...
	go test ./... -count=1 -race

build:
	go build -o bin/server ./cmd/server
	go build -o bin/burst ./cmd/burst

burst:         ## make burst BASE_URL=https://your-service ADMIN_KEY=...
	ADMIN_KEY=$(ADMIN_KEY) ./burst.sh $(BASE_URL) $(ARGS)
