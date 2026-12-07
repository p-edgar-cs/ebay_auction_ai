DB_URL ?= postgres://auction:auction@localhost:5432/auction?sslmode=disable

.PHONY: up down tidy run build test inspect

up:      ## start Postgres, Redis, Kafka
	docker compose up -d

down:    ## stop and wipe volumes (re-seeds on next `up`)
	docker compose down -v

tidy:    ## resolve dependencies, write go.sum
	go mod tidy

run:     ## REST + SSE + MCP(HTTP) + Kafka workers on :8080
	go run ./cmd/server

build:   ## build both binaries into ./bin
	go build -o bin/server ./cmd/server
	go build -o bin/mcp-stdio ./cmd/mcp-stdio

test:    ## integration tests (need `make up` first)
	TEST_DATABASE_URL="$(DB_URL)" go test -race -count=1 ./...

inspect: ## explore the MCP tools in a browser UI
	DATABASE_URL="$(DB_URL)" AUCTION_USER_ID=1 npx @modelcontextprotocol/inspector ./bin/mcp-stdio
