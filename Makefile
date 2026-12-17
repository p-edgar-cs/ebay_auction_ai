.PHONY: up down tidy run build test inspect

up:      ## start Redis
	docker compose up -d

down:    ## stop and wipe volumes (re-seeds on next `up`)
	docker compose down -v

tidy:    ## resolve dependencies, write go.sum
	go mod tidy


build:   ## build both binaries into ./bin
	go build -o bin/mcp-stdio ./cmd/mcp-stdio

