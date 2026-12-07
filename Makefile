PORT          ?= 8821
STREAM_URL    ?= https://stream.wikimedia.org/v2/stream/recentchange
WORKERS       ?= 4
BIN           := bin/event-to-webhook

.PHONY: up down test check run build load clean e2e

## up: build and run via docker compose (binds 127.0.0.1:$(PORT))
up:
	docker compose up --build -d

## down: stop the compose stack
down:
	docker compose down

## test: full test suite with the race detector
test:
	go test -race ./...

## check: vet + test (no race)
check:
	go vet ./...
	go test ./...

## run: build and run locally against the live Wikimedia stream
run: build
	PORT=$(PORT) STREAM_URL=$(STREAM_URL) WORKERS=$(WORKERS) ./$(BIN)

## build: compile the binary
build:
	CGO_ENABLED=0 go build -trimpath -o $(BIN) ./cmd/event-to-webhook

## load: short load test against a running instance (needs hey or k6)
load:
	./scripts/load.sh $(PORT)

## clean: remove build artifacts
clean:
	rm -rf $(BIN)
## e2e: end-to-end flow against the deployed web app (public URL)
e2e:
	E2E_BASE_URL=$${E2E_BASE_URL:-https://events.syawqy.my.id} go test ./e2e/ -v -timeout 180s
