# event-to-webhook

Live Event-to-Webhook Engine in Go: consumes the Wikimedia **recentchange** SSE stream in real time, filters events, and delivers them to registered webhook URLs through a **worker pool** with exponential-backoff retry, **HMAC-SHA256** signing, a **dead-letter queue** and a built-in **sandbox receiver** — with a single-binary UI (`html/template` + HTMX, `go:embed`).

![Demo](docs/demo.gif)

**Live demo:** <https://events.syawqy.my.id>

Zero dependencies outside the standard library. One binary, one command, no database.

---

## Why

Webhook delivery is a classic distributed-systems problem in miniature: an upstream event stream, N consumers, flaky networks, ordering, retries, backpressure and shutdown. This project demonstrates those mechanics — concurrency, memory discipline and graceful shutdown — in one honest, observable service: every delivery attempt is visible in the UI (status, attempt number, duration), so the retry / dead-letter behaviour can be watched live instead of trusted in a README.

## Features

- **Live SSE consumer** — `https://stream.wikimedia.org/v2/stream/recentchange`, transparent reconnect with exponential backoff (1s → 30s) and `Last-Event-ID` resume so no event is skipped.
- **Worker-pool dispatcher** — bounded buffered queue (backpressure), N worker goroutines, fan-out to every matching webhook.
- **Exponential-backoff retry** — per-delivery attempts with capped delay; retry sleeps honour shutdown so the drain never stalls.
- **HMAC-SHA256 signatures** — every POST carries `X-Signature: sha256=<hex>`; the sandbox inbox verifies it and shows Valid/Invalid per payload.
- **Dead-letter queue** — deliveries that exhaust retries land in a bounded DLQ ring, visible in the UI.
- **Built-in sandbox receivers** — `POST /sandbox/webhook/ok` (always 200, verifies HMAC) and `POST /sandbox/webhook/flaky` (40% hard fail / 20% slow / 40% ok) to demonstrate retries live; both are 1-click presets in the registration form.
- **Graceful shutdown** — SIGINT/SIGTERM closes the queue, workers drain whatever is already queued, in-flight requests finish (`context.WithoutCancel`), then the process exits.
- **Live UI** — registration form with filters, delivery-log panel, sandbox inbox, DLQ panel and stats, all refreshed over HTMX partials. No build step, no CDN.

## Architecture

```mermaid
flowchart LR
  W[Wikimedia SSE stream] -->|recentchange frames| S[WikimediaSource\nreconnect + Last-Event-ID]
  S -->|chan Event| E[Engine\nconsume counter]
  E -->|Submit| Q[(buffered queue\nbackpressure)]
  Q --> D1[Worker 1]
  Q --> D2[Worker N]
  D1 -->|POST + X-Signature| T[Webhook targets\nincl. sandbox ok / flaky]
  D1 -->|retry backoff| Q
  D1 -->|exhausted| DLQ[(Dead-letter queue)]
  D1 --> L[(Delivery log ring)]
  T -->|payload| I[(Sandbox inbox\nHMAC verdict)]
  U[Browser / HTMX] -->|poll partials| L
  U -->|poll partials| I
  U -->|poll partials| DLQ
```

## Quick start

```bash
make up     # docker compose up --build -d  → UI on http://localhost:8821
make run    # or run the binary locally against the live stream
make test   # go test -race ./...
make load   # hey/k6 load test against a running instance
make down
```

Configuration is via environment: `PORT` (default `:8821`), `STREAM_URL`, `WORKERS`.

## Tests

`make test` runs the full suite with the race detector. The source is tested against a fake SSE server (httptest) covering parse, malformed-frame skip, reconnect-with-`Last-Event-ID`, status callbacks and non-200 streams; the dispatcher is tested for signed delivery, retry-then-success, dead-lettering, fan-out filtering, drain-on-shutdown and inbox verification; the server is tested end-to-end over httptest.

```text
$ go test -race ./...
?       github.com/syawqy/event-to-webhook/cmd/event-to-webhook        [no test files]
ok      github.com/syawqy/event-to-webhook/internal/engine             1.558s
ok      github.com/syawqy/event-to-webhook/internal/server             1.026s
```

## Load test

`make load` (`scripts/load.sh`, prefers `hey`, falls back to `k6`) POSTs recentchange-shaped events to `/api/events` for 10 seconds:

```text
Summary:
  Total:              10.0058 secs
  Slowest:            0.0277 secs
  Fastest:            0.0001 secs
  Total data:         10573569 bytes
Status code distribution:
  [202]               55359 responses
```

~5.5k req/s on a 2-core VPS with the SSE stream running concurrently; the queue absorbs bursts and workers keep up (backpressure only if the queue fills).

## Technical decisions

- **Standard library only.** `net/http` + `bufio.Scanner` is enough for SSE; adding a client library would hide the very mechanics this repo demonstrates. Trade-off: manual frame parsing (~60 lines) instead of a maintained parser.
- **Worker pool with a bounded queue, not unbounded goroutines-per-event.** The channel buffer is the backpressure point: `Submit` blocks when the queue is full instead of spawning without limit. Trade-off: a stalled webhook slows the stream consumer rather than eating memory.
- **Retry inside the worker (`process` recursion), not a timer wheel.** Retries re-enter the same worker goroutine after a backoff sleep that honours the lifecycle context — simpler ordering per delivery, and shutdown drains instead of stalling on sleeps. Trade-off: a retrying webhook blocks one worker slot (acceptable with N workers).
- **`context.WithoutCancel` for in-flight attempts.** Delivery requests must survive shutdown to finish; the per-request client timeout still bounds them. Trade-off: a hung webhook delays drain up to the timeout.
- **HMAC over a shared secret per webhook, verified in the sandbox against all secrets.** The sandbox receiver cannot know which webhook is calling it, so verification tries every registered secret. Trade-off: O(webhooks) verification cost on inbox writes.
- **Ring-buffer stores (logs / inbox / DLQ) instead of a database.** The UI polls partials; bounded rings keep memory flat and the binary storage-free. Trade-off: history beyond the ring capacity is lost (documented in the UI).
- **`go:embed` for templates + htmx.** One artifact ships UI and logic; no asset server, no CDN, reproducible builds. Trade-off: UI changes require a rebuild (fine for a demo service).
- **In-memory webhook registry.** Registration is runtime state, not domain data; persisting it would imply a storage story this service does not need. Trade-off: webhooks reset on restart.

## HTTP surface

| Method & path | Purpose |
| --- | --- |
| `GET /` | Dashboard UI (webhooks, logs, inbox, DLQ, stats) |
| `GET /partials/*` | HTMX partials polled by the UI |
| `POST /webhooks` | Register a webhook (url, secret, keyword/lang filters) |
| `POST /webhooks/delete` | Remove a webhook by id |
| `POST /api/events` | Inject a recentchange-shaped event (load test / demos) |
| `GET /api/stats` | Counters JSON (consumed, delivered, retries, dead letters…) |
| `POST /sandbox/webhook/ok` | Sandbox receiver: always 200, verifies HMAC |
| `POST /sandbox/webhook/flaky` | Sandbox receiver: random 500 / slow / ok |
| `GET /healthz` | Liveness probe |

Headers sent to webhooks: `X-Signature` (`sha256=<hex>`), `X-Event-Id`, `X-Delivery-Attempt`, `Content-Type: application/json`.

## Repository layout

```text
cmd/event-to-webhook/   main: flags, engine wiring, graceful shutdown
internal/engine/        SSE source, dispatcher, stores (logs/DLQ/inbox/stats)
internal/server/        HTTP surface, embedded templates + htmx
scripts/load.sh         hey/k6 load harness
```
## E2E against the live deployment

`make e2e` replays the real user flow against the deployed web app at
<https://events.syawqy.my.id> (override with `E2E_BASE_URL`): register the
sandbox receiver through the form endpoint, inject an event through the public
API, then watch the delivery land in the sandbox inbox with a verified HMAC —
and the live log panel show `200 OK`. Skipped when the variable is unset, so
`make test` stays fully offline.

```text
$ make e2e
--- PASS: TestE2EDashboardServesUI (0.03s)
--- PASS: TestE2EWebhookDeliveryFlow (3.30s)
PASS
ok  	github.com/syawqy/event-to-webhook/e2e	3.333s
```
