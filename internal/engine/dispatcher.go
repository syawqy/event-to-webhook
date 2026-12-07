package engine

import (
	"bytes"
	"context"
	"fmt"
	"io"
	"net/http"
	"strconv"
	"sync"
	"sync/atomic"
	"time"
)

// Webhook is one registered delivery target.
type Webhook struct {
	ID        string    `json:"id"`
	URL       string    `json:"url"`
	Secret    string    `json:"-"`
	Filter    Filter    `json:"filter"`
	CreatedAt time.Time `json:"created_at"`
}

// WebhookStore is the in-memory registry of webhook targets.
type WebhookStore struct {
	mu    sync.RWMutex
	items []Webhook
	next  int
}

func NewWebhookStore() *WebhookStore { return &WebhookStore{} }

// Register adds a webhook and returns it.
func (s *WebhookStore) Register(url string, f Filter, secret string) Webhook {
	s.mu.Lock()
	defer s.mu.Unlock()
	s.next++
	w := Webhook{
		ID:        fmt.Sprintf("wh-%d", s.next),
		URL:       url,
		Secret:    secret,
		Filter:    f,
		CreatedAt: time.Now().UTC(),
	}
	s.items = append(s.items, w)
	return w
}

// Remove deletes a webhook by ID.
func (s *WebhookStore) Remove(id string) bool {
	s.mu.Lock()
	defer s.mu.Unlock()
	for i, w := range s.items {
		if w.ID == id {
			s.items = append(s.items[:i], s.items[i+1:]...)
			return true
		}
	}
	return false
}

// List returns a snapshot copy.
func (s *WebhookStore) List() []Webhook {
	s.mu.RLock()
	defer s.mu.RUnlock()
	out := make([]Webhook, len(s.items))
	copy(out, s.items)
	return out
}

func (s *WebhookStore) Len() int {
	s.mu.RLock()
	defer s.mu.RUnlock()
	return len(s.items)
}

// ---------------------------------------------------------------------------
// Dispatcher: worker pool + retry + DLQ
// ---------------------------------------------------------------------------

// DispatcherConfig tunes the worker pool.
type DispatcherConfig struct {
	Workers    int           // goroutines pulling from the queue (default 4)
	QueueSize  int           // buffered channel size / backpressure (default 256)
	MaxRetries int           // total attempts per delivery (default 3)
	BaseDelay  time.Duration // first retry backoff (default 250ms)
	MaxDelay   time.Duration // backoff cap (default 10s)
	Timeout    time.Duration // per-request timeout (default 5s)
}

func defaultDispatcherConfig() DispatcherConfig {
	return DispatcherConfig{
		Workers:    4,
		QueueSize:  256,
		MaxRetries: 3,
		BaseDelay:  250 * time.Millisecond,
		MaxDelay:   10 * time.Second,
		Timeout:    5 * time.Second,
	}
}

type delivery struct {
	event   Event
	webhook Webhook
	attempt int // 1-based
	payload []byte
}

// Dispatcher fans events out to matching webhooks through a bounded queue and
// a pool of worker goroutines.
//
// Concurrency notes:
//   - Submit may be called concurrently (stream loop + HTTP inject API);
//     sends go straight into the buffered queue and release on ctx cancel.
//   - Close signals workers via a done channel (never closes the queue, so a
//     racing Submit cannot panic). Workers then flush whatever is already
//     queued — that is the graceful-shutdown drain.
//   - The lifecycle context is stored in an atomic.Value so workers can read
//     it lock-free while retry sleeps honour cancellation.
type Dispatcher struct {
	cfg    DispatcherConfig
	hooks  *WebhookStore
	logs   *LogStore
	dlq    *DeadLetterQueue
	stats  *Stats
	client *http.Client
	queue  chan delivery

	ctxVal atomic.Value // context.Context
	done   chan struct{}
	once   sync.Once
	wg     sync.WaitGroup
}

// NewDispatcher builds a dispatcher with sanitized config. Start it with
// Start(ctx); Submit fans events out; Close+Wait drain on shutdown.
func NewDispatcher(cfg DispatcherConfig, hooks *WebhookStore, logs *LogStore, dlq *DeadLetterQueue, stats *Stats) *Dispatcher {
	if cfg.Workers < 1 {
		cfg.Workers = 1
	}
	if cfg.QueueSize < 1 {
		cfg.QueueSize = 1
	}
	if cfg.MaxRetries < 1 {
		cfg.MaxRetries = 1
	}
	if cfg.BaseDelay <= 0 {
		cfg.BaseDelay = 250 * time.Millisecond
	}
	if cfg.MaxDelay < cfg.BaseDelay {
		cfg.MaxDelay = cfg.BaseDelay
	}
	if cfg.Timeout <= 0 {
		cfg.Timeout = 5 * time.Second
	}
	return &Dispatcher{
		cfg:    cfg,
		hooks:  hooks,
		logs:   logs,
		dlq:    dlq,
		stats:  stats,
		client: &http.Client{Timeout: cfg.Timeout},
		queue:  make(chan delivery, cfg.QueueSize),
		done:   make(chan struct{}),
	}
}

// Start spawns the worker goroutines.
func (d *Dispatcher) Start(ctx context.Context) {
	d.ctxVal.Store(ctx)
	d.wg.Add(d.cfg.Workers)
	for range d.cfg.Workers {
		go d.worker()
	}
}

// Close signals shutdown. Workers finish the deliveries already queued (the
// drain) and exit. Wait blocks until they are gone.
func (d *Dispatcher) Close() { d.once.Do(func() { close(d.done) }) }

// Wait blocks until every worker has finished draining.
func (d *Dispatcher) Wait() { d.wg.Wait() }

// Submit fans one event out to every matching webhook. Blocks while the queue
// is full (backpressure) and releases on ctx cancel. Returns how many
// deliveries were enqueued.
func (d *Dispatcher) Submit(ctx context.Context, ev Event) int {
	var matched []Webhook
	for _, w := range d.hooks.List() {
		if w.Filter.Match(ev) {
			matched = append(matched, w)
		}
	}
	if len(matched) == 0 {
		return 0
	}
	payload, err := ev.Payload()
	if err != nil {
		return 0
	}
	sent := 0
	for _, w := range matched {
		select {
		case d.queue <- delivery{event: ev, webhook: w, attempt: 1, payload: payload}:
			sent++
		case <-ctx.Done():
			return sent
		case <-d.done:
			return sent
		}
	}
	return sent
}

func (d *Dispatcher) worker() {
	defer d.wg.Done()
	for {
		select {
		case dl := <-d.queue:
			d.process(dl)
		case <-d.done:
			d.drain()
			return
		}
	}
}

// drain processes whatever is already queued, then returns.
func (d *Dispatcher) drain() {
	for {
		select {
		case dl := <-d.queue:
			d.process(dl)
		default:
			return
		}
	}
}

// process performs one attempt, then either retries (with backoff), records a
// dead letter, or logs success. Retry sleeps honour the lifecycle ctx so
// shutdown drains instead of stalling on backoff.
func (d *Dispatcher) process(dl delivery) {
	dur, err := d.attempt(dl)
	switch {
	case err == nil:
		d.stats.Delivered.Add(1)
		d.logs.Add(LogEntry{
			At: time.Now().UTC(), Title: dl.event.Title, Wiki: dl.event.Wiki,
			Webhook: dl.webhook.URL, Status: "200 OK", Attempt: dl.attempt, Duration: dur,
		})
	case dl.attempt < d.cfg.MaxRetries:
		d.stats.Retries.Add(1)
		d.logs.Add(LogEntry{
			At: time.Now().UTC(), Title: dl.event.Title, Wiki: dl.event.Wiki,
			Webhook: dl.webhook.URL, Status: fmt.Sprintf("Retrying #%d", dl.attempt),
			Attempt: dl.attempt, Duration: dur, Err: err.Error(),
		})
		delay := BackoffDelay(d.cfg.BaseDelay, d.cfg.MaxDelay, dl.attempt)
		timer := time.NewTimer(delay)
		select {
		case <-timer.C:
		case <-d.context().Done():
			timer.Stop()
			return
		}
		dl.attempt++
		d.process(dl)
	default:
		d.stats.DeadLetters.Add(1)
		d.dlq.Add(DeadLetter{
			At: time.Now().UTC(), EventTitle: dl.event.Title, Wiki: dl.event.Wiki,
			WebhookURL: dl.webhook.URL, Attempts: dl.attempt, LastError: err.Error(),
		})
		d.logs.Add(LogEntry{
			At: time.Now().UTC(), Title: dl.event.Title, Wiki: dl.event.Wiki,
			Webhook: dl.webhook.URL, Status: "Dead Letter", Attempt: dl.attempt,
			Duration: dur, Err: err.Error(),
		})
	}
}

func (d *Dispatcher) context() context.Context {
	if v := d.ctxVal.Load(); v != nil {
		return v.(context.Context)
	}
	return context.Background()
}

// attempt issues one signed HTTP POST for a delivery. The request context is
// detached from cancellation (WithoutCancel) so in-flight deliveries finish
// during shutdown; the per-request client timeout still bounds them.
func (d *Dispatcher) attempt(dl delivery) (time.Duration, error) {
	req, err := http.NewRequestWithContext(context.WithoutCancel(d.context()),
		http.MethodPost, dl.webhook.URL, bytes.NewReader(dl.payload))
	if err != nil {
		return 0, err
	}
	req.Header.Set("Content-Type", "application/json")
	req.Header.Set("User-Agent", "event-to-webhook/1.0")
	req.Header.Set("X-Signature", "sha256="+Sign(dl.webhook.Secret, dl.payload))
	req.Header.Set("X-Event-Id", dl.event.ID)
	req.Header.Set("X-Delivery-Attempt", strconv.Itoa(dl.attempt))

	start := time.Now()
	resp, err := d.client.Do(req)
	dur := time.Since(start)
	if err != nil {
		return dur, err
	}
	body, _ := io.ReadAll(io.LimitReader(resp.Body, 4096))
	resp.Body.Close()
	if resp.StatusCode < 200 || resp.StatusCode > 299 {
		return dur, fmt.Errorf("webhook returned %d: %s", resp.StatusCode, truncate(string(body), 120))
	}
	return dur, nil
}

// VerifyInbox checks a sandbox payload signature against every registered
// webhook secret (the sandbox cannot know which webhook is calling it).
func (d *Dispatcher) VerifyInbox(body []byte, signature string) bool {
	if signature == "" {
		return false
	}
	for _, w := range d.hooks.List() {
		if Verify(w.Secret, body, signature) {
			return true
		}
	}
	return false
}

// Stats returns the shared stats store (handy for tests).
func (d *Dispatcher) Stats() *Stats { return d.stats }

func truncate(s string, n int) string {
	if len(s) <= n {
		return s
	}
	return s[:n] + "…"
}
