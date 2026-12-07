package engine

import (
	"context"
	"net/http"
	"net/http/httptest"
	"sync/atomic"
	"testing"
	"time"
)

func newTestStack(t *testing.T, cfg DispatcherConfig) (*Dispatcher, *WebhookStore, *LogStore, *DeadLetterQueue, *Stats) {
	t.Helper()
	hooks := NewWebhookStore()
	logs := NewLogStore(200)
	dlq := NewDeadLetterQueue(50)
	stats := &Stats{StartedAt: time.Now().UTC()}
	d := NewDispatcher(cfg, hooks, logs, dlq, stats)
	return d, hooks, logs, dlq, stats
}

func testCfg() DispatcherConfig {
	return DispatcherConfig{Workers: 2, QueueSize: 16, MaxRetries: 3, BaseDelay: 5 * time.Millisecond, MaxDelay: 40 * time.Millisecond, Timeout: 2 * time.Second}
}

func eventually(t *testing.T, what string, fn func() bool) {
	t.Helper()
	deadline := time.Now().Add(3 * time.Second)
	for time.Now().Before(deadline) {
		if fn() {
			return
		}
		time.Sleep(5 * time.Millisecond)
	}
	t.Fatalf("condition never met: %s", what)
}

func sampleEvent(title, lang string) Event {
	return Event{ID: "42", Title: title, Lang: lang, Wiki: lang + ".wikipedia.org"}
}

func mustPayload(t *testing.T, ev Event) []byte {
	t.Helper()
	b, err := ev.Payload()
	if err != nil {
		t.Fatal(err)
	}
	return b
}

// TestSubmitDeliversSignedPayload: happy path — one matching webhook, one
// signed POST, one "200 OK" log row.
func TestSubmitDeliversSignedPayload(t *testing.T) {
	var gotSig, gotEventID, gotBody atomic.Value
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		buf := make([]byte, r.ContentLength)
		r.Body.Read(buf)
		gotBody.Store(string(buf))
		gotSig.Store(r.Header.Get("X-Signature"))
		gotEventID.Store(r.Header.Get("X-Event-Id"))
		w.WriteHeader(http.StatusOK)
	}))
	defer srv.Close()

	d, hooks, logs, _, stats := newTestStack(t, testCfg())
	hooks.Register(srv.URL, Filter{}, "sekret")
	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()
	d.Start(ctx)

	ev := sampleEvent("Berlin", "de")
	if n := d.Submit(ctx, ev); n != 1 {
		t.Fatalf("Submit enqueued %d, want 1", n)
	}
	eventually(t, "delivered", func() bool { return stats.Delivered.Load() == 1 })
	d.Close()
	d.Wait()

	want := "sha256=" + Sign("sekret", mustPayload(t, ev))
	if got := gotSig.Load().(string); got != want {
		t.Errorf("X-Signature = %q, want %q", got, want)
	}
	if got := gotEventID.Load().(string); got != "42" {
		t.Errorf("X-Event-Id = %q, want 42", got)
	}
	if got := gotBody.Load().(string); got != string(mustPayload(t, ev)) {
		t.Errorf("body = %q", got)
	}
	snap := logs.Snapshot()
	if len(snap) != 1 || snap[0].Status != "200 OK" {
		t.Fatalf("logs = %+v", snap)
	}
}

// TestRetryThenSuccess: flaky webhook fails twice, succeeds on attempt 3.
func TestRetryThenSuccess(t *testing.T) {
	var hits atomic.Int64
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if hits.Add(1) < 3 {
			w.WriteHeader(http.StatusInternalServerError)
			return
		}
		w.WriteHeader(http.StatusOK)
	}))
	defer srv.Close()

	cfg := testCfg()
	cfg.MaxRetries = 3
	d, hooks, logs, _, stats := newTestStack(t, cfg)
	hooks.Register(srv.URL, Filter{}, "")
	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()
	d.Start(ctx)
	d.Submit(ctx, sampleEvent("Jakarta", "id"))

	eventually(t, "retry success", func() bool { return stats.Delivered.Load() == 1 && stats.Retries.Load() == 2 })
	d.Close()
	d.Wait()

	var sawRetry1, sawRetry2 bool
	for _, e := range logs.Snapshot() {
		if e.Status == "Retrying #1" {
			sawRetry1 = true
		}
		if e.Status == "Retrying #2" {
			sawRetry2 = true
		}
	}
	if !sawRetry1 || !sawRetry2 {
		t.Fatalf("missing retry log rows: %+v", logs.Snapshot())
	}
}

// TestDeadLetterAfterExhaustedRetries: always-failing webhook ends in DLQ.
func TestDeadLetterAfterExhaustedRetries(t *testing.T) {
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		w.WriteHeader(http.StatusBadGateway)
	}))
	defer srv.Close()

	cfg := testCfg()
	cfg.MaxRetries = 2
	d, hooks, logs, dlq, stats := newTestStack(t, cfg)
	hooks.Register(srv.URL, Filter{}, "")
	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()
	d.Start(ctx)
	d.Submit(ctx, sampleEvent("Ups", "en"))

	eventually(t, "dead letter", func() bool { return stats.DeadLetters.Load() == 1 && dlq.Len() == 1 })
	d.Close()
	d.Wait()

	dl := dlq.Snapshot()[0]
	if dl.Attempts != 2 || dl.EventTitle != "Ups" {
		t.Fatalf("dead letter = %+v", dl)
	}
	found := false
	for _, e := range logs.Snapshot() {
		if e.Status == "Dead Letter" {
			found = true
		}
	}
	if !found {
		t.Fatal("no Dead Letter log row")
	}
}

// TestCloseDrainsQueue: queued deliveries finish during shutdown (the
// graceful-shutdown drain), none are lost.
func TestCloseDrainsQueue(t *testing.T) {
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		time.Sleep(30 * time.Millisecond)
		w.WriteHeader(http.StatusOK)
	}))
	defer srv.Close()

	cfg := testCfg()
	cfg.Workers = 1
	d, hooks, _, _, stats := newTestStack(t, cfg)
	hooks.Register(srv.URL, Filter{}, "")
	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()
	d.Start(ctx)

	const n = 8
	for range n {
		d.Submit(ctx, sampleEvent("E", "en"))
	}
	d.Close()
	d.Wait() // must not return before the queue is drained

	if got := stats.Delivered.Load(); got != n {
		t.Fatalf("delivered %d after drain, want %d", got, n)
	}
}

// TestSubmitFansOutToMatchingWebhooks: filters decide fan-out count.
func TestSubmitFansOutToMatchingWebhooks(t *testing.T) {
	var hitsA, hitsB atomic.Int64
	srvA := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) { hitsA.Add(1); w.WriteHeader(200) }))
	srvB := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) { hitsB.Add(1); w.WriteHeader(200) }))
	defer srvA.Close()
	defer srvB.Close()

	d, hooks, _, _, _ := newTestStack(t, testCfg())
	hooks.Register(srvA.URL, Filter{Langs: []string{"en"}}, "")
	hooks.Register(srvB.URL, Filter{Keywords: []string{"alpha"}}, "")
	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()
	d.Start(ctx)

	if n := d.Submit(ctx, sampleEvent("Alpha One", "en")); n != 2 {
		t.Fatalf("alpha/en enqueued %d, want 2", n)
	}
	if n := d.Submit(ctx, sampleEvent("Beta", "en")); n != 1 {
		t.Fatalf("beta/en enqueued %d, want 1", n)
	}
	if n := d.Submit(ctx, sampleEvent("Alpha", "id")); n != 1 {
		t.Fatalf("alpha/id enqueued %d, want 1", n)
	}
	eventually(t, "4 deliveries (2+2)", func() bool { return hitsA.Load() == 2 && hitsB.Load() == 2 })
	d.Close()
	d.Wait()
}

func TestVerifyInbox(t *testing.T) {
	d, hooks, _, _, _ := newTestStack(t, testCfg())
	hooks.Register("http://unused", Filter{}, "topsecret")
	body := []byte(`{"title":"x"}`)

	if !d.VerifyInbox(body, "sha256="+Sign("topsecret", body)) {
		t.Error("valid signature rejected")
	}
	if d.VerifyInbox(body, "sha256="+Sign("other", body)) {
		t.Error("wrong secret accepted")
	}
	if d.VerifyInbox(body, "") {
		t.Error("empty signature accepted")
	}
	if d.VerifyInbox([]byte("tampered"), Sign("topsecret", body)) {
		t.Error("tampered body accepted")
	}
}
