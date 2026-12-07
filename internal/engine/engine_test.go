package engine

import (
	"context"
	"io"
	"log/slog"
	"net/http"
	"net/http/httptest"
	"sync/atomic"
	"testing"
	"time"
)

func nopLogger() *slog.Logger { return slog.New(slog.NewTextHandler(io.Discard, nil)) }

func testEngineCfg() EngineConfig {
	return EngineConfig{
		SourceURL:  "http://unused.example/stream",
		Workers:    2,
		MaxRetries: 2,
		BaseDelay:  5 * time.Millisecond,
		MaxDelay:   20 * time.Millisecond,
	}
}

func newCountingServer(hits *int64) *httptest.Server {
	return httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		atomic.AddInt64(hits, 1)
		w.WriteHeader(http.StatusOK)
	}))
}

// chanSource is a deterministic EventSource backed by a pre-filled channel.
type chanSource struct{ ch chan Event }

func (c *chanSource) Events(context.Context) (<-chan Event, error) { return c.ch, nil }

// TestEngineRunConsumesSourceAndDrainsOnCancel wires a fake source through
// Engine.Run: events are consumed, fanned out to a webhook, and Run returns
// nil after the shutdown drain.
func TestEngineRunConsumesSourceAndDrainsOnCancel(t *testing.T) {
	var hits int64
	srv := newCountingServer(&hits)
	defer srv.Close()

	eng := NewEngine(testEngineCfg(), nopLogger())
	src := &chanSource{ch: make(chan Event, 4)}
	eng.Source = src
	eng.Hooks.Register(srv.URL, Filter{}, "")

	src.ch <- sampleEvent("One", "en")
	src.ch <- sampleEvent("Two", "en")
	src.ch <- sampleEvent("Three", "en")

	ctx, cancel := context.WithCancel(context.Background())
	done := make(chan error, 1)
	go func() { done <- eng.Run(ctx) }()

	eventually(t, "3 deliveries", func() bool { return eng.Stats.Delivered.Load() == 3 })
	if eng.Stats.Consumed.Load() != 3 {
		t.Fatalf("consumed = %d, want 3", eng.Stats.Consumed.Load())
	}

	cancel()
	select {
	case err := <-done:
		if err != nil {
			t.Fatalf("Run returned %v", err)
		}
	case <-time.After(3 * time.Second):
		t.Fatal("Run did not return after cancel")
	}
	if got := eng.Stats.Delivered.Load(); got != 3 {
		t.Fatalf("delivered after drain = %d, want 3", got)
	}
	if hits := atomic.LoadInt64(&hits); hits != 3 {
		t.Fatalf("webhook hits = %d, want 3", hits)
	}
}

// TestEngineDispatchInjectsEvent covers the POST /api/events path.
func TestEngineDispatchInjectsEvent(t *testing.T) {
	var hits int64
	srv := newCountingServer(&hits)
	defer srv.Close()

	eng := NewEngine(testEngineCfg(), nopLogger())
	eng.Hooks.Register(srv.URL, Filter{}, "")
	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()
	eng.Disp.Start(ctx)

	if n := eng.Dispatch(ctx, sampleEvent("Injected", "en")); n != 1 {
		t.Fatalf("Dispatch enqueued %d, want 1", n)
	}
	eventually(t, "delivered", func() bool { return eng.Stats.Delivered.Load() == 1 })
	eng.Disp.Close()
	eng.Disp.Wait()
	if eng.Stats.Consumed.Load() != 1 {
		t.Fatalf("consumed = %d", eng.Stats.Consumed.Load())
	}
}

func TestEngineSourceName(t *testing.T) {
	eng := NewEngine(EngineConfig{SourceURL: "https://stream.example/x"}, nopLogger())
	if eng.SourceName() != "https://stream.example/x" {
		t.Fatalf("SourceName = %q", eng.SourceName())
	}
}
