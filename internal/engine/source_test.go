package engine

import (
	"context"
	"fmt"
	"net/http"
	"net/http/httptest"
	"strings"
	"sync"
	"testing"
	"time"
)

// sseServer is a configurable fake Wikimedia SSE endpoint. Each request is
// served from bodies[i] (the last one repeats for reconnects); Last-Event-ID
// headers are recorded per request so reconnect behaviour can be asserted.
type sseServer struct {
	mu       sync.Mutex
	hits     []string // Last-Event-ID per request
	respCode int      // 0 = 200 with SSE body
	bodies   []string
}

func (s *sseServer) ServeHTTP(w http.ResponseWriter, r *http.Request) {
	s.mu.Lock()
	n := len(s.hits)
	s.hits = append(s.hits, r.Header.Get("Last-Event-ID"))
	code, body := s.respCode, ""
	if len(s.bodies) > 0 {
		if n < len(s.bodies) {
			body = s.bodies[n]
		} else {
			body = s.bodies[len(s.bodies)-1]
		}
	}
	s.mu.Unlock()

	if code != 0 {
		w.WriteHeader(code)
		fmt.Fprint(w, body)
		return
	}
	w.Header().Set("Content-Type", "text/event-stream")
	w.WriteHeader(http.StatusOK)
	fl := w.(http.Flusher)
	fl.Flush()
	for _, line := range strings.Split(body, "\n") {
		fmt.Fprintln(w, line)
		fl.Flush()
	}
}

func (s *sseServer) lastEventIDs() []string {
	s.mu.Lock()
	defer s.mu.Unlock()
	out := make([]string, len(s.hits))
	copy(out, s.hits)
	return out
}

func newTestSource(srv *httptest.Server) *WikimediaSource {
	src := NewWikimediaSource(srv.URL)
	src.retryBase = 20 * time.Millisecond
	src.maxBackoff = 100 * time.Millisecond
	return src
}

const oneEvent = `data: {"id":1,"type":"edit","title":"Alpha","domain":"en.wikipedia.org","timestamp":"2026-01-01T00:00:00Z"}`

func TestSourceDeliversEvents(t *testing.T) {
	srv := httptest.NewServer(&sseServer{bodies: []string{
		oneEvent + "\n\n:ok\n\ndata: {\"id\":2,\"title\":\"Beta\",\"domain\":\"id.wikipedia.org\"}\n\n",
	}})
	defer srv.Close()

	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()
	ch, err := newTestSource(srv).Events(ctx)
	if err != nil {
		t.Fatalf("Events: %v", err)
	}

	var got []Event
	deadline := time.After(3 * time.Second)
	for len(got) < 2 {
		select {
		case ev, ok := <-ch:
			if !ok {
				t.Fatalf("channel closed after %d events", len(got))
			}
			got = append(got, ev)
		case <-deadline:
			t.Fatalf("timed out after %d events", len(got))
		}
	}
	if got[0].Title != "Alpha" || got[0].Lang != "en" || got[0].ID != "1" {
		t.Errorf("event 0 = %+v", got[0])
	}
	if got[1].Title != "Beta" || got[1].Lang != "id" {
		t.Errorf("event 1 = %+v", got[1])
	}
}

func TestSourceSkipsMalformedFrames(t *testing.T) {
	srv := httptest.NewServer(&sseServer{bodies: []string{
		"data: {oops not json\n\ndata: {\"id\":7,\"title\":\"Good\",\"domain\":\"en.wikipedia.org\"}\n\n",
	}})
	defer srv.Close()

	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()
	ch, _ := newTestSource(srv).Events(ctx)

	select {
	case ev := <-ch:
		if ev.Title != "Good" {
			t.Fatalf("first delivered event = %q, want Good", ev.Title)
		}
	case <-time.After(3 * time.Second):
		t.Fatal("no event delivered")
	}
}

// TestSourceReconnectsWithLastEventID proves the transparent reconnect: the
// server closes after one event, the client reconnects carrying Last-Event-ID
// so nothing is skipped.
func TestSourceReconnectsWithLastEventID(t *testing.T) {
	fake := &sseServer{bodies: []string{
		oneEvent + "\n\n",
		"data: {\"id\":2,\"title\":\"Beta\",\"domain\":\"en.wikipedia.org\"}\n\n",
	}}
	srv := httptest.NewServer(fake)
	defer srv.Close()

	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()
	src := newTestSource(srv)
	ch, _ := src.Events(ctx)

	var titles []string
	deadline := time.After(3 * time.Second)
	for len(titles) < 2 {
		select {
		case ev, ok := <-ch:
			if !ok {
				t.Fatalf("closed after %v", titles)
			}
			titles = append(titles, ev.Title)
		case <-deadline:
			t.Fatalf("timed out after %v", titles)
		}
	}
	if titles[0] != "Alpha" || titles[1] != "Beta" {
		t.Fatalf("titles = %v", titles)
	}
	ids := fake.lastEventIDs()
	if len(ids) < 2 {
		t.Fatalf("only %d requests served", len(ids))
	}
	if ids[0] != "" {
		t.Errorf("first request Last-Event-ID = %q, want empty", ids[0])
	}
	if ids[1] != "1" {
		t.Errorf("second request Last-Event-ID = %q, want 1", ids[1])
	}
}

func TestSourceStatusCallback(t *testing.T) {
	srv := httptest.NewServer(&sseServer{bodies: []string{oneEvent + "\n\n"}})
	defer srv.Close()

	statuses := make(chan bool, 8)
	src := newTestSource(srv)
	src.OnStatus = func(ok bool) { statuses <- ok }

	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()
	ch, _ := src.Events(ctx)

	select {
	case ev := <-ch:
		if ev.Title != "Alpha" {
			t.Fatalf("event = %+v", ev)
		}
	case <-time.After(3 * time.Second):
		t.Fatal("no event")
	}
	// The server closes the stream after the frame; the client must report
	// a drop (status false) when it EOFs/reconnects.
	sawFalse := false
	deadline := time.After(2 * time.Second)
	for !sawFalse {
		select {
		case ok := <-statuses:
			if !ok {
				sawFalse = true
			}
		case <-deadline:
			t.Fatal("no drop status reported")
		}
	}
}

func TestSourceNonOKStatus(t *testing.T) {
	srv := httptest.NewServer(&sseServer{respCode: 500, bodies: []string{"boom"}})
	defer srv.Close()

	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()
	src := newTestSource(srv)
	drops := make(chan bool, 8)
	src.OnStatus = func(ok bool) { drops <- ok }
	ch, _ := src.Events(ctx)

	select {
	case ok := <-drops:
		if ok {
			t.Fatal("500 response reported connected")
		}
	case <-time.After(2 * time.Second):
		t.Fatal("no status reported for 500")
	}
	select {
	case ev := <-ch:
		t.Fatalf("unexpected event on 500 stream: %+v", ev)
	case <-time.After(200 * time.Millisecond):
	}
}
