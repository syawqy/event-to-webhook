package engine

import (
	"bufio"
	"bytes"
	"context"
	"fmt"
	"io"
	"log/slog"
	"net/http"
	"strings"
	"time"
)

// EventSource is the contract between the engine and whatever produces
// events. The Wikimedia SSE client implements it; tests inject a fake so the
// suite is deterministic.
type EventSource interface {
	// Events returns a channel of events. The channel is closed when ctx is
	// cancelled (after any in-flight reconnect backoff).
	Events(ctx context.Context) (<-chan Event, error)
}

// WikimediaSource consumes the recentchange Server-Sent Events stream.
type WikimediaSource struct {
	URL       string
	Client    *http.Client
	UserAgent string

	// OnStatus is called with true when a stream connection is established
	// and false when it drops. Optional; used for the UI status indicator.
	OnStatus func(connected bool)
	// Log receives reconnect diagnostics. Optional.
	Log *slog.Logger

	maxBackoff time.Duration
	retryBase  time.Duration // first reconnect backoff (default 1s; tests shrink it)
}

// NewWikimediaSource builds a source with sane defaults.
func NewWikimediaSource(url string) *WikimediaSource {
	return &WikimediaSource{
		URL:        url,
		Client:     &http.Client{Timeout: 0}, // streaming: no overall deadline
		UserAgent:  "event-to-webhook/1.0 (+https://github.com/syawqy/event-to-webhook)",
		maxBackoff: 30 * time.Second,
	}
}

// Events implements EventSource. It connects, parses SSE frames, and
// transparently reconnects with exponential backoff (1s → 30s), resuming via
// the Last-Event-ID header so no events are skipped.
func (s *WikimediaSource) Events(ctx context.Context) (<-chan Event, error) {
	ch := make(chan Event, 16)
	go func() {
		defer close(ch)
		backoff := s.initialBackoff()
		var lastID string
		for ctx.Err() == nil {
			rid, err := s.readStream(ctx, ch, lastID)
			lastID = rid
			if ctx.Err() != nil {
				return
			}
			if err == nil {
				backoff = s.initialBackoff() // clean EOF: reset backoff
			}
			if s.OnStatus != nil {
				s.OnStatus(false)
			}
			if err != nil && s.Log != nil {
				s.Log.Warn("stream interrupted, reconnecting", "err", err, "retry_in", backoff)
			}
			select {
			case <-time.After(backoff):
			case <-ctx.Done():
				return
			}
			backoff *= 2
			if backoff > s.maxBackoff {
				backoff = s.maxBackoff
			}
		}
	}()
	return ch, nil
}

// initialBackoff returns the first reconnect delay (test-tunable).
func (s *WikimediaSource) initialBackoff() time.Duration {
	if s.retryBase > 0 {
		return s.retryBase
	}
	return time.Second
}

// readStream consumes one SSE connection until it ends (clean EOF, error, or
// cancellation). It returns the last event ID seen so the caller can resume
// with Last-Event-ID on reconnect.
func (s *WikimediaSource) readStream(ctx context.Context, ch chan<- Event, lastID string) (string, error) {
	req, err := http.NewRequestWithContext(ctx, http.MethodGet, s.URL, nil)
	if err != nil {
		return lastID, err
	}
	req.Header.Set("Accept", "text/event-stream")
	req.Header.Set("User-Agent", s.UserAgent)
	if lastID != "" {
		req.Header.Set("Last-Event-ID", lastID)
	}
	resp, err := s.Client.Do(req)
	if err != nil {
		return lastID, err
	}
	defer resp.Body.Close()
	if resp.StatusCode != http.StatusOK {
		body, _ := io.ReadAll(io.LimitReader(resp.Body, 256))
		return lastID, fmt.Errorf("stream status %d: %s", resp.StatusCode, bytes.TrimSpace(body))
	}
	if s.OnStatus != nil {
		s.OnStatus(true)
	}

	sc := bufio.NewScanner(resp.Body)
	sc.Buffer(make([]byte, 0, 64*1024), 1024*1024)
	var data strings.Builder
	for sc.Scan() {
		line := sc.Text()
		switch {
		case line == "": // end of one SSE frame
			if data.Len() > 0 {
				ev, err := ParseRecentChange([]byte(data.String()))
				if err != nil {
					if s.Log != nil {
						s.Log.Warn("skipping malformed event", "err", err)
					}
				} else {
					if ev.ID != "" {
						lastID = ev.ID
					}
					select {
					case ch <- ev:
					case <-ctx.Done():
						return lastID, ctx.Err()
					}
				}
				data.Reset()
			}
		case strings.HasPrefix(line, ":"): // comment / keep-alive
			// ignore
		case strings.HasPrefix(line, "data:"):
			if data.Len() > 0 {
				data.WriteByte('\n')
			}
			data.WriteString(strings.TrimPrefix(line[5:], " "))
		default:
			// id:, event:, retry: — ignored; Last-Event-ID is tracked from
			// the parsed event itself.
		}
	}
	return lastID, sc.Err()
}
