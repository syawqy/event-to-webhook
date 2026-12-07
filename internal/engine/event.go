// Package engine consumes a live event stream (Wikimedia recent-change SSE),
// filters events, and dispatches them to registered webhook URLs through a
// worker pool with exponential-backoff retry, HMAC signing and a dead-letter
// queue.
package engine

import (
	"encoding/json"
	"fmt"
	"strings"
	"time"
)

// Event is a normalized view of one Wikimedia recentchange record. Only the
// fields we care about are kept; Payload renders exactly what webhooks receive.
type Event struct {
	ID        string    `json:"id,omitempty"`
	Type      string    `json:"type,omitempty"`
	Title     string    `json:"title"`
	Wiki      string    `json:"wiki,omitempty"`
	Lang      string    `json:"lang,omitempty"`
	User      string    `json:"user,omitempty"`
	Bot       bool      `json:"bot"`
	Minor     bool      `json:"minor"`
	Comment   string    `json:"comment,omitempty"`
	Namespace int       `json:"ns,omitempty"`
	Timestamp time.Time `json:"timestamp,omitempty"`
}

// ParseRecentChange decodes one Wikimedia SSE `data:` payload into an Event.
func ParseRecentChange(data []byte) (Event, error) {
	var raw struct {
		ID        json.Number     `json:"id"`
		Type      string          `json:"type"`
		Title     string          `json:"title"`
		Domain    string          `json:"domain"`
		Namespace int             `json:"ns"`
		Comment   string          `json:"comment"`
		Timestamp json.RawMessage `json:"timestamp"`
		User      string          `json:"user"`
		Bot       bool            `json:"bot"`
		Minor     bool            `json:"minor"`
	}
	if err := json.Unmarshal(data, &raw); err != nil {
		return Event{}, fmt.Errorf("parse recentchange: %w", err)
	}
	ev := Event{
		ID:        raw.ID.String(),
		Type:      raw.Type,
		Title:     raw.Title,
		Wiki:      raw.Domain,
		Namespace: raw.Namespace,
		Comment:   raw.Comment,
		User:      raw.User,
		Bot:       raw.Bot,
		Minor:     raw.Minor,
	}
	if ev.ID == "" || ev.ID == "0" {
		ev.ID = ""
	}
	ev.Timestamp = parseTimestamp(raw.Timestamp)
	ev.Lang = LangFromWiki(raw.Domain)
	return ev, nil
}

// LangFromWiki extracts the language code from a Wikimedia domain:
// "en.wikipedia.org" -> "en", "id.wikipedia.org" -> "id". Anything without a
// dot returns the input unchanged.
func LangFromWiki(wiki string) string {
	if i := strings.IndexByte(wiki, '.'); i > 0 {
		return wiki[:i]
	}
	return wiki
}

// Payload renders the event as JSON — this is exactly what webhooks receive.
func (e Event) Payload() ([]byte, error) { return json.Marshal(e) }

// parseTimestamp accepts both shapes Wikimedia uses for `timestamp`:
// RFC3339 strings and epoch integers (seconds or milliseconds).
func parseTimestamp(r json.RawMessage) time.Time {
	if len(r) == 0 {
		return time.Time{}
	}
	var s string
	if json.Unmarshal(r, &s) == nil {
		if ts, err := time.Parse(time.RFC3339, s); err == nil {
			return ts
		}
	}
	var n json.Number
	if json.Unmarshal(r, &n) == nil {
		if v, err := n.Int64(); err == nil {
			if v > 1e12 {
				return time.UnixMilli(v)
			}
			return time.Unix(v, 0)
		}
	}
	return time.Time{}
}
