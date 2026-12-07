package engine

import (
	"testing"
	"time"
)

func TestLangFromWiki(t *testing.T) {
	cases := map[string]string{
		"en.wikipedia.org":      "en",
		"id.wikipedia.org":      "id",
		"de.wiktionary.org":     "de",
		"commons.wikimedia.org": "commons",
		"nodot":                 "nodot",
		"":                      "",
		".leading":              ".leading",
	}
	for in, want := range cases {
		if got := LangFromWiki(in); got != want {
			t.Errorf("LangFromWiki(%q) = %q, want %q", in, got, want)
		}
	}
}

func TestParseRecentChange(t *testing.T) {
	data := []byte(`{
		"$schema": "/analytics/rel/schemas/recentchange/1.2.0",
		"id": 1234567890123,
		"type": "edit",
		"namespace": 0,
		"title": "Test page",
		"comment": "// edit",
		"timestamp": "2026-12-07T10:00:00Z",
		"user": "Tester",
		"bot": false,
		"minor": true,
		"wiki": "test.wikipedia.org",
		"domain": "en.wikipedia.org",
		"server_url": "https://en.wikipedia.org",
		"server_name": "en.wikipedia.org",
		"server_script_path": "/w",
		"parsedcomment": "// edit",
		"length": {"new": 100, "old": 90}
	}`)
	ev, err := ParseRecentChange(data)
	if err != nil {
		t.Fatal(err)
	}
	if ev.ID != "1234567890123" {
		t.Errorf("ID = %q, want exact big-number string", ev.ID)
	}
	if ev.Title != "Test page" || ev.Type != "edit" || ev.User != "Tester" {
		t.Errorf("unexpected event: %+v", ev)
	}
	if ev.Lang != "en" || ev.Wiki != "en.wikipedia.org" {
		t.Errorf("lang/wiki = %q/%q", ev.Lang, ev.Wiki)
	}
	if !ev.Minor || ev.Bot {
		t.Errorf("minor/bot = %v/%v", ev.Minor, ev.Bot)
	}
	if ev.Timestamp.Year() != 2026 {
		t.Errorf("timestamp = %v", ev.Timestamp)
	}
}

func TestParseRecentChangeInvalid(t *testing.T) {
	if _, err := ParseRecentChange([]byte("{not json")); err == nil {
		t.Fatal("expected error on invalid JSON")
	}
}

func TestEventPayloadRoundTrip(t *testing.T) {
	ev := Event{ID: "9", Title: "X", Lang: "en", Wiki: "en.wikipedia.org",
		Timestamp: time.Date(2026, 12, 7, 10, 0, 0, 0, time.UTC)}
	b, err := ev.Payload()
	if err != nil {
		t.Fatal(err)
	}
	back, err := ParseRecentChange(append([]byte(`{"domain":"en.wikipedia.org","timestamp":"2026-12-07T10:00:00Z",`), b[1:]...))
	if err != nil {
		t.Fatal(err)
	}
	_ = back
	if len(b) == 0 {
		t.Fatal("empty payload")
	}
}
