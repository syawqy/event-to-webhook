// Package e2e drives the deployed web app over its public URL: register a
// webhook through the form endpoint, inject an event, and watch the delivery
// land in the built-in sandbox inbox — exactly the flow a browser user
// performs. Run with `make e2e`.
package e2e

import (
	"encoding/json"
	"io"
	"net/http"
	"net/url"
	"os"
	"strings"
	"testing"
	"time"
)

var baseURL = strings.TrimSuffix(os.Getenv("E2E_BASE_URL"), "/")

func get(t *testing.T, path string) (int, string) {
	t.Helper()
	resp, err := (&http.Client{Timeout: 15 * time.Second}).Get(baseURL + path)
	if err != nil {
		t.Fatalf("GET %s: %v", path, err)
	}
	body, _ := io.ReadAll(resp.Body)
	resp.Body.Close()
	return resp.StatusCode, string(body)
}

func postForm(t *testing.T, path string, form url.Values) (int, string) {
	t.Helper()
	resp, err := (&http.Client{Timeout: 15 * time.Second}).PostForm(baseURL+path, form)
	if err != nil {
		t.Fatalf("POST %s: %v", path, err)
	}
	body, _ := io.ReadAll(resp.Body)
	resp.Body.Close()
	return resp.StatusCode, string(body)
}

type stats struct {
	Consumed    int64 `json:"consumed"`
	Delivered   int64 `json:"delivered"`
	Retries     int64 `json:"retries"`
	DeadLetters int64 `json:"dead_letters"`
	InboxValid  int64 `json:"inbox_valid"`
}

func getStats(t *testing.T) stats {
	t.Helper()
	_, body := get(t, "/api/stats")
	var s stats
	if err := json.Unmarshal([]byte(body), &s); err != nil {
		t.Fatalf("stats json: %v (%s)", err, body)
	}
	return s
}

func TestE2EDashboardServesUI(t *testing.T) {
	if baseURL == "" {
		t.Skip("set E2E_BASE_URL (make e2e)")
	}
	code, body := get(t, "/")
	if code != 200 {
		t.Fatalf("GET / = %d", code)
	}
	for _, want := range []string{"<form", "Webhook", "htmx"} {
		if !strings.Contains(body, want) {
			t.Errorf("dashboard missing %q", want)
		}
	}
}

func TestE2EWebhookDeliveryFlow(t *testing.T) {
	if baseURL == "" {
		t.Skip("set E2E_BASE_URL (make e2e)")
	}
	// 1. register the built-in sandbox receiver as a webhook (form endpoint).
	code, _ := postForm(t, "/webhooks", url.Values{
		"url":    {baseURL + "/sandbox/webhook/ok"},
		"secret": {"e2e-secret"},
		"langs":  {"en"},
	})
	if code != 200 {
		t.Fatalf("register webhook = %d", code)
	}

	// 2. inject an event through the public API.
	resp, err := (&http.Client{Timeout: 15 * time.Second}).Post(
		baseURL+"/api/events",
		"application/json",
		strings.NewReader(`{"id":9001,"type":"edit","title":"E2E Probe","domain":"en.wikipedia.org"}`),
	)
	if err != nil {
		t.Fatalf("inject: %v", err)
	}
	body, _ := io.ReadAll(resp.Body)
	resp.Body.Close()
	if resp.StatusCode != 202 {
		t.Fatalf("inject = %d: %s", resp.StatusCode, body)
	}

	// 3. poll stats until the delivery lands in the sandbox inbox.
	before := getStats(t)
	deadline := time.Now().Add(30 * time.Second)
	var after stats
	for time.Now().Before(deadline) {
		after = getStats(t)
		if after.Delivered > before.Delivered && after.InboxValid > before.InboxValid {
			break
		}
		time.Sleep(500 * time.Millisecond)
	}
	if after.Delivered <= before.Delivered {
		t.Fatalf("delivery never landed: %+v -> %+v", before, after)
	}
	if after.InboxValid <= before.InboxValid {
		t.Fatalf("sandbox inbox never verified the payload: %+v -> %+v", before, after)
	}

	// 4. the live log panel shows the successful delivery.
	code, logs := get(t, "/partials/logs")
	if code != 200 || !strings.Contains(logs, "200 OK") {
		t.Fatalf("logs panel missing 200 OK (code %d)", code)
	}

	// 5. the sandbox inbox shows the verified payload (it may land a tick
	// after the delivery counter moves).
	inbox := ""
	inboxDeadline := time.Now().Add(8 * time.Second)
	for time.Now().Before(inboxDeadline) {
		code, inbox = get(t, "/partials/inbox")
		if code == 200 && strings.Contains(inbox, "E2E Probe") {
			break
		}
		time.Sleep(300 * time.Millisecond)
	}
	if code != 200 || !strings.Contains(inbox, "E2E Probe") || !strings.Contains(strings.ToLower(inbox), "valid") {
		t.Fatal("inbox missing verified E2E payload")
	}
}
