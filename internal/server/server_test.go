package server

import (
	"encoding/json"
	"io"
	"log/slog"
	"net/http"
	"net/http/httptest"
	"strings"
	"testing"
	"time"

	"github.com/syawqy/event-to-webhook/internal/engine"
)

func nopLogger() *slog.Logger { return slog.New(slog.NewTextHandler(io.Discard, nil)) }

func newTestServer(t *testing.T) (*Server, *engine.Engine) {
	t.Helper()
	eng := engine.NewEngine(engine.EngineConfig{
		SourceURL:  "http://unused.example/stream",
		Workers:    1,
		MaxRetries: 1,
		BaseDelay:  time.Millisecond,
	}, nopLogger())
	s, err := New(eng, nopLogger())
	if err != nil {
		t.Fatalf("New: %v", err)
	}
	return s, eng
}

func do(t *testing.T, h http.Handler, method, target string, body string, headers map[string]string) *httptest.ResponseRecorder {
	t.Helper()
	var r *http.Request
	if body == "" {
		r = httptest.NewRequest(method, target, nil)
	} else {
		r = httptest.NewRequest(method, target, strings.NewReader(body))
		r.Header.Set("Content-Type", "application/x-www-form-urlencoded")
	}
	for k, v := range headers {
		r.Header.Set(k, v)
	}
	w := httptest.NewRecorder()
	h.ServeHTTP(w, r)
	return w
}

func TestIndexRendersUI(t *testing.T) {
	s, _ := newTestServer(t)
	w := do(t, s.Handler(), http.MethodGet, "/", "", nil)
	if w.Code != 200 {
		t.Fatalf("code = %d", w.Code)
	}
	body := w.Body.String()
	for _, want := range []string{"Sandbox", "webhook", "htmx"} {
		if !strings.Contains(strings.ToLower(body), strings.ToLower(want)) {
			t.Errorf("index missing %q", want)
		}
	}
}

func TestRegisterAndDeleteWebhook(t *testing.T) {
	s, eng := newTestServer(t)
	w := do(t, s.Handler(), http.MethodPost, "/webhooks",
		"url=http%3A%2F%2Fexample.test%2Fhook&secret=s3cret&keywords=alpha&langs=en", nil)
	if w.Code != 200 {
		t.Fatalf("register code = %d", w.Code)
	}
	if eng.Hooks.Len() != 1 {
		t.Fatalf("hooks = %d", eng.Hooks.Len())
	}
	hw := eng.Hooks.List()[0]
	if hw.URL != "http://example.test/hook" || hw.Secret != "s3cret" {
		t.Fatalf("webhook = %+v", hw)
	}
	if len(hw.Filter.Keywords) != 1 || hw.Filter.Keywords[0] != "alpha" {
		t.Fatalf("filter = %+v", hw.Filter)
	}
	if !strings.Contains(w.Body.String(), "example.test") {
		t.Error("partials missing registered url")
	}

	// missing url → 400
	if w := do(t, s.Handler(), http.MethodPost, "/webhooks", "secret=x", nil); w.Code != 400 {
		t.Fatalf("empty url code = %d", w.Code)
	}

	// delete
	id := hw.ID
	do(t, s.Handler(), http.MethodPost, "/webhooks/delete", "id="+id, nil)
	if eng.Hooks.Len() != 0 {
		t.Fatalf("hooks after delete = %d", eng.Hooks.Len())
	}
}

func TestSandboxOKVerifiesHMAC(t *testing.T) {
	s, eng := newTestServer(t)
	eng.Hooks.Register("http://unused", engine.Filter{}, "s3cret")
	payload := `{"title":"Berlin","lang":"de"}`

	w := do(t, s.Handler(), http.MethodPost, "/sandbox/webhook/ok", payload,
		map[string]string{"X-Signature": "sha256=" + engine.Sign("s3cret", []byte(payload))})
	if w.Code != 200 {
		t.Fatalf("code = %d", w.Code)
	}
	var resp map[string]any
	json.Unmarshal(w.Body.Bytes(), &resp)
	if resp["valid"] != true || resp["ok"] != true {
		t.Fatalf("resp = %v", resp)
	}
	if eng.Stats.InboxValid.Load() != 1 {
		t.Fatalf("inbox valid = %d", eng.Stats.InboxValid.Load())
	}

	// wrong signature → recorded invalid
	do(t, s.Handler(), http.MethodPost, "/sandbox/webhook/ok", payload,
		map[string]string{"X-Signature": "sha256=" + engine.Sign("other", []byte(payload))})
	if eng.Stats.InboxInval.Load() != 1 {
		t.Fatalf("inbox invalid = %d", eng.Stats.InboxInval.Load())
	}
	item := eng.Inbox.Snapshot()[0]
	if item.Endpoint != "/sandbox/webhook/ok" || item.Valid {
		t.Fatalf("inbox item = %+v", item)
	}
}

func TestSandboxFlakyDeterministic(t *testing.T) {
	s, _ := newTestServer(t)
	s.flakyRoll = func() int { return 0 } // 40% band: hard failure
	w := do(t, s.Handler(), http.MethodPost, "/sandbox/webhook/flaky", "{}", nil)
	if w.Code != 500 {
		t.Fatalf("flaky code = %d", w.Code)
	}

	s.flakyRoll = func() int { return 90 } // success band
	w = do(t, s.Handler(), http.MethodPost, "/sandbox/webhook/flaky", "{}", nil)
	if w.Code != 200 {
		t.Fatalf("flaky ok code = %d", w.Code)
	}
}

func TestInjectEventAndStats(t *testing.T) {
	s, eng := newTestServer(t)
	eng.Hooks.Register("http://unused", engine.Filter{}, "")

	body := `{"id":9,"type":"edit","title":"Z","domain":"en.wikipedia.org"}`
	w := do(t, s.Handler(), http.MethodPost, "/api/events", body, nil)
	if w.Code != 202 {
		t.Fatalf("inject code = %d body=%s", w.Code, w.Body.String())
	}
	var resp map[string]any
	json.Unmarshal(w.Body.Bytes(), &resp)
	if resp["accepted"] != true {
		t.Fatalf("resp = %v", resp)
	}

	w = do(t, s.Handler(), http.MethodPost, "/api/events", `{"title":""}`, nil)
	if w.Code != 400 {
		t.Fatalf("empty title code = %d", w.Code)
	}

	w = do(t, s.Handler(), http.MethodGet, "/api/stats", "", nil)
	if w.Code != 200 {
		t.Fatalf("stats code = %d", w.Code)
	}
	var snap map[string]any
	json.Unmarshal(w.Body.Bytes(), &snap)
	if snap["consumed"] == nil {
		t.Fatalf("stats = %v", snap)
	}
}

func TestPartialsAndHealth(t *testing.T) {
	s, _ := newTestServer(t)
	for _, p := range []string{"/partials/webhooks", "/partials/logs", "/partials/inbox", "/partials/dlq", "/partials/stats"} {
		if w := do(t, s.Handler(), http.MethodGet, p, "", nil); w.Code != 200 {
			t.Errorf("%s code = %d", p, w.Code)
		}
	}
	if w := do(t, s.Handler(), http.MethodGet, "/healthz", "", nil); w.Code != 200 || w.Body.String() != "ok" {
		t.Errorf("healthz = %d %q", w.Code, w.Body.String())
	}
	if w := do(t, s.Handler(), http.MethodGet, "/static/htmx.min.js", "", nil); w.Code != 200 {
		t.Errorf("htmx code = %d", w.Code)
	}
}
