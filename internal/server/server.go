package server

import (
	"context"
	"embed"
	"encoding/json"
	"errors"
	"fmt"
	"html/template"
	"io"
	"io/fs"
	"log/slog"
	"math/rand/v2"
	"net/http"
	"strings"
	"time"

	"github.com/syawqy/event-to-webhook/internal/engine"
)

//go:embed templates/*.html
var templateFS embed.FS

//go:embed static/htmx.min.js
var staticFS embed.FS

// Server is the HTTP surface: UI pages, HTMX partials, sandbox receivers and
// the JSON API.
type Server struct {
	eng  *engine.Engine
	tmpl *template.Template
	mux  *http.ServeMux
	log  *slog.Logger

	// flakyRoll decides /sandbox/webhook/flaky behaviour (0-99). Injectable
	// for deterministic tests.
	flakyRoll func() int
}

// New builds the server with parsed embedded templates.
func New(eng *engine.Engine, logger *slog.Logger) (*Server, error) {
	tmpl, err := template.New("base").
		Funcs(template.FuncMap{"statusClass": statusClass}).
		ParseFS(templateFS, "templates/*.html")
	if err != nil {
		return nil, fmt.Errorf("parse templates: %w", err)
	}
	s := &Server{eng: eng, tmpl: tmpl, log: logger, flakyRoll: func() int { return rand.IntN(100) }}
	s.mux = http.NewServeMux()
	s.routes()
	return s, nil
}

// Handler exposes the routed handler (for httptest).
func (s *Server) Handler() http.Handler { return s.mux }

func (s *Server) routes() {
	s.mux.HandleFunc("GET /{$}", s.handleIndex)
	s.mux.HandleFunc("GET /partials/webhooks", s.handlePartWebhooks)
	s.mux.HandleFunc("GET /partials/logs", s.handlePartLogs)
	s.mux.HandleFunc("GET /partials/inbox", s.handlePartInbox)
	s.mux.HandleFunc("GET /partials/dlq", s.handlePartDLQ)
	s.mux.HandleFunc("GET /partials/stats", s.handlePartStats)
	s.mux.HandleFunc("POST /webhooks", s.handleRegister)
	s.mux.HandleFunc("POST /webhooks/delete", s.handleDelete)
	s.mux.HandleFunc("POST /api/events", s.handleInjectEvent)
	s.mux.HandleFunc("GET /api/stats", s.handleStats)
	s.mux.HandleFunc("POST /sandbox/webhook/ok", s.handleSandboxOK)
	s.mux.HandleFunc("POST /sandbox/webhook/flaky", s.handleSandboxFlaky)
	s.mux.HandleFunc("GET /static/htmx.min.js", s.handleHTMX)
	s.mux.HandleFunc("GET /healthz", func(w http.ResponseWriter, _ *http.Request) {
		w.Header().Set("Content-Type", "text/plain; charset=utf-8")
		fmt.Fprint(w, "ok")
	})
}

// ---------------------------------------------------------------------------
// UI
// ---------------------------------------------------------------------------

type pageData struct {
	Stats     engine.StatsSnapshot
	Webhooks  []engine.Webhook
	Logs      []engine.LogEntry
	Inbox     []engine.InboxItem
	DLQ       []engine.DeadLetter
	SourceURL string
	Presets   []preset
}

type preset struct {
	Label string
	URL   string
}

var presets = []preset{
	{Label: "Sandbox: always OK", URL: "http://localhost:8821/sandbox/webhook/ok"},
	{Label: "Sandbox: flaky (500 / timeout)", URL: "http://localhost:8821/sandbox/webhook/flaky"},
}

func (s *Server) handleIndex(w http.ResponseWriter, r *http.Request) {
	s.render(w, "index.html", s.pageData())
}

func (s *Server) pageData() pageData {
	return pageData{
		Stats:     s.eng.Stats.Snapshot(),
		Webhooks:  s.eng.Hooks.List(),
		Logs:      s.eng.Logs.Snapshot(),
		Inbox:     s.eng.Inbox.Snapshot(),
		DLQ:       s.eng.DLQ.Snapshot(),
		SourceURL: s.eng.SourceName(),
		Presets:   presets,
	}
}

func (s *Server) render(w http.ResponseWriter, name string, data any) {
	w.Header().Set("Content-Type", "text/html; charset=utf-8")
	if err := s.tmpl.ExecuteTemplate(w, name, data); err != nil {
		s.log.Error("render template", "tpl", name, "err", err)
	}
}

func (s *Server) handlePartWebhooks(w http.ResponseWriter, r *http.Request) {
	s.render(w, "webhooks.html", s.pageData())
}

func (s *Server) handlePartLogs(w http.ResponseWriter, r *http.Request) {
	s.render(w, "logs.html", s.pageData())
}

func (s *Server) handlePartInbox(w http.ResponseWriter, r *http.Request) {
	s.render(w, "inbox.html", s.pageData())
}

func (s *Server) handlePartDLQ(w http.ResponseWriter, r *http.Request) {
	s.render(w, "dlq.html", s.pageData())
}

func (s *Server) handlePartStats(w http.ResponseWriter, r *http.Request) {
	s.render(w, "stats.html", s.pageData())
}

func (s *Server) handleHTMX(w http.ResponseWriter, r *http.Request) {
	b, err := fs.ReadFile(staticFS, "static/htmx.min.js")
	if err != nil {
		http.NotFound(w, r)
		return
	}
	w.Header().Set("Content-Type", "application/javascript; charset=utf-8")
	w.Header().Set("Cache-Control", "public, max-age=86400")
	w.Write(b)
}

// ---------------------------------------------------------------------------
// Webhook registration
// ---------------------------------------------------------------------------

func (s *Server) handleRegister(w http.ResponseWriter, r *http.Request) {
	if err := r.ParseForm(); err != nil {
		http.Error(w, "bad form", http.StatusBadRequest)
		return
	}
	url := strings.TrimSpace(r.FormValue("url"))
	if url == "" {
		http.Error(w, "url is required", http.StatusBadRequest)
		return
	}
	secret := strings.TrimSpace(r.FormValue("secret"))
	if secret == "" {
		secret = randomSecret()
	}
	filter := engine.ParseFilter(r.FormValue("keywords"), r.FormValue("langs"))
	s.eng.Hooks.Register(url, filter, secret)
	s.log.Info("webhook registered", "url", url, "keywords", strings.Join(filter.Keywords, ","), "langs", strings.Join(filter.Langs, ","))
	s.handlePartWebhooks(w, r)
}

func (s *Server) handleDelete(w http.ResponseWriter, r *http.Request) {
	if err := r.ParseForm(); err != nil {
		http.Error(w, "bad form", http.StatusBadRequest)
		return
	}
	s.eng.Hooks.Remove(r.FormValue("id"))
	s.handlePartWebhooks(w, r)
}

func randomSecret() string {
	const alphabet = "abcdefghijklmnopqrstuvwxyz0123456789"
	b := make([]byte, 24)
	for i := range b {
		b[i] = alphabet[rand.IntN(len(alphabet))]
	}
	return string(b)
}

// ---------------------------------------------------------------------------
// JSON API
// ---------------------------------------------------------------------------

// handleInjectEvent accepts a recentchange-shaped JSON body (or a minimal
// {title, wiki, ...} object) and pushes it through the engine. Used by the
// load test and by curl demos.
func (s *Server) handleInjectEvent(w http.ResponseWriter, r *http.Request) {
	body, err := io.ReadAll(io.LimitReader(r.Body, 64*1024))
	if err != nil {
		http.Error(w, "read body", http.StatusBadRequest)
		return
	}
	ev, err := engine.ParseRecentChange(body)
	if err != nil {
		http.Error(w, err.Error(), http.StatusBadRequest)
		return
	}
	if ev.Title == "" {
		http.Error(w, "event needs a title", http.StatusBadRequest)
		return
	}
	n := s.eng.Dispatch(r.Context(), ev)
	writeJSON(w, http.StatusAccepted, map[string]any{
		"accepted": true,
		"enqueued": n,
		"webhooks": s.eng.Hooks.Len(),
		"event":    ev,
	})
}

func (s *Server) handleStats(w http.ResponseWriter, r *http.Request) {
	writeJSON(w, http.StatusOK, s.eng.Stats.Snapshot())
}

func writeJSON(w http.ResponseWriter, code int, v any) {
	w.Header().Set("Content-Type", "application/json; charset=utf-8")
	w.WriteHeader(code)
	_ = json.NewEncoder(w).Encode(v)
}

// ---------------------------------------------------------------------------
// Sandbox receivers
// ---------------------------------------------------------------------------

// handleSandboxOK always answers 200 and verifies the HMAC signature.
func (s *Server) handleSandboxOK(w http.ResponseWriter, r *http.Request) {
	valid := s.recordInbox(r, "/sandbox/webhook/ok")
	writeJSON(w, http.StatusOK, map[string]any{"ok": true, "valid": valid})
}

// handleSandboxFlaky randomly returns 500 or a slow 200 so the retry
// mechanism can be demonstrated live.
func (s *Server) handleSandboxFlaky(w http.ResponseWriter, r *http.Request) {
	valid := s.recordInbox(r, "/sandbox/webhook/flaky")
	roll := s.flakyRoll()
	switch {
	case roll < 40: // 40%: hard failure
		writeJSON(w, http.StatusInternalServerError, map[string]any{"ok": false, "reason": "flaky says no", "valid": valid})
	case roll < 60: // 20%: slow response → exercises the delivery timeout
		select {
		case <-time.After(2500 * time.Millisecond):
		case <-r.Context().Done():
		}
		writeJSON(w, http.StatusOK, map[string]any{"ok": true, "slow": true, "valid": valid})
	default: // 40%: plain success
		writeJSON(w, http.StatusOK, map[string]any{"ok": true, "valid": valid})
	}
}

// recordInbox stores the payload + HMAC validity in the sandbox inbox.
// Returns the validity verdict.
func (s *Server) recordInbox(r *http.Request, endpoint string) bool {
	body, _ := io.ReadAll(io.LimitReader(r.Body, 64*1024))
	valid := s.eng.Disp.VerifyInbox(body, r.Header.Get("X-Signature"))
	preview := string(body)
	if len(preview) > 160 {
		preview = preview[:160] + "…"
	}
	s.eng.Inbox.Add(engine.InboxItem{
		At: time.Now().UTC(), Endpoint: endpoint, Valid: valid,
		Bytes: len(body), Preview: preview,
	})
	if valid {
		s.eng.Stats.InboxValid.Add(1)
	} else {
		s.eng.Stats.InboxInval.Add(1)
	}
	return valid
}

// ---------------------------------------------------------------------------
// Serve
// ---------------------------------------------------------------------------

// Serve runs the HTTP server until ctx is cancelled, then shuts down
// gracefully with a timeout.
func (s *Server) Serve(ctx context.Context, addr string) error {
	srv := &http.Server{
		Addr:              addr,
		Handler:           s.mux,
		ReadHeaderTimeout: 10 * time.Second,
	}
	errCh := make(chan error, 1)
	go func() {
		s.log.Info("http listening", "addr", addr)
		errCh <- srv.ListenAndServe()
	}()
	select {
	case err := <-errCh:
		if errors.Is(err, http.ErrServerClosed) {
			return nil
		}
		return err
	case <-ctx.Done():
		shutCtx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
		defer cancel()
		s.log.Info("http shutting down")
		if err := srv.Shutdown(shutCtx); err != nil {
			return err
		}
		return <-errCh
	}
}

// statusClass maps a delivery-log status to a badge CSS class.
func statusClass(status string) string {
	switch {
	case strings.HasPrefix(status, "200"):
		return "ok"
	case strings.HasPrefix(status, "Retrying"):
		return "retry"
	default:
		return "dead"
	}
}
