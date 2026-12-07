package engine

import (
	"context"
	"log/slog"
	"time"
)

// Engine wires a source to the dispatcher: consume → count → fan out. It also
// owns the stores the UI polls (logs, inbox, DLQ, stats).
type Engine struct {
	Source EventSource
	Disp   *Dispatcher
	Hooks  *WebhookStore
	Logs   *LogStore
	Inbox  *InboxStore
	DLQ    *DeadLetterQueue
	Stats  *Stats

	log    *slog.Logger
	source string
}

// EngineConfig builds an Engine.
type EngineConfig struct {
	SourceURL   string
	Workers     int
	QueueSize   int
	MaxRetries  int
	BaseDelay   time.Duration
	MaxDelay    time.Duration
	LogCapacity int
}

// NewEngine constructs the full pipeline with a Wikimedia SSE source.
func NewEngine(cfg EngineConfig, logger *slog.Logger) *Engine {
	logs := NewLogStore(cfg.LogCapacity)
	dlq := NewDeadLetterQueue(50)
	inbox := NewInboxStore(50)
	stats := &Stats{StartedAt: time.Now().UTC()}
	hooks := NewWebhookStore()
	dcfg := defaultDispatcherConfig()
	if cfg.Workers > 0 {
		dcfg.Workers = cfg.Workers
	}
	if cfg.QueueSize > 0 {
		dcfg.QueueSize = cfg.QueueSize
	}
	if cfg.MaxRetries > 0 {
		dcfg.MaxRetries = cfg.MaxRetries
	}
	if cfg.BaseDelay > 0 {
		dcfg.BaseDelay = cfg.BaseDelay
	}
	if cfg.MaxDelay > 0 {
		dcfg.MaxDelay = cfg.MaxDelay
	}
	disp := NewDispatcher(dcfg, hooks, logs, dlq, stats)

	src := NewWikimediaSource(cfg.SourceURL)
	src.Log = logger
	src.OnStatus = func(ok bool) { stats.SourceOK.Store(ok) }

	return &Engine{
		Source: src,
		Disp:   disp,
		Hooks:  hooks,
		Logs:   logs,
		Inbox:  inbox,
		DLQ:    dlq,
		Stats:  stats,
		log:    logger,
		source: cfg.SourceURL,
	}
}

// Run consumes the source until ctx is cancelled, then drains the dispatcher
// (queued deliveries finish; retry sleeps abort). Returns nil after drain.
func (e *Engine) Run(ctx context.Context) error {
	e.Disp.Start(ctx)
	defer func() {
		e.Disp.Close()
		e.Disp.Wait()
	}()

	ch, err := e.Source.Events(ctx)
	if err != nil {
		return err
	}
	for {
		select {
		case <-ctx.Done():
			e.log.Info("shutdown: draining dispatcher")
			return nil
		case ev, ok := <-ch:
			if !ok {
				// Source channel closed (ctx cancelled during reconnect).
				return nil
			}
			e.Stats.Consumed.Add(1)
			e.Disp.Submit(ctx, ev)
		}
	}
}

// Dispatch injects one event directly (POST /api/events, tests), bypassing
// the source. Returns how many deliveries were enqueued.
func (e *Engine) Dispatch(ctx context.Context, ev Event) int {
	e.Stats.Consumed.Add(1)
	return e.Disp.Submit(ctx, ev)
}

// SourceName returns the configured stream URL.
func (e *Engine) SourceName() string { return e.source }
