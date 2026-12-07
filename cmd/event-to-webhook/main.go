// Command event-to-webhook runs the live event engine and its UI.
//
// Every flag can also be set through an environment variable (shown in
// brackets); flags win when both are present.
package main

import (
	"context"
	"flag"
	"fmt"
	"log/slog"
	"os"
	"os/signal"
	"strings"
	"syscall"
	"time"

	"github.com/syawqy/event-to-webhook/internal/engine"
	"github.com/syawqy/event-to-webhook/internal/server"
)

func main() {
	var (
		addr       = flag.String("addr", envStr("PORT", ":8821"), "listen address [PORT]")
		streamURL  = flag.String("stream", envStr("STREAM_URL", "https://stream.wikimedia.org/v2/stream/recentchange"), "SSE event source [STREAM_URL]")
		workers    = flag.Int("workers", envInt("WORKERS", 4), "webhook worker pool size [WORKERS]")
		queueSize  = flag.Int("queue", envInt("QUEUE_SIZE", 256), "delivery queue buffer [QUEUE_SIZE]")
		maxRetries = flag.Int("retries", envInt("MAX_RETRIES", 3), "total delivery attempts [MAX_RETRIES]")
		baseDelay  = flag.Duration("base-delay", envDur("BASE_DELAY", 250*time.Millisecond), "first retry backoff [BASE_DELAY]")
		maxDelay   = flag.Duration("max-delay", envDur("MAX_DELAY", 10*time.Second), "backoff cap [MAX_DELAY]")
		logCap     = flag.Int("log-capacity", envInt("LOG_CAPACITY", 200), "delivery log ring size [LOG_CAPACITY]")
	)
	flag.Parse()

	if !strings.HasPrefix(*addr, ":") {
		*addr = ":" + *addr
	}

	logger := slog.New(slog.NewTextHandler(os.Stdout, nil))
	slog.SetDefault(logger)

	eng := engine.NewEngine(engine.EngineConfig{
		SourceURL:   *streamURL,
		Workers:     *workers,
		QueueSize:   *queueSize,
		MaxRetries:  *maxRetries,
		BaseDelay:   *baseDelay,
		MaxDelay:    *maxDelay,
		LogCapacity: *logCap,
	}, logger)

	srv, err := server.New(eng, logger)
	if err != nil {
		logger.Error("server setup", "err", err)
		os.Exit(1)
	}

	ctx, stop := signal.NotifyContext(context.Background(), os.Interrupt, syscall.SIGTERM)
	defer stop()

	srvDone := make(chan struct{})
	go func() {
		defer close(srvDone)
		if err := srv.Serve(ctx, *addr); err != nil {
			logger.Error("http server", "err", err)
		}
	}()

	// Engine run: consumes the stream until SIGINT/SIGTERM, then drains the
	// dispatcher (queued deliveries finish, retry sleeps abort).
	if err := eng.Run(ctx); err != nil {
		logger.Error("engine", "err", err)
	}
	<-srvDone
	logger.Info("bye")
}

func envStr(key, def string) string {
	if v := os.Getenv(key); v != "" {
		return v
	}
	return def
}

func envInt(key string, def int) int {
	if v := os.Getenv(key); v != "" {
		var n int
		if _, err := fmt.Sscan(v, &n); err == nil {
			return n
		}
	}
	return def
}

func envDur(key string, def time.Duration) time.Duration {
	if v := os.Getenv(key); v != "" {
		if d, err := time.ParseDuration(v); err == nil {
			return d
		}
	}
	return def
}
