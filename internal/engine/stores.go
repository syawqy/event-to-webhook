package engine

import (
	"sync"
	"sync/atomic"
	"time"
)

// ---------------------------------------------------------------------------
// Delivery logs (ring buffer, newest first)
// ---------------------------------------------------------------------------

// LogEntry is one row of the live Delivery Logs panel.
type LogEntry struct {
	At       time.Time     `json:"at"`
	Title    string        `json:"title"`
	Wiki     string        `json:"wiki"`
	Webhook  string        `json:"webhook"`
	Status   string        `json:"status"` // "200 OK", "Retrying #N", "Dead Letter"
	Attempt  int           `json:"attempt"`
	Duration time.Duration `json:"duration_ns"`
	Err      string        `json:"error,omitempty"`
}

// LogStore keeps the most recent LogEntries, newest first.
type LogStore struct {
	mu      sync.Mutex
	entries []LogEntry
	cap     int
}

func NewLogStore(capacity int) *LogStore {
	if capacity < 1 {
		capacity = 50
	}
	return &LogStore{cap: capacity}
}

// Add prepends an entry and trims to capacity.
func (s *LogStore) Add(e LogEntry) {
	s.mu.Lock()
	defer s.mu.Unlock()
	s.entries = append([]LogEntry{e}, s.entries...)
	if len(s.entries) > s.cap {
		s.entries = s.entries[:s.cap]
	}
}

// Snapshot returns a copy, newest first.
func (s *LogStore) Snapshot() []LogEntry {
	s.mu.Lock()
	defer s.mu.Unlock()
	out := make([]LogEntry, len(s.entries))
	copy(out, s.entries)
	return out
}

func (s *LogStore) Len() int {
	s.mu.Lock()
	defer s.mu.Unlock()
	return len(s.entries)
}

// ---------------------------------------------------------------------------
// Dead-letter queue
// ---------------------------------------------------------------------------

// DeadLetter records a delivery that exhausted all retries.
type DeadLetter struct {
	At         time.Time `json:"at"`
	EventTitle string    `json:"event_title"`
	Wiki       string    `json:"wiki"`
	WebhookURL string    `json:"webhook_url"`
	Attempts   int       `json:"attempts"`
	LastError  string    `json:"last_error"`
}

// DeadLetterQueue is a bounded ring of dead letters.
type DeadLetterQueue struct {
	mu    sync.Mutex
	items []DeadLetter
	cap   int
}

func NewDeadLetterQueue(capacity int) *DeadLetterQueue {
	if capacity < 1 {
		capacity = 50
	}
	return &DeadLetterQueue{cap: capacity}
}

func (q *DeadLetterQueue) Add(d DeadLetter) {
	q.mu.Lock()
	defer q.mu.Unlock()
	q.items = append([]DeadLetter{d}, q.items...)
	if len(q.items) > q.cap {
		q.items = q.items[:q.cap]
	}
}

func (q *DeadLetterQueue) Snapshot() []DeadLetter {
	q.mu.Lock()
	defer q.mu.Unlock()
	out := make([]DeadLetter, len(q.items))
	copy(out, q.items)
	return out
}

func (q *DeadLetterQueue) Len() int {
	q.mu.Lock()
	defer q.mu.Unlock()
	return len(q.items)
}

// ---------------------------------------------------------------------------
// Sandbox inbox
// ---------------------------------------------------------------------------

// InboxItem is one payload received by the built-in sandbox receivers.
type InboxItem struct {
	At       time.Time `json:"at"`
	Endpoint string    `json:"endpoint"`
	Valid    bool      `json:"valid"` // HMAC verified against a registered secret
	Bytes    int       `json:"bytes"`
	Preview  string    `json:"preview"`
}

// InboxStore is a bounded ring of inbox items, newest first.
type InboxStore struct {
	mu    sync.Mutex
	items []InboxItem
	cap   int
}

func NewInboxStore(capacity int) *InboxStore {
	if capacity < 1 {
		capacity = 50
	}
	return &InboxStore{cap: capacity}
}

func (s *InboxStore) Add(i InboxItem) {
	s.mu.Lock()
	defer s.mu.Unlock()
	s.items = append([]InboxItem{i}, s.items...)
	if len(s.items) > s.cap {
		s.items = s.items[:s.cap]
	}
}

func (s *InboxStore) Snapshot() []InboxItem {
	s.mu.Lock()
	defer s.mu.Unlock()
	out := make([]InboxItem, len(s.items))
	copy(out, s.items)
	return out
}

// ---------------------------------------------------------------------------
// Stats
// ---------------------------------------------------------------------------

// Stats holds atomic counters surfaced in the UI and /api/stats.
type Stats struct {
	StartedAt   time.Time
	Consumed    atomic.Int64
	Delivered   atomic.Int64
	Retries     atomic.Int64
	DeadLetters atomic.Int64
	InboxValid  atomic.Int64
	InboxInval  atomic.Int64
	SourceOK    atomic.Bool
}

// StatsSnapshot is the JSON/template-friendly view of Stats.
type StatsSnapshot struct {
	StartedAt   time.Time `json:"started_at"`
	Consumed    int64     `json:"consumed"`
	Delivered   int64     `json:"delivered"`
	Retries     int64     `json:"retries"`
	DeadLetters int64     `json:"dead_letters"`
	InboxValid  int64     `json:"inbox_valid"`
	InboxInval  int64     `json:"inbox_invalid"`
	SourceOK    bool      `json:"source_ok"`
	Uptime      string    `json:"uptime"`
}

func (s *Stats) Snapshot() StatsSnapshot {
	return StatsSnapshot{
		StartedAt:   s.StartedAt,
		Consumed:    s.Consumed.Load(),
		Delivered:   s.Delivered.Load(),
		Retries:     s.Retries.Load(),
		DeadLetters: s.DeadLetters.Load(),
		InboxValid:  s.InboxValid.Load(),
		InboxInval:  s.InboxInval.Load(),
		SourceOK:    s.SourceOK.Load(),
		Uptime:      time.Since(s.StartedAt).Round(time.Second).String(),
	}
}
