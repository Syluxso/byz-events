package main

import (
	"strings"
	"sync"
	"time"
)

const maxLogEntries = 500

type LogBuffer struct {
	mu      sync.Mutex
	entries []LogEntry
}

func NewLogBuffer() *LogBuffer {
	return &LogBuffer{entries: make([]LogEntry, 0, maxLogEntries)}
}

func (b *LogBuffer) Add(level, logger, message string, exception *string) {
	if len(message) > 4000 {
		message = message[:4000] + "…"
	}
	b.mu.Lock()
	defer b.mu.Unlock()
	if len(b.entries) >= maxLogEntries {
		copy(b.entries, b.entries[1:])
		b.entries = b.entries[:len(b.entries)-1]
	}
	b.entries = append(b.entries, LogEntry{
		Ts:        time.Now().UTC().Format(time.RFC3339Nano),
		Level:     level,
		Logger:    logger,
		Message:   message,
		Exception: exception,
	})
}

func (b *LogBuffer) Tail(lines int, level string) []LogEntry {
	if lines < 1 {
		lines = 1
	}
	if lines > 500 {
		lines = 500
	}
	b.mu.Lock()
	defer b.mu.Unlock()

	filtered := b.entries
	if level != "" {
		filtered = make([]LogEntry, 0, len(b.entries))
		for _, e := range b.entries {
			if strings.EqualFold(e.Level, level) {
				filtered = append(filtered, e)
			}
		}
	}
	if len(filtered) <= lines {
		out := make([]LogEntry, len(filtered))
		copy(out, filtered)
		return out
	}
	from := len(filtered) - lines
	out := make([]LogEntry, lines)
	copy(out, filtered[from:])
	return out
}
