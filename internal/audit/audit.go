// Package audit writes one JSON line per tool call: who asked what, and how much
// came back.
package audit

import (
	"encoding/json"
	"fmt"
	"io"
	"os"
	"sync"
	"time"
)

// Entry is one tool call.
type Entry struct {
	Time time.Time `json:"time"`
	// Client is "stdio" for a local client, or the name of the token over HTTP.
	Client string `json:"client"`
	// Agent is the name and version the MCP client gave when it connected, such
	// as "claude-code 2.1.0". The client says it about itself: Client is what
	// was checked.
	Agent string          `json:"agent,omitempty"`
	Tool  string          `json:"tool"`
	Args  json.RawMessage `json:"args,omitempty"`
	// Rows, Bytes and Masked describe the result the agent got.
	Rows       int    `json:"rows"`
	Bytes      int    `json:"bytes"`
	Masked     int    `json:"masked"`
	DurationMS int64  `json:"duration_ms"`
	Error      string `json:"error,omitempty"`
}

// Log appends entries to a writer. It is safe for concurrent use.
type Log struct {
	mu sync.Mutex
	w  io.Writer
	c  io.Closer
}

// New writes to w.
func New(w io.Writer) *Log {
	return &Log{w: w}
}

// Open appends to the file at path, or writes to stderr when path is empty.
func Open(path string) (*Log, error) {
	if path == "" {
		return New(os.Stderr), nil
	}
	f, err := os.OpenFile(path, os.O_CREATE|os.O_APPEND|os.O_WRONLY, 0o600)
	if err != nil {
		return nil, fmt.Errorf("audit log: %w", err)
	}
	return &Log{w: f, c: f}, nil
}

// Write appends one entry as a single line. A caller that cannot record a call
// must not return its result.
func (l *Log) Write(e Entry) error {
	line, err := json.Marshal(e)
	if err != nil {
		return fmt.Errorf("audit log: %w", err)
	}
	line = append(line, '\n')
	l.mu.Lock()
	defer l.mu.Unlock()
	if _, err := l.w.Write(line); err != nil {
		return fmt.Errorf("audit log: %w", err)
	}
	return nil
}

// Close closes the file opened by Open.
func (l *Log) Close() error {
	if l.c == nil {
		return nil
	}
	return l.c.Close()
}
