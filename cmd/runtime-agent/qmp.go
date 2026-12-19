package main

import (
	"bufio"
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"net"
	"regexp"
	"sync"
	"time"
)

// QMPError is a structured QMP command error (QMP error class/desc or
// transport/timeout error).
type QMPError struct {
	Class   string
	Desc    string
	Timeout bool
}

func (e *QMPError) Error() string {
	if e.Class == "" {
		return "qmp: " + e.Desc
	}
	return fmt.Sprintf("qmp %s: %s", e.Class, e.Desc)
}

// QMPClient is a minimal typed QMP JSON-RPC client over a Unix socket.
type QMPClient struct {
	conn net.Conn
	br   *bufio.Reader

	mu     sync.Mutex
	nextID int
}

type qmpErrorPayload struct {
	Class string `json:"class"`
	Desc  string `json:"desc"`
}

type qmpMessage struct {
	QMP     map[string]any   `json:"QMP,omitempty"`
	Return  json.RawMessage  `json:"return,omitempty"`
	Error   *qmpErrorPayload `json:"error,omitempty"`
	ID      json.RawMessage  `json:"id,omitempty"`
	Event   string           `json:"event,omitempty"`
	Data    map[string]any   `json:"data,omitempty"`
	RawLine string           `json:"-"`
}

// DialQMP connects to a QMP Unix socket, reads the greeting, and negotiates
// qmp_capabilities.
func DialQMP(ctx context.Context, socketPath string, timeout time.Duration) (*QMPClient, error) {
	if timeout <= 0 {
		timeout = 5 * time.Second
	}
	d := net.Dialer{Timeout: timeout}
	conn, err := d.DialContext(ctx, "unix", socketPath)
	if err != nil {
		return nil, fmt.Errorf("qmp dial %s: %w", socketPath, err)
	}
	c := &QMPClient{conn: conn, br: bufio.NewReaderSize(conn, 64*1024)}
	if err := c.readGreeting(ctx, timeout); err != nil {
		_ = conn.Close()
		return nil, err
	}
	if _, err := c.Call(ctx, "qmp_capabilities", nil, timeout); err != nil {
		_ = conn.Close()
		return nil, fmt.Errorf("qmp capabilities: %w", err)
	}
	return c, nil
}

func (c *QMPClient) deadline(ctx context.Context, timeout time.Duration) time.Time {
	if timeout <= 0 {
		timeout = 30 * time.Second
	}
	d := time.Now().Add(timeout)
	if ctx != nil {
		if cd, ok := ctx.Deadline(); ok && cd.Before(d) {
			d = cd
		}
	}
	return d
}

func (c *QMPClient) readLineLocked(ctx context.Context, timeout time.Duration) (*qmpMessage, error) {
	_ = c.conn.SetReadDeadline(c.deadline(ctx, timeout))
	line, err := c.br.ReadBytes('\n')
	if err != nil {
		if ne, ok := err.(net.Error); ok && ne.Timeout() {
			return nil, &QMPError{Desc: "read timeout", Timeout: true}
		}
		return nil, &QMPError{Desc: err.Error()}
	}
	var m qmpMessage
	if err := json.Unmarshal(line, &m); err != nil {
		return nil, &QMPError{Desc: fmt.Sprintf("invalid QMP JSON: %v (%q)", err, string(line))}
	}
	m.RawLine = string(line)
	return &m, nil
}

func (c *QMPClient) readGreeting(ctx context.Context, timeout time.Duration) error {
	c.mu.Lock()
	defer c.mu.Unlock()
	m, err := c.readLineLocked(ctx, timeout)
	if err != nil {
		return fmt.Errorf("qmp greeting: %w", err)
	}
	if m.QMP == nil {
		return &QMPError{Desc: fmt.Sprintf("expected QMP greeting, got %q", m.RawLine)}
	}
	return nil
}

func rawIDEqual(raw json.RawMessage, want int) bool {
	if len(raw) == 0 {
		return false
	}
	var n int
	if err := json.Unmarshal(raw, &n); err == nil {
		return n == want
	}
	var s string
	if err := json.Unmarshal(raw, &s); err == nil {
		return s == fmt.Sprintf("%d", want)
	}
	return false
}

// Call executes one QMP command and waits for the response with matching id.
// Asynchronous QMP events are skipped.
func (c *QMPClient) Call(ctx context.Context, execute string, arguments map[string]any, timeout time.Duration) (json.RawMessage, error) {
	c.mu.Lock()
	defer c.mu.Unlock()
	if c.conn == nil {
		return nil, &QMPError{Desc: "QMP connection closed"}
	}
	c.nextID++
	id := c.nextID
	req := map[string]any{"execute": execute, "id": id}
	if arguments != nil {
		req["arguments"] = arguments
	}
	raw, err := json.Marshal(req)
	if err != nil {
		return nil, err
	}
	_ = c.conn.SetWriteDeadline(c.deadline(ctx, timeout))
	if _, err := c.conn.Write(append(raw, '\n')); err != nil {
		return nil, &QMPError{Desc: fmt.Sprintf("write: %v", err)}
	}
	for {
		if ctx != nil && ctx.Err() != nil {
			return nil, fmt.Errorf("qmp %s: %w", execute, ctx.Err())
		}
		m, err := c.readLineLocked(ctx, timeout)
		if err != nil {
			if qe, ok := err.(*QMPError); ok {
				return nil, fmt.Errorf("qmp %s: %w", execute, qe)
			}
			return nil, err
		}
		if m.Event != "" {
			continue
		}
		if len(m.ID) > 0 && !rawIDEqual(m.ID, id) {
			continue
		}
		if m.Error != nil {
			return nil, &QMPError{Class: m.Error.Class, Desc: m.Error.Desc}
		}
		if len(m.ID) == 0 && m.Return == nil && m.Error == nil {
			continue
		}
		return m.Return, nil
	}
}

func (c *QMPClient) Stop(ctx context.Context, timeout time.Duration) error {
	_, err := c.Call(ctx, "stop", nil, timeout)
	return err
}

func (c *QMPClient) Cont(ctx context.Context, timeout time.Duration) error {
	_, err := c.Call(ctx, "cont", nil, timeout)
	return err
}

func (c *QMPClient) Quit(ctx context.Context, timeout time.Duration) error {
	_, err := c.Call(ctx, "quit", nil, timeout)
	return err
}

type QMPStatus struct {
	Running    bool   `json:"running"`
	Status     string `json:"status"`
	Singlestep bool   `json:"singlestep"`
}

func (c *QMPClient) QueryStatus(ctx context.Context, timeout time.Duration) (QMPStatus, error) {
	var st QMPStatus
	raw, err := c.Call(ctx, "query-status", nil, timeout)
	if err != nil {
		return st, err
	}
	if len(raw) > 0 && string(raw) != "null" {
		if err := json.Unmarshal(raw, &st); err != nil {
			return st, &QMPError{Desc: fmt.Sprintf("query-status parse: %v", err)}
		}
	}
	return st, nil
}

// SetCapability sends migrate-set-capabilities for one capability.
func (c *QMPClient) SetCapability(ctx context.Context, capability string, state bool, timeout time.Duration) error {
	args := map[string]any{
		"capabilities": []map[string]any{{"capability": capability, "state": state}},
	}
	_, err := c.Call(ctx, "migrate-set-capabilities", args, timeout)
	return err
}

func (c *QMPClient) Migrate(ctx context.Context, uri string, timeout time.Duration) error {
	_, err := c.Call(ctx, "migrate", map[string]any{"uri": uri}, timeout)
	return err
}

func (c *QMPClient) MigrateIncoming(ctx context.Context, uri string, timeout time.Duration) error {
	_, err := c.Call(ctx, "migrate-incoming", map[string]any{"uri": uri}, timeout)
	return err
}

func (c *QMPClient) QueryMigrate(ctx context.Context, timeout time.Duration) (map[string]any, error) {
	raw, err := c.Call(ctx, "query-migrate", nil, timeout)
	if err != nil {
		return nil, err
	}
	out := map[string]any{}
	if len(raw) > 0 && string(raw) != "null" {
		if err := json.Unmarshal(raw, &out); err != nil {
			return nil, &QMPError{Desc: fmt.Sprintf("query-migrate parse: %v", err)}
		}
	}
	return out, nil
}

var errQMPMigrationFailed = errors.New("qmp: migration failed")

// WaitMigrate polls query-migrate every 20ms until completed or timeout.
func (c *QMPClient) WaitMigrate(ctx context.Context, timeout time.Duration) (map[string]any, error) {
	if timeout <= 0 {
		timeout = 30 * time.Second
	}
	deadline := time.Now().Add(timeout)
	var last map[string]any
	for {
		remaining := time.Until(deadline)
		if remaining <= 0 {
			return last, &QMPError{Desc: fmt.Sprintf("migrate timeout, last=%v", last), Timeout: true}
		}
		qto := 2 * time.Second
		if remaining < qto {
			qto = remaining
		}
		info, err := c.QueryMigrate(ctx, qto)
		if err != nil {
			return last, err
		}
		last = info
		status, _ := info["status"].(string)
		switch status {
		case "completed":
			return info, nil
		case "failed", "cancelled":
			return info, fmt.Errorf("%w: status=%s: %v", errQMPMigrationFailed, status, info)
		}
		select {
		case <-ctx.Done():
			return last, ctx.Err()
		case <-time.After(20 * time.Millisecond):
		}
	}
}

func (c *QMPClient) Close() error {
	c.mu.Lock()
	defer c.mu.Unlock()
	if c.conn == nil {
		return nil
	}
	err := c.conn.Close()
	c.conn = nil
	return err
}

var safeMigratePathRe = regexp.MustCompile(`^[A-Za-z0-9._/-]+$`)

func validateMigratePath(p string) error {
	if p == "" || !safeMigratePathRe.MatchString(p) || string(p[0]) != "/" {
		return fmt.Errorf("unsafe migrate path %q", p)
	}
	return nil
}

// zstdMigrateURI builds the QMP exec:zstd source URI for a validated staging
// path (streams compressed RAM/device state directly to path).
func zstdMigrateURI(path string) (string, error) {
	if err := validateMigratePath(path); err != nil {
		return "", err
	}
	return "exec:zstd -1 -T2 > " + path, nil
}

// zstdIncomingURI builds the QMP exec:zstd destination URI for a validated
// compressed snapshot path.
func zstdIncomingURI(path string) (string, error) {
	if err := validateMigratePath(path); err != nil {
		return "", err
	}
	return "exec:zstd -d -c " + path, nil
}
