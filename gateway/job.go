package main

import (
	"context"
	"crypto/rand"
	"encoding/hex"
	"errors"
	"strings"
	"sync"
	"time"
)

// Job states. A job only ever moves forward:
//
//	queued -> claiming -> running -> done | failed | canceled
const (
	statusQueued   = "queued"
	statusClaiming = "claiming"
	statusRunning  = "running"
	statusDone     = "done"
	statusFailed   = "failed"
	statusCanceled = "canceled"
)

const (
	maxHistoryEvents = 4000
	maxOutputBytes   = 8 << 20
)

// sseEvent is one line of the event stream. Kind doubles as the SSE event name
// so clients can filter without parsing JSON.
type sseEvent struct {
	Kind     string    `json:"kind"`
	At       time.Time `json:"at"`
	Status   string    `json:"status,omitempty"`
	Sandbox  string    `json:"sandbox,omitempty"`
	Build    string    `json:"build,omitempty"`
	Data     string    `json:"data,omitempty"`
	ExitCode *int      `json:"exit_code,omitempty"`
	Message  string    `json:"message,omitempty"`
}

type job struct {
	id     string
	prompt string

	mu       sync.Mutex
	status   string
	sandbox  string
	pod      string
	build    string
	exitCode int
	output   strings.Builder
	errMsg   string

	created    time.Time
	finishedAt time.Time

	subs    map[chan sseEvent]struct{}
	history []sseEvent
	dropped bool

	cancelFn     context.CancelFunc
	cancelReason string
}

type jobView struct {
	ID         string     `json:"job_id"`
	Status     string     `json:"status"`
	Sandbox    string     `json:"sandbox,omitempty"`
	Pod        string     `json:"pod,omitempty"`
	Build      string     `json:"build,omitempty"`
	ExitCode   *int       `json:"exit_code,omitempty"`
	Output     string     `json:"output,omitempty"`
	Error      string     `json:"error,omitempty"`
	CreatedAt  time.Time  `json:"created_at"`
	FinishedAt *time.Time `json:"finished_at,omitempty"`
	DurationMS int64      `json:"duration_ms,omitempty"`
}

func newJob(prompt string) *job {
	return &job{
		id:      newID(),
		prompt:  prompt,
		status:  statusQueued,
		created: time.Now(),
		subs:    map[chan sseEvent]struct{}{},
	}
}

func newID() string {
	var b [8]byte
	if _, err := rand.Read(b[:]); err != nil {
		return time.Now().Format("20060102150405.000000")
	}
	return hex.EncodeToString(b[:])
}

// emit appends to the replay history and fans out to every live subscriber.
// A slow subscriber is dropped rather than allowed to block the runner: the
// backlog on reconnect covers it.
func (j *job) emit(ev sseEvent) {
	ev.At = time.Now()
	j.mu.Lock()
	defer j.mu.Unlock()

	if len(j.history) < maxHistoryEvents {
		j.history = append(j.history, ev)
	} else if !j.dropped {
		j.dropped = true
		j.history = append(j.history[1:], sseEvent{
			Kind:    "stdout",
			At:      ev.At,
			Message: "event history truncated; reconnect for the current state",
		})
	}

	for ch := range j.subs {
		select {
		case ch <- ev:
		default:
			delete(j.subs, ch)
			close(ch)
		}
	}
}

func (j *job) subscribe() (<-chan sseEvent, []sseEvent, func()) {
	j.mu.Lock()
	defer j.mu.Unlock()

	ch := make(chan sseEvent, 256)
	backlog := make([]sseEvent, len(j.history))
	copy(backlog, j.history)

	done := j.status == statusDone || j.status == statusFailed || j.status == statusCanceled
	if done {
		// terminal state: replay and let the caller close immediately
		return ch, backlog, func() {}
	}

	j.subs[ch] = struct{}{}
	return ch, backlog, func() {
		j.mu.Lock()
		defer j.mu.Unlock()
		if _, ok := j.subs[ch]; ok {
			delete(j.subs, ch)
			close(ch)
		}
	}
}

func (j *job) setStatus(status string) {
	j.mu.Lock()
	j.status = status
	ev := sseEvent{Kind: "status", Status: status, Sandbox: j.sandbox, Build: j.build}
	j.mu.Unlock()
	j.emit(ev)
}

// cancelMessage reports why a job was canceled, for the terminal event.
func (j *job) cancelMessage() string {
	j.mu.Lock()
	defer j.mu.Unlock()
	if j.cancelReason == "" {
		return "canceled"
	}
	return "canceled: " + j.cancelReason
}

func (j *job) setSandbox(sandboxName, pod string) {
	j.mu.Lock()
	j.sandbox, j.pod = sandboxName, pod
	j.mu.Unlock()
}

func (j *job) setBuild(build string) {
	j.mu.Lock()
	j.build = build
	j.mu.Unlock()
}

func (j *job) writeOutput(chunk string) {
	j.mu.Lock()
	if j.output.Len() < maxOutputBytes {
		if room := maxOutputBytes - j.output.Len(); len(chunk) > room {
			chunk = chunk[:room]
		}
		j.output.WriteString(chunk)
	}
	j.mu.Unlock()
}

func (j *job) setCancel(fn context.CancelFunc) {
	j.mu.Lock()
	j.cancelFn = fn
	j.mu.Unlock()
}

// cancel is safe to call from an HTTP handler while the runner is mid-stream.
func (j *job) cancel(reason string) {
	j.mu.Lock()
	fn := j.cancelFn
	already := j.status == statusDone || j.status == statusFailed || j.status == statusCanceled
	if !already {
		j.cancelReason = reason
	}
	j.mu.Unlock()

	if already {
		return
	}
	if fn != nil {
		fn()
	}
}

func (j *job) finish(status string, exitCode int, errMsg string) {
	j.mu.Lock()
	if j.status == statusDone || j.status == statusFailed || j.status == statusCanceled {
		j.mu.Unlock()
		return
	}
	j.status = status
	j.exitCode = exitCode
	j.errMsg = errMsg
	j.finishedAt = time.Now()
	j.mu.Unlock()

	ev := sseEvent{Kind: status}
	if status == statusFailed {
		ev.Message = errMsg
	}
	code := exitCode
	ev.ExitCode = &code
	j.emit(ev)

	// close all subscribers so SSE handlers exit
	j.mu.Lock()
	for ch := range j.subs {
		delete(j.subs, ch)
		close(ch)
	}
	j.mu.Unlock()
}

func (j *job) finished() bool {
	j.mu.Lock()
	defer j.mu.Unlock()
	return j.status == statusDone || j.status == statusFailed || j.status == statusCanceled
}

func (j *job) snapshot() jobView {
	j.mu.Lock()
	defer j.mu.Unlock()

	v := jobView{
		ID:        j.id,
		Status:    j.status,
		Sandbox:   j.sandbox,
		Pod:       j.pod,
		Build:     j.build,
		Output:    j.output.String(),
		Error:     j.errMsg,
		CreatedAt: j.created,
	}
	if j.exitCode != 0 || j.status == statusDone {
		code := j.exitCode
		v.ExitCode = &code
	}
	if !j.finishedAt.IsZero() {
		t := j.finishedAt
		v.FinishedAt = &t
		v.DurationMS = t.Sub(j.created).Milliseconds()
	}
	return v
}

type store struct {
	mu     sync.RWMutex
	jobs   map[string]*job
	maxAge time.Duration
}

func newStore(maxAge time.Duration) *store {
	return &store{jobs: map[string]*job{}, maxAge: maxAge}
}

func (s *store) newJob(prompt string) *job {
	j := newJob(prompt)
	s.mu.Lock()
	s.jobs[j.id] = j
	s.mu.Unlock()
	return j
}

func (s *store) get(id string) (*job, error) {
	s.mu.RLock()
	defer s.mu.RUnlock()
	j, ok := s.jobs[id]
	if !ok {
		return nil, errors.New("job not found")
	}
	return j, nil
}

// reap forgets finished jobs once they are older than maxAge. In production the
// job row would live in a database and this would be a retention policy.
func (s *store) reap() {
	cutoff := time.Now().Add(-s.maxAge)
	s.mu.Lock()
	defer s.mu.Unlock()
	for id, j := range s.jobs {
		j.mu.Lock()
		done := !j.finishedAt.IsZero() && j.finishedAt.Before(cutoff)
		j.mu.Unlock()
		if done {
			delete(s.jobs, id)
		}
	}
}
