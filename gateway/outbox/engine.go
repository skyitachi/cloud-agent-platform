// Package outbox implements the platform's universal transactional outbox engine.
// Every external side effect (channel replies, proactive alerts, webhooks,
// control-plane MCP write tools, approved proposal executions) flows through
// this package for crash-safe durability, idempotent execution, and Figure-3
// unknown-outcome recovery (retry_same_key | reconcile_then_retry | ask_human).
package outbox

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"log"
	"sort"
	"sync"
	"time"

	"gateway/contracts"
	"gateway/metrics"
	"gateway/store"
)

var (
	ErrNoExecutor = errors.New("outbox: no executor registered for channel")
	ErrInFlight   = errors.New("outbox: delivery is currently in flight")
	ErrNeedsHuman = errors.New("outbox: delivery outcome unknown and requires human resolution")
	ErrFailed     = errors.New("outbox: delivery permanently failed")
)

// ExecResult captures the outcome of one outbound side-effect execution.
type ExecResult struct {
	Output    json.RawMessage
	Retryable bool
	Permanent bool
	Err       error
}

// Executor performs external side effects for one channel/executor namespace
// (e.g., "feishu", "webhook", "github"). Credentials live inside the Executor
// on the control plane and never enter sandbox containers.
type Executor interface {
	Name() string
	Execute(ctx context.Context, d contracts.OutboxDelivery) ExecResult
}

// Reconciler is optionally implemented by Executors whose remote APIs do not
// support idempotency keys, allowing the engine to query remote state before
// retrying an "unknown" delivery (reconcile_then_retry).
type Reconciler interface {
	Reconcile(ctx context.Context, d contracts.OutboxDelivery) (alreadyDone bool, output json.RawMessage, err error)
}

// ToolSpec exposes a named side-effect operation to sandboxed agents via
// /internal/mcp and /internal/effects.
type ToolSpec struct {
	Name          string                  `json:"name"`
	Description   string                  `json:"description"`
	Channel       string                  `json:"channel"`
	Operation     string                  `json:"operation"`
	UnknownPolicy contracts.UnknownPolicy `json:"unknown_policy,omitempty"`
	InputSchema   json.RawMessage         `json:"input_schema"`
}

// Engine coordinates both asynchronous outbox dispatch and synchronous
// idempotent side-effect execution across all registered Executors.
type Engine struct {
	store store.Store
	lease time.Duration

	mu        sync.RWMutex
	executors map[string]Executor
	tools     map[string]ToolSpec

	notify chan struct{}
}

func NewEngine(st store.Store) *Engine {
	return &Engine{
		store:     st,
		lease:     30 * time.Second,
		executors: map[string]Executor{},
		tools:     map[string]ToolSpec{},
		notify:    make(chan struct{}, 1),
	}
}

func (e *Engine) RegisterExecutor(exec Executor) {
	if exec == nil || exec.Name() == "" {
		return
	}
	e.mu.Lock()
	e.executors[exec.Name()] = exec
	e.mu.Unlock()
}

func (e *Engine) RegisterTool(spec ToolSpec) {
	if spec.Name == "" || spec.Channel == "" {
		return
	}
	if spec.UnknownPolicy == "" {
		spec.UnknownPolicy = contracts.UnknownRetrySameKey
	}
	if len(spec.InputSchema) == 0 {
		spec.InputSchema = json.RawMessage(`{"type":"object"}`)
	}
	e.mu.Lock()
	e.tools[spec.Name] = spec
	e.mu.Unlock()
}

func (e *Engine) LookupTool(name string) (ToolSpec, bool) {
	e.mu.RLock()
	defer e.mu.RUnlock()
	t, ok := e.tools[name]
	return t, ok
}

func (e *Engine) ListTools() []ToolSpec {
	e.mu.RLock()
	defer e.mu.RUnlock()
	out := make([]ToolSpec, 0, len(e.tools))
	for _, t := range e.tools {
		out = append(out, t)
	}
	sort.Slice(out, func(i, j int) bool { return out[i].Name < out[j].Name })
	return out
}

func (e *Engine) executorFor(channel string) (Executor, bool) {
	e.mu.RLock()
	defer e.mu.RUnlock()
	ex, ok := e.executors[channel]
	return ex, ok
}

// Notify wakes RunDispatcher immediately on the local replica so new outbox
// deliveries don't wait for the next poll tick.
func (e *Engine) Notify() {
	select {
	case e.notify <- struct{}{}:
	default:
	}
}

// Enqueue persists a delivery idempotently and wakes the local dispatcher.
func (e *Engine) Enqueue(ctx context.Context, d contracts.OutboxDelivery) (contracts.OutboxDelivery, error) {
	stored, err := e.store.EnqueueOutbox(ctx, d)
	if err != nil {
		return stored, err
	}
	metrics.CounterAdd("ccs_outbox_enqueued_total", "Outbox deliveries enqueued", 1)
	e.Notify()
	return stored, nil
}

// ExecuteSync performs a synchronous, crash-safe, idempotent side effect for
// sandbox tool calls (/internal/mcp and /internal/effects):
//   - If (channel, idempotency_key) is already "sent", returns cached Result immediately.
//   - If "pending" (or expired "unknown" permitted by UnknownPolicy), claims it
//     (transitioning to "unknown" with a lease BEFORE calling the remote),
//     executes once, and durably records "sent" + Result (or retry/needs_human/failed).
func (e *Engine) ExecuteSync(ctx context.Context, d contracts.OutboxDelivery) (contracts.OutboxDelivery, error) {
	if e.store == nil {
		return d, errors.New("outbox: store not configured")
	}
	exec, ok := e.executorFor(d.Channel)
	if !ok {
		return d, fmt.Errorf("%w: %s", ErrNoExecutor, d.Channel)
	}

	stored, err := e.store.EnqueueOutbox(ctx, d)
	if err != nil {
		return stored, err
	}
	switch stored.Status {
	case contracts.OutboxSent:
		return stored, nil
	case contracts.OutboxNeedsHuman:
		return stored, fmt.Errorf("%w: %s", ErrNeedsHuman, stored.LastError)
	case contracts.OutboxFailed:
		return stored, fmt.Errorf("%w: %s", ErrFailed, stored.LastError)
	}

	// If a previous attempt already transitioned this row to "unknown" and
	// crashed/timed out, handle recovery before attempting a re-send.
	if stored.Status == contracts.OutboxUnknown && stored.Attempts > 0 {
		if resolved, done, rerr := e.handleUnknownBeforeRetry(ctx, exec, stored); done || rerr != nil {
			return resolved, rerr
		}
	}

	claimed, ok, err := e.store.ClaimOutboxByID(ctx, stored.ID, time.Now().UTC(), e.lease)
	if err != nil {
		return stored, err
	}
	if !ok {
		if claimed.Status == contracts.OutboxSent {
			return claimed, nil
		}
		if claimed.Status == contracts.OutboxNeedsHuman {
			return claimed, fmt.Errorf("%w: %s", ErrNeedsHuman, claimed.LastError)
		}
		if claimed.Status == contracts.OutboxFailed {
			return claimed, fmt.Errorf("%w: %s", ErrFailed, claimed.LastError)
		}
		return claimed, ErrInFlight
	}

	return e.executeClaimed(ctx, exec, claimed)
}

// RunDispatcher drains all due outbox deliveries across all registered channels
// until ctx is canceled. Intended to run under runAsLeader.
func (e *Engine) RunDispatcher(ctx context.Context, pollInterval time.Duration) {
	if pollInterval <= 0 {
		pollInterval = time.Second
	}
	ticker := time.NewTicker(pollInterval)
	defer ticker.Stop()
	for {
		e.ProcessOnce(ctx, time.Now().UTC())
		select {
		case <-ctx.Done():
			return
		case <-e.notify:
		case <-ticker.C:
		}
	}
}

// ProcessOnce claims due deliveries across all channels and executes them.
func (e *Engine) ProcessOnce(ctx context.Context, now time.Time) int {
	if e.store == nil {
		return 0
	}
	if now.IsZero() {
		now = time.Now().UTC()
	}
	claimed, err := e.store.ClaimDueOutbox(ctx, "", now, e.lease, 20)
	if err != nil {
		log.Printf("[outbox] claim due: %v", err)
		return 0
	}
	for _, d := range claimed {
		exec, ok := e.executorFor(d.Channel)
		if !ok {
			// Leave untouched for a short retry in case an executor isn't enabled on this build.
			_ = e.store.MarkOutboxRetry(ctx, d.ID, now.Add(time.Minute), "no executor registered for channel "+d.Channel, false)
			continue
		}
		// Attempts > 1 means a previous attempt entered "unknown" (timeout or crash).
		if d.Attempts > 1 {
			if _, done, _ := e.handleUnknownBeforeRetry(ctx, exec, d); done {
				continue
			}
		}
		_, _ = e.executeClaimed(ctx, exec, d)
	}
	return len(claimed)
}

// handleUnknownBeforeRetry implements the three exits for an unknown delivery:
//   1. retry_same_key -> proceed to Execute with the same idempotency_key.
//   2. reconcile_then_retry -> query remote state; if already done, mark sent.
//   3. ask_human -> transition to needs_human and halt automatic retry.
func (e *Engine) handleUnknownBeforeRetry(ctx context.Context, exec Executor, d contracts.OutboxDelivery) (contracts.OutboxDelivery, bool, error) {
	policy := d.UnknownPolicy
	if policy == "" {
		policy = contracts.UnknownRetrySameKey
	}
	switch policy {
	case contracts.UnknownAskHuman:
		msg := d.LastError
		if msg == "" {
			msg = "previous attempt outcome is unknown; automatic retry disabled by ask_human policy"
		}
		if err := e.store.MarkOutboxNeedsHuman(ctx, d.ID, msg); err != nil {
			return d, true, err
		}
		metrics.CounterAdd("ccs_outbox_needs_human_total", "Outbox deliveries escalated to human", 1)
		d.Status = contracts.OutboxNeedsHuman
		d.LastError = msg
		return d, true, fmt.Errorf("%w: %s", ErrNeedsHuman, msg)

	case contracts.UnknownReconcileThenRetry:
		rec, ok := exec.(Reconciler)
		if !ok {
			msg := "unknown_policy=reconcile_then_retry but executor does not implement Reconciler"
			_ = e.store.MarkOutboxNeedsHuman(ctx, d.ID, msg)
			metrics.CounterAdd("ccs_outbox_needs_human_total", "Outbox deliveries escalated to human", 1)
			d.Status = contracts.OutboxNeedsHuman
			d.LastError = msg
			return d, true, fmt.Errorf("%w: %s", ErrNeedsHuman, msg)
		}
		alreadyDone, out, err := rec.Reconcile(ctx, d)
		if err != nil {
			next := time.Now().UTC().Add(Backoff(d.Attempts))
			_ = e.store.MarkOutboxRetry(ctx, d.ID, next, "reconcile: "+err.Error(), false)
			return d, true, err
		}
		if alreadyDone {
			now := time.Now().UTC()
			if err := e.store.MarkOutboxSent(ctx, d.ID, out, now); err != nil {
				return d, true, err
			}
			metrics.CounterAdd("ccs_outbox_sent_total", "Outbox deliveries completed", 1)
			d.Status = contracts.OutboxSent
			d.Result = out
			d.SentAt = &now
			return d, true, nil
		}
		return d, false, nil

	default: // UnknownRetrySameKey
		return d, false, nil
	}
}

func (e *Engine) executeClaimed(ctx context.Context, exec Executor, d contracts.OutboxDelivery) (contracts.OutboxDelivery, error) {
	res := exec.Execute(ctx, d)
	if res.Err == nil {
		now := time.Now().UTC()
		if err := e.store.MarkOutboxSent(ctx, d.ID, res.Output, now); err != nil {
			log.Printf("[outbox] mark sent %s: %v", d.ID, err)
			return d, err
		}
		metrics.CounterAdd("ccs_outbox_sent_total", "Outbox deliveries completed", 1)
		d.Status = contracts.OutboxSent
		d.Result = res.Output
		d.SentAt = &now
		d.LastError = ""
		return d, nil
	}

	// If the remote outcome is uncertain (retryable/timeout) and the policy is
	// ask_human, immediately stop automatic retries and escalate.
	if res.Retryable && !res.Permanent && d.UnknownPolicy == contracts.UnknownAskHuman {
		_ = e.store.MarkOutboxNeedsHuman(ctx, d.ID, res.Err.Error())
		metrics.CounterAdd("ccs_outbox_needs_human_total", "Outbox deliveries escalated to human", 1)
		d.Status = contracts.OutboxNeedsHuman
		d.LastError = res.Err.Error()
		return d, fmt.Errorf("%w: %v", ErrNeedsHuman, res.Err)
	}

	permanent := res.Permanent || !res.Retryable
	next := time.Now().UTC().Add(Backoff(d.Attempts))
	if err := e.store.MarkOutboxRetry(ctx, d.ID, next, res.Err.Error(), permanent); err != nil {
		log.Printf("[outbox] mark retry %s: %v", d.ID, err)
	}
	if permanent || d.Attempts >= d.MaxAttempts {
		metrics.CounterAdd("ccs_outbox_failed_total", "Outbox deliveries permanently failed", 1)
		d.Status = contracts.OutboxFailed
	} else {
		metrics.CounterAdd("ccs_outbox_retry_total", "Outbox delivery retries scheduled", 1)
		d.Status = contracts.OutboxUnknown
		d.NextAttemptAt = next
	}
	d.LastError = res.Err.Error()
	return d, res.Err
}

// Backoff returns exponential retry delay capped at 5 minutes.
func Backoff(attempts int) time.Duration {
	if attempts <= 1 {
		return 5 * time.Second
	}
	d := 5 * time.Second
	for i := 1; i < attempts && d < 5*time.Minute; i++ {
		d *= 2
	}
	if d > 5*time.Minute {
		return 5 * time.Minute
	}
	return d
}
