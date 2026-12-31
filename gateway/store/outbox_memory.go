package store

import (
	"context"
	"encoding/json"
	"sort"
	"time"

	"gateway/contracts"
)

func normalizeOutbox(d contracts.OutboxDelivery, now time.Time) contracts.OutboxDelivery {
	if d.ID == "" {
		d.ID = "out_" + NewID()[:16]
	}
	if d.Status == "" {
		d.Status = contracts.OutboxPending
	}
	if d.UnknownPolicy == "" {
		d.UnknownPolicy = contracts.UnknownRetrySameKey
	}
	if d.MaxAttempts <= 0 {
		d.MaxAttempts = 5
	}
	if d.CreatedAt.IsZero() {
		d.CreatedAt = now
	}
	if d.UpdatedAt.IsZero() {
		d.UpdatedAt = now
	}
	if d.NextAttemptAt.IsZero() {
		d.NextAttemptAt = now
	}
	if len(d.Payload) == 0 {
		d.Payload = []byte("{}")
	}
	return d
}

func (m *Memory) enqueueOutboxLocked(d contracts.OutboxDelivery, now time.Time) contracts.OutboxDelivery {
	if m.outbox == nil {
		m.outbox = map[string]contracts.OutboxDelivery{}
	}
	if m.outboxByKey == nil {
		m.outboxByKey = map[string]string{}
	}
	dk := key(d.Channel, d.IdempotencyKey)
	if existingID, ok := m.outboxByKey[dk]; ok {
		if existing, ok := m.outbox[existingID]; ok {
			return existing
		}
	}
	d = normalizeOutbox(d, now)
	m.outbox[d.ID] = d
	m.outboxByKey[dk] = d.ID
	return d
}

func (m *Memory) EnqueueOutbox(_ context.Context, d contracts.OutboxDelivery) (contracts.OutboxDelivery, error) {
	m.mu.Lock()
	defer m.mu.Unlock()
	return m.enqueueOutboxLocked(d, time.Now().UTC()), nil
}

func (m *Memory) GetOutbox(_ context.Context, tenantID, id string) (contracts.OutboxDelivery, error) {
	m.mu.RLock()
	defer m.mu.RUnlock()
	d, ok := m.outbox[id]
	if !ok || (tenantID != "" && d.TenantID != tenantID) {
		return contracts.OutboxDelivery{}, ErrNotFound
	}
	return d, nil
}

func (m *Memory) ClaimDueOutbox(_ context.Context, channel string, now time.Time, lease time.Duration, limit int) ([]contracts.OutboxDelivery, error) {
	m.mu.Lock()
	defer m.mu.Unlock()
	if now.IsZero() {
		now = time.Now().UTC()
	}
	if lease <= 0 {
		lease = 30 * time.Second
	}
	if limit <= 0 {
		limit = 20
	}
	var candidates []contracts.OutboxDelivery
	for _, d := range m.outbox {
		if channel != "" && d.Channel != channel {
			continue
		}
		if d.Status != contracts.OutboxPending && d.Status != contracts.OutboxUnknown {
			continue
		}
		if d.Attempts >= d.MaxAttempts {
			continue
		}
		if d.NextAttemptAt.After(now) {
			continue
		}
		candidates = append(candidates, d)
	}
	sort.Slice(candidates, func(i, j int) bool {
		if !candidates[i].NextAttemptAt.Equal(candidates[j].NextAttemptAt) {
			return candidates[i].NextAttemptAt.Before(candidates[j].NextAttemptAt)
		}
		return candidates[i].CreatedAt.Before(candidates[j].CreatedAt)
	})
	if len(candidates) > limit {
		candidates = candidates[:limit]
	}
	claimed := make([]contracts.OutboxDelivery, 0, len(candidates))
	for _, d := range candidates {
		d.Status = contracts.OutboxUnknown
		d.Attempts++
		d.NextAttemptAt = now.Add(lease)
		d.UpdatedAt = now
		m.outbox[d.ID] = d
		claimed = append(claimed, d)
	}
	return claimed, nil
}

func (m *Memory) ClaimOutboxByID(_ context.Context, id string, now time.Time, lease time.Duration) (contracts.OutboxDelivery, bool, error) {
	m.mu.Lock()
	defer m.mu.Unlock()
	if now.IsZero() {
		now = time.Now().UTC()
	}
	if lease <= 0 {
		lease = 30 * time.Second
	}
	d, ok := m.outbox[id]
	if !ok {
		return contracts.OutboxDelivery{}, false, ErrNotFound
	}
	if (d.Status != contracts.OutboxPending && d.Status != contracts.OutboxUnknown) ||
		d.Attempts >= d.MaxAttempts ||
		d.NextAttemptAt.After(now) {
		return d, false, nil
	}
	d.Status = contracts.OutboxUnknown
	d.Attempts++
	d.NextAttemptAt = now.Add(lease)
	d.UpdatedAt = now
	m.outbox[id] = d
	return d, true, nil
}

func (m *Memory) MarkOutboxSent(_ context.Context, id string, result json.RawMessage, sentAt time.Time) error {
	m.mu.Lock()
	defer m.mu.Unlock()
	d, ok := m.outbox[id]
	if !ok {
		return ErrNotFound
	}
	if sentAt.IsZero() {
		sentAt = time.Now().UTC()
	}
	d.Status = contracts.OutboxSent
	if len(result) > 0 {
		d.Result = append(json.RawMessage(nil), result...)
	}
	d.SentAt = &sentAt
	d.LastError = ""
	d.UpdatedAt = sentAt
	m.outbox[id] = d
	return nil
}

func (m *Memory) MarkOutboxRetry(_ context.Context, id string, nextAttemptAt time.Time, lastErr string, permanent bool) error {
	m.mu.Lock()
	defer m.mu.Unlock()
	d, ok := m.outbox[id]
	if !ok {
		return ErrNotFound
	}
	now := time.Now().UTC()
	d.LastError = lastErr
	d.UpdatedAt = now
	if permanent || d.Attempts >= d.MaxAttempts {
		d.Status = contracts.OutboxFailed
	} else {
		d.Status = contracts.OutboxUnknown
		if nextAttemptAt.IsZero() {
			nextAttemptAt = now.Add(5 * time.Second)
		}
		d.NextAttemptAt = nextAttemptAt
	}
	m.outbox[id] = d
	return nil
}

func (m *Memory) MarkOutboxNeedsHuman(_ context.Context, id string, lastErr string) error {
	m.mu.Lock()
	defer m.mu.Unlock()
	d, ok := m.outbox[id]
	if !ok {
		return ErrNotFound
	}
	d.Status = contracts.OutboxNeedsHuman
	d.LastError = lastErr
	d.UpdatedAt = time.Now().UTC()
	m.outbox[id] = d
	return nil
}

func (m *Memory) ReplayOutbox(_ context.Context, tenantID, id string) (contracts.OutboxDelivery, error) {
	m.mu.Lock()
	defer m.mu.Unlock()
	d, ok := m.outbox[id]
	if !ok || (tenantID != "" && d.TenantID != tenantID) {
		return contracts.OutboxDelivery{}, ErrNotFound
	}
	if d.Status != contracts.OutboxFailed && d.Status != contracts.OutboxNeedsHuman {
		return d, ErrConflict
	}
	now := time.Now().UTC()
	d.Status = contracts.OutboxPending
	d.Attempts = 0
	d.LastError = ""
	d.NextAttemptAt = now
	d.UpdatedAt = now
	m.outbox[id] = d
	return d, nil
}

func (m *Memory) ListOutbox(_ context.Context, tenantID string, status contracts.OutboxStatus, limit int) ([]contracts.OutboxDelivery, error) {
	m.mu.RLock()
	defer m.mu.RUnlock()
	if limit <= 0 {
		limit = 50
	}
	var out []contracts.OutboxDelivery
	for _, d := range m.outbox {
		if tenantID != "" && d.TenantID != tenantID {
			continue
		}
		if status != "" && d.Status != status {
			continue
		}
		out = append(out, d)
	}
	sort.Slice(out, func(i, j int) bool {
		if !out[i].UpdatedAt.Equal(out[j].UpdatedAt) {
			return out[i].UpdatedAt.After(out[j].UpdatedAt)
		}
		return out[i].CreatedAt.After(out[j].CreatedAt)
	})
	if len(out) > limit {
		out = out[:limit]
	}
	return out, nil
}

func (m *Memory) ListOutboxByTurn(_ context.Context, tenantID, turnID string) ([]contracts.OutboxDelivery, error) {
	m.mu.RLock()
	defer m.mu.RUnlock()
	var out []contracts.OutboxDelivery
	for _, d := range m.outbox {
		if d.TenantID == tenantID && d.TurnID == turnID {
			out = append(out, d)
		}
	}
	sort.Slice(out, func(i, j int) bool {
		return out[i].CreatedAt.Before(out[j].CreatedAt)
	})
	return out, nil
}
