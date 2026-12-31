package store

import (
	"context"
	"encoding/json"
	"sort"
	"time"

	"gateway/contracts"
)

func approvalCallKey(turnID, toolUseID string) string {
	return turnID + "\x00" + toolUseID
}

func normalizeApproval(a contracts.Approval, now time.Time) contracts.Approval {
	if a.ID == "" {
		a.ID = "apr_" + NewID()[:16]
	}
	if a.Kind == "" {
		a.Kind = contracts.ApprovalKindTool
	}
	if a.Status == "" {
		a.Status = contracts.ApprovalPending
	}
	if len(a.ToolInput) == 0 {
		a.ToolInput = json.RawMessage(`{}`)
	} else {
		a.ToolInput = append(json.RawMessage(nil), a.ToolInput...)
	}
	if a.CreatedAt.IsZero() {
		a.CreatedAt = now
	}
	if a.UpdatedAt.IsZero() {
		a.UpdatedAt = a.CreatedAt
	}
	if a.ExpiresAt == nil {
		exp := a.CreatedAt.Add(24 * time.Hour)
		a.ExpiresAt = &exp
	} else {
		t := *a.ExpiresAt
		a.ExpiresAt = &t
	}
	if a.DecidedAt != nil {
		t := *a.DecidedAt
		a.DecidedAt = &t
	}
	return a
}

func cloneApproval(a contracts.Approval) contracts.Approval {
	if len(a.ToolInput) > 0 {
		a.ToolInput = append(json.RawMessage(nil), a.ToolInput...)
	}
	if a.ExpiresAt != nil {
		t := *a.ExpiresAt
		a.ExpiresAt = &t
	}
	if a.DecidedAt != nil {
		t := *a.DecidedAt
		a.DecidedAt = &t
	}
	return a
}

func (m *Memory) CreateApproval(_ context.Context, a contracts.Approval) (contracts.Approval, error) {
	m.mu.Lock()
	defer m.mu.Unlock()
	now := time.Now().UTC()
	if a.ToolUseID != "" {
		if existingID, ok := m.approvalsByCall[approvalCallKey(a.TurnID, a.ToolUseID)]; ok {
			if existing, ok := m.approvals[existingID]; ok {
				return cloneApproval(existing), nil
			}
		}
	}
	a = normalizeApproval(a, now)
	m.approvals[a.ID] = cloneApproval(a)
	if a.ToolUseID != "" {
		m.approvalsByCall[approvalCallKey(a.TurnID, a.ToolUseID)] = a.ID
	}
	return cloneApproval(a), nil
}

func (m *Memory) GetApproval(_ context.Context, tenantID, id string) (contracts.Approval, error) {
	m.mu.RLock()
	defer m.mu.RUnlock()
	a, ok := m.approvals[id]
	if !ok || (tenantID != "" && a.TenantID != tenantID) {
		return contracts.Approval{}, ErrNotFound
	}
	return cloneApproval(a), nil
}

func (m *Memory) ListApprovals(_ context.Context, tenantID string, filter contracts.ApprovalFilter) ([]contracts.Approval, error) {
	m.mu.RLock()
	defer m.mu.RUnlock()
	limit := filter.Limit
	if limit <= 0 {
		limit = 50
	}
	var out []contracts.Approval
	for _, a := range m.approvals {
		if tenantID != "" && a.TenantID != tenantID {
			continue
		}
		if filter.SessionID != "" && a.SessionID != filter.SessionID {
			continue
		}
		if filter.TurnID != "" && a.TurnID != filter.TurnID {
			continue
		}
		if filter.Status != "" && a.Status != filter.Status {
			continue
		}
		out = append(out, cloneApproval(a))
	}
	sort.Slice(out, func(i, j int) bool {
		if !out[i].CreatedAt.Equal(out[j].CreatedAt) {
			return out[i].CreatedAt.After(out[j].CreatedAt)
		}
		return out[i].ID > out[j].ID
	})
	if len(out) > limit {
		out = out[:limit]
	}
	return out, nil
}

func (m *Memory) DecideApproval(_ context.Context, tenantID, id string, decision contracts.ApprovalStatus, decidedBy, note string, now time.Time) (contracts.Approval, error) {
	m.mu.Lock()
	defer m.mu.Unlock()
	if now.IsZero() {
		now = time.Now().UTC()
	}
	a, ok := m.approvals[id]
	if !ok || (tenantID != "" && a.TenantID != tenantID) {
		return contracts.Approval{}, ErrNotFound
	}
	if a.Status != contracts.ApprovalPending {
		return cloneApproval(a), ErrConflict
	}
	if a.ExpiresAt != nil && now.After(*a.ExpiresAt) {
		a.Status = contracts.ApprovalExpired
		a.UpdatedAt = now
		m.approvals[id] = a
		return cloneApproval(a), ErrConflict
	}
	a.Status = decision
	a.DecidedBy = decidedBy
	a.DecisionNote = note
	decidedAt := now
	a.DecidedAt = &decidedAt
	a.UpdatedAt = now
	m.approvals[id] = a
	return cloneApproval(a), nil
}

func (m *Memory) SetApprovalOutbox(_ context.Context, tenantID, id, deliveryID string) error {
	m.mu.Lock()
	defer m.mu.Unlock()
	a, ok := m.approvals[id]
	if !ok || (tenantID != "" && a.TenantID != tenantID) {
		return ErrNotFound
	}
	a.OutboxDeliveryID = deliveryID
	a.UpdatedAt = time.Now().UTC()
	m.approvals[id] = a
	return nil
}

func (m *Memory) SetApprovalResumeTurn(_ context.Context, tenantID, id, resumeTurnID string) error {
	m.mu.Lock()
	defer m.mu.Unlock()
	a, ok := m.approvals[id]
	if !ok || (tenantID != "" && a.TenantID != tenantID) {
		return ErrNotFound
	}
	a.ResumeTurnID = resumeTurnID
	a.UpdatedAt = time.Now().UTC()
	m.approvals[id] = a
	return nil
}

func (m *Memory) ListApprovalsByResumeTurn(_ context.Context, tenantID, resumeTurnID string) ([]contracts.Approval, error) {
	m.mu.RLock()
	defer m.mu.RUnlock()
	var out []contracts.Approval
	for _, a := range m.approvals {
		if tenantID != "" && a.TenantID != tenantID {
			continue
		}
		if a.ResumeTurnID != resumeTurnID {
			continue
		}
		out = append(out, cloneApproval(a))
	}
	sort.Slice(out, func(i, j int) bool { return out[i].CreatedAt.Before(out[j].CreatedAt) })
	return out, nil
}

func (m *Memory) CancelPendingApprovalsForTurn(_ context.Context, tenantID, turnID, reason string) ([]contracts.Approval, error) {
	m.mu.Lock()
	defer m.mu.Unlock()
	now := time.Now().UTC()
	var canceled []contracts.Approval
	for id, a := range m.approvals {
		if (tenantID != "" && a.TenantID != tenantID) || a.TurnID != turnID {
			continue
		}
		if a.Status != contracts.ApprovalPending {
			continue
		}
		a.Status = contracts.ApprovalCanceled
		a.DecisionNote = reason
		decidedAt := now
		a.DecidedAt = &decidedAt
		a.UpdatedAt = now
		m.approvals[id] = a
		canceled = append(canceled, cloneApproval(a))
	}
	return canceled, nil
}
