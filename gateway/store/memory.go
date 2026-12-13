package store

import (
	"context"
	"sort"
	"sync"
	"time"

	"gateway/contracts"
)

// Memory is an in-process Store used by tests and local development. It is
// not safe for multi-replica use; Postgres is the production implementation.
type Memory struct {
	mu        sync.RWMutex
	sessions  map[string]contracts.Session
	turns     map[string]contracts.Turn
	messages  map[string][]contracts.Message
	events    map[string][]contracts.Event
	snapshots map[string][]Snapshot
	versions  map[string]SessionVersion
	leases    map[string]Lease
}

func NewMemory() *Memory {
	return &Memory{
		sessions:  map[string]contracts.Session{},
		turns:     map[string]contracts.Turn{},
		messages:  map[string][]contracts.Message{},
		events:    map[string][]contracts.Event{},
		snapshots: map[string][]Snapshot{},
		versions:  map[string]SessionVersion{},
		leases:    map[string]Lease{},
	}
}

func (m *Memory) CreateSession(_ context.Context, s contracts.Session) error {
	m.mu.Lock()
	defer m.mu.Unlock()
	k := key(s.TenantID, s.ID)
	if _, ok := m.sessions[k]; ok {
		return ErrConflict
	}
	now := time.Now().UTC()
	if s.CreatedAt.IsZero() {
		s.CreatedAt = now
	}
	if s.UpdatedAt.IsZero() {
		s.UpdatedAt = s.CreatedAt
	}
	m.sessions[k] = s
	return nil
}

func (m *Memory) GetSession(_ context.Context, tenantID, sessionID string) (contracts.Session, error) {
	m.mu.RLock()
	defer m.mu.RUnlock()
	s, ok := m.sessions[key(tenantID, sessionID)]
	if !ok {
		return contracts.Session{}, ErrNotFound
	}
	return s, nil
}

func (m *Memory) ListSessions(_ context.Context, tenantID string, limit int) ([]contracts.Session, error) {
	m.mu.RLock()
	defer m.mu.RUnlock()
	var out []contracts.Session
	for _, s := range m.sessions {
		if s.TenantID == tenantID {
			out = append(out, s)
		}
	}
	sort.Slice(out, func(i, j int) bool { return out[i].UpdatedAt.After(out[j].UpdatedAt) })
	if limit > 0 && len(out) > limit {
		out = out[:limit]
	}
	return out, nil
}

func (m *Memory) UpdateSessionStatus(_ context.Context, tenantID, sessionID string, status contracts.SessionStatus) error {
	m.mu.Lock()
	defer m.mu.Unlock()
	k := key(tenantID, sessionID)
	s, ok := m.sessions[k]
	if !ok {
		return ErrNotFound
	}
	s.Status = status
	s.UpdatedAt = time.Now().UTC()
	m.sessions[k] = s
	return nil
}

func (m *Memory) CreateTurn(_ context.Context, t contracts.Turn) error {
	m.mu.Lock()
	defer m.mu.Unlock()
	k := key(t.TenantID, t.ID)
	if _, ok := m.turns[k]; ok {
		return ErrConflict
	}
	if t.CreatedAt.IsZero() {
		t.CreatedAt = time.Now().UTC()
	}
	m.turns[k] = t
	return nil
}

func (m *Memory) GetTurn(_ context.Context, tenantID, turnID string) (contracts.Turn, error) {
	m.mu.RLock()
	defer m.mu.RUnlock()
	t, ok := m.turns[key(tenantID, turnID)]
	if !ok {
		return contracts.Turn{}, ErrNotFound
	}
	return t, nil
}

func (m *Memory) UpdateTurnStatus(_ context.Context, tenantID, turnID string, status contracts.TurnStatus, finishedAt *time.Time) error {
	m.mu.Lock()
	defer m.mu.Unlock()
	k := key(tenantID, turnID)
	t, ok := m.turns[k]
	if !ok {
		return ErrNotFound
	}
	t.Status = status
	t.FinishedAt = finishedAt
	m.turns[k] = t
	return nil
}

func (m *Memory) AppendMessage(_ context.Context, msg contracts.Message) error {
	m.mu.Lock()
	defer m.mu.Unlock()
	k := key(msg.TenantID, msg.SessionID)
	for _, existing := range m.messages[k] {
		if existing.ID == msg.ID {
			return nil
		}
	}
	if msg.CreatedAt.IsZero() {
		msg.CreatedAt = time.Now().UTC()
	}
	m.messages[k] = append(m.messages[k], msg)
	return nil
}

func (m *Memory) ListMessages(_ context.Context, tenantID, sessionID string, limit int) ([]contracts.Message, error) {
	m.mu.RLock()
	defer m.mu.RUnlock()
	if limit <= 0 {
		limit = 100
	}
	src := m.messages[key(tenantID, sessionID)]
	if len(src) > limit {
		src = src[len(src)-limit:]
	}
	out := make([]contracts.Message, len(src))
	copy(out, src)
	return out, nil
}

func (m *Memory) AppendEvent(_ context.Context, ev contracts.Event) error {
	m.mu.Lock()
	defer m.mu.Unlock()
	k := key(ev.TenantID, ev.SessionID)
	for _, existing := range m.events[k] {
		if existing.Seq == ev.Seq {
			return nil
		}
	}
	if ev.At.IsZero() {
		ev.At = time.Now().UTC()
	}
	m.events[k] = append(m.events[k], ev)
	sort.Slice(m.events[k], func(i, j int) bool { return m.events[k][i].Seq < m.events[k][j].Seq })
	return nil
}

func (m *Memory) ListEvents(_ context.Context, tenantID, sessionID string, afterSeq int64, limit int) ([]contracts.Event, error) {
	m.mu.RLock()
	defer m.mu.RUnlock()
	if limit <= 0 {
		limit = 1000
	}
	var out []contracts.Event
	for _, ev := range m.events[key(tenantID, sessionID)] {
		if ev.Seq > afterSeq {
			out = append(out, ev)
			if len(out) >= limit {
				break
			}
		}
	}
	return out, nil
}

func (m *Memory) CreateSnapshot(_ context.Context, s Snapshot) error {
	m.mu.Lock()
	defer m.mu.Unlock()
	k := key(s.TenantID, s.SessionID)
	for _, existing := range m.snapshots[k] {
		if existing.Kind == s.Kind && existing.Version == s.Version {
			if existing.S3URI != s.S3URI {
				return ErrConflict
			}
			return nil
		}
	}
	if s.ID == "" {
		s.ID = NewID()
	}
	if s.CreatedAt.IsZero() {
		s.CreatedAt = time.Now().UTC()
	}
	m.snapshots[k] = append(m.snapshots[k], s)
	return nil
}

func (m *Memory) GetSnapshot(_ context.Context, tenantID, snapshotID string) (Snapshot, error) {
	m.mu.RLock()
	defer m.mu.RUnlock()
	for _, list := range m.snapshots {
		for _, s := range list {
			if s.ID == snapshotID && s.TenantID == tenantID {
				return s, nil
			}
		}
	}
	return Snapshot{}, ErrNotFound
}

func (m *Memory) findSnapshot(k, kind string, version int64) (Snapshot, bool) {
	for _, s := range m.snapshots[k] {
		if s.Kind == kind && s.Version == version {
			return s, true
		}
	}
	return Snapshot{}, false
}

func (m *Memory) CommitTurn(_ context.Context, c TurnCommit) error {
	m.mu.Lock()
	defer m.mu.Unlock()

	k := key(c.TenantID, c.SessionID)
	cur, hasVersion := m.versions[k]
	if !hasVersion {
		cur = SessionVersion{SessionID: c.SessionID, TenantID: c.TenantID}
	}
	if c.ExpectedWorkspaceVersion != cur.WorkspaceVersion ||
		c.ExpectedCheckpointVersion != cur.CheckpointVersion {
		return ErrConflict
	}

	for _, msg := range c.Messages {
		exists := false
		for _, existing := range m.messages[k] {
			if existing.ID == msg.ID {
				exists = true
				break
			}
		}
		if exists {
			continue
		}
		if msg.CreatedAt.IsZero() {
			msg.CreatedAt = time.Now().UTC()
		}
		m.messages[k] = append(m.messages[k], msg)
	}

	for _, ev := range c.Events {
		exists := false
		for _, existing := range m.events[k] {
			if existing.Seq == ev.Seq {
				exists = true
				break
			}
		}
		if exists {
			continue
		}
		if ev.At.IsZero() {
			ev.At = time.Now().UTC()
		}
		m.events[k] = append(m.events[k], ev)
	}
	sort.Slice(m.events[k], func(i, j int) bool { return m.events[k][i].Seq < m.events[k][j].Seq })

	if c.WorkspaceSnapshot != nil {
		s := *c.WorkspaceSnapshot
		if s.Version <= 0 {
			s.Version = cur.WorkspaceVersion + 1
		}
		if s.Version <= cur.WorkspaceVersion {
			return ErrConflict
		}
		if s.ID == "" {
			s.ID = NewID()
		}
		if existing, ok := m.findSnapshot(k, s.Kind, s.Version); ok {
			if existing.S3URI != s.S3URI {
				return ErrConflict
			}
			s = existing
		} else {
			m.snapshots[k] = append(m.snapshots[k], s)
		}
		cur.WorkspaceSnapshotID = s.ID
		cur.WorkspaceVersion = s.Version
	}

	if c.CheckpointSnapshot != nil {
		s := *c.CheckpointSnapshot
		if s.Version <= 0 {
			s.Version = cur.CheckpointVersion + 1
		}
		if s.Version <= cur.CheckpointVersion {
			return ErrConflict
		}
		if s.ID == "" {
			s.ID = NewID()
		}
		if existing, ok := m.findSnapshot(k, s.Kind, s.Version); ok {
			if existing.S3URI != s.S3URI {
				return ErrConflict
			}
			s = existing
		} else {
			m.snapshots[k] = append(m.snapshots[k], s)
		}
		cur.CheckpointSnapshotID = s.ID
		cur.CheckpointVersion = s.Version
	}

	if c.HeadMessageID != "" {
		cur.HeadMessageID = c.HeadMessageID
	} else if len(c.Messages) > 0 {
		cur.HeadMessageID = c.Messages[len(c.Messages)-1].ID
	}
	cur.UpdatedAt = time.Now().UTC()
	m.versions[k] = cur

	tk := key(c.TenantID, c.TurnID)
	t, ok := m.turns[tk]
	if !ok {
		return ErrNotFound
	}
	status := c.Status
	if status == "" {
		status = contracts.TurnDone
	}
	finished := c.FinishedAt
	if finished == nil {
		now := time.Now().UTC()
		finished = &now
	}
	t.Status = status
	t.FinishedAt = finished
	m.turns[tk] = t

	if s, ok := m.sessions[k]; ok {
		s.UpdatedAt = time.Now().UTC()
		m.sessions[k] = s
	}
	return nil
}

func (m *Memory) GetSessionVersion(_ context.Context, tenantID, sessionID string) (SessionVersion, error) {
	m.mu.RLock()
	defer m.mu.RUnlock()
	v, ok := m.versions[key(tenantID, sessionID)]
	if !ok {
		return SessionVersion{SessionID: sessionID, TenantID: tenantID}, ErrNotFound
	}
	return v, nil
}

func (m *Memory) UpsertLease(_ context.Context, l Lease) error {
	m.mu.Lock()
	defer m.mu.Unlock()
	if existing, ok := m.leases[l.SessionID]; ok && existing.FencingToken > l.FencingToken {
		l.FencingToken = existing.FencingToken
	}
	if l.UpdatedAt.IsZero() {
		l.UpdatedAt = time.Now().UTC()
	}
	m.leases[l.SessionID] = l
	return nil
}

func (m *Memory) GetLease(_ context.Context, sessionID string) (Lease, error) {
	m.mu.RLock()
	defer m.mu.RUnlock()
	l, ok := m.leases[sessionID]
	if !ok {
		return Lease{}, ErrNotFound
	}
	return l, nil
}

func (m *Memory) DeleteLease(_ context.Context, sessionID string) error {
	m.mu.Lock()
	defer m.mu.Unlock()
	delete(m.leases, sessionID)
	return nil
}

func (m *Memory) ListExpiredLeases(_ context.Context, now time.Time) ([]Lease, error) {
	m.mu.RLock()
	defer m.mu.RUnlock()
	var out []Lease
	for _, l := range m.leases {
		if l.ExpiresAt.Before(now) {
			out = append(out, l)
		}
	}
	sort.Slice(out, func(i, j int) bool { return out[i].ExpiresAt.Before(out[j].ExpiresAt) })
	return out, nil
}

func (m *Memory) SubmitTurn(_ context.Context, t contracts.Turn, msg contracts.Message, ev contracts.Event) (contracts.Event, error) {
	m.mu.Lock()
	defer m.mu.Unlock()

	sk := key(t.TenantID, t.SessionID)
	if _, ok := m.sessions[sk]; !ok {
		return ev, ErrNotFound
	}
	if t.ClientMsgID != "" {
		for _, existing := range m.turns {
			if existing.TenantID == t.TenantID && existing.SessionID == t.SessionID && existing.ClientMsgID == t.ClientMsgID {
				return ev, ErrConflict
			}
		}
	}

	var maxSeq int64
	for _, e := range m.events[sk] {
		if e.Seq > maxSeq {
			maxSeq = e.Seq
		}
	}
	ev.Seq = maxSeq + 1

	now := time.Now().UTC()
	if t.CreatedAt.IsZero() {
		t.CreatedAt = now
	}
	if msg.CreatedAt.IsZero() {
		msg.CreatedAt = now
	}
	if ev.At.IsZero() {
		ev.At = now
	}
	msg.TenantID, msg.SessionID, msg.TurnID = t.TenantID, t.SessionID, t.ID
	ev.TenantID, ev.SessionID, ev.TurnID = t.TenantID, t.SessionID, t.ID

	m.turns[key(t.TenantID, t.ID)] = t
	m.messages[sk] = append(m.messages[sk], msg)
	m.events[sk] = append(m.events[sk], ev)
	if s, ok := m.sessions[sk]; ok {
		s.UpdatedAt = now
		m.sessions[sk] = s
	}
	return ev, nil
}

func (m *Memory) AppendSessionEvent(_ context.Context, ev contracts.Event) (contracts.Event, error) {
	m.mu.Lock()
	defer m.mu.Unlock()

	sk := key(ev.TenantID, ev.SessionID)
	if _, ok := m.sessions[sk]; !ok {
		return ev, ErrNotFound
	}
	var maxSeq int64
	for _, e := range m.events[sk] {
		if e.Seq > maxSeq {
			maxSeq = e.Seq
		}
	}
	ev.Seq = maxSeq + 1
	if ev.At.IsZero() {
		ev.At = time.Now().UTC()
	}
	m.events[sk] = append(m.events[sk], ev)
	if s, ok := m.sessions[sk]; ok {
		s.UpdatedAt = ev.At
		m.sessions[sk] = s
	}
	return ev, nil
}

func (m *Memory) ActiveTurn(_ context.Context, tenantID, sessionID string) (contracts.Turn, error) {
	m.mu.RLock()
	defer m.mu.RUnlock()

	var latest *contracts.Turn
	for _, t := range m.turns {
		if t.TenantID != tenantID || t.SessionID != sessionID {
			continue
		}
		if t.Status != contracts.TurnQueued && t.Status != contracts.TurnRunning {
			continue
		}
		if latest == nil || t.CreatedAt.After(latest.CreatedAt) {
			copy := t
			latest = &copy
		}
	}
	if latest == nil {
		return contracts.Turn{}, ErrNotFound
	}
	return *latest, nil
}
