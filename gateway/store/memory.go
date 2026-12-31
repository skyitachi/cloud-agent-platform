package store

import (
	"context"
	"encoding/json"
	"sort"
	"sync"
	"time"

	"gateway/contracts"
)

// Memory is an in-process Store used by tests and local development. It is
// not safe for multi-replica use; Postgres is the production implementation.
type Memory struct {
	mu              sync.RWMutex
	sessions        map[string]contracts.Session
	turns           map[string]contracts.Turn
	messages        map[string][]contracts.Message
	events          map[string][]contracts.Event
	snapshots       map[string][]Snapshot
	versions        map[string]SessionVersion
	leases          map[string]Lease
	workspaces      map[string]contracts.Workspace
	workspaceSnaps  map[string][]contracts.WorkspaceSnapshot
	workspaceLeases map[string]contracts.WorkspaceLease
	agents          map[string]contracts.Agent
	skills          map[string]contracts.Skill
	skillVersions   map[string][]contracts.SkillVersion
	usage           []contracts.UsageRecord
	audit           []contracts.AuditEntry
	actors          map[string]contracts.Actor
	workers         map[string]Worker
	actorSnapshots  map[string]ActorSnapshot
	goldenSnapshots map[string]GoldenSnapshot
	orchestrations  map[string]contracts.ActorOrchestration
	orchTasks       map[string]contracts.OrchestrationTask
	outbox          map[string]contracts.OutboxDelivery
	outboxByKey     map[string]string
	approvals       map[string]contracts.Approval
	approvalsByCall map[string]string
}

func NewMemory() *Memory {
	return &Memory{
		sessions:        map[string]contracts.Session{},
		turns:           map[string]contracts.Turn{},
		messages:        map[string][]contracts.Message{},
		events:          map[string][]contracts.Event{},
		snapshots:       map[string][]Snapshot{},
		versions:        map[string]SessionVersion{},
		leases:          map[string]Lease{},
		workspaces:      map[string]contracts.Workspace{},
		workspaceSnaps:  map[string][]contracts.WorkspaceSnapshot{},
		workspaceLeases: map[string]contracts.WorkspaceLease{},
		agents:          map[string]contracts.Agent{},
		skills:          map[string]contracts.Skill{},
		skillVersions:   map[string][]contracts.SkillVersion{},
		actors:          map[string]contracts.Actor{},
		workers:         map[string]Worker{},
		actorSnapshots:  map[string]ActorSnapshot{},
		goldenSnapshots: map[string]GoldenSnapshot{},
		orchestrations:  map[string]contracts.ActorOrchestration{},
		orchTasks:       map[string]contracts.OrchestrationTask{},
		outbox:          map[string]contracts.OutboxDelivery{},
		outboxByKey:     map[string]string{},
		approvals:       map[string]contracts.Approval{},
		approvalsByCall: map[string]string{},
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
	if s.Kind == "" {
		s.Kind = contracts.SessionKindChat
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
		if s.TenantID == tenantID && (s.Kind == "" || s.Kind == contracts.SessionKindChat) {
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

func (m *Memory) ListMessagesByTurn(_ context.Context, tenantID, sessionID, turnID string) ([]contracts.Message, error) {
	m.mu.RLock()
	defer m.mu.RUnlock()
	var out []contracts.Message
	for _, msg := range m.messages[key(tenantID, sessionID)] {
		if msg.TurnID == turnID {
			out = append(out, msg)
		}
	}
	sort.Slice(out, func(i, j int) bool {
		if !out[i].CreatedAt.Equal(out[j].CreatedAt) {
			return out[i].CreatedAt.Before(out[j].CreatedAt)
		}
		return out[i].ID < out[j].ID
	})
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
	if existing, ok := m.findSnapshot(k, s.ActorID, s.Kind, s.Version); ok {
		if existing.S3URI != s.S3URI {
			return ErrConflict
		}
		return nil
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

func (m *Memory) findSnapshot(k, actorID, kind string, version int64) (Snapshot, bool) {
	for _, s := range m.snapshots[k] {
		if s.Kind != kind || s.Version != version {
			continue
		}
		if actorID != "" {
			if s.ActorID == actorID {
				return s, true
			}
		} else if s.ActorID == "" {
			return s, true
		}
	}
	return Snapshot{}, false
}

func (m *Memory) CommitTurn(_ context.Context, c TurnCommit) error {
	m.mu.Lock()
	defer m.mu.Unlock()

	k := key(c.TenantID, c.SessionID)
	tk := key(c.TenantID, c.TurnID)
	t, ok := m.turns[tk]
	if !ok {
		return ErrNotFound
	}

	var execActor contracts.Actor
	hasExecActor := false
	if c.ExecutionActorID != "" {
		a, ok := m.actors[key(c.TenantID, c.ExecutionActorID)]
		if !ok {
			return ErrNotFound
		}
		execActor = a
		hasExecActor = true
	}

	updateSessionVersions := !hasExecActor || execActor.IsPrimary

	cur, hasVersion := m.versions[k]
	if !hasVersion {
		cur = SessionVersion{SessionID: c.SessionID, TenantID: c.TenantID}
	}

	// Pre-validate all version / fencing / quota preconditions before mutating.
	if hasExecActor {
		if c.CheckpointSnapshot != nil {
			if c.ExpectedCheckpointVersion != execActor.CheckpointVersion {
				return ErrConflict
			}
			cpSnap := *c.CheckpointSnapshot
			if cpSnap.ActorID == "" {
				cpSnap.ActorID = c.ExecutionActorID
			}
			if cpSnap.Version <= 0 {
				cpSnap.Version = execActor.CheckpointVersion + 1
			}
			if cpSnap.Version <= execActor.CheckpointVersion {
				return ErrConflict
			}
			if existing, ok := m.findSnapshot(k, cpSnap.ActorID, cpSnap.Kind, cpSnap.Version); ok && existing.S3URI != cpSnap.S3URI {
				return ErrConflict
			}
		}
		if c.WorkspaceID == "" {
			if updateSessionVersions || c.WorkspaceSnapshot != nil {
				if c.ExpectedWorkspaceVersion != cur.WorkspaceVersion {
					return ErrConflict
				}
			}
		}
	} else {
		if c.WorkspaceID != "" {
			if c.ExpectedCheckpointVersion != cur.CheckpointVersion {
				return ErrConflict
			}
		} else if c.ExpectedWorkspaceVersion != cur.WorkspaceVersion ||
			c.ExpectedCheckpointVersion != cur.CheckpointVersion {
			return ErrConflict
		}
		if c.CheckpointSnapshot != nil {
			cpSnap := *c.CheckpointSnapshot
			if cpSnap.Version <= 0 {
				cpSnap.Version = cur.CheckpointVersion + 1
			}
			if cpSnap.Version <= cur.CheckpointVersion {
				return ErrConflict
			}
			if existing, ok := m.findSnapshot(k, cpSnap.ActorID, cpSnap.Kind, cpSnap.Version); ok && existing.S3URI != cpSnap.S3URI {
				return ErrConflict
			}
		}
	}

	if c.WorkspaceID != "" {
		wk := key(c.TenantID, c.WorkspaceID)
		ws, ok := m.workspaces[wk]
		if !ok || (ws.Status != "active" && ws.Status != "") {
			return ErrNotFound
		}
		if ws.CurrentVersion != c.ExpectedWorkspaceVersion {
			return ErrConflict
		}
		if c.WorkspaceFencingToken != 0 {
			lease, ok := m.workspaceLeases[c.WorkspaceID]
			if !ok || lease.FencingToken != c.WorkspaceFencingToken || !lease.ExpiresAt.After(time.Now()) {
				return ErrConflict
			}
		}
		if ws.QuotaBytes > 0 && c.WorkspaceSizeBytes > ws.QuotaBytes {
			return ErrConflict
		}
	} else if c.WorkspaceSnapshot != nil {
		wsSnap := *c.WorkspaceSnapshot
		if wsSnap.ActorID == "" && c.ExecutionActorID != "" {
			wsSnap.ActorID = c.ExecutionActorID
		}
		if wsSnap.Version <= 0 {
			wsSnap.Version = cur.WorkspaceVersion + 1
		}
		if wsSnap.Version <= cur.WorkspaceVersion {
			return ErrConflict
		}
		if existing, ok := m.findSnapshot(k, wsSnap.ActorID, wsSnap.Kind, wsSnap.Version); ok && existing.S3URI != wsSnap.S3URI {
			return ErrConflict
		}
	}

	// All preconditions verified — apply mutations atomically under lock.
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
		if msg.ExecutionActorID == "" && c.ExecutionActorID != "" {
			msg.ExecutionActorID = c.ExecutionActorID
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

	if c.WorkspaceID != "" {
		wk := key(c.TenantID, c.WorkspaceID)
		ws := m.workspaces[wk]
		snap := contracts.WorkspaceSnapshot{
			ID:           "wss_" + NewID()[:16],
			TenantID:     c.TenantID,
			WorkspaceID:  c.WorkspaceID,
			Version:      ws.CurrentVersion + 1,
			ManifestURI:  c.WorkspaceManifestURI,
			SizeBytes:    c.WorkspaceSizeBytes,
			FileCount:    c.WorkspaceFileCount,
			FencingToken: c.WorkspaceFencingToken,
			TurnID:       c.TurnID,
			CreatedAt:    time.Now().UTC(),
		}
		m.workspaceSnaps[wk] = append(m.workspaceSnaps[wk], snap)
		ws.CurrentVersion = snap.Version
		ws.CurrentSnapshotID = snap.ID
		ws.UsedBytes = snap.SizeBytes
		ws.UpdatedAt = snap.CreatedAt
		m.workspaces[wk] = ws
	} else if c.WorkspaceSnapshot != nil {
		s := *c.WorkspaceSnapshot
		if s.TenantID == "" {
			s.TenantID = c.TenantID
		}
		if s.SessionID == "" {
			s.SessionID = c.SessionID
		}
		if s.ActorID == "" && c.ExecutionActorID != "" {
			s.ActorID = c.ExecutionActorID
		}
		if s.Version <= 0 {
			s.Version = cur.WorkspaceVersion + 1
		}
		if s.ID == "" {
			s.ID = NewID()
		}
		if existing, ok := m.findSnapshot(k, s.ActorID, s.Kind, s.Version); ok {
			s = existing
		} else {
			if s.CreatedAt.IsZero() {
				s.CreatedAt = time.Now().UTC()
			}
			m.snapshots[k] = append(m.snapshots[k], s)
		}
		cur.WorkspaceSnapshotID = s.ID
		cur.WorkspaceVersion = s.Version
	}

	var committedCPID string
	var committedCPVer int64
	if c.CheckpointSnapshot != nil {
		s := *c.CheckpointSnapshot
		if s.TenantID == "" {
			s.TenantID = c.TenantID
		}
		if s.SessionID == "" {
			s.SessionID = c.SessionID
		}
		if s.ActorID == "" && c.ExecutionActorID != "" {
			s.ActorID = c.ExecutionActorID
		}
		baseCPVer := cur.CheckpointVersion
		if hasExecActor {
			baseCPVer = execActor.CheckpointVersion
		}
		if s.Version <= 0 {
			s.Version = baseCPVer + 1
		}
		if s.ID == "" {
			s.ID = NewID()
		}
		if existing, ok := m.findSnapshot(k, s.ActorID, s.Kind, s.Version); ok {
			s = existing
		} else {
			if s.CreatedAt.IsZero() {
				s.CreatedAt = time.Now().UTC()
			}
			m.snapshots[k] = append(m.snapshots[k], s)
		}
		committedCPID = s.ID
		committedCPVer = s.Version
	}

	now := time.Now().UTC()
	if hasExecActor {
		changed := false
		if c.CheckpointSnapshot != nil {
			execActor.CheckpointSnapshotID = committedCPID
			execActor.CheckpointVersion = committedCPVer
			changed = true
		}
		if c.NativeID != "" {
			execActor.NativeID = c.NativeID
			execActor.NativeHarness = c.NativeHarness
			changed = true
		}
		if changed {
			execActor.UpdatedAt = now
			m.actors[key(c.TenantID, c.ExecutionActorID)] = execActor
		}
	}

	if updateSessionVersions {
		if c.CheckpointSnapshot != nil {
			cur.CheckpointSnapshotID = committedCPID
			cur.CheckpointVersion = committedCPVer
		}
		if c.HeadMessageID != "" {
			cur.HeadMessageID = c.HeadMessageID
		} else if len(c.Messages) > 0 {
			cur.HeadMessageID = c.Messages[len(c.Messages)-1].ID
		}
		if c.NativeID != "" {
			cur.NativeID = c.NativeID
			cur.NativeHarness = c.NativeHarness
		}
		cur.UpdatedAt = now
		m.versions[k] = cur
	} else if c.WorkspaceSnapshot != nil {
		cur.UpdatedAt = now
		m.versions[k] = cur
	}

	status := c.Status
	if status == "" {
		status = contracts.TurnDone
	}
	finished := c.FinishedAt
	if finished == nil && status != contracts.TurnWaitingApproval {
		finished = &now
	}
	t.Status = status
	t.FinishedAt = finished
	m.turns[tk] = t

	if c.Usage != nil {
		rec := *c.Usage
		if rec.ID == "" {
			rec.ID = "use_" + NewID()[:16]
		}
		rec.TenantID = c.TenantID
		rec.SessionID = c.SessionID
		rec.TurnID = c.TurnID
		if rec.AgentID == "" {
			rec.AgentID = c.AgentID
		}
		if rec.Model == "" {
			rec.Model = c.Model
		}
		if rec.CreatedAt.IsZero() {
			rec.CreatedAt = now
		}
		m.usage = append(m.usage, rec)
	}
	for _, d := range c.Outbox {
		if d.TenantID == "" {
			d.TenantID = c.TenantID
		}
		if d.SessionID == "" {
			d.SessionID = c.SessionID
		}
		if d.TurnID == "" {
			d.TurnID = c.TurnID
		}
		m.enqueueOutboxLocked(d, now)
	}
	if s, ok := m.sessions[k]; ok {
		s.UpdatedAt = now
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
	if msg.ExecutionActorID == "" && t.ExecutionActorID != "" {
		msg.ExecutionActorID = t.ExecutionActorID
	}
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
		if t.Status != contracts.TurnQueued && t.Status != contracts.TurnRunning && t.Status != contracts.TurnWaitingApproval {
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

func (m *Memory) ActiveTurnForActor(_ context.Context, tenantID, actorID string) (contracts.Turn, error) {
	m.mu.RLock()
	defer m.mu.RUnlock()

	var latest *contracts.Turn
	for _, t := range m.turns {
		if t.TenantID != tenantID {
			continue
		}
		if t.Status != contracts.TurnQueued && t.Status != contracts.TurnRunning && t.Status != contracts.TurnWaitingApproval {
			continue
		}
		matched := t.ExecutionActorID == actorID
		if !matched && t.ExecutionActorID == "" {
			matched = m.primaryActorIDLocked(tenantID, t.SessionID) == actorID
		}
		if !matched {
			continue
		}
		if latest == nil || t.CreatedAt.After(latest.CreatedAt) ||
			(t.CreatedAt.Equal(latest.CreatedAt) && t.ID > latest.ID) {
			cp := t
			latest = &cp
		}
	}
	if latest == nil {
		return contracts.Turn{}, ErrNotFound
	}
	return *latest, nil
}

func (m *Memory) ListActiveTurns(_ context.Context, tenantID, sessionID string) ([]contracts.Turn, error) {
	m.mu.RLock()
	defer m.mu.RUnlock()

	var out []contracts.Turn
	for _, t := range m.turns {
		if t.TenantID != tenantID || t.SessionID != sessionID {
			continue
		}
		if t.Status != contracts.TurnQueued && t.Status != contracts.TurnRunning && t.Status != contracts.TurnWaitingApproval {
			continue
		}
		out = append(out, t)
	}
	sort.Slice(out, func(i, j int) bool {
		if !out[i].CreatedAt.Equal(out[j].CreatedAt) {
			return out[i].CreatedAt.Before(out[j].CreatedAt)
		}
		return out[i].ID < out[j].ID
	})
	return out, nil
}

// ---- Workspace methods ----

func (m *Memory) CreateWorkspace(_ context.Context, w contracts.Workspace) error {
	m.mu.Lock()
	defer m.mu.Unlock()
	now := time.Now().UTC()
	if w.CreatedAt.IsZero() {
		w.CreatedAt = now
	}
	if w.UpdatedAt.IsZero() {
		w.UpdatedAt = w.CreatedAt
	}
	if w.Status == "" {
		w.Status = "active"
	}
	if w.QuotaBytes <= 0 {
		w.QuotaBytes = 2 << 30
	}
	for _, existing := range m.workspaces {
		if existing.TenantID == w.TenantID && existing.Slug == w.Slug && existing.Status != "deleted" {
			return ErrConflict
		}
	}
	k := key(w.TenantID, w.ID)
	if _, ok := m.workspaces[k]; ok {
		return ErrConflict
	}
	m.workspaces[k] = w
	return nil
}

func (m *Memory) GetWorkspace(_ context.Context, tenantID, workspaceID string) (contracts.Workspace, error) {
	m.mu.RLock()
	defer m.mu.RUnlock()
	w, ok := m.workspaces[key(tenantID, workspaceID)]
	if !ok || w.Status == "deleted" {
		return contracts.Workspace{}, ErrNotFound
	}
	return w, nil
}

func (m *Memory) GetWorkspaceBySlug(_ context.Context, tenantID, slug string) (contracts.Workspace, error) {
	m.mu.RLock()
	defer m.mu.RUnlock()
	for _, w := range m.workspaces {
		if w.TenantID == tenantID && w.Slug == slug && w.Status != "deleted" {
			return w, nil
		}
	}
	return contracts.Workspace{}, ErrNotFound
}

func (m *Memory) ListWorkspaces(_ context.Context, tenantID string) ([]contracts.Workspace, error) {
	m.mu.RLock()
	defer m.mu.RUnlock()
	var out []contracts.Workspace
	for _, w := range m.workspaces {
		if w.TenantID == tenantID && w.Status != "deleted" {
			out = append(out, w)
		}
	}
	sort.Slice(out, func(i, j int) bool {
		if out[i].Slug == "default" {
			return true
		}
		if out[j].Slug == "default" {
			return false
		}
		return out[i].UpdatedAt.After(out[j].UpdatedAt)
	})
	return out, nil
}

func (m *Memory) UpdateWorkspaceName(_ context.Context, tenantID, workspaceID, name string) error {
	m.mu.Lock()
	defer m.mu.Unlock()
	k := key(tenantID, workspaceID)
	w, ok := m.workspaces[k]
	if !ok || w.Status == "deleted" {
		return ErrNotFound
	}
	w.Name = name
	w.UpdatedAt = time.Now().UTC()
	m.workspaces[k] = w
	return nil
}

func (m *Memory) DeleteWorkspace(_ context.Context, tenantID, workspaceID string) error {
	m.mu.Lock()
	defer m.mu.Unlock()
	k := key(tenantID, workspaceID)
	w, ok := m.workspaces[k]
	if !ok || w.Status == "deleted" {
		return ErrNotFound
	}
	if lease, ok := m.workspaceLeases[workspaceID]; ok && lease.ExpiresAt.After(time.Now()) {
		return ErrConflict
	}
	w.Status = "deleted"
	w.UpdatedAt = time.Now().UTC()
	m.workspaces[k] = w
	return nil
}

func (m *Memory) EnsureDefaultWorkspace(_ context.Context, tenantID, ownerID string) (contracts.Workspace, error) {
	m.mu.Lock()
	defer m.mu.Unlock()
	for _, w := range m.workspaces {
		if w.TenantID == tenantID && w.Slug == "default" && w.Status != "deleted" {
			return w, nil
		}
	}
	id := "ws_" + NewID()[:16]
	now := time.Now().UTC()
	w := contracts.Workspace{
		ID: id, TenantID: tenantID, OwnerID: ownerID, Name: "默认工作区",
		Slug: "default", Status: "active", QuotaBytes: 2 << 30,
		CreatedAt: now, UpdatedAt: now,
	}
	m.workspaces[key(tenantID, id)] = w
	return w, nil
}

func (m *Memory) SetSessionWorkspace(_ context.Context, tenantID, sessionID, workspaceID string) error {
	m.mu.Lock()
	defer m.mu.Unlock()
	k := key(tenantID, sessionID)
	s, ok := m.sessions[k]
	if !ok {
		return ErrNotFound
	}
	s.WorkspaceID = workspaceID
	s.UpdatedAt = time.Now().UTC()
	m.sessions[k] = s
	return nil
}

func (m *Memory) GetWorkspaceSnapshot(_ context.Context, tenantID, snapshotID string) (contracts.WorkspaceSnapshot, error) {
	m.mu.RLock()
	defer m.mu.RUnlock()
	for _, list := range m.workspaceSnaps {
		for _, s := range list {
			if s.TenantID == tenantID && s.ID == snapshotID {
				return s, nil
			}
		}
	}
	return contracts.WorkspaceSnapshot{}, ErrNotFound
}

func (m *Memory) ListWorkspaceSnapshots(_ context.Context, tenantID, workspaceID string, limit int) ([]contracts.WorkspaceSnapshot, error) {
	m.mu.RLock()
	defer m.mu.RUnlock()
	list := m.workspaceSnaps[key(tenantID, workspaceID)]
	out := make([]contracts.WorkspaceSnapshot, 0, len(list))
	for _, s := range list {
		if s.TenantID == tenantID {
			out = append(out, s)
		}
	}
	sort.Slice(out, func(i, j int) bool { return out[i].Version > out[j].Version })
	if limit > 0 && len(out) > limit {
		out = out[:limit]
	}
	return out, nil
}

func (m *Memory) CommitWorkspaceVersion(_ context.Context, c contracts.WorkspaceVersionCommit) error {
	m.mu.Lock()
	defer m.mu.Unlock()
	k := key(c.TenantID, c.WorkspaceID)
	w, ok := m.workspaces[k]
	if !ok || w.Status == "deleted" {
		return ErrNotFound
	}
	if w.CurrentVersion != c.ExpectedVersion {
		return ErrConflict
	}
	if c.FencingToken != 0 {
		lease, ok := m.workspaceLeases[c.WorkspaceID]
		if !ok || lease.FencingToken != c.FencingToken || !lease.ExpiresAt.After(time.Now()) {
			return ErrConflict
		}
	}
	if w.QuotaBytes > 0 && c.SizeBytes > w.QuotaBytes {
		return ErrConflict
	}
	snap := contracts.WorkspaceSnapshot{
		ID: "wss_" + NewID()[:16], TenantID: c.TenantID, WorkspaceID: c.WorkspaceID,
		Version: w.CurrentVersion + 1, ManifestURI: c.ManifestURI,
		SizeBytes: c.SizeBytes, FileCount: c.FileCount,
		FencingToken: c.FencingToken, CreatedAt: time.Now().UTC(),
	}
	m.workspaceSnaps[k] = append(m.workspaceSnaps[k], snap)
	w.CurrentVersion = snap.Version
	w.CurrentSnapshotID = snap.ID
	w.UsedBytes = snap.SizeBytes
	w.UpdatedAt = snap.CreatedAt
	m.workspaces[k] = w
	return nil
}

func (m *Memory) AcquireWorkspaceLease(_ context.Context, l contracts.WorkspaceLease) (contracts.WorkspaceLease, error) {
	m.mu.Lock()
	defer m.mu.Unlock()
	now := time.Now().UTC()
	if existing, ok := m.workspaceLeases[l.WorkspaceID]; ok && existing.ExpiresAt.After(now) {
		sameTurn := existing.SessionID == l.SessionID && existing.TurnID == l.TurnID
		if !sameTurn {
			return contracts.WorkspaceLease{}, ErrConflict
		}
		l.FencingToken = existing.FencingToken + 1
	} else {
		l.FencingToken = 1
	}
	if l.ExpiresAt.IsZero() {
		l.ExpiresAt = now.Add(time.Minute)
	}
	l.UpdatedAt = now
	m.workspaceLeases[l.WorkspaceID] = l
	return l, nil
}

func (m *Memory) RenewWorkspaceLease(_ context.Context, workspaceID string, fencingToken int64, expiresAt time.Time) error {
	m.mu.Lock()
	defer m.mu.Unlock()
	l, ok := m.workspaceLeases[workspaceID]
	if !ok || l.FencingToken != fencingToken {
		return ErrNotFound
	}
	l.ExpiresAt = expiresAt
	l.UpdatedAt = time.Now().UTC()
	m.workspaceLeases[workspaceID] = l
	return nil
}

func (m *Memory) ReleaseWorkspaceLease(_ context.Context, workspaceID string, fencingToken int64) error {
	m.mu.Lock()
	defer m.mu.Unlock()
	if l, ok := m.workspaceLeases[workspaceID]; ok && (fencingToken == 0 || l.FencingToken == fencingToken) {
		delete(m.workspaceLeases, workspaceID)
	}
	return nil
}

func (m *Memory) GetWorkspaceLease(_ context.Context, workspaceID string) (contracts.WorkspaceLease, error) {
	m.mu.RLock()
	defer m.mu.RUnlock()
	l, ok := m.workspaceLeases[workspaceID]
	if !ok {
		return contracts.WorkspaceLease{}, ErrNotFound
	}
	return l, nil
}

func (m *Memory) RecoverStaleState(_ context.Context) (int, error) {
	m.mu.Lock()
	defer m.mu.Unlock()
	now := time.Now().UTC()
	failed := 0
	for k, t := range m.turns {
		if t.Status != contracts.TurnRunning {
			continue
		}
		activeLease := false
		for _, sess := range m.sessions {
			if sess.TenantID != t.TenantID || sess.ID != t.SessionID {
				continue
			}
			if lease, ok := m.workspaceLeases[sess.WorkspaceID]; ok && lease.ExpiresAt.After(now) {
				activeLease = true
			}
			break
		}
		if !activeLease {
			t.Status = contracts.TurnFailed
			t.FinishedAt = &now
			m.turns[k] = t
			failed++
		}
	}
	for k, l := range m.workspaceLeases {
		if !l.ExpiresAt.After(now) {
			delete(m.workspaceLeases, k)
		}
	}
	for k, l := range m.leases {
		if !l.ExpiresAt.After(now) {
			delete(m.leases, k)
		}
	}
	return failed, nil
}

func (m *Memory) MarkTurnRunning(_ context.Context, tenantID, turnID string) (bool, error) {
	m.mu.Lock()
	defer m.mu.Unlock()
	k := key(tenantID, turnID)
	t, ok := m.turns[k]
	if !ok {
		return false, ErrNotFound
	}
	if t.Status != contracts.TurnQueued {
		return false, nil
	}
	t.Status = contracts.TurnRunning
	m.turns[k] = t
	return true, nil
}

func (m *Memory) ListAllWorkspaces(_ context.Context) ([]contracts.Workspace, error) {
	m.mu.RLock()
	defer m.mu.RUnlock()
	out := make([]contracts.Workspace, 0, len(m.workspaces))
	for _, w := range m.workspaces {
		out = append(out, w)
	}
	sort.Slice(out, func(i, j int) bool { return out[i].CreatedAt.Before(out[j].CreatedAt) })
	return out, nil
}

func (m *Memory) PruneWorkspaceSnapshots(_ context.Context, tenantID, workspaceID string, keep int) ([]contracts.WorkspaceSnapshot, error) {
	m.mu.Lock()
	defer m.mu.Unlock()
	if keep <= 0 {
		keep = 20
	}
	k := key(tenantID, workspaceID)
	list := m.workspaceSnaps[k]
	sort.Slice(list, func(i, j int) bool { return list[i].Version > list[j].Version })
	if len(list) <= keep {
		return nil, nil
	}
	deleted := append([]contracts.WorkspaceSnapshot(nil), list[keep:]...)
	kept := append([]contracts.WorkspaceSnapshot(nil), list[:keep]...)
	sort.Slice(kept, func(i, j int) bool { return kept[i].Version < kept[j].Version })
	m.workspaceSnaps[k] = kept
	return deleted, nil
}

func (m *Memory) GetAgent(_ context.Context, tenantID, agentID string) (contracts.Agent, error) {
	m.mu.RLock()
	defer m.mu.RUnlock()
	a, ok := m.agents[key(tenantID, agentID)]
	if !ok {
		return contracts.Agent{}, ErrNotFound
	}
	return a, nil
}

func (m *Memory) CreateAgent(_ context.Context, a contracts.Agent) error {
	m.mu.Lock()
	defer m.mu.Unlock()
	k := key(a.TenantID, a.ID)
	if _, ok := m.agents[k]; ok {
		return ErrConflict
	}
	now := time.Now().UTC()
	if a.CreatedAt.IsZero() {
		a.CreatedAt = now
	}
	if a.UpdatedAt.IsZero() {
		a.UpdatedAt = a.CreatedAt
	}
	m.agents[k] = a
	return nil
}

func skillKey(tenantID, skillID string) string { return tenantID + "/" + skillID }

func (m *Memory) CreateSkill(_ context.Context, skill contracts.Skill, version contracts.SkillVersion) error {
	m.mu.Lock()
	defer m.mu.Unlock()
	for _, existing := range m.skills {
		if existing.TenantID == skill.TenantID && existing.Name == skill.Name {
			return ErrConflict
		}
	}
	now := time.Now().UTC()
	if skill.CreatedAt.IsZero() {
		skill.CreatedAt = now
	}
	skill.UpdatedAt = now
	if skill.ID == "" {
		skill.ID = "sk_" + NewID()[:16]
	}
	if version.ID == "" {
		version.ID = "skv_" + NewID()[:16]
	}
	version.TenantID = skill.TenantID
	version.SkillID = skill.ID
	version.Version = 1
	if version.CreatedAt.IsZero() {
		version.CreatedAt = now
	}
	if version.Files == nil {
		version.Files = []contracts.SkillFile{}
	}
	skill.CurrentVersion = 1
	m.skills[skillKey(skill.TenantID, skill.ID)] = skill
	m.skillVersions[skillKey(skill.TenantID, skill.ID)] = []contracts.SkillVersion{version}
	return nil
}

func (m *Memory) GetSkill(_ context.Context, tenantID, skillID string) (contracts.Skill, error) {
	m.mu.RLock()
	defer m.mu.RUnlock()
	s, ok := m.skills[skillKey(tenantID, skillID)]
	if !ok {
		return contracts.Skill{}, ErrNotFound
	}
	return s, nil
}

func (m *Memory) ListSkills(_ context.Context, tenantID string) ([]contracts.Skill, error) {
	m.mu.RLock()
	defer m.mu.RUnlock()
	var out []contracts.Skill
	for _, s := range m.skills {
		if s.TenantID == tenantID {
			out = append(out, s)
		}
	}
	sort.Slice(out, func(i, j int) bool { return out[i].Name < out[j].Name })
	return out, nil
}

func (m *Memory) GetSkillVersion(_ context.Context, tenantID, skillID string, version int64) (contracts.SkillVersion, error) {
	m.mu.RLock()
	defer m.mu.RUnlock()
	for _, v := range m.skillVersions[skillKey(tenantID, skillID)] {
		if v.Version == version {
			return v, nil
		}
	}
	return contracts.SkillVersion{}, ErrNotFound
}

func (m *Memory) AddSkillVersion(_ context.Context, tenantID, skillID, description string, version contracts.SkillVersion) (contracts.Skill, error) {
	m.mu.Lock()
	defer m.mu.Unlock()
	k := skillKey(tenantID, skillID)
	skill, ok := m.skills[k]
	if !ok {
		return contracts.Skill{}, ErrNotFound
	}
	now := time.Now().UTC()
	if version.ID == "" {
		version.ID = "skv_" + NewID()[:16]
	}
	version.TenantID = tenantID
	version.SkillID = skillID
	version.Version = skill.CurrentVersion + 1
	if version.CreatedAt.IsZero() {
		version.CreatedAt = now
	}
	if version.Files == nil {
		version.Files = []contracts.SkillFile{}
	}
	m.skillVersions[k] = append(m.skillVersions[k], version)
	skill.CurrentVersion = version.Version
	skill.Description = description
	skill.UpdatedAt = now
	m.skills[k] = skill
	return skill, nil
}

func (m *Memory) DeleteSkill(_ context.Context, tenantID, skillID string) error {
	m.mu.Lock()
	defer m.mu.Unlock()
	k := skillKey(tenantID, skillID)
	if _, ok := m.skills[k]; !ok {
		return ErrNotFound
	}
	delete(m.skills, k)
	delete(m.skillVersions, k)
	return nil
}

func (m *Memory) ForkSession(_ context.Context, in contracts.ForkSessionInput) (contracts.Session, error) {
	m.mu.Lock()
	defer m.mu.Unlock()
	srcKey := key(in.TenantID, in.SourceSessionID)
	src, ok := m.sessions[srcKey]
	if !ok {
		return contracts.Session{}, ErrNotFound
	}
	now := time.Now().UTC()
	dst := contracts.Session{
		ID:          in.NewSessionID,
		TenantID:    in.TenantID,
		AgentID:     src.AgentID,
		OwnerID:     in.OwnerID,
		WorkspaceID: in.WorkspaceID,
		Status:      contracts.SessionCreated,
		Title:       in.NewTitle,
		CreatedAt:   now,
		UpdatedAt:   now,
	}
	dstKey := key(in.TenantID, in.NewSessionID)
	m.sessions[dstKey] = dst

	turnMap := map[string]string{}
	for _, t := range m.turns {
		if t.TenantID != in.TenantID || t.SessionID != in.SourceSessionID {
			continue
		}
		nt := t
		nt.ID = "turn_" + NewID()[:16]
		nt.SessionID = in.NewSessionID
		nt.ClientMsgID = ""
		turnMap[t.ID] = nt.ID
		m.turns[key(in.TenantID, nt.ID)] = nt
	}
	for _, msg := range m.messages[srcKey] {
		nm := msg
		nm.ID = "msg_" + NewID()[:16]
		nm.SessionID = in.NewSessionID
		if mapped, ok := turnMap[msg.TurnID]; ok {
			nm.TurnID = mapped
		} else {
			nm.TurnID = ""
		}
		nm.Parts = append([]contracts.Part(nil), msg.Parts...)
		m.messages[dstKey] = append(m.messages[dstKey], nm)
	}
	for _, ev := range m.events[srcKey] {
		ne := ev
		ne.SessionID = in.NewSessionID
		if mapped, ok := turnMap[ev.TurnID]; ok {
			ne.TurnID = mapped
		} else {
			ne.TurnID = ""
		}
		ne.Data = append([]byte(nil), ev.Data...)
		m.events[dstKey] = append(m.events[dstKey], ne)
	}
	return dst, nil
}

func (m *Memory) ListUsage(_ context.Context, tenantID, sessionID string, limit int) ([]contracts.UsageRecord, error) {
	m.mu.RLock()
	defer m.mu.RUnlock()
	if limit <= 0 {
		limit = 100
	}
	var out []contracts.UsageRecord
	for _, r := range m.usage {
		if r.TenantID != tenantID {
			continue
		}
		if sessionID != "" && r.SessionID != sessionID {
			continue
		}
		out = append(out, r)
	}
	sort.Slice(out, func(i, j int) bool { return out[i].CreatedAt.After(out[j].CreatedAt) })
	if len(out) > limit {
		out = out[:limit]
	}
	return out, nil
}

func (m *Memory) UsageTotals(_ context.Context, tenantID string) (contracts.UsageTotals, error) {
	m.mu.RLock()
	defer m.mu.RUnlock()
	var out contracts.UsageTotals
	for _, r := range m.usage {
		if r.TenantID != tenantID {
			continue
		}
		out.Records++
		out.InputTokens += r.InputTokens
		out.OutputTokens += r.OutputTokens
		out.CacheReadTokens += r.CacheReadTokens
		out.CacheWriteTokens += r.CacheWriteTokens
	}
	return out, nil
}

func (m *Memory) AppendAudit(_ context.Context, e contracts.AuditEntry) error {
	m.mu.Lock()
	defer m.mu.Unlock()
	if e.ID == "" {
		e.ID = "aud_" + NewID()[:16]
	}
	if e.CreatedAt.IsZero() {
		e.CreatedAt = time.Now().UTC()
	}
	m.audit = append(m.audit, e)
	return nil
}

func (m *Memory) ListAudit(_ context.Context, tenantID string, limit int) ([]contracts.AuditEntry, error) {
	m.mu.RLock()
	defer m.mu.RUnlock()
	if limit <= 0 {
		limit = 100
	}
	var out []contracts.AuditEntry
	for _, e := range m.audit {
		if e.TenantID == tenantID {
			out = append(out, e)
		}
	}
	sort.Slice(out, func(i, j int) bool { return out[i].CreatedAt.After(out[j].CreatedAt) })
	if len(out) > limit {
		out = out[:limit]
	}
	return out, nil
}

func (m *Memory) ArchiveSession(_ context.Context, tenantID, sessionID string) error {
	m.mu.Lock()
	defer m.mu.Unlock()
	k := key(tenantID, sessionID)
	s, ok := m.sessions[k]
	if !ok {
		return ErrNotFound
	}
	s.Status = contracts.SessionArchived
	s.UpdatedAt = time.Now().UTC()
	m.sessions[k] = s
	return nil
}

func (m *Memory) DeleteSession(_ context.Context, tenantID, sessionID string) ([]string, error) {
	m.mu.Lock()
	defer m.mu.Unlock()
	k := key(tenantID, sessionID)
	if _, ok := m.sessions[k]; !ok {
		return nil, ErrNotFound
	}
	var uris []string
	for _, s := range m.snapshots[k] {
		if s.TenantID == tenantID && s.S3URI != "" {
			uris = append(uris, s.S3URI)
		}
	}
	if _, ok := m.versions[k]; ok {
		if cp := m.versions[k].CheckpointSnapshotID; cp != "" {
			for _, s := range m.snapshots[k] {
				if s.ID == cp && s.S3URI != "" {
					uris = append(uris, s.S3URI)
				}
			}
		}
	}
	delete(m.sessions, k)
	delete(m.turns, key(tenantID, "")) // no-op guard; real turn keys removed below
	for tk, t := range m.turns {
		if t.TenantID == tenantID && t.SessionID == sessionID {
			delete(m.turns, tk)
		}
	}
	delete(m.messages, k)
	delete(m.events, k)
	delete(m.snapshots, k)
	delete(m.versions, k)
	for id, l := range m.leases {
		if l.TenantID == tenantID && l.SessionID == sessionID {
			delete(m.leases, id)
		}
	}
	for ak, a := range m.actors {
		if a.TenantID == tenantID && a.SessionID == sessionID {
			delete(m.actors, ak)
		}
	}
	return uris, nil
}

func (m *Memory) ListSessionsByWorkspace(_ context.Context, tenantID, workspaceID string) ([]contracts.Session, error) {
	m.mu.RLock()
	defer m.mu.RUnlock()
	var out []contracts.Session
	for _, s := range m.sessions {
		if s.TenantID == tenantID && s.WorkspaceID == workspaceID {
			out = append(out, s)
		}
	}
	sort.Slice(out, func(i, j int) bool { return out[i].CreatedAt.Before(out[j].CreatedAt) })
	return out, nil
}

func (m *Memory) ListDeletedWorkspacesBefore(_ context.Context, before time.Time) ([]contracts.Workspace, error) {
	m.mu.RLock()
	defer m.mu.RUnlock()
	var out []contracts.Workspace
	for _, w := range m.workspaces {
		if w.Status == "deleted" && w.UpdatedAt.Before(before) {
			out = append(out, w)
		}
	}
	sort.Slice(out, func(i, j int) bool { return out[i].UpdatedAt.Before(out[j].UpdatedAt) })
	return out, nil
}

func (m *Memory) PurgeWorkspace(_ context.Context, tenantID, workspaceID string) ([]string, error) {
	m.mu.Lock()
	defer m.mu.Unlock()
	k := key(tenantID, workspaceID)
	if _, ok := m.workspaces[k]; !ok {
		return nil, ErrNotFound
	}
	for _, s := range m.sessions {
		if s.TenantID == tenantID && s.WorkspaceID == workspaceID {
			return nil, ErrConflict
		}
	}
	var uris []string
	for _, snap := range m.workspaceSnaps[k] {
		uris = append(uris, snap.ManifestURI)
	}
	delete(m.workspaces, k)
	delete(m.workspaceSnaps, k)
	delete(m.workspaceLeases, workspaceID)
	return uris, nil
}

func (m *Memory) ValidateWorkspaceWrite(_ context.Context, tenantID, workspaceID string, expectedVersion, fencingToken int64) error {
	m.mu.RLock()
	defer m.mu.RUnlock()
	w, ok := m.workspaces[key(tenantID, workspaceID)]
	if !ok || w.Status == "deleted" {
		return ErrNotFound
	}
	if w.CurrentVersion != expectedVersion {
		return ErrConflict
	}
	if fencingToken != 0 {
		lease, ok := m.workspaceLeases[workspaceID]
		if !ok || lease.FencingToken != fencingToken || !lease.ExpiresAt.After(time.Now()) {
			return ErrConflict
		}
	}
	return nil
}

func (m *Memory) ListQueuedTurns(_ context.Context, limit int) ([]contracts.Turn, error) {
	m.mu.RLock()
	defer m.mu.RUnlock()
	if limit <= 0 {
		limit = 100
	}
	var out []contracts.Turn
	for _, t := range m.turns {
		if t.Status == contracts.TurnQueued {
			out = append(out, t)
		}
	}
	sort.Slice(out, func(i, j int) bool { return out[i].CreatedAt.Before(out[j].CreatedAt) })
	if len(out) > limit {
		out = out[:limit]
	}
	return out, nil
}

func (m *Memory) UsageTotalsSince(_ context.Context, tenantID string, since time.Time) (contracts.UsageTotals, error) {
	m.mu.RLock()
	defer m.mu.RUnlock()
	var out contracts.UsageTotals
	for _, r := range m.usage {
		if r.TenantID != tenantID || r.CreatedAt.Before(since) {
			continue
		}
		out.Records++
		out.InputTokens += r.InputTokens
		out.OutputTokens += r.OutputTokens
		out.CacheReadTokens += r.CacheReadTokens
		out.CacheWriteTokens += r.CacheWriteTokens
	}
	return out, nil
}

func (m *Memory) Ping(_ context.Context) error { return nil }

func (m *Memory) LookupSessionTenant(_ context.Context, sessionID string) (string, error) {
	m.mu.RLock()
	defer m.mu.RUnlock()
	for _, s := range m.sessions {
		if s.ID == sessionID {
			return s.TenantID, nil
		}
	}
	return "", ErrNotFound
}

func (m *Memory) AcquireLeaderLock(_ context.Context, name string) (func(), bool, error) {
	return func() {}, true, nil
}

func cloneActorTime(t *time.Time) *time.Time {
	if t == nil {
		return nil
	}
	v := *t
	return &v
}

func cloneActor(a contracts.Actor) contracts.Actor {
	a.IdleSince = cloneActorTime(a.IdleSince)
	a.SuspendedAt = cloneActorTime(a.SuspendedAt)
	if len(a.Metadata) > 0 {
		a.Metadata = append(json.RawMessage(nil), a.Metadata...)
	}
	return a
}

func (m *Memory) primaryActorIDLocked(tenantID, sessionID string) string {
	if sessionID == "" {
		return ""
	}
	var best *contracts.Actor
	for _, a := range m.actors {
		if a.TenantID != tenantID || a.SessionID != sessionID {
			continue
		}
		if best == nil ||
			(a.IsPrimary && !best.IsPrimary) ||
			(a.IsPrimary == best.IsPrimary && a.CreatedAt.Before(best.CreatedAt)) ||
			(a.IsPrimary == best.IsPrimary && a.CreatedAt.Equal(best.CreatedAt) && a.ID < best.ID) {
			cp := a
			best = &cp
		}
	}
	if best == nil {
		return ""
	}
	return best.ID
}

func (m *Memory) CreateActor(_ context.Context, a contracts.Actor) error {
	m.mu.Lock()
	defer m.mu.Unlock()
	k := key(a.TenantID, a.ID)
	if _, ok := m.actors[k]; ok {
		return ErrConflict
	}
	if a.SessionID != "" && a.IsPrimary {
		for _, existing := range m.actors {
			if existing.TenantID == a.TenantID && existing.SessionID == a.SessionID && existing.IsPrimary {
				return ErrConflict
			}
		}
	}
	now := time.Now().UTC()
	if a.CreatedAt.IsZero() {
		a.CreatedAt = now
	}
	if a.UpdatedAt.IsZero() {
		a.UpdatedAt = a.CreatedAt
	}
	if a.Status == "" {
		a.Status = contracts.ActorSuspended
	}
	if a.Fidelity == "" {
		a.Fidelity = contracts.FidelityRootfs
	}
	if a.RuntimeClass == "" {
		a.RuntimeClass = contracts.RuntimeClassRunc
	}
	if a.Role == "" {
		if a.IsPrimary {
			a.Role = "primary"
		} else {
			a.Role = "worker"
		}
	}
	m.actors[k] = cloneActor(a)
	return nil
}

func (m *Memory) GetActor(_ context.Context, tenantID, actorID string) (contracts.Actor, error) {
	m.mu.RLock()
	defer m.mu.RUnlock()
	a, ok := m.actors[key(tenantID, actorID)]
	if !ok {
		return contracts.Actor{}, ErrNotFound
	}
	return cloneActor(a), nil
}

func (m *Memory) GetActorBySession(_ context.Context, tenantID, sessionID string) (contracts.Actor, error) {
	m.mu.RLock()
	defer m.mu.RUnlock()
	id := m.primaryActorIDLocked(tenantID, sessionID)
	if id == "" {
		return contracts.Actor{}, ErrNotFound
	}
	a, ok := m.actors[key(tenantID, id)]
	if !ok {
		return contracts.Actor{}, ErrNotFound
	}
	return cloneActor(a), nil
}

func (m *Memory) ListActors(_ context.Context, tenantID string, f ActorFilter) ([]contracts.Actor, error) {
	m.mu.RLock()
	defer m.mu.RUnlock()
	limit := f.Limit
	if limit <= 0 {
		limit = 100
	}
	var out []contracts.Actor
	for _, a := range m.actors {
		if a.TenantID != tenantID {
			continue
		}
		if f.StandaloneOnly && a.SessionID != "" {
			continue
		}
		if f.SessionID != "" && a.SessionID != f.SessionID {
			continue
		}
		if f.Status != "" && a.Status != f.Status {
			continue
		}
		if f.Role != "" && a.Role != f.Role {
			continue
		}
		out = append(out, cloneActor(a))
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

func (m *Memory) ListActorsBySession(_ context.Context, tenantID, sessionID string) ([]contracts.Actor, error) {
	m.mu.RLock()
	defer m.mu.RUnlock()
	if sessionID == "" {
		return nil, nil
	}
	var out []contracts.Actor
	for _, a := range m.actors {
		if a.TenantID == tenantID && a.SessionID == sessionID {
			out = append(out, cloneActor(a))
		}
	}
	sort.Slice(out, func(i, j int) bool {
		if out[i].IsPrimary != out[j].IsPrimary {
			return out[i].IsPrimary
		}
		if !out[i].CreatedAt.Equal(out[j].CreatedAt) {
			return out[i].CreatedAt.Before(out[j].CreatedAt)
		}
		return out[i].ID < out[j].ID
	})
	return out, nil
}

func (m *Memory) UpdateActorMetadata(_ context.Context, tenantID, actorID, name, role string, metadata json.RawMessage) error {
	m.mu.Lock()
	defer m.mu.Unlock()
	k := key(tenantID, actorID)
	a, ok := m.actors[k]
	if !ok {
		return ErrNotFound
	}
	if name != "" {
		a.Name = name
	}
	if role != "" {
		a.Role = role
	}
	if len(metadata) > 0 {
		a.Metadata = append(json.RawMessage(nil), metadata...)
	}
	a.UpdatedAt = time.Now().UTC()
	m.actors[k] = a
	return nil
}

func (m *Memory) DeleteActor(_ context.Context, tenantID, actorID string) error {
	m.mu.Lock()
	defer m.mu.Unlock()
	k := key(tenantID, actorID)
	if _, ok := m.actors[k]; !ok {
		return ErrNotFound
	}
	delete(m.actors, k)
	for sk, snap := range m.actorSnapshots {
		if snap.TenantID == tenantID && snap.ActorID == actorID {
			delete(m.actorSnapshots, sk)
		}
	}
	for ak, child := range m.actors {
		if child.TenantID == tenantID && child.ParentActorID == actorID {
			child.ParentActorID = ""
			m.actors[ak] = child
		}
	}
	for wk, w := range m.workers {
		if w.TenantID == tenantID && w.ActorID == actorID {
			w.ActorID = ""
			m.workers[wk] = w
		}
	}
	return nil
}

func (m *Memory) UpdateActorState(_ context.Context, tenantID, actorID string, status contracts.ActorStatus, workerID, workspaceID string, idleSince, suspendedAt *time.Time) error {
	m.mu.Lock()
	defer m.mu.Unlock()
	k := key(tenantID, actorID)
	a, ok := m.actors[k]
	if !ok {
		return ErrNotFound
	}
	a.Status = status
	a.WorkerID = workerID
	if workspaceID != "" {
		a.WorkspaceID = workspaceID
	}
	a.IdleSince = cloneActorTime(idleSince)
	a.SuspendedAt = cloneActorTime(suspendedAt)
	a.UpdatedAt = time.Now().UTC()
	m.actors[k] = a
	return nil
}

func (m *Memory) CASBeginResume(_ context.Context, tenantID, actorID, expectWorkerID string) (bool, error) {
	m.mu.Lock()
	defer m.mu.Unlock()
	k := key(tenantID, actorID)
	a, ok := m.actors[k]
	if !ok {
		return false, ErrNotFound
	}
	if expectWorkerID != "" {
		if a.Status != contracts.ActorRunning || a.WorkerID != expectWorkerID || a.IdleSince == nil {
			return false, nil
		}
	} else if a.Status != contracts.ActorSuspended && a.Status != contracts.ActorFailed {
		return false, nil
	}
	a.Status = contracts.ActorResuming
	a.IdleSince = nil
	a.UpdatedAt = time.Now().UTC()
	m.actors[k] = a
	return true, nil
}

func (m *Memory) CASBeginSuspend(_ context.Context, tenantID, actorID, expectWorkerID string, expectIdleSince *time.Time) (bool, error) {
	m.mu.Lock()
	defer m.mu.Unlock()
	k := key(tenantID, actorID)
	a, ok := m.actors[k]
	if !ok {
		return false, ErrNotFound
	}
	if expectIdleSince != nil {
		if a.Status != contracts.ActorRunning || a.IdleSince == nil || !a.IdleSince.Equal(*expectIdleSince) {
			return false, nil
		}
	} else {
		if a.Status != contracts.ActorRunning && a.Status != contracts.ActorResuming {
			return false, nil
		}
		if expectWorkerID != "" && a.WorkerID != expectWorkerID {
			return false, nil
		}
	}
	a.Status = contracts.ActorSuspending
	a.UpdatedAt = time.Now().UTC()
	m.actors[k] = a
	return true, nil
}

func (m *Memory) MarkActorIdle(_ context.Context, tenantID, actorID, workerID, workspaceID string, idleSince time.Time) error {
	m.mu.Lock()
	defer m.mu.Unlock()
	k := key(tenantID, actorID)
	a, ok := m.actors[k]
	if !ok {
		return ErrNotFound
	}
	a.Status = contracts.ActorRunning
	a.WorkerID = workerID
	if workspaceID != "" {
		a.WorkspaceID = workspaceID
	}
	v := idleSince
	a.IdleSince = &v
	a.SuspendedAt = nil
	a.UpdatedAt = time.Now().UTC()
	m.actors[k] = a
	return nil
}

func (m *Memory) MarkActorSuspended(_ context.Context, tenantID, actorID string) error {
	m.mu.Lock()
	defer m.mu.Unlock()
	k := key(tenantID, actorID)
	a, ok := m.actors[k]
	if !ok {
		return ErrNotFound
	}
	now := time.Now().UTC()
	a.Status = contracts.ActorSuspended
	a.WorkerID = ""
	a.IdleSince = nil
	a.SuspendedAt = &now
	a.UpdatedAt = now
	m.actors[k] = a
	return nil
}

func (m *Memory) MarkActorFailed(_ context.Context, tenantID, actorID string) error {
	m.mu.Lock()
	defer m.mu.Unlock()
	k := key(tenantID, actorID)
	a, ok := m.actors[k]
	if !ok {
		return ErrNotFound
	}
	a.Status = contracts.ActorFailed
	a.WorkerID = ""
	a.IdleSince = nil
	a.UpdatedAt = time.Now().UTC()
	m.actors[k] = a
	return nil
}

func (m *Memory) ListIdleActors(_ context.Context, before time.Time) ([]contracts.Actor, error) {
	m.mu.RLock()
	defer m.mu.RUnlock()
	var out []contracts.Actor
	for _, a := range m.actors {
		if a.Status == contracts.ActorRunning && a.IdleSince != nil && !a.IdleSince.After(before) {
			out = append(out, a)
		}
	}
	sort.Slice(out, func(i, j int) bool { return out[i].IdleSince.Before(*out[j].IdleSince) })
	return out, nil
}

func (m *Memory) ListStaleActors(_ context.Context, before time.Time) ([]contracts.Actor, error) {
	m.mu.RLock()
	defer m.mu.RUnlock()
	var out []contracts.Actor
	for _, a := range m.actors {
		if (a.Status == contracts.ActorResuming || a.Status == contracts.ActorSuspending) && a.UpdatedAt.Before(before) {
			out = append(out, a)
		}
	}
	sort.Slice(out, func(i, j int) bool { return out[i].UpdatedAt.Before(out[j].UpdatedAt) })
	return out, nil
}

func (m *Memory) ListStaleActorsByStatus(_ context.Context, status contracts.ActorStatus, before time.Time) ([]contracts.Actor, error) {
	m.mu.RLock()
	defer m.mu.RUnlock()
	var out []contracts.Actor
	for _, a := range m.actors {
		if a.Status == status && a.UpdatedAt.Before(before) {
			out = append(out, a)
		}
	}
	sort.Slice(out, func(i, j int) bool { return out[i].UpdatedAt.Before(out[j].UpdatedAt) })
	if len(out) > 100 {
		out = out[:100]
	}
	return out, nil
}

func (m *Memory) BackfillLegacyActorRuntimeClass(_ context.Context, runtimeClass string) (int64, error) {
	if runtimeClass == "" {
		return 0, nil
	}
	m.mu.Lock()
	defer m.mu.Unlock()
	var n int64
	for k, a := range m.actors {
		if a.RuntimeClass == contracts.RuntimeClassRunc {
			a.RuntimeClass = runtimeClass
			a.UpdatedAt = time.Now().UTC()
			m.actors[k] = a
			n++
		}
	}
	return n, nil
}

func (m *Memory) UpdateActorRuntime(_ context.Context, tenantID, actorID, runtimeClass, fidelity string, cfg contracts.SandboxConfig, invalidateSnapshot bool) error {
	m.mu.Lock()
	defer m.mu.Unlock()
	k := key(tenantID, actorID)
	a, ok := m.actors[k]
	if !ok {
		return ErrNotFound
	}
	a.RuntimeClass = runtimeClass
	a.Fidelity = fidelity
	a.RuntimeConfig = cfg
	if invalidateSnapshot {
		if old := a.LastSnapshotID; old != "" {
			sk := key(tenantID, old)
			if snap, ok := m.actorSnapshots[sk]; ok && (snap.Status == SnapshotStatusReady || snap.Status == SnapshotStatusCreating) {
				snap.Status = SnapshotStatusInvalidated
				snap.UpdatedAt = time.Now().UTC()
				m.actorSnapshots[sk] = snap
			}
		}
		a.LastSnapshotID = ""
		a.LastSnapshotFidelity = ""
		a.LastWorkspaceVersion = 0
	}
	a.UpdatedAt = time.Now().UTC()
	m.actors[k] = a
	return nil
}

func (m *Memory) ListCreatingActorSnapshots(_ context.Context, before time.Time) ([]ActorSnapshot, error) {
	m.mu.RLock()
	defer m.mu.RUnlock()
	var out []ActorSnapshot
	for _, s := range m.actorSnapshots {
		if s.Status == SnapshotStatusCreating && s.UpdatedAt.Before(before) {
			out = append(out, s)
		}
	}
	sort.Slice(out, func(i, j int) bool {
		if !out[i].CreatedAt.Equal(out[j].CreatedAt) {
			return out[i].CreatedAt.Before(out[j].CreatedAt)
		}
		return out[i].ID < out[j].ID
	})
	return out, nil
}

func (m *Memory) ListAllActorSnapshots(_ context.Context) ([]ActorSnapshot, error) {
	m.mu.RLock()
	defer m.mu.RUnlock()
	out := make([]ActorSnapshot, 0, len(m.actorSnapshots))
	for _, s := range m.actorSnapshots {
		out = append(out, s)
	}
	sort.Slice(out, func(i, j int) bool {
		if !out[i].CreatedAt.Equal(out[j].CreatedAt) {
			return out[i].CreatedAt.Before(out[j].CreatedAt)
		}
		return out[i].ID < out[j].ID
	})
	return out, nil
}

func (m *Memory) MarkActorSuspendedWithSnapshot(_ context.Context, tenantID, actorID, snapshotID, fidelity string, wsVersion int64) error {
	m.mu.Lock()
	defer m.mu.Unlock()
	k := key(tenantID, actorID)
	a, ok := m.actors[k]
	if !ok {
		return ErrNotFound
	}
	now := time.Now().UTC()
	a.Status = contracts.ActorSuspended
	a.WorkerID = ""
	a.IdleSince = nil
	a.SuspendedAt = &now
	a.LastSnapshotID = snapshotID
	a.LastSnapshotFidelity = fidelity
	a.LastWorkspaceVersion = wsVersion
	a.UpdatedAt = now
	m.actors[k] = a
	return nil
}

func (m *Memory) CreateWorker(_ context.Context, w Worker) error {
	m.mu.Lock()
	defer m.mu.Unlock()
	if w.ID == "" {
		w.ID = NewID()
	}
	k := key(w.TenantID, w.ID)
	if _, ok := m.workers[k]; ok {
		return ErrConflict
	}
	if w.Status == "" {
		w.Status = WorkerStatusActive
	}
	if w.RuntimeClass == "" {
		w.RuntimeClass = contracts.RuntimeClassRunc
	}
	if w.RuntimeMode == "" {
		w.RuntimeMode = RuntimeModeNative
	}
	if w.Status == WorkerStatusActive && w.ActorID != "" {
		for _, existing := range m.workers {
			if existing.TenantID == w.TenantID && existing.ActorID == w.ActorID && existing.Status == WorkerStatusActive {
				return ErrConflict
			}
		}
	}
	now := time.Now().UTC()
	if w.CreatedAt.IsZero() {
		w.CreatedAt = now
	}
	if w.UpdatedAt.IsZero() {
		w.UpdatedAt = w.CreatedAt
	}
	w.AssignedAt = cloneActorTime(w.AssignedAt)
	w.ClaimExpiresAt = cloneActorTime(w.ClaimExpiresAt)
	w.ExpiresAt = cloneActorTime(w.ExpiresAt)
	w.ReleasedAt = cloneActorTime(w.ReleasedAt)
	m.workers[k] = w
	return nil
}

func (m *Memory) GetWorker(_ context.Context, tenantID, workerID string) (Worker, error) {
	m.mu.RLock()
	defer m.mu.RUnlock()
	w, ok := m.workers[key(tenantID, workerID)]
	if !ok {
		return Worker{}, ErrNotFound
	}
	return w, nil
}

func (m *Memory) GetActiveWorkerForActor(_ context.Context, tenantID, actorID string) (Worker, error) {
	m.mu.RLock()
	defer m.mu.RUnlock()
	for _, w := range m.workers {
		if w.TenantID == tenantID && w.ActorID == actorID && w.Status == WorkerStatusActive {
			return w, nil
		}
	}
	return Worker{}, ErrNotFound
}

func (m *Memory) UpdateWorker(_ context.Context, tenantID, workerID, sandboxName, podName, podFQDN string, claimExpiresAt, assignedAt *time.Time) error {
	m.mu.Lock()
	defer m.mu.Unlock()
	k := key(tenantID, workerID)
	w, ok := m.workers[k]
	if !ok {
		return ErrNotFound
	}
	if sandboxName != "" {
		w.SandboxName = sandboxName
	}
	if podName != "" {
		w.PodName = podName
	}
	if podFQDN != "" {
		w.PodFQDN = podFQDN
	}
	if claimExpiresAt != nil {
		w.ClaimExpiresAt = cloneActorTime(claimExpiresAt)
	}
	if assignedAt != nil {
		w.AssignedAt = cloneActorTime(assignedAt)
	}
	w.UpdatedAt = time.Now().UTC()
	m.workers[k] = w
	return nil
}

func (m *Memory) UpdateWorkerLease(_ context.Context, tenantID, workerID string, expiresAt time.Time, fencingToken int64) error {
	m.mu.Lock()
	defer m.mu.Unlock()
	k := key(tenantID, workerID)
	w, ok := m.workers[k]
	if !ok {
		return ErrNotFound
	}
	exp := expiresAt
	w.ExpiresAt = &exp
	if fencingToken > w.FencingToken {
		w.FencingToken = fencingToken
	}
	w.UpdatedAt = time.Now().UTC()
	m.workers[k] = w
	return nil
}

func (m *Memory) UpdateWorkerHydratedWorkspace(_ context.Context, tenantID, workerID string, wsVersion int64) error {
	m.mu.Lock()
	defer m.mu.Unlock()
	k := key(tenantID, workerID)
	w, ok := m.workers[k]
	if !ok {
		return ErrNotFound
	}
	w.HydratedWorkspaceVersion = wsVersion
	w.UpdatedAt = time.Now().UTC()
	m.workers[k] = w
	return nil
}

func (m *Memory) ReleaseWorker(_ context.Context, tenantID, workerID string) error {
	m.mu.Lock()
	defer m.mu.Unlock()
	k := key(tenantID, workerID)
	w, ok := m.workers[k]
	if !ok {
		return ErrNotFound
	}
	now := time.Now().UTC()
	w.Status = WorkerStatusReleased
	w.ReleasedAt = &now
	w.UpdatedAt = now
	m.workers[k] = w
	return nil
}

func (m *Memory) ListExpiredWorkers(_ context.Context, now time.Time) ([]Worker, error) {
	m.mu.RLock()
	defer m.mu.RUnlock()
	var out []Worker
	for _, w := range m.workers {
		if w.Status == WorkerStatusActive && w.ExpiresAt != nil && w.ExpiresAt.Before(now) {
			out = append(out, w)
		}
	}
	sort.Slice(out, func(i, j int) bool { return out[i].ExpiresAt.Before(*out[j].ExpiresAt) })
	return out, nil
}

func (m *Memory) CreateActorSnapshot(_ context.Context, s ActorSnapshot) error {
	m.mu.Lock()
	defer m.mu.Unlock()
	if s.ID == "" {
		s.ID = NewID()
	}
	k := key(s.TenantID, s.ID)
	if _, ok := m.actorSnapshots[k]; ok {
		return ErrConflict
	}
	now := time.Now().UTC()
	if s.CreatedAt.IsZero() {
		s.CreatedAt = now
	}
	if s.UpdatedAt.IsZero() {
		s.UpdatedAt = s.CreatedAt
	}
	if s.Status == "" {
		s.Status = SnapshotStatusCreating
	}
	if s.Arch == "" {
		s.Arch = "amd64"
	}
	m.actorSnapshots[k] = s
	return nil
}

func (m *Memory) GetActorSnapshot(_ context.Context, tenantID, snapshotID string) (ActorSnapshot, error) {
	m.mu.RLock()
	defer m.mu.RUnlock()
	s, ok := m.actorSnapshots[key(tenantID, snapshotID)]
	if !ok {
		return ActorSnapshot{}, ErrNotFound
	}
	return s, nil
}

func (m *Memory) UpdateActorSnapshotStatus(_ context.Context, tenantID, snapshotID, status, manifestURI string, sizeBytes int64) error {
	m.mu.Lock()
	defer m.mu.Unlock()
	k := key(tenantID, snapshotID)
	s, ok := m.actorSnapshots[k]
	if !ok {
		return ErrNotFound
	}
	if status != "" {
		s.Status = status
	}
	if manifestURI != "" {
		s.ManifestURI = manifestURI
	}
	if sizeBytes > 0 {
		s.SizeBytes = sizeBytes
	}
	s.UpdatedAt = time.Now().UTC()
	m.actorSnapshots[k] = s
	return nil
}

func (m *Memory) ListActorSnapshots(_ context.Context, tenantID, actorID string, limit int) ([]ActorSnapshot, error) {
	m.mu.RLock()
	defer m.mu.RUnlock()
	if limit <= 0 {
		limit = 50
	}
	var out []ActorSnapshot
	for _, s := range m.actorSnapshots {
		if s.TenantID == tenantID && s.ActorID == actorID {
			out = append(out, s)
		}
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

func (m *Memory) ListPrunableActorSnapshots(_ context.Context, keepPerActor int, staleBefore time.Time) ([]ActorSnapshot, error) {
	m.mu.RLock()
	defer m.mu.RUnlock()
	all := make([]ActorSnapshot, 0, len(m.actorSnapshots))
	for _, s := range m.actorSnapshots {
		all = append(all, s)
	}
	protected := map[string]bool{}
	for _, a := range m.actors {
		if a.LastSnapshotID != "" {
			protected[a.LastSnapshotID] = true
		}
	}
	return prunableActorSnapshots(all, protected, keepPerActor, staleBefore), nil
}

func (m *Memory) CreateGoldenSnapshot(_ context.Context, g GoldenSnapshot) error {
	m.mu.Lock()
	defer m.mu.Unlock()
	if g.ID == "" {
		g.ID = NewID()
	}
	k := key(g.TenantID, g.ID)
	if _, ok := m.goldenSnapshots[k]; ok {
		return ErrConflict
	}
	now := time.Now().UTC()
	if g.CreatedAt.IsZero() {
		g.CreatedAt = now
	}
	if g.UpdatedAt.IsZero() {
		g.UpdatedAt = g.CreatedAt
	}
	if g.Status == "" {
		g.Status = SnapshotStatusCreating
	}
	if g.Arch == "" {
		g.Arch = "amd64"
	}
	m.goldenSnapshots[k] = g
	return nil
}

func (m *Memory) GetGoldenSnapshot(_ context.Context, tenantID, goldenID string) (GoldenSnapshot, error) {
	m.mu.RLock()
	defer m.mu.RUnlock()
	g, ok := m.goldenSnapshots[key(tenantID, goldenID)]
	if !ok {
		return GoldenSnapshot{}, ErrNotFound
	}
	return g, nil
}

func (m *Memory) UpdateGoldenSnapshotStatus(_ context.Context, tenantID, goldenID, status, manifestURI string, sizeBytes int64) error {
	m.mu.Lock()
	defer m.mu.Unlock()
	k := key(tenantID, goldenID)
	g, ok := m.goldenSnapshots[k]
	if !ok {
		return ErrNotFound
	}
	if status != "" {
		g.Status = status
	}
	if manifestURI != "" {
		g.ManifestURI = manifestURI
	}
	if sizeBytes > 0 {
		g.SizeBytes = sizeBytes
	}
	g.UpdatedAt = time.Now().UTC()
	m.goldenSnapshots[k] = g
	return nil
}

func (m *Memory) SetAgentGoldenSnapshot(_ context.Context, tenantID, agentID, goldenID string) error {
	m.mu.Lock()
	defer m.mu.Unlock()
	k := key(tenantID, agentID)
	a, ok := m.agents[k]
	if !ok {
		return ErrNotFound
	}
	a.GoldenSnapshotID = goldenID
	a.UpdatedAt = time.Now().UTC()
	m.agents[k] = a
	return nil
}

func cloneOrchestration(o contracts.ActorOrchestration) contracts.ActorOrchestration {
	o.FinishedAt = cloneActorTime(o.FinishedAt)
	if len(o.Metadata) > 0 {
		o.Metadata = append(json.RawMessage(nil), o.Metadata...)
	}
	if len(o.Tasks) > 0 {
		tasks := make([]contracts.OrchestrationTask, len(o.Tasks))
		for i, t := range o.Tasks {
			t.FinishedAt = cloneActorTime(t.FinishedAt)
			tasks[i] = t
		}
		o.Tasks = tasks
	}
	return o
}

func (m *Memory) orchestrationTasksLocked(tenantID, orchID string) []contracts.OrchestrationTask {
	var tasks []contracts.OrchestrationTask
	for _, t := range m.orchTasks {
		if t.TenantID == tenantID && t.OrchestrationID == orchID {
			t.FinishedAt = cloneActorTime(t.FinishedAt)
			tasks = append(tasks, t)
		}
	}
	sort.Slice(tasks, func(i, j int) bool {
		if !tasks[i].CreatedAt.Equal(tasks[j].CreatedAt) {
			return tasks[i].CreatedAt.Before(tasks[j].CreatedAt)
		}
		return tasks[i].ID < tasks[j].ID
	})
	return tasks
}

func (m *Memory) CreateOrchestration(_ context.Context, o contracts.ActorOrchestration, tasks []contracts.OrchestrationTask) error {
	m.mu.Lock()
	defer m.mu.Unlock()
	now := time.Now().UTC()
	if o.ID == "" {
		o.ID = "orch_" + NewID()[:16]
	}
	okKey := key(o.TenantID, o.ID)
	if _, exists := m.orchestrations[okKey]; exists {
		return ErrConflict
	}
	prepared := make([]contracts.OrchestrationTask, len(tasks))
	seenTask := map[string]bool{}
	for i, t := range tasks {
		if t.ID == "" {
			t.ID = "otask_" + NewID()[:16]
		}
		if t.TenantID == "" {
			t.TenantID = o.TenantID
		}
		t.OrchestrationID = o.ID
		if t.Status == "" {
			t.Status = contracts.TurnQueued
		}
		if t.CreatedAt.IsZero() {
			t.CreatedAt = now
		}
		if t.UpdatedAt.IsZero() {
			t.UpdatedAt = t.CreatedAt
		}
		t.FinishedAt = cloneActorTime(t.FinishedAt)
		tk := key(t.TenantID, t.ID)
		if _, exists := m.orchTasks[tk]; exists || seenTask[tk] {
			return ErrConflict
		}
		seenTask[tk] = true
		prepared[i] = t
	}
	if o.Status == "" {
		o.Status = contracts.OrchestrationRunning
	}
	if o.CreatedAt.IsZero() {
		o.CreatedAt = now
	}
	if o.UpdatedAt.IsZero() {
		o.UpdatedAt = o.CreatedAt
	}
	o.Tasks = nil
	m.orchestrations[okKey] = cloneOrchestration(o)
	for _, t := range prepared {
		m.orchTasks[key(t.TenantID, t.ID)] = t
	}
	return nil
}

func (m *Memory) GetOrchestration(_ context.Context, tenantID, orchID string) (contracts.ActorOrchestration, error) {
	m.mu.RLock()
	defer m.mu.RUnlock()
	o, ok := m.orchestrations[key(tenantID, orchID)]
	if !ok {
		return contracts.ActorOrchestration{}, ErrNotFound
	}
	o = cloneOrchestration(o)
	o.Tasks = m.orchestrationTasksLocked(tenantID, orchID)
	return o, nil
}

func (m *Memory) ListOrchestrations(_ context.Context, tenantID, sessionID string, limit int) ([]contracts.ActorOrchestration, error) {
	m.mu.RLock()
	defer m.mu.RUnlock()
	if limit <= 0 {
		limit = 100
	}
	var out []contracts.ActorOrchestration
	for _, o := range m.orchestrations {
		if o.TenantID != tenantID {
			continue
		}
		if sessionID != "" && o.SessionID != sessionID {
			continue
		}
		cp := cloneOrchestration(o)
		cp.Tasks = m.orchestrationTasksLocked(tenantID, o.ID)
		out = append(out, cp)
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

func (m *Memory) UpdateOrchestrationStatus(_ context.Context, tenantID, orchID string, status contracts.OrchestrationStatus, finishedAt *time.Time) error {
	m.mu.Lock()
	defer m.mu.Unlock()
	k := key(tenantID, orchID)
	o, ok := m.orchestrations[k]
	if !ok {
		return ErrNotFound
	}
	o.Status = status
	o.FinishedAt = cloneActorTime(finishedAt)
	o.UpdatedAt = time.Now().UTC()
	m.orchestrations[k] = o
	return nil
}

func (m *Memory) UpdateOrchestrationTask(_ context.Context, tenantID, taskID string, status contracts.TurnStatus, output, errMsg string, finishedAt *time.Time) error {
	m.mu.Lock()
	defer m.mu.Unlock()
	k := key(tenantID, taskID)
	t, ok := m.orchTasks[k]
	if !ok {
		return ErrNotFound
	}
	t.Status = status
	t.Output = output
	t.Error = errMsg
	t.FinishedAt = cloneActorTime(finishedAt)
	t.UpdatedAt = time.Now().UTC()
	m.orchTasks[k] = t
	return nil
}
