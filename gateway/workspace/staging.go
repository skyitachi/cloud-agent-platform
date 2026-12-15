package workspace

import "sync"

type stagedTurn struct {
	tenantID    string
	workspaceID string
	bytes       int64
	shas        map[string]bool
}

// Staging tracks blobs uploaded during an in-flight turn so the gateway can
// enforce per-turn/per-tenant staging budgets and clean up orphan blobs when
// the turn ends without referencing them.
type Staging struct {
	mu    sync.Mutex
	turns map[string]*stagedTurn
}

func NewStaging() *Staging {
	return &Staging{turns: map[string]*stagedTurn{}}
}

func (s *Staging) usageLocked(tenantID, workspaceID string) (workspaceBytes, tenantBytes int64) {
	for _, t := range s.turns {
		if t.tenantID == tenantID {
			tenantBytes += t.bytes
			if t.workspaceID == workspaceID {
				workspaceBytes += t.bytes
			}
		}
	}
	return
}

// Usage returns bytes staged for the turn, its workspace and its tenant.
func (s *Staging) Usage(turnID, tenantID, workspaceID string) (turnBytes, workspaceBytes, tenantBytes int64) {
	if s == nil {
		return 0, 0, 0
	}
	s.mu.Lock()
	defer s.mu.Unlock()
	if t, ok := s.turns[turnID]; ok {
		turnBytes = t.bytes
	}
	workspaceBytes, tenantBytes = s.usageLocked(tenantID, workspaceID)
	return
}

// Record adds a successfully uploaded blob to the turn's staging set.
func (s *Staging) Record(turnID, tenantID, workspaceID, sha string, n int64) {
	if s == nil || turnID == "" || sha == "" {
		return
	}
	s.mu.Lock()
	defer s.mu.Unlock()
	t, ok := s.turns[turnID]
	if !ok {
		t = &stagedTurn{tenantID: tenantID, workspaceID: workspaceID, shas: map[string]bool{}}
		s.turns[turnID] = t
	}
	if !t.shas[sha] {
		t.shas[sha] = true
		t.bytes += n
	}
}

// Take removes and returns the tenant and staged shas for a finished turn.
func (s *Staging) Take(turnID string) (tenantID string, shas []string) {
	if s == nil || turnID == "" {
		return "", nil
	}
	s.mu.Lock()
	defer s.mu.Unlock()
	t, ok := s.turns[turnID]
	if !ok {
		return "", nil
	}
	delete(s.turns, turnID)
	tenantID = t.tenantID
	for sha := range t.shas {
		shas = append(shas, sha)
	}
	return tenantID, shas
}
