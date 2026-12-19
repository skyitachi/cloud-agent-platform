// Package api implements the P0 Session/Turn control-plane HTTP API.
package api

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"net/http"
	"strconv"
	"strings"
	"time"

	"gateway/auth"
	"gateway/broker"
	"gateway/contracts"
	"gateway/directory"
	"gateway/runtime"
	"gateway/snapshot"
	"gateway/store"
	wsstore "gateway/workspace"
)

// Dispatcher runs a queued turn in a Sandbox. Implementations must return
// immediately and do the work asynchronously.
type Dispatcher interface {
	Dispatch(tenantID, sessionID, turnID string)
}

// API wires the session store and real-time broker into HTTP handlers.
type API struct {
	Store      store.Store
	Broker     broker.Broker
	Directory  directory.Store
	Workspaces wsstore.Store
	Snapshots  snapshot.Store
	Dispatcher Dispatcher
	Now        func() time.Time

	Pools               *runtime.PoolRegistry
	DefaultRuntimeClass string
	DefaultFidelity     string
	AllowRunc           bool
	Harness             string
}

func New(s store.Store, b broker.Broker) *API {
	return &API{Store: s, Broker: b, Now: func() time.Time { return time.Now().UTC() }}
}

func (a *API) now() time.Time {
	if a.Now == nil {
		return time.Now().UTC()
	}
	return a.Now()
}

// Handler returns the routed API. Callers must wrap it with auth.Middleware.
func (a *API) Handler() http.Handler {
	mux := http.NewServeMux()
	mux.HandleFunc("GET /v1/me", a.me)
	mux.HandleFunc("GET /v1/tenants", a.listTenants)
	mux.HandleFunc("GET /v1/tenants/{id}/members", a.listMembers)
	mux.HandleFunc("POST /v1/tenants/{id}/members", a.addMember)
	mux.HandleFunc("PATCH /v1/tenants/{id}/members/{userId}", a.updateMember)
	mux.HandleFunc("DELETE /v1/tenants/{id}/members/{userId}", a.removeMember)
	mux.HandleFunc("GET /v1/agents", a.listAgents)
	mux.HandleFunc("POST /v1/agents", a.createAgent)
	mux.HandleFunc("PATCH /v1/agents/{id}", a.updateAgent)
	mux.HandleFunc("DELETE /v1/agents/{id}", a.deleteAgent)
	mux.HandleFunc("GET /v1/skills", a.listSkills)
	mux.HandleFunc("POST /v1/skills", a.createSkill)
	mux.HandleFunc("GET /v1/skills/{id}", a.getSkill)
	mux.HandleFunc("PUT /v1/skills/{id}", a.updateSkill)
	mux.HandleFunc("DELETE /v1/skills/{id}", a.deleteSkill)
	mux.HandleFunc("GET /v1/me/keys", a.listMyKeys)
	mux.HandleFunc("POST /v1/me/keys", a.createMyKey)
	mux.HandleFunc("DELETE /v1/me/keys/{id}", a.revokeMyKey)
	mux.HandleFunc("GET /v1/usage", a.usage)
	mux.HandleFunc("GET /v1/audit", a.listAudit)
	mux.HandleFunc("POST /v1/tenants/{id}/members/{userId}/keys", a.createMemberKey)
	mux.HandleFunc("POST /v1/identity/feishu/code", a.createFeishuCode)
	mux.HandleFunc("GET /v1/workspaces", a.listWorkspaces)
	mux.HandleFunc("POST /v1/workspaces", a.createWorkspace)
	mux.HandleFunc("GET /v1/workspaces/{id}", a.getWorkspace)
	mux.HandleFunc("PATCH /v1/workspaces/{id}", a.updateWorkspace)
	mux.HandleFunc("DELETE /v1/workspaces/{id}", a.deleteWorkspace)
	mux.HandleFunc("POST /v1/workspaces/{id}/purge", a.purgeWorkspace)
	mux.HandleFunc("GET /v1/workspaces/{id}/files", a.listWorkspaceFiles)
	mux.HandleFunc("POST /v1/workspaces/{id}/files/{path...}", a.uploadWorkspaceFile)
	mux.HandleFunc("GET /v1/workspaces/{id}/files/{path...}", a.downloadWorkspaceFile)
	mux.HandleFunc("POST /v1/workspaces/{id}/fork", a.forkWorkspace)
	mux.HandleFunc("GET /v1/workspaces/{id}/archive", a.archiveWorkspace)
	mux.HandleFunc("POST /v1/workspaces/{id}/feishu/code", a.createWorkspaceFeishuCode)
	mux.HandleFunc("GET /v1/sessions", a.listSessions)
	mux.HandleFunc("POST /v1/sessions", a.createSession)
	mux.HandleFunc("GET /v1/sessions/{id}", a.getSession)
	mux.HandleFunc("PATCH /v1/sessions/{id}/actor", a.updateSessionActor)
	mux.HandleFunc("POST /v1/sessions/{id}/turns", a.submitTurn)
	mux.HandleFunc("GET /v1/sessions/{id}/events", a.events)
	mux.HandleFunc("POST /v1/sessions/{id}/interrupt", a.interrupt)
	mux.HandleFunc("POST /v1/sessions/{id}/fork", a.forkSession)
	mux.HandleFunc("POST /v1/sessions/{id}/archive", a.archiveSession)
	mux.HandleFunc("DELETE /v1/sessions/{id}", a.deleteSession)
	mux.HandleFunc("GET /v1/sessions/{id}/members", a.listSessionMembers)
	mux.HandleFunc("POST /v1/sessions/{id}/members", a.addSessionMember)
	mux.HandleFunc("DELETE /v1/sessions/{id}/members/{userId}", a.removeSessionMember)
	return mux
}

func (a *API) createSession(w http.ResponseWriter, r *http.Request) {
	p, ok := auth.PrincipalFrom(r.Context())
	if !ok {
		writeErr(w, http.StatusUnauthorized, "unauthorized")
		return
	}

	if !canWrite(p.Role) {
		writeErr(w, http.StatusForbidden, "read-only role")
		return
	}

	var req contracts.CreateSessionRequest
	if err := decodeJSON(w, r, &req); err != nil {
		writeErr(w, http.StatusBadRequest, "invalid JSON body")
		return
	}
	if strings.TrimSpace(req.AgentID) == "" {
		writeErr(w, http.StatusBadRequest, "agent_id is required")
		return
	}
	agent, err := a.sessionAgent(r.Context(), p.TenantID, req.AgentID)
	if errors.Is(err, store.ErrNotFound) {
		writeErr(w, http.StatusNotFound, "agent not found")
		return
	}
	if err != nil {
		writeErr(w, http.StatusInternalServerError, "get agent: "+err.Error())
		return
	}
	harness := strings.TrimSpace(agent.HarnessType)
	if harness == "" {
		harness = a.defaultHarness()
	}
	reg := a.poolRegistry()
	resolvedRC, resolvedFidelity, err := resolveSessionRuntime(reg, harness,
		agent.RuntimeClass, agent.DefaultFidelity, req.RuntimeClass, req.Fidelity, agent.SandboxConfig)
	if err != nil {
		writeErr(w, http.StatusBadRequest, err.Error())
		return
	}

	workspaceID := strings.TrimSpace(req.WorkspaceID)
	if workspaceID == "" {
		ws, err := a.Store.EnsureDefaultWorkspace(r.Context(), p.TenantID, p.UserID)
		if err != nil {
			writeErr(w, http.StatusInternalServerError, "default workspace: "+err.Error())
			return
		}
		workspaceID = ws.ID
	} else {
		ws, err := a.Store.GetWorkspace(r.Context(), p.TenantID, workspaceID)
		if errors.Is(err, store.ErrNotFound) {
			writeErr(w, http.StatusNotFound, "workspace not found")
			return
		}
		if err != nil {
			writeErr(w, http.StatusInternalServerError, "get workspace: "+err.Error())
			return
		}
		if ws.Status == "deleted" {
			writeErr(w, http.StatusNotFound, "workspace not found")
			return
		}
	}

	now := a.now()
	s := contracts.Session{
		ID:          "sess_" + store.NewID()[:16],
		TenantID:    p.TenantID,
		AgentID:     req.AgentID,
		OwnerID:     p.UserID,
		WorkspaceID: workspaceID,
		Status:      contracts.SessionCreated,
		Title:       req.Title,
		CreatedAt:   now,
		UpdatedAt:   now,
	}
	if err := a.Store.CreateSession(r.Context(), s); err != nil {
		writeErr(w, http.StatusInternalServerError, "create session: "+err.Error())
		return
	}
	// P0 actor abstraction: 1 Session <-> 1 Actor. The actor is the durable
	// execution identity that owns worker assignments and snapshots.
	actor := contracts.Actor{
		ID:            "act_" + store.NewID()[:16],
		TenantID:      p.TenantID,
		SessionID:     s.ID,
		AgentID:       s.AgentID,
		WorkspaceID:   workspaceID,
		Status:        contracts.ActorSuspended,
		Fidelity:      resolvedFidelity,
		RuntimeClass:  resolvedRC,
		RuntimeConfig: agent.SandboxConfig,
		CreatedAt:     now,
		UpdatedAt:     now,
	}
	if err := a.Store.CreateActor(r.Context(), actor); err != nil {
		writeErr(w, http.StatusInternalServerError, "create actor: "+err.Error())
		return
	}
	if a.Directory != nil {
		if err := a.Directory.UpsertSessionMember(r.Context(), contracts.SessionMember{
			TenantID: p.TenantID, SessionID: s.ID, UserID: p.UserID, Role: "owner",
		}); err != nil {
			writeErr(w, http.StatusInternalServerError, "init session member: "+err.Error())
			return
		}
	}
	a.audit(r, p, "session.create", s.ID, map[string]any{
		"workspace_id": workspaceID, "agent_id": s.AgentID, "actor_id": actor.ID,
		"runtime_class": actor.RuntimeClass, "fidelity": actor.Fidelity,
	})
	writeJSON(w, http.StatusCreated, contracts.CreateSessionResponse{
		SessionID: s.ID, Status: s.Status, WorkspaceID: s.WorkspaceID, ActorID: actor.ID,
		RuntimeClass: actor.RuntimeClass, Fidelity: actor.Fidelity,
	})
}

func (a *API) getSession(w http.ResponseWriter, r *http.Request) {
	_, s, role, ok := a.sessionAccess(w, r, r.PathValue("id"), accessRead)
	if !ok {
		return
	}
	messages, err := a.Store.ListMessages(r.Context(), s.TenantID, s.ID, 50)
	if err != nil {
		writeErr(w, http.StatusInternalServerError, "list messages: "+err.Error())
		return
	}
	var actor *contracts.Actor
	if act, err := a.Store.GetActorBySession(r.Context(), s.TenantID, s.ID); err == nil {
		actor = &act
	} else if !errors.Is(err, store.ErrNotFound) {
		writeErr(w, http.StatusInternalServerError, "get actor: "+err.Error())
		return
	}
	writeJSON(w, http.StatusOK, map[string]any{"session": s, "messages": messages, "role": role, "actor": actor})
}

func (a *API) submitTurn(w http.ResponseWriter, r *http.Request) {
	p, sess, _, ok := a.sessionAccess(w, r, r.PathValue("id"), accessWrite)
	if !ok {
		return
	}
	if sess.Status == contracts.SessionArchived {
		writeErr(w, http.StatusConflict, "session is archived")
		return
	}
	id := sess.ID

	var req contracts.SubmitTurnRequest
	if err := decodeJSON(w, r, &req); err != nil {
		writeErr(w, http.StatusBadRequest, "invalid JSON body")
		return
	}
	if len(req.Message.Parts) == 0 {
		writeErr(w, http.StatusBadRequest, "message.parts is required")
		return
	}
	if _, err := a.Store.ActiveTurn(r.Context(), p.TenantID, id); err == nil {
		writeErr(w, http.StatusConflict, "a turn is already active")
		return
	} else if !errors.Is(err, store.ErrNotFound) {
		writeErr(w, http.StatusInternalServerError, "active turn: "+err.Error())
		return
	}

	clientMsgID := strings.TrimSpace(req.ClientMsgID)
	if clientMsgID == "" {
		clientMsgID = "cm_" + store.NewID()[:16]
	}
	turnID := "turn_" + store.NewID()[:16]
	msgID := "msg_" + store.NewID()[:16]

	turn := contracts.Turn{
		ID: turnID, TenantID: p.TenantID, SessionID: id, ActorID: p.UserID,
		Status: contracts.TurnQueued, ClientMsgID: clientMsgID,
	}
	msg := contracts.Message{
		ID: msgID, TenantID: p.TenantID, SessionID: id, TurnID: turnID,
		Role: contracts.RoleUser, Parts: req.Message.Parts,
	}
	data, _ := json.Marshal(map[string]any{"turn_id": turnID, "actor_id": p.UserID})
	ev := contracts.Event{
		TenantID: p.TenantID, SessionID: id, TurnID: turnID,
		Kind: contracts.EventTurnQueued, Data: data,
	}

	var err error
	ev, err = a.Store.SubmitTurn(r.Context(), turn, msg, ev)
	switch {
	case errors.Is(err, store.ErrConflict):
		writeErr(w, http.StatusConflict, "duplicate client_msg_id")
		return
	case errors.Is(err, store.ErrNotFound):
		writeErr(w, http.StatusNotFound, "session not found")
		return
	case err != nil:
		writeErr(w, http.StatusInternalServerError, "submit turn: "+err.Error())
		return
	}
	// The event is already durable; a broker publish failure is recoverable by
	// replaying from PostgreSQL, so it does not fail the request.
	_ = a.Broker.Publish(r.Context(), id, ev)
	if a.Dispatcher != nil {
		a.Dispatcher.Dispatch(p.TenantID, id, turnID)
	}

	a.audit(r, p, "turn.submit", id, map[string]any{"turn_id": turnID})
	writeJSON(w, http.StatusAccepted, map[string]any{
		"turn_id": turnID, "status": contracts.TurnQueued, "seq": ev.Seq,
	})
}

func (a *API) events(w http.ResponseWriter, r *http.Request) {
	_, sess, _, ok := a.sessionAccess(w, r, r.PathValue("id"), accessRead)
	if !ok {
		return
	}
	id := sess.ID

	flusher, ok := w.(http.Flusher)
	if !ok {
		writeErr(w, http.StatusInternalServerError, "streaming unsupported")
		return
	}

	if !ok {
		writeErr(w, http.StatusInternalServerError, "streaming unsupported")
		return
	}

	from := int64(0)
	if raw := r.Header.Get("Last-Event-ID"); raw != "" {
		if n, err := strconv.ParseInt(raw, 10, 64); err == nil {
			from = n
		}
	} else if raw := r.URL.Query().Get("last_event_id"); raw != "" {
		if n, err := strconv.ParseInt(raw, 10, 64); err == nil {
			from = n
		}
	}

	w.Header().Set("Content-Type", "text/event-stream")
	w.Header().Set("Cache-Control", "no-cache, no-transform")
	w.Header().Set("Connection", "keep-alive")
	w.Header().Set("X-Accel-Buffering", "no")
	w.WriteHeader(http.StatusOK)
	flusher.Flush()

	// Replay committed history first, then attach to the live broker.
	last := from
	replayed, err := a.Store.ListEvents(r.Context(), sess.TenantID, id, from, 1000)
	if err == nil {
		for _, ev := range replayed {
			writeSSE(w, ev)
			last = ev.Seq
		}
		flusher.Flush()
	}

	ch, cancel, err := a.Broker.Subscribe(r.Context(), id, last)
	if err != nil {
		return
	}
	defer cancel()

	heartbeat := time.NewTicker(15 * time.Second)
	defer heartbeat.Stop()

	for {
		select {
		case <-r.Context().Done():
			return
		case ev, open := <-ch:
			if !open {
				return
			}
			writeSSE(w, ev)
			flusher.Flush()
		case <-heartbeat.C:
			_, _ = io.WriteString(w, ": ping\n\n")
			flusher.Flush()
		}
	}
}

func (a *API) interrupt(w http.ResponseWriter, r *http.Request) {
	p, sess, _, ok := a.sessionAccess(w, r, r.PathValue("id"), accessWrite)
	if !ok {
		return
	}
	id := sess.ID

	turn, err := a.Store.ActiveTurn(r.Context(), p.TenantID, id)
	if errors.Is(err, store.ErrNotFound) {
		writeErr(w, http.StatusConflict, "no active turn")
		return
	}
	if err != nil {
		writeErr(w, http.StatusInternalServerError, "active turn: "+err.Error())
		return
	}

	now := a.now()
	if err := a.Store.UpdateTurnStatus(r.Context(), p.TenantID, turn.ID, contracts.TurnCanceled, &now); err != nil {
		writeErr(w, http.StatusInternalServerError, "cancel turn: "+err.Error())
		return
	}
	data, _ := json.Marshal(map[string]any{"turn_id": turn.ID, "reason": "interrupted by user"})
	ev, err := a.Store.AppendSessionEvent(r.Context(), contracts.Event{
		TenantID: p.TenantID, SessionID: id, TurnID: turn.ID,
		Kind: contracts.EventTurnCanceled, Data: data,
	})
	if err != nil {
		writeErr(w, http.StatusInternalServerError, "append event: "+err.Error())
		return
	}
	_ = a.Broker.Publish(r.Context(), id, ev)
	if it, ok := a.Dispatcher.(interface {
		Interrupt(ctx context.Context, tenantID, sessionID, turnID string) error
	}); ok {
		ictx, icancel := context.WithTimeout(r.Context(), 5*time.Second)
		_ = it.Interrupt(ictx, p.TenantID, id, turn.ID)
		icancel()
	}

	a.audit(r, p, "turn.interrupt", id, map[string]any{"turn_id": turn.ID})
	writeJSON(w, http.StatusAccepted, map[string]any{
		"turn_id": turn.ID, "status": contracts.TurnCanceled, "seq": ev.Seq,
	})
}

func decodeJSON(w http.ResponseWriter, r *http.Request, dst any) error {
	r.Body = http.MaxBytesReader(w, r.Body, 1<<20)
	return json.NewDecoder(r.Body).Decode(dst)
}

func writeSSE(w io.Writer, ev contracts.Event) {
	payload, err := json.Marshal(ev)
	if err != nil {
		return
	}
	fmt.Fprintf(w, "id: %d\nevent: %s\ndata: %s\n\n", ev.Seq, ev.Kind, payload)
}

func writeJSON(w http.ResponseWriter, code int, v any) {
	w.Header().Set("Content-Type", "application/json")
	w.WriteHeader(code)
	_ = json.NewEncoder(w).Encode(v)
}

func writeErr(w http.ResponseWriter, code int, msg string) {
	writeJSON(w, code, map[string]string{"error": msg})
}
