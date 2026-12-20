package api

import (
	"context"
	"encoding/json"
	"errors"
	"net/http"
	"strings"
	"time"

	"gateway/auth"
	"gateway/contracts"
	"gateway/store"
)

type preparedOrchTask struct {
	spec     contracts.OrchestrationTaskSpec
	parts    []contracts.Part
	existing *contracts.Actor
	source   *contracts.Actor
	agentID  string
	target   contracts.Actor
	taskName string
	taskRole string
}

func orchestrationTerminal(status contracts.OrchestrationStatus) bool {
	switch status {
	case contracts.OrchestrationCompleted, contracts.OrchestrationPartialFailed,
		contracts.OrchestrationFailed, contracts.OrchestrationCanceled:
		return true
	default:
		return false
	}
}

func turnTerminal(status contracts.TurnStatus) bool {
	switch status {
	case contracts.TurnDone, contracts.TurnFailed, contracts.TurnCanceled:
		return true
	default:
		return false
	}
}

func computeOrchestrationStatus(tasks []contracts.OrchestrationTask) contracts.OrchestrationStatus {
	if len(tasks) == 0 {
		return contracts.OrchestrationCompleted
	}
	var done, failed, canceled, pending int
	for _, t := range tasks {
		switch t.Status {
		case contracts.TurnDone:
			done++
		case contracts.TurnFailed:
			failed++
		case contracts.TurnCanceled:
			canceled++
		default:
			pending++
		}
	}
	if pending > 0 {
		return contracts.OrchestrationRunning
	}
	total := len(tasks)
	if done == total {
		return contracts.OrchestrationCompleted
	}
	if failed == total {
		return contracts.OrchestrationFailed
	}
	if canceled > 0 {
		return contracts.OrchestrationCanceled
	}
	if failed > 0 {
		return contracts.OrchestrationPartialFailed
	}
	return contracts.OrchestrationCompleted
}

// createOrchestration handles POST /v1/orchestrations.
func (a *API) createOrchestration(w http.ResponseWriter, r *http.Request) {
	p, ok := auth.PrincipalFrom(r.Context())
	if !ok {
		writeErr(w, http.StatusUnauthorized, "unauthorized")
		return
	}
	if !canWrite(p.Role) {
		writeErr(w, http.StatusForbidden, "read-only role")
		return
	}
	var req contracts.CreateOrchestrationRequest
	if err := decodeJSON(w, r, &req); err != nil {
		writeErr(w, http.StatusBadRequest, "invalid JSON body")
		return
	}
	var sess *contracts.Session
	if sid := strings.TrimSpace(req.SessionID); sid != "" {
		s, _, ok := a.sessionAccessByID(w, r, p, sid, accessWrite)
		if !ok {
			return
		}
		if s.Status == contracts.SessionArchived {
			writeErr(w, http.StatusConflict, "session is archived")
			return
		}
		req.SessionID = s.ID
		sess = &s
	} else {
		req.SessionID = ""
	}
	a.createOrchestrationFor(w, r, p, req, sess)
}

// createSessionOrchestration handles POST /v1/sessions/{id}/orchestrations.
func (a *API) createSessionOrchestration(w http.ResponseWriter, r *http.Request) {
	p, sess, _, ok := a.sessionAccess(w, r, r.PathValue("id"), accessWrite)
	if !ok {
		return
	}
	if sess.Status == contracts.SessionArchived {
		writeErr(w, http.StatusConflict, "session is archived")
		return
	}
	var req contracts.CreateOrchestrationRequest
	if err := decodeJSON(w, r, &req); err != nil {
		writeErr(w, http.StatusBadRequest, "invalid JSON body")
		return
	}
	req.SessionID = sess.ID
	a.createOrchestrationFor(w, r, p, req, &sess)
}

func (a *API) createOrchestrationFor(w http.ResponseWriter, r *http.Request, p auth.Principal, req contracts.CreateOrchestrationRequest, sess *contracts.Session) {
	ctx := r.Context()
	if len(req.Tasks) < 1 || len(req.Tasks) > 20 {
		writeErr(w, http.StatusBadRequest, "tasks must contain between 1 and 20 items")
		return
	}
	var parent *contracts.Actor
	if pid := strings.TrimSpace(req.ParentActorID); pid != "" {
		pAct, err := a.Store.GetActor(ctx, p.TenantID, pid)
		if errors.Is(err, store.ErrNotFound) {
			writeErr(w, http.StatusNotFound, "parent actor not found")
			return
		}
		if err != nil {
			writeErr(w, http.StatusInternalServerError, "get parent actor: "+err.Error())
			return
		}
		parent = &pAct
	}

	// Phase 1: validate every task spec before creating actors or turns.
	prepared := make([]preparedOrchTask, len(req.Tasks))
	seenActorIDs := map[string]bool{}
	for i, spec := range req.Tasks {
		parts := spec.Message.Parts
		if len(parts) == 0 && strings.TrimSpace(spec.Prompt) != "" {
			parts = []contracts.Part{{Type: contracts.PartText, Text: spec.Prompt}}
		}
		if len(parts) == 0 {
			writeErr(w, http.StatusBadRequest, "each task requires message.parts or prompt")
			return
		}
		pt := preparedOrchTask{spec: spec, parts: parts}
		if actorID := strings.TrimSpace(spec.ActorID); actorID != "" {
			if seenActorIDs[actorID] {
				writeErr(w, http.StatusBadRequest, "duplicate actor_id in orchestration tasks")
				return
			}
			seenActorIDs[actorID] = true
			act, err := a.Store.GetActor(ctx, p.TenantID, actorID)
			if errors.Is(err, store.ErrNotFound) {
				writeErr(w, http.StatusNotFound, "actor not found")
				return
			}
			if err != nil {
				writeErr(w, http.StatusInternalServerError, "get actor: "+err.Error())
				return
			}
			if req.SessionID != "" && act.SessionID != "" && act.SessionID != req.SessionID {
				writeErr(w, http.StatusBadRequest, "actor does not belong to session")
				return
			}
			if act.SessionID != "" && act.SessionID != req.SessionID {
				s, _, ok := a.sessionAccessByID(w, r, p, act.SessionID, accessWrite)
				if !ok {
					return
				}
				if s.Status == contracts.SessionArchived {
					writeErr(w, http.StatusConflict, "session is archived")
					return
				}
			}
			if _, err := a.Store.ActiveTurnForActor(ctx, p.TenantID, act.ID); err == nil {
				writeErr(w, http.StatusConflict, "a turn is already active for this actor")
				return
			} else if !errors.Is(err, store.ErrNotFound) {
				writeErr(w, http.StatusInternalServerError, "active turn: "+err.Error())
				return
			}
			actCopy := act
			pt.existing = &actCopy
		} else if srcID := strings.TrimSpace(spec.SourceActorID); srcID != "" {
			src, err := a.Store.GetActor(ctx, p.TenantID, srcID)
			if errors.Is(err, store.ErrNotFound) {
				writeErr(w, http.StatusNotFound, "source actor not found")
				return
			}
			if err != nil {
				writeErr(w, http.StatusInternalServerError, "get source actor: "+err.Error())
				return
			}
			if src.SessionID != "" {
				if _, _, ok := a.sessionAccessByID(w, r, p, src.SessionID, accessRead); !ok {
					return
				}
			}
			if _, _, rerr := a.resolveForkActorRuntime(ctx, p.TenantID, src, spec.RuntimeClass, spec.Fidelity); rerr != nil {
				writeAPIError(w, rerr)
				return
			}
			if !spec.ForkWorkspace && strings.TrimSpace(spec.WorkspaceID) != "" {
				if _, werr := a.validateUsableWorkspace(ctx, p.TenantID, spec.WorkspaceID); werr != nil {
					writeAPIError(w, werr)
					return
				}
			}
			srcCopy := src
			pt.source = &srcCopy
		} else {
			agentID := strings.TrimSpace(spec.AgentID)
			if agentID == "" && sess != nil {
				agentID = sess.AgentID
			}
			if agentID == "" {
				writeErr(w, http.StatusBadRequest, "task agent_id is required")
				return
			}
			if _, _, _, _, rerr := a.resolveAgentActorRuntime(ctx, p.TenantID, agentID, spec.RuntimeClass, spec.Fidelity, nil); rerr != nil {
				writeAPIError(w, rerr)
				return
			}
			if !spec.ForkWorkspace && strings.TrimSpace(spec.WorkspaceID) != "" {
				if _, werr := a.validateUsableWorkspace(ctx, p.TenantID, spec.WorkspaceID); werr != nil {
					writeAPIError(w, werr)
					return
				}
			}
			pt.agentID = agentID
		}
		prepared[i] = pt
	}

	// Phase 2: resolve/create/fork every target actor.
	now := a.now()
	orchID := "orch_" + store.NewID()[:16]
	for i := range prepared {
		pt := &prepared[i]
		spec := pt.spec
		switch {
		case pt.existing != nil:
			pt.target = *pt.existing
		case pt.source != nil:
			targetSessionID := ""
			var targetSess *contracts.Session
			if req.SessionID != "" {
				targetSessionID = req.SessionID
				targetSess = sess
			}
			target, _, ferr := a.createForkedActor(ctx, p, forkActorParams{
				Source:        *pt.source,
				SessionID:     targetSessionID,
				TargetSession: targetSess,
				Name:          spec.Name,
				Role:          spec.Role,
				WorkspaceID:   spec.WorkspaceID,
				ForkWorkspace: spec.ForkWorkspace,
				RuntimeClass:  spec.RuntimeClass,
				Fidelity:      spec.Fidelity,
			})
			if ferr != nil {
				writeAPIError(w, ferr)
				return
			}
			if target.SessionID != "" {
				_, _ = a.emitSessionEvent(ctx, p.TenantID, target.SessionID, "", contracts.EventActorForked, map[string]any{
					"actor_id": target.ID, "parent_actor_id": pt.source.ID, "role": target.Role,
					"workspace_id": target.WorkspaceID,
				})
			}
			pt.target = target
		default:
			_, rc, fid, cfg, rerr := a.resolveAgentActorRuntime(ctx, p.TenantID, pt.agentID, spec.RuntimeClass, spec.Fidelity, nil)
			if rerr != nil {
				writeAPIError(w, rerr)
				return
			}
			workspaceID, _, werr := a.resolveCreateActorWorkspace(ctx, p, sess, parent,
				spec.WorkspaceID, spec.ForkWorkspace, "", strings.TrimSpace(spec.Name))
			if werr != nil {
				writeAPIError(w, werr)
				return
			}
			role := strings.TrimSpace(spec.Role)
			if role == "" {
				role = "worker"
			}
			actor := contracts.Actor{
				ID:            "act_" + store.NewID()[:16],
				TenantID:      p.TenantID,
				SessionID:     req.SessionID,
				AgentID:       pt.agentID,
				WorkspaceID:   workspaceID,
				Name:          strings.TrimSpace(spec.Name),
				Role:          role,
				IsPrimary:     false,
				ParentActorID: strings.TrimSpace(req.ParentActorID),
				Status:        contracts.ActorSuspended,
				Fidelity:      fid,
				RuntimeClass:  rc,
				RuntimeConfig: cfg,
				CreatedAt:     now,
				UpdatedAt:     now,
			}
			if err := a.Store.CreateActor(ctx, actor); err != nil {
				if errors.Is(err, store.ErrConflict) {
					writeErr(w, http.StatusConflict, "actor conflict")
					return
				}
				writeErr(w, http.StatusInternalServerError, "create actor: "+err.Error())
				return
			}
			if actor.SessionID != "" {
				_, _ = a.emitSessionEvent(ctx, p.TenantID, actor.SessionID, "", contracts.EventActorCreated, map[string]any{
					"actor_id": actor.ID, "role": actor.Role, "name": actor.Name,
					"workspace_id": actor.WorkspaceID, "parent_actor_id": actor.ParentActorID,
				})
			}
			pt.target = actor
		}
		pt.taskName = strings.TrimSpace(spec.Name)
		if pt.taskName == "" {
			pt.taskName = pt.target.Name
		}
		pt.taskRole = strings.TrimSpace(spec.Role)
		if pt.taskRole == "" {
			pt.taskRole = pt.target.Role
		}
	}

	// Phase 3: create one turn per task.
	orch := contracts.ActorOrchestration{
		ID:            orchID,
		TenantID:      p.TenantID,
		SessionID:     req.SessionID,
		ParentActorID: strings.TrimSpace(req.ParentActorID),
		CreatedBy:     p.UserID,
		Status:        contracts.OrchestrationRunning,
		Title:         strings.TrimSpace(req.Title),
		Metadata:      req.Metadata,
		CreatedAt:     now,
		UpdatedAt:     now,
	}
	tasks := make([]contracts.OrchestrationTask, 0, len(prepared))
	type dispatchItem struct {
		sessionID string
		turnID    string
	}
	dispatches := make([]dispatchItem, 0, len(prepared))
	for i := range prepared {
		pt := &prepared[i]
		target := pt.target
		var sessionID string
		if target.SessionID != "" {
			sessionID = target.SessionID
		} else if req.SessionID != "" {
			sessionID = req.SessionID
		} else {
			backingNow := a.now()
			backing := contracts.Session{
				ID:          "sess_" + store.NewID()[:16],
				TenantID:    p.TenantID,
				AgentID:     target.AgentID,
				OwnerID:     p.UserID,
				WorkspaceID: target.WorkspaceID,
				Kind:        contracts.SessionKindStandalone,
				Status:      contracts.SessionActive,
				Title:       "actor:" + target.ID,
				CreatedAt:   backingNow,
				UpdatedAt:   backingNow,
			}
			if err := a.Store.CreateSession(ctx, backing); err != nil {
				writeErr(w, http.StatusInternalServerError, "create backing session: "+err.Error())
				return
			}
			sessionID = backing.ID
		}
		clientMsgID := strings.TrimSpace(pt.spec.ClientMsgID)
		if clientMsgID == "" {
			clientMsgID = "cm_" + store.NewID()[:16]
		}
		turnID := "turn_" + store.NewID()[:16]
		msgID := "msg_" + store.NewID()[:16]
		turn := contracts.Turn{
			ID: turnID, TenantID: p.TenantID, SessionID: sessionID, ActorID: p.UserID,
			ExecutionActorID: target.ID, OrchestrationID: orchID,
			Status: contracts.TurnQueued, ClientMsgID: clientMsgID,
		}
		msg := contracts.Message{
			ID: msgID, TenantID: p.TenantID, SessionID: sessionID, TurnID: turnID,
			ExecutionActorID: target.ID, Role: contracts.RoleUser, Parts: pt.parts,
		}
		data, _ := json.Marshal(map[string]any{
			"turn_id": turnID, "actor_id": p.UserID, "execution_actor_id": target.ID,
			"orchestration_id": orchID,
		})
		ev := contracts.Event{
			TenantID: p.TenantID, SessionID: sessionID, TurnID: turnID,
			Kind: contracts.EventTurnQueued, Data: data,
		}
		var serr error
		ev, serr = a.Store.SubmitTurn(ctx, turn, msg, ev)
		switch {
		case errors.Is(serr, store.ErrConflict):
			writeErr(w, http.StatusConflict, "duplicate client_msg_id")
			return
		case errors.Is(serr, store.ErrNotFound):
			writeErr(w, http.StatusNotFound, "session not found")
			return
		case serr != nil:
			writeErr(w, http.StatusInternalServerError, "submit turn: "+serr.Error())
			return
		}
		if a.Broker != nil {
			_ = a.Broker.Publish(ctx, sessionID, ev)
		}
		taskCreatedAt := now.Add(time.Duration(i) * time.Microsecond)
		tasks = append(tasks, contracts.OrchestrationTask{
			ID:              "otask_" + store.NewID()[:16],
			OrchestrationID: orchID,
			TenantID:        p.TenantID,
			Name:            pt.taskName,
			Role:            pt.taskRole,
			ActorID:         target.ID,
			SessionID:       sessionID,
			WorkspaceID:     target.WorkspaceID,
			TurnID:          turnID,
			Status:          contracts.TurnQueued,
			CreatedAt:       taskCreatedAt,
			UpdatedAt:       taskCreatedAt,
		})
		dispatches = append(dispatches, dispatchItem{sessionID: sessionID, turnID: turnID})
	}
	if err := a.Store.CreateOrchestration(ctx, orch, tasks); err != nil {
		if errors.Is(err, store.ErrConflict) {
			writeErr(w, http.StatusConflict, "orchestration conflict")
			return
		}
		writeErr(w, http.StatusInternalServerError, "create orchestration: "+err.Error())
		return
	}
	orch.Tasks = tasks
	if orch.SessionID != "" {
		_, _ = a.emitSessionEvent(ctx, p.TenantID, orch.SessionID, "", contracts.EventOrchestrationStarted, map[string]any{
			"orchestration_id": orch.ID, "task_count": len(tasks), "status": orch.Status,
		})
	}
	a.audit(r, p, "orchestration.create", orch.ID, map[string]any{
		"orchestration_id": orch.ID, "session_id": orch.SessionID,
		"title": orch.Title, "task_count": len(tasks),
	})
	if a.Dispatcher != nil {
		for _, d := range dispatches {
			a.Dispatcher.Dispatch(p.TenantID, d.sessionID, d.turnID)
		}
	}
	if req.Wait {
		timeoutSec := req.TimeoutSeconds
		if timeoutSec == 0 {
			timeoutSec = 30
		}
		if timeoutSec < 1 {
			timeoutSec = 1
		}
		if timeoutSec > 120 {
			timeoutSec = 120
		}
		deadline := time.NewTimer(time.Duration(timeoutSec) * time.Second)
		defer deadline.Stop()
		ticker := time.NewTicker(25 * time.Millisecond)
		defer ticker.Stop()
		current := orch
		for {
			if refreshed, rerr := a.refreshOrchestration(ctx, p.TenantID, orch.ID); rerr == nil {
				current = refreshed
			}
			if orchestrationTerminal(current.Status) {
				writeJSON(w, http.StatusOK, map[string]any{"orchestration": current})
				return
			}
			select {
			case <-ctx.Done():
				writeJSON(w, http.StatusAccepted, map[string]any{"orchestration": current})
				return
			case <-deadline.C:
				if refreshed, rerr := a.refreshOrchestration(ctx, p.TenantID, orch.ID); rerr == nil {
					current = refreshed
				}
				writeJSON(w, http.StatusAccepted, map[string]any{"orchestration": current})
				return
			case <-ticker.C:
			}
		}
	}
	writeJSON(w, http.StatusAccepted, map[string]any{"orchestration": orch})
}

func (a *API) listOrchestrations(w http.ResponseWriter, r *http.Request) {
	p, ok := auth.PrincipalFrom(r.Context())
	if !ok {
		writeErr(w, http.StatusUnauthorized, "unauthorized")
		return
	}
	q := r.URL.Query()
	sessionID := strings.TrimSpace(q.Get("session_id"))
	limit := parseQueryLimit(q.Get("limit"), 100, 500)
	if sessionID != "" {
		if _, _, ok := a.sessionAccessByID(w, r, p, sessionID, accessRead); !ok {
			return
		}
	}
	list, err := a.Store.ListOrchestrations(r.Context(), p.TenantID, sessionID, limit)
	if err != nil {
		writeErr(w, http.StatusInternalServerError, "list orchestrations: "+err.Error())
		return
	}
	if list == nil {
		list = []contracts.ActorOrchestration{}
	}
	writeJSON(w, http.StatusOK, map[string]any{"orchestrations": list})
}

func (a *API) getOrchestration(w http.ResponseWriter, r *http.Request) {
	p, ok := auth.PrincipalFrom(r.Context())
	if !ok {
		writeErr(w, http.StatusUnauthorized, "unauthorized")
		return
	}
	ctx := r.Context()
	id := r.PathValue("id")
	orch, err := a.Store.GetOrchestration(ctx, p.TenantID, id)
	if errors.Is(err, store.ErrNotFound) {
		writeErr(w, http.StatusNotFound, "orchestration not found")
		return
	}
	if err != nil {
		writeErr(w, http.StatusInternalServerError, "get orchestration: "+err.Error())
		return
	}
	if orch.SessionID != "" {
		if _, _, ok := a.sessionAccessByID(w, r, p, orch.SessionID, accessRead); !ok {
			return
		}
	}
	refreshed, err := a.refreshOrchestration(ctx, p.TenantID, id)
	if err != nil {
		writeErr(w, http.StatusInternalServerError, "refresh orchestration: "+err.Error())
		return
	}
	writeJSON(w, http.StatusOK, map[string]any{"orchestration": refreshed})
}

func (a *API) cancelOrchestration(w http.ResponseWriter, r *http.Request) {
	p, ok := auth.PrincipalFrom(r.Context())
	if !ok {
		writeErr(w, http.StatusUnauthorized, "unauthorized")
		return
	}
	if !canWrite(p.Role) {
		writeErr(w, http.StatusForbidden, "read-only role")
		return
	}
	ctx := r.Context()
	id := r.PathValue("id")
	orch, err := a.Store.GetOrchestration(ctx, p.TenantID, id)
	if errors.Is(err, store.ErrNotFound) {
		writeErr(w, http.StatusNotFound, "orchestration not found")
		return
	}
	if err != nil {
		writeErr(w, http.StatusInternalServerError, "get orchestration: "+err.Error())
		return
	}
	seenSessions := map[string]bool{}
	var sessionIDs []string
	if orch.SessionID != "" {
		sessionIDs = append(sessionIDs, orch.SessionID)
		seenSessions[orch.SessionID] = true
	}
	for _, task := range orch.Tasks {
		if task.SessionID != "" && !seenSessions[task.SessionID] {
			seenSessions[task.SessionID] = true
			sessionIDs = append(sessionIDs, task.SessionID)
		}
	}
	for _, sid := range sessionIDs {
		if _, _, ok := a.sessionAccessByID(w, r, p, sid, accessWrite); !ok {
			return
		}
	}
	now := a.now()
	canceled := 0
	for _, task := range orch.Tasks {
		if task.TurnID == "" {
			continue
		}
		turn, terr := a.Store.GetTurn(ctx, p.TenantID, task.TurnID)
		if errors.Is(terr, store.ErrNotFound) {
			continue
		}
		if terr != nil {
			writeErr(w, http.StatusInternalServerError, "get turn: "+terr.Error())
			return
		}
		if turn.Status != contracts.TurnQueued && turn.Status != contracts.TurnRunning {
			continue
		}
		fin := a.now()
		if err := a.Store.UpdateTurnStatus(ctx, p.TenantID, turn.ID, contracts.TurnCanceled, &fin); err != nil {
			writeErr(w, http.StatusInternalServerError, "cancel turn: "+err.Error())
			return
		}
		sid := turn.SessionID
		if sid == "" {
			sid = task.SessionID
		}
		_, _ = a.emitSessionEvent(ctx, p.TenantID, sid, turn.ID, contracts.EventTurnCanceled, map[string]any{
			"turn_id": turn.ID, "orchestration_id": orch.ID, "reason": "orchestration canceled",
		})
		a.interruptDispatchedTurn(ctx, p.TenantID, sid, turn.ID)
		if uerr := a.Store.UpdateOrchestrationTask(ctx, p.TenantID, task.ID, contracts.TurnCanceled, task.Output, "", &fin); uerr != nil && !errors.Is(uerr, store.ErrNotFound) {
			writeErr(w, http.StatusInternalServerError, "update orchestration task: "+uerr.Error())
			return
		}
		canceled++
	}
	if err := a.Store.UpdateOrchestrationStatus(ctx, p.TenantID, orch.ID, contracts.OrchestrationCanceled, &now); err != nil {
		writeErr(w, http.StatusInternalServerError, "cancel orchestration: "+err.Error())
		return
	}
	orch.Status = contracts.OrchestrationCanceled
	orch.FinishedAt = &now
	orch.UpdatedAt = now
	if orch.SessionID != "" {
		_, _ = a.emitSessionEvent(ctx, p.TenantID, orch.SessionID, "", contracts.EventOrchestrationCanceled, map[string]any{
			"orchestration_id": orch.ID, "status": contracts.OrchestrationCanceled,
		})
	}
	a.audit(r, p, "orchestration.cancel", orch.ID, map[string]any{
		"orchestration_id": orch.ID, "canceled_tasks": canceled,
	})
	if refreshed, rerr := a.refreshOrchestration(ctx, p.TenantID, orch.ID); rerr == nil {
		orch = refreshed
	}
	writeJSON(w, http.StatusOK, map[string]any{"orchestration": orch})
}

// refreshOrchestration syncs task status/output from their turns, computes the
// aggregate orchestration status, and persists newly terminal updates.
func (a *API) refreshOrchestration(ctx context.Context, tenantID, orchID string) (contracts.ActorOrchestration, error) {
	orch, err := a.Store.GetOrchestration(ctx, tenantID, orchID)
	if err != nil {
		return contracts.ActorOrchestration{}, err
	}
	tasks := orch.Tasks
	if tasks == nil {
		tasks = []contracts.OrchestrationTask{}
	}
	for i := range tasks {
		task := &tasks[i]
		if task.TurnID == "" {
			continue
		}
		turn, terr := a.Store.GetTurn(ctx, tenantID, task.TurnID)
		if errors.Is(terr, store.ErrNotFound) {
			continue
		}
		if terr != nil {
			return contracts.ActorOrchestration{}, terr
		}
		sessionID := task.SessionID
		if sessionID == "" {
			sessionID = turn.SessionID
		}
		output := ""
		if msgs, merr := a.Store.ListMessagesByTurn(ctx, tenantID, sessionID, task.TurnID); merr == nil {
			var b strings.Builder
			for _, m := range msgs {
				if m.Role != contracts.RoleAssistant {
					continue
				}
				for _, part := range m.Parts {
					if part.Type == contracts.PartText {
						b.WriteString(part.Text)
					}
				}
			}
			output = b.String()
		}
		oldStatus, oldOutput, oldErr := task.Status, task.Output, task.Error
		oldFinished := task.FinishedAt
		newStatus := turn.Status
		newErr := ""
		switch newStatus {
		case contracts.TurnFailed:
			if strings.TrimSpace(oldErr) != "" {
				newErr = oldErr
			} else {
				newErr = "turn failed"
			}
		case contracts.TurnCanceled:
			if strings.TrimSpace(oldErr) != "" {
				newErr = oldErr
			} else {
				newErr = "turn canceled"
			}
		}
		task.Status = newStatus
		if output != "" || oldOutput == "" {
			task.Output = output
		}
		if turnTerminal(newStatus) {
			task.Error = newErr
		}
		if turnTerminal(newStatus) && (oldStatus != newStatus || oldOutput != task.Output || oldErr != newErr || oldFinished == nil) {
			var fin *time.Time
			if turn.FinishedAt != nil {
				cp := *turn.FinishedAt
				fin = &cp
			} else {
				cp := a.now()
				fin = &cp
			}
			if uerr := a.Store.UpdateOrchestrationTask(ctx, tenantID, task.ID, newStatus, output, newErr, fin); uerr != nil {
				return contracts.ActorOrchestration{}, uerr
			}
			task.FinishedAt = fin
			task.UpdatedAt = a.now()
		}
	}
	orch.Tasks = tasks
	newStatus := computeOrchestrationStatus(tasks)
	if orch.Status == contracts.OrchestrationCanceled {
		newStatus = contracts.OrchestrationCanceled
	}
	statusChanged := orch.Status != newStatus
	needsFinish := orchestrationTerminal(newStatus) && orch.FinishedAt == nil
	if statusChanged || needsFinish {
		now := a.now()
		var fin *time.Time
		if orchestrationTerminal(newStatus) {
			fin = &now
		}
		if uerr := a.Store.UpdateOrchestrationStatus(ctx, tenantID, orch.ID, newStatus, fin); uerr != nil {
			return contracts.ActorOrchestration{}, uerr
		}
		prevStatus := orch.Status
		orch.Status = newStatus
		orch.UpdatedAt = now
		orch.FinishedAt = fin
		if orch.SessionID != "" && !orchestrationTerminal(prevStatus) && orchestrationTerminal(newStatus) && newStatus != contracts.OrchestrationCanceled {
			_, _ = a.emitSessionEvent(ctx, tenantID, orch.SessionID, "", contracts.EventOrchestrationDone, map[string]any{
				"orchestration_id": orch.ID, "status": newStatus,
			})
		}
	}
	return orch, nil
}
