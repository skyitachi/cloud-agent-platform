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

	"gateway/auth"
	"gateway/contracts"
	"gateway/store"
)

func (a *API) listApprovals(w http.ResponseWriter, r *http.Request) {
	p, ok := auth.PrincipalFrom(r.Context())
	if !ok {
		writeErr(w, http.StatusUnauthorized, "unauthorized")
		return
	}
	q := r.URL.Query()
	filter := contracts.ApprovalFilter{
		SessionID: strings.TrimSpace(q.Get("session_id")),
		TurnID:    strings.TrimSpace(q.Get("turn_id")),
		Status:    contracts.ApprovalStatus(strings.TrimSpace(q.Get("status"))),
		Limit:     50,
	}
	if raw := strings.TrimSpace(q.Get("limit")); raw != "" {
		if n, err := strconv.Atoi(raw); err == nil && n > 0 && n <= 200 {
			filter.Limit = n
		}
	}
	list, err := a.Store.ListApprovals(r.Context(), p.TenantID, filter)
	if err != nil {
		writeErr(w, http.StatusInternalServerError, "list approvals: "+err.Error())
		return
	}
	if list == nil {
		list = []contracts.Approval{}
	}
	writeJSON(w, http.StatusOK, map[string]any{"approvals": list})
}

func (a *API) getApproval(w http.ResponseWriter, r *http.Request) {
	p, ok := auth.PrincipalFrom(r.Context())
	if !ok {
		writeErr(w, http.StatusUnauthorized, "unauthorized")
		return
	}
	id := strings.TrimSpace(r.PathValue("id"))
	if id == "" {
		writeErr(w, http.StatusBadRequest, "approval id is required")
		return
	}
	apr, err := a.Store.GetApproval(r.Context(), p.TenantID, id)
	if errors.Is(err, store.ErrNotFound) {
		writeErr(w, http.StatusNotFound, "approval not found")
		return
	}
	if err != nil {
		writeErr(w, http.StatusInternalServerError, "get approval: "+err.Error())
		return
	}
	writeJSON(w, http.StatusOK, map[string]any{"approval": apr})
}

type approvalDecisionRequest struct {
	Note       string `json:"note"`
	AutoResume *bool  `json:"auto_resume"`
}

func (a *API) approveApproval(w http.ResponseWriter, r *http.Request) {
	a.decideApproval(w, r, contracts.ApprovalApproved)
}

func (a *API) rejectApproval(w http.ResponseWriter, r *http.Request) {
	a.decideApproval(w, r, contracts.ApprovalRejected)
}

func (a *API) decideApproval(w http.ResponseWriter, r *http.Request, decision contracts.ApprovalStatus) {
	p, ok := auth.PrincipalFrom(r.Context())
	if !ok {
		writeErr(w, http.StatusUnauthorized, "unauthorized")
		return
	}
	if !canWrite(p.Role) {
		writeErr(w, http.StatusForbidden, "read-only role")
		return
	}
	id := strings.TrimSpace(r.PathValue("id"))
	if id == "" {
		writeErr(w, http.StatusBadRequest, "approval id is required")
		return
	}

	var req approvalDecisionRequest
	if err := decodeJSON(w, r, &req); err != nil && !errors.Is(err, io.EOF) {
		writeErr(w, http.StatusBadRequest, "invalid JSON body")
		return
	}
	autoResume := true
	if req.AutoResume != nil {
		autoResume = *req.AutoResume
	}

	ctx := r.Context()
	now := a.now()
	apr, err := a.Store.DecideApproval(ctx, p.TenantID, id, decision, p.UserID, strings.TrimSpace(req.Note), now)
	if errors.Is(err, store.ErrNotFound) {
		writeErr(w, http.StatusNotFound, "approval not found")
		return
	}
	if errors.Is(err, store.ErrConflict) {
		if apr.Status == contracts.ApprovalExpired {
			a.emitApprovalEvent(ctx, apr, contracts.EventApprovalExpired, map[string]any{
				"approval_id": apr.ID, "tool_name": apr.ToolName, "status": apr.Status,
			})
			writeErr(w, http.StatusConflict, "approval has expired")
			return
		}
		writeErr(w, http.StatusConflict, fmt.Sprintf("approval already resolved (%s)", apr.Status))
		return
	}
	if err != nil {
		writeErr(w, http.StatusInternalServerError, "decide approval: "+err.Error())
		return
	}

	evKind := contracts.EventApprovalApproved
	auditAction := "approval.approve"
	if decision == contracts.ApprovalRejected {
		evKind = contracts.EventApprovalRejected
		auditAction = "approval.reject"
	}

	// For control-plane side-effect tools (Kind == "effect"), execute the EXACT
	// stored payload directly through the transactional outbox on approval so
	// the LLM can never tamper with approved parameters.
	var (
		delivery    *contracts.OutboxDelivery
		effectError string
	)
	if decision == contracts.ApprovalApproved && apr.Kind == contracts.ApprovalKindEffect && a.OutboxEngine != nil {
		toolName := strings.TrimPrefix(strings.TrimSpace(apr.ToolName), "mcp__platform_effects__")
		if tool, ok := a.OutboxEngine.LookupTool(toolName); ok {
			d, execErr := a.OutboxEngine.ExecuteSync(ctx, contracts.OutboxDelivery{
				TenantID:       apr.TenantID,
				SessionID:      apr.SessionID,
				TurnID:         apr.TurnID,
				Channel:        tool.Channel,
				IdempotencyKey: fmt.Sprintf("approval:%s:%s", apr.ID, tool.Name),
				Operation:      tool.Operation,
				UnknownPolicy:  tool.UnknownPolicy,
				Payload:        apr.ToolInput,
			})
			if d.ID != "" {
				delivery = &d
				apr.OutboxDeliveryID = d.ID
				_ = a.Store.SetApprovalOutbox(ctx, apr.TenantID, apr.ID, d.ID)
			}
			if execErr != nil {
				effectError = execErr.Error()
			}
		} else {
			effectError = fmt.Sprintf("outbox tool %q is not registered on this gateway", toolName)
		}
	}

	evData := map[string]any{
		"approval_id":   apr.ID,
		"turn_id":       apr.TurnID,
		"tool_name":     apr.ToolName,
		"kind":          apr.Kind,
		"status":        apr.Status,
		"decided_by":    apr.DecidedBy,
		"decision_note": apr.DecisionNote,
	}
	if delivery != nil {
		evData["outbox_delivery_id"] = delivery.ID
		evData["outbox_status"] = delivery.Status
	}
	if effectError != "" {
		evData["effect_error"] = effectError
	}
	a.emitApprovalEvent(ctx, apr, evKind, evData)

	// Close the suspended turn so the actor can immediately accept the resume turn.
	var origTurn contracts.Turn
	if t, terr := a.Store.GetTurn(ctx, apr.TenantID, apr.TurnID); terr == nil {
		origTurn = t
		if t.Status == contracts.TurnWaitingApproval {
			_ = a.Store.UpdateTurnStatus(ctx, apr.TenantID, apr.TurnID, contracts.TurnDone, &now)
		}
	}

	var resumeTurnID string
	if autoResume {
		if rtid, rerr := a.enqueueApprovalResumeTurn(ctx, p, apr, origTurn, delivery, effectError); rerr == nil {
			resumeTurnID = rtid
			apr.ResumeTurnID = rtid
		} else {
			// Approval decision & outbox execution are already durable; report
			// the resume error cleanly so the operator can inspect/retry.
			writeJSON(w, http.StatusOK, map[string]any{
				"approval":     apr,
				"delivery":     delivery,
				"resume_error": rerr.Error(),
			})
			return
		}
	}

	a.audit(r, p, auditAction, apr.ID, map[string]any{
		"turn_id":            apr.TurnID,
		"tool_name":          apr.ToolName,
		"kind":               apr.Kind,
		"outbox_delivery_id": apr.OutboxDeliveryID,
		"resume_turn_id":     resumeTurnID,
	})
	resp := map[string]any{"approval": apr}
	if delivery != nil {
		resp["delivery"] = delivery
	}
	if effectError != "" {
		resp["effect_error"] = effectError
	}
	if resumeTurnID != "" {
		resp["resume_turn_id"] = resumeTurnID
	}
	writeJSON(w, http.StatusOK, resp)
}

func (a *API) emitApprovalEvent(ctx context.Context, apr contracts.Approval, kind string, payload map[string]any) {
	if a.Store == nil || apr.SessionID == "" {
		return
	}
	raw, _ := json.Marshal(payload)
	ev, err := a.Store.AppendSessionEvent(ctx, contracts.Event{
		TenantID:  apr.TenantID,
		SessionID: apr.SessionID,
		TurnID:    apr.TurnID,
		Kind:      kind,
		Data:      raw,
		At:        a.now(),
	})
	if err == nil && a.Broker != nil {
		_ = a.Broker.Publish(ctx, apr.SessionID, ev)
	}
}

func (a *API) enqueueApprovalResumeTurn(
	ctx context.Context,
	p auth.Principal,
	apr contracts.Approval,
	origTurn contracts.Turn,
	delivery *contracts.OutboxDelivery,
	effectError string,
) (string, error) {
	sess, err := a.Store.GetSession(ctx, apr.TenantID, apr.SessionID)
	if err != nil {
		return "", err
	}
	if sess.Status == contracts.SessionArchived {
		return "", errors.New("session is archived")
	}

	targetActorID := strings.TrimSpace(apr.ExecutionActorID)
	if targetActorID == "" {
		targetActorID = strings.TrimSpace(origTurn.ExecutionActorID)
	}
	if targetActorID == "" {
		if act, aerr := a.Store.GetActorBySession(ctx, apr.TenantID, apr.SessionID); aerr == nil {
			targetActorID = act.ID
		}
	}

	resumePrompt := buildApprovalResumePrompt(apr, delivery, effectError)
	turnID := "turn_" + store.NewID()[:16]
	msgID := "msg_" + store.NewID()[:16]
	turn := contracts.Turn{
		ID:               turnID,
		TenantID:         apr.TenantID,
		SessionID:        apr.SessionID,
		ActorID:          p.UserID,
		ExecutionActorID: targetActorID,
		ParentTurnID:     apr.TurnID,
		Status:           contracts.TurnQueued,
		ClientMsgID:      "apr_resume:" + apr.ID,
		ReplyTarget:      origTurn.ReplyTarget,
	}
	msg := contracts.Message{
		ID:               msgID,
		TenantID:         apr.TenantID,
		SessionID:        apr.SessionID,
		TurnID:           turnID,
		ExecutionActorID: targetActorID,
		Role:             contracts.RoleUser,
		Parts:            []contracts.Part{{Type: contracts.PartText, Text: resumePrompt}},
	}
	data, _ := json.Marshal(map[string]any{
		"turn_id":            turnID,
		"parent_turn_id":     apr.TurnID,
		"approval_id":        apr.ID,
		"actor_id":           p.UserID,
		"execution_actor_id": targetActorID,
	})
	ev := contracts.Event{
		TenantID:  apr.TenantID,
		SessionID: apr.SessionID,
		TurnID:    turnID,
		Kind:      contracts.EventTurnQueued,
		Data:      data,
	}

	ev, err = a.Store.SubmitTurn(ctx, turn, msg, ev)
	if err != nil {
		return "", err
	}
	// Persist resume_turn_id BEFORE dispatching so sandbox/manager.turnRequest
	// always sees the single-use ApprovedCall grant for Kind=="tool" approvals.
	if err := a.Store.SetApprovalResumeTurn(ctx, apr.TenantID, apr.ID, turnID); err != nil {
		return "", err
	}
	if a.Broker != nil {
		_ = a.Broker.Publish(ctx, apr.SessionID, ev)
	}
	if a.Dispatcher != nil {
		a.Dispatcher.Dispatch(apr.TenantID, apr.SessionID, turnID)
	}
	return turnID, nil
}

func buildApprovalResumePrompt(apr contracts.Approval, delivery *contracts.OutboxDelivery, effectError string) string {
	note := ""
	if strings.TrimSpace(apr.DecisionNote) != "" {
		note = fmt.Sprintf(" Note from approver: %s.", apr.DecisionNote)
	}
	if apr.Status == contracts.ApprovalRejected {
		return fmt.Sprintf(
			"[System Approval Update] Human reviewer (%s) REJECTED approval %s for tool %q.%s "+
				"Do NOT attempt to execute this tool or bypass the restriction. Inform the user clearly and suggest an alternative if appropriate.",
			apr.DecidedBy, apr.ID, apr.ToolName, note,
		)
	}
	if apr.Kind == contracts.ApprovalKindEffect {
		var sb strings.Builder
		fmt.Fprintf(&sb, "[System Approval Update] Human reviewer (%s) APPROVED approval %s for side-effect tool %q.%s ",
			apr.DecidedBy, apr.ID, apr.ToolName, note)
		if delivery != nil {
			fmt.Fprintf(&sb, "The control plane has ALREADY executed this action via transactional outbox delivery %s (status=%s, idempotency_key=%s).",
				delivery.ID, delivery.Status, delivery.IdempotencyKey)
			if len(delivery.Result) > 0 {
				fmt.Fprintf(&sb, " Result: %s.", string(delivery.Result))
			}
			if effectError != "" {
				fmt.Fprintf(&sb, " Execution error: %s.", effectError)
			}
			sb.WriteString(" Do NOT call this tool again; use the result above to complete your response to the user.")
		} else if effectError != "" {
			fmt.Fprintf(&sb, "Control-plane outbox execution reported an error: %s. Report this to the user.", effectError)
		} else {
			sb.WriteString("Continue and report to the user.")
		}
		return sb.String()
	}
	return fmt.Sprintf(
		"[System Approval Update] Human reviewer (%s) APPROVED approval %s for tool %q with exact input %s.%s "+
			"You now have a single-use grant to execute this exact tool call once. Execute it now with the exact approved input and complete the user's original request.",
		apr.DecidedBy, apr.ID, apr.ToolName, string(apr.ToolInput), note,
	)
}
