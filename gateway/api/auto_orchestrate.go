package api

import (
	"bytes"
	"context"
	"encoding/json"
	"log"
	"net/http"
	"strconv"
	"strings"
	"time"
	"unicode/utf8"

	"gateway/contracts"
	"gateway/planner"
)

// autoTurn handles POST /v1/sessions/{id}/auto-turns. Explicit commands
// (/parallel, /orchestrate) are handled deterministically; otherwise the
// configured planner decides between a single primary-actor turn and a
// multi-actor orchestration.
func (a *API) autoTurn(w http.ResponseWriter, r *http.Request) {
	p, sess, _, ok := a.sessionAccess(w, r, r.PathValue("id"), accessWrite)
	if !ok {
		return
	}
	if sess.Status == contracts.SessionArchived {
		writeErr(w, http.StatusConflict, "session is archived")
		return
	}
	var req contracts.AutoTurnRequest
	if err := decodeJSON(w, r, &req); err != nil {
		writeErr(w, http.StatusBadRequest, "invalid JSON body")
		return
	}
	if len(req.Message.Parts) == 0 {
		writeErr(w, http.StatusBadRequest, "message.parts is required")
		return
	}
	text := autoMessageText(req.Message)

	var plan planner.Plan
	if parsed, isCmd, err := planner.ParseExplicitCommand(text); isCmd {
		if err != nil {
			writeErr(w, http.StatusBadRequest, err.Error())
			return
		}
		plan = parsed
	} else if a.AutoPlanner != nil && strings.TrimSpace(text) != "" {
		timeout := a.AutoPlannerTimeout
		if timeout <= 0 {
			timeout = 20 * time.Second
		}
		pctx, cancel := context.WithTimeout(r.Context(), timeout)
		proposed, perr := a.AutoPlanner.Plan(pctx, planner.Input{
			Message:      text,
			SessionTitle: sess.Title,
			AgentID:      sess.AgentID,
		})
		cancel()
		if perr != nil {
			log.Printf("[auto-orchestrate] planner failed, falling back to single turn: %v", perr)
		} else {
			plan = proposed
		}
	}

	if plan.Orchestrate {
		if specs, usable := autoOrchestrationSpecs(plan); usable {
			parentID := ""
			if primary, err := a.Store.GetActorBySession(r.Context(), p.TenantID, sess.ID); err == nil {
				parentID = primary.ID
			}
			title := strings.TrimSpace(plan.Title)
			if title == "" {
				title = autoTitle(text)
			}
			source := "auto_planner"
			if strings.HasPrefix(plan.Reason, "explicit ") {
				source = "explicit_command"
			}
			meta, _ := json.Marshal(map[string]any{
				"source": source,
				"reason": plan.Reason,
			})
			orchReq := contracts.CreateOrchestrationRequest{
				SessionID:     sess.ID,
				ParentActorID: parentID,
				Title:         title,
				Metadata:      meta,
				Tasks:         specs,
			}
			cap := &captureResponse{}
			a.createOrchestrationFor(cap, r, p, orchReq, &sess)
			code := cap.code
			if code == 0 {
				code = http.StatusOK
			}
			if code < 200 || code >= 300 {
				msg := captureErrorMessage(cap.body.Bytes())
				if msg == "" {
					msg = "create orchestration failed"
				}
				writeErr(w, code, msg)
				return
			}
			var payload struct {
				Orchestration contracts.ActorOrchestration `json:"orchestration"`
			}
			if err := json.Unmarshal(cap.body.Bytes(), &payload); err != nil {
				writeErr(w, http.StatusInternalServerError, "decode orchestration: "+err.Error())
				return
			}
			orch := payload.Orchestration
			a.audit(r, p, "turn.auto_orchestrate", orch.ID, map[string]any{
				"orchestration_id": orch.ID,
				"session_id":       sess.ID,
				"task_count":       len(orch.Tasks),
				"source":           source,
				"reason":           plan.Reason,
			})
			writeJSON(w, http.StatusAccepted, contracts.AutoTurnResponse{
				Mode:          contracts.AutoTurnModeOrchestration,
				Reason:        plan.Reason,
				Orchestration: &orch,
			})
			return
		}
		log.Printf("[auto-orchestrate] planner returned unusable task count (%d); falling back to single turn", len(plan.Tasks))
	}

	sub, err := a.submitTurnCore(r, p, sess, contracts.SubmitTurnRequest{
		ClientMsgID: req.ClientMsgID,
		Message:     req.Message,
	})
	if err != nil {
		writeAPIError(w, err)
		return
	}
	writeJSON(w, http.StatusAccepted, contracts.AutoTurnResponse{
		Mode:    contracts.AutoTurnModeSingle,
		Reason:  plan.Reason,
		TurnID:  sub.TurnID,
		ActorID: sub.ActorID,
		Status:  sub.Status,
		Seq:     sub.Seq,
	})
}

func autoMessageText(msg contracts.Message) string {
	var b strings.Builder
	for _, part := range msg.Parts {
		if part.Type == contracts.PartText {
			b.WriteString(part.Text)
		}
	}
	return b.String()
}

func autoOrchestrationSpecs(plan planner.Plan) ([]contracts.OrchestrationTaskSpec, bool) {
	if len(plan.Tasks) < 2 || len(plan.Tasks) > 20 {
		return nil, false
	}
	specs := make([]contracts.OrchestrationTaskSpec, 0, len(plan.Tasks))
	for i, t := range plan.Tasks {
		prompt := strings.TrimSpace(t.Prompt)
		if prompt == "" {
			return nil, false
		}
		name := strings.TrimSpace(t.Name)
		if name == "" {
			name = "task-" + strconv.Itoa(i+1)
		}
		role := strings.TrimSpace(t.Role)
		if role == "" {
			role = "worker"
		}
		fork := true
		if t.ForkWorkspace != nil {
			fork = *t.ForkWorkspace
		}
		specs = append(specs, contracts.OrchestrationTaskSpec{
			Name:          name,
			Role:          role,
			Prompt:        prompt,
			ForkWorkspace: fork,
		})
	}
	return specs, true
}

func autoTitle(text string) string {
	line := strings.TrimSpace(strings.Split(strings.TrimSpace(text), "\n")[0])
	if line == "" {
		return "并行任务"
	}
	if utf8.RuneCountInString(line) > 36 {
		r := []rune(line)
		return string(r[:36]) + "…"
	}
	return line
}

func captureErrorMessage(body []byte) string {
	var payload struct {
		Error string `json:"error"`
	}
	if err := json.Unmarshal(body, &payload); err == nil && payload.Error != "" {
		return payload.Error
	}
	return strings.TrimSpace(string(body))
}

// captureResponse is an http.ResponseWriter used to delegate to an existing
// handler that writes its response directly while keeping the result internal.
type captureResponse struct {
	header http.Header
	code   int
	body   bytes.Buffer
}

func (c *captureResponse) Header() http.Header {
	if c.header == nil {
		c.header = make(http.Header)
	}
	return c.header
}

func (c *captureResponse) WriteHeader(code int) {
	c.code = code
}

func (c *captureResponse) Write(p []byte) (int, error) {
	if c.code == 0 {
		c.code = http.StatusOK
	}
	return c.body.Write(p)
}
