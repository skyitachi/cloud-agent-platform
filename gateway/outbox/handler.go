package outbox

import (
	"context"
	"crypto/sha256"
	"encoding/hex"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"net/http"
	"strings"
	"time"

	"gateway/contracts"
	"gateway/llmproxy"
	"gateway/store"
)

// InternalHandler exposes the control-plane side-effect gateway to sandboxed
// agents:
//   - POST /internal/effects : direct JSON invocation for any harness
//   - POST /internal/mcp     : Streamable-HTTP JSON-RPC 2.0 MCP server wired into
//                              Claude Agent SDK via options.mcpServers
//
// All callers must present a per-turn ScopeEffects bearer token.
type InternalHandler struct {
	Engine *Engine
	Store  store.Store
	Issuer *llmproxy.Issuer
}

func (h *InternalHandler) Handler() http.Handler {
	mux := http.NewServeMux()
	mux.HandleFunc("POST /internal/effects", h.handleEffect)
	mux.HandleFunc("POST /internal/mcp", h.handleMCP)
	mux.HandleFunc("POST /internal/approvals", h.handleCreateApproval)
	return mux
}

func (h *InternalHandler) authenticate(r *http.Request) (llmproxy.Claims, error) {
	if h.Issuer == nil {
		return llmproxy.Claims{}, errors.New("token issuer not configured")
	}
	hdr := strings.TrimSpace(r.Header.Get("Authorization"))
	if !strings.HasPrefix(hdr, "Bearer ") {
		return llmproxy.Claims{}, errors.New("missing bearer token")
	}
	claims, err := h.Issuer.Validate(strings.TrimSpace(strings.TrimPrefix(hdr, "Bearer ")))
	if err != nil {
		return llmproxy.Claims{}, err
	}
	if claims.Scope != llmproxy.ScopeEffects {
		return llmproxy.Claims{}, errors.New("invalid token scope")
	}
	return claims, nil
}

type effectRequest struct {
	Tool           string                  `json:"tool"`
	IdempotencyKey string                  `json:"idempotency_key,omitempty"`
	UnknownPolicy  contracts.UnknownPolicy `json:"unknown_policy,omitempty"`
	Arguments      json.RawMessage         `json:"arguments"`
}

func (h *InternalHandler) handleEffect(w http.ResponseWriter, r *http.Request) {
	claims, err := h.authenticate(r)
	if err != nil {
		writeJSON(w, http.StatusUnauthorized, map[string]any{"error": err.Error()})
		return
	}
	body, err := io.ReadAll(io.LimitReader(r.Body, 2<<20))
	if err != nil {
		writeJSON(w, http.StatusBadRequest, map[string]any{"error": "read body: " + err.Error()})
		return
	}
	var req effectRequest
	if err := json.Unmarshal(body, &req); err != nil {
		writeJSON(w, http.StatusBadRequest, map[string]any{"error": "invalid JSON body"})
		return
	}
	delivery, statusCode, execErr := h.invokeTool(r.Context(), claims, req.Tool, req.IdempotencyKey, req.UnknownPolicy, req.Arguments)
	if execErr != nil {
		writeJSON(w, statusCode, map[string]any{
			"error":    execErr.Error(),
			"delivery": delivery,
		})
		return
	}
	writeJSON(w, http.StatusOK, map[string]any{
		"ok":       true,
		"delivery": delivery,
	})
}

func (h *InternalHandler) invokeTool(
	ctx context.Context,
	claims llmproxy.Claims,
	toolName string,
	callerKey string,
	overridePolicy contracts.UnknownPolicy,
	args json.RawMessage,
) (contracts.OutboxDelivery, int, error) {
	if h.Engine == nil {
		return contracts.OutboxDelivery{}, http.StatusInternalServerError, errors.New("outbox engine not configured")
	}
	tool, ok := h.Engine.LookupTool(strings.TrimSpace(toolName))
	if !ok {
		return contracts.OutboxDelivery{}, http.StatusNotFound, fmt.Errorf("unknown side-effect tool %q", toolName)
	}
	if err := h.enforcePolicy(ctx, claims, tool.Name); err != nil {
		return contracts.OutboxDelivery{}, http.StatusForbidden, err
	}

	if len(args) == 0 {
		args = json.RawMessage(`{}`)
	}
	// Extract optional idempotency_key from tool arguments if caller didn't pass one explicitly.
	if strings.TrimSpace(callerKey) == "" {
		var argMap map[string]any
		if json.Unmarshal(args, &argMap) == nil {
			if k, ok := argMap["idempotency_key"].(string); ok {
				callerKey = strings.TrimSpace(k)
			}
		}
	}
	idemKey := deriveEffectIdempotencyKey(claims.TurnID, tool.Name, callerKey, args)
	policy := tool.UnknownPolicy
	if overridePolicy != "" {
		policy = overridePolicy
	}

	delivery, err := h.Engine.ExecuteSync(ctx, contracts.OutboxDelivery{
		TenantID:       claims.TenantID,
		SessionID:      claims.SessionID,
		TurnID:         claims.TurnID,
		Channel:        tool.Channel,
		IdempotencyKey: idemKey,
		Operation:      tool.Operation,
		UnknownPolicy:  policy,
		Payload:        args,
	})
	h.recordAudit(ctx, claims, tool.Name, delivery, err)
	if err != nil {
		code := http.StatusBadGateway
		switch {
		case errors.Is(err, ErrNeedsHuman):
			code = http.StatusConflict
		case errors.Is(err, ErrInFlight):
			code = http.StatusConflict
		case errors.Is(err, ErrFailed):
			code = http.StatusUnprocessableEntity
		}
		return delivery, code, err
	}
	return delivery, http.StatusOK, nil
}

func (h *InternalHandler) enforcePolicy(ctx context.Context, claims llmproxy.Claims, toolName string) error {
	if h.Store == nil || claims.SessionID == "" {
		return nil
	}
	sess, err := h.Store.GetSession(ctx, claims.TenantID, claims.SessionID)
	if err != nil || sess.AgentID == "" {
		return nil
	}
	agent, err := h.Store.GetAgent(ctx, claims.TenantID, sess.AgentID)
	if err != nil {
		return nil
	}
	for _, req := range agent.Policy.ApprovalRequired {
		if matchesToolPattern(req, toolName) || matchesToolPattern(req, "mcp__platform_effects__"+toolName) {
			return fmt.Errorf("tool %q requires explicit human approval before execution", toolName)
		}
	}
	if len(agent.Policy.AllowedTools) > 0 {
		allowed := false
		for _, pat := range agent.Policy.AllowedTools {
			if matchesToolPattern(pat, toolName) || matchesToolPattern(pat, "mcp__platform_effects__"+toolName) {
				allowed = true
				break
			}
		}
		if !allowed {
			return fmt.Errorf("tool %q is not in agent allowed_tools policy", toolName)
		}
	}
	return nil
}

func matchesToolPattern(pattern, toolName string) bool {
	p := strings.TrimSpace(pattern)
	if p == "" {
		return false
	}
	if p == "*" || p == toolName {
		return true
	}
	if strings.HasSuffix(p, "*") {
		return strings.HasPrefix(toolName, strings.TrimSuffix(p, "*"))
	}
	return false
}

func deriveEffectIdempotencyKey(turnID, toolName, callerKey string, args json.RawMessage) string {
	if k := strings.TrimSpace(callerKey); k != "" {
		return fmt.Sprintf("effect:%s:%s:%s", turnID, toolName, k)
	}
	sum := sha256.Sum256(args)
	return fmt.Sprintf("effect:%s:%s:%s", turnID, toolName, hex.EncodeToString(sum[:12]))
}

func (h *InternalHandler) recordAudit(ctx context.Context, claims llmproxy.Claims, toolName string, d contracts.OutboxDelivery, execErr error) {
	if h.Store == nil {
		return
	}
	detail := map[string]any{
		"tool":            toolName,
		"delivery_id":     d.ID,
		"channel":         d.Channel,
		"operation":       d.Operation,
		"idempotency_key": d.IdempotencyKey,
		"status":          string(d.Status),
		"turn_id":         claims.TurnID,
	}
	if execErr != nil {
		detail["error"] = execErr.Error()
	}
	raw, _ := json.Marshal(detail)
	_ = h.Store.AppendAudit(ctx, contracts.AuditEntry{
		ID:        "aud_" + store.NewID()[:16],
		TenantID:  claims.TenantID,
		ActorID:   claims.TurnID,
		Action:    "outbox.effect",
		Target:    d.ID,
		Detail:    string(raw),
		CreatedAt: time.Now().UTC(),
	})
}

/* ---------------- Streamable-HTTP JSON-RPC 2.0 MCP Server ---------------- */

type rpcRequest struct {
	JSONRPC string          `json:"jsonrpc"`
	ID      json.RawMessage `json:"id,omitempty"`
	Method  string          `json:"method"`
	Params  json.RawMessage `json:"params,omitempty"`
}

type rpcError struct {
	Code    int    `json:"code"`
	Message string `json:"message"`
}

type rpcResponse struct {
	JSONRPC string          `json:"jsonrpc"`
	ID      json.RawMessage `json:"id,omitempty"`
	Result  any             `json:"result,omitempty"`
	Error   *rpcError       `json:"error,omitempty"`
}

func (h *InternalHandler) handleMCP(w http.ResponseWriter, r *http.Request) {
	claims, err := h.authenticate(r)
	if err != nil {
		writeJSON(w, http.StatusUnauthorized, map[string]any{"error": err.Error()})
		return
	}
	body, err := io.ReadAll(io.LimitReader(r.Body, 2<<20))
	if err != nil {
		writeJSON(w, http.StatusBadRequest, rpcResponse{JSONRPC: "2.0", Error: &rpcError{Code: -32700, Message: "read error"}})
		return
	}
	var req rpcRequest
	if err := json.Unmarshal(body, &req); err != nil {
		writeJSON(w, http.StatusBadRequest, rpcResponse{JSONRPC: "2.0", Error: &rpcError{Code: -32700, Message: "parse error"}})
		return
	}

	switch req.Method {
	case "initialize":
		writeJSON(w, http.StatusOK, rpcResponse{
			JSONRPC: "2.0",
			ID:      req.ID,
			Result: map[string]any{
				"protocolVersion": "2025-03-26",
				"capabilities":    map[string]any{"tools": map[string]any{}},
				"serverInfo":      map[string]any{"name": "platform-effects-outbox", "version": "1.0.0"},
			},
		})
	case "notifications/initialized", "ping":
		if len(req.ID) == 0 {
			w.WriteHeader(http.StatusAccepted)
			return
		}
		writeJSON(w, http.StatusOK, rpcResponse{JSONRPC: "2.0", ID: req.ID, Result: map[string]any{}})
	case "tools/list":
		specs := h.Engine.ListTools()
		tools := make([]map[string]any, 0, len(specs))
		for _, s := range specs {
			var schema any
			_ = json.Unmarshal(s.InputSchema, &schema)
			tools = append(tools, map[string]any{
				"name":        s.Name,
				"description": s.Description,
				"inputSchema": schema,
			})
		}
		writeJSON(w, http.StatusOK, rpcResponse{
			JSONRPC: "2.0",
			ID:      req.ID,
			Result:  map[string]any{"tools": tools},
		})
	case "tools/call":
		var params struct {
			Name      string          `json:"name"`
			Arguments json.RawMessage `json:"arguments"`
		}
		if err := json.Unmarshal(req.Params, &params); err != nil || strings.TrimSpace(params.Name) == "" {
			writeJSON(w, http.StatusOK, rpcResponse{
				JSONRPC: "2.0",
				ID:      req.ID,
				Error:   &rpcError{Code: -32602, Message: "invalid tools/call params"},
			})
			return
		}
		delivery, _, execErr := h.invokeTool(r.Context(), claims, params.Name, "", "", params.Arguments)
		outPayload := map[string]any{
			"delivery_id":     delivery.ID,
			"status":          delivery.Status,
			"idempotency_key": delivery.IdempotencyKey,
		}
		if len(delivery.Result) > 0 {
			outPayload["result"] = json.RawMessage(delivery.Result)
		}
		if execErr != nil {
			outPayload["error"] = execErr.Error()
		}
		text, _ := json.Marshal(outPayload)
		writeJSON(w, http.StatusOK, rpcResponse{
			JSONRPC: "2.0",
			ID:      req.ID,
			Result: map[string]any{
				"isError": execErr != nil,
				"content": []map[string]any{{"type": "text", "text": string(text)}},
			},
		})
	default:
		writeJSON(w, http.StatusOK, rpcResponse{
			JSONRPC: "2.0",
			ID:      req.ID,
			Error:   &rpcError{Code: -32601, Message: "method not found: " + req.Method},
		})
	}
}

func (h *InternalHandler) handleCreateApproval(w http.ResponseWriter, r *http.Request) {
	claims, err := h.authenticate(r)
	if err != nil {
		writeJSON(w, http.StatusUnauthorized, map[string]any{"error": err.Error()})
		return
	}
	if h.Store == nil {
		writeJSON(w, http.StatusInternalServerError, map[string]any{"error": "store not configured"})
		return
	}
	body, err := io.ReadAll(io.LimitReader(r.Body, 1<<20))
	if err != nil {
		writeJSON(w, http.StatusBadRequest, map[string]any{"error": "read body: " + err.Error()})
		return
	}
	var req struct {
		ToolUseID string                 `json:"tool_use_id"`
		ToolName  string                 `json:"tool_name"`
		ToolInput json.RawMessage        `json:"tool_input"`
		Rule      string                 `json:"rule"`
		Kind      contracts.ApprovalKind `json:"kind"`
		Reason    string                 `json:"reason"`
	}
	if err := json.Unmarshal(body, &req); err != nil {
		writeJSON(w, http.StatusBadRequest, map[string]any{"error": "invalid JSON body"})
		return
	}
	toolName := strings.TrimSpace(req.ToolName)
	if toolName == "" {
		writeJSON(w, http.StatusBadRequest, map[string]any{"error": "tool_name is required"})
		return
	}
	kind := req.Kind
	if kind == "" {
		if strings.HasPrefix(toolName, "mcp__platform_effects__") {
			kind = contracts.ApprovalKindEffect
		} else {
			kind = contracts.ApprovalKindTool
		}
	}
	if kind != contracts.ApprovalKindTool && kind != contracts.ApprovalKindEffect {
		writeJSON(w, http.StatusBadRequest, map[string]any{"error": "invalid approval kind"})
		return
	}
	if kind == contracts.ApprovalKindEffect {
		toolName = strings.TrimPrefix(toolName, "mcp__platform_effects__")
	}

	var execActorID string
	if turn, terr := h.Store.GetTurn(r.Context(), claims.TenantID, claims.TurnID); terr == nil {
		execActorID = turn.ExecutionActorID
	}

	stored, err := h.Store.CreateApproval(r.Context(), contracts.Approval{
		TenantID:         claims.TenantID,
		SessionID:        claims.SessionID,
		TurnID:           claims.TurnID,
		ExecutionActorID: execActorID,
		ToolUseID:        strings.TrimSpace(req.ToolUseID),
		ToolName:         toolName,
		ToolInput:        req.ToolInput,
		Rule:             strings.TrimSpace(req.Rule),
		Kind:             kind,
		Reason:           strings.TrimSpace(req.Reason),
		Status:           contracts.ApprovalPending,
	})
	if err != nil {
		writeJSON(w, http.StatusInternalServerError, map[string]any{"error": "create approval: " + err.Error()})
		return
	}

	rawDetail, _ := json.Marshal(map[string]any{
		"approval_id": stored.ID,
		"turn_id":     stored.TurnID,
		"tool_name":   stored.ToolName,
		"rule":        stored.Rule,
		"kind":        stored.Kind,
	})
	_ = h.Store.AppendAudit(r.Context(), contracts.AuditEntry{
		ID:        "aud_" + store.NewID()[:16],
		TenantID:  claims.TenantID,
		ActorID:   claims.TurnID,
		Action:    "approval.request",
		Target:    stored.ID,
		Detail:    string(rawDetail),
		CreatedAt: time.Now().UTC(),
	})

	writeJSON(w, http.StatusCreated, map[string]any{
		"approval_id": stored.ID,
		"approval":    stored,
	})
}

func writeJSON(w http.ResponseWriter, code int, v any) {
	w.Header().Set("Content-Type", "application/json")
	w.WriteHeader(code)
	_ = json.NewEncoder(w).Encode(v)
}
