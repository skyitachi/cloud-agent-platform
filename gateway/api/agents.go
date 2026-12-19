package api

import (
	"errors"
	"net/http"
	"strings"

	"gateway/auth"
	"gateway/contracts"
	"gateway/store"
)

type agentRequest struct {
	Name            *string                  `json:"name"`
	HarnessType     *string                  `json:"harness_type"`
	Model           *string                  `json:"model"`
	SystemPrompt    *string                  `json:"system_prompt"`
	Policy          *contracts.Policy        `json:"policy"`
	RuntimeClass    *string                  `json:"runtime_class"`
	DefaultFidelity *string                  `json:"default_fidelity"`
	SandboxConfig   *contracts.SandboxConfig `json:"sandbox_config"`
}

func (a *API) createAgent(w http.ResponseWriter, r *http.Request) {
	p, ok := auth.PrincipalFrom(r.Context())
	if !ok {
		writeErr(w, http.StatusUnauthorized, "unauthorized")
		return
	}
	if !canManage(p.Role) {
		writeErr(w, http.StatusForbidden, "owner or admin required")
		return
	}
	if a.Directory == nil {
		writeErr(w, http.StatusServiceUnavailable, "directory unavailable")
		return
	}
	var req agentRequest
	if err := decodeJSON(w, r, &req); err != nil {
		writeErr(w, http.StatusBadRequest, "invalid JSON body")
		return
	}
	name := ""
	if req.Name != nil {
		name = strings.TrimSpace(*req.Name)
	}
	if name == "" {
		writeErr(w, http.StatusBadRequest, "name is required")
		return
	}
	harness := "claude-agent-sdk"
	if req.HarnessType != nil && strings.TrimSpace(*req.HarnessType) != "" {
		harness = strings.TrimSpace(*req.HarnessType)
	}
	now := a.now()
	agent := contracts.Agent{
		ID: "agent_" + store.NewID()[:16], TenantID: p.TenantID, Name: name,
		HarnessType: harness, CreatedAt: now, UpdatedAt: now,
	}
	if req.Model != nil {
		agent.Model = strings.TrimSpace(*req.Model)
	}
	if req.SystemPrompt != nil {
		agent.SystemPrompt = *req.SystemPrompt
	}
	if req.Policy != nil {
		agent.Policy = *req.Policy
	}
	if req.RuntimeClass != nil {
		agent.RuntimeClass = strings.TrimSpace(*req.RuntimeClass)
	}
	if req.DefaultFidelity != nil {
		agent.DefaultFidelity = strings.TrimSpace(*req.DefaultFidelity)
	}
	if req.SandboxConfig != nil {
		agent.SandboxConfig = *req.SandboxConfig
	}
	if err := validateAgentRuntime(a.poolRegistry(), harness, agent.RuntimeClass, agent.DefaultFidelity, agent.SandboxConfig); err != nil {
		writeErr(w, http.StatusBadRequest, err.Error())
		return
	}
	if err := a.Directory.CreateAgent(r.Context(), agent); err != nil {
		if errors.Is(err, store.ErrConflict) {
			writeErr(w, http.StatusConflict, "agent id conflict")
			return
		}
		writeErr(w, http.StatusInternalServerError, "create agent: "+err.Error())
		return
	}
	a.audit(r, p, "agent.create", agent.ID, map[string]any{
		"name": agent.Name, "harness_type": agent.HarnessType,
		"runtime_class": agent.RuntimeClass, "default_fidelity": agent.DefaultFidelity,
	})
	writeJSON(w, http.StatusCreated, map[string]any{"agent": agent})
}

func (a *API) updateAgent(w http.ResponseWriter, r *http.Request) {
	p, ok := auth.PrincipalFrom(r.Context())
	if !ok {
		writeErr(w, http.StatusUnauthorized, "unauthorized")
		return
	}
	if !canManage(p.Role) {
		writeErr(w, http.StatusForbidden, "owner or admin required")
		return
	}
	if a.Directory == nil {
		writeErr(w, http.StatusServiceUnavailable, "directory unavailable")
		return
	}
	id := r.PathValue("id")
	agent, err := a.Directory.GetAgent(r.Context(), p.TenantID, id)
	if errors.Is(err, store.ErrNotFound) {
		writeErr(w, http.StatusNotFound, "agent not found")
		return
	}
	if err != nil {
		writeErr(w, http.StatusInternalServerError, "get agent: "+err.Error())
		return
	}
	var req agentRequest
	if err := decodeJSON(w, r, &req); err != nil {
		writeErr(w, http.StatusBadRequest, "invalid JSON body")
		return
	}
	if req.Name != nil {
		if name := strings.TrimSpace(*req.Name); name != "" {
			agent.Name = name
		}
	}
	if req.HarnessType != nil && strings.TrimSpace(*req.HarnessType) != "" {
		agent.HarnessType = strings.TrimSpace(*req.HarnessType)
	}
	if req.Model != nil {
		agent.Model = strings.TrimSpace(*req.Model)
	}
	if req.SystemPrompt != nil {
		agent.SystemPrompt = *req.SystemPrompt
	}
	if req.Policy != nil {
		agent.Policy = *req.Policy
	}
	if req.RuntimeClass != nil {
		agent.RuntimeClass = strings.TrimSpace(*req.RuntimeClass)
	}
	if req.DefaultFidelity != nil {
		agent.DefaultFidelity = strings.TrimSpace(*req.DefaultFidelity)
	}
	if req.SandboxConfig != nil {
		agent.SandboxConfig = *req.SandboxConfig
	}
	if err := validateAgentRuntime(a.poolRegistry(), agent.HarnessType, agent.RuntimeClass, agent.DefaultFidelity, agent.SandboxConfig); err != nil {
		writeErr(w, http.StatusBadRequest, err.Error())
		return
	}
	if err := a.Directory.UpdateAgent(r.Context(), agent); err != nil {
		writeErr(w, http.StatusInternalServerError, "update agent: "+err.Error())
		return
	}
	if updated, err := a.Directory.GetAgent(r.Context(), p.TenantID, id); err == nil {
		agent = updated
	}
	a.audit(r, p, "agent.update", agent.ID, map[string]any{
		"name": agent.Name, "model": agent.Model, "harness_type": agent.HarnessType,
		"runtime_class": agent.RuntimeClass, "default_fidelity": agent.DefaultFidelity,
	})
	writeJSON(w, http.StatusOK, map[string]any{"agent": agent})
}

func (a *API) deleteAgent(w http.ResponseWriter, r *http.Request) {
	p, ok := auth.PrincipalFrom(r.Context())
	if !ok {
		writeErr(w, http.StatusUnauthorized, "unauthorized")
		return
	}
	if !canManage(p.Role) {
		writeErr(w, http.StatusForbidden, "owner or admin required")
		return
	}
	if a.Directory == nil {
		writeErr(w, http.StatusServiceUnavailable, "directory unavailable")
		return
	}
	id := r.PathValue("id")
	if err := a.Directory.DeleteAgent(r.Context(), p.TenantID, id); err != nil {
		if errors.Is(err, store.ErrConflict) {
			writeErr(w, http.StatusConflict, "agent is used by existing sessions")
			return
		}
		if errors.Is(err, store.ErrNotFound) {
			writeErr(w, http.StatusNotFound, "agent not found")
			return
		}
		writeErr(w, http.StatusInternalServerError, "delete agent: "+err.Error())
		return
	}
	a.audit(r, p, "agent.delete", id, nil)
	writeJSON(w, http.StatusOK, map[string]any{"status": "deleted", "agent_id": id})
}
