package api

import (
	"net/http"
	"testing"

	"gateway/contracts"
)

func TestAgentCRUD(t *testing.T) {
	srv, _, _, _ := newWorkspaceTestServer(t)

	var created struct {
		Agent contracts.Agent `json:"agent"`
	}
	resp := doJSON(t, http.MethodPost, srv.URL+"/v1/agents", testKey, map[string]any{
		"name":          "Coder",
		"harness_type":  "claude-agent-sdk",
		"model":         "model-x",
		"system_prompt": "be brief",
		"policy":        map[string]any{"allowed_tools": []string{"Read", "Bash"}},
	}, &created)
	if resp.StatusCode != http.StatusCreated || created.Agent.ID == "" ||
		created.Agent.Model != "model-x" || created.Agent.SystemPrompt != "be brief" ||
		len(created.Agent.Policy.AllowedTools) != 2 {
		t.Fatalf("create agent = %d %+v", resp.StatusCode, created)
	}
	resp.Body.Close()
	id := created.Agent.ID

	var updated struct {
		Agent contracts.Agent `json:"agent"`
	}
	resp = doJSON(t, http.MethodPatch, srv.URL+"/v1/agents/"+id, testKey, map[string]any{
		"model":         "model-y",
		"system_prompt": "be very brief",
	}, &updated)
	if resp.StatusCode != http.StatusOK || updated.Agent.Model != "model-y" ||
		updated.Agent.SystemPrompt != "be very brief" || updated.Agent.Name != "Coder" {
		t.Fatalf("update agent = %d %+v", resp.StatusCode, updated)
	}
	resp.Body.Close()

	var list struct {
		Agents []contracts.Agent `json:"agents"`
	}
	resp = doJSON(t, http.MethodGet, srv.URL+"/v1/agents", testKey, nil, &list)
	if resp.StatusCode != http.StatusOK {
		t.Fatalf("list agents = %d", resp.StatusCode)
	}
	resp.Body.Close()
	found := false
	for _, a := range list.Agents {
		if a.ID == id && a.Model == "model-y" {
			found = true
		}
	}
	if !found {
		t.Fatalf("agent list missing updated agent: %+v", list.Agents)
	}

	resp = doJSON(t, http.MethodDelete, srv.URL+"/v1/agents/"+id, testKey, nil, nil)
	if resp.StatusCode != http.StatusOK {
		t.Fatalf("delete agent = %d", resp.StatusCode)
	}
	resp.Body.Close()
	resp = doJSON(t, http.MethodPatch, srv.URL+"/v1/agents/"+id, testKey, map[string]any{"model": "z"}, nil)
	if resp.StatusCode != http.StatusNotFound {
		t.Fatalf("patch deleted agent = %d, want 404", resp.StatusCode)
	}
	resp.Body.Close()
}
