package api

import (
	"io"
	"net/http"
	"strings"
	"testing"

	"gateway/contracts"
	"gateway/workspace"
)

func TestSkillsCRUD(t *testing.T) {
	srv, _, _, _ := newWorkspaceTestServer(t)

	var created struct {
		Skill contracts.Skill `json:"skill"`
	}
	resp := doJSON(t, http.MethodPost, srv.URL+"/v1/skills", testKey, map[string]any{
		"name": "code-review", "description": "review checklist", "instructions_md": "v1 instructions",
	}, &created)
	if resp.StatusCode != http.StatusCreated || created.Skill.ID == "" || created.Skill.CurrentVersion != 1 {
		t.Fatalf("create skill = %d %+v", resp.StatusCode, created)
	}
	resp.Body.Close()
	id := created.Skill.ID

	// Duplicate name is rejected.
	resp = doJSON(t, http.MethodPost, srv.URL+"/v1/skills", testKey, map[string]any{"name": "code-review"}, nil)
	if resp.StatusCode != http.StatusConflict {
		t.Fatalf("duplicate skill = %d, want 409", resp.StatusCode)
	}
	resp.Body.Close()

	var list struct {
		Skills []contracts.Skill `json:"skills"`
	}
	resp = doJSON(t, http.MethodGet, srv.URL+"/v1/skills", testKey, nil, &list)
	if resp.StatusCode != http.StatusOK || len(list.Skills) != 1 {
		t.Fatalf("list skills = %d %+v", resp.StatusCode, list.Skills)
	}
	resp.Body.Close()

	var detail struct {
		Skill   contracts.Skill        `json:"skill"`
		Version contracts.SkillVersion `json:"version"`
	}
	resp = doJSON(t, http.MethodGet, srv.URL+"/v1/skills/"+id, testKey, nil, &detail)
	if resp.StatusCode != http.StatusOK || detail.Version.InstructionsMD != "v1 instructions" || detail.Version.Version != 1 {
		t.Fatalf("get skill = %d %+v", resp.StatusCode, detail)
	}
	resp.Body.Close()

	resp = doJSON(t, http.MethodPut, srv.URL+"/v1/skills/"+id, testKey, map[string]any{
		"instructions_md": "v2 instructions",
	}, &detail)
	if resp.StatusCode != http.StatusOK || detail.Skill.CurrentVersion != 2 || detail.Version.InstructionsMD != "v2 instructions" {
		t.Fatalf("update skill = %d %+v", resp.StatusCode, detail)
	}
	resp.Body.Close()

	resp = doJSON(t, http.MethodDelete, srv.URL+"/v1/skills/"+id, testKey, nil, nil)
	if resp.StatusCode != http.StatusOK {
		t.Fatalf("delete skill = %d", resp.StatusCode)
	}
	resp.Body.Close()
	resp = doJSON(t, http.MethodGet, srv.URL+"/v1/skills/"+id, testKey, nil, nil)
	if resp.StatusCode != http.StatusNotFound {
		t.Fatalf("get deleted skill = %d, want 404", resp.StatusCode)
	}
	resp.Body.Close()
}

func TestWorkspaceFork(t *testing.T) {
	srv, _, _, _ := newWorkspaceTestServer(t)

	var created struct {
		Workspace contracts.Workspace `json:"workspace"`
	}
	resp := doJSON(t, http.MethodPost, srv.URL+"/v1/workspaces", testKey,
		map[string]any{"name": "Source", "slug": "source"}, &created)
	if resp.StatusCode != http.StatusCreated {
		t.Fatalf("create workspace = %d", resp.StatusCode)
	}
	resp.Body.Close()
	srcID := created.Workspace.ID

	req, _ := http.NewRequest(http.MethodPost, srv.URL+"/v1/workspaces/"+srcID+"/files/hello.txt", strings.NewReader("hello"))
	req.Header.Set("X-API-Key", testKey)
	up, err := http.DefaultClient.Do(req)
	if err != nil || up.StatusCode != http.StatusCreated {
		t.Fatalf("upload = %v %d", err, up.StatusCode)
	}
	up.Body.Close()

	var forked struct {
		Workspace contracts.Workspace `json:"workspace"`
	}
	resp = doJSON(t, http.MethodPost, srv.URL+"/v1/workspaces/"+srcID+"/fork", testKey,
		map[string]any{"name": "Forked", "slug": "forked"}, &forked)
	if resp.StatusCode != http.StatusCreated || forked.Workspace.ID == "" || forked.Workspace.ID == srcID || forked.Workspace.CurrentVersion != 1 {
		t.Fatalf("fork workspace = %d %+v", resp.StatusCode, forked)
	}
	resp.Body.Close()
	dstID := forked.Workspace.ID

	var files struct {
		Entries []workspace.Entry `json:"entries"`
	}
	resp = doJSON(t, http.MethodGet, srv.URL+"/v1/workspaces/"+dstID+"/files", testKey, nil, &files)
	if resp.StatusCode != http.StatusOK {
		t.Fatalf("list fork files = %d", resp.StatusCode)
	}
	resp.Body.Close()
	found := false
	for _, e := range files.Entries {
		if e.Path == "hello.txt" {
			found = true
		}
	}
	if !found {
		t.Fatalf("fork missing hello.txt: %+v", files.Entries)
	}

	// Mutating the fork does not change the source manifest.
	req, _ = http.NewRequest(http.MethodPost, srv.URL+"/v1/workspaces/"+dstID+"/files/only-fork.txt", strings.NewReader("fork"))
	req.Header.Set("X-API-Key", testKey)
	up, err = http.DefaultClient.Do(req)
	if err != nil || up.StatusCode != http.StatusCreated {
		t.Fatalf("upload fork = %v %d", err, up.StatusCode)
	}
	up.Body.Close()

	resp = doJSON(t, http.MethodGet, srv.URL+"/v1/workspaces/"+srcID+"/files/only-fork.txt", testKey, nil, nil)
	if resp.StatusCode != http.StatusNotFound {
		body, _ := io.ReadAll(resp.Body)
		t.Fatalf("source visibility after fork write = %d %s", resp.StatusCode, body)
	}
	resp.Body.Close()
}
