package api

import (
	"errors"
	"net/http"
	"strings"

	"gateway/auth"
	"gateway/contracts"
	"gateway/store"
)

type skillRequest struct {
	Name           string                `json:"name"`
	Description    string                `json:"description"`
	InstructionsMD string                `json:"instructions_md"`
	Files          []contracts.SkillFile `json:"files"`
}

func (a *API) canManageSkill(p auth.Principal, s contracts.Skill) bool {
	return canManage(p.Role) || (s.CreatedBy != "" && s.CreatedBy == p.UserID)
}

func (a *API) listSkills(w http.ResponseWriter, r *http.Request) {
	p, ok := auth.PrincipalFrom(r.Context())
	if !ok {
		writeErr(w, http.StatusUnauthorized, "unauthorized")
		return
	}
	skills, err := a.Store.ListSkills(r.Context(), p.TenantID)
	if err != nil {
		writeErr(w, http.StatusInternalServerError, "list skills: "+err.Error())
		return
	}
	if skills == nil {
		skills = []contracts.Skill{}
	}
	writeJSON(w, http.StatusOK, map[string]any{"skills": skills})
}

func (a *API) createSkill(w http.ResponseWriter, r *http.Request) {
	p, ok := auth.PrincipalFrom(r.Context())
	if !ok {
		writeErr(w, http.StatusUnauthorized, "unauthorized")
		return
	}
	if !canWrite(p.Role) {
		writeErr(w, http.StatusForbidden, "read-only role")
		return
	}
	var req skillRequest
	if err := decodeJSON(w, r, &req); err != nil {
		writeErr(w, http.StatusBadRequest, "invalid JSON body")
		return
	}
	name := strings.TrimSpace(req.Name)
	if name == "" {
		writeErr(w, http.StatusBadRequest, "name is required")
		return
	}
	skill := contracts.Skill{
		ID:          "sk_" + store.NewID()[:16],
		TenantID:    p.TenantID,
		Name:        name,
		Description: strings.TrimSpace(req.Description),
		CreatedBy:   p.UserID,
	}
	version := contracts.SkillVersion{
		ID:             "skv_" + store.NewID()[:16],
		InstructionsMD: req.InstructionsMD,
		Files:          req.Files,
	}
	if err := a.Store.CreateSkill(r.Context(), skill, version); err != nil {
		if errors.Is(err, store.ErrConflict) {
			writeErr(w, http.StatusConflict, "skill name already exists")
			return
		}
		writeErr(w, http.StatusInternalServerError, "create skill: "+err.Error())
		return
	}
	created, err := a.Store.GetSkill(r.Context(), p.TenantID, skill.ID)
	if err != nil {
		writeErr(w, http.StatusInternalServerError, "get skill: "+err.Error())
		return
	}
	a.audit(r, p, "skill.create", created.ID, map[string]any{"name": created.Name})
	writeJSON(w, http.StatusCreated, map[string]any{"skill": created})
}

func (a *API) getSkill(w http.ResponseWriter, r *http.Request) {
	p, ok := auth.PrincipalFrom(r.Context())
	if !ok {
		writeErr(w, http.StatusUnauthorized, "unauthorized")
		return
	}
	skill, err := a.Store.GetSkill(r.Context(), p.TenantID, r.PathValue("id"))
	if errors.Is(err, store.ErrNotFound) {
		writeErr(w, http.StatusNotFound, "skill not found")
		return
	}
	if err != nil {
		writeErr(w, http.StatusInternalServerError, "get skill: "+err.Error())
		return
	}
	version, err := a.Store.GetSkillVersion(r.Context(), p.TenantID, skill.ID, skill.CurrentVersion)
	if err != nil && !errors.Is(err, store.ErrNotFound) {
		writeErr(w, http.StatusInternalServerError, "get skill version: "+err.Error())
		return
	}
	writeJSON(w, http.StatusOK, map[string]any{"skill": skill, "version": version})
}

func (a *API) updateSkill(w http.ResponseWriter, r *http.Request) {
	p, ok := auth.PrincipalFrom(r.Context())
	if !ok {
		writeErr(w, http.StatusUnauthorized, "unauthorized")
		return
	}
	if !canWrite(p.Role) {
		writeErr(w, http.StatusForbidden, "read-only role")
		return
	}
	skill, err := a.Store.GetSkill(r.Context(), p.TenantID, r.PathValue("id"))
	if errors.Is(err, store.ErrNotFound) {
		writeErr(w, http.StatusNotFound, "skill not found")
		return
	}
	if err != nil {
		writeErr(w, http.StatusInternalServerError, "get skill: "+err.Error())
		return
	}
	if !a.canManageSkill(p, skill) {
		writeErr(w, http.StatusForbidden, "only the owner, admin or skill creator can edit")
		return
	}
	var req skillRequest
	if err := decodeJSON(w, r, &req); err != nil {
		writeErr(w, http.StatusBadRequest, "invalid JSON body")
		return
	}
	desc := strings.TrimSpace(req.Description)
	if desc == "" {
		desc = skill.Description
	}
	version := contracts.SkillVersion{
		ID:             "skv_" + store.NewID()[:16],
		InstructionsMD: req.InstructionsMD,
		Files:          req.Files,
	}
	updated, err := a.Store.AddSkillVersion(r.Context(), p.TenantID, skill.ID, desc, version)
	if err != nil {
		if errors.Is(err, store.ErrNotFound) {
			writeErr(w, http.StatusNotFound, "skill not found")
			return
		}
		writeErr(w, http.StatusInternalServerError, "update skill: "+err.Error())
		return
	}
	curVer, _ := a.Store.GetSkillVersion(r.Context(), p.TenantID, updated.ID, updated.CurrentVersion)
	a.audit(r, p, "skill.update", updated.ID, map[string]any{"version": updated.CurrentVersion})
	writeJSON(w, http.StatusOK, map[string]any{"skill": updated, "version": curVer})
}

func (a *API) deleteSkill(w http.ResponseWriter, r *http.Request) {
	p, ok := auth.PrincipalFrom(r.Context())
	if !ok {
		writeErr(w, http.StatusUnauthorized, "unauthorized")
		return
	}
	if !canWrite(p.Role) {
		writeErr(w, http.StatusForbidden, "read-only role")
		return
	}
	skill, err := a.Store.GetSkill(r.Context(), p.TenantID, r.PathValue("id"))
	if errors.Is(err, store.ErrNotFound) {
		writeErr(w, http.StatusNotFound, "skill not found")
		return
	}
	if err != nil {
		writeErr(w, http.StatusInternalServerError, "get skill: "+err.Error())
		return
	}
	if !a.canManageSkill(p, skill) {
		writeErr(w, http.StatusForbidden, "only the owner, admin or skill creator can delete")
		return
	}
	if err := a.Store.DeleteSkill(r.Context(), p.TenantID, skill.ID); err != nil {
		writeErr(w, http.StatusInternalServerError, "delete skill: "+err.Error())
		return
	}
	a.audit(r, p, "skill.delete", skill.ID, nil)
	writeJSON(w, http.StatusOK, map[string]any{"status": "deleted", "skill_id": skill.ID})
}
