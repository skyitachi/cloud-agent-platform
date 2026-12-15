package api

import (
	"encoding/json"
	"log"
	"net/http"
	"strconv"

	"gateway/auth"
	"gateway/contracts"
)

func (a *API) audit(r *http.Request, p auth.Principal, action, target string, detail any) {
	if a.Store == nil {
		return
	}
	raw := ""
	if detail != nil {
		if b, err := json.Marshal(detail); err == nil {
			raw = string(b)
		}
	}
	if err := a.Store.AppendAudit(r.Context(), contracts.AuditEntry{
		TenantID: p.TenantID, ActorID: p.UserID,
		Action: action, Target: target, Detail: raw,
	}); err != nil {
		log.Printf("[audit] %s %s: %v", action, target, err)
	}
}

func (a *API) listAudit(w http.ResponseWriter, r *http.Request) {
	p, ok := auth.PrincipalFrom(r.Context())
	if !ok {
		writeErr(w, http.StatusUnauthorized, "unauthorized")
		return
	}
	if !canManage(p.Role) {
		writeErr(w, http.StatusForbidden, "owner or admin required")
		return
	}
	limit := 100
	if raw := r.URL.Query().Get("limit"); raw != "" {
		if n, err := strconv.Atoi(raw); err == nil && n > 0 && n <= 500 {
			limit = n
		}
	}
	entries, err := a.Store.ListAudit(r.Context(), p.TenantID, limit)
	if err != nil {
		writeErr(w, http.StatusInternalServerError, "list audit: "+err.Error())
		return
	}
	if entries == nil {
		entries = []contracts.AuditEntry{}
	}
	writeJSON(w, http.StatusOK, map[string]any{"entries": entries})
}
