package api

import (
	"errors"
	"net/http"
	"strconv"
	"strings"

	"gateway/auth"
	"gateway/contracts"
	"gateway/store"
)

func (a *API) listOutbox(w http.ResponseWriter, r *http.Request) {
	p, ok := auth.PrincipalFrom(r.Context())
	if !ok {
		writeErr(w, http.StatusUnauthorized, "unauthorized")
		return
	}
	if turnID := strings.TrimSpace(r.URL.Query().Get("turn_id")); turnID != "" {
		list, err := a.Store.ListOutboxByTurn(r.Context(), p.TenantID, turnID)
		if err != nil {
			writeErr(w, http.StatusInternalServerError, "list outbox: "+err.Error())
			return
		}
		if list == nil {
			list = []contracts.OutboxDelivery{}
		}
		writeJSON(w, http.StatusOK, map[string]any{"deliveries": list})
		return
	}
	status := contracts.OutboxStatus(strings.TrimSpace(r.URL.Query().Get("status")))
	limit := 50
	if raw := strings.TrimSpace(r.URL.Query().Get("limit")); raw != "" {
		if n, err := strconv.Atoi(raw); err == nil && n > 0 && n <= 200 {
			limit = n
		}
	}
	list, err := a.Store.ListOutbox(r.Context(), p.TenantID, status, limit)
	if err != nil {
		writeErr(w, http.StatusInternalServerError, "list outbox: "+err.Error())
		return
	}
	if list == nil {
		list = []contracts.OutboxDelivery{}
	}
	writeJSON(w, http.StatusOK, map[string]any{"deliveries": list})
}

func (a *API) replayOutbox(w http.ResponseWriter, r *http.Request) {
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
		writeErr(w, http.StatusBadRequest, "delivery id is required")
		return
	}
	d, err := a.Store.ReplayOutbox(r.Context(), p.TenantID, id)
	if errors.Is(err, store.ErrNotFound) {
		writeErr(w, http.StatusNotFound, "outbox delivery not found")
		return
	}
	if errors.Is(err, store.ErrConflict) {
		writeErr(w, http.StatusConflict, "only failed or needs_human deliveries can be replayed")
		return
	}
	if err != nil {
		writeErr(w, http.StatusInternalServerError, "replay outbox: "+err.Error())
		return
	}
	if a.OutboxNotify != nil {
		a.OutboxNotify()
	}
	a.audit(r, p, "outbox.replay", d.ID, map[string]any{
		"channel": d.Channel, "operation": d.Operation, "idempotency_key": d.IdempotencyKey,
	})
	writeJSON(w, http.StatusOK, map[string]any{"delivery": d})
}
