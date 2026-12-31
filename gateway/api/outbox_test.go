package api

import (
	"context"
	"encoding/json"
	"net/http"
	"net/http/httptest"
	"sync/atomic"
	"testing"
	"time"

	"gateway/auth"
	"gateway/broker"
	"gateway/contracts"
	"gateway/store"
)

func TestOutboxListAndReplayAPI(t *testing.T) {
	ctx := context.Background()
	st := store.NewMemory()
	br := broker.NewMemory()
	var notified atomic.Int32

	a := New(st, br)
	a.OutboxNotify = func() { notified.Add(1) }

	authn, err := auth.NewStaticAPIKeys([]auth.KeyEntry{
		{Key: "owner_key", TenantID: "t1", UserID: "u1", Role: "owner"},
		{Key: "viewer_key", TenantID: "t1", UserID: "u2", Role: "viewer"},
		{Key: "other_key", TenantID: "t2", UserID: "u3", Role: "owner"},
	})
	if err != nil {
		t.Fatal(err)
	}
	handler := auth.Middleware(authn)(a.Handler())

	d, err := st.EnqueueOutbox(ctx, contracts.OutboxDelivery{
		TenantID:       "t1",
		TurnID:         "turn_1",
		Channel:        "feishu",
		IdempotencyKey: "k1",
		Operation:      "feishu.send",
		Payload:        json.RawMessage(`{"chat_id":"oc_1","text":"hi"}`),
	})
	if err != nil {
		t.Fatal(err)
	}
	if err := st.MarkOutboxNeedsHuman(ctx, d.ID, "unknown remote outcome"); err != nil {
		t.Fatal(err)
	}

	// Tenant isolation: t2 cannot see t1's deliveries.
	reqOther := httptest.NewRequest(http.MethodGet, "/v1/outbox", nil)
	reqOther.Header.Set("Authorization", "Bearer other_key")
	recOther := httptest.NewRecorder()
	handler.ServeHTTP(recOther, reqOther)
	if recOther.Code != http.StatusOK {
		t.Fatalf("other list HTTP %d", recOther.Code)
	}
	var otherResp struct {
		Deliveries []contracts.OutboxDelivery `json:"deliveries"`
	}
	_ = json.Unmarshal(recOther.Body.Bytes(), &otherResp)
	if len(otherResp.Deliveries) != 0 {
		t.Fatalf("t2 saw %d deliveries, want 0", len(otherResp.Deliveries))
	}

	// Viewer cannot replay.
	reqView := httptest.NewRequest(http.MethodPost, "/v1/outbox/"+d.ID+"/replay", nil)
	reqView.Header.Set("Authorization", "Bearer viewer_key")
	recView := httptest.NewRecorder()
	handler.ServeHTTP(recView, reqView)
	if recView.Code != http.StatusForbidden {
		t.Fatalf("viewer replay HTTP %d, want 403", recView.Code)
	}

	// Owner replays needs_human -> pending and triggers notifier.
	reqReplay := httptest.NewRequest(http.MethodPost, "/v1/outbox/"+d.ID+"/replay", nil)
	reqReplay.Header.Set("Authorization", "Bearer owner_key")
	recReplay := httptest.NewRecorder()
	handler.ServeHTTP(recReplay, reqReplay)
	if recReplay.Code != http.StatusOK {
		t.Fatalf("owner replay HTTP %d: %s", recReplay.Code, recReplay.Body.String())
	}
	if notified.Load() != 1 {
		t.Fatalf("OutboxNotify calls = %d, want 1", notified.Load())
	}

	// Sent deliveries cannot be replayed (409 Conflict).
	_ = st.MarkOutboxSent(ctx, d.ID, nil, time.Now().UTC())
	reqAgain := httptest.NewRequest(http.MethodPost, "/v1/outbox/"+d.ID+"/replay", nil)
	reqAgain.Header.Set("Authorization", "Bearer owner_key")
	recAgain := httptest.NewRecorder()
	handler.ServeHTTP(recAgain, reqAgain)
	if recAgain.Code != http.StatusConflict {
		t.Fatalf("replay sent HTTP %d, want 409", recAgain.Code)
	}
}
