package api

import (
	"bufio"
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"io"
	"net/http"
	"net/http/httptest"
	"strings"
	"testing"
	"time"

	"gateway/auth"
	"gateway/broker"
	"gateway/contracts"
	"gateway/store"
)

const testKey = "test-key"

func newTestServer(t *testing.T) (*httptest.Server, store.Store) {
	t.Helper()
	st := store.NewMemory()
	br := broker.NewMemory()
	a := New(st, br)
	authr, err := auth.NewStaticAPIKeys([]auth.KeyEntry{{
		Key: testKey, TenantID: "tenant_t", UserID: "user_t", Role: "owner",
	}})
	if err != nil {
		t.Fatalf("auth: %v", err)
	}
	srv := httptest.NewServer(auth.Middleware(authr)(a.Handler()))
	t.Cleanup(srv.Close)
	return srv, st
}

func doJSON(t *testing.T, method, url, key string, body, out any) *http.Response {
	t.Helper()
	var reader io.Reader
	if body != nil {
		raw, err := json.Marshal(body)
		if err != nil {
			t.Fatalf("marshal: %v", err)
		}
		reader = bytes.NewReader(raw)
	}
	req, err := http.NewRequest(method, url, reader)
	if err != nil {
		t.Fatalf("request: %v", err)
	}
	if key != "" {
		req.Header.Set("X-API-Key", key)
	}
	if body != nil {
		req.Header.Set("Content-Type", "application/json")
	}
	resp, err := http.DefaultClient.Do(req)
	if err != nil {
		t.Fatalf("do: %v", err)
	}
	if out != nil {
		defer resp.Body.Close()
		if err := json.NewDecoder(resp.Body).Decode(out); err != nil {
			t.Fatalf("decode: %v", err)
		}
	}
	return resp
}

func createSession(t *testing.T, base string) contracts.CreateSessionResponse {
	t.Helper()
	var out contracts.CreateSessionResponse
	resp := doJSON(t, http.MethodPost, base+"/v1/sessions", testKey,
		contracts.CreateSessionRequest{AgentID: "agent_1", Title: "test"}, &out)
	if resp.StatusCode != http.StatusCreated {
		t.Fatalf("create session = %d, want 201", resp.StatusCode)
	}
	return out
}

func submitTurn(t *testing.T, base, sessionID string) contracts.SubmitTurnResponse {
	t.Helper()
	var out contracts.SubmitTurnResponse
	resp := doJSON(t, http.MethodPost, base+"/v1/sessions/"+sessionID+"/turns", testKey,
		contracts.SubmitTurnRequest{
			ClientMsgID: "client_1",
			Message:     contracts.Message{Parts: []contracts.Part{{Type: contracts.PartText, Text: "hello"}}},
		}, &out)
	if resp.StatusCode != http.StatusAccepted {
		t.Fatalf("submit turn = %d, want 202", resp.StatusCode)
	}
	return out
}

func TestSessionLifecycle(t *testing.T) {
	srv, st := newTestServer(t)
	ctx := context.Background()

	// Unauthenticated request is rejected.
	resp := doJSON(t, http.MethodPost, srv.URL+"/v1/sessions", "", contracts.CreateSessionRequest{AgentID: "agent_1"}, nil)
	if resp.StatusCode != http.StatusUnauthorized {
		t.Fatalf("unauthorized = %d, want 401", resp.StatusCode)
	}
	resp.Body.Close()

	created := createSession(t, srv.URL)
	if created.ActorID == "" {
		t.Fatalf("create session response missing actor_id: %+v", created)
	}

	var got struct {
		Session  contracts.Session   `json:"session"`
		Messages []contracts.Message `json:"messages"`
		Actor    *contracts.Actor    `json:"actor"`
	}
	resp = doJSON(t, http.MethodGet, srv.URL+"/v1/sessions/"+created.SessionID, testKey, nil, &got)
	if resp.StatusCode != http.StatusOK || got.Session.ID != created.SessionID {
		t.Fatalf("get session = %d, %+v", resp.StatusCode, got)
	}
	if got.Actor == nil || got.Actor.ID != created.ActorID || got.Actor.Status != contracts.ActorSuspended ||
		got.Actor.SessionID != created.SessionID {
		t.Fatalf("session actor = %+v, want suspended actor %s", got.Actor, created.ActorID)
	}
	resp.Body.Close()

	sub := submitTurn(t, srv.URL, created.SessionID)
	if sub.TurnID == "" || sub.Status != contracts.TurnQueued {
		t.Fatalf("submit response = %+v", sub)
	}

	active, err := st.ActiveTurn(ctx, "tenant_t", created.SessionID)
	if err != nil || active.ID != sub.TurnID {
		t.Fatalf("active turn = %+v, %v", active, err)
	}

	msgs, err := st.ListMessages(ctx, "tenant_t", created.SessionID, 10)
	if err != nil || len(msgs) != 1 || msgs[0].Role != contracts.RoleUser {
		t.Fatalf("messages = %+v, %v", msgs, err)
	}

	var intr map[string]any
	resp = doJSON(t, http.MethodPost, srv.URL+"/v1/sessions/"+created.SessionID+"/interrupt", testKey, nil, &intr)
	if resp.StatusCode != http.StatusAccepted {
		t.Fatalf("interrupt = %d, want 202", resp.StatusCode)
	}
	resp.Body.Close()

	if _, err := st.ActiveTurn(ctx, "tenant_t", created.SessionID); !errors.Is(err, store.ErrNotFound) {
		t.Fatalf("active turn after interrupt = %v, want ErrNotFound", err)
	}

	var again map[string]any
	resp = doJSON(t, http.MethodPost, srv.URL+"/v1/sessions/"+created.SessionID+"/interrupt", testKey, nil, &again)
	if resp.StatusCode != http.StatusConflict {
		t.Fatalf("second interrupt = %d, want 409", resp.StatusCode)
	}
	resp.Body.Close()
}

func TestDuplicateClientMsgID(t *testing.T) {
	srv, _ := newTestServer(t)
	created := createSession(t, srv.URL)
	submitTurn(t, srv.URL, created.SessionID)

	var out map[string]any
	resp := doJSON(t, http.MethodPost, srv.URL+"/v1/sessions/"+created.SessionID+"/turns", testKey,
		contracts.SubmitTurnRequest{
			ClientMsgID: "client_1",
			Message:     contracts.Message{Parts: []contracts.Part{{Type: contracts.PartText, Text: "again"}}},
		}, &out)
	if resp.StatusCode != http.StatusConflict {
		t.Fatalf("duplicate = %d, want 409", resp.StatusCode)
	}
	resp.Body.Close()
}

func TestEventsSSEReplay(t *testing.T) {
	srv, _ := newTestServer(t)
	created := createSession(t, srv.URL)
	submitTurn(t, srv.URL, created.SessionID)

	ctx, cancel := context.WithTimeout(context.Background(), 3*time.Second)
	defer cancel()

	req, err := http.NewRequestWithContext(ctx, http.MethodGet,
		srv.URL+"/v1/sessions/"+created.SessionID+"/events", nil)
	if err != nil {
		t.Fatalf("request: %v", err)
	}
	req.Header.Set("X-API-Key", testKey)

	resp, err := http.DefaultClient.Do(req)
	if err != nil {
		t.Fatalf("do: %v", err)
	}
	defer resp.Body.Close()
	if resp.StatusCode != http.StatusOK {
		t.Fatalf("events = %d, want 200", resp.StatusCode)
	}

	reader := bufio.NewReader(resp.Body)
	var event, data string
	for {
		line, err := reader.ReadString('\n')
		if err != nil {
			t.Fatalf("read SSE: %v", err)
		}
		line = strings.TrimRight(line, "\r\n")
		if line == "" {
			break
		}
		if strings.HasPrefix(line, "event: ") {
			event = strings.TrimPrefix(line, "event: ")
		}
		if strings.HasPrefix(line, "data: ") {
			data = strings.TrimPrefix(line, "data: ")
		}
	}
	if event != contracts.EventTurnQueued {
		t.Fatalf("event = %q, want %q", event, contracts.EventTurnQueued)
	}
	var ev contracts.Event
	if err := json.Unmarshal([]byte(data), &ev); err != nil {
		t.Fatalf("decode event: %v", err)
	}
	if ev.Seq != 1 || ev.SessionID != created.SessionID {
		t.Fatalf("event = %+v", ev)
	}
}
