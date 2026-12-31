package feishu

import (
	"context"
	"encoding/json"
	"errors"
	"sync"
	"testing"
	"time"

	"gateway/broker"
	"gateway/contracts"
	"gateway/directory"
	"gateway/store"
)

type fakeDispatcher struct {
	mu    sync.Mutex
	turns []string
}

func (f *fakeDispatcher) Dispatch(_, _, turnID string) {
	f.mu.Lock()
	defer f.mu.Unlock()
	f.turns = append(f.turns, turnID)
}

type fakeSender struct {
	mu        sync.Mutex
	replyFn   func(attempt int, messageID string, replyInThread bool, text, uuid string) (bool, error)
	sendFn    func(attempt int, chatID, text, uuid string) (bool, error)
	replyUUID []string
	sendUUID  []string
	attempts  int
}

func (s *fakeSender) ReplyText(_ context.Context, messageID string, replyInThread bool, text, uuid string) (bool, error) {
	s.mu.Lock()
	defer s.mu.Unlock()
	s.attempts++
	s.replyUUID = append(s.replyUUID, uuid)
	if s.replyFn != nil {
		return s.replyFn(s.attempts, messageID, replyInThread, text, uuid)
	}
	return false, nil
}

func (s *fakeSender) SendText(_ context.Context, chatID, text, uuid string) (bool, error) {
	s.mu.Lock()
	defer s.mu.Unlock()
	s.attempts++
	s.sendUUID = append(s.sendUUID, uuid)
	if s.sendFn != nil {
		return s.sendFn(s.attempts, chatID, text, uuid)
	}
	return false, nil
}

func TestSubmitTurnPersistsReplyTargetAndDedups(t *testing.T) {
	ctx := context.Background()
	dir := directory.NewMemory()
	st := store.NewMemory()
	br := broker.NewMemory()
	disp := &fakeDispatcher{}
	b := New(Config{}, dir, st, br, disp)

	now := time.Now().UTC()
	if err := st.CreateSession(ctx, contracts.Session{
		ID: "s1", TenantID: "t1", AgentID: "a1", OwnerID: "u1", Status: contracts.SessionActive, CreatedAt: now, UpdatedAt: now,
	}); err != nil {
		t.Fatal(err)
	}

	if err := b.submitTurn(ctx, "t1", "u1", "s1", "oc_1", "om_123", "omt_9", "check status"); err != nil {
		t.Fatalf("submitTurn: %v", err)
	}
	// Duplicate Feishu message_id is rejected idempotently via client_msg_id.
	if err := b.submitTurn(ctx, "t1", "u1", "s1", "oc_1", "om_123", "omt_9", "check status"); !errors.Is(err, store.ErrConflict) {
		t.Fatalf("duplicate submitTurn = %v, want ErrConflict", err)
	}
	if len(disp.turns) != 1 {
		t.Fatalf("dispatched turns = %d, want 1", len(disp.turns))
	}
	turn, err := st.GetTurn(ctx, "t1", disp.turns[0])
	if err != nil {
		t.Fatalf("GetTurn: %v", err)
	}
	if turn.ReplyTarget == nil || turn.ReplyTarget.Channel != "feishu" ||
		turn.ReplyTarget.MessageID != "om_123" || turn.ReplyTarget.ThreadID != "omt_9" {
		t.Fatalf("ReplyTarget = %+v", turn.ReplyTarget)
	}
}

func TestOutboxWorkerRetryWithSameDeterministicUUID(t *testing.T) {
	ctx := context.Background()
	st := store.NewMemory()
	sender := &fakeSender{
		replyFn: func(attempt int, messageID string, replyInThread bool, text, uuid string) (bool, error) {
			if attempt == 1 {
				return true, errors.New("network timeout")
			}
			if messageID != "om_42" || !replyInThread || text != "all good" {
				t.Errorf("unexpected reply args: msg=%s thread=%v text=%q", messageID, replyInThread, text)
			}
			return false, nil
		},
	}
	b := New(Config{}, nil, st, nil, nil)
	b.sender = sender

	payload, _ := json.Marshal(DeliveryPayload{
		ChatID: "oc_1", MessageID: "om_42", ThreadID: "omt_1", Text: "all good",
	})
	now := time.Now().UTC()
	d, err := st.EnqueueOutbox(ctx, contracts.OutboxDelivery{
		TenantID:       "t1",
		SessionID:      "s1",
		TurnID:         "turn_42",
		Channel:        "feishu",
		IdempotencyKey: "turn:turn_42:reply",
		Operation:      "feishu.reply",
		Payload:        payload,
		MaxAttempts:    3,
		NextAttemptAt:  now,
	})
	if err != nil {
		t.Fatal(err)
	}

	// Attempt 1 fails with transient error -> stays "unknown".
	if n := b.ProcessOutboxOnce(ctx, now); n != 1 {
		t.Fatalf("first ProcessOutboxOnce = %d, want 1", n)
	}
	list, _ := st.ListOutboxByTurn(ctx, "t1", "turn_42")
	if len(list) != 1 || list[0].Status != contracts.OutboxUnknown || list[0].Attempts != 1 {
		t.Fatalf("after transient error: %+v", list)
	}

	// Attempt 2 after backoff succeeds -> transitions to "sent" using identical UUID.
	if n := b.ProcessOutboxOnce(ctx, now.Add(10*time.Second)); n != 1 {
		t.Fatalf("second ProcessOutboxOnce = %d, want 1", n)
	}
	list, _ = st.ListOutboxByTurn(ctx, "t1", "turn_42")
	if len(list) != 1 || list[0].Status != contracts.OutboxSent || list[0].ID != d.ID {
		t.Fatalf("after retry success: %+v", list)
	}
	if len(sender.replyUUID) != 2 || sender.replyUUID[0] == "" || sender.replyUUID[0] != sender.replyUUID[1] {
		t.Fatalf("reply UUIDs must match across retries: %v", sender.replyUUID)
	}
}

func TestOutboxWorkerPermanentErrorMarksFailed(t *testing.T) {
	ctx := context.Background()
	st := store.NewMemory()
	sender := &fakeSender{
		sendFn: func(_ int, _, _, _ string) (bool, error) {
			return false, errors.New("feishu send code=230001 msg=invalid chat_id")
		},
	}
	b := New(Config{}, nil, st, nil, nil)
	b.sender = sender

	payload, _ := json.Marshal(DeliveryPayload{ChatID: "oc_bad", Text: "proactive alert"})
	now := time.Now().UTC()
	if _, err := st.EnqueueOutbox(ctx, contracts.OutboxDelivery{
		TenantID:       "t1",
		TurnID:         "turn_bad",
		Channel:        "feishu",
		IdempotencyKey: "goal:nightly:2026-12-31",
		Operation:      "feishu.send",
		Payload:        payload,
		NextAttemptAt:  now,
	}); err != nil {
		t.Fatal(err)
	}

	b.ProcessOutboxOnce(ctx, now)
	list, _ := st.ListOutboxByTurn(ctx, "t1", "turn_bad")
	if len(list) != 1 || list[0].Status != contracts.OutboxFailed {
		t.Fatalf("after permanent error: %+v, want failed", list)
	}
	// Must not be claimed again.
	if n := b.ProcessOutboxOnce(ctx, now.Add(time.Hour)); n != 0 {
		t.Fatalf("permanent failed delivery reclaimed: %d", n)
	}
}
