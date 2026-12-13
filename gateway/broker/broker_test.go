package broker

import (
	"context"
	"testing"
	"time"

	"gateway/contracts"
)

func TestMemoryPublishSubscribe(t *testing.T) {
	ctx := context.Background()
	b := NewMemory()

	ch, cancel, err := b.Subscribe(ctx, "s1", 0)
	if err != nil {
		t.Fatalf("Subscribe: %v", err)
	}
	defer cancel()

	if err := b.Publish(ctx, "s1", contracts.Event{Seq: 1, SessionID: "s1", Kind: "turn.started"}); err != nil {
		t.Fatalf("Publish: %v", err)
	}
	select {
	case ev := <-ch:
		if ev.Seq != 1 {
			t.Fatalf("seq = %d, want 1", ev.Seq)
		}
	case <-time.After(time.Second):
		t.Fatal("timed out waiting for event")
	}
}

func TestMemoryReplayFromSeq(t *testing.T) {
	ctx := context.Background()
	b := NewMemory()

	if err := b.Publish(ctx, "s1", contracts.Event{Seq: 1, SessionID: "s1", Kind: "a"}); err != nil {
		t.Fatal(err)
	}
	if err := b.Publish(ctx, "s1", contracts.Event{Seq: 2, SessionID: "s1", Kind: "b"}); err != nil {
		t.Fatal(err)
	}

	ch, cancel, err := b.Subscribe(ctx, "s1", 1)
	if err != nil {
		t.Fatalf("Subscribe: %v", err)
	}
	defer cancel()

	select {
	case ev := <-ch:
		if ev.Seq != 2 {
			t.Fatalf("seq = %d, want 2", ev.Seq)
		}
	case <-time.After(time.Second):
		t.Fatal("timed out waiting for replay")
	}
}

func TestMemorySlowSubscriberDropped(t *testing.T) {
	ctx := context.Background()
	b := NewMemory()
	b.history = 4

	ch, cancel, err := b.Subscribe(ctx, "s1", 0)
	if err != nil {
		t.Fatalf("Subscribe: %v", err)
	}
	defer cancel()

	// Fill the subscriber queue and force a drop.
	for i := int64(1); i <= defaultSubQueue+10; i++ {
		if err := b.Publish(ctx, "s1", contracts.Event{Seq: i, SessionID: "s1", Kind: "x"}); err != nil {
			t.Fatalf("Publish: %v", err)
		}
	}

	drained := 0
	for range ch {
		drained++
	}
	if drained != defaultSubQueue {
		t.Fatalf("drained %d events, want %d", drained, defaultSubQueue)
	}
}
