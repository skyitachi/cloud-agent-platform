package sandboxmanager

import (
	"context"
	"testing"

	actormanager "gateway/actor"
	"gateway/broker"
	"gateway/contracts"
	"gateway/store"

	agentsandbox "sigs.k8s.io/agent-sandbox/clients/go/sandbox"
)

type warmSuspendActors struct {
	called bool
	tid    string
	aid    string
	allow  bool
}

func (w *warmSuspendActors) ResumeForTurn(context.Context, contracts.Session, string, string) (actormanager.ResumeResult, error) {
	return actormanager.ResumeResult{}, nil
}
func (w *warmSuspendActors) AfterTurn(context.Context, contracts.Actor, store.Worker, *agentsandbox.Sandbox, bool, int64, int64) {
}
func (w *warmSuspendActors) SuspendWarmIdleActor(_ context.Context, tenantID, actorID string, allowCheckpoint bool) error {
	w.called = true
	w.tid = tenantID
	w.aid = actorID
	w.allow = allowCheckpoint
	return nil
}

func TestSuspendWarmIdleActorDelegatesToActorManager(t *testing.T) {
	actors := &warmSuspendActors{}
	m := New(nil, store.NewMemory(), broker.NewMemory(), Config{Actors: actors})
	if err := m.SuspendWarmIdleActor(context.Background(), "tenant_t", "actor_1", false); err != nil {
		t.Fatalf("SuspendWarmIdleActor: %v", err)
	}
	if !actors.called || actors.tid != "tenant_t" || actors.aid != "actor_1" || actors.allow {
		t.Fatalf("delegation = %+v", actors)
	}
	// Legacy manager without actor lifecycle reports an error instead of
	// silently falling through to store-only release.
	m2 := New(nil, store.NewMemory(), broker.NewMemory(), Config{})
	if err := m2.SuspendWarmIdleActor(context.Background(), "tenant_t", "actor_1", true); err == nil {
		t.Fatal("expected error without actor lifecycle manager")
	}
}
