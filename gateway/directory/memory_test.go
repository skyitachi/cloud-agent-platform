package directory

import (
	"context"
	"errors"
	"testing"
	"time"

	"gateway/contracts"
	"gateway/store"
)

func TestMemoryIdentityAndChannelBindings(t *testing.T) {
	ctx := context.Background()
	m := NewMemory()

	if err := m.CreateBindingCode(ctx, "bind-abcdef12", "tenant_dev", "user_dev", "feishu", time.Now().Add(time.Minute)); err != nil {
		t.Fatalf("CreateBindingCode: %v", err)
	}
	link, err := m.ConsumeBindingCode(ctx, "bind-abcdef12", "feishu")
	if err != nil || link.TenantID != "tenant_dev" || link.UserID != "user_dev" {
		t.Fatalf("ConsumeBindingCode = %+v, %v", link, err)
	}
	if _, err := m.ConsumeBindingCode(ctx, "bind-abcdef12", "feishu"); !errors.Is(err, store.ErrNotFound) {
		t.Fatalf("second consume = %v, want ErrNotFound", err)
	}
	if err := m.CreateBindingCode(ctx, "bind-expired1", "tenant_dev", "user_dev", "feishu", time.Now().Add(-time.Minute)); err != nil {
		t.Fatalf("CreateBindingCode expired: %v", err)
	}
	if _, err := m.ConsumeBindingCode(ctx, "bind-expired1", "feishu"); !errors.Is(err, store.ErrNotFound) {
		t.Fatalf("expired consume = %v, want ErrNotFound", err)
	}

	if err := m.CreateIdentityLink(ctx, contracts.IdentityLink{
		TenantID: "tenant_dev", UserID: "user_dev", Provider: "feishu", ExternalUID: "ou_123",
	}); err != nil {
		t.Fatalf("CreateIdentityLink: %v", err)
	}
	got, err := m.GetIdentityLink(ctx, "feishu", "ou_123")
	if err != nil || got.UserID != "user_dev" {
		t.Fatalf("GetIdentityLink = %+v, %v", got, err)
	}

	binding := contracts.ChannelBinding{
		TenantID: "tenant_dev", Provider: "feishu",
		ChannelID: "chat|tenant_dev", ThreadID: "", SessionID: "sess_1",
	}
	if err := m.CreateChannelBinding(ctx, binding); err != nil {
		t.Fatalf("CreateChannelBinding: %v", err)
	}
	if err := m.CreateChannelBinding(ctx, contracts.ChannelBinding{
		TenantID: "tenant_dev", Provider: "feishu",
		ChannelID: "chat|tenant_dev", ThreadID: "", SessionID: "sess_2",
	}); err != nil {
		t.Fatalf("duplicate CreateChannelBinding: %v", err)
	}
	gotBinding, err := m.GetChannelBinding(ctx, "feishu", "chat|tenant_dev", "")
	if err != nil || gotBinding.SessionID != "sess_1" {
		t.Fatalf("GetChannelBinding = %+v, %v", gotBinding, err)
	}
}
