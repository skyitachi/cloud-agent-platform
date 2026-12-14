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

func TestMemorySessionMembers(t *testing.T) {
	ctx := context.Background()
	m := NewMemory()
	if err := m.UpsertSessionMember(ctx, contracts.SessionMember{
		TenantID: "tenant_dev", SessionID: "sess_1", UserID: "user_dev", Role: "owner",
	}); err != nil {
		t.Fatal(err)
	}
	role, err := m.GetSessionMemberRole(ctx, "tenant_dev", "sess_1", "user_dev")
	if err != nil || role != "owner" {
		t.Fatalf("role = %q, %v", role, err)
	}
	if err := m.UpsertSessionMember(ctx, contracts.SessionMember{
		TenantID: "tenant_dev", SessionID: "sess_1", UserID: "user_dev", Role: "editor",
	}); err != nil {
		t.Fatal(err)
	}
	members, err := m.ListSessionMembers(ctx, "tenant_dev", "sess_1")
	if err != nil || len(members) != 1 || members[0].Role != "editor" {
		t.Fatalf("members = %+v, %v", members, err)
	}
	if err := m.RemoveSessionMember(ctx, "tenant_dev", "sess_1", "user_dev"); err != nil {
		t.Fatal(err)
	}
	if _, err := m.GetSessionMemberRole(ctx, "tenant_dev", "sess_1", "user_dev"); !errors.Is(err, store.ErrNotFound) {
		t.Fatalf("role after remove = %v, want ErrNotFound", err)
	}
}

func TestMemoryUserAPIKeys(t *testing.T) {
	ctx := context.Background()
	m := NewMemory()
	key := contracts.UserAPIKey{
		ID: "key_1", TenantID: "tenant_dev", UserID: "user_dev",
		Name: "web", KeyPrefix: "ccsk_abcdefg",
	}
	if err := m.CreateUserAPIKey(ctx, key, "hash1"); err != nil {
		t.Fatal(err)
	}
	got, err := m.LookupUserAPIKey(ctx, "hash1")
	if err != nil || got.ID != key.ID {
		t.Fatalf("LookupUserAPIKey = %+v, %v", got, err)
	}
	if err := m.TouchUserAPIKey(ctx, key.ID); err != nil {
		t.Fatal(err)
	}
	list, err := m.ListUserAPIKeys(ctx, "tenant_dev", "user_dev")
	if err != nil || len(list) != 1 || list[0].LastUsedAt == nil {
		t.Fatalf("ListUserAPIKeys = %+v, %v", list, err)
	}
	if err := m.RevokeUserAPIKey(ctx, "tenant_dev", "user_dev", key.ID); err != nil {
		t.Fatal(err)
	}
	if _, err := m.LookupUserAPIKey(ctx, "hash1"); !errors.Is(err, store.ErrNotFound) {
		t.Fatalf("Lookup after revoke = %v, want ErrNotFound", err)
	}
}
