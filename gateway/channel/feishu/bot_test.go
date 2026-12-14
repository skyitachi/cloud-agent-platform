package feishu

import (
	"context"
	"errors"
	"testing"
	"time"

	larkim "github.com/larksuite/oapi-sdk-go/v3/service/im/v1"

	"gateway/broker"
	"gateway/contracts"
	"gateway/directory"
	"gateway/store"
)

func strp(s string) *string { return &s }

func TestParseBindingCode(t *testing.T) {
	code, ok := parseBindingCode("bind-0123456789ab")
	if !ok || code != "bind-0123456789ab" {
		t.Fatalf("code=%q ok=%v", code, ok)
	}
	if code, ok := parseBindingCode("BIND-ABCDEF12"); !ok || code != "bind-abcdef12" {
		t.Fatalf("uppercase code=%q ok=%v", code, ok)
	}
	if _, ok := parseBindingCode("hello"); ok {
		t.Fatal("plain text accepted as binding code")
	}
	if _, ok := parseBindingCode("bind-xyz"); ok {
		t.Fatal("non-hex code accepted")
	}
}

func TestExtractText(t *testing.T) {
	msg := &larkim.EventMessage{
		Content: strp(`{"text":"@_user_1 hello there"}`),
		Mentions: []*larkim.MentionEvent{
			{Key: strp("@_user_1")},
		},
	}
	if got := extractText(msg); got != "hello there" {
		t.Fatalf("extractText = %q", got)
	}
	if got := extractText(nil); got != "" {
		t.Fatalf("nil extractText = %q", got)
	}
}

func TestSplitText(t *testing.T) {
	got := splitText("abcdef", 4)
	if len(got) != 2 || got[0] != "abcd" || got[1] != "ef" {
		t.Fatalf("splitText = %#v", got)
	}
	if got := splitText("你好世界", 2); len(got) != 2 || got[0] != "你好" || got[1] != "世界" {
		t.Fatalf("rune splitText = %#v", got)
	}
}

func TestNewDisabled(t *testing.T) {
	b := New(Config{}, nil, nil, nil, nil)
	if b.Enabled() {
		t.Fatal("bot enabled without credentials")
	}
}

func TestParseWorkspaceBindingCode(t *testing.T) {
	code, ok := parseWorkspaceBindingCode("wsbind-0123456789ab")
	if !ok || code != "wsbind-0123456789ab" {
		t.Fatalf("code=%q ok=%v", code, ok)
	}
	if code, ok := parseWorkspaceBindingCode("WSBIND-ABCDEF12"); !ok || code != "wsbind-abcdef12" {
		t.Fatalf("uppercase code=%q ok=%v", code, ok)
	}
	if _, ok := parseWorkspaceBindingCode("bind-0123456789ab"); ok {
		t.Fatal("identity code accepted as workspace code")
	}
}

func TestParseWSCommand(t *testing.T) {
	cases := []struct {
		in, cmd, arg string
		ok           bool
	}{
		{"/ws", "status", "", true},
		{"/ws status", "status", "", true},
		{"/ws list", "list", "", true},
		{"/ws switch project-alpha", "switch", "project-alpha", true},
		{"/ws bind wsbind-0123456789ab", "bind", "wsbind-0123456789ab", true},
		{"hello", "", "", false},
	}
	for _, tc := range cases {
		cmd, arg, ok := parseWSCommand(tc.in)
		if ok != tc.ok || cmd != tc.cmd || arg != tc.arg {
			t.Fatalf("parseWSCommand(%q) = %q %q %v, want %q %q %v", tc.in, cmd, arg, ok, tc.cmd, tc.arg, tc.ok)
		}
	}
}

func TestWorkspaceBindingAndSessionRouting(t *testing.T) {
	ctx := context.Background()
	dir := directory.NewMemory()
	st := store.NewMemory()
	br := broker.NewMemory()
	b := New(Config{}, dir, st, br, nil)

	ws, err := st.EnsureDefaultWorkspace(ctx, "tenant_dev", "user_dev")
	if err != nil {
		t.Fatal(err)
	}
	if err := dir.CreateWorkspaceBindingCode(ctx, "wsbind-0123456789ab", "tenant_dev", ws.ID, "user_dev", "feishu", time.Now().Add(time.Minute)); err != nil {
		t.Fatal(err)
	}
	link := contracts.IdentityLink{TenantID: "tenant_dev", UserID: "user_dev", Provider: "feishu", ExternalUID: "ou_1"}
	msg := &larkim.EventMessage{}
	b.handleWorkspaceBind(ctx, msg, link, "chat_1", "wsbind-0123456789ab")

	binding, err := dir.GetChannelWorkspaceBinding(ctx, "feishu", "chat_1|tenant_dev", "")
	if err != nil || binding.WorkspaceID != ws.ID || binding.BoundBy != "user_dev" {
		t.Fatalf("workspace binding = %+v, %v", binding, err)
	}
	// Code is single-use.
	if _, err := dir.ConsumeWorkspaceBindingCode(ctx, "wsbind-0123456789ab", "feishu"); !errors.Is(err, store.ErrNotFound) {
		t.Fatalf("second consume = %v, want ErrNotFound", err)
	}

	// create a second workspace and switch via command
	ws2 := contracts.Workspace{ID: "ws_second", TenantID: "tenant_dev", OwnerID: "user_dev", Name: "Second", Slug: "second", Status: "active", QuotaBytes: 1 << 20}
	if err := st.CreateWorkspace(ctx, ws2); err != nil {
		t.Fatal(err)
	}
	b.handleWSCommand(ctx, msg, link, "chat_1", "switch", "second")
	binding, err = dir.GetChannelWorkspaceBinding(ctx, "feishu", "chat_1|tenant_dev", "")
	if err != nil || binding.WorkspaceID != "ws_second" {
		t.Fatalf("after switch binding = %+v, %v", binding, err)
	}

	// Session routing binds workspace and creates a new session on workspace change.
	s1, err := b.ensureSession(ctx, "tenant_dev", "user_dev", "agent_dev", ws.ID, "chat_1|tenant_dev", "", "hello")
	if err != nil {
		t.Fatal(err)
	}
	sess1, err := st.GetSession(ctx, "tenant_dev", s1)
	if err != nil || sess1.WorkspaceID != ws.ID {
		t.Fatalf("session1 = %+v, %v", sess1, err)
	}
	s2, err := b.ensureSession(ctx, "tenant_dev", "user_dev", "agent_dev", "ws_second", "chat_1|tenant_dev", "", "hello again")
	if err != nil {
		t.Fatal(err)
	}
	if s2 == s1 {
		t.Fatal("workspace switch reused the old session")
	}
	sess2, err := st.GetSession(ctx, "tenant_dev", s2)
	if err != nil || sess2.WorkspaceID != "ws_second" {
		t.Fatalf("session2 = %+v, %v", sess2, err)
	}

	b.handleWSCommand(ctx, msg, link, "chat_1", "unbind", "")
	if _, err := dir.GetChannelWorkspaceBinding(ctx, "feishu", "chat_1|tenant_dev", ""); !errors.Is(err, store.ErrNotFound) {
		t.Fatalf("after unbind = %v, want ErrNotFound", err)
	}
}
