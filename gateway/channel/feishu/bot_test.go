package feishu

import (
	"testing"

	larkim "github.com/larksuite/oapi-sdk-go/v3/service/im/v1"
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
