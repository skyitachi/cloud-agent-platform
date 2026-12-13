package snapshot

import (
	"context"
	"testing"
)

func TestLocalPutGet(t *testing.T) {
	dir := t.TempDir()
	s, err := NewLocal(dir)
	if err != nil {
		t.Fatalf("NewLocal: %v", err)
	}
	ctx := context.Background()

	uri, err := s.Put(ctx, "sessions/s1/workspace/v1.tgz", []byte("hello"))
	if err != nil {
		t.Fatalf("Put: %v", err)
	}
	got, err := s.Get(ctx, uri)
	if err != nil {
		t.Fatalf("Get: %v", err)
	}
	if string(got) != "hello" {
		t.Fatalf("data = %q", got)
	}
}

func TestLocalRejectsEscapes(t *testing.T) {
	s, err := NewLocal(t.TempDir())
	if err != nil {
		t.Fatal(err)
	}
	ctx := context.Background()

	if _, err := s.Put(ctx, "../escape", []byte("x")); err == nil {
		t.Fatal("Put accepted an escaping key")
	}
	if _, err := s.Get(ctx, "http://example.com/x"); err == nil {
		t.Fatal("Get accepted a non-file URI")
	}
}
