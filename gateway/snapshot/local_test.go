package snapshot

import (
	"bytes"
	"context"
	"io"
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

func TestLocalStreaming(t *testing.T) {
	ctx := context.Background()
	st, err := NewLocal(t.TempDir())
	if err != nil {
		t.Fatal(err)
	}
	uri, err := st.PutStream(ctx, "tenants/t/a.tgz", bytes.NewBufferString("stream-data"))
	if err != nil {
		t.Fatal(err)
	}
	rc, err := st.GetStream(ctx, uri)
	if err != nil {
		t.Fatal(err)
	}
	got, _ := io.ReadAll(rc)
	_ = rc.Close()
	if string(got) != "stream-data" {
		t.Fatalf("stream = %q", got)
	}
}
