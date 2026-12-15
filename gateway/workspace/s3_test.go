package workspace

import (
	"bytes"
	"context"
	"crypto/sha256"
	"encoding/hex"
	"errors"
	"io"
	"net/http/httptest"
	"strings"
	"testing"
	"time"

	"github.com/johannesboyne/gofakes3"
	"github.com/johannesboyne/gofakes3/backend/s3mem"
)

func newTestS3(t *testing.T) *S3 {
	t.Helper()
	faker := gofakes3.New(s3mem.New())
	srv := httptest.NewServer(faker.Server())
	t.Cleanup(srv.Close)
	endpoint := strings.TrimPrefix(srv.URL, "http://")
	st, err := NewS3(context.Background(), S3Config{
		Endpoint: endpoint, AccessKey: "test", SecretKey: "test",
		Bucket: "ccs-test", Prefix: "ws", AutoCreateBucket: true,
	})
	if err != nil {
		t.Fatalf("NewS3: %v", err)
	}
	return st
}

func TestS3CASAndManifest(t *testing.T) {
	ctx := context.Background()
	st := newTestS3(t)
	data := "hello s3 workspace"
	sha := shaOf(data)
	if err := st.PutBlob(ctx, "t1", sha, bytes.NewBufferString(data)); err != nil {
		t.Fatalf("PutBlob: %v", err)
	}
	if ok, err := st.HasBlob(ctx, "t1", sha); err != nil || !ok {
		t.Fatalf("HasBlob = %v, %v", ok, err)
	}
	rc, size, err := st.OpenBlob(ctx, "t1", sha)
	if err != nil {
		t.Fatalf("OpenBlob: %v", err)
	}
	got, _ := io.ReadAll(rc)
	_ = rc.Close()
	if string(got) != data || size != int64(len(data)) {
		t.Fatalf("blob = %q size=%d", got, size)
	}
	if err := st.PutBlob(ctx, "t1", shaOf("other"), bytes.NewBufferString(data)); err == nil {
		t.Fatal("PutBlob accepted hash mismatch")
	}
	uri1, err := st.PutManifest(ctx, "t1", "ws_1", 1, Manifest{Entries: []Entry{{Path: "a.txt", Type: "file", SHA256: sha}}})
	if err != nil {
		t.Fatalf("PutManifest: %v", err)
	}
	uri2, err := st.PutManifest(ctx, "t1", "ws_1", 1, Manifest{Entries: []Entry{{Path: "b.txt", Type: "file", SHA256: sha}}})
	if err != nil {
		t.Fatal(err)
	}
	if uri1 == uri2 {
		t.Fatal("S3 PutManifest reused same object key for same version")
	}
	m, err := st.GetManifest(ctx, uri1)
	if err != nil || len(m.Entries) != 1 || m.Entries[0].Path != "a.txt" {
		t.Fatalf("GetManifest = %+v, %v", m, err)
	}
	if err := st.DeleteManifest(ctx, uri1); err != nil {
		t.Fatal(err)
	}
	if _, err := st.GetManifest(ctx, uri1); !errors.Is(err, ErrNotFound) {
		t.Fatalf("GetManifest after delete = %v", err)
	}
}

func TestS3RemoveUnreferencedAndSweep(t *testing.T) {
	ctx := context.Background()
	st := newTestS3(t)
	keepData := "keep"
	orphanData := "orphan"
	keepSha := shaOf(keepData)
	orphanSha := shaOf(orphanData)
	for sha, data := range map[string]string{keepSha: keepData, orphanSha: orphanData} {
		if err := st.PutBlob(ctx, "t1", sha, strings.NewReader(data)); err != nil {
			t.Fatal(err)
		}
	}
	if _, err := st.PutManifest(ctx, "t1", "ws_1", 1, Manifest{
		Version: 1, Entries: []Entry{{Path: "keep.txt", Type: "file", SHA256: keepSha}},
	}); err != nil {
		t.Fatal(err)
	}
	n, err := st.RemoveUnreferencedBlobs(ctx, "t1", []string{keepSha, orphanSha})
	if err != nil || n != 1 {
		t.Fatalf("RemoveUnreferencedBlobs = %d, %v; want 1", n, err)
	}
	if ok, _ := st.HasBlob(ctx, "t1", keepSha); !ok {
		t.Fatal("referenced blob removed")
	}
	if ok, _ := st.HasBlob(ctx, "t1", orphanSha); ok {
		t.Fatal("orphan blob survived")
	}
	// Sweep with minAge=0 removes a newly uploaded unreferenced blob.
	newData := "sweep-me"
	sum := sha256.Sum256([]byte(newData))
	newSha := hex.EncodeToString(sum[:])
	if err := st.PutBlob(ctx, "t1", newSha, strings.NewReader(newData)); err != nil {
		t.Fatal(err)
	}
	time.Sleep(10 * time.Millisecond)
	if n, err := st.Sweep(ctx, 0); err != nil || n != 1 {
		t.Fatalf("Sweep = %d, %v; want 1", n, err)
	}
}
