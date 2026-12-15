package workspace

import (
	"bytes"
	"context"
	"crypto/sha256"
	"encoding/hex"
	"errors"
	"io"
	"testing"
)

func shaOf(s string) string {
	h := sha256.Sum256([]byte(s))
	return hex.EncodeToString(h[:])
}

func TestLocalCASAndManifest(t *testing.T) {
	ctx := context.Background()
	st, err := NewLocal(t.TempDir())
	if err != nil {
		t.Fatal(err)
	}

	data := "hello workspace"
	sha := shaOf(data)
	if ok, err := st.HasBlob(ctx, "t1", sha); err != nil || ok {
		t.Fatalf("HasBlob before put = %v, %v", ok, err)
	}
	if err := st.PutBlob(ctx, "t1", sha, bytes.NewBufferString(data)); err != nil {
		t.Fatalf("PutBlob: %v", err)
	}
	if ok, err := st.HasBlob(ctx, "t1", sha); err != nil || !ok {
		t.Fatalf("HasBlob after put = %v, %v", ok, err)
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

	// Wrong sha is rejected and leaves no blob behind.
	bad := shaOf("other")
	if err := st.PutBlob(ctx, "t1", bad, bytes.NewBufferString(data)); err == nil {
		t.Fatal("PutBlob accepted wrong content for sha")
	}
	if ok, _ := st.HasBlob(ctx, "t1", bad); ok {
		t.Fatal("mismatched blob was stored")
	}

	m := Manifest{
		Version: 1,
		Entries: []Entry{{Path: "hello.txt", Type: "file", Size: int64(len(data)), Mode: 0o644, SHA256: sha}},
	}
	uri, err := st.PutManifest(ctx, "t1", "ws_1", 1, m)
	if err != nil {
		t.Fatalf("PutManifest: %v", err)
	}
	gotM, err := st.GetManifest(ctx, uri)
	if err != nil {
		t.Fatalf("GetManifest: %v", err)
	}
	if gotM.WorkspaceID != "ws_1" || gotM.Version != 1 || len(gotM.Entries) != 1 || gotM.Entries[0].SHA256 != sha {
		t.Fatalf("manifest = %+v", gotM)
	}
}

func TestLocalRejectsTraversal(t *testing.T) {
	ctx := context.Background()
	st, err := NewLocal(t.TempDir())
	if err != nil {
		t.Fatal(err)
	}
	if err := st.PutBlob(ctx, "../evil", shaOf("x"), bytes.NewBufferString("x")); err == nil {
		t.Fatal("PutBlob accepted escaping tenant")
	}
	if _, _, err := st.OpenBlob(ctx, "t1", "../../etc/passwd"); err == nil {
		t.Fatal("OpenBlob accepted invalid sha")
	}
	if _, err := st.GetManifest(ctx, "http://example.com/x"); err == nil {
		t.Fatal("GetManifest accepted non-file URI")
	}
	if _, err := st.GetManifest(ctx, "file:///etc/passwd"); err == nil {
		t.Fatal("GetManifest accepted uri outside root")
	}
	if _, _, err := st.OpenBlob(ctx, "t1", shaOf("missing")); !errors.Is(err, ErrNotFound) {
		t.Fatalf("OpenBlob missing = %v, want ErrNotFound", err)
	}
}

func TestLocalSweepAndDeleteManifest(t *testing.T) {
	ctx := context.Background()
	st, err := NewLocal(t.TempDir())
	if err != nil {
		t.Fatal(err)
	}
	keepData := "keep"
	keepSha := shaOf(keepData)
	dropData := "drop"
	dropSha := shaOf(dropData)
	for sha, data := range map[string]string{keepSha: keepData, dropSha: dropData} {
		if err := st.PutBlob(ctx, "t1", sha, bytes.NewBufferString(data)); err != nil {
			t.Fatal(err)
		}
	}
	uri, err := st.PutManifest(ctx, "t1", "ws_1", 1, Manifest{
		Version: 1, Entries: []Entry{{Path: "a.txt", Type: "file", SHA256: keepSha}},
	})
	if err != nil {
		t.Fatal(err)
	}
	if n, err := st.Sweep(ctx, 0); err != nil || n != 1 {
		t.Fatalf("Sweep = %d, %v; want 1", n, err)
	}
	if ok, _ := st.HasBlob(ctx, "t1", keepSha); !ok {
		t.Fatal("referenced blob was swept")
	}
	if ok, _ := st.HasBlob(ctx, "t1", dropSha); ok {
		t.Fatal("unreferenced blob survived sweep")
	}
	if err := st.DeleteManifest(ctx, uri); err != nil {
		t.Fatalf("DeleteManifest: %v", err)
	}
	if _, err := st.GetManifest(ctx, uri); !errors.Is(err, ErrNotFound) {
		t.Fatalf("GetManifest after delete = %v", err)
	}
}

func TestLocalRemoveUnreferencedBlobs(t *testing.T) {
	ctx := context.Background()
	st, err := NewLocal(t.TempDir())
	if err != nil {
		t.Fatal(err)
	}
	keepData := "keep"
	keepSha := shaOf(keepData)
	orphanData := "orphan"
	orphanSha := shaOf(orphanData)
	for sha, data := range map[string]string{keepSha: keepData, orphanSha: orphanData} {
		if err := st.PutBlob(ctx, "t1", sha, bytes.NewBufferString(data)); err != nil {
			t.Fatal(err)
		}
	}
	if _, err := st.PutManifest(ctx, "t1", "ws_1", 1, Manifest{
		Version: 1, Entries: []Entry{{Path: "a.txt", Type: "file", SHA256: keepSha}},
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
}

func TestPutManifestUniquePerWrite(t *testing.T) {
	ctx := context.Background()
	st, err := NewLocal(t.TempDir())
	if err != nil {
		t.Fatal(err)
	}
	m := Manifest{Version: 1, Entries: []Entry{{Path: "a.txt", Type: "file", SHA256: shaOf("a")}}}
	uri1, err := st.PutManifest(ctx, "t1", "ws_1", 1, m)
	if err != nil {
		t.Fatal(err)
	}
	m.Entries[0].SHA256 = shaOf("b")
	uri2, err := st.PutManifest(ctx, "t1", "ws_1", 1, m)
	if err != nil {
		t.Fatal(err)
	}
	if uri1 == uri2 {
		t.Fatal("two manifest writes at same version reused the same object path")
	}
	got1, err := st.GetManifest(ctx, uri1)
	if err != nil {
		t.Fatal(err)
	}
	if got1.Entries[0].SHA256 != shaOf("a") {
		t.Fatal("first manifest was overwritten by second write")
	}
}
