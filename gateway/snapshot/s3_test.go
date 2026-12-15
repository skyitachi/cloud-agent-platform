package snapshot

import (
	"bytes"
	"context"
	"io"
	"net/http/httptest"
	"strings"
	"testing"

	"github.com/johannesboyne/gofakes3"
	"github.com/johannesboyne/gofakes3/backend/s3mem"
)

func TestS3SnapshotStore(t *testing.T) {
	ctx := context.Background()
	srv := httptest.NewServer(gofakes3.New(s3mem.New()).Server())
	defer srv.Close()
	st, err := NewS3(ctx, S3Config{
		Endpoint:  strings.TrimPrefix(srv.URL, "http://"),
		AccessKey: "test", SecretKey: "test",
		Bucket: "snap-test", Prefix: "ccs/snapshots", AutoCreateBucket: true,
	})
	if err != nil {
		t.Fatalf("NewS3: %v", err)
	}
	data := []byte("checkpoint bytes")
	uri, err := st.Put(ctx, "tenants/t1/sessions/s1/checkpoints/c/test.tgz", data)
	if err != nil {
		t.Fatalf("Put: %v", err)
	}
	got, err := st.Get(ctx, uri)
	if err != nil || !bytes.Equal(got, data) {
		t.Fatalf("Get = %q, %v", got, err)
	}
	uri2, err := st.PutStream(ctx, "tenants/t1/sessions/s2/checkpoints/c/test.tgz", bytes.NewReader(data))
	if err != nil {
		t.Fatal(err)
	}
	rc, err := st.GetStream(ctx, uri2)
	if err != nil {
		t.Fatal(err)
	}
	got2, _ := io.ReadAll(rc)
	_ = rc.Close()
	if !bytes.Equal(got2, data) {
		t.Fatalf("GetStream = %q", got2)
	}
	if err := st.Delete(ctx, uri); err != nil {
		t.Fatal(err)
	}
	if _, err := st.Get(ctx, uri); err == nil {
		t.Fatal("Get after Delete succeeded")
	}
}
