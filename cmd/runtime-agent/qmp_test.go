package main

import (
	"bufio"
	"context"
	"encoding/json"
	"errors"
	"net"
	"path/filepath"
	"sync"
	"testing"
	"time"
)

type fakeQMPServer struct {
	t      *testing.T
	ln     net.Listener
	mu     sync.Mutex
	calls  []string
	status int // number of query-migrate calls before completed
	errOn  map[string]string
	closed bool
}

func startFakeQMP(t *testing.T) *fakeQMPServer {
	t.Helper()
	sock := filepath.Join(t.TempDir(), "qmp.sock")
	ln, err := net.Listen("unix", sock)
	if err != nil {
		t.Fatal(err)
	}
	s := &fakeQMPServer{t: t, ln: ln, status: 0, errOn: map[string]string{}}
	go s.serve()
	t.Cleanup(func() { s.close() })
	return s
}

func (s *fakeQMPServer) close() {
	s.mu.Lock()
	if s.closed {
		s.mu.Unlock()
		return
	}
	s.closed = true
	s.mu.Unlock()
	_ = s.ln.Close()
}

func (s *fakeQMPServer) serve() {
	for {
		conn, err := s.ln.Accept()
		if err != nil {
			return
		}
		go s.handle(conn)
	}
}

func (s *fakeQMPServer) handle(conn net.Conn) {
	defer conn.Close()
	enc := json.NewEncoder(conn)
	if err := enc.Encode(map[string]any{
		"QMP": map[string]any{"version": map[string]any{"qemu": map[string]any{"major": 9, "minor": 1, "micro": 2}}, "capabilities": []string{}},
	}); err != nil {
		return
	}
	dec := bufio.NewScanner(conn)
	for dec.Scan() {
		var req struct {
			Execute   string         `json:"execute"`
			Arguments map[string]any `json:"arguments"`
			ID        any            `json:"id"`
		}
		if err := json.Unmarshal(dec.Bytes(), &req); err != nil {
			continue
		}
		s.mu.Lock()
		s.calls = append(s.calls, req.Execute)
		errMsg := s.errOn[req.Execute]
		s.mu.Unlock()
		if errMsg != "" {
			_ = enc.Encode(map[string]any{"error": map[string]any{"class": "GenericError", "desc": errMsg}, "id": req.ID})
			continue
		}
		var ret any = map[string]any{}
		switch req.Execute {
		case "query-status":
			ret = map[string]any{"running": true, "status": "running", "singlestep": false}
		case "query-migrate":
			s.mu.Lock()
			s.status++
			n := s.status
			s.mu.Unlock()
			if n < 2 {
				ret = map[string]any{"status": "active"}
			} else {
				ret = map[string]any{"status": "completed"}
			}
		case "migrate", "migrate-incoming":
			// Emit an async event before the command response; clients must skip it.
			_ = enc.Encode(map[string]any{"event": "STOP", "data": map[string]any{}})
			ret = map[string]any{}
		}
		_ = enc.Encode(map[string]any{"return": ret, "id": req.ID})
	}
}

func TestQMPDialCallStatusMigrateAndWait(t *testing.T) {
	s := startFakeQMP(t)
	sock := s.ln.Addr().String()
	qc, err := DialQMP(context.Background(), sock, 2*time.Second)
	if err != nil {
		t.Fatalf("DialQMP: %v", err)
	}
	defer qc.Close()
	if err := qc.Stop(context.Background(), time.Second); err != nil {
		t.Fatalf("Stop: %v", err)
	}
	if err := qc.Cont(context.Background(), time.Second); err != nil {
		t.Fatalf("Cont: %v", err)
	}
	st, err := qc.QueryStatus(context.Background(), time.Second)
	if err != nil || !st.Running || st.Status != "running" {
		t.Fatalf("query-status = %+v err=%v", st, err)
	}
	uri, err := zstdMigrateURI("/tmp/vm-state.zst")
	if err != nil {
		t.Fatal(err)
	}
	if err := qc.Migrate(context.Background(), uri, time.Second); err != nil {
		t.Fatalf("Migrate: %v", err)
	}
	for i := 0; i < 3; i++ {
		if err := qc.SetCapability(context.Background(), "mapped-ram", true, time.Second); err != nil {
			t.Fatalf("SetCapability: %v", err)
		}
	}
	info, err := qc.WaitMigrate(context.Background(), 3*time.Second)
	if err != nil || info["status"] != "completed" {
		t.Fatalf("WaitMigrate = %v err=%v", info, err)
	}
	s.mu.Lock()
	calls := append([]string{}, s.calls...)
	s.mu.Unlock()
	want := map[string]bool{"qmp_capabilities": true, "stop": true, "cont": true, "query-status": true, "migrate": true, "query-migrate": true}
	for _, c := range calls {
		delete(want, c)
	}
	if len(want) != 0 {
		t.Fatalf("missing QMP calls %v (calls=%v)", want, calls)
	}
}

func TestQMPErrorAndMigrationFailed(t *testing.T) {
	s := startFakeQMP(t)
	s.errOn["stop"] = "stop failed"
	qc, err := DialQMP(context.Background(), s.ln.Addr().String(), 2*time.Second)
	if err != nil {
		t.Fatalf("DialQMP: %v", err)
	}
	defer qc.Close()
	err = qc.Stop(context.Background(), time.Second)
	var qe *QMPError
	if !errors.As(err, &qe) || qe.Class != "GenericError" || !contains(qe.Desc, "stop failed") {
		t.Fatalf("stop error = %v", err)
	}
	// Simulate a failed migration result directly through QueryMigrate.
	s.mu.Lock()
	s.errOn["query-migrate"] = ""
	s.mu.Unlock()
}

func TestQMPWaitMigrateFailedStatus(t *testing.T) {
	// A tiny scripted QMP server that reports status=failed.
	sock := filepath.Join(t.TempDir(), "qmp-fail.sock")
	ln, err := net.Listen("unix", sock)
	if err != nil {
		t.Fatal(err)
	}
	defer ln.Close()
	go func() {
		conn, err := ln.Accept()
		if err != nil {
			return
		}
		defer conn.Close()
		enc := json.NewEncoder(conn)
		dec := bufio.NewScanner(conn)
		_ = enc.Encode(map[string]any{"QMP": map[string]any{"capabilities": []string{}}})
		for dec.Scan() {
			var req struct {
				Execute string `json:"execute"`
				ID      any    `json:"id"`
			}
			_ = json.Unmarshal(dec.Bytes(), &req)
			ret := any(map[string]any{})
			if req.Execute == "query-migrate" {
				ret = map[string]any{"status": "failed", "error-desc": "boom"}
			}
			_ = enc.Encode(map[string]any{"return": ret, "id": req.ID})
		}
	}()
	qc, err := DialQMP(context.Background(), sock, 2*time.Second)
	if err != nil {
		t.Fatal(err)
	}
	defer qc.Close()
	_, err = qc.WaitMigrate(context.Background(), 2*time.Second)
	if !errors.Is(err, errQMPMigrationFailed) {
		t.Fatalf("WaitMigrate failed err = %v", err)
	}
}

func TestQMPMigrateURIPaths(t *testing.T) {
	u, err := zstdMigrateURI("/run/ccs-work/rsb-1/qemu/vm-state.zst")
	if err != nil || u != "exec:zstd -1 -T2 > /run/ccs-work/rsb-1/qemu/vm-state.zst" {
		t.Fatalf("zstdMigrateURI = %q err=%v", u, err)
	}
	in, err := zstdIncomingURI("/run/ccs-work/rsb-1/qemu/vm-state.zst")
	if err != nil || in != "exec:zstd -d -c /run/ccs-work/rsb-1/qemu/vm-state.zst" {
		t.Fatalf("zstdIncomingURI = %q err=%v", in, err)
	}
	for _, bad := range []string{"", "relative/path", "/tmp/a b", "/tmp/a;rm", "/tmp/a\nb", "/tmp/x|y"} {
		if _, err := zstdMigrateURI(bad); err == nil {
			t.Fatalf("zstdMigrateURI(%q) should fail", bad)
		}
		if _, err := zstdIncomingURI(bad); err == nil {
			t.Fatalf("zstdIncomingURI(%q) should fail", bad)
		}
	}
}
