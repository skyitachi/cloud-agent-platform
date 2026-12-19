package main

import (
	"context"
	"os"
	"path/filepath"
	"strings"
	"testing"
)

func TestKataTapNameAndConstants(t *testing.T) {
	name := kataTapName("rsb-1234567890")
	if !strings.HasPrefix(name, "ccstap") || len(name) > 15 {
		t.Fatalf("tap name %q len=%d", name, len(name))
	}
	if name != kataTapName("rsb-1234567890") {
		t.Fatal("tap name must be deterministic")
	}
	if name == kataTapName("rsb-other") {
		t.Fatal("different sandbox ids should map to different tap names")
	}
	if FixedGuestIP != "169.254.200.2" || FixedGatewayIP != "169.254.200.1" || FixedGuestMAC != "02:cc:5a:00:00:01" {
		t.Fatalf("fixed guest identity changed: %s %s %s", FixedGuestIP, FixedGatewayIP, FixedGuestMAC)
	}
}

func TestFixedIPTapNetnsValidation(t *testing.T) {
	if _, err := setupFixedIPTapNetns(context.Background(), 0, "10.42.0.5", "rsb-1"); err == nil {
		t.Fatal("holder pid 0 should fail")
	}
	if _, err := setupFixedIPTapNetns(context.Background(), 99999999, "10.42.0.5", "rsb-1"); err == nil {
		t.Fatal("dead holder pid should fail")
	}
	// With a live pid but empty pod IP, validation should fail before nsenter.
	if _, err := setupFixedIPTapNetns(context.Background(), os.Getpid(), "", "rsb-1"); err == nil {
		t.Fatal("empty pod IP should fail")
	}
	// Cleanup on nil/dead state must be a safe no-op.
	cleanupFixedIPTapNetns(context.Background(), nil)
	cleanupFixedIPTapNetns(context.Background(), &TapNetState{TapName: "ccstapx", HolderPID: 99999999})
}

func TestParseResolvConfAndDefaults(t *testing.T) {
	body := `# comment
nameserver 10.43.0.10
nameserver 1.1.1.1
search default.svc.cluster.local svc.cluster.local cluster.local
options ndots:2 timeout:2
`
	dns, search, ndots := parseResolvConf(body)
	if len(dns) != 2 || dns[1] != "1.1.1.1" || len(search) != 3 || ndots != 2 {
		t.Fatalf("parsed dns=%v search=%v ndots=%d", dns, search, ndots)
	}
	dns, search, ndots = parseResolvConf("garbage\n")
	if len(dns) != 1 || dns[0] != "10.43.0.10" || len(search) == 0 || ndots != 4 {
		t.Fatalf("default resolv = %v %v %d", dns, search, ndots)
	}
}

func TestHolderVolumePathsAndUnknownHolderPID(t *testing.T) {
	root := t.TempDir()
	podUID := "uid-test"
	ws := filepath.Join(root, podUID, "volumes", "kubernetes.io~empty-dir", "workspace")
	ah := filepath.Join(root, podUID, "volumes", "kubernetes.io~empty-dir", "agent-home")
	if err := os.MkdirAll(ws, 0o755); err != nil {
		t.Fatal(err)
	}
	if err := os.MkdirAll(ah, 0o755); err != nil {
		t.Fatal(err)
	}
	gotWS, gotAH, err := holderVolumePathsFor(podUID, root)
	if err != nil || gotWS != ws || gotAH != ah {
		t.Fatalf("holderVolumePathsFor = %q %q err=%v", gotWS, gotAH, err)
	}
	if _, _, err := holderVolumePathsFor("missing-uid", root); err == nil {
		t.Fatal("missing holder volumes should fail")
	}
	if _, err := findHolderPIDForPod("definitely-no-such-pod-uid"); err == nil {
		t.Fatal("unknown holder pod UID should fail")
	}
}
