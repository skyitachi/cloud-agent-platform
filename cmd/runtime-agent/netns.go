package main

import (
	"context"
	"crypto/sha1"
	"encoding/hex"
	"fmt"
	"os"
	"os/exec"
	"strconv"
	"strings"
	"time"
)

// Fixed in-Pod guest identity pinned across Holder Pods so a gVisor checkpoint
// restores onto an identical virtual network topology. See design §4.2.3.
const (
	FixedGuestIP   = "169.254.200.2"
	FixedGatewayIP = "169.254.200.1"
	FixedGuestMAC  = "02:cc:5a:00:00:01"
)

// NetNSState records the Holder Pod side of the internal veth + 1:1 NAT and
// the sandbox netns handed to runsc via the OCI network namespace path.
type NetNSState struct {
	SandboxNS   string `json:"sandbox_ns"`
	SandboxPath string `json:"sandbox_path"`
	GWIf        string `json:"gw_if"`
	GuestIf     string `json:"guest_if"`
	HolderPID   int    `json:"holder_pid"`
	HolderPodIP string `json:"holder_pod_ip"`
}

func netShortID(id string) string {
	sum := sha1.Sum([]byte(id))
	return hex.EncodeToString(sum[:4])
}

func runCmd(ctx context.Context, timeout time.Duration, name string, args ...string) (string, error) {
	cctx, cancel := context.WithTimeout(ctx, timeout)
	defer cancel()
	cmd := exec.CommandContext(cctx, name, args...)
	out, err := cmd.CombinedOutput()
	if err != nil {
		return string(out), fmt.Errorf("%s %s: %v: %s", name, strings.Join(args, " "), err, strings.TrimSpace(string(out)))
	}
	return string(out), nil
}

func holderAlive(pid int) bool {
	if pid <= 0 {
		return false
	}
	_, err := os.Stat(fmt.Sprintf("/proc/%d/ns/net", pid))
	return err == nil
}

func nsenter(pid int, args ...string) []string {
	return append([]string{"-t", strconv.Itoa(pid), "-n"}, args...)
}

func ensureIPForward(ctx context.Context, holderPID int) error {
	out, err := runCmd(ctx, 5*time.Second, "nsenter", nsenter(holderPID, "/bin/sh", "-c", "cat /proc/sys/net/ipv4/ip_forward")...)
	if err == nil && strings.TrimSpace(out) == "1" {
		return nil
	}
	if _, err := runCmd(ctx, 5*time.Second, "nsenter", nsenter(holderPID, "/bin/sh", "-c", "echo 1 > /proc/sys/net/ipv4/ip_forward")...); err != nil {
		// If it is already enabled, tolerating a read-only procfs write is safe.
		if out2, rerr := runCmd(ctx, 5*time.Second, "nsenter", nsenter(holderPID, "/bin/sh", "-c", "cat /proc/sys/net/ipv4/ip_forward")...); rerr == nil && strings.TrimSpace(out2) == "1" {
			return nil
		}
		return fmt.Errorf("enable ip_forward in holder netns: %w", err)
	}
	return nil
}

func iptablesEnsure(ctx context.Context, holderPID int, table string, spec ...string) error {
	check := append([]string{"-t", table, "-C"}, spec...)
	if _, err := runCmd(ctx, 5*time.Second, "nsenter", nsenter(holderPID, append([]string{"iptables"}, check...)...)...); err == nil {
		return nil
	}
	add := append([]string{"-t", table, "-A"}, spec...)
	_, err := runCmd(ctx, 5*time.Second, "nsenter", nsenter(holderPID, append([]string{"iptables"}, add...)...)...)
	return err
}

func iptablesDelete(ctx context.Context, holderPID int, table string, spec ...string) {
	del := append([]string{"-t", table, "-D"}, spec...)
	_, _ = runCmd(ctx, 3*time.Second, "nsenter", nsenter(holderPID, append([]string{"iptables"}, del...)...)...)
}

// setupFixedIPNetns creates:
//   - a dedicated sandbox network namespace containing lo UP + eth0 with the
//     deterministic guest IP/MAC/gateway (runsc --network=sandbox scrapes it);
//   - a veth pair whose peer lives in the Holder Pod netns with 169.254.200.1/30;
//   - iptables 1:1 DNAT/SNAT in the Holder Pod netns between the Pod CNI IP
//     and the fixed guest IP.
func setupFixedIPNetns(ctx context.Context, holderPID int, podIP, sandboxID string) (*NetNSState, error) {
	if holderPID <= 0 || !holderAlive(holderPID) {
		return nil, fmt.Errorf("holder pod process %d is not alive", holderPID)
	}
	if strings.TrimSpace(podIP) == "" {
		return nil, fmt.Errorf("holder pod IP is required")
	}
	short := netShortID(sandboxID)
	ns := "ccs-" + short
	gwIf := "ccsgw" + short
	guestIf := "eth0"
	st := &NetNSState{
		SandboxNS: ns, SandboxPath: "/run/netns/" + ns,
		GWIf: gwIf, GuestIf: guestIf,
		HolderPID: holderPID, HolderPodIP: podIP,
	}
	// Remove any stale namespace/interface from an interrupted earlier attempt.
	_ = runCmdNoErr(ctx, 3*time.Second, "ip", "netns", "del", ns)
	_ = runCmdNoErr(ctx, 3*time.Second, "nsenter", nsenter(holderPID, "ip", "link", "del", gwIf)...)

	if _, err := runCmd(ctx, 5*time.Second, "ip", "netns", "add", ns); err != nil {
		return nil, fmt.Errorf("create sandbox netns: %w", err)
	}
	ok := false
	defer func() {
		if !ok {
			cleanupFixedIPNetns(context.Background(), st)
		}
	}()
	if _, err := runCmd(ctx, 5*time.Second, "nsenter", nsenter(holderPID, "ip", "link", "set", "lo", "up")...); err != nil {
		return nil, fmt.Errorf("holder lo up: %w", err)
	}
	if err := ensureIPForward(ctx, holderPID); err != nil {
		return nil, err
	}
	if _, err := runCmd(ctx, 5*time.Second, "nsenter", nsenter(holderPID, "ip", "link", "add", gwIf, "type", "veth", "peer", "name", guestIf, "netns", ns)...); err != nil {
		return nil, fmt.Errorf("create veth pair: %w", err)
	}
	if _, err := runCmd(ctx, 5*time.Second, "nsenter", nsenter(holderPID, "ip", "addr", "add", FixedGatewayIP+"/30", "dev", gwIf)...); err != nil {
		return nil, fmt.Errorf("configure gateway veth: %w", err)
	}
	if _, err := runCmd(ctx, 5*time.Second, "nsenter", nsenter(holderPID, "ip", "link", "set", gwIf, "up")...); err != nil {
		return nil, fmt.Errorf("up gateway veth: %w", err)
	}
	guestCmds := [][]string{
		{"ip", "link", "set", "lo", "up"},
		{"ip", "link", "set", guestIf, "address", FixedGuestMAC},
		{"ip", "addr", "add", FixedGuestIP + "/30", "dev", guestIf},
		{"ip", "link", "set", guestIf, "up"},
		{"ip", "route", "add", "default", "via", FixedGatewayIP},
	}
	for _, args := range guestCmds {
		full := append([]string{"netns", "exec", ns}, args...)
		if _, err := runCmd(ctx, 5*time.Second, "ip", full...); err != nil {
			return nil, fmt.Errorf("configure sandbox netns: %w", err)
		}
	}
	// 1:1 NAT in the Holder Pod netns.
	natRules := [][]string{
		{"PREROUTING", "-d", podIP + "/32", "-j", "DNAT", "--to-destination", FixedGuestIP},
		{"POSTROUTING", "-s", FixedGuestIP + "/32", "-j", "SNAT", "--to-source", podIP},
	}
	for _, rule := range natRules {
		if err := iptablesEnsure(ctx, holderPID, "nat", rule...); err != nil {
			return nil, fmt.Errorf("install NAT rule: %w", err)
		}
	}
	for _, spec := range [][]string{
		{"FORWARD", "-i", gwIf, "-j", "ACCEPT"},
		{"FORWARD", "-o", gwIf, "-j", "ACCEPT"},
	} {
		_ = iptablesEnsure(ctx, holderPID, "filter", spec...)
	}
	ok = true
	return st, nil
}

func runCmdNoErr(ctx context.Context, timeout time.Duration, name string, args ...string) error {
	_, err := runCmd(ctx, timeout, name, args...)
	return err
}

func cleanupFixedIPNetns(ctx context.Context, st *NetNSState) {
	if st == nil {
		return
	}
	if st.GWIf != "" && holderAlive(st.HolderPID) {
		if st.HolderPodIP != "" {
			iptablesDelete(ctx, st.HolderPID, "nat", "PREROUTING", "-d", st.HolderPodIP+"/32", "-j", "DNAT", "--to-destination", FixedGuestIP)
			iptablesDelete(ctx, st.HolderPID, "nat", "POSTROUTING", "-s", FixedGuestIP+"/32", "-j", "SNAT", "--to-source", st.HolderPodIP)
		}
		iptablesDelete(ctx, st.HolderPID, "filter", "FORWARD", "-i", st.GWIf, "-j", "ACCEPT")
		iptablesDelete(ctx, st.HolderPID, "filter", "FORWARD", "-o", st.GWIf, "-j", "ACCEPT")
		_ = runCmdNoErr(ctx, 3*time.Second, "nsenter", nsenter(st.HolderPID, "ip", "link", "del", st.GWIf)...)
	}
	if st.SandboxNS != "" {
		_ = runCmdNoErr(ctx, 3*time.Second, "ip", "netns", "del", st.SandboxNS)
	}
}

// runInHolderNetns executes a helper subcommand inside the Holder Pod's network
// namespace. It is used for /healthz and /v1/runtime/quiesce so neither depends
// on Kubernetes NetworkPolicy ingress from the host-network agent Pod.
func runInHolderNetns(ctx context.Context, holderPID int, exe string, args ...string) (string, error) {
	nsArgs := append([]string{"-t", strconv.Itoa(holderPID), "-n", exe}, args...)
	return runCmd(ctx, 10*time.Second, "nsenter", nsArgs...)
}

// TapNetState records the Holder-netns TAP interface + 1:1 NAT used by Kata VMs.
type TapNetState struct {
	TapName     string `json:"tap_name"`
	HolderPID   int    `json:"holder_pid"`
	HolderPodIP string `json:"holder_pod_ip"`
	GuestIP     string `json:"guest_ip"`
}

func kataTapName(sandboxID string) string {
	return "ccstap" + netShortID(sandboxID)
}

// setupFixedIPTapNetns creates a TAP device inside the Holder Pod netns with
// fixed host-side 169.254.200.1/30 + 1:1 DNAT/SNAT to the Holder Pod CNI IP.
func setupFixedIPTapNetns(ctx context.Context, holderPID int, podIP, sandboxID string) (*TapNetState, error) {
	if holderPID <= 0 || !holderAlive(holderPID) {
		return nil, fmt.Errorf("holder pod process %d is not alive", holderPID)
	}
	if strings.TrimSpace(podIP) == "" {
		return nil, fmt.Errorf("holder pod IP is required")
	}
	tap := kataTapName(sandboxID)
	st := &TapNetState{TapName: tap, HolderPID: holderPID, HolderPodIP: podIP, GuestIP: FixedGuestIP}
	nsExec := func(timeout time.Duration, args ...string) (int, string, error) {
		full := append([]string{"-t", strconv.Itoa(holderPID), "-n", "--"}, args...)
		cctx, cancel := context.WithTimeout(ctx, timeout)
		defer cancel()
		cmd := exec.CommandContext(cctx, "nsenter", full...)
		out, err := cmd.CombinedOutput()
		code := 0
		if err != nil {
			if ee, ok := err.(*exec.ExitError); ok {
				code = ee.ExitCode()
			} else {
				code = -1
			}
		}
		return code, string(out), err
	}
	if _, _, err := nsExec(5*time.Second, "ip", "link", "set", "lo", "up"); err != nil {
		return nil, fmt.Errorf("holder lo up: %w", err)
	}
	_, _, _ = nsExec(5*time.Second, "ip", "addr", "add", "127.0.0.1/8", "dev", "lo")
	if err := ensureIPForward(ctx, holderPID); err != nil {
		return nil, err
	}
	_, _, _ = nsExec(5*time.Second, "ip", "link", "del", tap)
	if _, out, err := nsExec(5*time.Second, "ip", "tuntap", "add", "dev", tap, "mode", "tap"); err != nil {
		return nil, fmt.Errorf("create tap %s: %w: %s", tap, err, strings.TrimSpace(out))
	}
	if _, out, err := nsExec(5*time.Second, "ip", "addr", "add", FixedGatewayIP+"/30", "dev", tap); err != nil {
		return nil, fmt.Errorf("configure tap %s: %w: %s", tap, err, strings.TrimSpace(out))
	}
	if _, out, err := nsExec(5*time.Second, "ip", "link", "set", tap, "up"); err != nil {
		return nil, fmt.Errorf("up tap %s: %w: %s", tap, err, strings.TrimSpace(out))
	}
	for _, rule := range [][]string{
		{"PREROUTING", "-d", podIP + "/32", "-j", "DNAT", "--to-destination", FixedGuestIP},
		{"POSTROUTING", "-s", FixedGuestIP + "/32", "-j", "SNAT", "--to-source", podIP},
	} {
		check := append([]string{"iptables", "-w", "-t", "nat", "-C"}, rule...)
		if rc, _, _ := nsExec(5*time.Second, check...); rc != 0 {
			add := append([]string{"iptables", "-w", "-t", "nat", "-A"}, rule...)
			if _, out, err := nsExec(5*time.Second, add...); err != nil {
				cleanupFixedIPTapNetns(context.Background(), st)
				return nil, fmt.Errorf("install NAT rule %v: %w: %s", rule, err, strings.TrimSpace(out))
			}
		}
	}
	for _, spec := range [][]string{
		{"FORWARD", "-i", tap, "-j", "ACCEPT"},
		{"FORWARD", "-o", tap, "-j", "ACCEPT"},
	} {
		check := append([]string{"iptables", "-w", "-t", "filter", "-C"}, spec...)
		if rc, _, _ := nsExec(5*time.Second, check...); rc != 0 {
			add := append([]string{"iptables", "-w", "-t", "filter", "-A"}, spec...)
			_, _, _ = nsExec(5*time.Second, add...)
		}
	}
	return st, nil
}

func cleanupFixedIPTapNetns(ctx context.Context, st *TapNetState) {
	if st == nil || st.TapName == "" || st.HolderPID <= 0 || !holderAlive(st.HolderPID) {
		return
	}
	nsExec := func(args ...string) {
		full := append([]string{"-t", strconv.Itoa(st.HolderPID), "-n", "--"}, args...)
		cctx, cancel := context.WithTimeout(ctx, 3*time.Second)
		defer cancel()
		_ = exec.CommandContext(cctx, "nsenter", full...).Run()
	}
	if st.HolderPodIP != "" {
		nsExec("iptables", "-w", "-t", "nat", "-D", "PREROUTING", "-d", st.HolderPodIP+"/32", "-j", "DNAT", "--to-destination", FixedGuestIP)
		nsExec("iptables", "-w", "-t", "nat", "-D", "POSTROUTING", "-s", FixedGuestIP+"/32", "-j", "SNAT", "--to-source", st.HolderPodIP)
	}
	nsExec("iptables", "-w", "-t", "filter", "-D", "FORWARD", "-i", st.TapName, "-j", "ACCEPT")
	nsExec("iptables", "-w", "-t", "filter", "-D", "FORWARD", "-o", st.TapName, "-j", "ACCEPT")
	nsExec("ip", "link", "del", st.TapName)
}
