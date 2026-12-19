package main

import (
	"fmt"
	"os"
	"path/filepath"
	"sort"
	"strconv"
	"strings"
)

// findHolderPIDForPod locates a process in the Holder Pod cgroup and returns
// its PID (used for the Pod network namespace / /proc/<pid>/root resolv.conf).
// The runtime-agent runs with hostPID=true.
func findHolderPIDForPod(podUID string) (int, error) {
	norm := "pod" + strings.ReplaceAll(strings.ToLower(podUID), "-", "_")
	raw := strings.ToLower(podUID)
	hostNet, _ := os.Readlink("/proc/1/ns/net")
	entries, err := os.ReadDir("/proc")
	if err != nil {
		return 0, err
	}
	var candidates []int
	for _, e := range entries {
		if !e.IsDir() {
			continue
		}
		pid, err := strconv.Atoi(e.Name())
		if err != nil || pid <= 0 {
			continue
		}
		b, err := os.ReadFile(filepath.Join("/proc", e.Name(), "cgroup"))
		if err != nil {
			continue
		}
		cg := strings.ToLower(string(b))
		if strings.Contains(cg, norm) || (raw != "" && strings.Contains(cg, raw)) {
			if _, err := os.Stat(filepath.Join("/proc", e.Name(), "ns", "net")); err == nil {
				candidates = append(candidates, pid)
			}
		}
	}
	if len(candidates) == 0 {
		return 0, fmt.Errorf("no process found for holder pod UID %s", podUID)
	}
	sort.Ints(candidates)
	for _, pid := range candidates {
		link, _ := os.Readlink(fmt.Sprintf("/proc/%d/ns/net", pid))
		if link != "" && link != hostNet {
			return pid, nil
		}
	}
	return candidates[0], nil
}

// holderVolumePathsFor resolves the Holder Pod emptyDir host paths.
func holderVolumePathsFor(podUID, kubeletPodsDir string) (workspace, agentHome string, err error) {
	roots := []string{kubeletPodsDir}
	if kubeletPodsDir == "/var/lib/kubelet/pods" {
		roots = append(roots, "/vol2/rancher/k3s/agent/kubelet/pods")
	}
	for _, root := range roots {
		if root == "" {
			continue
		}
		podDir := filepath.Join(root, podUID, "volumes", "kubernetes.io~empty-dir")
		ws := filepath.Join(podDir, "workspace")
		ah := filepath.Join(podDir, "agent-home")
		if st, e1 := os.Stat(ws); e1 == nil && st.IsDir() {
			if st2, e2 := os.Stat(ah); e2 == nil && st2.IsDir() {
				return ws, ah, nil
			}
		}
		if entries, e := os.ReadDir(podDir); e == nil {
			for _, ent := range entries {
				name := ent.Name()
				switch {
				case strings.Contains(name, "workspace"):
					ws = filepath.Join(podDir, name)
				case strings.Contains(name, "agent-home"):
					ah = filepath.Join(podDir, name)
				}
			}
			if st, e1 := os.Stat(ws); e1 == nil && st.IsDir() {
				if st2, e2 := os.Stat(ah); e2 == nil && st2.IsDir() {
					return ws, ah, nil
				}
			}
		}
	}
	return "", "", fmt.Errorf("holder pod emptyDir volumes not found for pod UID %s under %s", podUID, kubeletPodsDir)
}

// parseResolvConf returns nameservers, search domains, and ndots from a
// resolv.conf body (holding pod / kubelet generated format).
func parseResolvConf(body string) (dns []string, search []string, ndots int) {
	ndots = 4
	for _, line := range strings.Split(body, "\n") {
		line = strings.TrimSpace(line)
		if line == "" || strings.HasPrefix(line, "#") || strings.HasPrefix(line, ";") {
			continue
		}
		fields := strings.Fields(line)
		if len(fields) < 2 {
			continue
		}
		switch fields[0] {
		case "nameserver":
			dns = append(dns, fields[1])
		case "search":
			search = append(search, fields[1:]...)
		case "options":
			for _, opt := range fields[1:] {
				if strings.HasPrefix(opt, "ndots:") {
					if n, err := strconv.Atoi(strings.TrimPrefix(opt, "ndots:")); err == nil && n >= 0 {
						ndots = n
					}
				}
			}
		}
	}
	if len(dns) == 0 {
		dns = []string{"10.43.0.10"}
	}
	if len(search) == 0 {
		search = []string{"default.svc.cluster.local", "svc.cluster.local", "cluster.local"}
	}
	return dns, search, ndots
}

func readHolderResolv(holderPID int) (dns []string, search []string, ndots int) {
	for _, p := range []string{
		fmt.Sprintf("/proc/%d/root/etc/resolv.conf", holderPID),
		"/etc/resolv.conf",
	} {
		if b, err := os.ReadFile(p); err == nil && strings.Contains(string(b), "nameserver") {
			return parseResolvConf(string(b))
		}
	}
	return parseResolvConf("")
}
