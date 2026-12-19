package main

import (
	"context"
	"errors"
	"log"
	"os"
	"path/filepath"
	"sort"
	"strconv"
	"strings"
	"syscall"
	"time"
)

func itoa(n int) string                 { return strconv.Itoa(n) }
func strconvAtoi(s string) (int, error) { return strconv.Atoi(s) }
func syscallKill9(pid int) error        { return syscall.Kill(pid, syscall.SIGKILL) }
func isCorruptStateErr(err error) bool  { return errors.Is(err, errCorruptRuntimeState) }

// sweepWorkdirs removes agent-owned orphan work directories not in live set.
func sweepWorkdirs(ctx context.Context, workDir string, live map[string]bool, rep *ReconcileReport) {
	if workDir == "" {
		return
	}
	entries, err := os.ReadDir(workDir)
	if err != nil {
		return
	}
	for _, e := range entries {
		name := e.Name()
		if !e.IsDir() || !isOwnedWorkdirName(name) {
			continue
		}
		full := filepath.Clean(filepath.Join(workDir, name))
		if live[full] {
			continue
		}
		log.Printf("[driver] reconcile: cleaning orphan workdir %s", full)
		unmountRootfsOverlay(filepath.Join(full, "rootfs"))
		_ = os.RemoveAll(full)
		if rep != nil {
			rep.OrphanWorkdirs = append(rep.OrphanWorkdirs, name)
		}
	}
}

// sweepNetns removes agent-owned orphan netns bind mounts not in live set.
func sweepNetns(ctx context.Context, netnsDir string, live map[string]bool, rep *ReconcileReport) {
	if netnsDir == "" {
		return
	}
	entries, err := os.ReadDir(netnsDir)
	if err != nil {
		return
	}
	d := &GVisorDriver{netnsDir: netnsDir}
	for _, e := range entries {
		name := e.Name()
		if !isOwnedSandboxName(name) || live[name] {
			continue
		}
		full := filepath.Join(netnsDir, name)
		log.Printf("[driver] reconcile: cleaning orphan netns %s", full)
		d.cleanupLocalNetnsPath(name, full)
		if rep != nil {
			rep.OrphanNetns = append(rep.OrphanNetns, name)
		}
	}
}

// sweepCgroups removes orphan ccs-sandbox-* cgroups under kubepods slices.
func sweepCgroups(ctx context.Context, cgroupRoot string, live map[string]bool, rep *ReconcileReport) {
	if cgroupRoot == "" {
		return
	}
	for _, cg := range scanCgroupSandboxDirs(cgroupRoot) {
		clean := filepath.Clean(cg)
		if live[clean] {
			continue
		}
		log.Printf("[driver] reconcile: cleaning orphan cgroup %s", clean)
		cleanupCgroupPath(clean)
		if rep != nil {
			rep.OrphanCgroups = append(rep.OrphanCgroups, clean)
		}
	}
}

// ReconcileState performs Kata-specific startup reconciliation: rehydrates live
// QEMU VMs (verifying PID/cmdline/QMP status/Holder Pod/cgroup) and cleans
// stale entries. Untracked orphan sweeps run via SweepOrphans + shared sweep.
func (d *KataDriver) ReconcileState(ctx context.Context, opts ReconcileOptions) (ReconcileReport, error) {
	var rep ReconcileReport
	states, lerr := d.stateStore.LoadClass(KataRuntimeClass)
	if lerr != nil {
		log.Printf("[kata] load state: %v", lerr)
		if !isCorruptStateErr(lerr) {
			return rep, lerr
		}
		states = map[string]*SandboxRecord{}
	}
	rep.Loaded = len(states)
	live := map[string]*SandboxRecord{}
	liveCgroups := map[string]bool{}
	liveWorkdirs := map[string]bool{}
	now := time.Now().UTC()
	for id, st := range states {
		if st == nil || st.Kata == nil {
			continue
		}
		reason := ""
		qpid := st.Kata.QEMUPID
		if qpid <= 0 {
			qpid = st.SandboxPID
		}
		if qpid <= 0 || !pidAlive(qpid) {
			reason = "qemu_not_running"
		} else if cmdline, rerr := os.ReadFile(filepath.Join("/proc", itoa(qpid), "cmdline")); rerr != nil || !strings.Contains(string(cmdline), "qemu-system-x86_64") || !strings.Contains(string(cmdline), "ccs-"+id) {
			reason = "qemu_cmdline_mismatch"
		} else if strings.TrimSpace(st.Holder.PodUID) == "" {
			reason = "holder_pod_unknown"
		} else if opts.PodsKnown && !opts.LivePods[st.Holder.PodUID] {
			reason = "holder_pod_gone"
		}
		var holderPID int
		if reason == "" {
			hpid, herr := d.lookupHolderPID(st.Holder.PodUID)
			if herr != nil {
				reason = "holder_process_gone"
			} else {
				holderPID = hpid
			}
		}
		if reason == "" {
			// Verify QMP query-status reports running.
			qc, qerr := DialQMP(ctx, st.Kata.QMPSocket, 2*time.Second)
			if qerr != nil {
				reason = "qmp_unreachable"
			} else {
				qs, serr := qc.QueryStatus(ctx, 2*time.Second)
				_ = qc.Close()
				if serr != nil || !qs.Running {
					reason = "qmp_not_running"
				}
			}
		}
		if reason == "" {
			st.HolderPID = holderPID
			st.SandboxPID = qpid
			st.Kata.QEMUPID = qpid
			if st.WorkDir == "" {
				st.WorkDir = filepath.Join(d.cfg.WorkDir, id)
			}
			if st.CgroupPath == "" {
				if sliceDir, _, cerr := resolveHolderPodCgroup(d.cgroupRoot, holderPID, st.Holder.PodUID); cerr == nil {
					st.CgroupPath = kataSandboxCgroupPath(sliceDir, id)
				}
			}
			st.UpdatedAt = now
			live[id] = st
			rep.Rehydrated++
			rep.LiveIDs = append(rep.LiveIDs, id)
			if st.CgroupPath != "" {
				liveCgroups[filepath.Clean(st.CgroupPath)] = true
				rep.LiveCgroups = append(rep.LiveCgroups, filepath.Clean(st.CgroupPath))
			}
			wd := filepath.Clean(st.WorkDir)
			liveWorkdirs[wd] = true
			rep.LiveWorkdirs = append(rep.LiveWorkdirs, wd)
			continue
		}
		log.Printf("[kata] reconcile: cleaning stale sandbox %s (%s)", id, reason)
		if holderPID > 0 {
			st.HolderPID = holderPID
		}
		d.cleanupRuntime(ctx, st, true)
		rep.Cleaned = append(rep.Cleaned, id+":"+reason)
	}
	sort.Strings(rep.LiveIDs)
	sort.Strings(rep.LiveWorkdirs)
	sort.Strings(rep.LiveCgroups)
	d.mu.Lock()
	d.states = live
	serr := d.saveStateLocked()
	d.mu.Unlock()
	if serr != nil {
		return rep, serr
	}
	return rep, nil
}

// SweepOrphans kills QEMU processes/QMP sockets that belong to our IDs but are
// not present in the protected live union across all drivers.
func (d *KataDriver) SweepOrphans(ctx context.Context, protected ProtectedResources, rep *ReconcileReport) {
	entries, err := os.ReadDir("/proc")
	if err == nil {
		for _, e := range entries {
			if !e.IsDir() {
				continue
			}
			if _, err := strconvAtoi(e.Name()); err != nil {
				continue
			}
			raw, rerr := os.ReadFile(filepath.Join("/proc", e.Name(), "cmdline"))
			if rerr != nil {
				continue
			}
			cmd := string(raw)
			if !strings.Contains(cmd, "qemu-system-x86_64") {
				continue
			}
			name := ""
			parts := strings.Split(cmd, "\x00")
			for i := 0; i < len(parts)-1; i++ {
				if parts[i] == "-name" && strings.HasPrefix(parts[i+1], "ccs-") {
					name = strings.TrimPrefix(parts[i+1], "ccs-")
					break
				}
			}
			if name == "" || protected.IDs[name] || !isOwnedSandboxName(name) {
				continue
			}
			pid, _ := strconvAtoi(e.Name())
			log.Printf("[kata] reconcile: killing orphan qemu %s pid=%d", name, pid)
			_ = syscallKill9(pid)
			if rep != nil {
				rep.OrphanQemu = append(rep.OrphanQemu, name)
			}
		}
	}
	if entries, err := os.ReadDir(d.qmpDir); err == nil {
		for _, e := range entries {
			name := e.Name()
			if !strings.HasSuffix(name, ".qmp") {
				continue
			}
			id := strings.TrimSuffix(name, ".qmp")
			if protected.IDs[id] || !isOwnedSandboxName(id) {
				continue
			}
			_ = os.Remove(filepath.Join(d.qmpDir, name))
		}
	}
}

// Reconcile is the single-driver wrapper used by tests/dev.
func (d *KataDriver) Reconcile(ctx context.Context, opts ReconcileOptions) (ReconcileReport, error) {
	rep, err := d.ReconcileState(ctx, opts)
	if err != nil {
		return rep, err
	}
	if opts.SkipOrphanSweep {
		return rep, nil
	}
	prot := newProtectedResources()
	prot.addReport(rep)
	d.SweepOrphans(ctx, prot, &rep)
	sweepWorkdirs(ctx, d.cfg.WorkDir, prot.Workdirs, &rep)
	sweepNetns(ctx, d.netnsDir, prot.Netns, &rep)
	sweepCgroups(ctx, d.cgroupRoot, prot.Cgroups, &rep)
	return rep, nil
}
