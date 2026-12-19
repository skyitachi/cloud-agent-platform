// Command runtime-agent is the privileged per-node runtime control agent for
// the Agent Substrate. M3 implements both the M2 gVisor (runsc) memory
// snapshot driver (Candidate 1 rootfs mode) and the Kata Containers + QEMU
// memory snapshot driver (fixed PCI layout, sparse ext4 virtio-blk overlay,
// exec:zstd QMP migration). Node-local caching remains deferred per Decision #3.
package main

import (
	"context"
	"crypto/subtle"
	"crypto/tls"
	"crypto/x509"
	"encoding/json"
	"errors"
	"flag"
	"fmt"
	"io"
	"log"
	"net/http"
	"os"
	"os/signal"
	"path/filepath"
	"runtime"
	"strings"
	"syscall"
	"time"
)

type Config struct {
	Addr                string
	Namespace           string
	WorkDir             string
	RunscRoot           string
	ImageRootfs         string
	ImageDigestFile     string
	ImageBuildTagFile   string
	KubeletPodsDir      string
	ContainerdTaskDir   string
	NodeName            string
	Token               string
	DisablePodWatch     bool
	StateFile           string
	NetnsDir            string
	CgroupRoot          string
	StateStore          *StateStore
	KataEnabled         bool
	KataQEMUBin         string
	KataKernel          string
	KataInitrd          string
	KataBaseRootfs      string
	KataMigrationMode   string
	KataSharedDir       string
	KataQMPDir          string
	KataDefaultVCPUs    int
	KataDefaultMemMB    int
	KataOverlayDiskMB   int
	KataWorkspaceDiskMB int
	S3                  S3Config
}

func envOr(key, def string) string {
	if v := strings.TrimSpace(os.Getenv(key)); v != "" {
		return v
	}
	return def
}

func helperMain(args []string) int {
	if len(args) < 1 {
		fmt.Fprintln(os.Stderr, "helper mode requires healthcheck|quiesce")
		return 2
	}
	client := &http.Client{Timeout: 3 * time.Second, Transport: &http.Transport{Proxy: nil}}
	switch args[0] {
	case "healthcheck":
		if len(args) < 2 {
			return 2
		}
		req, err := http.NewRequest(http.MethodGet, args[1], nil)
		if err != nil {
			fmt.Fprintln(os.Stderr, err)
			return 1
		}
		req.Header.Set("Connection", "close")
		resp, err := client.Do(req)
		if err != nil {
			fmt.Fprintln(os.Stderr, err)
			return 1
		}
		defer resp.Body.Close()
		_, _ = io.Copy(io.Discard, io.LimitReader(resp.Body, 4096))
		if resp.StatusCode == http.StatusOK {
			return 0
		}
		fmt.Fprintf(os.Stderr, "healthcheck HTTP %d\n", resp.StatusCode)
		return 1
	case "quiesce":
		if len(args) < 2 {
			return 2
		}
		req, err := http.NewRequest(http.MethodPost, args[1], strings.NewReader("{}"))
		if err != nil {
			fmt.Fprintln(os.Stderr, err)
			return 1
		}
		req.Header.Set("Content-Type", "application/json")
		req.Header.Set("Connection", "close")
		resp, err := client.Do(req)
		if err != nil {
			fmt.Fprintln(os.Stderr, err)
			return 1
		}
		defer resp.Body.Close()
		body, _ := io.ReadAll(io.LimitReader(resp.Body, 4096))
		if resp.StatusCode == http.StatusOK {
			return 0
		}
		fmt.Fprintf(os.Stderr, "quiesce HTTP %d: %s\n", resp.StatusCode, strings.TrimSpace(string(body)))
		return 1
	default:
		fmt.Fprintf(os.Stderr, "unknown helper mode %q\n", args[0])
		return 2
	}
}

type Agent struct {
	cfg        Config
	s3         *S3Store
	drivers    map[string]Driver
	stateStore *StateStore
}

var driverClassOrder = []string{KataRuntimeClass, GVisorRuntimeClass}

func (a *Agent) probeAll(ctx context.Context) NodeRuntimeInfo {
	out := NodeRuntimeInfo{
		NodeName:        a.cfg.NodeName,
		Arch:            runtime.GOARCH,
		RuntimeVersions: map[string]string{},
		SupportsMemory:  map[string]bool{},
	}
	for _, rc := range []string{GVisorRuntimeClass, KataRuntimeClass} {
		d, ok := a.drivers[rc]
		if !ok {
			if rc == KataRuntimeClass {
				out.SupportsMemory[rc] = false
			}
			continue
		}
		info, err := d.ProbeInfo(ctx)
		if err != nil {
			log.Printf("[agent] probe %s: %v", rc, err)
			out.SupportsMemory[rc] = false
			continue
		}
		if info.RuntimeVersion != "" {
			out.RuntimeVersions[rc] = info.RuntimeVersion
		}
		out.SupportsMemory[rc] = info.SupportsMemory
		if rc == GVisorRuntimeClass {
			out.RootfsMode = info.RootfsMode
		}
		if out.ImageDigest == "" || out.ImageDigest == "unknown" {
			out.ImageDigest = info.ImageDigest
		}
		if out.BuildTag == "" || out.BuildTag == "unknown" {
			out.BuildTag = info.BuildTag
		}
	}
	return out
}

func (a *Agent) driverFor(class string) (Driver, error) {
	class = strings.TrimSpace(class)
	if class == "" {
		class = GVisorRuntimeClass
	}
	d, ok := a.drivers[class]
	if !ok {
		return nil, fmt.Errorf("%w: runtime_class %q is not enabled on this node", ErrUnsupported, class)
	}
	return d, nil
}

func (a *Agent) classForSandbox(id, hint string) string {
	if strings.TrimSpace(hint) != "" {
		return strings.TrimSpace(hint)
	}
	if a.stateStore != nil {
		if rc, ok := a.stateStore.RecordClass(id); ok && rc != "" {
			return rc
		}
	}
	return ""
}

func writeDriverErr(w http.ResponseWriter, err error) {
	code := http.StatusInternalServerError
	errCode := ""
	switch {
	case errors.Is(err, ErrHardwareProfileMismatch):
		code = http.StatusConflict
		errCode = "hardware_profile_mismatch"
	case errors.Is(err, ErrUnsupported):
		code = http.StatusNotImplemented
		errCode = "unsupported"
	case errors.Is(err, ErrCorruptSnapshot):
		code = http.StatusUnprocessableEntity
		errCode = "snapshot_corrupt"
	case errors.Is(err, ErrSnapshotNotFound):
		code = http.StatusNotFound
		errCode = "snapshot_not_found"
	}
	body := map[string]any{"error": err.Error()}
	if errCode != "" {
		body["code"] = errCode
	}
	writeJSON(w, code, body)
}

func writeJSON(w http.ResponseWriter, code int, v any) {
	w.Header().Set("Content-Type", "application/json")
	w.WriteHeader(code)
	_ = json.NewEncoder(w).Encode(v)
}

func writeErr(w http.ResponseWriter, code int, msg string) {
	writeJSON(w, code, map[string]any{"error": msg})
}

func decodeJSON(r *http.Request, v any) error {
	defer r.Body.Close()
	dec := json.NewDecoder(io.LimitReader(r.Body, 4<<20))
	if err := dec.Decode(v); err != nil {
		if errors.Is(err, io.EOF) {
			return nil
		}
		return err
	}
	return nil
}

func (a *Agent) authed(fn http.HandlerFunc) http.HandlerFunc {
	return func(w http.ResponseWriter, r *http.Request) {
		if a.cfg.Token == "" {
			writeErr(w, http.StatusServiceUnavailable, "runtime agent token not configured")
			return
		}
		tok := ""
		if h := r.Header.Get("Authorization"); strings.HasPrefix(h, "Bearer ") {
			tok = strings.TrimSpace(strings.TrimPrefix(h, "Bearer "))
		}
		if tok == "" {
			tok = strings.TrimSpace(r.Header.Get("X-CCS-Runtime-Agent-Token"))
		}
		if subtle.ConstantTimeCompare([]byte(tok), []byte(a.cfg.Token)) != 1 {
			writeErr(w, http.StatusUnauthorized, "unauthorized")
			return
		}
		fn(w, r)
	}
}

func (a *Agent) handler() http.Handler {
	mux := http.NewServeMux()
	mux.HandleFunc("GET /healthz", func(w http.ResponseWriter, r *http.Request) {
		writeJSON(w, http.StatusOK, map[string]any{"status": "ok", "node": a.cfg.NodeName})
	})
	mux.HandleFunc("GET /v1/runtime/info", a.authed(func(w http.ResponseWriter, r *http.Request) {
		writeJSON(w, http.StatusOK, a.probeAll(r.Context()))
	}))
	mux.HandleFunc("POST /v1/sandboxes/boot", a.authed(func(w http.ResponseWriter, r *http.Request) {
		var req BootFreshRequest
		if err := decodeJSON(r, &req); err != nil {
			writeErr(w, http.StatusBadRequest, "invalid JSON body")
			return
		}
		drv, derr := a.driverFor(req.RuntimeClass)
		if derr != nil {
			writeDriverErr(w, derr)
			return
		}
		res, err := drv.BootFresh(r.Context(), req)
		if err != nil {
			log.Printf("[agent] boot %s: %v", req.RuntimeSandboxID, err)
			writeDriverErr(w, err)
			return
		}
		writeJSON(w, http.StatusOK, res)
	}))
	mux.HandleFunc("POST /v1/sandboxes/checkpoint", a.authed(func(w http.ResponseWriter, r *http.Request) {
		var req CheckpointRequest
		if err := decodeJSON(r, &req); err != nil {
			writeErr(w, http.StatusBadRequest, "invalid JSON body")
			return
		}
		class := a.classForSandbox(req.RuntimeSandboxID, req.RuntimeClass)
		drv, derr := a.driverFor(class)
		if derr != nil {
			writeDriverErr(w, derr)
			return
		}
		res, err := drv.Checkpoint(r.Context(), req)
		if err != nil {
			log.Printf("[agent] checkpoint %s/%s: %v", req.RuntimeSandboxID, req.SnapshotID, err)
			writeDriverErr(w, err)
			return
		}
		writeJSON(w, http.StatusOK, res)
	}))
	mux.HandleFunc("POST /v1/sandboxes/restore", a.authed(func(w http.ResponseWriter, r *http.Request) {
		var req RestoreRequest
		if err := decodeJSON(r, &req); err != nil {
			writeErr(w, http.StatusBadRequest, "invalid JSON body")
			return
		}
		if req.WorkspaceVersionAtCapture == 0 && req.CheckpointVersionAtCapture == 0 {
			// versions are optional in the restore wire; keep them as provided.
		}
		drv, derr := a.driverFor(req.RuntimeClass)
		if derr != nil {
			writeDriverErr(w, derr)
			return
		}
		res, err := drv.Restore(r.Context(), req)
		if err != nil {
			log.Printf("[agent] restore %s snapshot=%s: %v", req.RuntimeSandboxID, req.SnapshotID, err)
			writeDriverErr(w, err)
			return
		}
		writeJSON(w, http.StatusOK, res)
	}))
	mux.HandleFunc("POST /v1/sandboxes/destroy", a.authed(func(w http.ResponseWriter, r *http.Request) {
		var req DestroyRequest
		if err := decodeJSON(r, &req); err != nil {
			writeErr(w, http.StatusBadRequest, "invalid JSON body")
			return
		}
		class := a.classForSandbox(req.RuntimeSandboxID, req.RuntimeClass)
		if class != "" {
			drv, derr := a.driverFor(class)
			if derr != nil {
				writeDriverErr(w, derr)
				return
			}
			if err := drv.Destroy(r.Context(), req.RuntimeSandboxID); err != nil {
				log.Printf("[agent] destroy %s (%s): %v", req.RuntimeSandboxID, class, err)
				writeDriverErr(w, err)
				return
			}
		} else {
			// Record may already have been removed by Checkpoint (per design
			// §4.3.4) or class unknown; all drivers are idempotent.
			for _, rc := range driverClassOrder {
				drv, ok := a.drivers[rc]
				if !ok {
					continue
				}
				if err := drv.Destroy(r.Context(), req.RuntimeSandboxID); err != nil {
					log.Printf("[agent] destroy %s (%s): %v", req.RuntimeSandboxID, rc, err)
				}
			}
		}
		writeJSON(w, http.StatusOK, map[string]any{"ok": true})
	}))
	mux.HandleFunc("POST /v1/sandboxes/apply-rootfs-diff", a.authed(func(w http.ResponseWriter, r *http.Request) {
		var req ApplyRootfsDiffRequest
		if err := decodeJSON(r, &req); err != nil {
			writeErr(w, http.StatusBadRequest, "invalid JSON body")
			return
		}
		drv, derr := a.driverFor(req.RuntimeClass)
		if derr != nil {
			writeDriverErr(w, derr)
			return
		}
		if err := drv.ApplyRootfsDiff(r.Context(), req); err != nil {
			log.Printf("[agent] apply-rootfs-diff %s: %v", req.ContainerID, err)
			writeDriverErr(w, err)
			return
		}
		writeJSON(w, http.StatusOK, map[string]any{"ok": true})
	}))
	return mux
}

// runPodWatcher polls the Kubernetes API for live Pods and tears down sandboxes
// whose Holder Pod disappeared (e.g. force-deleted by the claim controller).
func runPodWatcher(ctx context.Context, a *Agent, client *http.Client, baseURL string) {
	ticker := time.NewTicker(5 * time.Second)
	defer ticker.Stop()
	first := true
	for {
		if !first {
			select {
			case <-ctx.Done():
				return
			case <-ticker.C:
			}
		}
		first = false
		live, err := listLivePodUIDs(ctx, client, baseURL, a.cfg.Namespace)
		if err != nil {
			log.Printf("[agent] pod watch list: %v", err)
			continue
		}
		if a.stateStore != nil {
			records, _ := a.stateStore.LoadClass(KataRuntimeClass)
			if gv, gerr := a.stateStore.LoadClass(GVisorRuntimeClass); gerr == nil {
				for id, rec := range gv {
					records[id] = rec
				}
			}
			for id, rec := range records {
				if rec == nil || rec.Holder.PodUID == "" || live[rec.Holder.PodUID] {
					continue
				}
				log.Printf("[agent] holder pod disappeared; destroying orphan sandbox %s (%s)", id, recordRuntimeClass(rec))
				drv, ok := a.drivers[recordRuntimeClass(rec)]
				if !ok {
					continue
				}
				dctx, cancel := context.WithTimeout(context.Background(), 15*time.Second)
				_ = drv.Destroy(dctx, id)
				cancel()
			}
		}
	}
}

func listLivePodUIDs(ctx context.Context, client *http.Client, baseURL, namespace string) (map[string]bool, error) {
	req, err := http.NewRequestWithContext(ctx, http.MethodGet, strings.TrimRight(baseURL, "/")+"/api/v1/namespaces/"+namespace+"/pods?limit=500", nil)
	if err != nil {
		return nil, err
	}
	tokenBytes, err := os.ReadFile("/var/run/secrets/kubernetes.io/serviceaccount/token")
	if err != nil {
		return nil, err
	}
	req.Header.Set("Authorization", "Bearer "+strings.TrimSpace(string(tokenBytes)))
	resp, err := client.Do(req)
	if err != nil {
		return nil, err
	}
	defer resp.Body.Close()
	if resp.StatusCode != http.StatusOK {
		return nil, fmt.Errorf("HTTP %d", resp.StatusCode)
	}
	var pl struct {
		Items []struct {
			Metadata struct {
				UID string `json:"uid"`
			} `json:"metadata"`
		} `json:"items"`
	}
	if err := json.NewDecoder(io.LimitReader(resp.Body, 16<<20)).Decode(&pl); err != nil {
		return nil, err
	}
	live := make(map[string]bool, len(pl.Items))
	for _, it := range pl.Items {
		if it.Metadata.UID != "" {
			live[it.Metadata.UID] = true
		}
	}
	return live, nil
}

func newKubeHTTPClient() (*http.Client, string, error) {
	host := strings.TrimSpace(os.Getenv("KUBERNETES_SERVICE_HOST"))
	port := strings.TrimSpace(os.Getenv("KUBERNETES_SERVICE_PORT"))
	if host == "" || port == "" {
		return nil, "", fmt.Errorf("not running in Kubernetes")
	}
	ca, err := os.ReadFile("/var/run/secrets/kubernetes.io/serviceaccount/ca.crt")
	if err != nil {
		return nil, "", err
	}
	pool := x509.NewCertPool()
	if !pool.AppendCertsFromPEM(ca) {
		return nil, "", fmt.Errorf("invalid serviceaccount CA")
	}
	tr := &http.Transport{
		Proxy: nil,
		TLSClientConfig: &tls.Config{
			RootCAs:    pool,
			MinVersion: tls.VersionTLS12,
		},
	}
	return &http.Client{Transport: tr, Timeout: 10 * time.Second}, "https://" + host + ":" + port, nil
}

type stateReconciler interface {
	ReconcileState(ctx context.Context, opts ReconcileOptions) (ReconcileReport, error)
	SweepOrphans(ctx context.Context, protected ProtectedResources, rep *ReconcileReport)
}

func reconcileAll(ctx context.Context, agent *Agent, opts ReconcileOptions) {
	opts.SkipOrphanSweep = true
	merged := ReconcileReport{}
	protected := newProtectedResources()
	for _, rc := range []string{GVisorRuntimeClass, KataRuntimeClass} {
		drv, ok := agent.drivers[rc]
		if !ok {
			continue
		}
		rec, ok := drv.(stateReconciler)
		if !ok {
			continue
		}
		rep, rerr := rec.ReconcileState(ctx, opts)
		if rerr != nil {
			log.Printf("[agent] state reconcile %s error: %v", rc, rerr)
		}
		merged.Loaded += rep.Loaded
		merged.Rehydrated += rep.Rehydrated
		merged.Cleaned = append(merged.Cleaned, rep.Cleaned...)
		protected.addReport(rep)
		log.Printf("[agent] state reconcile %s: loaded=%d rehydrated=%d cleaned=%d", rc, rep.Loaded, rep.Rehydrated, len(rep.Cleaned))
	}
	for _, rc := range []string{GVisorRuntimeClass, KataRuntimeClass} {
		drv, ok := agent.drivers[rc]
		if !ok {
			continue
		}
		if sw, ok := drv.(stateReconciler); ok {
			sw.SweepOrphans(ctx, protected, &merged)
		}
	}
	sweepWorkdirs(ctx, agent.cfg.WorkDir, protected.Workdirs, &merged)
	gvNetns := agent.cfg.NetnsDir
	if gvNetns == "" {
		if gv, ok := agent.drivers[GVisorRuntimeClass].(*GVisorDriver); ok && gv.netnsDir != "" {
			gvNetns = gv.netnsDir
		}
	}
	if gvNetns == "" {
		gvNetns = "/run/netns"
	}
	sweepNetns(ctx, gvNetns, protected.Netns, &merged)
	cgRoot := agent.cfg.CgroupRoot
	if cgRoot == "" {
		cgRoot = "/sys/fs/cgroup"
	}
	sweepCgroups(ctx, cgRoot, protected.Cgroups, &merged)
	log.Printf("[agent] state reconciled: loaded=%d rehydrated=%d cleaned=%d orphan_runsc=%d orphan_qemu=%d orphan_workdirs=%d orphan_netns=%d orphan_cgroups=%d",
		merged.Loaded, merged.Rehydrated, len(merged.Cleaned), len(merged.OrphanRunsc), len(merged.OrphanQemu), len(merged.OrphanWorkdirs), len(merged.OrphanNetns), len(merged.OrphanCgroups))
}

func main() {
	if len(os.Args) > 1 {
		switch os.Args[1] {
		case "healthcheck", "quiesce":
			os.Exit(helperMain(os.Args[1:]))
		}
	}
	cfg := Config{}
	flag.StringVar(&cfg.Addr, "addr", envOr("CCS_RUNTIME_AGENT_ADDR", ":9443"), "HTTP listen address")
	flag.StringVar(&cfg.Namespace, "namespace", envOr("CCS_RUNTIME_AGENT_NAMESPACE", "default"), "namespace watched for Pod cleanup")
	flag.StringVar(&cfg.WorkDir, "work-dir", envOr("CCS_RUNTIME_AGENT_WORK_DIR", "/run/ccs-work"), "ephemeral per-sandbox work root (must be on root ext4)")
	flag.StringVar(&cfg.RunscRoot, "runsc-root", envOr("CCS_RUNTIME_AGENT_RUNSC_ROOT", "/run/ccs-runsc"), "runsc state root")
	flag.StringVar(&cfg.ImageRootfs, "image-rootfs", envOr("CCS_RUNTIME_AGENT_IMAGE_ROOTFS", "/run/ccs-runtime/image-rootfs"), "unpacked sandbox image rootfs (overlay lowerdir)")
	flag.StringVar(&cfg.ImageDigestFile, "image-digest-file", envOr("CCS_RUNTIME_AGENT_IMAGE_DIGEST_FILE", "/run/ccs-runtime/image-digest"), "file containing current sandbox image digest")
	flag.StringVar(&cfg.ImageBuildTagFile, "image-build-tag-file", envOr("CCS_RUNTIME_AGENT_IMAGE_BUILD_TAG_FILE", "/run/ccs-runtime/image-build-tag"), "file containing current sandbox build tag")
	flag.StringVar(&cfg.KubeletPodsDir, "kubelet-pods-dir", envOr("CCS_KUBELET_PODS_DIR", "/var/lib/kubelet/pods"), "kubelet pods directory on the host")
	flag.StringVar(&cfg.ContainerdTaskDir, "containerd-task-dir", envOr("CCS_CONTAINERD_TASK_DIR", "/run/k3s/containerd/io.containerd.runtime.v2.task"), "containerd task bundle root (for native rootfs fallback apply)")
	flag.StringVar(&cfg.NodeName, "node-name", envOr("NODE_NAME", envOr("CCS_RUNTIME_AGENT_NODE_NAME", "")), "node name reported in runtime info")
	flag.StringVar(&cfg.Token, "token", envOr("CCS_RUNTIME_AGENT_TOKEN", ""), "shared bearer token for the runtime-agent API")
	flag.StringVar(&cfg.S3.Endpoint, "s3-endpoint", envOr("CCS_S3_ENDPOINT", "rustfs.default.svc:9000"), "S3/RustFS endpoint host:port or URL")
	flag.StringVar(&cfg.S3.Bucket, "s3-bucket", envOr("CCS_S3_BUCKET", "cloud-agent"), "S3/RustFS bucket")
	flag.StringVar(&cfg.S3.Prefix, "s3-prefix", envOr("CCS_S3_PREFIX", "ccs"), "S3 key prefix")
	flag.StringVar(&cfg.S3.AccessKey, "s3-access-key", envOr("CCS_S3_ACCESS_KEY", ""), "S3 access key")
	flag.StringVar(&cfg.S3.SecretKey, "s3-secret-key", envOr("CCS_S3_SECRET_KEY", ""), "S3 secret key")
	flag.StringVar(&cfg.S3.Region, "s3-region", envOr("CCS_S3_REGION", ""), "S3 region")
	flag.BoolVar(&cfg.S3.UseSSL, "s3-use-ssl", strings.EqualFold(envOr("CCS_S3_USE_SSL", ""), "true") || envOr("CCS_S3_USE_SSL", "") == "1", "use HTTPS for S3")
	flag.BoolVar(&cfg.S3.AutoCreateBucket, "s3-auto-create-bucket", false, "create S3 bucket if missing")
	flag.BoolVar(&cfg.DisablePodWatch, "disable-pod-watch", false, "disable Kubernetes Pod watcher")
	flag.StringVar(&cfg.StateFile, "state-file", envOr("CCS_RUNTIME_AGENT_STATE_FILE", ""), "persisted sandbox metadata file (default <work-dir>/.state/sandboxes.json)")
	flag.StringVar(&cfg.NetnsDir, "netns-dir", envOr("CCS_RUNTIME_AGENT_NETNS_DIR", "/run/netns"), "network namespace bind-mount directory")
	flag.StringVar(&cfg.CgroupRoot, "cgroup-root", envOr("CCS_RUNTIME_AGENT_CGROUP_ROOT", "/sys/fs/cgroup"), "cgroup v2 mount root")
	flag.BoolVar(&cfg.KataEnabled, "kata-enabled", true, "enable Kata/QEMU memory driver")
	flag.StringVar(&cfg.KataQEMUBin, "kata-qemu-bin", envOr("CCS_KATA_QEMU_BIN", "/opt/kata/bin/qemu-system-x86_64"), "qemu-system-x86_64 binary")
	flag.StringVar(&cfg.KataKernel, "kata-kernel", envOr("CCS_KATA_KERNEL", "/opt/kata/share/kata-containers/vmlinuz.container"), "guest kernel image")
	flag.StringVar(&cfg.KataInitrd, "kata-initrd", envOr("CCS_KATA_INITRD", "/run/ccs-runtime/kata-initrd.img"), "minimal guest initramfs")
	flag.StringVar(&cfg.KataBaseRootfs, "kata-base-rootfs", envOr("CCS_KATA_BASE_ROOTFS", "/run/ccs-runtime/image-rootfs.ext4"), "read-only base rootfs ext4 image")
	flag.StringVar(&cfg.KataMigrationMode, "kata-migration-mode", envOr("CCS_KATA_MIGRATION_MODE", "exec-zstd"), "QEMU migration mode (exec-zstd|mapped-ram)")
	flag.StringVar(&cfg.KataSharedDir, "kata-shared-dir", envOr("CCS_KATA_SHARED_DIR", "/run/kata-containers/shared/sandboxes"), "native Kata shared sandboxes dir")
	flag.StringVar(&cfg.KataQMPDir, "kata-qmp-dir", envOr("CCS_KATA_QMP_DIR", "/run/ccs-qemu"), "QMP Unix socket directory")
	flag.IntVar(&cfg.KataDefaultVCPUs, "kata-default-vcpus", 2, "default guest vCPUs")
	flag.IntVar(&cfg.KataDefaultMemMB, "kata-default-mem-mb", 1024, "default guest memory MiB")
	flag.IntVar(&cfg.KataOverlayDiskMB, "kata-overlay-disk-mb", 2048, "sparse overlay-home ext4 size MiB")
	flag.IntVar(&cfg.KataWorkspaceDiskMB, "kata-workspace-disk-mb", 4096, "sparse workspace ext4 size MiB")
	flag.Parse()
	if strings.TrimSpace(cfg.Token) == "" {
		log.Fatal("CCS_RUNTIME_AGENT_TOKEN / -token is required")
	}
	if cfg.NodeName == "" {
		cfg.NodeName, _ = os.Hostname()
	}
	if strings.TrimSpace(cfg.StateFile) == "" {
		cfg.StateFile = filepath.Join(cfg.WorkDir, ".state", "sandboxes.json")
	}
	if strings.TrimSpace(cfg.NetnsDir) == "" {
		cfg.NetnsDir = "/run/netns"
	}
	if strings.TrimSpace(cfg.CgroupRoot) == "" {
		cfg.CgroupRoot = "/sys/fs/cgroup"
	}
	cfg.StateStore = NewStateStore(cfg.StateFile)
	ctx, stop := signal.NotifyContext(context.Background(), syscall.SIGINT, syscall.SIGTERM)
	defer stop()

	s3Store, err := NewS3Store(ctx, cfg.S3)
	if err != nil {
		log.Fatalf("s3 store: %v", err)
	}
	gvisorDriver := NewGVisorDriver(cfg, s3Store)
	drivers := map[string]Driver{GVisorRuntimeClass: gvisorDriver}
	if cfg.KataEnabled {
		drivers[KataRuntimeClass] = NewKataDriver(cfg, s3Store)
	}
	agent := &Agent{cfg: cfg, s3: s3Store, drivers: drivers, stateStore: cfg.StateStore}

	var watchClient *http.Client
	var watchBase string
	var livePods map[string]bool
	podsKnown := false
	if !cfg.DisablePodWatch {
		if client, base, cerr := newKubeHTTPClient(); cerr == nil {
			watchClient, watchBase = client, base
			if uids, lerr := listLivePodUIDs(ctx, client, base, cfg.Namespace); lerr == nil {
				livePods = uids
				podsKnown = true
			} else {
				log.Printf("[agent] initial pod list failed: %v", lerr)
			}
		} else {
			log.Printf("[agent] pod watcher disabled: %v", cerr)
		}
	}
	// Two-phase startup reconcile: rehydrate/clean each driver first, collect
	// the union of live resources, then run shared orphan sweeps so neither
	// driver deletes the other's live sandboxes.
	reconcileAll(ctx, agent, ReconcileOptions{LivePods: livePods, PodsKnown: podsKnown})
	if watchClient != nil {
		go runPodWatcher(ctx, agent, watchClient, watchBase)
		log.Printf("[agent] pod watcher enabled for namespace %s", cfg.Namespace)
	}

	srv := &http.Server{
		Addr:              cfg.Addr,
		Handler:           agent.handler(),
		ReadHeaderTimeout: 10 * time.Second,
	}
	go func() {
		log.Printf("[agent] ccs-runtime-agent listening on %s (node=%s rootfs_mode=%s work=%s)", cfg.Addr, cfg.NodeName, GVisorRootfsMode, cfg.WorkDir)
		if err := srv.ListenAndServe(); err != nil && !errors.Is(err, http.ErrServerClosed) {
			log.Fatalf("listen: %v", err)
		}
	}()
	<-ctx.Done()
	shutdownCtx, cancel := context.WithTimeout(context.Background(), 10*time.Second)
	defer cancel()
	_ = srv.Shutdown(shutdownCtx)
}
