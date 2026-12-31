// Command gateway is a business-side HTTP service that drives Claude Code
// sandboxes from the Agent Sandbox warm pool.
//
// Division of responsibility:
//   - this process owns business state, auth, queues, retries and persistence;
//   - the sandbox owns everything AI: prompt handling, tools, LLM credentials.
//
// The contract with the sandbox is deliberately thin: claim -> POST
// /execute_stream -> read NDJSON -> release. Any AI-side change ships as a new
// sandbox image, so this binary does not need to be redeployed for it.
package main

import (
	"context"
	"crypto/sha256"
	"encoding/hex"
	"encoding/json"
	"errors"
	"flag"
	"log"
	"net/http"
	"os"
	"os/signal"
	"path/filepath"
	"strings"
	"sync/atomic"
	"syscall"
	"time"

	actormanager "gateway/actor"
	sessionapi "gateway/api"
	"gateway/auth"
	sessionbroker "gateway/broker"
	feishu "gateway/channel/feishu"
	"gateway/contracts"
	"gateway/directory"
	"gateway/llmproxy"
	"gateway/maintenance"
	"gateway/metrics"
	"gateway/outbox"
	"gateway/planner"
	rt "gateway/runtime"
	sandboxmanager "gateway/sandbox"
	"gateway/snapshot"
	sessionstore "gateway/store"
	"gateway/workspace"

	"k8s.io/client-go/kubernetes"
	"k8s.io/client-go/rest"
	"sigs.k8s.io/agent-sandbox/clients/go/sandbox"
)

type config struct {
	addr          string
	namespace     string
	pool          string
	routerNS      string
	connectivity  string
	harness       string
	maxConcurrent int
	jobTimeout    time.Duration
	jobTTL        time.Duration
}

func main() {
	cfg := config{}
	flag.StringVar(&cfg.addr, "addr", ":8080", "listen address")
	flag.StringVar(&cfg.namespace, "namespace", "default", "namespace holding the warm pool and claims")
	flag.StringVar(&cfg.pool, "pool", "claude-sandbox-pool", "SandboxWarmPool to claim from")
	flag.StringVar(&cfg.routerNS, "router-namespace", "agent-sandbox-system", "namespace of sandbox-router")
	flag.StringVar(&cfg.connectivity, "connectivity", "in-cluster-service", "sandbox connectivity: in-cluster-service|port-forward|router-port-forward|in-cluster-pod-ip")
	flag.StringVar(&cfg.harness, "harness", "claude-agent-sdk", "harness_type sent to the runtime")
	flag.IntVar(&cfg.maxConcurrent, "max-concurrent", 4, "maximum sandboxes in flight; further jobs queue")
	maxTenantConcurrent := flag.Int("max-tenant-concurrent", 2, "maximum concurrent turns per tenant")
	tenantDailyTokenLimit := flag.Int64("tenant-daily-token-limit", 0, "per-tenant daily input+output token budget; 0 disables")
	staleReapInterval := flag.Duration("stale-reap-interval", 30*time.Second, "interval for reaping expired leases/stale turns and resuming queued turns")
	sandboxIdleTTL := flag.Duration("sandbox-idle-ttl", 5*time.Minute, "how long to keep a healthy sandbox Pod in IDLE_WARM state after a turn; 0 disables warm reuse")
	maxWarmPods := flag.Int("max-warm-pods", 0, "maximum IDLE_WARM sandboxes held per gateway replica; 0 defaults to -max-concurrent")
	flag.DurationVar(&cfg.jobTimeout, "job-timeout", 10*time.Minute, "hard cap for one job")
	flag.DurationVar(&cfg.jobTTL, "job-ttl", time.Hour, "how long finished jobs stay queryable")
	llmAddr := flag.String("llm-addr", ":18080", "internal LLM proxy listen address; empty disables")
	llmUpstream := flag.String("llm-upstream", "", "upstream LLM API; default ANTHROPIC_BASE_URL or https://api.anthropic.com")
	llmURL := flag.String("llm-url", "", "base URL the sandbox uses to reach the LLM proxy")
	llmTokenTTL := flag.Duration("llm-token-ttl", 15*time.Minute, "per-turn LLM token TTL")
	snapshotDir := flag.String("snapshot-dir", "/tmp/ccs-snapshots", "local snapshot store directory")
	workspaceDir := flag.String("workspace-dir", "", "local workspace CAS directory (default: <snapshot-dir>/workspaces)")
	workspaceBackend := flag.String("workspace-backend", "local", "workspace store backend: local|s3")
	snapshotBackend := flag.String("snapshot-backend", "local", "snapshot store backend: local|s3")
	s3Endpoint := flag.String("s3-endpoint", os.Getenv("CCS_S3_ENDPOINT"), "S3/RustFS endpoint host:port or URL")
	s3Bucket := flag.String("s3-bucket", os.Getenv("CCS_S3_BUCKET"), "S3/RustFS bucket")
	s3AccessKey := flag.String("s3-access-key", os.Getenv("CCS_S3_ACCESS_KEY"), "S3 access key")
	s3SecretKey := flag.String("s3-secret-key", os.Getenv("CCS_S3_SECRET_KEY"), "S3 secret key")
	s3Region := flag.String("s3-region", os.Getenv("CCS_S3_REGION"), "S3 region")
	s3Prefix := flag.String("s3-prefix", os.Getenv("CCS_S3_PREFIX"), "S3 key prefix (default ccs)")
	s3UseSSL := flag.Bool("s3-use-ssl", strings.EqualFold(os.Getenv("CCS_S3_USE_SSL"), "1") || strings.EqualFold(os.Getenv("CCS_S3_USE_SSL"), "true"), "use HTTPS for S3")
	s3AutoCreate := flag.Bool("s3-auto-create-bucket", false, "create S3 bucket if missing")
	migrateToS3 := flag.Bool("migrate-storage-to-s3", false, "one-shot migrate local snapshots/workspaces into configured S3, update DB URIs, then exit")
	workspaceURL := flag.String("workspace-url", "http://ccs-gateway.default.svc:8080", "gateway base URL reachable from sandbox runtime for workspace sync")
	workspacePresign := flag.Bool("workspace-presign", true, "issue S3/RustFS presigned URLs so sandboxes transfer workspace blobs directly without proxying through gateway")
	workspacePresignTTL := flag.Duration("workspace-presign-ttl", 15*time.Minute, "TTL of presigned S3/RustFS workspace blob URLs")
	workspaceGCInterval := flag.Duration("workspace-gc-interval", 10*time.Minute, "workspace snapshot/blob GC interval; 0 disables")
	workspaceKeepVersions := flag.Int("workspace-keep-versions", 20, "number of recent workspace manifest versions to keep")
	workspaceGCMinAge := flag.Duration("workspace-gc-min-age", time.Hour, "minimum blob age before GC sweeps it")
	workspaceRetention := flag.Duration("workspace-retention", 7*24*time.Hour, "soft-deleted workspace retention before automatic purge; 0 disables")
	model := flag.String("model", strings.TrimSpace(os.Getenv("ANTHROPIC_DEFAULT_SONNET_MODEL")), "model sent to the runtime; empty uses the harness default")
	autoOrchestrate := flag.Bool("auto-orchestrate", true, "let the planner decide when a session message fans out to multiple actors")
	autoOrchestrateModel := flag.String("auto-orchestrate-model", "", "model used by the auto-orchestrate planner; empty uses -model")
	autoOrchestrateTimeout := flag.Duration("auto-orchestrate-timeout", 20*time.Second, "hard timeout for the auto-orchestrate planner call")
	actorIdleTTL := flag.Duration("actor-idle-ttl", 2*time.Minute, "keep a running actor's worker warm for this long after a turn before suspending (0 suspends immediately)")
	actorReapInterval := flag.Duration("actor-reap-interval", 15*time.Second, "how often the leader reaps idle actors and expired workers")
	defaultRuntimeClass := flag.String("default-runtime-class", "gvisor", "default sandbox runtime class (gvisor|kata-qemu|runc)")
	defaultFidelity := flag.String("default-fidelity", "rootfs", "default actor snapshot fidelity (volumes|rootfs|memory)")
	allowRunc := flag.Bool("allow-runc", false, "permit the dev-only runc runtime class")
	workerPools := flag.String("worker-pools", "", "JSON/YAML file or inline JSON mapping (runtime_class, harness_type, mode) to SandboxWarmPools")
	runtimeAgentPort := flag.Int("runtime-agent-port", 9443, "port of ccs-runtime-agent on each node")
	runtimeAgentURL := flag.String("runtime-agent-url", "", "optional static ccs-runtime-agent base URL override (e.g. http://192.168.0.112:9443)")
	runtimeAgentToken := flag.String("runtime-agent-token", os.Getenv("CCS_RUNTIME_AGENT_TOKEN"), "shared bearer token for ccs-runtime-agent")
	actorCheckpointTimeout := flag.Duration("actor-checkpoint-timeout", 30*time.Second, "hard cap on NodeAgent.Checkpoint (memory; rootfs uses <=15s)")
	actorRestoreTimeout := flag.Duration("actor-restore-timeout", 15*time.Second, "hard cap on NodeAgent.Restore before fallback")
	actorSnapshotKeep := flag.Int("actor-snapshot-keep", 1, "number of recent ready actor snapshots retained per actor")
	snapshotStaleTTL := flag.Duration("snapshot-stale-ttl", time.Hour, "grace period before GC sweeps old/incompatible snapshots")
	snapshotGCInterval := flag.Duration("snapshot-gc-interval", 5*time.Minute, "leader GC interval for actor/golden snapshots")
	snapshotMaxTotalBytes := flag.Int64("snapshot-max-total-bytes", 10<<30, "soft watermark on total ready actor snapshot bytes")
	webhookAllowHosts := flag.String("webhook-allow-hosts", os.Getenv("CCS_WEBHOOK_ALLOW_HOSTS"), "comma-separated allowlist of hostnames for the outbox webhook_post executor (empty allows any public host)")
	flag.Parse()

	pools, err := rt.ParseWorkerPools(*workerPools, rt.Options{
		Namespace:           cfg.namespace,
		LegacyPool:          cfg.pool,
		DefaultRuntimeClass: *defaultRuntimeClass,
		DefaultFidelity:     *defaultFidelity,
		AllowRunc:           *allowRunc,
	})
	if err != nil {
		log.Fatalf("worker pools: %v", err)
	}

	ctx, stop := signal.NotifyContext(context.Background(), syscall.SIGINT, syscall.SIGTERM)
	defer stop()

	if *migrateToS3 {
		dsn := strings.TrimSpace(os.Getenv("DATABASE_URL"))
		if dsn == "" {
			log.Fatal("migrate-storage-to-s3: DATABASE_URL is required")
		}
		pg, err := sessionstore.NewPostgres(ctx, dsn)
		if err != nil {
			log.Fatalf("migrate-storage-to-s3: database: %v", err)
		}
		defer pg.Close()
		basePrefix := strings.Trim(strings.TrimSpace(*s3Prefix), "/")
		if basePrefix == "" {
			basePrefix = "ccs"
		}
		snapS3, err := snapshot.NewS3(ctx, snapshot.S3Config{
			Endpoint: *s3Endpoint, AccessKey: *s3AccessKey, SecretKey: *s3SecretKey,
			Region: *s3Region, Bucket: *s3Bucket, Prefix: basePrefix + "/snapshots",
			UseSSL: *s3UseSSL, AutoCreateBucket: *s3AutoCreate,
		})
		if err != nil {
			log.Fatalf("migrate-storage-to-s3: snapshot s3: %v", err)
		}
		wsS3, err := workspace.NewS3(ctx, workspace.S3Config{
			Endpoint: *s3Endpoint, AccessKey: *s3AccessKey, SecretKey: *s3SecretKey,
			Region: *s3Region, Bucket: *s3Bucket, Prefix: basePrefix + "/workspaces",
			UseSSL: *s3UseSSL, AutoCreateBucket: *s3AutoCreate,
		})
		if err != nil {
			log.Fatalf("migrate-storage-to-s3: workspace s3: %v", err)
		}
		wsDir := *workspaceDir
		if wsDir == "" {
			wsDir = filepath.Join(*snapshotDir, "workspaces")
		}
		if err := migrateLocalToS3(ctx, pg, *snapshotDir, wsDir, snapS3, wsS3); err != nil {
			log.Fatalf("migrate-storage-to-s3: %v", err)
		}
		log.Print("migrate-storage-to-s3: done")
		return
	}

	upstream := strings.TrimSpace(*llmUpstream)
	if upstream == "" {
		upstream = strings.TrimSpace(os.Getenv("ANTHROPIC_BASE_URL"))
	}
	if upstream == "" {
		upstream = "https://api.anthropic.com"
	}
	authMode := "x-api-key"
	upstreamToken := strings.TrimSpace(os.Getenv("ANTHROPIC_API_KEY"))
	if upstreamToken == "" {
		upstreamToken = strings.TrimSpace(os.Getenv("ANTHROPIC_AUTH_TOKEN"))
		authMode = "bearer"
	}
	var autoPlanner planner.Planner
	if *autoOrchestrate && upstreamToken != "" && !strings.EqualFold(strings.TrimSpace(cfg.harness), "mock") {
		pm := strings.TrimSpace(*autoOrchestrateModel)
		if pm == "" {
			pm = strings.TrimSpace(*model)
		}
		autoPlanner = planner.NewLLMPlanner(planner.LLMConfig{
			Upstream: upstream,
			Token:    upstreamToken,
			AuthMode: authMode,
			Model:    pm,
			Timeout:  *autoOrchestrateTimeout,
		})
		log.Printf("auto-orchestrate planner enabled (model=%q)", pm)
	}

	// The SDK only manages sandbox lifecycle here; the data path is our own
	// HTTP client against the sandbox's headless Service (see runner.go).
	conn := sandbox.ConnectivityInClusterService
	switch cfg.connectivity {
	case "in-cluster-service":
		conn = sandbox.ConnectivityInClusterService
	case "port-forward":
		conn = sandbox.ConnectivityPortForward
	case "router-port-forward":
		conn = sandbox.ConnectivityRouterPortForward
	case "in-cluster-pod-ip":
		conn = sandbox.ConnectivityInClusterPodIP
	default:
		log.Fatalf("unknown -connectivity %q", cfg.connectivity)
	}
	client, err := sandbox.NewClient(context.Background(), sandbox.Options{
		Namespace:       cfg.namespace,
		WarmPoolName:    cfg.pool,
		RouterNamespace: cfg.routerNS,
		Connectivity:    conn,
		ShutdownAfter:   cfg.jobTimeout + 5*time.Minute, // safety net if we die mid-job
		// A session turn runs through the SDK's non-streaming /execute, which
		// only sends response headers after the whole turn finishes. The SDK
		// defaults PerAttemptTimeout to 60s, so any long turn failed with
		// "timeout awaiting response headers". Keep it above the job cap;
		// per-call contexts still enforce the real deadlines.
		PerAttemptTimeout: cfg.jobTimeout + time.Minute,
	})
	if err != nil {
		log.Fatalf("sandbox client: %v", err)
	}
	// Do not call client.DeleteAll on exit: with multiple gateway replicas it
	// would kill in-flight sandboxes owned by other replicas. Session leases
	// are reclaimed by the idle reaper / ShutdownAfter instead.

	api := &api{
		cfg:        cfg,
		store:      newStore(cfg.jobTTL),
		client:     client,
		sem:        make(chan struct{}, cfg.maxConcurrent),
		httpClient: newHTTPClient(),
	}

	// P0 Session API. PostgreSQL is authoritative when DATABASE_URL is set;
	// the in-memory store is for local development only.
	var sessionStore sessionstore.Store
	var directoryStore directory.Store
	if dsn := os.Getenv("DATABASE_URL"); dsn != "" {
		pg, err := sessionstore.NewPostgres(context.Background(), dsn)
		if err != nil {
			log.Fatalf("session store: %v", err)
		}
		defer pg.Close()
		if applied, err := sessionstore.RunMigrations(context.Background(), pg.Pool()); err != nil {
			log.Fatalf("database migrations: %v", err)
		} else if applied > 0 {
			log.Printf("database migrations: applied %d migration(s)", applied)
		}
		sessionStore = pg
		directoryStore = directory.New(pg.Pool())
	} else {
		log.Print("DATABASE_URL not set; using in-memory session store (dev only)")
		sessionStore = sessionstore.NewMemory()
		directoryStore = directory.NewMemory()
	}
	// Legacy compatibility: 0012 gives pre-existing actors runtime_class='runc'
	// via column default. If runc is not permitted/configured, migrate those
	// actors to the platform default so existing sessions keep working (their
	// workspace CAS + /agent-home snapshots are runtime-agnostic).
	if pools.DefaultRuntimeClass() != contracts.RuntimeClassRunc {
		if _, rerr := pools.ResolveNative(contracts.RuntimeClassRunc, cfg.harness); rerr != nil {
			if n, berr := sessionStore.BackfillLegacyActorRuntimeClass(ctx, pools.DefaultRuntimeClass()); berr != nil {
				log.Printf("legacy actor runtime backfill: %v", berr)
			} else if n > 0 {
				log.Printf("legacy actor runtime backfill: migrated %d actor(s) runc -> %s", n, pools.DefaultRuntimeClass())
			}
		}
	}
	if n, err := sessionStore.RecoverStaleState(context.Background()); err != nil {
		log.Printf("reap stale state: %v", err)
	} else if n > 0 {
		log.Printf("reaped %d stale running turn(s) with expired workspace lease", n)
	}
	sessionBroker := sessionbroker.NewStore(sessionStore, 250*time.Millisecond)
	s3BasePrefix := strings.Trim(strings.TrimSpace(*s3Prefix), "/")
	if s3BasePrefix == "" {
		s3BasePrefix = "ccs"
	}
	var snapshotStore snapshot.Store
	switch strings.ToLower(strings.TrimSpace(*snapshotBackend)) {
	case "", "local":
		snapshotStore, err = snapshot.NewLocal(*snapshotDir)
		if err != nil {
			log.Fatalf("snapshot store: %v", err)
		}
	case "s3":
		snapshotStore, err = snapshot.NewS3(context.Background(), snapshot.S3Config{
			Endpoint: *s3Endpoint, AccessKey: *s3AccessKey, SecretKey: *s3SecretKey,
			Region: *s3Region, Bucket: *s3Bucket, Prefix: s3BasePrefix + "/snapshots",
			UseSSL: *s3UseSSL, AutoCreateBucket: *s3AutoCreate,
		})
		if err != nil {
			log.Fatalf("snapshot s3 store: %v", err)
		}
	default:
		log.Fatalf("unknown -snapshot-backend %q", *snapshotBackend)
	}
	var workspaceStore workspace.Backend
	switch strings.ToLower(strings.TrimSpace(*workspaceBackend)) {
	case "", "local":
		wsDir := *workspaceDir
		if wsDir == "" {
			wsDir = filepath.Join(*snapshotDir, "workspaces")
		}
		workspaceStore, err = workspace.NewLocal(wsDir)
		if err != nil {
			log.Fatalf("workspace store: %v", err)
		}
	case "s3":
		workspaceStore, err = workspace.NewS3(context.Background(), workspace.S3Config{
			Endpoint: *s3Endpoint, AccessKey: *s3AccessKey, SecretKey: *s3SecretKey,
			Region: *s3Region, Bucket: *s3Bucket, Prefix: s3BasePrefix + "/workspaces",
			UseSSL: *s3UseSSL, AutoCreateBucket: *s3AutoCreate,
		})
		if err != nil {
			log.Fatalf("workspace s3 store: %v", err)
		}
	default:
		log.Fatalf("unknown -workspace-backend %q", *workspaceBackend)
	}

	llmIssuer := llmproxy.NewIssuerFromEnv()
	if *llmAddr != "" {
		if upstreamToken == "" {
			log.Print("warning: no ANTHROPIC_API_KEY/ANTHROPIC_AUTH_TOKEN; the LLM proxy will reject upstream calls")
		}
		proxy := llmproxy.NewProxyAuth(llmIssuer, upstream, authMode, upstreamToken)
		go func() {
			log.Printf("llm proxy listening on %s -> %s (%s)", *llmAddr, upstream, authMode)
			if err := http.ListenAndServe(*llmAddr, proxy); err != nil && !errors.Is(err, http.ErrServerClosed) {
				log.Printf("llm proxy stopped: %v", err)
			}
		}()
	}

	hostname, _ := os.Hostname()
	holderID := hostname + "-" + sessionstore.NewID()[:8]
	uploadStaging := workspace.NewStaging()
	var kubeClient kubernetes.Interface
	if rc, rerr := rest.InClusterConfig(); rerr == nil {
		if cs, cerr := kubernetes.NewForConfig(rc); cerr == nil {
			kubeClient = cs
		} else {
			log.Printf("kubernetes client unavailable: %v", cerr)
		}
	} else {
		log.Printf("kubernetes in-cluster config unavailable: %v", rerr)
	}
	nodeAgentClient := rt.NewHTTPNodeAgentClient(rt.HTTPNodeAgentOptions{
		BaseURL: *runtimeAgentURL,
		Port:    *runtimeAgentPort,
		Token:   *runtimeAgentToken,
		Kube:    kubeClient,
	})
	var podResolver rt.PodResolver
	if kubeClient != nil {
		podResolver = rt.NewKubePodResolver(kubeClient)
	}
	actorManager := actormanager.New(client, sessionStore, sessionBroker, actormanager.Config{
		Pool:                  cfg.pool,
		Namespace:             cfg.namespace,
		ClaimTTL:              30 * time.Minute,
		TurnTimeout:           cfg.jobTimeout,
		IdleTTL:               *actorIdleTTL,
		ReapInterval:          *actorReapInterval,
		Pools:                 pools,
		DefaultRuntimeClass:   pools.DefaultRuntimeClass(),
		DefaultFidelity:       pools.DefaultFidelity(),
		AllowRunc:             pools.AllowRunc(),
		Harness:               cfg.harness,
		NodeAgent:             nodeAgentClient,
		Pods:                  podResolver,
		Snapshots:             snapshotStore,
		CheckpointTimeout:     *actorCheckpointTimeout,
		RestoreTimeout:        *actorRestoreTimeout,
		SnapshotKeep:          *actorSnapshotKeep,
		SnapshotStaleTTL:      *snapshotStaleTTL,
		SnapshotMaxTotalBytes: *snapshotMaxTotalBytes,
	})
	outboxEngine := outbox.NewEngine(sessionStore)
	var allowHosts []string
	for _, h := range strings.Split(*webhookAllowHosts, ",") {
		if h = strings.TrimSpace(h); h != "" {
			allowHosts = append(allowHosts, h)
		}
	}
	outboxEngine.RegisterExecutor(outbox.NewWebhookExecutor(outbox.WebhookConfig{
		AllowHosts: allowHosts,
	}))
	outboxEngine.RegisterTool(outbox.ToolSpec{
		Name:          "webhook_post",
		Description:   "Send an idempotent JSON HTTP POST/PUT/PATCH webhook through the control-plane outbox (with SSRF protection and Idempotency-Key header).",
		Channel:       "webhook",
		Operation:     "webhook.post",
		UnknownPolicy: contracts.UnknownRetrySameKey,
		InputSchema: json.RawMessage(`{
			"type": "object",
			"properties": {
				"url": {"type": "string", "description": "Target public HTTP(S) webhook URL"},
				"method": {"type": "string", "enum": ["POST", "PUT", "PATCH"]},
				"headers": {"type": "object", "additionalProperties": {"type": "string"}},
				"body": {"type": "object"},
				"idempotency_key": {"type": "string", "description": "Optional stable deduplication key"}
			},
			"required": ["url"]
		}`),
	})

	manager := sandboxmanager.New(client, sessionStore, sessionBroker, sandboxmanager.Config{
		Pool:                  cfg.pool,
		Namespace:             cfg.namespace,
		Harness:               cfg.harness,
		TurnTimeout:           cfg.jobTimeout,
		ClaimTTL:              30 * time.Minute,
		Actors:                actorManager,
		LLMBaseURL:            *llmURL,
		Issuer:                llmIssuer,
		LLMTokenTTL:           *llmTokenTTL,
		Snapshots:             snapshotStore,
		Workspaces:            workspaceStore,
		WorkspaceURL:          *workspaceURL,
		EffectsURL:            *workspaceURL,
		OutboxNotify:          outboxEngine.Notify,
		HolderID:              holderID,
		Staging:               uploadStaging,
		MaxConcurrent:         cfg.maxConcurrent,
		MaxTenantConcurrent:   *maxTenantConcurrent,
		TenantDailyTokenLimit: *tenantDailyTokenLimit,
		IdleTTL:               *sandboxIdleTTL,
		MaxWarmPods:           *maxWarmPods,
		Model:                 *model,
	})

	if err := manager.ResumeQueued(context.Background()); err != nil {
		log.Printf("resume queued turns: %v", err)
	}

	feishuBot := feishu.New(feishu.Config{
		AppID:             os.Getenv("FEISHU_APP_ID"),
		AppSecret:         os.Getenv("FEISHU_APP_SECRET"),
		VerificationToken: os.Getenv("FEISHU_VERIFICATION_TOKEN"),
		EncryptKey:        os.Getenv("FEISHU_ENCRYPT_KEY"),
		AgentID:           os.Getenv("FEISHU_AGENT_ID"),
		TurnTimeout:       cfg.jobTimeout,
	}, directoryStore, sessionStore, sessionBroker, manager)
	if feishuBot.Enabled() {
		feishuBot.RegisterOutbox(outboxEngine)
		runAsLeader(ctx, sessionStore, "ccs-feishu-bot", func(lctx context.Context) {
			if err := feishuBot.Start(lctx); err != nil {
				log.Printf("feishu: %v", err)
			}
		})
	}
	runAsLeader(ctx, sessionStore, "ccs-outbox-dispatcher", func(lctx context.Context) {
		outboxEngine.RunDispatcher(lctx, time.Second)
	})

	var ready atomic.Bool
	mux := http.NewServeMux()
	mux.HandleFunc("GET /healthz", func(w http.ResponseWriter, r *http.Request) {
		writeJSON(w, 200, map[string]any{"status": "ok"})
	})
	mux.HandleFunc("GET /readyz", func(w http.ResponseWriter, r *http.Request) {
		if !ready.Load() {
			writeJSON(w, http.StatusServiceUnavailable, map[string]any{"status": "draining"})
			return
		}
		pctx, cancel := context.WithTimeout(r.Context(), 2*time.Second)
		defer cancel()
		if err := sessionStore.Ping(pctx); err != nil {
			writeJSON(w, http.StatusServiceUnavailable, map[string]any{"status": "not ready", "error": err.Error()})
			return
		}
		writeJSON(w, http.StatusOK, map[string]any{"status": "ready"})
	})
	mux.Handle("GET /metrics", metrics.Handler())
	mux.HandleFunc("POST /v1/jobs", api.createJob)
	mux.HandleFunc("GET /v1/jobs/{id}", api.getJob)
	mux.HandleFunc("GET /v1/jobs/{id}/events", api.jobEvents)
	mux.HandleFunc("DELETE /v1/jobs/{id}", api.cancelJob)

	// Session API is enabled only when API keys are configured.
	var sessionHandler http.Handler
	if authenticator, err := auth.FromEnv(); err != nil {
		log.Printf("session API disabled: %v", err)
	} else {
		authenticator.SetResolver(func(ctx context.Context, raw string) (auth.Principal, bool) {
			sum := sha256.Sum256([]byte(raw))
			hash := hex.EncodeToString(sum[:])
			key, err := directoryStore.LookupUserAPIKey(ctx, hash)
			if err != nil {
				return auth.Principal{}, false
			}
			role, err := directoryStore.GetMembership(ctx, key.TenantID, key.UserID)
			if err != nil {
				return auth.Principal{}, false
			}
			_ = directoryStore.TouchUserAPIKey(ctx, key.ID)
			return auth.Principal{TenantID: key.TenantID, UserID: key.UserID, Role: role}, true
		})
		sapi := sessionapi.New(sessionStore, sessionBroker)
		sapi.Dispatcher = manager
		sapi.Directory = directoryStore
		sapi.Workspaces = workspaceStore
		sapi.Snapshots = snapshotStore
		sapi.Pools = pools
		sapi.DefaultRuntimeClass = pools.DefaultRuntimeClass()
		sapi.DefaultFidelity = pools.DefaultFidelity()
		sapi.AllowRunc = pools.AllowRunc()
		sapi.Harness = cfg.harness
		sapi.AutoPlanner = autoPlanner
		sapi.AutoPlannerTimeout = *autoOrchestrateTimeout
		sapi.OutboxEngine = outboxEngine
		sapi.OutboxNotify = outboxEngine.Notify
		sessionHandler = auth.Middleware(authenticator)(sapi.TenantMiddleware(sapi.Handler()))
		// The legacy /v1/jobs routes above are more specific and still win.
		mux.Handle("/v1/", sessionHandler)
	}

	// Internal workspace CAS sync endpoints + control-plane outbox/MCP side-effect gateway.
	internalWS := &workspace.InternalHandler{
		Store:          workspaceStore,
		State:          sessionStore,
		Issuer:         llmIssuer,
		Staging:        uploadStaging,
		DisablePresign: !*workspacePresign,
		PresignTTL:     *workspacePresignTTL,
	}
	outboxInternal := (&outbox.InternalHandler{
		Engine: outboxEngine,
		Store:  sessionStore,
		Issuer: llmIssuer,
	}).Handler()
	mux.Handle("POST /internal/effects", outboxInternal)
	mux.Handle("POST /internal/mcp", outboxInternal)
	mux.Handle("POST /internal/approvals", outboxInternal)
	mux.Handle("/internal/", internalWS.Handler())

	// Web chat UI, same origin. The browser calls /api/* and this process
	// injects the server-side API key, so the key never reaches the browser.
	mux.Handle("/", webStaticHandler())
	if sessionHandler != nil {
		mux.Handle("/api/", webAPIHandler(sessionHandler, strings.TrimSpace(os.Getenv("CCS_API_KEY"))))
	}

	srv := &http.Server{
		Addr:              cfg.addr,
		Handler:           instrumentHTTP(mux),
		ReadHeaderTimeout: 10 * time.Second,
		// No WriteTimeout: SSE responses are intentionally long-lived.
	}

	go storeReaper(api.store)
	if *staleReapInterval > 0 {
		go func() {
			ticker := time.NewTicker(*staleReapInterval)
			defer ticker.Stop()
			for range ticker.C {
				rctx, cancel := context.WithTimeout(context.Background(), 10*time.Second)
				if n, err := sessionStore.RecoverStaleState(rctx); err != nil {
					log.Printf("stale reaper: %v", err)
				} else if n > 0 {
					log.Printf("stale reaper: failed %d turn(s) with expired workspace lease", n)
				}
				if err := manager.ResumeQueued(rctx); err != nil {
					log.Printf("stale reaper: resume queued: %v", err)
				}
				cancel()
			}
		}()
	}
	if *actorReapInterval > 0 {
		runAsLeader(ctx, sessionStore, "ccs-actor-reaper", func(lctx context.Context) {
			ticker := time.NewTicker(*actorReapInterval)
			defer ticker.Stop()
			for {
				select {
				case <-lctx.Done():
					return
				case <-ticker.C:
				}
				rctx, cancel := context.WithTimeout(lctx, 30*time.Second)
				actorManager.Reap(rctx)
				cancel()
			}
		})
	}
	if *snapshotGCInterval > 0 {
		runAsLeader(ctx, sessionStore, "ccs-snapshot-gc", func(lctx context.Context) {
			runOnce := func() {
				gctx, cancel := context.WithTimeout(lctx, 2*time.Minute)
				actorManager.ReapSnapshots(gctx)
				cancel()
			}
			runOnce()
			ticker := time.NewTicker(*snapshotGCInterval)
			defer ticker.Stop()
			for {
				select {
				case <-lctx.Done():
					return
				case <-ticker.C:
					runOnce()
				}
			}
		})
	}
	if *workspaceGCInterval > 0 {
		maint := maintenance.Deps{
			Store: sessionStore, Workspaces: workspaceStore,
			Snapshots: snapshotStore, Directory: directoryStore,
		}
		runAsLeader(ctx, sessionStore, "ccs-workspace-gc", func(lctx context.Context) {
			ticker := time.NewTicker(*workspaceGCInterval)
			defer ticker.Stop()
			for {
				select {
				case <-lctx.Done():
					return
				case <-ticker.C:
				}
				gctx, cancel := context.WithTimeout(lctx, 2*time.Minute)
				if err := runWorkspaceGC(gctx, sessionStore, workspaceStore, *workspaceKeepVersions, *workspaceGCMinAge); err != nil {
					log.Printf("workspace gc: %v", err)
				}
				if *workspaceRetention > 0 {
					if deleted, err := sessionStore.ListDeletedWorkspacesBefore(gctx, time.Now().UTC().Add(-*workspaceRetention)); err != nil {
						log.Printf("workspace retention: %v", err)
					} else {
						for _, ws := range deleted {
							if err := maint.PurgeWorkspace(gctx, ws.TenantID, ws.ID); err != nil {
								log.Printf("workspace retention purge %s/%s: %v", ws.TenantID, ws.ID, err)
							}
						}
					}
				}
				cancel()
			}
		})
	}

	ready.Store(true)
	go func() {
		poolNames := make([]string, 0)
		for _, p := range pools.Pools() {
			poolNames = append(poolNames, p.RuntimeClass+"/"+p.Mode+"/"+p.HarnessType+"="+p.Name)
		}
		log.Printf("gateway listening on %s (pool=%s ns=%s maxConcurrent=%d defaultRuntime=%s defaultFidelity=%s allowRunc=%v pools=[%s])",
			cfg.addr, cfg.pool, cfg.namespace, cfg.maxConcurrent,
			pools.DefaultRuntimeClass(), pools.DefaultFidelity(), pools.AllowRunc(), strings.Join(poolNames, ", "))
		if err := srv.ListenAndServe(); err != nil && !errors.Is(err, http.ErrServerClosed) {
			log.Fatalf("listen: %v", err)
		}
	}()

	<-ctx.Done()
	log.Print("shutting down: draining HTTP and active turns")
	ready.Store(false)
	shutdownCtx, cancel := context.WithTimeout(context.Background(), 20*time.Second)
	defer cancel()
	if err := srv.Shutdown(shutdownCtx); err != nil {
		log.Printf("http shutdown: %v", err)
	}
	if err := manager.Wait(shutdownCtx); err != nil {
		log.Printf("turn drain incomplete: %v", err)
	} else {
		log.Print("all active turns drained")
	}
	manager.CloseWarm(shutdownCtx)
}

type api struct {
	cfg        config
	store      *store
	client     *sandbox.Client
	sem        chan struct{}
	httpClient *http.Client
}

type createJobRequest struct {
	Prompt         string `json:"prompt"`
	TimeoutSeconds int    `json:"timeout_seconds,omitempty"`
}

func (a *api) createJob(w http.ResponseWriter, r *http.Request) {
	var req createJobRequest
	if err := json.NewDecoder(http.MaxBytesReader(w, r.Body, 1<<20)).Decode(&req); err != nil {
		writeErr(w, 400, "invalid JSON body")
		return
	}
	if strings.TrimSpace(req.Prompt) == "" {
		writeErr(w, 400, "prompt is required")
		return
	}
	timeout := a.cfg.jobTimeout
	if req.TimeoutSeconds > 0 {
		want := time.Duration(req.TimeoutSeconds) * time.Second
		if want < timeout {
			timeout = want
		}
	}

	j := a.store.newJob(req.Prompt)
	go a.runJob(j, timeout)

	writeJSON(w, 202, map[string]any{
		"job_id":  j.id,
		"status":  j.snapshot().Status,
		"events":  "/v1/jobs/" + j.id + "/events",
		"timeout": timeout.String(),
	})
}

func (a *api) getJob(w http.ResponseWriter, r *http.Request) {
	j, err := a.store.get(r.PathValue("id"))
	if err != nil {
		writeErr(w, 404, err.Error())
		return
	}
	writeJSON(w, 200, j.snapshot())
}

func (a *api) cancelJob(w http.ResponseWriter, r *http.Request) {
	j, err := a.store.get(r.PathValue("id"))
	if err != nil {
		writeErr(w, 404, err.Error())
		return
	}
	j.cancel("canceled by client")
	writeJSON(w, 202, map[string]any{"job_id": j.id, "status": j.snapshot().Status})
}

// jobEvents streams the job as Server-Sent Events: the backlog first, so a
// client that connects late still sees everything, then live updates.
func (a *api) jobEvents(w http.ResponseWriter, r *http.Request) {
	j, err := a.store.get(r.PathValue("id"))
	if err != nil {
		writeErr(w, 404, err.Error())
		return
	}

	flusher, ok := w.(http.Flusher)
	if !ok {
		writeErr(w, 500, "streaming unsupported")
		return
	}

	w.Header().Set("Content-Type", "text/event-stream")
	w.Header().Set("Cache-Control", "no-cache, no-transform")
	w.Header().Set("Connection", "keep-alive")
	w.Header().Set("X-Accel-Buffering", "no")
	w.WriteHeader(200)

	ch, backlog, unsubscribe := j.subscribe()
	defer unsubscribe()

	for _, ev := range backlog {
		writeSSE(w, ev)
	}
	flusher.Flush()
	if j.finished() {
		return
	}

	heartbeat := time.NewTicker(15 * time.Second)
	defer heartbeat.Stop()
	for {
		select {
		case <-r.Context().Done():
			return
		case ev, open := <-ch:
			if !open {
				return
			}
			writeSSE(w, ev)
			flusher.Flush()
			if ev.Kind == "done" || ev.Kind == "failed" || ev.Kind == "canceled" {
				return
			}
		case <-heartbeat.C:
			// keeps idle proxies from closing the connection mid-run
			_, _ = w.Write([]byte(": ping\n\n"))
			flusher.Flush()
		}
	}
}

func writeSSE(w http.ResponseWriter, ev sseEvent) {
	payload, err := json.Marshal(ev)
	if err != nil {
		return
	}
	_, _ = w.Write([]byte("event: " + ev.Kind + "\ndata: " + string(payload) + "\n\n"))
}

func writeJSON(w http.ResponseWriter, code int, v any) {
	w.Header().Set("Content-Type", "application/json")
	w.WriteHeader(code)
	_ = json.NewEncoder(w).Encode(v)
}

func writeErr(w http.ResponseWriter, code int, msg string) {
	writeJSON(w, code, map[string]any{"error": msg})
}

func storeReaper(s *store) {
	ticker := time.NewTicker(5 * time.Minute)
	defer ticker.Stop()
	for range ticker.C {
		s.reap()
	}
}

func init() {
	log.SetOutput(os.Stderr)
	log.SetFlags(log.LstdFlags | log.Lmicroseconds)
}

type statusRecorder struct {
	http.ResponseWriter
	status int
}

func (r *statusRecorder) WriteHeader(code int) {
	r.status = code
	r.ResponseWriter.WriteHeader(code)
}

func (r *statusRecorder) Flush() {
	if f, ok := r.ResponseWriter.(http.Flusher); ok {
		f.Flush()
	}
}

func instrumentHTTP(next http.Handler) http.Handler {
	return http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		rec := &statusRecorder{ResponseWriter: w, status: http.StatusOK}
		next.ServeHTTP(rec, r)
		metrics.CounterAdd("ccs_http_requests_total", "HTTP requests handled by the gateway", 1)
		if rec.status >= 500 {
			metrics.CounterAdd("ccs_http_5xx_total", "HTTP 5xx responses", 1)
		}
	})
}

// runAsLeader acquires a PostgreSQL advisory lock so singleton background work
// (Feishu long connection, GC/retention) runs on only one gateway replica and
// fails over if that replica exits.
func runAsLeader(ctx context.Context, st sessionstore.Store, name string, fn func(context.Context)) {
	go func() {
		for {
			if ctx.Err() != nil {
				return
			}
			release, ok, err := st.AcquireLeaderLock(ctx, name)
			if err != nil {
				log.Printf("leader %s: %v", name, err)
			} else if ok {
				log.Printf("leader %s: acquired", name)
				fn(ctx)
				release()
				log.Printf("leader %s: released", name)
			}
			select {
			case <-ctx.Done():
				return
			case <-time.After(10 * time.Second):
			}
		}
	}()
}
