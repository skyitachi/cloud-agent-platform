// Package sandboxmanager is the P0 bridge between the session control plane
// and Agent Sandbox: claim a Pod, restore the latest dual snapshot, run one
// structured turn, persist events and a new snapshot pair, and release.
package sandboxmanager

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"log"
	"os"
	"strings"
	"time"

	agentsandbox "sigs.k8s.io/agent-sandbox/clients/go/sandbox"

	"gateway/broker"
	"gateway/contracts"
	"gateway/llmproxy"
	"gateway/snapshot"
	"gateway/store"
)

type Config struct {
	Pool        string
	Namespace   string
	Harness     string
	TurnTimeout time.Duration
	ClaimTTL    time.Duration

	// LLMBaseURL is the proxy URL the sandbox should use. Empty disables
	// per-turn LLM binding (dev/mock).
	LLMBaseURL  string
	Issuer      *llmproxy.Issuer
	LLMTokenTTL time.Duration

	// Snapshots is the object store for /workspace and /agent-home tarballs.
	// Nil disables persistence (A8 behavior).
	Snapshots snapshot.Store

	// Model is sent to the runtime; empty uses the harness default.
	Model string
}

type Manager struct {
	client *agentsandbox.Client
	store  store.Store
	broker broker.Broker
	cfg    Config
}

func New(client *agentsandbox.Client, st store.Store, br broker.Broker, cfg Config) *Manager {
	if cfg.Harness == "" {
		cfg.Harness = "claude-agent-sdk"
	}
	if cfg.TurnTimeout <= 0 {
		cfg.TurnTimeout = 10 * time.Minute
	}
	if cfg.ClaimTTL <= 0 {
		cfg.ClaimTTL = 30 * time.Minute
	}
	if cfg.LLMTokenTTL <= 0 {
		cfg.LLMTokenTTL = 15 * time.Minute
	}
	return &Manager{client: client, store: st, broker: br, cfg: cfg}
}

// Dispatch runs a turn asynchronously. The HTTP handler returns 202 first.
func (m *Manager) Dispatch(tenantID, sessionID, turnID string) {
	go m.runTurn(tenantID, sessionID, turnID)
}

func (m *Manager) runTurn(tenantID, sessionID, turnID string) {
	ctx, cancel := context.WithTimeout(context.Background(), m.cfg.TurnTimeout)
	defer cancel()

	if _, err := m.store.GetTurn(ctx, tenantID, turnID); err != nil {
		log.Printf("[sandbox] turn %s: %v", turnID, err)
		return
	}
	if err := m.store.UpdateTurnStatus(ctx, tenantID, turnID, contracts.TurnRunning, nil); err != nil {
		log.Printf("[sandbox] turn %s mark running: %v", turnID, err)
	}

	sb, err := m.client.CreateSandbox(ctx, m.cfg.Pool, m.cfg.Namespace,
		agentsandbox.WithShutdownAfter(m.cfg.ClaimTTL))
	if err != nil {
		m.fail(tenantID, sessionID, turnID, "claim sandbox: "+err.Error())
		return
	}
	defer m.release(sb)
	log.Printf("[sandbox] turn %s claimed sandbox=%s pod=%s", turnID, sb.SandboxName(), sb.PodName())

	expectedWS, expectedCP, err := m.restore(ctx, sb, tenantID, sessionID)
	if err != nil {
		m.fail(tenantID, sessionID, turnID, "restore snapshot: "+err.Error())
		return
	}

	req, err := m.turnRequest(ctx, tenantID, sessionID, turnID)
	if err != nil {
		m.fail(tenantID, sessionID, turnID, "build turn request: "+err.Error())
		return
	}
	raw, err := json.Marshal(req)
	if err != nil {
		m.fail(tenantID, sessionID, turnID, "marshal turn request: "+err.Error())
		return
	}
	if err := sb.Write(ctx, ".ccs-turn.json", raw, agentsandbox.WithTimeout(30*time.Second)); err != nil {
		m.fail(tenantID, sessionID, turnID, "write turn request: "+err.Error())
		return
	}

	// curl runs inside the Pod, so the data path works with port-forward
	// connectivity locally and with an in-cluster Service in production.
	cmd := `curl -sS -N -X POST http://127.0.0.1:8888/v1/turns -H 'Content-Type: application/json' --data-binary @/workspace/.ccs-turn.json`
	res, err := sb.Run(ctx, cmd, agentsandbox.WithTimeout(m.cfg.TurnTimeout))
	if err != nil {
		m.fail(tenantID, sessionID, turnID, "run turn: "+err.Error())
		return
	}
	if res.ExitCode != 0 {
		m.fail(tenantID, sessionID, turnID,
			fmt.Sprintf("runtime exit %d: %s", res.ExitCode, truncate(res.Stderr, 500)))
		return
	}

	outcome := m.consume(ctx, tenantID, sessionID, turnID, res.Stdout)
	if outcome.terminal != "done" {
		return
	}

	if m.cfg.Snapshots == nil {
		now := time.Now().UTC()
		_ = m.store.UpdateTurnStatus(ctx, tenantID, turnID, contracts.TurnDone, &now)
		return
	}
	if err := m.snapshotAndCommit(ctx, sb, tenantID, sessionID, turnID,
		outcome.assistantMessageID, expectedWS, expectedCP); err != nil {
		m.fail(tenantID, sessionID, turnID, "snapshot: "+err.Error())
	}
}

func (m *Manager) turnRequest(ctx context.Context, tenantID, sessionID, turnID string) (contracts.TurnRequest, error) {
	msgs, err := m.store.ListMessages(ctx, tenantID, sessionID, 200)
	if err != nil {
		return contracts.TurnRequest{}, err
	}
	var input contracts.Message
	history := make([]contracts.Message, 0, len(msgs))
	for _, msg := range msgs {
		if msg.TurnID == turnID {
			input = msg
			continue
		}
		history = append(history, msg)
	}
	if input.ID == "" {
		return contracts.TurnRequest{}, fmt.Errorf("user message for turn %s not found", turnID)
	}
	req := contracts.TurnRequest{
		SessionID:   sessionID,
		TurnID:      turnID,
		HarnessType: m.cfg.Harness,
		Input:       input,
		History:     history,
		Policy:      contracts.Policy{},
		Workspace:   "/workspace",
		AgentHome:   "/agent-home",
		Model:       m.cfg.Model,
		MaxTurns:    30,
	}
	if m.cfg.LLMBaseURL != "" && m.cfg.Issuer != nil {
		token, err := m.cfg.Issuer.Issue(llmproxy.Claims{
			TenantID: tenantID, SessionID: sessionID, TurnID: turnID,
		}, m.cfg.LLMTokenTTL)
		if err != nil {
			return contracts.TurnRequest{}, fmt.Errorf("issue llm token: %w", err)
		}
		req.LLM = &contracts.LLMBinding{BaseURL: m.cfg.LLMBaseURL, Token: token}
	}
	return req, nil
}

// restore writes the latest workspace/checkpoint tarballs into the Pod and
// extracts them. It returns the versions the commit must advance from.
func (m *Manager) restore(ctx context.Context, sb *agentsandbox.Sandbox, tenantID, sessionID string) (int64, int64, error) {
	ver, err := m.store.GetSessionVersion(ctx, tenantID, sessionID)
	if errors.Is(err, store.ErrNotFound) {
		return 0, 0, nil
	}
	if err != nil {
		return 0, 0, err
	}
	if m.cfg.Snapshots == nil {
		return ver.WorkspaceVersion, ver.CheckpointVersion, nil
	}

	restoreFile := func(snapshotID, target string) error {
		if snapshotID == "" {
			return nil
		}
		s, err := m.store.GetSnapshot(ctx, tenantID, snapshotID)
		if err != nil {
			return err
		}
		data, err := m.cfg.Snapshots.Get(ctx, s.S3URI)
		if err != nil {
			// Losing a snapshot object (e.g. a gateway pod restart on
			// non-persistent storage) must not brick the session forever:
			// start from an empty workspace/checkpoint and re-snapshot at
			// the end of this turn.
			if errors.Is(err, os.ErrNotExist) {
				log.Printf("[sandbox] session %s: snapshot object %s missing, restoring empty %s",
					sessionID, s.S3URI, target)
				return nil
			}
			return err
		}
		return sb.Write(ctx, target, data, agentsandbox.WithTimeout(2*time.Minute))
	}
	if err := restoreFile(ver.WorkspaceSnapshotID, ".ccs-ws.tgz"); err != nil {
		return 0, 0, fmt.Errorf("restore workspace object: %w", err)
	}
	if err := restoreFile(ver.CheckpointSnapshotID, ".ccs-home.tgz"); err != nil {
		return 0, 0, fmt.Errorf("restore checkpoint object: %w", err)
	}

	_, err = sb.Run(ctx, `mkdir -p /workspace /agent-home
if [ -f /workspace/.ccs-ws.tgz ]; then tar -xzf /workspace/.ccs-ws.tgz -C /workspace; fi
if [ -f /workspace/.ccs-home.tgz ]; then tar -xzf /workspace/.ccs-home.tgz -C /agent-home; fi
rm -f /workspace/.ccs-ws.tgz /workspace/.ccs-home.tgz
true`, agentsandbox.WithTimeout(2*time.Minute))
	if err != nil {
		return 0, 0, fmt.Errorf("extract snapshots: %w", err)
	}
	return ver.WorkspaceVersion, ver.CheckpointVersion, nil
}

func (m *Manager) snapshotAndCommit(ctx context.Context, sb *agentsandbox.Sandbox, tenantID, sessionID, turnID, assistantMessageID string, expectedWS, expectedCP int64) error {
	if _, err := sb.Run(ctx, `tar -czf .ccs-ws.tgz --exclude=.ccs-ws.tgz --exclude=.ccs-home.tgz --exclude=.ccs-turn.json -C /workspace .
tar -czf .ccs-home.tgz -C /agent-home .`, agentsandbox.WithTimeout(2*time.Minute)); err != nil {
		return fmt.Errorf("tar snapshots: %w", err)
	}

	ws, err := sb.Read(ctx, ".ccs-ws.tgz", agentsandbox.WithTimeout(2*time.Minute))
	if err != nil {
		return fmt.Errorf("read workspace snapshot: %w", err)
	}
	home, err := sb.Read(ctx, ".ccs-home.tgz", agentsandbox.WithTimeout(2*time.Minute))
	if err != nil {
		return fmt.Errorf("read checkpoint snapshot: %w", err)
	}
	_, _ = sb.Run(ctx, `rm -f /workspace/.ccs-ws.tgz /workspace/.ccs-home.tgz`,
		agentsandbox.WithTimeout(30*time.Second))

	stamp := time.Now().UTC().Format("20060102T150405.000000000Z")
	wsURI, err := m.cfg.Snapshots.Put(ctx,
		fmt.Sprintf("sessions/%s/workspace/%s.tgz", sessionID, stamp), ws)
	if err != nil {
		return fmt.Errorf("store workspace snapshot: %w", err)
	}
	homeURI, err := m.cfg.Snapshots.Put(ctx,
		fmt.Sprintf("sessions/%s/checkpoints/%s/%s.tgz", sessionID, m.cfg.Harness, stamp), home)
	if err != nil {
		return fmt.Errorf("store checkpoint snapshot: %w", err)
	}

	now := time.Now().UTC()
	return m.store.CommitTurn(ctx, store.TurnCommit{
		TenantID:   tenantID,
		SessionID:  sessionID,
		TurnID:     turnID,
		Status:     contracts.TurnDone,
		FinishedAt: &now,
		WorkspaceSnapshot: &store.Snapshot{
			TenantID: tenantID, SessionID: sessionID, Kind: "workspace", S3URI: wsURI,
		},
		CheckpointSnapshot: &store.Snapshot{
			TenantID: tenantID, SessionID: sessionID, Kind: "checkpoint",
			HarnessType: m.cfg.Harness, S3URI: homeURI,
		},
		HeadMessageID:             assistantMessageID,
		ExpectedWorkspaceVersion:  expectedWS,
		ExpectedCheckpointVersion: expectedCP,
	})
}

type eventData struct {
	Text     string          `json:"text"`
	Result   string          `json:"result"`
	Message  string          `json:"message"`
	NativeID string          `json:"native_id"`
	Usage    contracts.Usage `json:"usage"`
	ExitCode int             `json:"exit_code"`
}

type turnOutcome struct {
	terminal           string
	text               string
	assistantMessageID string
}

func (m *Manager) consume(ctx context.Context, tenantID, sessionID, turnID, stdout string) turnOutcome {
	var text strings.Builder
	terminal := ""

	for _, line := range strings.Split(stdout, "\n") {
		line = strings.TrimSpace(line)
		if line == "" {
			continue
		}
		var ev contracts.Event
		if err := json.Unmarshal([]byte(line), &ev); err != nil {
			log.Printf("[sandbox] turn %s: skip non-event line: %s", turnID, truncate(line, 200))
			continue
		}
		ev.TenantID, ev.SessionID, ev.TurnID = tenantID, sessionID, turnID

		var d eventData
		if len(ev.Data) > 0 {
			_ = json.Unmarshal(ev.Data, &d)
		}
		switch ev.Kind {
		case contracts.EventAssistantText:
			text.WriteString(d.Text)
		case contracts.EventTurnCompleted:
			terminal = "done"
			if text.Len() == 0 && d.Result != "" {
				text.WriteString(d.Result)
			}
		case contracts.EventTurnFailed:
			terminal = "failed"
		case contracts.EventTurnCanceled:
			terminal = "canceled"
		}

		stored, err := m.store.AppendSessionEvent(ctx, ev)
		if err != nil {
			log.Printf("[sandbox] turn %s append %s: %v", turnID, ev.Kind, err)
			continue
		}
		ev.Seq = stored.Seq
		_ = m.broker.Publish(ctx, sessionID, ev)
	}

	now := time.Now().UTC()
	out := turnOutcome{terminal: terminal, text: text.String()}
	switch terminal {
	case "done":
		if text.Len() > 0 {
			out.assistantMessageID = "msg_" + store.NewID()[:16]
			if err := m.store.AppendMessage(ctx, contracts.Message{
				ID:        out.assistantMessageID,
				TenantID:  tenantID,
				SessionID: sessionID,
				TurnID:    turnID,
				Role:      contracts.RoleAssistant,
				Parts:     []contracts.Part{{Type: contracts.PartText, Text: text.String()}},
			}); err != nil {
				log.Printf("[sandbox] turn %s append assistant message: %v", turnID, err)
			}
		}
	case "canceled":
		_ = m.store.UpdateTurnStatus(ctx, tenantID, turnID, contracts.TurnCanceled, &now)
	case "failed":
		_ = m.store.UpdateTurnStatus(ctx, tenantID, turnID, contracts.TurnFailed, &now)
	default:
		m.fail(tenantID, sessionID, turnID, "runtime ended without a terminal event")
		out.terminal = "failed"
	}
	return out
}

// fail records a control-plane failure using a fresh context, because the
// turn context may already be canceled.
func (m *Manager) fail(tenantID, sessionID, turnID, msg string) {
	ctx, cancel := context.WithTimeout(context.Background(), 10*time.Second)
	defer cancel()

	data, _ := json.Marshal(map[string]string{"message": msg})
	ev, err := m.store.AppendSessionEvent(ctx, contracts.Event{
		TenantID: tenantID, SessionID: sessionID, TurnID: turnID,
		Kind: contracts.EventTurnFailed, Data: data,
	})
	if err == nil {
		_ = m.broker.Publish(ctx, sessionID, ev)
	} else {
		log.Printf("[sandbox] turn %s append failure: %v", turnID, err)
	}
	now := time.Now().UTC()
	if err := m.store.UpdateTurnStatus(ctx, tenantID, turnID, contracts.TurnFailed, &now); err != nil {
		log.Printf("[sandbox] turn %s mark failed: %v", turnID, err)
	}
	log.Printf("[sandbox] turn %s failed: %s", turnID, msg)
}

func (m *Manager) release(sb *agentsandbox.Sandbox) {
	ctx, cancel := context.WithTimeout(context.Background(), 20*time.Second)
	defer cancel()

	claim := sb.ClaimName()
	if err := sb.Close(ctx); err != nil {
		log.Printf("[sandbox] close %s: %v", claim, err)
	}
	if claim == "" {
		return
	}
	if err := m.client.DeleteSandbox(ctx, claim, m.cfg.Namespace); err != nil {
		log.Printf("[sandbox] delete claim %s: %v", claim, err)
	}
}

func truncate(s string, n int) string {
	if len(s) <= n {
		return s
	}
	return s[:n] + "..."
}
