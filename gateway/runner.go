package main

import (
	"bufio"
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"log"
	"net"
	"net/http"
	"strings"
	"time"

	"sigs.k8s.io/agent-sandbox/clients/go/sandbox"
)

// The prompt is handed over as a file rather than interpolated into a shell
// command: no quoting bugs, no injection surface, multi-line prompts just work.
const promptFile = ".ccs-prompt.txt"

// runJob is the whole happy path plus every failure path in one place:
// gate -> claim -> stamp -> hand over -> stream -> release.
func (a *api) runJob(j *job, timeout time.Duration) {
	ctx, cancel := context.WithTimeout(context.Background(), timeout)
	defer cancel()
	j.setCancel(cancel)

	// Concurrency gate. Jobs beyond maxConcurrent wait here instead of opening
	// sandboxes the pool cannot serve; the queue is this channel.
	select {
	case a.sem <- struct{}{}:
	case <-ctx.Done():
		j.finish(statusCanceled, 0, j.cancelMessage())
		return
	}
	defer func() { <-a.sem }()

	j.setStatus(statusClaiming)
	claimStart := time.Now()
	sb, err := a.client.CreateSandbox(ctx, a.cfg.pool, a.cfg.namespace)
	if err != nil {
		if ctx.Err() != nil {
			j.finish(statusCanceled, 0, j.cancelMessage())
			return
		}
		j.finish(statusFailed, 0, "claim sandbox: "+err.Error())
		return
	}
	defer a.release(sb)

	j.setSandbox(sb.SandboxName(), sb.PodName())
	claimTook := time.Since(claimStart).Round(time.Millisecond)
	log.Printf("job %s claimed sandbox=%s pod=%s in %s", j.id, sb.SandboxName(), sb.PodName(), claimTook)

	// Which AI build served this job. Recorded per job on purpose: after an
	// image rollout you can attribute quality/cost changes to a build stamp
	// instead of guessing.
	if res, err := sb.Run(ctx, "cat /opt/claude/build.txt 2>/dev/null || echo unknown"); err == nil {
		j.setBuild(strings.TrimSpace(res.Stdout))
	}

	fqdn := sb.ServiceFQDN()
	if fqdn == "" {
		j.finish(statusFailed, 0,
			"sandbox has no ServiceFQDN: set spec.service: true on the SandboxTemplate")
		return
	}

	if err := sb.Write(ctx, promptFile, []byte(j.prompt)); err != nil {
		if ctx.Err() != nil {
			j.finish(statusCanceled, 0, j.cancelMessage())
			return
		}
		j.finish(statusFailed, 0, "write prompt: "+err.Error())
		return
	}

	j.setStatus(statusRunning)
	code, timedOut, streamErr := a.stream(ctx, j, fqdn, timeout)

	switch {
	case ctx.Err() != nil && streamErr != nil:
		j.finish(statusCanceled, code, j.cancelMessage())
	case streamErr != nil:
		j.finish(statusFailed, code, "stream: "+streamErr.Error())
	case timedOut:
		j.finish(statusFailed, code, "timed out inside the sandbox")
	case code != 0:
		j.finish(statusFailed, code, fmt.Sprintf("agent exited with code %d", code))
	default:
		j.finish(statusDone, 0, "")
	}
}

// stream reads the sandbox's NDJSON stream and republishes it as job events.
// It returns the agent's exit code and whether the sandbox hit its timeout.
func (a *api) stream(ctx context.Context, j *job, fqdn string, timeout time.Duration) (int, bool, error) {
	payload, err := json.Marshal(map[string]any{
		"command":         `claude-run "$(cat /workspace/` + promptFile + `)"`,
		"timeout_seconds": int(timeout.Seconds()),
	})
	if err != nil {
		return 0, false, err
	}

	// Leave headroom over the sandbox-side cap so the agent's own timeout
	// fires first and we still receive the exit event.
	ctx, cancel := context.WithTimeout(ctx, timeout+30*time.Second)
	defer cancel()

	req, err := http.NewRequestWithContext(ctx, http.MethodPost,
		"http://"+fqdn+":8888/execute_stream", bytes.NewReader(payload))
	if err != nil {
		return 0, false, err
	}
	req.Header.Set("Content-Type", "application/json")

	resp, err := a.httpClient.Do(req)
	if err != nil {
		return 0, false, err
	}
	defer resp.Body.Close()

	if resp.StatusCode != http.StatusOK {
		body, _ := io.ReadAll(io.LimitReader(resp.Body, 4096))
		return 0, false, fmt.Errorf("sandbox returned %d: %s", resp.StatusCode, strings.TrimSpace(string(body)))
	}

	scanner := bufio.NewScanner(resp.Body)
	scanner.Buffer(make([]byte, 64*1024), 4<<20)

	for scanner.Scan() {
		line := bytes.TrimSpace(scanner.Bytes())
		if len(line) == 0 {
			continue
		}
		var msg struct {
			Stream     string `json:"stream"`
			Data       string `json:"data"`
			Event      string `json:"event"`
			ExitCode   int    `json:"exit_code"`
			TimedOut   bool   `json:"timed_out"`
			LimitBytes int64  `json:"limit_bytes"`
		}
		if err := json.Unmarshal(line, &msg); err != nil {
			continue // unknown line: ignore rather than kill the run
		}

		switch {
		case msg.Stream != "":
			j.emit(sseEvent{Kind: msg.Stream, Data: msg.Data})
			if msg.Stream == "stdout" {
				j.writeOutput(msg.Data)
			}
		case msg.Event == "truncated":
			j.emit(sseEvent{Kind: "stderr", Message: fmt.Sprintf("sandbox output capped at %d bytes", msg.LimitBytes)})
		case msg.Event == "exit":
			return msg.ExitCode, msg.TimedOut, nil
		}
	}
	if err := scanner.Err(); err != nil {
		return 0, false, err
	}
	return 0, false, errors.New("stream ended without an exit event")
}

// release hands the sandbox back to the pool. Close tears down the SDK's
// connection; DeleteSandbox deletes the claim, which is what actually returns
// the pod to the warm pool.
func (a *api) release(sb *sandbox.Sandbox) {
	ctx, cancel := context.WithTimeout(context.Background(), 20*time.Second)
	defer cancel()

	claim := sb.ClaimName()
	if err := sb.Close(ctx); err != nil {
		log.Printf("close sandbox %s: %v", claim, err)
	}
	if claim == "" {
		return
	}
	if err := a.client.DeleteSandbox(ctx, claim, a.cfg.namespace); err != nil {
		log.Printf("delete claim %s: %v", claim, err)
	}
}

func newHTTPClient() *http.Client {
	return &http.Client{
		// No Timeout: the per-job context governs, and SSE-style bodies are
		// meant to stay open for minutes.
		Transport: &http.Transport{
			DialContext:           (&net.Dialer{Timeout: 5 * time.Second}).DialContext,
			ResponseHeaderTimeout: 30 * time.Second,
			MaxIdleConnsPerHost:   2,
			// sandbox output can be large; keep the stream uncompressed so a
			// proxy cannot buffer it
			DisableCompression: true,
		},
	}
}
