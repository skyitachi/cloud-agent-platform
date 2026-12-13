// Package sandbox runs the Claude Code sandbox image as a disposable
// container and streams the agent's output back to the caller.
//
// The container contract is the same one used by ../run.sh:
//
//	-v <host workspace>:/workspace              (read/write)
//	-v <claude settings>:/config/settings.json  (read-only)
//
// Only the workspace is mounted, so the agent's filesystem view is limited to
// it; the image additionally enforces Claude Code permissions and bubblewrap
// rules (see agent.mjs).
package sandbox

import (
	"bytes"
	"context"
	"errors"
	"fmt"
	"io"
	"os"
	"os/exec"
	"strings"
	"sync"
	"time"
)

// Defaults mirror run.sh so both entry points behave the same way.
const (
	DefaultImage    = "claude-code-sandbox:latest"
	DefaultTimeout  = 10 * time.Minute
	DefaultPrompt   = "List the files in the current workspace and summarize what this project is."
	containerWS     = "/workspace"
	containerConfig = "/config/settings.json"
)

// Request describes one sandbox invocation.
type Request struct {
	Image     string        // container image, default DefaultImage
	Workspace string        // host directory mounted at /workspace (required)
	Settings  string        // host path to Claude settings.json (required)
	Prompt    string        // prompt passed to the agent
	Name      string        // container name (auto-generated when empty)
	User      string        // uid:gid inside the container, default current user
	Timeout   time.Duration // hard limit, default DefaultTimeout
	TTY       bool          // allocate a TTY (interactive terminal only)
	Stdout    io.Writer     // nil means capture into Result.Stdout
	Stderr    io.Writer     // nil means capture into Result.Stderr
}

// Result is the outcome of a Request.
type Result struct {
	Name     string
	Prompt   string
	ExitCode int
	Duration time.Duration
	Stdout   string
	Stderr   string
	Err      error
}

// OK reports whether the sandbox exited cleanly.
func (r Result) OK() bool { return r.Err == nil && r.ExitCode == 0 }

var nameSeq struct {
	sync.Mutex
	n int
}

func nextName() string {
	nameSeq.Lock()
	nameSeq.n++
	n := nameSeq.n
	nameSeq.Unlock()
	return fmt.Sprintf("ccs-%s-%d", time.Now().Format("150405"), n)
}

// Run starts the container, streams its output, waits for it to exit and
// removes it. A timeout kills the CLI process and force-removes the container
// so nothing is left behind.
//
// If a TTY was requested but docker rejects it (stdin is not a terminal), the
// run is retried once without a TTY instead of failing.
func Run(ctx context.Context, req Request) Result {
	req.Image = firstNonEmpty(req.Image, DefaultImage)
	req.Prompt = firstNonEmpty(req.Prompt, DefaultPrompt)
	if req.Timeout <= 0 {
		req.Timeout = DefaultTimeout
	}
	if req.Name == "" {
		req.Name = nextName()
	}

	res, tail := runOnce(ctx, req)
	if req.TTY && strings.Contains(tail, "not a terminal") {
		forceRemove(req.Name)
		req.TTY = false
		res, _ = runOnce(ctx, req)
	}
	return res
}

func runOnce(ctx context.Context, req Request) (Result, string) {
	res := Result{Prompt: req.Prompt, Name: req.Name}
	start := time.Now()

	if err := validate(req); err != nil {
		res.Err = err
		res.ExitCode = -1
		res.Duration = time.Since(start)
		return res, ""
	}

	timeout := req.Timeout
	ctx, cancel := context.WithTimeout(ctx, timeout)
	defer cancel()

	var stdoutBuf, stderrBuf bytes.Buffer
	stdout := req.Stdout
	if stdout == nil {
		stdout = &stdoutBuf
	}
	stderr := req.Stderr
	if stderr == nil {
		stderr = &stderrBuf
	}
	// Keep a small copy of stderr so error paths can be inspected even when
	// the output is being streamed to the caller.
	recorder := &tailWriter{w: stderr}

	cmd := exec.CommandContext(ctx, "docker", buildArgs(req)...)
	cmd.Stdout = stdout
	cmd.Stderr = recorder
	if req.TTY {
		cmd.Stdin = os.Stdin
	}
	// docker reads DOCKER_HOST / DOCKER_CONFIG from the environment; nothing
	// from it is forwarded into the agent.
	cmd.Env = os.Environ()

	err := cmd.Run()
	res.Duration = time.Since(start)
	res.Stdout = stdoutBuf.String()
	res.Stderr = stderrBuf.String()

	switch {
	case ctx.Err() != nil:
		// Timed out or interrupted: the docker CLI is gone, so the container
		// survives --rm. Remove it explicitly.
		forceRemove(req.Name)
		if errors.Is(ctx.Err(), context.DeadlineExceeded) {
			res.Err = fmt.Errorf("sandbox %s exceeded %s and was removed", req.Name, timeout)
		} else {
			res.Err = fmt.Errorf("sandbox %s interrupted and was removed", req.Name)
		}
		res.ExitCode = -1
	case err != nil:
		var ee *exec.ExitError
		if errors.As(err, &ee) {
			res.ExitCode = ee.ExitCode()
			res.Err = fmt.Errorf("sandbox %s exited with code %d", req.Name, res.ExitCode)
		} else {
			res.ExitCode = -1
			res.Err = err
		}
	}
	return res, recorder.String()
}

// tailWriter forwards writes to the real writer and keeps the last few KB,
// which is enough to classify a startup failure.
type tailWriter struct {
	w   io.Writer
	buf []byte
}

func (t *tailWriter) Write(p []byte) (int, error) {
	t.buf = append(t.buf, p...)
	if len(t.buf) > 8192 {
		t.buf = t.buf[len(t.buf)-8192:]
	}
	return t.w.Write(p)
}

func (t *tailWriter) String() string { return string(t.buf) }

func buildArgs(req Request) []string {
	args := []string{"run", "--rm", "-i"}
	if req.TTY {
		args = append(args, "-t")
	}
	args = append(args,
		"--name", req.Name,
		// bubblewrap needs these two relaxations inside a Docker container,
		// otherwise it cannot mount /proc for the sandbox namespace.
		"--security-opt", "seccomp=unconfined",
		"--security-opt", "systempaths=unconfined",
		"--user", req.User,
		"-v", req.Workspace+":"+containerWS,
		"-v", req.Settings+":"+containerConfig+":ro",
		"--label", "app=claude-code-sandbox",
		req.Image,
		req.Prompt,
	)
	return args
}

func validate(req Request) error {
	if _, err := exec.LookPath("docker"); err != nil {
		return errors.New("docker CLI not found in PATH")
	}
	info, err := os.Stat(req.Workspace)
	if err != nil {
		return fmt.Errorf("workspace not found: %w", err)
	}
	if !info.IsDir() {
		return fmt.Errorf("workspace is not a directory: %s", req.Workspace)
	}
	info, err = os.Stat(req.Settings)
	if err != nil {
		return fmt.Errorf("claude settings not found: %w", err)
	}
	if info.IsDir() {
		return fmt.Errorf("claude settings is a directory, want a .json file: %s", req.Settings)
	}
	return nil
}

func forceRemove(name string) {
	ctx, cancel := context.WithTimeout(context.Background(), 20*time.Second)
	defer cancel()
	_ = exec.CommandContext(ctx, "docker", "rm", "-f", name).Run()
}

func firstNonEmpty(vals ...string) string {
	for _, v := range vals {
		if strings.TrimSpace(v) != "" {
			return v
		}
	}
	return ""
}
