// cluster mode: claim a sandbox from the warm pool, run one prompt in it, and
// hand it back. The pool keeps a spare ready, so a claim is handed over
// instantly; releasing (or letting the idle budget expire) returns capacity.
package main

import (
	"context"
	"errors"
	"flag"
	"fmt"
	"os"
	"strings"
	"time"

	"sigs.k8s.io/agent-sandbox/clients/go/sandbox"
)

func cmdCluster(ctx context.Context, args []string) error {
	fs := flag.NewFlagSet("cluster", flag.ExitOnError)
	pool := fs.String("pool", "claude-sandbox-pool", "SandboxWarmPool to claim from")
	namespace := fs.String("namespace", "default", "namespace of the pool and claim")
	routerNS := fs.String("router-namespace", "agent-sandbox-system", "namespace of sandbox-router (port-forward mode)")
	prompt := fs.String("prompt", "", "prompt for the agent")
	idle := fs.Duration("idle", 15*time.Minute, "reclaim the sandbox after this long, even if the client dies")
	timeout := fs.Duration("timeout", 10*time.Minute, "per-run timeout")
	keep := fs.Bool("keep", false, "keep the sandbox after the run instead of releasing it")
	debug := fs.Bool("debug", false, "print SDK lifecycle logs")
	_ = fs.Parse(args)

	if *prompt == "" {
		*prompt = strings.Join(fs.Args(), " ")
	}
	if strings.TrimSpace(*prompt) == "" {
		return errors.New("-prompt is required")
	}

	// ShutdownAfter is the idle safety net: the claim carries a shutdownTime,
	// so a crashed client cannot leak a sandbox forever.
	client, err := sandbox.NewClient(ctx, sandbox.Options{
		Namespace:       *namespace,
		RouterNamespace: *routerNS,
		ShutdownAfter:   *idle,
		Quiet:           !*debug,
	})
	if err != nil {
		return fmt.Errorf("create client: %w", err)
	}
	// Cleanup on the way out unless the caller asked to keep the sandbox; a
	// kept sandbox is still reclaimed by its idle budget.
	if !*keep {
		defer client.DeleteAll(ctx)
	}

	start := time.Now()
	sb, err := client.CreateSandbox(ctx, *pool, *namespace)
	if err != nil {
		return fmt.Errorf("claim sandbox from pool %q: %w", *pool, err)
	}
	fmt.Fprintf(os.Stderr, "→ claimed claim=%s sandbox=%s pod=%s (%s)\n",
		sb.ClaimName(), sb.SandboxName(), sb.PodName(), time.Since(start).Round(time.Millisecond))

	// The image exposes a shell, and claude-run wraps the agent entrypoint.
	res, err := sb.Run(ctx, "claude-run "+shellQuote(*prompt), sandbox.WithTimeout(*timeout))
	if err != nil {
		return fmt.Errorf("run in sandbox: %w", err)
	}
	fmt.Print(res.Stdout)
	if res.Stderr != "" {
		fmt.Fprint(os.Stderr, res.Stderr)
	}
	fmt.Fprintf(os.Stderr, "← exit=%d duration=%s\n", res.ExitCode, time.Since(start).Round(100*time.Millisecond))

	if !*keep {
		released := time.Now()
		if err := sb.Close(ctx); err != nil {
			fmt.Fprintf(os.Stderr, "release sandbox: %v\n", err)
		} else {
			fmt.Fprintf(os.Stderr, "· released in %s (idle budget %s)\n",
				time.Since(released).Round(time.Millisecond), *idle)
		}
	} else {
		fmt.Fprintf(os.Stderr, "· kept claim=%s, expires in %s\n", sb.ClaimName(), *idle)
	}

	if res.ExitCode != 0 {
		return fmt.Errorf("agent exited with code %d", res.ExitCode)
	}
	return nil
}

// shellQuote wraps s so /bin/sh -c receives it verbatim, including quotes and
// newlines.
func shellQuote(s string) string {
	return "'" + strings.ReplaceAll(s, "'", `'\''`) + "'"
}
