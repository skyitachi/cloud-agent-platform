// Command ccs invokes the Claude Code sandbox container.
//
// Usage:
//
//	ccs run   -prompt "summarize this repo"            # one sandbox
//	ccs batch -file prompts.txt -parallel 2 -outdir out # many sandboxes
//
// Every invocation mounts one host workspace at /workspace and the local
// Claude settings at /config/settings.json (read-only).
package main

import (
	"context"
	"errors"
	"flag"
	"fmt"
	"os"
	"os/signal"
	"path/filepath"
	"strings"
	"sync"
	"syscall"
	"time"

	"ccs/sandbox"
)

func main() {
	if len(os.Args) < 2 {
		usage()
		os.Exit(2)
	}

	ctx, stop := signal.NotifyContext(context.Background(), os.Interrupt, syscall.SIGTERM)
	defer stop()

	var err error
	switch os.Args[1] {
	case "run":
		err = cmdRun(ctx, os.Args[2:])
	case "batch":
		err = cmdBatch(ctx, os.Args[2:])
	case "cluster":
		err = cmdCluster(ctx, os.Args[2:])
	case "-h", "--help", "help":
		usage()
	default:
		fmt.Fprintf(os.Stderr, "unknown command %q\n\n", os.Args[1])
		usage()
		os.Exit(2)
	}
	if err != nil {
		fmt.Fprintln(os.Stderr, "error:", err)
		os.Exit(1)
	}
}

func usage() {
	fmt.Fprintf(os.Stderr, `ccs - run the Claude Code sandbox image

  ccs run   -prompt "..."  [-workspace DIR] [-settings FILE] [-image TAG]
                           [-timeout 10m] [-name NAME] [-quiet]
  ccs batch -file FILE     [-parallel 2] [-outdir DIR] [-workspace DIR]
                           [-settings FILE] [-image TAG] [-timeout 10m]
  ccs cluster -prompt "..." [-pool NAME] [-namespace NS] [-idle 15m]
                           [-timeout 10m] [-keep]

cluster mode claims a sandbox from a SandboxWarmPool, runs one prompt inside
it and releases it; -idle sets the reclaim deadline for abandoned sessions.

Defaults:
  -workspace  %s
  -settings   %s
  -image      %s

Batch file: one prompt per line; blank lines and lines starting with # are
ignored. Each prompt gets its own disposable container.
`, defaultWorkspace(), defaultSettings(), sandbox.DefaultImage)
}

type commonFlags struct {
	workspace string
	settings  string
	image     string
	timeout   time.Duration
	user      string
}

func (c *commonFlags) register(fs *flag.FlagSet) {
	fs.StringVar(&c.workspace, "workspace", defaultWorkspace(), "host directory mounted at /workspace")
	fs.StringVar(&c.settings, "settings", defaultSettings(), "host Claude settings.json, mounted read-only")
	fs.StringVar(&c.image, "image", sandbox.DefaultImage, "container image")
	fs.DurationVar(&c.timeout, "timeout", sandbox.DefaultTimeout, "per-sandbox time limit")
	fs.StringVar(&c.user, "user", fmt.Sprintf("%d:%d", os.Getuid(), os.Getgid()), "uid:gid inside the container")
}

func (c *commonFlags) check() error {
	ws, err := expandPath(c.workspace)
	if err != nil {
		return err
	}
	st, err := expandPath(c.settings)
	if err != nil {
		return err
	}
	c.workspace, c.settings = ws, st
	return nil
}

func cmdRun(ctx context.Context, args []string) error {
	fs := flag.NewFlagSet("run", flag.ExitOnError)
	var c commonFlags
	c.register(fs)
	prompt := fs.String("prompt", "", "prompt for the agent")
	name := fs.String("name", "", "container name")
	quiet := fs.Bool("quiet", false, "suppress the agent output, print only the status line")
	noTTY := fs.Bool("no-tty", false, "never allocate a TTY, even on an interactive terminal")
	forceTTY := fs.Bool("tty", false, "force a TTY; falls back automatically if stdin is not a terminal")
	_ = fs.Parse(args)

	if *prompt == "" {
		*prompt = strings.Join(fs.Args(), " ")
	}
	if err := c.check(); err != nil {
		return err
	}

	req := sandbox.Request{
		Image: c.image, Workspace: c.workspace, Settings: c.settings,
		Prompt: *prompt, Name: *name, User: c.user, Timeout: c.timeout,
		// docker refuses -t when stdin is not a terminal, so both ends must
		// be a terminal before we ask for one.
		TTY: !*noTTY && (*forceTTY || (isTerminal(os.Stdin) && isTerminal(os.Stdout))),
	}
	if *quiet {
		// Leave the writers nil so Run captures the output silently.
	} else {
		req.Stdout, req.Stderr = os.Stdout, os.Stderr
	}

	fmt.Fprintf(os.Stderr, "→ sandbox workspace=%s image=%s\n", c.workspace, c.image)
	res := sandbox.Run(ctx, req)
	fmt.Fprintf(os.Stderr, "← exit=%d duration=%s\n", res.ExitCode, res.Duration.Round(100*time.Millisecond))
	return res.Err
}

type batchItem struct {
	index  int
	prompt string
}

func cmdBatch(ctx context.Context, args []string) error {
	fs := flag.NewFlagSet("batch", flag.ExitOnError)
	var c commonFlags
	c.register(fs)
	file := fs.String("file", "", "file with one prompt per line")
	outdir := fs.String("outdir", "", "write each sandbox stdout to this directory")
	parallel := fs.Int("parallel", 2, "how many sandboxes run at the same time")
	_ = fs.Parse(args)

	if *file == "" {
		return errors.New("-file is required")
	}
	if err := c.check(); err != nil {
		return err
	}

	prompts, err := readPrompts(*file)
	if err != nil {
		return err
	}
	if len(prompts) == 0 {
		return errors.New("no prompts found in " + *file)
	}
	if *outdir != "" {
		if err := os.MkdirAll(*outdir, 0o755); err != nil {
			return err
		}
	}

	workers := *parallel
	if workers < 1 {
		workers = 1
	}

	items := make(chan batchItem)
	results := make([]sandbox.Result, len(prompts))
	var wg sync.WaitGroup
	start := time.Now().Format("15:04:05")

	fmt.Fprintf(os.Stderr, "→ %d sandboxes, parallel=%d, workspace=%s\n", len(prompts), workers, c.workspace)

	for i := 0; i < workers && i < len(prompts); i++ {
		wg.Add(1)
		go func() {
			defer wg.Done()
			for it := range items {
				if ctx.Err() != nil {
					return
				}
				res := sandbox.Run(ctx, sandbox.Request{
					Image: c.image, Workspace: c.workspace, Settings: c.settings,
					Prompt: it.prompt, User: c.user, Timeout: c.timeout,
				})
				results[it.index] = res

				status := "OK"
				if !res.OK() {
					status = fmt.Sprintf("FAIL(%d)", res.ExitCode)
				}
				fmt.Fprintf(os.Stderr, "  [%d/%d] %-8s %6.1fs  %s\n",
					it.index+1, len(prompts), status, res.Duration.Seconds(), shorten(it.prompt, 60))

				if *outdir != "" && res.Stdout != "" {
					p := filepath.Join(*outdir, fmt.Sprintf("%02d.md", it.index+1))
					if err := os.WriteFile(p, []byte(res.Stdout), 0o644); err != nil {
						fmt.Fprintf(os.Stderr, "  write %s: %v\n", p, err)
					}
				}
			}
		}()
	}

	for i, p := range prompts {
		items <- batchItem{index: i, prompt: p}
	}
	close(items)
	wg.Wait()

	if err := ctx.Err(); err != nil {
		return err
	}
	printSummary(results, start)
	return nil
}

func printSummary(results []sandbox.Result, started string) {
	ok := 0
	fmt.Printf("\n| # | status | time | prompt |\n|---|--------|------|--------|\n")
	for i, r := range results {
		status := "ok"
		if !r.OK() {
			status = fmt.Sprintf("fail (exit %d)", r.ExitCode)
		} else {
			ok++
		}
		fmt.Printf("| %d | %s | %.1fs | %s |\n", i+1, status, r.Duration.Seconds(), shorten(r.Prompt, 48))
	}
	fmt.Printf("\n%d/%d succeeded (started %s)\n", ok, len(results), started)
}

func readPrompts(path string) ([]string, error) {
	data, err := os.ReadFile(path)
	if err != nil {
		return nil, err
	}
	var out []string
	for _, line := range strings.Split(string(data), "\n") {
		line = strings.TrimSpace(line)
		if line == "" || strings.HasPrefix(line, "#") {
			continue
		}
		out = append(out, line)
	}
	return out, nil
}

func defaultWorkspace() string {
	if v := os.Getenv("HOST_WORKSPACE"); v != "" {
		return v
	}
	return "/home/skyitachi/lab/t3code"
}

func defaultSettings() string {
	if v := os.Getenv("CLAUDE_SETTINGS_FILE"); v != "" {
		return v
	}
	home, err := os.UserHomeDir()
	if err != nil {
		return ".claude/settings.json"
	}
	return filepath.Join(home, ".claude", "settings.json")
}

func expandPath(p string) (string, error) {
	if strings.HasPrefix(p, "~/") {
		home, err := os.UserHomeDir()
		if err != nil {
			return p, err
		}
		p = filepath.Join(home, p[2:])
	}
	abs, err := filepath.Abs(p)
	if err != nil {
		return p, err
	}
	return abs, nil
}

func isTerminal(f *os.File) bool {
	info, err := f.Stat()
	if err != nil {
		return false
	}
	return info.Mode()&os.ModeCharDevice != 0
}

func shorten(s string, n int) string {
	s = strings.ReplaceAll(strings.TrimSpace(s), "\n", " ")
	r := []rune(s)
	if len(r) <= n {
		return s
	}
	return string(r[:n-1]) + "…"
}
