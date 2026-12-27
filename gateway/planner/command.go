package planner

import (
	"errors"
	"fmt"
	"strings"
	"unicode/utf8"
)

// ExplicitCommands are recognized as deterministic multi-actor triggers.
var ExplicitCommands = []string{"/parallel", "/orchestrate"}

// MaxExplicitTasks caps the number of tasks accepted from a command.
const MaxExplicitTasks = 20

// ParseExplicitCommand parses a deterministic command such as:
//
//	/parallel
//	task one prompt
//	task two prompt
//
// or "/parallel task one; task two". It returns ok=false when the text does
// not start with a recognized command.
func ParseExplicitCommand(text string) (Plan, bool, error) {
	trimmed := strings.TrimSpace(text)
	if trimmed == "" {
		return Plan{}, false, nil
	}
	lower := strings.ToLower(trimmed)
	matched := ""
	for _, cmd := range ExplicitCommands {
		if !strings.HasPrefix(lower, cmd) {
			continue
		}
		rest := trimmed[len(cmd):]
		if rest == "" || rest[0] == ' ' || rest[0] == '\t' || rest[0] == '\n' || rest[0] == '\r' {
			matched = cmd
			break
		}
	}
	if matched == "" {
		return Plan{}, false, nil
	}
	body := strings.TrimSpace(trimmed[len(matched):])
	body = strings.ReplaceAll(body, "\r\n", "\n")
	body = strings.ReplaceAll(body, "\r", "\n")

	var parts []string
	for _, line := range strings.Split(body, "\n") {
		if s := strings.TrimSpace(line); s != "" {
			parts = append(parts, s)
		}
	}
	if len(parts) < 2 {
		parts = parts[:0]
		normalized := strings.NewReplacer("；", ";", "|", ";").Replace(body)
		for _, piece := range strings.Split(normalized, ";") {
			if s := strings.TrimSpace(piece); s != "" {
				parts = append(parts, s)
			}
		}
	}
	if len(parts) == 0 {
		return Plan{}, true, errors.New("command requires at least two tasks (one per line, or separated by ; or |)")
	}
	if len(parts) == 1 {
		return Plan{}, true, errors.New("at least two tasks are required (put each task on its own line, or separate them with ; or |)")
	}
	if len(parts) > MaxExplicitTasks {
		return Plan{}, true, fmt.Errorf("too many tasks: %d (max %d)", len(parts), MaxExplicitTasks)
	}
	tasks := make([]Task, 0, len(parts))
	for i, prompt := range parts {
		fork := true
		tasks = append(tasks, Task{
			Name:          fmt.Sprintf("task-%d", i+1),
			Role:          "worker",
			Prompt:        prompt,
			ForkWorkspace: &fork,
		})
	}
	title := truncateRunes(parts[0], 36)
	return Plan{
		Orchestrate: true,
		Title:       "并行: " + title,
		Reason:      fmt.Sprintf("explicit %s command", matched),
		Tasks:       tasks,
	}, true, nil
}

func truncateRunes(s string, max int) string {
	if utf8.RuneCountInString(s) <= max {
		return s
	}
	r := []rune(s)
	return string(r[:max]) + "…"
}
