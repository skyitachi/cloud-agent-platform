// Package planner decides whether a user's message should be handled by the
// primary actor in a single turn or fanned out to multiple parallel actors.
//
// It supports two entry points:
//   - ParseExplicitCommand handles deterministic commands like /parallel.
//   - LLMPlanner asks an Anthropic-compatible model for a strict JSON plan.
package planner

import (
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"net/http"
	"strings"
	"time"
)

// Task is one worker task proposed by a planner.
type Task struct {
	Name          string `json:"name,omitempty"`
	Role          string `json:"role,omitempty"`
	Prompt        string `json:"prompt"`
	ForkWorkspace *bool  `json:"fork_workspace,omitempty"`
}

// Plan is the planner's decision for one user message.
type Plan struct {
	Orchestrate bool   `json:"orchestrate"`
	Title       string `json:"title,omitempty"`
	Reason      string `json:"reason,omitempty"`
	Tasks       []Task `json:"tasks,omitempty"`
}

// Input is the context handed to a planner.
type Input struct {
	Message      string
	SessionTitle string
	AgentID      string
}

// Planner decides single-turn vs multi-actor execution.
type Planner interface {
	Plan(ctx context.Context, in Input) (Plan, error)
}

// LLMConfig configures an Anthropic-compatible Messages API planner.
type LLMConfig struct {
	Upstream string
	Token    string
	AuthMode string // "x-api-key" or "bearer"
	Model    string
	Timeout  time.Duration
	Client   *http.Client
}

// LLMPlanner calls POST {Upstream}/v1/messages with a strict JSON prompt.
type LLMPlanner struct {
	Upstream string
	Token    string
	AuthMode string
	Model    string
	Client   *http.Client
}

// NewLLMPlanner builds a planner backed by an Anthropic-compatible API.
func NewLLMPlanner(cfg LLMConfig) *LLMPlanner {
	timeout := cfg.Timeout
	if timeout <= 0 {
		timeout = 20 * time.Second
	}
	client := cfg.Client
	if client == nil {
		client = &http.Client{Timeout: timeout}
	}
	authMode := cfg.AuthMode
	if authMode == "" {
		authMode = "x-api-key"
	}
	return &LLMPlanner{
		Upstream: strings.TrimRight(strings.TrimSpace(cfg.Upstream), "/"),
		Token:    strings.TrimSpace(cfg.Token),
		AuthMode: authMode,
		Model:    strings.TrimSpace(cfg.Model),
		Client:   client,
	}
}

const plannerSystemPrompt = `You are the intent router for a multi-actor agent platform.
Decide whether the user's message should be handled by the primary actor in one normal turn, or fanned out to multiple parallel actors.

Use orchestrate=true only when the request clearly benefits from 2 to 5 independent workers, for example:
- asking to explore, research, compare, or review multiple independent areas/files/options in parallel;
- a multi-part request with clearly independent deliverables that can run concurrently.
Do NOT orchestrate simple Q&A, a single small edit, a single command, or sequential work that depends on earlier results.

When orchestrating:
- return between 2 and 5 tasks (never more than 20);
- each task prompt must be self-contained and explicitly scoped so workers do not duplicate work;
- set fork_workspace=true unless the tasks are guaranteed read-only;
- keep name short (kebab-case) and role a short label such as researcher, tester, reviewer, writer, worker.

Write "title" and "reason" in the same language as the user's message.
Return STRICT JSON only, with no markdown fences and no extra text, matching exactly one of:
{"orchestrate":true,"title":"short title","reason":"one sentence","tasks":[{"name":"short-name","role":"researcher","prompt":"complete task instructions","fork_workspace":true}]}
{"orchestrate":false,"reason":"one sentence"}`

// Plan asks the model for a routing decision.
func (p *LLMPlanner) Plan(ctx context.Context, in Input) (Plan, error) {
	msg := strings.TrimSpace(in.Message)
	if msg == "" {
		return Plan{}, nil
	}
	if p.Upstream == "" || p.Token == "" {
		return Plan{}, errors.New("planner: upstream or token not configured")
	}
	user := msg
	if title := strings.TrimSpace(in.SessionTitle); title != "" {
		user = "Session title: " + title + "\n\nUser message:\n" + msg
	}
	payload := map[string]any{
		"model":      p.Model,
		"max_tokens": 1024,
		"system":     plannerSystemPrompt,
		"messages": []map[string]string{
			{"role": "user", "content": user},
		},
	}
	raw, err := json.Marshal(payload)
	if err != nil {
		return Plan{}, err
	}
	req, err := http.NewRequestWithContext(ctx, http.MethodPost, p.Upstream+"/v1/messages", bytes.NewReader(raw))
	if err != nil {
		return Plan{}, err
	}
	req.Header.Set("Content-Type", "application/json")
	req.Header.Set("anthropic-version", "2023-06-01")
	if p.AuthMode == "bearer" {
		req.Header.Set("Authorization", "Bearer "+p.Token)
	} else {
		req.Header.Set("x-api-key", p.Token)
	}
	resp, err := p.Client.Do(req)
	if err != nil {
		return Plan{}, fmt.Errorf("planner request: %w", err)
	}
	defer resp.Body.Close()
	body, err := io.ReadAll(io.LimitReader(resp.Body, 2<<20))
	if err != nil {
		return Plan{}, fmt.Errorf("planner read response: %w", err)
	}
	if resp.StatusCode < 200 || resp.StatusCode >= 300 {
		return Plan{}, fmt.Errorf("planner upstream status %d: %s", resp.StatusCode, snippet(body))
	}
	var out struct {
		Content []struct {
			Type string `json:"type"`
			Text string `json:"text"`
		} `json:"content"`
	}
	if err := json.Unmarshal(body, &out); err != nil {
		return Plan{}, fmt.Errorf("planner decode response: %w", err)
	}
	var text strings.Builder
	for _, c := range out.Content {
		if c.Type == "" || c.Type == "text" {
			text.WriteString(c.Text)
		}
	}
	return parsePlanJSON(text.String())
}

func snippet(b []byte) string {
	s := strings.TrimSpace(string(b))
	if len(s) > 300 {
		return s[:300] + "…"
	}
	return s
}

// parsePlanJSON extracts the first JSON object from a model reply and decodes
// it as a Plan. Code fences and small amounts of prose are tolerated.
func parsePlanJSON(text string) (Plan, error) {
	text = strings.TrimSpace(text)
	text = strings.TrimPrefix(text, "```json")
	text = strings.TrimPrefix(text, "```JSON")
	text = strings.TrimPrefix(text, "```")
	text = strings.TrimSuffix(text, "```")
	text = strings.TrimSpace(text)
	start := strings.Index(text, "{")
	end := strings.LastIndex(text, "}")
	if start < 0 || end < start {
		return Plan{}, errors.New("planner: response did not contain a JSON object")
	}
	var plan Plan
	if err := json.Unmarshal([]byte(text[start:end+1]), &plan); err != nil {
		return Plan{}, fmt.Errorf("planner: invalid plan JSON: %w", err)
	}
	return plan, nil
}
