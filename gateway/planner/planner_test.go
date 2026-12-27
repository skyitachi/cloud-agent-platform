package planner

import (
	"context"
	"encoding/json"
	"io"
	"net/http"
	"net/http/httptest"
	"strings"
	"testing"
	"time"
)

func TestParseExplicitCommand(t *testing.T) {
	tests := []struct {
		name      string
		input     string
		wantOK    bool
		wantErr   bool
		wantTasks []string
	}{
		{name: "plain message", input: "hello", wantOK: false},
		{name: "empty", input: "  ", wantOK: false},
		{name: "multiline", input: "/parallel\nfirst task\nsecond task", wantOK: true, wantTasks: []string{"first task", "second task"}},
		{name: "semicolon", input: "/parallel one; two", wantOK: true, wantTasks: []string{"one", "two"}},
		{name: "chinese semicolon", input: "/orchestrate 甲；乙", wantOK: true, wantTasks: []string{"甲", "乙"}},
		{name: "pipe", input: "  /PARALLEL a | b | c  ", wantOK: true, wantTasks: []string{"a", "b", "c"}},
		{name: "single task", input: "/parallel only one", wantOK: true, wantErr: true},
		{name: "no body", input: "/orchestrate", wantOK: true, wantErr: true},
	}
	for _, tc := range tests {
		t.Run(tc.name, func(t *testing.T) {
			plan, ok, err := ParseExplicitCommand(tc.input)
			if ok != tc.wantOK {
				t.Fatalf("ok = %v, want %v (err=%v)", ok, tc.wantOK, err)
			}
			if tc.wantErr {
				if err == nil {
					t.Fatalf("expected error")
				}
				return
			}
			if err != nil {
				t.Fatalf("unexpected error: %v", err)
			}
			if !tc.wantOK {
				return
			}
			if !plan.Orchestrate || len(plan.Tasks) != len(tc.wantTasks) {
				t.Fatalf("plan = %+v", plan)
			}
			for i, want := range tc.wantTasks {
				if plan.Tasks[i].Prompt != want || plan.Tasks[i].Role != "worker" || plan.Tasks[i].ForkWorkspace == nil || !*plan.Tasks[i].ForkWorkspace {
					t.Fatalf("task %d = %+v", i, plan.Tasks[i])
				}
			}
		})
	}

	var many []string
	for i := 0; i < MaxExplicitTasks+1; i++ {
		many = append(many, "task")
	}
	if _, ok, err := ParseExplicitCommand("/parallel\n" + strings.Join(many, "\n")); !ok || err == nil {
		t.Fatalf("too many tasks: ok=%v err=%v", ok, err)
	}
}

func TestLLMPlannerRequestAndParse(t *testing.T) {
	var gotPath, gotAuth, gotBody string
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		gotPath = r.URL.Path
		gotAuth = r.Header.Get("Authorization")
		b, _ := io.ReadAll(r.Body)
		gotBody = string(b)
		w.Header().Set("Content-Type", "application/json")
		_, _ = io.WriteString(w, `{"content":[{"type":"text","text":"`+"```json\\n"+`{\"orchestrate\":true,\"title\":\"并行调研\",\"reason\":\"两个独立方向\",\"tasks\":[{\"name\":\"a\",\"role\":\"researcher\",\"prompt\":\"查 A\",\"fork_workspace\":true},{\"role\":\"reviewer\",\"prompt\":\"查 B\"}]}`+"\\n```"+`"}]}`)
	}))
	defer srv.Close()

	p := NewLLMPlanner(LLMConfig{
		Upstream: srv.URL, Token: "tok", AuthMode: "bearer", Model: "deepseek-flash", Timeout: 2 * time.Second,
	})
	plan, err := p.Plan(context.Background(), Input{Message: "请帮我从 A 和 B 两个方向调研", SessionTitle: "调研"})
	if err != nil {
		t.Fatal(err)
	}
	if gotPath != "/v1/messages" || gotAuth != "Bearer tok" {
		t.Fatalf("request path=%q auth=%q", gotPath, gotAuth)
	}
	var sent map[string]any
	if err := json.Unmarshal([]byte(gotBody), &sent); err != nil {
		t.Fatal(err)
	}
	if sent["model"] != "deepseek-flash" || sent["system"] == "" {
		t.Fatalf("sent body = %v", sent)
	}
	if !plan.Orchestrate || plan.Title != "并行调研" || len(plan.Tasks) != 2 || plan.Tasks[0].Prompt != "查 A" {
		t.Fatalf("plan = %+v", plan)
	}
}

func TestLLMPlannerErrors(t *testing.T) {
	t.Run("upstream error", func(t *testing.T) {
		srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
			http.Error(w, "boom", http.StatusBadGateway)
		}))
		defer srv.Close()
		p := NewLLMPlanner(LLMConfig{Upstream: srv.URL, Token: "k", Model: "m"})
		if _, err := p.Plan(context.Background(), Input{Message: "hi"}); err == nil {
			t.Fatal("expected error")
		}
	})
	t.Run("invalid json", func(t *testing.T) {
		srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
			_, _ = io.WriteString(w, `{"content":[{"type":"text","text":"not json"}]}`)
		}))
		defer srv.Close()
		p := NewLLMPlanner(LLMConfig{Upstream: srv.URL, Token: "k", Model: "m"})
		if _, err := p.Plan(context.Background(), Input{Message: "hi"}); err == nil {
			t.Fatal("expected error")
		}
	})
	t.Run("x-api-key auth", func(t *testing.T) {
		var gotKey string
		srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
			gotKey = r.Header.Get("x-api-key")
			_, _ = io.WriteString(w, `{"content":[{"type":"text","text":"{\"orchestrate\":false,\"reason\":\"simple\"}"}]}`)
		}))
		defer srv.Close()
		p := NewLLMPlanner(LLMConfig{Upstream: srv.URL, Token: "secret", AuthMode: "x-api-key", Model: "m"})
		plan, err := p.Plan(context.Background(), Input{Message: "hi"})
		if err != nil || plan.Orchestrate || plan.Reason != "simple" {
			t.Fatalf("plan=%+v err=%v", plan, err)
		}
		if gotKey != "secret" {
			t.Fatalf("x-api-key = %q", gotKey)
		}
	})
}
