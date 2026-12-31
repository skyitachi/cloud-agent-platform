package outbox

import (
	"bytes"
	"context"
	"encoding/json"
	"fmt"
	"io"
	"net"
	"net/http"
	"net/url"
	"strings"
	"time"

	"gateway/contracts"
)

// WebhookPayload is the JSON payload for channel="webhook", operation="webhook.post".
type WebhookPayload struct {
	URL     string            `json:"url"`
	Method  string            `json:"method,omitempty"`
	Headers map[string]string `json:"headers,omitempty"`
	Body    json.RawMessage   `json:"body,omitempty"`
}

// WebhookConfig configures host allowlists and control-plane-injected headers
// (such as Authorization or webhook signing secrets) so credentials never
// enter sandbox containers.
type WebhookConfig struct {
	AllowHosts    []string
	InjectHeaders map[string]string
	Timeout       time.Duration
	Client        *http.Client
	AllowPrivate  bool // test-only override for httptest.Server loopback URLs
}

type WebhookExecutor struct {
	cfg    WebhookConfig
	client *http.Client
	hosts  map[string]bool
}

func NewWebhookExecutor(cfg WebhookConfig) *WebhookExecutor {
	timeout := cfg.Timeout
	if timeout <= 0 {
		timeout = 15 * time.Second
	}
	client := cfg.Client
	if client == nil {
		client = &http.Client{Timeout: timeout}
	}
	hosts := map[string]bool{}
	for _, h := range cfg.AllowHosts {
		if v := strings.ToLower(strings.TrimSpace(h)); v != "" {
			hosts[v] = true
		}
	}
	return &WebhookExecutor{cfg: cfg, client: client, hosts: hosts}
}

func (w *WebhookExecutor) Name() string { return "webhook" }

func (w *WebhookExecutor) Execute(ctx context.Context, d contracts.OutboxDelivery) ExecResult {
	var p WebhookPayload
	if err := json.Unmarshal(d.Payload, &p); err != nil {
		return ExecResult{Permanent: true, Err: fmt.Errorf("invalid webhook payload: %w", err)}
	}
	u, err := url.Parse(strings.TrimSpace(p.URL))
	if err != nil || (u.Scheme != "http" && u.Scheme != "https") || u.Host == "" {
		return ExecResult{Permanent: true, Err: fmt.Errorf("invalid webhook url: %q", p.URL)}
	}
	host := strings.ToLower(u.Hostname())
	if len(w.hosts) > 0 && !w.hosts[host] {
		return ExecResult{Permanent: true, Err: fmt.Errorf("webhook host %q is not in allowlist", host)}
	}
	if !w.cfg.AllowPrivate {
		if err := rejectPrivateHost(ctx, host); err != nil {
			return ExecResult{Permanent: true, Err: err}
		}
	}

	method := strings.ToUpper(strings.TrimSpace(p.Method))
	if method == "" {
		method = http.MethodPost
	}
	if method != http.MethodPost && method != http.MethodPut && method != http.MethodPatch {
		return ExecResult{Permanent: true, Err: fmt.Errorf("unsupported webhook method %q", method)}
	}

	body := p.Body
	if len(body) == 0 {
		body = []byte("{}")
	}
	req, err := http.NewRequestWithContext(ctx, method, u.String(), bytes.NewReader(body))
	if err != nil {
		return ExecResult{Permanent: true, Err: err}
	}
	req.Header.Set("Content-Type", "application/json")
	for k, v := range p.Headers {
		if strings.EqualFold(k, "Authorization") || strings.EqualFold(k, "Cookie") {
			continue // credentials must come from control-plane InjectHeaders
		}
		req.Header.Set(k, v)
	}
	for k, v := range w.cfg.InjectHeaders {
		req.Header.Set(k, v)
	}
	req.Header.Set("Idempotency-Key", d.IdempotencyKey)

	resp, err := w.client.Do(req)
	if err != nil {
		return ExecResult{Retryable: true, Err: err}
	}
	defer resp.Body.Close()

	respBody, _ := io.ReadAll(io.LimitReader(resp.Body, 16*1024))
	out, _ := json.Marshal(map[string]any{
		"status_code": resp.StatusCode,
		"body":        string(respBody),
	})
	if resp.StatusCode >= 200 && resp.StatusCode < 300 {
		return ExecResult{Output: out}
	}
	if resp.StatusCode == http.StatusTooManyRequests || resp.StatusCode >= 500 {
		return ExecResult{
			Output:    out,
			Retryable: true,
			Err:       fmt.Errorf("webhook HTTP %d: %s", resp.StatusCode, strings.TrimSpace(string(respBody))),
		}
	}
	return ExecResult{
		Output:    out,
		Permanent: true,
		Err:       fmt.Errorf("webhook HTTP %d: %s", resp.StatusCode, strings.TrimSpace(string(respBody))),
	}
}

func rejectPrivateHost(ctx context.Context, host string) error {
	if host == "localhost" || strings.HasSuffix(host, ".local") || strings.HasSuffix(host, ".internal") {
		return fmt.Errorf("webhook host %q blocked by SSRF policy", host)
	}
	if ip := net.ParseIP(host); ip != nil {
		if isBlockedIP(ip) {
			return fmt.Errorf("webhook IP %s blocked by SSRF policy", ip)
		}
		return nil
	}
	addrs, err := net.DefaultResolver.LookupIPAddr(ctx, host)
	if err != nil {
		return fmt.Errorf("resolve webhook host %q: %w", host, err)
	}
	for _, a := range addrs {
		if isBlockedIP(a.IP) {
			return fmt.Errorf("webhook host %q resolves to blocked IP %s", host, a.IP)
		}
	}
	return nil
}

func isBlockedIP(ip net.IP) bool {
	if ip == nil || ip.IsLoopback() || ip.IsPrivate() || ip.IsLinkLocalUnicast() ||
		ip.IsLinkLocalMulticast() || ip.IsMulticast() || ip.IsUnspecified() {
		return true
	}
	// Block CGNAT / Tailscale 100.64.0.0/10.
	if v4 := ip.To4(); v4 != nil && v4[0] == 100 && v4[1] >= 64 && v4[1] <= 127 {
		return true
	}
	return false
}
