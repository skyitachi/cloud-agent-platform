package llmproxy

import (
	"bytes"
	"io"
	"log"
	"net"
	"net/http"
	"strings"
	"time"

	"gateway/metrics"
)

// Proxy forwards whitelisted LLM API paths to the real provider, injecting
// the control-plane credential. The caller must present a valid per-turn token.
type Proxy struct {
	Issuer        *Issuer
	Upstream      string
	UpstreamToken string
	AuthMode      string // "x-api-key" or "bearer"
	Client        *http.Client
}

// NewProxy keeps the x-api-key constructor for compatibility.
func NewProxy(issuer *Issuer, upstream, apiKey string) *Proxy {
	return NewProxyAuth(issuer, upstream, "x-api-key", apiKey)
}

func NewProxyAuth(issuer *Issuer, upstream, authMode, token string) *Proxy {
	if authMode == "" {
		authMode = "x-api-key"
	}
	return &Proxy{
		Issuer:        issuer,
		Upstream:      strings.TrimRight(upstream, "/"),
		UpstreamToken: token,
		AuthMode:      authMode,
		Client:        &http.Client{Transport: newUpstreamTransport()},
	}
}

// newUpstreamTransport builds the client used to reach the LLM provider.
//
// HTTP/1.1 only on purpose: a stale pooled HTTP/2 connection to the upstream
// silently swallowed requests (each waited the full ResponseHeaderTimeout and
// failed with "http2: timeout awaiting response headers", then every later
// request reused the same dead connection). Short idle timeout also ensures a
// connection idle between turns is closed and redialed.
func newUpstreamTransport() *http.Transport {
	protocols := new(http.Protocols)
	protocols.SetHTTP1(true)
	return &http.Transport{
		Proxy:                 http.ProxyFromEnvironment,
		DialContext:           (&net.Dialer{Timeout: 10 * time.Second, KeepAlive: 30 * time.Second}).DialContext,
		ForceAttemptHTTP2:     false,
		Protocols:             protocols,
		MaxIdleConns:          10,
		MaxIdleConnsPerHost:   4,
		IdleConnTimeout:       30 * time.Second,
		TLSHandshakeTimeout:   10 * time.Second,
		ExpectContinueTimeout: time.Second,
		// DeepSeek may take a while to start a streaming response; the
		// per-turn token and request context still bound the total request.
		ResponseHeaderTimeout: 5 * time.Minute,
	}
}

func (p *Proxy) ServeHTTP(w http.ResponseWriter, r *http.Request) {
	start := time.Now()
	metrics.CounterAdd("ccs_llm_proxy_requests_total", "LLM proxy requests", 1)
	defer func() {
		metrics.Observe("ccs_llm_proxy_duration_seconds", "LLM proxy request duration in seconds", time.Since(start).Seconds())
	}()
	token := bearerToken(r)
	if token == "" {
		http.Error(w, "unauthorized", http.StatusUnauthorized)
		return
	}
	claims, err := p.Issuer.Validate(token)
	if err != nil || claims.Scope != ScopeLLM {
		http.Error(w, "unauthorized", http.StatusUnauthorized)
		return
	}
	if !allowedPath(r.URL.Path) {
		http.Error(w, "not found", http.StatusNotFound)
		return
	}
	if p.UpstreamToken == "" {
		http.Error(w, "upstream credential not configured", http.StatusInternalServerError)
		return
	}

	body, err := io.ReadAll(io.LimitReader(r.Body, 16<<20))
	if err != nil {
		http.Error(w, "bad request", http.StatusBadRequest)
		return
	}
	target := p.Upstream + r.URL.Path
	if r.URL.RawQuery != "" {
		target += "?" + r.URL.RawQuery
	}
	req, err := http.NewRequestWithContext(r.Context(), r.Method, target, bytes.NewReader(body))
	if err != nil {
		http.Error(w, "bad request", http.StatusBadRequest)
		return
	}
	for _, h := range []string{"Content-Type", "Accept", "Anthropic-Version", "Anthropic-Beta", "User-Agent"} {
		if v := r.Header.Get(h); v != "" {
			req.Header.Set(h, v)
		}
	}
	// Never forward the caller's per-turn token; use the control-plane credential.
	if p.AuthMode == "bearer" {
		req.Header.Set("Authorization", "Bearer "+p.UpstreamToken)
	} else {
		req.Header.Set("x-api-key", p.UpstreamToken)
	}

	resp, err := p.Client.Do(req)
	if err != nil {
		metrics.CounterAdd("ccs_llm_proxy_errors_total", "LLM proxy errors", 1)
		log.Printf("[llmproxy] %s %s upstream error: %v", r.Method, r.URL.Path, err)
		http.Error(w, "upstream error", http.StatusBadGateway)
		return
	}
	defer resp.Body.Close()
	log.Printf("[llmproxy] %s %s -> %d", r.Method, r.URL.Path, resp.StatusCode)

	for _, h := range []string{"Content-Type", "Cache-Control"} {
		if v := resp.Header.Get(h); v != "" {
			w.Header().Set(h, v)
		}
	}
	w.WriteHeader(resp.StatusCode)

	flusher, _ := w.(http.Flusher)
	buf := make([]byte, 32*1024)
	for {
		n, err := resp.Body.Read(buf)
		if n > 0 {
			if _, werr := w.Write(buf[:n]); werr != nil {
				return
			}
			if flusher != nil {
				flusher.Flush()
			}
		}
		if err != nil {
			return
		}
	}
}

func bearerToken(r *http.Request) string {
	if h := r.Header.Get("Authorization"); strings.HasPrefix(h, "Bearer ") {
		return strings.TrimSpace(strings.TrimPrefix(h, "Bearer "))
	}
	return strings.TrimSpace(r.Header.Get("x-api-key"))
}

func allowedPath(p string) bool {
	switch {
	case p == "/v1/messages", strings.HasPrefix(p, "/v1/messages/"):
		return true
	case p == "/v1/models", strings.HasPrefix(p, "/v1/models/"):
		return true
	default:
		return false
	}
}
