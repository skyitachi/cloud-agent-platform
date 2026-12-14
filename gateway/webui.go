// Web chat UI, served by the gateway itself.
//
// The browser talks to /api/* on the same origin. This process injects the
// server-side API key into the proxied request, so the key is never shipped to
// the browser. Direct API clients keep using /v1/sessions with the key.
package main

import (
	"embed"
	"io/fs"
	"net/http"
	"strings"
)

//go:embed web
var webAssets embed.FS

// webStaticHandler serves the embedded single-page chat UI. FileServer
// resolves "/" to index.html; rewriting it to /index.html would instead
// trigger FileServer's canonical redirect back to "/".
func webStaticHandler() http.Handler {
	sub, err := fs.Sub(webAssets, "web")
	if err != nil {
		panic(err)
	}
	return http.FileServer(http.FS(sub))
}

// webAPIHandler strips /api and forwards to the auth-wrapped Session API with
// the configured key. SSE works because the response writer is passed through
// unchanged (the handler flushes directly).
func webAPIHandler(api http.Handler, apiKey string) http.Handler {
	return http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if strings.TrimSpace(apiKey) == "" {
			http.Error(w, "web UI: CCS_API_KEY is not configured", http.StatusServiceUnavailable)
			return
		}
		path := strings.TrimPrefix(r.URL.Path, "/api")
		if path == "" {
			path = "/"
		}
		r2 := r.Clone(r.Context())
		r2.URL.Path = path
		r2.RequestURI = path
		if r2.Header.Get("X-API-Key") == "" {
			if c, err := r.Cookie("ccs_api_key"); err == nil && strings.TrimSpace(c.Value) != "" {
				r2.Header.Set("X-API-Key", strings.TrimSpace(c.Value))
			} else {
				r2.Header.Set("X-API-Key", apiKey)
			}
		}
		api.ServeHTTP(w, r2)
	})
}
