package ui

import (
	"io/fs"
	"net/http"
	"path"
	"strings"
)

// Mode controls whether kmockgpu-console serves embedded frontend static assets.
type Mode string

const (
	ModeEmbedded Mode = "embedded"
	ModeDisabled Mode = "disabled"
)

// Handler serves the embedded React SPA with history fallback and appropriate Cache-Control headers.
// When mode == ModeDisabled, all non-API paths return 404 so a standalone UI deployment can front Console.
func Handler(mode Mode) http.Handler {
	if mode == ModeDisabled {
		return http.HandlerFunc(func(w http.ResponseWriter, _ *http.Request) {
			http.Error(w, "embedded UI is disabled (--ui-mode=disabled)", http.StatusNotFound)
		})
	}
	fsys, ok := embeddedFS()
	if !ok {
		return http.HandlerFunc(func(w http.ResponseWriter, _ *http.Request) {
			w.Header().Set("Content-Type", "text/html; charset=utf-8")
			w.Header().Set("Cache-Control", "no-cache")
			w.WriteHeader(http.StatusOK)
			_, _ = w.Write([]byte(`<!doctype html><html lang="en"><head><meta charset="utf-8"><title>kmockgpu Console</title></head><body style="font-family:system-ui,sans-serif;padding:2rem"><h1>kmockgpu Console API</h1><p>Binary was built without <code>-tags embed_ui</code>. Use <code>make build-console-ui</code> or deploy standalone UI.</p></body></html>`))
		})
	}

	fileServer := http.FileServer(http.FS(fsys))
	return http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if r.Method != http.MethodGet && r.Method != http.MethodHead {
			http.Error(w, "method not allowed", http.StatusMethodNotAllowed)
			return
		}
		cleanPath := strings.TrimPrefix(path.Clean("/"+r.URL.Path), "/")
		if cleanPath == "" {
			cleanPath = "index.html"
		}

		// Try exact static asset first.
		if f, err := fsys.Open(cleanPath); err == nil {
			info, statErr := f.Stat()
			_ = f.Close()
			if statErr == nil && !info.IsDir() {
				if strings.HasPrefix(cleanPath, "assets/") {
					w.Header().Set("Cache-Control", "public, max-age=31536000, immutable")
				} else if cleanPath == "index.html" {
					w.Header().Set("Cache-Control", "no-cache")
				}
				fileServer.ServeHTTP(w, r)
				return
			}
		}

		// SPA history fallback: serve index.html for client-side routes (never for missing /assets/* files).
		if strings.HasPrefix(cleanPath, "assets/") {
			http.NotFound(w, r)
			return
		}
		raw, err := fs.ReadFile(fsys, "index.html")
		if err != nil {
			http.NotFound(w, r)
			return
		}
		w.Header().Set("Content-Type", "text/html; charset=utf-8")
		w.Header().Set("Cache-Control", "no-cache")
		w.WriteHeader(http.StatusOK)
		_, _ = w.Write(raw)
	})
}
