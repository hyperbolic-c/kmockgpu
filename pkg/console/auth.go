package console

import (
	"crypto/hmac"
	"crypto/rand"
	"crypto/sha256"
	"crypto/subtle"
	"encoding/hex"
	"encoding/json"
	"errors"
	"fmt"
	"log"
	"net/http"
	"net/url"
	"strconv"
	"strings"
	"time"
)

// AuthMode configures Console authentication (Phase 4B: locked to token | none).
type AuthMode string

const (
	AuthModeToken AuthMode = "token"
	AuthModeNone  AuthMode = "none"

	sessionCookieName = "kmockgpu_session"
	sessionTTL        = 24 * time.Hour
	csrfHeaderName    = "X-Requested-With"
)

type authenticator struct {
	mode           AuthMode
	token          string
	allowAnonymous bool
	cookieKey      []byte
	secureCookie   bool
}

func newAuthenticator(mode AuthMode, token, cookieSigningKey string, allowAnon, secureCookie bool) (*authenticator, error) {
	if mode == "" {
		mode = AuthModeToken
	}
	switch mode {
	case AuthModeToken:
		if strings.TrimSpace(token) == "" {
			return nil, errors.New("authMode=token requires non-empty auth token")
		}
		var key []byte
		if strings.TrimSpace(cookieSigningKey) != "" {
			// Shared deterministic signing key for multi-replica session continuity (Codex P1-06a).
			sum := sha256.Sum256([]byte("kmockgpu-cookie-v1:" + strings.TrimSpace(cookieSigningKey)))
			key = sum[:]
		} else {
			key = make([]byte, 32)
			if _, err := rand.Read(key); err != nil {
				return nil, fmt.Errorf("generate session key: %w", err)
			}
		}
		return &authenticator{
			mode:         mode,
			token:        token,
			cookieKey:    key,
			secureCookie: secureCookie,
		}, nil
	case AuthModeNone:
		if !allowAnon {
			return nil, errors.New("authMode=none requires explicit AllowAnonymous=true (--insecure-allow-anonymous=true)")
		}
		return &authenticator{
			mode:           mode,
			allowAnonymous: true,
		}, nil
	default:
		return nil, fmt.Errorf("unsupported authMode %q (allowed: token|none)", mode)
	}
}

type statusRecorder struct {
	http.ResponseWriter
	status int
}

func (sr *statusRecorder) WriteHeader(code int) {
	sr.status = code
	sr.ResponseWriter.WriteHeader(code)
}

// Flush forwards http.Flusher so SSE streams continue to work through audit middleware.
func (sr *statusRecorder) Flush() {
	if f, ok := sr.ResponseWriter.(http.Flusher); ok {
		f.Flush()
	}
}

func (a *authenticator) middleware(next http.Handler) http.Handler {
	return http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		w.Header().Set("X-Content-Type-Options", "nosniff")
		w.Header().Set("X-Frame-Options", "DENY")
		w.Header().Set("Referrer-Policy", "strict-origin-when-cross-origin")

		// Public endpoints: probes, UI static assets, UI runtime config, and auth login/status endpoints.
		if !strings.HasPrefix(r.URL.Path, "/api/") ||
			r.URL.Path == "/api/v1/auth/login" ||
			r.URL.Path == "/api/v1/auth/logout" ||
			r.URL.Path == "/api/v1/auth/me" {
			next.ServeHTTP(w, r)
			return
		}

		principal, usedCookie, ok := a.authenticateRequest(r)
		if !ok {
			log.Printf("AUDIT principal=unauthenticated method=%s path=%s status=401 remote=%s", r.Method, r.URL.Path, r.RemoteAddr)
			writeError(w, http.StatusUnauthorized, "UNAUTHORIZED", "authentication required", nil)
			return
		}

		isMutation := r.Method != http.MethodGet && r.Method != http.MethodHead && r.Method != http.MethodOptions
		// Codex P1-06c: Enforce CSRF header/Origin check on cookie-authenticated mutations.
		if isMutation && usedCookie {
			if !verifyCookieMutationOrigin(r) {
				log.Printf("AUDIT principal=%s method=%s path=%s status=403 reason=csrf remote=%s", principal, r.Method, r.URL.Path, r.RemoteAddr)
				writeError(w, http.StatusForbidden, "CSRF_REJECTED", "cookie-authenticated mutations require same-origin or X-Requested-With header", nil)
				return
			}
		}

		if !isMutation {
			next.ServeHTTP(w, r)
			return
		}

		// Codex P2-04: Record post-completion audit log with HTTP status code and duration.
		start := time.Now()
		rec := &statusRecorder{ResponseWriter: w, status: http.StatusOK}
		next.ServeHTTP(rec, r)
		log.Printf("AUDIT principal=%s method=%s path=%s dryRun=%s status=%d durationMs=%d remote=%s",
			principal, r.Method, r.URL.Path, r.URL.Query().Get("dryRun"), rec.status, time.Since(start).Milliseconds(), r.RemoteAddr)
	})
}

func verifyCookieMutationOrigin(r *http.Request) bool {
	if r.Header.Get(csrfHeaderName) != "" {
		return true
	}
	origin := strings.TrimSpace(r.Header.Get("Origin"))
	if origin != "" {
		u, err := url.Parse(origin)
		if err == nil && strings.EqualFold(u.Host, r.Host) {
			return true
		}
		return false
	}
	return false
}

func (a *authenticator) authenticateRequest(r *http.Request) (principal string, usedCookie bool, ok bool) {
	if a.mode == AuthModeNone && a.allowAnonymous {
		return "anonymous", false, true
	}
	if auth := r.Header.Get("Authorization"); strings.HasPrefix(auth, "Bearer ") {
		supplied := strings.TrimSpace(strings.TrimPrefix(auth, "Bearer "))
		if constantTimeEquals(supplied, a.token) {
			return "token-bearer", false, true
		}
		return "", false, false
	}
	if c, err := r.Cookie(sessionCookieName); err == nil && a.verifySessionValue(c.Value, time.Now().UTC()) {
		return "session-cookie", true, true
	}
	return "", false, false
}

func (a *authenticator) handleLogin(w http.ResponseWriter, r *http.Request) {
	if a.mode == AuthModeNone {
		writeJSON(w, http.StatusOK, map[string]any{"authenticated": true, "authMode": a.mode})
		return
	}
	var req struct {
		Token string `json:"token"`
	}
	if err := decodeJSONBody(w, r, &req); err != nil {
		writeError(w, http.StatusBadRequest, "INVALID_JSON", "invalid login payload", nil)
		return
	}
	if !constantTimeEquals(strings.TrimSpace(req.Token), a.token) {
		log.Printf("AUDIT principal=login-failed method=POST path=/api/v1/auth/login status=401 remote=%s", r.RemoteAddr)
		writeError(w, http.StatusUnauthorized, "INVALID_CREDENTIALS", "invalid access token", nil)
		return
	}
	exp := time.Now().UTC().Add(sessionTTL)
	val := a.signSessionValue(exp)
	http.SetCookie(w, &http.Cookie{
		Name:     sessionCookieName,
		Value:    val,
		Path:     "/",
		Expires:  exp,
		HttpOnly: true,
		SameSite: http.SameSiteStrictMode,
		Secure:   a.secureCookie,
	})
	log.Printf("AUDIT principal=session-login method=POST path=/api/v1/auth/login status=200 remote=%s", r.RemoteAddr)
	writeJSON(w, http.StatusOK, map[string]any{
		"authenticated": true,
		"authMode":      a.mode,
		"expiresAt":     exp,
	})
}

func (a *authenticator) handleLogout(w http.ResponseWriter, r *http.Request) {
	if a.mode == AuthModeToken {
		if _, usedCookie, ok := a.authenticateRequest(r); ok && usedCookie && !verifyCookieMutationOrigin(r) {
			writeError(w, http.StatusForbidden, "CSRF_REJECTED", "logout requires same-origin or X-Requested-With header", nil)
			return
		}
	}
	http.SetCookie(w, &http.Cookie{
		Name:     sessionCookieName,
		Value:    "",
		Path:     "/",
		MaxAge:   -1,
		HttpOnly: true,
		SameSite: http.SameSiteStrictMode,
		Secure:   a.secureCookie,
	})
	writeJSON(w, http.StatusOK, map[string]any{"authenticated": false})
}

func (a *authenticator) handleMe(w http.ResponseWriter, r *http.Request) {
	principal, _, ok := a.authenticateRequest(r)
	writeJSON(w, http.StatusOK, map[string]any{
		"authenticated": ok,
		"principal":     principal,
		"authMode":      a.mode,
	})
}

func (a *authenticator) signSessionValue(exp time.Time) string {
	payload := fmt.Sprintf("admin:%d", exp.Unix())
	mac := hmac.New(sha256.New, a.cookieKey)
	_, _ = mac.Write([]byte(payload))
	sig := hex.EncodeToString(mac.Sum(nil))
	return payload + "." + sig
}

func (a *authenticator) verifySessionValue(val string, now time.Time) bool {
	parts := strings.Split(val, ".")
	if len(parts) != 2 {
		return false
	}
	payload, sigHex := parts[0], parts[1]
	mac := hmac.New(sha256.New, a.cookieKey)
	_, _ = mac.Write([]byte(payload))
	expectedHex := hex.EncodeToString(mac.Sum(nil))
	if !constantTimeEquals(sigHex, expectedHex) {
		return false
	}
	fields := strings.Split(payload, ":")
	if len(fields) != 2 {
		return false
	}
	expUnix, err := strconv.ParseInt(fields[1], 10, 64)
	if err != nil {
		return false
	}
	return now.Unix() <= expUnix
}

func constantTimeEquals(a, b string) bool {
	if len(a) != len(b) {
		return false
	}
	return subtle.ConstantTimeCompare([]byte(a), []byte(b)) == 1
}

// Keep json import referenced cleanly via standard helpers.
var _ = json.Marshal
