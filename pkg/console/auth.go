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
)

type authenticator struct {
	mode           AuthMode
	token          string
	allowAnonymous bool
	cookieKey      []byte
	secureCookie   bool
}

func newAuthenticator(mode AuthMode, token string, allowAnon, secureCookie bool) (*authenticator, error) {
	if mode == "" {
		mode = AuthModeToken
	}
	switch mode {
	case AuthModeToken:
		if strings.TrimSpace(token) == "" {
			return nil, errors.New("authMode=token requires non-empty auth token")
		}
		key := make([]byte, 32)
		if _, err := rand.Read(key); err != nil {
			return nil, fmt.Errorf("generate session key: %w", err)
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

func (a *authenticator) middleware(next http.Handler) http.Handler {
	return http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		// Security response headers.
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

		principal, ok := a.authenticateRequest(r)
		if !ok {
			writeError(w, http.StatusUnauthorized, "UNAUTHORIZED", "authentication required", nil)
			return
		}

		// Audit log all mutating API calls.
		if r.Method != http.MethodGet && r.Method != http.MethodHead && r.Method != http.MethodOptions {
			log.Printf("AUDIT principal=%s method=%s path=%s remote=%s", principal, r.Method, r.URL.RequestURI(), r.RemoteAddr)
		}
		next.ServeHTTP(w, r)
	})
}

func (a *authenticator) authenticateRequest(r *http.Request) (string, bool) {
	if a.mode == AuthModeNone && a.allowAnonymous {
		return "anonymous", true
	}
	// 1. Authorization: Bearer <token>
	if auth := r.Header.Get("Authorization"); strings.HasPrefix(auth, "Bearer ") {
		supplied := strings.TrimSpace(strings.TrimPrefix(auth, "Bearer "))
		if constantTimeEquals(supplied, a.token) {
			return "token-bearer", true
		}
		return "", false
	}
	// 2. Signed HttpOnly session cookie
	if c, err := r.Cookie(sessionCookieName); err == nil && a.verifySessionValue(c.Value, time.Now().UTC()) {
		return "session-cookie", true
	}
	return "", false
}

func (a *authenticator) handleLogin(w http.ResponseWriter, r *http.Request) {
	if a.mode == AuthModeNone {
		writeJSON(w, http.StatusOK, map[string]any{"authenticated": true, "authMode": a.mode})
		return
	}
	var req struct {
		Token string `json:"token"`
	}
	if err := json.NewDecoder(http.MaxBytesReader(w, r.Body, 4096)).Decode(&req); err != nil {
		writeError(w, http.StatusBadRequest, "INVALID_JSON", "invalid login payload", nil)
		return
	}
	if !constantTimeEquals(strings.TrimSpace(req.Token), a.token) {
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
	log.Printf("AUDIT principal=session-login method=POST path=/api/v1/auth/login remote=%s", r.RemoteAddr)
	writeJSON(w, http.StatusOK, map[string]any{
		"authenticated": true,
		"authMode":      a.mode,
		"expiresAt":     exp,
	})
}

func (a *authenticator) handleLogout(w http.ResponseWriter, _ *http.Request) {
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
	principal, ok := a.authenticateRequest(r)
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
