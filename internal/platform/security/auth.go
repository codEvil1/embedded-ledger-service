package security

import (
	"crypto/subtle"
	"net/http"
	"strings"
)

const HeaderAdminAPIKey = "X-Admin-API-Key"

// RequireAdminAuth protects operational/admin endpoints with constant-time API key or Bearer token validation.
// When enabled is false or expectedKey is empty, requests pass through (for frictionless local dev).
func RequireAdminAuth(enabled bool, expectedKey string) func(http.Handler) http.Handler {
	return func(next http.Handler) http.Handler {
		return http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
			if !enabled || strings.TrimSpace(expectedKey) == "" {
				next.ServeHTTP(w, r)
				return
			}

			provided := strings.TrimSpace(r.Header.Get(HeaderAdminAPIKey))
			if provided == "" {
				auth := strings.TrimSpace(r.Header.Get("Authorization"))
				if strings.HasPrefix(strings.ToLower(auth), "bearer ") {
					provided = strings.TrimSpace(auth[7:])
				}
			}

			if provided == "" || subtle.ConstantTimeCompare([]byte(provided), []byte(expectedKey)) != 1 {
				w.Header().Set("Content-Type", "application/json")
				w.WriteHeader(http.StatusUnauthorized)
				_, _ = w.Write([]byte(`{"error":"unauthorized","message":"valid X-Admin-API-Key or Bearer token required"}`))
				return
			}

			next.ServeHTTP(w, r)
		})
	}
}
