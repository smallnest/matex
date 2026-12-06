package httpx

import (
	"crypto/subtle"
	"net/http"
	"os"
	"strconv"
)

// Maintenance mode: a file on disk turns the whole API off with 503 while
// a deploy, a migration or an incident is in progress. It is a file rather
// than a config value or a flag because the thing that needs it is usually
// outside the process — a deploy script, an operator with a shell — and
// because every replica must agree without a control plane.
//
//	mux := httpx.New(cfg)
//	mux.UseOuter(httpx.Maintenance(httpx.MaintenanceConfig{}))
//
// Probes are exempt: /healthz and /readyz keep answering, so an orchestrator
// does not restart healthy pods that are only parked. Everything else —
// including /metrics and HandleRaw routes — gets the 503, because this is
// an outer middleware.
type MaintenanceConfig struct {
	// File is the marker: the API is down while it exists.
	File string `json:"file" default:".maintenance"`
	// Secret lets a caller through while the API is down, by sending it
	// in the X-Maintenance-Secret header. Empty means nobody bypasses.
	Secret string `json:"secret" optional:""`
	// RetryAfter is the value of the Retry-After header, in seconds.
	RetryAfter int `json:"retry_after" default:"60"`
}

// MaintenanceSecretHeader carries the bypass secret.
const MaintenanceSecretHeader = "X-Maintenance-Secret"

// Maintenance returns an outer middleware that answers 503 while the
// marker file exists.
func Maintenance(cfg MaintenanceConfig) OuterMiddleware {
	if cfg.File == "" {
		cfg.File = ".maintenance"
	}
	if cfg.RetryAfter <= 0 {
		cfg.RetryAfter = 60
	}
	return func(next http.Handler) http.Handler {
		return http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
			if !down(cfg.File) || probe(r.URL.Path) || allowed(cfg.Secret, r) {
				next.ServeHTTP(w, r)
				return
			}
			w.Header().Set("Retry-After", strconv.Itoa(cfg.RetryAfter))
			writeJSON(w, http.StatusServiceUnavailable, envelope{Code: 50300, Msg: "service unavailable"})
		})
	}
}

// down reports whether the marker file exists. Stat is cheap enough to do
// per request, and it must be per request: an operator removes the file
// and the API is back without a restart.
func down(file string) bool {
	_, err := os.Stat(file)
	return err == nil
}

// probe reports whether path is a health endpoint.
func probe(path string) bool {
	return path == "/healthz" || path == "/readyz"
}

// allowed reports whether r carries the bypass secret.
func allowed(secret string, r *http.Request) bool {
	if secret == "" {
		return false
	}
	got := r.Header.Get(MaintenanceSecretHeader)
	return subtle.ConstantTimeCompare([]byte(got), []byte(secret)) == 1
}
