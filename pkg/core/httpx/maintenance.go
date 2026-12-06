package httpx

import (
	"crypto/subtle"
	"net/http"
	"os"
	"strconv"
	"sync"
	"time"
)

const MaintenanceSecretHeader = "X-Maintenance-Secret"

var maintenanceBodyJSON = []byte(`{"code":50300,"msg":"service in maintenance","data":null}`)

// MaintenanceConfig configures file-triggered maintenance mode.
type MaintenanceConfig struct {
	File       string        `json:"file" optional:""`
	Secret     string        `json:"secret" optional:""`
	RetryAfter int           `json:"retry_after" default:"60"`
	StatTTL    time.Duration `json:"stat_ttl" optional:""` // 0 defaults to 1s; <0 disables caching
}

// Maintenance returns an OuterMiddleware that rejects non-probe traffic with
// 503 while cfg.File exists on disk.
func Maintenance(cfg MaintenanceConfig) OuterMiddleware {
	retryAfter := strconv.Itoa(max(cfg.RetryAfter, 60))
	if cfg.RetryAfter > 0 {
		retryAfter = strconv.Itoa(cfg.RetryAfter)
	}
	secretBytes := []byte(cfg.Secret)

	ttl := time.Second
	if cfg.StatTTL < 0 {
		ttl = 0
	} else if cfg.StatTTL > 0 {
		ttl = cfg.StatTTL
	}

	var mu sync.Mutex
	var cachedDown bool
	var cachedAt time.Time

	isDown := func() bool {
		if cfg.File == "" {
			return false
		}
		if ttl == 0 {
			return statExists(cfg.File)
		}
		now := time.Now()
		mu.Lock()
		defer mu.Unlock()
		if !cachedAt.IsZero() && now.Sub(cachedAt) < ttl {
			return cachedDown
		}
		cachedDown = statExists(cfg.File)
		cachedAt = now
		return cachedDown
	}

	return func(next http.Handler) http.Handler {
		return http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
			if !probe(r.URL.Path) && isDown() && !allowedSecret(secretBytes, r) {
				w.Header().Set("Retry-After", retryAfter)
				writeRawJSON(w, http.StatusServiceUnavailable, maintenanceBodyJSON)
				return
			}
			next.ServeHTTP(w, r)
		})
	}
}

func statExists(file string) bool {
	_, err := os.Stat(file)
	return err == nil
}

func probe(path string) bool {
	return path == "/healthz" || path == "/readyz"
}

func allowedSecret(secret []byte, r *http.Request) bool {
	if len(secret) == 0 {
		return false
	}
	got := r.Header.Get(MaintenanceSecretHeader)
	return subtle.ConstantTimeCompare([]byte(got), secret) == 1
}
