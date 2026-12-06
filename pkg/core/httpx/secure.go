package httpx

import (
	"net/http"
	"strings"
)

// SecureHeaders applies baseline HTTP security headers across all responses,
// and emits HSTS when the request arrived over TLS or a TLS-terminating proxy.
func SecureHeaders(next http.Handler) http.Handler {
	return http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		h := w.Header()
		h.Set("X-Content-Type-Options", "nosniff")
		h.Set("X-Frame-Options", "DENY")
		h.Set("Referrer-Policy", "no-referrer")
		h.Set("Content-Security-Policy", "default-src 'none'; frame-ancestors 'none'")
		h.Set("Cross-Origin-Opener-Policy", "same-origin")
		h.Set("Cross-Origin-Resource-Policy", "same-origin")
		if r.TLS != nil || strings.EqualFold(r.Header.Get("X-Forwarded-Proto"), "https") {
			h.Set("Strict-Transport-Security", "max-age=63072000; includeSubDomains")
		}
		next.ServeHTTP(w, r)
	})
}

var allowedCORSRequestHeaders = map[string]struct{}{
	"accept":           {},
	"authorization":    {},
	"content-type":     {},
	"idempotency-key":  {},
	"x-request-id":     {},
	"x-requested-with": {},
}

// CORSPolicy enforces an origin allowlist on cross-origin browser requests.
// Pass "*" for public credential-free APIs, or explicit origins for credentialed ones.
func CORSPolicy(origins ...string) OuterMiddleware {
	allowed := make(map[string]struct{}, len(origins))
	wildcard := false
	for _, o := range origins {
		o = strings.TrimSpace(o)
		if o == "" {
			continue
		}
		if o == "*" {
			wildcard = true
			continue
		}
		allowed[o] = struct{}{}
	}

	return func(next http.Handler) http.Handler {
		return http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
			h := w.Header()
			h.Add("Vary", "Origin")

			origin := r.Header.Get("Origin")
			if origin == "" {
				next.ServeHTTP(w, r)
				return
			}

			_, exact := allowed[origin]
			if !wildcard && !exact {
				if r.Method == http.MethodOptions && r.Header.Get("Access-Control-Request-Method") != "" {
					h.Add("Vary", "Access-Control-Request-Method")
					h.Add("Vary", "Access-Control-Request-Headers")
					w.WriteHeader(http.StatusForbidden)
					return
				}
				next.ServeHTTP(w, r)
				return
			}

			if exact {
				h.Set("Access-Control-Allow-Origin", origin)
				h.Set("Access-Control-Allow-Credentials", "true")
			} else {
				h.Set("Access-Control-Allow-Origin", "*")
			}
			// Relax SecureHeaders CORP so allowed cross-origin callers can read responses.
			h.Set("Cross-Origin-Resource-Policy", "cross-origin")

			if r.Method == http.MethodOptions && r.Header.Get("Access-Control-Request-Method") != "" {
				h.Add("Vary", "Access-Control-Request-Method")
				h.Add("Vary", "Access-Control-Request-Headers")
				h.Set("Access-Control-Allow-Methods", "GET, POST, PUT, PATCH, DELETE, OPTIONS")
				h.Set("Access-Control-Max-Age", "600")
				if hdrs := filterAllowedRequestHeaders(r.Header.Get("Access-Control-Request-Headers")); hdrs != "" {
					h.Set("Access-Control-Allow-Headers", hdrs)
				}
				w.WriteHeader(http.StatusNoContent)
				return
			}

			next.ServeHTTP(w, r)
		})
	}
}

func filterAllowedRequestHeaders(raw string) string {
	if raw == "" {
		return ""
	}
	var out []string
	for part := range strings.SplitSeq(raw, ",") {
		tok := strings.ToLower(strings.TrimSpace(part))
		if _, ok := allowedCORSRequestHeaders[tok]; ok {
			out = append(out, tok)
		}
	}
	return strings.Join(out, ", ")
}
