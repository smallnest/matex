// Package auth validates JWT bearer tokens (HMAC or JWKS) and enforces policies.
package auth

import (
	"context"
	"errors"
	"fmt"
	"net/http"
	"slices"
	"strings"
	"time"

	"github.com/golang-jwt/jwt/v5"

	"github.com/smallnest/matex/pkg/core/errs"
	"github.com/smallnest/matex/pkg/core/httpx"
)

const (
	CodeUnauthorized = 40101 // 401: no token, malformed, expired, bad signature
	CodeForbidden    = 40301 // 403: authenticated but not allowed
	CodeUnavailable  = 50301 // 503: the identity provider could not be reached
)

// Config configures a Verifier.
type Config struct {
	Issuer     string        `json:"issuer" optional:""`
	Audience   string        `json:"audience" optional:""`
	Secret     string        `json:"secret" optional:""`
	JWKSURL    string        `json:"jwks_url" optional:""`
	Header     string        `json:"header" default:"Authorization"`
	Scheme     string        `json:"scheme" default:"Bearer"`
	Leeway     time.Duration `json:"leeway" default:"30s"`
	JWKSTTL    time.Duration `json:"jwks_ttl" default:"10m"`
	JWKSClient *http.Client  `json:"-"`
}

// Principal is the authenticated caller identity extracted from a validated JWT.
type Principal struct {
	Subject string
	Issuer  string
	Scopes  []string
	Roles   []string
	Claims  map[string]any
}

func (p *Principal) HasScope(scope string) bool {
	return p != nil && slices.Contains(p.Scopes, scope)
}

func (p *Principal) HasRole(role string) bool {
	return p != nil && slices.Contains(p.Roles, role)
}

func (p *Principal) HasAnyRole(roles ...string) bool {
	if p == nil {
		return false
	}
	for _, r := range roles {
		if slices.Contains(p.Roles, r) {
			return true
		}
	}
	return false
}

type principalKey struct{}

// WithPrincipal stores p on ctx (used by auth middlewares and tests).
func WithPrincipal(ctx context.Context, p *Principal) context.Context {
	return context.WithValue(ctx, principalKey{}, p)
}

// FromContext retrieves the authenticated *Principal from ctx.
func FromContext(ctx context.Context) (*Principal, bool) {
	if ctx == nil {
		return nil, false
	}
	p, ok := ctx.Value(principalKey{}).(*Principal)
	return p, ok && p != nil
}

// Verifier validates JWT tokens and builds HTTP auth middlewares.
type Verifier struct {
	cfg          Config
	secretBytes  []byte
	schemePrefix string
	parser       *jwt.Parser
	jwks         *keySet
}

// New validates cfg and constructs a Verifier.
func New(cfg Config) (*Verifier, error) {
	if (cfg.Secret == "") == (cfg.JWKSURL == "") {
		return nil, errors.New("auth: configure exactly one of Secret or JWKSURL")
	}
	if cfg.Header == "" {
		cfg.Header = "Authorization"
	}
	if cfg.Scheme == "" {
		cfg.Scheme = "Bearer"
	}
	if cfg.Leeway <= 0 {
		cfg.Leeway = 30 * time.Second
	}
	if cfg.JWKSTTL <= 0 {
		cfg.JWKSTTL = 10 * time.Minute
	}

	v := &Verifier{
		cfg:          cfg,
		schemePrefix: cfg.Scheme + " ",
	}
	var allowed []string
	if cfg.Secret != "" {
		v.secretBytes = []byte(cfg.Secret)
		allowed = []string{"HS256", "HS384", "HS512"}
	} else {
		v.jwks = newKeySet(cfg.JWKSURL, cfg.JWKSTTL, cfg.JWKSClient)
		allowed = []string{"RS256", "RS384", "RS512", "ES256", "ES384", "ES512"}
	}

	opts := []jwt.ParserOption{
		jwt.WithValidMethods(allowed),
		jwt.WithExpirationRequired(),
		jwt.WithLeeway(cfg.Leeway),
	}
	if cfg.Issuer != "" {
		opts = append(opts, jwt.WithIssuer(cfg.Issuer))
	}
	if cfg.Audience != "" {
		opts = append(opts, jwt.WithAudience(cfg.Audience))
	}
	v.parser = jwt.NewParser(opts...)
	return v, nil
}

// Verify parses and validates raw JWT string against HMAC secret or JWKS.
func (v *Verifier) Verify(ctx context.Context, raw string) (*Principal, error) {
	if raw == "" {
		return nil, errs.Unauthorized(CodeUnauthorized, "missing token")
	}
	claims := jwt.MapClaims{}
	_, err := v.parser.ParseWithClaims(raw, claims, func(t *jwt.Token) (any, error) {
		return v.key(ctx, t)
	})
	if err != nil {
		if errors.Is(err, errKeySource) {
			return nil, errs.Unavailable(CodeUnavailable, "identity provider unavailable")
		}
		return nil, errs.Unauthorized(CodeUnauthorized, "invalid or expired token")
	}
	return principalFrom(claims), nil
}

// Middleware rejects unauthenticated or invalid requests with 401 (or 503 if JWKS unreachable).
func (v *Verifier) Middleware() httpx.Middleware {
	return func(next httpx.HandlerFunc) httpx.HandlerFunc {
		return func(ctx context.Context, r *http.Request) (any, error) {
			tok, err := v.bearerToken(r)
			if err != nil {
				return nil, err
			}
			if tok == "" {
				return nil, errs.Unauthorized(CodeUnauthorized, "missing token")
			}
			p, err := v.Verify(ctx, tok)
			if err != nil {
				return nil, err
			}
			return next(WithPrincipal(ctx, p), r)
		}
	}
}

// Optional authenticates valid bearer tokens when present, lets anonymous callers
// through when absent, and rejects malformed headers or invalid tokens with 401.
func (v *Verifier) Optional() httpx.Middleware {
	return func(next httpx.HandlerFunc) httpx.HandlerFunc {
		return func(ctx context.Context, r *http.Request) (any, error) {
			tok, err := v.bearerToken(r)
			if err != nil {
				return nil, err
			}
			if tok == "" {
				return next(ctx, r)
			}
			p, err := v.Verify(ctx, tok)
			if err != nil {
				return nil, err
			}
			return next(WithPrincipal(ctx, p), r)
		}
	}
}

// Config returns a copy of the Verifier's resolved configuration.
func (v *Verifier) Config() Config { return v.cfg }

func (v *Verifier) bearerToken(r *http.Request) (string, error) {
	h := r.Header.Get(v.cfg.Header)
	if h == "" {
		return "", nil
	}
	if len(h) < len(v.schemePrefix) || !strings.EqualFold(h[:len(v.schemePrefix)], v.schemePrefix) {
		return "", errs.Unauthorized(CodeUnauthorized, "expected %s token", v.cfg.Scheme)
	}
	tok := strings.TrimSpace(h[len(v.schemePrefix):])
	if tok == "" {
		return "", errs.Unauthorized(CodeUnauthorized, "empty bearer token")
	}
	return tok, nil
}

func (v *Verifier) key(ctx context.Context, t *jwt.Token) (any, error) {
	if v.jwks == nil {
		return v.secretBytes, nil
	}
	alg, _ := t.Header["alg"].(string)
	kid, _ := t.Header["kid"].(string)
	return v.jwks.key(ctx, alg, kid)
}

// IssueRequest builds an internal/test HMAC-signed token.
type IssueRequest struct {
	Subject string
	Scopes  []string
	Roles   []string
	Extra   map[string]any
}

var reservedClaims = map[string]struct{}{
	"sub": {}, "iss": {}, "aud": {}, "exp": {}, "iat": {}, "nbf": {},
	"scope": {}, "scp": {}, "scopes": {}, "roles": {}, "role": {}, "groups": {},
}

// Issue mints an HS256 JWT (HMAC mode only).
func (v *Verifier) Issue(req IssueRequest, ttl time.Duration) (string, error) {
	if len(v.secretBytes) == 0 {
		return "", errors.New("auth: Issue requires HMAC mode (secret)")
	}
	if req.Subject == "" {
		return "", errors.New("auth: Issue requires a subject")
	}
	if ttl <= 0 {
		return "", fmt.Errorf("auth: Issue ttl must be positive, got %v", ttl)
	}
	now := time.Now()
	claims := jwt.MapClaims{
		"sub": req.Subject,
		"iat": now.Unix(),
		"nbf": now.Unix(),
		"exp": now.Add(ttl).Unix(),
	}
	if v.cfg.Issuer != "" {
		claims["iss"] = v.cfg.Issuer
	}
	if v.cfg.Audience != "" {
		claims["aud"] = v.cfg.Audience
	}
	if len(req.Scopes) > 0 {
		claims["scope"] = strings.Join(req.Scopes, " ")
	}
	if len(req.Roles) > 0 {
		claims["roles"] = req.Roles
	}
	for k, val := range req.Extra {
		if _, reserved := reservedClaims[strings.ToLower(k)]; reserved {
			continue
		}
		claims[k] = val
	}
	return jwt.NewWithClaims(jwt.SigningMethodHS256, claims).SignedString(v.secretBytes)
}

// RequireScope denies requests lacking any of scopes (401 unauthenticated, 403 missing scope).
func RequireScope(scopes ...string) httpx.Middleware {
	return Middleware(RequireScopePolicy(scopes...))
}

// RequireRole denies requests lacking any of roles.
func RequireRole(roles ...string) httpx.Middleware {
	return Middleware(RequireRolePolicy(roles...))
}

// RequireAnyRole denies requests lacking all of roles.
func RequireAnyRole(roles ...string) httpx.Middleware {
	return Middleware(RequireAnyRolePolicy(roles...))
}

func principalFrom(claims jwt.MapClaims) *Principal {
	p := &Principal{Claims: claims}
	p.Subject, _ = claims["sub"].(string)
	p.Issuer, _ = claims["iss"].(string)
	p.Scopes = claimStrings(claims, "scope", "scp", "scopes")
	p.Roles = claimStrings(claims, "roles", "role", "groups")
	return p
}

func claimStrings(claims jwt.MapClaims, keys ...string) []string {
	for _, k := range keys {
		switch v := claims[k].(type) {
		case string:
			if fields := strings.Fields(v); len(fields) > 0 {
				return fields
			}
		case []string:
			if len(v) > 0 {
				return v
			}
		case []any:
			var out []string
			for _, item := range v {
				if s, ok := item.(string); ok && s != "" {
					out = append(out, s)
				}
			}
			if len(out) > 0 {
				return out
			}
		}
	}
	return nil
}
