package auth

import (
	"context"
	"crypto/ecdh"
	"crypto/ecdsa"
	"crypto/elliptic"
	"crypto/rsa"
	"encoding/base64"
	"errors"
	"fmt"
	"io"
	"math/big"
	"net/http"
	"sync"
	"time"

	"golang.org/x/sync/singleflight"

	"github.com/smallnest/matex/pkg/core/jsonx"
)

const (
	maxJWKSBytes       = 1 << 20 // 1MB
	unknownKidCooldown = 30 * time.Second
)

var (
	errKeySource  = errors.New("auth: key source unavailable")
	errUnknownKey = errors.New("auth: unknown key id")
	defaultClient = &http.Client{Timeout: 10 * time.Second}
)

type cachedJWK struct {
	use string
	alg string
	pub any
}

type keySet struct {
	url    string
	ttl    time.Duration
	client *http.Client
	sf     singleflight.Group

	mu         sync.RWMutex
	keys       map[string]cachedJWK
	fetchedAt  time.Time
	lastForced time.Time
}

func newKeySet(url string, ttl time.Duration, client *http.Client) *keySet {
	if client == nil {
		client = defaultClient
	}
	return &keySet{url: url, ttl: ttl, client: client}
}

func (s *keySet) key(ctx context.Context, alg, kid string) (any, error) {
	keys, fetchedAt, lastForced := s.snapshot()
	if keys != nil && time.Since(fetchedAt) < s.ttl {
		if entry, ok := lookupKey(keys, kid); ok {
			return matchEntry(entry, alg)
		}
		// Avoid DoS: rate-limit forced refetches triggered by unknown kid values.
		if !lastForced.IsZero() && time.Since(lastForced) < unknownKidCooldown {
			return nil, errUnknownKey
		}
		refreshed, err := s.refresh(ctx, true)
		if err != nil {
			return nil, err
		}
		if entry, ok := lookupKey(refreshed, kid); ok {
			return matchEntry(entry, alg)
		}
		return nil, errUnknownKey
	}

	loaded, err := s.refresh(ctx, false)
	if err != nil {
		return nil, err
	}
	if entry, ok := lookupKey(loaded, kid); ok {
		return matchEntry(entry, alg)
	}
	return nil, errUnknownKey
}

func (s *keySet) snapshot() (map[string]cachedJWK, time.Time, time.Time) {
	s.mu.RLock()
	defer s.mu.RUnlock()
	return s.keys, s.fetchedAt, s.lastForced
}

func (s *keySet) refresh(ctx context.Context, force bool) (map[string]cachedJWK, error) {
	res, err, _ := s.sf.Do("jwks", func() (any, error) {
		now := time.Now()
		s.mu.RLock()
		keys, fetchedAt, lastForced := s.keys, s.fetchedAt, s.lastForced
		s.mu.RUnlock()

		if !force && keys != nil && now.Sub(fetchedAt) < s.ttl {
			return keys, nil
		}
		if force && !lastForced.IsZero() && now.Sub(lastForced) < unknownKidCooldown {
			return keys, nil
		}

		// Detached from per-request short cancels? Respect caller ctx for timeout,
		// without holding s.mu across the network round-trip.
		fresh, err := s.fetch(ctx)
		if err != nil {
			return nil, err
		}

		s.mu.Lock()
		s.keys = fresh
		s.fetchedAt = time.Now()
		if force {
			s.lastForced = s.fetchedAt
		}
		s.mu.Unlock()
		return fresh, nil
	})
	if err != nil {
		return nil, err
	}
	return res.(map[string]cachedJWK), nil
}

func (s *keySet) fetch(ctx context.Context) (map[string]cachedJWK, error) {
	req, err := http.NewRequestWithContext(ctx, http.MethodGet, s.url, nil)
	if err != nil {
		return nil, fmt.Errorf("%w: %v", errKeySource, err)
	}
	resp, err := s.client.Do(req)
	if err != nil {
		return nil, fmt.Errorf("%w: %v", errKeySource, err)
	}
	defer func() { _ = resp.Body.Close() }()
	if resp.StatusCode != http.StatusOK {
		return nil, fmt.Errorf("%w: status %d", errKeySource, resp.StatusCode)
	}
	body, err := io.ReadAll(io.LimitReader(resp.Body, maxJWKSBytes))
	if err != nil {
		return nil, fmt.Errorf("%w: %v", errKeySource, err)
	}

	var doc struct {
		Keys []jwk `json:"keys"`
	}
	if err := jsonx.Unmarshal(body, &doc); err != nil {
		return nil, fmt.Errorf("%w: decode: %v", errKeySource, err)
	}

	out := make(map[string]cachedJWK, len(doc.Keys))
	for _, k := range doc.Keys {
		if k.Use != "" && k.Use != "sig" {
			continue
		}
		pub, err := k.publicKey()
		if err != nil {
			continue
		}
		if _, exists := out[k.Kid]; !exists {
			out[k.Kid] = cachedJWK{use: k.Use, alg: k.Alg, pub: pub}
		}
	}
	return out, nil
}

func lookupKey(keys map[string]cachedJWK, kid string) (cachedJWK, bool) {
	if kid != "" {
		k, ok := keys[kid]
		return k, ok
	}
	if len(keys) == 1 {
		for _, k := range keys {
			return k, true
		}
	}
	k, ok := keys[""]
	return k, ok
}

func matchEntry(entry cachedJWK, alg string) (any, error) {
	if entry.use != "" && entry.use != "sig" {
		return nil, errors.New("auth: key not permitted for signing")
	}
	if entry.alg != "" && alg != "" && entry.alg != alg {
		return nil, errors.New("auth: token alg mismatches jwk alg")
	}
	return entry.pub, nil
}

type jwk struct {
	Kty string `json:"kty"`
	Kid string `json:"kid"`
	Use string `json:"use"`
	Alg string `json:"alg"`
	N   string `json:"n"`
	E   string `json:"e"`
	Crv string `json:"crv"`
	X   string `json:"x"`
	Y   string `json:"y"`
}

func (k jwk) publicKey() (any, error) {
	switch k.Kty {
	case "RSA":
		nb, err := decodeB64(k.N)
		if err != nil {
			return nil, err
		}
		eb, err := decodeB64(k.E)
		if err != nil {
			return nil, err
		}
		n := new(big.Int).SetBytes(nb)
		e := int(new(big.Int).SetBytes(eb).Int64())
		if n.BitLen() < 2048 || e <= 1 {
			return nil, errors.New("auth: weak or invalid RSA JWK")
		}
		return &rsa.PublicKey{N: n, E: e}, nil

	case "EC":
		curve, ecdhCurve, err := namedCurve(k.Crv)
		if err != nil {
			return nil, err
		}
		xb, err := decodeB64(k.X)
		if err != nil {
			return nil, err
		}
		yb, err := decodeB64(k.Y)
		if err != nil {
			return nil, err
		}
		coordLen := (curve.Params().BitSize + 7) / 8
		if len(xb) > coordLen || len(yb) > coordLen {
			return nil, errors.New("auth: EC coordinate too long")
		}
		uncompressed := make([]byte, 1+2*coordLen)
		uncompressed[0] = 0x04
		copy(uncompressed[1+coordLen-len(xb):1+coordLen], xb)
		copy(uncompressed[1+2*coordLen-len(yb):], yb)

		if _, err := ecdhCurve.NewPublicKey(uncompressed); err != nil {
			return nil, err
		}
		return &ecdsa.PublicKey{
			Curve: curve,
			X:     new(big.Int).SetBytes(uncompressed[1 : 1+coordLen]),
			Y:     new(big.Int).SetBytes(uncompressed[1+coordLen:]),
		}, nil

	default:
		return nil, fmt.Errorf("unsupported jwk kty %q", k.Kty)
	}
}

func namedCurve(crv string) (elliptic.Curve, ecdh.Curve, error) {
	switch crv {
	case "P-256":
		return elliptic.P256(), ecdh.P256(), nil
	case "P-384":
		return elliptic.P384(), ecdh.P384(), nil
	case "P-521":
		return elliptic.P521(), ecdh.P521(), nil
	default:
		return nil, nil, fmt.Errorf("unsupported EC curve %q", crv)
	}
}

func decodeB64(s string) ([]byte, error) {
	b, err := base64.RawURLEncoding.DecodeString(s)
	if err != nil || len(b) == 0 {
		return nil, errors.New("invalid base64url JWK parameter")
	}
	return b, nil
}
