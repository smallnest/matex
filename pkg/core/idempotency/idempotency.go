// Package idempotency deduplicates non-idempotent HTTP mutations using an
// Idempotency-Key header scoped by method, route path, and caller principal.
package idempotency

import (
	"context"
	"errors"
	"net/http"
	"slices"
	"sync"
	"time"

	"github.com/smallnest/matex/pkg/core/auth"
	"github.com/smallnest/matex/pkg/core/errs"
	"github.com/smallnest/matex/pkg/core/httpx"
	"github.com/smallnest/matex/pkg/core/id"
	"github.com/smallnest/matex/pkg/core/jsonx"
	"github.com/smallnest/matex/pkg/core/obs"
	"github.com/smallnest/matex/pkg/core/redis"
)

const (
	CodeInProgress    = 40902
	CodeCorrupt       = 50002
	defaultMaxEntries = 100_000
	evictBatchSize    = 32
)

// Config configures idempotency deduplication.
type Config struct {
	Header     string
	TTL        time.Duration
	Prefix     string
	Methods    []string
	MaxEntries int
	// Scope optionally overrides the caller identity discriminator in keys
	// (defaults to the authenticated auth.Principal.Subject when present).
	Scope func(context.Context, *http.Request) string
}

func (c Config) withDefaults() Config {
	if c.Header == "" {
		c.Header = "Idempotency-Key"
	}
	if c.TTL <= 0 {
		c.TTL = 24 * time.Hour
	}
	if c.Prefix == "" {
		c.Prefix = "idem:"
	}
	if c.Methods == nil {
		c.Methods = []string{http.MethodPost, http.MethodPatch, http.MethodDelete}
	}
	return c
}

func (c Config) covers(method string) bool { return slices.Contains(c.Methods, method) }

// Outcome is the stored response of a completed idempotent execution.
type Outcome struct {
	Failed     bool        `json:"failed,omitzero"`
	Kind       int         `json:"kind,omitzero"`
	Code       int         `json:"code,omitzero"`
	Msg        string      `json:"msg,omitzero"`
	ErrDetails jsonx.Value `json:"err_details,omitzero"`
	Data       jsonx.Value `json:"data,omitzero"`
}

// Store persists in-flight locks and finished outcomes.
type Store interface {
	Begin(ctx context.Context, key string, ttl time.Duration) (bool, error)
	Load(ctx context.Context, key string) (Outcome, bool, error)
	Finish(ctx context.Context, key string, outcome *Outcome, ttl time.Duration) error
}

type ownerKey struct{}

func withOwnerToken(ctx context.Context, tok string) context.Context {
	return context.WithValue(ctx, ownerKey{}, tok)
}

func ownerTokenFrom(ctx context.Context) string {
	if ctx == nil {
		return ""
	}
	tok, _ := ctx.Value(ownerKey{}).(string)
	return tok
}

// Middleware deduplicates matching requests using store.
func Middleware(store Store, cfg Config) httpx.Middleware {
	cfg = cfg.withDefaults()
	return func(next httpx.HandlerFunc) httpx.HandlerFunc {
		return func(ctx context.Context, r *http.Request) (any, error) {
			raw := r.Header.Get(cfg.Header)
			if raw == "" || !cfg.covers(r.Method) {
				return next(ctx, r)
			}

			scope := ""
			if cfg.Scope != nil {
				scope = cfg.Scope(ctx, r)
			} else if p, ok := auth.FromContext(ctx); ok && p.Subject != "" {
				scope = p.Subject
			}
			key := cfg.Prefix + r.Method + ":" + r.URL.Path + ":" + scope + ":" + raw

			ownCtx := withOwnerToken(ctx, id.NewCompact())
			claimed, err := store.Begin(ownCtx, key, cfg.TTL)
			if err != nil {
				obs.Warn(ctx, "idempotency store unavailable; running unguarded", "err", err)
				return next(ctx, r)
			}
			if !claimed {
				return replay(ctx, store, key, cfg.Header)
			}

			var outcome *Outcome
			completed := false
			defer func() {
				// Always release or finalize without inheriting caller cancel,
				// preventing panics or disconnects from pinning 409 locks for 24h.
				finCtx, cancel := context.WithTimeout(context.WithoutCancel(ownCtx), 5*time.Second)
				defer cancel()
				var toStore *Outcome
				if completed {
					toStore = outcome
				}
				if ferr := store.Finish(finCtx, key, toStore, cfg.TTL); ferr != nil {
					obs.Warn(finCtx, "storing idempotent outcome failed", "err", ferr)
				}
			}()

			data, err := next(ctx, r)
			if !errors.Is(err, context.DeadlineExceeded) && !errors.Is(err, context.Canceled) {
				outcome = classify(data, err)
			}
			completed = true
			return data, err
		}
	}
}

func replay(ctx context.Context, store Store, key, header string) (any, error) {
	outcome, found, err := store.Load(ctx, key)
	if err != nil {
		obs.Error(ctx, "idempotency store failed on read", "err", err)
		return nil, errs.Internal(CodeCorrupt, "idempotency state is unavailable")
	}
	if !found {
		return nil, errs.Conflict(CodeInProgress, "a request with this %s is still in progress", header)
	}
	return outcome.value()
}

func (o Outcome) value() (any, error) {
	if o.Failed {
		e := errs.New(errs.Kind(o.Kind), o.Code, o.Msg)
		if len(o.ErrDetails) > 0 {
			var details any
			if err := jsonx.Unmarshal(o.ErrDetails, &details); err == nil {
				e = errs.WithDetails(e, details)
			}
		}
		return nil, e
	}
	if len(o.Data) == 0 {
		return nil, nil
	}
	if !o.Data.IsValid() {
		return nil, errs.Internal(CodeCorrupt, "stored idempotent result is corrupt")
	}
	return o.Data, nil
}

func classify(data any, err error) *Outcome {
	if err != nil {
		if errs.IsServerError(err) {
			return nil
		}
		status, code, msg := errs.Status(err)
		_ = status
		o := &Outcome{Failed: true, Kind: int(errs.KindOf(err)), Code: code, Msg: msg}
		if details, ok := errs.DetailsOf(err); ok {
			if b, mErr := jsonx.Marshal(details); mErr == nil {
				o.ErrDetails = b
			}
		}
		return o
	}
	if data == nil {
		return &Outcome{}
	}
	b, mErr := jsonx.Marshal(data)
	if mErr != nil {
		return nil
	}
	if string(b) == "null" {
		return &Outcome{}
	}
	return &Outcome{Data: jsonx.Value(b)}
}

// ---------------------------------------------------------------- memory store

type entry struct {
	outcome Outcome
	owner   string
	done    bool
	expires time.Time
	seq     uint64
}

type memoryRef struct {
	key string
	seq uint64
}

// Memory is an in-process idempotency store. In-flight locks are never evicted;
// completed outcomes are capped at maxEntries and evicted in FIFO order.
type Memory struct {
	now        func() time.Time
	maxEntries int

	mu        sync.Mutex
	items     map[string]entry
	allOrder  []memoryRef
	allHead   int
	doneOrder []memoryRef
	doneHead  int
	seq       uint64
}

// NewMemory creates a bounded in-process idempotency store.
func NewMemory() *Memory {
	return NewMemoryWithLimit(defaultMaxEntries)
}

// NewMemoryWithLimit creates a Memory store capped at maxEntries entries.
func NewMemoryWithLimit(maxEntries int) *Memory {
	if maxEntries <= 0 {
		maxEntries = defaultMaxEntries
	}
	return &Memory{
		now:        time.Now,
		maxEntries: maxEntries,
		items:      make(map[string]entry),
	}
}

func (m *Memory) Begin(ctx context.Context, key string, ttl time.Duration) (bool, error) {
	now := m.now()
	owner := ownerTokenFrom(ctx)
	m.mu.Lock()
	defer m.mu.Unlock()

	m.evictExpiredStepLocked(now)
	if e, ok := m.items[key]; ok {
		if now.Before(e.expires) {
			return false, nil
		}
		delete(m.items, key)
	}
	for len(m.items) >= m.maxEntries {
		if m.evictOneDoneLocked() {
			continue
		}
		if m.evictExpiredStepLocked(now) {
			continue
		}
		break
	}
	m.seq++
	m.items[key] = entry{owner: owner, expires: now.Add(ttl), seq: m.seq}
	m.allOrder = append(m.allOrder, memoryRef{key: key, seq: m.seq})
	return true, nil
}

func (m *Memory) Load(_ context.Context, key string) (Outcome, bool, error) {
	now := m.now()
	m.mu.Lock()
	defer m.mu.Unlock()
	e, ok := m.items[key]
	if !ok || !e.done || !now.Before(e.expires) {
		return Outcome{}, false, nil
	}
	return e.outcome, true, nil
}

func (m *Memory) Finish(ctx context.Context, key string, outcome *Outcome, ttl time.Duration) error {
	now := m.now()
	owner := ownerTokenFrom(ctx)
	m.mu.Lock()
	defer m.mu.Unlock()

	e, ok := m.items[key]
	if !ok {
		return nil
	}
	if !now.Before(e.expires) {
		delete(m.items, key)
		return nil
	}
	if owner != "" && e.owner != "" && e.owner != owner {
		return nil
	}
	if outcome == nil {
		delete(m.items, key)
		return nil
	}
	wasDone := e.done
	e.outcome = *outcome
	e.owner = owner
	e.done = true
	e.expires = now.Add(ttl)
	m.items[key] = e
	if !wasDone {
		m.doneOrder = append(m.doneOrder, memoryRef{key: key, seq: e.seq})
	}
	m.enforceLimitLocked()
	return nil
}

func (m *Memory) Len() int {
	m.mu.Lock()
	defer m.mu.Unlock()
	return len(m.items)
}

func (m *Memory) evictExpiredStepLocked(now time.Time) bool {
	removed := false
	checked := 0
	for m.allHead < len(m.allOrder) && checked < evictBatchSize {
		ref := m.allOrder[m.allHead]
		checked++
		e, ok := m.items[ref.key]
		if !ok || e.seq != ref.seq {
			m.allHead++
			continue
		}
		if !now.Before(e.expires) {
			delete(m.items, ref.key)
			m.allHead++
			removed = true
			continue
		}
		break
	}
	m.compactAllOrderLocked()
	return removed
}

func (m *Memory) evictOneDoneLocked() bool {
	for m.doneHead < len(m.doneOrder) {
		ref := m.doneOrder[m.doneHead]
		m.doneHead++
		e, ok := m.items[ref.key]
		if !ok || e.seq != ref.seq || !e.done {
			continue
		}
		delete(m.items, ref.key)
		m.compactDoneOrderLocked()
		return true
	}
	m.compactDoneOrderLocked()
	return false
}

func (m *Memory) enforceLimitLocked() {
	for len(m.items) > m.maxEntries && m.evictOneDoneLocked() {
	}
}

func (m *Memory) compactAllOrderLocked() {
	if m.allHead > 1024 && m.allHead*2 >= len(m.allOrder) {
		rem := copy(m.allOrder, m.allOrder[m.allHead:])
		clear(m.allOrder[rem:])
		m.allOrder = m.allOrder[:rem]
		m.allHead = 0
	}
}

func (m *Memory) compactDoneOrderLocked() {
	if m.doneHead > 1024 && m.doneHead*2 >= len(m.doneOrder) {
		rem := copy(m.doneOrder, m.doneOrder[m.doneHead:])
		clear(m.doneOrder[rem:])
		m.doneOrder = m.doneOrder[:rem]
		m.doneHead = 0
	}
}

// ---------------------------------------------------------------- redis store

// Redis stores idempotency outcomes in Redis across all instances.
type Redis struct {
	client *redis.Client
}

// NewRedis creates a Redis-backed idempotency store.
func NewRedis(client *redis.Client) *Redis {
	if client == nil {
		panic("idempotency: redis client is nil")
	}
	return &Redis{client: client}
}

type record struct {
	Done    bool     `json:"done"`
	Owner   string   `json:"owner,omitempty"`
	Outcome *Outcome `json:"outcome,omitempty"`
}

func (r *Redis) Begin(ctx context.Context, key string, ttl time.Duration) (bool, error) {
	payload, err := jsonx.Marshal(record{Done: false, Owner: ownerTokenFrom(ctx)})
	if err != nil {
		return false, err
	}
	return r.client.Cmdable().SetNX(ctx, key, payload, ttl).Result()
}

func (r *Redis) Load(ctx context.Context, key string) (Outcome, bool, error) {
	b, err := r.client.Cmdable().Get(ctx, key).Bytes()
	if err != nil {
		if redis.IsNotFound(err) {
			return Outcome{}, false, nil
		}
		return Outcome{}, false, err
	}
	var rec record
	if err := jsonx.Unmarshal(b, &rec); err != nil {
		return Outcome{}, false, err
	}
	if !rec.Done || rec.Outcome == nil {
		return Outcome{}, false, nil
	}
	return *rec.Outcome, true, nil
}

var finishRedisScript = redis.NewScript(`
local cur = redis.call("GET", KEYS[1])
if not cur then
	if ARGV[2] == "" then
		return 1
	end
	redis.call("SET", KEYS[1], ARGV[2], "PX", ARGV[3])
	return 1
end
if ARGV[1] ~= "" then
	local ok, decoded = pcall(cjson.decode, cur)
	if ok and decoded["owner"] and decoded["owner"] ~= "" and decoded["owner"] ~= ARGV[1] then
		return 0
	end
end
if ARGV[2] == "" then
	redis.call("DEL", KEYS[1])
else
	redis.call("SET", KEYS[1], ARGV[2], "PX", ARGV[3])
end
return 1`)

func (r *Redis) Finish(ctx context.Context, key string, outcome *Outcome, ttl time.Duration) error {
	owner := ownerTokenFrom(ctx)
	var valStr string
	if outcome != nil {
		b, err := jsonx.Marshal(record{Done: true, Owner: owner, Outcome: outcome})
		if err != nil {
			return err
		}
		valStr = string(b)
	}
	ms := max(ttl.Milliseconds(), 1)
	if owner == "" && outcome == nil {
		return r.client.Del(ctx, key)
	}
	if owner == "" && outcome != nil {
		return r.client.Cmdable().Set(ctx, key, valStr, ttl).Err()
	}
	_, err := finishRedisScript.RunInt(ctx, r.client, []string{key}, owner, valStr, ms)
	return err
}
