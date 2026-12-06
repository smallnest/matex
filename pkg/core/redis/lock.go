// Distributed locking: mutually exclusive per-acquisition locks with FIFO fairness,
// explicit Reenter, Cluster-safe {key} hash tags, watchdog renewal, and one-shot TryLock.
package redis

import (
	"context"
	"errors"
	"fmt"
	"strconv"
	"sync"
	"time"
)

const (
	DefaultLockTTL      = 30 * time.Second
	defaultPollInterval = 50 * time.Millisecond
)

var (
	ErrLockBusy = errors.New("redis: lock busy (wait timeout elapsed)")
	ErrLockLost = errors.New("redis: lock lost (lease lapsed)")
)

// Locker represents a uniquely owned distributed lock acquisition.
// Each Client.Lock call issues a distinct owner token so concurrent goroutines
// on the same Client remain mutually exclusive; call Locker.Reenter for nesting.
type Locker struct {
	c     *Client
	key   string
	sk    string // "lock:{" + key + "}"
	skq   string // "lock:{" + key + "}:queue"
	token string

	mu        sync.Mutex
	held      int
	ttl       time.Duration
	watchStop chan struct{}
	lost      chan struct{}
	lostOnce  sync.Once
}

func storageKey(key string) string { return "lock:{" + key + "}" }

type lockOption func(*lockParams)

type lockParams struct {
	ttl          time.Duration
	wait         time.Duration
	pollInterval time.Duration
	watchdog     time.Duration
}

func WithLockTTL(d time.Duration) lockOption     { return func(p *lockParams) { p.ttl = d } }
func WithWaitTimeout(d time.Duration) lockOption { return func(p *lockParams) { p.wait = d } }
func WithPollInterval(d time.Duration) lockOption {
	return func(p *lockParams) { p.pollInterval = d }
}
func WithWatchdog(interval time.Duration) lockOption {
	return func(p *lockParams) { p.watchdog = interval }
}

// Lock acquires a mutually exclusive FIFO-fair distributed lock for key.
func (c *Client) Lock(ctx context.Context, key string, opts ...lockOption) (*Locker, error) {
	p := lockParams{ttl: DefaultLockTTL, pollInterval: defaultPollInterval}
	for _, o := range opts {
		o(&p)
	}
	if p.ttl <= 0 {
		p.ttl = DefaultLockTTL
	}
	if p.pollInterval <= 0 {
		p.pollInterval = defaultPollInterval
	}

	sk := storageKey(key)
	l := &Locker{
		c:     c,
		key:   key,
		sk:    sk,
		skq:   sk + ":queue",
		token: randomToken(),
		ttl:   p.ttl,
		lost:  make(chan struct{}),
	}
	if err := l.acquirePolling(ctx, p); err != nil {
		return nil, err
	}
	if p.watchdog > 0 {
		l.startWatchdog(p.watchdog)
	}
	return l, nil
}

// Reenter acquires an additional nesting level on an already-held *Locker.
// Each successful Reenter must be paired with a Release call.
func (l *Locker) Reenter(ctx context.Context) error {
	l.mu.Lock()
	if l.held <= 0 {
		l.mu.Unlock()
		return errors.New("redis: lock " + l.key + ": cannot reenter an unheld lock")
	}
	ttlMs := strconv.FormatInt(max(l.ttl.Milliseconds(), 1), 10)
	l.mu.Unlock()

	n, err := reenterScript.RunInt(ctx, l.c, []string{l.sk}, l.token, ttlMs)
	if err != nil {
		return fmt.Errorf("redis: lock %s reenter: %w", l.key, err)
	}
	if n != 1 {
		l.markLost()
		return ErrLockLost
	}

	l.mu.Lock()
	l.held++
	l.mu.Unlock()
	return nil
}

// TryLock attempts one non-blocking acquisition via native SetNX and a token-checked release.
func (c *Client) TryLock(ctx context.Context, key string, ttl time.Duration) (release func(context.Context) error, ok bool, err error) {
	token := randomToken()
	acquired, err := c.c.SetNX(ctx, key, token, ttl).Result()
	if err != nil {
		return nil, false, fmt.Errorf("redis: lock %s: %w", key, err)
	}
	if !acquired {
		return nil, false, nil
	}
	return func(ctx context.Context) error {
		if _, err := tryReleaseScript.RunInt(ctx, c, []string{key}, token); err != nil {
			return fmt.Errorf("redis: release %s: %w", key, err)
		}
		return nil
	}, true, nil
}

var tryReleaseScript = NewScript(`
if redis.call("get", KEYS[1]) == ARGV[1] then
	return redis.call("del", KEYS[1])
end
return 0
`)

var reenterScript = NewScript(`
local v = redis.call("get", KEYS[1])
if not v then return 0 end
local token = string.match(v, "^(.-)\n")
if token ~= ARGV[1] then return 0 end
local n = (tonumber(string.match(v, "\n(%d+)$")) or 0) + 1
redis.call("set", KEYS[1], ARGV[1] .. "\n" .. n, "PX", ARGV[2])
return 1
`)

// acquireOrWaitScript handles fresh acquisition, FIFO head takeover, or ticket enqueue in 1 RTT.
// KEYS: {lock, queue}, ARGV: {token, ticket, ttlMs}. Returns 1 if acquired, 0 if queued/waiting.
var acquireOrWaitScript = NewScript(`
local v = redis.call("get", KEYS[1])
if not v then
	local q = redis.call("get", KEYS[2])
	if not q or q == "" then
		redis.call("set", KEYS[1], ARGV[1] .. "\n1", "PX", ARGV[3])
		return 1
	end
	local head = string.match(q, "^([^,]*)")
	if head == ARGV[2] then
		local rest = string.match(q, "^[^,]*,?(.*)$")
		if rest ~= "" then
			redis.call("set", KEYS[2], rest, "PX", ARGV[3])
		else
			redis.call("del", KEYS[2])
		end
		redis.call("set", KEYS[1], ARGV[1] .. "\n1", "PX", ARGV[3])
		return 1
	end
end
local q = redis.call("get", KEYS[2])
if q and string.find("," .. q .. ",", "," .. ARGV[2] .. ",", 1, true) then
	return 0
end
if q and q ~= "" then q = q .. "," .. ARGV[2] else q = ARGV[2] end
redis.call("set", KEYS[2], q, "PX", ARGV[3])
return 0
`)

var releaseScript = NewScript(`
local v = redis.call("get", KEYS[1])
if not v then return 0 end
local token = string.match(v, "^(.-)\n")
if token ~= ARGV[1] then return 0 end
local n = (tonumber(string.match(v, "\n(%d+)$")) or 1) - 1
if n > 0 then
	redis.call("set", KEYS[1], ARGV[1] .. "\n" .. n, "PX", ARGV[2])
	return 1
end
redis.call("del", KEYS[1])
return 0
`)

var renewScript = NewScript(`
local v = redis.call("get", KEYS[1])
if not v then return 0 end
local token = string.match(v, "^(.-)\n")
if token ~= ARGV[1] then return 0 end
redis.call("pexpire", KEYS[1], ARGV[2])
if redis.call("exists", KEYS[2]) == 1 then
	redis.call("pexpire", KEYS[2], ARGV[2])
end
return 1
`)

var departScript = NewScript(`
local q = redis.call("get", KEYS[1])
if not q then return 0 end
local out = {}
local removed = false
for s in string.gmatch(q, "[^,]+") do
	if s == ARGV[1] then removed = true else out[#out + 1] = s end
end
if not removed then return 0 end
if #out == 0 then
	redis.call("del", KEYS[1])
else
	redis.call("set", KEYS[1], table.concat(out, ","), "KEEPTTL")
end
return 1
`)

func (l *Locker) acquirePolling(ctx context.Context, p lockParams) error {
	ticket := l.token + "|" + strconv.FormatUint(randomToken64(), 36)
	ttlMs := strconv.FormatInt(max(p.ttl.Milliseconds(), 1), 10)

	var deadline time.Time
	if p.wait > 0 {
		deadline = time.Now().Add(p.wait)
	}

	var timer *time.Timer
	defer func() {
		if timer != nil {
			timer.Stop()
		}
	}()

	for {
		n, err := acquireOrWaitScript.RunInt(ctx, l.c, []string{l.sk, l.skq}, l.token, ticket, ttlMs)
		if err != nil {
			_, _ = departScript.RunInt(context.WithoutCancel(ctx), l.c, []string{l.skq}, ticket)
			return fmt.Errorf("redis: lock %s: %w", l.key, err)
		}
		if n == 1 {
			l.mu.Lock()
			l.held = 1
			l.mu.Unlock()
			return nil
		}

		if !deadline.IsZero() && !time.Now().Before(deadline) {
			_, _ = departScript.RunInt(context.WithoutCancel(ctx), l.c, []string{l.skq}, ticket)
			return ErrLockBusy
		}
		if ctx.Err() != nil {
			_, _ = departScript.RunInt(context.WithoutCancel(ctx), l.c, []string{l.skq}, ticket)
			return ctx.Err()
		}

		wait := p.pollInterval
		if !deadline.IsZero() {
			if left := time.Until(deadline); left < wait {
				wait = left
			}
		}
		if wait < time.Millisecond {
			wait = time.Millisecond
		}

		if timer == nil {
			timer = time.NewTimer(wait)
		} else {
			if !timer.Stop() {
				select {
				case <-timer.C:
				default:
				}
			}
			timer.Reset(wait)
		}

		select {
		case <-ctx.Done():
			_, _ = departScript.RunInt(context.WithoutCancel(ctx), l.c, []string{l.skq}, ticket)
			return ctx.Err()
		case <-timer.C:
		}
	}
}

// Release decrements one nesting level (stopping the watchdog first on final release).
func (l *Locker) Release(ctx context.Context) error {
	l.mu.Lock()
	if l.held <= 0 {
		l.mu.Unlock()
		return errors.New("redis: lock " + l.key + ": release without hold")
	}
	l.held--
	outer := l.held == 0
	ttl := l.ttl
	l.mu.Unlock()

	// Stop the watchdog BEFORE releasing in Redis so an in-flight renewal tick
	// never mistakes an intentional DEL for a lost lease.
	if outer {
		l.stopWatchdog()
	}

	_, err := releaseScript.RunInt(ctx, l.c, []string{l.sk}, l.token, strconv.FormatInt(max(ttl.Milliseconds(), 1), 10))
	if err != nil {
		return fmt.Errorf("redis: unlock %s: %w", l.key, err)
	}
	return nil
}

// Renew manually extends the lease TTL (returns ErrLockLost if lease expired/stolen).
func (l *Locker) Renew(ctx context.Context) error {
	l.mu.Lock()
	ttl := l.ttl
	l.mu.Unlock()

	n, err := renewScript.RunInt(ctx, l.c, []string{l.sk, l.skq}, l.token, strconv.FormatInt(max(ttl.Milliseconds(), 1), 10))
	if err != nil {
		return fmt.Errorf("redis: renew %s: %w", l.key, err)
	}
	if n != 1 {
		l.markLost()
		return ErrLockLost
	}
	return nil
}

// Held returns the current nesting depth held by this Locker.
func (l *Locker) Held() int {
	l.mu.Lock()
	defer l.mu.Unlock()
	return l.held
}

// Lost closes if the lease is lost before final Release.
func (l *Locker) Lost() <-chan struct{} { return l.lost }

func (l *Locker) startWatchdog(watchdog time.Duration) {
	interval := max(watchdog/3, time.Millisecond)
	l.mu.Lock()
	if l.watchStop != nil {
		l.mu.Unlock()
		return
	}
	stop := make(chan struct{})
	l.watchStop = stop
	l.mu.Unlock()

	go func() {
		t := time.NewTicker(interval)
		defer t.Stop()
		for {
			select {
			case <-stop:
				return
			case <-t.C:
				if !l.renewTick(stop) {
					return
				}
			}
		}
	}()
}

func (l *Locker) stopWatchdog() {
	l.mu.Lock()
	stop := l.watchStop
	l.watchStop = nil
	l.mu.Unlock()
	if stop != nil {
		close(stop)
	}
}

func (l *Locker) renewTick(stop <-chan struct{}) bool {
	l.mu.Lock()
	ttl := l.ttl
	held := l.held > 0
	stopped := l.watchStop != stop
	l.mu.Unlock()
	if !held || stopped || ttl <= 0 {
		return false
	}

	n, err := renewScript.RunInt(context.Background(), l.c, []string{l.sk, l.skq}, l.token, strconv.FormatInt(max(ttl.Milliseconds(), 1), 10))
	if err != nil {
		return true
	}
	if n != 1 {
		l.mu.Lock()
		stillHeld := l.held > 0 && l.watchStop == stop
		l.mu.Unlock()
		if stillHeld {
			l.markLost()
		}
		return false
	}
	return true
}

func (l *Locker) markLost() {
	l.lostOnce.Do(func() { close(l.lost) })
}
