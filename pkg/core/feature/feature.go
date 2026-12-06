// Package feature provides process-wide boolean feature flags evaluated via
// lock-free immutable atomic snapshots.
//
// Resolution priority (highest to lowest):
//  1. runtime: feature.Set(name, on)
//  2. env:     FEATURE_<NAME> (evaluated live per lookup so tests / exec overrides work)
//  3. config:  feature.Configure(...) from config.yaml
//  4. default: Flag{Name, Default} registered via Register or passed inline
package feature

import (
	"errors"
	"maps"
	"os"
	"strings"
	"sync"
	"sync/atomic"
)

// Flag declares a feature flag with a fallback Default.
type Flag struct {
	Name    string
	Default bool
}

type snapshot struct {
	flags   map[string]bool
	runtime map[string]bool
	config  map[string]bool
	envKeys map[string]string
}

var (
	writeMu sync.Mutex
	snapPtr atomic.Pointer[snapshot]
)

func init() {
	snapPtr.Store(&snapshot{
		flags:   map[string]bool{},
		runtime: map[string]bool{},
		config:  map[string]bool{},
		envKeys: map[string]string{},
	})
}

func cloneMap(m map[string]bool) map[string]bool {
	out := make(map[string]bool, len(m))
	maps.Copy(out, m)
	return out
}

func cloneStrings(m map[string]string) map[string]string {
	out := make(map[string]string, len(m))
	maps.Copy(out, m)
	return out
}

// Register declares flags and their defaults (case-insensitive), keeping overrides.
func Register(fs ...Flag) {
	writeMu.Lock()
	defer writeMu.Unlock()

	cur := snapPtr.Load()
	next := &snapshot{
		flags:   cloneMap(cur.flags),
		runtime: cur.runtime,
		config:  cur.config,
		envKeys: cloneStrings(cur.envKeys),
	}
	for _, f := range fs {
		k := strings.ToLower(f.Name)
		next.flags[k] = f.Default
		if _, ok := next.envKeys[k]; !ok {
			next.envKeys[k] = envName(k)
		}
	}
	snapPtr.Store(next)
}

// Set overrides a flag at runtime (highest precedence).
func Set(name string, on bool) {
	writeMu.Lock()
	defer writeMu.Unlock()

	k := strings.ToLower(name)
	cur := snapPtr.Load()
	rt := cloneMap(cur.runtime)
	rt[k] = on
	envKeys := cur.envKeys
	if _, ok := envKeys[k]; !ok {
		envKeys = cloneStrings(envKeys)
		envKeys[k] = envName(k)
	}
	snapPtr.Store(&snapshot{
		flags:   cur.flags,
		runtime: rt,
		config:  cur.config,
		envKeys: envKeys,
	})
}

// Configure replaces the config-file layer (called at startup by verticle).
func Configure(values map[string]bool) {
	writeMu.Lock()
	defer writeMu.Unlock()

	cur := snapPtr.Load()
	cfg := make(map[string]bool, len(values))
	envKeys := cloneStrings(cur.envKeys)
	for raw, v := range values {
		k := strings.ToLower(raw)
		cfg[k] = v
		if _, ok := envKeys[k]; !ok {
			envKeys[k] = envName(k)
		}
	}
	snapPtr.Store(&snapshot{
		flags:   cur.flags,
		runtime: cur.runtime,
		config:  cfg,
		envKeys: envKeys,
	})
}

// Enabled reports whether the named flag is active (default false if unknown).
func Enabled(name string) bool {
	if on, ok := lookup(name); ok {
		return on
	}
	return false
}

// Enabled reports whether f is active, falling back to f.Default when unset.
func (f Flag) Enabled() bool {
	if on, ok := lookup(f.Name); ok {
		return on
	}
	return f.Default
}

func lookup(name string) (on, ok bool) {
	snap := snapPtr.Load()
	key := lowerFast(name)

	if v, has := snap.runtime[key]; has {
		return v, true
	}
	envKey, cached := snap.envKeys[key]
	if !cached {
		envKey = envName(key)
	}
	if v, has := os.LookupEnv(envKey); has {
		if b, err := parseBool(v); err == nil {
			return b, true
		}
	}
	if v, has := snap.config[key]; has {
		return v, true
	}
	v, has := snap.flags[key]
	return v, has
}

func lowerFast(s string) string {
	for i := 0; i < len(s); i++ {
		c := s[i]
		if c >= 'A' && c <= 'Z' {
			return strings.ToLower(s)
		}
		if c >= 0x80 {
			return strings.ToLower(s)
		}
	}
	return s
}

func envName(name string) string {
	var b strings.Builder
	b.Grow(len("FEATURE_") + len(name))
	b.WriteString("FEATURE_")
	for _, r := range strings.ToUpper(name) {
		if (r >= 'A' && r <= 'Z') || (r >= '0' && r <= '9') {
			b.WriteRune(r)
		} else {
			b.WriteByte('_')
		}
	}
	return b.String()
}

func parseBool(s string) (bool, error) {
	switch strings.ToLower(strings.TrimSpace(s)) {
	case "1", "true", "on", "yes", "y", "enabled":
		return true, nil
	case "0", "false", "off", "no", "n", "disabled":
		return false, nil
	}
	return false, errors.New("feature: value is not a boolean")
}

func reset() {
	writeMu.Lock()
	defer writeMu.Unlock()
	snapPtr.Store(&snapshot{
		flags:   map[string]bool{},
		runtime: map[string]bool{},
		config:  map[string]bool{},
		envKeys: map[string]string{},
	})
}
