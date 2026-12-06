package config

import (
	"fmt"
	"maps"
	"strings"
	"unicode/utf8"
)

// RemoteYAML parses a YAML document from a config center, removes the
// service's own section (which belongs to Service.OnServiceConfigChange),
// and reports unknown keys against fw (pass nil to skip checking).
func RemoteYAML(body []byte, svcName string, fw any) (map[string]any, []string, error) {
	raw, err := parseRaw(body)
	if err != nil {
		return nil, nil, err
	}
	if svcName != "" {
		delete(raw, strings.ToLower(svcName))
	}
	var unknown []string
	if fw != nil {
		unknown = UnknownKeys(raw, fw)
	}
	return raw, unknown, nil
}

// Extract extracts a single service's configuration map from a remote document.
// Supported shapes:
//  1. YAML containing the section name as a top-level key;
//  2. YAML whose top-level keys directly belong to the section (rejects full framework YAML);
//  3. key=value properties, either prefixed with "<section>." or unprefixed.
func Extract(body, section string) (map[string]any, error) {
	if strings.TrimSpace(body) == "" {
		return nil, fmt.Errorf("config: empty remote config for section %q", section)
	}
	secKey := strings.ToLower(section)

	if km, ok := parseKeyValue(body); ok {
		if err := checkBinary(section, km); err != nil {
			return nil, err
		}
		return extractFlat(km, secKey), nil
	}

	raw, err := parseRaw([]byte(body))
	if err != nil {
		return nil, err
	}
	if sub, ok := raw[secKey].(map[string]any); ok {
		return sub, nil
	}
	if looksLikeFrameworkFile(raw) {
		return nil, fmt.Errorf("config: remote config for section %q looks like a whole framework file", section)
	}
	return raw, nil
}

func looksLikeFrameworkFile(raw map[string]any) bool {
	for _, k := range []string{"remote", "nacos"} {
		if _, ok := raw[k]; ok {
			return true
		}
	}
	_, hasHTTP := raw["http"]
	_, hasLog := raw["log"]
	return hasHTTP && hasLog
}

func checkBinary(section string, km map[string]string) error {
	if _, a := km["dataid"]; a {
		if _, b := km["group"]; b {
			if _, c := km["content"]; c {
				return fmt.Errorf("config: remote config for section %q looks like a binary payload; set type to yaml or text", section)
			}
		}
	}
	return nil
}

func extractFlat(km map[string]string, section string) map[string]any {
	prefix := section + "."
	hasPrefixed := false
	for k := range km {
		if strings.HasPrefix(k, prefix) {
			hasPrefixed = true
			break
		}
	}
	out := make(map[string]any)
	for k, v := range km {
		var rel string
		switch {
		case hasPrefixed && strings.HasPrefix(k, prefix):
			rel = strings.TrimPrefix(k, prefix)
		case !hasPrefixed:
			rel = k
		default:
			continue
		}
		setNested(out, strings.Split(rel, "."), v)
	}
	return out
}

func setNested(dst map[string]any, parts []string, val string) {
	cur := dst
	for i := 0; i < len(parts)-1; i++ {
		sub, ok := cur[parts[i]].(map[string]any)
		if !ok {
			sub = make(map[string]any)
			cur[parts[i]] = sub
		}
		cur = sub
	}
	cur[parts[len(parts)-1]] = expandEnv(val)
}

func parseKeyValue(body string) (map[string]string, bool) {
	lines := strings.Split(body, "\n")
	out := make(map[string]string)
	for _, line := range lines {
		s := strings.TrimSpace(line)
		if s == "" || strings.HasPrefix(s, "#") || strings.HasPrefix(s, "!") {
			continue
		}
		k, v, ok := strings.Cut(s, "=")
		if !ok {
			return nil, false
		}
		key := strings.ToLower(strings.TrimSpace(k))
		if key == "" || strings.ContainsAny(key, " \t:") {
			return nil, false
		}
		out[key] = strings.TrimSpace(toUTF8(v))
	}
	return out, len(out) > 0
}

func toUTF8(s string) string {
	if utf8.ValidString(s) {
		return s
	}
	var b strings.Builder
	b.Grow(len(s) * 2)
	for i := 0; i < len(s); i++ {
		b.WriteRune(rune(s[i]))
	}
	return b.String()
}

// Merge returns a deep overlay copy of dst with src's values taking precedence.
// Neither dst nor src is modified.
func Merge(dst, src map[string]any) map[string]any {
	out := make(map[string]any, len(dst)+len(src))
	maps.Copy(out, cloneMap(dst))
	for k, sv := range src {
		if sm, ok := sv.(map[string]any); ok {
			if dm, ok := out[k].(map[string]any); ok {
				out[k] = Merge(dm, sm)
				continue
			}
		}
		out[k] = cloneValue(sv)
	}
	return out
}

func cloneMap(m map[string]any) map[string]any {
	if m == nil {
		return nil
	}
	out := make(map[string]any, len(m))
	for k, v := range m {
		out[k] = cloneValue(v)
	}
	return out
}

func cloneValue(v any) any {
	switch x := v.(type) {
	case map[string]any:
		return cloneMap(x)
	case []any:
		out := make([]any, len(x))
		for i, item := range x {
			out[i] = cloneValue(item)
		}
		return out
	default:
		return v
	}
}
