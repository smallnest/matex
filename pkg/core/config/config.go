// Package config loads YAML configuration into tagged structs.
//
// Supported struct tags:
//   - json:"name"     key name (case-insensitive); json:"-" skips the field
//   - env:"VAR"       environment variable that overrides the YAML value
//   - default:"val"   fallback when neither env nor YAML provides a value
//   - optional:""     leave the zero value instead of failing when missing
//
// Unquoted ${VAR}, ${VAR:default}, and ${VAR:-default} placeholders are expanded
// on decoded string values after YAML parsing, preventing structural injection.
package config

import (
	"fmt"
	"os"
	"reflect"
	"regexp"
	"slices"
	"strconv"
	"strings"
	"time"

	"gopkg.in/yaml.v3"
)

var (
	durationType = reflect.TypeFor[time.Duration]()
	envRe        = regexp.MustCompile(`\$\{(\w+)(?::-?([^}]*))?\}`)
)

// Load reads path and decodes it into v (which must be a pointer to a struct).
func Load(path string, v any) error {
	b, err := os.ReadFile(path)
	if err != nil {
		return fmt.Errorf("config: read %s: %w", path, err)
	}
	return Parse(b, v)
}

// LoadMap reads path, expands env placeholders, and lowercases keys recursively.
func LoadMap(path string) (map[string]any, error) {
	b, err := os.ReadFile(path)
	if err != nil {
		return nil, fmt.Errorf("config: read %s: %w", path, err)
	}
	return parseRaw(b)
}

// Parse unmarshals YAML bytes and decodes them into v.
func Parse(b []byte, v any) error {
	m, err := parseRaw(b)
	if err != nil {
		return err
	}
	return ParseMap(m, v)
}

// ParseMap decodes an already-parsed map into struct pointer v using the
// same tag rules as Load.
func ParseMap(m map[string]any, v any) error {
	rv := reflect.ValueOf(v)
	if rv.Kind() != reflect.Pointer || rv.IsNil() || rv.Elem().Kind() != reflect.Struct {
		return fmt.Errorf("config: target must be a non-nil pointer to struct, got %T", v)
	}
	return decodeMap(lowerKeys(m), rv.Elem(), "")
}

func parseRaw(b []byte) (map[string]any, error) {
	var raw map[string]any
	if err := yaml.Unmarshal(b, &raw); err != nil {
		return nil, fmt.Errorf("config: parse yaml: %w", err)
	}
	if raw == nil {
		return map[string]any{}, nil
	}
	return normalizeMap(raw, true), nil
}

func expandEnv(s string) string {
	return envRe.ReplaceAllStringFunc(s, func(match string) string {
		sub := envRe.FindStringSubmatch(match)
		if val := os.Getenv(sub[1]); val != "" {
			return val
		}
		return sub[2]
	})
}

func lowerKeys(m map[string]any) map[string]any {
	return normalizeMap(m, false)
}

func normalizeMap(m map[string]any, expand bool) map[string]any {
	if m == nil {
		return nil
	}
	out := make(map[string]any, len(m))
	for k, v := range m {
		out[strings.ToLower(k)] = normalizeValue(v, expand)
	}
	return out
}

func normalizeValue(v any, expand bool) any {
	switch x := v.(type) {
	case string:
		if expand {
			return expandEnv(x)
		}
		return x
	case map[string]any:
		return normalizeMap(x, expand)
	case map[any]any:
		out := make(map[string]any, len(x))
		for k, val := range x {
			out[strings.ToLower(fmt.Sprint(k))] = normalizeValue(val, expand)
		}
		return out
	case []any:
		out := make([]any, len(x))
		for i, item := range x {
			out[i] = normalizeValue(item, expand)
		}
		return out
	default:
		return v
	}
}

func fieldKey(f reflect.StructField) string {
	tag := f.Tag.Get("json")
	if tag == "-" {
		return ""
	}
	name, _, _ := strings.Cut(tag, ",")
	if name == "" {
		return strings.ToLower(f.Name)
	}
	return strings.ToLower(name)
}

func decodeMap(m map[string]any, v reflect.Value, path string) error {
	t := v.Type()
	for i := range t.NumField() {
		f := t.Field(i)
		if !f.IsExported() {
			continue
		}
		if f.Anonymous && f.Type.Kind() == reflect.Struct && f.Tag.Get("json") == "" {
			if err := decodeMap(m, v.Field(i), path); err != nil {
				return err
			}
			continue
		}
		key := fieldKey(f)
		if key == "" {
			continue
		}
		p := join(path, key)
		fv := v.Field(i)

		if envKey := f.Tag.Get("env"); envKey != "" {
			if val, ok := os.LookupEnv(envKey); ok {
				if err := setValue(fv, val, p); err != nil {
					return err
				}
				continue
			}
		}
		if raw, ok := m[key]; ok {
			if err := setValue(fv, raw, p); err != nil {
				return err
			}
			continue
		}
		if def, hasDef := f.Tag.Lookup("default"); hasDef {
			if err := setValue(fv, def, p); err != nil {
				return err
			}
			continue
		}
		if _, hasOpt := f.Tag.Lookup("optional"); hasOpt {
			continue
		}
		if fv.Kind() == reflect.Struct {
			if err := decodeMap(nil, fv, p); err != nil {
				return err
			}
			continue
		}
		return fmt.Errorf("config: missing required key %q", p)
	}
	return nil
}

func setValue(v reflect.Value, raw any, path string) error {
	if raw == nil {
		if v.Kind() == reflect.Pointer {
			return nil
		}
		return nil
	}

	if v.Kind() == reflect.Pointer {
		ptr := reflect.New(v.Type().Elem())
		if err := setValue(ptr.Elem(), raw, path); err != nil {
			return err
		}
		v.Set(ptr)
		return nil
	}

	if v.Type() == durationType {
		d, err := parseDuration(raw, path)
		if err != nil {
			return err
		}
		v.SetInt(int64(d))
		return nil
	}

	switch v.Kind() {
	case reflect.Struct:
		sub, ok := raw.(map[string]any)
		if !ok {
			return fmt.Errorf("config: %q must be a map, got %T", path, raw)
		}
		return decodeMap(sub, v, path)

	case reflect.Map:
		return setMap(v, raw, path)

	case reflect.Slice:
		return setSlice(v, raw, path)

	case reflect.String:
		v.SetString(scalarString(raw))
		return nil

	case reflect.Bool:
		b, err := parseBool(raw, path)
		if err != nil {
			return err
		}
		v.SetBool(b)
		return nil

	case reflect.Int, reflect.Int8, reflect.Int16, reflect.Int32, reflect.Int64:
		n, err := parseInt(raw, v.Type().Bits(), path)
		if err != nil {
			return err
		}
		v.SetInt(n)
		return nil

	case reflect.Uint, reflect.Uint8, reflect.Uint16, reflect.Uint32, reflect.Uint64:
		u, err := parseUint(raw, v.Type().Bits(), path)
		if err != nil {
			return err
		}
		v.SetUint(u)
		return nil

	case reflect.Float32, reflect.Float64:
		f, err := parseFloat(raw, v.Type().Bits(), path)
		if err != nil {
			return err
		}
		v.SetFloat(f)
		return nil

	default:
		return fmt.Errorf("config: unsupported type %s at %q", v.Type(), path)
	}
}

func setMap(v reflect.Value, raw any, path string) error {
	sub, ok := raw.(map[string]any)
	if !ok {
		return fmt.Errorf("config: %q must be a map, got %T", path, raw)
	}
	if v.Type().Key().Kind() != reflect.String {
		return fmt.Errorf("config: %q map key must be string, got %s", path, v.Type().Key())
	}
	out := reflect.MakeMapWithSize(v.Type(), len(sub))
	for k, val := range sub {
		kv := reflect.New(v.Type().Key()).Elem()
		kv.SetString(k)
		ev := reflect.New(v.Type().Elem()).Elem()
		if err := setValue(ev, val, join(path, k)); err != nil {
			return err
		}
		out.SetMapIndex(kv, ev)
	}
	v.Set(out)
	return nil
}

func setSlice(v reflect.Value, raw any, path string) error {
	var items []any
	switch x := raw.(type) {
	case []any:
		items = x
	case []string:
		items = make([]any, len(x))
		for i, s := range x {
			items[i] = s
		}
	case string:
		trimmed := strings.TrimSpace(x)
		if trimmed == "" {
			v.Set(reflect.MakeSlice(v.Type(), 0, 0))
			return nil
		}
		parts := strings.Split(trimmed, ",")
		items = make([]any, len(parts))
		for i, p := range parts {
			items[i] = strings.TrimSpace(p)
		}
	default:
		return fmt.Errorf("config: %q must be a list, got %T", path, raw)
	}

	out := reflect.MakeSlice(v.Type(), len(items), len(items))
	for i, item := range items {
		if err := setValue(out.Index(i), item, fmt.Sprintf("%s[%d]", path, i)); err != nil {
			return err
		}
	}
	v.Set(out)
	return nil
}

func scalarString(raw any) string {
	if s, ok := raw.(string); ok {
		return s
	}
	return fmt.Sprint(raw)
}

func parseBool(raw any, path string) (bool, error) {
	switch x := raw.(type) {
	case bool:
		return x, nil
	case string:
		b, err := strconv.ParseBool(strings.TrimSpace(x))
		if err != nil {
			return false, fmt.Errorf("config: %q bool: %w", path, err)
		}
		return b, nil
	default:
		return false, fmt.Errorf("config: %q must be bool, got %T", path, raw)
	}
}

func parseInt(raw any, bits int, path string) (int64, error) {
	switch x := raw.(type) {
	case int:
		return checkIntBounds(int64(x), bits, path)
	case int64:
		return checkIntBounds(x, bits, path)
	case uint64:
		if x > 1<<63-1 {
			return 0, fmt.Errorf("config: %q value %d overflows int%d", path, x, bits)
		}
		return checkIntBounds(int64(x), bits, path)
	case float64:
		return checkIntBounds(int64(x), bits, path)
	case string:
		n, err := strconv.ParseInt(strings.TrimSpace(x), 0, bits)
		if err != nil {
			return 0, fmt.Errorf("config: %q int: %w", path, err)
		}
		return n, nil
	default:
		return 0, fmt.Errorf("config: %q must be integer, got %T", path, raw)
	}
}

func checkIntBounds(n int64, bits int, path string) (int64, error) {
	minVal := -(int64(1) << (bits - 1))
	maxVal := (int64(1) << (bits - 1)) - 1
	if n < minVal || n > maxVal {
		return 0, fmt.Errorf("config: %q value %d overflows int%d", path, n, bits)
	}
	return n, nil
}

func parseUint(raw any, bits int, path string) (uint64, error) {
	maxVal := uint64(1)<<bits - 1
	if bits == 64 {
		maxVal = ^uint64(0)
	}
	switch x := raw.(type) {
	case uint64:
		if x > maxVal {
			return 0, fmt.Errorf("config: %q value %d overflows uint%d", path, x, bits)
		}
		return x, nil
	case int:
		if x < 0 || uint64(x) > maxVal {
			return 0, fmt.Errorf("config: %q value %d overflows uint%d", path, x, bits)
		}
		return uint64(x), nil
	case int64:
		if x < 0 || uint64(x) > maxVal {
			return 0, fmt.Errorf("config: %q value %d overflows uint%d", path, x, bits)
		}
		return uint64(x), nil
	case float64:
		if x < 0 || x > float64(maxVal) {
			return 0, fmt.Errorf("config: %q value %g overflows uint%d", path, x, bits)
		}
		return uint64(x), nil
	case string:
		u, err := strconv.ParseUint(strings.TrimSpace(x), 0, bits)
		if err != nil {
			return 0, fmt.Errorf("config: %q uint: %w", path, err)
		}
		return u, nil
	default:
		return 0, fmt.Errorf("config: %q must be unsigned integer, got %T", path, raw)
	}
}

func parseFloat(raw any, bits int, path string) (float64, error) {
	switch x := raw.(type) {
	case float64:
		return x, nil
	case int:
		return float64(x), nil
	case int64:
		return float64(x), nil
	case uint64:
		return float64(x), nil
	case string:
		f, err := strconv.ParseFloat(strings.TrimSpace(x), bits)
		if err != nil {
			return 0, fmt.Errorf("config: %q float: %w", path, err)
		}
		return f, nil
	default:
		return 0, fmt.Errorf("config: %q must be float, got %T", path, raw)
	}
}

func parseDuration(raw any, path string) (time.Duration, error) {
	switch x := raw.(type) {
	case time.Duration:
		return x, nil
	case int:
		return time.Duration(x) * time.Millisecond, nil
	case int64:
		return time.Duration(x) * time.Millisecond, nil
	case float64:
		return time.Duration(x * float64(time.Millisecond)), nil
	case string:
		d, err := time.ParseDuration(strings.TrimSpace(x))
		if err != nil {
			return 0, fmt.Errorf("config: %q duration: %w", path, err)
		}
		return d, nil
	default:
		return 0, fmt.Errorf("config: %q must be duration, got %T", path, raw)
	}
}

// UnknownKeys returns sorted dot-separated paths present in m that do not
// match any exported field on struct/struct-pointer schema v.
func UnknownKeys(m map[string]any, v any) []string {
	if len(m) == 0 || v == nil {
		return nil
	}
	t := reflect.TypeOf(v)
	for t.Kind() == reflect.Pointer {
		t = t.Elem()
	}
	if t.Kind() != reflect.Struct {
		return nil
	}
	var out []string
	collectUnknown(lowerKeys(m), t, "", &out)
	slices.Sort(out)
	return out
}

func collectUnknown(m map[string]any, t reflect.Type, path string, out *[]string) {
	known := make(map[string]reflect.Type, t.NumField())
	collectKnownFields(t, known)

	for k, v := range m {
		ft, ok := known[strings.ToLower(k)]
		p := join(path, k)
		if !ok {
			*out = append(*out, p)
			continue
		}
		for ft.Kind() == reflect.Pointer {
			ft = ft.Elem()
		}
		if ft.Kind() == reflect.Struct {
			if sub, ok := v.(map[string]any); ok {
				collectUnknown(sub, ft, p, out)
			}
		}
	}
}

func collectKnownFields(t reflect.Type, known map[string]reflect.Type) {
	for i := range t.NumField() {
		f := t.Field(i)
		if !f.IsExported() {
			continue
		}
		if f.Anonymous && f.Type.Kind() == reflect.Struct && f.Tag.Get("json") == "" {
			collectKnownFields(f.Type, known)
			continue
		}
		if key := fieldKey(f); key != "" {
			known[key] = f.Type
		}
	}
}

func join(path, key string) string {
	if path == "" {
		return key
	}
	return path + "." + key
}
