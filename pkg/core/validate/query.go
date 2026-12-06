package validate

import (
	"net/http"
	"net/url"
	"reflect"
	"sort"
	"strconv"
	"strings"
)

const maxQuerySliceIndex = 128

// Query binds URL query parameters into a new T and validates it. A field
// takes its value from the `query` tag, or the json tag when untagged.
//
// A query string is all text, so "1" fills an int field and "true" a bool. A
// repeated key fills a slice ("tag=a&tag=b"), and dotted or indexed keys fill
// nested fields ("author.name=Ann", "items[0].name=x", "tags[]=a"). An
// omitted field is skipped like absent JSON input, except a field with an
// implicit rule such as Required, which is still checked; a missing or empty
// parameter counts as omitted (except on Sometimes[T], where sending the key
// marks Present = true).
//
// Text that does not parse is a 422 type error, such as "The age field must
// be an integer."
func Query[T any](r *http.Request) (*T, error) {
	if t := reflect.TypeFor[T](); t.Kind() != reflect.Struct {
		panic("validate: Query requires a struct type, not " + t.String())
	}
	out := new(T)
	form := reflect.ValueOf(out).Elem()
	req := &request{present: map[string]bool{}, invalid: map[string]string{}}
	vals := r.URL.Query()
	for _, key := range sortedKeys(vals) {
		values := vals[key]
		if len(values) == 0 {
			continue
		}
		segs, appendSlice := splitQueryKey(key)
		if len(segs) == 0 {
			continue
		}
		fv, names, ok := findPath(form, segs)
		if !ok {
			continue
		}
		for i := 1; i < len(names); i++ {
			req.present[joinMany(names[:i])] = true
		}
		path := joinMany(names)
		if isSometimes(fv.Type()) {
			fv.FieldByName("Present").SetBool(true)
			req.present[path] = true
			if values[0] == "" && !appendSlice && fv.FieldByName("Value").Kind() != reflect.Slice {
				continue
			}
			if !setFromText(fv.FieldByName("Value"), values) {
				req.invalid[path] = renderMessage(kindMessage(fv.Type()), path, nil)
			}
			continue
		}
		isSlice := fv.Kind() == reflect.Slice || (fv.Kind() == reflect.Pointer && fv.Type().Elem().Kind() == reflect.Slice)
		if !isSlice && values[0] == "" {
			continue
		}
		if isSlice && len(values) == 1 && values[0] == "" {
			continue
		}
		if !setFromText(fv, values) {
			req.invalid[path] = renderMessage(kindMessage(fv.Type()), path, nil)
			continue
		}
		req.present[path] = true
	}
	normalizeStrings(form)
	if _, ok := any(out).(rulesProvider); !ok {
		return out, nil
	}
	if err := checkForm(r.Context(), out, req); err != nil {
		return nil, err
	}
	return out, nil
}

func sortedKeys(v url.Values) []string {
	keys := make([]string, 0, len(v))
	for k := range v {
		keys = append(keys, k)
	}
	sort.Strings(keys)
	return keys
}

// splitQueryKey parses dotted and bracketed query keys:
// "items[0].name" -> ["items", "0", "name"], false
// "owner[id]" -> ["owner", "id"], false
// "tags[]" -> ["tags"], true
func splitQueryKey(key string) ([]string, bool) {
	var segs []string
	var appendSlice bool
	rest := key
	for rest != "" {
		if rest[0] == '.' {
			rest = rest[1:]
			continue
		}
		if rest[0] == '[' {
			end := strings.IndexByte(rest, ']')
			if end < 0 {
				segs = append(segs, rest)
				break
			}
			inside := rest[1:end]
			rest = rest[end+1:]
			if inside == "" && rest == "" {
				appendSlice = true
				break
			}
			if inside != "" {
				segs = append(segs, inside)
			}
			continue
		}
		idx := strings.IndexAny(rest, ".[")
		if idx < 0 {
			segs = append(segs, rest)
			break
		}
		segs = append(segs, rest[:idx])
		rest = rest[idx:]
	}
	return segs, appendSlice
}

func findPath(v reflect.Value, segs []string) (reflect.Value, []string, bool) {
	var names []string
	for _, seg := range segs {
		v = indirect(v)
		if !v.IsValid() {
			return reflect.Value{}, nil, false
		}
		switch v.Kind() {
		case reflect.Struct:
			fv, name, ok := fieldByName(v, seg)
			if !ok {
				return reflect.Value{}, nil, false
			}
			names = append(names, name)
			v = fv
		case reflect.Slice:
			n, err := strconv.Atoi(seg)
			if err != nil || n < 0 || n > maxQuerySliceIndex {
				return reflect.Value{}, nil, false
			}
			for v.Len() <= n {
				v.Set(reflect.Append(v, reflect.Zero(v.Type().Elem())))
			}
			names = append(names, strconv.Itoa(n))
			v = v.Index(n)
		default:
			return reflect.Value{}, nil, false
		}
	}
	return v, names, true
}

func indirect(v reflect.Value) reflect.Value {
	for v.IsValid() && v.Kind() == reflect.Pointer {
		if v.IsNil() {
			if !v.CanSet() {
				return reflect.Value{}
			}
			v.Set(reflect.New(v.Type().Elem()))
		}
		v = v.Elem()
	}
	return v
}

func fieldByName(v reflect.Value, name string) (reflect.Value, string, bool) {
	for _, m := range allFieldsOf(v.Type()) {
		sf := v.Type().FieldByIndex(m.index)
		query, _, _ := strings.Cut(sf.Tag.Get("query"), ",")
		if m.name == name || sf.Name == name || query != "" && query == name {
			jsonName, _, _ := strings.Cut(sf.Tag.Get("json"), ",")
			if jsonName == "" || jsonName == "-" {
				jsonName = sf.Name
			}
			return v.FieldByIndex(m.index), jsonName, true
		}
	}
	return reflect.Value{}, "", false
}

func setFromText(fv reflect.Value, values []string) bool {
	if fv.Kind() == reflect.Pointer {
		if fv.IsNil() {
			fv.Set(reflect.New(fv.Type().Elem()))
		}
		return setFromText(fv.Elem(), values)
	}
	if fv.Kind() == reflect.Slice {
		for _, s := range values {
			elem := reflect.New(fv.Type().Elem()).Elem()
			if !setOne(elem, s) || fv.Len() >= maxQuerySliceIndex+1 {
				return false
			}
			fv.Set(reflect.Append(fv, elem))
		}
		return true
	}
	return setOne(fv, values[0])
}

func setOne(fv reflect.Value, s string) bool {
	switch fv.Kind() {
	case reflect.String:
		fv.SetString(s)
	case reflect.Bool:
		switch strings.ToLower(s) {
		case "1", "true", "on", "yes":
			fv.SetBool(true)
		case "0", "false", "off", "no":
			fv.SetBool(false)
		default:
			return false
		}
	case reflect.Int, reflect.Int8, reflect.Int16, reflect.Int32, reflect.Int64:
		n, err := strconv.ParseInt(s, 10, fv.Type().Bits())
		if err != nil {
			return false
		}
		fv.SetInt(n)
	case reflect.Uint, reflect.Uint8, reflect.Uint16, reflect.Uint32, reflect.Uint64:
		n, err := strconv.ParseUint(s, 10, fv.Type().Bits())
		if err != nil {
			return false
		}
		fv.SetUint(n)
	case reflect.Float32, reflect.Float64:
		n, err := strconv.ParseFloat(s, fv.Type().Bits())
		if err != nil {
			return false
		}
		fv.SetFloat(n)
	default:
		return false
	}
	return true
}

func joinMany(parts []string) string {
	out := ""
	for _, p := range parts {
		out = join(out, p)
	}
	return out
}
