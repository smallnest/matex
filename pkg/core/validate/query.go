package validate

import (
	"encoding"
	"net/http"
	"reflect"
	"slices"
	"strconv"
	"strings"
)

const maxQuerySliceIndex = 128

// Query binds URL query parameters into a new T and validates it.
func Query[T any](r *http.Request) (*T, error) {
	t := reflect.TypeFor[T]()
	if t.Kind() != reflect.Struct {
		panic("validate: Query requires a struct type, not " + t.String())
	}
	out := new(T)
	form := reflect.ValueOf(out).Elem()
	plan := planFor(t)
	req := &request{present: map[string]bool{}, invalid: map[string]string{}}

	vals := r.URL.Query()
	keys := make([]string, 0, len(vals))
	for k := range vals {
		keys = append(keys, k)
	}
	slices.Sort(keys)

	for _, key := range keys {
		values := vals[key]
		if len(values) == 0 {
			continue
		}
		segs, appendSlice := splitQueryKey(key)
		if len(segs) == 0 {
			continue
		}
		leafMeta, leafType, hasPtr, hasIdx, ok := inspectQueryPath(plan, segs)
		if !ok {
			continue
		}
		isSom := leafMeta != nil && leafMeta.isSometimes
		isSlice := derefType(leafType).Kind() == reflect.Slice
		// Empty non-Sometimes parameters skip scalar leaves and unindexed pointer structs
		// so "?owner.name=" does not allocate *Owner; explicit slice indices ("items[1].name=")
		// still allocate the element so its required fields validate.
		if !isSom && (!hasIdx || hasPtr) {
			if (!isSlice && values[0] == "") || (isSlice && len(values) == 1 && values[0] == "") {
				continue
			}
		}

		fv, names, ok := allocQueryPath(form, segs, req)
		if !ok {
			if path := strings.Join(segs, "."); path != "" && req.sliceElems >= maxTotalSliceElems {
				req.invalid[path] = renderMessage(messages["invalid"], path, nil)
			}
			continue
		}
		for i := 1; i < len(names); i++ {
			req.present[strings.Join(names[:i], ".")] = true
		}
		path := strings.Join(names, ".")
		if !isSom {
			if (!isSlice && values[0] == "") || (isSlice && len(values) == 1 && values[0] == "") {
				continue
			}
		}
		if isSometimes(fv.Type()) {
			fv.FieldByName("Present").SetBool(true)
			req.present[path] = true
			if values[0] == "" && !appendSlice && fv.FieldByName("Value").Kind() != reflect.Slice {
				continue
			}
			if !setFromText(fv.FieldByName("Value"), values, req) {
				req.invalid[path] = renderMessage(kindMessage(fv.Type()), path, nil)
			}
			continue
		}
		if !setFromText(fv, values, req) {
			req.invalid[path] = renderMessage(kindMessage(fv.Type()), path, nil)
			continue
		}
		req.present[path] = true
	}

	normalizeStrings(form)
	if !plan.hasTreeRules {
		if len(req.invalid) == 0 {
			return out, nil
		}
		e := &Error{}
		for _, path := range sortedNames(req.invalid) {
			e.add(path, []string{req.invalid[path]})
		}
		return nil, e
	}
	if err := checkForm(r.Context(), out, req); err != nil {
		return nil, err
	}
	return out, nil
}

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

func inspectQueryPath(plan *typePlan, segs []string) (*fieldMeta, reflect.Type, bool, bool, bool) {
	var (
		m      *fieldMeta
		hasPtr bool
		hasIdx bool
	)
	t := plan.typ
	for _, seg := range segs {
		for t.Kind() == reflect.Pointer {
			hasPtr = true
			t = t.Elem()
		}
		switch t.Kind() {
		case reflect.Struct:
			if isSometimes(t) {
				vf, _ := t.FieldByName("Value")
				t = vf.Type
				for t.Kind() == reflect.Pointer {
					hasPtr = true
					t = t.Elem()
				}
			}
			m = planFor(t).byQuery[seg]
			if m == nil {
				return nil, nil, false, false, false
			}
			t = m.typ
		case reflect.Slice:
			hasIdx = true
			n, err := strconv.Atoi(seg)
			if err != nil || n < 0 || n > maxQuerySliceIndex {
				return nil, nil, false, false, false
			}
			m = nil
			t = t.Elem()
		default:
			return nil, nil, false, false, false
		}
	}
	return m, t, hasPtr, hasIdx, true
}

func allocQueryPath(v reflect.Value, segs []string, req *request) (reflect.Value, []string, bool) {
	var names []string
	for _, seg := range segs {
		v = ensurePtr(v)
		switch v.Kind() {
		case reflect.Struct:
			if isSometimes(v.Type()) {
				v.FieldByName("Present").SetBool(true)
				v = ensurePtr(v.FieldByName("Value"))
			}
			m := planFor(v.Type()).byQuery[seg]
			if m == nil {
				return reflect.Value{}, nil, false
			}
			names = append(names, m.name)
			v = v.FieldByIndex(m.index)
		case reflect.Slice:
			n, err := strconv.Atoi(seg)
			if err != nil || n < 0 || n > maxQuerySliceIndex {
				return reflect.Value{}, nil, false
			}
			if v.Len() <= n {
				add := n + 1 - v.Len()
				if req.sliceElems+add > maxTotalSliceElems {
					req.sliceElems = maxTotalSliceElems
					return reflect.Value{}, nil, false
				}
				req.sliceElems += add
				for v.Len() <= n {
					v.Set(reflect.Append(v, reflect.Zero(v.Type().Elem())))
				}
			}
			names = append(names, strconv.Itoa(n))
			v = v.Index(n)
		default:
			return reflect.Value{}, nil, false
		}
	}
	return v, names, true
}

func setFromText(fv reflect.Value, values []string, req *request) bool {
	if fv.Kind() == reflect.Pointer {
		if fv.IsNil() {
			fv.Set(reflect.New(fv.Type().Elem()))
		}
		return setFromText(fv.Elem(), values, req)
	}
	if fv.Kind() == reflect.Slice {
		for _, s := range values {
			if req.sliceElems+1 > maxTotalSliceElems || fv.Len() >= maxQuerySliceIndex+1 {
				return false
			}
			elem := reflect.New(fv.Type().Elem()).Elem()
			if !setOne(elem, s) {
				return false
			}
			req.sliceElems++
			fv.Set(reflect.Append(fv, elem))
		}
		return true
	}
	return setOne(fv, values[0])
}

func setOne(fv reflect.Value, s string) bool {
	if fv.CanAddr() {
		if tu, ok := fv.Addr().Interface().(encoding.TextUnmarshaler); ok {
			return tu.UnmarshalText([]byte(s)) == nil
		}
	}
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
