package validate

import (
	"fmt"
	"reflect"
	"strconv"
	"strings"
	"time"

	"github.com/smallnest/matex/pkg/core/jsonx"
)

// Sometimes wraps a field an input may omit, as a PATCH request often does.
// Bind, Query and BindJSON set Present when the key is there (even as null)
// and Value holds what it sent. When the key is absent every rule on the
// field, Required included, is skipped; when present they run, so Required
// means "not empty, if sent".
type Sometimes[T any] struct {
	Value   T
	Present bool
}

// Get returns the value and whether the input sent the field.
func (s Sometimes[T]) Get() (T, bool) { return s.Value, s.Present }

// IsZero reports whether the input left the field out.
func (s Sometimes[T]) IsZero() bool { return !s.Present }

// rulesPresent marks all instantiations of Sometimes[T] for reflection.
func (s Sometimes[T]) rulesPresent() bool { return s.Present }

// MarshalJSON encodes Value, or null when the input left the field out.
func (s Sometimes[T]) MarshalJSON() ([]byte, error) {
	if !s.Present {
		return []byte("null"), nil
	}
	return jsonx.Marshal(s.Value)
}

// UnmarshalJSON decodes a sent value and marks the field present.
func (s *Sometimes[T]) UnmarshalJSON(b []byte) error {
	s.Present = true
	return jsonx.Unmarshal(b, &s.Value)
}

var (
	sometimesIface  = reflect.TypeFor[interface{ rulesPresent() bool }]()
	rulesType       = reflect.TypeFor[Rules]()
	timeType        = reflect.TypeFor[time.Time]()
	unmarshalJSONer = reflect.TypeFor[interface{ UnmarshalJSON([]byte) error }]()
	unmarshalTexter = reflect.TypeFor[interface{ UnmarshalText([]byte) error }]()
)

// hasRules reports whether t itself has a Rules() Rules method, the shape
// that marks a nested form.
func hasRules(t reflect.Type) bool {
	m, ok := t.MethodByName("Rules")
	return ok && m.Type.NumIn() == 1 && m.Type.NumOut() == 1 && m.Type.Out(0) == rulesType
}

// isSometimes reports whether t is a Sometimes[T] of any T.
func isSometimes(t reflect.Type) bool {
	return t.Kind() == reflect.Struct && t.Implements(sometimesIface)
}

// isScalarStruct reports whether t binds from a JSON scalar rather than an
// object, such as time.Time or a type with its own UnmarshalJSON/UnmarshalText.
func isScalarStruct(t reflect.Type) bool {
	return t.Implements(unmarshalJSONer) || reflect.PointerTo(t).Implements(unmarshalJSONer) ||
		t.Implements(unmarshalTexter) || reflect.PointerTo(t).Implements(unmarshalTexter)
}

// declaresRules reports whether T, or *T, has a Rules method returning Rules.
func declaresRules(t reflect.Type) bool {
	return hasRules(t) || t.Kind() != reflect.Pointer && hasRules(reflect.PointerTo(t))
}

// normalize returns the value a rule sees, dereferencing pointers without
// allocating, and reports whether it is blank.
func normalize(fv reflect.Value) (any, bool) {
	for fv.IsValid() && fv.Kind() == reflect.Pointer {
		if fv.IsNil() {
			return nil, true
		}
		fv = fv.Elem()
	}
	if !fv.IsValid() {
		return nil, true
	}
	iface := fv.Interface()
	return iface, isBlank(iface)
}

// normalizeStrings trims whitespace and applies transform:"lowercase"/"uppercase"
// tags in place, protecting against pointer cycles.
func normalizeStrings(v reflect.Value) {
	normalizeForm(v, "", map[uintptr]bool{})
}

func normalizeForm(v reflect.Value, transform string, seen map[uintptr]bool) {
	if !v.IsValid() {
		return
	}
	switch v.Kind() {
	case reflect.String:
		if v.CanSet() {
			v.SetString(applyCase(strings.TrimSpace(v.String()), transform))
		}
	case reflect.Pointer:
		if !v.IsNil() && !seen[v.Pointer()] {
			seen[v.Pointer()] = true
			normalizeForm(v.Elem(), transform, seen)
		}
	case reflect.Slice, reflect.Array:
		for i := 0; i < v.Len(); i++ {
			normalizeForm(v.Index(i), transform, seen)
		}
	case reflect.Map:
		if v.IsNil() || v.Type().Elem().Kind() != reflect.String {
			return
		}
		type item struct {
			key reflect.Value
			val string
		}
		var items []item
		for it := v.MapRange(); it.Next(); {
			items = append(items, item{it.Key(), applyCase(strings.TrimSpace(it.Value().String()), transform)})
		}
		for _, it := range items {
			v.SetMapIndex(it.key, reflect.ValueOf(it.val).Convert(v.Type().Elem()))
		}
	case reflect.Struct:
		if isSometimes(v.Type()) {
			if v.FieldByName("Present").Bool() {
				normalizeForm(v.FieldByName("Value"), transform, seen)
			}
			return
		}
		if isScalarStruct(v.Type()) {
			return
		}
		for i := 0; i < v.NumField(); i++ {
			f := v.Type().Field(i)
			if f.IsExported() {
				normalizeForm(v.Field(i), f.Tag.Get("transform"), seen)
			}
		}
	}
}

func applyCase(s, transform string) string {
	switch transform {
	case "lowercase":
		return strings.ToLower(s)
	case "uppercase":
		return strings.ToUpper(s)
	}
	return s
}

// isBlank reports nil, null, empty or whitespace-only text, and empty slices,
// arrays and maps as blank, the way Laravel treats an empty form field.
func isBlank(v any) bool {
	return isEmptyValue(reflect.ValueOf(v))
}

func isEmptyValue(rv reflect.Value) bool {
	switch rv.Kind() {
	case reflect.Invalid:
		return true
	case reflect.String:
		return strings.TrimSpace(rv.String()) == ""
	case reflect.Slice, reflect.Map, reflect.Array:
		return rv.Len() == 0
	case reflect.Pointer, reflect.Interface:
		return rv.IsNil() || isEmptyValue(rv.Elem())
	}
	return false
}

// derefType unwraps pointers and Sometimes[T] wrappers to the underlying type.
func derefType(t reflect.Type) reflect.Type {
	for {
		if t.Kind() == reflect.Pointer {
			t = t.Elem()
			continue
		}
		if isSometimes(t) {
			if vf, ok := t.FieldByName("Value"); ok {
				t = vf.Type
				continue
			}
		}
		return t
	}
}

// kindMessage returns the message for a JSON value that does not fit its Go
// type, following Laravel's type vocabulary.
func kindMessage(t reflect.Type) string {
	t = derefType(t)
	if t == timeType {
		return messages["date"]
	}
	if t.Kind() == reflect.Struct && isScalarStruct(t) {
		return messages["invalid"]
	}
	switch t.Kind() {
	case reflect.String:
		return messages["string"]
	case reflect.Bool:
		return messages["boolean"]
	case reflect.Struct, reflect.Map:
		return messages["object"]
	case reflect.Slice, reflect.Array:
		return messages["array"]
	case reflect.Int, reflect.Int8, reflect.Int16, reflect.Int32, reflect.Int64,
		reflect.Uint, reflect.Uint8, reflect.Uint16, reflect.Uint32, reflect.Uint64, reflect.Uintptr:
		return messages["integer"]
	case reflect.Float32, reflect.Float64:
		return messages["numeric"]
	}
	return messages["invalid"]
}

// numberText renders a numeric bound without trailing zero fractions.
func numberText(f float64) string {
	return strconv.FormatFloat(f, 'f', -1, 64)
}

func fmtInt(n int64) string { return strconv.FormatInt(n, 10) }

// ensurePtr ensures fv is non-nil (allocating pointers down to the non-pointer
// value) and returns the underlying addressable Value.
func ensurePtr(fv reflect.Value) reflect.Value {
	for fv.Kind() == reflect.Pointer {
		if fv.IsNil() {
			fv.Set(reflect.New(fv.Type().Elem()))
		}
		fv = fv.Elem()
	}
	return fv
}

// assignValue sets fv (handling pointer wrappers) to val.
func assignValue(fv, val reflect.Value) {
	ensurePtr(fv).Set(val)
}

func indirectRead(fv reflect.Value) (reflect.Value, bool) {
	for fv.IsValid() && fv.Kind() == reflect.Pointer {
		if fv.IsNil() {
			return reflect.Value{}, false
		}
		fv = fv.Elem()
	}
	return fv, fv.IsValid()
}

var _ = fmt.Sprint
