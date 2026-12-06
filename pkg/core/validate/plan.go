package validate

import (
	"fmt"
	"reflect"
	"strconv"
	"strings"
	"sync"
	"time"

	"github.com/smallnest/matex/pkg/core/jsonx"
)

const maxTotalSliceElems = 1024

// Sometimes wraps a field an input may omit, as a PATCH request often does.
type Sometimes[T any] struct {
	Value   T
	Present bool
}

func (s Sometimes[T]) Get() (T, bool) { return s.Value, s.Present }
func (s Sometimes[T]) IsZero() bool   { return !s.Present }
func (s Sometimes[T]) rulesPresent() bool {
	return s.Present
}

func (s Sometimes[T]) MarshalJSON() ([]byte, error) {
	if !s.Present {
		return []byte("null"), nil
	}
	return jsonx.Marshal(s.Value)
}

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
	typePlanCache   sync.Map // reflect.Type -> *typePlan
)

type fieldMeta struct {
	name        string // canonical validation error path name (json tag else Go name)
	goName      string
	queryName   string
	jsonIgnored bool
	index       []int
	offset      uintptr
	transform   string
	typ         reflect.Type
	baseType    reflect.Type
	isSometimes bool
	isScalar    bool
	kindMsg     string
}

type typePlan struct {
	typ          reflect.Type
	hasRules     bool
	hasTreeRules bool
	hasStrings   bool
	allFields    []*fieldMeta
	jsonFields   []*fieldMeta
	byJSON       map[string]*fieldMeta
	byGo         map[string]*fieldMeta
	byQuery      map[string]*fieldMeta
	byOffset     map[uintptr]*fieldMeta
}

func planFor(t reflect.Type) *typePlan {
	for t.Kind() == reflect.Pointer {
		t = t.Elem()
	}
	if v, ok := typePlanCache.Load(t); ok {
		return v.(*typePlan)
	}
	p := buildPlan(t, map[reflect.Type]bool{})
	actual, _ := typePlanCache.LoadOrStore(t, p)
	return actual.(*typePlan)
}

func buildPlan(t reflect.Type, seen map[reflect.Type]bool) *typePlan {
	p := &typePlan{
		typ:      t,
		hasRules: declaresRules(t),
		byJSON:   map[string]*fieldMeta{},
		byGo:     map[string]*fieldMeta{},
		byQuery:  map[string]*fieldMeta{},
		byOffset: map[uintptr]*fieldMeta{},
	}
	if t.Kind() != reflect.Struct {
		return p
	}
	p.hasTreeRules = p.hasRules
	seen[t] = true
	defer delete(seen, t)

	collectFields(t, nil, 0, p, seen)
	for _, m := range p.allFields {
		p.byGo[m.goName] = m
		if _, exists := p.byOffset[m.offset]; !exists {
			p.byOffset[m.offset] = m
		}
		if !m.jsonIgnored {
			p.jsonFields = append(p.jsonFields, m)
			p.byJSON[m.name] = m
		}
		if m.queryName != "" {
			if _, ok := p.byQuery[m.queryName]; !ok {
				p.byQuery[m.queryName] = m
			}
		}
	}
	// Fallback lookup keys in Go/JSON name order so explicit query tags always win.
	for _, m := range p.allFields {
		if !m.jsonIgnored {
			if _, ok := p.byQuery[m.name]; !ok {
				p.byQuery[m.name] = m
			}
		}
		if _, ok := p.byQuery[m.goName]; !ok {
			p.byQuery[m.goName] = m
		}
	}
	return p
}

func collectFields(t reflect.Type, idxPrefix []int, baseOffset uintptr, p *typePlan, seen map[reflect.Type]bool) {
	for i := range t.NumField() {
		f := t.Field(i)
		if !f.IsExported() {
			continue
		}
		idx := append(append([]int(nil), idxPrefix...), i)
		off := baseOffset + f.Offset

		jtag, hasJTag := f.Tag.Lookup("json")
		jname, _, _ := strings.Cut(jtag, ",")
		if f.Anonymous && !hasJTag && f.Type.Kind() == reflect.Struct && !isSometimes(f.Type) {
			collectFields(f.Type, idx, off, p, seen)
			continue
		}

		ignored := jname == "-"
		errName := jname
		if errName == "" || errName == "-" {
			errName = f.Name
		}
		qtag, _, _ := strings.Cut(f.Tag.Get("query"), ",")
		if qtag == "-" {
			qtag = ""
		}

		bt := derefType(f.Type)
		m := &fieldMeta{
			name:        errName,
			goName:      f.Name,
			queryName:   qtag,
			jsonIgnored: ignored,
			index:       idx,
			offset:      off,
			transform:   f.Tag.Get("transform"),
			typ:         f.Type,
			baseType:    bt,
			isSometimes: isSometimes(f.Type),
			isScalar:    bt.Kind() == reflect.Struct && isScalarStruct(bt),
			kindMsg:     kindMessage(f.Type),
		}
		if f.Type.Kind() == reflect.String || bt.Kind() == reflect.String ||
			f.Type.Kind() == reflect.Slice || f.Type.Kind() == reflect.Array ||
			f.Type.Kind() == reflect.Map || (bt.Kind() == reflect.Struct && !m.isScalar) || m.isSometimes {
			p.hasStrings = true
		}
		leaf := containerLeafType(bt)
		if !p.hasTreeRules && leaf.Kind() == reflect.Struct && !isScalarStruct(leaf) && !seen[leaf] {
			sub := buildPlan(leaf, seen)
			if sub.hasTreeRules {
				p.hasTreeRules = true
			}
		}
		p.allFields = append(p.allFields, m)
	}
}

func containerLeafType(t reflect.Type) reflect.Type {
	for {
		t = derefType(t)
		switch t.Kind() {
		case reflect.Slice, reflect.Array, reflect.Map:
			t = t.Elem()
		default:
			return t
		}
	}
}

func containsFormElement(t reflect.Type) bool {
	leaf := containerLeafType(t)
	return leaf.Kind() == reflect.Struct && !isScalarStruct(leaf)
}

func hasRules(t reflect.Type) bool {
	m, ok := t.MethodByName("Rules")
	return ok && m.Type.NumIn() == 1 && m.Type.NumOut() == 1 && m.Type.Out(0) == rulesType
}

func declaresRules(t reflect.Type) bool {
	return hasRules(t) || (t.Kind() != reflect.Pointer && hasRules(reflect.PointerTo(t)))
}

func isSometimes(t reflect.Type) bool {
	return t.Kind() == reflect.Struct && t.Implements(sometimesIface)
}

func isScalarStruct(t reflect.Type) bool {
	return t.Implements(unmarshalJSONer) || reflect.PointerTo(t).Implements(unmarshalJSONer) ||
		t.Implements(unmarshalTexter) || reflect.PointerTo(t).Implements(unmarshalTexter)
}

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
	return iface, isEmptyValue(fv)
}

func normalizeStrings(v reflect.Value) {
	if !v.IsValid() {
		return
	}
	if v.Kind() == reflect.Struct && !planFor(v.Type()).hasStrings {
		return
	}
	normalizeForm(v, "", map[uintptr]bool{})
}

func normalizeForm(v reflect.Value, transform string, seen map[uintptr]bool) {
	if !v.IsValid() {
		return
	}
	switch v.Kind() {
	case reflect.String:
		if v.CanSet() {
			s := strings.TrimSpace(v.String())
			switch transform {
			case "lowercase":
				s = strings.ToLower(s)
			case "uppercase":
				s = strings.ToUpper(s)
			}
			v.SetString(s)
		}
	case reflect.Pointer:
		if !v.IsNil() && !seen[v.Pointer()] {
			seen[v.Pointer()] = true
			normalizeForm(v.Elem(), transform, seen)
		}
	case reflect.Slice, reflect.Array:
		for i := range v.Len() {
			normalizeForm(v.Index(i), transform, seen)
		}
	case reflect.Map:
		if v.IsNil() || v.Type().Elem().Kind() != reflect.String {
			return
		}
		type item struct {
			k reflect.Value
			v string
		}
		var items []item
		for it := v.MapRange(); it.Next(); {
			s := strings.TrimSpace(it.Value().String())
			switch transform {
			case "lowercase":
				s = strings.ToLower(s)
			case "uppercase":
				s = strings.ToUpper(s)
			}
			items = append(items, item{it.Key(), s})
		}
		for _, it := range items {
			v.SetMapIndex(it.k, reflect.ValueOf(it.v).Convert(v.Type().Elem()))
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
		for _, m := range planFor(v.Type()).allFields {
			normalizeForm(v.FieldByIndex(m.index), m.transform, seen)
		}
	}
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

func ensurePtr(fv reflect.Value) reflect.Value {
	for fv.Kind() == reflect.Pointer {
		if fv.IsNil() {
			fv.Set(reflect.New(fv.Type().Elem()))
		}
		fv = fv.Elem()
	}
	return fv
}

func fieldByIndexAlloc(v reflect.Value, index []int) reflect.Value {
	for _, i := range index {
		v = ensurePtr(v).Field(i)
	}
	return v
}

func join(prefix, name string) string {
	if prefix == "" {
		return name
	}
	return prefix + "." + name
}

func parseMapKey(kt reflect.Type, s string) (reflect.Value, bool) {
	switch kt.Kind() {
	case reflect.String:
		kv := reflect.New(kt).Elem()
		kv.SetString(s)
		return kv, true
	case reflect.Int, reflect.Int8, reflect.Int16, reflect.Int32, reflect.Int64:
		n, err := strconv.ParseInt(s, 10, kt.Bits())
		if err != nil {
			return reflect.Value{}, false
		}
		kv := reflect.New(kt).Elem()
		kv.SetInt(n)
		return kv, true
	case reflect.Uint, reflect.Uint8, reflect.Uint16, reflect.Uint32, reflect.Uint64:
		n, err := strconv.ParseUint(s, 10, kt.Bits())
		if err != nil {
			return reflect.Value{}, false
		}
		kv := reflect.New(kt).Elem()
		kv.SetUint(n)
		return kv, true
	}
	return reflect.Value{}, false
}

var _ = fmt.Sprint
