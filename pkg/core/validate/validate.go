package validate

import (
	"context"
	"errors"
	"fmt"
	"reflect"
	"slices"
	"strconv"
	"strings"

	"github.com/smallnest/matex/pkg/core/errs"
)

const (
	CodeValidation      = 42200
	maxMessagesPerField = 32
)

var messages = map[string]string{
	"required":        "The :attribute field is required.",
	"string":          "The :attribute field must be a string.",
	"integer":         "The :attribute field must be an integer.",
	"numeric":         "The :attribute field must be a number.",
	"boolean":         "The :attribute field must be true or false.",
	"array":           "The :attribute field must be an array.",
	"list":            "The :attribute field must be an array.",
	"object":          "The :attribute field must be an object.",
	"invalid":         "The :attribute field is invalid.",
	"email":           "The :attribute field must be a valid email address.",
	"url":             "The :attribute field must be a valid URL.",
	"uuid":            "The :attribute field must be a valid UUID.",
	"alpha":           "The :attribute field must only contain letters.",
	"alpha_num":       "The :attribute field must only contain letters and numbers.",
	"digits":          "The :attribute field must be :digits digits.",
	"in":              "The selected :attribute is invalid.",
	"ip":              "The :attribute field must be a valid IP address.",
	"ipv4":            "The :attribute field must be a valid IPv4 address.",
	"date":            "The :attribute field must be a valid date.",
	"date_time":       "The :attribute field must be a valid date.",
	"regex":           "The :attribute field format is invalid.",
	"regexp":          "The :attribute field format is invalid.",
	"contains":        "The :attribute field must contain :value.",
	"starts_with":     "The :attribute field must start with :value.",
	"ends_with":       "The :attribute field must end with :value.",
	"same":            "The :attribute field must match :other.",
	"custom":          "The :attribute field is invalid.",
	"max":             "The :attribute field must not be greater than :max.",
	"max.string":      "The :attribute field must not be greater than :max characters.",
	"max.numeric":     "The :attribute field must not be greater than :max.",
	"max.array":       "The :attribute field must not have more than :max items.",
	"min.string":      "The :attribute field must be at least :min characters.",
	"min.numeric":     "The :attribute field must be at least :min.",
	"min.array":       "The :attribute field must have at least :min items.",
	"size":            "The :attribute field must have the correct size.",
	"size.string":     "The :attribute field must be :size characters.",
	"size.numeric":    "The :attribute field must be :size.",
	"size.array":      "The :attribute field must contain :size items.",
	"between":         "The :attribute field is invalid.",
	"between.string":  "The :attribute field must be between :min and :max characters.",
	"between.numeric": "The :attribute field must be between :min and :max.",
	"between.array":   "The :attribute field must have between :min and :max items.",
}

func renderMessage(tmpl, attribute string, replace map[string]string) string {
	s := strings.ReplaceAll(tmpl, ":attribute", attribute)
	for k, v := range replace {
		s = strings.ReplaceAll(s, ":"+k, v)
	}
	return s
}

type Failure struct {
	Rule    string
	Message string
	Replace map[string]string
}

func (f *Failure) Validate(context.Context, Field) error { return f }

func (f *Failure) Error() string {
	if f.Message != "" {
		return f.Message
	}
	return "the " + f.Rule + " rule failed"
}

type Field struct {
	Name    string
	Value   any
	Empty   bool
	Present bool

	form         reflect.Value
	otherPresent func(goName string) bool
}

func (f Field) Other(js string) (any, bool) {
	if !f.form.IsValid() {
		return nil, false
	}
	m := planFor(f.form.Type()).byGo[js]
	if m == nil {
		return nil, false
	}
	if f.otherPresent != nil && !f.otherPresent(js) {
		return nil, false
	}
	got := f.form.FieldByIndex(m.index)
	if m.isSometimes {
		if !got.FieldByName("Present").Bool() {
			return nil, false
		}
		got = got.FieldByName("Value")
	}
	for got.Kind() == reflect.Pointer {
		if got.IsNil() {
			return nil, false
		}
		got = got.Elem()
	}
	return got.Interface(), true
}

type Rule interface {
	Validate(ctx context.Context, field Field) error
}

type Rules struct {
	form   any
	fields []*FieldRules
}

type FieldRules struct {
	ptr   any
	rules []Rule
}

func For(form any, fields ...FieldRules) Rules {
	out := make([]*FieldRules, 0, len(fields))
	for i := range fields {
		out = append(out, &fields[i])
	}
	return Rules{form: form, fields: out}
}

func FieldOf[T any](ptr *T, rules ...Rule) FieldRules {
	if ptr == nil {
		panic("validate: FieldOf requires a non-nil pointer to a struct field")
	}
	return FieldRules{ptr: ptr, rules: slices.Clone(rules)}
}

type Error struct {
	Fields map[string][]string
	order  []string
}

func (e *Error) Error() string { return e.Err().Msg }

func (e *Error) Unwrap() error {
	if err := e.Err(); err != nil {
		return err
	}
	return nil
}

func (e *Error) Name() string {
	if e == nil || len(e.order) == 0 {
		return ""
	}
	return e.order[0]
}

func (e *Error) Err() *errs.Error {
	if e == nil || len(e.order) == 0 {
		return nil
	}
	count := 0
	for _, msgs := range e.Fields {
		count += len(msgs)
	}
	msg := e.Fields[e.order[0]][0]
	if count > 1 {
		noun := "errors"
		if count == 2 {
			noun = "error"
		}
		msg = fmt.Sprintf("%s (and %d more %s)", msg, count-1, noun)
	}
	return errs.WithDetails(errs.Unprocessable(CodeValidation, "%s", msg), e.Fields)
}

func (e *Error) add(name string, msgs []string) {
	if len(msgs) == 0 {
		return
	}
	if e.Fields == nil {
		e.Fields = map[string][]string{}
	}
	if _, seen := e.Fields[name]; !seen {
		e.order = append(e.order, name)
	}
	e.Fields[name] = append(e.Fields[name], msgs...)
}

// Validate checks form (a non-nil struct pointer implementing Rules) without HTTP.
func Validate(ctx context.Context, form any) error {
	if !isStructPointer(form) {
		panic(fmt.Sprintf("validate: Validate requires a non-nil pointer to a struct, not %T", form))
	}
	normalizeStrings(reflect.ValueOf(form).Elem())
	return checkForm(ctx, form, nil)
}

type rulesProvider interface{ Rules() Rules }

func isStructPointer(v any) bool {
	rv := reflect.ValueOf(v)
	return rv.IsValid() && rv.Kind() == reflect.Pointer && !rv.IsNil() && rv.Elem().Kind() == reflect.Struct
}

func resolveRules(form any) Rules {
	p, ok := form.(rulesProvider)
	if !ok {
		panic(fmt.Sprintf("validate: %T must declare a Rules() method", form))
	}
	rs := p.Rules()
	if rs.form == nil {
		rs.form = form
	}
	if !isStructPointer(rs.form) {
		panic(fmt.Sprintf("validate: %T Rules() must call For with a pointer to the form", form))
	}
	if reflect.ValueOf(rs.form).Pointer() != reflect.ValueOf(form).Pointer() {
		panic(fmt.Sprintf("validate: %T Rules() passed %T to For; pass the form pointer itself", form, rs.form))
	}
	return rs
}

func findField(form reflect.Value, ptr any) (*fieldMeta, reflect.Value) {
	rv := reflect.ValueOf(ptr)
	addr := rv.Pointer()
	base := form.Addr().Pointer()
	p := planFor(form.Type())
	if m := p.byOffset[addr-base]; m != nil {
		fv := form.FieldByIndex(m.index)
		if fv.CanAddr() && fv.Addr().Pointer() == addr {
			return m, fv
		}
	}
	for _, m := range p.allFields {
		fv := form.FieldByIndex(m.index)
		if fv.CanAddr() && fv.Addr().Pointer() == addr {
			return m, fv
		}
	}
	panic(fmt.Sprintf("validate: field pointer of type %T does not point to a field of %s", ptr, form.Type()))
}

type request struct {
	present    map[string]bool
	invalid    map[string]string
	sliceElems int
}

type eval struct {
	req     *request
	visited map[uintptr]bool
}

func checkForm(ctx context.Context, form any, req *request) error {
	v := reflect.ValueOf(form)
	if !isStructPointer(form) {
		return nil
	}
	if ctx == nil {
		ctx = context.Background()
	}
	return (&eval{req: req, visited: map[uintptr]bool{}}).run(ctx, v.Elem(), form)
}

func (ev *eval) run(ctx context.Context, form reflect.Value, target any) error {
	e := &Error{}
	if declaresRules(form.Type()) {
		rs := resolveRules(target)
		for _, fr := range rs.fields {
			m, fv := findField(form, fr.ptr)
			if ev.req != nil {
				if bad := ev.req.invalid[m.name]; bad != "" {
					e.add(m.name, []string{bad})
					continue
				}
				if !presentAt(ev.req.present, m.name) && !implicitOnly(fr.rules) {
					continue
				}
			}
			msgs, err := ev.runField(ctx, form, "", m.name, fv, fr.rules)
			if err != nil {
				return err
			}
			e.add(m.name, msgs)
		}
	}

	var walkErr error
	ev.walk(form, "", true, func(name string, fv reflect.Value) {
		if walkErr != nil || name == "" {
			return
		}
		msgs, err := ev.runNested(ctx, name, fv)
		if err != nil {
			walkErr = err
			return
		}
		for _, nm := range msgs {
			e.add(nm.name, nm.msgs)
		}
	})
	if walkErr != nil {
		return walkErr
	}
	if ev.req != nil {
		for _, path := range sortedNames(ev.req.invalid) {
			if _, seen := e.Fields[path]; !seen {
				e.add(path, []string{ev.req.invalid[path]})
			}
		}
	}
	if len(e.order) == 0 {
		return nil
	}
	return e
}

type nestedMsg struct {
	name string
	msgs []string
}

func (ev *eval) walk(v reflect.Value, prefix string, root bool, onRules func(name string, v reflect.Value)) {
	t := v.Type()
	switch t.Kind() {
	case reflect.Pointer:
		if v.IsNil() {
			return
		}
		ptr := v.Pointer()
		if !root && ev.visited[ptr] {
			return
		}
		ev.visited[ptr] = true
		defer delete(ev.visited, ptr)
		ev.walk(v.Elem(), prefix, false, onRules)
	case reflect.Slice, reflect.Array:
		for i := range v.Len() {
			ev.walk(v.Index(i), join(prefix, strconv.Itoa(i)), false, onRules)
		}
	case reflect.Map:
		if v.IsNil() {
			return
		}
		type entryKey struct {
			s string
			k reflect.Value
		}
		keys := make([]entryKey, 0, v.Len())
		for _, k := range v.MapKeys() {
			keys = append(keys, entryKey{fmt.Sprint(k.Interface()), k})
		}
		slices.SortFunc(keys, func(a, b entryKey) int { return strings.Compare(a.s, b.s) })
		for _, ek := range keys {
			ev.walk(v.MapIndex(ek.k), join(prefix, ek.s), false, onRules)
		}
	case reflect.Struct:
		if isSometimes(t) {
			if v.FieldByName("Present").Bool() {
				ev.walk(v.FieldByName("Value"), prefix, false, onRules)
			}
			return
		}
		if declaresRules(t) {
			if prefix == "" || ev.req == nil || ev.req.present[prefix] {
				onRules(prefix, v)
			}
		} else if isScalarStruct(t) {
			return
		}
		for _, m := range planFor(t).jsonFields {
			ev.walk(v.FieldByIndex(m.index), join(prefix, m.name), false, onRules)
		}
	}
}

func (ev *eval) runField(ctx context.Context, form reflect.Value, formPrefix, name string, fv reflect.Value, rules []Rule) ([]string, error) {
	present := ev.req == nil || ev.req.present[name]
	if isSometimes(fv.Type()) {
		if !fv.FieldByName("Present").Bool() {
			return nil, nil
		}
		present = true
		fv = fv.FieldByName("Value")
	}
	value, empty := normalize(fv)
	var otherPresent func(string) bool
	if ev.req != nil {
		p := planFor(form.Type())
		otherPresent = func(goName string) bool {
			m := p.byGo[goName]
			if m == nil {
				return false
			}
			return ev.req.present[join(formPrefix, m.name)]
		}
	}
	return applyRules(ctx, Field{Name: name, Value: value, Empty: empty, Present: present, form: form, otherPresent: otherPresent}, rules)
}

func (ev *eval) runNested(ctx context.Context, name string, fv reflect.Value) ([]nestedMsg, error) {
	for fv.Kind() == reflect.Pointer {
		if fv.IsNil() {
			return nil, nil
		}
		fv = fv.Elem()
	}
	if !fv.CanAddr() {
		cp := reflect.New(fv.Type())
		cp.Elem().Set(fv)
		fv = cp.Elem()
	}
	rs := resolveRules(fv.Addr().Interface())
	var out []nestedMsg
	for _, fr := range rs.fields {
		m, inner := findField(fv, fr.ptr)
		fp := name + "." + m.name
		if ev.req != nil {
			if bad := ev.req.invalid[fp]; bad != "" {
				out = append(out, nestedMsg{fp, []string{bad}})
				continue
			}
			if !ev.req.present[fp] && !implicitOnly(fr.rules) {
				continue
			}
		}
		msgs, err := ev.runField(ctx, fv, name, fp, inner, fr.rules)
		if err != nil {
			return nil, err
		}
		if len(msgs) > 0 {
			out = append(out, nestedMsg{fp, msgs})
		}
	}
	return out, nil
}

func sortedNames(m map[string]string) []string {
	names := make([]string, 0, len(m))
	for k := range m {
		names = append(names, k)
	}
	slices.Sort(names)
	return names
}

func implicitOnly(rules []Rule) bool {
	return slices.ContainsFunc(rules, isImplicit)
}

func presentAt(sent map[string]bool, name string) bool {
	for {
		if sent[name] {
			return true
		}
		i := strings.LastIndexByte(name, '.')
		if i < 0 {
			return false
		}
		name = name[:i]
	}
}

func ruleMessage(f Field, err error) (string, bool) {
	var fErr *Failure
	if errors.As(err, &fErr) {
		return renderMessage(fErr.Message, f.Name, fErr.Replace), false
	}
	var e *errs.Error
	if errors.As(err, &e) || errors.Is(err, context.Canceled) || errors.Is(err, context.DeadlineExceeded) {
		return "", true
	}
	if em, ok := err.(interface{ ElementMessages() []string }); ok {
		return strings.Join(em.ElementMessages(), " "), false
	}
	if um, ok := err.(interface{ Unwrap() []error }); ok {
		var msgs []string
		for _, item := range um.Unwrap() {
			m, abort := ruleMessage(f, item)
			if abort {
				return "", true
			}
			msgs = append(msgs, m)
		}
		return strings.Join(msgs, " "), false
	}
	m := err.Error()
	if strings.Contains(m, ":attribute") || strings.Contains(m, ":value") {
		val := ""
		if !f.Empty && f.Value != nil {
			val = fmt.Sprint(f.Value)
		}
		m = renderMessage(m, f.Name, map[string]string{"value": val})
	}
	return m, false
}

func lookup(msgs map[string]string, name string) string {
	for key := name; ; {
		if m := msgs[key]; m != "" {
			return m
		}
		i := strings.LastIndexByte(key, '.')
		if i <= 0 {
			return "The :attribute field is invalid."
		}
		key = key[:i]
	}
}
