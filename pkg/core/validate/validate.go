// Package validate turns request input into typed Go values and checks them
// against declarative rules, in the spirit of Laravel's validator.
//
// Handlers in matex take an *http.Request and return (any, error). Decoding
// JSON by hand, checking every constraint and shaping a 422 response is
// repeated boilerplate with too many places to forget a check. validate
// collapses that into one call: a struct with json tags plus a Rules method
// built with For and FieldOf, then Bind:
//
//	type NewPost struct {
//		Title string  `json:"title"`
//		Body  *string `json:"body"`
//	}
//
//	func (f *NewPost) Rules() validate.Rules {
//		return validate.For(f,
//			validate.FieldOf(&f.Title, validate.Required, validate.Max(255)),
//			validate.FieldOf(&f.Body, validate.Max(10000)),
//		)
//	}
//
//	func createPost(ctx context.Context, r *http.Request) (any, error) {
//		in, err := validate.Bind[NewPost](r)
//		if err != nil {
//			return nil, err
//		}
//		// in.Title and in.Body are decoded, trimmed and validated.
//		return post.New(ctx, in.Title, in.Body), nil
//	}
//
// On failure Bind returns an *errs.Error (KindUnprocessable, code 42200) whose
// Msg is the first message, followed by "(and N more errors)" when there are
// more, and whose Details map fields to messages:
//
//	{"title": ["The title field is required."], "body": ["..."]}
//
// Field names come from the json tag and fall back to the Go name. Nested
// structs and slices report dotted paths such as "author.name" and
// "items.0.name". A field whose JSON type does not match its Go type (a number
// into a string, 1.5 into an int, "abc" into an int) fails with "The x field
// must be a string." and its rules do not run.
//
// Semantics follow Laravel:
//
//   - A string field is trimmed before rules run (Laravel's TrimStrings).
//   - nil pointers and null, empty or whitespace-only strings are blank:
//     Required fails and every other rule is skipped. Zero numbers and false
//     pass Required.
//   - A Required failure stops the rest of that field's rules. Bail as the
//     first rule stops the field after its first failure of any kind.
//   - Rules run in the order they are written; a field keeps all its messages.
//
// Sometimes[T] marks a field a request may omit (a PATCH): when the key is
// absent all of its rules are skipped; when present they run, and Required
// means non-empty. A query field a request omits is skipped the same way
// unless it has an implicit rule such as Required. A transform:"lowercase" or
// transform:"uppercase" tag normalizes string fields before rules run.
//
// The form is modified on purpose: validate trims and transforms values in
// place, so handlers never repeat normalization. Validate checks a form
// without a request; Query binds URL query parameters.
package validate

import (
	"context"
	"errors"
	"fmt"
	"reflect"
	"strconv"
	"strings"

	"github.com/smallnest/matex/pkg/core/errs"
)

// CodeValidation is the business code of the *errs.Error returned when input
// fails validation.
const CodeValidation = 42200

// maxMessagesPerField caps messages kept for one field, so a custom rule that
// fails on many items cannot inflate a 422 response.
const maxMessagesPerField = 32

// Failure is a rule's complaint about a field. Message is a template with
// :attribute, :min, :max, :size, :value, :values and :digits placeholders;
// Replace supplies extra values.
type Failure struct {
	Rule    string
	Message string
	Replace map[string]string
}

// Validate implements Rule. Implicit rules call it on blank fields too.
func (f *Failure) Validate(context.Context, Field) error { return f }

// Error returns a fallback description naming Rule.
func (f *Failure) Error() string {
	if f.Message != "" {
		return f.Message
	}
	return "the " + f.Rule + " rule failed"
}

// Field is what a Rule sees when it runs.
type Field struct {
	// Name is the field's validation path, such as "title" or "items.0.name".
	Name string
	// Value is the decoded value. Pointer fields are dereferenced.
	Value any
	// Empty reports a blank value: nil, empty or whitespace-only text, or an
	// empty slice, array or map.
	Empty bool
	// Present reports whether the input contained the key. Validate, which
	// inspects the struct itself, always sees a present field.
	Present bool

	form         reflect.Value
	otherPresent func(goName string) bool
}

// Other returns the current form field named js (by Go name), dereferenced.
// The second result is false when the form has no such field, when it is nil,
// or when an input omitted it (including an absent Sometimes field).
func (f Field) Other(js string) (any, bool) {
	if !f.form.IsValid() {
		return nil, false
	}
	sf, ok := f.form.Type().FieldByName(js)
	if !ok || !sf.IsExported() {
		return nil, false
	}
	if f.otherPresent != nil && !f.otherPresent(js) {
		return nil, false
	}
	got := f.form.FieldByIndex(sf.Index)
	if isSometimes(got.Type()) {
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

// Rule checks one field. It returns nil when the field passes, a *Failure or
// plain error to report a field message, or an *errs.Error / context error to
// abort validation and reach the caller unchanged.
//
// Rules are skipped for blank fields unless they implement Implicit() bool
// and it returns true. An implicit rule's failure (such as Required's) stops
// the field's remaining rules.
type Rule interface {
	Validate(ctx context.Context, field Field) error
}

// Rules is a form's set of field rules. Build it with For.
type Rules struct {
	form   any
	fields []*FieldRules
}

// FieldRules binds rules to one struct field. Build it with FieldOf.
type FieldRules struct {
	ptr   any
	rules []Rule
}

// For builds the Rules of form, a non-nil pointer to a struct.
func For(form any, fields ...FieldRules) Rules {
	r := Rules{form: form}
	r.fields = make([]*FieldRules, 0, len(fields))
	for i := range fields {
		r.fields = append(r.fields, &fields[i])
	}
	return r
}

// FieldOf binds rules to the field ptr points to. Its name in errors is the
// json tag, or the Go name when untagged. FieldOf panics on a nil ptr.
func FieldOf[T any](ptr *T, rules ...Rule) FieldRules {
	if ptr == nil {
		panic("validate: FieldOf requires a non-nil pointer to a struct field")
	}
	fr := FieldRules{ptr: ptr}
	fr.rules = append(fr.rules, rules...)
	return fr
}

// Error is the validation result: each failed field's path mapped to its
// messages, in field declaration order.
type Error struct {
	// Fields maps a field path to its messages.
	Fields map[string][]string
	order  []string
}

// Error returns the first message, with the count of the rest.
func (e *Error) Error() string {
	return e.Err().Msg
}

// Name returns the first failed field's name, or "" when there are none.
func (e *Error) Name() string {
	if e == nil || len(e.order) == 0 {
		return ""
	}
	return e.order[0]
}

// Err returns an *errs.Error (KindUnprocessable, code 42200) carrying e.Fields
// as its details, or nil when e has no errors.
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
	prev := e.Fields[name]
	if prev == nil {
		prev = make([]string, 0, len(msgs))
	}
	if _, seen := e.Fields[name]; !seen {
		e.order = append(e.order, name)
	}
	e.Fields[name] = append(prev, msgs...)
}

// Validate checks form, a non-nil pointer to a struct with a Rules method,
// without an HTTP request. Pointer fields count as present and zero values as
// blank, so Required fails on them. Plain text is trimmed and transformed in
// place, as Bind does.
func Validate(ctx context.Context, form any) error {
	if !isStructPointer(form) {
		panic(fmt.Sprintf("validate: Validate requires a non-nil pointer to a struct, not %T", form))
	}
	v := reflect.ValueOf(form).Elem()
	normalizeStrings(v)
	return checkForm(ctx, form, nil)
}

type rulesProvider interface {
	Rules() Rules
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
		panic(fmt.Sprintf("validate: %T Rules() must call For with a pointer to the form, as in For(f, ...)", form))
	}
	if reflect.ValueOf(rs.form).Pointer() != reflect.ValueOf(form).Pointer() {
		panic(fmt.Sprintf("validate: %T Rules() passed %T to For; pass the form pointer itself", form, rs.form))
	}
	return rs
}

func isStructPointer(v any) bool {
	rv := reflect.ValueOf(v)
	return rv.IsValid() && rv.Kind() == reflect.Pointer && !rv.IsNil() && rv.Elem().Kind() == reflect.Struct
}

type fieldMeta struct {
	name  string
	index []int
}

func fieldsOf(t reflect.Type) []fieldMeta {
	var out []fieldMeta
	for i := 0; i < t.NumField(); i++ {
		f := t.Field(i)
		if !f.IsExported() {
			continue
		}
		tag, hasTag := f.Tag.Lookup("json")
		name, _, _ := strings.Cut(tag, ",")
		if name == "-" {
			continue
		}
		if f.Anonymous && !hasTag && f.Type.Kind() == reflect.Struct && !isSometimes(f.Type) {
			for _, m := range fieldsOf(f.Type) {
				m.index = append([]int{i}, m.index...)
				out = append(out, m)
			}
			continue
		}
		if name == "" {
			name = f.Name
		}
		out = append(out, fieldMeta{name: name, index: []int{i}})
	}
	return out
}

func allFieldsOf(t reflect.Type) []fieldMeta {
	var out []fieldMeta
	for i := 0; i < t.NumField(); i++ {
		f := t.Field(i)
		if !f.IsExported() {
			continue
		}
		tag, hasTag := f.Tag.Lookup("json")
		name, _, _ := strings.Cut(tag, ",")
		if f.Anonymous && !hasTag && f.Type.Kind() == reflect.Struct && !isSometimes(f.Type) {
			for _, m := range allFieldsOf(f.Type) {
				m.index = append([]int{i}, m.index...)
				out = append(out, m)
			}
			continue
		}
		if name == "" || name == "-" {
			name = f.Name
		}
		out = append(out, fieldMeta{name: name, index: []int{i}})
	}
	return out
}

func findField(form reflect.Value, ptr any) (fieldMeta, reflect.Value) {
	rv := reflect.ValueOf(ptr)
	addr := rv.Pointer()
	for _, m := range fieldsOf(form.Type()) {
		fv := form.FieldByIndex(m.index)
		if fv.CanAddr() && fv.Addr().Pointer() == addr {
			return m, fv
		}
	}
	for _, m := range allFieldsOf(form.Type()) {
		fv := form.FieldByIndex(m.index)
		if fv.CanAddr() && fv.Addr().Pointer() == addr {
			return m, fv
		}
	}
	panic(fmt.Sprintf("validate: field pointer of type %T does not point to a field of %s", ptr, form.Type()))
}

type request struct {
	present map[string]bool
	invalid map[string]string
}

type eval struct {
	req     *request
	visited map[uintptr]bool
}

type entry struct {
	name   string
	value  reflect.Value
	rules  []Rule
	nested bool
}

func (ev eval) run(ctx context.Context, form reflect.Value, target any) error {
	if ctx == nil {
		ctx = context.Background()
	}
	rs := resolveRules(target)
	ev.visited = map[uintptr]bool{}

	e := &Error{}
	for _, en := range ev.planEntries(rs, form) {
		if err := ev.checkEntry(ctx, e, form, en); err != nil {
			return err
		}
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

func (ev eval) planEntries(rs Rules, form reflect.Value) []entry {
	var entries []entry
	for i := range rs.fields {
		fr := rs.fields[i]
		meta, fv := findField(form, fr.ptr)
		if ev.req != nil && ev.req.invalid[meta.name] != "" {
			entries = append(entries, entry{name: meta.name, value: fv})
			continue
		}
		if ev.req != nil && !presentAt(ev.req.present, meta.name) && !implicitOnly(fr.rules) {
			continue
		}
		entries = append(entries, entry{name: meta.name, value: fv, rules: fr.rules})
	}
	ev.walk(form, "", true, func(name string, fv reflect.Value) {
		if name == "" {
			return
		}
		entries = append(entries, entry{name: name, value: fv, nested: true})
	})
	return entries
}

func (ev eval) checkEntry(ctx context.Context, e *Error, form reflect.Value, en entry) error {
	if ev.req != nil {
		if bad := ev.req.invalid[en.name]; bad != "" {
			e.add(en.name, []string{bad})
			return nil
		}
	}
	if en.nested {
		nested, err := ev.runNested(ctx, en.name, en.value)
		if err != nil {
			return err
		}
		for _, nm := range nested {
			e.add(nm.name, nm.msgs)
		}
		return nil
	}
	msgs, err := ev.runField(ctx, form, "", en.name, en.value, en.rules)
	if err != nil {
		return err
	}
	e.add(en.name, msgs)
	return nil
}

func (ev eval) walkSometimes(v reflect.Value, prefix string, onRules func(name string, v reflect.Value)) {
	if !v.FieldByName("Present").Bool() {
		return
	}
	ev.walk(v.FieldByName("Value"), prefix, false, onRules)
}

func (ev eval) onRules(prefix string, v reflect.Value, cb func(name string, v reflect.Value)) {
	if prefix != "" && ev.req != nil && !ev.req.present[prefix] {
		return
	}
	cb(prefix, v)
}

func (ev eval) walk(v reflect.Value, prefix string, root bool, onRules func(name string, v reflect.Value)) {
	t := v.Type()
	switch t.Kind() {
	case reflect.Pointer:
		if v.IsNil() || !root && v.CanAddr() && ev.visited[v.Pointer()] {
			return
		}
		if v.CanAddr() {
			ev.visited[v.Pointer()] = true
		}
		ev.walk(v.Elem(), prefix, false, onRules)
	case reflect.Slice, reflect.Array:
		for i := 0; i < v.Len(); i++ {
			ev.walk(v.Index(i), prefix+"."+strconv.Itoa(i), false, onRules)
		}
	case reflect.Struct:
		if isSometimes(t) {
			ev.walkSometimes(v, prefix, onRules)
			return
		}
		if declaresRules(t) {
			ev.onRules(prefix, v, onRules)
		} else if isScalarStruct(t) {
			return
		}
		for _, m := range fieldsOf(t) {
			name := m.name
			if prefix != "" {
				name = prefix + "." + name
			}
			ev.walk(v.FieldByIndex(m.index), name, false, onRules)
		}
	}
}

func implicitOnly(rules []Rule) bool {
	for _, r := range rules {
		if isImplicit(r) {
			return true
		}
	}
	return false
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

func (ev eval) runField(ctx context.Context, form reflect.Value, formPrefix, name string, fv reflect.Value, rules []Rule) ([]string, error) {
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
		otherPresent = func(goName string) bool {
			sf, ok := form.Type().FieldByName(goName)
			if !ok || !sf.IsExported() {
				return false
			}
			for _, m := range fieldsOf(form.Type()) {
				if len(m.index) == len(sf.Index) && matchIndex(m.index, sf.Index) {
					return ev.req.present[join(formPrefix, m.name)]
				}
			}
			return true
		}
	}
	f := Field{
		Name:         name,
		Value:        value,
		Empty:        empty,
		Present:      present,
		form:         form,
		otherPresent: otherPresent,
	}
	return applyRules(ctx, f, rules)
}

func matchIndex(a, b []int) bool {
	if len(a) != len(b) {
		return false
	}
	for i := range a {
		if a[i] != b[i] {
			return false
		}
	}
	return true
}

func (ev eval) runNested(ctx context.Context, name string, fv reflect.Value) ([]nestedMsg, error) {
	for fv.Kind() == reflect.Pointer {
		if fv.IsNil() {
			return nil, nil
		}
		fv = fv.Elem()
	}
	rs := resolveRules(fv.Addr().Interface())
	var out []nestedMsg
	for i := range rs.fields {
		fr := rs.fields[i]
		meta, inner := findField(fv, fr.ptr)
		fieldPath := name + "." + meta.name
		if ev.req != nil {
			if bad := ev.req.invalid[fieldPath]; bad != "" {
				out = append(out, nestedMsg{fieldPath, []string{bad}})
				continue
			}
			if !ev.req.present[fieldPath] && !implicitOnly(fr.rules) {
				continue
			}
		}
		msgs, err := ev.runField(ctx, fv, name, fieldPath, inner, fr.rules)
		if err != nil {
			return nil, err
		}
		if len(msgs) > 0 {
			out = append(out, nestedMsg{fieldPath, msgs})
		}
	}
	return out, nil
}

type nestedMsg struct {
	name string
	msgs []string
}

func ruleMessage(f Field, err error) (string, bool) {
	var fail *Failure
	if errors.As(err, &fail) {
		return renderMessage(fail.Message, f.Name, fail.Replace), false
	}
	var e *errs.Error
	if errors.As(err, &e) {
		return "", true
	}
	if errors.Is(err, context.Canceled) || errors.Is(err, context.DeadlineExceeded) {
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
		m = renderMessage(m, f.Name, nil)
	}
	return m, false
}

func fail(name string) error {
	return failWith(name, nil)
}

func failWith(name string, replace map[string]string) error {
	return &Failure{Rule: name, Message: lookup(messages, name), Replace: replace}
}

func lookup(msgs map[string]string, name string) string {
	key := name
	for {
		if m, ok := msgs[key]; ok && m != "" {
			return m
		}
		i := strings.LastIndexByte(key, '.')
		if i <= 0 {
			return "The :attribute field is invalid."
		}
		key = key[:i]
	}
}
