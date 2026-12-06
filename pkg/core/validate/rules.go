package validate

import (
	"context"
	"errors"
	"net"
	"net/url"
	"reflect"
	"regexp"
	"slices"
	"strconv"
	"strings"
	"time"
	"unicode"
	"unicode/utf8"

	"github.com/smallnest/matex/pkg/core/errs"
)

// Rules run on the normalized Field.Value: pointers are dereferenced and
// strings trimmed.

type implicitRule interface {
	Implicit() bool
}

type bailRule interface {
	isBail() bool
}

// rule is the built-in rule implementation.
type rule struct {
	name     string
	template string
	repl     map[string]string
	passes   func(ctx context.Context, f Field) bool
	implicit bool
	bail     bool
	sizeKind string
	textOnly bool
}

func (r *rule) Validate(ctx context.Context, f Field) error {
	if r.passes == nil || r.passes(ctx, f) {
		return nil
	}
	name := r.sizeKind
	if name == "" {
		name = r.template
	}
	if name == "" {
		name = r.name
	}
	tmpl := kindTemplate(name, f.Value)
	if r.textOnly {
		if _, ok := asString(f.Value); !ok {
			tmpl = name
		}
	}
	return &Failure{Rule: r.name, Message: lookup(messages, tmpl), Replace: r.repl}
}

func (r *rule) Rule() string   { return r.name }
func (r *rule) Implicit() bool { return r.implicit }
func (r *rule) isBail() bool   { return r.bail }

func isImplicit(r Rule) bool {
	if imp, ok := r.(implicitRule); ok {
		return imp.Implicit()
	}
	return false
}

func isBail(r Rule) bool {
	if b, ok := r.(bailRule); ok {
		return b.isBail()
	}
	return false
}

// Required fails a blank field: nil, null, "" or whitespace, and empty
// slices and maps. Zero numbers and false pass, as an HTML form sends them.
var Required Rule = &rule{
	name:     "required",
	implicit: true,
	passes:   func(_ context.Context, f Field) bool { return !f.Empty },
}

// RequiredIf requires the field when the form field named by goField (its Go
// name) is present and equals value.
func RequiredIf[T comparable](goField string, value T) Rule {
	return &conditional[T]{other: goField, value: value}
}

type conditional[T comparable] struct {
	other string
	value T
}

func (*conditional[T]) Rule() string   { return "required_if" }
func (*conditional[T]) Implicit() bool { return true }

func (c *conditional[T]) Validate(ctx context.Context, f Field) error {
	other, ok := f.Other(c.other)
	if !ok {
		return nil
	}
	if v, match := other.(T); match && v == c.value && f.Empty {
		return Required.Validate(ctx, f)
	}
	return nil
}

// Bail stops validating its field after the first failure, so later rules
// such as a database lookup do not run. Put it first, as in
// FieldOf(&f.Title, Bail, Required, Max(255), UniqueTitle). Other fields
// still validate.
var Bail Rule = &rule{
	name: "bail",
	bail: true,
}

// sizeCheck builds Max, Min, Size or Len. Text measures its character
// count; a number measures its value; a slice, array or map measures its len.
func sizeCheck(kind string, n int, text bool) Rule {
	return &rule{
		name:     kind + "(" + strconv.Itoa(n) + ")",
		repl:     map[string]string{kind: strconv.Itoa(n)},
		sizeKind: kind,
		textOnly: text,
		passes: func(_ context.Context, f Field) bool {
			return checkBound(f.Value, kind, n, text)
		},
	}
}

func checkBound(v any, kind string, n int, textOnly bool) bool {
	if s, ok := asString(v); ok {
		c := utf8.RuneCountInString(s)
		return cmpInt(c, kind, n)
	}
	if textOnly {
		return false
	}
	rv := reflect.ValueOf(v)
	if !rv.IsValid() {
		return false
	}
	switch rv.Kind() {
	case reflect.Slice, reflect.Array, reflect.Map:
		return cmpInt(rv.Len(), kind, n)
	case reflect.Int, reflect.Int8, reflect.Int16, reflect.Int32, reflect.Int64:
		return cmpInt64(rv.Int(), kind, int64(n))
	case reflect.Uint, reflect.Uint8, reflect.Uint16, reflect.Uint32, reflect.Uint64, reflect.Uintptr:
		return cmpUint64(rv.Uint(), kind, n)
	case reflect.Float32, reflect.Float64:
		return cmpFloat(rv.Float(), kind, float64(n))
	}
	return false
}

func cmpInt(got int, kind string, bound int) bool {
	return cmpInt64(int64(got), kind, int64(bound))
}

func cmpInt64(got int64, kind string, bound int64) bool {
	switch kind {
	case "max":
		return got <= bound
	case "min":
		return got >= bound
	default:
		return got == bound
	}
}

func cmpUint64(got uint64, kind string, bound int) bool {
	switch kind {
	case "max":
		return bound >= 0 && got <= uint64(bound)
	case "min":
		return bound <= 0 || got >= uint64(bound)
	default:
		return bound >= 0 && got == uint64(bound)
	}
}

func cmpFloat(got float64, kind string, bound float64) bool {
	switch kind {
	case "max":
		return got <= bound
	case "min":
		return got >= bound
	default:
		return got == bound
	}
}

// Max fails text longer than n characters, a number greater than n, or a
// collection with more than n items.
func Max(n int) Rule { return sizeCheck("max", n, false) }

// Min fails text shorter than n characters, a number less than n, or a
// collection with fewer than n items.
func Min(n int) Rule { return sizeCheck("min", n, false) }

// Size requires exactly n characters, a number equal to n, or a collection of
// len n.
func Size(n int) Rule { return sizeCheck("size", n, false) }

// Len requires exactly n characters. It accepts only text, so Len[Name](50)
// states that the field is a string.
func Len[T ~string](n int) Rule { return sizeCheck("size", n, true) }

// Between requires text of min to max characters, a number from min to max,
// or a collection of len min to max.
func Between(min, max int) Rule {
	return &rule{
		name:     "between(" + strconv.Itoa(min) + "," + strconv.Itoa(max) + ")",
		template: "between",
		repl:     map[string]string{"min": strconv.Itoa(min), "max": strconv.Itoa(max)},
		sizeKind: "between",
		passes: func(_ context.Context, f Field) bool {
			return checkBound(f.Value, "min", min, false) && checkBound(f.Value, "max", max, false)
		},
	}
}

// textRule builds a rule that checks text; a non-text field fails it.
func textRule(name string, passes func(s string) bool) Rule {
	return &rule{
		name: name,
		passes: func(_ context.Context, f Field) bool {
			s, ok := asString(f.Value)
			return ok && passes(s)
		},
	}
}

// Email requires a valid email address.
var Email = textRule("email", func(s string) bool {
	at := strings.LastIndexByte(s, '@')
	return at > 0 && at < len(s)-1 && !strings.ContainsAny(s, " \t\r\n,;\"<>") &&
		strings.Contains(s[at+1:], ".") && !strings.HasPrefix(s[at+1:], ".") && !strings.HasSuffix(s[at+1:], ".")
})

// URL requires an absolute URL with an http, https or ftp scheme.
var URL = textRule("url", func(s string) bool {
	u, err := url.Parse(s)
	return err == nil && u.Host != "" && (u.Scheme == "http" || u.Scheme == "https" || u.Scheme == "ftp")
})

// UUID requires a canonical 8-4-4-4-12 hexadecimal UUID.
var UUID = textRule("uuid", func(s string) bool {
	parts := strings.Split(s, "-")
	if len(parts) != 5 || len(parts[0]) != 8 || len(parts[1]) != 4 || len(parts[2]) != 4 || len(parts[3]) != 4 || len(parts[4]) != 12 {
		return false
	}
	for _, p := range parts {
		for _, c := range p {
			if !('0' <= c && c <= '9' || 'a' <= c && c <= 'f' || 'A' <= c && c <= 'F') {
				return false
			}
		}
	}
	return true
})

// Alpha requires only letters.
var Alpha = textRule("alpha", func(s string) bool {
	return strings.IndexFunc(s, func(r rune) bool { return !unicode.IsLetter(r) }) < 0
})

// AlphaNum requires only letters and digits.
var AlphaNum = textRule("alpha_num", func(s string) bool {
	return strings.IndexFunc(s, func(r rune) bool { return !unicode.IsLetter(r) && !unicode.IsDigit(r) }) < 0
})

// Numeric requires a number: text made of digits and at most one decimal
// point, or a numeric Go value.
var Numeric Rule = &rule{
	name: "numeric",
	passes: func(_ context.Context, f Field) bool {
		if s, ok := asString(f.Value); ok {
			digits, dots := 0, 0
			for _, c := range s {
				switch {
				case c >= '0' && c <= '9':
					digits++
				case c == '.':
					dots++
				default:
					return false
				}
			}
			return digits > 0 && dots <= 1
		}
		rv := reflect.ValueOf(f.Value)
		switch rv.Kind() {
		case reflect.Int, reflect.Int8, reflect.Int16, reflect.Int32, reflect.Int64,
			reflect.Uint, reflect.Uint8, reflect.Uint16, reflect.Uint32, reflect.Uint64, reflect.Uintptr,
			reflect.Float32, reflect.Float64:
			return true
		}
		return false
	},
}

// Boolean requires a bool field. Binding already rejects other JSON types,
// so the rule documents intent.
var Boolean Rule = &rule{
	name: "boolean",
	passes: func(_ context.Context, f Field) bool {
		_, ok := f.Value.(bool)
		return ok
	},
}

// List requires a list field: a slice or an array. Binding already rejects a
// JSON object or scalar for a slice field, so the rule documents intent.
var List Rule = &rule{
	name: "list",
	passes: func(_ context.Context, f Field) bool {
		rv := reflect.ValueOf(f.Value)
		return rv.Kind() == reflect.Slice || rv.Kind() == reflect.Array
	},
}

// Digits requires exactly n digits. For an integer field it requires n
// digits in the number's non-negative decimal form.
func Digits(n int) Rule {
	return &rule{
		name:     "digits(" + strconv.Itoa(n) + ")",
		template: "digits",
		repl:     map[string]string{"digits": strconv.Itoa(n)},
		passes: func(_ context.Context, f Field) bool {
			s, ok := asString(f.Value)
			if !ok {
				rv := reflect.ValueOf(f.Value)
				switch rv.Kind() {
				case reflect.Int, reflect.Int8, reflect.Int16, reflect.Int32, reflect.Int64:
					v := rv.Int()
					if v < 0 {
						return false
					}
					s, ok = strconv.FormatInt(v, 10), true
				case reflect.Uint, reflect.Uint8, reflect.Uint16, reflect.Uint32, reflect.Uint64, reflect.Uintptr:
					s, ok = strconv.FormatUint(rv.Uint(), 10), true
				}
			}
			if !ok || len(s) != n {
				return false
			}
			for _, c := range s {
				if c < '0' || c > '9' {
					return false
				}
			}
			return true
		},
	}
}

// InValues requires the value to be one of allowed. Pass the form field's type.
func InValues[T comparable](allowed ...T) Rule { return &inRule[T]{values: allowed} }

// NotInValues requires the value to be none of disallowed.
func NotInValues[T comparable](disallowed ...T) Rule {
	return &inRule[T]{values: disallowed, negate: true}
}

type inRule[T comparable] struct {
	values []T
	negate bool
}

func (r *inRule[T]) Rule() string { return "in" }

func (r *inRule[T]) Validate(_ context.Context, f Field) error {
	v, ok := f.Value.(T)
	if !ok {
		return fail("in")
	}
	if slices.Contains(r.values, v) == r.negate {
		return fail("in")
	}
	return nil
}

// IP requires an IPv4 or IPv6 address.
var IP = textRule("ip", func(s string) bool { return net.ParseIP(s) != nil })

// IPV4 requires an IPv4 address.
var IPV4 = textRule("ipv4", func(s string) bool {
	ip := net.ParseIP(s)
	return ip != nil && ip.To4() != nil && !strings.Contains(s, ":")
})

// Date requires a YYYY-MM-DD calendar date.
var Date = textRule("date", func(s string) bool {
	_, err := time.Parse("2006-01-02", s)
	return err == nil
})

// DateTime requires an RFC 3339 timestamp such as 2026-12-05T10:30:00Z.
var DateTime = textRule("date_time", func(s string) bool {
	_, err := time.Parse(time.RFC3339, s)
	return err == nil && strings.Contains(s, "T")
})

// Regexp requires text matching re; msg is the message on failure.
func Regexp(re *regexp.Regexp, msg string) Rule {
	return &regexpRule{re: re, msg: msg}
}

type regexpRule struct {
	re  *regexp.Regexp
	msg string
}

func (r *regexpRule) Rule() string { return "regexp" }

func (r *regexpRule) Validate(_ context.Context, f Field) error {
	if s, ok := asString(f.Value); ok && r.re.MatchString(s) {
		return nil
	}
	if r.msg != "" {
		return &Failure{Rule: "regexp", Message: r.msg}
	}
	return fail("regexp")
}

func textWith(name, s string, passes func(v, s string) bool) Rule {
	return &rule{
		name:     name + "(" + s + ")",
		template: name,
		repl:     map[string]string{"value": s},
		passes: func(_ context.Context, f Field) bool {
			v, ok := asString(f.Value)
			return ok && passes(v, s)
		},
	}
}

// Contains requires text to contain s.
func Contains(s string) Rule { return textWith("contains", s, strings.Contains) }

// StartsWith requires text to start with s.
func StartsWith(s string) Rule { return textWith("starts_with", s, strings.HasPrefix) }

// EndsWith requires text to end with s.
func EndsWith(s string) Rule { return textWith("ends_with", s, strings.HasSuffix) }

// Same requires the value to equal the value of the form field named by
// goField (its Go name), such as a password confirmation. The message shows
// :other as that field's JSON name.
func Same[T comparable](goField string) Rule { return &sameRule[T]{field: goField} }

type sameRule[T comparable] struct{ field string }

func (r *sameRule[T]) Rule() string { return "same" }

func (r *sameRule[T]) Validate(_ context.Context, f Field) error {
	other, ok := f.Other(r.field)
	if ok {
		if v, match := other.(T); match && f.Value == any(v) {
			return nil
		}
	}
	return failWith("same", map[string]string{"other": otherName(f, r.field)})
}

func otherName(f Field, goName string) string {
	if f.form.IsValid() {
		if sf, ok := f.form.Type().FieldByName(goName); ok && sf.IsExported() {
			for _, m := range fieldsOf(f.form.Type()) {
				if slices.Equal(m.index, sf.Index) {
					return m.name
				}
			}
		}
	}
	return goName
}

// EachOf applies rules to every element of a list field. Put Bail first to
// stop after the first failing element: EachOf(Bail, Max(10)).
func EachOf(rules ...Rule) Rule {
	return &eachRule{rules: slices.Clone(rules)}
}

type eachRule struct{ rules []Rule }

func (r *eachRule) Rule() string { return "each" }

func (r *eachRule) Validate(ctx context.Context, f Field) error {
	rv := reflect.ValueOf(f.Value)
	if rv.Kind() != reflect.Slice && rv.Kind() != reflect.Array {
		return fail("list")
	}
	bail := len(r.rules) > 0 && isBail(r.rules[0])
	var msgs []string
	for i := 0; i < rv.Len(); i++ {
		item := rv.Index(i)
		val, empty := normalize(item)
		elem := Field{
			Name:         f.Name + "." + strconv.Itoa(i),
			Value:        val,
			Empty:        empty,
			Present:      f.Present,
			form:         f.form,
			otherPresent: f.otherPresent,
		}
		got, err := applyRules(ctx, elem, r.rules)
		if err != nil {
			return err
		}
		for _, m := range got {
			msgs = append(msgs, strings.ReplaceAll(m, elem.Name, f.Name))
			if len(msgs) >= maxMessagesPerField {
				return &elementMessages{msgs: msgs}
			}
		}
		if bail && len(got) > 0 {
			break
		}
	}
	if len(msgs) > 0 {
		return &elementMessages{msgs: msgs}
	}
	return nil
}

type elementMessages struct{ msgs []string }

func (e *elementMessages) Error() string             { return strings.Join(e.msgs, " ") }
func (e *elementMessages) ElementMessages() []string { return e.msgs }

// When applies rule only when cond returns true for this request, such as
// a feature check on ctx. A When around Required still runs on blank fields.
func When(cond func(ctx context.Context) bool, rule Rule) Rule {
	return &whenRule{cond: cond, rule: rule}
}

type whenRule struct {
	cond func(context.Context) bool
	rule Rule
}

func (r *whenRule) Rule() string { return "when(" + ruleName(r.rule) + ")" }

func (r *whenRule) Implicit() bool {
	return isImplicit(r.rule)
}

func (r *whenRule) Validate(ctx context.Context, f Field) error {
	if r.cond(ctx) && r.rule != nil {
		return r.rule.Validate(ctx, f)
	}
	return nil
}

// Func runs fn as a custom rule. Return nil to pass, a *Failure or plain error
// to report a field message (with ":attribute" and ":value" replaced), or an
// *errs.Error / context error to abort validation and reach the caller.
func Func(fn func(ctx context.Context, value any) error) Rule { return &funcRule{fn: fn} }

type funcRule struct {
	fn func(ctx context.Context, value any) error
}

func (r *funcRule) Rule() string { return "func" }

func (r *funcRule) Validate(ctx context.Context, f Field) error {
	return r.fn(ctx, f.Value)
}

// WithMessage replaces a rule's failure message with msg while keeping any
// placeholder replacements such as :min, :max or :other.
func WithMessage(failed Rule, msg string) Rule {
	return &messageRule{rule: failed, msg: msg}
}

type messageRule struct {
	rule Rule
	msg  string
}

func (r *messageRule) Rule() string   { return ruleName(r.rule) }
func (r *messageRule) Implicit() bool { return isImplicit(r.rule) }

func (r *messageRule) Validate(ctx context.Context, f Field) error {
	err := r.rule.Validate(ctx, f)
	if err == nil {
		return nil
	}
	var e *errs.Error
	if errors.As(err, &e) || errors.Is(err, context.Canceled) || errors.Is(err, context.DeadlineExceeded) {
		return err
	}
	var fail *Failure
	if errors.As(err, &fail) {
		return &Failure{Rule: ruleName(r.rule), Message: r.msg, Replace: fail.Replace}
	}
	return &Failure{Rule: ruleName(r.rule), Message: r.msg}
}

func ruleName(r Rule) string {
	if r == nil {
		return "<nil>"
	}
	if n, ok := r.(interface{ Rule() string }); ok {
		return n.Rule()
	}
	return reflect.TypeOf(r).String()
}

// applyRules runs rules over one field value. Bail, presence and blank
// semantics live here so a field and an EachOf element behave the same.
func applyRules(ctx context.Context, f Field, rules []Rule) ([]string, error) {
	var msgs []string
	bail := false
	for _, r := range rules {
		for {
			wr, ok := r.(*whenRule)
			if !ok {
				break
			}
			if !wr.cond(ctx) {
				r = nil
				break
			}
			r = wr.rule
		}
		if r == nil {
			continue
		}
		if isBail(r) {
			bail = true
			continue
		}
		implicit := isImplicit(r)
		if f.Empty && !implicit {
			continue
		}
		err := r.Validate(ctx, f)
		if err == nil {
			continue
		}
		if em, ok := err.(interface{ ElementMessages() []string }); ok {
			for _, m := range em.ElementMessages() {
				msgs = append(msgs, m)
				if len(msgs) >= maxMessagesPerField {
					break
				}
			}
			if bail || len(msgs) >= maxMessagesPerField {
				break
			}
			continue
		}
		m, abort := ruleMessage(f, err)
		if abort {
			return nil, err
		}
		msgs = append(msgs, m)
		if bail || implicit || len(msgs) >= maxMessagesPerField {
			break
		}
	}
	return msgs, nil
}

func kindTemplate(name string, v any) string {
	switch name {
	case "max", "min", "size", "between":
	default:
		return name
	}
	if _, ok := asString(v); ok {
		return name + ".string"
	}
	rv := reflect.ValueOf(v)
	if rv.IsValid() {
		switch rv.Kind() {
		case reflect.Slice, reflect.Array, reflect.Map:
			return name + ".array"
		}
	}
	return name + ".numeric"
}

func asString(v any) (string, bool) {
	rv := reflect.ValueOf(v)
	if !rv.IsValid() || rv.Kind() != reflect.String {
		return "", false
	}
	return rv.String(), true
}
