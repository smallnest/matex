package validate

import (
	"context"
	"errors"
	"math"
	"net"
	"net/mail"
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

type implicitRule interface{ Implicit() bool }
type bailRule interface{ isBail() bool }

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

func (r *rule) Rule() string   { return r.name }
func (r *rule) Implicit() bool { return r.implicit }
func (r *rule) isBail() bool   { return r.bail }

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

var (
	// Required fails a blank field: nil, null, empty/whitespace text, empty slice/map/array.
	Required Rule = &rule{
		name:     "required",
		implicit: true,
		passes:   func(_ context.Context, f Field) bool { return !f.Empty },
	}
	// Bail stops validating its field after the first failure.
	Bail Rule = &rule{name: "bail", bail: true}
)

// RequiredIf requires the field when goField is present and equals value.
func RequiredIf[T comparable](goField string, value T) Rule {
	return &rule{
		name:     "required_if",
		implicit: true,
		template: "required",
		passes: func(_ context.Context, f Field) bool {
			other, ok := f.Other(goField)
			if !ok {
				return true
			}
			v, match := coerceComparable[T](other)
			if !match || v != value {
				return true
			}
			return !f.Empty
		},
	}
}

func sizeCheck(kind string, n int, text bool) Rule {
	return &rule{
		name:     kind + "(" + strconv.Itoa(n) + ")",
		repl:     map[string]string{kind: strconv.Itoa(n)},
		sizeKind: kind,
		textOnly: text,
		passes:   func(_ context.Context, f Field) bool { return checkBound(f.Value, kind, n, text) },
	}
}

func Max(n int) Rule            { return sizeCheck("max", n, false) }
func Min(n int) Rule            { return sizeCheck("min", n, false) }
func Size(n int) Rule           { return sizeCheck("size", n, false) }
func Len[T ~string](n int) Rule { return sizeCheck("size", n, true) }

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

func checkBound(v any, kind string, n int, textOnly bool) bool {
	if s, ok := asString(v); ok {
		return cmpBound(int64(utf8.RuneCountInString(s)), kind, int64(n))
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
		return cmpBound(int64(rv.Len()), kind, int64(n))
	case reflect.Int, reflect.Int8, reflect.Int16, reflect.Int32, reflect.Int64:
		return cmpBound(rv.Int(), kind, int64(n))
	case reflect.Uint, reflect.Uint8, reflect.Uint16, reflect.Uint32, reflect.Uint64, reflect.Uintptr:
		got := rv.Uint()
		switch kind {
		case "max":
			return n >= 0 && got <= uint64(n)
		case "min":
			return n <= 0 || got >= uint64(n)
		default:
			return n >= 0 && got == uint64(n)
		}
	case reflect.Float32, reflect.Float64:
		got := rv.Float()
		if math.IsNaN(got) {
			return false
		}
		switch kind {
		case "max":
			return got <= float64(n)
		case "min":
			return got >= float64(n)
		default:
			return got == float64(n)
		}
	}
	return false
}

func cmpBound(got int64, kind string, bound int64) bool {
	switch kind {
	case "max":
		return got <= bound
	case "min":
		return got >= bound
	default:
		return got == bound
	}
}

func textRule(name string, passes func(s string) bool) Rule {
	return &rule{
		name: name,
		passes: func(_ context.Context, f Field) bool {
			s, ok := asString(f.Value)
			return ok && passes(s)
		},
	}
}

var Email = textRule("email", isValidEmail)

func isValidEmail(s string) bool {
	if strings.ContainsAny(s, " \t\r\n,;\"<>") {
		return false
	}
	at := strings.LastIndexByte(s, '@')
	if at <= 0 || at >= len(s)-1 {
		return false
	}
	domain := s[at+1:]
	if !strings.Contains(domain, ".") || strings.HasPrefix(domain, ".") || strings.HasSuffix(domain, ".") || strings.Contains(domain, "..") {
		return false
	}
	addr, err := mail.ParseAddress(s)
	return err == nil && addr.Address == s
}

var URL = textRule("url", func(s string) bool {
	if strings.ContainsAny(s, " \t\r\n") {
		return false
	}
	u, err := url.Parse(s)
	if err != nil || u.Hostname() == "" {
		return false
	}
	if u.Scheme != "http" && u.Scheme != "https" && u.Scheme != "ftp" {
		return false
	}
	if port := u.Port(); port != "" {
		n, err := strconv.Atoi(port)
		if err != nil || n < 1 || n > 65535 {
			return false
		}
	}
	return true
})

var UUID = textRule("uuid", func(s string) bool {
	if len(s) != 36 || s[8] != '-' || s[13] != '-' || s[18] != '-' || s[23] != '-' {
		return false
	}
	for i := range len(s) {
		if i == 8 || i == 13 || i == 18 || i == 23 {
			continue
		}
		if !isHexDigit(s[i]) {
			return false
		}
	}
	return true
})

var Alpha = textRule("alpha", func(s string) bool {
	return strings.IndexFunc(s, func(r rune) bool { return !unicode.IsLetter(r) }) < 0
})

var AlphaNum = textRule("alpha_num", func(s string) bool {
	return strings.IndexFunc(s, func(r rune) bool { return !unicode.IsLetter(r) && !unicode.IsDigit(r) }) < 0
})

var Numeric Rule = &rule{
	name: "numeric",
	passes: func(_ context.Context, f Field) bool {
		if s, ok := asString(f.Value); ok {
			digits, dots := 0, 0
			for i := range len(s) {
				switch c := s[i]; {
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
			reflect.Uint, reflect.Uint8, reflect.Uint16, reflect.Uint32, reflect.Uint64, reflect.Uintptr:
			return true
		case reflect.Float32, reflect.Float64:
			v := rv.Float()
			return !math.IsNaN(v) && !math.IsInf(v, 0)
		}
		return false
	},
}

var Boolean Rule = &rule{
	name:   "boolean",
	passes: func(_ context.Context, f Field) bool { _, ok := f.Value.(bool); return ok },
}

var List Rule = &rule{
	name: "list",
	passes: func(_ context.Context, f Field) bool {
		rv := reflect.ValueOf(f.Value)
		return rv.IsValid() && (rv.Kind() == reflect.Slice || rv.Kind() == reflect.Array)
	},
}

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
					if v := rv.Int(); v >= 0 {
						s, ok = strconv.FormatInt(v, 10), true
					}
				case reflect.Uint, reflect.Uint8, reflect.Uint16, reflect.Uint32, reflect.Uint64, reflect.Uintptr:
					s, ok = strconv.FormatUint(rv.Uint(), 10), true
				}
			}
			if !ok || len(s) != n {
				return false
			}
			for i := range len(s) {
				if s[i] < '0' || s[i] > '9' {
					return false
				}
			}
			return true
		},
	}
}

func InValues[T comparable](allowed ...T) Rule   { return newInRule(allowed, false) }
func NotInValues[T comparable](banned ...T) Rule { return newInRule(banned, true) }

func newInRule[T comparable](vals []T, negate bool) Rule {
	list := slices.Clone(vals)
	return &rule{
		name: "in",
		passes: func(_ context.Context, f Field) bool {
			v, ok := coerceComparable[T](f.Value)
			return ok && slices.Contains(list, v) != negate
		},
	}
}

var IP = textRule("ip", func(s string) bool { return net.ParseIP(s) != nil })
var IPV4 = textRule("ipv4", func(s string) bool {
	ip := net.ParseIP(s)
	return ip != nil && ip.To4() != nil && !strings.Contains(s, ":")
})
var Date = textRule("date", func(s string) bool {
	_, err := time.Parse("2006-01-02", s)
	return err == nil
})
var DateTime = textRule("date_time", func(s string) bool {
	_, err := time.Parse(time.RFC3339, s)
	return err == nil && strings.Contains(s, "T")
})

func Regexp(re *regexp.Regexp, msg string) Rule {
	return Func(func(_ context.Context, v any) error {
		if s, ok := asString(v); ok && re != nil && re.MatchString(s) {
			return nil
		}
		if msg != "" {
			return &Failure{Rule: "regexp", Message: msg}
		}
		return &Failure{Rule: "regexp", Message: lookup(messages, "regexp")}
	})
}

func Contains(s string) Rule   { return textWith("contains", s, strings.Contains) }
func StartsWith(s string) Rule { return textWith("starts_with", s, strings.HasPrefix) }
func EndsWith(s string) Rule   { return textWith("ends_with", s, strings.HasSuffix) }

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

func Same[T comparable](goField string) Rule {
	return &sameRule[T]{field: goField}
}

type sameRule[T comparable] struct{ field string }

func (*sameRule[T]) Rule() string { return "same" }

func (r *sameRule[T]) Validate(_ context.Context, f Field) error {
	if other, ok := f.Other(r.field); ok {
		ov, ok1 := coerceComparable[T](other)
		fv, ok2 := coerceComparable[T](f.Value)
		if ok1 && ok2 && ov == fv {
			return nil
		}
	}
	other := r.field
	if f.form.IsValid() {
		if m := planFor(f.form.Type()).byGo[r.field]; m != nil {
			other = m.name
		}
	}
	return &Failure{Rule: "same", Message: lookup(messages, "same"), Replace: map[string]string{"other": other}}
}

func EachOf(rules ...Rule) Rule { return &eachRule{rules: slices.Clone(rules)} }

type eachRule struct{ rules []Rule }

func (*eachRule) Rule() string { return "each" }

func (r *eachRule) Validate(ctx context.Context, f Field) error {
	rv := reflect.ValueOf(f.Value)
	if !rv.IsValid() || (rv.Kind() != reflect.Slice && rv.Kind() != reflect.Array) {
		return &Failure{Rule: "list", Message: lookup(messages, "list")}
	}
	bail := len(r.rules) > 0 && isBail(r.rules[0])
	var msgs []string
	for i := range rv.Len() {
		val, empty := normalize(rv.Index(i))
		elem := Field{Name: f.Name + "." + strconv.Itoa(i), Value: val, Empty: empty, Present: f.Present, form: f.form, otherPresent: f.otherPresent}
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

func When(cond func(ctx context.Context) bool, r Rule) Rule { return &whenRule{cond: cond, rule: r} }

type whenRule struct {
	cond func(context.Context) bool
	rule Rule
}

func (r *whenRule) Rule() string   { return "when(" + ruleName(r.rule) + ")" }
func (r *whenRule) Implicit() bool { return isImplicit(r.rule) }
func (r *whenRule) Validate(ctx context.Context, f Field) error {
	if r.cond != nil && r.cond(ctx) && r.rule != nil {
		return r.rule.Validate(ctx, f)
	}
	return nil
}

func Func(fn func(ctx context.Context, value any) error) Rule { return &funcRule{fn: fn} }

type funcRule struct {
	fn func(ctx context.Context, value any) error
}

func (*funcRule) Rule() string { return "func" }
func (r *funcRule) Validate(ctx context.Context, f Field) error {
	if r.fn == nil {
		return nil
	}
	return r.fn(ctx, f.Value)
}

func WithMessage(r Rule, msg string) Rule { return &messageRule{rule: r, msg: msg} }

type messageRule struct {
	rule Rule
	msg  string
}

func (r *messageRule) Rule() string   { return ruleName(r.rule) }
func (r *messageRule) Implicit() bool { return isImplicit(r.rule) }

func (r *messageRule) Validate(ctx context.Context, f Field) error {
	if r.rule == nil {
		return nil
	}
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

func applyRules(ctx context.Context, f Field, rules []Rule) ([]string, error) {
	var msgs []string
	bail := false
	for _, r := range rules {
		for {
			wr, ok := r.(*whenRule)
			if !ok {
				break
			}
			if wr.cond == nil || !wr.cond(ctx) {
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

func coerceComparable[T comparable](v any) (T, bool) {
	if tv, ok := v.(T); ok {
		return tv, true
	}
	var zero T
	rv := reflect.ValueOf(v)
	target := reflect.TypeFor[T]()
	if rv.IsValid() && rv.Kind() == target.Kind() && rv.Type().ConvertibleTo(target) {
		return rv.Convert(target).Interface().(T), true
	}
	return zero, false
}

// isHexDigit reports whether c is an ASCII hex digit.
func isHexDigit(c byte) bool {
	return '0' <= c && c <= '9' || 'a' <= c && c <= 'f' || 'A' <= c && c <= 'F'
}
