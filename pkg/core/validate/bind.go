package validate

import (
	"bytes"
	"context"
	"errors"
	"fmt"
	"io"
	"net/http"
	"reflect"
	"sort"
	"strconv"
	"unicode/utf8"

	"github.com/smallnest/matex/pkg/core/errs"
	"github.com/smallnest/matex/pkg/core/jsonx"
)

// maxBodyBytes caps how much of a request body Bind reads (8 MiB).
const maxBodyBytes = 8 << 20

// Bind decodes a JSON body into a new T, trims and transforms its strings,
// and validates it. An empty body is an empty object.
//
// A malformed body, or one that is not a JSON object, returns an *errs.Error
// with KindInvalidArgument (400). A body with a field of the wrong JSON type,
// or a failed check, returns one with KindUnprocessable, code 42200, whose
// Details map field paths to messages. Unknown JSON keys are ignored.
// encoding/json/v2 matches JSON names exactly: json:"Title" accepts "Title"
// only, not "title".
func Bind[T any](r *http.Request) (*T, error) {
	body := r.Body
	if body == nil {
		body = http.NoBody
	}
	return bindReader[T](r.Context(), body)
}

// BindJSON is Bind for a body reader.
func BindJSON[T any](body io.Reader) (*T, error) {
	if body == nil {
		body = http.NoBody
	}
	return bindReader[T](context.Background(), body)
}

func bindReader[T any](ctx context.Context, body io.Reader) (*T, error) {
	if t := reflect.TypeFor[T](); t.Kind() != reflect.Struct {
		panic(fmt.Sprintf("validate: Bind requires a struct type, not %s", t))
	}
	raw, err := io.ReadAll(io.LimitReader(body, maxBodyBytes+1))
	if err != nil {
		return nil, errs.Wrap(errs.KindInvalidArgument, 40000, err, "cannot read request body")
	}
	if len(raw) > maxBodyBytes {
		return nil, errs.Invalid(40000, "request body exceeds %d bytes", maxBodyBytes)
	}
	if !utf8.Valid(raw) {
		return nil, errs.Invalid(40000, "malformed request body")
	}
	if len(bytes.TrimSpace(raw)) == 0 {
		raw = []byte("{}")
	}

	top, err := payloadObject(raw)
	if err != nil {
		return nil, err
	}

	out := new(T)
	if _, ok := any(out).(rulesProvider); !ok {
		if err := jsonx.Unmarshal(raw, out); err != nil {
			return nil, malformed(err)
		}
		normalizeStrings(reflect.ValueOf(out).Elem())
		return out, nil
	}

	req := &request{present: make(map[string]bool), invalid: make(map[string]string)}
	form := reflect.ValueOf(out).Elem()
	decodeObject(form, "", top, req)
	normalizeStrings(form)
	if err := checkForm(ctx, out, req); err != nil {
		return nil, err
	}
	return out, nil
}

// payloadObject returns the body as a map of member name to raw JSON value;
// syntax errors or non-object JSON return a 400 error.
func payloadObject(raw []byte) (map[string]jsonx.Value, error) {
	var anyVal any
	if err := jsonx.Unmarshal(raw, &anyVal); err != nil {
		return nil, malformed(err)
	}
	if _, ok := anyVal.(map[string]any); !ok {
		return nil, errs.Invalid(40000, "request body must be a JSON object")
	}
	var top map[string]jsonx.Value
	if err := jsonx.Unmarshal(raw, &top); err != nil {
		return nil, malformed(err)
	}
	return top, nil
}

// decodeObject decodes each JSON-visible field of dst independently so a type
// mismatch on one field never leaves sibling fields undecoded.
func decodeObject(dst reflect.Value, prefix string, obj map[string]jsonx.Value, req *request) {
	for _, m := range fieldsOf(dst.Type()) {
		rawVal, sent := obj[m.name]
		if !sent {
			continue
		}
		path := join(prefix, m.name)
		req.present[path] = true
		fv := fieldByIndexAlloc(dst, m.index)
		if isSometimes(fv.Type()) {
			fv.FieldByName("Present").SetBool(true)
			fv = fv.FieldByName("Value")
		}
		decodeField(fv, path, rawVal, req)
	}
}

func decodeField(fv reflect.Value, path string, rawVal jsonx.Value, req *request) {
	trimmed := bytes.TrimSpace(rawVal)
	if bytes.Equal(trimmed, []byte("null")) {
		return
	}
	base := derefType(fv.Type())
	switch {
	case base.Kind() == reflect.Struct && !isScalarStruct(base):
		var sub map[string]jsonx.Value
		if err := jsonx.Unmarshal(trimmed, &sub); err != nil {
			req.invalid[path] = renderMessage(kindMessage(base), path, nil)
			return
		}
		sv := ensurePtr(fv)
		decodeObject(sv, path, sub, req)

	case (base.Kind() == reflect.Slice || base.Kind() == reflect.Array) &&
		derefType(base.Elem()).Kind() == reflect.Struct && !isScalarStruct(derefType(base.Elem())):
		var elems []jsonx.Value
		if err := jsonx.Unmarshal(trimmed, &elems); err != nil {
			req.invalid[path] = renderMessage(kindMessage(base), path, nil)
			return
		}
		if base.Kind() == reflect.Slice {
			sl := reflect.MakeSlice(base, len(elems), len(elems))
			for i, elemRaw := range elems {
				epath := join(path, strconv.Itoa(i))
				req.present[epath] = true
				decodeField(sl.Index(i), epath, elemRaw, req)
			}
			assignValue(fv, sl)
			return
		}
		arr := ensurePtr(fv)
		for i := 0; i < arr.Len() && i < len(elems); i++ {
			epath := join(path, strconv.Itoa(i))
			req.present[epath] = true
			decodeField(arr.Index(i), epath, elems[i], req)
		}

	default:
		if err := jsonx.Unmarshal(trimmed, fv.Addr().Interface()); err != nil {
			req.invalid[path] = renderMessage(kindMessage(fv.Type()), path, nil)
		}
	}
}

func fieldByIndexAlloc(v reflect.Value, index []int) reflect.Value {
	for _, i := range index {
		if v.Kind() == reflect.Pointer {
			if v.IsNil() {
				v.Set(reflect.New(v.Type().Elem()))
			}
			v = v.Elem()
		}
		v = v.Field(i)
	}
	return v
}

func join(prefix, name string) string {
	if prefix == "" {
		return name
	}
	return prefix + "." + name
}

// sortedNames returns m's keys in order.
func sortedNames(m map[string]string) []string {
	names := make([]string, 0, len(m))
	for k := range m {
		names = append(names, k)
	}
	sort.Strings(names)
	return names
}

// malformed reports JSON that does not parse.
func malformed(err error) error {
	return errs.Wrap(errs.KindInvalidArgument, 40000, err, "malformed request body")
}

// checkForm resolves the form's Rules and runs them.
func checkForm(ctx context.Context, form any, req *request) error {
	v := reflect.ValueOf(form)
	if !isStructPointer(form) {
		panic(fmt.Sprintf("validate: Bind requires a pointer to a struct, not %T", form))
	}
	err := eval{req: req}.run(ctx, v.Elem(), form)
	if err == nil {
		return nil
	}
	var e *Error
	if errors.As(err, &e) {
		return e.Err()
	}
	return err
}
