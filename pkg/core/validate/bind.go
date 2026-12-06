package validate

import (
	"bytes"
	"context"
	"encoding/json/jsontext"
	"errors"
	"fmt"
	"io"
	"net/http"
	"reflect"
	"strconv"
	"unicode/utf8"

	"github.com/smallnest/matex/pkg/core/errs"
	"github.com/smallnest/matex/pkg/core/jsonx"
)

const maxBodyBytes = 8 << 20

// Bind decodes a JSON body into a new T, trims and transforms its strings, and
// validates it. Empty body is treated as {}.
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
	t := reflect.TypeFor[T]()
	if t.Kind() != reflect.Struct {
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

	dec := jsontext.NewDecoder(bytes.NewReader(raw))
	tok, err := dec.ReadToken()
	if err != nil {
		return nil, malformed(err)
	}
	if tok.Kind() != '{' {
		if !jsonx.Valid(raw) {
			return nil, malformed(errors.New("invalid JSON"))
		}
		return nil, errs.Invalid(40000, "request body must be a JSON object")
	}

	out := new(T)
	plan := planFor(t)
	if !plan.hasTreeRules {
		if err := jsonx.Unmarshal(raw, out); err != nil {
			return nil, malformed(err)
		}
		normalizeStrings(reflect.ValueOf(out).Elem())
		return out, nil
	}

	req := &request{present: map[string]bool{}, invalid: map[string]string{}}
	form := reflect.ValueOf(out).Elem()
	if err := decodeObjectDec(form, plan, dec, "", req); err != nil {
		return nil, err
	}
	if _, err := dec.ReadToken(); !errors.Is(err, io.EOF) {
		return nil, malformed(errors.New("unexpected trailing JSON data"))
	}
	normalizeStrings(form)
	if err := checkForm(ctx, out, req); err != nil {
		return nil, err
	}
	return out, nil
}

func decodeObjectDec(dst reflect.Value, plan *typePlan, dec *jsontext.Decoder, prefix string, req *request) error {
	for dec.PeekKind() != '}' {
		ktok, err := dec.ReadToken()
		if err != nil {
			return malformed(err)
		}
		m := plan.byJSON[ktok.String()]
		if m == nil {
			if err := dec.SkipValue(); err != nil {
				return malformed(err)
			}
			continue
		}
		rawVal, err := dec.ReadValue()
		if err != nil {
			return malformed(err)
		}
		path := join(prefix, m.name)
		req.present[path] = true
		fv := fieldByIndexAlloc(dst, m.index)
		if m.isSometimes {
			fv.FieldByName("Present").SetBool(true)
			fv = fv.FieldByName("Value")
		}
		if err := decodeValue(fv, path, rawVal, req); err != nil {
			return err
		}
	}
	if _, err := dec.ReadToken(); err != nil {
		return malformed(err)
	}
	return nil
}

func decodeValue(fv reflect.Value, path string, rawVal []byte, req *request) error {
	trimmed := bytes.TrimSpace(rawVal)
	if bytes.Equal(trimmed, []byte("null")) {
		return nil
	}
	base := derefType(fv.Type())
	switch {
	case base.Kind() == reflect.Struct && !isScalarStruct(base):
		subDec := jsontext.NewDecoder(bytes.NewReader(trimmed))
		tok, err := subDec.ReadToken()
		if err != nil {
			return malformed(err)
		}
		if tok.Kind() != '{' {
			req.invalid[path] = renderMessage(kindMessage(base), path, nil)
			return nil
		}
		sv := ensurePtr(fv)
		return decodeObjectDec(sv, planFor(sv.Type()), subDec, path, req)

	case (base.Kind() == reflect.Slice || base.Kind() == reflect.Array) && containsFormElement(base.Elem()):
		subDec := jsontext.NewDecoder(bytes.NewReader(trimmed))
		tok, err := subDec.ReadToken()
		if err != nil {
			return malformed(err)
		}
		if tok.Kind() != '[' {
			req.invalid[path] = renderMessage(kindMessage(base), path, nil)
			return nil
		}
		var elems [][]byte
		for subDec.PeekKind() != ']' {
			req.sliceElems++
			if req.sliceElems > maxTotalSliceElems {
				if err := subDec.SkipValue(); err != nil {
					return malformed(err)
				}
				req.invalid[path] = renderMessage(messages["max.array"], path, map[string]string{"max": strconv.Itoa(maxTotalSliceElems)})
				continue
			}
			v, err := subDec.ReadValue()
			if err != nil {
				return malformed(err)
			}
			elems = append(elems, bytes.Clone(v))
		}
		if _, err := subDec.ReadToken(); err != nil {
			return malformed(err)
		}
		if req.invalid[path] != "" {
			return nil
		}
		if base.Kind() == reflect.Slice {
			sl := reflect.MakeSlice(base, len(elems), len(elems))
			for i, elemRaw := range elems {
				epath := join(path, strconv.Itoa(i))
				req.present[epath] = true
				if err := decodeValue(sl.Index(i), epath, elemRaw, req); err != nil {
					return err
				}
			}
			ensurePtr(fv).Set(sl)
			return nil
		}
		arr := ensurePtr(fv)
		for i := 0; i < arr.Len() && i < len(elems); i++ {
			epath := join(path, strconv.Itoa(i))
			req.present[epath] = true
			if err := decodeValue(arr.Index(i), epath, elems[i], req); err != nil {
				return err
			}
		}
		return nil

	case base.Kind() == reflect.Map && containsFormElement(base.Elem()):
		subDec := jsontext.NewDecoder(bytes.NewReader(trimmed))
		tok, err := subDec.ReadToken()
		if err != nil {
			return malformed(err)
		}
		if tok.Kind() != '{' {
			req.invalid[path] = renderMessage(kindMessage(base), path, nil)
			return nil
		}
		mv := reflect.MakeMap(base)
		for subDec.PeekKind() != '}' {
			ktok, err := subDec.ReadToken()
			if err != nil {
				return malformed(err)
			}
			vraw, err := subDec.ReadValue()
			if err != nil {
				return malformed(err)
			}
			kv, ok := parseMapKey(base.Key(), ktok.String())
			if !ok {
				req.invalid[path] = renderMessage(kindMessage(base), path, nil)
				continue
			}
			ev := reflect.New(base.Elem()).Elem()
			epath := join(path, ktok.String())
			req.present[epath] = true
			if err := decodeValue(ev, epath, vraw, req); err != nil {
				return err
			}
			mv.SetMapIndex(kv, ev)
		}
		if _, err := subDec.ReadToken(); err != nil {
			return malformed(err)
		}
		if req.invalid[path] == "" {
			ensurePtr(fv).Set(mv)
		}
		return nil

	default:
		if err := jsonx.Unmarshal(trimmed, fv.Addr().Interface()); err != nil {
			req.invalid[path] = renderMessage(kindMessage(fv.Type()), path, nil)
			return nil
		}
		if base.Kind() == reflect.Slice {
			if sv, ok := indirectReadSliceLen(fv); ok {
				req.sliceElems += sv
				if req.sliceElems > maxTotalSliceElems {
					req.invalid[path] = renderMessage(messages["max.array"], path, map[string]string{"max": strconv.Itoa(maxTotalSliceElems)})
				}
			}
		}
		return nil
	}
}

func indirectReadSliceLen(fv reflect.Value) (int, bool) {
	for fv.IsValid() && fv.Kind() == reflect.Pointer {
		if fv.IsNil() {
			return 0, false
		}
		fv = fv.Elem()
	}
	if !fv.IsValid() || fv.Kind() != reflect.Slice {
		return 0, false
	}
	return fv.Len(), true
}

func malformed(err error) error {
	return errs.Wrap(errs.KindInvalidArgument, 40000, err, "malformed request body")
}
