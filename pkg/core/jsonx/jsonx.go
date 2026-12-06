// Package jsonx is the one place matex names JSON.
//
// It re-exports encoding/json/v2 (Go 1.27 defaults GOEXPERIMENT=jsonv2), so
// every package gets the same value mapping: exact case in field names,
// sorted map keys, no HTML escaping in strings, and jsonx.Value for raw JSON.
//
// The names Marshal, Unmarshal, MarshalIndent, Encode and Decode exist so a
// call site reads like encoding/json. They are deliberately thin: do not
// wrap v1 behaviour back in here.
//
// Streams: Encode and Decode are v2 MarshalWrite / UnmarshalRead. Read the
// whole input before you decode it (an io.ReadAll of a size-limited body):
// v2 rejects a second top-level value, where v1's Decoder kept going.
package jsonx

import (
	"bytes"
	"encoding/json/jsontext"
	jsonv2 "encoding/json/v2"
	"io"
	"strconv"
	"time"
)

// Value is raw, unvalidated JSON, as carried by fields typed json.RawMessage
// in v1 code. It marshals as the bytes it holds.
type Value = jsontext.Value

// Options configures Marshal and Unmarshal: jsontext.Options and
// jsonv2.Options, for example jsonv2.RejectUnknownMembers(true) or
// jsontext.WithIndent("  ").
type Options = jsonv2.Options

var deterministicOpt = []Options{jsonv2.Deterministic(true)}

func withDeterministic(opts []Options) []Options {
	if len(opts) == 0 {
		return deterministicOpt
	}
	all := make([]Options, 0, len(opts)+1)
	all = append(all, jsonv2.Deterministic(true))
	return append(all, opts...)
}

// Marshal encodes v as JSON. Map keys come out sorted; the order of struct
// fields is their declaration order.
func Marshal(v any, opts ...Options) ([]byte, error) {
	return jsonv2.Marshal(v, withDeterministic(opts)...)
}

// MarshalIndent is Marshal with the text laid out with prefix and indent.
func MarshalIndent(v any, prefix, indent string, opts ...Options) ([]byte, error) {
	all := make([]Options, 0, len(opts)+4)
	all = append(all,
		jsonv2.Deterministic(true),
		jsontext.Multiline(true),
		jsontext.WithIndentPrefix(prefix),
		jsontext.WithIndent(indent),
	)
	all = append(all, opts...)
	return jsonv2.Marshal(v, all...)
}

// Unmarshal decodes JSON from data into v.
func Unmarshal(data []byte, v any, opts ...Options) error {
	return jsonv2.Unmarshal(data, v, opts...)
}

// Encode writes v to w as one JSON value.
func Encode(w io.Writer, v any, opts ...Options) error {
	return jsonv2.MarshalWrite(w, v, withDeterministic(opts)...)
}

// Decode reads one JSON value from r into v. It fails when more than one
// value is present; see the package comment.
func Decode(r io.Reader, v any, opts ...Options) error {
	return jsonv2.UnmarshalRead(r, v, opts...)
}

// Valid reports whether data is one well-formed JSON value.
func Valid(data []byte) bool { return jsontext.Value(data).IsValid() }

// Compact removes insignificant whitespace from a copy of raw JSON without
// mutating raw's backing array.
func Compact(raw Value) (Value, error) {
	v := Value(bytes.Clone(raw))
	if err := v.Compact(); err != nil {
		return nil, err
	}
	return v, nil
}

// AppendIndent returns src with its whitespace rewritten so each element
// begins on a line prefixed with prefix and indented by indent.
func AppendIndent(dst []byte, src Value, prefix, indent string) ([]byte, error) {
	return jsontext.AppendFormat(dst, src, jsontext.Multiline(true),
		jsontext.WithIndentPrefix(prefix), jsontext.WithIndent(indent))
}

// Duration makes Marshal write time.Duration using Duration.String() and
// makes Unmarshal read a time.Duration from a JSON number of nanoseconds, from
// a string holding one, from an English duration such as "1s", or from null
// (leaving the target unchanged).
var Duration = Options(jsonv2.JoinOptions(
	jsonv2.WithMarshalers(jsonv2.MarshalFunc(func(d time.Duration) ([]byte, error) {
		var buf [32]byte
		return strconv.AppendQuote(buf[:0], d.String()), nil
	})),
	jsonv2.WithUnmarshalers(jsonv2.UnmarshalFunc(func(b []byte, d *time.Duration) error {
		trimmed := bytes.TrimSpace(b)
		if bytes.Equal(trimmed, []byte("null")) {
			return nil
		}
		if len(trimmed) > 0 && trimmed[0] == '"' {
			var s string
			if err := jsonv2.Unmarshal(trimmed, &s); err != nil {
				return err
			}
			if n, err := strconv.ParseInt(s, 10, 64); err == nil {
				*d = time.Duration(n)
				return nil
			}
			v, err := time.ParseDuration(s)
			if err != nil {
				return err
			}
			*d = v
			return nil
		}
		var n int64
		if err := jsonv2.Unmarshal(trimmed, &n); err != nil {
			return err
		}
		*d = time.Duration(n)
		return nil
	})),
))
