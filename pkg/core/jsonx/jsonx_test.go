package jsonx

import (
	"bytes"
	"strings"
	"testing"
	"time"
)

type pair struct {
	Name string `json:"name"`
	Raw  Value  `json:"raw"`
}

func TestMarshalIndent(t *testing.T) {
	got, err := MarshalIndent(map[string]int{"b": 1, "a": 2}, "", "  ")
	if err != nil {
		t.Fatal(err)
	}
	want := "{\n  \"a\": 2,\n  \"b\": 1\n}"
	if string(got) != want {
		t.Fatalf("MarshalIndent = %q, want %q", got, want)
	}
}

func TestMarshalMatchesFieldCase(t *testing.T) {
	got, err := Marshal(pair{Name: "n", Raw: Value(`{"k":1}`)})
	if err != nil {
		t.Fatal(err)
	}
	if string(got) != `{"name":"n","raw":{"k":1}}` {
		t.Fatalf("Marshal = %s", got)
	}
}

func TestMarshalLeavesHTMLAlone(t *testing.T) {
	got, err := Marshal("<a&b>")
	if err != nil {
		t.Fatal(err)
	}
	if string(got) != `"<a&b>"` {
		t.Fatalf("Marshal = %s", got)
	}
}

func TestUnmarshalMatchesNamesExactly(t *testing.T) {
	var v pair
	// "Name" and "name" are different member names: only the tag's name
	// fills the field, and the value must have the field's type.
	if err := Unmarshal([]byte(`{"name":"x","NAME":"y","raw":{"k":1}}`), &v); err != nil {
		t.Fatal(err)
	}
	if v.Name != "x" || string(v.Raw) != `{"k":1}` {
		t.Fatalf("Unmarshal = %+v, want name x and the raw object", v)
	}
	if err := Unmarshal([]byte(`{"name":1}`), &v); err == nil {
		t.Fatal("Unmarshal accepted a number for a string field")
	}
}

func TestEncodeDecode(t *testing.T) {
	var buf bytes.Buffer
	if err := Encode(&buf, map[string]int{"a": 1}); err != nil {
		t.Fatal(err)
	}
	if buf.String() != `{"a":1}` {
		t.Fatalf("Encode = %q", buf.String())
	}
	var m map[string]int
	if err := Decode(strings.NewReader(buf.String()), &m); err != nil {
		t.Fatal(err)
	}
	if m["a"] != 1 {
		t.Fatalf("Decode = %v", m)
	}
	if err := Decode(strings.NewReader(`{"a":1}{"a":2}`), &m); err == nil {
		t.Fatal("Decode accepted two top-level values")
	}
}

func TestValid(t *testing.T) {
	if !Valid([]byte(`{"a":1}`)) || Valid([]byte(`{bad`)) || Valid(nil) {
		t.Fatal("Valid disagrees with the input")
	}
}

func TestCompactClonesInput(t *testing.T) {
	raw := Value("{\n  \"a\" : 1,\n  \"b\" : [ 2 , 3 ]\n}")
	orig := string(raw)
	got, err := Compact(raw)
	if err != nil {
		t.Fatalf("Compact: %v", err)
	}
	if string(got) != `{"a":1,"b":[2,3]}` {
		t.Fatalf("Compact = %q", got)
	}
	if string(raw) != orig {
		t.Fatalf("Compact mutated caller slice: got %q, want %q", raw, orig)
	}
}

func TestAppendIndent(t *testing.T) {
	got, err := AppendIndent([]byte("prefix:"), Value(`{"a":1}`), "\t", "  ")
	if err != nil {
		t.Fatalf("AppendIndent: %v", err)
	}
	want := "prefix:{\n\t  \"a\": 1\n\t}"
	if string(got) != want {
		t.Fatalf("AppendIndent = %q, want %q", got, want)
	}
}

func TestDurationOption(t *testing.T) {
	type cfg struct {
		D time.Duration `json:"d"`
	}
	for _, tc := range []struct {
		json string
		want time.Duration
	}{
		{`{"d":1500000000}`, 1500 * time.Millisecond},
		{`{"d":"250000000"}`, 250 * time.Millisecond},
		{`{"d":"2s"}`, 2 * time.Second},
		{`{"d":null}`, 0},
	} {
		var c cfg
		if err := Unmarshal([]byte(tc.json), &c, Duration); err != nil {
			t.Fatalf("%s: %v", tc.json, err)
		}
		if c.D != tc.want {
			t.Fatalf("%s: got %v, want %v", tc.json, c.D, tc.want)
		}
	}
	b, err := Marshal(cfg{D: 1500 * time.Millisecond}, Duration)
	if err != nil {
		t.Fatalf("Marshal Duration: %v", err)
	}
	if string(b) != `{"d":"1.5s"}` {
		t.Fatalf("Marshal Duration = %s, want {\"d\":\"1.5s\"}", b)
	}
	var rt cfg
	if err := Unmarshal(b, &rt, Duration); err != nil || rt.D != 1500*time.Millisecond {
		t.Fatalf("round-trip Duration = %+v, %v", rt, err)
	}
}
