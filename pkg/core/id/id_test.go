package id

import (
	"testing"
	"time"
)

func TestNewIsUUIDv7AndSortsByTime(t *testing.T) {
	a := New()
	time.Sleep(2 * time.Millisecond)
	b := New()
	if a == b {
		t.Fatal("two ids are equal")
	}
	if _, ok := ParseUUID(a); !ok {
		t.Fatalf("New returned a non-UUID: %q", a)
	}
	if a >= b {
		t.Fatalf("ids do not sort by creation time: %q >= %q", a, b)
	}

	ms, ok := Time(a)
	if !ok {
		t.Fatal("Time rejected a UUIDv7")
	}
	now := time.Now().UnixMilli()
	if ms > now || now-ms > 5000 {
		t.Fatalf("embedded time %d is not close to now %d", ms, now)
	}
}

func TestCompact(t *testing.T) {
	c := NewCompact()
	if len(c) != 32 {
		t.Fatalf("NewCompact = %q, want 32 hex characters", c)
	}
	isHex := func(r rune) bool { return ('0' <= r && r <= '9') || ('a' <= r && r <= 'f') }
	for _, r := range c {
		if !isHex(r) {
			t.Fatalf("NewCompact = %q, want hex only", c)
		}
	}
}

func TestULID(t *testing.T) {
	a := ULID()
	time.Sleep(2 * time.Millisecond)
	b := ULID()
	if len(a) != 26 || a >= b {
		t.Fatalf("ULIDs %q %q are not increasing 26-char values", a, b)
	}
	if got, ok := ParseULID(a); !ok || got != a {
		t.Fatalf("ParseULID(%q) = (%q, %v)", a, got, ok)
	}
	ms, ok := Time(a)
	now := time.Now().UnixMilli()
	if !ok || ms <= 0 || now-ms > 5000 {
		t.Fatalf("ULID time = (%d, %v)", ms, ok)
	}
}

func TestTimeRejectsOtherShapes(t *testing.T) {
	for _, s := range []string{"", "not-an-id", "5f9b6b3c-1111-4b1d-9b09-3d7f7ee0f5f5"} {
		if _, ok := Time(s); ok {
			t.Fatalf("Time(%q) reported ok", s)
		}
	}
}

func TestRandom(t *testing.T) {
	a, err := Random(16)
	if err != nil || len(a) != 16 {
		t.Fatalf("Random = (%d bytes, %v)", len(a), err)
	}
	b, _ := Random(16)
	if string(a) == string(b) {
		t.Fatal("two random values are equal")
	}
	if _, err := Random(-1); err == nil {
		t.Fatal("Random(-1) succeeded")
	}
	b0, err := Random(0)
	if err != nil || len(b0) != 0 {
		t.Fatalf("Random(0) = %v, %v", b0, err)
	}
}

func TestMonotonicSameMillisecondULIDAndCompactAt(t *testing.T) {
	u1, u2 := ULID(), ULID()
	if u1 >= u2 {
		t.Fatalf("same-ms ULIDs not monotonic: %q >= %q", u1, u2)
	}
	ts := time.Date(2026, 12, 6, 0, 0, 0, 0, time.UTC)
	c1, c2 := NewCompactAt(ts), NewCompactAt(ts)
	if len(c1) != 32 || len(c2) != 32 || c1 >= c2 {
		t.Fatalf("NewCompactAt not monotonic: %q >= %q", c1, c2)
	}
	ms, ok := Time(c1)
	if !ok || ms != ts.UnixMilli() {
		t.Fatalf("Time(%q) = %d, %v; want %d", c1, ms, ok, ts.UnixMilli())
	}
}
