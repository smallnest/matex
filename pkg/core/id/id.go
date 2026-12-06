// Package id generates identifiers: opaque request ids, and time-sortable
// keys for rows and jobs.
package id

import (
	"crypto/rand"
	"encoding/binary"
	"encoding/hex"
	"errors"
	"sync"
	"sync/atomic"
	"time"

	"github.com/google/uuid"
	"github.com/oklog/ulid/v2"
)

var idSeq atomic.Uint64

func newV7At(now time.Time) [16]byte {
	var b [16]byte
	if _, err := rand.Read(b[10:]); err != nil {
		// Deterministic non-panicking fallback if OS entropy fails.
		binary.BigEndian.PutUint64(b[8:], uint64(time.Now().UnixNano())^idSeq.Add(1))
	}
	ms := uint64(max(now.UnixMilli(), 0))
	b[0] = byte(ms >> 40)
	b[1] = byte(ms >> 32)
	b[2] = byte(ms >> 24)
	b[3] = byte(ms >> 16)
	b[4] = byte(ms >> 8)
	b[5] = byte(ms)
	seq := idSeq.Add(1)
	b[6] = 0x70 | byte((seq>>24)&0x0f)
	b[7] = byte((seq >> 16) & 0xff)
	b[8] = 0x80 | byte((seq>>10)&0x3f)
	b[9] = byte((seq >> 2) & 0xff)
	b[10] = (byte(seq&0x03) << 6) | (b[10] & 0x3f)
	return b
}

// New returns a time-sortable UUIDv7 string (never panics even if rand fails).
func New() string {
	if u, err := uuid.NewV7(); err == nil {
		return u.String()
	}
	b := newV7At(time.Now())
	var dst [36]byte
	hex.Encode(dst[0:8], b[0:4])
	dst[8] = '-'
	hex.Encode(dst[9:13], b[4:6])
	dst[13] = '-'
	hex.Encode(dst[14:18], b[6:8])
	dst[18] = '-'
	hex.Encode(dst[19:23], b[8:10])
	dst[23] = '-'
	hex.Encode(dst[24:36], b[10:16])
	return string(dst[:])
}

// NewCompact returns a 32-hex-char UUIDv7 without hyphens (single allocation).
func NewCompact() string {
	var b [16]byte
	if u, err := uuid.NewV7(); err == nil {
		b = u
	} else {
		b = newV7At(time.Now())
	}
	var dst [32]byte
	hex.Encode(dst[:], b[:])
	return string(dst[:])
}

// NewCompactAt returns a strictly monotonic 32-hex-char UUIDv7 at timestamp t.
func NewCompactAt(t time.Time) string {
	b := newV7At(t)
	var dst [32]byte
	hex.Encode(dst[:], b[:])
	return string(dst[:])
}

var (
	ulidMu      sync.Mutex
	ulidEntropy = ulid.Monotonic(rand.Reader, 0)
)

// ULID returns a strictly monotonic 26-character Crockford-base32 ULID.
func ULID() string {
	ulidMu.Lock()
	u, err := ulid.New(ulid.Timestamp(time.Now()), ulidEntropy)
	ulidMu.Unlock()
	if err != nil {
		var uFallback ulid.ULID
		_ = uFallback.SetTime(uint64(max(time.Now().UnixMilli(), 0)))
		b := newV7At(time.Now())
		copy(uFallback[6:], b[6:])
		return uFallback.String()
	}
	return u.String()
}

// ParseUUID reports whether s is a UUID and returns its canonical form.
func ParseUUID(s string) (string, bool) {
	u, err := uuid.Parse(s)
	if err != nil {
		return "", false
	}
	return u.String(), true
}

// ParseULID reports whether s is a ULID and returns its canonical upper-case form.
func ParseULID(s string) (string, bool) {
	u, err := ulid.Parse(s)
	if err != nil {
		return "", false
	}
	return u.String(), true
}

// Time returns the 48-bit millisecond timestamp embedded in a UUIDv7 or ULID.
func Time(s string) (ms int64, ok bool) {
	switch len(s) {
	case 26:
		if u, err := ulid.Parse(s); err == nil {
			return int64(u.Time()), true
		}
	case 32, 36:
		if u, err := uuid.Parse(s); err == nil && u.Version() == 7 {
			b := u[0:6]
			return int64(b[0])<<40 | int64(b[1])<<32 | int64(b[2])<<24 |
				int64(b[3])<<16 | int64(b[4])<<8 | int64(b[5]), true
		}
	}
	return 0, false
}

// Random returns n random bytes from crypto/rand.
func Random(n int) ([]byte, error) {
	if n < 0 {
		return nil, errors.New("id: negative random length")
	}
	if n == 0 {
		return []byte{}, nil
	}
	b := make([]byte, n)
	if _, err := rand.Read(b); err != nil {
		return nil, err
	}
	return b, nil
}
