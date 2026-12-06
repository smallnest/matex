// Package id generates identifiers: opaque request ids, and time-sortable
// keys for rows and jobs.
//
// The choice matters more than the format. A random UUID is unguessable
// and works anywhere, but its keys scatter across a B-tree, which makes
// indexes and range scans slower as tables grow and makes "the newest
// rows" hard to ask for. A time-sortable id — UUIDv7 or ULID — inserts at
// the end of the tree and orders by creation time, so the same column
// serves primary keys, pagination cursors and the workflow/queue tables,
// and it needs no integer sequence to coordinate across replicas. This
// package uses those two; the thin wrappers exist so a service makes
// the decision once, here, instead of in every file.
package id

import (
	"crypto/rand"
	"errors"
	"strings"

	"github.com/google/uuid"
	"github.com/oklog/ulid/v2"
)

// New returns a UUIDv7: 48 bits of unix milliseconds, then random. It
// sorts by creation time to the millisecond, is safe for concurrent use,
// and needs no coordination between processes.
func New() string {
	u, err := uuid.NewV7()
	if err != nil {
		// NewV7 fails only when the random source fails; falling back to
		// v4 keeps identifiers working rather than failing the request.
		return uuid.NewString()
	}
	return u.String()
}

// NewCompact is New without the hyphens: 32 hex characters, for columns
// and URLs where read-back ergonomics do not matter.
func NewCompact() string { return strings.ReplaceAll(New(), "-", "") }

// ULID returns a 26-character Crockford-base32 ULID: 48 bits of unix
// milliseconds, then 80 random bits. It is lexicographically sortable and
// shorter than a UUIDv7 string.
func ULID() string {
	return ulid.Make().String()
}

// ParseUUID reports whether s is a UUID and returns its canonical form.
func ParseUUID(s string) (string, bool) {
	u, err := uuid.Parse(s)
	if err != nil {
		return "", false
	}
	return u.String(), true
}

// ParseULID reports whether s is a ULID and returns its canonical
// (upper-case) form.
func ParseULID(s string) (string, bool) {
	u, err := ulid.Parse(s)
	if err != nil {
		return "", false
	}
	return u.String(), true
}

// Time returns the 48-bit millisecond timestamp embedded in a UUIDv7 or
// ULID: the creation time, as the id itself records it. ok is false for
// anything else, including UUIDv4.
func Time(s string) (ms int64, ok bool) {
	if u, err := ulid.Parse(s); err == nil {
		return int64(u.Time()), true
	}
	if u, err := uuid.Parse(s); err == nil && u.Version() == 7 {
		// The first 48 bits are unix milliseconds, big-endian.
		b := u[0:6]
		return int64(b[0])<<40 | int64(b[1])<<32 | int64(b[2])<<24 |
			int64(b[3])<<16 | int64(b[4])<<8 | int64(b[5]), true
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
