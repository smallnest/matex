// Package pagination turns "page 2, 50 per page" into SQL, and the rows
// that come back into a response the client can page through.
//
// Offset pagination is the default:
//
//	p := pagination.FromRequest(r)
//	users, err := d.QueryAll[User](ctx,
//		`SELECT * FROM users ORDER BY id LIMIT ? OFFSET ?`, p.Limit(), p.Offset())
//	total, err := d.QueryScalar[int64](ctx, `SELECT COUNT(*) FROM users`)
//	return pagination.New(users, total, p), nil
//
// The ORDER BY must be deterministic (add a unique tie-breaker such as id),
// or a row can show up on two pages and another on none.
//
// For large or fast-changing tables, offset pagination gets slower the
// deeper the client goes and can skip rows when one is deleted between
// requests. Use a cursor instead: it encodes the sort key of the last row,
// and the next query asks for what follows it.
//
//	err := pagination.DecodeCursor(r.URL.Query().Get("cursor"), &lastSeenAt, &lastSeenID)
//	rows, err := d.QueryAll[User](ctx,
//		`SELECT * FROM users
//		 WHERE (created_at, id) < (?, ?)
//		 ORDER BY created_at DESC, id DESC LIMIT ?`, lastSeenAt, lastSeenID, limit)
//
// A cursor is opaque to the client: base64url of a JSON array, which is not
// a security boundary — the values in it came from the client and must be
// bound as query parameters, never interpolated into SQL.
package pagination

import (
	"bytes"
	"encoding/base64"
	"fmt"
	"math"
	"net/http"
	"strconv"

	"github.com/smallnest/matex/pkg/core/jsonx"
)

// Defaults and limits for page size. A client that asks for more than
// MaxPerPage gets MaxPerPage: an unbounded page size is a denial of
// service with extra steps.
const (
	DefaultPerPage = 20
	MaxPerPage     = 100
	maxCursorLen   = 4096
)

// Params is a page request: a 1-based page number and a page size.
type Params struct {
	Page    int `json:"page" query:"page"`
	PerPage int `json:"per_page" query:"per_page"`
}

// FromRequest reads page and per_page from the query string. Missing or
// malformed values fall back to the defaults; out-of-range values are
// clamped. It never fails: a client that sends garbage gets page 1.
func FromRequest(r *http.Request) Params {
	q := r.URL.Query()
	page, _ := strconv.Atoi(q.Get("page"))
	perPage, _ := strconv.Atoi(q.Get("per_page"))
	return NewParams(page, perPage)
}

// NewParams clamps page and perPage into range.
func NewParams(page, perPage int) Params {
	if page < 1 {
		page = 1
	}
	if perPage < 1 {
		perPage = DefaultPerPage
	}
	if perPage > MaxPerPage {
		perPage = MaxPerPage
	}
	return Params{Page: page, PerPage: perPage}
}

// Limit is the SQL LIMIT.
func (p Params) Limit() int { return p.PerPage }

// Offset is the SQL OFFSET.
func (p Params) Offset() int {
	if p.Page <= 1 || p.PerPage <= 0 {
		return 0
	}
	pageOffset := p.Page - 1
	if pageOffset > math.MaxInt/p.PerPage {
		return math.MaxInt
	}
	return pageOffset * p.PerPage
}

// Page is one page of results with the counters a client needs to render
// a pager.
type Page[T any] struct {
	Items      []T   `json:"items"`
	Total      int64 `json:"total"`
	Page       int   `json:"page"`
	PerPage    int   `json:"per_page"`
	TotalPages int64 `json:"total_pages"`
	HasMore    bool  `json:"has_more"`
}

// New builds a Page. items is the slice the query returned for p; total
// is the row count without LIMIT/OFFSET. An empty items is rendered as an
// empty array, never null.
func New[T any](items []T, total int64, p Params) Page[T] {
	if p.Page < 1 {
		p.Page = 1
	}
	if items == nil {
		items = []T{}
	}
	if total < 0 {
		total = 0
	}
	var totalPages int64
	if p.PerPage > 0 && total > 0 {
		pp := int64(p.PerPage)
		totalPages = (total-1)/pp + 1
	}
	return Page[T]{
		Items:      items,
		Total:      total,
		Page:       p.Page,
		PerPage:    p.PerPage,
		TotalPages: totalPages,
		HasMore:    int64(p.Page) < totalPages,
	}
}

// Cursor is one page of keyset-paginated results. NextCursor is empty on
// the last page.
type Cursor[T any] struct {
	Items      []T    `json:"items"`
	NextCursor string `json:"next_cursor,omitempty"`
	HasMore    bool   `json:"has_more"`
}

// NewCursor builds a Cursor. Pass the cursor of the last row as next when
// more rows follow, and "" on the last page. Asking for one row more than
// the page size is the usual way to learn that more rows exist; drop that
// extra row before calling NewCursor.
func NewCursor[T any](items []T, next string) Cursor[T] {
	if items == nil {
		items = []T{}
	}
	return Cursor[T]{Items: items, NextCursor: next, HasMore: next != ""}
}

// EncodeCursor encodes the sort key of a row (for example its created_at
// and id) into an opaque cursor.
func EncodeCursor(values ...any) (string, error) {
	b, err := jsonx.Marshal(values)
	if err != nil {
		return "", fmt.Errorf("pagination: encode cursor: %w", err)
	}
	return base64.RawURLEncoding.EncodeToString(b), nil
}

// DecodeCursor decodes a cursor into the pointers, in the same order
// EncodeCursor was given. An empty cursor leaves the targets untouched,
// which is the first page.
func DecodeCursor(cursor string, targets ...any) error {
	if cursor == "" {
		return nil
	}
	if len(cursor) > maxCursorLen {
		return fmt.Errorf("pagination: cursor exceeds %d bytes", maxCursorLen)
	}
	raw, err := base64.RawURLEncoding.DecodeString(cursor)
	if err != nil {
		return fmt.Errorf("pagination: cursor is not base64url: %w", err)
	}
	trimmed := bytes.TrimSpace(raw)
	if len(trimmed) == 0 || trimmed[0] != '[' {
		return fmt.Errorf("pagination: cursor is not a JSON array")
	}
	values := make([]jsonx.Value, len(targets))
	if err := jsonx.Unmarshal(raw, &values); err != nil {
		return fmt.Errorf("pagination: cursor is not a JSON array: %w", err)
	}
	if len(values) != len(targets) {
		return fmt.Errorf("pagination: cursor holds %d values, want %d", len(values), len(targets))
	}
	for i, target := range targets {
		if err := jsonx.Unmarshal(values[i], target); err != nil {
			return fmt.Errorf("pagination: cursor value %d: %w", i, err)
		}
	}
	return nil
}
