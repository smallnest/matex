package pagination

import (
	"encoding/base64"
	"math"
	"net/http"
	"net/http/httptest"
	"strings"
	"testing"
	"time"

	"github.com/smallnest/matex/pkg/core/jsonx"
)

func TestNewParamsClamps(t *testing.T) {
	cases := []struct {
		page, perPage         int
		wantPage, wantPerPage int
	}{
		{1, 10, 1, 10},
		{0, 10, 1, 10},  // page 0 is page 1
		{-5, 10, 1, 10}, // so is a negative page
		{3, 0, 3, DefaultPerPage},
		{3, -1, 3, DefaultPerPage},
		{3, MaxPerPage + 1, 3, MaxPerPage},
		{2, MaxPerPage, 2, MaxPerPage},
	}
	for _, c := range cases {
		got := NewParams(c.page, c.perPage)
		if got.Page != c.wantPage || got.PerPage != c.wantPerPage {
			t.Errorf("NewParams(%d, %d) = %+v, want page %d per_page %d", c.page, c.perPage, got, c.wantPage, c.wantPerPage)
		}
	}
}

func TestParamsLimitOffset(t *testing.T) {
	p := NewParams(3, 20)
	if p.Limit() != 20 || p.Offset() != 40 {
		t.Fatalf("Limit/Offset = %d/%d, want 20/40", p.Limit(), p.Offset())
	}
	if got := NewParams(1, 20).Offset(); got != 0 {
		t.Fatalf("first page offset = %d, want 0", got)
	}
}

func TestFromRequest(t *testing.T) {
	cases := []struct {
		query                 string
		wantPage, wantPerPage int
	}{
		{"", 1, DefaultPerPage},
		{"?page=4&per_page=50", 4, 50},
		{"?page=abc&per_page=xyz", 1, DefaultPerPage},
		{"?page=2&per_page=100000", 2, MaxPerPage},
		{"?page=-1", 1, DefaultPerPage},
		{"?page=2&per_page=", 2, DefaultPerPage},
	}
	for _, c := range cases {
		r := httptest.NewRequest(http.MethodGet, "/api/v1/users"+c.query, nil)
		got := FromRequest(r)
		if got.Page != c.wantPage || got.PerPage != c.wantPerPage {
			t.Errorf("FromRequest(%q) = %+v, want page %d per_page %d", c.query, got, c.wantPage, c.wantPerPage)
		}
	}
}

func TestNewPage(t *testing.T) {
	p := NewParams(2, 10)

	page := New([]int{1, 2, 3}, 23, p)
	if page.Total != 23 || page.Page != 2 || page.PerPage != 10 {
		t.Fatalf("page = %+v", page)
	}
	if page.TotalPages != 3 {
		t.Fatalf("TotalPages = %d, want 3", page.TotalPages)
	}
	if !page.HasMore {
		t.Fatal("HasMore = false on page 2 of 3")
	}

	last := New([]int{1}, 23, NewParams(3, 10))
	if last.HasMore {
		t.Fatal("HasMore = true on the last page")
	}

	// An exact multiple has no partial last page, and page 1 still has
	// one page after it.
	if got := New([]int{1}, 20, NewParams(1, 10)); got.TotalPages != 2 || !got.HasMore {
		t.Fatalf("exact multiple: %+v", got)
	}
	if got := New([]int{1}, 20, NewParams(2, 10)); got.TotalPages != 2 || got.HasMore {
		t.Fatalf("last page of an exact multiple: %+v", got)
	}

	empty := New[int](nil, 0, p)
	if empty.Items == nil {
		t.Fatal("Items is nil; it must serialize as []")
	}
	if empty.TotalPages != 0 || empty.HasMore {
		t.Fatalf("empty page = %+v", empty)
	}
}

func TestPageJSONShape(t *testing.T) {
	page := New([]string{"a"}, 1, NewParams(1, 20))
	b, err := jsonx.Marshal(page)
	if err != nil {
		t.Fatal(err)
	}
	want := `{"items":["a"],"total":1,"page":1,"per_page":20,"total_pages":1,"has_more":false}`
	if string(b) != want {
		t.Fatalf("json = %s, want %s", b, want)
	}
}

func TestCursorRoundTrip(t *testing.T) {
	at := time.Date(2026, 12, 5, 10, 0, 0, 0, time.UTC)
	cursor, err := EncodeCursor(at, int64(42))
	if err != nil {
		t.Fatal(err)
	}
	if cursor == "" {
		t.Fatal("empty cursor")
	}

	var gotAt time.Time
	var gotID int64
	if err := DecodeCursor(cursor, &gotAt, &gotID); err != nil {
		t.Fatal(err)
	}
	if !gotAt.Equal(at) || gotID != 42 {
		t.Fatalf("decoded (%v, %d), want (%v, 42)", gotAt, gotID, at)
	}
}

func TestDecodeCursorErrors(t *testing.T) {
	// An empty cursor is the first page: targets are left alone.
	id := int64(7)
	if err := DecodeCursor("", &id); err != nil || id != 7 {
		t.Fatalf("empty cursor: id = %d, err = %v", id, err)
	}
	if err := DecodeCursor("not base64!", &id); err == nil {
		t.Fatal("accepted a cursor that is not base64url")
	}
	if err := DecodeCursor("e30", &id); err == nil {
		t.Fatal("accepted a cursor that is not a JSON array")
	}
	one, _ := EncodeCursor(1)
	if err := DecodeCursor(one, &id, &id); err == nil {
		t.Fatal("accepted a cursor with the wrong number of values")
	}
	bad, _ := EncodeCursor("text")
	if err := DecodeCursor(bad, &id); err == nil {
		t.Fatal("accepted a cursor whose value has the wrong type")
	}
}

func TestNewCursor(t *testing.T) {
	first := NewCursor([]int{1, 2}, "abc")
	if !first.HasMore || first.NextCursor != "abc" {
		t.Fatalf("first = %+v", first)
	}
	last := NewCursor[int](nil, "")
	if last.HasMore || last.NextCursor != "" || last.Items == nil {
		t.Fatalf("last = %+v", last)
	}
	b, err := jsonx.Marshal(last)
	if err != nil {
		t.Fatal(err)
	}
	if string(b) != `{"items":[],"has_more":false}` {
		t.Fatalf("json = %s", b)
	}
}

func TestEdgeGuards(t *testing.T) {
	if got := (Params{Page: 0, PerPage: 20}).Offset(); got != 0 {
		t.Fatalf("Page 0 Offset = %d, want 0", got)
	}
	if got := (Params{Page: math.MaxInt, PerPage: 20}).Offset(); got != math.MaxInt {
		t.Fatalf("overflow Offset = %d, want math.MaxInt", got)
	}
	neg := New([]int{}, -5, NewParams(1, 10))
	if neg.Total != 0 || neg.TotalPages != 0 || neg.HasMore {
		t.Fatalf("negative total = %+v", neg)
	}
	maxPage := New([]int{}, math.MaxInt64, NewParams(1, 10))
	wantMax := int64(math.MaxInt64-1)/10 + 1
	if maxPage.TotalPages != wantMax || !maxPage.HasMore {
		t.Fatalf("MaxInt64 TotalPages = %d, want %d", maxPage.TotalPages, wantMax)
	}
	nullCursor := base64.RawURLEncoding.EncodeToString([]byte("null"))
	if err := DecodeCursor(nullCursor); err == nil {
		t.Fatal("DecodeCursor accepted null literal")
	}
	oversized := strings.Repeat("a", maxCursorLen+1)
	if err := DecodeCursor(oversized, new(int)); err == nil {
		t.Fatal("DecodeCursor accepted oversized cursor")
	}
	zeroPage := New([]int{1, 2}, 100, Params{Page: 0, PerPage: 10})
	if zeroPage.Page != 1 || !zeroPage.HasMore {
		t.Fatalf("New with Page 0 = %+v, want Page=1 HasMore=true", zeroPage)
	}
}
