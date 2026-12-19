package main

import (
	"bytes"
	"slices"
	"strconv"
	"testing"

	"github.com/smallnest/matex/pkg/core/dbtest"
)

// dbtest.Start gives a migrated database with no external dependency
// (pure-Go SQLite by default); set DB_TEST_DRIVER/DB_TEST_DSN to run the
// same test against a real server.
func TestRun(t *testing.T) {
	d := dbtest.Start(t)

	var out bytes.Buffer
	res, err := run(t.Context(), d, &out)
	if err != nil {
		t.Fatalf("run: %v\n%s", err, out.String())
	}

	if res.InitialCount != 2 {
		t.Errorf("initial count = %d, want 2", res.InitialCount)
	}
	if res.UpdateAffected != 1 {
		t.Errorf("update affected = %d, want 1", res.UpdateAffected)
	}
	if res.First.Slug != "hello-matex" || res.First.Views != 1 || !res.First.Published {
		t.Errorf("first row after update = %+v", res.First)
	}
	if res.First.Note != nil {
		t.Errorf("NULL note should scan to nil, got %q", *res.First.Note)
	}
	if res.First.UpdatedAt.IsZero() {
		t.Error("updated_at should scan into time.Time")
	}

	if got := mapText(res.MapOne["title"]); got != "Hello matex" {
		t.Errorf("map title = %q, want Hello matex", got)
	}
	if got := mapText(res.MapOne["slug"]); got != "hello-matex" {
		t.Errorf("map slug = %q, want hello-matex", got)
	}
	if res.MapOne["note"] != nil {
		t.Errorf("map NULL note = %#v, want nil", res.MapOne["note"])
	}
	if got := mapInt(t, res.MapOne["views"]); got != 1 {
		t.Errorf("map views = %d, want 1", got)
	}

	if res.TitleScalar != "Hello matex" {
		t.Errorf("title scalar = %q, want Hello matex", res.TitleScalar)
	}
	if !slices.Equal(res.SlugColumn, []string{"hello-matex", "second"}) {
		t.Errorf("slug column = %v, want [hello-matex second]", res.SlugColumn)
	}
	if res.DeleteAffected != 1 || res.DeleteAgain != 0 || res.AfterDelete != 2 {
		t.Errorf("delete: affected=%d again=%d count=%d, want 1/0/2",
			res.DeleteAffected, res.DeleteAgain, res.AfterDelete)
	}
	if res.AfterCommit != 4 || res.AfterRollback != 4 {
		t.Errorf("transactions: commit=%d rollback=%d, want 4 and 4",
			res.AfterCommit, res.AfterRollback)
	}
	if !res.SavepointKept || !res.SavepointDrop || res.AfterSavepoint != 6 {
		t.Errorf("savepoint: kept=%v dropped=%v count=%d, want true/true/6",
			res.SavepointKept, res.SavepointDrop, res.AfterSavepoint)
	}
	if res.AfterDAO != 7 {
		t.Errorf("after DAO tx = %d, want 7", res.AfterDAO)
	}

	if len(res.All) != 7 {
		t.Fatalf("query all returned %d rows, want 7: %+v", len(res.All), res.All)
	}
	if res.All[0].Slug != "hello-matex" {
		t.Errorf("first struct row = %+v", res.All[0])
	}
	for _, row := range res.All {
		if row.Slug == "trash" || row.Slug == "tx-c" || row.Slug == "sp-drop" {
			t.Errorf("unexpected row %q survived rollback/delete", row.Slug)
		}
	}
	if len(res.MapAll) != 7 || mapText(res.MapAll[0]["slug"]) != "hello-matex" {
		t.Errorf("map query all = %d rows, first=%v", len(res.MapAll), res.MapAll)
	}
}

func mapText(v any) string {
	switch x := v.(type) {
	case string:
		return x
	case []byte:
		return string(x)
	default:
		return ""
	}
}

func mapInt(t *testing.T, v any) int64 {
	t.Helper()
	switch x := v.(type) {
	case int64:
		return x
	case int32:
		return int64(x)
	case int:
		return int64(x)
	case []byte:
		n, err := strconv.ParseInt(string(x), 10, 64)
		if err != nil {
			t.Fatalf("parse map int %q: %v", x, err)
		}
		return n
	case string:
		n, err := strconv.ParseInt(x, 10, 64)
		if err != nil {
			t.Fatalf("parse map int %q: %v", x, err)
		}
		return n
	default:
		t.Fatalf("unexpected map int type %T", v)
		return 0
	}
}
