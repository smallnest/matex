package db

import (
	"database/sql"
	"fmt"
	"reflect"
	"strings"
	"sync"
	"time"
)

var (
	timeType         = reflect.TypeFor[time.Time]()
	timePtrType      = reflect.TypeFor[*time.Time]()
	mapStringAnyType = reflect.TypeFor[map[string]any]()
	scannerType      = reflect.TypeFor[sql.Scanner]()
	structColMaps    sync.Map // reflect.Type -> map[string][]int
)

func structFieldMap(t reflect.Type) map[string][]int {
	if cached, ok := structColMaps.Load(t); ok {
		return cached.(map[string][]int)
	}
	m := make(map[string][]int)
	buildFieldMap(t, nil, m)
	actual, _ := structColMaps.LoadOrStore(t, m)
	return actual.(map[string][]int)
}

func buildFieldMap(t reflect.Type, prefix []int, out map[string][]int) {
	for i := range t.NumField() {
		f := t.Field(i)
		if !f.IsExported() {
			continue
		}
		idx := append(slicesClone(prefix), i)
		tag := f.Tag.Get("db")
		if tag == "-" {
			continue
		}
		if f.Anonymous && f.Type.Kind() == reflect.Struct && tag == "" && !reflect.PointerTo(f.Type).Implements(scannerType) {
			buildFieldMap(f.Type, idx, out)
			continue
		}
		name := strings.ToLower(tag)
		if name == "" {
			name = strings.ToLower(f.Name)
		}
		if _, exists := out[name]; !exists {
			out[name] = idx
		}
	}
}

func slicesClone(s []int) []int {
	if len(s) == 0 {
		return nil
	}
	out := make([]int, len(s))
	copy(out, s)
	return out
}

func isDirectScanType(t reflect.Type) bool {
	if t.Kind() != reflect.Struct {
		return true
	}
	return t == timeType || reflect.PointerTo(t).Implements(scannerType)
}

func scanAll[T any](rows *sql.Rows) ([]T, error) {
	t := reflect.TypeFor[T]()
	if t == mapStringAnyType {
		cols, err := rows.Columns()
		if err != nil {
			return nil, err
		}
		var out []T
		for rows.Next() {
			m, err := scanMapRow(rows, cols)
			if err != nil {
				return nil, err
			}
			var row T
			reflect.ValueOf(&row).Elem().Set(reflect.ValueOf(m))
			out = append(out, row)
		}
		return out, rows.Err()
	}
	if isDirectScanType(t) {
		var out []T
		for rows.Next() {
			var v T
			if err := scanDirect(rows, &v, t); err != nil {
				return nil, err
			}
			out = append(out, v)
		}
		return out, rows.Err()
	}

	cols, err := rows.Columns()
	if err != nil {
		return nil, err
	}
	plan := buildRowPlan(cols, t)
	dest := make([]any, len(cols))
	var discard any

	var out []T
	for rows.Next() {
		var row T
		rv := reflect.ValueOf(&row).Elem()
		bindRowDest(rv, plan, dest, &discard)
		if err := rows.Scan(dest...); err != nil {
			return nil, fmt.Errorf("db: scan: %w", err)
		}
		out = append(out, row)
	}
	return out, rows.Err()
}

func scanOne[T any](rows *sql.Rows) (*T, error) {
	t := reflect.TypeFor[T]()
	if t == mapStringAnyType {
		cols, err := rows.Columns()
		if err != nil {
			return nil, err
		}
		m, err := scanMapRow(rows, cols)
		if err != nil {
			return nil, err
		}
		var row T
		reflect.ValueOf(&row).Elem().Set(reflect.ValueOf(m))
		return &row, nil
	}
	if isDirectScanType(t) {
		var v T
		if err := scanDirect(rows, &v, t); err != nil {
			return nil, err
		}
		return &v, nil
	}

	cols, err := rows.Columns()
	if err != nil {
		return nil, err
	}
	plan := buildRowPlan(cols, t)
	dest := make([]any, len(cols))
	var discard any
	var row T
	bindRowDest(reflect.ValueOf(&row).Elem(), plan, dest, &discard)
	if err := rows.Scan(dest...); err != nil {
		return nil, fmt.Errorf("db: scan: %w", err)
	}
	return &row, nil
}

func scanMapRow(rows *sql.Rows, cols []string) (map[string]any, error) {
	values := make([]any, len(cols))
	dest := make([]any, len(cols))
	for i := range values {
		dest[i] = &values[i]
	}
	if err := rows.Scan(dest...); err != nil {
		return nil, fmt.Errorf("db: scan: %w", err)
	}
	row := make(map[string]any, len(cols))
	for i, col := range cols {
		row[col] = values[i]
	}
	return row, nil
}

func scanDirect[T any](rows *sql.Rows, dst *T, t reflect.Type) error {
	if t == timeType {
		return rows.Scan(&timeScanner{dst: any(dst).(*time.Time)})
	}
	if t == timePtrType {
		return rows.Scan(&nullTimeScanner{dst: any(dst).(**time.Time)})
	}
	return rows.Scan(dst)
}

func buildRowPlan(cols []string, t reflect.Type) [][]int {
	fmap := structFieldMap(t)
	plan := make([][]int, len(cols))
	for i, c := range cols {
		plan[i] = fmap[strings.ToLower(c)]
	}
	return plan
}

func bindRowDest(rv reflect.Value, plan [][]int, dest []any, discard *any) {
	for i, fi := range plan {
		if fi == nil {
			dest[i] = discard
			continue
		}
		fv := rv.FieldByIndex(fi)
		switch fv.Type() {
		case timeType:
			dest[i] = &timeScanner{dst: fv.Addr().Interface().(*time.Time)}
		case timePtrType:
			dest[i] = &nullTimeScanner{dst: fv.Addr().Interface().(**time.Time)}
		default:
			dest[i] = fv.Addr().Interface()
		}
	}
}

type timeScanner struct{ dst *time.Time }

func (s *timeScanner) Scan(src any) error {
	t, ok, err := parseScannedTime(src)
	if err != nil {
		return err
	}
	if ok {
		*s.dst = t
	}
	return nil
}

type nullTimeScanner struct{ dst **time.Time }

func (s *nullTimeScanner) Scan(src any) error {
	t, ok, err := parseScannedTime(src)
	if err != nil {
		return err
	}
	if !ok {
		*s.dst = nil
		return nil
	}
	*s.dst = &t
	return nil
}

func parseScannedTime(src any) (time.Time, bool, error) {
	if src == nil {
		return time.Time{}, false, nil
	}
	switch v := src.(type) {
	case time.Time:
		return v, true, nil
	case []byte:
		return parseTimeString(string(v))
	case string:
		return parseTimeString(v)
	default:
		return time.Time{}, false, fmt.Errorf("db: cannot scan %T into time.Time", src)
	}
}

func parseTimeString(s string) (time.Time, bool, error) {
	s = strings.TrimSpace(s)
	if s == "" {
		return time.Time{}, false, nil
	}
	for _, layout := range []string{time.RFC3339Nano, time.RFC3339, "2006-01-02 15:04:05.999999999-07:00", "2006-01-02 15:04:05", "2006-01-02"} {
		if t, err := time.Parse(layout, s); err == nil {
			return t, true, nil
		}
	}
	return time.Time{}, false, fmt.Errorf("db: invalid timestamp %q", s)
}
