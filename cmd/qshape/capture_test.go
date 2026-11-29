package main

import (
	"fmt"
	"strings"
	"testing"
)

type (
	// captureRow stands in for a pgx row: it holds one row of values and refuses a Scan
	// whose arity does not match, which is what pgx does when the query lost a column.
	captureRow struct {
		values []any
	}
)

func (r captureRow) Scan(dest ...any) error {
	if len(dest) != len(r.values) {
		return fmt.Errorf("number of destinations (%d) does not match columns (%d)", len(dest), len(r.values))
	}
	for i := range dest {
		switch d := dest[i].(type) {
		case *int64:
			*d = r.values[i].(int64)
		case *float64:
			*d = r.values[i].(float64)
		case *string:
			*d = r.values[i].(string)
		default:
			return fmt.Errorf("column %d: unsupported destination %T", i, dest[i])
		}
	}
	return nil
}

// selectColumns returns the column list of a SELECT, in order, so a test can hold the
// query and the scan that reads it to the same contract.
func selectColumns(query string) ([]string, error) {
	list, ok := strings.CutPrefix(query, "SELECT ")
	if !ok {
		return nil, fmt.Errorf("not a SELECT: %.20s", query)
	}
	list, _, ok = strings.Cut(list, "\nFROM ")
	if !ok {
		return nil, fmt.Errorf("no FROM clause: %.20s", query)
	}
	parts := strings.Split(list, ",")
	for i := range parts {
		parts[i] = strings.TrimSpace(parts[i])
	}
	return parts, nil
}

// TestCaptureScansSharedBlocks holds capture's SELECT and scanCaptureRow to one contract:
// blocks ÷ rows is what triage ranks by, so the capture must carry the counters, and a
// query that lost them must fail the scan rather than land as a silent zero.
func TestCaptureScansSharedBlocks(t *testing.T) {
	query, _ := buildCaptureQuery("", 0, 0)
	columns, err := selectColumns(query)
	if err != nil {
		t.Fatal(err)
	}
	want := []string{
		"s.queryid", "s.calls", "s.query",
		"s.total_exec_time", "s.mean_exec_time", "s.stddev_exec_time", "s.rows",
		"s.shared_blks_hit", "s.shared_blks_read",
	}
	if strings.Join(columns, ",") != strings.Join(want, ",") {
		t.Fatalf("capture columns:\n got=%v\nwant=%v", columns, want)
	}

	// The arity here is deliberately the parsed column count: a column added to the
	// query without a destination in scanCaptureRow fails right here.
	values, err := captureValues(len(columns), 1200, 17)
	if err != nil {
		t.Fatal(err)
	}
	q, err := scanCaptureRow(captureRow{values: values}.Scan)
	if err != nil {
		t.Fatal(err)
	}
	if q.QueryID != 42 || q.Calls != 7 || q.Rows != 3 || q.Raw != "SELECT * FROM t WHERE id = $1" {
		t.Fatalf("row scanned wrong: %+v", q)
	}
	if q.TotalExecTimeMs != 12.5 || q.MeanExecTimeMs != 1.8 || q.StddevExecTimeMs != 0.4 {
		t.Fatalf("timings scanned wrong: %+v", q)
	}
	if q.SharedBlksHit == nil || *q.SharedBlksHit != 1200 {
		t.Fatalf("shared hit = %v, want 1200", q.SharedBlksHit)
	}
	if q.SharedBlksRead == nil || *q.SharedBlksRead != 17 {
		t.Fatalf("shared read = %v, want 17", q.SharedBlksRead)
	}

	// A measured zero is a measurement, not a missing one.
	zeros, err := captureValues(9, 0, 0)
	if err != nil {
		t.Fatal(err)
	}
	zero, err := scanCaptureRow(captureRow{values: zeros}.Scan)
	if err != nil {
		t.Fatal(err)
	}
	if zero.SharedBlksHit == nil || *zero.SharedBlksHit != 0 {
		t.Fatalf("shared hit = %v, want measured 0", zero.SharedBlksHit)
	}
	if zero.SharedBlksRead == nil || *zero.SharedBlksRead != 0 {
		t.Fatalf("shared read = %v, want measured 0", zero.SharedBlksRead)
	}

	// The pre-blocks SELECT: seven columns into the nine-destination scan.
	short, err := captureValues(7, 1200, 17)
	if err != nil {
		t.Fatal(err)
	}
	q, err = scanCaptureRow(captureRow{values: short}.Scan)
	if err == nil {
		t.Fatalf("scan without block columns succeeded: %+v", q)
	}
	if q.SharedBlksHit != nil || q.SharedBlksRead != nil {
		t.Fatalf("failed scan returned block counters: hit %v, read %v", q.SharedBlksHit, q.SharedBlksRead)
	}
}

// captureValues builds a row of n columns in captureSelect order, with the block
// counters set to hit and read.
func captureValues(n int, hit, read int64) ([]any, error) {
	values := []any{
		int64(42), int64(7), "SELECT * FROM t WHERE id = $1",
		12.5, 1.8, 0.4, int64(3),
		hit, read,
	}
	if len(values) < n {
		return nil, fmt.Errorf("%d columns, no test values for them", n)
	}
	return values[:n], nil
}
