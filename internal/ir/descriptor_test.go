package ir_test

import (
	"bytes"
	"testing"

	"github.com/boringsql/qshape"
	"github.com/boringsql/qshape/internal/ir"
	"github.com/boringsql/qshape/internal/pgparse"
)

func describe(t *testing.T, sql string) []byte {
	t.Helper()
	tree, err := pgparse.Parse(sql)
	if err != nil {
		t.Fatalf("parse %q: %v", sql, err)
	}
	got, err := ir.Describe(tree)
	if err != nil {
		t.Fatalf("describe %q: %v", sql, err)
	}
	return got
}

func describeCanonical(t *testing.T, sql string) []byte {
	t.Helper()
	normalized, err := qshape.Normalize(sql)
	if err != nil {
		t.Fatalf("normalize %q: %v", sql, err)
	}
	return describe(t, normalized)
}

func TestDescribeLocationInsensitive(t *testing.T) {
	a := describe(t, "SELECT a, b FROM t WHERE a = $1")
	b := describe(t, "select   a,\n b -- comment\nfrom t where a = $1")
	if !bytes.Equal(a, b) {
		t.Fatal("descriptor depends on whitespace, comments, or locations")
	}
}

func TestDescribeRedactsLiteralValues(t *testing.T) {
	groups := [][]string{
		{"SELECT 1", "SELECT 2"},
		{"SELECT true", "SELECT false"},
		{"SELECT 'a'", "SELECT 'b'"},
		{"SELECT * FROM t WHERE a = 1", "SELECT * FROM t WHERE a = 2"},
		{"SELECT INTERVAL '1 day'", "SELECT INTERVAL '2 days'"},
		{"SELECT B'101'", "SELECT B'111'"},
		{"SELECT * FROM t LIMIT 'a'", "SELECT * FROM t LIMIT 'b'"},
	}
	for _, group := range groups {
		first := describe(t, group[0])
		for _, sql := range group[1:] {
			if got := describe(t, sql); !bytes.Equal(first, got) {
				t.Errorf("expected literal values redacted: %q != %q", group[0], sql)
			}
		}
	}
}

func TestDescribeLiteralKindsDiffer(t *testing.T) {
	descs := map[string][]byte{
		"null":    describe(t, "SELECT NULL"),
		"bool":    describe(t, "SELECT true"),
		"numeric": describe(t, "SELECT 1"),
		"string":  describe(t, "SELECT '1'"),
		"other":   describe(t, "SELECT B'101'"),
	}
	for aName, a := range descs {
		for bName, b := range descs {
			if aName < bName && bytes.Equal(a, b) {
				t.Errorf("literal kinds %s and %s share a descriptor", aName, bName)
			}
		}
	}
	interval := describe(t, "SELECT INTERVAL '1 day'")
	for name, d := range descs {
		if bytes.Equal(interval, d) {
			t.Errorf("interval shares a descriptor with %s", name)
		}
	}
}

func TestDescribeStructuralDistinctions(t *testing.T) {
	pairs := [][2]string{
		{"SELECT * FROM t LIMIT 1", "SELECT * FROM t LIMIT 2"},
		{"SELECT * FROM t LIMIT 1", "SELECT * FROM t OFFSET 1"},
		{"SELECT * FROM t LIMIT 1", "SELECT * FROM t LIMIT $1"},
		{"SELECT * FROM t WHERE a = NULL", "SELECT * FROM t WHERE a = 1"},
		{"SELECT * FROM t WHERE id IN (1, 2)", "SELECT * FROM t WHERE id IN (1, 2, 3)"},
		{"SELECT * FROM t WHERE id = 1", "SELECT * FROM t WHERE id = ANY($1)"},
		{"SELECT $1::int", "SELECT $1::text"},
		{"SELECT $1::varchar(10)", "SELECT $1::varchar(20)"},
		{"SELECT $1::numeric(10,2)", "SELECT $1::numeric(10,3)"},
		{"SELECT INTERVAL '1' DAY", "SELECT INTERVAL '1' MONTH"},
		{"SELECT NULL::interval", "SELECT '1 day'::interval"},
		{"SELECT a, b FROM t ORDER BY 1", "SELECT a, b FROM t ORDER BY 2"},
		{"SELECT a, b FROM t GROUP BY 1", "SELECT a, b FROM t GROUP BY 2"},
		{"SELECT * FROM t WHERE a = 1", "SELECT * FROM t WHERE a <> 1"},
		{"SELECT * FROM t WHERE a = 1", "SELECT * FROM t WHERE a IS NULL"},
	}
	for _, p := range pairs {
		if bytes.Equal(describe(t, p[0]), describe(t, p[1])) {
			t.Errorf("expected distinct descriptors for %q and %q", p[0], p[1])
		}
	}
}

func TestDescribeExtractFieldIsStructural(t *testing.T) {
	month := describeCanonical(t, "SELECT extract(month FROM ts) FROM t")
	day := describeCanonical(t, "SELECT extract(day FROM ts) FROM t")
	if bytes.Equal(month, day) {
		t.Fatal("EXTRACT month and day merged")
	}
	upper := describeCanonical(t, "SELECT extract(MONTH FROM ts) FROM t")
	if !bytes.Equal(month, upper) {
		t.Fatal("EXTRACT month and MONTH did not merge after canonicalization")
	}
}

func TestDescribePreservesParameterLayout(t *testing.T) {
	holes := describe(t, "SELECT $1, $3")
	if !bytes.Equal(holes, describe(t, "SELECT  $1 , $3")) {
		t.Fatal("descriptor is not deterministic")
	}
	for _, sql := range []string{
		"SELECT $1, $2",
		"SELECT $2, $3",
		"SELECT $1, $3, $3",
	} {
		if bytes.Equal(holes, describe(t, sql)) {
			t.Errorf("parameter layout %q lost", sql)
		}
	}
}

func TestDescribeNoLiteralLeak(t *testing.T) {
	for _, sql := range []string{
		"SELECT 'canary_secret_77'",
		"SELECT * FROM t LIMIT 'canary_secret_77'",
		`SELECT "extract"('canary_secret_77')`,
		"SELECT pg_catalog.extract('canary_secret_77', ts) FROM t",
		"SELECT foo.extract('canary_secret_77')",
	} {
		if bytes.Contains(describe(t, sql), []byte("canary_secret_77")) {
			t.Errorf("descriptor leaked a literal value for %q", sql)
		}
	}
}

func TestDescribeNilTree(t *testing.T) {
	if _, err := ir.Describe(nil); err == nil {
		t.Fatal("expected an error for a nil tree")
	}
}
