package qshape

import (
	"reflect"
	"strings"
	"testing"

	pg_query "github.com/boringsql/qshape/internal/pgparse"
)

func TestReshapeCanonicalisesSingleTableAlias(t *testing.T) {
	got, err := Normalize("SELECT u.id, u.name FROM users u WHERE u.id = $1")
	if err != nil {
		t.Fatal(err)
	}
	want := "SELECT users.id, users.name FROM users WHERE users.id = $1"
	if got != want {
		t.Errorf("got:  %q\nwant: %q", got, want)
	}
}

func TestReshapeLeavesBareColumnsUnqualified(t *testing.T) {
	got, err := Normalize("SELECT id FROM users WHERE id = $1")
	if err != nil {
		t.Fatal(err)
	}
	want := "SELECT id FROM users WHERE id = $1"
	if got != want {
		t.Errorf("got:  %q\nwant: %q", got, want)
	}
}

func TestReshapeIdempotent(t *testing.T) {
	cases := []string{
		"SELECT u.id FROM users u WHERE u.id = $1 AND u.tenant_id = $2",
		"SELECT id FROM users",
		"SELECT id AS x FROM users",
		"SELECT u.id FROM users u WHERE u.id = $1",
		"SELECT id FROM users WHERE id = 42",
		"SELECT id, name, email FROM users WHERE id = $1",
		"INSERT INTO users (id, name) VALUES ($1, $2)",
		"SELECT id FROM users WHERE b = $1 AND a = $2 AND c = $3",
		"UPDATE users SET name = $1 WHERE id = $2",
		"SELECT u.id, o.total FROM users u JOIN orders o ON o.user_id = u.id",
		"SELECT a.id FROM users a JOIN users b ON a.id = b.parent_id",
		"WITH recent AS (SELECT id FROM users) SELECT id FROM recent",
		"SELECT u FROM users u",
		"SELECT u.* FROM users u FOR UPDATE OF u",
		"SELECT extract(month FROM ts) FROM t",
		"SELECT extract($1 FROM ts) FROM t",
		"SELECT * FROM t WHERE a = $1 AND (b = $2 AND c = $3)",
		"SELECT * FROM t WHERE nextval('s') > 0 AND a = 1",
		"SELECT * FROM users u CROSS JOIN LATERAL (SELECT u.id) s",
	}
	for _, in := range cases {
		first, err := Normalize(in)
		if err != nil {
			t.Fatalf("%q: %v", in, err)
		}
		second, err := Normalize(first)
		if err != nil {
			t.Fatalf("%q (second pass): %v", in, err)
		}
		if first != second {
			t.Errorf("not idempotent for %q:\n  first:  %q\n  second: %q", in, first, second)
		}
	}
}

func TestReshapeJoinCanonicalisesAliasesToRelname(t *testing.T) {
	got, err := Normalize("SELECT u.id, o.total FROM users u INNER JOIN orders o ON o.user_id = u.id WHERE u.tenant = $1")
	if err != nil {
		t.Fatal(err)
	}
	want := "SELECT users.id, orders.total FROM users JOIN orders ON users.id = orders.user_id WHERE users.tenant = $1"
	if got != want {
		t.Errorf("got:  %q\nwant: %q", got, want)
	}
}

func TestReshapeJoinAliasedAndUnaliasedCollapse(t *testing.T) {
	a, err := Fingerprint("SELECT u.id, o.total FROM users u JOIN orders o ON o.user_id = u.id")
	if err != nil {
		t.Fatal(err)
	}
	b, err := Fingerprint("SELECT users.id, orders.total FROM users JOIN orders ON orders.user_id = users.id")
	if err != nil {
		t.Fatal(err)
	}
	if a != b {
		t.Errorf("alias and relname variants should collapse:\n  aliased: %s\n  bare:    %s", a, b)
	}
}

func TestReshapeSelfJoinAliasesAreDeterministic(t *testing.T) {
	got, err := Normalize("SELECT a.id FROM users a INNER JOIN users b ON a.id = b.parent_id")
	if err != nil {
		t.Fatal(err)
	}
	want := "SELECT t1.id FROM users t1 JOIN users t2 ON t1.id = t2.parent_id"
	if got != want {
		t.Errorf("got:  %q\nwant: %q", got, want)
	}
	other, err := Normalize("SELECT x.id FROM users x INNER JOIN users y ON x.id = y.parent_id")
	if err != nil {
		t.Fatal(err)
	}
	if got != other {
		t.Errorf("self-join alias variants diverged:\n  %q\n  %q", got, other)
	}
}

func TestReshapeRangeSubselectAliasRequired(t *testing.T) {
	got, err := Normalize("SELECT s.id FROM (SELECT id FROM users) s")
	if err != nil {
		t.Fatal(err)
	}
	want := "SELECT t1.id FROM (SELECT id FROM users) t1"
	if got != want {
		t.Errorf("got:  %q\nwant: %q", got, want)
	}
}

func TestReshapeUpdateStripsAlias(t *testing.T) {
	got, err := Normalize("UPDATE users u SET name = $1 WHERE u.id = $2")
	if err != nil {
		t.Fatal(err)
	}
	if got != "UPDATE users SET name = $1 WHERE users.id = $2" {
		t.Errorf("got: %q", got)
	}
}

func TestReshapeDeleteStripsAlias(t *testing.T) {
	got, err := Normalize("DELETE FROM users u WHERE u.id = $1")
	if err != nil {
		t.Fatal(err)
	}
	if got != "DELETE FROM users WHERE users.id = $1" {
		t.Errorf("got: %q", got)
	}
}

func TestReshapeCorrelatedSubqueryRewritesOuterRef(t *testing.T) {
	got, err := Normalize("SELECT u.id FROM users u WHERE EXISTS (SELECT 1 FROM orders o WHERE o.user_id = u.id)")
	if err != nil {
		t.Fatal(err)
	}
	want := "SELECT users.id FROM users WHERE EXISTS (SELECT 1 FROM orders WHERE users.id = orders.user_id)"
	if got != want {
		t.Errorf("got:  %q\nwant: %q", got, want)
	}
}

func TestReshapeCorrelatedSubqueryDoesNotCaptureOuterScope(t *testing.T) {
	cases := []struct {
		name, in, want string
	}{
		{
			"inner same relname gets synthetic alias",
			"SELECT users.id FROM users WHERE EXISTS (SELECT 1 FROM users x WHERE x.id = users.id)",
			"SELECT users.id FROM users WHERE EXISTS (SELECT 1 FROM users t1 WHERE t1.id = users.id)",
		},
		{
			"outer qualified side stays outer",
			"SELECT z.a FROM z WHERE EXISTS (SELECT 1 FROM u WHERE z.a = u.a)",
			"SELECT z.a FROM z WHERE EXISTS (SELECT 1 FROM u WHERE u.a = z.a)",
		},
		{
			"nested derived table correlation",
			"SELECT users.id FROM users WHERE EXISTS (SELECT 1 FROM orders o JOIN LATERAL (SELECT o.user_id) s ON s.user_id = users.id)",
			"SELECT users.id FROM users WHERE EXISTS (SELECT 1 FROM orders JOIN LATERAL (SELECT orders.user_id) t1 ON users.id = t1.user_id)",
		},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			got, err := Normalize(tc.in)
			if err != nil {
				t.Fatal(err)
			}
			if got != tc.want {
				t.Errorf("got:  %q\nwant: %q", got, tc.want)
			}
		})
	}
}

func TestReshapeCTEGetsOwnScope(t *testing.T) {
	got, err := Normalize("WITH recent AS (SELECT u.id FROM users u WHERE u.created_at > $1) SELECT r.id FROM recent r")
	if err != nil {
		t.Fatal(err)
	}
	want := "WITH recent AS (SELECT users.id FROM users WHERE users.created_at > $1) SELECT recent.id FROM recent"
	if got != want {
		t.Errorf("got:  %q\nwant: %q", got, want)
	}
}

func TestReshapeCTEUsedInOuterJoinKeepsAliases(t *testing.T) {
	in := "WITH ur AS (SELECT ua.user_id FROM auth.user_account ua WHERE ua.user_id = $1) " +
		"SELECT ur.user_id FROM ur JOIN sessions s ON s.user_id = ur.user_id"
	got, err := Normalize(in)
	if err != nil {
		t.Fatal(err)
	}
	want := "WITH ur AS (SELECT user_account.user_id FROM auth.user_account WHERE user_account.user_id = $1) " +
		"SELECT ur.user_id FROM ur JOIN sessions ON ur.user_id = sessions.user_id"
	if got != want {
		t.Errorf("got:  %q\nwant: %q", got, want)
	}
}

func TestReshapeCommaJoinCanonicalisesAliases(t *testing.T) {
	got, err := Normalize("SELECT a.id FROM users a, orders b WHERE a.id = b.user_id")
	if err != nil {
		t.Fatal(err)
	}
	want := "SELECT users.id FROM users, orders WHERE users.id = orders.user_id"
	if got != want {
		t.Errorf("got:  %q\nwant: %q", got, want)
	}
}

func TestReshapeUpdateWithFromCanonicalisesAliases(t *testing.T) {
	got, err := Normalize("UPDATE users u SET name = $1 FROM orders o WHERE o.user_id = u.id")
	if err != nil {
		t.Fatal(err)
	}
	want := "UPDATE users SET name = $1 FROM orders WHERE users.id = orders.user_id"
	if got != want {
		t.Errorf("got:  %q\nwant: %q", got, want)
	}
}

func TestReshapeExtractFieldsAreCaseFoldedAndDistinct(t *testing.T) {
	month, err := Normalize("SELECT extract(month FROM ts) FROM t")
	if err != nil {
		t.Fatal(err)
	}
	if month != "SELECT extract ('month' FROM ts) FROM t" {
		t.Errorf("month canonical: %q", month)
	}
	upper, err := Normalize("SELECT extract('MONTH' FROM ts) FROM t")
	if err != nil {
		t.Fatal(err)
	}
	if upper != month {
		t.Errorf("'MONTH' should merge with month:\n  %q\n  %q", month, upper)
	}
	day, err := Normalize("SELECT extract(day FROM ts) FROM t")
	if err != nil {
		t.Fatal(err)
	}
	if day == month {
		t.Errorf("month and day merged: %q", day)
	}
	if day != "SELECT extract ('day' FROM ts) FROM t" {
		t.Errorf("day canonical: %q", day)
	}
}

func TestReshapeExtractParamFieldMaterialised(t *testing.T) {
	got, err := Normalize("SELECT auth.clean_up_sessions(extract($1 FROM $2::interval)::bigint, $3)")
	if err != nil {
		t.Fatal(err)
	}
	want := `SELECT auth.clean_up_sessions(pg_catalog."extract"($1::text, $2::interval)::bigint, $3)`
	if got != want {
		t.Errorf("got:  %q\nwant: %q", got, want)
	}
	if strings.Contains(strings.ToLower(got), "epoch") {
		t.Errorf("extract field was guessed: %q", got)
	}
	// Original param positions, including gaps, are preserved.
	counts := paramCounts(t, got)
	if !reflect.DeepEqual(counts, map[int32]int{1: 1, 2: 1, 3: 1}) {
		t.Errorf("params changed: %v", counts)
	}
}

func TestReshapeExtractInsideCoalesceGetsMaterialised(t *testing.T) {
	got, err := Normalize(`SELECT COALESCE(round(extract($1 FROM col)), 0) FROM t`)
	if err != nil {
		t.Fatal(err)
	}
	if strings.Contains(got, "extract ($") || strings.Contains(got, "extract($") {
		t.Errorf("extract($N) not materialised: %q", got)
	}
	if !strings.Contains(got, `pg_catalog."extract"($1::text, col)`) {
		t.Errorf("unexpected materialisation: %q", got)
	}
}

func TestReshapeWholeRowAndStar(t *testing.T) {
	cases := []struct{ in, want string }{
		// A single-field name that matches a table alias can be a column of
		// that table or its whole row; without a catalog the alias is kept so
		// the reference is not reinterpreted.
		{"SELECT u FROM users u", "SELECT u FROM users u"},
		{"SELECT u FROM users u WHERE u.id = $1", "SELECT u FROM users u WHERE u.id = $1"},
		{"SELECT users FROM users", "SELECT users FROM users"},
		{"SELECT u.* FROM users u", "SELECT users.* FROM users"},
		{"SELECT u.id FROM users u WHERE u.id = $1 FOR UPDATE OF u", "SELECT users.id FROM users WHERE users.id = $1 FOR UPDATE OF users"},
	}
	for _, tc := range cases {
		got, err := Normalize(tc.in)
		if err != nil {
			t.Fatalf("%q: %v", tc.in, err)
		}
		if got != tc.want {
			t.Errorf("Normalize(%q):\n got: %q\nwant: %q", tc.in, got, tc.want)
		}
	}
}

func TestReshapeWindowLateralFunctionAndUsing(t *testing.T) {
	cases := []struct{ in, want string }{
		{
			"SELECT u.id, row_number() OVER (PARTITION BY u.id ORDER BY u.id) FROM users u",
			"SELECT users.id, row_number() OVER (PARTITION BY users.id ORDER BY users.id) FROM users",
		},
		{
			"SELECT * FROM users u CROSS JOIN LATERAL (SELECT u.id) s",
			"SELECT * FROM users CROSS JOIN LATERAL (SELECT users.id) t1",
		},
		{
			"SELECT g FROM users u CROSS JOIN generate_series(1, u.id) g",
			"SELECT g FROM users CROSS JOIN generate_series(1, users.id) g",
		},
		{
			"SELECT s.x FROM unnest(ARRAY[1]) AS s(x)",
			"SELECT t1.x FROM unnest(ARRAY[1]) t1(x)",
		},
		{
			"SELECT * FROM users u JOIN orders o USING (id) FOR UPDATE OF o",
			"SELECT * FROM users JOIN orders USING (id) FOR UPDATE OF orders",
		},
		{
			"SELECT users.id FROM users u NATURAL JOIN orders o",
			"SELECT users.id FROM users NATURAL JOIN orders",
		},
	}
	for _, tc := range cases {
		got, err := Normalize(tc.in)
		if err != nil {
			t.Fatalf("%q: %v", tc.in, err)
		}
		if got != tc.want {
			t.Errorf("Normalize(%q):\n got: %q\nwant: %q", tc.in, got, tc.want)
		}
	}
}

func TestReshapeDMLAliasesAndReturningLabels(t *testing.T) {
	cases := []struct{ in, want string }{
		{
			"UPDATE users u SET name = $1 WHERE u.id = $2 RETURNING u.id",
			"UPDATE users SET name = $1 WHERE users.id = $2 RETURNING users.id",
		},
		{
			"DELETE FROM users u WHERE u.id = $1 RETURNING u.id",
			"DELETE FROM users WHERE users.id = $1 RETURNING users.id",
		},
		{
			"INSERT INTO users AS u (id) VALUES ($1) RETURNING u.id",
			"INSERT INTO users (id) VALUES ($1) RETURNING users.id",
		},
		{
			"UPDATE users u SET name = $1 WHERE u.id = $2 RETURNING u",
			"UPDATE users u SET name = $1 WHERE u.id = $2 RETURNING u",
		},
		{
			"DELETE FROM users u WHERE u.id = $1 RETURNING u",
			"DELETE FROM users u WHERE u.id = $1 RETURNING u",
		},
		{
			"INSERT INTO users AS u (id) VALUES ($1) RETURNING u",
			"INSERT INTO users AS u (id) VALUES ($1) RETURNING u",
		},
		{
			"INSERT INTO users AS u (id) VALUES ($1) ON CONFLICT (id) DO UPDATE SET name = $2 WHERE u.id > 0",
			"INSERT INTO users (id) VALUES ($1) ON CONFLICT (id) DO UPDATE SET name = $2 WHERE users.id > 0",
		},
		{
			"MERGE INTO orders o USING staging_orders s ON o.id = s.id WHEN MATCHED THEN UPDATE SET total = s.total",
			"MERGE INTO orders USING staging_orders ON orders.id = staging_orders.id WHEN MATCHED THEN UPDATE SET total = staging_orders.total",
		},
		{
			"INSERT INTO users AS u (id) VALUES ($1) ON CONFLICT (id) DO UPDATE SET name = $2 WHERE excluded IS DISTINCT FROM u",
			"INSERT INTO users AS u (id) VALUES ($1) ON CONFLICT (id) DO UPDATE SET name = $2 WHERE excluded IS DISTINCT FROM u",
		},
		{
			"SELECT u.x FROM users AS u(x, y) WHERE u.y = $1",
			"SELECT users.x FROM users users(x, y) WHERE users.y = $1",
		},
	}
	for _, tc := range cases {
		got, err := Normalize(tc.in)
		if err != nil {
			t.Fatalf("%q: %v", tc.in, err)
		}
		if got != tc.want {
			t.Errorf("Normalize(%q):\n got: %q\nwant: %q", tc.in, got, tc.want)
		}
	}
}

func TestReshapeUnsupportedConstructSkipsAliasRewrite(t *testing.T) {
	// A join-level alias is not modeled; the statement's aliases must be left
	// untouched rather than partially rewritten.
	got, err := Normalize("SELECT j.* FROM (users u JOIN orders o ON o.user_id = u.id) AS j")
	if err != nil {
		t.Fatal(err)
	}
	if !strings.Contains(got, "users u") || !strings.Contains(got, "orders o") || !strings.Contains(got, "j") {
		t.Errorf("unsupported statement aliases were rewritten: %q", got)
	}
}

func TestReshapeCorrelatedRefInNestedSubqueryFrom(t *testing.T) {
	in := `SELECT u.id, (SELECT x FROM (SELECT a.x FROM t a WHERE a.uid = u.id) sub) FROM updated u JOIN t2 p ON p.uid = u.id`
	got, err := Normalize(in)
	if err != nil {
		t.Fatal(err)
	}
	if strings.Contains(got, "u.") {
		t.Errorf("outer alias `u` leaked into rewritten SQL: %q", got)
	}
}

func TestReshapeCoalesceArgsGetRewritten(t *testing.T) {
	cases := []struct{ name, in, leaked string }{
		{
			"cast and alias",
			"SELECT COALESCE(CAST(o.options -> $1 AS boolean), $2) FROM org.organization o LEFT JOIN org.workspace ON organization.id = workspace.org_id",
			"o.options",
		},
		{
			"nested func call",
			"SELECT COALESCE(sum(pg_stat_get_live_tuples(c.oid)), $1) FROM pg_class c LEFT JOIN pg_namespace ON pg_namespace.oid = c.relnamespace WHERE c.relkind = $2",
			"c.oid",
		},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			got, err := Normalize(tc.in)
			if err != nil {
				t.Fatal(err)
			}
			if strings.Contains(got, tc.leaked) {
				t.Errorf("%s not rewritten inside COALESCE: %q", tc.leaked, got)
			}
		})
	}
}

func TestReshapeAggFilterAndCaseExprRefsGetRewritten(t *testing.T) {
	got, err := Normalize(`WITH r AS (SELECT COALESCE(array_agg(DISTINCT CASE wu.role WHEN $1 THEN 'a' END) FILTER (WHERE wu.role IS NOT NULL), ARRAY[]::text[]) AS roles FROM org.workspace_user wu JOIN org.organization_user ON wu.org_user_id = organization_user.id GROUP BY wu.org_user_id) SELECT * FROM r`)
	if err != nil {
		t.Fatal(err)
	}
	if strings.Contains(got, "wu.") {
		t.Errorf("wu. refs not rewritten (FILTER and/or CASE arg): %q", got)
	}
}

func TestReshapePreservesParamHoles(t *testing.T) {
	cases := []string{
		"SELECT id FROM t WHERE a = $4 AND b = ANY(ARRAY[$1, $2])",
		"SELECT id FROM t WHERE (a, b) = ($3, $5)",
		"SELECT 1 FROM generate_series(1, $1) g WHERE g > $3",
		"SELECT count(*) FILTER (WHERE a = $1) FROM t WHERE b = $3",
		"SELECT (arr)[$1] FROM t WHERE b = $3",
		"SELECT f(x => $1) FROM t WHERE b = $3",
		`SELECT 1 FROM t WHERE name = $1 COLLATE "C" AND b = $3`,
		"INSERT INTO t (a, b) VALUES ($1, $3) ON CONFLICT (a) DO UPDATE SET b = $4",
	}
	for _, in := range cases {
		t.Run(in, func(t *testing.T) {
			got, err := Normalize(in)
			if err != nil {
				t.Fatal(err)
			}
			want := paramCounts(t, in)
			gotCounts := paramCounts(t, got)
			if !reflect.DeepEqual(gotCounts, want) {
				t.Errorf("params changed:\n in:  %q %v\n out: %q %v", in, want, got, gotCounts)
			}
		})
	}
}

func TestReshapeBoolSortSafety(t *testing.T) {
	// Safe predicates sort identically regardless of input order.
	a, err := Normalize("SELECT * FROM t WHERE id = 1 AND lower(name) = 'x'")
	if err != nil {
		t.Fatal(err)
	}
	b, err := Normalize("SELECT * FROM t WHERE lower(name) = 'x' AND id = 1")
	if err != nil {
		t.Fatal(err)
	}
	if a != b {
		t.Errorf("safe predicates did not sort:\n  %q\n  %q", a, b)
	}
	// Nested safe AND flattens and sorts.
	c, err := Normalize("SELECT * FROM t WHERE a = $1 AND (b = $2 AND c = $3)")
	if err != nil {
		t.Fatal(err)
	}
	if c != "SELECT * FROM t WHERE a = $1 AND b = $2 AND c = $3" {
		t.Errorf("nested safe AND canonical: %q", c)
	}
	// Volatile functions preserve order.
	volA, err := Normalize("SELECT * FROM t WHERE nextval('s') > 0 AND a = 1")
	if err != nil {
		t.Fatal(err)
	}
	volB, err := Normalize("SELECT * FROM t WHERE a = 1 AND nextval('s') > 0")
	if err != nil {
		t.Fatal(err)
	}
	if volA == volB || strings.Index(volA, "nextval") > strings.Index(volA, "a = 1") {
		t.Errorf("volatile predicates were reordered:\n  %q\n  %q", volA, volB)
	}
	// Casts are unsafe in this pass.
	castA, err := Normalize("SELECT * FROM t WHERE (a::int) = 1 AND b = 2")
	if err != nil {
		t.Fatal(err)
	}
	castB, err := Normalize("SELECT * FROM t WHERE b = 2 AND (a::int) = 1")
	if err != nil {
		t.Fatal(err)
	}
	if castA == castB || strings.Index(castA, "a::int") > strings.Index(castA, "b = 2") {
		t.Errorf("cast predicates were reordered:\n  %q\n  %q", castA, castB)
	}
	// Unlisted/SRF functions are unsafe.
	srfA, err := Normalize("SELECT * FROM t WHERE custom_fn(a) > 0 AND b = 1")
	if err != nil {
		t.Fatal(err)
	}
	srfB, err := Normalize("SELECT * FROM t WHERE b = 1 AND custom_fn(a) > 0")
	if err != nil {
		t.Fatal(err)
	}
	if srfA == srfB || strings.Index(srfA, "custom_fn") > strings.Index(srfA, "b = 1") {
		t.Errorf("unlisted function predicates were reordered:\n  %q\n  %q", srfA, srfB)
	}
}

func TestReshapeCommutativeSwapOnlySafeBuiltins(t *testing.T) {
	a, err := Normalize("SELECT * FROM t WHERE a = b")
	if err != nil {
		t.Fatal(err)
	}
	b, err := Normalize("SELECT * FROM t WHERE b = a")
	if err != nil {
		t.Fatal(err)
	}
	if a != b {
		t.Errorf("safe = operands did not canonicalize:\n  %q\n  %q", a, b)
	}
	q1, err := Normalize("SELECT * FROM t WHERE a OPERATOR(pg_catalog.=) b")
	if err != nil {
		t.Fatal(err)
	}
	q2, err := Normalize("SELECT * FROM t WHERE b OPERATOR(pg_catalog.=) a")
	if err != nil {
		t.Fatal(err)
	}
	if q1 == q2 {
		t.Errorf("schema-qualified operator was swapped:\n  %q\n  %q", q1, q2)
	}
	// Custom operator in a BoolExpr makes the whole BoolExpr order-sensitive.
	u1, err := Normalize("SELECT * FROM t WHERE a OPERATOR(pg_catalog.=) b AND c = 1")
	if err != nil {
		t.Fatal(err)
	}
	u2, err := Normalize("SELECT * FROM t WHERE c = 1 AND a OPERATOR(pg_catalog.=) b")
	if err != nil {
		t.Fatal(err)
	}
	if u1 == u2 {
		t.Errorf("unsafe operator predicates were reordered:\n  %q\n  %q", u1, u2)
	}
}

func TestReshapeLeavesBareColumnsInSubqueries(t *testing.T) {
	cases := []struct{ in, want string }{
		{
			"SELECT * FROM users u WHERE EXISTS (SELECT 1 FROM orders o WHERE id = 1)",
			"SELECT * FROM users WHERE EXISTS (SELECT 1 FROM orders WHERE id = 1)",
		},
		{
			"SELECT * FROM users u WHERE EXISTS (SELECT 1 FROM orders o WHERE o.user_id = id)",
			"SELECT * FROM users WHERE EXISTS (SELECT 1 FROM orders WHERE id = orders.user_id)",
		},
	}
	for _, tc := range cases {
		got, err := Normalize(tc.in)
		if err != nil {
			t.Fatalf("%q: %v", tc.in, err)
		}
		if got != tc.want {
			t.Errorf("Normalize(%q):\n got: %q\nwant: %q", tc.in, got, tc.want)
		}
	}
}

func TestReshapeJoinsAliasAndLockingScopeValidation(t *testing.T) {
	cases := []string{
		"SELECT 1 FROM (users a JOIN users a ON true) AS j",
		"SELECT * FROM (users a JOIN orders b ON b.user_id = a.id) AS j FOR UPDATE OF a",
	}
	for _, in := range cases {
		if got, err := Normalize(in); err != nil || got == "" {
			t.Errorf("Normalize(%q) = %q, %v", in, got, err)
		}
	}
}

func TestReshapeUntypedRangeSubselectGetsAlias(t *testing.T) {
	got, err := Normalize("SELECT * FROM (SELECT 1)")
	if err != nil {
		t.Fatal(err)
	}
	if got != "SELECT * FROM (SELECT 1) t1" {
		t.Errorf("got %q", got)
	}
}

func TestReshapeBoolSortIgnoresLocations(t *testing.T) {
	a, err := Normalize("SELECT * FROM t WHERE lower(a) = 'x' AND lower(a) = 'y'")
	if err != nil {
		t.Fatal(err)
	}
	b, err := Normalize("SELECT * FROM t WHERE lower(a) = 'y' AND lower(a) = 'x'")
	if err != nil {
		t.Fatal(err)
	}
	if a != b {
		t.Errorf("location affected predicate order:\n  %q\n  %q", a, b)
	}
}

func TestReshapeUnionBothArms(t *testing.T) {
	a, err := Normalize("SELECT u.id FROM users u UNION SELECT o.user_id FROM orders o")
	if err != nil {
		t.Fatal(err)
	}
	b, err := Normalize("SELECT users.id FROM users UNION SELECT orders.user_id FROM orders")
	if err != nil {
		t.Fatal(err)
	}
	if a != b {
		t.Errorf("UNION arms did not collapse to the same form:\n  a: %q\n  b: %q", a, b)
	}
}

func TestReshapeInsertWithClauseGetsFixups(t *testing.T) {
	sql := `WITH c AS (SELECT gs.r FROM t gs WHERE extract($1 FROM gs.r) NOT IN ($2, $3)) INSERT INTO x SELECT * FROM c`
	got, err := Normalize(sql)
	if err != nil {
		t.Fatal(err)
	}
	if strings.Contains(got, "extract ($") || strings.Contains(got, "extract($") {
		t.Errorf("extract($N ...) not fixed inside INSERT's CTE: %q", got)
	}
	if !strings.Contains(got, `pg_catalog."extract"($1::text, t.r)`) {
		t.Errorf("extract param not materialised: %q", got)
	}
}

// paramCounts counts occurrences of each $N after a full protoreflect walk.
func paramCounts(t *testing.T, sql string) map[int32]int {
	t.Helper()
	tree, err := pg_query.Parse(sql)
	if err != nil {
		t.Fatalf("parse %q: %v", sql, err)
	}
	counts := map[int32]int{}
	for _, raw := range tree.Stmts {
		if raw == nil {
			continue
		}
		pg_query.WalkNodes(raw.Stmt, func(n *pg_query.Node) {
			if p, ok := n.Node.(*pg_query.Node_ParamRef); ok {
				counts[p.ParamRef.Number]++
			}
		})
	}
	return counts
}
