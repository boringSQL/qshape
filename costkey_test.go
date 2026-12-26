package qshape

import "testing"

func TestCostKeyErrorsTyped(t *testing.T) {
	_, err := CostKey("SELECT FROM WHERE")
	if got := canonicalErrorCode(t, err); got != CanonicalCodeParseError {
		t.Errorf("parse error code = %q, want %q", got, CanonicalCodeParseError)
	}
	_, err = CostKey("SELECT * FROM users FOR UPDATE OF missing")
	if got := canonicalErrorCode(t, err); got != CanonicalCodeRenderError {
		t.Errorf("scope error code = %q, want %q", got, CanonicalCodeRenderError)
	}
}

func TestCostKeyDropsStatementSortOnly(t *testing.T) {
	a, err := CostKey("SELECT id FROM t ORDER BY id")
	if err != nil {
		t.Fatal(err)
	}
	b, err := CostKey("SELECT id FROM t ORDER BY name")
	if err != nil {
		t.Fatal(err)
	}
	if a != b {
		t.Errorf("statement ORDER BY changed key:\n  %q\n  %q", a, b)
	}
	c, err := CostKey("SELECT id FROM t ORDER BY id LIMIT 10")
	if err != nil {
		t.Fatal(err)
	}
	d, err := CostKey("SELECT id FROM t ORDER BY id")
	if err != nil {
		t.Fatal(err)
	}
	if c == d {
		t.Errorf("LIMIT presence was dropped: %q", c)
	}
	aggA, err := CostKey("SELECT array_agg(id ORDER BY id) FROM t")
	if err != nil {
		t.Fatal(err)
	}
	aggB, err := CostKey("SELECT array_agg(id ORDER BY name) FROM t")
	if err != nil {
		t.Fatal(err)
	}
	if aggA == aggB {
		t.Errorf("aggregate ORDER BY was dropped: %q", aggA)
	}
}

func TestCostKeyMatchesCanonicalForm(t *testing.T) {
	for _, sql := range prettifySeeds {
		canonical, err := Normalize(sql)
		if err != nil {
			continue
		}
		rawKey, err := CostKey(sql)
		if err != nil {
			t.Fatalf("CostKey(%q): %v", sql, err)
		}
		canonicalKey, err := CostKey(canonical)
		if err != nil {
			t.Fatalf("CostKey(%q): %v", canonical, err)
		}
		if rawKey != canonicalKey {
			t.Errorf("CostKey differs between raw and canonical form for %.70q:\n  raw:       %s\n  canonical: %s", sql, rawKey, canonicalKey)
		}
	}
}
