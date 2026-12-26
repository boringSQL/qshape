package qshape

import (
	"errors"
	"testing"
)

func TestNormalizeInvalid(t *testing.T) {
	if _, err := Normalize("SELECT FROM WHERE"); err == nil {
		t.Error("expected error on invalid SQL")
	}
}

// Golden ORM fixtures: each group's variants must normalize to one canonical
// form (aliases canonicalized, optional AS absorbed by the deparser,
// AND-predicates sorted), and
// distinct groups must not collide.
func TestNormalizeORMFixtures(t *testing.T) {
	groups := [][]string{
		// Rails .where(id: ...) — alias, AS, renamed-alias variants
		{
			"SELECT users.id, users.name FROM users WHERE users.id = $1",
			"SELECT u.id, u.name FROM users u WHERE u.id = $1",
			"SELECT u.id, u.name FROM users AS u WHERE u.id = $1",
			"SELECT users_alias.id, users_alias.name FROM users users_alias WHERE users_alias.id = $1",
		},
		// Rails/ActiveRecord .joins(:posts) — aliased JOIN + AND reorder
		{
			"SELECT u.id, p.title FROM users u JOIN posts p ON p.user_id = u.id WHERE u.id = $1 AND p.published = $2",
			"SELECT u.id, p.title FROM users u JOIN posts p ON p.user_id = u.id WHERE p.published = $2 AND u.id = $1",
			"SELECT u.id, p.title FROM users AS u INNER JOIN posts AS p ON p.user_id = u.id WHERE u.id = $1 AND p.published = $2",
		},
		// Soft-delete scope with AND reorder
		{
			"SELECT users.id FROM users WHERE users.tenant_id = $1 AND users.deleted_at IS NULL",
			"SELECT u.id FROM users u WHERE u.tenant_id = $1 AND u.deleted_at IS NULL",
			"SELECT u.id FROM users AS u WHERE u.deleted_at IS NULL AND u.tenant_id = $1",
			"SELECT users.id FROM users WHERE users.deleted_at IS NULL AND users.tenant_id = $1",
		},
		// UPDATE with AND reorder
		{
			"UPDATE users SET name = $1 WHERE users.id = $2 AND users.tenant_id = $3",
			"UPDATE users SET name = $1 WHERE users.tenant_id = $3 AND users.id = $2",
		},
		// DELETE with alias + AND reorder
		{
			"DELETE FROM users WHERE users.id = $1 AND users.tenant_id = $2",
			"DELETE FROM users u WHERE u.id = $1 AND u.tenant_id = $2",
			"DELETE FROM users WHERE users.tenant_id = $2 AND users.id = $1",
		},
		// Aggregate with alias + AND reorder (Prisma/Sequelize count pattern)
		{
			"SELECT COUNT(*) FROM orders WHERE orders.status = $1 AND orders.user_id = $2",
			"SELECT COUNT(*) FROM orders o WHERE o.status = $1 AND o.user_id = $2",
			"SELECT COUNT(*) FROM orders WHERE orders.user_id = $2 AND orders.status = $1",
		},
		// INSERT with RETURNING — separate canonical form from plain INSERT
		{
			"INSERT INTO users (name, email) VALUES ($1, $2) RETURNING id",
		},
		// Prisma findUnique-style alias variants
		{
			"SELECT users.id, users.email, users.created_at FROM users WHERE users.email = $1 LIMIT 1",
			"SELECT u.id, u.email, u.created_at FROM users u WHERE u.email = $1 LIMIT 1",
			"SELECT u.id, u.email, u.created_at FROM users AS u WHERE u.email = $1 LIMIT 1",
		},
	}
	canonicals := make(map[string]int)
	total := 0
	for gi, group := range groups {
		var first string
		for vi, raw := range group {
			got, err := Normalize(raw)
			if err != nil {
				t.Fatalf("group %d variant %d: Normalize(%q) error: %v", gi, vi, raw, err)
			}
			if vi == 0 {
				first = got
				if prev, dup := canonicals[got]; dup {
					t.Errorf("group %d canonical %q collides with group %d", gi, got, prev)
				}
				canonicals[got] = gi
			} else if got != first {
				t.Errorf("group %d variant %d diverged:\n  first:  %q\n  this:   %q\n  input:  %q",
					gi, vi, first, got, raw)
			}
			total++
		}
	}
	if total < 20 {
		t.Errorf("fixture count = %d, want >= 20 per Phase 0.x target", total)
	}
}

func canonicalErrorCode(t *testing.T, err error) string {
	t.Helper()
	if err == nil {
		t.Fatal("expected a canonicalization error")
	}
	var ce *CanonicalError
	if !errors.As(err, &ce) {
		t.Fatalf("error %v is not *CanonicalError", err)
	}
	return ce.Code
}

func TestNormalizeTypedErrors(t *testing.T) {
	_, err := Normalize("SELECT FROM WHERE")
	if got := canonicalErrorCode(t, err); got != CanonicalCodeParseError {
		t.Errorf("parse error code = %q, want %q", got, CanonicalCodeParseError)
	}
	_, err = Parse("SELECT FROM WHERE")
	if got := canonicalErrorCode(t, err); got != CanonicalCodeParseError {
		t.Errorf("Parse error code = %q, want %q", got, CanonicalCodeParseError)
	}
	_, err = Fingerprint("SELECT FROM WHERE")
	if got := canonicalErrorCode(t, err); got != CanonicalCodeParseError {
		t.Errorf("Fingerprint error code = %q, want %q", got, CanonicalCodeParseError)
	}
	_, err = Normalize("SELECT * FROM users FOR UPDATE OF missing")
	if got := canonicalErrorCode(t, err); got != CanonicalCodeRenderError {
		t.Errorf("scope error code = %q, want %q", got, CanonicalCodeRenderError)
	}
	fp, canonical, err := fingerprintNormalized("SELECT FROM WHERE")
	if got := canonicalErrorCode(t, err); got != CanonicalCodeParseError {
		t.Errorf("fingerprintNormalized error code = %q, want %q", got, CanonicalCodeParseError)
	}
	if fp != "" || canonical != "" {
		t.Errorf("parse failure returned fp=%q canonical=%q, want both empty", fp, canonical)
	}
}

func TestNormalizeFixedPointWithinThreePasses(t *testing.T) {
	cases := append([]string(nil), prettifySeeds...)
	cases = append(cases,
		"SELECT u FROM users u",
		"SELECT extract(month FROM ts) FROM t",
		"SELECT extract($1 FROM ts) FROM t",
		"SELECT * FROM t WHERE a = $1 AND (b = $2 AND c = $3)",
		"SELECT * FROM users u WHERE EXISTS (SELECT 1 FROM users x WHERE x.id = u.id)",
		"SELECT * FROM users u CROSS JOIN LATERAL (SELECT u.id) s",
		"SELECT * FROM t WHERE nextval('s') > 0 AND a = 1",
		"UPDATE users u SET name = $1 WHERE u.id = $2 RETURNING u",
	)
	for _, in := range cases {
		first, err := Normalize(in)
		if err != nil {
			t.Fatalf("Normalize(%q): %v", in, err)
		}
		cur := first
		converged := false
		for pass := 0; pass < 3; pass++ {
			next, err := Normalize(cur)
			if err != nil {
				t.Fatalf("renormalize pass %d of %q: %v", pass+1, in, err)
			}
			if next == cur {
				converged = true
				break
			}
			cur = next
		}
		if !converged {
			t.Errorf("canonical form did not stabilize within 3 passes for %q:\n  %q", in, first)
		}
	}
	float := "SELECT 1.5, .5, 1e10 FROM t"
	if out, err := Normalize(float); err != nil || out == "" {
		t.Errorf("normalizing literal projection failed: %q, %v", out, err)
	}
}
