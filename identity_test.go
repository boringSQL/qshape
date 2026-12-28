package qshape

import (
	"slices"
	"strings"
	"testing"

	"github.com/boringsql/qshape/internal/pgparse"
)

func TestNamespaceKey(t *testing.T) {
	cases := []struct {
		sql  string
		want string
	}{
		{"SELECT * FROM users", schemaUnresolved},
		{"SELECT * FROM public.users JOIN orders ON orders.user_id = users.id", schemaUnresolved},
		{"SELECT * FROM public.users JOIN analytics.events ON events.user_id = users.id", "schemas:analytics,public"},
		{"SELECT * FROM b.t JOIN a.t ON a.t.id = b.t.id JOIN b.u ON b.u.id = b.t.id", "schemas:a,b"},
		{"WITH recent AS (SELECT * FROM public.orders) SELECT * FROM recent", "schemas:public"},
		{"WITH recent AS (SELECT * FROM orders) SELECT * FROM recent", schemaUnresolved},
		{"SELECT 1", "schemas:"},
	}
	for _, tc := range cases {
		tree, err := pgparse.Parse(tc.sql)
		if err != nil {
			t.Fatalf("parse %q: %v", tc.sql, err)
		}
		if got := namespaceKey(tree); got != tc.want {
			t.Errorf("namespaceKey(%q) = %q, want %q", tc.sql, got, tc.want)
		}
	}
	if got := namespaceKey(nil); got != schemaUnresolved {
		t.Errorf("namespaceKey(nil) = %q, want %q", got, schemaUnresolved)
	}
}

func identityKeyFor(t *testing.T, sql string, policy Policy) (string, []int) {
	t.Helper()
	tree, err := pgparse.Parse(sql)
	if err != nil {
		t.Fatalf("parse %q: %v", sql, err)
	}
	shape, layout, err := identityKey(tree, policy)
	if err != nil {
		t.Fatalf("identityKey %q: %v", sql, err)
	}
	return shape, layout
}

func TestIdentityKeys(t *testing.T) {
	shape, layout := identityKeyFor(t, "SELECT * FROM public.users WHERE id = $1", PolicyWorkload)
	if len(shape) != len("qs3:")+64 || !strings.HasPrefix(shape, "qs3:") {
		t.Fatalf("bad shape_id %q", shape)
	}
	if len(layout) != 1 || layout[0] != 1 {
		t.Fatalf("bad layout %v", layout)
	}
	shape2, _ := identityKeyFor(t, "SELECT * FROM public.users WHERE id = $1", PolicyWorkload)
	if shape != shape2 {
		t.Fatal("keys are not deterministic")
	}

	shapeA, layoutA := identityKeyFor(t, "SELECT * FROM public.users WHERE a = $1 OR b = $3", PolicyWorkload)
	shapeB, layoutB := identityKeyFor(t, "SELECT * FROM public.users WHERE a = $1 OR b = $2", PolicyWorkload)
	if shapeA != shapeB {
		t.Fatal("dense canonical layout did not share shape_id")
	}
	if slices.Equal(layoutA, layoutB) {
		t.Fatal("parameter layout did not record original positions")
	}

	litA, _ := identityKeyFor(t, "SELECT * FROM public.users WHERE a = 1", PolicyWorkload)
	litB, _ := identityKeyFor(t, "SELECT * FROM public.users WHERE a = 2", PolicyWorkload)
	if litA != litB {
		t.Fatal("literal values changed identity")
	}

	otherNS, _ := identityKeyFor(t, "SELECT * FROM analytics.users WHERE id = $1", PolicyWorkload)
	if shape == otherNS {
		t.Fatal("namespace change did not rotate shape_id")
	}

	tree, err := pgparse.Parse("SELECT 1")
	if err != nil {
		t.Fatal(err)
	}
	if s, l, err := identityKey(tree, Policy{}); err == nil || s != "" || l != nil {
		t.Fatalf("invalid policy returned keys: %q %v %v", s, l, err)
	}
	if _, _, err := identityKey(nil, PolicyWorkload); err == nil {
		t.Fatal("nil tree returned keys")
	}
}

// TestIdentityNegativeLaw checks structurally different queries never share a shape_id.
func TestIdentityNegativeLaw(t *testing.T) {
	pairs := []struct {
		name string
		a, b string
	}{
		{"limit vs offset", "SELECT * FROM public.users LIMIT 1", "SELECT * FROM public.users OFFSET 1"},
		{"limit values", "SELECT * FROM public.users LIMIT 1", "SELECT * FROM public.users LIMIT 2"},
		{"literal vs string", "SELECT * FROM public.users WHERE a = 1", "SELECT * FROM public.users WHERE a = '1'"},
		{"cast type", "SELECT $1::int", "SELECT $1::text"},
		{"insert column order", "INSERT INTO public.t (a, b) VALUES (1, 2)", "INSERT INTO public.t (b, a) VALUES (1, 2)"},
		{"in arity", "SELECT * FROM public.users WHERE id = 1", "SELECT * FROM public.users WHERE id IN (1, 2)"},
		{"equals vs any", "SELECT * FROM public.users WHERE id = $1", "SELECT * FROM public.users WHERE id = ANY($1)"},
		{"null vs value", "SELECT * FROM public.users WHERE a = NULL", "SELECT * FROM public.users WHERE a = 1"},
	}
	for _, tc := range pairs {
		a, _, err := ShapeID(tc.a)
		if err != nil {
			t.Fatalf("%s: parse %q: %v", tc.name, tc.a, err)
		}
		b, _, err := ShapeID(tc.b)
		if err != nil {
			t.Fatalf("%s: parse %q: %v", tc.name, tc.b, err)
		}
		if a == b {
			t.Errorf("%s: expected distinct shape_id for %q and %q", tc.name, tc.a, tc.b)
		}
	}
}

// TestKeyHashRotation checks each preimage input rotates the shape key.
func TestKeyHashRotation(t *testing.T) {
	base := keyHash(shapeDomain, PolicyWorkload, "schemas:public", []byte("desc"))
	cases := []struct {
		name      string
		policy    Policy
		namespace string
	}{
		{"policy name", Policy{Name: "qshape.other", Version: 1, PreimageFormat: PreimageFormatASTSlots}, "schemas:public"},
		{"policy version", Policy{Name: "qshape.workload", Version: 2, PreimageFormat: PreimageFormatASTSlots}, "schemas:public"},
		{"preimage format", Policy{Name: "qshape.workload", Version: 1, PreimageFormat: "ast-slots.v2"}, "schemas:public"},
		{"namespace", PolicyWorkload, "schemas:analytics"},
	}
	for _, tc := range cases {
		if got := keyHash(shapeDomain, tc.policy, tc.namespace, []byte("desc")); got == base {
			t.Errorf("%s did not rotate shape_id", tc.name)
		}
	}
}

// TestShapeIDLayouts checks permuted parameters share a shape_id but not a layout.
func TestShapeIDLayouts(t *testing.T) {
	shapeA, layoutA, err := ShapeID("SELECT * FROM public.users WHERE a = $1 AND b = $2")
	if err != nil {
		t.Fatal(err)
	}
	shapeB, layoutB, err := ShapeID("SELECT * FROM public.users WHERE a = $2 AND b = $1")
	if err != nil {
		t.Fatal(err)
	}
	if shapeA != shapeB {
		t.Fatalf("permuted predicates did not share shape_id: %s != %s", shapeA, shapeB)
	}
	if slices.Equal(layoutA, layoutB) {
		t.Fatalf("permuted predicates share layout %v", layoutA)
	}
}

// TestShapeIDErrors checks parse failures and invalid policy produce no key.
func TestShapeIDErrors(t *testing.T) {
	if shape, layout, err := ShapeID("SELECT FROM WHERE"); err == nil || shape != "" || layout != nil {
		t.Fatalf("parse failure returned key: %q %v %v", shape, layout, err)
	}
	tree, err := pgparse.Parse("SELECT 1")
	if err != nil {
		t.Fatal(err)
	}
	if shape, layout, err := identityKey(tree, Policy{}); err == nil || shape != "" || layout != nil {
		t.Fatalf("invalid policy returned key: %q %v %v", shape, layout, err)
	}
}
