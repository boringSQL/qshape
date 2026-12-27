package qshape

import (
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
