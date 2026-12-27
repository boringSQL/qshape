package qshape

import (
	"reflect"
	"testing"

	"github.com/boringsql/qshape/internal/pgparse"
)

func TestStrictParamLayout(t *testing.T) {
	cases := []struct {
		sql  string
		want []int32
	}{
		{"SELECT $1, $3", []int32{1, 3}},
		{"SELECT $1, $1, $3", []int32{1, 3}},
		{"SELECT * FROM (SELECT $2) s WHERE x = $1", []int32{2, 1}},
		{"WITH c AS (SELECT $2) SELECT * FROM c", []int32{2}},
		{"SELECT 1", nil},
	}
	for _, tc := range cases {
		tree, err := pgparse.Parse(tc.sql)
		if err != nil {
			t.Fatalf("parse %q: %v", tc.sql, err)
		}
		if got := strictParamLayout(tree); !reflect.DeepEqual(got, tc.want) {
			t.Errorf("strictParamLayout(%q) = %v, want %v", tc.sql, got, tc.want)
		}
	}
	if got := strictParamLayout(nil); got != nil {
		t.Errorf("strictParamLayout(nil) = %v, want nil", got)
	}
}

func TestDenseParams(t *testing.T) {
	cases := []struct {
		sql   string
		want  string
		index map[int32]int32
	}{
		{"SELECT $1, $3", "SELECT $1, $2", map[int32]int32{1: 1, 3: 2}},
		{"SELECT $1, $1, $3", "SELECT $1, $1, $2", map[int32]int32{1: 1, 3: 2}},
		{"SELECT * FROM (SELECT $2) s WHERE x = $1", "SELECT * FROM (SELECT $1) s WHERE x = $2", map[int32]int32{2: 1, 1: 2}},
		{"SELECT 1", "SELECT 1", nil},
	}
	for _, tc := range cases {
		tree, err := pgparse.Parse(tc.sql)
		if err != nil {
			t.Fatalf("parse %q: %v", tc.sql, err)
		}
		dense, index := denseParams(tree)
		if !reflect.DeepEqual(index, tc.index) {
			t.Errorf("denseParams(%q) index = %v, want %v", tc.sql, index, tc.index)
		}
		got, err := pgparse.Deparse(dense)
		if err != nil {
			t.Fatalf("deparse %q: %v", tc.sql, err)
		}
		if got != tc.want {
			t.Errorf("denseParams(%q) = %q, want %q", tc.sql, got, tc.want)
		}
		orig, err := pgparse.Deparse(tree)
		if err != nil {
			t.Fatalf("deparse original %q: %v", tc.sql, err)
		}
		if orig != tc.sql {
			t.Errorf("denseParams mutated original %q to %q", tc.sql, orig)
		}
	}
	if tree, index := denseParams(nil); tree != nil || index != nil {
		t.Errorf("denseParams(nil) = %v, %v", tree, index)
	}
}
