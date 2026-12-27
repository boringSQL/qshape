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
