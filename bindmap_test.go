package qshape

import (
	"encoding/json"
	"reflect"
	"testing"

	"github.com/boringsql/qshape/internal/pgparse"
)

func TestStrictParamLayout(t *testing.T) {
	cases := []struct {
		sql  string
		want []int
	}{
		{"SELECT $1, $3", []int{1, 3}},
		{"SELECT $1, $1, $3", []int{1, 3}},
		{"SELECT * FROM (SELECT $2) s WHERE x = $1", []int{2, 1}},
		{"WITH c AS (SELECT $2) SELECT * FROM c", []int{2}},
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
		sql    string
		want   string
		layout []int
	}{
		{"SELECT $1, $3", "SELECT $1, $2", []int{1, 3}},
		{"SELECT $1, $1, $3", "SELECT $1, $1, $2", []int{1, 3}},
		{"SELECT * FROM (SELECT $2) s WHERE x = $1", "SELECT * FROM (SELECT $1) s WHERE x = $2", []int{2, 1}},
		{"SELECT 1", "SELECT 1", nil},
	}
	for _, tc := range cases {
		tree, err := pgparse.Parse(tc.sql)
		if err != nil {
			t.Fatalf("parse %q: %v", tc.sql, err)
		}
		dense, layout := denseParams(tree)
		if !reflect.DeepEqual(layout, tc.layout) {
			t.Errorf("denseParams(%q) layout = %v, want %v", tc.sql, layout, tc.layout)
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
	if tree, layout := denseParams(nil); tree != nil || layout != nil {
		t.Errorf("denseParams(nil) = %v, %v", tree, layout)
	}
}

// TestMapBinds checks strict binds are reordered into canonical order, ignoring hole binds.
func TestMapBinds(t *testing.T) {
	cases := []struct {
		name   string
		binds  []string
		layout []int
		want   []string
	}{
		{"reorder", []string{"a", "b"}, []int{2, 1}, []string{"b", "a"}},
		{"holes ignored", []string{"a", "b", "c"}, []int{1, 3}, []string{"a", "c"}},
		{"empty", nil, nil, nil},
	}
	for _, tc := range cases {
		got, err := MapBinds(tc.binds, tc.layout)
		if err != nil {
			t.Fatalf("%s: %v", tc.name, err)
		}
		if !reflect.DeepEqual(got, tc.want) {
			t.Errorf("%s: MapBinds = %v, want %v", tc.name, got, tc.want)
		}
	}
}

// TestMapBindsErrors checks out-of-range and duplicate layout indices fail.
func TestMapBindsErrors(t *testing.T) {
	for _, layout := range [][]int{{0}, {3}, {1, 1}, {2, 2}} {
		if _, err := MapBinds([]string{"a", "b"}, layout); err == nil {
			t.Errorf("MapBinds layout %v: expected error", layout)
		}
	}
}

// TestMapBindsJSONRoundTrip checks mapping still works after JSON encode/decode.
func TestMapBindsJSONRoundTrip(t *testing.T) {
	type fixture struct {
		Binds  []string `json:"binds"`
		Layout []int    `json:"layout"`
	}
	in := fixture{Binds: []string{"a", "b"}, Layout: []int{2, 1}}
	raw, err := json.Marshal(in)
	if err != nil {
		t.Fatal(err)
	}
	var out fixture
	if err := json.Unmarshal(raw, &out); err != nil {
		t.Fatal(err)
	}
	got, err := MapBinds(out.Binds, out.Layout)
	if err != nil {
		t.Fatal(err)
	}
	if want := []string{"b", "a"}; !reflect.DeepEqual(got, want) {
		t.Errorf("MapBinds after JSON = %v, want %v", got, want)
	}
}
