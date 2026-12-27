package ir

import (
	"bytes"
	"testing"

	"github.com/boringsql/qshape/internal/pgparse"
)

func TestEncodeConstModes(t *testing.T) {
	stringConst := func(s string) *pgparse.A_Const {
		return &pgparse.A_Const{Val: &pgparse.A_Const_Sval{Sval: &pgparse.String{Sval: s}}}
	}
	cases := []struct {
		name     string
		c        *pgparse.A_Const
		mode     literalMode
		contains []string
		absent   []string
	}{
		{
			name:     "redacted string",
			c:        stringConst("secret"),
			mode:     modeRedact,
			contains: []string{"string"},
			absent:   []string{"secret"},
		},
		{
			name:     "interval string",
			c:        stringConst("secret"),
			mode:     modeInterval,
			contains: []string{"interval"},
			absent:   []string{"secret"},
		},
		{
			name:     "null interval stays null",
			c:        &pgparse.A_Const{Isnull: true},
			mode:     modeInterval,
			contains: []string{"null"},
			absent:   []string{"interval"},
		},
		{
			name:     "numeric mode drops strings",
			c:        stringConst("secret"),
			mode:     modeNumeric,
			contains: []string{"string"},
			absent:   []string{"secret"},
		},
		{
			name:     "extract field keeps string",
			c:        stringConst("month"),
			mode:     modeExtractField,
			contains: []string{"string", "month"},
		},
	}
	for _, tc := range cases {
		var buf bytes.Buffer
		encodeConst(&buf, tc.c, tc.mode)
		got := buf.Bytes()
		for _, want := range tc.contains {
			if !bytes.Contains(got, []byte(want)) {
				t.Errorf("%s: missing %q", tc.name, want)
			}
		}
		for _, unwanted := range tc.absent {
			if bytes.Contains(got, []byte(unwanted)) {
				t.Errorf("%s: leaked %q", tc.name, unwanted)
			}
		}
	}
}
