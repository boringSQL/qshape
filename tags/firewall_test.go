package tags

import (
	"reflect"
	"strings"
	"testing"
)

func hasControlChar(s string) bool {
	for i := 0; i < len(s); i++ {
		if s[i] < 0x20 || s[i] == 0x7f {
			return true
		}
	}
	return false
}

func assertClassifiedSafe(t *testing.T, got ClassifiedTags) {
	t.Helper()
	if name := got.RegresqlMeta["name"]; name != "" {
		t.Errorf("unexpected injected name %q", name)
	}
	for k, v := range got.Owners {
		if hasControlChar(k) || hasControlChar(v) {
			t.Errorf("Owners[%s] contains control char: %q", k, v)
		}
	}
	for k, v := range got.RegresqlMeta {
		if hasControlChar(k) || hasControlChar(v) {
			t.Errorf("RegresqlMeta[%s] contains control char: %q", k, v)
		}
	}
	for _, k := range got.TagConflicts {
		if hasControlChar(k) {
			t.Errorf("TagConflicts contains control char: %q", k)
		}
	}
	for _, d := range got.DynamicKeys {
		if hasControlChar(d.Key) {
			t.Errorf("DynamicKeys contains control char: %q", d.Key)
		}
	}
}

func TestControlCharFirewallAcrossFormats(t *testing.T) {
	cases := []struct {
		name string
		sql  string
	}{
		{"header raw tab", "-- description: desc\t-- name: evil\nSELECT 1"},
		{"sqlcommenter decoded newline", "SELECT 1 /*description='desc%0A--%20name:%20evil%0A--%20max-cost:%201',controller='orders%0A--%20name:%20evil'*/"},
		{"sqlcommenter raw newline", "SELECT 1 /*description='desc\n-- name: evil'*/"},
		{"sqlcommenter key newline", "SELECT 1 /*%0Aname='evil'*/"},
		{"sqlcommenter key escape", "SELECT 1 /*%1B[31m='evil'*/"},
		{"sqlcommenter value delete", "SELECT 1 /*controller='bad%7Fvalue'*/"},
		{"marginalia raw newline", "/*application:billing\n-- name: evil,controller:orders*/ SELECT 1"},
		{"bare comment newline", "/* evil\n-- name: injected */ SELECT 1"},
	}
	for _, c := range cases {
		t.Run(c.name, func(t *testing.T) {
			assertClassifiedSafe(t, Classify(Extract(c.sql), nil))
			assertClassifiedSafe(t, ClassifyMany([]string{c.sql}, nil))
		})
	}
}

func TestControlCharInKeyDropsTagEntirely(t *testing.T) {
	got := Classify(Extract("SELECT 1 /*%0Aname='evil'*/"), nil)
	if len(got.DynamicKeys) != 0 || len(got.RegresqlMeta) != 0 || len(got.Owners) != 0 {
		t.Fatalf("control-char key should be dropped without tracking: %+v", got)
	}
}

func TestReservedValuesKeepLongTextAndEmail(t *testing.T) {
	desc := strings.Repeat("d", 300)
	got := Classify([]Tag{
		{Key: "description", Value: desc, Format: FormatHeader},
		{Key: "name", Value: "support@example.com", Format: FormatHeader},
	}, nil)
	if got.RegresqlMeta["description"] != desc {
		t.Errorf("long reserved description should survive")
	}
	if got.RegresqlMeta["name"] != "support@example.com" {
		t.Errorf("reserved name should not be content-firewalled: %+v", got.RegresqlMeta)
	}
}

func TestControlCharTagIsCountedDynamic(t *testing.T) {
	got := Classify(Extract("SELECT 1 /*description='desc%0A--%20name:%20evil'*/"), nil)
	if got.RegresqlMeta["description"] != "" {
		t.Fatalf("unsafe description should be omitted: %+v", got.RegresqlMeta)
	}
	found := false
	for _, d := range got.DynamicKeys {
		if d.Key == "description" && d.ValueCardinalitySeen > 0 {
			found = true
		}
	}
	if !found {
		t.Fatalf("unsafe description should be counted in DynamicKeys: %+v", got.DynamicKeys)
	}
}

func TestURLDecodeOnlySqlcommenter(t *testing.T) {
	cases := []struct {
		name string
		sql  string
		want func(ClassifiedTags) string
	}{
		{
			name: "header literal",
			sql:  "-- name: foo+bar%20baz\nSELECT 1",
			want: func(c ClassifiedTags) string { return c.RegresqlMeta["name"] },
		},
		{
			name: "marginalia literal",
			sql:  "/*application:foo+bar%20baz*/ SELECT 1",
			want: func(c ClassifiedTags) string { return c.Owners["application"] },
		},
		{
			name: "sqlcommenter decoded",
			sql:  "SELECT 1 /*controller='foo+bar%20baz'*/",
			want: func(c ClassifiedTags) string { return c.Owners["controller"] },
		},
	}
	for _, c := range cases {
		t.Run(c.name, func(t *testing.T) {
			got := c.want(Classify(Extract(c.sql), nil))
			if strings.Contains(c.name, "sqlcommenter") {
				if got != "foo bar baz" {
					t.Fatalf("got %q, want decoded", got)
				}
			} else if got != "foo+bar%20baz" {
				t.Fatalf("got %q, want literal", got)
			}
		})
	}
}

func TestHintAndBareCommentsDoNotSetName(t *testing.T) {
	for _, sql := range []string{
		"/*+ IndexScan(orders orders_pkey) */ SELECT * FROM orders",
		"/* GetUserByID */ SELECT 1",
		"-- some free-form comment\nSELECT 1",
	} {
		if got := Extract(sql); strings.HasPrefix(sql, "/*+") && len(got) != 0 {
			t.Errorf("hint comment should not produce tags: %+v", got)
		}
		classified := Classify(Extract(sql), nil)
		if classified.RegresqlMeta["name"] != "" {
			t.Errorf("comment set query name for %q: %+v", sql, classified.RegresqlMeta)
		}
	}
	explicit := Classify(Extract("-- name: real-name\nSELECT 1"), nil)
	if explicit.RegresqlMeta["name"] != "real-name" {
		t.Errorf("explicit header name = %q, want real-name", explicit.RegresqlMeta["name"])
	}
	otherFormat := Classify([]Tag{{Key: "name", Value: "from-sc", Format: FormatSqlcommenter}}, nil)
	if otherFormat.RegresqlMeta["name"] != "" {
		t.Errorf("non-header name should be ignored: %+v", otherFormat.RegresqlMeta)
	}
}

func TestClassifyExtractAndClassifyManyAgree(t *testing.T) {
	for _, sql := range []string{
		"-- controller: bad\tvalue\nSELECT 1 /*controller='good'*/",
		"SELECT 1 /*controller='good',controller='alice@example.com'*/",
		"-- controller: A\nSELECT 1 /*controller='B'*/",
		"SELECT 1 /*controller='good',action='unclosed*/",
	} {
		a := Classify(Extract(sql), nil)
		b := ClassifyMany([]string{sql}, nil)
		if !reflect.DeepEqual(a, b) {
			t.Errorf("Extract/ClassifyMany disagree for %q:\n extract=%+v\n many=%+v", sql, a, b)
		}
	}
}
