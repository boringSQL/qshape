package tags

import (
	"encoding/json"
	"fmt"
	"reflect"
	"testing"
)

func TestExtractPreservesDistinctKeysAcrossFormats(t *testing.T) {
	sql := "-- name: header-name\n-- description: header-desc\nSELECT 1 /*controller='sc-controller',action='show'*/"
	got := Classify(Extract(sql), nil)
	if got.RegresqlMeta["name"] != "header-name" || got.RegresqlMeta["description"] != "header-desc" {
		t.Fatalf("header keys lost: %+v", got.RegresqlMeta)
	}
	if got.Owners["controller"] != "sc-controller" || got.Owners["action"] != "show" {
		t.Fatalf("sqlcommenter keys lost: %+v", got.Owners)
	}
}

func TestFormatPrecedencePerKey(t *testing.T) {
	sql := "/*controller:marg,action:marg-action*/ SELECT 1 /*controller='sc'*/"
	got := Classify(Extract(sql), nil)
	if got.Owners["controller"] != "sc" {
		t.Errorf("controller = %q, want sqlcommenter value sc", got.Owners["controller"])
	}
	if got.Owners["action"] != "marg-action" {
		t.Errorf("action = %q, want marginalia value", got.Owners["action"])
	}
	if len(got.TagConflicts) != 0 {
		t.Errorf("cross-format precedence should not be a conflict: %v", got.TagConflicts)
	}
}

func TestConflictingValuesWithinFormatAreReported(t *testing.T) {
	cases := []struct {
		name string
		sql  string
		key  string
	}{
		{"sqlcommenter", "SELECT 1 /*controller='A',controller='B',action='show'*/", "controller"},
		{"header", "-- name: one\n-- name: two\nSELECT 1", "name"},
		{"marginalia", "/*application:a,application:b,controller:orders*/ SELECT 1", "application"},
	}
	for _, c := range cases {
		t.Run(c.name, func(t *testing.T) {
			got := Classify(Extract(c.sql), nil)
			if got.Owners[c.key] != "" || got.RegresqlMeta[c.key] != "" {
				t.Errorf("conflicting key %s was silently picked: owners=%+v meta=%+v", c.key, got.Owners, got.RegresqlMeta)
			}
			found := false
			for _, k := range got.TagConflicts {
				if k == c.key {
					found = true
				}
			}
			if !found {
				t.Errorf("TagConflicts = %v, want %s", got.TagConflicts, c.key)
			}
		})
	}
}

func TestClassifyManyUnanimousAndConflictOrderIndependent(t *testing.T) {
	members := []string{
		"/*controller:orders,application:billing*/ SELECT 1 /*tenant_id='A'*/",
		"/*controller:orders,application:refunds*/ SELECT 1 /*tenant_id='A'*/",
		"/*controller:orders,application:refunds*/ SELECT 1 /*tenant_id='B'*/",
	}
	reversed := []string{members[2], members[1], members[0]}
	a := ClassifyMany(members, nil)
	b := ClassifyMany(reversed, nil)
	ja, _ := json.Marshal(a)
	jb, _ := json.Marshal(b)
	if string(ja) != string(jb) {
		t.Fatalf("not order-independent:\n a=%s\n b=%s", ja, jb)
	}
	if a.Owners["controller"] != "orders" {
		t.Errorf("unanimous controller = %q, want orders", a.Owners["controller"])
	}
	if a.Owners["application"] != "" {
		t.Errorf("conflicting application should be omitted: %+v", a.Owners)
	}
	if !reflect.DeepEqual(a.TagConflicts, []string{"application"}) {
		t.Errorf("TagConflicts = %v, want [application]", a.TagConflicts)
	}
	found := false
	for _, d := range a.DynamicKeys {
		if d.Key == "tenant_id" {
			found = true
			if d.ValueCardinalitySeen != 2 {
				t.Errorf("tenant_id cardinality = %d, want distinct 2", d.ValueCardinalitySeen)
			}
		}
	}
	if !found {
		t.Errorf("missing tenant_id dynamic key: %+v", a.DynamicKeys)
	}
}

func TestClassifyManyConflictDeletesEarlierOwner(t *testing.T) {
	clean := "-- controller: A\nSELECT 1"
	conflict := "-- controller: B\n-- controller: C\nSELECT 1"
	a := ClassifyMany([]string{clean, conflict}, nil)
	b := ClassifyMany([]string{conflict, clean}, nil)
	if !reflect.DeepEqual(a, b) {
		t.Fatalf("conflict order-dependent:\n clean-first=%+v\n conflict-first=%+v", a, b)
	}
	if a.Owners["controller"] != "" || !reflect.DeepEqual(a.TagConflicts, []string{"controller"}) {
		t.Fatalf("unexpected classification: %+v", a)
	}
}

func TestDynamicKeyRepeatedValuesTrackDistinctCardinality(t *testing.T) {
	got := Classify([]Tag{
		{Key: "tenant_id", Value: "A", Format: FormatSqlcommenter},
		{Key: "tenant_id", Value: "B", Format: FormatSqlcommenter},
	}, nil)
	if len(got.TagConflicts) != 0 {
		t.Fatalf("dynamic key values should not be a conflict: %v", got.TagConflicts)
	}
	if len(got.DynamicKeys) != 1 || got.DynamicKeys[0].Key != "tenant_id" || got.DynamicKeys[0].ValueCardinalitySeen != 2 {
		t.Fatalf("DynamicKeys = %+v, want tenant_id cardinality 2", got.DynamicKeys)
	}
}

func TestMalformedSqlcommenterDoesNotLeakIntoMarginalia(t *testing.T) {
	sql := "SELECT 1 /*controller='good',action='unclosed*/"
	got := Classify(Extract(sql), nil)
	if got.Owners["controller"] != "good" {
		t.Errorf("controller = %q, want good", got.Owners["controller"])
	}
	if _, ok := got.Owners["action"]; ok {
		t.Errorf("malformed sqlcommenter leaked action into marginalia: %+v", got.Owners)
	}
}

func TestMarginaliaValueContainingQuoteEquals(t *testing.T) {
	sql := "/*application:foo='bar,controller:orders*/ SELECT 1"
	got := Classify(Extract(sql), nil)
	if got.Owners["application"] != "foo='bar" || got.Owners["controller"] != "orders" {
		t.Fatalf("valid marginalia dropped: %+v", got.Owners)
	}
}

func TestMalformedSqlcommenterWithoutPairsDropsTags(t *testing.T) {
	if got := Extract("SELECT 1 /*action='unclosed*/"); len(got) != 0 {
		t.Fatalf("malformed sqlcommenter leaked tags: %+v", got)
	}
}

func TestClassifyManyNameConflict(t *testing.T) {
	members := []string{
		"-- name: first\nSELECT 1",
		"-- name: second\nSELECT 1",
	}
	got := ClassifyMany(members, nil)
	if got.RegresqlMeta["name"] != "" {
		t.Fatalf("conflicting names should be omitted: %+v", got.RegresqlMeta)
	}
	if !reflect.DeepEqual(got.TagConflicts, []string{"name"}) {
		t.Fatalf("TagConflicts = %v, want [name]", got.TagConflicts)
	}
}

func TestUnsafeRepeatedStableValueDoesNotConflict(t *testing.T) {
	one := Classify(Extract("SELECT 1 /*controller='good',controller='alice@example.com'*/"), nil)
	many := ClassifyMany([]string{
		"SELECT 1 /*controller='good'*/",
		"SELECT 1 /*controller='alice@example.com'*/",
	}, nil)
	if !reflect.DeepEqual(one, many) {
		t.Fatalf("unsafe value handling differs:\n one=%+v\n many=%+v", one, many)
	}
	if one.Owners["controller"] != "good" || len(one.TagConflicts) != 0 {
		t.Fatalf("unexpected classification: %+v", one)
	}
}

func TestDynamicCardinalityIsDistinctAndBounded(t *testing.T) {
	one := ClassifyMany([]string{
		"SELECT 1 /*team='alpha',team='alpha'*/",
		"SELECT 1 /*team='alpha'*/",
	}, nil)
	if len(one.DynamicKeys) != 1 || one.DynamicKeys[0].ValueCardinalitySeen != 1 {
		t.Fatalf("repeated same value cardinality = %+v, want 1", one.DynamicKeys)
	}

	var members []string
	for i := 0; i < 500; i++ {
		members = append(members, fmt.Sprintf("SELECT 1 /*team='value-%d'*/", i))
	}
	bounded := ClassifyMany(members, nil)
	if len(bounded.DynamicKeys) != 1 {
		t.Fatalf("dynamic keys = %+v", bounded.DynamicKeys)
	}
	wantCap := max(DefaultClassificationPolicy().CardinalityPromoteThreshold, 100) + 1
	if bounded.DynamicKeys[0].ValueCardinalitySeen != wantCap {
		t.Fatalf("cardinality = %d, want capped %d", bounded.DynamicKeys[0].ValueCardinalitySeen, wantCap)
	}
}

func TestDeprecatedPolicyAlias(t *testing.T) {
	//lint:ignore SA1019 compatibility alias kept for one release
	var p *ClassificationPolicy = DefaultPolicy()
	if p == nil || p.CardinalityPromoteThreshold == 0 {
		t.Fatal("deprecated policy alias returned zero policy")
	}
}
