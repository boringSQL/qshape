package qshape

import (
	"encoding/json"
	"testing"
)

func TestGroupAggregatesTagsAcrossAllMembers(t *testing.T) {
	forward := []Query{
		{
			Raw:     "-- controller: orders\n-- application: billing\nSELECT id FROM users WHERE id = 1 /*tenant_id='A',team='x'*/",
			QueryID: 10,
			Calls:   1,
		},
		{
			Raw:     "-- controller: refunds\n-- application: billing\nSELECT id FROM users WHERE id = 2 /*tenant_id='A',team='y'*/",
			QueryID: 20,
			Calls:   1,
		},
	}
	reversed := []Query{forward[1], forward[0]}

	a, err := Group(forward)
	if err != nil {
		t.Fatal(err)
	}
	b, err := Group(reversed)
	if err != nil {
		t.Fatal(err)
	}
	ja, _ := json.Marshal(a)
	jb, _ := json.Marshal(b)
	if string(ja) != string(jb) {
		t.Fatalf("tag aggregation is order-dependent:\n a=%s\n b=%s", ja, jb)
	}
	if len(a) != 1 {
		t.Fatalf("clusters = %d, want 1", len(a))
	}
	if a[0].Owners["application"] != "billing" {
		t.Errorf("unanimous application = %q, want billing", a[0].Owners["application"])
	}
	if _, ok := a[0].Owners["controller"]; ok {
		t.Errorf("conflicting controller should be omitted: %+v", a[0].Owners)
	}
	if len(a[0].TagConflicts) != 1 || a[0].TagConflicts[0] != "controller" {
		t.Errorf("TagConflicts = %v, want [controller]", a[0].TagConflicts)
	}
	got := map[string]int{}
	for _, d := range a[0].DynamicTagKeys {
		got[d.Key] = d.ValueCardinalitySeen
	}
	if got["tenant_id"] != 1 {
		t.Errorf("tenant_id distinct cardinality = %d, want 1", got["tenant_id"])
	}
	if got["team"] != 2 {
		t.Errorf("team distinct cardinality = %d, want 2", got["team"])
	}
}
