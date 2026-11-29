package qshape

import (
	"encoding/json"
	"strings"
	"testing"
)

var (
	jsonMarshal   = json.Marshal
	jsonUnmarshal = json.Unmarshal
)

func TestGroupAggregatesCalls(t *testing.T) {
	in := []Query{
		{Raw: "SELECT id FROM users WHERE id = 1", Calls: 100},
		{Raw: "SELECT id FROM users WHERE id = 99", Calls: 200},
	}
	out, err := Group(in)
	if err != nil {
		t.Fatal(err)
	}
	if len(out) != 1 {
		t.Fatalf("expected 1 cluster, got %d", len(out))
	}
	if out[0].TotalCalls != 300 {
		t.Errorf("TotalCalls = %d, want 300", out[0].TotalCalls)
	}
	if len(out[0].Members) != 2 {
		t.Errorf("Members len = %d, want 2", len(out[0].Members))
	}
}

func TestGroupAggregatesTiming(t *testing.T) {
	in := []Query{
		{Raw: "SELECT id FROM users WHERE id = 1", Calls: 100, TotalExecTimeMs: 250.0, Rows: 100},
		{Raw: "SELECT id FROM users WHERE id = 99", Calls: 400, TotalExecTimeMs: 750.0, Rows: 400},
	}
	out, err := Group(in)
	if err != nil {
		t.Fatal(err)
	}
	if len(out) != 1 {
		t.Fatalf("expected 1 cluster, got %d", len(out))
	}
	if out[0].TotalExecTimeMs != 1000.0 {
		t.Errorf("TotalExecTimeMs = %v, want 1000.0", out[0].TotalExecTimeMs)
	}
	if out[0].Rows != 500 {
		t.Errorf("Rows = %d, want 500", out[0].Rows)
	}
	wantMean := 1000.0 / 500.0
	if out[0].MeanExecTimeMs != wantMean {
		t.Errorf("MeanExecTimeMs = %v, want %v", out[0].MeanExecTimeMs, wantMean)
	}
}

func TestGroupSortsByTimingWhenPresent(t *testing.T) {
	in := []Query{
		{Raw: "SELECT id FROM users", Calls: 1000, TotalExecTimeMs: 50.0},
		{Raw: "SELECT name FROM users", Calls: 10, TotalExecTimeMs: 5000.0},
	}
	out, err := Group(in)
	if err != nil {
		t.Fatal(err)
	}
	if len(out) != 2 {
		t.Fatalf("expected 2 clusters, got %d", len(out))
	}
	if out[0].TotalExecTimeMs < out[1].TotalExecTimeMs {
		t.Errorf("expected sort by TotalExecTimeMs desc, got %v then %v",
			out[0].TotalExecTimeMs, out[1].TotalExecTimeMs)
	}
}

func TestGroupOrdering(t *testing.T) {
	in := []Query{
		{Raw: "SELECT name FROM users", Calls: 10},
		{Raw: "SELECT id FROM users", Calls: 500},
	}
	out, err := Group(in)
	if err != nil {
		t.Fatal(err)
	}
	if len(out) != 2 {
		t.Fatalf("expected 2 clusters, got %d", len(out))
	}
	if out[0].TotalCalls < out[1].TotalCalls {
		t.Errorf("clusters not sorted by TotalCalls desc: %d then %d",
			out[0].TotalCalls, out[1].TotalCalls)
	}
}

// Member order must be deterministic: pg_stat_statements ties permute
// between captures, and consumers hashing member queryids (e.g. dryrun's
// content digest) would read that as a changed query.
func TestGroupMembersSortedByQueryID(t *testing.T) {
	// same fingerprint, fed in descending queryid order to prove Group is
	// not just preserving input order
	in := []Query{
		{Raw: "SELECT id FROM users WHERE id = 3", QueryID: 300, Calls: 1},
		{Raw: "SELECT id FROM users WHERE id = 1", QueryID: 100, Calls: 1},
		{Raw: "SELECT id FROM users WHERE id = 2", QueryID: 200, Calls: 1},
	}
	out, err := Group(in)
	if err != nil {
		t.Fatal(err)
	}
	if len(out) != 1 {
		t.Fatalf("expected 1 cluster, got %d", len(out))
	}
	got := make([]int64, len(out[0].Members))
	for i, m := range out[0].Members {
		got[i] = m.QueryID
	}
	want := []int64{100, 200, 300}
	for i := range want {
		if got[i] != want[i] {
			t.Fatalf("Members queryids = %v, want %v", got, want)
		}
	}
}

// Without queryids (file-fed input rather than pg_stat_statements), Raw is
// the fallback key so ordering stays deterministic.
func TestGroupMembersSortedByRawWithoutQueryID(t *testing.T) {
	in := []Query{
		{Raw: "SELECT id FROM users WHERE id = 3", Calls: 1},
		{Raw: "SELECT id FROM users WHERE id = 1", Calls: 1},
		{Raw: "SELECT id FROM users WHERE id = 2", Calls: 1},
	}
	out, err := Group(in)
	if err != nil {
		t.Fatal(err)
	}
	if len(out) != 1 {
		t.Fatalf("expected 1 cluster, got %d", len(out))
	}
	for i := 1; i < len(out[0].Members); i++ {
		if out[0].Members[i-1].Raw > out[0].Members[i].Raw {
			t.Fatalf("Members not sorted by Raw: %q then %q",
				out[0].Members[i-1].Raw, out[0].Members[i].Raw)
		}
	}
}

// Canonical must not depend on which member was read first. Most clustered
// members deparse to the same text — that is what reshape is for, so alias
// variants and AND-reorders never expose this — but members differing in list
// arity share a fingerprint and normalize apart. Whichever arrived first used
// to win, so attributeCluster attributed a two-param or a three-param query
// depending on pg_stat_statements' row order, and regresql stubs regenerated
// with different SQL for an unchanged database.
func TestGroupCanonicalIndependentOfInputOrder(t *testing.T) {
	forward := []Query{
		{Raw: "SELECT id FROM users WHERE id IN ($1, $2)", QueryID: 100, Calls: 1},
		{Raw: "SELECT id FROM users WHERE id IN ($1, $2, $3)", QueryID: 200, Calls: 1},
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
	if len(a) != 1 || len(b) != 1 {
		t.Fatalf("expected 1 cluster each, got %d and %d", len(a), len(b))
	}
	if a[0].Canonical != b[0].Canonical {
		t.Errorf("Canonical is input-order dependent: %q vs %q", a[0].Canonical, b[0].Canonical)
	}

	// and specifically the lowest-queryid member, not merely a stable pick
	want, err := Normalize(forward[0].Raw)
	if err != nil {
		t.Fatal(err)
	}
	if a[0].Canonical != want {
		t.Errorf("Canonical = %q, want the queryid=100 member's form %q", a[0].Canonical, want)
	}
}

// Same rows in a different input order must yield the same member lists.
func TestGroupMemberOrderIndependentOfInputOrder(t *testing.T) {
	forward := []Query{
		{Raw: "SELECT id FROM users WHERE id = 1", QueryID: 100, Calls: 5},
		{Raw: "SELECT id FROM users WHERE id = 2", QueryID: 200, Calls: 5},
		{Raw: "SELECT name FROM accounts WHERE id = 1", QueryID: 300, Calls: 5},
	}
	reversed := []Query{forward[2], forward[1], forward[0]}

	a, err := Group(forward)
	if err != nil {
		t.Fatal(err)
	}
	b, err := Group(reversed)
	if err != nil {
		t.Fatal(err)
	}
	if len(a) != len(b) {
		t.Fatalf("cluster counts differ: %d vs %d", len(a), len(b))
	}

	membersByFingerprint := func(cs []Cluster) map[string][]int64 {
		out := make(map[string][]int64, len(cs))
		for _, c := range cs {
			ids := make([]int64, len(c.Members))
			for i, m := range c.Members {
				ids[i] = m.QueryID
			}
			out[c.Fingerprint] = ids
		}
		return out
	}

	ja, err := json.Marshal(membersByFingerprint(a))
	if err != nil {
		t.Fatal(err)
	}
	jb, err := json.Marshal(membersByFingerprint(b))
	if err != nil {
		t.Fatal(err)
	}
	if string(ja) != string(jb) {
		t.Errorf("member order is input-order dependent:\n forward  = %s\n reversed = %s", ja, jb)
	}
}

// Alias-only variants collapse (reshape strips decorative aliases);
// the LIMIT variant stays in its own cluster because LIMIT changes plan
// shape and LIMIT subsumption is intentionally out of scope.
func TestGroupORMVariantsCurrentBehavior(t *testing.T) {
	in := []Query{
		{Raw: "SELECT id, name FROM users WHERE id = $1", Calls: 1},
		{Raw: "SELECT u.id, u.name FROM users u WHERE u.id = $1", Calls: 1},
		{Raw: "SELECT id, name FROM users WHERE id = $1 LIMIT $2", Calls: 1},
	}
	out, err := Group(in)
	if err != nil {
		t.Fatal(err)
	}
	if len(out) != 2 {
		t.Errorf("expected 2 clusters (alias variants collapse, LIMIT stays separate), got %d", len(out))
	}
	total := int64(0)
	for _, c := range out {
		total += c.TotalCalls
	}
	if total != 3 {
		t.Errorf("total calls across clusters = %d, want 3", total)
	}
}

// Safe ORM variants — alias-only, optional AS, AND-predicate reorder —
// must collapse to a single canonical fingerprint.
func TestGroupORMVariantsCollapse(t *testing.T) {
	in := []Query{
		{Raw: "SELECT id, name FROM users WHERE id = $1 AND status = $2", Calls: 1},
		{Raw: "SELECT id, name FROM users WHERE status = $2 AND id = $1", Calls: 1},
		{Raw: "SELECT u.id, u.name FROM users u WHERE u.id = $1 AND u.status = $2", Calls: 1},
		{Raw: "SELECT u.id, u.name FROM users AS u WHERE u.status = $2 AND u.id = $1", Calls: 1},
	}
	out, err := Group(in)
	if err != nil {
		t.Fatal(err)
	}
	if len(out) != 1 {
		t.Fatalf("expected 1 cluster, got %d: %+v", len(out), out)
	}
	if out[0].TotalCalls != int64(len(in)) {
		t.Errorf("TotalCalls = %d, want %d", out[0].TotalCalls, len(in))
	}
}

func TestGroupUnparseable(t *testing.T) {
	in := []Query{
		{Raw: "SELECT FROM WHERE", Calls: 5},
	}
	out, err := Group(in)
	if err != nil {
		t.Fatal(err)
	}
	if len(out) != 1 {
		t.Fatalf("expected 1 cluster, got %d", len(out))
	}
	if out[0].Fingerprint != "" {
		t.Errorf("unparseable cluster should have empty fingerprint, got %q", out[0].Fingerprint)
	}
	if out[0].Canonical != "SELECT FROM WHERE" {
		t.Errorf("unparseable Canonical should be raw, got %q", out[0].Canonical)
	}
}

func TestGroupEmpty(t *testing.T) {
	out, err := Group(nil)
	if err != nil {
		t.Fatal(err)
	}
	if len(out) != 0 {
		t.Errorf("expected empty slice, got %d clusters", len(out))
	}
}

// TestGroupPopulatesTagsFromFirstMember verifies the integration glue
// in Group(): the first member's raw SQL is the one fed through
// tags.Extract+Classify, and the result lands on the three new cluster
// fields. This is the "Tier 1 lottery-winner" attribution path
// — pg_stat_statements has already chosen a single SQL per bucket, so
// member[0] is the only sample we'll ever see.
func TestGroupPopulatesTagsFromFirstMember(t *testing.T) {
	in := []Query{
		{Raw: "/*application:billing,controller:orders*/ SELECT id FROM users WHERE id = 1", Calls: 50},
		{Raw: "/*application:billing,controller:orders*/ SELECT id FROM users WHERE id = 999", Calls: 50},
	}
	out, err := Group(in)
	if err != nil {
		t.Fatal(err)
	}
	if len(out) != 1 {
		t.Fatalf("expected 1 cluster, got %d", len(out))
	}
	if out[0].Owners["application"] != "billing" {
		t.Errorf("Owners[application] = %q, want billing", out[0].Owners["application"])
	}
	if out[0].Owners["controller"] != "orders" {
		t.Errorf("Owners[controller] = %q, want orders", out[0].Owners["controller"])
	}
}

// TestGroupTagsOmittedForUntagged: when SQL has no tags, the three
// new fields must remain nil so the JSON encoder omits them via
// `omitempty`. Otherwise every untagged cluster bloats clusters.json
// with empty objects — annoying for diffs and pointless on the wire.
func TestGroupTagsOmittedForUntagged(t *testing.T) {
	in := []Query{{Raw: "SELECT 1 FROM users", Calls: 1}}
	out, _ := Group(in)
	if len(out) != 1 {
		t.Fatalf("expected 1 cluster")
	}
	if out[0].Owners != nil || out[0].RegresqlMeta != nil || out[0].DynamicTagKeys != nil {
		t.Errorf("untagged cluster should have nil tag fields, got %+v", out[0])
	}
}

// TestGroupDynamicTagKeysSorted locks in determinism for
// DynamicTagKeys — emitted JSON must be byte-stable across runs
// regardless of map iteration order. Without sorting, two captures
// of the same DB could diff on a clusters.json that ought to be
// identical.
func TestGroupDynamicTagKeysSorted(t *testing.T) {
	// sqlcommenter with multiple dynamic keys forces the sort path
	in := []Query{{
		Raw:   "SELECT 1 /*traceparent='abc',span_id='def',request_id='xyz'*/",
		Calls: 1,
	}}
	out, _ := Group(in)
	keys := out[0].DynamicTagKeys
	for i := 1; i < len(keys); i++ {
		if keys[i-1].Key > keys[i].Key {
			t.Errorf("DynamicTagKeys not sorted: %+v", keys)
		}
	}
}

// TestClusterRoundTripJSON is the cross-language contract guard.
// dryrun-rs's qshape_bridge consumes clusters.json from Rust; the
// only way that's safe long-term is if the wire format is byte-stable.
// Marshal → unmarshal → marshal must return the same bytes. If a
// field gets reordered or a new non-omitempty field sneaks in, this
// test catches it before it breaks a downstream consumer.
func TestClusterRoundTripJSON(t *testing.T) {
	in := []Query{{
		Raw:   "/*application:billing*/ SELECT 1 FROM users WHERE id = 1",
		Calls: 10,
	}}
	clusters, _ := Group(in)
	first, err := jsonMarshal(clusters)
	if err != nil {
		t.Fatal(err)
	}
	var roundTripped []Cluster
	if err := jsonUnmarshal(first, &roundTripped); err != nil {
		t.Fatal(err)
	}
	second, err := jsonMarshal(roundTripped)
	if err != nil {
		t.Fatal(err)
	}
	if string(first) != string(second) {
		t.Errorf("round-trip mismatch:\nfirst:  %s\nsecond: %s", first, second)
	}
}

// Temp blocks total over a cluster's members, and go unknown the moment one member does
// not carry them: a partial sum reads as a smaller spill than really happened, and
// understating a spill is what makes "raise work_mem" advice point the wrong way.
func TestGroupSumsTempBlocks(t *testing.T) {
	n := func(v int64) *int64 { return &v }
	both, err := Group([]Query{
		{Raw: "SELECT * FROM t WHERE id = 1", QueryID: 1, Calls: 1, TempBlksRead: n(10), TempBlksWritten: n(4)},
		{Raw: "SELECT * FROM t WHERE id = 2", QueryID: 2, Calls: 1, TempBlksRead: n(5), TempBlksWritten: n(1)},
	})
	if err != nil {
		t.Fatal(err)
	}
	if len(both) != 1 {
		t.Fatalf("clusters = %d, want 1", len(both))
	}
	if both[0].TempBlksRead == nil || *both[0].TempBlksRead != 15 {
		t.Fatalf("temp read = %v, want 15", both[0].TempBlksRead)
	}
	if both[0].TempBlksWritten == nil || *both[0].TempBlksWritten != 5 {
		t.Fatalf("temp written = %v, want 5", both[0].TempBlksWritten)
	}

	partial, err := Group([]Query{
		{Raw: "SELECT * FROM t WHERE id = 1", QueryID: 1, Calls: 1, TempBlksRead: n(10)},
		{Raw: "SELECT * FROM t WHERE id = 2", QueryID: 2, Calls: 1},
	})
	if err != nil {
		t.Fatal(err)
	}
	if partial[0].TempBlksRead != nil {
		t.Fatalf("temp read = %v, want unknown when a member did not carry it", *partial[0].TempBlksRead)
	}

	none, err := Group([]Query{{Raw: "SELECT 1", QueryID: 1, Calls: 1}})
	if err != nil {
		t.Fatal(err)
	}
	if none[0].TempBlksRead != nil || none[0].TempBlksWritten != nil {
		t.Fatal("a cluster nobody measured must not report zero blocks")
	}
}

// Shared blocks total the same way: a cluster reports the block work its members did
// (what triage ranks by), and says unknown rather than reporting a partial total.
func TestGroupSumsSharedBlocks(t *testing.T) {
	n := func(v int64) *int64 { return &v }
	both, err := Group([]Query{
		{Raw: "SELECT * FROM t WHERE id = 1", QueryID: 1, Calls: 1, SharedBlksHit: n(120), SharedBlksRead: n(3)},
		{Raw: "SELECT * FROM t WHERE id = 2", QueryID: 2, Calls: 1, SharedBlksHit: n(80), SharedBlksRead: n(2)},
	})
	if err != nil {
		t.Fatal(err)
	}
	if len(both) != 1 {
		t.Fatalf("clusters = %d, want 1", len(both))
	}
	if both[0].SharedBlksHit == nil || *both[0].SharedBlksHit != 200 {
		t.Fatalf("shared hit = %v, want 200", both[0].SharedBlksHit)
	}
	if both[0].SharedBlksRead == nil || *both[0].SharedBlksRead != 5 {
		t.Fatalf("shared read = %v, want 5", both[0].SharedBlksRead)
	}

	partial, err := Group([]Query{
		{Raw: "SELECT * FROM t WHERE id = 1", QueryID: 1, Calls: 1, SharedBlksHit: n(120), SharedBlksRead: n(3)},
		{Raw: "SELECT * FROM t WHERE id = 2", QueryID: 2, Calls: 1, SharedBlksHit: n(80)},
	})
	if err != nil {
		t.Fatal(err)
	}
	if partial[0].SharedBlksHit == nil || *partial[0].SharedBlksHit != 200 {
		t.Fatalf("shared hit = %v, want 200 from the members that carried it", partial[0].SharedBlksHit)
	}
	if partial[0].SharedBlksRead != nil {
		t.Fatalf("shared read = %v, want unknown when a member did not carry it", *partial[0].SharedBlksRead)
	}

	none, err := Group([]Query{{Raw: "SELECT 1", QueryID: 1, Calls: 1}})
	if err != nil {
		t.Fatal(err)
	}
	if none[0].SharedBlksHit != nil || none[0].SharedBlksRead != nil {
		t.Fatal("a cluster nobody measured must not report zero blocks")
	}
}

// An unparseable statement is its own cluster, and it must report the same counters its
// member does — by value, so nothing aliases the member's pointer.
func TestGroupUnparseableCarriesSharedBlocks(t *testing.T) {
	n := func(v int64) *int64 { return &v }
	out, err := Group([]Query{
		{Raw: "NOT SQL AT ALL", QueryID: 1, Calls: 1, SharedBlksHit: n(9), SharedBlksRead: n(2)},
	})
	if err != nil {
		t.Fatal(err)
	}
	if len(out) != 1 || out[0].Fingerprint != "" {
		t.Fatalf("want one unparseable cluster, got %+v", out)
	}
	if out[0].SharedBlksHit == nil || *out[0].SharedBlksHit != 9 {
		t.Fatalf("shared hit = %v, want 9", out[0].SharedBlksHit)
	}
	if out[0].SharedBlksRead == nil || *out[0].SharedBlksRead != 2 {
		t.Fatalf("shared read = %v, want 2", out[0].SharedBlksRead)
	}
	if out[0].SharedBlksHit == out[0].Members[0].SharedBlksHit {
		t.Fatal("cluster aliases its member's block counter")
	}
}

// blocks ÷ rows is read off the JSON downstream, so a measured zero must survive the
// wire as 0 and an old capture without the keys must load as unknown, not as zero.
func TestClusterSharedBlocksJSON(t *testing.T) {
	zero := int64(0)
	clusters, err := Group([]Query{{Raw: "SELECT 1", QueryID: 1, Calls: 10, SharedBlksHit: &zero, SharedBlksRead: &zero}})
	if err != nil {
		t.Fatal(err)
	}
	first, err := jsonMarshal(clusters)
	if err != nil {
		t.Fatal(err)
	}
	for _, key := range []string{`"shared_blks_hit":0`, `"shared_blks_read":0`} {
		if !strings.Contains(string(first), key) {
			t.Fatalf("measured zero lost on the wire: want %s in %s", key, first)
		}
	}
	var back []Cluster
	if err := jsonUnmarshal(first, &back); err != nil {
		t.Fatal(err)
	}
	if back[0].SharedBlksHit == nil || *back[0].SharedBlksHit != 0 {
		t.Fatalf("shared hit after round-trip = %v, want 0", back[0].SharedBlksHit)
	}
	second, err := jsonMarshal(back)
	if err != nil {
		t.Fatal(err)
	}
	if string(first) != string(second) {
		t.Errorf("round-trip mismatch:\nfirst:  %s\nsecond: %s", first, second)
	}

	var legacy []Cluster
	old := []byte(`[{"fingerprint":"abc","canonical":"SELECT 1","members":[{"raw":"SELECT 1","calls":10}],"total_calls":10}]`)
	if err := jsonUnmarshal(old, &legacy); err != nil {
		t.Fatal(err)
	}
	if legacy[0].SharedBlksHit != nil || legacy[0].SharedBlksRead != nil {
		t.Fatal("a capture without block counters must load as unknown")
	}
}
