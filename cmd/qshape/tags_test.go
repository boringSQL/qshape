package main

import (
	"bytes"
	"encoding/json"
	"os"
	"path/filepath"
	"strings"
	"testing"

	"github.com/boringsql/qshape"
)

// writeFixtureClusters builds a minimal clusters.json on disk with
// two clusters: one tagged with controller+application, one dynamic.
func writeFixtureClusters(t *testing.T) string {
	t.Helper()
	doc := clustersDoc{
		SchemaVersion: currentSchemaVersion,
		Clusters: []qshape.Cluster{
			{
				Fingerprint: "sha1:aaaa",
				Canonical:   "SELECT 1",
				TotalCalls:  100,
				Members:     []qshape.Query{{Raw: "/*application:billing,controller:orders*/ SELECT 1", Calls: 100}},
				Owners:      map[string]string{"application": "billing", "controller": "orders"},
			},
			{
				Fingerprint: "sha1:bbbb",
				Canonical:   "SELECT 2",
				TotalCalls:  20,
				Members:     []qshape.Query{{Raw: "SELECT 2 /*tenant_id='X',team='alpha'*/", Calls: 20}},
				DynamicTagKeys: []qshape.DynamicKeyObservation{
					{Key: "tenant_id", ValueCardinalitySeen: 1},
					{Key: "team", ValueCardinalitySeen: 1},
				},
			},
		},
	}
	dir := t.TempDir()
	path := filepath.Join(dir, "clusters.json")
	f, err := os.Create(path)
	if err != nil {
		t.Fatal(err)
	}
	defer f.Close()
	if err := json.NewEncoder(f).Encode(doc); err != nil {
		t.Fatal(err)
	}
	return path
}

func TestRunTags_Summary(t *testing.T) {
	path := writeFixtureClusters(t)
	var buf bytes.Buffer
	if err := runTags(path, "", false, "", &buf); err != nil {
		t.Fatal(err)
	}
	if !strings.Contains(buf.String(), "clusters: 2") {
		t.Errorf("expected 'clusters: 2' in output, got:\n%s", buf.String())
	}
}

func TestRunTags_GroupBy(t *testing.T) {
	path := writeFixtureClusters(t)
	var buf bytes.Buffer
	if err := runTags(path, "application", false, "", &buf); err != nil {
		t.Fatal(err)
	}
	out := buf.String()
	if !strings.Contains(out, "billing") {
		t.Errorf("expected 'billing' bucket, got:\n%s", out)
	}
	if !strings.Contains(out, "(none)") {
		t.Errorf("expected '(none)' bucket for untagged cluster, got:\n%s", out)
	}
}

func TestRunTags_ShowPromotableExcludesDeniedKeys(t *testing.T) {
	path := writeFixtureClusters(t)
	var buf bytes.Buffer
	if err := runTags(path, "", true, "", &buf); err != nil {
		t.Fatal(err)
	}
	if !strings.Contains(buf.String(), "team") {
		t.Errorf("expected team in promotable output, got:\n%s", buf.String())
	}
	if strings.Contains(buf.String(), "tenant_id") {
		t.Errorf("denied key must not be promotable, got:\n%s", buf.String())
	}
}

func TestRunTags_ShowPromotableUsesGlobalDistinctCardinality(t *testing.T) {
	doc := clustersDoc{
		SchemaVersion: currentSchemaVersion,
		Clusters: []qshape.Cluster{
			{
				Fingerprint: "sha1:aaaa",
				Canonical:   "SELECT 1",
				TotalCalls:  10,
				Members:     []qshape.Query{{Raw: "SELECT 1 /*team='alpha'*/"}},
				DynamicTagKeys: []qshape.DynamicKeyObservation{
					{Key: "team", ValueCardinalitySeen: 1},
				},
			},
			{
				Fingerprint: "sha1:bbbb",
				Canonical:   "SELECT 2",
				TotalCalls:  5,
				Members:     []qshape.Query{{Raw: "SELECT 2 /*team='alpha'*/"}},
				DynamicTagKeys: []qshape.DynamicKeyObservation{
					{Key: "team", ValueCardinalitySeen: 1},
				},
			},
		},
	}
	path := filepath.Join(t.TempDir(), "clusters.json")
	if err := os.WriteFile(path, mustJSON(t, doc), 0o644); err != nil {
		t.Fatal(err)
	}
	var buf bytes.Buffer
	if err := runTags(path, "", true, "", &buf); err != nil {
		t.Fatal(err)
	}
	for _, line := range strings.Split(buf.String(), "\n") {
		if strings.HasPrefix(line, "team") {
			fields := strings.Fields(line)
			if len(fields) < 2 || fields[1] != "1" {
				t.Fatalf("team row should use global distinct cardinality 1, got: %q", line)
			}
			return
		}
	}
	t.Fatalf("missing team row:\n%s", buf.String())
}

func mustJSON(t *testing.T, v any) []byte {
	t.Helper()
	b, err := json.Marshal(v)
	if err != nil {
		t.Fatal(err)
	}
	return b
}

// TestRunTags_PolicyFileReclassifies: when --tag-policy-file promotes a
// dynamic key, re-running classification against the same clusters.json
// should produce Owners[team] without re-capture.
func TestRunTags_PolicyFileReclassifies(t *testing.T) {
	path := writeFixtureClusters(t)
	policy := filepath.Join(t.TempDir(), "p.json")
	if err := os.WriteFile(policy, []byte(`{"stable":["team"]}`), 0o644); err != nil {
		t.Fatal(err)
	}
	var buf bytes.Buffer
	if err := runTags(path, "team", false, policy, &buf); err != nil {
		t.Fatal(err)
	}
	if !strings.Contains(buf.String(), "alpha") {
		t.Errorf("expected 'alpha' as team bucket value after promotion, got:\n%s", buf.String())
	}
}

func TestRunTags_PolicyFileCannotPromoteDeniedKey(t *testing.T) {
	path := writeFixtureClusters(t)
	policy := filepath.Join(t.TempDir(), "p.json")
	if err := os.WriteFile(policy, []byte(`{"stable":["tenant_id"]}`), 0o644); err != nil {
		t.Fatal(err)
	}
	var buf bytes.Buffer
	if err := runTags(path, "tenant_id", false, policy, &buf); err != nil {
		t.Fatal(err)
	}
	if strings.Contains(buf.String(), "X") {
		t.Errorf("denied tenant_id must stay denied, got:\n%s", buf.String())
	}
}

func TestReclassifyKeepsEmptyClusterMetadata(t *testing.T) {
	policy, err := loadPolicy("")
	if err != nil {
		t.Fatal(err)
	}
	clusters := []qshape.Cluster{{
		Owners:       map[string]string{"controller": "orders"},
		RegresqlMeta: map[string]string{"name": "keep-me"},
	}}
	reclassify(clusters, policy)
	if clusters[0].Owners["controller"] != "orders" || clusters[0].RegresqlMeta["name"] != "keep-me" {
		t.Fatalf("empty cluster metadata erased: %+v", clusters[0])
	}
}
