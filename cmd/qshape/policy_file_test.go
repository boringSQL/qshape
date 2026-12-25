package main

import (
	"bytes"
	"os"
	"path/filepath"
	"strings"
	"testing"

	"github.com/spf13/cobra"
)

// TestLoadPolicy_NoPath: the no-flag case must hand back the default
// classification policy untouched.
func TestLoadPolicy_NoPath(t *testing.T) {
	p, err := loadPolicy("")
	if err != nil {
		t.Fatal(err)
	}
	if _, ok := p.Stable["controller"]; !ok {
		t.Errorf("default Stable should include 'controller'")
	}
}

// TestLoadPolicy_Override locks in the merge semantics: Stable and Reserved
// replace defaults, while Deny merges additively so a user config cannot wipe
// the built-in privacy denylist or promote a denied key.
func TestLoadPolicy_Override(t *testing.T) {
	dir := t.TempDir()
	path := filepath.Join(dir, "policy.json")
	body := `{
	  "stable": ["tenant_id"],
	  "deny": ["custom_secret"],
	  "reserved": ["tenant_note"],
	  "vendor_map": {"x.y": "controller"},
	  "cardinality_promote_threshold": 50
	}`
	if err := os.WriteFile(path, []byte(body), 0o644); err != nil {
		t.Fatal(err)
	}
	p, err := loadPolicy(path)
	if err != nil {
		t.Fatal(err)
	}
	if _, ok := p.Stable["tenant_id"]; !ok {
		t.Errorf("Stable should contain tenant_id")
	}
	if _, ok := p.Stable["controller"]; ok {
		t.Errorf("Stable override should REPLACE defaults, but 'controller' is still present")
	}
	if p.CardinalityPromoteThreshold != 50 {
		t.Errorf("threshold = %d, want 50", p.CardinalityPromoteThreshold)
	}
	if p.VendorMap["x.y"] != "controller" {
		t.Errorf("vendor_map override missing")
	}
	if _, ok := p.Deny["custom_secret"]; !ok {
		t.Errorf("Deny should contain custom_secret")
	}
	if _, ok := p.Deny["user_id"]; !ok {
		t.Errorf("Deny merge should keep default user_id")
	}
	if _, ok := p.Deny["tenant_id"]; !ok {
		t.Errorf("Deny merge must keep denied keys even when listed in stable")
	}
	if _, ok := p.Reserved["tenant_note"]; !ok {
		t.Errorf("Reserved should contain tenant_note")
	}
	if _, ok := p.Reserved["name"]; ok {
		t.Errorf("Reserved override should REPLACE defaults, but 'name' is still present")
	}
}

// TestLoadPolicy_AdditiveDenyWithoutOverride confirms Deny stays additive
// even when the policy file only mentions one new key.
func TestLoadPolicy_AdditiveDenyWithoutOverride(t *testing.T) {
	path := filepath.Join(t.TempDir(), "policy.json")
	if err := os.WriteFile(path, []byte(`{"deny":["custom_secret"]}`), 0o644); err != nil {
		t.Fatal(err)
	}
	p, err := loadPolicy(path)
	if err != nil {
		t.Fatal(err)
	}
	for _, key := range []string{"custom_secret", "traceparent", "user_id", "tenant_id"} {
		if _, ok := p.Deny[key]; !ok {
			t.Errorf("Deny should contain %s", key)
		}
	}
}

// TestLoadPolicy_BadFile: a non-existent path produces an error, not
// a silent fallback. Silent fallback would let typo'd policy paths
// produce confusing default-classified output without warning.
func TestLoadPolicy_BadFile(t *testing.T) {
	_, err := loadPolicy(filepath.Join(t.TempDir(), "missing.json"))
	if err == nil {
		t.Error("expected error for missing file")
	}
}

func TestLoadPolicy_BadJSON(t *testing.T) {
	path := filepath.Join(t.TempDir(), "policy.json")
	if err := os.WriteFile(path, []byte(`{"stable": [`), 0o644); err != nil {
		t.Fatal(err)
	}
	_, err := loadPolicy(path)
	if err == nil {
		t.Fatal("expected error for malformed JSON")
	}
}

func TestTagPolicyFileFlag(t *testing.T) {
	cmd := &cobra.Command{Use: "test"}
	var got string
	addTagPolicyFileFlag(cmd, &got)
	var stdout, stderr bytes.Buffer
	cmd.SetOut(&stdout)
	cmd.SetErr(&stderr)
	cmd.Run = func(_ *cobra.Command, _ []string) {}
	cmd.SetArgs([]string{"--tag-policy-file", "new.json"})
	if err := cmd.Execute(); err != nil {
		t.Fatal(err)
	}
	if got != "new.json" {
		t.Fatalf("got %q, want new.json", got)
	}
	if stderr.Len() != 0 {
		t.Fatalf("new flag should not warn: %q", stderr.String())
	}

	cmd = &cobra.Command{Use: "test"}
	got = ""
	addTagPolicyFileFlag(cmd, &got)
	stdout.Reset()
	stderr.Reset()
	cmd.SetOut(&stdout)
	cmd.SetErr(&stderr)
	cmd.Run = func(_ *cobra.Command, _ []string) {}
	cmd.SetArgs([]string{"--policy-file", "old.json"})
	if err := cmd.Execute(); err != nil {
		t.Fatal(err)
	}
	if got != "old.json" {
		t.Fatalf("got %q, want old.json", got)
	}
	if stdout.Len() != 0 {
		t.Fatalf("deprecation warning must not go to stdout: %q", stdout.String())
	}
	if !strings.Contains(stderr.String(), "deprecated") || !strings.Contains(stderr.String(), "--tag-policy-file") {
		t.Fatalf("deprecation warning = %q", stderr.String())
	}
}
