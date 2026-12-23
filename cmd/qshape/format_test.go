package main

import (
	"bytes"
	"encoding/json"
	"strings"
	"testing"
)

func TestValidateSchemaVersionCurrent(t *testing.T) {
	doc := &clustersDoc{SchemaVersion: currentSchemaVersion}
	if err := validateSchemaVersion(doc); err != nil {
		t.Errorf("current version should validate: %v", err)
	}
}

func TestValidateSchemaVersionMissing(t *testing.T) {
	doc := &clustersDoc{}
	err := validateSchemaVersion(doc)
	if err == nil {
		t.Fatal("missing schema_version should error")
	}
	if !strings.Contains(err.Error(), "missing schema_version") {
		t.Errorf("error should mention missing schema_version, got: %v", err)
	}
}

func TestValidateSchemaVersionUnknown(t *testing.T) {
	doc := &clustersDoc{SchemaVersion: "99"}
	err := validateSchemaVersion(doc)
	if err == nil {
		t.Fatal("unknown schema_version should error")
	}
	if !strings.Contains(err.Error(), `"99"`) {
		t.Errorf("error should mention the rejected version, got: %v", err)
	}
}

func TestValidateSchemaVersionV1Accepted(t *testing.T) {
	if err := validateSchemaVersion(&clustersDoc{SchemaVersion: "1"}); err != nil {
		t.Errorf("v1 should be accepted as input: %v", err)
	}
}

func TestClustersDocEncodesSchemaVersion(t *testing.T) {
	var buf bytes.Buffer
	if err := json.NewEncoder(&buf).Encode(clustersDoc{SchemaVersion: currentSchemaVersion}); err != nil {
		t.Fatal(err)
	}
	if !strings.Contains(buf.String(), `"schema_version":"2"`) {
		t.Errorf("encoded output missing schema_version:\n%s", buf.String())
	}
}
