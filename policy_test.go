package qshape

import (
	"encoding/json"
	"testing"
)

func TestPolicyPresets(t *testing.T) {
	wantStrict := Policy{
		Name:           "qshape.strict",
		Version:        1,
		PreimageFormat: PreimageFormatASTSlots,
	}
	wantWorkload := Policy{
		Name:           "qshape.workload",
		Version:        1,
		PreimageFormat: PreimageFormatASTSlots,
	}
	if PolicyStrict != wantStrict || PolicyWorkload != wantWorkload {
		t.Fatalf("unexpected presets: strict=%+v workload=%+v", PolicyStrict, PolicyWorkload)
	}
	for _, p := range []Policy{PolicyStrict, PolicyWorkload} {
		if err := p.Validate(); err != nil {
			t.Fatalf("preset %+v invalid: %v", p, err)
		}
	}
	spec, err := json.Marshal(PolicyWorkload)
	if err != nil {
		t.Fatal(err)
	}
	const wantJSON = `{"policy":"qshape.workload","policy_version":1,"preimage_format":"ast-slots.v1"}`
	if string(spec) != wantJSON {
		t.Fatalf("policy JSON = %s, want %s", spec, wantJSON)
	}
}

func TestPolicyHash(t *testing.T) {
	const wantWorkload = "f3df8fdb741fd6026e30f09b190107f00c4663fe9fc3f6c158efda0692fedef3"
	if got := PolicyWorkload.Hash(); got != wantWorkload {
		t.Fatalf("workload hash = %s, want %s", got, wantWorkload)
	}
	if PolicyStrict.Hash() == PolicyWorkload.Hash() {
		t.Fatal("distinct presets share a hash")
	}
}

func TestPolicyValidateRejectsInvalid(t *testing.T) {
	for _, p := range []Policy{
		{},
		{Name: "custom", Version: 1, PreimageFormat: PreimageFormatASTSlots},
		{Name: "qshape.workload", Version: 2, PreimageFormat: PreimageFormatASTSlots},
		{Name: "qshape.workload", Version: 1, PreimageFormat: "unknown"},
	} {
		if err := p.Validate(); err == nil {
			t.Fatalf("expected invalid policy: %+v", p)
		}
	}
}
