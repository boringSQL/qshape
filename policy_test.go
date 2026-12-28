package qshape

import (
	"encoding/json"
	"testing"
)

func TestPolicyPresets(t *testing.T) {
	wantWorkload := Policy{
		Name:           "qshape.workload",
		Version:        1,
		PreimageFormat: PreimageFormatASTSlots,
	}
	if PolicyWorkload != wantWorkload {
		t.Fatalf("unexpected preset: workload=%+v", PolicyWorkload)
	}
	if err := PolicyWorkload.Validate(); err != nil {
		t.Fatalf("preset %+v invalid: %v", PolicyWorkload, err)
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

func TestPolicyValidateRejectsInvalid(t *testing.T) {
	for _, p := range []Policy{
		{},
		{Name: "qshape.strict", Version: 1, PreimageFormat: PreimageFormatASTSlots},
		{Name: "custom", Version: 1, PreimageFormat: PreimageFormatASTSlots},
		{Name: "qshape.workload", Version: 2, PreimageFormat: PreimageFormatASTSlots},
		{Name: "qshape.workload", Version: 1, PreimageFormat: "unknown"},
	} {
		if err := p.Validate(); err == nil {
			t.Fatalf("expected invalid policy: %+v", p)
		}
	}
}
