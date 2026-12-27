package qshape

import (
	"crypto/sha256"
	"encoding/hex"
	"encoding/json"
	"fmt"
)

type (
	// Policy is the canonicalization/identity profile attached to shape keys.
	Policy struct {
		Name           string `json:"policy"`
		Version        int    `json:"policy_version"`
		PreimageFormat string `json:"preimage_format"`
	}
)

const (
	// PreimageFormatASTSlots is the canonical AST/slot descriptor format version.
	PreimageFormatASTSlots = "ast-slots.v1"
	policyHashDomain       = "qshape.policy.v1\x00"
)

var (
	PolicyStrict = Policy{
		Name:           "qshape.strict",
		Version:        1,
		PreimageFormat: PreimageFormatASTSlots,
	}
	PolicyWorkload = Policy{
		Name:           "qshape.workload",
		Version:        1,
		PreimageFormat: PreimageFormatASTSlots,
	}
)

func (p Policy) Validate() error {
	if p != PolicyStrict && p != PolicyWorkload {
		return fmt.Errorf("qshape: unsupported policy %q version %d", p.Name, p.Version)
	}
	return nil
}

// Hash returns a deterministic digest of the policy spec.
func (p Policy) Hash() string {
	spec, _ := json.Marshal(p)
	sum := sha256.Sum256(append([]byte(policyHashDomain), spec...))
	return hex.EncodeToString(sum[:])
}
