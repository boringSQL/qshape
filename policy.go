package qshape

import "fmt"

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
)

var (
	PolicyWorkload = Policy{
		Name:           "qshape.workload",
		Version:        1,
		PreimageFormat: PreimageFormatASTSlots,
	}
)

func (p Policy) Validate() error {
	if p != PolicyWorkload {
		return fmt.Errorf("unsupported policy %q version %d", p.Name, p.Version)
	}
	return nil
}
