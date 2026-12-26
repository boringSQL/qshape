package qshape

const (
	CanonicalCodeParseError    = "parse_error"
	CanonicalCodeRenderError   = "render_error"
	CanonicalCodeNonIdempotent = "non_idempotent"
)

// CanonicalError is a typed canonicalization failure. Code is one of
// parse_error, render_error or non_idempotent.
type (
	CanonicalError struct {
		Code string
		Err  error
	}
)

func (e *CanonicalError) Error() string {
	if e == nil {
		return ""
	}
	if e.Err == nil {
		return e.Code
	}
	return e.Code + ": " + e.Err.Error()
}

func (e *CanonicalError) Unwrap() error {
	if e == nil {
		return nil
	}
	return e.Err
}

func canonicalError(code string, err error) error {
	return &CanonicalError{Code: code, Err: err}
}
