package qshape

import (
	"errors"
	"fmt"

	"github.com/boringsql/qshape/internal/pgparse"
	"github.com/boringsql/qshape/internal/scope"
)

func Normalize(sql string) (string, error) {
	parsed, err := Parse(sql)
	if err != nil {
		return "", err
	}
	return parsed.Normalize()
}

// canonicalize shapes a clone of tree, gates the emitted SQL on scope
// validation, a parse round-trip and an AST fixed point, and returns the
// canonical text. Failures are typed and never fall back to raw SQL.
func canonicalize(tree *pgparse.ParseResult) (string, error) {
	if tree == nil {
		return "", canonicalError(CanonicalCodeRenderError, errors.New("nil parse tree"))
	}
	shaped := pgparse.Clone(tree)
	if err := reshape(shaped); err != nil {
		return "", canonicalError(CanonicalCodeRenderError, err)
	}
	if err := scope.Validate(shaped); err != nil {
		return "", canonicalError(CanonicalCodeRenderError, err)
	}
	text, err := pgparse.Deparse(shaped)
	if err != nil {
		return "", canonicalError(CanonicalCodeRenderError, err)
	}
	reparsed, err := pgparse.Parse(text)
	if err != nil {
		return "", canonicalError(CanonicalCodeParseError, err)
	}
	if err := scope.Validate(reparsed); err != nil {
		return "", canonicalError(CanonicalCodeRenderError, err)
	}
	if !scope.TreesEqual(shaped, reparsed) {
		return "", canonicalError(CanonicalCodeNonIdempotent, fmt.Errorf("canonical AST is not a fixed point"))
	}
	return text, nil
}
