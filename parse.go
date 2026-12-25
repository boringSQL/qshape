package qshape

import (
	"sync"

	"github.com/boringsql/qshape/internal/pgparse"
)

type (
	// ParsedQuery is an immutable parse-once handle. It is distinct from Query,
	// the input-row struct used for grouping.
	ParsedQuery struct {
		sql  string
		tree *pgparse.ParseResult

		normalizeOnce sync.Once
		normalized    string
		normalizeErr  error
	}
)

// Parse parses sql once and returns an immutable, concurrency-safe handle.
func Parse(sql string) (*ParsedQuery, error) {
	tree, err := pgparse.Parse(sql)
	if err != nil {
		return nil, err
	}
	return &ParsedQuery{sql: sql, tree: tree}, nil
}

// SQL returns the original SQL text.
func (p *ParsedQuery) SQL() string {
	return p.sql
}

// Normalize returns the reshaped canonical text without mutating the parsed tree.
func (p *ParsedQuery) Normalize() (string, error) {
	p.normalizeOnce.Do(func() {
		tree := pgparse.Clone(p.tree)
		if err := reshape(tree); err != nil {
			p.normalizeErr = err
			return
		}
		p.normalized, p.normalizeErr = pgparse.Deparse(tree)
	})
	return p.normalized, p.normalizeErr
}
