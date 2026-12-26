package qshape

import (
	pg_query "github.com/boringsql/qshape/internal/pgparse"
	"github.com/boringsql/qshape/internal/scope"
)

// CostKeyPrefix marks a sort-insensitive cost key. Deliberately not "sha1:"
// so joining a cost key against a fingerprint column returns empty rather
// than a false match. Own version digit, independent of GroupingVersion.
const CostKeyPrefix = "qsort1:"

// CostKey groups sort permutations of one statement under a single key for
// cost attribution. Attribution only: never EXPLAIN it, never use it as a
// Fingerprint — grouped members differ in sort order, which decides index
// column order and direction.
//
// Same reshaped tree and fingerprint as Fingerprint, with statement-level
// ORDER BY dropped, so the key is never finer than Fingerprint. Aggregate
// and window ORDER BY survive; LIMIT/OFFSET are kept (top-N heapsort vs full
// sort is a real plan difference). The deparsed text is a hashing input only —
// its $N positions no longer line up with the fine canonical, so it is never
// returned or planned.
func CostKey(sql string) (string, error) {
	tree, err := pg_query.Parse(sql)
	if err != nil {
		return "", canonicalError(CanonicalCodeParseError, err)
	}
	if err := reshape(tree); err != nil {
		return "", canonicalError(CanonicalCodeRenderError, err)
	}
	if err := scope.Validate(tree); err != nil {
		return "", canonicalError(CanonicalCodeRenderError, err)
	}
	pg_query.WalkMessages(tree, func(m any) {
		if s, ok := m.(*pg_query.SelectStmt); ok && s != nil {
			s.SortClause = nil
		}
	})
	stripped, err := pg_query.Deparse(tree)
	if err != nil {
		return "", canonicalError(CanonicalCodeRenderError, err)
	}
	fp, err := pg_query.Fingerprint(stripped)
	if err != nil {
		return "", canonicalError(CanonicalCodeParseError, err)
	}
	return CostKeyPrefix + fp, nil
}
