package qshape

import (
	"fmt"

	"github.com/boringsql/qshape/internal/pgparse"
)

func strictParamLayout(tree *pgparse.ParseResult) []int {
	if tree == nil {
		return nil
	}
	var (
		out  []int
		seen = map[int32]bool{}
	)
	pgparse.WalkMessagesPreOrder(tree, func(m any) bool {
		n, ok := m.(*pgparse.Node)
		if !ok {
			return true
		}
		p, ok := n.Node.(*pgparse.Node_ParamRef)
		if ok && p.ParamRef != nil && !seen[p.ParamRef.Number] {
			seen[p.ParamRef.Number] = true
			out = append(out, int(p.ParamRef.Number))
		}
		return true
	})
	return out
}

// denseParams clones tree, rewrites $N densely, and returns the layout in
// canonical order: layout[k-1] is the original $N for canonical parameter k.
func denseParams(tree *pgparse.ParseResult) (*pgparse.ParseResult, []int) {
	if tree == nil {
		return nil, nil
	}
	tight := pgparse.Clone(tree)
	layout := strictParamLayout(tree)
	if len(layout) == 0 {
		return tight, nil
	}
	mapping := make(map[int32]int32, len(layout))
	for i, n := range layout {
		mapping[int32(n)] = int32(i + 1)
	}
	for _, raw := range tight.Stmts {
		if raw == nil || raw.Stmt == nil {
			continue
		}
		pgparse.WalkNodes(raw.Stmt, func(n *pgparse.Node) {
			if p, ok := n.Node.(*pgparse.Node_ParamRef); ok && p.ParamRef != nil {
				p.ParamRef.Number = mapping[p.ParamRef.Number]
			}
		})
	}
	return tight, layout
}

// MapBinds reorders strict $N bind values into canonical dense order.
// Layout entries are 1-based indexes into binds; unused hole binds are ignored.
func MapBinds[T any](binds []T, layout []int) ([]T, error) {
	if len(layout) == 0 {
		return nil, nil
	}
	out := make([]T, len(layout))
	seen := make([]bool, len(binds))
	for k, pos := range layout {
		if pos < 1 || pos > len(binds) {
			return nil, fmt.Errorf("bind layout index %d out of range for %d binds", pos, len(binds))
		}
		if seen[pos-1] {
			return nil, fmt.Errorf("duplicate bind layout index %d", pos)
		}
		seen[pos-1] = true
		out[k] = binds[pos-1]
	}
	return out, nil
}
