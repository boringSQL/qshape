package qshape

import "github.com/boringsql/qshape/internal/pgparse"

func strictParamLayout(tree *pgparse.ParseResult) []int32 {
	if tree == nil {
		return nil
	}
	var (
		out  []int32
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
			out = append(out, p.ParamRef.Number)
		}
		return true
	})
	return out
}

func denseParams(tree *pgparse.ParseResult) (*pgparse.ParseResult, map[int32]int32) {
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
		mapping[n] = int32(i + 1)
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
	return tight, mapping
}
