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
