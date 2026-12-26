package qshape

import (
	"sort"

	"github.com/boringsql/qshape/internal/pgparse"
	"github.com/boringsql/qshape/internal/scope"
)

// reshape rewrites a parsed tree into canonical form: scope-safe canonical
// aliases and qualifiers, normalized EXTRACT fields, and safe boolean sorting.
func reshape(tree *pgparse.ParseResult) error {
	if tree == nil {
		return nil
	}
	scope.RewriteAliases(tree)
	for _, raw := range tree.Stmts {
		if raw == nil || raw.Stmt == nil {
			continue
		}
		pgparse.WalkNodes(raw.Stmt, func(node *pgparse.Node) {
			if fc, ok := node.Node.(*pgparse.Node_FuncCall); ok {
				normalizeExtractField(fc.FuncCall)
			}
		})
		sortBoolTree(raw.Stmt)
	}
	return nil
}

func isPgCatalogExtract(fc *pgparse.FuncCall) bool {
	if fc == nil || len(fc.Funcname) != 2 {
		return false
	}
	s0, ok := fc.Funcname[0].Node.(*pgparse.Node_String_)
	if !ok || s0.String_ == nil || s0.String_.Sval != "pg_catalog" {
		return false
	}
	s1, ok := fc.Funcname[1].Node.(*pgparse.Node_String_)
	if !ok || s1.String_ == nil || s1.String_.Sval != "extract" {
		return false
	}
	return fc.Funcformat == pgparse.CoercionForm_COERCE_SQL_SYNTAX
}

// normalizeExtractField lowercases the EXTRACT field token and materializes
// the server-invalid EXTRACT($N FROM source) form as
// pg_catalog.extract($N::text, source), the numeric-returning PG 16-19
// function. The original field token is lost and never guessed.
func normalizeExtractField(fc *pgparse.FuncCall) {
	if !isPgCatalogExtract(fc) || len(fc.Args) != 2 {
		return
	}
	switch a := fc.Args[0].Node.(type) {
	case *pgparse.Node_AConst:
		if a.AConst == nil {
			return
		}
		sv, ok := a.AConst.Val.(*pgparse.A_Const_Sval)
		if !ok || sv.Sval == nil {
			return
		}
		sv.Sval.Sval = asciiLower(sv.Sval.Sval)
	case *pgparse.Node_ParamRef:
		param := fc.Args[0]
		fc.Funcformat = pgparse.CoercionForm_COERCE_EXPLICIT_CALL
		fc.Funcname = []*pgparse.Node{
			stringNode("pg_catalog"),
			stringNode("extract"),
		}
		fc.Args[0] = &pgparse.Node{Node: &pgparse.Node_TypeCast{TypeCast: &pgparse.TypeCast{
			Arg: param,
			TypeName: &pgparse.TypeName{
				Names:    []*pgparse.Node{stringNode("text")},
				Typemod:  -1,
				Location: -1,
			},
			Location: -1,
		}}}
	}
}

func asciiLower(s string) string {
	b := []byte(s)
	for i, c := range b {
		if c >= 'A' && c <= 'Z' {
			b[i] = c + ('a' - 'A')
		}
	}
	return string(b)
}

func stringNode(s string) *pgparse.Node {
	return &pgparse.Node{Node: &pgparse.Node_String_{String_: &pgparse.String{Sval: s}}}
}

func sortBoolTree(root *pgparse.Node) {
	pgparse.WalkNodesPostOrder(root, func(node *pgparse.Node) {
		switch v := node.Node.(type) {
		case *pgparse.Node_BoolExpr:
			normalizeBoolExpr(v.BoolExpr)
		case *pgparse.Node_AExpr:
			orderCommutativeOperands(v.AExpr)
		}
	})
}

func normalizeBoolExpr(be *pgparse.BoolExpr) {
	if be == nil || len(be.Args) <= 1 {
		return
	}
	if be.Boolop != pgparse.BoolExprType_AND_EXPR && be.Boolop != pgparse.BoolExprType_OR_EXPR {
		return
	}
	if !boolSortSafeAST(&pgparse.Node{Node: &pgparse.Node_BoolExpr{BoolExpr: be}}) {
		return
	}
	args := flattenBoolArgs(be.Args, be.Boolop)
	type keyedArg struct {
		node *pgparse.Node
		key  string
	}
	keyed := make([]keyedArg, len(args))
	for i, a := range args {
		keyed[i] = keyedArg{node: a, key: scope.NodeKey(a)}
	}
	sort.SliceStable(keyed, func(i, j int) bool { return keyed[i].key < keyed[j].key })
	for i := range keyed {
		args[i] = keyed[i].node
	}
	be.Args = args
}

func flattenBoolArgs(args []*pgparse.Node, op pgparse.BoolExprType) []*pgparse.Node {
	out := make([]*pgparse.Node, 0, len(args))
	for _, a := range args {
		if a == nil {
			out = append(out, nil)
			continue
		}
		if b, ok := a.Node.(*pgparse.Node_BoolExpr); ok && b.BoolExpr != nil &&
			b.BoolExpr.Boolop == op && boolSortSafeAST(a) {
			out = append(out, flattenBoolArgs(b.BoolExpr.Args, op)...)
			continue
		}
		out = append(out, a)
	}
	return out
}

func orderCommutativeOperands(ae *pgparse.A_Expr) {
	if ae == nil || ae.Kind != pgparse.A_Expr_Kind_AEXPR_OP || ae.Lexpr == nil || ae.Rexpr == nil {
		return
	}
	// Only the standard unqualified =/<>; schema-qualified or custom
	// operators keep their written operand order.
	if len(ae.Name) != 1 {
		return
	}
	op, ok := ae.Name[0].Node.(*pgparse.Node_String_)
	if !ok || op.String_ == nil || (op.String_.Sval != "=" && op.String_.Sval != "<>") {
		return
	}
	if !boolSortSafeAST(ae.Lexpr) || !boolSortSafeAST(ae.Rexpr) {
		return
	}
	if scope.NodeKey(ae.Lexpr) > scope.NodeKey(ae.Rexpr) {
		ae.Lexpr, ae.Rexpr = ae.Rexpr, ae.Lexpr
	}
}

var (
	safeComparisonOps = map[string]bool{
		"=":  true,
		"<>": true,
		"!=": true,
		"<":  true,
		"<=": true,
		">":  true,
		">=": true,
	}
	safeLikeOps = map[string]bool{
		"~~":   true,
		"!~~":  true,
		"~~*":  true,
		"!~~*": true,
	}
	pinnedSafeFunctions = map[string]bool{
		"lower":        true,
		"upper":        true,
		"length":       true,
		"octet_length": true,
		"abs":          true,
		"round":        true,
		"btrim":        true,
		"ltrim":        true,
		"rtrim":        true,
		"now":          true,
		"date_trunc":   true,
	}
)

func boolSortSafeAST(n *pgparse.Node) bool {
	if n == nil {
		return false
	}
	switch v := n.Node.(type) {
	case *pgparse.Node_ColumnRef:
		return v.ColumnRef != nil
	case *pgparse.Node_ParamRef:
		return v.ParamRef != nil
	case *pgparse.Node_AConst:
		return safeScalarConst(v.AConst)
	case *pgparse.Node_BoolExpr:
		be := v.BoolExpr
		if be == nil || len(be.Args) == 0 {
			return false
		}
		switch be.Boolop {
		case pgparse.BoolExprType_AND_EXPR, pgparse.BoolExprType_OR_EXPR, pgparse.BoolExprType_NOT_EXPR:
		default:
			return false
		}
		for _, a := range be.Args {
			if !boolSortSafeAST(a) {
				return false
			}
		}
		return true
	case *pgparse.Node_NullTest:
		return v.NullTest != nil && boolSortSafeAST(v.NullTest.Arg)
	case *pgparse.Node_BooleanTest:
		return v.BooleanTest != nil && boolSortSafeAST(v.BooleanTest.Arg)
	case *pgparse.Node_AExpr:
		return safeBoolAExpr(v.AExpr)
	case *pgparse.Node_CoalesceExpr:
		ce := v.CoalesceExpr
		if ce == nil || len(ce.Args) == 0 {
			return false
		}
		for _, a := range ce.Args {
			if !boolSortSafeAST(a) {
				return false
			}
		}
		return true
	case *pgparse.Node_CaseExpr:
		return safeCaseExpr(v.CaseExpr)
	case *pgparse.Node_SqlvalueFunction:
		return v.SqlvalueFunction != nil
	case *pgparse.Node_FuncCall:
		return safeFuncCall(v.FuncCall)
	default:
		return false
	}
}

func safeScalarConst(ac *pgparse.A_Const) bool {
	if ac == nil {
		return false
	}
	if ac.Val == nil {
		return ac.Isnull
	}
	switch ac.Val.(type) {
	case *pgparse.A_Const_Ival,
		*pgparse.A_Const_Fval,
		*pgparse.A_Const_Boolval,
		*pgparse.A_Const_Sval,
		*pgparse.A_Const_Bsval:
		return true
	default:
		return false
	}
}

func safeBoolAExpr(ae *pgparse.A_Expr) bool {
	if ae == nil || ae.Lexpr == nil || ae.Rexpr == nil {
		return false
	}
	if !boolSortSafeAST(ae.Lexpr) {
		return false
	}
	switch ae.Kind {
	case pgparse.A_Expr_Kind_AEXPR_OP:
		if !singleUnqualifiedStringIn(ae.Name, safeComparisonOps) {
			return false
		}
		return boolSortSafeAST(ae.Rexpr)
	case pgparse.A_Expr_Kind_AEXPR_DISTINCT, pgparse.A_Expr_Kind_AEXPR_NOT_DISTINCT:
		if len(ae.Name) != 0 && !singleUnqualifiedStringIn(ae.Name, map[string]bool{"=": true}) {
			return false
		}
		return boolSortSafeAST(ae.Rexpr)
	case pgparse.A_Expr_Kind_AEXPR_IN:
		if !singleUnqualifiedStringIn(ae.Name, map[string]bool{"=": true}) {
			return false
		}
		return safeListOperand(ae.Rexpr)
	case pgparse.A_Expr_Kind_AEXPR_BETWEEN,
		pgparse.A_Expr_Kind_AEXPR_BETWEEN_SYM,
		pgparse.A_Expr_Kind_AEXPR_NOT_BETWEEN,
		pgparse.A_Expr_Kind_AEXPR_NOT_BETWEEN_SYM:
		if !singleUnqualifiedStringIn(ae.Name, map[string]bool{"BETWEEN": true}) {
			return false
		}
		return safeListOperand(ae.Rexpr)
	case pgparse.A_Expr_Kind_AEXPR_LIKE, pgparse.A_Expr_Kind_AEXPR_ILIKE:
		if !singleUnqualifiedStringIn(ae.Name, safeLikeOps) {
			return false
		}
		return boolSortSafeAST(ae.Rexpr)
	default:
		return false
	}
}

func safeListOperand(n *pgparse.Node) bool {
	if n == nil {
		return false
	}
	list, ok := n.Node.(*pgparse.Node_List)
	if !ok || list.List == nil || len(list.List.Items) == 0 {
		return false
	}
	for _, item := range list.List.Items {
		if !boolSortSafeAST(item) {
			return false
		}
	}
	return true
}

func singleUnqualifiedStringIn(name []*pgparse.Node, allowed map[string]bool) bool {
	if len(name) != 1 {
		return false
	}
	s, ok := name[0].Node.(*pgparse.Node_String_)
	if !ok || s.String_ == nil {
		return false
	}
	return allowed[s.String_.Sval]
}

func safeCaseExpr(ce *pgparse.CaseExpr) bool {
	if ce == nil {
		return false
	}
	if ce.Arg != nil && !boolSortSafeAST(ce.Arg) {
		return false
	}
	for _, a := range ce.Args {
		if a == nil {
			return false
		}
		cw, ok := a.Node.(*pgparse.Node_CaseWhen)
		if !ok || cw.CaseWhen == nil {
			return false
		}
		if !boolSortSafeAST(cw.CaseWhen.Expr) || !boolSortSafeAST(cw.CaseWhen.Result) {
			return false
		}
	}
	if ce.Defresult != nil && !boolSortSafeAST(ce.Defresult) {
		return false
	}
	return true
}

func safeFuncCall(fc *pgparse.FuncCall) bool {
	if fc == nil || fc.FuncVariadic || fc.AggStar || fc.AggDistinct || fc.AggWithinGroup ||
		len(fc.AggOrder) > 0 || fc.AggFilter != nil || fc.Over != nil {
		return false
	}
	if len(fc.Funcname) != 1 && len(fc.Funcname) != 2 {
		return false
	}
	parts := make([]string, 0, len(fc.Funcname))
	for _, n := range fc.Funcname {
		s, ok := n.Node.(*pgparse.Node_String_)
		if !ok || s.String_ == nil {
			return false
		}
		parts = append(parts, s.String_.Sval)
	}
	name := parts[0]
	if len(parts) == 2 {
		if parts[0] != "pg_catalog" {
			return false
		}
		name = parts[1]
	}
	if !pinnedSafeFunctions[name] {
		return false
	}
	for _, a := range fc.Args {
		if !boolSortSafeAST(a) {
			return false
		}
	}
	return true
}
