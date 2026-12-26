// Package pgparse isolates the CGO libpg_query bindings behind one boundary.
package pgparse

import (
	pg_query "github.com/pganalyze/pg_query_go/v6"
	"google.golang.org/protobuf/proto"
	"google.golang.org/protobuf/reflect/protoreflect"
)

type (
	A_Const               = pg_query.A_Const
	A_Const_Boolval       = pg_query.A_Const_Boolval
	A_Const_Bsval         = pg_query.A_Const_Bsval
	A_Const_Fval          = pg_query.A_Const_Fval
	A_Const_Ival          = pg_query.A_Const_Ival
	A_Const_Sval          = pg_query.A_Const_Sval
	A_Expr                = pg_query.A_Expr
	Alias                 = pg_query.Alias
	BoolExpr              = pg_query.BoolExpr
	BoolExprType          = pg_query.BoolExprType
	CaseExpr              = pg_query.CaseExpr
	ColumnRef             = pg_query.ColumnRef
	CommonTableExpr       = pg_query.CommonTableExpr
	DeleteStmt            = pg_query.DeleteStmt
	FuncCall              = pg_query.FuncCall
	InsertStmt            = pg_query.InsertStmt
	LockingClause         = pg_query.LockingClause
	MergeStmt             = pg_query.MergeStmt
	Node                  = pg_query.Node
	Node_AArrayExpr       = pg_query.Node_AArrayExpr
	Node_AConst           = pg_query.Node_AConst
	Node_AExpr            = pg_query.Node_AExpr
	Node_BooleanTest      = pg_query.Node_BooleanTest
	Node_BoolExpr         = pg_query.Node_BoolExpr
	Node_CaseExpr         = pg_query.Node_CaseExpr
	Node_CaseWhen         = pg_query.Node_CaseWhen
	Node_CoalesceExpr     = pg_query.Node_CoalesceExpr
	Node_ColumnRef        = pg_query.Node_ColumnRef
	Node_CommonTableExpr  = pg_query.Node_CommonTableExpr
	Node_DeleteStmt       = pg_query.Node_DeleteStmt
	Node_FuncCall         = pg_query.Node_FuncCall
	Node_InsertStmt       = pg_query.Node_InsertStmt
	Node_JsonTable        = pg_query.Node_JsonTable
	Node_JoinExpr         = pg_query.Node_JoinExpr
	Node_List             = pg_query.Node_List
	Node_LockingClause    = pg_query.Node_LockingClause
	Node_MergeStmt        = pg_query.Node_MergeStmt
	Node_MergeWhenClause  = pg_query.Node_MergeWhenClause
	Node_MinMaxExpr       = pg_query.Node_MinMaxExpr
	Node_NullTest         = pg_query.Node_NullTest
	Node_ParamRef         = pg_query.Node_ParamRef
	Node_RangeFunction    = pg_query.Node_RangeFunction
	Node_RangeSubselect   = pg_query.Node_RangeSubselect
	Node_RangeTableFunc   = pg_query.Node_RangeTableFunc
	Node_RangeTableSample = pg_query.Node_RangeTableSample
	Node_RangeVar         = pg_query.Node_RangeVar
	Node_ResTarget        = pg_query.Node_ResTarget
	Node_RowExpr          = pg_query.Node_RowExpr
	Node_SqlvalueFunction = pg_query.Node_SqlvalueFunction
	Node_SelectStmt       = pg_query.Node_SelectStmt
	Node_SortBy           = pg_query.Node_SortBy
	Node_String_          = pg_query.Node_String_
	Node_SubLink          = pg_query.Node_SubLink
	Node_TypeCast         = pg_query.Node_TypeCast
	Node_UpdateStmt       = pg_query.Node_UpdateStmt
	ParseResult           = pg_query.ParseResult
	RangeFunction         = pg_query.RangeFunction
	RangeSubselect        = pg_query.RangeSubselect
	RangeTableSample      = pg_query.RangeTableSample
	RangeVar              = pg_query.RangeVar
	ScanResult            = pg_query.ScanResult
	ScanToken             = pg_query.ScanToken
	SelectStmt            = pg_query.SelectStmt
	String                = pg_query.String
	TypeCast              = pg_query.TypeCast
	TypeName              = pg_query.TypeName
	UpdateStmt            = pg_query.UpdateStmt
	WithClause            = pg_query.WithClause
)

const (
	A_Expr_Kind_AEXPR_BETWEEN         = pg_query.A_Expr_Kind_AEXPR_BETWEEN
	A_Expr_Kind_AEXPR_BETWEEN_SYM     = pg_query.A_Expr_Kind_AEXPR_BETWEEN_SYM
	A_Expr_Kind_AEXPR_DISTINCT        = pg_query.A_Expr_Kind_AEXPR_DISTINCT
	A_Expr_Kind_AEXPR_ILIKE           = pg_query.A_Expr_Kind_AEXPR_ILIKE
	A_Expr_Kind_AEXPR_IN              = pg_query.A_Expr_Kind_AEXPR_IN
	A_Expr_Kind_AEXPR_LIKE            = pg_query.A_Expr_Kind_AEXPR_LIKE
	A_Expr_Kind_AEXPR_NOT_BETWEEN     = pg_query.A_Expr_Kind_AEXPR_NOT_BETWEEN
	A_Expr_Kind_AEXPR_NOT_BETWEEN_SYM = pg_query.A_Expr_Kind_AEXPR_NOT_BETWEEN_SYM
	A_Expr_Kind_AEXPR_NOT_DISTINCT    = pg_query.A_Expr_Kind_AEXPR_NOT_DISTINCT
	A_Expr_Kind_AEXPR_OP              = pg_query.A_Expr_Kind_AEXPR_OP
	BoolExprType_AND_EXPR             = pg_query.BoolExprType_AND_EXPR
	BoolExprType_NOT_EXPR             = pg_query.BoolExprType_NOT_EXPR
	BoolExprType_OR_EXPR              = pg_query.BoolExprType_OR_EXPR
	CoercionForm_COERCE_EXPLICIT_CALL = pg_query.CoercionForm_COERCE_EXPLICIT_CALL
	CoercionForm_COERCE_SQL_SYNTAX    = pg_query.CoercionForm_COERCE_SQL_SYNTAX
	KeywordKind_COL_NAME_KEYWORD      = pg_query.KeywordKind_COL_NAME_KEYWORD
	KeywordKind_NO_KEYWORD            = pg_query.KeywordKind_NO_KEYWORD
	SetOperation_SETOP_NONE           = pg_query.SetOperation_SETOP_NONE
	SubLinkType_EXISTS_SUBLINK        = pg_query.SubLinkType_EXISTS_SUBLINK
	Token_IDENT                       = pg_query.Token_IDENT
	Token_PARAM                       = pg_query.Token_PARAM
	Token_SQL_COMMENT                 = pg_query.Token_SQL_COMMENT
)

func Parse(sql string) (*ParseResult, error) {
	return pg_query.Parse(sql)
}

func Deparse(tree *ParseResult) (string, error) {
	return pg_query.Deparse(tree)
}

func Scan(sql string) (*ScanResult, error) {
	return pg_query.Scan(sql)
}

func Fingerprint(sql string) (string, error) {
	return pg_query.Fingerprint(sql)
}

func Clone(tree *ParseResult) *ParseResult {
	if tree == nil {
		return nil
	}
	return proto.Clone(tree).(*ParseResult)
}

func MarshalNode(n *Node) ([]byte, error) {
	return proto.Marshal(n)
}

// WalkNodes visits n and every Node reachable from it.
func WalkNodes(n *Node, visit func(*Node)) {
	if n == nil {
		return
	}
	walkNodeMessage(n.ProtoReflect(), visit)
}

func walkNodeMessage(m protoreflect.Message, visit func(*Node)) {
	if node, ok := m.Interface().(*Node); ok {
		visit(node)
	}
	m.Range(func(fd protoreflect.FieldDescriptor, v protoreflect.Value) bool {
		switch {
		case fd.Kind() != protoreflect.MessageKind && fd.Kind() != protoreflect.GroupKind:
			return true
		case fd.IsList():
			list := v.List()
			for i := 0; i < list.Len(); i++ {
				walkNodeMessage(list.Get(i).Message(), visit)
			}
		default:
			walkNodeMessage(v.Message(), visit)
		}
		return true
	})
}

// WalkMessages visits every message in a parse tree, generically.
func WalkMessages(root *ParseResult, visit func(any)) {
	if root == nil {
		return
	}
	walkMessage(root.ProtoReflect(), visit)
}

func walkMessage(m protoreflect.Message, visit func(any)) {
	visit(m.Interface())
	m.Range(func(fd protoreflect.FieldDescriptor, v protoreflect.Value) bool {
		switch {
		case fd.IsMap():
			if fd.MapValue().Kind() == protoreflect.MessageKind {
				v.Map().Range(func(_ protoreflect.MapKey, mv protoreflect.Value) bool {
					walkMessage(mv.Message(), visit)
					return true
				})
			}
		case fd.IsList():
			if fd.Kind() == protoreflect.MessageKind {
				l := v.List()
				for i := 0; i < l.Len(); i++ {
					walkMessage(l.Get(i).Message(), visit)
				}
			}
		case fd.Kind() == protoreflect.MessageKind:
			walkMessage(v.Message(), visit)
		}
		return true
	})
}

// WalkNodesPostOrder visits every descendant before its parent.
func WalkNodesPostOrder(n *Node, visit func(*Node)) {
	if n == nil {
		return
	}
	walkNodeMessagePostOrder(n.ProtoReflect(), visit)
}

func walkNodeMessagePostOrder(m protoreflect.Message, visit func(*Node)) {
	fields := m.Descriptor().Fields()
	for i := 0; i < fields.Len(); i++ {
		fd := fields.Get(i)
		if fd.Kind() != protoreflect.MessageKind && fd.Kind() != protoreflect.GroupKind {
			continue
		}
		if fd.IsList() {
			list := m.Get(fd).List()
			for j := 0; j < list.Len(); j++ {
				walkNodeMessagePostOrder(list.Get(j).Message(), visit)
			}
			continue
		}
		if m.Has(fd) {
			walkNodeMessagePostOrder(m.Get(fd).Message(), visit)
		}
	}
	if node, ok := m.Interface().(*Node); ok {
		visit(node)
	}
}

// WalkMessagesPreOrder visits messages in a parse tree in field order.
// Returning false from visit skips the message's descendants.
func WalkMessagesPreOrder(root *ParseResult, visit func(any) bool) {
	if root == nil {
		return
	}
	walkMessagePreOrder(root.ProtoReflect(), visit)
}

func walkMessagePreOrder(m protoreflect.Message, visit func(any) bool) {
	if !m.IsValid() || !visit(m.Interface()) {
		return
	}
	fields := m.Descriptor().Fields()
	for i := 0; i < fields.Len(); i++ {
		fd := fields.Get(i)
		if fd.Kind() != protoreflect.MessageKind && fd.Kind() != protoreflect.GroupKind {
			continue
		}
		if fd.IsList() {
			l := m.Get(fd).List()
			for j := 0; j < l.Len(); j++ {
				walkMessagePreOrder(l.Get(j).Message(), visit)
			}
			continue
		}
		if m.Has(fd) {
			walkMessagePreOrder(m.Get(fd).Message(), visit)
		}
	}
}
