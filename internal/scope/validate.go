package scope

import (
	"fmt"

	"github.com/boringsql/qshape/internal/pgparse"
)

type (
	validator struct {
		err error
	}
)

// Validate checks the structural invariants the alias canonicalizer relies on:
// unique exposed qualifier names per scope, well-formed aliases and column
// alias lists, and locking clauses that resolve to current FROM bindings.
func Validate(tree *pgparse.ParseResult) error {
	if tree == nil {
		return nil
	}
	v := &validator{}
	pgparse.WalkMessages(tree, v.visit)
	return v.err
}

func (v *validator) failf(format string, args ...any) {
	if v.err == nil {
		v.err = fmt.Errorf(format, args...)
	}
}

func (v *validator) visit(m any) {
	if v.err != nil {
		return
	}
	switch msg := m.(type) {
	case *pgparse.Alias:
		v.validateAlias(msg)
	case *pgparse.RangeSubselect:
		if msg.Alias == nil || msg.Alias.Aliasname == "" {
			v.failf("subquery in FROM is missing a table alias")
		}
	case *pgparse.SelectStmt:
		v.validateScope(nil, msg.FromClause, msg.LockingClause)
	case *pgparse.UpdateStmt:
		v.validateScope(targetNode(msg.Relation), msg.FromClause, nil)
	case *pgparse.DeleteStmt:
		v.validateScope(targetNode(msg.Relation), msg.UsingClause, nil)
	case *pgparse.InsertStmt:
		v.validateScope(targetNode(msg.Relation), nil, nil)
	case *pgparse.MergeStmt:
		var source []*pgparse.Node
		if msg.SourceRelation != nil {
			source = []*pgparse.Node{msg.SourceRelation}
		}
		v.validateScope(targetNode(msg.Relation), source, nil)
	}
}

func targetNode(rv *pgparse.RangeVar) []*pgparse.Node {
	if rv == nil {
		return nil
	}
	return []*pgparse.Node{{Node: &pgparse.Node_RangeVar{RangeVar: rv}}}
}

func (v *validator) validateAlias(a *pgparse.Alias) {
	if a == nil {
		return
	}
	if a.Aliasname == "" {
		v.failf("alias with an empty name")
		return
	}
	for _, n := range a.Colnames {
		if n == nil {
			v.failf("empty column alias")
			return
		}
		s, ok := n.Node.(*pgparse.Node_String_)
		if !ok || s.String_ == nil || s.String_.Sval == "" {
			v.failf("invalid column alias in %q", a.Aliasname)
			return
		}
	}
}

func (v *validator) validateScope(targets, from, locks []*pgparse.Node) {
	exposed := map[string]bool{}
	nodes := append(append([]*pgparse.Node(nil), targets...), from...)
	for _, n := range nodes {
		for _, name := range exposedFromNode(n) {
			if name == "" {
				continue
			}
			if exposed[name] {
				v.failf("duplicate table binding %q in scope", name)
				return
			}
			exposed[name] = true
		}
	}
	lockable := map[string]bool{}
	for _, n := range nodes {
		collectLockable(n, lockable)
	}
	for _, n := range locks {
		if n == nil {
			continue
		}
		lc, ok := n.Node.(*pgparse.Node_LockingClause)
		if !ok || lc.LockingClause == nil {
			continue
		}
		for _, rel := range lc.LockingClause.LockedRels {
			if rel == nil {
				continue
			}
			rv, ok := rel.Node.(*pgparse.Node_RangeVar)
			if !ok || rv.RangeVar == nil {
				v.failf("invalid locking clause target")
				return
			}
			if rv.RangeVar.Schemaname != "" {
				continue
			}
			if !lockable[rv.RangeVar.Relname] {
				v.failf("locking clause references unknown binding %q", rv.RangeVar.Relname)
				return
			}
		}
	}
}

// collectLockable adds the leaf range bindings a FOR UPDATE OF clause may
// name. A join alias hides its children from column references but PostgreSQL
// still accepts the hidden leaf aliases in a locking clause.
func collectLockable(n *pgparse.Node, out map[string]bool) {
	if n == nil {
		return
	}
	switch v := n.Node.(type) {
	case *pgparse.Node_JoinExpr:
		if v.JoinExpr == nil {
			return
		}
		collectLockable(v.JoinExpr.Larg, out)
		collectLockable(v.JoinExpr.Rarg, out)
	case *pgparse.Node_RangeTableSample:
		if v.RangeTableSample == nil {
			return
		}
		collectLockable(v.RangeTableSample.Relation, out)
	default:
		for _, name := range exposedFromNode(n) {
			out[name] = true
		}
	}
}

func exposedFromNode(n *pgparse.Node) []string {
	if n == nil {
		return nil
	}
	switch v := n.Node.(type) {
	case *pgparse.Node_RangeVar:
		rv := v.RangeVar
		if rv == nil {
			return nil
		}
		if rv.Alias != nil && rv.Alias.Aliasname != "" {
			return []string{rv.Alias.Aliasname}
		}
		if rv.Relname != "" {
			return []string{rv.Relname}
		}
		return nil
	case *pgparse.Node_RangeSubselect:
		if v.RangeSubselect != nil && v.RangeSubselect.Alias != nil && v.RangeSubselect.Alias.Aliasname != "" {
			return []string{v.RangeSubselect.Alias.Aliasname}
		}
		return nil
	case *pgparse.Node_RangeFunction:
		if v.RangeFunction == nil {
			return nil
		}
		if v.RangeFunction.Alias != nil && v.RangeFunction.Alias.Aliasname != "" {
			return []string{v.RangeFunction.Alias.Aliasname}
		}
		if name := functionTableName(v.RangeFunction); name != "" {
			return []string{name}
		}
		return nil
	case *pgparse.Node_RangeTableSample:
		if v.RangeTableSample == nil {
			return nil
		}
		return exposedFromNode(v.RangeTableSample.Relation)
	case *pgparse.Node_JoinExpr:
		j := v.JoinExpr
		if j == nil {
			return nil
		}
		if j.Alias != nil && j.Alias.Aliasname != "" {
			return []string{j.Alias.Aliasname}
		}
		out := exposedFromNode(j.Larg)
		return append(out, exposedFromNode(j.Rarg)...)
	case *pgparse.Node_RangeTableFunc:
		if v.RangeTableFunc != nil && v.RangeTableFunc.Alias != nil && v.RangeTableFunc.Alias.Aliasname != "" {
			return []string{v.RangeTableFunc.Alias.Aliasname}
		}
		return nil
	case *pgparse.Node_JsonTable:
		if v.JsonTable != nil && v.JsonTable.Alias != nil && v.JsonTable.Alias.Aliasname != "" {
			return []string{v.JsonTable.Alias.Aliasname}
		}
		return nil
	default:
		return nil
	}
}
