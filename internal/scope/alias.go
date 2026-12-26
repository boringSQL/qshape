package scope

import (
	"fmt"

	"github.com/boringsql/qshape/internal/pgparse"
	"google.golang.org/protobuf/reflect/protoreflect"
)

type (
	lookupStatus int

	resolver struct {
		parent   *resolver
		bindings map[string][]*binding
	}

	binding struct {
		origName    string
		canonical   string
		relname     string
		fixed       bool
		hasColnames bool
		rangeVar    *pgparse.RangeVar
		subselect   *pgparse.RangeSubselect
		function    *pgparse.RangeFunction
	}

	planner struct {
		ok           bool
		bareNames    map[string]bool
		resolvers    map[any]*resolver
		overrides    map[any]*resolver
		fromBindings map[any][]*binding
		applies      []func()
	}

	rewriter struct {
		pl      *planner
		current *resolver
	}
)

const (
	lookupNotFound lookupStatus = iota
	lookupFound
	lookupAmbiguous
)

// RewriteAliases canonicalizes table aliases and qualifiers statement by
// statement. A statement containing a construct the scope model does not cover
// is left untouched, all-or-nothing, rather than partially rewritten.
func RewriteAliases(tree *pgparse.ParseResult) {
	if tree == nil {
		return
	}
	for _, raw := range tree.Stmts {
		if raw == nil || raw.Stmt == nil {
			continue
		}
		p := newPlanner()
		p.collectBareNames(raw.Stmt)
		if !p.planStatement(raw.Stmt, nil) || !p.ok {
			continue
		}
		for _, apply := range p.applies {
			apply()
		}
		rw := &rewriter{pl: p}
		rw.walkMessage(raw.Stmt.ProtoReflect())
	}
}

func newPlanner() *planner {
	return &planner{
		ok:           true,
		bareNames:    map[string]bool{},
		resolvers:    map[any]*resolver{},
		overrides:    map[any]*resolver{},
		fromBindings: map[any][]*binding{},
	}
}

// collectBareNames records single-field column references. Such a reference
// that matches a table alias can be either a column of the table or the
// table's whole-row value; without a catalog the alias must keep its spelling
// so the reference is never reinterpreted.
func (p *planner) collectBareNames(root *pgparse.Node) {
	pgparse.WalkNodes(root, func(n *pgparse.Node) {
		cr, ok := n.Node.(*pgparse.Node_ColumnRef)
		if !ok || cr.ColumnRef == nil || len(cr.ColumnRef.Fields) != 1 {
			return
		}
		s, ok := cr.ColumnRef.Fields[0].Node.(*pgparse.Node_String_)
		if ok && s.String_ != nil && s.String_.Sval != "" {
			p.bareNames[s.String_.Sval] = true
		}
	})
}

func (p *planner) fail() bool {
	p.ok = false
	return false
}

func (p *planner) planned(ptr any) bool {
	_, ok := p.resolvers[ptr]
	return ok
}

func (p *planner) planStatement(n *pgparse.Node, parent *resolver) bool {
	if !p.ok {
		return false
	}
	if n == nil {
		return true
	}
	switch v := n.Node.(type) {
	case *pgparse.Node_SelectStmt:
		return p.planSelectStmt(v.SelectStmt, parent)
	case *pgparse.Node_InsertStmt:
		return p.planInsertStmt(v.InsertStmt, parent)
	case *pgparse.Node_UpdateStmt:
		return p.planUpdateStmt(v.UpdateStmt, parent)
	case *pgparse.Node_DeleteStmt:
		return p.planDeleteStmt(v.DeleteStmt, parent)
	case *pgparse.Node_MergeStmt:
		return p.planMergeStmt(v.MergeStmt, parent)
	default:
		return p.fail()
	}
}

func (p *planner) planWithClause(w *pgparse.WithClause, parent *resolver) bool {
	if !p.ok {
		return false
	}
	if w == nil {
		return true
	}
	for _, n := range w.Ctes {
		if n == nil {
			return p.fail()
		}
		c, ok := n.Node.(*pgparse.Node_CommonTableExpr)
		if !ok || c.CommonTableExpr == nil || c.CommonTableExpr.Ctequery == nil {
			return p.fail()
		}
		if !p.planStatement(c.CommonTableExpr.Ctequery, parent) {
			return false
		}
	}
	return p.ok
}

func (p *planner) planSelectStmt(s *pgparse.SelectStmt, parent *resolver) bool {
	if !p.ok {
		return false
	}
	if s == nil {
		return true
	}
	if p.planned(s) {
		return true
	}
	if !p.planWithClause(s.WithClause, parent) {
		return false
	}
	if s.Op != pgparse.SetOperation_SETOP_NONE || s.Larg != nil || s.Rarg != nil {
		r := p.installScope(s, nil, parent)
		if !p.ok {
			return false
		}
		if !p.planSelectExprs(s, r) {
			return false
		}
		if s.Larg != nil && !p.planSelectStmt(s.Larg, parent) {
			return false
		}
		if s.Rarg != nil && !p.planSelectStmt(s.Rarg, parent) {
			return false
		}
		return p.ok
	}

	var bindings []*binding
	if !p.collectFromList(s.FromClause, &bindings) {
		return false
	}
	r := p.installScope(s, bindings, parent)
	if !p.ok {
		return false
	}
	if !p.planFromList(s.FromClause, r, nil) {
		return false
	}
	return p.planSelectExprs(s, r)
}

func (p *planner) planSelectExprs(s *pgparse.SelectStmt, r *resolver) bool {
	if !p.ok {
		return false
	}
	lists := [][]*pgparse.Node{
		s.DistinctClause,
		s.TargetList,
		s.GroupClause,
		s.WindowClause,
		s.ValuesLists,
		s.SortClause,
	}
	for _, list := range lists {
		if !p.planExprList(list, r) {
			return false
		}
	}
	for _, n := range []*pgparse.Node{s.WhereClause, s.HavingClause, s.LimitOffset, s.LimitCount} {
		if !p.planExprNode(n, r) {
			return false
		}
	}
	return p.ok
}

func (p *planner) planUpdateStmt(u *pgparse.UpdateStmt, parent *resolver) bool {
	if !p.ok {
		return false
	}
	if u == nil {
		return true
	}
	if p.planned(u) {
		return true
	}
	if !p.planWithClause(u.WithClause, parent) {
		return false
	}
	var bindings []*binding
	if u.Relation != nil {
		b := newRangeVarBinding(u.Relation)
		if b == nil {
			return p.fail()
		}
		bindings = append(bindings, b)
	}
	if !p.collectFromList(u.FromClause, &bindings) {
		return false
	}
	r := p.installScope(u, bindings, parent)
	if !p.ok {
		return false
	}
	var preceding []*binding
	if len(bindings) > 0 && u.Relation != nil {
		preceding = append(preceding, bindings[0])
	}
	if !p.planFromList(u.FromClause, r, preceding) {
		return false
	}
	if !p.planExprList(u.TargetList, r) {
		return false
	}
	if !p.planExprNode(u.WhereClause, r) {
		return false
	}
	return p.planExprList(u.ReturningList, r)
}

func (p *planner) planDeleteStmt(d *pgparse.DeleteStmt, parent *resolver) bool {
	if !p.ok {
		return false
	}
	if d == nil {
		return true
	}
	if p.planned(d) {
		return true
	}
	if !p.planWithClause(d.WithClause, parent) {
		return false
	}
	var bindings []*binding
	if d.Relation != nil {
		b := newRangeVarBinding(d.Relation)
		if b == nil {
			return p.fail()
		}
		bindings = append(bindings, b)
	}
	if !p.collectFromList(d.UsingClause, &bindings) {
		return false
	}
	r := p.installScope(d, bindings, parent)
	if !p.ok {
		return false
	}
	var preceding []*binding
	if len(bindings) > 0 && d.Relation != nil {
		preceding = append(preceding, bindings[0])
	}
	if !p.planFromList(d.UsingClause, r, preceding) {
		return false
	}
	if !p.planExprNode(d.WhereClause, r) {
		return false
	}
	return p.planExprList(d.ReturningList, r)
}

func (p *planner) planInsertStmt(i *pgparse.InsertStmt, parent *resolver) bool {
	if !p.ok {
		return false
	}
	if i == nil {
		return true
	}
	if p.planned(i) {
		return true
	}
	if !p.planWithClause(i.WithClause, parent) {
		return false
	}
	var bindings []*binding
	if i.Relation != nil {
		b := newRangeVarBinding(i.Relation)
		if b == nil {
			return p.fail()
		}
		bindings = append(bindings, b)
	}
	r := p.installScope(i, bindings, parent)
	if !p.ok {
		return false
	}
	if i.SelectStmt != nil && !p.planStatement(i.SelectStmt, parent) {
		return false
	}
	if oc := i.OnConflictClause; oc != nil {
		if oc.Infer != nil {
			if !p.planExprList(oc.Infer.IndexElems, r) {
				return false
			}
			if !p.planExprNode(oc.Infer.WhereClause, r) {
				return false
			}
		}
		if !p.planExprList(oc.TargetList, r) {
			return false
		}
		if !p.planExprNode(oc.WhereClause, r) {
			return false
		}
	}
	return p.planExprList(i.ReturningList, r)
}

func (p *planner) planMergeStmt(m *pgparse.MergeStmt, parent *resolver) bool {
	if !p.ok {
		return false
	}
	if m == nil {
		return true
	}
	if p.planned(m) {
		return true
	}
	if !p.planWithClause(m.WithClause, parent) {
		return false
	}
	var bindings []*binding
	if m.Relation != nil {
		b := newRangeVarBinding(m.Relation)
		if b == nil {
			return p.fail()
		}
		bindings = append(bindings, b)
	}
	if m.SourceRelation != nil {
		if !p.collectFromItem(m.SourceRelation, &bindings) {
			return false
		}
	}
	r := p.installScope(m, bindings, parent)
	if !p.ok {
		return false
	}
	var preceding []*binding
	if len(bindings) > 0 && m.Relation != nil {
		preceding = append(preceding, bindings[0])
	}
	if m.SourceRelation != nil {
		if !p.planFromItem(m.SourceRelation, r, &preceding) {
			return false
		}
	}
	if !p.planExprNode(m.JoinCondition, r) {
		return false
	}
	for _, n := range m.MergeWhenClauses {
		if n == nil {
			return p.fail()
		}
		c, ok := n.Node.(*pgparse.Node_MergeWhenClause)
		if !ok || c.MergeWhenClause == nil {
			return p.fail()
		}
		if !p.planExprNode(c.MergeWhenClause.Condition, r) {
			return false
		}
		if !p.planExprList(c.MergeWhenClause.TargetList, r) {
			return false
		}
		if !p.planExprList(c.MergeWhenClause.Values, r) {
			return false
		}
	}
	return p.planExprList(m.ReturningList, r)
}

func (p *planner) collectFromList(items []*pgparse.Node, out *[]*binding) bool {
	if !p.ok {
		return false
	}
	for _, n := range items {
		if !p.collectFromItem(n, out) {
			return false
		}
	}
	return p.ok
}

func (p *planner) collectFromItem(n *pgparse.Node, out *[]*binding) bool {
	if !p.ok {
		return false
	}
	if n == nil {
		return p.fail()
	}
	switch v := n.Node.(type) {
	case *pgparse.Node_RangeVar:
		b := newRangeVarBinding(v.RangeVar)
		if b == nil {
			return p.fail()
		}
		*out = append(*out, b)
		p.fromBindings[v.RangeVar] = []*binding{b}
	case *pgparse.Node_RangeSubselect:
		rs := v.RangeSubselect
		if rs == nil || rs.Subquery == nil {
			return p.fail()
		}
		b := newSubselectBinding(rs)
		if b == nil {
			return p.fail()
		}
		*out = append(*out, b)
		p.fromBindings[rs] = []*binding{b}
	case *pgparse.Node_RangeFunction:
		rf := v.RangeFunction
		if rf == nil || len(rf.Functions) == 0 {
			return p.fail()
		}
		b := newFunctionBinding(rf)
		if b == nil {
			return p.fail()
		}
		*out = append(*out, b)
		p.fromBindings[rf] = []*binding{b}
	case *pgparse.Node_RangeTableSample:
		ts := v.RangeTableSample
		if ts == nil || ts.Relation == nil {
			return p.fail()
		}
		before := len(*out)
		if !p.collectFromItem(ts.Relation, out) {
			return false
		}
		if len(*out) != before+1 {
			return p.fail()
		}
	case *pgparse.Node_JoinExpr:
		j := v.JoinExpr
		if j == nil || j.Alias != nil || j.JoinUsingAlias != nil {
			return p.fail()
		}
		if !p.collectFromItem(j.Larg, out) || !p.collectFromItem(j.Rarg, out) {
			return false
		}
	default:
		return p.fail()
	}
	return p.ok
}

func newRangeVarBinding(rv *pgparse.RangeVar) *binding {
	if rv == nil || rv.Relname == "" {
		return nil
	}
	b := &binding{relname: rv.Relname, rangeVar: rv}
	if rv.Alias != nil {
		if rv.Alias.Aliasname == "" {
			return nil
		}
		b.origName = rv.Alias.Aliasname
		b.hasColnames = len(rv.Alias.Colnames) > 0
	} else {
		b.origName = rv.Relname
	}
	return b
}

func newSubselectBinding(rs *pgparse.RangeSubselect) *binding {
	if rs == nil {
		return nil
	}
	b := &binding{subselect: rs}
	if rs.Alias != nil {
		if rs.Alias.Aliasname == "" {
			return nil
		}
		b.origName = rs.Alias.Aliasname
		b.hasColnames = len(rs.Alias.Colnames) > 0
	}
	return b
}

func newFunctionBinding(rf *pgparse.RangeFunction) *binding {
	if rf == nil {
		return nil
	}
	if rf.Alias != nil {
		if rf.Alias.Aliasname == "" {
			return nil
		}
		if len(rf.Alias.Colnames) > 0 {
			return &binding{
				origName:    rf.Alias.Aliasname,
				hasColnames: true,
				function:    rf,
			}
		}
		// A function alias without Colnames can rename the function's output
		// columns, so its spelling is semantic; keep it fixed.
		return &binding{
			origName:  rf.Alias.Aliasname,
			canonical: rf.Alias.Aliasname,
			fixed:     true,
			function:  rf,
		}
	}
	name := functionTableName(rf)
	if name == "" {
		return nil
	}
	return &binding{origName: name, canonical: name, fixed: true, function: rf}
}

func functionTableName(rf *pgparse.RangeFunction) string {
	if rf == nil {
		return ""
	}
	for _, item := range rf.Functions {
		if item == nil {
			continue
		}
		list, ok := item.Node.(*pgparse.Node_List)
		if !ok || list.List == nil {
			continue
		}
		for _, part := range list.List.Items {
			if part == nil {
				continue
			}
			fcNode, ok := part.Node.(*pgparse.Node_FuncCall)
			if !ok || fcNode.FuncCall == nil || len(fcNode.FuncCall.Funcname) == 0 {
				continue
			}
			last := fcNode.FuncCall.Funcname[len(fcNode.FuncCall.Funcname)-1]
			if s, ok := last.Node.(*pgparse.Node_String_); ok && s.String_ != nil {
				return s.String_.Sval
			}
		}
	}
	return ""
}

func (p *planner) installScope(scopePtr any, bindings []*binding, parent *resolver) *resolver {
	p.assignCanonicalNames(bindings, parent)
	if !p.ok {
		return nil
	}
	r := &resolver{
		parent:   parent,
		bindings: map[string][]*binding{},
	}
	for _, b := range bindings {
		if b.origName != "" {
			r.bindings[b.origName] = append(r.bindings[b.origName], b)
		}
		p.applies = append(p.applies, func() { applyBinding(b) })
	}
	p.resolvers[scopePtr] = r
	return r
}

func (p *planner) assignCanonicalNames(bindings []*binding, parent *resolver) {
	reserved := map[string]bool{}
	for cur := parent; cur != nil; cur = cur.parent {
		for _, bs := range cur.bindings {
			for _, b := range bs {
				if b.canonical != "" {
					reserved[b.canonical] = true
				}
			}
		}
	}
	currentRelnames := map[string]int{}
	used := map[string]bool{}
	for _, b := range bindings {
		if b.relname != "" {
			currentRelnames[b.relname]++
		}
	}
	for _, b := range bindings {
		if !b.fixed && b.origName != "" && p.bareNames[b.origName] {
			b.fixed = true
			b.canonical = b.origName
		}
		if !b.fixed {
			continue
		}
		if b.canonical == "" || reserved[b.canonical] || used[b.canonical] {
			p.fail()
			return
		}
		used[b.canonical] = true
	}
	next := 1
	synthetic := func() string {
		for {
			name := fmt.Sprintf("t%d", next)
			next++
			if used[name] || reserved[name] || currentRelnames[name] > 0 {
				continue
			}
			return name
		}
	}
	for _, b := range bindings {
		if b.fixed {
			continue
		}
		q := ""
		if b.rangeVar != nil && b.rangeVar.Relname != "" {
			rn := b.rangeVar.Relname
			if currentRelnames[rn] == 1 && !used[rn] && !reserved[rn] {
				q = rn
			}
		}
		if q == "" {
			q = synthetic()
		}
		b.canonical = q
		used[q] = true
	}
}

func applyBinding(b *binding) {
	q := b.canonical
	if q == "" {
		return
	}
	switch {
	case b.rangeVar != nil:
		rv := b.rangeVar
		if rv.Alias != nil && len(rv.Alias.Colnames) > 0 {
			rv.Alias.Aliasname = q
			return
		}
		if q == rv.Relname {
			rv.Alias = nil
			return
		}
		if rv.Alias != nil {
			rv.Alias.Aliasname = q
		} else {
			rv.Alias = &pgparse.Alias{Aliasname: q}
		}
	case b.subselect != nil:
		if b.subselect.Alias != nil {
			b.subselect.Alias.Aliasname = q
		} else {
			b.subselect.Alias = &pgparse.Alias{Aliasname: q}
		}
	case b.function != nil:
		if b.hasColnames && b.function.Alias != nil {
			b.function.Alias.Aliasname = q
		}
	}
}

func (p *planner) planFromList(items []*pgparse.Node, r *resolver, initial []*binding) bool {
	if !p.ok {
		return false
	}
	preceding := append([]*binding(nil), initial...)
	for _, n := range items {
		if !p.planFromItem(n, r, &preceding) {
			return false
		}
	}
	return p.ok
}

func (p *planner) planFromItem(n *pgparse.Node, r *resolver, preceding *[]*binding) bool {
	if !p.ok {
		return false
	}
	if n == nil {
		return p.fail()
	}
	switch v := n.Node.(type) {
	case *pgparse.Node_RangeVar:
		bs := p.fromBindings[v.RangeVar]
		if len(bs) == 0 {
			return p.fail()
		}
		*preceding = append(*preceding, bs...)
		return true
	case *pgparse.Node_RangeSubselect:
		rs := v.RangeSubselect
		bs := p.fromBindings[rs]
		if len(bs) == 0 {
			return p.fail()
		}
		parent := r.parent
		if rs.Lateral {
			parent = snapshotResolver(r, *preceding)
		}
		if !p.planStatement(rs.Subquery, parent) {
			return false
		}
		*preceding = append(*preceding, bs...)
		return true
	case *pgparse.Node_RangeFunction:
		rf := v.RangeFunction
		bs := p.fromBindings[rf]
		if len(bs) == 0 {
			return p.fail()
		}
		fnResolver := snapshotResolver(r, *preceding)
		p.overrides[rf] = fnResolver
		for _, fn := range rf.Functions {
			if !p.planExprNode(fn, fnResolver) {
				return false
			}
		}
		*preceding = append(*preceding, bs...)
		return true
	case *pgparse.Node_RangeTableSample:
		ts := v.RangeTableSample
		tsResolver := snapshotResolver(r, *preceding)
		p.overrides[ts] = tsResolver
		for _, fn := range ts.Method {
			if !p.planExprNode(fn, tsResolver) {
				return false
			}
		}
		for _, a := range ts.Args {
			if !p.planExprNode(a, tsResolver) {
				return false
			}
		}
		if !p.planExprNode(ts.Repeatable, tsResolver) {
			return false
		}
		return p.planFromItem(ts.Relation, r, preceding)
	case *pgparse.Node_JoinExpr:
		j := v.JoinExpr
		if j == nil || j.Alias != nil || j.JoinUsingAlias != nil {
			return p.fail()
		}
		if !p.planFromItem(j.Larg, r, preceding) {
			return false
		}
		if !p.planFromItem(j.Rarg, r, preceding) {
			return false
		}
		return p.planExprNode(j.Quals, r)
	default:
		return p.fail()
	}
}

func snapshotResolver(r *resolver, bindings []*binding) *resolver {
	snap := &resolver{
		parent:   r.parent,
		bindings: map[string][]*binding{},
	}
	for _, b := range bindings {
		if b.origName != "" {
			snap.bindings[b.origName] = append(snap.bindings[b.origName], b)
		}
	}
	return snap
}

func (p *planner) planExprList(items []*pgparse.Node, r *resolver) bool {
	if !p.ok {
		return false
	}
	for _, n := range items {
		if !p.planExprNode(n, r) {
			return false
		}
	}
	return p.ok
}

func (p *planner) planExprNode(n *pgparse.Node, r *resolver) bool {
	if !p.ok {
		return false
	}
	if n == nil {
		return true
	}
	p.planExprMessage(n.ProtoReflect(), r)
	return p.ok
}

func (p *planner) planExprMessage(m protoreflect.Message, r *resolver) {
	if !p.ok || !m.IsValid() {
		return
	}
	switch msg := m.Interface().(type) {
	case *pgparse.SelectStmt:
		p.planSelectStmt(msg, r)
		return
	case *pgparse.InsertStmt:
		p.planInsertStmt(msg, r)
		return
	case *pgparse.UpdateStmt:
		p.planUpdateStmt(msg, r)
		return
	case *pgparse.DeleteStmt:
		p.planDeleteStmt(msg, r)
		return
	case *pgparse.MergeStmt:
		p.planMergeStmt(msg, r)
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
				p.planExprMessage(l.Get(j).Message(), r)
			}
			continue
		}
		if m.Has(fd) {
			p.planExprMessage(m.Get(fd).Message(), r)
		}
	}
}

func (r *resolver) lookup(name string) (*binding, lookupStatus) {
	for cur := r; cur != nil; cur = cur.parent {
		if bs, ok := cur.bindings[name]; ok {
			switch len(bs) {
			case 0:
				return nil, lookupNotFound
			case 1:
				return bs[0], lookupFound
			default:
				return nil, lookupAmbiguous
			}
		}
	}
	return nil, lookupNotFound
}

func (r *resolver) lookupOwn(name string) (*binding, lookupStatus) {
	if r == nil {
		return nil, lookupNotFound
	}
	bs, ok := r.bindings[name]
	if !ok {
		return nil, lookupNotFound
	}
	switch len(bs) {
	case 0:
		return nil, lookupNotFound
	case 1:
		return bs[0], lookupFound
	default:
		return nil, lookupAmbiguous
	}
}

func (rw *rewriter) walkMessage(m protoreflect.Message) {
	if !m.IsValid() {
		return
	}
	switch msg := m.Interface().(type) {
	case *pgparse.SelectStmt:
		r, ok := rw.pl.resolvers[msg]
		if !ok {
			return
		}
		rw.walkScopeFields(m, r)
		return
	case *pgparse.UpdateStmt:
		r, ok := rw.pl.resolvers[msg]
		if !ok {
			return
		}
		rw.walkScopeFields(m, r)
		return
	case *pgparse.DeleteStmt:
		r, ok := rw.pl.resolvers[msg]
		if !ok {
			return
		}
		rw.walkScopeFields(m, r)
		return
	case *pgparse.InsertStmt:
		r, ok := rw.pl.resolvers[msg]
		if !ok {
			return
		}
		rw.walkScopeFields(m, r)
		return
	case *pgparse.MergeStmt:
		r, ok := rw.pl.resolvers[msg]
		if !ok {
			return
		}
		rw.walkScopeFields(m, r)
		return
	case *pgparse.RangeFunction:
		if r, ok := rw.pl.overrides[msg]; ok {
			old := rw.current
			rw.current = r
			rw.walkFields(m)
			rw.current = old
			return
		}
	case *pgparse.RangeTableSample:
		if r, ok := rw.pl.overrides[msg]; ok {
			old := rw.current
			rw.current = r
			rw.walkFields(m)
			rw.current = old
			return
		}
	case *pgparse.ColumnRef:
		rw.rewriteColumnRef(msg)
		return
	case *pgparse.LockingClause:
		rw.rewriteLockingClause(msg)
		return
	}
	rw.walkFields(m)
}

func (rw *rewriter) walkScopeFields(m protoreflect.Message, r *resolver) {
	oldResolver := rw.current
	rw.current = r
	rw.walkFields(m)
	rw.current = oldResolver
}

func (rw *rewriter) walkFields(m protoreflect.Message) {
	fields := m.Descriptor().Fields()
	for i := 0; i < fields.Len(); i++ {
		fd := fields.Get(i)
		if fd.Kind() != protoreflect.MessageKind && fd.Kind() != protoreflect.GroupKind {
			continue
		}
		if fd.IsList() {
			l := m.Get(fd).List()
			for j := 0; j < l.Len(); j++ {
				rw.walkMessage(l.Get(j).Message())
			}
		} else if m.Has(fd) {
			rw.walkMessage(m.Get(fd).Message())
		}
	}
}

func (rw *rewriter) rewriteColumnRef(cr *pgparse.ColumnRef) {
	if rw.current == nil || cr == nil || len(cr.Fields) == 0 {
		return
	}
	s, ok := cr.Fields[0].Node.(*pgparse.Node_String_)
	if !ok || s.String_ == nil {
		return
	}
	name := s.String_.Sval
	if len(cr.Fields) <= 2 {
		if b, st := rw.current.lookup(name); st == lookupFound {
			s.String_.Sval = b.canonical
		}
	}
}

func (rw *rewriter) rewriteLockingClause(lc *pgparse.LockingClause) {
	if rw.current == nil || lc == nil {
		return
	}
	for _, n := range lc.LockedRels {
		if n == nil {
			continue
		}
		rvNode, ok := n.Node.(*pgparse.Node_RangeVar)
		if !ok || rvNode.RangeVar == nil {
			continue
		}
		rv := rvNode.RangeVar
		if rv.Schemaname != "" {
			continue
		}
		if b, st := rw.current.lookupOwn(rv.Relname); st == lookupFound {
			rv.Relname = b.canonical
			rv.Alias = nil
		}
	}
}

func stringNode(s string) *pgparse.Node {
	return &pgparse.Node{Node: &pgparse.Node_String_{String_: &pgparse.String{Sval: s}}}
}
