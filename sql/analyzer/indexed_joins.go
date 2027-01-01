// Copyright 2020-2021 Dolthub, Inc.
//
// Licensed under the Apache License, Version 2.0 (the "License");
// you may not use this file except in compliance with the License.
// You may obtain a copy of the License at
//
//     http://www.apache.org/licenses/LICENSE-2.0
//
// Unless required by applicable law or agreed to in writing, software
// distributed under the License is distributed on an "AS IS" BASIS,
// WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
// See the License for the specific language governing permissions and
// limitations under the License.

package analyzer

import (
	"errors"
	"fmt"
	"slices"
	"strings"

	"github.com/dolthub/go-mysql-server/sql/sets"

	"github.com/dolthub/go-mysql-server/sql"
	"github.com/dolthub/go-mysql-server/sql/expression"
	"github.com/dolthub/go-mysql-server/sql/memo"
	"github.com/dolthub/go-mysql-server/sql/plan"
	"github.com/dolthub/go-mysql-server/sql/transform"
	"github.com/dolthub/go-mysql-server/sql/types"
)

// optimizeJoins finds an optimal table ordering and access plan
// for the tables in the query.
func optimizeJoins(ctx *sql.Context, a *Analyzer, n sql.Node, scope *plan.Scope, sel RuleSelector, qFlags *sql.QueryFlags) (sql.Node, transform.TreeIdentity, error) {
	span, ctx := ctx.Span("construct_join_plan")
	defer span.End()

	if !n.Resolved() {
		return n, transform.SameTree, nil
	}

	if plan.IsNoRowNode(n) {
		return n, transform.SameTree, nil
	}

	_, isUpdate := n.(*plan.Update)

	ret, same, err := inOrderReplanJoin(ctx, a, scope, nil, n, isUpdate, qFlags)
	if err != nil {
		return n, transform.SameTree, err
	}
	if same {
		// try index plans only
		return costedIndexScans(ctx, a, n, qFlags)
	}
	return ret, transform.NewTree, nil
}

// inOrderReplanJoin replans the first join node found
func inOrderReplanJoin(ctx *sql.Context, a *Analyzer, scope *plan.Scope, sch sql.Schema, n sql.Node, isUpdate bool, qFlags *sql.QueryFlags) (sql.Node, transform.TreeIdentity, error) {
	if sql.IsOpaque(n) {
		return n, transform.SameTree, nil
	}
	children := n.Children()
	var newChildren []sql.Node
	allSame := transform.SameTree
	j, ok := n.(*plan.JoinNode)
	if !ok {
		for i := range children {
			newChild, same, err := inOrderReplanJoin(ctx, a, scope, sch, children[i], isUpdate, qFlags)
			if err != nil {
				return n, transform.SameTree, err
			}
			if !same {
				if len(newChildren) == 0 {
					newChildren = make([]sql.Node, len(children))
					copy(newChildren, children)
				}
				newChildren[i] = newChild
				allSame = transform.NewTree
			}
		}
		if allSame {
			return n, transform.SameTree, nil
		}
		ret, err := n.WithChildren(ctx, newChildren...)
		if err != nil {
			return nil, transform.SameTree, nil
		}
		return ret, transform.NewTree, err
	}

	scope.SetJoin(true)
	scope.SetLateralJoin(j.Op.IsLateral())
	ret, err := replanJoin(ctx, j, a, scope, qFlags)
	if err != nil {
		if sql.ErrTooManyTables.Is(err) {
			// wrapping would hide the error kind from CastSQLError
			return nil, transform.SameTree, err
		}
		return nil, transform.SameTree, fmt.Errorf("failed to replan join: %w", err)
	}
	if isUpdate {
		// we pass schema separately because individual nodes do not capture
		// left join nullability
		ret = plan.NewProject(ctx, recSchemaToGetFields(ctx, n, n.Schema(ctx)), ret)
	}
	return ret, transform.NewTree, nil

}

// recSchemaToGetFields creates a set of projection get fields for a node
// considering column ids and left join nullability.
func recSchemaToGetFields(ctx *sql.Context, n sql.Node, sch sql.Schema) []sql.Expression {
	if len(n.Schema(ctx)) != len(sch) {
		// Projector nodes can return more or fewer columns than child.
		// In this case we will return the subset of get fields with column
		// ids from the child. This does not matter currently for the context
		// this function is used.
		// todo: all projector node columns should have column ids
		sch = n.Schema(ctx)
	}
	switch n := n.(type) {
	case *plan.JoinNode:
		switch {
		case n.Op.IsPartial():
			return recSchemaToGetFields(ctx, n.Left(), sch[:len(n.Schema(ctx))])
		default:
			l := recSchemaToGetFields(ctx, n.Left(), sch[:len(n.Left().Schema(ctx))])
			r := recSchemaToGetFields(ctx, n.Right(), sch[len(n.Left().Schema(ctx)):])
			return append(l, r...)
		}
	case plan.TableIdNode:
		return expression.SchemaToGetFields(sch, n.Columns())
	default:
		if plan.IsUnary(n) {
			return recSchemaToGetFields(ctx, n.Children()[0], sch)
		}
		return nil
	}
}

func replanJoin(ctx *sql.Context, n *plan.JoinNode, a *Analyzer, scope *plan.Scope, qFlags *sql.QueryFlags) (ret sql.Node, err error) {
	m := memo.NewMemo(ctx, a.Catalog, scope, a.Coster, qFlags)
	m.Debug = a.Debug
	m.EnableTrace(a.Trace)

	defer func() {
		if r := recover(); r != nil {
			switch r := r.(type) {
			case memo.MemoErr:
				err = r.Err
				if errors.Is(err, memo.ErrUnsupportedReorderNode) || errors.Is(err, memo.ErrTooManyGroups) {
					err = nil
					ret = n
				}
			default:
				panic(r)
			}
		}
	}()

	j := memo.NewJoinOrderBuilder(m)
	j.ReorderJoin(ctx, n)

	qFlags.Set(sql.QFlagInnerJoin)

	hints := m.SessionHints(ctx)
	hints = append(hints, memo.ExtractJoinHint(n)...)

	err = addIndexScans(ctx, m, a.Catalog)
	if err != nil {
		return nil, err
	}

	err = convertSemiToInnerJoin(ctx, m)
	if err != nil {
		return nil, err
	}

	// TODO: updateJoinIter is not able to handle left joins wrapped in project nodes, which is what an antijoin gets
	//  converted to. https://github.com/dolthub/dolt/issues/10614
	if !qFlags.IsSet(sql.QFlagUpdate) {
		err = convertAntiToLeftJoin(ctx, m)
		if err != nil {
			return nil, err
		}
	}

	err = addRightSemiJoins(ctx, m, a.Catalog)
	if err != nil {
		return nil, err
	}

	err = addLookupJoins(ctx, m, a.Catalog)
	if err != nil {
		return nil, err
	}

	if !mergeJoinsDisabled(hints) {
		err = addMergeJoins(ctx, m)
		if err != nil {
			return nil, err
		}
	} else {
		m.Tracer.Log("Skipping merge joins (disabled by hints)")
	}

	m.CardMemoGroups(ctx, m.Root())

	err = addCrossHashJoins(ctx, m)
	if err != nil {
		return nil, err
	}

	err = addHashJoins(ctx, m)
	if err != nil {
		return nil, err
	}

	err = addRangeHeapJoin(ctx, m)
	if err != nil {
		return nil, err
	}

	// Once we've enumerated all expression groups, we can apply hints. This must be done after expression
	// groups have been identified, so that the applied hints use the correct metadata.
	for _, h := range hints {
		m.Tracer.Log("Applying hint: %s", h.Typ)
		m.ApplyHint(h)
	}

	if m.Tracer.TraceEnabled {
		m.Tracer.Log("Starting cost-based optimization for groups %s", m)
	}

	err = m.OptimizeRoot(ctx)
	if err != nil {
		return nil, err
	}

	m.LogCostDebugString()

	if a.Verbose && a.Debug {
		a.Log("%s", m.String())
	}
	if scope != nil {
		scope.JoinTrees = append(scope.JoinTrees, m.String())
	}

	m.LogBestPlanDebugString()

	return m.BestRootPlan(ctx)
}

// mergeJoinsDisabled returns true if merge joins have been disabled in the specified |hints|.
func mergeJoinsDisabled(hints []memo.Hint) bool {
	for _, hint := range hints {
		if hint.Typ == memo.HintTypeNoMergeJoin {
			return true
		}
	}
	return false
}

// addLookupJoins prefixes memo join group expressions with indexed join
// alternatives to join plans added by joinOrderBuilder. We can assume that a
// join with a non-nil join filter is not degenerate, and we can apply indexed
// joins for any join plan where the right child is i) an indexable relation,
// ii) with an index that matches a prefix of the indexable relation's free
// attributes in the join filter. Costing is responsible for choosing the most
// appropriate execution plan among options added to an expression group.
func addLookupJoins(ctx *sql.Context, m *memo.Memo, cat sql.Catalog) error {
	m.Tracer.PushDebugContext("addLookupJoins")
	defer m.Tracer.PopDebugContext()

	return memo.DfsRel(ctx, m.Root(), func(ctx *sql.Context, e memo.RelExpr) error {
		m.Tracer.PushDebugContextFmt("%+v", e)
		defer m.Tracer.PopDebugContext()

		var right *memo.ExprGroup
		var join *memo.JoinBase

		// ANTI_JOIN is not a valid lookup acceptor. We need to tell the
		// difference between when the RHS relation is non-empty (return no
		// rows), vs there are no lookup matches (return rows).
		switch e := e.(type) {
		case *memo.InnerJoin:
			right = e.Right
			join = e.JoinBase
		case *memo.LeftJoin:
			right = e.Right
			join = e.JoinBase
		// TODO fullouterjoin
		case *memo.SemiJoin:
			right = e.Right
			join = e.JoinBase
		default:
			return nil
		}

		if len(join.Filter) == 0 {
			m.Tracer.Log("Skipping lookup join for %T - no filters", e)
			return nil
		}

		// Same reason the ANTI_JOIN above is not a valid lookup acceptor: a
		// null-rejecting join has to observe the comparisons that evaluate to
		// NULL, and a lookup only returns rows whose key matches.
		if join.DropsNullRejection {
			m.Tracer.Log("Skipping lookup join for %T - join rejects null comparisons", e)
			return nil
		}

		tableId, indexes, extraFilters := lookupCandidates(right.First, false)
		m.Tracer.Log("Found %d index candidates for lookup join", len(indexes))

		var rt sql.TableNode
		var aliasName string
		switch n := right.RelProps.TableIdNodes()[0].(type) {
		case sql.TableNode:
			rt = n
		case *plan.TableAlias:
			var ok bool
			rt, ok = n.Child.(sql.TableNode)
			if !ok {
				m.Tracer.Log("Skipping lookup join - table alias child is not TableNode")
				return nil
			}
			aliasName = n.Name()
		default:
			m.Tracer.Log("Skipping lookup join - unsupported table node type: %T", n)
			return nil
		}

		// A partial index only holds the rows that satisfy its predicate, so a lookup through one finds every match
		// only if a row cannot match without satisfying the predicate. The conditions every matching row passes are
		// the join condition and the filters on the lookup table.
		lookupFilters := slices.Concat(join.Filter, extraFilters)

		columnIdToIndexedExprMap := buildColumnIdToIndexedExprMap(ctx, cat, rt, indexes)
		// TODO: select the OR expression with the best index coverage.
		var or *expression.Or
		for _, f := range join.Filter {
			if o, ok := f.(*expression.Or); ok {
				or = o
				break
			}
		}
		if or != nil {
			// Special case disjoint filter. The execution plan will perform an index
			// lookup for each predicate leaf in the OR tree.
			// TODO: memoize equality expressions, index lookup, concat so that we
			// can consider multiple index options. Otherwise the search space blows
			// up.
			conds := expression.SplitDisjunction(or)
			var concat []*memo.IndexScan
			for _, on := range conds {
				filters := expression.SplitConjunction(ctx, on)
				for _, idx := range indexes {
					// A row found by the lookup for this branch also passes the conjuncts of the branch.
					if !canUsePartialIndex(idx.SqlIdx(), slices.Concat(filters, lookupFilters)) {
						continue
					}
					// TODO: Investigate why matched filters are not being removed from join conditions and filter nodes
					//  https://github.com/dolthub/dolt/issues/11231
					keyExprs, _, nullmask, matchesBranch := keyExprsForIndex(ctx, tableId, idx.Cols(), filters, extraFilters, columnIdToIndexedExprMap)
					if keyExprs != nil && matchesBranch {
						ita, err := plan.NewIndexedAccessForTableNode(ctx, rt, plan.NewLookupBuilder(ctx, idx.SqlIdx(), keyExprs, nullmask))
						if err != nil {
							return err
						}
						lookup := &memo.IndexScan{
							Table: ita,
							Index: idx,
							Alias: aliasName,
						}
						concat = append(concat, lookup)
						break
					}
				}
			}
			if len(concat) != len(conds) {
				return nil
			}
			joinFilters := append(join.Filter, extraFilters...)
			m.MemoizeConcatLookupJoin(ctx, e.Group(), join.Left, join.Right, join.Op, joinFilters, concat)
			return nil
		}

		for _, idx := range indexes {
			if !canUsePartialIndex(idx.SqlIdx(), lookupFilters) {
				m.Tracer.Log("Index %s: partial index predicate is not among the join and table filters", idx.SqlIdx().ID())
				continue
			}
			keyExprs, matchedFilters, nullmask, _ := keyExprsForIndex(ctx, tableId, idx.Cols(), join.Filter, extraFilters, columnIdToIndexedExprMap)
			if keyExprs == nil {
				m.Tracer.Log("Index %s: no matching key expressions found", idx.SqlIdx().ID())
				continue
			}
			m.Tracer.Log("Index %s: found %d key expressions, %d matched filters", idx.SqlIdx().ID(), len(keyExprs), len(matchedFilters))

			ita, err := plan.NewIndexedAccessForTableNode(ctx, rt, plan.NewLookupBuilder(ctx, idx.SqlIdx(), keyExprs, nullmask))
			if err != nil {
				m.Tracer.Log("Index %s: failed to create indexed table access: %v", idx.SqlIdx().ID(), err)
				return err
			}
			lookup := &memo.IndexScan{
				Table: ita,
				Alias: aliasName,
				Index: idx,
			}

			// TODO: Also remove matched filters from "extraFilters" (filter expressions found in right-side filter
			//  nodes) https://github.com/dolthub/dolt/issues/11231
			var filters []sql.Expression
			for _, filter := range join.Filter {
				found := false
				for _, matchedFilter := range matchedFilters {
					if filter == matchedFilter {
						found = true
						break
					}
				}
				if !found {
					filters = append(filters, filter)
				}
			}

			m.Tracer.Log("Adding lookup join with index %s, %d remaining filters", idx.SqlIdx().ID(), len(filters))
			m.MemoizeLookupJoin(ctx, e.Group(), join.Left, join.Right, join.Op, filters, lookup)
		}
		return nil
	})
}

// keyExprsForIndex maps [sql.Expression] filter conditions onto index
// columns to produce lookup keys, returning nil if no columns match.
// It returns lookup keys, matched filter expressions, a nullmask, and
// whether any primary filter matched.
//
// Index columns match against primary |filters| first, falling back
// to secondary |extraFilters| to satisfy leading columns in
// multi-column indexes. The returned matchesFilters boolean reports
// whether the index matched at least one condition in |filters|,
// allowing callers to reject indexes matched solely through
// |extraFilters|.
func keyExprsForIndex(
	ctx *sql.Context,
	tableId sql.TableId,
	idxExprs []sql.ColumnId,
	filters []sql.Expression,
	extraFilters []sql.Expression,
	columnIdToIndexedExprMap map[sql.ColumnId]indexedExprEntry) (keyExprs, matchedFilters []sql.Expression, nullmask []bool, matchesFilters bool) {
	for _, col := range idxExprs {
		key, filter, nullable := keyForExpr(ctx, col, tableId, filters, columnIdToIndexedExprMap)
		if key != nil {
			matchesFilters = true
		} else {
			key, filter, nullable = keyForExpr(ctx, col, tableId, extraFilters, columnIdToIndexedExprMap)
		}
		if key == nil {
			break
		}
		keyExprs = append(keyExprs, key)
		matchedFilters = append(matchedFilters, filter)
		nullmask = append(nullmask, nullable)
	}
	if len(keyExprs) == 0 {
		return nil, nil, nil, false
	}
	return keyExprs, matchedFilters, nullmask, matchesFilters
}

// keyForExpr returns an equivalence or constant value to satisfy the
// lookup index expression.
func keyForExpr(
	ctx *sql.Context,
	targetCol sql.ColumnId,
	tableId sql.TableId,
	filters []sql.Expression,
	colIdToIdxExpr map[sql.ColumnId]indexedExprEntry) (sql.Expression, sql.Expression, bool) {
	for _, f := range filters {
		var key sql.Expression
		var left sql.Expression
		var right sql.Expression
		var leftKey, rightKey sql.Expression
		var nullable bool
		switch e := f.(type) {
		case sql.IndexComparisonExpression:
			var op sql.IndexScanOp
			var ok bool
			op, left, right, ok = e.IndexScanOperation()
			if !ok || op != sql.IndexScanOpEq {
				continue
			}
			// |left| and |right| may omit type conversions. That is only valid for matching the indexed column: the key
			// must be the value that the filter compares.
			if be, ok := f.(expression.BinaryExpression); ok {
				leftKey, rightKey = be.Left(), be.Right()
			}
		case expression.Equality:
			if !e.RepresentsEquality() {
				continue
			}
			left = e.Left()
			right = e.Right()
		case *expression.NullSafeEquals:
			nullable = true
			left = e.Left()
			right = e.Right()
		default:
			continue
		}
		if leftKey == nil || rightKey == nil {
			leftKey, rightKey = left, right
		}

		if ref, ok := left.(*expression.GetField); ok && ref.Id() == targetCol &&
			sql.IsConvertibleKeyType(left.Type(ctx), rightKey.Type(ctx)) {
			key = rightKey
		} else if ref, ok = right.(*expression.GetField); ok && ref.Id() == targetCol &&
			sql.IsConvertibleKeyType(right.Type(ctx), leftKey.Type(ctx)) {
			key = leftKey
		} else if left != nil && right != nil {
			// Check if targetCol is an indexed functional expression and if
			// either side of the filter matches the generated expression.
			if entry, ok := colIdToIdxExpr[targetCol]; ok {
				if entry.matches(left) {
					key = rightKey
				} else if entry.matches(right) {
					key = leftKey
				}
			}
		}

		if key == nil {
			continue
		}

		if sq, ok := key.(*plan.Subquery); ok && !sq.Correlated().Empty() {
			continue
		}

		// expression key can be arbitrarily complex (or simple), but cannot
		// reference the lookup table
		if !exprRefsTable(ctx, key, tableId) {
			return key, f, nullable
		}
	}
	return nil, nil, false
}

func exprRefsTable(ctx *sql.Context, e sql.Expression, tableId sql.TableId) bool {
	return transform.InspectExpr(ctx, e, func(ctx *sql.Context, e sql.Expression) bool {
		gf, _ := e.(*expression.GetField)
		if gf != nil {
			return gf.TableId() == tableId
		}
		return false
	})
}

// convertSemiToInnerJoin adds inner join alternatives for semi joins.
// The inner join plans can be explored (optimized) further.
// Example: semiJoin(xy ab) => project(xy) -> innerJoin(xy, distinct(ab))
// Ref section 2.1.1 of:
// https://www.researchgate.net/publication/221311318_Cost-Based_Query_Transformation_in_Oracle
// TODO: need more elegant way to extend the number of groups, interner
func convertSemiToInnerJoin(ctx *sql.Context, m *memo.Memo) error {
	m.Tracer.PushDebugContext("convertSemiToInnerJoin")
	defer m.Tracer.PopDebugContext()

	return memo.DfsRel(ctx, m.Root(), func(ctx *sql.Context, e memo.RelExpr) error {
		semi, ok := e.(*memo.SemiJoin)
		if !ok {
			return nil
		}

		projections, ok := leftColumnProjections(ctx, semi.Left)
		if !ok {
			return nil
		}

		projectExpressions, ok := semiJoinRightColumns(semi.Filter, semi.Right.RelProps.OutputTables(), true)
		if !ok {
			return nil
		}
		if len(projectExpressions) == 0 {
			p := expression.NewLiteral(1, types.Int64)
			projectExpressions = append(projectExpressions, p)
		}

		var rightGrp *memo.ExprGroup
		if hasNoDuplicates(ctx, semi.Right) {
			rightGrp = m.MemoizeProject(ctx, nil, semi.Right, projectExpressions)
		} else {
			rightGrp = m.MemoizeDistinctProject(ctx, nil, semi.Right, projectExpressions)
		}

		// join and its commute are a new group
		joinGrp := m.MemoizeInnerJoin(ctx, nil, semi.Left, rightGrp, plan.JoinTypeInner, semi.Filter)
		// TODO: can't commute if right SubqueryAlias references outside scope (OuterScopeVisibility/IsLateral)
		m.MemoizeInnerJoin(ctx, joinGrp, rightGrp, semi.Left, plan.JoinTypeInner, semi.Filter)

		// project belongs to the original group
		m.MemoizeProject(ctx, e.Group(), joinGrp, projections)

		return nil
	})
}

// semiJoinRightColumns returns the columns of |rightTables| used by the semi join |filters|, which the right side of an
// equivalent inner join must be distinct on. Returns false if the filters contain an expression other than equalities,
// boolean logic without Or, arithmetic that does not reference |rightTables|, and literals, or tuples when |tuplesOk| is
// set. A comparison that implements sql.IndexComparisonExpression is checked through the operands it compares on an index.
func semiJoinRightColumns(filters []sql.Expression, rightTables sets.FastIntSet, tuplesOk bool) ([]sql.Expression, bool) {
	var columns []sql.Expression
	var supported func(e sql.Expression) bool
	supported = func(e sql.Expression) bool {
		switch e := e.(type) {
		case *expression.GetField:
			if rightTables.Contains(int(e.TableId())) {
				columns = append(columns, e)
			}
			return true
		case *expression.Literal, *expression.BindVar:
			return true
		case *expression.And, *expression.Equals:
		case *expression.Or:
			// A right row may satisfy more than one branch of an Or, so distinct rows of the projected right columns can
			// still match a single outer row more than once.
			return false
		case *expression.Arithmetic:
			// Distinct rows of the right columns referenced by an arithmetic expression can produce the same value, e.g.
			// x.a + x.b, which would duplicate outer rows.
			if exprRefsTableSet(e, rightTables) {
				return false
			}
		case expression.Tuple:
			if !tuplesOk {
				return false
			}
		default:
			if ic, ok := e.(sql.IndexComparisonExpression); ok {
				if op, left, right, ok := ic.IndexScanOperation(); ok && op == sql.IndexScanOpEq {
					return supported(left) && supported(right)
				}
			}

			if eq, ok := e.(expression.Equality); !ok || !eq.RepresentsEquality() {
				return false
			}
		}

		for _, child := range e.Children() {
			if !supported(child) {
				return false
			}
		}
		return true
	}

	for _, f := range filters {
		if !supported(f) {
			return nil, false
		}
	}

	return columns, true
}

// exprRefsTableSet returns whether |e| references a column of any table in |tables|.
func exprRefsTableSet(e sql.Expression, tables sets.FastIntSet) bool {
	gf, ok := e.(*expression.GetField)
	if ok {
		return tables.Contains(int(gf.TableId()))
	}
	for _, child := range e.Children() {
		if exprRefsTableSet(child, tables) {
			return true
		}
	}
	return false
}

// hasNoDuplicates returns whether |grp| is known to return distinct rows, because it is a Distinct or returns at most one
// row.
func hasNoDuplicates(ctx *sql.Context, grp *memo.ExprGroup) bool {
	if _, ok := grp.First.(*memo.Distinct); ok {
		return true
	}

	return grp.RelProps.FuncDeps(ctx).HasMax1Row()
}

// getFieldForSourceColumn returns a GetField for the column |colId| of |srcNode|.
func getFieldForSourceColumn(ctx *sql.Context, srcNode plan.TableIdNode, colId sql.ColumnId) sql.Expression {
	sch := srcNode.Schema(ctx)
	var node sql.Node = srcNode
	if ta, ok := node.(*plan.TableAlias); ok {
		node = ta.Child
	}
	offset, _ := srcNode.Columns().Ordinal(colId)
	col := sch[offset]
	// The new GetField must use the table name of |srcNode|, not the underlying table, so that references to table aliases
	// resolve correctly.
	return expression.NewGetFieldWithTable(int(colId), int(srcNode.Id()), col.Type, col.DatabaseSource, srcNode.Name(), col.Name, col.Nullable)
}

// convertAntiToLeftJoin adds left join alternatives for anti join
// ANTI_JOIN(left, right) => PROJECT(left sch) -> FILTER(right attr IS NULL) -> LEFT_JOIN(left, right)
func convertAntiToLeftJoin(ctx *sql.Context, m *memo.Memo) error {
	m.Tracer.PushDebugContext("convertAntiToLeftJoin")
	defer m.Tracer.PopDebugContext()

	return memo.DfsRel(ctx, m.Root(), func(ctx *sql.Context, e memo.RelExpr) error {
		anti, ok := e.(*memo.AntiJoin)
		if !ok {
			return nil
		}

		projections, ok := leftColumnProjections(ctx, anti.Left)
		if !ok {
			return nil
		}

		rightOutTables := anti.Right.RelProps.OutputTables()
		var projectExpressions []sql.Expression
		var nullify []sql.Expression
		var err error
		for _, f := range anti.Filter {
			if transform.InspectExpr(ctx, f, func(ctx *sql.Context, e sql.Expression) bool {
				switch e := e.(type) {
				case *expression.GetField:
					if rightOutTables.Contains(int(e.TableId())) {
						projectExpressions = append(projectExpressions, e)
						// TODO: it is normally okay to use a nullable GetField in a null filter. However, we cannot do
						// so if GetField is both nullable and part of an Or expression. We currently have no way of
						// identifying an expression's parent during InspectExpr so we have to be extra safe by not
						// allowing nullable GetFields in null filters at all.
						if !e.IsNullable(ctx) {
							nullify = append(nullify, e)
						}
					}
				case *expression.Literal, *expression.And, *expression.Or, *expression.Equals, *expression.Arithmetic, *expression.BindVar, expression.Tuple:
				default:
					if eq, ok := e.(expression.Equality); !ok || !eq.RepresentsEquality() {
						return true
					}
				}
				return false
			}) {
				return err
			}
		}
		if len(nullify) == 0 {
			p := expression.NewLiteral(1, types.Int64)
			projectExpressions = append(projectExpressions, p)
			gf := expression.NewGetField(0, types.Int64, "1", true)
			nullify = append(nullify, gf)
		}
		// project is a new group
		rightGrp := m.MemoizeProject(ctx, nil, anti.Right, projectExpressions)

		// join is a new group
		joinType := plan.JoinTypeLeftOuter
		if anti.Op.IsExcludeNulls() {
			joinType = plan.JoinTypeLeftOuterExcludeNulls
		}
		joinGrp := m.MemoizeLeftJoin(ctx, nil, anti.Left, rightGrp, joinType, anti.Filter)

		// drop null projected columns on right table
		nullFilters := make([]sql.Expression, len(nullify))
		for i, e := range nullify {
			nullFilters[i] = expression.DefaultExpressionFactory.NewIsNull(e)
		}

		filterGrp := m.MemoizeFilter(ctx, nil, joinGrp, nullFilters)

		// project belongs to the original group
		m.MemoizeProject(ctx, e.Group(), filterGrp, projections)

		return nil
	})
}

// leftColumnProjections returns a projection for every column output by |left|. It returns false if any of those columns
// is not sourced from a table, such as a projected expression, since there is no table column to project in that case.
func leftColumnProjections(ctx *sql.Context, left *memo.ExprGroup) ([]sql.Expression, bool) {
	leftCols := left.RelProps.OutputCols(ctx)
	tableNodes := left.RelProps.TableIdNodes()
	var projections []sql.Expression
	for colId, hasNext := leftCols.Next(1); hasNext; colId, hasNext = leftCols.Next(colId + 1) {
		srcIdx := slices.IndexFunc(tableNodes, func(n plan.TableIdNode) bool {
			return n.Columns().Contains(colId)
		})
		if srcIdx < 0 {
			return nil, false
		}
		projections = append(projections, getFieldForSourceColumn(ctx, tableNodes[srcIdx], colId))
	}
	if len(projections) == 0 {
		projections = []sql.Expression{expression.NewLiteral(1, types.Int64)}
	}
	return projections, true
}

// addRightSemiJoins allows for a reversed semiJoin operator when
// the join attributes of the left side are provably unique.
func addRightSemiJoins(ctx *sql.Context, m *memo.Memo, cat sql.Catalog) error {
	m.Tracer.PushDebugContext("addRightSemiJoins")
	defer m.Tracer.PopDebugContext()

	return memo.DfsRel(ctx, m.Root(), func(ctx *sql.Context, e memo.RelExpr) error {
		m.Tracer.PushDebugContextFmt("%+v", e)
		defer m.Tracer.PopDebugContext()

		semi, ok := e.(*memo.SemiJoin)
		if !ok {
			return nil
		}

		if len(semi.Filter) == 0 {
			return nil
		}
		tableId, indexes, filters := lookupCandidates(semi.Left.First, false)
		leftTab := semi.Left.RelProps.TableIdNodes()[0]
		var aliasName string
		var leftRt sql.TableNode
		switch n := leftTab.(type) {
		case *plan.TableAlias:
			aliasName = n.Name()
			leftRt, ok = n.Child.(sql.TableNode)
			if !ok {
				return nil
			}
		case sql.TableNode:
			leftRt = n
		}

		projectExpressions, ok := semiJoinRightColumns(semi.Filter, semi.Right.RelProps.OutputTables(), false)
		if !ok {
			return nil
		}

		// See addLookupJoins: a partial index is only a valid lookup when every matching row satisfies its predicate.
		lookupFilters := slices.Concat(semi.Filter, filters)

		columnIdToIndexedExprMap := buildColumnIdToIndexedExprMap(ctx, cat, leftRt, indexes)
		for _, idx := range indexes {
			if !semi.Group().RelProps.FuncDeps(ctx).ColsAreStrictKey(idx.ColSet()) {
				continue
			}
			if !canUsePartialIndex(idx.SqlIdx(), lookupFilters) {
				continue
			}

			keyExprs, matchedFilters, nullmask, _ := keyExprsForIndex(ctx, tableId, idx.Cols(), semi.Filter, filters, columnIdToIndexedExprMap)
			if keyExprs == nil {
				continue
			}

			rGroup := m.MemoizeProject(ctx, nil, semi.Right, projectExpressions)
			if !hasNoDuplicates(ctx, semi.Right) {
				rGroup.RelProps.Distinct = memo.HashDistinctOp
			}

			ita, err := plan.NewIndexedAccessForTableNode(ctx, leftRt, plan.NewLookupBuilder(ctx, idx.SqlIdx(), keyExprs, nullmask))
			if err != nil {
				return err
			}

			lookup := &memo.IndexScan{
				Table: ita,
				Alias: aliasName,
				Index: idx,
			}
			// Drop matched filters from the join condition.
			remaining := subtractExprSet(semi.Filter, matchedFilters)
			m.MemoizeLookupJoin(ctx, e.Group(), rGroup, semi.Left, plan.JoinTypeLookup, remaining, lookup)
		}
		return nil
	})
}

// lookupCandidates extracts source relation information required to check for
// index lookups, including the source relation TableId, the list of Indexes,
// and the list of table filters.
func lookupCandidates(rel memo.RelExpr, limitOk bool) (sql.TableId, []*memo.Index, []sql.Expression) {
	id, indexes, filters, _ := dfsLookupCandidates(rel, limitOk)
	return id, indexes, filters
}

func dfsLookupCandidates(rel memo.RelExpr, limitOk bool) (sql.TableId, []*memo.Index, []sql.Expression, bool) {
	if rel == nil {
		return 0, nil, nil, false
	}
	if !limitOk && rel.Group().RelProps.Limit != nil {
		// LOOKUP through a LIMIT is invalid
		return 0, nil, nil, false
	}
	for n := rel; n != nil; n = n.Next() {
		switch n := n.(type) {
		case *memo.TableAlias:
			tabId, _ := n.Group().RelProps.OutputTables().Next(1)
			return sql.TableId(tabId), n.Indexes(), nil, true
		case *memo.TableScan:
			tabId, _ := n.Group().RelProps.OutputTables().Next(1)
			return sql.TableId(tabId), n.Indexes(), nil, true
		case *memo.IndexScan:
			// The presence of an indexScan suggests that there is a valid
			// table lookup, but returning here would fail to return filters
			// that have been pushed into the indexScan. Continue until we
			// find the full Filter->Tablescan path.
			continue
		case *memo.Filter:
			id, indexes, filters, ok := dfsLookupCandidates(n.Child.First, limitOk)
			if ok {
				return id, indexes, append(filters, n.Filters...), ok
			}
		case *memo.Distinct:
			return dfsLookupCandidates(n.Child.First, limitOk)
		case *memo.Project:
			return dfsLookupCandidates(n.Child.First, limitOk)
		default:
		}
	}
	return 0, nil, nil, false
}

func addCrossHashJoins(ctx *sql.Context, m *memo.Memo) error {
	m.Tracer.PushDebugContext("addCrossHashJoins")
	defer m.Tracer.PopDebugContext()

	recursiveInputs := recursiveTableInputs(m.Root())

	return memo.DfsRel(ctx, m.Root(), func(ctx *sql.Context, e memo.RelExpr) error {
		switch e.(type) {
		case *memo.CrossJoin:
		default:
			return nil
		}

		join := e.(memo.JoinRel).JoinPrivate()
		if len(join.Filter) > 0 {
			return nil
		}

		// Skip the hash join because its build side would cache rows from a
		// recursive working table that changes each iteration.
		if readsRecursiveWorkingTable(join.Right, recursiveInputs) {
			return nil
		}

		// Only apply cross hash join if there is a subquery alias in the group.
		hasSqa := false
		for _, tbl := range e.Group().RelProps.TableIdNodes() {
			if _, ok := tbl.(*plan.SubqueryAlias); ok {
				hasSqa = true
				break
			}
		}
		if !hasSqa {
			return nil
		}

		rel := &memo.HashJoin{
			JoinBase:   join.Copy(),
			LeftAttrs:  nil,
			RightAttrs: nil,
		}
		rel.Op = rel.Op.AsHash()
		e.Group().Prepend(rel)
		return nil
	})
}

func addHashJoins(ctx *sql.Context, m *memo.Memo) error {
	m.Tracer.PushDebugContext("addHashJoins")
	defer m.Tracer.PopDebugContext()

	recursiveInputs := recursiveTableInputs(m.Root())

	return memo.DfsRel(ctx, m.Root(), func(ctx *sql.Context, e memo.RelExpr) error {
		m.Tracer.PushDebugContextFmt("%+v", e)
		defer m.Tracer.PopDebugContext()

		switch e.(type) {
		case *memo.InnerJoin, *memo.LeftJoin:
		default:
			return nil
		}

		join := e.(memo.JoinRel).JoinPrivate()
		if len(join.Filter) == 0 {
			m.Tracer.Log("Skipping hash join for %T - no filters", e)
			return nil
		}

		m.Tracer.Log("Considering hash join with %d filters", len(join.Filter))

		var fromExpr, toExpr []sql.Expression
		for _, f := range join.Filter {
			eq, isEq := f.(expression.Equality)
			if !isEq || !eq.RepresentsEquality() {
				m.Tracer.Log("Filter %s: not an equality expression, skipping hash join", f)
				return nil
			}
			if satisfiesScalarRefs(ctx, eq.Left(), join.Left) &&
				satisfiesScalarRefs(ctx, eq.Right(), join.Right) {
				fromExpr = append(fromExpr, eq.Right())
				toExpr = append(toExpr, eq.Left())
				m.Tracer.Log("Filter %s: found a left->right hash key mapping", f)
			} else if satisfiesScalarRefs(ctx, eq.Right(), join.Left) &&
				satisfiesScalarRefs(ctx, eq.Left(), join.Right) {
				fromExpr = append(fromExpr, eq.Left())
				toExpr = append(toExpr, eq.Right())
				m.Tracer.Log("Filter %s: found a right->left hash key mapping", f)
			} else {
				m.Tracer.Log("Filter %s: does not satisfy scalar refs for hash join", f)
				return nil
			}
		}
		// Hash lookups cache their build side across recursive iterations, so
		// none of its inputs may depend on the changing recursive working table.
		if readsRecursiveWorkingTable(join.Right, recursiveInputs) {
			m.Tracer.Log("Skipping hash join - right side contains recursive table")
			return nil
		}

		m.Tracer.Log("Adding hash join with %d key expressions", len(toExpr))
		m.MemoizeHashJoin(ctx, e.Group(), join, toExpr, fromExpr)
		return nil
	})
}

// recursiveTableInputs identifies sources whose rows can change between
// recursive iterations, including derived tables that read a working table.
func recursiveTableInputs(group *memo.ExprGroup) sets.FastIntSet {
	var inputs sets.FastIntSet
	for _, table := range group.RelProps.TableIdNodes() {
		if plan.ReferencesOuterRecursiveTable(table) {
			inputs.Add(int(table.Id()))
		}
	}
	return inputs
}

// readsRecursiveWorkingTable reports whether a relation depends on working rows
// that change between recursive iterations.
func readsRecursiveWorkingTable(group *memo.ExprGroup, recursiveInputs sets.FastIntSet) bool {
	return !recursiveInputs.Empty() && group.RelProps.InputTables().Intersects(recursiveInputs)
}

type rangeFilter struct {
	value, min, max                        sql.Expression
	closedOnLowerBound, closedOnUpperBound bool
}

// getRangeFilters takes the filter expressions on a join and identifies "ranges" where a given expression
// is constrained between two other expressions. (For instance, detecting "x > 5" and "x <= 10" and creating a range
// object representing "5 < x <= 10". See range_filter_test.go for examples.
func getRangeFilters(filters []sql.Expression) (ranges []rangeFilter) {
	type candidateMap struct {
		group    sql.Expression
		isClosed bool
	}
	lowerToUpper := make(map[string][]candidateMap)
	upperToLower := make(map[string][]candidateMap)

	findUpperBounds := func(value, min sql.Expression, closedOnLowerBound bool) {
		for _, max := range lowerToUpper[value.String()] {
			ranges = append(ranges, rangeFilter{
				value:              value,
				min:                min,
				max:                max.group,
				closedOnLowerBound: closedOnLowerBound,
				closedOnUpperBound: max.isClosed})
		}
	}

	findLowerBounds := func(value, max sql.Expression, closedOnUpperBound bool) {
		for _, min := range upperToLower[value.String()] {
			ranges = append(ranges, rangeFilter{
				value:              value,
				min:                min.group,
				max:                max,
				closedOnLowerBound: min.isClosed,
				closedOnUpperBound: closedOnUpperBound})
		}
	}

	addBounds := func(lower, upper sql.Expression, isClosed bool) {
		lowerStr := lower.String()
		lowerToUpper[lowerStr] = append(lowerToUpper[lowerStr], candidateMap{
			group:    upper,
			isClosed: isClosed,
		})
		upperStr := upper.String()
		upperToLower[upperStr] = append(upperToLower[upperStr], candidateMap{
			group:    lower,
			isClosed: isClosed,
		})
	}

	for _, filter := range filters {
		switch f := filter.(type) {
		case *expression.Between:
			ranges = append(ranges, rangeFilter{f.Val, f.Lower, f.Upper, true, true})
		case *expression.GreaterThan:
			findUpperBounds(f.Left(), f.Right(), false)
			findLowerBounds(f.Right(), f.Left(), false)
			addBounds(f.Right(), f.Left(), false)
		case *expression.GreaterThanOrEqual:
			findUpperBounds(f.Left(), f.Right(), true)
			findLowerBounds(f.Right(), f.Left(), true)
			addBounds(f.Right(), f.Left(), true)
		case *expression.LessThan:
			findLowerBounds(f.Left(), f.Right(), false)
			findUpperBounds(f.Right(), f.Left(), false)
			addBounds(f.Left(), f.Right(), false)
		case *expression.LessThanOrEqual:
			findLowerBounds(f.Left(), f.Right(), true)
			findUpperBounds(f.Right(), f.Left(), true)
			addBounds(f.Left(), f.Right(), true)
		}
	}
	return ranges
}

// addRangeHeapJoin checks whether the join can be implemented as a RangeHeap, and if so, prefixes a memo.RangeHeap plan
// to the memo join group. We can apply a range heap join for any join plan where a filter (or pair of filters) restricts a column the left child
// to be between two columns the right child.
//
// Some example joins that can be implemented as RangeHeap joins:
// - SELECT * FROM a JOIN b on a.value BETWEEN b.min AND b.max
// - SELECT * FROM a JOIN b on b.min <= a.value AND a.value < b.max
func addRangeHeapJoin(ctx *sql.Context, m *memo.Memo) error {
	m.Tracer.PushDebugContext("addRangeHeapJoin")
	defer m.Tracer.PopDebugContext()

	return memo.DfsRel(ctx, m.Root(), func(ctx *sql.Context, e memo.RelExpr) error {
		m.Tracer.PushDebugContextFmt("%+v", e)
		defer m.Tracer.PopDebugContext()

		switch e.(type) {
		case *memo.InnerJoin, *memo.LeftJoin:
		default:
			return nil
		}

		join := e.(memo.JoinRel).JoinPrivate()

		// TODO: allow joins over filters
		switch join.Right.First.(type) {
		case *memo.TableScan, *memo.TableAlias, *memo.SubqueryAlias:
		default:
			return nil
		}

		_, lIndexes, lFilters := lookupCandidates(join.Left.First, true)
		_, rIndexes, rFilters := lookupCandidates(join.Right.First, true)

		leftTab := join.Left.RelProps.TableIdNodes()[0]
		rightTab := join.Right.RelProps.TableIdNodes()[0]

		for _, filter := range getRangeFilters(join.Filter) {
			if !(satisfiesScalarRefs(ctx, filter.value, join.Left) &&
				satisfiesScalarRefs(ctx, filter.min, join.Right) &&
				satisfiesScalarRefs(ctx, filter.max, join.Right)) {
				return nil
			}
			// For now, only match expressions that are exactly a column reference.
			// TODO: We may be able to match more complicated expressions if they meet the necessary criteria, such as:
			// - References exactly one column
			// - Is monotonically increasing
			valueColRef, ok := filter.value.(*expression.GetField)
			if !ok {
				return nil
			}
			minColRef, ok := filter.min.(*expression.GetField)
			if !ok {
				return nil
			}
			maxColRef, ok := filter.max.(*expression.GetField)
			if !ok {
				return nil
			}

			valType := valueColRef.Type(ctx)
			// TODO: Incompatible sort orders between the value and min columns would be fine if we sorted the tables
			//  using the same sort order (for example, if value is a number type column and min is a string, we sort
			//  the right table based on min converted to a number). Incompatible sort orders between value and max
			//  columns could be fine depending on the heap implementation and if we updated the range heap join iter to
			//  use a compare expression instead of hard-coding it to use maxColRef.Type(ctx).Compare
			if !compatibleSortOrders(valType, minColRef.Type(ctx)) || !compatibleSortOrders(valType, maxColRef.Type(ctx)) {
				return nil
			}
			leftIndexScans, err := sortedIndexScansForTableCol(ctx, m.StatsProvider(), leftTab, lIndexes, valueColRef, join.Left.RelProps.FuncDeps(ctx).Constants(), lFilters)
			if err != nil {
				return err
			}
			if leftIndexScans == nil {
				leftIndexScans = []*memo.IndexScan{nil}
			}
			for _, lIdx := range leftIndexScans {
				rightIndexScans, err := sortedIndexScansForTableCol(ctx, m.StatsProvider(), rightTab, rIndexes, minColRef, join.Right.RelProps.FuncDeps(ctx).Constants(), rFilters)
				if err != nil {
					return err
				}
				if rightIndexScans == nil {
					rightIndexScans = []*memo.IndexScan{nil}
				}
				for _, rIdx := range rightIndexScans {
					rel := &memo.RangeHeapJoin{
						JoinBase: join.Copy(),
					}
					rel.RangeHeap = &memo.RangeHeap{
						ValueIndex:              lIdx,
						MinIndex:                rIdx,
						ValueExpr:               filter.value,
						MinExpr:                 filter.min,
						ValueCol:                valueColRef,
						MinColRef:               minColRef,
						MaxColRef:               maxColRef,
						Parent:                  rel.JoinBase,
						RangeClosedOnLowerBound: filter.closedOnLowerBound,
						RangeClosedOnUpperBound: filter.closedOnUpperBound,
					}
					rel.Op = rel.Op.AsRangeHeap()
					e.Group().Prepend(rel)
				}
			}
		}
		return nil
	})
}

// satisfiesScalarRefs returns true if all GetFields in the expression, and all
// outer columns referenced by correlated subqueries in it, are provided by |grp|.
func satisfiesScalarRefs(ctx *sql.Context, e sql.Expression, grp *memo.ExprGroup) bool {
	tables := grp.RelProps.OutputTables()
	return !transform.InspectExpr(ctx, e, func(ctx *sql.Context, e sql.Expression) bool {
		switch e := e.(type) {
		case *expression.GetField:
			return !tables.Contains(int(e.TableId()))
		case *plan.Subquery:
			correlated := e.Correlated()
			return !correlated.Empty() && !correlated.SubsetOf(outputTableColumns(grp))
		}
		return false
	})
}

func outputTableColumns(grp *memo.ExprGroup) sql.ColSet {
	tables := grp.RelProps.OutputTables()
	var cols sql.ColSet
	for _, n := range grp.RelProps.TableIdNodes() {
		if tables.Contains(int(n.Id())) {
			cols = cols.Union(n.Columns())
		}
	}
	return cols
}

// addMergeJoins will add merge join operators to join relations
// with native indexes providing sort enforcement on an equality
// filter.
// TODO: sort-merge joins
func addMergeJoins(ctx *sql.Context, m *memo.Memo) error {
	m.Tracer.PushDebugContext("addMergeJoins")
	defer m.Tracer.PopDebugContext()

	return memo.DfsRel(ctx, m.Root(), func(ctx *sql.Context, e memo.RelExpr) error {
		m.Tracer.PushDebugContextFmt("%+v", e)
		defer m.Tracer.PopDebugContext()

		var join *memo.JoinBase
		switch e := e.(type) {
		case *memo.InnerJoin:
			join = e.JoinBase
		case *memo.LeftJoin:
			join = e.JoinBase
			// TODO semijoin, antijoin, fullouterjoin
		default:
			return nil
		}

		if len(join.Filter) == 0 {
			m.Tracer.Log("Skipping merge join for %T - no filters", e)
			return nil
		}

		// A merge join only compares rows whose keys are equal, so it never
		// observes a comparison that evaluates to NULL.
		if join.DropsNullRejection {
			m.Tracer.Log("Skipping merge join for %T - join rejects null comparisons", e)
			return nil
		}

		m.Tracer.Log("Considering merge join for %T with %d filters", e, len(join.Filter))

		leftTabId, lIndexes, lFilters := lookupCandidates(join.Left.First, true)
		rightTabId, rIndexes, rFilters := lookupCandidates(join.Right.First, true)

		if leftTabId == 0 || rightTabId == 0 {
			m.Tracer.Log("Skipping merge join - no valid table candidates found")
			return nil
		}

		m.Tracer.Log("Found %d left indexes, %d right indexes for merge join", len(lIndexes), len(rIndexes))

		leftTab := join.Left.RelProps.TableIdNodes()[0]
		rightTab := join.Right.RelProps.TableIdNodes()[0]

		eqFilters := make([]filterAndPosition, 0, len(join.Filter))
		for filterPos, filter := range join.Filter {
			switch eq := filter.(type) {
			case expression.Equality:
				if !eq.RepresentsEquality() {
					continue
				}
				l := eq.Left()
				r := eq.Right()

				if !expressionReferencesOneColumn(ctx, l) ||
					!expressionReferencesOneColumn(ctx, r) {
					continue
				}

				// check that comparer is not non-decreasing
				if !compatibleSortOrders(l.Type(ctx), r.Type(ctx)) || !isWeaklyMonotonic(ctx, l) || !isWeaklyMonotonic(ctx, r) {
					continue
				}

				var swap bool
				if expressionReferencesTable(ctx, l, leftTabId) &&
					expressionReferencesTable(ctx, r, rightTabId) {

				} else if expressionReferencesTable(ctx, r, leftTabId) &&
					expressionReferencesTable(ctx, l, rightTabId) {
					swap = true
					l, r = r, l
				} else {
					continue
				}

				if swap {
					swappedExpr, err := eq.SwapParameters(ctx)
					if err != nil {
						return err
					}
					eqFilters = append(eqFilters, filterAndPosition{swappedExpr, filterPos})
				} else {
					eqFilters = append(eqFilters, filterAndPosition{eq, filterPos})
				}
			default:
				continue
			}
		}

		// For each lIndex:
		// Compute the max set of filter expressions that match that index
		// While matchedFilters is not empty:
		//    Check to see if any rIndexes match that set of filters
		//    Remove the last matched filter
		for _, lIndex := range lIndexes {
			if lIndex.Order(ctx) == sql.IndexOrderNone {
				// lookups can be unordered, merge indexes need to
				// be globally ordered
				m.Tracer.Log("Left index %s: skipping - unordered index", lIndex.SqlIdx().ID())
				continue
			}

			matchedEqFilters := matchedFiltersForLeftIndex(ctx, lIndex, join.Left.RelProps.FuncDeps(ctx).Constants(), eqFilters)
			m.Tracer.Log("Left index %s: matched %d equality filters", lIndex.SqlIdx().ID(), len(matchedEqFilters))

			for len(matchedEqFilters) > 0 {
				for _, rIndex := range rIndexes {
					if rIndex.Order(ctx) == sql.IndexOrderNone {
						m.Tracer.Log("Right index %s: skipping - unordered index", rIndex.SqlIdx().ID())
						continue
					}
					if rightIndexMatchesFilters(ctx, rIndex, join.Left.RelProps.FuncDeps(ctx).Constants(), matchedEqFilters) {
						m.Tracer.Log("Found matching index pair: left[%s] <-> right[%s]", lIndex.SqlIdx().ID(), rIndex.SqlIdx().ID())
						jb := join.Copy()
						if d, ok := jb.Left.First.(*memo.Distinct); ok && lIndex.SqlIdx().IsUnique() {
							jb.Left = d.Child
						}
						if d, ok := jb.Right.First.(*memo.Distinct); ok && rIndex.SqlIdx().IsUnique() {
							jb.Right = d.Child
						}
						var compare sql.Expression
						if len(matchedEqFilters) > 1 {
							compare = combineIntoTuple(m, matchedEqFilters)
						} else {
							compare = matchedEqFilters[0].filter

						}
						newFilters := []sql.Expression{compare}
						for filterPos, filter := range join.Filter {
							found := false
							for _, filterAndPos := range matchedEqFilters {
								if filterAndPos.pos == filterPos {
									found = true
								}
							}
							if !found {
								newFilters = append(newFilters, filter)
							}
						}

						// To make the index scan, we need the first non-constant column in each index.
						leftColId := getOnlyColumnId(ctx, matchedEqFilters[0].filter.Left())
						rightColId := getOnlyColumnId(ctx, matchedEqFilters[0].filter.Right())
						lIndexScan, success, err := makeIndexScan(ctx, m.StatsProvider(), leftTab, lIndex, leftColId, lFilters)
						if err != nil {
							return err
						}
						if !success {
							continue
						}
						rIndexScan, success, err := makeIndexScan(ctx, m.StatsProvider(), rightTab, rIndex, rightColId, rFilters)
						if err != nil {
							return err
						}
						if !success {
							m.Tracer.Log("Failed to create index scan for right index %s", rIndex.SqlIdx().ID())
							continue
						}
						m.Tracer.Log("Adding merge join with left index %s, right index %s", lIndex.SqlIdx().ID(), rIndex.SqlIdx().ID())
						m.MemoizeMergeJoin(ctx, e.Group(), join.Left, join.Right, lIndexScan, rIndexScan, jb.Op.AsMerge(), newFilters, false)
					}
				}
				matchedEqFilters = matchedEqFilters[:len(matchedEqFilters)-1]
			}
		}
		return nil
	})
}

// getOnlyColumnId returns the id of the only column referenced in an expression group. We only call this
// on expressions that are already verified to have exactly one referenced column.
func getOnlyColumnId(ctx *sql.Context, e sql.Expression) sql.ColumnId {
	var id sql.ColumnId
	transform.InspectExpr(ctx, e, func(ctx *sql.Context, e sql.Expression) bool {
		gf, ok := e.(*expression.GetField)
		if ok {
			id = gf.Id()
			return true
		}
		return false
	})
	return id
}

func expressionReferencesOneColumn(ctx *sql.Context, e sql.Expression) bool {
	var seen bool
	return !transform.InspectExpr(ctx, e, func(ctx *sql.Context, e sql.Expression) bool {
		_, ok := e.(*expression.GetField)
		if ok && seen {
			return true
		}
		seen = true
		return false
	})
}

func expressionReferencesTable(ctx *sql.Context, e sql.Expression, id sql.TableId) bool {
	return transform.InspectExpr(ctx, e, func(ctx *sql.Context, e sql.Expression) bool {
		gf, ok := e.(*expression.GetField)
		return ok && gf.TableId() == id
	})
}

func combineIntoTuple(m *memo.Memo, filters []filterAndPosition) *expression.Equals {
	var lFilters []sql.Expression
	var rFilters []sql.Expression

	for _, filter := range filters {
		lFilters = append(lFilters, filter.filter.Left())
		rFilters = append(rFilters, filter.filter.Right())
	}

	lGroup := expression.NewTuple(lFilters...)
	rGroup := expression.NewTuple(rFilters...)

	return expression.NewEquals(lGroup, rGroup)
}

// rightIndexMatchesFilters checks whether the provided rIndex is a candidate for a merge join on the provided filters.
// The index must have a prefix consisting entirely of constants and the provided filters in order.
func rightIndexMatchesFilters(ctx *sql.Context, rIndex *memo.Index, constants sql.ColSet, filters []filterAndPosition) bool {
	if filters == nil {
		return true
	}
	columnIds := rIndex.Cols()
	columnPos := 0
	filterPos := 0
	for {
		if columnPos >= len(columnIds) {
			// There are still unmatched filters: this filter is not a prefix on the index
			return false
		}
		matched := false
		for getOnlyColumnId(ctx, filters[filterPos].filter.Right()) == columnIds[columnPos] {
			matched = true
			filterPos++
			if filterPos >= len(filters) {
				// every filter matched: this filter is a prefix on the index
				return true
			}
		}
		if !matched {
			if constants.Contains(columnIds[columnPos]) {
				// column is constant, it can be used in the prefix.
				columnPos++
				continue
			}
			return false
		}
		columnPos++
	}
}

// filterAndPosition stores a filter on a join, along with that filter's original index.
type filterAndPosition struct {
	filter expression.Equality
	pos    int
}

// matchedFiltersForLeftIndex computes the maximum-length prefix for an index where every column is matched by the supplied
// constants and scalar expressions.
func matchedFiltersForLeftIndex(ctx *sql.Context, lIndex *memo.Index, constants sql.ColSet, filters []filterAndPosition) (matchedFilters []filterAndPosition) {
	for _, idxCol := range lIndex.Cols() {
		if constants.Contains(idxCol) {
			// column is constant, it can be used in the prefix.
			continue
		}
		found := false
		for _, filter := range filters {
			if getOnlyColumnId(ctx, filter.filter.Left()) == idxCol {
				matchedFilters = append(matchedFilters, filter)
				found = true
				break
			}
		}
		if !found {
			return matchedFilters
		}
	}
	return matchedFilters
}

// sortedIndexScanForTableCol returns the first indexScan found for a relation
// that provide a prefix for the joinFilters rel free attribute. I.e. the
// indexScan will return the same rows as the rel, but sorted by |col|.
func sortedIndexScansForTableCol(ctx *sql.Context, statsProv sql.StatsProvider, tab plan.TableIdNode, indexes []*memo.Index, targetCol *expression.GetField, constants sql.ColSet, filters []sql.Expression) (ret []*memo.IndexScan, err error) {
	// valid index prefix is (constants..., targetCol)
	for _, idx := range indexes {
		found := false
		var matchedIdx sql.ColumnId
		for _, idxCol := range idx.Cols() {
			if constants.Contains(idxCol) {
				// idxCol constant OK
				continue
			}
			if idxCol == targetCol.Id() {
				found = true
				matchedIdx = idxCol
			} else {
				break
			}
		}
		if !found {
			continue
		}
		indexScan, success, err := makeIndexScan(ctx, statsProv, tab, idx, matchedIdx, filters)
		if err != nil {
			return nil, err
		}
		if success {
			ret = append(ret, indexScan)
		}
	}
	return ret, nil
}

// filterExprToMySQLRangeExpr returns the range that |filter| places on the column |colId|. Range bounds are compared as
// values of |colTyp|, so a literal must already be of that type when |colTyp| is an ExtendedType.
func filterExprToMySQLRangeExpr(ctx *sql.Context, filter sql.Expression, colId sql.ColumnId, colTyp sql.Type) (res sql.MySQLRangeColumnExpr, ok bool) {
	// TODO: Could use RangeTree from gms/sql/range_tree.go?
	if _, isExtended := colTyp.(sql.ExtendedType); isExtended {
		for _, child := range filter.Children() {
			if lit, isLit := child.(*expression.Literal); isLit && !colTyp.Equals(lit.Type(ctx)) {
				return
			}
		}
	}
	switch f := filter.(type) {
	case expression.Equality:
		if !f.RepresentsEquality() {
			return
		}
		var lit *expression.Literal
		lExpr, rExpr := f.Left(), f.Right()
		if lGf, ok := lExpr.(*expression.GetField); ok && lGf.Id() == colId {
			lit, _ = rExpr.(*expression.Literal)
		}
		if rGf, ok := rExpr.(*expression.GetField); ok && rGf.Id() == colId {
			lit, _ = lExpr.(*expression.Literal)
		}
		if lit == nil {
			return
		}
		return sql.ClosedRangeColumnExpr(lit.Val, lit.Val, colTyp), true
	case *expression.LessThan:
		lExpr, rExpr := f.Left(), f.Right()
		if lGf, isGf := lExpr.(*expression.GetField); isGf && lGf.Id() == colId {
			if rLit, isLit := rExpr.(*expression.Literal); isLit {
				return sql.LessThanRangeColumnExpr(rLit.Val, colTyp), true
			}
		}
		if rGf, isGf := rExpr.(*expression.GetField); isGf && rGf.Id() == colId {
			if lLit, isLit := lExpr.(*expression.Literal); isLit {
				return sql.GreaterThanRangeColumnExpr(lLit.Val, colTyp), true
			}
		}
		return
	case *expression.LessThanOrEqual:
		lExpr, rExpr := f.Left(), f.Right()
		if lGf, isGf := lExpr.(*expression.GetField); isGf && lGf.Id() == colId {
			if rLit, isLit := rExpr.(*expression.Literal); isLit {
				return sql.LessOrEqualRangeColumnExpr(rLit.Val, colTyp), true
			}
		}
		if rGf, isGf := rExpr.(*expression.GetField); isGf && rGf.Id() == colId {
			if lLit, isLit := lExpr.(*expression.Literal); isLit {
				return sql.GreaterOrEqualRangeColumnExpr(lLit.Val, colTyp), true
			}
		}
		return
	case *expression.GreaterThan:
		lExpr, rExpr := f.Left(), f.Right()
		if lGf, isGf := lExpr.(*expression.GetField); isGf && lGf.Id() == colId {
			if rLit, isLit := rExpr.(*expression.Literal); isLit {
				return sql.GreaterThanRangeColumnExpr(rLit.Val, colTyp), true
			}
		}
		if rGf, isGf := rExpr.(*expression.GetField); isGf && rGf.Id() == colId {
			if lLit, isLit := lExpr.(*expression.Literal); isLit {
				return sql.LessThanRangeColumnExpr(lLit.Val, colTyp), true
			}
		}
		return
	case *expression.GreaterThanOrEqual:
		lExpr, rExpr := f.Left(), f.Right()
		if lGf, isGf := lExpr.(*expression.GetField); isGf && lGf.Id() == colId {
			if rLit, isLit := rExpr.(*expression.Literal); isLit {
				return sql.GreaterOrEqualRangeColumnExpr(rLit.Val, colTyp), true
			}
		}
		if rGf, isGf := rExpr.(*expression.GetField); isGf && rGf.Id() == colId {
			if lLit, isLit := lExpr.(*expression.Literal); isLit {
				return sql.LessOrEqualRangeColumnExpr(lLit.Val, colTyp), true
			}
		}
		return
	default:
		return
	}
}

// makeIndexScan pushes any static filters in |filters| preceeding and possible including |matchedIdx| into an
// IndexLookup. The result is a series of MySQLRanges that prefixes the index upto |matchedIdx|.
func makeIndexScan(ctx *sql.Context, statsProv sql.StatsProvider, tab plan.TableIdNode, idx *memo.Index, matchedIdx sql.ColumnId, filters []sql.Expression) (*memo.IndexScan, bool, error) {
	// TODO: This should build a proper range tree to handle all filters.
	// TODO: We should be able to push all static expressions, even the ones past |matchedIdx|.
	if !canUsePartialIndex(idx.SqlIdx(), filters) {
		return nil, false, nil
	}
	var i int
	idxCols := idx.Cols()
	idxColExprTypes := idx.SqlIdx().ColumnExpressionTypes(ctx)
	rang := make(sql.MySQLRange, len(idxColExprTypes))
	// Create MySQL Range prefix for this index
	// In the event that the index contained pruned columns, then len(idxCols) <  len(idxColExprTypes)
	for i = 0; i < len(idxCols); {
		found := matchedIdx == idxCols[i]
		matchedFilter := false
		for _, filter := range filters {
			if r, ok := filterExprToMySQLRangeExpr(ctx, filter, idxCols[i], idxColExprTypes[i].Type); ok {
				rang[i] = r
				i++
				matchedFilter = true
				break
			}
		}
		if found {
			break
		}
		if !matchedFilter {
			// Reached by extended types when a literal of another type gives this column no range
			return nil, false, nil
		}
	}

	// Fill remaining ranges with AllRange
	for ; i < len(idxColExprTypes); i++ {
		// all range bound Compare() is type insensitive
		rang[i] = sql.AllRangeColumnExpr(types.Null)
	}

	if !idx.SqlIdx().CanSupport(ctx, rang) {
		return nil, false, nil
	}

	for i := range idxCols {
		typ := idxColExprTypes[i]
		if !types.Null.Equals(rang[i].Typ) && !typ.Type.Equals(rang[i].Typ) {
			return nil, false, nil
		}
	}

	l := sql.IndexLookup{
		Index:  idx.SqlIdx(),
		Ranges: sql.MySQLRangeCollection{rang},
	}

	var tn sql.TableNode
	var alias string
	switch n := tab.(type) {
	case sql.TableNode:
		tn = n
	case *plan.TableAlias:
		child := n.Child
		alias = n.Name()
		var ok bool
		tn, ok = child.(sql.TableNode)
		if !ok {
			return nil, false, fmt.Errorf("expected child of TableAlias to be sql.TableNode, found: %T", child)
		}
	default:
		return nil, false, fmt.Errorf("expected sql.TableNode, found: %T", n)
	}

	ret, err := plan.NewStaticIndexedAccessForTableNode(ctx, tn, l)
	if err != nil {
		return nil, false, err
	}

	var cols []string
	tablePrefix := tn.Name() + "."
	for _, e := range idx.SqlIdx().Expressions() {
		cols = append(cols, strings.TrimPrefix(e, tablePrefix))
	}
	// The underlying table knows its schema, the wrapping TableNode does not
	schemaName := strings.ToLower(sql.TableSchemaName(tn.UnderlyingTable()))

	stats, _ := statsProv.GetStats(ctx, sql.NewStatQualifier(tn.Database().Name(), schemaName, tn.Name(), idx.SqlIdx().ID()), cols)
	return &memo.IndexScan{
		Table: ret,
		Index: idx,
		Alias: alias,
		Stats: stats,
	}, true, nil
}

// compatibleSortOrders checks the types of two columns to see if they can be merged into one another if sorted.
func compatibleSortOrders(t1, t2 sql.Type) bool {
	// TODO: handle other types here https://github.com/dolthub/dolt/issues/10316
	switch {
	case types.IsEnum(t1):
		if types.IsEnum(t2) {
			return types.TypesEqual(t1, t2)
		}
	case types.IsNumber(t1):
		return !types.IsText(t2)
	case types.IsText(t1):
		return !types.IsNumber(t2)
	}
	return true
}

// isWeaklyMonotonic is a weak test of whether an expression
// will be strictly increasing as the value of column attribute
// inputs increases.
//
// The simplest example is `x`, which will increase
// as `x` increases, and decrease as `x` decreases.
//
// An example of a non-monotonic expression is `mod(x, 4)`,
// which is strictly non-increasing from x=3 -> x=4.
//
// A non-obvious non-monotonic function is `x+y`. The index `(x,y)`
// will be non-increasing on (y), and so `x+y` can decrease.
// TODO: stricter monotonic check
func isWeaklyMonotonic(ctx *sql.Context, e sql.Expression) bool {
	return !transform.InspectExpr(ctx, e, func(ctx *sql.Context, e sql.Expression) bool {
		switch e := e.(type) {
		case expression.ArithmeticOp:
			if e.Operator() == "-" {
				// TODO minus can be OK if it's not on the GetField
				return true
			}
			return false
		case *expression.Equals, *expression.NullSafeEquals, *expression.Literal, *expression.GetField,
			*expression.Tuple, *expression.BindVar, sql.IsNullExpression, sql.IsNotNullExpression:
			return false
		default:
			if e, ok := e.(expression.Equality); ok && e.RepresentsEquality() {
				return false
			}
			return true
		}
	})
}
