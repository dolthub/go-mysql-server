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
	"strings"

	"github.com/dolthub/go-mysql-server/sql"
	"github.com/dolthub/go-mysql-server/sql/expression"
	"github.com/dolthub/go-mysql-server/sql/plan"
	"github.com/dolthub/go-mysql-server/sql/transform"
)

// pruneTables removes unneeded columns from [*plan.ResolvedTable] and
// [sql.ProjectedTableFunction] nodes.
//
// A preOrder walk constructs a new tree top-down. For every non-base
// case node encountered:
//  1. Collect outer tableCol dependencies for the node
//  2. Apply the node's dependencies to |parentCols|, |parentStars|,
//     and |unqualifiedStar|.
//  3. Process the node's children with the new dependencies.
//  4. Rewind the dependencies, resetting |parentCols|, |parentStars|,
//     and |unqualifiedStar| to values when we entered this node.
//  5. Return the node with its children to the parent.
//
// The base cases prune those nodes of parent dependencies.
//
// The dependencies considered are:
//   - outerCols: columns used by filters or other expressions
//     sourced from outside the node
//   - aliasCols: a bridge between outside columns and an aliased
//     data source.
//   - subqueryCols: correlated subqueries have outside cols not
//     satisfied by tablescans in the subquery
//   - stars: a tablescan with a qualified star or cannot be pruned. An
//     unqualified star prevents pruning every child tablescan.
func pruneTables(ctx *sql.Context, a *Analyzer, n sql.Node, s *plan.Scope, sel RuleSelector, qFlags *sql.QueryFlags) (sql.Node, transform.TreeIdentity, error) {
	// MATCH ... AGAINST ... prevents pruning due to its internal reliance on an expected and consistent schema in all situations
	if hasMatchAgainstExpr(ctx, n) {
		return n, transform.SameTree, nil
	}

	// the same table can appear in multiple table scans,
	// so we use a counter to pin references
	parentCols := make(map[tableCol]int)
	parentStars := make(map[string]struct{})
	var unqualifiedStar bool

	push := func(cols []tableCol, nodeStars []string, nodeUnq bool) {
		for _, c := range cols {
			parentCols[c]++
		}
		for _, c := range nodeStars {
			parentStars[c] = struct{}{}
		}
		unqualifiedStar = unqualifiedStar || nodeUnq
	}

	pop := func(cols []tableCol, nodeStars []string, beforeUnq bool) {
		for _, c := range cols {
			parentCols[c]--
		}
		for _, c := range nodeStars {
			delete(parentStars, c)
		}
		unqualifiedStar = beforeUnq
	}

	projectedSchema := n.Schema(ctx)
	projectedCols := make([]tableCol, len(projectedSchema))
	for i, col := range projectedSchema {
		projectedCols[i] = newTableCol(col.Source, col.Name)
	}
	push(projectedCols, nil, false)

	var pruneWalk func(ctx *sql.Context, n sql.Node) (sql.Node, transform.TreeIdentity, error)
	pruneWalk = func(ctx *sql.Context, n sql.Node) (sql.Node, transform.TreeIdentity, error) {
		switch n := n.(type) {
		case *plan.ResolvedTable:
			return pruneTableCols(ctx, n, parentCols, parentStars, unqualifiedStar)
		case *plan.TableAlias:
			if ptf, ok := n.Child.(sql.ProjectedTableFunction); ok {
				return pruneTableFuncCols(ctx, n, ptf, parentCols, parentStars, unqualifiedStar)
			}
		case *plan.JoinNode:
			if n.JoinType().IsPhysical() || n.JoinType().IsUsing() || n.JoinType().IsSemi() {
				return n, transform.SameTree, nil
			}
			// we cannot push projections past lateral joins as columns not in the projection,
			// but are in the left subtree can be referenced by the right subtree or parent nodes
			if sqa, ok := n.Right().(*plan.SubqueryAlias); ok && sqa.IsLateral {
				return n, transform.SameTree, nil
			}
			if _, ok := n.Right().(*plan.JSONTable); ok {
				outerCols, outerStars, outerUnq := gatherOuterCols(ctx, n.Right())
				aliasCols, aliasStars := gatherTableAlias(ctx, n.Right(), parentCols, parentStars, unqualifiedStar)
				push(outerCols, outerStars, outerUnq)
				push(aliasCols, aliasStars, false)
			}
		case *plan.Filter, *plan.Having, *plan.Distinct, *plan.GroupBy, *plan.Project,
			*plan.Window, *plan.Sort, *plan.Limit, *plan.RecursiveCte,
			*plan.RecursiveTable, *plan.TopN, *plan.Offset:
		default:
			return n, transform.SameTree, nil
		}
		if sq := findSubqueryExpr(ctx, n); sq != nil {
			return n, transform.SameTree, nil
		}

		beforeUnq := unqualifiedStar

		//todo(max): outer and alias cols can have duplicates, as long as the pop
		// is equal and opposite we are usually fine. In the cases we aren't, we
		// already do not handle nested aliasing well.
		outerCols, outerStars, outerUnq := gatherOuterCols(ctx, n)
		aliasCols, aliasStars := gatherTableAlias(ctx, n, parentCols, parentStars, unqualifiedStar)
		push(outerCols, outerStars, outerUnq)
		push(aliasCols, aliasStars, false)

		children := n.Children()
		var newChildren []sql.Node
		for i := len(children) - 1; i >= 0; i-- {
			// TODO don't push filters too low in join?
			// join tables scoped left -> right, prune right -> left
			c := children[i]
			child, same, err := pruneWalk(ctx, c)
			if err != nil {
				return nil, transform.SameTree, err
			}
			if !same {
				if newChildren == nil {
					newChildren = make([]sql.Node, len(children))
					copy(newChildren, children)
				}
				newChildren[i] = child
			}
		}

		pop(outerCols, outerStars, beforeUnq)
		pop(aliasCols, aliasStars, beforeUnq)

		if len(newChildren) == 0 {
			return n, transform.SameTree, nil
		}
		if tableAlias, ok := n.(*plan.TableAlias); ok {
			child := newChildren[0]
			if childTableIdNode, ok := child.(plan.TableIdNode); ok {
				n = tableAlias.WithColumns(childTableIdNode.Columns())
			}
		}
		ret, _ := n.WithChildren(ctx, newChildren...)
		return ret, transform.NewTree, nil
	}

	return pruneWalk(ctx, n)
}

// findSubqueryExpr searches for a *plan.Subquery in a single node,
// returning the subquery or nil
func findSubqueryExpr(ctx *sql.Context, n sql.Node) *plan.Subquery {
	var sq *plan.Subquery
	ne, ok := n.(sql.Expressioner)
	if !ok {
		return nil
	}
	for _, e := range ne.Expressions() {
		found := transform.InspectExpr(ctx, e, func(ctx *sql.Context, e sql.Expression) bool {
			if e, ok := e.(*plan.Subquery); ok {
				sq = e
				return true
			}
			return false
		})
		if found {
			return sq
		}
	}
	return nil
}

// hasMatchAgainstExpr searches for an *expression.MatchAgainst within the node's expressions
func hasMatchAgainstExpr(ctx *sql.Context, node sql.Node) bool {
	var foundMatchAgainstExpr bool
	transform.InspectWithOpaque(ctx, node, func(ctx *sql.Context, n sql.Node) (cont bool) {
		if ne, ok := n.(sql.Expressioner); ok {
			for _, expr := range ne.Expressions() {
				stop := transform.InspectExpr(ctx, expr, func(ctx *sql.Context, e sql.Expression) (stop bool) {
					if _, isMatchAgainst := e.(*expression.MatchAgainst); isMatchAgainst {
						foundMatchAgainstExpr = true
						return true
					}
					return false
				})
				if stop {
					return false
				}
			}
		}
		return true
	})
	return foundMatchAgainstExpr
}

// pruneTableCols uses a list of parent dependencies columns and stars
// to prune and return a new table node. We prune a column if no
// parent references the column, no parent projections this table as a
// qualified star, and no parent projects an unqualified star.
func pruneTableCols(
	ctx *sql.Context,
	n *plan.ResolvedTable,
	parentCols map[tableCol]int,
	parentStars map[string]struct{},
	unqualifiedStar bool,
) (sql.Node, transform.TreeIdentity, error) {
	table := getTable(ctx, n)
	ptab, isProjTbl := table.(sql.ProjectedTable)
	if !isProjTbl || plan.IsDualTable(table) {
		return n, transform.SameTree, nil
	}
	if len(ptab.Projections()) > 0 {
		return n, transform.SameTree, nil
	}

	// columns don't need to be pruned if there's a star
	_, selectStar := parentStars[table.Name()]
	if selectStar || unqualifiedStar {
		return n, transform.SameTree, nil
	}

	// pruning VirtualColumnTable underlying tables causes indexing errors when VirtualColumnTable.Projections (which are sql.Expression)
	// are evaluated
	if _, isVCT := n.WrappedTable().(*plan.VirtualColumnTable); isVCT {
		return n, transform.SameTree, nil
	}

	ids := n.Columns().Ordered()
	cols := make([]string, 0)
	var newCols sql.ColSet
	source := strings.ToLower(table.Name())
	for i, col := range table.Schema(ctx) {
		c := tableCol{
			table: source,
			col:   strings.ToLower(col.Name),
		}
		if parentCols[c] > 0 {
			cols = append(cols, c.col)
			newCols.Add(ids[i])
		}
	}
	resTable, err := ptab.WithProjections(ctx, cols)
	if err != nil {
		return n, transform.SameTree, nil
	}
	var ret sql.Node
	ret, err = n.WithTable(ctx, resTable)
	if err != nil {
		return n, transform.SameTree, nil
	}
	ret = ret.(plan.TableIdNode).WithColumns(newCols)

	return ret, transform.NewTree, nil
}

// pruneTableFuncCols prunes |ptf| together with its alias |n|, which holds the
// column IDs and names that parent nodes resolve against.
func pruneTableFuncCols(
	ctx *sql.Context,
	n *plan.TableAlias,
	ptf sql.ProjectedTableFunction,
	parentCols map[tableCol]int,
	parentStars map[string]struct{},
	unqualifiedStar bool,
) (sql.Node, transform.TreeIdentity, error) {
	if _, selectStar := parentStars[strings.ToLower(n.Name())]; selectStar || unqualifiedStar {
		return n, transform.SameTree, nil
	}

	sch := ptf.Schema(ctx)
	ids := n.Columns().Ordered()
	cols := make([]string, 0, len(sch))
	aliasCols := make([]string, 0, len(sch))
	var newCols sql.ColSet
	for i, col := range n.Schema(ctx) {
		if parentCols[newTableCol(n.Name(), col.Name)] > 0 {
			cols = append(cols, sch[i].Name)
			aliasCols = append(aliasCols, col.Name)
			newCols.Add(ids[i])
		}
	}
	if len(cols) == len(sch) {
		return n, transform.SameTree, nil
	}

	newFunc, err := ptf.WithProjections(ctx, cols)
	if err != nil {
		return nil, transform.SameTree, err
	}
	ret, err := n.WithColumnNames(aliasCols).WithColumns(newCols).WithChildren(ctx, newFunc)
	if err != nil {
		return nil, transform.SameTree, err
	}
	return ret, transform.NewTree, nil
}

// gatherOuterCols searches a node's expressions for column
// references and stars.
func gatherOuterCols(ctx *sql.Context, n sql.Node) ([]tableCol, []string, bool) {
	ne, ok := n.(sql.Expressioner)
	if !ok {
		return nil, nil, false
	}

	var cols []tableCol
	var nodeStars []string
	var nodeUnqualifiedStar bool
	for _, e := range ne.Expressions() {
		transform.InspectExpr(ctx, e, func(ctx *sql.Context, e sql.Expression) bool {
			var col tableCol
			switch e := e.(type) {
			case *expression.Alias:
				switch e := e.Child.(type) {
				case *expression.GetField:
					col = newTableCol(e.Table(), e.Name())
				case *expression.UnresolvedColumn:
					col = newTableCol(e.Table(), e.Name())
				default:
				}
			case *expression.GetField:
				col = newTableCol(e.Table(), e.Name())
			case *expression.UnresolvedColumn:
				col = newTableCol(e.Table(), e.Name())
			case *expression.Star:
				if len(e.Table) > 0 {
					nodeStars = append(nodeStars, strings.ToLower(e.Table))
				} else {
					nodeUnqualifiedStar = true
				}
			default:
			}
			if col.col != "" {
				cols = append(cols, col)
			}
			return false
		})
	}

	return cols, nodeStars, nodeUnqualifiedStar
}

// gatherTableAlias bridges two scopes: the parent scope with
// its |parentCols|, and the child data source that is
// accessed through this node's alias name. We return the
// aliased columns qualified with the base table name,
// and stars if applicable.
// TODO: we don't have any tests with the unqualified condition
func gatherTableAlias(
	ctx *sql.Context,
	n sql.Node,
	parentCols map[tableCol]int,
	parentStars map[string]struct{},
	unqualifiedStar bool,
) ([]tableCol, []string) {
	var cols []tableCol
	var nodeStars []string
	switch n := n.(type) {
	case *plan.TableAlias:
		alias := strings.ToLower(n.Name())
		var base string
		if rt, ok := n.Child.(*plan.ResolvedTable); ok {
			base = rt.Name() // TODO: toLower?
		}
		_, starred := parentStars[alias]
		if starred {
			nodeStars = append(nodeStars, base)
		}
		if unqualifiedStar {
			starred = true
		}
		base = strings.ToLower(base)
		for _, col := range n.Schema(ctx) {
			colName := strings.ToLower(col.Name)
			aliasCol := tableCol{
				table: alias,
				col:   colName,
			}
			if starred || parentCols[aliasCol] > 0 {
				// if the outer scope requests an aliased column
				// a table lower in the tree must provide the source
				baseCol := tableCol{
					table: base,
					col:   colName,
				}
				cols = append(cols, baseCol)
			}
		}
		return cols, nodeStars
	default:
	}
	return cols, nodeStars
}
