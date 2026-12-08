package analyzer

import (
	"strings"

	"github.com/dolthub/go-mysql-server/sql"
	"github.com/dolthub/go-mysql-server/sql/expression"
	"github.com/dolthub/go-mysql-server/sql/expression/function/aggregation"
	"github.com/dolthub/go-mysql-server/sql/plan"
	"github.com/dolthub/go-mysql-server/sql/sets"
	"github.com/dolthub/go-mysql-server/sql/transform"
	"github.com/dolthub/go-mysql-server/sql/types"
)

// replaceIdxSort applies an IndexAccess when there is an `OrderBy` over a prefix of any columns with Indexes
func replaceIdxSort(ctx *sql.Context, a *Analyzer, n sql.Node, scope *plan.Scope, sel RuleSelector, qFlags *sql.QueryFlags) (sql.Node, transform.TreeIdentity, error) {
	return replaceIdxSortHelper(ctx, scope, n, nil)
}

// replaceIdxSortHelper walks |node| below |sortNode| and replaces eligible
// table or index scans with ordered index accesses, dropping |sortNode| when
// its ordering is satisfied.
func replaceIdxSortHelper(ctx *sql.Context, scope *plan.Scope, node sql.Node, sortNode *plan.Sort) (sql.Node, transform.TreeIdentity, error) {
	switch n := node.(type) {
	case *plan.Sort:
		sortNode = n // lowest parent sort node
	case *plan.IndexedTableAccess:
		if sortNode == nil {
			return n, transform.SameTree, nil
		}
		if !n.IsStatic() {
			return n, transform.SameTree, nil
		}
		lookup, inRange, err := n.GetLookup(ctx, nil)
		if err != nil {
			return nil, transform.SameTree, err
		}

		if !inRange {
			return n, transform.SameTree, nil
		}

		mysqlRanges, ok := lookup.Ranges.(sql.MySQLRangeCollection)
		if !ok {
			return n, transform.SameTree, nil
		}

		tableAliases, err := getTableAliases(ctx, sortNode, scope)
		if err != nil {
			return n, transform.SameTree, nil
		}
		sortExprs := normalizeExpressions(ctx, tableAliases, nil, sortNode.SortConditions.ToExpressions()...)
		sortAliases := aliasedExpressionsInNode(sortNode)

		constantColumns := constantRanges(ctx, mysqlRanges)
		ok, relevantOrderByColumns := sortExprsMatchIdxColExprsWithConstantColumns(sortExprs, sortAliases, lookup.Index.Expressions(), constantColumns)
		if !ok {
			return n, transform.SameTree, nil
		}
		// if the resulting ranges are overlapping, we cannot drop the sort node
		// it is possible we end up with blocks of rows that intersect
		if hasOverlapping(ctx, sortExprs, mysqlRanges) {
			return n, transform.SameTree, nil
		}

		// if the index is unordered, we can't use it for sorting
		ordered, reverseScan := indexSortOrder(ctx, lookup.Index, sortNode.SortConditions, n.TableNode.UnderlyingTable(), relevantOrderByColumns)
		if !ordered {
			return n, transform.SameTree, nil
		}

		// If the lookup already scans in the needed direction, use it and drop the sort node.
		// Note that |NewTree| triggers replacement of the sort node captured above by the IndexedTableAccess in the
		// block below, when |replaceIdxSortHelper| is called on the children of the sort node. This is a rare case when
		// returning the input node with |NewTree| is valid, but it's confusing and could be rewritten to not require this.
		if reverseScan == lookup.IsReverse {
			return n, transform.NewTree, nil
		}

		// At this point we know we require a reverse range scan. If the index is not reversible, we can't use it for
		// sorting, so don't drop the Sort node.
		if !lookup.Index.(sql.OrderedIndex).Reversible(ctx) {
			return n, transform.SameTree, nil
		}
		lookup = sql.NewIndexLookup(
			lookup.Index,
			mysqlRanges,
			lookup.IsPointLookup,
			lookup.IsEmptyRange,
			lookup.IsSpatialLookup,
			reverseScan,
		)
		newIdxTbl, err := plan.NewStaticIndexedAccessForTableNode(ctx, n.TableNode, lookup)
		if err != nil {
			return nil, transform.SameTree, err
		}
		return newIdxTbl, transform.NewTree, err
	case *plan.ResolvedTable:
		if sortNode == nil {
			return n, transform.SameTree, nil
		}
		table := n.UnderlyingTable()
		idxTbl, ok := table.(sql.IndexAddressableTable)
		if !ok {
			return n, transform.SameTree, nil
		}
		if indexSearchable, ok := table.(sql.IndexSearchableTable); ok && indexSearchable.SkipIndexCosting() {
			return n, transform.SameTree, nil
		}
		tableAliases, err := getTableAliases(ctx, sortNode, scope)
		if err != nil {
			return n, transform.SameTree, nil
		}

		var idx sql.Index
		var reverseScan bool
		idxs, err := idxTbl.GetIndexes(ctx)
		if err != nil {
			return nil, transform.SameTree, err
		}
		sortExprs := normalizeExpressions(ctx, tableAliases, nil, sortNode.SortConditions.ToExpressions()...)
		sortAliases := aliasedExpressionsInNode(sortNode)
		for _, idxCandidate := range idxs {
			if idxCandidate.IsSpatial() {
				continue
			}
			if idxCandidate.IsVector() {
				// TODO: It's possible that we may be able to use vector indexes for point lookups, but not range lookups
				continue
			}
			// The scan built below replaces a scan of the whole table, and a partial index only holds the rows that
			// satisfy its predicate. No filters are known at this point, so a partial index is never eligible.
			if !canUsePartialIndex(idxCandidate, nil) {
				continue
			}
			if !sortExprsMatchIdxColExprs(sortExprs, sortAliases, idxCandidate.Expressions()) {
				continue
			}
			// Some primary keys (like special tables from integrators) are not in order
			ordered, reverse := indexSortOrder(ctx, idxCandidate, sortNode.SortConditions, table, nil)
			if !ordered {
				continue
			}
			// A reverse range scan needs a reversible index
			if reverse && !idxCandidate.(sql.OrderedIndex).Reversible(ctx) {
				continue
			}
			idx, reverseScan = idxCandidate, reverse
			break
		}
		if idx == nil {
			return n, transform.SameTree, nil
		}
		// Create lookup based off of index
		indexBuilder := sql.NewMySQLIndexBuilder(ctx, idx)
		lookup, err := indexBuilder.Build(ctx)
		if err != nil {
			return nil, transform.SameTree, err
		}
		if reverseScan {
			lookup = sql.NewIndexLookup(
				lookup.Index,
				lookup.Ranges.(sql.MySQLRangeCollection),
				lookup.IsPointLookup,
				lookup.IsEmptyRange,
				lookup.IsSpatialLookup,
				true,
			)
		}
		if !idx.CanSupport(ctx, lookup.Ranges.(sql.MySQLRangeCollection).ToRanges()...) {
			return n, transform.SameTree, nil
		}
		nn, err := plan.NewStaticIndexedAccessForTableNode(ctx, n, lookup)
		if err != nil {
			return nil, transform.SameTree, err
		}
		return nn, transform.NewTree, err
	}

	allSame := transform.SameTree
	children := node.Children()
	newChildren := node.Children()
	for i, child := range children {
		var err error
		same := transform.SameTree
		switch c := child.(type) {
		case *plan.Sort, *plan.IndexedTableAccess, *plan.ResolvedTable,
			*plan.Filter, *plan.Limit, *plan.Offset, *plan.Distinct, *plan.TableAlias:
			newChildren[i], same, err = replaceIdxSortHelper(ctx, scope, child, sortNode)
		case *plan.Project:
			var childSort *plan.Sort
			childSort, err = projectSortThroughAliases(ctx, sortNode, c)
			if err != nil {
				return nil, transform.SameTree, err
			}
			newChildren[i], same, err = replaceIdxSortHelper(ctx, scope, child, childSort)
		case *plan.SubqueryAlias:
			if sortNode == nil {
				continue
			}
			sortConditions, sameSortConditions, rwErr := rewriteSortConditions(ctx, sortNode.SortConditions, func(id sql.ColumnId) (sql.Expression, bool) {
				gf, ok := c.ScopeMapping[id]
				return gf, ok
			})
			if rwErr != nil {
				return nil, transform.SameTree, rwErr
			}
			if !sameSortConditions {
				// The Sort node is used to find table aliases, but table aliases can't be found inside SubqueryAlias
				// nodes, so we need to construct a new Sort node with the SubqueryAlias's child
				newSort := plan.NewSort(sortConditions, c.Child)
				newChildren[i], same, err = replaceIdxSortHelper(ctx, scope, child, newSort)
			}
		case *plan.JoinNode:
			// It's (probably) not possible to have Sort as child of Join without Subquery/SubqueryAlias,
			//  and in the case where there is a Subq/SQA it's taken care of through finalizeSubqueries
			if sortNode == nil {
				continue
			}
			// Merge Joins assume that left and right are sorted
			// Cross Joins and Inner Joins are valid for sort removal if left child is sorted
			if !c.JoinType().IsMerge() && !c.JoinType().IsCross() && !c.JoinType().IsInner() {
				continue
			}
			if !isValidSortOrder(sortNode.SortConditions) {
				continue
			}
			newLeft, sameLeft, errLeft := replaceIdxSortHelper(ctx, scope, c.Left(), sortNode)
			if errLeft != nil {
				return nil, transform.SameTree, errLeft
			}
			newRight, sameRight, errRight := replaceIdxSortHelper(ctx, scope, c.Right(), sortNode)
			if errRight != nil {
				return nil, transform.SameTree, errRight
			}
			// Neither child was converted to an IndexedTableAccess, so we can't remove the sort node
			leftIsSorted, rightIsSorted := !sameLeft, !sameRight
			if !leftIsSorted && !rightIsSorted {
				continue
			}
			// No need to check all SortCondition orders because of isValidSortOrder
			isReversed := sortNode.SortConditions[0].Order == sql.Descending
			// If both left and right have been replaced, no need to manually reverse any indexes as they both should be
			// replaced already
			if leftIsSorted && rightIsSorted {
				c.IsReversed = isReversed
				continue
			}
			if c.JoinType().IsCross() || c.JoinType().IsInner() {
				// For cross joins and inner joins, if the right child is sorted, we need to swap
				if !sameRight {
					// Swapping may mess up projections, but
					// eraseProjection will drop any Projections that are now unnecessary and
					// fixExecIndexes will fix any existing Projection GetField indexes.
					newLeft, newRight = newRight, newLeft
				}
			} else {
				// If only one side has been replaced, we need to check if the other side can be reversed
				if (leftIsSorted != rightIsSorted) && isReversed {
					// If descending, then both Indexes must be reversed
					if rightIsSorted {
						newLeft, same, err = buildReverseIndexedTable(ctx, newLeft)
					} else if leftIsSorted {
						newRight, same, err = buildReverseIndexedTable(ctx, newRight)
					}
					if err != nil {
						return nil, transform.SameTree, err
					}
					// If we could not replace the IndexedTableAccess with a reversed one (due to lack of reversible index)
					// same = true, so just continue
					if same {
						continue
					}
					c.IsReversed = true
				}
			}
			newChildren[i], err = c.WithChildren(ctx, newLeft, newRight)
			if err != nil {
				return nil, transform.SameTree, err
			}
			allSame = false
		}
		if err != nil {
			return nil, transform.SameTree, err
		}
		allSame = allSame && same
	}
	if allSame {
		return node, transform.SameTree, nil
	}
	// if sort node was replaced with indexed access, drop sort node
	if node == sortNode {
		return newChildren[0], transform.NewTree, nil
	}
	newNode, err := node.WithChildren(ctx, newChildren...)
	if err != nil {
		return nil, transform.SameTree, err
	}
	return newNode, transform.NewTree, nil
}

// projectSortThroughAliases rewrites |sortNode| to replace alias references
// defined by |proj| with their underlying expressions, matching by column ID.
func projectSortThroughAliases(ctx *sql.Context, sortNode *plan.Sort, proj *plan.Project) (*plan.Sort, error) {
	if sortNode == nil {
		return nil, nil
	}
	var aliasByID map[sql.ColumnId]sql.Expression
	for _, projExpr := range proj.Projections {
		if alias, ok := projExpr.(*expression.Alias); ok && alias.Id() != 0 {
			if aliasByID == nil {
				aliasByID = make(map[sql.ColumnId]sql.Expression)
			}
			aliasByID[alias.Id()] = alias.Child
		}
	}
	if len(aliasByID) == 0 {
		return sortNode, nil
	}
	sortConditions, same, err := rewriteSortConditions(ctx, sortNode.SortConditions, func(id sql.ColumnId) (sql.Expression, bool) {
		expr, ok := aliasByID[id]
		return expr, ok
	})
	if err != nil {
		return nil, err
	}
	if same {
		return sortNode, nil
	}
	return plan.NewSort(sortConditions, proj.Child), nil
}

// rewriteSortConditions substitutes each GetField in |scs| using |lookup| and
// returns the rewritten conditions with whether any expression changed.
func rewriteSortConditions(ctx *sql.Context, scs sql.SortConditions, lookup func(sql.ColumnId) (sql.Expression, bool)) (sql.SortConditions, transform.TreeIdentity, error) {
	rewritten := make(sql.SortConditions, len(scs))
	same := transform.SameTree
	for i, sc := range scs {
		expr, sameExpr, err := transform.Expr(ctx, sc.Expr, func(ctx *sql.Context, e sql.Expression) (sql.Expression, transform.TreeIdentity, error) {
			if gt, ok := e.(*expression.GetField); ok {
				if repl, ok := lookup(gt.Id()); ok {
					return repl, transform.NewTree, nil
				}
			}
			return e, transform.SameTree, nil
		})
		if err != nil {
			return nil, transform.SameTree, err
		}
		if sameExpr {
			rewritten[i] = sc
		} else {
			same = transform.NewTree
			rewritten[i] = sql.SortCondition{
				Expr:         expr,
				NullOrdering: sc.NullOrdering,
				Order:        sc.Order,
			}
		}
	}
	return rewritten, same, nil
}

// buildReverseIndexedTable will attempt to take the lookup from an IndexedTableAccess, and return a new
// IndexedTableAccess with the lookup reversed.
func buildReverseIndexedTable(ctx *sql.Context, node sql.Node) (sql.Node, transform.TreeIdentity, error) {
	return transform.Node(ctx, node, func(ctx *sql.Context, n sql.Node) (sql.Node, transform.TreeIdentity, error) {
		switch idxTbl := n.(type) {
		case *plan.IndexedTableAccess:
			lookup, inRange, err := idxTbl.GetLookup(ctx, nil)
			if err != nil {
				return nil, transform.SameTree, err
			}

			if !inRange {
				return n, transform.SameTree, nil
			}

			// if the index is not reversible, do nothing
			if ordIdx, isOrdIdx := lookup.Index.(sql.OrderedIndex); !isOrdIdx || !ordIdx.Reversible(ctx) || ordIdx.Order(ctx) == sql.IndexOrderNone {
				return n, transform.SameTree, nil
			}
			lookup = sql.NewIndexLookup(
				lookup.Index,
				lookup.Ranges.(sql.MySQLRangeCollection),
				lookup.IsPointLookup,
				lookup.IsEmptyRange,
				lookup.IsSpatialLookup,
				true,
			)
			newIdxTbl, err := plan.NewStaticIndexedAccessForTableNode(ctx, idxTbl.TableNode, lookup)
			if err != nil {
				return nil, transform.SameTree, err
			}
			return newIdxTbl, transform.NewTree, nil
		default:
			return n, transform.SameTree, nil
		}
	})
}

// replaceSortedMinMax replaces a MIN or MAX aggregate over a sorted index with a LIMIT 1 over an IndexedTableAccess
func replaceSortedMinMax(ctx *sql.Context, a *Analyzer, node sql.Node, scope *plan.Scope, sel RuleSelector, qFlags *sql.QueryFlags) (sql.Node, transform.TreeIdentity, error) {
	if !FlagIsSet(qFlags, sql.QFlagAggregation) {
		return node, transform.SameTree, nil
	}

	return transform.Node(ctx, node, func(ctx *sql.Context, n sql.Node) (sql.Node, transform.TreeIdentity, error) {
		// project with groupby child
		proj, ok := n.(*plan.Project)
		if !ok {
			return n, transform.SameTree, nil
		}
		gb, ok := proj.Child.(*plan.GroupBy)
		if !ok {
			return n, transform.SameTree, nil
		}
		// TODO: optimize when there are multiple aggregations; use LATERAL JOINS
		if len(gb.SelectDeps) != 1 {
			return n, transform.SameTree, nil
		}

		// TODO: support secondary indexes
		var pkIdx sql.Index
		// constantColumns is the set of index columns that are constrained to constant values.
		var constantColumns sets.FastIntSet
		switch t := gb.Child.(type) {
		case *plan.IndexedTableAccess:
			if _, ok := t.Table.(sql.IndexAddressableTable); ok {
				idx := t.Index()
				if idx.ID() != "PRIMARY" {
					return n, transform.SameTree, nil
				}
				pkIdx = idx
				lookup, inRange, err := t.GetLookup(ctx, nil)
				if err != nil {
					return nil, transform.SameTree, err
				}

				if !inRange {
					return n, transform.SameTree, nil
				}

				mysqlRanges, ok := lookup.Ranges.(sql.MySQLRangeCollection)
				if !ok {
					return n, transform.SameTree, nil
				}

				constantColumns = constantRanges(ctx, mysqlRanges)
			}
		case *plan.ResolvedTable:
			if tbl, ok := t.UnderlyingTable().(sql.IndexAddressableTable); ok {
				idx, err := getPKIndex(ctx, tbl)
				if err != nil {
					return nil, transform.SameTree, err
				}
				if idx == nil {
					return n, transform.SameTree, nil
				}
				pkIdx = idx
			}
		default:
			return n, transform.SameTree, nil
		}

		if pkIdx == nil {
			return n, transform.SameTree, nil
		}

		// generate sort condition from aggregations
		var sortBy sql.SortCondition
		switch agg := gb.SelectDeps[0].(type) {
		case *aggregation.Max:
			gf, ok := agg.Child.(*expression.GetField)
			if !ok {
				return n, transform.SameTree, nil
			}
			sortBy = sql.SortCondition{
				Expr:  gf,
				Order: sql.Descending,
			}
		case *aggregation.Min:
			gf, ok := agg.Child.(*expression.GetField)
			if !ok {
				return n, transform.SameTree, nil
			}
			sortBy = sql.SortCondition{
				Expr:  gf,
				Order: sql.Ascending,
			}
		default:
			return n, transform.SameTree, nil
		}

		pkCols := pkIdx.Expressions()
		if len(pkCols) < 1 {
			return n, transform.SameTree, nil
		}

		// GROUP BY, if present, must only group by columns known to be constant.
		if !allGroupByColumnsAreConstant(gb.GroupByExprs, pkCols, constantColumns) {
			return n, transform.SameTree, nil
		}

		// find the aggregated column
		var colIdx int
		for colIdx = 0; colIdx < len(pkCols); colIdx++ {
			if strings.EqualFold(pkCols[colIdx], sortBy.Expr.String()) {
				break
			}
			if !constantColumns.Contains(colIdx) {
				// A non-constant column appears before the aggregated column in the index.
				return n, transform.SameTree, nil
			}
		}

		// The replaceIdxSort rule does not work for GroupBy nodes due to how it can be nested and/or nest around a Sort
		// node so replaceIdxSortHelper must be called now to transform a LIMIT 1 ORDER BY into a LIMIT 1 over an
		// IndexedTableAccess
		idxSort, _, err := replaceIdxSortHelper(ctx, scope, plan.NewLimit(expression.NewLiteral(1, types.Int64), plan.NewSort(sql.SortConditions{sortBy}, gb.Child)), nil)
		if err != nil {
			return nil, transform.SameTree, err
		}
		newGb, err := gb.WithChildren(ctx, idxSort)
		if err != nil {
			return nil, transform.SameTree, err
		}
		newProj, err := proj.WithChildren(ctx, newGb)
		if err != nil {
			return nil, transform.SameTree, err
		}
		return newProj, transform.NewTree, nil
	})
}

func sortExprsMatchIdxColExprs(sortExprs []sql.Expression, sortAliases map[string]string, idxColExprs []string) bool {
	ok, _ := sortExprsMatchIdxColExprsWithConstantColumns(sortExprs, sortAliases, idxColExprs, sets.FastIntSet{})
	return ok
}

type indexAndOrderByOffsets struct {
	indexOffset   int
	orderByOffset int
}

// sortExprsMatchIdxColExprs checks if the SortCondition expressions in a Sort node match the index column expressions.
// It returns a list of index-offset / sort-exprs-offset pairs, where each pair represents a non-trivial sort expression
// and its corresponding non-trivial indexed column offset (a sort expression or index column is "trivial" if it is known
// to have a constant value.
func sortExprsMatchIdxColExprsWithConstantColumns(sortExprs []sql.Expression, sortAliases map[string]string, idxColExprs []string, constantColumns sets.FastIntSet) (ok bool, orderByColumns []indexAndOrderByOffsets) {
	if len(sortExprs) > len(idxColExprs) {
		return false, nil
	}

	matchesExprAlias := func(idxColExpr, exprName string) bool {
		alias, ok := sortAliases[strings.ToLower(idxColExpr)]
		matchesSortAlias := ok && alias == exprName
		return matchesSortAlias || strings.EqualFold(idxColExpr, exprName)
	}

	sortExprIdx := 0
	// A sort expression that doesn't match the next column is allowed if it matches a later column that is constant.
	// We track these expressions as we encounter them so that we can verify them at the end.
	outOfOrderSortExpressions := make(map[string]struct{}, len(sortExprs))
	for idxColExprIdx, idxColExpr := range idxColExprs {
		if sortExprIdx >= len(sortExprs) {
			break
		}
		sortExpr := sortExprs[sortExprIdx]
		var exprName string
		if alias, ok := sortExpr.(*expression.Alias); ok {
			exprName = alias.Child.String()
		} else {
			exprName = sortExpr.String()
		}
		if matchesExprAlias(idxColExpr, exprName) {
			// The sort expression matches a column. If the column isn't constant, add it to the return set for additional
			// validation. If it is constant, we can safely ignore the sort expression and the index column.
			if !constantColumns.Contains(idxColExprIdx) {
				orderByColumns = append(orderByColumns, indexAndOrderByOffsets{indexOffset: idxColExprIdx, orderByOffset: sortExprIdx})
			}
			sortExprIdx++
			continue
		}
		// If the sort expression doesn't match the next column in the index, but the index column is constant,
		// we can skip that index column.
		if constantColumns.Contains(idxColExprIdx) {
			continue
		}
		// The sort expression did not match the next column. Track it so we can see if it matches a constant column
		// elsewhere in the index.
		outOfOrderSortExpressions[exprName] = struct{}{}
	}
	// The remaining sort expressions did not match any index columns
	for sortExprIdx < len(sortExprs) {
		var exprName string
		sortExpr := sortExprs[sortExprIdx]
		if alias, ok := sortExpr.(*expression.Alias); ok {
			exprName = alias.Child.String()
		} else {
			exprName = sortExpr.String()
		}
		outOfOrderSortExpressions[exprName] = struct{}{}
		sortExprIdx++
	}
	if len(outOfOrderSortExpressions) == 0 {
		return true, orderByColumns
	}
	// We can still remove the Sort Node if every outstanding sort expression is on a column with a constant value
	// TODO: This can only check if the outstanding sort expression match an index column with a constant value,
	// and will not detect expressions matching non-index columns. A better solution would be a separate pass that runs
	// before this, to remove SORT BY expressions on any constant column.
	for exprName := range outOfOrderSortExpressions {
		found := false
		var idxColExprIdx int
		var idxColExpr string
		for idxColExprIdx, idxColExpr = range idxColExprs {
			if matchesExprAlias(idxColExpr, exprName) {
				found = true
				break
			}
		}
		if !found {
			return false, nil
		}
		if !constantColumns.Contains(idxColExprIdx) {
			return false, nil
		}
	}
	return true, orderByColumns
}

// indexSortOrder returns whether a scan of `idx` returns rows sorted by `scs`, whose expressions must already match the
// leading index columns, and whether that scan must run in reverse. A column requested in the direction it is stored
// in, whether ascending or descending, is served by a forward scan. A column requested in the opposite direction needs
// a reverse scan, which every requested column must then agree on. NULL placement is only checked for nullable columns
// of `table`.
// If relevantOrderByColumns is not nil, each element describes each relevant offset into the order-by expression and its
// corresponding offset into the index. All other parts of the ORDER BY and the rest of the index can be safely ignored.
func indexSortOrder(ctx *sql.Context, idx sql.Index, scs sql.SortConditions, table sql.Table, relevantOrderByColumns []indexAndOrderByOffsets) (ordered, reverseScan bool) {
	ordIdx, isOrdIdx := idx.(sql.OrderedIndex)
	if !isOrdIdx {
		return false, false
	}
	colOrders := sql.IndexColumnOrders(ctx, idx)
	if colOrders == nil && ordIdx.Order(ctx) == sql.IndexOrderNone {
		return false, false
	}
	validateColumn := func(sc sql.SortCondition, indexExpr string, colOrder sql.IndexColumnOrder) (bool, bool) {
		descending := sc.Order == sql.Descending
		reverseScan := descending != colOrder.Descending
		// NullsFirst sorts NULL as the smallest value, so NULLs lead an ascending sort and trail a descending one
		wantNullsLast := (sc.NullOrdering == sql.NullsLast) != descending
		if wantNullsLast != (colOrder.NullsLast != reverseScan) {
			col := plan.GetColumnFromIndexExpr(ctx, indexExpr, table)
			if col == nil || col.Nullable {
				return false, false
			}
		}
		return true, reverseScan
	}

	exprs := idx.Expressions()
	if relevantOrderByColumns == nil {
		for i, sc := range scs {
			indexExpr := exprs[i]
			var colOrder sql.IndexColumnOrder
			if i < len(colOrders) {
				colOrder = colOrders[i]
			}
			ok, descending := validateColumn(sc, indexExpr, colOrder)
			if !ok {
				return false, false
			}
			if i == 0 {
				reverseScan = descending
			} else if reverseScan != descending {
				return false, false
			}
		}
	} else {
		first := true
		for _, indexAndOrderByOffset := range relevantOrderByColumns {
			i := indexAndOrderByOffset.indexOffset
			indexExpr := exprs[i]
			var colOrder sql.IndexColumnOrder
			if i < len(colOrders) {
				colOrder = colOrders[i]
			}
			sc := scs[indexAndOrderByOffset.orderByOffset]
			ok, reverseScanColumn := validateColumn(sc, indexExpr, colOrder)
			if !ok {
				return false, false
			}
			if first {
				reverseScan = reverseScanColumn
				first = false
			} else if reverseScan != reverseScanColumn {
				return false, false
			}
		}
	}
	return true, reverseScan
}

// isValidSortOrder checks if all the sortConditions are same order type
func isValidSortOrder(scs sql.SortConditions) bool {
	for _, sc := range scs {
		// TODO: could generalize this to more monotonic expressions.
		//   For example, order by x+1 is ok, but order by mod(x) is not
		if scs[0].Order != sc.Order {
			return false
		}
	}
	return true
}

// constantRanges computes the set of index columns that are constrained to a single constant value.
// These columns do not affect row ordering and can be skipped when matching ORDER BY expressions to index columns.
func constantRanges(ctx *sql.Context, ranges sql.MySQLRangeCollection) (result sets.FastIntSet) {
	if len(ranges) != 1 {
		return result
	}
	for i, rce := range ranges[0] {
		if isEqualityRangeColumnExpr(ctx, rce) {
			result.Add(i)
		}
	}
	return result
}

// isEqualityRangeColumnExpr checks if a MySQLRangeColumnExpr represents a
// point/equality range (e.g. col = 1).
func isEqualityRangeColumnExpr(ctx *sql.Context, rce sql.MySQLRangeColumnExpr) bool {
	if rce.Type() != sql.RangeType_ClosedClosed {
		return false
	}
	lower, lOk := rce.LowerBound.(sql.Below)
	upper, uOk := rce.UpperBound.(sql.Above)
	if !lOk || !uOk {
		return false
	}
	cmp, err := rce.Typ.Compare(ctx, lower.Key, upper.Key)
	return err == nil && cmp == 0
}

// allGroupByColumnsAreConstant validates that all GROUP BY expressions
// correspond to columns in the equality-constrained prefix of the index.
func allGroupByColumnsAreConstant(groupByExprs []sql.Expression, pkCols []string, constantColumns sets.FastIntSet) bool {
	for _, gbExpr := range groupByExprs {
		gf, ok := gbExpr.(*expression.GetField)
		if !ok {
			return false
		}
		found := false
		for i := 0; i < len(pkCols); i++ {
			if strings.EqualFold(pkCols[i], gf.String()) {
				if constantColumns.Contains(i) {
					found = true
					break
				} else {
					return false
				}
			}
		}
		if !found {
			return false
		}
	}
	return true
}

// hasOverlapping checks if the ranges in a RangeCollection that are part of the sortfield exprs are overlapping
// This function assumes that the sort field exprs are a valid prefix of the index columns
func hasOverlapping(ctx *sql.Context, sfExprs []sql.Expression, ranges sql.MySQLRangeCollection) bool {
	for si := range sfExprs {
		for ri := 0; ri < len(ranges)-1; ri++ {
			for rj := ri + 1; rj < len(ranges); rj++ {
				if _, overlaps, _ := ranges[ri][si].Overlaps(ctx, ranges[rj][si]); overlaps {
					return true
				}
			}
		}
	}
	return false
}

// getPKIndex returns the primary key index of an IndexAddressableTable
func getPKIndex(ctx *sql.Context, idxTbl sql.IndexAddressableTable) (sql.Index, error) {
	idxs, err := idxTbl.GetIndexes(ctx)
	if err != nil {
		return nil, err
	}
	for _, idx := range idxs {
		if idx.ID() == "PRIMARY" {
			return idx, nil
		}
	}
	return nil, nil
}
