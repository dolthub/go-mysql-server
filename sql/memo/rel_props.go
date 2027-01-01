// Copyright 2023 Dolthub, Inc.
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

package memo

import (
	"errors"
	"fmt"
	"math"
	"strings"

	"github.com/dolthub/go-mysql-server/sql/sets"

	"github.com/dolthub/go-mysql-server/sql"
	"github.com/dolthub/go-mysql-server/sql/expression"
	"github.com/dolthub/go-mysql-server/sql/plan"
	"github.com/dolthub/go-mysql-server/sql/stats"
	"github.com/dolthub/go-mysql-server/sql/transform"
	"github.com/dolthub/go-mysql-server/sql/types"
)

// relProps are relational attributes shared by all plans in an expression
// group (see: ExprGroup).
type relProps struct {
	outputCols   sql.ColSet
	reqIdxCols   sql.ColSet
	inputTables  sets.FastIntSet
	outputTables sets.FastIntSet
	stat         sql.Statistic
	Limit        sql.Expression
	Offset       sql.Expression
	grp          *ExprGroup
	fds          *sql.FuncDepSet
	// transitiveEquivs are the column equivalences that hold through chains of filters. Unlike the equivalences in |fds|,
	// they exclude equalities that convert a column to another type. See isTransitiveEquality.
	transitiveEquivs *sql.EquivSets
	tableNodes       []plan.TableIdNode
	sort             sql.SortConditions
	Distinct         distinctOp
	DistinctOn       []sql.Expression
}

func newRelProps(ctx *sql.Context, rel RelExpr) *relProps {
	p := &relProps{
		grp: rel.Group(),
	}
	switch r := rel.(type) {
	case *EmptyTable:
		if r.TableIdNode().Columns().Len() > 0 {
			p.outputCols = r.TableIdNode().Columns()
			p.populateFds(ctx)
			p.populateOutputTables()
			p.populateInputTables()
			return p
		}
	case *SetOp:
	case SourceRel:
		n := r.TableIdNode()

		p.outputCols = n.Columns()

		columnIds := n.Columns().Ordered()

		var table sql.Table
		switch n := n.(type) {
		case *plan.TableAlias:
			if tn, ok := n.Child.(sql.TableNode); ok {
				table = tn.UnderlyingTable()
			}
		case sql.TableNode:
			table = n.UnderlyingTable()
		}
		var requiredIndexCols sql.ColSet
		if table != nil {
			if irt, ok := table.(sql.IndexRequired); ok {
				cols := irt.RequiredPredicates()
				for _, c := range cols {
					i := n.Schema(ctx).IndexOfColName(c)
					requiredIndexCols.Add(columnIds[i])
				}
			}
		}
		p.reqIdxCols = requiredIndexCols
	default:
	}

	p.populateRequiredIdxCols()
	p.populateFds(ctx)
	p.populateTransitiveEquivs(ctx)
	p.populateOutputTables()
	p.populateInputTables()
	return p
}

// idxExprsColumns returns the column names used in an index's expressions.
// Identifiers are ambiguous.
func idxExprsColumns(idx sql.Index) []string {
	exprs := idx.Expressions()
	columns := make([]string, len(exprs))
	// prefix includes table name and '.' character
	prefixLen := len(idx.Table()) + 1
	for i, e := range exprs {
		colName := e[prefixLen:]
		columns[i] = strings.ToLower(colName)
	}
	return columns
}

func (p *relProps) SetStats(s sql.Statistic) {
	p.stat = s
}

func (p *relProps) GetStats() sql.Statistic {
	return p.stat
}

func (p *relProps) populateRequiredIdxCols() {
	switch rel := p.grp.First.(type) {
	case *Distinct:
		p.reqIdxCols = rel.Child.RelProps.reqIdxCols
	case *Project:
		p.reqIdxCols = rel.Child.RelProps.reqIdxCols
	case *Filter:
		p.reqIdxCols = rel.Child.RelProps.reqIdxCols
	}
}

func (p *relProps) populateFds(ctx *sql.Context) {
	var fds *sql.FuncDepSet
	switch rel := p.grp.First.(type) {
	case JoinRel:
		jp := rel.JoinPrivate()
		switch {
		case jp.Op.IsCross():
			fds = sql.NewCrossJoinFDs(jp.Left.RelProps.FuncDeps(ctx), jp.Right.RelProps.FuncDeps(ctx))
		case jp.Op.IsLeftOuter():
			fds = sql.NewLeftJoinFDs(jp.Left.RelProps.FuncDeps(ctx), jp.Right.RelProps.FuncDeps(ctx), getEquivs(jp.Filter))
		case jp.Op.IsAnti():
			// An anti join returns left rows that have no match on the right. Its
			// filters describe the matches that are excluded, so they hold for no
			// row of this relation and nothing can be inferred from them.
			fds = sql.NewAntiJoinFDs(jp.Left.RelProps.FuncDeps(ctx))
		default:
			fds = sql.NewInnerJoinFDs(jp.Left.RelProps.FuncDeps(ctx), jp.Right.RelProps.FuncDeps(ctx), getEquivs(jp.Filter))
		}
	case *Max1Row:
		all := rel.Child.RelProps.FuncDeps(ctx).All()
		notNull := rel.Child.RelProps.FuncDeps(ctx).NotNull()
		fds = sql.NewMax1RowFDs(all, notNull)
	case *EmptyTable:
		fds = &sql.FuncDepSet{}
	case SourceRel:
		n := rel.TableIdNode()
		all := n.Columns()

		sch := allTableCols(ctx, rel)
		var notNull sql.ColSet
		j := 0
		for id, hasNext := all.Next(1); hasNext; id, hasNext = all.Next(id + 1) {
			if !sch[j].Nullable {
				notNull.Add(id)
			}
			j++
		}

		var indexes []sql.Index
		switch n := rel.(type) {
		case *TableAlias:
			rt, ok := n.Table.Child.(sql.TableNode)
			if !ok {
				break
			}
			table := rt.UnderlyingTable()
			indexableTable, ok := table.(sql.IndexAddressableTable)
			if !ok {
				break
			}
			indexes, _ = indexableTable.GetIndexes(ctx)
		case *TableScan:
			table := n.Table.(sql.TableNode).UnderlyingTable()
			indexableTable, ok := table.(sql.IndexAddressableTable)
			if !ok {
				break
			}
			indexes, _ = indexableTable.GetIndexes(ctx)
		default:
		}

		ids := all.Ordered()

		var strictKeys []sql.ColSet
		var laxKeys []sql.ColSet
		var indexesNorm []*Index
		for _, idx := range indexes {
			valid := true
			// strict if primary key or all nonNull and unique
			columns := idxExprsColumns(idx)
			strict := true
			normIdx := &Index{idx: idx, cols: make([]sql.ColumnId, len(columns)), order: sql.IndexOrderNone}
			if oidx, ok := idx.(sql.OrderedIndex); ok {
				normIdx.order = oidx.Order(ctx)
			}
			for i, c := range columns {
				ord := sch.IndexOfColName(strings.ToLower(c))
				if ord == -1 {
					normIdx.cols = normIdx.cols[:i]
					valid = false
					break
				}

				colId := ids[ord]
				normIdx.set.Add(colId)
				normIdx.cols[i] = colId
				if !notNull.Contains(colId) {
					strict = false
				}
			}
			if !idx.IsUnique() || !valid {
				// not an FD
			} else if strict {
				strictKeys = append(strictKeys, normIdx.set)
			} else {
				laxKeys = append(laxKeys, normIdx.set)
			}
			indexesNorm = append(indexesNorm, normIdx)
		}
		rel.SetIndexes(indexesNorm)
		fds = sql.NewTablescanFDs(all, strictKeys, laxKeys, notNull)
	case *Filter:
		var notNull sql.ColSet
		var constant sql.ColSet
		var equiv [][2]sql.ColumnId
		for _, f := range rel.Filters {
			if left, right, ok := equalityOperands(f, false); ok {
				if l, ok := left.(*expression.GetField); ok {
					switch r := right.(type) {
					case *expression.GetField:
						equiv = append(equiv, [2]sql.ColumnId{l.Id(), r.Id()})
					case *expression.Literal:
						constant.Add(l.Id())
						if r.Value() != nil {
							notNull.Add(l.Id())
						}
					}
				}
				if r, ok := right.(*expression.GetField); ok {
					switch l := left.(type) {
					case *expression.GetField:
						equiv = append(equiv, [2]sql.ColumnId{l.Id(), r.Id()})
					case *expression.Literal:
						constant.Add(r.Id())
						if l.Value() != nil {
							notNull.Add(r.Id())
						}
					}
				}
				continue
			}
			switch f := f.(type) {
			case *expression.Not:
				child, ok := f.Child.(sql.IsNullExpression)
				if ok {
					col, ok := child.Children()[0].(*expression.GetField)
					if ok {
						notNull.Add(col.Id())
					}
				}
			case sql.IsNotNullExpression:
				col, ok := f.Children()[0].(*expression.GetField)
				if ok {
					notNull.Add(col.Id())
				}
			}
		}
		fds = sql.NewFilterFDs(rel.Child.RelProps.FuncDeps(ctx), notNull, constant, equiv)
	case *Project:
		var projCols sql.ColSet
		for _, e := range rel.Projections {
			cols, _, _ := getExprScalarProps(ctx, e)
			projCols = projCols.Union(cols)
		}
		fds = sql.NewProjectFDs(rel.Child.RelProps.FuncDeps(ctx), projCols, false)
	case *Distinct:
		fds = sql.NewProjectFDs(rel.Child.RelProps.FuncDeps(ctx), rel.Child.RelProps.FuncDeps(ctx).All(), true)
	default:
		rel.Group().m.HandleErr(fmt.Errorf("unsupported relProps type: %T", rel))
	}
	p.fds = fds
}

// populateTransitiveEquivs collects |transitiveEquivs| from the filters of this relation and its children.
func (p *relProps) populateTransitiveEquivs(ctx *sql.Context) {
	p.transitiveEquivs = &sql.EquivSets{}
	switch rel := p.grp.First.(type) {
	case JoinRel:
		jp := rel.JoinPrivate()
		addEquivSets(p.transitiveEquivs, jp.Left.RelProps.transitiveEquivs)
		addEquivSets(p.transitiveEquivs, jp.Right.RelProps.transitiveEquivs)
		if !jp.Op.IsAnti() {
			// Anti join filters don't hold for the rows an anti join returns, so
			// they can't imply equalities between the columns of those rows.
			addTransitiveEquivs(ctx, p.transitiveEquivs, jp.Filter)
		}
	case *Filter:
		addEquivSets(p.transitiveEquivs, rel.Child.RelProps.transitiveEquivs)
		addTransitiveEquivs(ctx, p.transitiveEquivs, rel.Filters)
	case *Project:
		addEquivSets(p.transitiveEquivs, rel.Child.RelProps.transitiveEquivs)
	case *Distinct:
		addEquivSets(p.transitiveEquivs, rel.Child.RelProps.transitiveEquivs)
	case *Max1Row:
		addEquivSets(p.transitiveEquivs, rel.Child.RelProps.transitiveEquivs)
	}
}

func (m *Memo) CardMemoGroups(ctx *sql.Context, g *ExprGroup) {
	// card checking is called after indexScans and lookups joins are generated,
	// both of which have metadata that makes cardinality estimation more
	// accurate.
	if g.RelProps.stat != nil {
		return
	}
	for g := range g.children {
		m.CardMemoGroups(ctx, g)
	}
	s := m.statsForRel(ctx, g.First)
	g.RelProps.SetStats(s)
}

func (m *Memo) statsForRel(ctx *sql.Context, rel RelExpr) sql.Statistic {
	m.Tracer.PushDebugContext("statsForRel")
	defer m.Tracer.PopDebugContext()

	var stat sql.Statistic
	switch rel := rel.(type) {
	case JoinRel:
		// different joins use different ways to estimate cardinality of outputs
		jp := rel.JoinPrivate()
		left := jp.Left.RelProps.GetStats()
		right := jp.Right.RelProps.GetStats()

		distinct := math.Max(float64(left.DistinctCount()), float64(right.DistinctCount()))
		if distinct == 0 {
			m := math.Max(float64(left.RowCount()), float64(right.RowCount()))
			distinct = m * .80
		}
		// Two sides estimated at no rows leave no distinct values either; one
		// keeps the selectivity finite, so the cardinality is 0 rather than
		// 0 * +Inf, a NaN that converts to a different uint64 per architecture.
		distinct = math.Max(1, distinct)

		// Assume that the smaller set is surjective onto the larger set, and at least one of the sets is uniformly distributed.
		// If so, then the odds that a random element of each set matches can be computed as:
		selectivity := 1.0 / float64(distinct)

		var injective bool
		var smallestLeft sql.Statistic
		var mergeStats sql.Statistic
		var n RelExpr = rel
		var done bool
		for n != nil && !done {
			switch n := n.(type) {
			case *LeftJoin:
				// If we have an injective lookup or a merge, use those stats instead.
				// Otherwise, joins impose a minimum row count.
				if injective || !stats.Empty(mergeStats) {
					done = true
					continue
				}
				rs := float64(right.RowCount()) * selectivity
				card := float64(left.RowCount()) * max(1.0, rs)
				return &stats.Statistic{RowCnt: uint64(card)}
			case *FullOuterJoin:
				// If we have an injective lookup or a merge, use those stats instead.
				// Otherwise, joins impose a minimum row count.
				if injective || !stats.Empty(mergeStats) {
					done = true
					continue
				}
				card := max(
					float64(left.RowCount())*max(1.0, float64(right.RowCount())*selectivity),
					float64(right.RowCount())*max(1.0, float64(left.RowCount())*selectivity),
				)
				return &stats.Statistic{RowCnt: uint64(card)}
			case *LookupJoin:
				if n.Injective {
					injective = true
					if smallestLeft == nil || n.Left.RelProps.GetStats().RowCount() < smallestLeft.RowCount() {
						smallestLeft = n.Left.RelProps.GetStats()
					}
				}
			case *MergeJoin:
				// If the children have filtered index scan execution options, we can
				// transfer the filter selectivity estimates from the range scans to
				// the merge join indexes.
				var leftChildStats, rightChildStats sql.Statistic
				if lIdx, ok := n.Left.First.(*IndexScan); ok {
					leftChildStats = lIdx.Stats
				}
				if rIdx, ok := n.Right.First.(*IndexScan); ok {
					rightChildStats = rIdx.Stats
				}

				// merge join indexes have to be sorted on the prefix, so at
				// least the length-1 prefix are comparable.
				// todo: better way to find the complete prefix match
				prefixLen := 1
				mStat, err := getJoinStats(ctx, n.InnerScan.Stats, n.OuterScan.Stats, leftChildStats, rightChildStats, prefixLen)
				if err != nil {
					n.Group().m.HandleErr(err)
				}
				if mergeStats == nil {
					mergeStats = mStat
				} else if mStat != nil && mStat.RowCount() < mergeStats.RowCount() {
					// keep the most restrictive join cardinality estimation
					mergeStats = mStat
				}
			default:
				done = true
			}
			n = n.Next()
		}

		// A join that is injective imposes a maximum row count.
		// The actual row count may be smaller. This is handled in computing |smallestLeft|.
		emptyStats := stats.Empty(mergeStats)
		if emptyStats && injective {
			return smallestLeft
		} else if !emptyStats && injective {
			if smallestLeft.RowCount() <= mergeStats.RowCount() {
				return smallestLeft
			} else {
				return mergeStats
			}
		} else if !emptyStats {
			return mergeStats
		}

		card := float64(left.RowCount()*right.RowCount()) * selectivity
		return &stats.Statistic{RowCnt: uint64(card)}

	case *Max1Row:
		stat = &stats.Statistic{RowCnt: 1}

	case *EmptyTable:
		stat = &stats.Statistic{RowCnt: 0}

	case *IndexScan:
		if rel.Stats != nil {
			if len(rel.Stats.Histogram()) > 0 {
				return rel.Stats
			} else if fds := rel.Stats.FuncDeps(); fds != nil && fds.HasMax1Row() {
				return rel.Stats
			} else if rel.Stats.RowCount() > 0 {
				// don't accidentally round to zero
				newRows := uint64(math.Max(1, float64(rel.Stats.RowCount())/2))
				newDistinct := uint64(math.Max(1, float64(rel.Stats.DistinctCount())/2))
				return rel.Stats.WithRowCount(newRows).WithDistinctCount(newDistinct)
			}
		}
		stat = &stats.Statistic{RowCnt: 1}

	case *Values:
		stat = &stats.Statistic{RowCnt: uint64(len(rel.Table.ExpressionTuples))}

	case *TableFunc:
		// todo: have table function do their own row count estimations
		// table functions usually cheaper than subqueries
		stat = &stats.Statistic{RowCnt: defaultTableSize / 2}

	case SourceRel:
		var table sql.Table
		var dbName string
		switch tn := rel.TableIdNode().(type) {
		case sql.TableNode:
			table = tn.UnderlyingTable()
			dbName = tn.Database().Name()
		case *plan.TableAlias:
			if tn, ok := tn.Child.(sql.TableNode); ok {
				dbName = tn.Database().Name()
				table = tn.UnderlyingTable()
			} else {
				return &stats.Statistic{RowCnt: defaultTableSize}
			}
		default:
			return &stats.Statistic{RowCnt: defaultTableSize}
		}
		if prov := rel.Group().m.StatsProvider(); prov != nil {
			if card, err := prov.RowCount(ctx, sql.TableSchemaName(table), dbName, table); err == nil {
				return &stats.Statistic{RowCnt: card}
			}
		}
		return &stats.Statistic{RowCnt: defaultTableSize}

	case *Filter:
		// TODO: should determine actual filter selectivity based on histograms...
		card := float64(rel.Child.RelProps.GetStats().RowCount()) * defaultFilterSelectivity
		stat = &stats.Statistic{RowCnt: uint64(card)}

	case *Project:
		stat = rel.Child.RelProps.GetStats()

	case *Distinct:
		stat = rel.Child.RelProps.GetStats()

	case *SetOp:
		// todo: costing full plan to carry cardinalities upwards
		stat = &stats.Statistic{RowCnt: defaultTableSize * 2}

	default:
		rel.Group().m.HandleErr(fmt.Errorf("unsupported relProps type: %T", rel))
	}
	return stat
}

// indexCoverageAdjustment returns an integer offset grading the favorability
// of index scans. Negative numbers are better, positive numbers are worse.
// This is crude and only exists to maintain backwards compatibility in the
// absence of injectivity or histogram statistics.
func indexCoverageAdjustment(lookup *IndexScan) float64 {
	// TODO two indexes each missing one column, choose the longer one
	total := float64(len(lookup.Index.Cols()))
	filled := float64(len(lookup.Table.Expressions()))
	missing := total - filled
	return math.Max(0, 12.0+missing-(3*filled))
}

func getJoinStats(ctx *sql.Context, leftIdx, rightIdx, leftChild, rightChild sql.Statistic, prefixCnt int) (sql.Statistic, error) {
	if stats.Empty(rightIdx) || stats.Empty(leftIdx) {
		return nil, nil
	}
	if leftIdx.Qualifier() == rightIdx.Qualifier() {
		expandRatio := leftIdx.RowCount() / leftIdx.DistinctCount()
		if expandRatio == 1 {
			return leftIdx, nil
		} else {
			// ths undershoots the estimate, but is directionally correct and faster
			// than squaring every bucket
			return leftIdx.WithRowCount(leftIdx.RowCount() * expandRatio), nil
		}
	}
	// if either child is not nil, try to interpolate join index stats from child
	if !stats.Empty(leftChild) {
		leftIdx = stats.InterpolateNewCounts(leftIdx, leftChild)
	}
	if !stats.Empty(rightChild) {
		rightIdx = stats.InterpolateNewCounts(rightIdx, rightChild)
	}
	stat, err := stats.Join(ctx, leftIdx, rightIdx, prefixCnt, false)
	if errors.Is(err, stats.ErrJoinStringStatistics) {
		return nil, nil
	}
	return stat, nil
}

// getExprScalarProps returns bitsets of the column and table references,
// and whether the expression is null rejecting.
func getExprScalarProps(ctx *sql.Context, e sql.Expression) (sql.ColSet, sets.FastIntSet, bool) {
	var cols sql.ColSet
	var tables sets.FastIntSet
	nullRej := true
	transform.InspectExpr(ctx, e, func(ctx *sql.Context, e sql.Expression) bool {
		switch e := e.(type) {
		case *expression.GetField:
			cols.Add(e.Id())
			tables.Add(int(e.TableId()))
		case *expression.NullSafeEquals:
			nullRej = false
		}
		return false
	})
	return cols, tables, nullRej
}

func isSimpleEquality(ctx *sql.Context, expr sql.Expression) bool {
	hasOnlyEquals := true
	transform.InspectExpr(ctx, expr, func(ctx *sql.Context, e sql.Expression) bool {
		switch e.(type) {
		case *expression.GetField:
		case *expression.Equals, *expression.NullSafeEquals:
		default:
			hasOnlyEquals = false
			return true
		}
		return false
	})
	return hasOnlyEquals
}

// allTableCols returns the full schema of a table ignoring
// declared projections.
func allTableCols(ctx *sql.Context, rel SourceRel) sql.Schema {
	return rel.OutputCols(ctx)
}

// equalityOperands extracts the compared operands of an equality expression.
// Expressions implementing sql.IndexComparisonExpression are consulted first so
// integrators (such as Doltgres) that wrap indexable GetFields in type-conversion
// expressions can expose the underlying operands consistently with keyForExpr.
func equalityOperands(f sql.Expression, allowNullSafe bool) (sql.Expression, sql.Expression, bool) {
	if allowNullSafe {
		if nse, ok := f.(*expression.NullSafeEquals); ok {
			return nse.Left(), nse.Right(), true
		}
	}
	if ic, ok := f.(sql.IndexComparisonExpression); ok {
		if op, left, right, ok := ic.IndexScanOperation(); ok {
			if op == sql.IndexScanOpEq {
				return left, right, true
			}
			return nil, nil, false
		}
	}
	if eq, ok := f.(expression.Equality); ok && eq.RepresentsEquality() {
		return eq.Left(), eq.Right(), true
	}
	return nil, nil, false
}

// equalityColumns returns the columns compared by a filter that is an equality between two columns.
func equalityColumns(f sql.Expression) (l, r *expression.GetField, ok bool) {
	left, right, ok := equalityOperands(f, true)
	if !ok {
		return nil, nil, false
	}
	l, lOk := left.(*expression.GetField)
	r, rOk := right.(*expression.GetField)
	return l, r, lOk && rOk
}

// getEquivs collects column equivalencies in the format sql.EquivSet expects.
func getEquivs(filters []sql.Expression) [][2]sql.ColumnId {
	var ret [][2]sql.ColumnId
	for _, f := range filters {
		if l, r, ok := equalityColumns(f); ok {
			ret = append(ret, [2]sql.ColumnId{l.Id(), r.Id()})
		}
	}
	return ret
}

// addEquivSets adds every set in |src| to |dst|.
func addEquivSets(dst, src *sql.EquivSets) {
	for _, set := range src.Sets() {
		dst.Add(set)
	}
}

// addTransitiveEquivs adds the columns compared by each transitive equality in |filters| to |equivs|.
func addTransitiveEquivs(ctx *sql.Context, equivs *sql.EquivSets, filters []sql.Expression) {
	for _, f := range filters {
		if l, r, ok := equalityColumns(f); ok && isTransitiveEquality(l.Type(ctx), r.Type(ctx)) {
			equivs.Add(sql.NewColSet(l.Id(), r.Id()))
		}
	}
}

// isTransitiveEquality returns whether an equality between columns of the given types can be chained with others, such
// that a = b and b = c imply a = c. This isn't true of comparisons that convert an operand to a type which can't
// represent all of its values. For example, '1' = 1 and 1 = '01', but '1' != '01'.
func isTransitiveEquality(a, b sql.Type) bool {
	// Integrators define how their types compare with others, and an inferred filter can't reproduce that.
	isExtended := types.IsExtendedType(a)
	if isExtended != types.IsExtendedType(b) {
		return false
	}
	if a.Equals(b) || (isExactNumeric(a) && isExactNumeric(b)) {
		return true
	}
	if isExtended {
		return false
	}
	if types.IsText(a) && types.IsText(b) {
		aColl, aOk := a.(sql.TypeWithCollation)
		bColl, bOk := b.(sql.TypeWithCollation)
		return aOk && bOk && aColl.Collation() == bColl.Collation()
	}
	return types.IsTime(a) && types.IsTime(b)
}

// isExactNumeric returns whether |t| is a numeric type whose values are compared without rounding.
func isExactNumeric(t sql.Type) bool {
	return types.IsInteger(t) || sql.IsDecimalType(t)
}

func (p *relProps) FuncDeps(ctx *sql.Context) *sql.FuncDepSet {
	if p.fds == nil {
		p.populateFds(ctx)
	}
	return p.fds
}

// populateOutputTables initializes the bitmap indicating which tables'
// attributes are available outputs from the ExprGroup
func (p *relProps) populateOutputTables() {
	switch n := p.grp.First.(type) {
	case SourceRel:
		p.outputTables = sets.NewFastIntSet(int(n.TableIdNode().Id()))
		p.tableNodes = []plan.TableIdNode{n.TableIdNode()}
	case *AntiJoin:
		p.outputTables = n.Left.RelProps.OutputTables()
		leftNodeCnt := len(n.JoinPrivate().Left.RelProps.tableNodes)
		rightNodeCnt := len(n.JoinPrivate().Right.RelProps.tableNodes)
		p.tableNodes = make([]plan.TableIdNode, leftNodeCnt+rightNodeCnt)
		copy(p.tableNodes, n.JoinPrivate().Left.RelProps.tableNodes)
		copy(p.tableNodes[leftNodeCnt:], n.JoinPrivate().Right.RelProps.tableNodes)
	case *SemiJoin:
		p.outputTables = n.Left.RelProps.OutputTables()
		leftNodeCnt := len(n.JoinPrivate().Left.RelProps.tableNodes)
		rightNodeCnt := len(n.JoinPrivate().Right.RelProps.tableNodes)
		p.tableNodes = make([]plan.TableIdNode, leftNodeCnt+rightNodeCnt)
		copy(p.tableNodes, n.JoinPrivate().Left.RelProps.tableNodes)
		copy(p.tableNodes[leftNodeCnt:], n.JoinPrivate().Right.RelProps.tableNodes)
	case *Distinct:
		p.outputTables = n.Child.RelProps.OutputTables()
		p.tableNodes = n.Child.RelProps.TableIdNodes()
	case *Project:
		p.outputTables = n.Child.RelProps.OutputTables()
		p.tableNodes = n.Child.RelProps.TableIdNodes()
	case *Filter:
		p.outputTables = n.Child.RelProps.OutputTables()
		p.tableNodes = n.Child.RelProps.TableIdNodes()
	case *Max1Row:
		p.outputTables = n.Child.RelProps.OutputTables()
		p.tableNodes = n.Child.RelProps.TableIdNodes()
	case JoinRel:
		p.outputTables = n.JoinPrivate().Left.RelProps.OutputTables().Union(n.JoinPrivate().Right.RelProps.OutputTables())
		leftNodeCnt := len(n.JoinPrivate().Left.RelProps.tableNodes)
		rightNodeCnt := len(n.JoinPrivate().Right.RelProps.tableNodes)
		p.tableNodes = make([]plan.TableIdNode, leftNodeCnt+rightNodeCnt)
		copy(p.tableNodes, n.JoinPrivate().Left.RelProps.tableNodes)
		copy(p.tableNodes[leftNodeCnt:], n.JoinPrivate().Right.RelProps.tableNodes)
	default:
		n.Group().m.HandleErr(fmt.Errorf("unhandled type: %T", n))

	}
}

// populateInputTables initializes the bitmap indicating which tables
// are input into this ExprGroup. This is used to enforce join order
// hinting for semi joins.
func (p *relProps) populateInputTables() {
	switch n := p.grp.First.(type) {
	case SourceRel:
		p.inputTables = sets.NewFastIntSet(int(n.TableIdNode().Id()))
	case *Distinct:
		p.inputTables = n.Child.RelProps.InputTables()
	case *Project:
		p.inputTables = n.Child.RelProps.InputTables()
	case *Filter:
		p.inputTables = n.Child.RelProps.InputTables()
	case *Max1Row:
		p.inputTables = n.Child.RelProps.InputTables()
	case JoinRel:
		p.inputTables = n.JoinPrivate().Left.RelProps.InputTables().Union(n.JoinPrivate().Right.RelProps.InputTables())
	default:
		err := fmt.Errorf("unhandled type: %T", n)
		n.Group().m.HandleErr(err)
	}
}

func (p *relProps) populateOutputCols(ctx *sql.Context) {
	p.outputCols = p.outputColsForRel(ctx, p.grp.Best)
}

func (p *relProps) outputColsForRel(ctx *sql.Context, r RelExpr) sql.ColSet {
	switch r := r.(type) {
	case *SemiJoin:
		return r.Left.RelProps.OutputCols(ctx)
	case *AntiJoin:
		return r.Left.RelProps.OutputCols(ctx)
	case *LookupJoin:
		if r.Op.IsPartial() {
			return r.Left.RelProps.OutputCols(ctx)
		} else {
			return r.JoinPrivate().Left.RelProps.OutputCols(ctx).Union(r.JoinPrivate().Right.RelProps.OutputCols(ctx))
		}
	case JoinRel:
		return r.JoinPrivate().Left.RelProps.OutputCols(ctx).Union(r.JoinPrivate().Right.RelProps.OutputCols(ctx))
	case *Distinct:
		return r.Child.RelProps.OutputCols(ctx)
	case *Project:
		return r.outputCols(ctx)
	case *Filter:
		return r.outputCols(ctx)
	case *Max1Row:
		return r.outputCols(ctx)
	case *IndexScan:
		return p.outputColsForRel(ctx, r.Next())
	case *TableScan:
		return r.TableIdNode().Columns()
	default:
		err := fmt.Errorf("unknown type for rel output cols: %T", r)
		p.grp.m.HandleErr(err)
	}
	return sql.ColSet{}
}

// OutputCols returns the output schema of a node
func (p *relProps) OutputCols(ctx *sql.Context) sql.ColSet {
	if p.outputCols.Empty() {
		if p.grp.Best == nil {
			return p.outputColsForRel(ctx, p.grp.First)
		}
		p.populateOutputCols(ctx)
	}
	return p.outputCols
}

// OutputTables returns a bitmap of tables in the output schema of this node.
func (p *relProps) OutputTables() sets.FastIntSet {
	return p.outputTables
}

// TableIdNodes returns a list of table id nodes in this relation
func (p *relProps) TableIdNodes() []plan.TableIdNode {
	return p.tableNodes
}

// InputTables returns a bitmap of tables input into this node.
func (p *relProps) InputTables() sets.FastIntSet {
	return p.inputTables
}

// sortedInputs returns true if a relation's inputs are sorted on the
// full output schema. The OrderedDistinct operator can be used in this
// case.
func sortedInputs(ctx *sql.Context, rel RelExpr) bool {
	switch r := rel.(type) {
	case *Max1Row:
		return true
	case *Project:
		if _, ok := r.Child.Best.(*Max1Row); ok {
			return true
		}
		inputs := sortedColsForRel(ctx, r.Child.Best)
		outputs := r.Projections
		i := 0
		j := 0
		for i < len(r.Projections) && j < len(inputs) {
			out := transform.ExpressionToColumn(ctx, outputs[i], plan.AliasSubqueryString(ctx, outputs[i]))
			in := inputs[j]
			// i -> output idx (distinct)
			// j -> input idx
			// want to find matches for all i where j_i <= j_i+1
			if strings.EqualFold(out.Name, in.Name) &&
				strings.EqualFold(out.Source, in.Source) {
				i++
			} else {
				// identical projections satisfied by same input
				j++
			}
		}
		return i == len(outputs)
	default:
		return false
	}
}

func sortedColsForRel(ctx *sql.Context, rel RelExpr) sql.Schema {
	switch r := rel.(type) {
	case *TableScan:
		tab, ok := r.Table.(sql.TableNode).UnderlyingTable().(sql.PrimaryKeyTable)
		if ok {
			ords := tab.PrimaryKeySchema(ctx).PkOrdinals
			var pks sql.Schema
			for _, i := range ords {
				pks = append(pks, tab.PrimaryKeySchema(ctx).Schema[i])
			}
			return pks
		}
	case *MergeJoin:
		var ret sql.Schema
		for _, e := range r.InnerScan.Table.Index().Expressions() {
			// TODO columns can have "." characters, this will miss cases
			idx := strings.IndexRune(e, '.')
			if idx == -1 {
				return nil
			}
			ret = append(ret, &sql.Column{
				Name:     strings.ToLower(e[idx+1:]),
				Source:   strings.ToLower(r.InnerScan.Table.Name()),
				Nullable: true},
			)
		}
		return ret
	case JoinRel:
		return sortedColsForRel(ctx, r.JoinPrivate().Left.Best)
	case *Project:
		// TODO remove projections from sortedColsForRel(n.child.best)
		return nil
	case *TableAlias:
		rt, ok := r.Table.Child.(*plan.ResolvedTable)
		if !ok {
			return nil
		}
		tab, ok := rt.Table.(sql.PrimaryKeyTable)
		if ok {
			ords := tab.PrimaryKeySchema(ctx).PkOrdinals
			var pks sql.Schema
			for _, i := range ords {
				col := tab.PrimaryKeySchema(ctx).Schema[i].Copy()
				col.Source = r.Name()
				pks = append(pks, col)
			}
			return pks
		}
	default:
	}
	return nil
}
