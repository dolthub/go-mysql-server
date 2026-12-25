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

package planbuilder

import (
	"fmt"
	"sort"
	"strings"

	ast "github.com/dolthub/vitess/go/vt/sqlparser"

	"github.com/dolthub/go-mysql-server/sql"
	"github.com/dolthub/go-mysql-server/sql/expression"
	"github.com/dolthub/go-mysql-server/sql/expression/function/aggregation"
	"github.com/dolthub/go-mysql-server/sql/plan"
	"github.com/dolthub/go-mysql-server/sql/transform"
	"github.com/dolthub/go-mysql-server/sql/types"
)

var _ ast.Expr = (*aggregateInfo)(nil)

type groupBy struct {
	outScope *scope
	aggs     map[string]scopeColumn
	grouping map[string]bool
	inCols   []scopeColumn
}

func (g *groupBy) addInCol(c scopeColumn) {
	g.inCols = append(g.inCols, c)
}

func (g *groupBy) hasAggs() bool {
	return len(g.aggs) > 0
}

func (g *groupBy) aggregations() []scopeColumn {
	aggregations := make([]scopeColumn, 0, len(g.aggs))
	for _, agg := range g.aggs {
		aggregations = append(aggregations, agg)
	}
	sort.Slice(aggregations, func(i, j int) bool {
		return aggregations[i].scalar.String() < aggregations[j].scalar.String()
	})
	return aggregations
}

// registerAggregate interns an aggregate in its owning GROUP BY and returns its result column.
func (g *groupBy) registerAggregate(ctx *sql.Context, name string, agg sql.Aggregation) *expression.GetField {
	name = strings.ToLower(name)
	if col, ok := g.aggs[name]; ok {
		return col.scalarGf().(*expression.GetField)
	}

	col := scopeColumn{col: name, scalar: agg, typ: agg.Type(ctx), nullable: agg.IsNullable(ctx)}
	id := g.outScope.newColumn(col)
	agg = agg.WithId(sql.ColumnId(id)).(sql.Aggregation)
	g.outScope.cols[len(g.outScope.cols)-1].scalar = agg

	col.id = id
	col.scalar = agg
	if g.aggs == nil {
		g.aggs = make(map[string]scopeColumn)
	}
	g.aggs[name] = col
	return col.scalarGf().(*expression.GetField)
}

// addInputs records the expressions evaluated before aggregation.
func (g *groupBy) addInputs(ctx *sql.Context, args []sql.Expression) {
	for _, arg := range args {
		var col scopeColumn
		switch arg := arg.(type) {
		case *expression.GetField:
			col = scopeColumn{id: columnId(arg.Id()), tableId: arg.TableID(), db: arg.Database(), table: arg.Table(), col: arg.Name(), scalar: arg, typ: arg.Type(ctx), nullable: arg.IsNullable(ctx)}
		case *plan.Subquery:
			col = scopeColumn{col: arg.QueryString, scalar: arg, typ: arg.Type(ctx)}
		default:
			col = scopeColumn{col: arg.String(), scalar: arg, typ: arg.Type(ctx)}
		}
		g.addInCol(col)
	}
}

// aggregateOwner returns the closest query source referenced by an aggregate's columns.
func (s *scope) aggregateOwner(columns sql.ColSet) *scope {
	source := s.querySourceOrSelf()
	if s.queryBlock == nil || columns.Empty() {
		return source
	}
	// The first query source that supplies any argument column owns the aggregate.
	// Columns supplied by farther-out queries remain correlations of that aggregate.
	for queryBlock := s.queryBlock; queryBlock != nil; queryBlock = queryBlock.parent {
		candidate := queryBlock.source
		for _, col := range candidate.cols {
			if columns.Contains(sql.ColumnId(col.id)) {
				return candidate
			}
		}
	}
	// If no query source supplies a referenced column,
	// assign the aggregate to the current query.
	return source
}

// querySourceOrSelf returns this query block's source (i.e. its FROM scope),
// or returns the current scope when no query block is attached.
func (s *scope) querySourceOrSelf() *scope {
	if s.queryBlock == nil {
		return s
	}
	return s.queryBlock.source
}

// isCorrelatedColumn reports whether the column is supplied by an outer query to the active subquery.
func (s *scope) isCorrelatedColumn(id sql.ColumnId) bool {
	for query := s.queryBlock; query != nil; query = query.parent {
		candidate := query.source
		if _, found := candidate.findColumn(id); found {
			return candidate != s.queryBlock.source
		}
	}
	return false
}

type aggregateInfo struct {
	ast.Expr
}

func (b *Builder) needsAggregation(fromScope *scope, sel *ast.Select) bool {
	return len(sel.GroupBy) > 0 ||
		(fromScope.groupBy != nil && fromScope.groupBy.hasAggs())
}

func (b *Builder) buildGroupingCols(fromScope, projScope *scope, groupby ast.GroupBy, selects ast.SelectExprs) []sql.Expression {
	// grouping col will either be:
	// 1) alias into targets
	// 2) a column reference
	// 3) an index into selects
	// 4) a simple non-aggregate expression
	groupings := make([]sql.Expression, 0)
	fromScope.initGroupBy()

	g := fromScope.groupBy
	for _, e := range groupby {
		var col scopeColumn
		if colName, ok := unwrapExpression(e).(*ast.ColName); ok {
			e = colName
		}
		switch e := e.(type) {
		case *ast.ColName:
			var ok bool
			// GROUP BY binds to this query's columns before its select aliases, and to both
			// before a column of the same name in an outer query.
			dbName := strings.ToLower(e.Qualifier.DbQualifier.String())
			tblName := strings.ToLower(e.Qualifier.Name.String())
			colName := strings.ToLower(e.Name.String())
			if tblName == "" && fromScope.procActive() {
				col, ok = fromScope.proc.GetVar(colName)
			}
			if !ok {
				col, ok = fromScope.resolveColumnInternal(dbName, tblName, colName, false, false, false)
			}
			if !ok {
				col, ok = projScope.resolveColumnInternal(dbName, tblName, colName, false, true, false)
			}
			if !ok {
				col, ok = fromScope.resolveColumn(dbName, tblName, colName, true, false)
			}

			if !ok {
				b.handleErr(sql.ErrColumnNotFound.New(e.Name.String()))
			}
		case *ast.SQLVal:
			// literal -> index into targets
			v, ok := b.normalizeIntVal(e)
			if !ok {
				b.handleErr(fmt.Errorf("expected integer order by literal"))
			}
			idx, _, err := types.Int64.Convert(b.ctx, v)
			if err != nil {
				b.handleErr(err)
			}
			intIdx, ok := idx.(int64)
			if !ok {
				b.handleErr(fmt.Errorf("expected integer order by literal"))
			}
			if intIdx < 1 {
				// TODO: this actually works in MySQL
				b.handleErr(fmt.Errorf("expected positive integer order by literal"))
			}
			if int(intIdx) > len(selects) {
				b.handleErr(fmt.Errorf("column ordinal out of range: %d", intIdx))
			}
			col = projScope.cols[intIdx-1]
		default:
			expr := b.buildScalar(fromScope, e)
			col = scopeColumn{
				col:      expr.String(),
				typ:      nil,
				scalar:   expr,
				nullable: expr.IsNullable(b.ctx),
			}
		}
		if col.scalar == nil {
			gf := expression.NewGetFieldWithTable(int(col.id), int(col.tableId), col.typ, col.db, col.table, col.col, col.nullable)
			id, ok := fromScope.getExpr(gf.String(), true)
			if !ok {
				err := sql.ErrColumnNotFound.New(gf.String())
				b.handleErr(err)
			}
			col.scalar = gf.WithIndex(int(id))
		}
		g.addInCol(col)
		groupings = append(groupings, col.scalar)
	}

	return groupings
}

func (b *Builder) buildNameConst(fromScope *scope, f *ast.FuncExpr) sql.Expression {
	if len(f.Exprs) != 2 {
		b.handleErr(fmt.Errorf("incorrect parameter count in the call to native function NAME_CONST"))
	}
	alias := b.selectExprToExpression(fromScope, f.Exprs[0])
	aLit, ok := alias.(*expression.Literal)
	if !ok {
		b.handleErr(sql.ErrWrongArguments.New("NAME_CONST"))
	}
	value := b.selectExprToExpression(fromScope, f.Exprs[1])
	vLit, ok := value.(*expression.Literal)
	if !ok {
		b.handleErr(sql.ErrWrongArguments.New("NAME_CONST"))
	}
	// MySQL rejects temporal literals as the value argument to NAME_CONST.
	if types.IsTime(vLit.Type(b.ctx)) || types.IsTimespan(vLit.Type(b.ctx)) {
		b.handleErr(sql.ErrWrongArguments.New("NAME_CONST"))
	}
	var aliasStr string
	if aLit.Value() == nil {
		aliasStr = "NULL"
	} else {
		s, _, err := types.TypeAwareConversion(b.ctx, aLit.Value(), aLit.Type(b.ctx), types.LongText)
		if err != nil {
			b.handleErr(err)
		}
		aliasStr, _ = s.(string)
	}
	return expression.NewAlias(b.ctx, aliasStr, vLit)
}

func (b *Builder) buildAggregation(fromScope, projScope *scope, groupingCols []sql.Expression, rollup bool, having sql.Expression) *scope {
	b.qFlags.Set(sql.QFlagAggregation)

	// GROUP_BY consists of:
	// - input arguments projection
	// - grouping cols projection
	// - aggregate expressions
	// - output projection
	fromScope.initGroupBy()

	group := fromScope.groupBy
	outScope := group.outScope
	// Select dependencies include aggregations and table columns needed for projections, having, and sort (order by)
	var selectDeps []sql.Expression
	var selectGfs []sql.Expression
	selectStr := make(map[string]bool)
	aliasDeps := make(map[string]bool)
	windowCols := make(map[columnId]struct{}, len(fromScope.windowFuncs))
	for _, col := range fromScope.windowFuncs {
		windowCols[col.id] = struct{}{}
	}
	var inspectSelectDeps func(sql.Expression, bool) bool
	inspectSelectDeps = func(expr sql.Expression, inAlias bool) (hasWindowDep bool) {
		transform.InspectExpr(b.ctx, expr, func(ctx *sql.Context, e sql.Expression) bool {
			switch e := e.(type) {
			case *expression.GetField:
				if _, ok := windowCols[columnId(e.Id())]; ok {
					hasWindowDep = true
					return true
				}
				colName := strings.ToLower(e.String())
				if !selectStr[colName] {
					selectDeps = append(selectDeps, e)
					selectGfs = append(selectGfs, e)
					selectStr[colName] = true
				}

				if isAliasDep, ok := aliasDeps[colName]; !ok && inAlias {
					aliasDeps[colName] = true
				} else if isAliasDep && !inAlias {
					aliasDeps[colName] = false
				}
			case *plan.Subquery:
				e.Correlated().ForEach(func(colId sql.ColumnId) {
					if correlated, found := projScope.parent.getCol(colId); found {
						hasWindowDep = inspectSelectDeps(correlated.scalarGf(), inAlias) || hasWindowDep
					}
				})
			}
			return false
		})
		return hasWindowDep
	}
	for _, e := range group.aggregations() {
		if !selectStr[strings.ToLower(e.String())] {
			selectDeps = append(selectDeps, e.scalar)
			selectGfs = append(selectGfs, e.scalarGf())
			selectStr[strings.ToLower(e.String())] = true
		}
	}
	for _, col := range fromScope.windowFuncs {
		inspectSelectDeps(col.scalar, false)
	}
	if rollup && len(fromScope.windowFuncs) > 0 {
		b.handleErr(sql.ErrUnsupportedFeature.New("window functions with GROUP BY ... WITH ROLLUP"))
	}
	var rollupAliases map[string]bool
	if rollup {
		rollupAliases = b.rollupGroupingAliases(groupingCols)
	}
	var aliases []sql.Expression
	windowAliases := make(map[columnId]string)
	for colIdx, col := range projScope.cols {
		inAlias := false
		// eval aliases in project scope
		switch e := col.scalar.(type) {
		case *expression.Alias:
			if !e.Unreferencable() {
				inAlias = true
			}
		default:
		}

		hasWindowDep := inspectSelectDeps(col.scalar, inAlias)
		if hasWindowDep {
			windowAliases[col.id] = col.col
		}
		if inAlias && !hasWindowDep {
			alias := col.scalar.(*expression.Alias).WithId(sql.ColumnId(col.id)).(*expression.Alias)
			if rollupAliases[strings.ToLower(alias.String())] {
				// With ROLLUP, an alias the query groups by is computed by the GroupBy, which sets it to NULL in the
				// super-aggregate rows; the projection above only passes it on.
				if !selectStr[strings.ToLower(alias.String())] {
					selectDeps = append(selectDeps, alias)
					selectGfs = append(selectGfs, col.scalarGf())
					selectStr[strings.ToLower(alias.String())] = true
				}
				projScope.cols[colIdx].scalar = col.scalarGf()
				continue
			}
			aliases = append(aliases, alias)
		}
	}
	for _, e := range fromScope.extraCols {
		// accessory cols used by ORDER_BY, HAVING
		if !selectStr[e.String()] {
			selectDeps = append(selectDeps, e.scalarGf())
			selectGfs = append(selectGfs, e.scalarGf())

			selectStr[e.String()] = true
		}
	}
	gb := plan.NewGroupBy(selectDeps, groupingCols, fromScope.node).WithRollup(rollup)
	outScope.node = gb

	if len(aliases) > 0 {
		outScope.node = plan.NewProject(b.ctx, append(selectGfs, aliases...), outScope.node).WithAliasDeps(aliasDeps)
	}

	if alias, ok := findWindowAliasRef(b.ctx, having, windowAliases); ok {
		b.handleErr(sql.ErrWindowAliasInHaving.New(alias))
	}
	b.attachHaving(outScope, having)
	if len(fromScope.windowFuncs) > 0 {
		outScope.windowFuncs = fromScope.windowFuncs
		outScope = b.buildWindow(outScope, projScope)
	}
	return outScope
}

// rollupGroupingAliases returns the select list aliases, by their lowercase String(), that a GROUP BY ... WITH ROLLUP
// groups by. With ROLLUP, each grouping expression must be one the GroupBy returns, so super-aggregate rows can set it
// to NULL: a column, or an alias from the select list (also when grouped by position). Other expressions are not
// supported yet.
func (b *Builder) rollupGroupingAliases(groupingCols []sql.Expression) map[string]bool {
	aliases := make(map[string]bool)
	for _, col := range groupingCols {
		switch col := col.(type) {
		case *expression.GetField:
		case *expression.Alias:
			if col.Unreferencable() {
				b.handleErr(sql.ErrUnsupportedFeature.New(fmt.Sprintf("GROUP BY expression %s WITH ROLLUP; group by a column or a select list alias", col.Child)))
			}
			aliases[strings.ToLower(col.String())] = true
		default:
			b.handleErr(sql.ErrUnsupportedFeature.New(fmt.Sprintf("GROUP BY expression %s WITH ROLLUP; group by a column or a select list alias", col)))
		}
	}
	return aliases
}

// findWindowAliasRef returns the name of the first alias in |windowAliases| that |expr| references, including through
// correlated subqueries.
func findWindowAliasRef(ctx *sql.Context, expr sql.Expression, windowAliases map[columnId]string) (alias string, found bool) {
	if expr == nil || len(windowAliases) == 0 {
		return "", false
	}
	transform.InspectExpr(ctx, expr, func(ctx *sql.Context, e sql.Expression) bool {
		switch e := e.(type) {
		case *expression.GetField:
			alias, found = windowAliases[columnId(e.Id())]
		case *plan.Subquery:
			e.Correlated().ForEach(func(id sql.ColumnId) {
				if !found {
					alias, found = windowAliases[columnId(id)]
				}
			})
		}
		return found
	})
	return alias, found
}

// IsAggregateFunc is a hacky "extension point" to allow for other dialects to declare additional aggregate functions
var IsAggregateFunc = IsMySQLAggregateFuncName

func IsMySQLAggregateFuncName(ctx *sql.Context, name string) (bool, error) {
	switch name {
	case "avg", "bit_and", "bit_or", "bit_xor", "count",
		"group_concat", "json_arrayagg", "json_objectagg",
		"max", "min", "std", "stddev_pop", "stddev_samp",
		"stddev", "sum", "var_pop", "var_samp", "variance",
		"first", "last":
		return true, nil
	default:
		return false, nil
	}
}

// buildAggregateFunc tags aggregate functions in the correct scope
// and makes the aggregate available for reference by other clauses.
func (b *Builder) buildAggregateFunc(inScope *scope, name string, e *ast.FuncExpr) sql.Expression {
	if b.inAggFilter {
		b.handleErr(sql.ErrAggregateInFilter.New())
	}
	if b.inAgg {
		// Window functions evaluate after aggregation, so aggregates inside
		// window functions are allowed, but nested aggregates are not.
		b.handleErr(sql.ErrInvalidGroupFuncUse.New())
	}

	var star *ast.StarExpr
	countStar := false
	if strings.EqualFold(name, "count") {
		star, countStar = e.Exprs[0].(*ast.StarExpr)
	}
	if countStar && (e.Distinct || !star.TableName.IsEmpty()) {
		b.handleErr(sql.ErrStarUnsupported.New())
	}
	if countStar && e.Filter == nil {
		inScope.initGroupBy()
		return b.buildCountStarAggregate(inScope.groupBy)
	}

	if strings.EqualFold(name, "jsonarray") {
		// TODO we don't have any tests for this
		if _, ok := e.Exprs[0].(*ast.StarExpr); ok {
			inScope.initGroupBy()
			return b.buildJsonArrayStarAggregate(inScope.groupBy)
		}
	}

	argScope := inScope.querySourceOrSelf()
	correlationsBeforeBinding := inScope.correlatedColumnIDs()
	var args []sql.Expression
	if !countStar {
		args = b.buildAggFunctionArgs(argScope, e)
	}
	filter := b.buildAggregateFilter(argScope, e.Filter)
	deps := args
	if filter != nil {
		deps = append(append([]sql.Expression{}, args...), filter)
	}
	columns := referencedColumnIDs(b.ctx, deps)
	owner := inScope.aggregateOwner(columns)
	owner.initGroupBy()
	gb := owner.groupBy
	owner.addOuterColumnProjections(columns)
	gb.addInputs(b.ctx, deps)

	var agg sql.Aggregation
	if countStar {
		agg = newCountStarAggregation()
	} else {
		agg = b.newAggregation(e, name, args)
	}
	if filter != nil {
		agg = aggregation.NewFilter(agg, filter)
	}

	if name == "count" {
		b.qFlags.Set(sql.QFlagCount)
	}
	gf := gb.registerAggregate(b.ctx, plan.AliasSubqueryString(b.ctx, agg), agg)
	inScope.replaceOuterAggregateDependencies(owner, correlationsBeforeBinding, gf.Id())
	return gf
}

// newAggregation creates a new aggregation function instance from the arguments given
func (b *Builder) newAggregation(e *ast.FuncExpr, name string, args []sql.Expression) sql.Aggregation {
	var agg sql.Aggregation
	if e.Distinct && name == "count" {
		agg = aggregation.NewCountDistinct(args...)
	} else {
		// NOTE: Not all aggregate functions support DISTINCT. Fortunately, the vitess parser will throw
		// errors for when DISTINCT is used on aggregate functions that don't support DISTINCT.
		if e.Distinct {
			if len(e.Exprs) != 1 {
				err := sql.ErrUnsupportedSyntax.New("more than one expression with distinct")
				b.handleErr(err)
			}

			args[0] = expression.NewDistinctExpression(args[0])
		}

		f, ok := b.cat.Function(b.ctx, e.Qualifier.String(), name)
		if !ok {
			// todo(max): similar names in registry?
			err := sql.ErrFunctionNotFound.New(name)
			b.handleErr(err)
		}

		newInst, err := f.NewInstance(b.ctx, args)
		if err != nil {
			b.handleErr(err)
		}

		agg, ok = newInst.(sql.Aggregation)
		if !ok {
			err := fmt.Errorf("expected function to be aggregation: %s", f.FunctionName())
			b.handleErr(err)
		}
	}
	return agg
}

// buildAggFunctionArgs builds aggregate argument expressions,
// resolving column references against the query blocks in the original query,
// and not the finer-grained internal scopes in the query plan. It rejects
// invalid star and window-function arguments.
func (b *Builder) buildAggFunctionArgs(inScope *scope, e *ast.FuncExpr) []sql.Expression {
	b.inAgg = true
	defer func() { b.inAgg = false }()

	restoreArgumentResolution := b.beginAggregateArgumentResolution(inScope)
	defer restoreArgumentResolution()

	var args []sql.Expression
	for _, arg := range e.Exprs {
		windowCount := len(inScope.windowFuncs)
		e := b.selectExprToExpression(inScope, arg)
		if len(inScope.windowFuncs) > windowCount {
			expr := inScope.windowFuncs[windowCount].scalar
			var windowFuncName string
			if windowFunc, ok := expr.(sql.FunctionExpression); ok {
				windowFuncName = windowFunc.FunctionName()
			} else {
				windowFuncName = expr.String()
			}
			b.handleErr(sql.ErrWindowInvalidWindowFuncUse.New(windowFuncName))
		}
		// if GetField is an alias, alias must be masking a column
		if gf, ok := e.(*expression.GetField); ok && gf.TableId() == 0 && !inScope.isCorrelatedColumn(gf.Id()) {
			e = b.selectExprToExpression(inScope.parent, arg)
		}
		switch e := e.(type) {
		case *expression.GetField:
			if e.TableId() == 0 && !inScope.isCorrelatedColumn(e.Id()) {
				b.handleErr(fmt.Errorf("failed to resolve aggregate column argument: %s", e))
			}
			args = append(args, e)
		case *expression.Star:
			err := sql.ErrStarUnsupported.New()
			b.handleErr(err)
		case *plan.Subquery:
			args = append(args, e)
		default:
			args = append(args, e)
		}
	}
	return args
}

// addOuterColumnProjections adds |columns| found in enclosing query blocks
// to those blocks' source scopes' extra projections.
func (s *scope) addOuterColumnProjections(columns sql.ColSet) {
	if s.queryBlock == nil {
		return
	}
	columns.ForEach(func(id sql.ColumnId) {
		for outer := s.queryBlock.parent; outer != nil; outer = outer.parent {
			col, found := outer.source.findColumn(id)
			if found {
				col.scalar = col.scalarGf()
				outer.source.addExtraColumn(col)
				return
			}
		}
	})
}

// correlatedColumnIDs returns a copy of this query block's
// correlated column IDs, or an empty set when none are tracked.
func (s *scope) correlatedColumnIDs() sql.ColSet {
	if s.queryBlock == nil || s.queryBlock.correlations == nil {
		return sql.ColSet{}
	}
	return s.queryBlock.correlations.correlated.Copy()
}

// replaceOuterAggregateDependencies records that this subquery reads an outer
// aggregate's result, rather than the individual columns used to compute it.
// For example, if SUM(a.val) belongs to an enclosing query, this subquery reads
// the SUM result; it does not read a.val directly.
//
// Binding the arguments initially records their outer columns as correlations.
// Once the aggregate's owner is known, this method removes those newly recorded
// input correlations by restoring correlationsBeforeBinding, then adds
// aggregateResultID.
// Earlier direct column references remain dependencies. This keeps grouping
// validation from treating an aggregate input as an ungrouped direct reference.
// It does nothing for a locally owned aggregate or when correlations are not tracked.
func (s *scope) replaceOuterAggregateDependencies(owner *scope, correlationsBeforeBinding sql.ColSet, aggregateResultID sql.ColumnId) {
	if s.queryBlock == nil || s.queryBlock.source == owner || s.queryBlock.correlations == nil {
		return
	}
	s.queryBlock.correlations.correlated = correlationsBeforeBinding
	s.queryBlock.correlations.correlated.Add(aggregateResultID)
}

// buildJsonArrayStarAggregate builds a JSON_ARRAY(*) aggregate function
func (b *Builder) buildJsonArrayStarAggregate(gb *groupBy) sql.Expression {
	agg := aggregation.NewJsonArray(expression.NewLiteral(expression.NewStar(), types.Int64))
	b.qFlags.Set(sql.QFlagStar)

	// if e.Distinct {
	//	agg = plan.NewDistinct(expression.NewLiteral(1, types.Int64))
	// }
	return gb.registerAggregate(b.ctx, agg.String(), agg)
}

// buildCountStarAggregate builds a COUNT(*) aggregate function
func (b *Builder) buildCountStarAggregate(gb *groupBy) sql.Expression {
	agg := newCountStarAggregation()
	b.qFlags.Set(sql.QFlagCountStar)
	return gb.registerAggregate(b.ctx, agg.String(), agg)
}

// buildAggregateFilter builds the condition of an aggregate's FILTER clause, resolving column references the same way
// as the aggregate's arguments. Returns nil when there is no FILTER clause.
func (b *Builder) buildAggregateFilter(inScope *scope, filter ast.Expr) sql.Expression {
	if filter == nil {
		return nil
	}

	b.inAggFilter = true
	defer func() { b.inAggFilter = false }()

	restoreArgumentResolution := b.beginAggregateArgumentResolution(inScope)
	defer restoreArgumentResolution()

	return b.buildScalar(inScope, filter)
}

// buildGroupConcat builds a GROUP_CONCAT aggregate function
func (b *Builder) buildGroupConcat(inScope *scope, e *ast.GroupConcatExpr) sql.Expression {
	if b.inAggFilter {
		b.handleErr(sql.ErrAggregateInFilter.New())
	}
	if b.inAgg {
		b.handleErr(sql.ErrInvalidGroupFuncUse.New())
	}
	b.inAgg = true
	defer func() { b.inAgg = false }()

	argScope := inScope.querySourceOrSelf()
	correlationsBeforeBinding := inScope.correlatedColumnIDs()

	args, sortConditions := b.buildGroupConcatArgs(argScope, e)
	filter := b.buildAggregateFilter(argScope, e.Filter)

	separatorS := ","
	if !e.Separator.DefaultSeparator {
		separatorS = e.Separator.SeparatorString
	}

	deps := append(sortConditions.ToExpressions(), args...)
	if filter != nil {
		deps = append(deps, filter)
	}
	columns := referencedColumnIDs(b.ctx, deps)
	owner := inScope.aggregateOwner(columns)
	owner.initGroupBy()
	gb := owner.groupBy
	owner.addOuterColumnProjections(columns)
	gb.addInputs(b.ctx, deps)

	// TODO: this should be acquired at runtime, not at parse time, so fix this
	gcml, err := b.ctx.GetSessionVariable(b.ctx, "group_concat_max_len")
	if err != nil {
		b.handleErr(err)
	}
	groupConcatMaxLen := gcml.(uint64)

	var agg sql.Aggregation = aggregation.NewGroupConcat(e.Distinct, sortConditions, separatorS, args, int(groupConcatMaxLen))
	if filter != nil {
		agg = aggregation.NewFilter(agg, filter)
	}
	gf := gb.registerAggregate(b.ctx, plan.AliasSubqueryString(b.ctx, agg), agg)
	inScope.replaceOuterAggregateDependencies(owner, correlationsBeforeBinding, gf.Id())
	return gf
}

// buildGroupConcatArgs builds GROUP_CONCAT argument and ORDER BY expressions,
// resolving column references against the query blocks in the original query,
// and not the finer-grained internal scopes in the query plan.
func (b *Builder) buildGroupConcatArgs(inScope *scope, e *ast.GroupConcatExpr) ([]sql.Expression, sql.SortConditions) {
	restoreArgumentResolution := b.beginAggregateArgumentResolution(inScope)
	defer restoreArgumentResolution()

	args := make([]sql.Expression, len(e.Exprs))
	for i, arg := range e.Exprs {
		expr := b.selectExprToExpression(inScope, arg)
		if _, ok := expr.(*expression.Star); ok {
			b.handleErr(sql.ErrStarUnsupported.New())
		}
		args[i] = expr
	}

	orderByScope := b.analyzeOrderBy(inScope, inScope, e.OrderBy)
	return args, b.buildSortConditions(orderByScope, transform.SameTree)
}

// IsWindowFunc is a hacky "extension point" to allow for other dialects to declare additional window functions
var IsWindowFunc = IsMySQLWindowFuncName

func IsMySQLWindowFuncName(ctx *sql.Context, name string) (bool, error) {
	switch name {
	case "first", "last", "count", "sum", "bit_and", "bit_or", "bit_xor",
		"avg", "max", "min", "count_distinct", "json_arrayagg",
		"row_number", "percent_rank", "cume_dist", "lead", "lag",
		"first_value", "last_value", "nth_value",
		"rank", "dense_rank",
		"ntile",
		"std", "stddev", "stddev_pop", "stddev_samp",
		"variance", "var_pop", "var_samp":
		return true, nil
	default:
		return false, nil
	}
}

// buildWindowFunc builds a window function expression and
// registers its definition.
func (b *Builder) buildWindowFunc(inScope *scope, name string, e *ast.FuncExpr, over *ast.WindowDef) sql.Expression {
	if b.inAggFilter {
		b.handleErr(sql.ErrWindowInFilter.New())
	}
	if e.Filter != nil {
		if isAggregate, err := IsAggregateFunc(b.ctx, name); err != nil {
			b.handleErr(err)
		} else if !isAggregate {
			b.handleErr(sql.ErrFilterOnNonAggregateWindow.New())
		}
	}

	b.inWindow = true
	defer func() { b.inWindow = false }()

	// internal expressions can be complex, but window can't be more than alias
	var args []sql.Expression
	for _, arg := range e.Exprs {
		e := b.selectExprToExpression(inScope, arg)
		args = append(args, e)
	}

	var win sql.WindowAdaptableExpression
	if name == "count" {
		if star, ok := e.Exprs[0].(*ast.StarExpr); ok && star.TableName.IsEmpty() {
			if e.Distinct {
				b.handleErr(errMySQLDistinctStarWindow)
			}
			win = newCountStarAggregation()
			b.qFlags.Set(sql.QFlagCountStar)
		}
	}
	if win == nil {
		for _, arg := range args {
			if _, ok := arg.(*expression.Star); ok {
				b.handleErr(sql.ErrStarUnsupported.New())
			}
		}
		f, ok := b.cat.Function(b.ctx, e.Qualifier.String(), name)
		if !ok {
			// todo(max): similar names in registry?
			err := sql.ErrFunctionNotFound.New(name)
			b.handleErr(err)
		}

		newInst, err := f.NewInstance(b.ctx, args)
		if err != nil {
			// MySQL reports unsupported DISTINCT window syntax before validating COUNT's argument count.
			if e.Distinct && name == "count" && len(args) > 1 {
				b.validateDistinctWindow(e, name, aggregation.NewCountDistinct(args...))
			}
			b.handleErr(err)
		}
		b.validateDistinctWindow(e, name, newInst)

		win, ok = newInst.(sql.WindowAdaptableExpression)
		if !ok {
			err := fmt.Errorf("function is not a window adaptable expression: %s", f.FunctionName())
			b.handleErr(err)
		}
	}

	if e.Filter != nil {
		b.inAggFilter = true
		filter := b.buildScalar(inScope, e.Filter)
		b.inAggFilter = false
		win = aggregation.NewFilter(win, filter)
	}

	def := b.buildWindowDef(inScope, over)
	switch w := win.(type) {
	case sql.WindowAdaptableExpression:
		win = w.WithWindow(b.ctx, def)
	}

	col := scopeColumn{col: strings.ToLower(win.String()), scalar: win, typ: win.Type(b.ctx), nullable: win.IsNullable(b.ctx)}
	id := inScope.newColumn(col)
	col.id = id
	win = win.WithId(sql.ColumnId(id)).(sql.WindowAdaptableExpression)
	inScope.cols[len(inScope.cols)-1].scalar = win
	col.scalar = win
	inScope.windowFuncs = append(inScope.windowFuncs, col)
	return col.scalarGf()
}

// newCountStarAggregation returns an [aggregation.Count] over the constant 1.
//
// An [expression.Star] is an unevaluable placeholder, so replacing it with a
// constant that is never NULL lets [aggregation.Count] count every row.
func newCountStarAggregation() *aggregation.Count {
	return aggregation.NewCount(expression.NewLiteral(1, types.Int64))
}

// validateDistinctWindow lets resolved function implementations reject unsupported DISTINCT window calls.
func (b *Builder) validateDistinctWindow(e *ast.FuncExpr, name string, expr sql.Expression) {
	if !e.Distinct {
		return
	}
	if validator, ok := expr.(sql.DistinctWindowFunctionValidator); ok {
		if err := validator.ValidateDistinctWindow(e.Qualifier.String(), name); err != nil {
			b.handleErr(err)
		}
		return
	}
	if b.overrides.ValidateDistinctWindow != nil {
		if err := b.overrides.ValidateDistinctWindow(e.Qualifier.String(), name, expr); err != nil {
			b.handleErr(err)
		}
		return
	}
	switch expr.(type) {
	case *aggregation.Min, *aggregation.Max:
		return
	}
	b.handleErr(errMySQLDistinctWindow)
}

func (b *Builder) buildWindow(fromScope, projScope *scope) *scope {
	if len(fromScope.windowFuncs) == 0 {
		return fromScope
	}
	// passthrough dependency cols plus window funcs
	var selectExprs []sql.Expression
	var selectGfs []sql.Expression
	selectStr := make(map[string]bool)
	windowIds := make(map[uint64]bool)
	for _, col := range fromScope.windowFuncs {
		e := col.scalar
		windowExpr, ok := e.(sql.WindowAdaptableExpression)
		if !ok {
			b.handleErr(fmt.Errorf("expected window function to be sql.WindowAggregation"))
			continue
		}
		windowId := sql.WindowExpressionId(windowExpr)
		if !windowIds[windowId] || expressionIsNonDeterministic(b.ctx, e) {
			windowIds[windowId] = true
			selectStr[strings.ToLower(e.String())] = true
			selectExprs = append(selectExprs, e)
			selectGfs = append(selectGfs, col.scalarGf())
		}
	}
	var aliases []sql.Expression
	for _, col := range projScope.cols {
		// eval aliases in project scope
		switch e := col.scalar.(type) {
		case *expression.Alias:
			if !e.Unreferencable() {
				aliases = append(aliases, e.WithId(sql.ColumnId(col.id)).(*expression.Alias))
			}
		default:
		}

		// projection dependencies -> table cols needed above
		var findSelectDeps func(*sql.Context, sql.Expression) bool
		findSelectDeps = func(ctx *sql.Context, e sql.Expression) bool {
			switch e := e.(type) {
			case *expression.GetField:
				colName := strings.ToLower(e.String())
				key := windowPassthroughKey(e)
				if !selectStr[colName] && !selectStr[key] {
					selectExprs = append(selectExprs, e)
					selectGfs = append(selectGfs, e)
					selectStr[key] = true
				}
			case *plan.Subquery:
				e.Correlated().ForEach(func(colId sql.ColumnId) {
					if correlated, found := projScope.parent.getCol(colId); found {
						findSelectDeps(ctx, correlated.scalarGf())
					}
				})
			default:
			}
			return false
		}
		transform.InspectExpr(b.ctx, col.scalar, findSelectDeps)
	}
	for _, e := range fromScope.extraCols {
		// accessory cols used by ORDER_BY, HAVING
		key := windowPassthroughKey(e.scalarGf())
		if !selectStr[e.String()] && !selectStr[key] {
			selectExprs = append(selectExprs, e.scalarGf())
			selectGfs = append(selectGfs, e.scalarGf())
			selectStr[key] = true
		}
	}

	outScope := fromScope
	window := plan.NewWindow(selectExprs, fromScope.node)
	fromScope.node = window

	if len(aliases) > 0 {
		outScope.node = plan.NewProject(b.ctx, append(selectGfs, aliases...), outScope.node)
	}

	return outScope
}

// windowPassthroughKey identifies a column passed through a window node. Columns with an id are keyed by it, since a
// derived table may expose several columns sharing a name.
func windowPassthroughKey(e sql.Expression) string {
	if gf, ok := e.(*expression.GetField); ok && gf.Id() != 0 {
		return fmt.Sprintf("#%d", gf.Id())
	}
	return strings.ToLower(e.String())
}

// expressionIsNonDeterministic reports whether an expression tree contains a nondeterministic expression.
func expressionIsNonDeterministic(ctx *sql.Context, expr sql.Expression) bool {
	return transform.InspectExpr(ctx, expr, func(_ *sql.Context, child sql.Expression) bool {
		nondeterministic, ok := child.(sql.NonDeterministicExpression)
		return ok && nondeterministic.IsNonDeterministic()
	})
}

func (b *Builder) buildNamedWindows(fromScope *scope, window ast.Window) {
	// topo sort first
	adj := make(map[string]*ast.WindowDef)
	for _, w := range window {
		adj[w.Name.Lowered()] = w
	}

	var topo []*ast.WindowDef
	var seen map[string]bool
	var dfs func(string)
	dfs = func(name string) {
		if ok, _ := seen[name]; ok {
			b.handleErr(sql.ErrCircularWindowInheritance.New())
		}
		cur, ok := adj[name]
		if !ok {
			b.handleErr(sql.ErrUnknownWindowName.New(name))
		}
		seen[name] = true
		if ref := cur.NameRef.Lowered(); ref != "" {
			dfs(ref)
		}
		topo = append(topo, cur)
	}
	for _, w := range adj {
		seen = make(map[string]bool)
		dfs(w.Name.Lowered())
	}

	fromScope.windowDefs = make(map[string]*sql.WindowDefinition)
	for _, w := range topo {
		fromScope.windowDefs[w.Name.Lowered()] = b.buildWindowDef(fromScope, w)
	}
	return
}

func (b *Builder) buildWindowDef(fromScope *scope, def *ast.WindowDef) *sql.WindowDefinition {
	if def == nil {
		return nil
	}

	// TODO: We might be able to reuse b.buildSortConditions with some refactoring
	sortConditions := make(sql.SortConditions, len(def.OrderBy))
	for i, c := range def.OrderBy {
		// resolve col in fromScope
		e := b.buildWindowClauseScalar(fromScope, c.Expr, "window order by")
		so := sql.Ascending
		if c.Direction == ast.DescScr {
			so = sql.Descending
		}
		sortConditions[i] = sql.SortCondition{
			Expr:         e,
			Order:        so,
			NullOrdering: nullOrdering(sortNullsLast(c, so == sql.Descending)),
		}
	}

	partitions := make([]sql.Expression, len(def.PartitionBy))
	for i, expr := range def.PartitionBy {
		partitions[i] = b.buildWindowClauseScalar(fromScope, expr, "window partition by")
	}

	frame := plan.NewExcludingWindowFrame(b.NewFrame(fromScope, def.Frame), b.getFrameExclusion(def.Frame))

	windowDef := sql.NewWindowDefinition(partitions, sortConditions, frame, def.NameRef.Lowered(), def.Name.Lowered())
	if nameRef := def.NameRef.Lowered(); nameRef != "" {
		ref, ok := fromScope.windowDefs[nameRef]
		if !ok {
			b.handleErr(sql.ErrUnknownWindowName.New(nameRef))
		}
		// this is only safe if windows are built in topo order
		windowDef = b.mergeWindowDefs(windowDef, ref)
		// collapse dependencies if any reference this window
		fromScope.windowDefs[windowDef.Name] = windowDef
	}

	// According to MySQL documentation at https://dev.mysql.com/doc/refman/8.0/en/window-functions-usage.html
	// "If OVER() is empty, the window consists of all query rows and the window function computes a result using all rows."
	// This must be evaluated after merging with any referenced named window (OVER w), since the
	// referenced window's ORDER BY determines the correct default frame, not this def's own (possibly empty) ORDER BY.
	if len(windowDef.OrderBy) == 0 && windowDef.Frame == nil {
		windowDef.Frame = plan.NewRowsUnboundedPrecedingToUnboundedFollowingFrame()
	}

	return windowDef
}

// buildWindowClauseScalar builds an expression inside a window
// PARTITION BY or ORDER BY clause.
//
// In window clauses, a plain alias reference (e.g. "ORDER BY my_alias")
// is not allowed, but an expression using an alias (e.g. "ORDER BY
// my_alias + 1") is allowed and resolves to the underlying expression.
// See [window functions], [column aliases].
//
// [window functions]: https://dev.mysql.com/doc/refman/8.4/en/window-functions-usage.html
// [column aliases]: https://dev.mysql.com/doc/refman/8.4/en/problems-with-alias.html
func (b *Builder) buildWindowClauseScalar(inScope *scope, e ast.Expr, clause string) sql.Expression {
	_, isColRef := e.(*ast.ColName)
	defer b.withWindowState(clause, isColRef)()
	return b.buildScalar(inScope, e)
}

// windowDisplayName returns a human-readable label for a window definition, for use in error
// messages. Anonymous windows (an inline OVER (w ...) clause rather than a named WINDOW w AS (...))
// have no name of their own, so they fall back to a generic label.
func windowDisplayName(def *sql.WindowDefinition) string {
	if def.Name != "" {
		return def.Name
	}
	return "OVER clause"
}

// mergeWindowDefs combines the attributes of two window definitions or returns
// an error if the two are incompatible. [def] should have a reference to
// [ref] through [def.Ref], and the return value drops the reference to indicate
// the two were properly combined.
func (b *Builder) mergeWindowDefs(def, ref *sql.WindowDefinition) *sql.WindowDefinition {
	if ref.Ref != "" {
		panic("unreachable; cannot merge unresolved window definition")
	}

	var orderBy sql.SortConditions
	switch {
	case len(def.OrderBy) > 0 && len(ref.OrderBy) > 0:
		err := sql.ErrInvalidWindowInheritance.New(windowDisplayName(def), def.Ref, "both contain order by clause")
		b.handleErr(err)
	case len(def.OrderBy) > 0:
		orderBy = def.OrderBy
	case len(ref.OrderBy) > 0:
		orderBy = ref.OrderBy
	default:
	}

	var partitionBy []sql.Expression
	switch {
	case len(def.PartitionBy) > 0 && len(ref.PartitionBy) > 0:
		err := sql.ErrInvalidWindowInheritance.New(windowDisplayName(def), def.Ref, "both contain partition by clause")
		b.handleErr(err)
	case len(def.PartitionBy) > 0:
		partitionBy = def.PartitionBy
	case len(ref.PartitionBy) > 0:
		partitionBy = ref.PartitionBy
	default:
		partitionBy = []sql.Expression{}
	}

	_, isDefDefaultFrame := def.Frame.(*plan.RowsUnboundedPrecedingToUnboundedFollowingFrame)
	_, isRefDefaultFrame := ref.Frame.(*plan.RowsUnboundedPrecedingToUnboundedFollowingFrame)

	var frame sql.WindowFrame
	switch {
	case def.Frame != nil && ref.Frame != nil:
		// if both frames are set and one is RowsUnboundedPrecedingToUnboundedFollowingFrame (default),
		// we should use the other frame
		if isDefDefaultFrame {
			frame = ref.Frame
		} else if isRefDefaultFrame {
			frame = def.Frame
		} else {
			// if both frames have identical string representations, use either one
			df := def.Frame.String()
			rf := ref.Frame.String()
			if df != rf {
				err := sql.ErrInvalidWindowInheritance.New(windowDisplayName(def), def.Ref, "both contain different frame clauses")
				b.handleErr(err)
			}
			frame = def.Frame
		}
	case isDefDefaultFrame, isRefDefaultFrame:
		// The default frame was only correct in the context of the (partial) window definition
		// that computed it, which may not have known about an ORDER BY contributed by the other
		// side of this merge. Leave frame unset so the caller re-derives the correct default from
		// the fully merged ORDER BY, rather than blindly propagating a stale sentinel value.
	case def.Frame != nil:
		frame = def.Frame
	case ref.Frame != nil:
		frame = ref.Frame
	default:
	}

	return sql.NewWindowDefinition(partitionBy, orderBy, frame, "", def.Name)
}

// addHavingDeps adds source columns referenced by HAVING to fromScope's
// extra projections, including input columns of referenced aggregates.
func (b *Builder) addHavingDeps(fromScope *scope, having sql.Expression) {
	addField := func(gf *expression.GetField) {
		col, found := fromScope.findColumn(gf.Id())
		if !found {
			return
		}
		col.scalar = expression.NewGetFieldWithTable(int(col.id), 0, col.typ, col.db, col.table, col.col, col.nullable)
		fromScope.addExtraColumn(col)
	}
	addAggregateFields := func(id sql.ColumnId) bool {
		for _, col := range fromScope.groupBy.aggs {
			if sql.ColumnId(col.id) != id {
				continue
			}
			sql.Inspect(b.ctx, col.scalar, func(ctx *sql.Context, expr sql.Expression) bool {
				if gf, ok := expr.(*expression.GetField); ok {
					addField(gf)
					return false
				}
				return true
			})
			return true
		}
		return false
	}
	sql.Inspect(b.ctx, having, func(ctx *sql.Context, expr sql.Expression) bool {
		if _, ok := expr.(*plan.Subquery); ok {
			return false
		}
		if gf, ok := expr.(*expression.GetField); ok {
			if gf.TableId() == 0 && addAggregateFields(gf.Id()) {
				return false
			}
			addField(gf)
			return false
		}
		return true
	})
}

func (b *Builder) buildInnerProj(fromScope, projScope *scope) *scope {
	outScope := fromScope
	var proj []sql.Expression

	// eval aliases in project scope
	for i, col := range projScope.cols {
		switch e := col.scalar.(type) {
		case *expression.Alias:
			if !e.Unreferencable() {
				proj = append(proj, e.WithId(sql.ColumnId(col.id)).(*expression.Alias))
				if exprReturnsRowIter(b.ctx, e) {
					// This projection expands expressions that return a RowIter (set-returning functions)
					// into multiple rows. The final projection must reference the expanded column rather
					// than re-evaluate the expression, which would multiply the rows again.
					projScope.cols[i].scalar = col.scalarGf()
				}
			}
		}
	}

	aliasCnt := len(proj)

	if len(proj) == 0 && !(len(fromScope.cols) == 1 && fromScope.cols[0].id == 0) {
		// remove redundant projection unless it is the single dual table column
		return outScope
	}

	for _, c := range fromScope.cols {
		proj = append(proj, c.scalarGf())
	}

	// todo: fulltext indexes depend on match alias first
	proj = append(proj[aliasCnt:], proj[:aliasCnt]...)

	if len(proj) > 0 {
		outScope.node = plan.NewProject(b.ctx, proj, outScope.node)
	}

	return outScope
}

// resolveHaving builds a HAVING predicate and registers the source columns and aggregates it needs.
func (b *Builder) resolveHaving(fromScope, projScope *scope, having *ast.Where) sql.Expression {
	if having == nil {
		return nil
	}
	fromScope.initGroupBy()

	// HAVING can reference grouped inputs, aggregate results, and SELECT aliases.
	// Build a namespace with that precedence while retaining the enclosing query
	// chain needed by correlated subqueries.
	havingScope := fromScope.replace()
	if havingScope.parent != nil {
		havingScope.parent.selectAliases = fromScope.selectAliases
	}

	// Include columns referenced by GROUP BY and aggregate inputs.
	for _, c := range fromScope.groupBy.inCols {
		if !havingScope.colset.Contains(sql.ColumnId(c.id)) {
			havingScope.addColumn(c)
		}
	}
	// Include source columns referenced inside registered aggregate expressions.
	for _, c := range fromScope.groupBy.aggregations() {
		transform.InspectExpr(b.ctx, c.scalar, func(ctx *sql.Context, e sql.Expression) bool {
			gf, ok := e.(*expression.GetField)
			if !ok {
				return false
			}
			col, found := fromScope.resolveColumn(gf.Database(), gf.Table(), gf.Name(), false, false)
			if found && !havingScope.colset.Contains(sql.ColumnId(col.id)) {
				havingScope.addColumn(col)
			}
			return false
		})
	}
	// Add SELECT outputs after source columns so an identically named alias does
	// not mask a source column. Plain column aliases also retain their unaliased
	// source name, which MySQL permits in HAVING.
	for _, c := range projScope.cols {
		if !havingScope.colset.Contains(sql.ColumnId(c.id)) {
			havingScope.addColumn(c)
		}
		alias, isAlias := c.scalar.(*expression.Alias)
		if !isAlias {
			continue
		}
		gf, isGetField := alias.Child.(*expression.GetField)
		if !isGetField {
			continue
		}
		col, found := fromScope.resolveColumn(gf.Database(), gf.Table(), gf.Name(), false, false)
		if found && !havingScope.colset.Contains(sql.ColumnId(col.id)) {
			havingScope.addColumn(col)
		}
	}

	havingScope.groupBy = fromScope.groupBy
	resolved := b.buildScalar(havingScope, having.Expr)
	b.addHavingDeps(fromScope, resolved)
	return resolved
}

// attachHaving adds a previously resolved HAVING predicate to the current plan.
// HAVING is resolved early so its aggregates can be assigned to their owning query blocks.
func (b *Builder) attachHaving(outScope *scope, having sql.Expression) {
	if having != nil {
		outScope.node = plan.NewHaving(having, outScope.node)
	}
}

// exprReturnsRowIter returns whether any expression in the tree rooted at |e| returns a RowIter rather than a
// scalar value (sql.RowIterExpression), i.e. a set-returning function.
func exprReturnsRowIter(ctx *sql.Context, e sql.Expression) bool {
	return transform.InspectExpr(ctx, e, func(ctx *sql.Context, e sql.Expression) bool {
		rie, ok := e.(sql.RowIterExpression)
		return ok && rie.ReturnsRowIter()
	})
}

// referencedColumnIDs finds and returns a ColSet of the columns referenced by |exprs|.
// Expressions inside nested subqueries are excluded.
func referencedColumnIDs(ctx *sql.Context, exprs []sql.Expression) (columns sql.ColSet) {
	for _, expr := range exprs {
		sql.Inspect(ctx, expr, func(ctx *sql.Context, expr sql.Expression) bool {
			if _, ok := expr.(*plan.Subquery); ok {
				return false
			}
			if gf, ok := expr.(*expression.GetField); ok {
				columns.Add(gf.Id())
				return false
			}
			return true
		})
	}
	return columns
}
