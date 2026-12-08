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
	"slices"

	ast "github.com/dolthub/vitess/go/vt/sqlparser"

	"github.com/dolthub/go-mysql-server/sql"
	"github.com/dolthub/go-mysql-server/sql/expression"
	"github.com/dolthub/go-mysql-server/sql/mysql_db"
	"github.com/dolthub/go-mysql-server/sql/plan"
	"github.com/dolthub/go-mysql-server/sql/types"
)

func (b *Builder) buildSelectStmt(inScope *scope, s ast.SelectStatement) (outScope *scope) {
	// A nested SELECT has its own context, so the defer restores the
	// outer query's aggregate and window settings when done.
	defer func(inAgg, inWin, inAggFilter bool) {
		b.inAgg = inAgg
		b.inWindow = inWin
		b.inAggFilter = inAggFilter
	}(b.inAgg, b.inWindow, b.inAggFilter)
	b.inAgg = false
	b.inWindow = false
	b.inAggFilter = false

	switch s := s.(type) {
	case *ast.Select:
		if s.With != nil {
			cteScope := b.buildWith(inScope, s.With)
			return b.buildSelect(cteScope, s)
		}
		return b.buildSelect(inScope, s)
	case *ast.SetOp:
		if s.With != nil {
			cteScope := b.buildWith(inScope, s.With)
			return b.buildSetOp(cteScope, s)
		}
		return b.buildSetOp(inScope, s)
	case *ast.ParenSelect:
		outScope = b.buildSelectStmt(inScope, s.Select)
		// Apply any trailing ORDER BY or LIMIT clauses attached outside the parentheses.
		if len(s.OrderBy) > 0 {
			orderByScope := b.analyzeOrderBy(outScope, outScope, s.OrderBy)
			b.buildOrderBy(outScope, orderByScope)
		}
		b.buildLimitAndOffset(inScope, outScope, s.Limit, false)
		return outScope
	default:
		b.handleErr(fmt.Errorf("unknown select statement %T", s))
	}
	return
}

// buildSelect binds and plans a SELECT statement |s| against |inScope| and
// returns its output scope.
func (b *Builder) buildSelect(inScope *scope, s *ast.Select) (outScope *scope) {
	// General order of binding:
	// 1) Get definitions in FROM.
	// 2) Build WHERE, which can only reference FROM columns.
	// 3) Bookkeep aggregation/window function usage in higher-scopes
	//    (GROUP BY, WINDOW, HAVING, SELECT, ORDER BY).
	// 4) Construct either i) aggregation, ii) window, or iii) projection over
	//    FROM clause providing expressions used in (2) (including aliases).
	// 5) Build top-level scopes, replacing aggregation and aliases with
	//    projections from (4).
	// 6) Finish with final target projections.
	parentQueryBlock := inScope.queryBlock
	fromScope := b.buildFrom(inScope, s.From)
	fromScope.queryBlock = &queryBlock{
		source:       fromScope,
		parent:       parentQueryBlock,
		correlations: inScope.nearestSubquery(),
	}
	if cn, ok := fromScope.node.(sql.CommentedNode); ok && len(s.Comments) > 0 {
		fromScope.node = cn.WithComment(string(s.Comments[0]))
	}

	// Resolve and fold named window definitions
	b.buildNamedWindows(fromScope, s.Window)

	b.buildWhere(fromScope, s.Where)
	// select *, (SELECT t2.i) from t1 left join using t2 on i;
	// select t1.*, t2.*, t2.* from ...
	//
	projScope := fromScope.push()

	// Aggregates in select list added to fromScope.groupBy.outCols.
	// Args to aggregates added to fromScope.groupBy.inCols.
	b.analyzeProjectionList(fromScope, projScope, s.SelectExprs)

	// Find aggregations in order by
	orderByScope := b.analyzeOrderBy(fromScope, projScope, s.OrderBy)

	var groupingCols []sql.Expression
	if len(s.GroupBy) > 0 {
		groupingCols = b.buildGroupingCols(fromScope, projScope, s.GroupBy, s.SelectExprs)
	}

	// Resolve HAVING before aggregation is finalized so its aggregate functions
	// are registered with the query blocks that own their arguments.
	having := b.resolveHaving(fromScope, projScope, s.Having)

	// At this point we've recorded dependencies for higher-level scopes,
	// so we can build the FROM clause
	needsAggregation := b.needsAggregation(fromScope, s)
	if needsAggregation {
		outScope = b.buildAggregation(fromScope, projScope, groupingCols, having)
	} else if fromScope.windowFuncs != nil {
		outScope = b.buildWindow(fromScope, projScope)
	} else {
		outScope = b.buildInnerProj(fromScope, projScope)
	}

	// At this point, we've combined table relations, performed aggregations,
	// and projected aliases used in higher-level clauses. Aliases and agg
	// expressions in higher level scopes will be replaced with GetField
	// references.

	if !needsAggregation {
		b.attachHaving(outScope, having)
	}

	var sortAfterDistinct bool
	if s.QueryOpts.Distinct && len(s.QueryOpts.DistinctOn) == 0 {
		sortAfterDistinct = bindSortToProjection(b.ctx, projScope, orderByScope, s.Limit != nil)
	}
	if !sortAfterDistinct {
		b.buildOrderBy(outScope, orderByScope)
	}

	// Last level projection restricts outputs to target projections.
	b.buildProjection(outScope, projScope)
	outScope = projScope

	if err := b.buildDistinct(outScope, s.QueryOpts.Distinct, s.QueryOpts.DistinctOn); err != nil {
		b.handleErr(err)
	}
	if sortAfterDistinct {
		b.buildOrderBy(outScope, orderByScope)
	}

	// OFFSET and LIMIT are last
	b.buildLimitAndOffset(outScope, outScope, s.Limit, s.QueryOpts.SQLCalcFoundRows)

	b.buildForUpdateOf(s.Lock, fromScope)

	return
}

func (b *Builder) buildLimitAndOffset(inScope, outScope *scope, limit *ast.Limit, calcFoundRows bool) {
	if limit == nil {
		return
	}
	offset := b.buildOffset(inScope, limit)
	if offset != nil {
		outScope.node = plan.NewOffset(offset, outScope.node)
	}
	limitExpr := b.buildLimit(inScope, limit)
	if limitExpr != nil {
		l := plan.NewLimit(limitExpr, outScope.node)
		l.CalcFoundRows = calcFoundRows
		outScope.node = l
	}
}

func (b *Builder) buildLimit(inScope *scope, limit *ast.Limit) sql.Expression {
	if limit != nil && limit.Rowcount != nil {
		return b.buildLimitVal(inScope, limit.Rowcount)
	}
	return nil
}

func (b *Builder) buildOffset(inScope *scope, limit *ast.Limit) sql.Expression {
	if limit != nil && limit.Offset != nil {
		e := b.buildLimitVal(inScope, limit.Offset)
		if lit, ok := e.(*expression.Literal); ok {
			// Check if offset starts at 0, if so, we can just remove the offset node.
			// Only cast to int8, as a larger int type just means a non-zero offset.
			if val, err := lit.Eval(b.ctx, nil); err == nil {
				if v, ok := val.(int64); ok && v == 0 {
					return nil
				}
			}
		}
		return e
	}
	return nil
}

// buildLimitVal resolves a literal numeric type or a numeric
// procedure parameter
func (b *Builder) buildLimitVal(inScope *scope, e ast.Expr) sql.Expression {
	switch e := e.(type) {
	case *ast.ColName:
		if e.StoredProcVal != nil {
			return b.buildLimitVal(inScope, e.StoredProcVal)
		}
		if inScope.procActive() {
			if col, ok := inScope.proc.GetVar(e.String()); ok {
				// proc param is OK
				if pp, ok := col.scalarGf().(*expression.ProcedureParam); ok {
					if !pp.Type(b.ctx).Promote().Equals(types.Int64) && !pp.Type(b.ctx).Promote().Equals(types.Uint64) {
						err := fmt.Errorf("the variable '%s' has a non-integer based type: %s", pp.Name(), pp.Type(b.ctx).String())
						b.handleErr(err)
					}
					return pp
				}
			}
		}
		err := fmt.Errorf("limit expression expected to be numeric or procedure parameter, found invalid column: %s", e.String())
		b.handleErr(err)
	default:
		l := b.buildScalar(inScope, e)
		return b.typeCoerceLiteral(l)
	}
	return nil
}

func (b *Builder) typeCoerceLiteral(e sql.Expression) sql.Expression {
	// todo this should be in a module that can generically coerce to a type or type class
	switch e := e.(type) {
	case *expression.Literal:
		val, _, err := types.Int64.Convert(b.ctx, e.Value())
		if err != nil {
			err = fmt.Errorf("%s: %w", err.Error(), sql.ErrInvalidTypeForLimit.New(types.Int64, e.Type(b.ctx)))
		}
		return expression.NewLiteral(val, types.Int64)
	case *expression.BindVar:
		return e
	default:
		err := sql.ErrInvalidTypeForLimit.New(expression.Literal{}, e)
		b.handleErr(err)
	}
	return nil
}

// buildDistinct creates a new plan.Distinct node if the query has a DISTINCT option.
// If the query has both DISTINCT and ALL, an error is returned.
func (b *Builder) buildDistinct(inScope *scope, distinct bool, distinctOn ast.Exprs) error {
	if !distinct {
		return nil
	}
	distinctOnExprs := make([]sql.Expression, len(distinctOn))
	for i := range distinctOn {
		distinctOnExprs[i] = b.buildScalar(inScope, distinctOn[i])
	}
	var err error
	inScope.node, err = b.f.buildDistinct(b.ctx, inScope.node, inScope.refsSubquery, distinctOnExprs)
	return err
}

// bindSortToProjection rebinds every sort key in |orderByScope| to an output
// column of |projScope| so sorting can run above DISTINCT on fewer rows.
//
// Keys match by column ID first, then by exact (case-sensitive) deterministic
// expression text. When |hasLimit| is true (for a LIMIT on this SELECT), it
// declines if an unreferenced output column is computed so LIMIT keeps early
// termination below the projection. It returns false without modifying either
// scope when it declines.
func bindSortToProjection(ctx *sql.Context, projScope, orderByScope *scope, hasLimit bool) bool {
	if len(orderByScope.cols) == 0 {
		return false
	}
	matched := make([]int, len(orderByScope.cols))
	for i, oc := range orderByScope.cols {
		matched[i] = slices.IndexFunc(projScope.cols, func(pc scopeColumn) bool {
			return oc.id != 0 && pc.id == oc.id
		})
		if matched[i] >= 0 {
			continue
		}
		target := unwrapAlias(oc.scalar)
		if target == nil || expressionIsNonDeterministic(ctx, target) {
			return false
		}
		key := target.String()
		matched[i] = slices.IndexFunc(projScope.cols, func(pc scopeColumn) bool {
			e := unwrapAlias(pc.scalar)
			return e != nil && e.String() == key
		})
		if matched[i] < 0 {
			return false
		}
	}
	if hasLimit {
		for j, pc := range projScope.cols {
			switch unwrapAlias(pc.scalar).(type) {
			case nil, *expression.GetField, *expression.Literal:
			default:
				if !slices.Contains(matched, j) {
					return false
				}
			}
		}
	}
	for i, j := range matched {
		pc := &projScope.cols[j]
		switch pc.scalar.(type) {
		case *expression.Literal, *expression.ProcedureParam:
			orderByScope.cols[i].scalar = pc.scalar
			continue
		case nil, sql.IdExpression:
		default:
			// Give bare expressions the column ID so execution indexing
			// resolves the projected slot by ID.
			alias := expression.NewAlias(ctx, pc.col, pc.scalar).AsUnreferencable().WithId(sql.ColumnId(pc.id))
			pc.scalar = alias
			pc.nullable = alias.IsNullable(ctx)
		}
		orderByScope.cols[i].scalar = pc.scalarGf()
	}
	return true
}

// unwrapAlias returns the child of |e| when |e| is an Alias, or |e| itself.
func unwrapAlias(e sql.Expression) sql.Expression {
	if a, ok := e.(*expression.Alias); ok {
		return a.Child
	}
	return e
}

func (b *Builder) currentDb() sql.Database {
	if b.currentDatabase == nil {
		if b.ctx.GetCurrentDatabase() == "" {
			err := sql.ErrNoDatabaseSelected.New()
			b.handleErr(err)
		}
		database, err := b.cat.Database(b.ctx, b.ctx.GetCurrentDatabase())
		if err != nil {
			b.handleErr(err)
		}
		b.currentDatabase = database
	}
	if privilegedDatabase, ok := b.currentDatabase.(mysql_db.PrivilegedDatabase); ok {
		b.currentDatabase = privilegedDatabase.Unwrap()
	}
	return b.currentDatabase
}

// tryCurrentDb is like currentDb, but returns nil instead of an error when the current database can't be resolved.
func (b *Builder) tryCurrentDb() sql.Database {
	if b.currentDatabase == nil {
		database, err := b.cat.Database(b.ctx, b.ctx.GetCurrentDatabase())
		if err != nil {
			return nil
		}
		b.currentDatabase = database
	}
	return b.currentDb()
}

// isSchemaDb return true if the current database is sql.SchemaDatabase,
// which means it is Doltgres database supports schemas. If there is no
// database found, it returns false.
func (b *Builder) isSchemaDb() bool {
	if b.currentDatabase == nil {
		currentDbName := b.ctx.GetCurrentDatabase()
		if currentDbName == "" {
			return false
		}
		database, err := b.cat.Database(b.ctx, b.ctx.GetCurrentDatabase())
		if err != nil {
			return false
		}
		b.currentDatabase = database
	}
	if privilegedDatabase, ok := b.currentDatabase.(mysql_db.PrivilegedDatabase); ok {
		b.currentDatabase = privilegedDatabase.Unwrap()
	}
	_, isSchDb := b.currentDatabase.(sql.SchemaDatabase)
	return isSchDb
}

func (b *Builder) renameSource(scope *scope, table string, cols []string) {
	if table != "" {
		scope.setTableAlias(table)
	}
	if len(cols) > 0 {
		scope.setColAlias(cols)
	}
	for i, c := range scope.cols {
		c.scalar = nil
		scope.cols[i] = c
	}
}

// buildForUpdateOf builds the `FOR UPDATE OF` clause, ensuring that all tables listed are
// present in the clause. `FOR UPDATE` in general is a no-op, so `FOR UPDATE OF` is
// also a no-op: https://www.dolthub.com/blog/2023-10-23-hold-my-beer/
// TODO: implement actual row-level locking for `FOR UPDATE` clauses in general.
func (b *Builder) buildForUpdateOf(lock *ast.Lock, fromScope *scope) {
	if lock == nil {
		return
	}

	for _, tableName := range lock.Tables {
		tableNameStr := tableName.Name.String()

		if !fromScope.hasTable(tableNameStr) {
			b.handleErr(sql.ErrUnresolvedTableLock.New(tableNameStr))
			return
		}
	}
}
