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
	"strings"

	ast "github.com/dolthub/vitess/go/vt/sqlparser"

	"github.com/dolthub/go-mysql-server/sql"
	"github.com/dolthub/go-mysql-server/sql/expression"
	"github.com/dolthub/go-mysql-server/sql/expression/function/aggregation"
	"github.com/dolthub/go-mysql-server/sql/plan"
	"github.com/dolthub/go-mysql-server/sql/transform"
	"github.com/dolthub/go-mysql-server/sql/types"
)

// analyzeOrderBy resolves each sort term in |order| into a sort scope so later
// planning stages know which expressions and columns to carry into the sort.
//
// Each term is resolved against |projScope| (the query's output expressions)
// and |fromScope| (the input tables and aggregates). Column names check
// |projScope| aliases first and fall back to |fromScope|, registering any
// unprojected input columns as extra dependencies. General expressions are
// built against |fromScope| and record any columns or aggregates they read.
//
// Positive integer literals are 1-based positions into |projScope|. Each
// column in the returned scope stores either an expression to evaluate during
// sorting or a nil scalar to signal that the sort should read the column by
// its ID from the projection below it. Named aliases are projected below the
// sort and use a nil scalar, while unnamed aliases are only output labels and
// unwrap to their child expression.
func (b *Builder) analyzeOrderBy(fromScope, projScope *scope, order ast.OrderBy) (outScope *scope) {
	// Order by resolves to
	// 1) alias in projScope
	// 2) column name in fromScope
	// 3) index into projection scope

	// if regular col, make sure in aggOut or add to extra cols

	outScope = fromScope.replace()
	for _, o := range order {
		var descending bool
		switch strings.ToLower(o.Direction) {
		default:
			err := errInvalidSortOrder.New(o.Direction)
			b.handleErr(err)
		case ast.AscScr:
			descending = false
		case ast.DescScr:
			descending = true
		}
		nullsLast := sortNullsLast(o, descending)
		expr := unwrapExpression(o.Expr)
		switch e := expr.(type) {
		case *ast.ColName:
			// check for projection alias first
			dbName := strings.ToLower(e.Qualifier.DbQualifier.String())
			tblName := strings.ToLower(e.Qualifier.Name.String())
			colName := strings.ToLower(e.Name.String())
			c, ok := projScope.resolveColumn(dbName, tblName, colName, false, false)
			if ok {
				if _, ok := c.scalar.(*expression.Alias); ok {
					// take ref dependency on expression lower in tree
					c.scalar = nil
				}
				c.descending = descending
				c.nullsLast = nullsLast
				outScope.addColumn(c)
				continue
			}

			// fromScope col
			c, ok = fromScope.resolveColumn(dbName, tblName, colName, true, false)
			if !ok {
				err := sql.ErrColumnNotFound.New(e.Name)
				b.handleErr(err)
			}
			c.descending = descending
			c.nullsLast = nullsLast
			c.scalar = c.scalarGf()
			outScope.addColumn(c)
			fromScope.addExtraColumn(c)
		case *ast.SQLVal:
			// integer literal into projScope
			// else throw away
			v, ok := b.normalizeIntVal(e)
			if ok {
				idx, _, err := types.Int64.Convert(b.ctx, v)
				if err != nil {
					b.handleErr(err)
				}
				intIdx, ok := idx.(int64)
				if !ok {
					b.handleErr(fmt.Errorf("expected integer order by literal"))
				}
				// negative intIdx is allowed in MySQL, and is treated as a no-op
				if intIdx < 0 {
					continue
				}
				if projScope == nil || len(projScope.cols) == 0 {
					err := fmt.Errorf("invalid order by ordinal context")
					b.handleErr(err)
				}
				// MySQL throws a column not found for intIdx = 0 and intIdx > len(cols)
				if intIdx > int64(len(projScope.cols)) || intIdx == 0 {
					err := sql.ErrColumnNotFound.New(fmt.Sprintf("%d", intIdx))
					b.handleErr(err)
				}
				target := projScope.cols[intIdx-1]
				scalar := target.scalar
				if scalar == nil {
					scalar = target.scalarGf()
				}
				if a, ok := target.scalar.(*expression.Alias); ok {
					if a.Unreferencable() {
						if fromScope.groupBy != nil {
							for _, c := range fromScope.groupBy.outScope.cols {
								if target.id == c.id {
									target = c
								}
							}
						}
						// Evaluate the child expression directly because
						// unnamed aliases are not emitted below the sort.
						scalar = a.Child
					} else {
						// Leave scalar nil so the sort reads the already
						// projected column by its ID instead of recomputing.
						scalar = nil
					}
				}
				outScope.addColumn(scopeColumn{
					tableId:    target.tableId,
					col:        target.col,
					scalar:     scalar,
					typ:        target.typ,
					nullable:   target.nullable,
					descending: descending,
					nullsLast:  nullsLast,
					id:         target.id,
				})
			}
		default:
			// track order by col
			// replace aggregations with refs
			// pick up auxiliary cols
			expr := b.buildScalar(fromScope, e)
			_, ok := outScope.getExpr(expr.String(), true)
			if ok {
				continue
			}
			// aggregate ref -> expr.String() in
			// or compound expression
			expr, _, _ = transform.Expr(b.ctx, expr, func(ctx *sql.Context, e sql.Expression) (sql.Expression, transform.TreeIdentity, error) {
				//  get fields outside of aggs need to be in extra cols
				switch e := e.(type) {
				case *expression.GetField:
					c, ok := fromScope.getCol(e.Id())
					if !ok {
						c, ok = fromScope.resolveColumn("", strings.ToLower(e.Table()), strings.ToLower(e.Name()), true, false)
						if !ok {
							err := sql.ErrColumnNotFound.New(e.Name())
							b.handleErr(err)
						}
					}
					fromScope.addExtraColumn(c)
				case sql.WindowAdaptableExpression:
					// has to have been ref'd already
					id, ok := fromScope.getExpr(e.String(), true)
					if !ok {
						err := fmt.Errorf("failed to ref aggregate expression: %s", e.String())
						b.handleErr(err)
					}
					return expression.NewGetField(int(id), e.Type(ctx), e.String(), e.IsNullable(ctx)), transform.NewTree, nil
				default:
				}
				return e, transform.SameTree, nil
			})
			col := scopeColumn{
				col:        expr.String(),
				scalar:     expr,
				typ:        expr.Type(b.ctx),
				nullable:   expr.IsNullable(b.ctx),
				descending: descending,
				nullsLast:  nullsLast,
			}
			outScope.newColumn(col)
		}
	}
	return
}

func (b *Builder) normalizeValArg(e *ast.SQLVal) (sql.Expression, bool) {
	if e.Type != ast.ValArg || b.bindCtx == nil {
		return nil, false
	}
	name := strings.TrimPrefix(string(e.Val), ":")
	if b.bindCtx.Bindings == nil {
		err := fmt.Errorf("bind variable not provided: '%s'", name)
		b.handleErr(err)
	}
	bv, ok := b.bindCtx.GetSubstitute(name)
	if !ok {
		err := fmt.Errorf("bind variable not provided: '%s'", name)
		b.handleErr(err)
	}
	return bv, true
}

func (b *Builder) normalizeIntVal(e *ast.SQLVal) (any, bool) {
	if e.Type == ast.IntVal {
		lit := b.convertInt(e.Val, 10)
		return lit.Value(), true
	} else if replace, ok := b.normalizeValArg(e); ok {
		if lit, ok := replace.(*expression.Literal); ok && types.IsNumber(lit.Type(b.ctx)) {
			return lit.Value(), true
		}
	}
	return nil, false
}

func (b *Builder) buildOrderBy(inScope, orderByScope *scope) {
	if len(orderByScope.cols) == 0 {
		return
	}
	sortConditions := b.buildSortConditions(orderByScope, transform.SameTree)
	sort, err := b.f.buildSort(b.ctx, inScope.node, sortConditions, orderByScope.colset, inScope.refsSubquery)
	if err != nil {
		b.handleErr(err)
	}
	inScope.node = sort
	return
}

// buildSortConditions builds a sql.SortConditions based on an ORDER BY scope and also returns dependencies
func (b *Builder) buildSortConditions(orderByScope *scope, sameAlias transform.TreeIdentity) sql.SortConditions {
	sortConditions := make(sql.SortConditions, len(orderByScope.cols))
	for i, c := range orderByScope.cols {
		so := sql.Ascending
		if c.descending {
			so = sql.Descending
		}
		scalar := c.scalar
		if scalar == nil {
			scalar = c.scalarGf()
		}
		// Some nodes such as unions pass ORDER BYs to the top scope, where the original ORDER BY may no longer be
		// accessible. It is safe to assume that the alias has already been computed.
		if !sameAlias {
			scalar, _, _ = transform.Expr(b.ctx, scalar, func(ctx *sql.Context, e sql.Expression) (sql.Expression, transform.TreeIdentity, error) {
				switch e := e.(type) {
				case *expression.Alias:
					return expression.NewGetField(int(c.id), e.Type(ctx), e.Name(), e.IsNullable(ctx)), transform.NewTree, nil
				default:
					return e, transform.SameTree, nil
				}
			})
		}
		sortConditions[i] = sql.SortCondition{
			Expr:         scalar,
			Order:        so,
			NullOrdering: nullOrdering(c.nullsLast),
		}
	}
	return sortConditions
}

// sortNullsLast returns whether an ORDER BY term ranks NULL above every other value. MySQL ranks NULL below every
// value, and a NULLS FIRST or NULLS LAST clause places NULL relative to the sort direction.
func sortNullsLast(o *ast.Order, descending bool) bool {
	switch o.NullsOrder {
	case ast.NullsFirstStr:
		return descending
	case ast.NullsLastStr:
		return !descending
	}
	return false
}

// nullOrdering converts the NULL rank of an ORDER BY term into a sql.NullOrdering.
func nullOrdering(nullsLast bool) sql.NullOrdering {
	if nullsLast {
		return sql.NullsLast
	}
	return sql.NullsFirst
}

// buildOrderedInjectedExpr builds an InjectedExpr with an ORDER BY dependency
func (b *Builder) buildOrderedInjectedExpr(inScope *scope, e *ast.OrderedInjectedExpr) sql.Expression {
	if b.inAggFilter {
		b.handleErr(sql.ErrAggregateInFilter.New())
	}
	inScope.initGroupBy()
	gb := inScope.groupBy

	var resolvedChildren []any
	if len(e.Children) > 0 {
		resolvedChildren = make([]any, len(e.Children))
		for i, child := range e.Children {
			resolvedChildren[i] = b.buildScalar(inScope, child)
		}
	} else {
		resolvedChildren = make([]any, len(e.SelectExprChildren))
		for i, child := range e.SelectExprChildren {
			resolvedChildren[i] = b.selectExprToExpression(inScope, child)
		}
	}

	orderByScope := b.analyzeOrderBy(inScope, inScope, e.OrderBy)
	sortConditions := b.buildSortConditions(orderByScope, transform.SameTree)

	resolvedChildren = append(resolvedChildren, sortConditions)

	expr := b.buildInjectedExpressionFromResolvedChildren(e.InjectedExpr, resolvedChildren)
	agg, ok := expr.(sql.Aggregation)
	if !ok {
		b.handleErr(fmt.Errorf("expected sql.Aggregation, got %T", expr))
	}
	if filter := b.buildAggregateFilter(inScope, e.Filter); filter != nil {
		agg = aggregation.NewFilter(agg, filter)
	}

	return gb.registerAggregate(b.ctx, plan.AliasSubqueryString(b.ctx, agg), agg)
}

// unwrapExpression unwraps expressions wrapped in ParenExpr (parenthesis)
// TODO: consider moving this function to a different file or package since it seems like it could be used in other
// places
func unwrapExpression(expr ast.Expr) ast.Expr {
	if parensExpr, ok := expr.(*ast.ParenExpr); ok {
		return unwrapExpression(parensExpr.Expr)
	}
	return expr
}
