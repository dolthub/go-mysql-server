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
	"reflect"

	"github.com/dolthub/go-mysql-server/sql"
	"github.com/dolthub/go-mysql-server/sql/expression"
	"github.com/dolthub/go-mysql-server/sql/plan"
	"github.com/dolthub/go-mysql-server/sql/transform"
)

type filtersByTable map[sql.TableId][]sql.Expression

func newFiltersByTable() filtersByTable {
	return make(filtersByTable)
}

// merge adds the filters in |f2| to |f|. Filters are collected top-down, so |f2| holds filters from a node nested below
// the filters already in |f|. The nested filters are logically applied first and may guard against errors in the outer
// filters (e.g. `b <> 0` guarding `a / b > 0`), so they are placed first: AND evaluates its operands left to right with
// short-circuiting.
func (f filtersByTable) merge(f2 filtersByTable) {
	for k, exprs := range f2 {
		merged := make([]sql.Expression, 0, len(exprs)+len(f[k]))
		merged = append(merged, exprs...)
		f[k] = append(merged, f[k]...)
	}
}

func (f filtersByTable) size() int {
	return len(f)
}

// getFiltersByTable returns a map of table name to filter expressions on that table for the node provided. Any
// predicates that contain no table or more than one table are not included in the result.
func getFiltersByTable(ctx *sql.Context, n sql.Node, scope *plan.Scope, projectedExpressions map[sql.ColumnId]sql.Expression) filtersByTable {
	filters := newFiltersByTable()
	transform.Inspect(n, func(node sql.Node) bool {
		switch node := node.(type) {
		case *plan.Filter:
			fs := exprToTableFilters(ctx, node.Expression, scope, projectedExpressions)
			filters.merge(fs)
		}
		return true
	})

	return filters
}

// exprToTableFilters returns a map of table name to filter expressions on that table for all parts of the expression
// given, split at AND. Any expressions that contain subqueries, or refer to more than one table, are not included in
// the result.
func exprToTableFilters(ctx *sql.Context, expr sql.Expression, scope *plan.Scope, projectionExpressions map[sql.ColumnId]sql.Expression) filtersByTable {
	return exprsToTableFilters(ctx, expression.SplitConjunction(ctx, expr), scope, projectionExpressions)
}

// exprsToTableFilters groups |exprs| by the single table each expression
// references.
//
// Correlated column references in |scope| are ignored. Expressions must
// reference exactly one assigned table and contain no subqueries. References in
// |projectionExpressions| are expanded to find their underlying tables.
func exprsToTableFilters(ctx *sql.Context, exprs []sql.Expression, scope *plan.Scope, projectionExpressions map[sql.ColumnId]sql.Expression) filtersByTable {
	filters := newFiltersByTable()
	for _, expr := range exprs {
		var seenTables = make(map[sql.TableId]bool)
		var lastTable sql.TableId
		hasSubquery := false
		var findGetFields func(*sql.Context, sql.Expression) bool
		findGetFields = func(ctx *sql.Context, e sql.Expression) bool {
			f, ok := e.(*expression.GetField)
			if ok {
				id := f.Id()
				// A GetField that resolves to an outer scope or lateral scope
				// is effectively constant and can be skipped.
				if scope.Correlated().Contains(id) {
					// TODO: it might be a tiny bit more optimal to return false here. GetField expressions have no
					//  children anyways
					return true
				}
				if projectionExpression, ok := projectionExpressions[id]; ok {
					sql.Inspect(ctx, projectionExpression, findGetFields)
					return true
				}
				table := f.TableId()
				if !seenTables[table] {
					seenTables[table] = true
					lastTable = table
				}
			} else if _, isSubquery := e.(*plan.Subquery); isSubquery {
				hasSubquery = true
				return false
			}

			return true
		}
		sql.Inspect(ctx, expr, findGetFields)

		// A TableId equaling 0 means it was never assigned. We don't want to match these filters because there may be
		// multiple tables with unassigned TableIds.
		if lastTable != 0 && len(seenTables) == 1 && !hasSubquery {
			filters[lastTable] = append(filters[lastTable], expr)
		}
	}

	return filters
}

type filterSet struct {
	filtersByTable        filtersByTable
	projectionExpressions map[sql.ColumnId]sql.Expression
	handledFilters        []sql.Expression
}

// newFilterSet returns a new filter set that will track available filters with the filters and aliases given. Aliases
// are necessary to normalize expressions from indexes when in the presence of aliases.
func newFilterSet(
	ctx *sql.Context,
	filter *plan.Filter,
	scope *plan.Scope,
	projectionExpressions map[sql.ColumnId]sql.Expression,
) *filterSet {
	filtersByTable := getFiltersByTable(ctx, filter, scope, projectionExpressions)
	return &filterSet{
		filtersByTable:        filtersByTable,
		projectionExpressions: projectionExpressions,
	}
}

func newEmptyFilterSet(projectionExpressions map[sql.ColumnId]sql.Expression) *filterSet {
	return &filterSet{
		projectionExpressions: projectionExpressions,
		filtersByTable:        newFiltersByTable(),
	}
}

// newChildFilterSet adds filter expressions to filtersByTable and creates a new filterSet. Creating a new filterSet is
// necessary to avoid adding extra entries to handledFilters from other branches in the node tree.
func (fs *filterSet) newChildFilterSet(ctx *sql.Context, exprs []sql.Expression, scope *plan.Scope) *filterSet {
	fs.filtersByTable.merge(exprsToTableFilters(ctx, exprs, scope, fs.projectionExpressions))
	return &filterSet{
		filtersByTable:        fs.filtersByTable,
		projectionExpressions: fs.projectionExpressions,
	}
}

// availableFiltersForTable returns the filters that are still available for the table given (not previously marked
// handled)
func (fs *filterSet) availableFiltersForTable(table sql.TableId) []sql.Expression {
	filters, ok := fs.filtersByTable[table]
	if !ok {
		return nil
	}
	return subtractExprSet(filters, fs.handledFilters)
}

// markFiltersHandled marks the filter given as handled, so it will no longer be returned by availableFiltersForTable
func (fs *filterSet) markFiltersHandled(exprs ...sql.Expression) {
	fs.handledFilters = append(fs.handledFilters, exprs...)
}

// subtractExprSet returns all expressions in the first parameter that aren't present in the second.
func subtractExprSet(all, toSubtract []sql.Expression) []sql.Expression {
	if len(toSubtract) == 0 {
		return all
	}

	var remainder []sql.Expression

	for _, e := range all {
		var found bool
		for _, s := range toSubtract {
			if reflect.DeepEqual(e, s) {
				found = true
				break
			}
		}

		if !found {
			remainder = append(remainder, e)
		}
	}

	return remainder
}
