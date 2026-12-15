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

package rowexec

import (
	"errors"
	"fmt"
	"strings"

	"github.com/dolthub/vitess/go/vt/proto/query"
	go_errors "gopkg.in/src-d/go-errors.v1"

	"github.com/dolthub/go-mysql-server/sql"
	"github.com/dolthub/go-mysql-server/sql/hash"
	"github.com/dolthub/go-mysql-server/sql/plan"
)

type updateIter struct {
	childIter    sql.RowIter
	updater      sql.RowUpdater
	checks       sql.CheckConstraints
	returnExprs  []sql.Expression
	schema       sql.Schema
	returnSchema sql.Schema
	closed       bool
	ignore       bool
}

func (u *updateIter) Next(ctx *sql.Context) (sql.Row, error) {
	oldAndNewRow, err := u.childIter.Next(ctx)
	if err != nil {
		if go_errors.Is(err, sql.ErrRowEditCanceled) {
			return u.Next(ctx)
		}
		return nil, err
	}

	oldRow, newRow := oldAndNewRow[:len(oldAndNewRow)/2], oldAndNewRow[len(oldAndNewRow)/2:]
	if equals, err := oldRow.Equals(ctx, newRow, u.schema); err == nil {
		if !equals {
			// apply check constraints
			for _, check := range u.checks {
				if !check.Enforced {
					continue
				}

				res, err := sql.EvaluateCondition(ctx, check.Expr, newRow)
				if err != nil {
					return nil, err
				}

				if sql.IsFalse(res) {
					return nil, u.ignoreOrError(ctx, newRow, sql.ErrCheckConstraintViolated.New(check.Name))
				}
			}

			err := u.validateNullability(ctx, newRow, u.schema)
			if err != nil {
				return nil, u.ignoreOrError(ctx, newRow, err)
			}

			err = u.updater.Update(ctx, oldRow, newRow)
			if err != nil {
				return nil, u.ignoreOrError(ctx, newRow, err)
			}
		}

		if len(u.returnExprs) > 0 {
			var retExprRow sql.Row
			for _, returnExpr := range u.returnExprs {
				result, err := returnExpr.Eval(ctx, newRow)
				if err != nil {
					return nil, err
				}
				retExprRow = append(retExprRow, result)
			}
			return retExprRow, nil
		}
	} else {
		return nil, err
	}

	return oldAndNewRow, nil
}

// mysqlUpdateExpressionApplier implements MySQL's sequential UPDATE assignments.
type mysqlUpdateExpressionApplier struct{}

var _ sql.UpdateExpressionApplier = mysqlUpdateExpressionApplier{}

// ApplyRowUpdate evaluates explicit assignments sequentially, recovers conversion
// errors for IGNORE, and then applies derived updates when the row changed.
func (mysqlUpdateExpressionApplier) ApplyRowUpdate(ctx *sql.Context, updateExprs *sql.UpdateExprs, tableSchema sql.Schema, row sql.Row, ignore bool) (sql.Row, error) {
	oldRow := row
	prevWarningCount := ctx.Session.WarningCount()
	for _, updateExpr := range updateExprs.ExplicitUpdateExprs() {
		val, err := updateExpr.Eval(ctx, row)
		if err != nil {
			var wtce sql.WrappedTypeConversionError
			// MySQL always errors on invalid JSON text even under IGNORE rather than substituting a zero value.
			if !ignore || !errors.As(err, &wtce) || tableSchema[wtce.OffendingIdx].Type.Type() == query.Type_JSON {
				return nil, err
			}
			val = convertDataAndWarn(ctx, tableSchema, row.Copy(), wtce.OffendingIdx, wtce.OffendingVal, wtce.Err)
		}
		var ok bool
		row, ok = val.(sql.Row)
		if !ok {
			return nil, plan.ErrUpdateUnexpectedSetResult.New(val)
		}
	}
	if err := packetOverflowError(ctx, prevWarningCount, ignore); err != nil {
		return nil, err
	}

	if updateExprs.HasDerivedUpdates() {
		if same, err := oldRow.Equals(ctx, row, tableSchema); err != nil {
			return nil, err
		} else if !same {
			for _, updateExpr := range updateExprs.DerivedUpdateExprs() {
				val, err := updateExpr.Eval(ctx, row)
				if err != nil {
					return nil, err
				}

				var ok bool
				row, ok = val.(sql.Row)
				if !ok {
					return nil, plan.ErrUpdateUnexpectedSetResult.New(val)
				}
			}
		}
	}

	return row, nil
}

func (u *updateIter) validateNullability(ctx *sql.Context, row sql.Row, schema sql.Schema) error {
	for idx := 0; idx < len(row); idx++ {
		col := schema[idx]
		if !col.Nullable && row[idx] == nil {
			// In the case of an IGNORE we set the nil value to a default and add a warning
			if u.ignore {
				row[idx] = col.Type.Zero()
				_ = warnOnIgnorableError(ctx, row, sql.ErrInsertIntoNonNullableProvidedNull.New(col.Name)) // will always return nil
			} else {
				return sql.ErrInsertIntoNonNullableProvidedNull.New(col.Name)
			}

		}
	}
	return nil
}

func (u *updateIter) Close(ctx *sql.Context) error {
	if !u.closed {
		u.closed = true
		if err := u.updater.Close(ctx); err != nil {
			return err
		}
		return u.childIter.Close(ctx)
	}
	return nil
}

func (u *updateIter) ignoreOrError(ctx *sql.Context, row sql.Row, err error) error {
	if !u.ignore {
		return err
	}

	return warnOnIgnorableError(ctx, row, err)
}

func newUpdateIter(
	childIter sql.RowIter,
	schema sql.Schema,
	updater sql.RowUpdater,
	checks sql.CheckConstraints,
	ignore bool,
	returnExprs []sql.Expression,
	returnSchema sql.Schema,
) sql.RowIter {
	if ignore {
		return plan.NewCheckpointingTableEditorIter(&updateIter{
			childIter:    childIter,
			updater:      updater,
			schema:       schema,
			checks:       checks,
			ignore:       true,
			returnExprs:  returnExprs,
			returnSchema: returnSchema,
		}, updater)
	} else {
		return plan.NewTableEditorIter(&updateIter{
			childIter:    childIter,
			updater:      updater,
			schema:       schema,
			checks:       checks,
			returnExprs:  returnExprs,
			returnSchema: returnSchema,
		}, updater)
	}
}

// updateJoinIter wraps the child UpdateSource ProjectIter and returns join row in such a way that updates per table row are
// done once.
type updateJoinIter struct {
	updateSourceIter sql.RowIter
	// TODO: naming this joinNode is confusing. It's not always a join node because it could be wrapped inside another
	//  node
	joinNode      sql.Node
	updateTargets map[string]sql.Node
	// keylessTargets contains the lowercased names of update targets that are keyless tables
	keylessTargets map[string]bool
	caches         map[string]sql.KeyValueCache
	disposals      map[string]sql.DisposeFunc
	accumulator    *updateJoinRowHandler
	joinSchema     sql.Schema
}

var _ sql.RowIter = (*updateJoinIter)(nil)

func (u *updateJoinIter) Next(ctx *sql.Context) (sql.Row, error) {
	for {
		oldAndNewRow, err := u.updateSourceIter.Next(ctx)
		if err != nil {
			return nil, err
		}

		oldJoinRow, newJoinRow := oldAndNewRow[:len(oldAndNewRow)/2], oldAndNewRow[len(oldAndNewRow)/2:]

		tableToOldRowMap := plan.SplitRowIntoTableRowMap(oldJoinRow, u.joinSchema)
		tableToNewRowMap := plan.SplitRowIntoTableRowMap(newJoinRow, u.joinSchema)
		// RETURNING needs the first match for each target, even if its values do not change.
		returnUnchangedRow := false

		for tableName := range u.updateTargets {
			tableName = strings.ToLower(tableName)
			oldTableRow := tableToOldRowMap[tableName]

			// Handle the case of row being ignored due to it not being valid in the join row.
			if isRightOrLeftJoin(u.joinNode) {
				works, err := u.shouldUpdateDirectionalJoin(ctx, oldJoinRow, oldTableRow)
				if err != nil {
					return nil, err
				}

				if !works {
					// rewrite the newJoinRow to ensure an update does not happen
					tableToNewRowMap[tableName] = oldTableRow
					continue
				}
			}

			// Determine whether this row in the table has already been updated. Keyless tables may contain identical
			// rows that we can't tell apart, so we never consider their rows to be already updated. This is safe since
			// UPDATE JOIN is not supported for keyless tables, so a keyless target is only joined in order to filter its
			// rows (such as with an unnested subquery), which never produces the same target row more than once.
			alreadyUpdated, err := u.isAlreadyUpdated(ctx, tableName, oldTableRow)
			if err != nil {
				return nil, err
			}

			if !alreadyUpdated {
				// No accumulator means RETURNING needs row data instead of an affected-row count.
				if u.accumulator == nil {
					returnUnchangedRow = true
				}

				// updateJoin counts matched rows from join output, unless a RETURNING clause
				// is in use, in which case there will not be an accumulator assigned, since we
				// don't need to return the count of updated rows, just the RETURNING expressions.
				if u.accumulator != nil {
					u.accumulator.handleRowMatched()
				}

				continue
			}

			// If this row for the table has already been updated we rewrite the newJoinRow counterpart to ensure that this
			// returned row is not incorrectly counted by the update accumulator.
			tableToNewRowMap[tableName] = oldTableRow
		}

		newJoinRow = recreateRowFromMap(tableToNewRowMap, u.joinSchema)
		equals, err := oldJoinRow.Equals(ctx, newJoinRow, u.joinSchema)
		if err != nil {
			return nil, err
		}
		if equals && !returnUnchangedRow {
			continue
		}
		return append(oldJoinRow, newJoinRow...), nil
	}
}

func toJoinNode(node sql.Node) *plan.JoinNode {
	// TODO: rewrite this to use Inspect
	switch n := node.(type) {
	case *plan.JoinNode:
		return n
	case *plan.TopN:
		return toJoinNode(n.Child)
	case *plan.Filter:
		return toJoinNode(n.Child)
	case *plan.Project:
		return toJoinNode(n.Child)
	case *plan.Limit:
		return toJoinNode(n.Child)
	case *plan.Offset:
		return toJoinNode(n.Child)
	case *plan.Sort:
		return toJoinNode(n.Child)
	case *plan.Distinct:
		return toJoinNode(n.Child)
	case *plan.Having:
		return toJoinNode(n.Child)
	case *plan.Window:
		return toJoinNode(n.Child)
	default:
		return nil
	}
}

func isIndexedAccess(node sql.Node) bool {
	switch n := node.(type) {
	case *plan.Filter:
		return isIndexedAccess(n.Child)
	case *plan.TableAlias:
		return isIndexedAccess(n.Child)
	case *plan.JoinNode:
		return isIndexedAccess(n.Left())
	case *plan.IndexedTableAccess:
		return true
	}
	return false
}

func isRightOrLeftJoin(node sql.Node) bool {
	jn := toJoinNode(node)
	if jn == nil {
		return false
	}
	return jn.JoinType().IsLeftOuter()
}

// shouldUpdateDirectionalJoin determines whether a table row should be updated in the context of a large right/left join row.
// A table row should only be updated if 1) It fits the join conditions (the intersection of the join) 2) It fits only
// the left or right side of the join (given the direction). A row of all nils that does not pass condition 1 must not
// be part of the update operation. This is follows the logic as established in the joinIter.
func (u *updateJoinIter) shouldUpdateDirectionalJoin(ctx *sql.Context, joinRow, tableRow sql.Row) (bool, error) {
	jn := toJoinNode(u.joinNode)
	if jn == nil || !jn.JoinType().IsLeftOuter() {
		return true, fmt.Errorf("expected left join")
	}

	// If the overall row fits the join condition it is fine (i.e. middle of the venn diagram).
	// TODO: We shouldn't be evaluating the join condition on "joinRow". "joinRow" is not actually the row from the
	//  join node but rather the row from the updateSourceIter. The join node could be wrapped in a Project node and the
	//  indexes in the join condition would no longer match the correct columns. We also need to consider how to handle
	//  updateJoins where a LeftOuterJoin is filtered by a null right side. JoinCond could also be nil.
	//  https://github.com/dolthub/dolt/issues/10614
	val, err := sql.EvaluateCondition(ctx, jn.JoinCond(), joinRow)
	if err != nil {
		return true, err
	}
	if sql.IsTrue(val) && !isIndexedAccess(jn) {
		return true, nil
	}

	for _, v := range tableRow {
		if v != nil {
			return true, nil
		}
	}

	// If the row is all nils we know it should not be updated as per the function description.
	return false, nil
}

func (u *updateJoinIter) Close(context *sql.Context) error {
	for _, disposeF := range u.disposals {
		disposeF()
	}

	return u.updateSourceIter.Close(context)
}

// isAlreadyUpdated returns whether |row| of the table named |tableName| has already been updated by this iterator,
// recording it as updated if not.
func (u *updateJoinIter) isAlreadyUpdated(ctx *sql.Context, tableName string, row sql.Row) (bool, error) {
	if u.keylessTargets[tableName] {
		return false, nil
	}

	cache := u.getOrCreateCache(ctx, tableName)
	hash, err := hash.HashOf(ctx, nil, row)
	if err != nil {
		return false, err
	}

	_, err = cache.Get(hash)
	if errors.Is(err, sql.ErrKeyNotFound) {
		cache.Put(hash, struct{}{})
		return false, nil
	} else if err != nil {
		return false, err
	}
	return true, nil
}

func (u *updateJoinIter) getOrCreateCache(ctx *sql.Context, tableName string) sql.KeyValueCache {
	potential, exists := u.caches[tableName]
	if exists {
		return potential
	}

	cache, disposal := ctx.Memory.NewHistoryCache(ctx)
	u.caches[tableName] = cache
	u.disposals[tableName] = disposal

	return cache
}

// recreateRowFromMap takes a join schema and row map and recreates the original join row.
func recreateRowFromMap(rowMap map[string]sql.Row, joinSchema sql.Schema) sql.Row {
	var ret sql.Row

	if len(joinSchema) == 0 {
		return ret
	}

	currentTable := strings.ToLower(joinSchema[0].Source)
	ret = append(ret, rowMap[currentTable]...)

	for i := 1; i < len(joinSchema); i++ {
		newTable := strings.ToLower(joinSchema[i].Source)
		if !strings.EqualFold(newTable, currentTable) {
			ret = append(ret, rowMap[newTable]...)
			currentTable = newTable
		}
	}

	return ret
}
