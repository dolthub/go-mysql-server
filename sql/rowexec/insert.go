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
	"context"
	"io"
	"time"

	"github.com/dolthub/vitess/go/mysql"
	"github.com/dolthub/vitess/go/vt/proto/query"
	"gopkg.in/src-d/go-errors.v1"

	"github.com/dolthub/go-mysql-server/sql"
	"github.com/dolthub/go-mysql-server/sql/expression"
	"github.com/dolthub/go-mysql-server/sql/plan"
	"github.com/dolthub/go-mysql-server/sql/sets"
	"github.com/dolthub/go-mysql-server/sql/transform"
	"github.com/dolthub/go-mysql-server/sql/types"
)

// DuplicateKeyHandler updates an existing row when an insert encounters a duplicate key.
type DuplicateKeyHandler interface {
	update(ctx *sql.Context, oldRow, proposedRow sql.Row) (sql.Row, error)
}

// directDuplicateKeyHandler applies assignments through the table's row updater.
type directDuplicateKeyHandler struct {
	insertIter *insertIter
}

// updateTriggerDuplicateKeyHandler executes the update path and its trigger executors.
type updateTriggerDuplicateKeyHandler struct {
	updateIter sql.RowIter
	source     *duplicateKeyUpdateIter
	insertIter *insertIter
}

var _ DuplicateKeyHandler = (*directDuplicateKeyHandler)(nil)
var _ DuplicateKeyHandler = (*updateTriggerDuplicateKeyHandler)(nil)
var _ sql.Closer = (*updateTriggerDuplicateKeyHandler)(nil)

type insertIter struct {
	rowSource sql.RowIter
	inserter  sql.RowInserter
	replacer  sql.RowReplacer
	updater   sql.RowUpdater

	ctx                 *sql.Context
	duplicateKeyHandler DuplicateKeyHandler
	onDup               *plan.OnDuplicateKeyUpdateSource
	onDupWhere          sql.Expression
	unlocker            func()

	deferredDefaults sets.FastIntSet
	checks           sql.CheckConstraints
	schema           sql.Schema
	sourceProject    *plan.Project
	sourceValues     *plan.Values
	sourceSchema     sql.Schema
	returnSchema     sql.Schema
	returnExprs      []sql.Expression
	insertExprs      []sql.Expression
	virtualColumns   []sql.Expression

	firstGeneratedAutoIncRowIdx int
	rowNumber                   int64
	closed                      bool
	ignore                      bool
	ignoreMode                  sql.InsertIgnoreMode
	ignoreTarget                []string
	hasAfterTrigger             bool
}

// newInsertIter returns an insertIter that owns |rowSource|, the editors and |unlocker|. If it fails, it closes them.
func (b *BaseBuilder) newInsertIter(
	ctx *sql.Context,
	ii *plan.InsertInto,
	rowSource sql.RowIter,
	inserter sql.RowInserter,
	replacer sql.RowReplacer,
	updater sql.RowUpdater,
	unlocker func(),
) (*insertIter, error) {
	i := &insertIter{
		schema:                      ii.Destination.Schema(ctx),
		inserter:                    inserter,
		replacer:                    replacer,
		updater:                     updater,
		rowSource:                   rowSource,
		unlocker:                    unlocker,
		onDup:                       plan.GetOnDuplicateKeyUpdateSource(ii.OnDup),
		onDupWhere:                  ii.OnDupWhere,
		insertExprs:                 getInsertExpressions(ctx, ii.Source),
		checks:                      ii.Checks(),
		ctx:                         ctx,
		ignore:                      ii.Ignore,
		ignoreMode:                  ii.IgnoreMode,
		ignoreTarget:                ii.IgnoreTarget,
		firstGeneratedAutoIncRowIdx: ii.FirstGeneratedAutoIncRowIdx,
		returnExprs:                 ii.Returning,
		returnSchema:                ii.Schema(ctx),
		deferredDefaults:            ii.DeferredDefaults,
		hasAfterTrigger:             ii.HasAfterTrigger,
	}

	if vct, ok := findVirtualColumnTable(ii.Destination); ok && len(vct.Projections) == len(i.schema) {
		i.virtualColumns = vct.Projections
	}
	i.initSourceTypes(ctx, ii.Source)

	if ii.OnDup != nil {
		i.duplicateKeyHandler = &directDuplicateKeyHandler{insertIter: i}

		// Trigger nodes wrap the duplicate update source and must execute the full update path.
		if _, direct := ii.OnDup.(*plan.OnDuplicateKeyUpdateSource); !direct {
			handler, err := b.newUpdateTriggerDuplicateKeyHandler(ctx, ii.OnDup, i)
			if err != nil {
				return nil, err
			}

			i.duplicateKeyHandler = handler
		}
	}

	return i, nil
}

func (b *BaseBuilder) newUpdateTriggerDuplicateKeyHandler(
	ctx *sql.Context,
	onDup sql.Node,
	insertIter *insertIter,
) (DuplicateKeyHandler, error) {
	planSource := insertIter.onDup
	source := &duplicateKeyUpdateIter{
		schema:      planSource.Child.Schema(ctx),
		updateExprs: planSource.UpdateExprs,
		ignore:      planSource.Ignore,
	}
	// The source iterator is private to this execution. The analyzed plan is shared
	// by prepared statements and remains unchanged while building the update path.
	updateBuilder := *b
	updateBuilder.PriorityBuilder = &duplicateKeyUpdateBuilder{
		source:   planSource,
		iter:     source,
		fallback: b.PriorityBuilder,
	}
	updateIter, err := updateBuilder.buildNodeExec(ctx, onDup, nil)
	if err != nil {
		_ = insertIter.Close(ctx)
		return nil, err
	}

	return &updateTriggerDuplicateKeyHandler{
		updateIter: updateIter,
		source:     source,
		insertIter: insertIter,
	}, nil
}

func getInsertExpressions(ctx *sql.Context, values sql.Node) []sql.Expression {
	var exprs []sql.Expression
	transform.InspectWithOpaque(ctx, values, func(ctx *sql.Context, node sql.Node) bool {
		switch node := node.(type) {
		case *plan.Project:
			exprs = node.Projections
			return false
		}
		return true
	})
	return exprs
}

func (i *insertIter) initSourceTypes(ctx *sql.Context, source sql.Node) {
	if source == nil {
		return
	}
	transform.InspectWithOpaque(ctx, source, func(ctx *sql.Context, node sql.Node) bool {
		if proj, ok := node.(*plan.Project); ok {
			i.sourceProject = proj
			if vals, ok := proj.Child.(*plan.Values); ok {
				i.sourceValues = vals
			} else if proj.Child != nil {
				i.sourceSchema = proj.Child.Schema(ctx)
			}
			return false
		}
		return true
	})
	if i.sourceProject == nil {
		if vals, ok := source.(*plan.Values); ok {
			i.sourceValues = vals
		} else {
			i.sourceSchema = source.Schema(ctx)
		}
	}
}

func (i *insertIter) sourceTypeAt(ctx *sql.Context, colIdx int) sql.Type {
	rowIdx := int(i.rowNumber - 1)
	if i.sourceProject != nil {
		if colIdx < 0 || colIdx >= len(i.sourceProject.Projections) {
			return nil
		}
		expr := i.sourceProject.Projections[colIdx]
		if gf, ok := expr.(*expression.GetField); ok {
			srcIdx := gf.Index()
			if i.sourceValues != nil {
				if rowIdx >= 0 && rowIdx < len(i.sourceValues.ExpressionTuples) &&
					srcIdx >= 0 && srcIdx < len(i.sourceValues.ExpressionTuples[rowIdx]) {
					e := i.sourceValues.ExpressionTuples[rowIdx][srcIdx]
					if w, ok := e.(*expression.Wrapper); ok {
						e = w.Unwrap()
					}
					if cdv, ok := e.(*sql.ColumnDefaultValue); ok {
						if cdv == nil {
							return nil
						}
						if cdv.Expr != nil {
							return cdv.Expr.Type(ctx)
						}
						return cdv.Type(ctx)
					}
					if e != nil {
						return e.Type(ctx)
					}
				}
				return nil
			}
			if srcIdx >= 0 && srcIdx < len(i.sourceSchema) {
				return i.sourceSchema[srcIdx].Type
			}
			return nil
		}
		if cdv, ok := expr.(*sql.ColumnDefaultValue); ok {
			if cdv == nil {
				return nil
			}
			if cdv.Expr != nil {
				return cdv.Expr.Type(ctx)
			}
			return cdv.Type(ctx)
		}
		if expr != nil {
			return expr.Type(ctx)
		}
		return nil
	}
	if i.sourceValues != nil {
		if rowIdx >= 0 && rowIdx < len(i.sourceValues.ExpressionTuples) &&
			colIdx >= 0 && colIdx < len(i.sourceValues.ExpressionTuples[rowIdx]) {
			e := i.sourceValues.ExpressionTuples[rowIdx][colIdx]
			if e != nil {
				return e.Type(ctx)
			}
		}
		return nil
	}
	if colIdx >= 0 && colIdx < len(i.sourceSchema) {
		return i.sourceSchema[colIdx].Type
	}
	return nil
}

func (i *insertIter) Next(ctx *sql.Context) (returnRow sql.Row, returnErr error) {
	for {
		row, skipped, err := i.next(ctx)
		if skipped || errors.Is(err, sql.ErrRowEditCanceled) {
			continue
		}
		if _, ok := err.(sql.IgnorableError); ok && i.ignoreMode == sql.InsertIgnoreModeDuplicateKeysOnly && len(i.returnExprs) > 0 {
			continue
		}
		return row, err
	}
}

// next processes one row from the insert source.
func (i *insertIter) next(ctx *sql.Context) (returnRow sql.Row, skipped bool, returnErr error) {
	prevWarningCount := ctx.Session.WarningCount()
	row, err := i.rowSource.Next(ctx)
	if err == io.EOF {
		return nil, false, err
	}

	if err != nil {
		if errors.Is(err, sql.ErrRowEditCanceled) {
			return nil, false, err
		}
		return nil, false, i.ignoreOrClose(ctx, row, err)
	}
	if err = packetOverflowError(ctx, prevWarningCount, i.ignore); err != nil {
		return nil, false, i.ignoreOrClose(ctx, row, err)
	}

	// Increment row number for error reporting (MySQL starts at 1)
	i.rowNumber++

	// Prune the row down to the size of the schema. It can be larger in the case of running with an outer scope, in which
	// case the additional scope variables are prepended to the row.
	if len(row) > len(i.schema) {
		row = row[len(row)-len(i.schema):]
	}

	// This is a special case in MySQL.
	// When there's an enum column with a NOT NULL constraint, the DEFAULT value is the first entry.
	for idx, col := range i.schema {
		if idx >= len(i.insertExprs) {
			break
		}
		_, isColDefVal := i.insertExprs[idx].(*sql.ColumnDefaultValue)
		if row[idx] == nil && !col.Nullable && types.IsEnum(col.Type) && isColDefVal {
			row[idx] = 1
		}
	}

	err = i.validateNullability(ctx, row)
	if err != nil {
		return nil, false, i.ignoreOrClose(ctx, row, err)
	}

	err = i.evaluateChecks(ctx, row)
	if err != nil {
		return nil, false, i.ignoreOrClose(ctx, row, err)
	}

	origRow := make(sql.Row, len(row))
	copy(origRow, row)

	// Do any necessary type conversions to the target schema
	for idx, col := range i.schema {
		if row[idx] != nil {
			// Add column/row context for charset error messages
			// Unlike other errors that get recreated here with column/row info,
			// charset validation happens deep in ConvertToBytes and needs context during error creation
			ctxWithValues := context.WithValue(ctx.Context, types.ColumnNameKey, col.Name)
			ctxWithValues = context.WithValue(ctxWithValues, types.RowNumberKey, i.rowNumber)
			ctxWithColumnInfo := ctx.WithContext(ctxWithValues)
			val := row[idx]
			// TODO: check mysql strict sql_mode
			var converted any
			var inRange sql.ConvertInRange
			var cErr error
			if typ, ok := col.Type.(sql.RoundingNumberType); ok {
				converted, inRange, cErr = typ.ConvertRound(ctx, val)
			} else if types.IsText(col.Type) {
				srcType := i.sourceTypeAt(ctx, idx)
				_, isTime := val.(time.Time)
				_, isTS := val.(types.Timespan)
				if srcType != nil && ((types.IsTime(srcType) && isTime) || (types.IsTimespan(srcType) && isTS)) {
					converted, inRange, cErr = types.TypeAwareConversion(ctxWithColumnInfo, val, srcType, col.Type)
				} else {
					converted, inRange, cErr = col.Type.Convert(ctxWithColumnInfo, val)
				}
			} else {
				converted, inRange, cErr = col.Type.Convert(ctxWithColumnInfo, val)
			}
			if cErr == nil && inRange != sql.InRange {
				cErr = sql.ErrValueOutOfRangeForColumn.New(col.Name, i.rowNumber)
			}
			if sql.ErrTruncatedIncorrect.Is(cErr) {
				cErr = sql.ErrInvalidValue.New(val, col.Type)
			}
			if sql.ErrDeprecatedDelimiter.Is(cErr) {
				ctx.Warn(4096, "%s", cErr.Error())
				cErr = nil
			}
			if cErr != nil {
				// Ignore individual column errors when INSERT IGNORE, UPDATE IGNORE, etc. is specified.
				// For JSON column types, always throw an error. MySQL throws the following error even when
				// IGNORE is specified:
				// ERROR 3140 (22032): Invalid JSON text: "Invalid value." at position 0 in value for column
				// 'table.column'.
				if i.ignore && i.ignoreMode == sql.InsertIgnoreModeMySQL && col.Type.Type() != query.Type_JSON {
					if sql.IsNumberType(col.Type) {
						// A negative value in an unsigned column is stored
						// as 0, not wrapped.
						if converted == nil || (inRange == sql.Underflow && types.IsUnsigned(col.Type)) {
							converted = i.schema[idx].Type.Zero()
						}
						row[idx] = converted
						ctx.Warn(sql.CastSQLError(cErr).Num, "%s", cErr.Error())
					} else {
						row = convertDataAndWarn(ctx, i.schema, row, idx, converted, cErr)
					}
					continue
				} else if sql.ErrLengthBeyondLimit.Is(cErr) && !sql.LoadSqlMode(ctx).Strict() {
					row[idx] = converted
					ctx.Warn(mysql.ERWarnDataTruncated, "%s", types.ErrDataTruncatedForColumnAtRow.New(col.Name, i.rowNumber).Error())
					continue
				} else {
					// Fill in error with information
					switch {
					case sql.ErrLengthBeyondLimit.Is(cErr):
						cErr = sql.ErrDataTooLongForColumn.New(col.Name, i.rowNumber)
					case sql.ErrNotMatchingSRID.Is(cErr):
						cErr = sql.ErrNotMatchingSRIDWithColName.New(col.Name, cErr)
					case types.ErrConvertingToEnum.Is(cErr), sql.ErrInvalidSetValue.Is(cErr), sql.ErrConvertingToSet.Is(cErr):
						cErr = types.ErrDataTruncatedForColumnAtRow.New(col.Name, i.rowNumber)
					}
					return nil, false, sql.NewWrappedInsertError(origRow, cErr)
				}
			}
			row[idx] = converted
		}
	}

	if i.replacer != nil {
		toReturn := make(sql.Row, len(row)*2)
		for i := 0; i < len(row); i++ {
			toReturn[i+len(row)] = row[i]
		}
		// May have multiple duplicate pk & unique errors due to multiple indexes
		// TODO: how does this interact with triggers?
		for {
			if err := i.replacer.Insert(ctx, row); err != nil {
				if !sql.ErrPrimaryKeyViolation.Is(err) && !sql.ErrUniqueKeyViolation.Is(err) {
					i.rowSource.Close(ctx)
					i.rowSource = nil
					return nil, false, sql.NewWrappedInsertError(row, err)
				}

				// TODO: For multitables, UniqueKeyError.Existing might not be the correct row if the error is coming
				//  from a secondary table. https://github.com/dolthub/dolt/issues/10882#issuecomment-4255176383
				ue := err.(*errors.Error).Cause().(sql.UniqueKeyError)
				if err = i.replacer.Delete(ctx, ue.Existing); err != nil {
					i.rowSource.Close(ctx)
					i.rowSource = nil
					return nil, false, sql.NewWrappedInsertError(row, err)
				}
				// the row had to be deleted, write the values into the toReturn row
				copy(toReturn, ue.Existing)
			} else {
				break
			}
		}
		return toReturn, false, nil
	} else {
		if i.ignore && i.ignoreMode == sql.InsertIgnoreModeDuplicateKeysOnly {
			if checker, ok := i.inserter.(sql.UniqueKeyConflictCheckingRowInserter); ok {
				conflict, err := checker.HasUniqueKeyConflict(ctx, row, i.ignoreTarget)
				if err != nil {
					return nil, false, sql.NewWrappedInsertError(row, err)
				}
				if conflict {
					return nil, false, sql.NewIgnorableError(row)
				}
			}
		}
		if err := i.inserter.Insert(ctx, row); err != nil {
			if (sql.ErrPrimaryKeyViolation.Is(err) || sql.ErrUniqueKeyViolation.Is(err)) &&
				i.onDup != nil && i.onDup.UpdateExprs.HasUpdates() {
				// TODO: For multitables, UniqueKeyError.Existing might not be the correct row if the error is coming
				//  from a secondary table. https://github.com/dolthub/dolt/issues/10882#issuecomment-4255176383
				if uniqueKeyError, ok := err.(*errors.Error).Cause().(sql.UniqueKeyError); ok {
					existing, err := i.completeExistingRow(ctx, uniqueKeyError.Existing)
					if err != nil {
						return nil, false, err
					}

					if i.onDupWhere != nil {
						matches, err := sql.EvaluateCondition(ctx, i.onDupWhere, existing.Append(row))
						if err != nil {
							return nil, false, err
						}
						if !sql.IsTrue(matches) {
							return nil, true, nil
						}
					}
					updatedRow, err := i.duplicateKeyHandler.update(ctx, existing, row)
					return updatedRow, false, err
				}
			}
			return nil, false, i.ignoreOrClose(ctx, row, err)
		}
	}

	if err := i.updateLastInsertId(ctx, row); err != nil {
		return nil, false, err
	}

	if len(i.returnExprs) > 0 && !i.hasAfterTrigger {
		returningRow, err := i.getReturningRow(ctx, row)
		return returningRow, false, err
	}

	return row, false, nil
}

func (i *insertIter) getReturningRow(ctx *sql.Context, row sql.Row) (sql.Row, error) {
	var retExprRow sql.Row
	for _, returnExpr := range i.returnExprs {
		result, err := returnExpr.Eval(ctx, row)
		if err != nil {
			return nil, err
		}
		retExprRow = append(retExprRow, result)
	}
	return retExprRow, nil
}

// applyInsertUpdates returns |updateAccumulator|, the row an INSERT collided
// with on a unique key followed by the proposed row, after the ON DUPLICATE
// KEY UPDATE assignments update the collided row's columns.
//
// With |ignore|, a value that doesn't fit its column is replaced by the
// closest value the column accepts, with a warning.
func applyInsertUpdates(ctx *sql.Context, schema sql.Schema, ignore bool, updateExprs []sql.Expression, updateAccumulator sql.Row) (sql.Row, error) {
	// TODO(max): this SET <val> indexes into LHS, but the <expr> can reference the new row on RHS
	prevWarningCount := ctx.Session.WarningCount()
	for _, updateExpr := range updateExprs {
		val, err := updateExpr.Eval(ctx, updateAccumulator)
		if err != nil {
			wtce, ok := err.(sql.WrappedTypeConversionError)
			// MySQL always errors on invalid JSON text even under IGNORE rather than substituting a zero value.
			if !ignore || !ok || schema[wtce.OffendingIdx].Type.Type() == query.Type_JSON {
				return nil, err
			}
			val = convertDataAndWarn(ctx, schema, updateAccumulator.Copy(), wtce.OffendingIdx, wtce.OffendingVal, wtce.Err)
		}
		updateAccumulator = val.(sql.Row)
	}
	if err := packetOverflowError(ctx, prevWarningCount, ignore); err != nil {
		return nil, err
	}
	return updateAccumulator, nil
}

// update implements DuplicateKeyHandler.
// TODO: This can probably be combined with mysqlUpdateExpressionApplier.ApplyRowUpdate
func (h *directDuplicateKeyHandler) update(ctx *sql.Context, oldRow, newRow sql.Row) (sql.Row, error) {
	i := h.insertIter
	updateAcc, err := applyInsertUpdates(ctx, i.schema, i.ignore, i.onDup.UpdateExprs.ExplicitUpdateExprs(), append(oldRow, newRow...))
	if err != nil {
		return nil, withRowNumber(err, i.rowNumber)
	}

	evalRow := updateAcc[:len(oldRow)]
	if i.onDup.UpdateExprs.HasDerivedUpdates() {
		if same, err := oldRow.Equals(ctx, evalRow, i.schema); err != nil {
			return nil, err
		} else if !same {
			updateAcc, err = applyInsertUpdates(ctx, i.schema, i.ignore, i.onDup.UpdateExprs.DerivedUpdateExprs(), updateAcc)
			if err != nil {
				return nil, withRowNumber(err, i.rowNumber)
			}
			evalRow = updateAcc[:len(oldRow)]
		}
	}

	// Deferred defaults only apply to the inserted row, not to an explicit NULL assignment.
	err = validateNullability(ctx, i.schema, evalRow, i.ignore, sets.FastIntSet{})
	if err != nil {
		return nil, i.ignoreOrClose(ctx, newRow, err)
	}

	// TODO: we don't need to evaluate checks and perform the update if the oldRow and evalRow are the same. But doing
	//  the sameness check with oldRow.Equals can be expensive too and we don't want to be doing it unnecessarily
	// Should revaluate the check conditions.
	err = i.evaluateChecks(ctx, evalRow)
	if err != nil {
		return nil, i.ignoreOrClose(ctx, newRow, err)
	}
	err = i.updater.Update(ctx, oldRow, evalRow)
	if err != nil {
		return nil, i.ignoreOrClose(ctx, newRow, err)
	}
	if len(i.returnExprs) > 0 && !i.hasAfterTrigger {
		return i.getReturningRow(ctx, evalRow)
	}

	return oldRow.Append(evalRow), nil
}

// update implements DuplicateKeyHandler.
func (h *updateTriggerDuplicateKeyHandler) update(ctx *sql.Context, oldRow, proposedRow sql.Row) (sql.Row, error) {
	h.source.row = oldRow.Append(proposedRow)
	result, err := h.updateIter.Next(ctx)
	if err != nil {
		return nil, withRowNumber(err, h.insertIter.rowNumber)
	}
	if len(h.insertIter.returnExprs) > 0 && !h.insertIter.hasAfterTrigger {
		return h.insertIter.getReturningRow(ctx, result[len(oldRow):])
	}
	return result, nil
}

// Close implements sql.Closer. The update path is shared by all duplicate rows
// and must remain open until the enclosing insert is closed.
func (h *updateTriggerDuplicateKeyHandler) Close(ctx *sql.Context) error {
	return h.updateIter.Close(ctx)
}

func (i *insertIter) Close(ctx *sql.Context) error {
	if !i.closed {
		i.closed = true
		if i.unlocker != nil {
			i.unlocker()
		}
		var rsErr, iErr, rErr, uErr, dupErr error
		if closer, ok := i.duplicateKeyHandler.(sql.Closer); ok {
			dupErr = closer.Close(ctx)
		}
		if i.rowSource != nil {
			rsErr = i.rowSource.Close(ctx)
		}
		if i.inserter != nil {
			iErr = i.inserter.Close(ctx)
		}
		if i.replacer != nil {
			rErr = i.replacer.Close(ctx)
		}
		if i.updater != nil {
			uErr = i.updater.Close(ctx)
		}
		if dupErr != nil {
			return dupErr
		}
		if rsErr != nil {
			return rsErr
		}
		if iErr != nil {
			return iErr
		}
		if rErr != nil {
			return rErr
		}
		if uErr != nil {
			return uErr
		}
	}
	return nil
}

func (i *insertIter) updateLastInsertId(ctx *sql.Context, row sql.Row) error {
	if i.firstGeneratedAutoIncRowIdx < 0 {
		return nil
	}
	if i.firstGeneratedAutoIncRowIdx == 0 {
		autoIncVal, err := i.getAutoIncVal(row)
		if err != nil {
			return err
		}
		ctx.GetLastQueryInfo().LastInsertId.Store(autoIncVal)
	}
	i.firstGeneratedAutoIncRowIdx--
	return nil
}

// getAutoIncVal returns the auto-increment column value from |row|.
func (i *insertIter) getAutoIncVal(row sql.Row) (int64, error) {
	for i, expr := range i.insertExprs {
		if _, ok := expr.(*expression.AutoIncrement); ok {
			return sql.Int64Value(row[i])
		}
	}
	return 0, nil
}

func (i *insertIter) ignoreOrClose(ctx *sql.Context, row sql.Row, err error) error {
	if !i.ignore {
		return sql.NewWrappedInsertError(row, err)
	}
	if i.ignoreMode == sql.InsertIgnoreModeDuplicateKeysOnly &&
		!sql.ErrPrimaryKeyViolation.Is(err) &&
		!sql.ErrUniqueKeyViolation.Is(err) &&
		!sql.ErrDuplicateEntry.Is(err) {
		return sql.NewWrappedInsertError(row, err)
	}
	if i.ignoreMode == sql.InsertIgnoreModeDuplicateKeysOnly && len(i.ignoreTarget) > 0 {
		matches, probeErr := i.matchesIgnoreTarget(ctx, row, err)
		if probeErr != nil {
			return sql.NewWrappedInsertError(row, probeErr)
		}
		if !matches {
			return sql.NewWrappedInsertError(row, err)
		}
	}

	return warnOnIgnorableError(ctx, row, err)
}

// matchesIgnoreTarget reports whether a duplicate row conflicts with the selected unique-key target.
func (i *insertIter) matchesIgnoreTarget(ctx *sql.Context, row sql.Row, err error) (bool, error) {
	wrapped, ok := err.(*errors.Error)
	if ok {
		if uniqueErr, ok := wrapped.Cause().(sql.UniqueKeyError); ok && uniqueErr.Existing != nil && i.rowsMatchTarget(ctx, row, uniqueErr.Existing) {
			return true, nil
		}
	}
	checker, ok := i.inserter.(sql.UniqueKeyConflictCheckingRowInserter)
	if !ok {
		return false, nil
	}
	return checker.HasUniqueKeyConflict(ctx, row, i.ignoreTarget)
}

// findVirtualColumnTable returns the VirtualColumnTable that wraps the table written by |destination|, if any.
func findVirtualColumnTable(destination sql.Node) (*plan.VirtualColumnTable, bool) {
	var vct *plan.VirtualColumnTable
	transform.Inspect(destination, func(n sql.Node) bool {
		if rt, ok := n.(*plan.ResolvedTable); ok {
			vct, _ = plan.FindVirtualColumnTable(rt.Table)
			return false
		}
		return vct == nil
	})
	return vct, vct != nil
}

// completeExistingRow returns |existing|, the stored row reported by a unique key violation, as a row of the
// destination schema. Integrators do not store virtual columns, so they may report the row without them, or shorter
// than the schema when virtual columns come last, such as the hidden columns that back expression indexes. Duplicate
// key update expressions address the existing row and the proposed row as a single row, so the existing row must have
// exactly one value per column of the schema, and its virtual columns must be computed from the stored values.
func (i *insertIter) completeExistingRow(ctx *sql.Context, existing sql.Row) (sql.Row, error) {
	if i.virtualColumns == nil && len(existing) >= len(i.schema) {
		return existing, nil
	}

	row := make(sql.Row, len(i.schema))
	copy(row, existing)
	for idx, expr := range i.virtualColumns {
		if !i.schema[idx].Virtual {
			continue
		}

		// Each virtual column sees the virtual columns computed before it, since a generated column may reference
		// any column defined earlier in the table.
		val, err := expr.Eval(ctx, row)
		if err != nil {
			return nil, err
		}
		row[idx] = val
	}

	return row, nil
}

// rowsMatchTarget compares two rows using only the selected conflict-target columns.
func (i *insertIter) rowsMatchTarget(ctx *sql.Context, row, existing sql.Row) bool {
	for _, name := range i.ignoreTarget {
		idx := i.schema.IndexOfColName(name)
		if idx < 0 || idx >= len(row) || idx >= len(existing) || row[idx] == nil || existing[idx] == nil {
			return false
		}
		equal, err := i.schema[idx].Type.Compare(ctx, row[idx], existing[idx])
		if err != nil || equal != 0 {
			return false
		}
	}
	return true
}

// convertDataAndWarn modifies a row with data conversion issues in INSERT/UPDATE IGNORE calls
// Per MySQL docs "Rows set to values that would cause data conversion errors are set to the closest valid values instead"
// cc. https://dev.mysql.com/doc/refman/8.0/en/sql-mode.html#sql-mode-strict
func convertDataAndWarn(ctx *sql.Context, tableSchema sql.Schema, row sql.Row, columnIdx int, converted any, err error) sql.Row {
	row[columnIdx] = converted
	switch {
	case sql.ErrLengthBeyondLimit.Is(err):
		ctx.Warn(mysql.ERWarnDataTruncated, "Data truncated for column '%s'", tableSchema[columnIdx].Name)
	case types.ErrBadCharsetString.Is(err):
		ctx.Warn(mysql.ERTruncatedWrongValueForField, "%s", err.Error())
	default:
		row[columnIdx] = tableSchema[columnIdx].Type.Zero()
		ctx.Warn(sql.CastSQLError(err).Num, "%s", err.Error())
	}
	return row
}

func warnOnIgnorableError(ctx *sql.Context, row sql.Row, err error) error {
	// Check that this error is a part of the list of Ignorable Errors and create the relevant warning
	for _, ie := range plan.IgnorableErrors {
		if ie.Is(err) {
			sqlerr := sql.CastSQLError(err)

			// Add a warning instead
			if ctx != nil && ctx.Session != nil {
				ctx.Session.Warn(&sql.Warning{
					Level:   "Note",
					Code:    sqlerr.Num,
					Message: err.Error(),
				})
			}

			// In this case the default value gets updated so return nil
			if sql.ErrFieldNoDefaultValue.Is(err) {
				return nil
			}

			// Return the InsertIgnore err to ensure our accumulator doesn't count this row.
			return sql.NewIgnorableError(row)
		}
	}

	return err
}

func (i *insertIter) evaluateChecks(ctx *sql.Context, row sql.Row) error {
	for _, check := range i.checks {
		if !check.Enforced {
			continue
		}

		res, err := sql.EvaluateCondition(ctx, check.Expr, row)

		if err != nil {
			return err
		}

		if sql.IsFalse(res) {
			return sql.ErrCheckConstraintViolated.New(check.Name)
		}
	}

	return nil
}

func (i *insertIter) validateNullability(ctx *sql.Context, row sql.Row) error {
	ignore := i.ignore && i.ignoreMode != sql.InsertIgnoreModeDuplicateKeysOnly
	return validateNullability(ctx, i.schema, row, ignore, i.deferredDefaults)
}

// duplicateKeyUpdateBuilder supplies the iterator for one execution's duplicate
// source without adding execution state to the analyzed plan.
type duplicateKeyUpdateBuilder struct {
	source   *plan.OnDuplicateKeyUpdateSource
	iter     *duplicateKeyUpdateIter
	fallback sql.NodeExecBuilder
}

var _ sql.NodeExecBuilder = (*duplicateKeyUpdateBuilder)(nil)

// Build implements sql.NodeExecBuilder.
func (b *duplicateKeyUpdateBuilder) Build(ctx *sql.Context, node sql.Node, row sql.Row) (sql.RowIter, error) {
	if source, ok := node.(*plan.OnDuplicateKeyUpdateSource); ok && source == b.source {
		return b.iter, nil
	}

	if b.fallback != nil {
		return b.fallback.Build(ctx, node, row)
	}

	return nil, nil
}

// duplicateKeyUpdateIter evaluates one supplied duplicate row at a time. The
// handler supplies the next pair before advancing the shared update path.
type duplicateKeyUpdateIter struct {
	schema      sql.Schema
	updateExprs *plan.UpdateExprs
	ignore      bool
	row         sql.Row
}

var _ sql.RowIter = (*duplicateKeyUpdateIter)(nil)

// Next implements sql.RowIter.
func (i *duplicateKeyUpdateIter) Next(ctx *sql.Context) (sql.Row, error) {
	if i.row == nil {
		return nil, io.EOF
	}
	row := i.row
	i.row = nil
	schema := i.schema
	width := len(schema)
	oldRow, proposedRow := row[:width], row[width:]
	updateAcc, err := applyInsertUpdates(ctx, schema, i.ignore, i.updateExprs.ExplicitUpdateExprs(), append(oldRow, proposedRow...))
	if err != nil {
		return nil, err
	}

	evalRow := updateAcc[:len(oldRow)]
	if i.updateExprs.HasDerivedUpdates() {
		if same, err := oldRow.Equals(ctx, evalRow, schema); err != nil {
			return nil, err
		} else if !same {
			updateAcc, err = applyInsertUpdates(ctx, schema, i.ignore, i.updateExprs.DerivedUpdateExprs(), updateAcc)
			if err != nil {
				return nil, err
			}
			evalRow = updateAcc[:len(oldRow)]
		}
	}
	return oldRow.Append(evalRow), nil
}

// Close implements sql.RowIter.
func (i *duplicateKeyUpdateIter) Close(ctx *sql.Context) error {
	i.row = nil
	return nil
}
