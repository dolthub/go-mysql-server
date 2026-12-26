// Copyright 2023-2024 Dolthub, Inc.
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
	"io"
	"sync"

	"github.com/dolthub/go-mysql-server/sql"
	"github.com/dolthub/go-mysql-server/sql/expression"
	"github.com/dolthub/go-mysql-server/sql/plan"
	"github.com/dolthub/go-mysql-server/sql/transform"
	"github.com/dolthub/go-mysql-server/sql/types"

	"github.com/dolthub/vitess/go/mysql"
)

const (
	TriggerSavePointPrefix        = "__go_mysql_server_trigger_savepoint__"
	StoredFunctionSavePointPrefix = "__go_mysql_server_stored_function_savepoint__"
)

type triggerRollbackIter struct {
	child         sql.RowIter
	savePointName string
}

func AddTriggerRollbackIter(ctx *sql.Context, qFlags *sql.QueryFlags, iter sql.RowIter) sql.RowIter {
	isTrigger := qFlags.IsSet(sql.QFlagTrigger)
	isStoredFunc := qFlags.IsSet(sql.QFlagStoredFunction) && !ctx.IsSubStatement()
	if !isTrigger && !isStoredFunc {
		return iter
	}

	transSess, isTransSess := ctx.Session.(sql.TransactionSession)
	if !isTransSess {
		return iter
	}

	savePointName := TriggerSavePointPrefix
	if !isTrigger {
		savePointName = StoredFunctionSavePointPrefix
	}

	ctx.GetLogger().Tracef("TriggerRollback creating savepoint: %s", savePointName)
	if err := transSess.CreateSavepoint(ctx, ctx.GetTransaction(), savePointName); err != nil {
		if !isTrigger {
			return iter
		}
		ctx.GetLogger().WithError(err).Errorf("CreateSavepoint failed")
	}

	return &triggerRollbackIter{
		child:         iter,
		savePointName: savePointName,
	}
}

func (t *triggerRollbackIter) Next(ctx *sql.Context) (row sql.Row, returnErr error) {
	childRow, err := t.child.Next(ctx)

	ts, ok := ctx.Session.(sql.TransactionSession)
	if !ok {
		return nil, fmt.Errorf("expected a sql.TransactionSession, but got %T", ctx.Session)
	}

	// Rollback if error occurred
	if err != nil && err != io.EOF {
		if err := ts.RollbackToSavepoint(ctx, ctx.GetTransaction(), t.savePointName); err != nil {
			ctx.GetLogger().WithError(err).Errorf("Unexpected error when calling RollbackToSavePoint during triggerRollbackIter.Next()")
		}
		if err := ts.ReleaseSavepoint(ctx, ctx.GetTransaction(), t.savePointName); err != nil {
			ctx.GetLogger().WithError(err).Errorf("Unexpected error when calling ReleaseSavepoint during triggerRollbackIter.Next()")
		} else {
			t.savePointName = ""
		}
	}

	return childRow, err
}

func (t *triggerRollbackIter) Close(ctx *sql.Context) error {
	ts, ok := ctx.Session.(sql.TransactionSession)
	if !ok {
		return fmt.Errorf("expected a sql.TransactionSession, but got %T", ctx.Session)
	}

	if len(t.savePointName) != 0 {
		if err := ts.ReleaseSavepoint(ctx, ctx.GetTransaction(), t.savePointName); err != nil {
			ctx.GetLogger().WithError(err).Errorf("Unexpected error when calling ReleaseSavepoint during triggerRollbackIter.Close()")
		}
		t.savePointName = ""
	}
	return t.child.Close(ctx)
}

// triggerBlockIter is the sql.RowIter for TRIGGER BEGIN/END blocks, which operate differently than normal blocks.
type triggerBlockIter struct {
	b          *BaseBuilder
	once       *sync.Once
	statements []sql.Node
	row        sql.Row
}

var _ sql.RowIter = (*triggerBlockIter)(nil)

// Next implements the sql.RowIter interface.
func (i *triggerBlockIter) Next(ctx *sql.Context) (sql.Row, error) {
	run := false
	i.once.Do(func() {
		run = true
	})

	if !run {
		return nil, io.EOF
	}

	row := i.row
	for _, s := range i.statements {
		subIter, err := i.b.buildNodeExec(ctx, s, row)
		if err != nil {
			return nil, err
		}
		subIter = withSafepointPeriodicallyIter(subIter)

		for {
			newRow, err := subIter.Next(ctx)
			if err == io.EOF {
				err := subIter.Close(ctx)
				if err != nil {
					return nil, err
				}
				break
			} else if err != nil {
				_ = subIter.Close(ctx)
				return nil, err
			}

			// We only return the result of a trigger block statement in certain cases, specifically when we are setting the
			// value of new.field, so that the wrapping iterator can use it for the insert / update. Otherwise, this iterator
			// always returns its input row.
			if shouldUseTriggerStatementForReturnRow(ctx, s) {
				row = newRow[len(newRow)/2:]
			}
		}
	}
	sql.SessionCommandSafepoint(ctx.Session)

	return row, nil
}

// shouldUseTriggerStatementForReturnRow returns whether the statement has Set node that contains GetField expression,
// which means whether there is column value update. The Set node can be inside other nodes, so need to inspect all nodes
// of the given node.
func shouldUseTriggerStatementForReturnRow(ctx *sql.Context, stmt sql.Node) bool {
	hasSetField := false
	transform.InspectWithOpaque(ctx, stmt, func(ctx *sql.Context, n sql.Node) bool {
		switch logic := n.(type) {
		case *plan.Set:
			for _, expr := range logic.Exprs {
				sql.Inspect(ctx, expr.(*expression.SetField).LeftChild, func(ctx *sql.Context, e sql.Expression) bool {
					if _, ok := e.(*expression.GetField); ok {
						hasSetField = true
						return false
					}
					return true
				})
			}
		}
		return true
	})
	return hasSetField
}

// Close implements the sql.RowIter interface.
func (i *triggerBlockIter) Close(*sql.Context) error {
	return nil
}

type triggerIter struct {
	onDupRowSize   int
	child          sql.RowIter
	executionLogic sql.Node
	b              *BaseBuilder
	triggerTime    plan.TriggerTime
	triggerEvent   plan.TriggerEvent
	// generatedColumns are computed again on each row a BEFORE trigger returns. See plan.TriggerExecutor.
	generatedColumns []sql.Expression
}

// prependRowInPlanForTriggerExecution returns a transformation function that prepends the row given to any row source in a query
// plan. Any source of rows, as well as any node that alters the schema of its children, will be wrapped so that its
// result rows are prepended with the row given. |insertProject| is the projection that maps the source of an insert to the
// columns of its table, if there is one. It doesn't refer to the trigger row, so its child must not be prepended.
func prependRowInPlanForTriggerExecution(ctx *sql.Context, row sql.Row, insertProject *plan.Project) func(ctx *sql.Context, c transform.Context) (sql.Node, transform.TreeIdentity, error) {
	return func(ctx *sql.Context, c transform.Context) (sql.Node, transform.TreeIdentity, error) {
		switch n := c.Node.(type) {
		case *plan.Project:
			// Only prepend rows for projects that aren't the input to inserts and other triggers
			switch parent := c.Parent.(type) {
			case *plan.InsertInto, *plan.Into, *plan.TriggerExecutor, *plan.DeclareCursor:
				return n, transform.SameTree, nil
			case *plan.Project:
				if parent == insertProject {
					return n, transform.SameTree, nil
				}
			}
			return plan.NewPrependNode(n, row), transform.NewTree, nil
		case *plan.ResolvedTable, *plan.IndexedTableAccess:
			return plan.NewPrependNode(n, row), transform.NewTree, nil
		case *plan.Call:
			newNode, same, err := transform.NodeWithCtx(ctx, n.Procedure, prependRowForTriggerExecutionSelector, prependRowInPlanForTriggerExecution(ctx, row, nil))
			if err != nil {
				return nil, transform.SameTree, err
			}
			if same {
				return n, transform.SameTree, nil
			}
			return n.WithProcedure(newNode.(*plan.Procedure)), transform.NewTree, nil
		case *plan.InsertInto:
			newNode, same, err := transform.NodeWithCtx(ctx, n.Source, prependRowForTriggerExecutionSelector, prependRowInPlanForTriggerExecution(ctx, row, getInsertProject(n.Source)))
			if err != nil {
				return nil, transform.SameTree, err
			}
			if same {
				return n, transform.SameTree, nil
			}
			return n.WithSource(newNode), transform.NewTree, nil
		case *plan.SubqueryAlias:
			newNode, same, err := transform.NodeWithCtx(ctx, n.Child, prependRowForTriggerExecutionSelector, prependRowInPlanForTriggerExecution(ctx, row, nil))
			if err != nil {
				return nil, transform.SameTree, err
			}
			if same {
				return n, transform.SameTree, nil
			}
			return n.WithChild(newNode), transform.NewTree, nil
		default:
			return n, transform.SameTree, nil
		}
	}
}

// getInsertProject returns the projection at the top of the source of an insert, below any triggers on its table.
func getInsertProject(source sql.Node) *plan.Project {
	for {
		switch n := source.(type) {
		case *plan.TriggerExecutor:
			source = n.Left()
		case *plan.Project:
			return n
		default:
			return nil
		}
	}
}

func prependRowForTriggerExecutionSelector(_ *sql.Context, ctx transform.Context) bool {
	switch p := ctx.Parent.(type) {
	case *plan.TriggerExecutor:
		// don't nest prepends
		return !(p.Right() == ctx.Node)
	default:
		return true
	}
}

func (t *triggerIter) Next(ctx *sql.Context) (row sql.Row, returnErr error) {
	childRow, err := t.child.Next(ctx)
	if err != nil {
		return nil, err
	}

	// A duplicate returns OLD+NEW and must not also fire AFTER INSERT.
	if t.onDupRowSize > 0 && len(childRow) == 2*t.onDupRowSize {
		return childRow, nil
	}

	// Wrap the execution logic with the current child row before executing it.
	logic, _, err := transform.NodeWithCtx(ctx, t.executionLogic, prependRowForTriggerExecutionSelector, prependRowInPlanForTriggerExecution(ctx, childRow, nil))
	if err != nil {
		return nil, err
	}

	// Cancel the trigger's context independently of the parent context if something goes wrong in trigger execution.
	// The trigger body, and any procedure it calls, runs as part of this statement.
	ctx, cancelFunc := ctx.NewSubContext()
	defer cancelFunc()
	ctx = ctx.WithSubStatement()

	// Trigger body statements commit with the enclosing statement.
	ignoreAutoCommit := ctx.GetIgnoreAutoCommit()
	ctx.SetIgnoreAutoCommit(true)
	defer ctx.SetIgnoreAutoCommit(ignoreAutoCommit)

	logicIter, err := t.b.buildNodeExec(ctx, logic, childRow)
	if err != nil {
		return nil, err
	}
	logicIter = withSafepointPeriodicallyIter(logicIter)

	defer func() {
		err := logicIter.Close(ctx)
		if returnErr == nil {
			returnErr = err
		}
	}()

	var logicRow sql.Row
	for {
		row, err := logicIter.Next(ctx)
		if err == io.EOF {
			break
		}
		if err != nil {
			return nil, err
		}
		logicRow = row
	}

	if returnRow, err, ok := t.getReturningRow(ctx, childRow); ok {
		return returnRow, err
	}

	// For some logic statements, we want to return the result of the logic operation as our row, e.g. a Set that alters
	// the fields of the new row
	if ok, returnRow := shouldUseLogicResult(ctx, logic, logicRow); ok {
		return t.computeGeneratedColumns(ctx, returnRow)
	}

	return t.computeGeneratedColumns(ctx, childRow)
}

// computeGeneratedColumns computes the generated columns of |row| again from its other columns, after the BEFORE
// triggers ran, as MySQL does, whether or not they changed anything. The table's row is the end of |row|: an UPDATE
// row puts the old row before it, and a row can also carry outer scope values before it.
func (t *triggerIter) computeGeneratedColumns(ctx *sql.Context, row sql.Row) (sql.Row, error) {
	if len(t.generatedColumns) == 0 || len(row) < len(t.generatedColumns) {
		return row, nil
	}
	offset := len(row) - len(t.generatedColumns)
	tableRow := row[offset:]
	var newRow sql.Row
	for i, expr := range t.generatedColumns {
		if expr == nil {
			continue
		}
		val, err := expr.Eval(ctx, tableRow)
		if err != nil {
			return nil, err
		}
		if newRow == nil {
			newRow = row.Copy()
			tableRow = newRow[offset:]
		}
		tableRow[i] = val
	}
	if newRow == nil {
		return row, nil
	}
	return newRow, nil
}

func (t *triggerIter) getReturningRow(ctx *sql.Context, row sql.Row) (sql.Row, error, bool) {
	if tableEditor, isTableEditor := t.child.(*plan.TableEditorIter); isTableEditor {
		// TODO: get returning rows for REPLACE and DELETE once REPLACE...RETURNING and DELETE...RETURNING have been
		//  implemented
		if insert, isInsert := tableEditor.InnerIter().(*insertIter); isInsert {
			if len(insert.returnExprs) > 0 {
				retRow, err := insert.getReturningRow(ctx, row)
				return retRow, err, true
			}
		}
	}
	return nil, nil, false
}

func shouldUseLogicResult(ctx *sql.Context, logic sql.Node, row sql.Row) (bool, sql.Row) {
	switch logic := logic.(type) {
	// TODO: are there other statement types that we should use here?
	case *plan.Set:
		hasSetField := false
		for _, expr := range logic.Exprs {
			sql.Inspect(ctx, expr.(*expression.SetField).LeftChild, func(ctx *sql.Context, e sql.Expression) bool {
				if _, ok := e.(*expression.GetField); ok {
					hasSetField = true
					return false
				}
				return true
			})
		}
		return hasSetField, row[len(row)/2:]
	case *plan.TriggerBeginEndBlock:
		hasSetField := false
		transform.InspectWithOpaque(ctx, logic, func(ctx *sql.Context, n sql.Node) bool {
			set, ok := n.(*plan.Set)
			if !ok {
				return true
			}
			for _, expr := range set.Exprs {
				sql.Inspect(ctx, expr.(*expression.SetField).LeftChild, func(ctx *sql.Context, e sql.Expression) bool {
					if _, ok := e.(*expression.GetField); ok {
						hasSetField = true
						return false
					}
					return true
				})
			}
			return !hasSetField
		})
		return hasSetField, row
	default:
		return false, nil
	}
}

func (t *triggerIter) Close(ctx *sql.Context) error {
	return t.child.Close(ctx)
}

type accumulatorRowHandler interface {
	handleRowUpdate(ctx *sql.Context, row sql.Row) error
	okResult() types.OkResult
}

// TODO: Extend this to UPDATE IGNORE JOIN
type updateIgnoreAccumulatorRowHandler interface {
	accumulatorRowHandler
	handleRowUpdateWithIgnore(ctx *sql.Context, row sql.Row, ignore bool) error
}

type insertRowHandler struct {
	lastInsertIdGetter        func(row sql.Row) (int64, error)
	rowsAffected              int
	lastInsertId              uint64
	updatedAutoIncrementValue bool
}

func (i *insertRowHandler) handleRowUpdate(ctx *sql.Context, row sql.Row) error {
	i.rowsAffected++
	if !i.updatedAutoIncrementValue {
		i.updatedAutoIncrementValue = true
		if i.lastInsertIdGetter != nil {
			val, err := i.lastInsertIdGetter(row)
			if err != nil {
				return err
			}
			i.lastInsertId = uint64(val)
		}
	}
	return nil
}

func (i *insertRowHandler) getLastInsertId() uint64 {
	return i.lastInsertId
}

func (i *insertRowHandler) okResult() types.OkResult {
	return types.OkResult{
		RowsAffected: uint64(i.rowsAffected),
	}
}

type replaceRowHandler struct {
	rowsAffected int
}

func (r *replaceRowHandler) handleRowUpdate(ctx *sql.Context, row sql.Row) error {
	r.rowsAffected++

	// If a row was deleted as well as inserted, increment the counter again. A row was deleted if at least one column in
	// the first half of the row is non-null.
	for i := 0; i < len(row)/2; i++ {
		if row[i] != nil {
			r.rowsAffected++
			break
		}
	}

	return nil
}

func (r *replaceRowHandler) okResult() types.OkResult {
	return types.NewOkResult(r.rowsAffected)
}

type onDuplicateUpdateHandler struct {
	schema       sql.Schema
	rowsAffected int
	countMode    updateRowCountMode
}

func (o *onDuplicateUpdateHandler) handleRowUpdate(ctx *sql.Context, row sql.Row) error {
	// See https://dev.mysql.com/doc/refman/8.0/en/insert-on-duplicate.html for row count semantics
	// If a row was inserted, increment by 1
	if len(row) == len(o.schema) {
		o.rowsAffected++
		return nil
	}

	// PostgreSQL counts each inserted or updated row once.
	if o.countMode == countMatchedRowsOnce {
		o.rowsAffected++
		return nil
	}

	// MySQL counts a changed duplicate update as two rows. CLIENT_FOUND_ROWS
	// changes the unchanged case from zero to one.

	oldRow := row[:len(row)/2]
	newRow := row[len(row)/2:]
	if equals, err := oldRow.Equals(ctx, newRow, o.schema); err == nil {
		if equals {
			if o.countMode == countMatchedRowsWithChangedDuplicatesTwice {
				o.rowsAffected++
			}
		} else {
			o.rowsAffected += 2
		}
	} else {
		o.rowsAffected++
	}

	return nil
}

func (o *onDuplicateUpdateHandler) okResult() types.OkResult {
	return types.NewOkResult(o.rowsAffected)
}

type updateRowHandler struct {
	schema                   sql.Schema
	rowsMatched              int
	rowsAffected             int
	countMatchedRowsOnUpdate bool
}

func (u *updateRowHandler) handleRowUpdate(ctx *sql.Context, row sql.Row) error {
	u.rowsMatched++

	// TODO: This check is already being done by the update expression applier to check if derived updates need to be
	//  applied
	oldRow := row[:len(row)/2]
	newRow := row[len(row)/2:]
	if equals, err := oldRow.Equals(ctx, newRow, u.schema); err == nil {
		if !equals {
			u.rowsAffected++
		}
	} else {
		return err
	}
	return nil
}

func (u *updateRowHandler) handleRowUpdateWithIgnore(ctx *sql.Context, row sql.Row, ignore bool) error {
	if !ignore {
		return u.handleRowUpdate(ctx, row)
	}

	u.rowsMatched++
	return nil
}

func (u *updateRowHandler) okResult() types.OkResult {
	affected := u.rowsAffected
	if u.countMatchedRowsOnUpdate {
		affected = u.rowsMatched
	}
	return types.OkResult{
		RowsAffected: uint64(affected),
		Info: plan.UpdateInfo{
			Matched:  u.rowsMatched,
			Updated:  u.rowsAffected,
			Warnings: 0,
		},
	}
}

func (u *updateRowHandler) RowsMatched() int64 {
	return int64(u.rowsMatched)
}

// updateJoinRowHandler handles row update count for all UPDATEs that use a JOIN.
type updateJoinRowHandler struct {
	tableMap                 map[string]sql.Schema
	updateTargets            map[string]sql.Node
	joinSchema               sql.Schema
	rowsMatched              int
	rowsAffected             int
	countMatchedRowsOnUpdate bool
}

// handleRowMatched is called when an update join's source returns a row
func (u *updateJoinRowHandler) handleRowMatched() {
	u.rowsMatched += 1
}

func (u *updateJoinRowHandler) handleRowUpdate(ctx *sql.Context, row sql.Row) error {
	oldJoinRow := row[:len(row)/2]
	newJoinRow := row[len(row)/2:]

	tableToOldRow := plan.SplitRowIntoTableRowMap(oldJoinRow, u.joinSchema)
	tableToNewRow := plan.SplitRowIntoTableRowMap(newJoinRow, u.joinSchema)

	for tableName := range u.updateTargets {
		tableOldRow := tableToOldRow[tableName]
		tableNewRow := tableToNewRow[tableName]
		if equals, err := tableOldRow.Equals(ctx, tableNewRow, u.tableMap[tableName]); err == nil {
			if !equals {
				u.rowsAffected++
			}
		} else {
			return err
		}
	}
	return nil
}

func (u *updateJoinRowHandler) okResult() types.OkResult {
	affected := u.rowsAffected
	if u.countMatchedRowsOnUpdate {
		affected = u.rowsMatched
	}
	return types.OkResult{
		RowsAffected: uint64(affected),
		Info: plan.UpdateInfo{
			Matched:  u.rowsMatched,
			Updated:  u.rowsAffected,
			Warnings: 0,
		},
	}
}

func (u *updateJoinRowHandler) RowsMatched() int64 {
	return int64(u.rowsMatched)
}

type deleteRowHandler struct {
	rowsAffected int
}

func (u *deleteRowHandler) handleRowUpdate(ctx *sql.Context, row sql.Row) error {
	u.rowsAffected++
	return nil
}

func (u *deleteRowHandler) okResult() types.OkResult {
	return types.NewOkResult(u.rowsAffected)
}

type accumulatorIter struct {
	iter             sql.RowIter
	updateRowHandler accumulatorRowHandler
	once             sync.Once
}

func getRowHandler(countMode updateRowCountMode, iter sql.RowIter) accumulatorRowHandler {
	switch i := iter.(type) {
	case *plan.TableEditorIter:
		return getRowHandler(countMode, i.InnerIter())
	case *plan.CheckpointingTableEditorIter:
		return getRowHandler(countMode, i.InnerIter())
	case *ProjectIter:
		return getRowHandler(countMode, i.childIter)
	case *triggerIter:
		return getRowHandler(countMode, i.child)
	case *blockIter:
		return getRowHandler(countMode, i.repIter)
	case *updateIter:
		// it's possible that there's an updateJoinIter that's not the immediate child of updateIter
		rowHandler := getRowHandler(countMode, i.childIter)
		if rowHandler != nil {
			return rowHandler
		}
		sch := i.schema
		// special case for foreign keys; plan.ForeignKeyHandler.Schema(ctx) returns original schema
		if fkEditor, isFk := i.updater.(*plan.ForeignKeyHandlerEditor); isFk {
			sch = fkEditor.Handler.Sch
		}
		return &updateRowHandler{schema: sch, countMatchedRowsOnUpdate: countMode != countChangedRows}
	case *updateJoinIter:
		rowHandler := &updateJoinRowHandler{
			joinSchema:               i.joinSchema,
			tableMap:                 plan.RecreateTableSchemaFromJoinSchema(i.joinSchema),
			updateTargets:            i.updateTargets,
			countMatchedRowsOnUpdate: countMode != countChangedRows,
		}
		i.accumulator = rowHandler
		return rowHandler
	case *insertIter:
		if i.replacer != nil {
			return &replaceRowHandler{}
		}
		if i.updater != nil {
			return &onDuplicateUpdateHandler{schema: i.schema, countMode: countMode}
		}
		return &insertRowHandler{
			lastInsertIdGetter: i.getAutoIncVal,
		}
	case *deleteIter:
		return &deleteRowHandler{}
	default:
		return nil
	}
}

func AddAccumulatorIter(ctx *sql.Context, iter sql.RowIter, countMatchedRowsOnUpdate bool) (sql.RowIter, sql.Schema) {
	switch i := iter.(type) {
	case sql.MutableRowIter:
		childIter := i.GetChildIter()
		childIter, sch := AddAccumulatorIter(ctx, childIter, countMatchedRowsOnUpdate)
		return i.WithChildIter(childIter), sch
	case *plan.TableEditorIter:
		// If the TableEditorIter has RETURNING expressions, then we do NOT actually add the accumulatorIter
		switch innerIter := i.InnerIter().(type) {
		case *insertIter:
			if len(innerIter.returnExprs) > 0 {
				return withSafepointPeriodicallyIter(innerIter), innerIter.returnSchema
			}
		case *updateIter:
			if len(innerIter.returnExprs) > 0 {
				return withSafepointPeriodicallyIter(innerIter), innerIter.returnSchema
			}
		case *deleteIter:
			if len(innerIter.returnExprs) > 0 {
				return withSafepointPeriodicallyIter(innerIter), innerIter.returnSchema
			}
		}
	case *triggerIter:
		if tableEditor, ok := i.child.(*plan.TableEditorIter); ok {
			switch innerIter := tableEditor.InnerIter().(type) {
			case *insertIter:
				if len(innerIter.returnExprs) > 0 {
					return i, innerIter.returnSchema
				}
			case *updateIter:
				if len(innerIter.returnExprs) > 0 {
					return i, innerIter.returnSchema
				}
			case *deleteIter:
				if len(innerIter.returnExprs) > 0 {
					return i, innerIter.returnSchema
				}
			}
		}
	}
	return defaultAccumulatorIter(ctx, iter, countMatchedRowsOnUpdate)
}

func withSafepointPeriodicallyIter(child sql.RowIter) *safepointPeriodicallyIter {
	return &safepointPeriodicallyIter{child: child}
}

// A wrapper iterator which calls sql.SessionCommandSafepoint on the
// ctx.Session periodically while returning rows through calls to
// |Next|.
//
// Should be used to wrap any iterators which are involved in
// long-running write operations and which are exhausted or iterated
// by other iterators in the iterator tree, such as accumulatorIter.
//
// This iterator makes the assumption that a safepoint, from the
// Engine's perspective, can be established at any moment we are
// within a Next() call. This is generally true given the Engine's
// lack of concurrency on a given Session, but if something like
// Exchange node came back, this would not necessarily be true.
type safepointPeriodicallyIter struct {
	child sql.RowIter
	n     int
}

const safepointEveryNRows = 1024

func (i *safepointPeriodicallyIter) Next(ctx *sql.Context) (r sql.Row, err error) {
	i.n++
	if i.n >= safepointEveryNRows {
		i.n = 0
		sql.SessionCommandSafepoint(ctx.Session)
	}
	return i.child.Next(ctx)
}

func (i *safepointPeriodicallyIter) Close(ctx *sql.Context) error {
	return i.child.Close(ctx)
}

// defaultAccumulatorIter returns the default accumulator iter for a DML node
func defaultAccumulatorIter(ctx *sql.Context, iter sql.RowIter, countMatchedRowsOnUpdate bool) (sql.RowIter, sql.Schema) {
	rowHandler := getRowHandler(currentUpdateCountMode(ctx, countMatchedRowsOnUpdate), iter)
	if rowHandler == nil {
		return iter, nil
	}
	return &accumulatorIter{
		iter:             withSafepointPeriodicallyIter(iter),
		updateRowHandler: rowHandler,
	}, types.OkResultSchema
}

// updateRowCountMode controls UPDATE and duplicate-key UPDATE affected-row semantics.
// The matched-row modes agree on ordinary UPDATE counts but differ when a
// duplicate-key UPDATE changes a row. All three of these modes are necessary to support:
// default MySQL behavior, MySQL behavior when CLIENT_FOUND_ROWS is set, and default
// Postgres behavior.
type updateRowCountMode uint8

const (
	// countChangedRows counts changed UPDATE rows; INSERT ON DUPLICATE UPDATE counts
	// as two when changed and zero when unchanged. This is MySQL's default.
	countChangedRows updateRowCountMode = iota

	// countMatchedRowsWithChangedDuplicatesTwice counts matched UPDATE rows;
	// duplicate updates count two when changed and one when unchanged. MySQL
	// selects this mode when CLIENT_FOUND_ROWS is set.
	countMatchedRowsWithChangedDuplicatesTwice

	// countMatchedRowsOnce counts each matched UPDATE or conflict-updated row
	// once, whether its values changed or not. PostgreSQL uses this mode.
	countMatchedRowsOnce
)

// currentUpdateCountMode returns the update row couunt mode that should be used for the active query.
func currentUpdateCountMode(ctx *sql.Context, countMatchedRowsOnUpdate bool) updateRowCountMode {
	if countMatchedRowsOnUpdate {
		return countMatchedRowsOnce
	}
	if ctx.Client().Capabilities&mysql.CapabilityClientFoundRows != 0 {
		return countMatchedRowsWithChangedDuplicatesTwice
	}
	return countChangedRows
}

func (a *accumulatorIter) Next(ctx *sql.Context) (r sql.Row, err error) {
	run := false
	a.once.Do(func() {
		run = true
	})

	if !run {
		return nil, io.EOF
	}

	// We close our child iterator before returning any results. In
	// particular, the LOAD DATA source iterator needs to be closed before
	// results are returned.
	defer func() {
		cerr := a.iter.Close(ctx)
		if err == nil {
			err = cerr
		}
	}()

	for {
		row, err := a.iter.Next(ctx)
		ignorableErr, isIgnorableErr := err.(sql.IgnorableError)
		select {
		case <-ctx.Done():
			return nil, ctx.Err()
		default:
		}
		if err == io.EOF {
			// TODO: The information flow here is pretty gnarly. We
			//  set some session variables based on the result, and
			//  we actually use a session variable to set
			//  InsertID. This should be improved.

			// UPDATE statements also set FoundRows to the number of rows that
			// matched the WHERE clause, same as a SELECT.
			lastQueryInfo := ctx.GetLastQueryInfo()
			if ma, ok := a.updateRowHandler.(matchingAccumulator); ok {
				lastQueryInfo.FoundRows.Store(ma.RowsMatched())
			}

			res := a.updateRowHandler.okResult() // TODO: Should add warnings here

			// For some update accumulators, we don't accurately track the last insert ID in the handler and need to set
			// it manually in the result by getting it from the session. This doesn't work correctly in all cases and needs
			// to be fixed. See comment in buildRowUpdateAccumulator in rowexec/dml.go
			switch rowHandler := a.updateRowHandler.(type) {
			case *onDuplicateUpdateHandler, *replaceRowHandler:
				lastInsertId := lastQueryInfo.LastInsertId.Load()
				res.InsertID = uint64(lastInsertId)
			case *insertRowHandler:
				res.InsertID = rowHandler.lastInsertId
			}
			// By definition, ROW_COUNT() is equal to RowsAffected.
			lastQueryInfo.RowCount.Store(int64(res.RowsAffected))

			return sql.NewRow(res), nil
		} else if isIgnorableErr {
			if ui, ok := a.updateRowHandler.(updateIgnoreAccumulatorRowHandler); ok {
				err = ui.handleRowUpdateWithIgnore(ctx, ignorableErr.OffendingRow, true)
				if err != nil {
					return nil, err
				}
			}
		} else if err != nil {
			return nil, err
		} else {
			err = a.updateRowHandler.handleRowUpdate(ctx, row)
			if err != nil {
				return nil, err
			}
		}
	}
}

func (a *accumulatorIter) Close(ctx *sql.Context) error {
	return nil
}

type matchingAccumulator interface {
	RowsMatched() int64
}

type updateSourceIter struct {
	applier     sql.UpdateExpressionApplier
	childIter   sql.RowIter
	updateExprs *plan.UpdateExprs
	tableSchema sql.Schema
	rowNumber   int64
	ignore      bool
}

// Next implements [sql.RowIter].
func (u *updateSourceIter) Next(ctx *sql.Context) (sql.Row, error) {
	oldRow, err := u.childIter.Next(ctx)
	if err != nil {
		return nil, err
	}

	u.rowNumber++
	newRow, err := u.applier.ApplyRowUpdate(ctx, u.updateExprs, u.tableSchema, oldRow, u.ignore)
	if err != nil {
		return nil, withRowNumber(err, u.rowNumber)
	}

	// Reduce the row to the length of the schema. The length can differ when some update values come from an outer
	// scope, which will be the first N values in the row.
	// TODO: handle this in the analyzer instead?
	expectedSchemaLen := len(u.tableSchema)
	if expectedSchemaLen < len(oldRow) {
		oldRow = oldRow[len(oldRow)-expectedSchemaLen:]
		newRow = newRow[len(newRow)-expectedSchemaLen:]
	}

	row := append(oldRow, newRow...)
	return row, nil
}

func (u *updateSourceIter) Close(ctx *sql.Context) error {
	return u.childIter.Close(ctx)
}

// withRowNumber rewrites a [sql.WrappedTypeConversionError] whose cause is
// row-scoped so the error includes the statement's 1-based row number.
//
// Expression evaluation knows the target column name but not the row's
// position in the statement, so callers that track row position attach it here.
func withRowNumber(err error, rowNumber int64) error {
	var wtce sql.WrappedTypeConversionError
	if errors.As(err, &wtce) && (sql.ErrLengthBeyondLimit.Is(wtce.Err) || sql.ErrDataTooLongForColumn.Is(wtce.Err)) {
		wtce.Err = sql.ErrDataTooLongForColumn.New(wtce.ColumnName, rowNumber)
		return wtce
	}
	return err
}
