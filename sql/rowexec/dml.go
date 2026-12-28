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
	"sync"

	"github.com/dolthub/vitess/go/mysql"

	"github.com/dolthub/go-mysql-server/sql"
	"github.com/dolthub/go-mysql-server/sql/fulltext"
	"github.com/dolthub/go-mysql-server/sql/plan"
	"github.com/dolthub/go-mysql-server/sql/sets"
	"github.com/dolthub/go-mysql-server/sql/transform"
	"github.com/dolthub/go-mysql-server/sql/types"
)

// buildInsertInto constructs the row iterator for |ii|, opening the
// destination editors.
func (b *BaseBuilder) buildInsertInto(ctx *sql.Context, ii *plan.InsertInto, row sql.Row) (_ sql.RowIter, err error) {
	insertable, err := plan.GetInsertable(ii.Destination)
	if err != nil {
		return nil, err
	}

	var inserter sql.RowInserter

	var replacer sql.RowReplacer
	var updater sql.RowUpdater
	var rowIter sql.RowIter
	// Until the insert iterator owns them, the editors and row source must be closed here on error.
	iterOwnsEditors := false
	defer func() {
		if err == nil || iterOwnsEditors {
			return
		}
		for _, c := range []sql.Closer{rowIter, inserter, replacer, updater} {
			if c != nil {
				_ = c.Close(ctx)
			}
		}
	}()
	// These type casts have already been asserted in the analyzer
	if ii.IsReplace {
		replacer = insertable.(sql.ReplaceableTable).Replacer(ctx)
	} else {
		inserter = insertable.Inserter(ctx)
		if ii.OnDup != nil {
			updater = insertable.(sql.UpdatableTable).Updater(ctx)
		}
	}

	prevWarningCount := ctx.Session.WarningCount()
	rowIter, err = b.buildNodeExec(ctx, ii.Source, row)
	if err != nil {
		return nil, err
	}
	if err = strictDmlWarningError(ctx, prevWarningCount, ii.Ignore); err != nil {
		return nil, err
	}

	var unlocker func()
	if ii.FirstGeneratedAutoIncRowIdx >= 0 {
		_, i, _ := ctx.SystemVariables().GetGlobal("innodb_autoinc_lock_mode")
		lockMode, ok := i.(int64)
		if !ok {
			return nil, errors.New(fmt.Sprintf("unexpected type for innodb_autoinc_lock_mode, expected int64, got %T", i))
		}
		// Lock modes "traditional" (0) and "consecutive" (1) require that a single lock is held for the entire iteration.
		// Lock mode "interleaved" (2) will acquire the lock only when inserting into the table.
		if lockMode != 2 {
			autoIncrementable, ok := sql.GetUnderlyingTable(insertable).(sql.AutoIncrementTable)
			if !ok {
				return nil, errors.New("auto increment expression on non-AutoIncrement table. This should not be possible")
			}

			setter := autoIncrementable.AutoIncrementSetter(ctx)
			unlocker, err = setter.AcquireAutoIncrementLock(ctx)
			// The setter is only needed to take the lock, which outlives it.
			_ = setter.Close(ctx)
			if err != nil {
				return nil, err
			}
		}
	}

	// newInsertIter closes everything it's given if it fails.
	iterOwnsEditors = true
	insertIter, err := b.newInsertIter(ctx, ii, rowIter, inserter, replacer, updater, unlocker)
	if err != nil {
		return nil, err
	}

	var ed sql.EditOpenerCloser
	if replacer != nil {
		ed = replacer
	} else {
		ed = inserter
	}

	if ii.Ignore && ii.IgnoreMode == sql.InsertIgnoreModeMySQL {
		// MySQL INSERT IGNORE may suppress a row error and continue, so each row needs its own rollback checkpoint.
		return plan.NewCheckpointingTableEditorIter(insertIter, ed), nil
	} else {
		// PostgreSQL ON CONFLICT only suppresses matching uniqueness errors. Any other row error must roll back the
		// entire statement, so duplicate-key-only inserts share one statement boundary with conflict updates.
		eds := []sql.EditOpenerCloser{ed}
		if updater != nil {
			eds = append(eds, updater)
		}
		return plan.NewTableEditorIter(insertIter, eds...), nil
	}
}

func (b *BaseBuilder) buildDeleteFrom(ctx *sql.Context, n *plan.DeleteFrom, row sql.Row) (_ sql.RowIter, err error) {
	prevWarningCount := ctx.Session.WarningCount()
	iter, err := b.buildNodeExec(ctx, n.Child, row)
	if err != nil {
		return nil, err
	}
	if err = strictDmlWarningError(ctx, prevWarningCount, false); err != nil {
		_ = iter.Close(ctx)
		return nil, err
	}

	targets := n.GetDeleteTargets()
	schemaPositionDeleters := make([]schemaPositionDeleter, 0, len(targets))
	schema := n.Child.Schema(ctx)
	// Until the delete iterator owns them, the deleters and source must be closed here on error.
	defer func() {
		if err != nil {
			_ = iter.Close(ctx)
			for _, d := range schemaPositionDeleters {
				_ = d.deleter.Close(ctx)
			}
		}
	}()

	for _, target := range targets {
		deletable, err := plan.GetDeletable(target)
		if err != nil {
			return nil, err
		}
		deleter := deletable.Deleter(ctx)
		schemaPositionDeleters = append(schemaPositionDeleters, schemaPositionDeleter{deleter: deleter})
		spd := &schemaPositionDeleters[len(schemaPositionDeleters)-1]

		// By default the sourceName in the schema is the table name, but if there is a
		// table alias applied, then use that instead.
		sourceName := deletable.Name()
		transform.InspectWithOpaque(ctx, target, func(ctx *sql.Context, node sql.Node) bool {
			if tableAlias, ok := node.(*plan.TableAlias); ok {
				sourceName = tableAlias.Name()
				return false
			}
			return true
		})

		start, end, err := findSourcePosition(schema, sourceName)
		if err != nil {
			return nil, err
		}
		spd.schemaStart, spd.schemaEnd = int(start), int(end)
	}
	return newDeleteIter(iter, schema, schemaPositionDeleters, n.Returning, n.Schema(ctx)), nil
}

func (b *BaseBuilder) buildForeignKeyHandler(ctx *sql.Context, n *plan.ForeignKeyHandler, row sql.Row) (sql.RowIter, error) {
	return b.buildNodeExec(ctx, n.OriginalNode, row)
}

func (b *BaseBuilder) buildUpdate(ctx *sql.Context, n *plan.Update, row sql.Row) (sql.RowIter, error) {
	updatable, err := plan.GetUpdatable(n.Child)
	if err != nil {
		return nil, err
	}
	updater := updatable.Updater(ctx)

	prevWarningCount := ctx.Session.WarningCount()
	iter, err := b.buildNodeExec(ctx, n.Child, row)
	if err != nil {
		_ = updater.Close(ctx)
		return nil, err
	}
	if err = strictDmlWarningError(ctx, prevWarningCount, n.Ignore); err != nil {
		_ = iter.Close(ctx)
		_ = updater.Close(ctx)
		return nil, err
	}

	return newUpdateIter(iter, updatable.Schema(ctx), updater, n.Checks(), n.Ignore, n.Returning, n.Schema(ctx)), nil
}

func (b *BaseBuilder) buildDropForeignKey(ctx *sql.Context, n *plan.DropForeignKey, row sql.Row) (sql.RowIter, error) {
	db, err := n.DbProvider.Database(ctx, n.Database())
	if err != nil {
		return nil, err
	}

	if n.SchemaName != "" {
		sdb, ok := db.(sql.SchemaDatabase)
		if !ok {
			return nil, sql.ErrDatabaseSchemasNotSupported.New(n.Database())
		}

		sch, schemaExists, err := sdb.GetSchema(ctx, n.SchemaName)
		if err != nil {
			return nil, err
		}
		if !schemaExists {
			return nil, sql.ErrDatabaseSchemaNotFound.New(n.SchemaName)
		}

		db = sch
	}

	tbl, ok, err := db.GetTableInsensitive(ctx, n.Table)
	if err != nil {
		return nil, err
	}
	if !ok {
		return nil, sql.ErrTableNotFound.New(n.Table)
	}

	fkTbl, ok := tbl.(sql.ForeignKeyTable)
	if !ok {
		return nil, sql.ErrNoForeignKeySupport.New(n.Name)
	}

	schemaName := n.SchemaName
	if schemaName == "" {
		if dst, ok := tbl.(sql.DatabaseSchemaTable); ok {
			schemaName = dst.DatabaseSchema().SchemaName()
		}
	}

	err = fkTbl.DropForeignKey(ctx, n.Name, fkTbl.Name(), schemaName)
	if err != nil {
		return nil, err
	}

	return rowIterWithOkResultWithZeroRowsAffected(), nil
}

func (b *BaseBuilder) buildDropTable(ctx *sql.Context, n *plan.DropTable, _ sql.Row) (sql.RowIter, error) {
	var err error
	var curdb sql.Database

	if b.EngineOverrides.Hooks.DropTable.PreSQLExecution != nil {
		nn, err := b.EngineOverrides.Hooks.DropTable.PreSQLExecution(ctx, b.Runner, n)
		if err != nil {
			return nil, err
		}
		n = nn.(*plan.DropTable)
	}
	sortedTables, err := sortTablesByFKDependencies(ctx, n.Tables)
	if err != nil {
		return nil, err
	}

	for _, table := range sortedTables {
		tbl := table.(*plan.ResolvedTable)
		curdb = tbl.SqlDatabase

		droppable := tbl.SqlDatabase.(sql.TableDropper)

		if fkTable, err := getForeignKeyTable(tbl); err == nil {
			fkChecks, err := ctx.GetSessionVariable(ctx, "foreign_key_checks")
			if err != nil {
				return nil, err
			}
			if fkChecks.(int8) == 1 {
				parentFks, err := fkTable.GetReferencedForeignKeys(ctx)
				if err != nil {
					return nil, err
				}
				for i, fk := range parentFks {
					// ignore self referential foreign keys
					if !fk.IsSelfReferential() {
						return nil, sql.ErrForeignKeyDropTable.New(fkTable.Name(), parentFks[i].Name)
					}
				}
			}
			fks, err := fkTable.GetDeclaredForeignKeys(ctx)
			if err != nil {
				return nil, err
			}
			for _, fk := range fks {
				if err = fkTable.DropForeignKey(ctx, fk.Name, fk.Table, fk.SchemaName); err != nil {
					return nil, err
				}
			}
		}

		if hasFullText(ctx, tbl) {
			if err = fulltext.DropAllIndexes(ctx, tbl.Table.(sql.IndexAddressableTable), droppable.(fulltext.Database)); err != nil {
				return nil, err
			}
		}

		err = droppable.DropTable(ctx, tbl.Name())
		if err != nil {
			return nil, err
		}
	}

	if len(n.TriggerNames) > 0 {
		triggerDb, ok := curdb.(sql.TriggerDatabase)
		if !ok {
			tblNames, _ := n.TableNames()
			return nil, fmt.Errorf(`tables %v are referenced in triggers %v, but database does not support triggers`, tblNames, n.TriggerNames)
		}
		// TODO: if dropping any triggers fail, then we'll be left in a state where triggers exist for a table that was dropped
		for _, trigger := range n.TriggerNames {
			err = triggerDb.DropTrigger(ctx, trigger)
			if err != nil {
				return nil, err
			}
		}
	}

	if b.EngineOverrides.Hooks.DropTable.PostSQLExecution != nil {
		if err = b.EngineOverrides.Hooks.DropTable.PostSQLExecution(ctx, b.Runner, n); err != nil {
			return nil, err
		}
	}

	return rowIterWithOkResultWithZeroRowsAffected(), nil
}

type fkTableKey struct {
	db     string
	schema string
	table  string
}

// tableKeyForFK returns a normalized (db, schema, table) key for matching tables against FK parent references.
func tableKeyForFK(table sql.Table) fkTableKey {
	key := fkTableKey{
		table: strings.ToLower(table.Name()),
	}
	unwrappedTable := table
	if rt, ok := table.(*plan.ResolvedTable); ok {
		if db := rt.UnwrappedDatabase(); db != nil {
			key.db = strings.ToLower(db.Name())
			if ds, ok := db.(sql.DatabaseSchema); ok {
				key.schema = strings.ToLower(ds.SchemaName())
			}
		}
		if rt.Table != nil {
			unwrappedTable = rt.UnderlyingTable()
		}
	}
	if key.schema == "" {
		key.schema = strings.ToLower(sql.TableSchemaName(unwrappedTable))
	}
	return key
}

// getParentMap returns the set of parent table keys referenced by |table|'s declared foreign keys,
// excluding self-references.
func getParentMap(ctx *sql.Context, table sql.Table, tableKey fkTableKey) (map[fkTableKey]struct{}, error) {
	fkTable, err := getForeignKeyTable(table)
	if err != nil {
		return nil, nil
	}
	foreignKeys, err := fkTable.GetDeclaredForeignKeys(ctx)
	if err != nil {
		return nil, err
	}
	if len(foreignKeys) == 0 {
		return nil, nil
	}

	parents := make(map[fkTableKey]struct{}, len(foreignKeys))
	for _, fk := range foreignKeys {
		parentKey := fkTableKey{
			db:     strings.ToLower(fk.ParentDatabase),
			schema: strings.ToLower(fk.ParentSchema),
			table:  strings.ToLower(fk.ParentTable),
		}
		if parentKey.db == "" {
			parentKey.db = tableKey.db
		}
		if parentKey.schema == "" && parentKey.db == tableKey.db {
			parentKey.schema = tableKey.schema
		}
		// Ignore self-referential foreign keys so a table doesn't block itself.
		if parentKey != tableKey {
			parents[parentKey] = struct{}{}
		}
	}
	return parents, nil
}

// sortTablesByFKDependencies examines the specified |tableNodes| and returns a slice of sql.Table instances, sorted
// by their foreign key dependencies. Tables that have a foreign key reference to another table in the list will be
// sorted first in the list, so that foreign key constraints can be dropped in the correct order.
func sortTablesByFKDependencies(ctx *sql.Context, tableNodes []sql.Node) ([]sql.Table, error) {
	if len(tableNodes) <= 1 {
		if len(tableNodes) == 0 {
			return nil, nil
		}
		table, ok := tableNodes[0].(sql.Table)
		if !ok {
			return nil, fmt.Errorf("encountered unexpected table type `%T` during DROP TABLE", tableNodes[0])
		}
		return []sql.Table{table}, nil
	}

	tables := make([]sql.Table, len(tableNodes))
	keys := make([]fkTableKey, len(tableNodes))
	parentsOf := make([]map[fkTableKey]struct{}, len(tableNodes))
	hasFKs := false

	for i, tableNode := range tableNodes {
		table, ok := tableNode.(sql.Table)
		if !ok {
			return nil, fmt.Errorf("encountered unexpected table type `%T` during DROP TABLE", tableNode)
		}
		tables[i] = table
		keys[i] = tableKeyForFK(table)

		parents, err := getParentMap(ctx, table, keys[i])
		if err != nil {
			return nil, err
		}
		if len(parents) > 0 {
			parentsOf[i] = parents
			hasFKs = true
		}
	}

	if !hasFKs {
		return tables, nil
	}

	remaining := make([]int, len(tables))
	for i := range remaining {
		remaining[i] = i
	}

	sortedTables := make([]sql.Table, 0, len(tables))
	referenced := make(map[fkTableKey]struct{})
	// Repeatedly emit tables that no remaining table references so children are dropped before parents.
	for len(remaining) > 0 {
		clear(referenced)
		for _, idx := range remaining {
			for parentKey := range parentsOf[idx] {
				referenced[parentKey] = struct{}{}
			}
		}

		var nextRemaining []int
		for _, idx := range remaining {
			if _, isParent := referenced[keys[idx]]; !isParent {
				sortedTables = append(sortedTables, tables[idx])
			} else {
				nextRemaining = append(nextRemaining, idx)
			}
		}

		// If no table could be emitted, the remaining tables form an FK cycle (e.g. with foreign_key_checks=0).
		if len(nextRemaining) == len(remaining) {
			for _, idx := range remaining {
				sortedTables = append(sortedTables, tables[idx])
			}
			break
		}
		remaining = nextRemaining
	}

	return sortedTables, nil
}

func (b *BaseBuilder) buildAlterIndex(ctx *sql.Context, n *plan.AlterIndex, row sql.Row) (sql.RowIter, error) {
	err := b.executeAlterIndex(ctx, n)
	if err != nil {
		return nil, err
	}

	return rowIterWithOkResultWithZeroRowsAffected(), nil
}

func (b *BaseBuilder) buildTriggerBeginEndBlock(ctx *sql.Context, n *plan.TriggerBeginEndBlock, row sql.Row) (sql.RowIter, error) {
	return &triggerBlockIter{
		statements: n.Children(),
		row:        row,
		once:       &sync.Once{},
		b:          b,
	}, nil
}

func (b *BaseBuilder) buildTriggerExecutor(ctx *sql.Context, n *plan.TriggerExecutor, row sql.Row) (sql.RowIter, error) {
	childIter, err := b.buildNodeExec(ctx, n.Left(), row)
	if err != nil {
		return nil, err
	}

	var onDupRowSize int
	if n.TriggerEvent == plan.InsertTrigger && n.TriggerTime == plan.AfterTrigger {
		transform.Inspect(n.Left(), func(node sql.Node) bool {
			if insert, ok := node.(*plan.InsertInto); ok {
				if insert.OnDup != nil {
					onDupRowSize = len(insert.Destination.Schema(ctx))
				}
				return false
			}
			return onDupRowSize == 0
		})
	}
	return &triggerIter{
		child:            childIter,
		onDupRowSize:     onDupRowSize,
		triggerTime:      n.TriggerTime,
		triggerEvent:     n.TriggerEvent,
		executionLogic:   n.Right(),
		b:                b,
		generatedColumns: n.GeneratedColumns,
	}, nil
}

func (b *BaseBuilder) buildInsertDestination(ctx *sql.Context, n *plan.InsertDestination, row sql.Row) (sql.RowIter, error) {
	return b.buildNodeExec(ctx, n.Child, row)
}

func (b *BaseBuilder) buildTruncate(ctx *sql.Context, n *plan.Truncate, row sql.Row) (sql.RowIter, error) {
	truncatable, err := plan.GetTruncatable(n.Child)
	if err != nil {
		return nil, err
	}
	// TODO: when performance schema summary tables are added, reset the columns to 0/NULL rather than remove rows
	// TODO: close all handlers that were opened with "HANDLER OPEN"

	removed, err := truncatable.Truncate(ctx)
	if err != nil {
		return nil, err
	}
	for _, col := range truncatable.Schema(ctx) {
		if col.AutoIncrement {
			aiTable, ok := truncatable.(sql.AutoIncrementTable)
			if ok {
				setter := aiTable.AutoIncrementSetter(ctx)
				err = setter.SetAutoIncrementValue(ctx, uint64(1))
				if err != nil {
					_ = setter.Close(ctx)
					return nil, err
				}
				err = setter.Close(ctx)
				if err != nil {
					return nil, err
				}
			}
			break
		}
	}
	// If we've got Full-Text indexes, then we also need to clear those tables
	if hasFullText(ctx, truncatable) {
		if err = rebuildFullText(ctx, truncatable.Name(), plan.GetDatabase(n.Child)); err != nil {
			return nil, err
		}
	}
	return sql.RowsToRowIter(sql.NewRow(types.NewOkResult(removed))), nil
}

func (b *BaseBuilder) buildUpdateSource(ctx *sql.Context, n *plan.UpdateSource, row sql.Row) (sql.RowIter, error) {
	rowIter, err := b.buildNodeExec(ctx, n.Child, row)
	if err != nil {
		return nil, err
	}

	schema, err := n.GetChildSchema(ctx)
	if err != nil {
		return nil, err
	}

	applier := b.EngineOverrides.UpdateExpressionApplier
	if applier == nil {
		applier = mysqlUpdateExpressionApplier{}
	}
	return &updateSourceIter{
		applier:     applier,
		childIter:   rowIter,
		updateExprs: n.UpdateExprs,
		tableSchema: schema,
		ignore:      n.Ignore,
	}, nil
}

func (b *BaseBuilder) buildUpdateJoin(ctx *sql.Context, n *plan.UpdateJoin, row sql.Row) (sql.RowIter, error) {
	ji, err := b.buildNodeExec(ctx, n.Child, row)
	if err != nil {
		return nil, err
	}

	// The parent Update node's updater does the writes, so only the target names are needed here.
	keylessTargets := make(map[string]bool)
	for tableName, target := range n.UpdateTargets {
		updatable, err := plan.GetUpdatable(target)
		if err != nil {
			_ = ji.Close(ctx)
			return nil, err
		}

		if sql.IsKeyless(updatable.Schema(ctx)) {
			keylessTargets[strings.ToLower(tableName)] = true
		}
	}
	return &updateJoinIter{
		updateSourceIter: ji,
		joinSchema:       n.Child.(*plan.UpdateSource).Child.Schema(ctx),
		updateTargets:    n.UpdateTargets,
		keylessTargets:   keylessTargets,
		caches:           make(map[string]sql.KeyValueCache),
		disposals:        make(map[string]sql.DisposeFunc),
		joinNode:         n.Child.(*plan.UpdateSource).Child,
	}, nil
}

func (b *BaseBuilder) buildRenameForeignKey(ctx *sql.Context, n *plan.RenameForeignKey, row sql.Row) (sql.RowIter, error) {
	db, err := n.DbProvider.Database(ctx, n.Database())
	if err != nil {
		return nil, err
	}

	if n.SchemaName != "" {
		sdb, ok := db.(sql.SchemaDatabase)
		if !ok {
			return nil, sql.ErrDatabaseSchemasNotSupported.New(n.Database())
		}

		sch, schemaExists, err := sdb.GetSchema(ctx, n.SchemaName)
		if err != nil {
			return nil, err
		}
		if !schemaExists {
			return nil, sql.ErrDatabaseSchemaNotFound.New(n.SchemaName)
		}

		db = sch
	}

	tbl, ok, err := db.GetTableInsensitive(ctx, n.Table)
	if err != nil {
		return nil, err
	}
	if !ok {
		return nil, sql.ErrTableNotFound.New(n.Table)
	}

	fkTbl, ok := tbl.(sql.ForeignKeyTable)
	if !ok {
		return nil, sql.ErrNoForeignKeySupport.New(n.OldName)
	}

	fkcs, err := fkTbl.GetDeclaredForeignKeys(ctx)
	if err != nil {
		return nil, err
	}

	var existingFk sql.ForeignKeyConstraint
	for _, fkc := range fkcs {
		if strings.EqualFold(fkc.Name, n.OldName) {
			existingFk = fkc
			break
		}
	}

	schemaName := existingFk.SchemaName
	if schemaName == "" {
		schemaName = n.SchemaName
	}

	err = fkTbl.DropForeignKey(ctx, n.OldName, fkTbl.Name(), schemaName)
	if err != nil {
		return nil, err
	}

	existingFk.Name = n.NewName
	err = fkTbl.AddForeignKey(ctx, existingFk)
	if err != nil {
		return nil, err
	}

	return rowIterWithOkResultWithZeroRowsAffected(), nil
}

func (b *BaseBuilder) buildOnDupUpdateSource(ctx *sql.Context, n *plan.OnDuplicateKeyUpdateSource, row sql.Row) (sql.RowIter, error) {
	return &duplicateKeyUpdateIter{schema: n.Child.Schema(ctx), updateExprs: n.UpdateExprs, ignore: n.Ignore, row: row}, nil
}

// strictDmlWarningError promotes strict-mode DML warnings (1301, 1411, 1292)
// recorded on |ctx| since |prevWarningCount| to errors when |ignore| is false
// and strict SQL mode is active.
//
// [sql.Expression.Eval] has no DML or IGNORE context and must return NULL or a
// truncated value with a warning so SELECT and outer expressions continue
// evaluating, leaving DML iterators to promote the warning under strict mode.
func strictDmlWarningError(ctx *sql.Context, prevWarningCount uint16, ignore bool) error {
	if ignore || ctx.Session.WarningCount() <= prevWarningCount {
		return nil
	}
	if !sql.LoadSqlMode(ctx).Strict() {
		return nil
	}
	warns := ctx.Session.Warnings()
	newCount := int(ctx.Session.WarningCount() - prevWarningCount)
	if newCount > len(warns) {
		newCount = len(warns)
	}
	for i := newCount - 1; i >= 0; i-- {
		if warns[i].Code == 1301 {
			return sql.ErrAllowedPacketOverflowed.New(warns[i].Message)
		}
		if !warns[i].StrictError {
			continue
		}
		switch warns[i].Code {
		case mysql.ErrWrongValueForType:
			return mysql.NewSQLError(mysql.ErrWrongValueForType, mysql.SSUnknownSQLState, "%s", warns[i].Message)
		case mysql.ERTruncatedWrongValue:
			return mysql.NewSQLError(mysql.ERTruncatedWrongValue, "22007", "%s", warns[i].Message)
		}
	}
	return nil
}

// validateNullability returns an error if |row| has a NULL in a non-nullable column of |schema|. With |ignore|, the NULL
// is instead replaced in |row| by the column type's zero value, with a warning. |deferredDefaults| marks the columns an
// INSERT omitted that have no default, which get the same replacement in non-strict SQL mode.
func validateNullability(ctx *sql.Context, schema sql.Schema, row sql.Row, ignore bool, deferredDefaults sets.FastIntSet) error {
	for idx := range row {
		col := schema[idx]
		if col.Nullable || row[idx] != nil {
			continue
		}

		if ignore {
			zero := col.Type.Zero()
			if zero == nil {
				return sql.ErrNullNotIgnorable.New(col.Name)
			}
			row[idx] = zero
			_ = warnOnIgnorableError(ctx, row, sql.ErrInsertIntoNonNullableProvidedNull.New(col.Name)) // will always return nil
			continue
		}

		if !deferredDefaults.Contains(idx) {
			return sql.ErrInsertIntoNonNullableProvidedNull.New(col.Name)
		}
		if err := sql.StrictError(ctx, sql.ErrFieldNoDefaultValue.New(col.Name)); err != nil {
			return err
		}
		row[idx] = col.Type.Zero()
	}
	return nil
}
