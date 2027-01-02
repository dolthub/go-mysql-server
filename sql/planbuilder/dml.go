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
	"github.com/dolthub/go-mysql-server/sql/plan"
	"github.com/dolthub/go-mysql-server/sql/transform"
)

const OnDupValuesPrefix = "__new_ins"

func (b *Builder) buildInsert(inScope *scope, i *ast.Insert) (outScope *scope) {
	// TODO: this shouldn't be called during ComPrepare or `PREPARE ... FROM ...` statements, but currently it is.
	//   The end result is that the ComDelete counter is incremented during prepare statements, which is incorrect.
	sql.IncrementStatusVariable(b.ctx, "Com_insert", 1)
	b.qFlags.Set(sql.QFlagInsert)

	resolvedAuth, checksResolvedTables := b.cat.AuthorizationHandler().(sql.ResolvedTableAuthorizationHandler)
	updateAuth := i.Auth
	updateAuth.AuthType = ast.AuthType_UPDATE
	if b.authEnabled && !checksResolvedTables {
		if err := b.cat.AuthorizationHandler().HandleAuth(b.ctx, b.authQueryState, i.Auth); err != nil {
			b.handleErr(err)
		}
		// An upsert requires UPDATE even when none of its candidate rows conflict.
		if len(i.OnDup) > 0 {
			if err := b.cat.AuthorizationHandler().HandleAuth(b.ctx, b.authQueryState, updateAuth); err != nil {
				b.handleErr(err)
			}
		}
	}
	if i.With != nil {
		inScope = b.buildWith(inScope, i.With)
	}

	destScope, ok := b.buildResolvedTableForTablename(inScope, i.Table, nil)
	if !ok {
		b.handleErr(sql.ErrTableNotFound.New(i.Table.Name.String()))
	}
	if b.authEnabled && checksResolvedTables {
		if err := resolvedAuth.HandleResolvedTableAuth(b.ctx, b.authQueryState, i.Auth, destScope.node); err != nil {
			b.handleErr(err)
		}
		if len(i.OnDup) > 0 {
			if err := resolvedAuth.HandleResolvedTableAuth(b.ctx, b.authQueryState, updateAuth, destScope.node); err != nil {
				b.handleErr(err)
			}
		}
	}
	var db sql.Database
	var rt *plan.ResolvedTable
	switch n := destScope.node.(type) {
	case *plan.ResolvedTable:
		rt = n
		db = rt.SqlDatabase
	case *plan.UnresolvedTable:
		db = n.Database()
	default:
		b.handleErr(fmt.Errorf("expected insert destination to be resolved or unresolved table"))
	}
	if rt == nil {
		if b.TriggerCtx().Active && !b.TriggerCtx().Call {
			b.TriggerCtx().UnresolvedTables = append(b.TriggerCtx().UnresolvedTables, i.Table.Name.String())
		} else {
			err := fmt.Errorf("expected resolved table: %s", i.Table.Name.String())
			b.handleErr(err)
		}
	}
	isReplace := i.Action == ast.ReplaceStr

	var columns []string
	{
		columns = columnsToStrings(i.Columns)
		// If no column names were specified in the query, go ahead and fill
		// them all in now that the destination is resolved.
		// TODO: setting the plan field directly is not great
		if len(columns) == 0 && len(destScope.cols) > 0 && rt != nil {
			schema := rt.Schema(b.ctx)
			columns = make([]string, 0, len(schema))
			for _, col := range schema {
				// hidden system columns can't be directly referenced,
				// and user invisible columns are also omitted from default INSERT column lists.
				if !col.HiddenSystem && !col.Hidden {
					columns = append(columns, col.Name)
				}
			}
		}
	}
	sch := destScope.node.Schema(b.ctx)
	if rt != nil {
		sch = b.resolveWriteDefaults(destScope, rt.Schema(b.ctx))
	}

	insertRows := i.Rows
	sourceColumns := columns
	// Leave implicit empty rows unshaped so the analyzer can materialize defaults for the complete destination schema.
	if values, ok := insertRows.(*ast.AliasedValues); ok && len(i.Columns) == 0 {
		allRowsEmpty := true
		for _, tuple := range values.Values {
			if len(tuple) > 0 {
				allRowsEmpty = false
				break
			}
		}
		if allRowsEmpty {
			sourceColumns = nil
		}
	}

	// We need to give a table name to the scope of the values being inserted. We use the row alias if provided, otherwise go with a default.
	// If the row alias also provided column names, we create a map from the destination names to the aliases. This will allow us to
	// rewrite VALUES() function expressions to use the new column names.
	inScope.insertTableAlias = OnDupValuesPrefix
	if i.OnDupValuesAlias != "" {
		inScope.insertTableAlias = i.OnDupValuesAlias
	}
	if aliasedValues, ok := insertRows.(*ast.AliasedValues); ok {
		valueTableName := aliasedValues.As.String()
		if valueTableName != "" {
			inScope.insertTableAlias = valueTableName
		}
		if len(aliasedValues.Columns) > 0 {
			inScope.insertColumnAliases = make(map[string]string)
			for i, destColumn := range columns {
				sourceColumn := aliasedValues.Columns[i].Lowered()
				inScope.insertColumnAliases[destColumn] = sourceColumn
			}
		}
	}

	srcScope, srcLiteralOnly := b.insertRowsToNode(inScope, insertRows, sourceColumns, i.Table.Name.String(), sch)

	// rowScope names the destination's columns for the expressions that read its rows. When the destination has an
	// alias, those expressions must refer to it by the alias rather than by the table name.
	rowScope := destScope
	if !i.TableAlias.IsEmpty() {
		rowScope = destScope.copy(b.ctx)
		rowScope.setTableAlias(i.TableAlias.String())
	}

	var onDupUpdateExprs *plan.UpdateExprs
	var onDupWhere sql.Expression
	if len(i.OnDup) > 0 {
		// TODO: on duplicate expressions need to reference both VALUES and
		//  derived columns equally in ON DUPLICATE UPDATE expressions.
		combinedScope := inScope.replace()
		combinedScope.insertTableAlias = inScope.insertTableAlias
		combinedScope.insertColumnAliases = inScope.insertColumnAliases
		for colIdx, c := range rowScope.cols {
			combinedScope.newColumn(c)
			// if the srcScope is empty, it is a values statement
			if len(srcScope.cols) == 0 {
				// The to-be-inserted values can be referenced via the provided alias.
				c.table = combinedScope.insertTableAlias
				if len(combinedScope.insertColumnAliases) > 0 {
					aliasColumnName := combinedScope.insertColumnAliases[c.col]
					c.col = aliasColumnName
					c.originalCol = aliasColumnName
				}
				combinedScope.newColumn(c)
				continue
			}
			if colIdx < len(srcScope.cols) {
				incomingCol := srcScope.cols[colIdx]
				if i.OnDupValuesAlias != "" {
					incomingCol.table = combinedScope.insertTableAlias
					incomingCol.col = c.col
					incomingCol.originalCol = c.col
					incomingCol.typ = c.typ
					incomingCol.nullable = c.nullable
				}
				combinedScope.newColumn(incomingCol)
			}
		}
		b.insertActive = true
		onDupUpdateExprs = b.assignmentExprsToUpdateExprs(combinedScope, destScope, sch, ast.AssignmentExprs(i.OnDup))
		if i.OnDupWhere != nil {
			onDupWhere = b.buildScalar(combinedScope, i.OnDupWhere)
		}
		b.insertActive = false
	}

	ignore := false
	// TODO: make this a bool in vitess
	if strings.Contains(strings.ToLower(i.Ignore), "ignore") {
		ignore = true
	}

	dest := destScope.node

	ins := plan.NewInsertInto(db, plan.NewInsertDestination(sch, dest), srcScope.node, isReplace, columns, onDupUpdateExprs, ignore)
	ins.TableAlias = i.TableAlias.String()
	ins.OnDupValuesAlias = i.OnDupValuesAlias
	ins.OnDupWhere = onDupWhere
	ins.IgnoreMode = b.overrides.InsertIgnoreMode
	if len(i.ConflictTarget) > 0 {
		ins.IgnoreTarget = make([]string, len(i.ConflictTarget))
		for idx, column := range i.ConflictTarget {
			ins.IgnoreTarget[idx] = column.String()
		}
		if rt != nil {
			b.validateInsertIgnoreTarget(rt, ins.IgnoreTarget)
		}
	}
	ins.LiteralValueSource = srcLiteralOnly

	if len(i.Returning) > 0 {
		// TODO: read returning results from outScope instead of ins.Returning so that there is no need to return list
		// of expressions
		ins.Returning = b.analyzeSelectList(rowScope, rowScope, i.Returning)
	}

	b.validateInsert(ins)

	outScope = destScope
	outScope.node = ins
	if rt != nil {
		checks := b.loadChecksFromTable(destScope, rt.Table)
		outScope.node = ins.WithChecks(checks)
	}

	return
}

// resolveWriteDefaults resolves the defaults of |schema| for a write, including any supplied by the ColumnDefault override.
func (b *Builder) resolveWriteDefaults(inScope *scope, schema sql.Schema) sql.Schema {
	if b.overrides.ColumnDefault != nil {
		schema = schema.Copy()
		for _, col := range schema {
			if col.Default == nil && col.Generated == nil {
				col.Default = b.overrides.ColumnDefault(b.ctx, col)
			}
		}
	}
	return b.resolveSchemaDefaults(inScope, schema)
}

// validateInsertIgnoreTarget verifies that the requested columns identify a non-partial unique key.
func (b *Builder) validateInsertIgnoreTarget(rt *plan.ResolvedTable, target []string) {
	schema := rt.Schema(b.ctx)
	for _, column := range target {
		if schema.IndexOfColName(column) < 0 {
			b.handleErr(sql.ErrColumnNotFound.New(column))
		}
	}
	var primary []string
	for _, column := range schema {
		if column.PrimaryKey {
			primary = append(primary, column.Name)
		}
	}
	if conflictTargetMatches(target, primary) {
		return
	}
	indexed, ok := sql.GetUnderlyingTable(rt.Table).(sql.IndexAddressableTable)
	if ok {
		indexes, err := indexed.GetIndexes(b.ctx)
		if err != nil {
			b.handleErr(err)
		}
		for _, index := range indexes {
			if partial, ok := index.(sql.PartialIndex); ok && partial.Predicate() != "" {
				continue
			}
			if index.IsUnique() && conflictTargetMatches(target, index.Expressions()) {
				return
			}
		}
	}
	b.handleErr(sql.ErrInsertConflictTarget.New())
}

// conflictTargetMatches reports whether target names the same columns as the indexed expressions.
func conflictTargetMatches(target, expressions []string) bool {
	if len(target) == 0 || len(target) != len(expressions) {
		return false
	}
	wanted := make(map[string]struct{}, len(target))
	for _, column := range target {
		wanted[strings.ToLower(column)] = struct{}{}
	}
	for _, expression := range expressions {
		parts := strings.Split(expression, ".")
		column := strings.Trim(parts[len(parts)-1], "`\"")
		if _, ok := wanted[strings.ToLower(column)]; !ok {
			return false
		}
	}
	return true
}

func (b *Builder) insertRowsToNode(inScope *scope, ir ast.InsertRows, columnNames []string, tableName string, destSchema sql.Schema) (outScope *scope, literalOnly bool) {
	switch v := ir.(type) {
	case ast.SelectStatement:
		outScope = b.buildSelectStmt(inScope, v)
	case *ast.AliasedValues:
		outScope, literalOnly = b.buildInsertValues(inScope, v, columnNames, tableName, destSchema)
	default:
		err := sql.ErrUnsupportedSyntax.New(ast.String(ir))
		b.handleErr(err)
	}
	return
}

func (b *Builder) buildInsertValues(inScope *scope, v *ast.AliasedValues, columnNames []string, tableName string, destSchema sql.Schema) (outScope *scope, literalOnly bool) {
	columnDefaultValues := make([]*sql.ColumnDefaultValue, len(columnNames))

	for i, columnName := range columnNames {
		index := destSchema.IndexOfColName(columnName)
		if index == -1 {
			if !b.TriggerCtx().Call && len(b.TriggerCtx().UnresolvedTables) > 0 {
				continue
			}
			err := sql.ErrUnknownColumn.New(columnName, tableName)
			b.handleErr(err)
		}

		columnDefaultValues[i] = destSchema[index].Default
		if columnDefaultValues[i] == nil && destSchema[index].Generated != nil {
			columnDefaultValues[i] = destSchema[index].Generated
		}
	}

	if !v.As.IsEmpty() {
		if len(v.Columns) != 0 {
			for _, tuple := range v.Values {
				if len(v.Columns) != len(tuple) {
					err := sql.ErrColumnCountMismatch.New()
					b.handleErr(err)
				}
			}
		}
	}

	literalOnly = true
	exprTuples := make([][]sql.Expression, len(v.Values))
	for i, vt := range v.Values {
		// noExprs is an edge case where we fill VALUES with nil expressions
		noExprs := len(vt) == 0
		// triggerUnknownTable is an edge case where we ignored an unresolved
		// table error and do not have a schema for resolving defaults
		triggerUnknownTable := (len(columnNames) == 0 && len(vt) > 0) && (len(b.TriggerCtx().UnresolvedTables) > 0)

		if len(vt) != len(columnNames) && !triggerUnknownTable {
			err := sql.ErrInsertIntoMismatchValueCount.New()
			b.handleErr(err)
		}
		exprs := make([]sql.Expression, len(columnNames))
		exprTuples[i] = exprs
		for j := range columnNames {
			if noExprs || triggerUnknownTable {
				exprs[j] = expression.WrapExpression(columnDefaultValues[j])
				continue
			}
			e := vt[j]
			switch e := e.(type) {
			case *ast.Default:
				exprs[j] = expression.WrapExpression(columnDefaultValues[j])
				// explicit DEFAULT values need their column indexes assigned early, since we analyze the insert values in
				// isolation (no access to the destination schema)
				exprs[j] = transform.AssignColumnIndexes(b.ctx, exprs[j], reorderSchema(columnNames, destSchema))
			case *ast.SQLVal:
				// In the case of an unknown bindvar, give it a target type of the column it's targeting.
				// We only do this for simple bindvars in tuples, not expressions that contain bindvars.
				if b.shouldAssignBindvarType(e) {
					name := strings.TrimPrefix(string(e.Val), ":")
					bindVar := expression.NewBindVar(name)
					bindVar.Typ = reorderSchema(columnNames, destSchema)[j].Type
					exprs[j] = bindVar
				} else {
					exprs[j] = b.buildScalar(inScope, e)
				}
			case ast.InjectedExpr:
				if _, isLit := e.Expression.(*expression.Literal); !isLit {
					literalOnly = false
				}
				exprs[j] = b.buildScalar(inScope, e)
			default:
				literalOnly = false
				exprs[j] = b.buildScalar(inScope, e)
			}
		}
	}

	outScope = inScope.push()
	outScope.node = plan.NewValuesWithAlias(v.As.String(), inScope.insertColumnAliases, exprTuples)
	return
}

func (b *Builder) shouldAssignBindvarType(e *ast.SQLVal) bool {
	return e.Type == ast.ValArg && (b.bindCtx == nil || b.bindCtx.resolveOnly)
}

// reorderSchema returns the schemas columns in the order specified by names
func reorderSchema(names []string, schema sql.Schema) sql.Schema {
	newSch := make(sql.Schema, len(names))
	for i, name := range names {
		newSch[i] = schema[schema.IndexOfColName(name)]
	}
	return newSch
}

// assignmentExprsToUpdateExprs returns the update expressions for the
// assignments in |e|, bound to the columns of |tableSch|. Each explicit
// assignment becomes an [expression.SetField] that pairs its target column with
// its value, so every name and value in the result is resolved.
//
// Columns that must change but are not named, such as generated and ON
// UPDATE columns, are appended after the explicit assignments. The returned
// value records how many explicit assignments it holds.
func (b *Builder) assignmentExprsToUpdateExprs(inScope, destScope *scope, tableSch sql.Schema, e ast.AssignmentExprs) *sql.UpdateExprs {
	// Make sure the assignment expressions don't reference hidden system columns
	for _, expr := range e {
		if sql.IsHiddenSystemColumn(expr.Name.Name.String()) {
			b.handleErr(sql.ErrColumnNotFound.New(expr.Name.Name.String()))
		}
	}

	updateExprs := make([]sql.Expression, len(e))
	var startAggCnt int
	if inScope.groupBy != nil {
		startAggCnt = len(inScope.groupBy.aggs)
	}
	var startWinCnt int
	if inScope.windowFuncs != nil {
		startWinCnt = len(inScope.windowFuncs)
	}

	for i, assignment := range e {
		colName := b.buildScalar(destScope, assignment.Name)

		var innerExpr sql.Expression
		if gf, ok := colName.(*expression.GetField); ok {
			colIdx := tableSch.IndexOf(gf.Name(), gf.Table())
			// TODO: during trigger parsing the table in the node is unresolved, so we need this additional bounds check
			//  This means that trigger execution will be able to update generated columns

			// Bare DEFAULT (no column name of its own, e.g. "SET col = DEFAULT") means "use this
			// column's own default/generated expression"; buildScalar has no way to resolve that
			// without knowing which column it's being assigned to, so it's resolved below instead
			// of being passed through buildScalar. DEFAULT(other_col) is a normal, self-contained
			// expression and is built normally.
			astDefault, isDefaultExpr := assignment.Expr.(*ast.Default)
			isDefaultExpr = isDefaultExpr && astDefault.ColName == ""

			if isDefaultExpr {
				if colIdx >= 0 {
					// For generated columns, use the generated expression as the default
					if tableSch[colIdx].Generated != nil {
						innerExpr = expression.WrapExpression(tableSch[colIdx].Generated)
					} else {
						var err error
						innerExpr, err = expression.Default(tableSch[colIdx])
						if err != nil {
							b.handleErr(err)
						}
					}
				}
			} else {
				if colIdx >= 0 && tableSch[colIdx].Generated != nil {
					tableName := tableSch[colIdx].Source
					// Source in an aliased target is the alias, so map to its
					// base table, keeping Source when no qualifier is found.
					if rt, ok := getResolvedTablesByName(b.ctx, destScope.node)[strings.ToLower(gf.Table())]; ok {
						tableName = rt.Name()
					}
					b.handleErr(sql.ErrGeneratedColumnValue.New(tableSch[colIdx].Name, tableName))
				}
				innerExpr = b.buildScalar(inScope, assignment.Expr)
			}
		} else {
			b.handleErr(sql.ErrColumnNotFound.New(assignment.Name.Name.String()))
		}

		// In the case of an unknown bindvar, give it a target type of the column it's targeting.
		// We only do this for simple bindvars in tuples, not expressions that contain bindvars.
		if innerSqlVal, ok := assignment.Expr.(*ast.SQLVal); ok && b.shouldAssignBindvarType(innerSqlVal) {
			if typ, ok := hasColumnType(b.ctx, colName); ok {
				rightBindVar := innerExpr.(*expression.BindVar)
				rightBindVar.Typ = typ
				innerExpr = rightBindVar
			}
		}

		updateExprs[i] = expression.NewSetField(colName, innerExpr)
		if inScope.groupBy != nil {
			if len(inScope.groupBy.aggs) > startAggCnt {
				err := sql.ErrAggregationUnsupported.New(updateExprs[i])
				b.handleErr(err)
			}
		}
		if inScope.windowFuncs != nil {
			if len(inScope.windowFuncs) > startWinCnt {
				err := sql.ErrWindowUnsupported.New(updateExprs[i])
				b.handleErr(err)
			}
		}
	}

	return sql.NewUpdateExprs(b.addDependentUpdateExprs(destScope, tableSch, updateExprs), len(e))
}

// addDependentUpdateExprs adds update expressions for any generated columns and ON UPDATE expressions since their
// values still need to be updated despite not being part of an explicit update expression
func (b *Builder) addDependentUpdateExprs(inScope *scope, schema sql.Schema, updateExprs []sql.Expression) []sql.Expression {
	if len(schema) > 0 {
		for _, col := range schema {
			var generated *sql.ColumnDefaultValue
			if col.Generated != nil {
				generated = b.resolveColumnDefaultExpression(inScope, col, col.Generated)
			} else if col.OnUpdate != nil {
				// don't add if column is already being updated
				if !isColumnUpdated(col, updateExprs) {
					generated = b.resolveColumnDefaultExpression(inScope, col, col.OnUpdate)
				}
			}
			if generated != nil {
				colExpr := b.buildColumnExpr(inScope, col.Name, col.Source, col.DatabaseSource)
				updateExprs = append(updateExprs, expression.NewSetField(colExpr, transform.AssignColumnIndexes(b.ctx, generated, schema)))
			}
		}
	}
	return updateExprs
}

func isColumnUpdated(col *sql.Column, updateExprs []sql.Expression) bool {
	for _, expr := range updateExprs {
		sf, ok := expr.(*expression.SetField)
		if !ok {
			continue
		}
		gf, ok := sf.LeftChild.(*expression.GetField)
		if !ok {
			continue
		}
		if strings.EqualFold(gf.Name(), col.Name) {
			return true
		}
	}
	return false
}

func (b *Builder) buildDelete(inScope *scope, d *ast.Delete) (outScope *scope) {
	// TODO: this shouldn't be called during ComPrepare or `PREPARE ... FROM ...` statements, but currently it is.
	//   The end result is that the ComDelete counter is incremented during prepare statements, which is incorrect.
	sql.IncrementStatusVariable(b.ctx, "Com_delete", 1)
	b.qFlags.Set(sql.QFlagDelete)

	// A DELETE that names its targets reads every table in its FROM, even when there is only one.
	outScope = b.buildDMLSources(inScope, d.TableExprs, len(d.Targets) > 0, ast.AuthType_DELETE)

	// Capture the table node for simple DELETEs before buildWhere wraps it
	var targets []sql.Node
	var hasExplicitTargets bool
	if len(d.Targets) == 0 {
		targets = []sql.Node{outScope.node}
	}

	b.buildWhere(outScope, d.Where)
	orderByScope := b.analyzeOrderBy(outScope, outScope, d.OrderBy)
	b.buildOrderBy(outScope, orderByScope)
	b.buildLimitAndOffset(outScope, outScope, d.Limit, false)

	if len(d.Targets) > 0 {
		hasExplicitTargets = true
		targets = make([]sql.Node, len(d.Targets))
		sources := plan.GetTableSourcesById(outScope.node)
		unresolved := unresolvedSources(outScope.node)
		for i, tableName := range d.Targets {
			tabName := tableName.Name.String()
			var target sql.Node
			for _, source := range unresolved {
				if strings.EqualFold(source.name, tabName) {
					b.checkUnresolvedWritePrivilege(source.table, ast.AuthType_DELETE)
					target = source.node
				}
			}
			if id, ok := outScope.tables[strings.ToLower(tabName)]; ok && (target == nil || sources[id] != nil) {
				// Find the target by id, since an alias can reuse the name of another table in the join.
				target = sources[id]
				rt, ok := baseTableOfSource(target)
				if !ok {
					b.handleErr(sql.ErrNonUpdatableTable.New(tabName, "DELETE"))
				}
				if rt != nil {
					b.checkWritePrivilege(rt, ast.AuthType_DELETE)
				}
			} else if target == nil {
				tableScope, ok := b.buildResolvedTableForTablename(inScope, tableName, nil)
				if !ok {
					b.handleErr(sql.ErrTableNotFound.New(tabName))
				}
				target = tableScope.node
			}
			targets[i] = target
		}
	}

	del := plan.NewDeleteFrom(outScope.node, targets, hasExplicitTargets)
	del.RefsSingleRel = !outScope.refsSubquery
	del.IsProcNested = b.ProcCtx().DbName != ""
	outScope.node = del

	if len(d.Returning) > 0 {
		del.Returning = b.analyzeSelectList(outScope, outScope, d.Returning)
	}

	return
}

// buildUpdate builds a Update node from |u|. If the update joins tables, the returned Update node's
// children will have a JoinNode, which will later be replaced by an UpdateJoin node during analysis. We
// don't create the UpdateJoin node here, because some query plans, such as IN SUBQUERY nodes, require
// analyzer processing that converts the subquery into a join, and then requires the same logic to
// create an UpdateJoin node under the original Update node.
func (b *Builder) buildUpdate(inScope *scope, u *ast.Update) (outScope *scope) {
	// TODO: this shouldn't be called during ComPrepare or `PREPARE ... FROM ...` statements, but currently it is.
	//   The end result is that the ComDelete counter is incremented during prepare statements, which is incorrect.
	sql.IncrementStatusVariable(b.ctx, "Com_update", 1)
	b.qFlags.Set(sql.QFlagUpdate)

	outScope = b.buildDMLSources(inScope, u.TableExprs, !isSingleTable(u.TableExprs), ast.AuthType_UPDATE)

	_, foundJoin := outScope.node.(*plan.JoinNode)

	// default expressions only resolve to target table
	updateExprs := b.assignmentExprsToUpdateExprs(outScope, outScope, b.resolveWriteDefaults(outScope, outScope.node.Schema(b.ctx)), u.Exprs)

	b.buildWhere(outScope, u.Where)

	orderByScope := b.analyzeOrderBy(outScope, b.newScope(), u.OrderBy)

	b.buildOrderBy(outScope, orderByScope)
	b.buildLimitAndOffset(outScope, outScope, u.Limit, false)

	// TODO comments
	// If the top level node can store comments and one was provided, store it.
	//if cn, ok := node.(sql.CommentedNode); ok && len(u.Comments) > 0 {
	//	node = cn.WithComment(string(u.Comments[0]))
	//}

	ignore := u.Ignore != ""
	update := plan.NewUpdate(b.ctx, outScope.node, ignore, updateExprs)

	update.IsJoin = foundJoin
	update.HasSingleRel = !outScope.refsSubquery
	update.IsProcNested = b.ProcCtx().DbName != ""

	tablesToUpdate := b.resolveUpdateTargets(update.Child, outScope.node)
	b.checkUnresolvedUpdateTargets(u.Exprs, outScope.node)

	var checks []*sql.CheckConstraint
	if hasJoinNode(b.ctx, outScope.node) {
		for _, target := range tablesToUpdate {
			rt := target.table
			// Check expressions are resolved against the name the join uses for the table, which may be an alias.
			tableScope := inScope.push()
			for _, c := range rt.Schema(b.ctx) {
				tableScope.addColumn(scopeColumn{
					db:       rt.SqlDatabase.Name(),
					table:    target.name,
					tableId:  tableScope.tables[target.name],
					col:      strings.ToLower(c.Name),
					typ:      c.Type,
					nullable: c.Nullable,
				})
			}
			checks = append(checks, b.loadChecksFromTable(tableScope, rt.Table)...)
		}
	} else {
		transform.InspectWithOpaque(b.ctx, update, func(ctx *sql.Context, n sql.Node) bool {
			// todo maybe this should be later stage
			if rt, ok := n.(*plan.ResolvedTable); ok {
				checks = append(checks, b.loadChecksFromTable(outScope, rt.Table)...)
			}
			return true
		})
	}

	if len(u.Returning) > 0 {
		update.Returning = b.analyzeSelectList(outScope, outScope, u.Returning)
	}

	outScope.node = update.WithChecks(checks)
	return
}

// hasJoinNode returns true if |node| or any child is a JoinNode.
func hasJoinNode(ctx *sql.Context, node sql.Node) bool {
	updateJoinFound := false
	transform.InspectWithOpaque(ctx, node, func(ctx *sql.Context, n sql.Node) bool {
		if _, ok := n.(*plan.JoinNode); ok {
			updateJoinFound = true
		}
		return !updateJoinFound
	})
	return updateJoinFound
}

// updateTarget is a base table that an UPDATE writes, along with the name, possibly an alias, that the UPDATE uses for it.
type updateTarget struct {
	name  string
	table *plan.ResolvedTable
}

// resolveUpdateTargets returns the base table that each SET target of |update| writes, and checks the UPDATE privilege
// on it. Each target must be a base table among the sources of |from|; derived tables, CTEs and views are not updatable.
func (b *Builder) resolveUpdateTargets(update sql.Node, from sql.Node) []updateTarget {
	sources := plan.GetTableSourcesById(from)
	var targets []updateTarget
	for name, id := range plan.GetUpdateTargetIds(b.ctx, update) {
		source, ok := sources[id]
		if !ok && !b.TriggerCtx().Call && len(b.TriggerCtx().UnresolvedTables) > 0 {
			// A trigger definition may update a table that does not exist yet. checkUnresolvedUpdateTargets checks these.
			continue
		}
		rt, ok := baseTableOfSource(source)
		if !ok {
			b.handleErr(sql.ErrNonUpdatableTable.New(name, "UPDATE"))
		}
		if rt == nil {
			continue
		}
		b.checkWritePrivilege(rt, ast.AuthType_UPDATE)
		targets = append(targets, updateTarget{name: name, table: rt})
	}
	return targets
}

// baseTableOfSource returns the base table that the table source |n| names, and whether |n| names a base table. The
// table is nil if |n| is a table that a trigger definition has not resolved.
func baseTableOfSource(n sql.Node) (*plan.ResolvedTable, bool) {
	if ta, ok := n.(*plan.TableAlias); ok {
		n = ta.Child
	}
	switch n := n.(type) {
	case *plan.ResolvedTable:
		return n, !plan.IsDualTable(n)
	case *plan.UnresolvedTable:
		return nil, true
	default:
		return nil, false
	}
}

// unresolvedSource is a table source that a trigger definition has not resolved, along with the name, possibly an alias,
// that the statement uses for it.
type unresolvedSource struct {
	name  string
	node  sql.Node
	table *plan.UnresolvedTable
}

// unresolvedSources returns the table sources of |from| that a trigger definition has not resolved. Like
// plan.GetTableSourcesById, it does not look inside derived tables.
func unresolvedSources(from sql.Node) []unresolvedSource {
	var ret []unresolvedSource
	transform.Inspect(from, func(n sql.Node) bool {
		switch n := n.(type) {
		case *plan.UnresolvedTable:
			ret = append(ret, unresolvedSource{name: n.Name(), node: n, table: n})
			return false
		case *plan.TableAlias:
			if ut, ok := n.Child.(*plan.UnresolvedTable); ok {
				ret = append(ret, unresolvedSource{name: n.Name(), node: n, table: ut})
			}
			return false
		case plan.TableIdNode:
			return false
		}
		return true
	})
	return ret
}

// checkUnresolvedUpdateTargets checks the UPDATE privilege on the unresolved sources of |from| that |exprs| may write.
// The columns of an unresolved table are unknown, so an assignment to an unqualified column may write any of them.
func (b *Builder) checkUnresolvedUpdateTargets(exprs ast.AssignmentExprs, from sql.Node) {
	for _, source := range unresolvedSources(from) {
		for _, expr := range exprs {
			qualifier := expr.Name.Qualifier.Name.String()
			if qualifier == "" || strings.EqualFold(qualifier, source.name) {
				b.checkUnresolvedWritePrivilege(source.table, ast.AuthType_UPDATE)
				break
			}
		}
	}
}

// buildDMLSources builds the FROM of an UPDATE or DELETE whose auth type is |authType|. When the statement is
// |multiTable|, the tables named are only checked for SELECT, since they may only be read; the caller checks
// |authType| on each table it writes with checkWritePrivilege.
func (b *Builder) buildDMLSources(inScope *scope, te ast.TableExprs, multiTable bool, authType string) *scope {
	_, checksResolvedTables := b.cat.AuthorizationHandler().(sql.ResolvedTableAuthorizationHandler)
	if multiTable && !checksResolvedTables {
		prev := b.readSourceAuthType
		b.readSourceAuthType = authType
		defer func() { b.readSourceAuthType = prev }()
	}
	return b.buildFrom(inScope, te)
}

// isSingleTable returns whether |te| names exactly one table.
func isSingleTable(te ast.TableExprs) bool {
	if len(te) != 1 {
		return false
	}
	at, ok := te[0].(*ast.AliasedTableExpr)
	if !ok {
		return false
	}
	_, ok = at.Expr.(ast.TableName)
	return ok
}

// checkWritePrivilege checks the |authType| privilege, UPDATE or DELETE, on |rt|, a table that an UPDATE or DELETE
// writes. This checks the table that is written rather than the name that resolved to it.
func (b *Builder) checkWritePrivilege(rt *plan.ResolvedTable, authType string) {
	b.checkWritePrivilegeByName(rt.SqlDatabase, rt.Name(), authType)
}

// checkUnresolvedWritePrivilege checks the |authType| privilege, UPDATE or DELETE, on |ut|, a table that does not exist
// when a trigger that writes it is defined. Privileges aren't checked when a trigger fires, so they are checked here.
func (b *Builder) checkUnresolvedWritePrivilege(ut *plan.UnresolvedTable, authType string) {
	db, err := b.cat.Database(b.ctx, ut.Database().Name())
	if err != nil {
		b.handleErr(err)
	}
	b.checkWritePrivilegeByName(db, ut.Name(), authType)
}

// checkWritePrivilegeByName checks the |authType| privilege, UPDATE or DELETE, on the table named |table| in |db|.
func (b *Builder) checkWritePrivilegeByName(db sql.Database, table string, authType string) {
	if !b.authEnabled {
		return
	}
	// A ResolvedTableAuthorizationHandler uses its own target names, which include a schema, and it checks each table
	// source as it is resolved.
	if _, ok := b.cat.AuthorizationHandler().(sql.ResolvedTableAuthorizationHandler); ok {
		return
	}
	auth := ast.AuthInformation{
		AuthType:    authType,
		TargetType:  ast.AuthTargetType_SingleTableIdentifier,
		TargetNames: []string{plan.CheckPrivilegeNameForDatabase(db), table},
	}
	if err := b.cat.AuthorizationHandler().HandleAuth(b.ctx, b.authQueryState, auth); err != nil {
		b.handleErr(err)
	}
}

// getTablesByName takes a node and returns all found resolved tables in a map.
func getResolvedTablesByName(ctx *sql.Context, node sql.Node) map[string]*plan.ResolvedTable {
	ret := make(map[string]*plan.ResolvedTable)

	transform.InspectWithOpaque(ctx, node, func(ctx *sql.Context, node sql.Node) bool {
		switch n := node.(type) {
		case *plan.ResolvedTable:
			ret[strings.ToLower(n.Table.Name())] = n
		case *plan.IndexedTableAccess:
			rt, ok := n.TableNode.(*plan.ResolvedTable)
			if ok {
				ret[strings.ToLower(rt.Name())] = rt
			}
		case *plan.TableAlias:
			rt := getResolvedTable(ctx, n)
			if rt != nil {
				ret[strings.ToLower(n.Name())] = rt
			}
		default:
		}
		return true
	})

	return ret
}

// Finds first TableNode node that is a descendant of the node given
func getResolvedTable(ctx *sql.Context, node sql.Node) *plan.ResolvedTable {
	var table *plan.ResolvedTable
	transform.InspectWithOpaque(ctx, node, func(ctx *sql.Context, node sql.Node) bool {
		// plan.InspectWithOpaque will get called on all children of a node even if one of the children's calls returns false. We
		// only want the first TableNode match.
		if table != nil {
			return false
		}

		switch n := node.(type) {
		case *plan.ResolvedTable:
			if !plan.IsDualTable(n) {
				table = n
				return false
			}
		case *plan.IndexedTableAccess:
			rt, ok := n.TableNode.(*plan.ResolvedTable)
			if ok {
				table = rt
				return false
			}
		}
		return true
	})
	return table
}

// checkFilePrivilege requires the global FILE privilege, which guards every statement that reads or writes files on
// the server host.
func (b *Builder) checkFilePrivilege() {
	auth := ast.AuthInformation{AuthType: ast.AuthType_FILE, TargetType: ast.AuthTargetType_Global}
	if err := b.cat.AuthorizationHandler().HandleAuth(b.ctx, b.authQueryState, auth); err != nil && b.authEnabled {
		b.handleErr(err)
	}
}

func (b *Builder) buildInto(inScope *scope, into *ast.Into) {
	if into.Dumpfile != "" || into.Outfile != "" {
		b.checkFilePrivilege()
	}

	if into.Dumpfile != "" {
		inScope.node = plan.NewInto(inScope.node, nil, "", into.Dumpfile)
		return
	}

	if into.Outfile != "" {
		intoNode := plan.NewInto(inScope.node, nil, into.Outfile, "")

		if into.Charset != "" {
			// TODO: deal with charset; error for now
			intoNode.Charset = into.Charset
			b.handleErr(sql.ErrUnsupportedFeature.New("CHARSET in INTO OUTFILE"))
		}

		if into.Fields != nil {
			if into.Fields.TerminatedBy != nil && len(into.Fields.TerminatedBy.Val) != 0 {
				intoNode.FieldsTerminatedBy = string(into.Fields.TerminatedBy.Val)
			}
			if into.Fields.EnclosedBy != nil {
				intoNode.FieldsEnclosedBy = string(into.Fields.EnclosedBy.Delim.Val)
				if len(intoNode.FieldsEnclosedBy) > 1 {
					b.handleErr(sql.ErrUnexpectedSeparator.New())
				}
				if into.Fields.EnclosedBy.Optionally {
					intoNode.FieldsEnclosedByOpt = true
				}
			}
			if into.Fields.EscapedBy != nil {
				intoNode.FieldsEscapedBy = string(into.Fields.EscapedBy.Val)
				if len(intoNode.FieldsEscapedBy) > 1 {
					b.handleErr(sql.ErrUnexpectedSeparator.New())
				}
			}
		}

		if into.Lines != nil {
			if into.Lines.StartingBy != nil {
				intoNode.LinesStartingBy = string(into.Lines.StartingBy.Val)
			}
			if into.Lines.TerminatedBy != nil {
				intoNode.LinesTerminatedBy = string(into.Lines.TerminatedBy.Val)
			}
		}

		inScope.node = intoNode
		return
	}

	vars := make([]sql.Expression, len(into.Variables))
	for i, val := range into.Variables {
		if strings.HasPrefix(val.String(), "@") {
			vars[i] = expression.NewUserVar(strings.TrimPrefix(val.String(), "@"))
		} else {
			if inScope.proc == nil {
				err := sql.ErrUndeclaredVariable.New(val.String())
				b.handleErr(err)
			}
			col, ok := inScope.proc.GetVar(val.String())
			if !ok {
				err := sql.ErrExternalProcedureMissingContextParam.New(val.String())
				b.handleErr(err)
			}
			vars[i] = col.scalarGf()
		}
	}
	inScope.node = plan.NewInto(inScope.node, vars, "", "")
}

func (b *Builder) loadChecksFromTable(inScope *scope, table sql.Table) []*sql.CheckConstraint {
	var loadedChecks []*sql.CheckConstraint
	if checkTable, ok := sql.GetUnderlyingTable(table).(sql.CheckTable); ok {
		checks, err := checkTable.GetChecks(b.ctx)
		if err != nil {
			b.handleErr(err)
		}
		for _, ch := range checks {
			constraint := b.buildCheckConstraint(inScope, &ch)
			loadedChecks = append(loadedChecks, constraint)
		}
	}
	return loadedChecks
}

func (b *Builder) buildCheckConstraint(inScope *scope, check *sql.CheckDefinition) *sql.CheckConstraint {
	parsed, err := b.parser.ParseSimple(fmt.Sprintf("select %s", check.CheckExpression))
	if err != nil {
		b.handleErr(err)
	}

	selectStmt, ok := parsed.(*ast.Select)
	if !ok || len(selectStmt.SelectExprs) != 1 {
		err := sql.ErrInvalidCheckConstraint.New(check.CheckExpression)
		b.handleErr(err)
	}

	expr := selectStmt.SelectExprs[0]
	ae, ok := expr.(*ast.AliasedExpr)
	if !ok {
		err := sql.ErrInvalidCheckConstraint.New(check.CheckExpression)
		b.handleErr(err)
	}

	c := b.buildScalar(inScope, ae.Expr)

	return &sql.CheckConstraint{
		Name:       check.Name,
		Expr:       c,
		Enforced:   check.Enforced,
		IsNotValid: check.IsNotValid,
	}
}
