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
	"fmt"
	"slices"
	"strings"

	"github.com/dolthub/vitess/go/vt/sqlparser"

	"github.com/dolthub/go-mysql-server/sql"
	"github.com/dolthub/go-mysql-server/sql/expression"
	"github.com/dolthub/go-mysql-server/sql/plan"
	"github.com/dolthub/go-mysql-server/sql/planbuilder"
	"github.com/dolthub/go-mysql-server/sql/transform"
)

// maxTriggerNameLength is the maximum length for the name of a trigger. Note that MySQL applies a limit of 64 characters,
// but we allow 96 characters to avoid breaking customers who were relying on the previous behavior where we didn't
// check the length.
const maxTriggerNameLength = 96

// validateCreateTrigger handles CreateTrigger nodes, resolving references to "old" and "new" table references in
// the trigger body. Also validates that these old and new references are being used appropriately -- they are only
// valid for certain kinds of triggers and certain statements.
func validateCreateTrigger(ctx *sql.Context, a *Analyzer, node sql.Node, scope *plan.Scope, sel RuleSelector, qFlags *sql.QueryFlags) (sql.Node, transform.TreeIdentity, error) {
	ct, ok := node.(*plan.CreateTrigger)
	if !ok {
		return node, transform.SameTree, nil
	}

	if len(ct.TriggerName) > maxTriggerNameLength {
		return node, transform.SameTree, sql.ErrIdentifierIsTooLong.New(ct.TriggerName)
	}

	// As in MySQL, a trigger body can't contain a statement that may not run as part of another statement, even one
	// that never runs. Existing triggers that do still load; the statement fails if it runs.
	var err error
	transform.InspectWithOpaque(ctx, ct.Body, func(ctx *sql.Context, n sql.Node) bool {
		if d, ok := n.(*plan.DisallowedStatement); ok {
			err = d.Err
		}
		return err == nil
	})
	if err != nil {
		return nil, transform.SameTree, err
	}

	// We just want to verify that the trigger is correctly defined before creating it. If it is, we replace the
	// UnresolvedColumn expressions with placeholder expressions that say they are Resolved().
	// TODO: this might work badly for databases with tables named new and old. Needs tests.
	transform.InspectExpressions(ctx, ct.Body, func(ctx *sql.Context, e sql.Expression) bool {
		switch e := e.(type) {
		case *expression.UnresolvedColumn:
			if strings.ToLower(e.Table()) == "new" {
				if ct.TriggerEvent == sqlparser.DeleteStr {
					err = sql.ErrInvalidUseOfOldNew.New("new", ct.TriggerEvent)
				}
			}
			if strings.ToLower(e.Table()) == "old" {
				if ct.TriggerEvent == sqlparser.InsertStr {
					err = sql.ErrInvalidUseOfOldNew.New("old", ct.TriggerEvent)
				}
			}
		}
		return true
	})

	if err != nil {
		return nil, transform.SameTree, err
	}

	// Check to see if the plan sets a value for "old" rows, or if an AFTER trigger assigns to NEW. Both are illegal.
	transform.InspectExpressionsWithNode(ctx, ct.Body, func(ctx *sql.Context, n sql.Node, e sql.Expression) bool {
		if _, ok := n.(*plan.Set); !ok {
			return true
		}

		switch e := e.(type) {
		case *expression.SetField:
			switch left := e.LeftChild.(type) {
			case column:
				if strings.ToLower(left.Table()) == "old" {
					err = sql.ErrInvalidUpdateOfOldRow.New()
				}
				if ct.TriggerTime == sqlparser.AfterStr && strings.ToLower(left.Table()) == "new" {
					err = sql.ErrInvalidUpdateInAfterTrigger.New()
				}
			}
		}

		return true
	})

	if err == nil {
		err = validateTriggerCallAssignments(ctx, ct, ct.Body)
	}
	if err != nil {
		return nil, transform.SameTree, err
	}

	trigTable := getResolvedTable(ctx, ct.Table)
	sch := trigTable.Schema(ctx)
	colsList := make(map[string]struct{})
	for _, c := range sch {
		colsList[c.Name] = struct{}{}
	}

	// Check to see if the columns with "new" and "old" table reference are valid columns from the trigger table.
	transform.InspectExpressions(ctx, ct.Body, func(ctx *sql.Context, e sql.Expression) bool {
		switch e := e.(type) {
		case *expression.UnresolvedColumn:
			if strings.ToLower(e.Table()) == "old" || strings.ToLower(e.Table()) == "new" {
				if _, ok := colsList[e.Name()]; !ok {
					err = sql.ErrUnknownColumn.New(e.Name(), e.Table())
				}
			}
		}
		return true
	})

	if err != nil {
		return nil, transform.SameTree, err
	}
	return node, transform.NewTree, nil
}

// validateTriggerCallAssignments enforces the same OLD and NEW assignment
// restrictions for procedure output arguments as for SET statements.
func validateTriggerCallAssignments(ctx *sql.Context, trigger *plan.CreateTrigger, body sql.Node) error {
	var err error
	transform.InspectWithOpaque(ctx, body, func(ctx *sql.Context, n sql.Node) bool {
		call, ok := n.(*plan.Call)
		if !ok || call.Procedure == nil || len(call.Params) != len(call.Procedure.Params) {
			return true
		}
		for i, param := range call.Procedure.Params {
			if param.Direction == plan.ProcedureParamDirection_In {
				continue
			}
			if col, ok := call.Params[i].(column); ok {
				if strings.EqualFold(col.Table(), "old") {
					err = sql.ErrInvalidUpdateOfOldRow.New()
				} else if trigger.TriggerTime == sqlparser.AfterStr && strings.EqualFold(col.Table(), "new") {
					err = sql.ErrInvalidUpdateInAfterTrigger.New()
				}
			}
		}
		return err == nil
	})
	return err
}

func applyTriggers(ctx *sql.Context, a *Analyzer, n sql.Node, scope *plan.Scope, sel RuleSelector, qFlags *sql.QueryFlags) (sql.Node, transform.TreeIdentity, error) {
	if !qFlags.DmlIsSet() {
		return n, transform.SameTree, nil
	}

	// Skip this step for CreateTrigger statements
	if _, ok := n.(*plan.CreateTrigger); ok {
		return n, transform.SameTree, nil
	}

	switch n := n.(type) {
	case *plan.TriggerBeginEndBlock, *plan.BeginEndBlock, *plan.Block:
		// Apply triggers to individual statements inside of blocks
		newChildren := make([]sql.Node, len(n.Children()))
		allSame := transform.SameTree
		for i, c := range n.Children() {
			nc, same, err := applyTriggers(ctx, a, c, scope, sel, qFlags)
			if err != nil {
				return nil, transform.SameTree, err
			}
			allSame = allSame && same
			newChildren[i] = nc
		}
		if allSame {
			return n, transform.SameTree, nil
		}
		newNode, err := n.WithChildren(ctx, newChildren...)
		if err != nil {
			return nil, transform.SameTree, err
		}
		return newNode, transform.NewTree, nil
	}

	var affectedTables []string
	var triggerEvent plan.TriggerEvent
	var onDuplicateUpdate bool
	db := ctx.GetCurrentDatabase()
	transform.InspectWithOpaque(ctx, n, func(ctx *sql.Context, n sql.Node) bool {
		switch n := n.(type) {
		case *plan.InsertInto:
			affectedTables = append(affectedTables, getTableName(ctx, n))
			triggerEvent = plan.InsertTrigger
			onDuplicateUpdate = n.OnDup != nil
			if n.Database() != nil && n.Database().Name() != "" {
				db = n.Database().Name()
			}
		case *plan.Update:
			if n.IsJoin {
				if uj, ok := n.Child.(*plan.UpdateJoin); ok {
					updateTargets := uj.UpdateTargets
					for _, updateTarget := range updateTargets {
						affectedTables = append(affectedTables, getTableName(ctx, updateTarget))
					}
				}
			} else {
				affectedTables = append(affectedTables, getTableName(ctx, n))
			}
			triggerEvent = plan.UpdateTrigger
			if n.Database() != "" {
				db = n.Database()
			}
		case *plan.DeleteFrom:
			for _, target := range n.GetDeleteTargets() {
				affectedTables = append(affectedTables, getTableName(ctx, target))
			}
			triggerEvent = plan.DeleteTrigger
			if n.Database() != "" {
				db = n.Database()
			}
		}
		return true
	})

	if len(affectedTables) == 0 {
		return n, transform.SameTree, nil
	}

	// TODO: database should be dependent on the table being inserted / updated, but we don't have that info available
	//  from the table object yet.
	database, err := a.Catalog.Database(ctx, db)
	if err != nil {
		return nil, transform.SameTree, err
	}

	var affectedTriggers []*plan.CreateTrigger
	if tdb, ok := database.(sql.TriggerDatabase); ok {
		triggers, err := tdb.GetTriggers(ctx)
		if err != nil {
			return nil, transform.SameTree, err
		}

		b := planbuilder.New(ctx, a.Catalog, nil)
		b.DisableAuth()

		// fires reports whether a trigger on one of the affected tables fires for this statement
		fires := func(event string) bool {
			return triggerEventsMatch(triggerEvent, event) || (onDuplicateUpdate && triggerEventsMatch(plan.UpdateTrigger, event))
		}
		for _, trigger := range triggers {
			var parsedTrigger sql.Node
			sqlMode := sql.NewSqlModeFromString(trigger.SqlMode)
			b.SetParserOptions(sqlMode.ParserOptions())
			// Building a trigger resolves its table, which costs far more than parsing it, so the triggers of other
			// tables and events are skipped on their parse trees. A trigger that doesn't parse might be on any table,
			// so it fails every statement that might fire a trigger of this database.
			table, event, isTrigger, err := b.TriggerTarget(trigger.CreateStatement)
			if err == nil && !isTrigger {
				err = sql.ErrTriggerCreateStatementInvalid.New(trigger.CreateStatement)
			}
			if err != nil {
				return nil, transform.SameTree, errorInTrigger(trigger, err)
			}
			if !stringContains(affectedTables, table) || !fires(event) {
				continue
			}
			// A trigger is bound in its own database, whatever the session's current database is.
			b.TriggerCtx().LoadOnly = true
			b.SetCurrentDatabase(database)
			parsedTrigger, _, _, _, err = b.Parse(trigger.CreateStatement, nil, false)
			b.Reset()
			if err != nil {
				return nil, transform.SameTree, errorInTrigger(trigger, err)
			}

			ct, ok := parsedTrigger.(*plan.CreateTrigger)
			if !ok {
				return nil, transform.SameTree, errorInTrigger(trigger, sql.ErrTriggerCreateStatementInvalid.New(trigger.CreateStatement))
			}

			var triggerTable string
			switch t := ct.Table.(type) {
			case *plan.ResolvedTable:
				triggerTable = t.Name()
			default:
			}
			if stringContains(affectedTables, triggerTable) && fires(ct.TriggerEvent) {
				// first pass does not parse the trigger body and is only so we know whether trigger is relevant
				b.SetParserOptions(sqlMode.ParserOptions())
				b.TriggerCtx().Call = true
				b.SetCurrentDatabase(database)
				// TODO: We only need to parse the body here since the other info from the create trigger statement have
				// already been parsed.
				parsedTrigger, _, _, _, err = b.Parse(trigger.CreateStatement, nil, false)
				b.Reset()
				if err != nil {
					return nil, transform.SameTree, errorInTrigger(trigger, err)
				}

				ct, ok := parsedTrigger.(*plan.CreateTrigger)
				if !ok {
					return nil, transform.SameTree, errorInTrigger(trigger, sql.ErrTriggerCreateStatementInvalid.New(trigger.CreateStatement))
				}

				transform.InspectWithOpaque(ctx, ct.Body, func(ctx *sql.Context, n sql.Node) bool {
					call, isCall := n.(*plan.Call)
					if !isCall {
						return true
					}
					if call.Procedure == nil {
						return true
					}
					if call.Procedure.ValidationError == nil {
						return true
					}
					err = call.Procedure.ValidationError
					return false
				})
				if err != nil {
					return nil, transform.SameTree, err
				}

				if block, ok := ct.Body.(*plan.BeginEndBlock); ok {
					ct.Body = plan.NewTriggerBeginEndBlock(block)
				}
				affectedTriggers = append(affectedTriggers, ct)
			}
		}
	}

	if len(affectedTriggers) == 0 {
		return n, transform.SameTree, nil
	}

	for _, trigger := range affectedTriggers {
		if trigger.TriggerOrder == nil {
			continue
		}
		ref := trigger.TriggerOrder.OtherTriggerName
		if !slices.ContainsFunc(affectedTriggers, func(t *plan.CreateTrigger) bool { return strings.EqualFold(t.TriggerName, ref) }) {
			return nil, transform.SameTree, sql.ErrReferencedTriggerDoesNotExist.New(ref)
		}
	}

	triggers := orderTriggersAndReverseAfter(affectedTriggers)
	originalNode := n
	same := transform.SameTree
	allSame := transform.SameTree
	for _, trigger := range triggers {
		err = validateNoCircularUpdates(ctx, trigger, originalNode, scope)
		if err != nil {
			return nil, transform.SameTree, err
		}

		n, same, err = applyTrigger(ctx, a, originalNode, n, scope, trigger, qFlags)
		if err != nil {
			return nil, transform.SameTree, err
		}
		allSame = same && allSame
	}

	return n, allSame, nil
}

// applyTrigger applies the trigger given to the node given, returning the resulting node
func applyTrigger(ctx *sql.Context, a *Analyzer, originalNode, n sql.Node, scope *plan.Scope, trigger *plan.CreateTrigger, qFlags *sql.QueryFlags) (sql.Node, transform.TreeIdentity, error) {
	qFlags.Set(sql.QFlagRelSubquery)

	triggerLogic, err := getTriggerLogic(ctx, a, originalNode, scope, trigger, qFlags)
	if err != nil {
		return nil, transform.SameTree, err
	}

	if err := validateTriggerCallAssignments(ctx, trigger, triggerLogic); err != nil {
		return nil, transform.SameTree, err
	}

	if _, ok := triggerLogic.(*plan.TriggerBeginEndBlock); ok {
		pRef := expression.NewProcedureReference()
		// assignProcParam transforms any ProcedureParams to reference the ProcedureReference
		assignProcParam := func(ctx *sql.Context, expr sql.Expression) (sql.Expression, transform.TreeIdentity, error) {
			switch e := expr.(type) {
			case *expression.ProcedureParam:
				return e.WithParamReference(pRef), transform.NewTree, nil
			default:
				return expr, transform.SameTree, nil
			}
		}
		// assignProcRef calls assignProcParam on all nodes that sql.Expressioner
		assignProcRef := func(ctx *sql.Context, node sql.Node) (sql.Node, transform.TreeIdentity, error) {
			switch n := node.(type) {
			case sql.Expressioner:
				newExprs, same, err := transform.Exprs(ctx, n.Expressions(), assignProcParam)
				if err != nil {
					return nil, transform.SameTree, err
				}
				if same {
					return node, transform.SameTree, nil
				}
				newNode, err := n.WithExpressions(ctx, newExprs...)
				if err != nil {
					return nil, transform.SameTree, err
				}
				return newNode, transform.NewTree, nil
			default:
				return node, transform.SameTree, nil
			}
		}
		assignProcs := func(ctx *sql.Context, node sql.Node) (sql.Node, transform.TreeIdentity, error) {
			switch n := node.(type) {
			case *plan.InsertInto:
				newSource, same, err := transform.NodeWithOpaque(ctx, n.Source, assignProcRef)
				if err != nil {
					return nil, transform.SameTree, err
				}
				if same {
					return node, transform.SameTree, nil
				}
				return n.WithSource(newSource), transform.NewTree, nil
			case expression.ProcedureReferencable:
				newParamRef := n.WithParamReference(pRef)
				newNode, _, err := transform.NodeWithOpaque(ctx, newParamRef, assignProcRef)
				if err != nil {
					return nil, transform.SameTree, err
				}
				return newNode, transform.NewTree, nil
			default:
				return assignProcRef(ctx, node)
			}
		}
		triggerLogic, _, err = transform.NodeWithOpaque(ctx, triggerLogic, assignProcs)
		if err != nil {
			return nil, transform.SameTree, err
		}
	}

	return applyTriggerLogic(ctx, n, trigger, triggerLogic, qFlags, nil)
}

// applyTriggerLogic places the analyzed trigger body around its write operation.
// Duplicate-key updates use the same Update wrapping as ordinary UPDATE queries.
func applyTriggerLogic(ctx *sql.Context, n sql.Node, trigger *plan.CreateTrigger, triggerLogic sql.Node, qFlags *sql.QueryFlags, targetSchema sql.Schema) (sql.Node, transform.TreeIdentity, error) {
	canApplyTriggerExecutor := func(ctx *sql.Context, c transform.Context) bool {
		// Don't double-apply trigger executors to the bodies of triggers. To avoid this, don't apply the trigger if the
		// parent is a trigger body. Having this as a selector function will also prevent walking the child nodes in the
		// trigger execution logic.
		if _, ok := c.Parent.(*plan.TriggerExecutor); ok {
			if c.ChildNum == 1 { // Right child is the trigger execution logic
				return false
			}
		}
		return true
	}
	return transform.NodeWithCtx(ctx, n, canApplyTriggerExecutor, func(ctx *sql.Context, c transform.Context) (sql.Node, transform.TreeIdentity, error) {
		switch n := c.Node.(type) {
		case *plan.InsertInto:
			qFlags.Set(sql.QFlagTrigger)
			if trigger.TriggerEvent == sqlparser.UpdateStr {
				nn := *n
				if source, ok := nn.OnDup.(*plan.OnDuplicateKeyUpdateSource); ok {
					update := &plan.Update{UnaryNode: plan.UnaryNode{Child: source}, Ignore: n.Ignore}
					nn.OnDup = update.WithChecks(n.Checks())
				}
				var err error
				nn.OnDup, _, err = applyTriggerLogic(ctx, nn.OnDup, trigger, triggerLogic, qFlags, n.Destination.Schema(ctx))
				if err != nil {
					return nil, transform.SameTree, err
				}
				return &nn, transform.NewTree, nil
			}
			if trigger.TriggerTime == sqlparser.BeforeStr {
				generated := generatedColumnExprs(ctx, n.Destination.Schema(ctx))
				triggerExecutor := plan.NewTriggerExecutor(withoutGeneratedColumns(n.Source), triggerLogic, plan.InsertTrigger, plan.TriggerTime(trigger.TriggerTime), sql.TriggerDefinition{
					Name:            trigger.TriggerName,
					CreateStatement: trigger.CreateTriggerString,
				}).WithGeneratedColumns(generated)
				return n.WithSource(triggerExecutor), transform.NewTree, nil
			} else {
				n.HasAfterTrigger = true
				return plan.NewTriggerExecutor(n, triggerLogic, plan.InsertTrigger, plan.TriggerTime(trigger.TriggerTime), sql.TriggerDefinition{
					Name:            trigger.TriggerName,
					CreateStatement: trigger.CreateTriggerString,
				}), transform.NewTree, nil
			}
		case *plan.Update:
			qFlags.Set(sql.QFlagTrigger)
			if trigger.TriggerTime == sqlparser.BeforeStr {
				generated := updateGeneratedColumnExprs(ctx, n, targetSchema, getTableName(ctx, trigger.Table))
				triggerExecutor := plan.NewTriggerExecutor(withoutGeneratedColumns(n.Child), triggerLogic, plan.UpdateTrigger, plan.TriggerTime(trigger.TriggerTime), sql.TriggerDefinition{
					Name:            trigger.TriggerName,
					CreateStatement: trigger.CreateTriggerString,
				}).WithGeneratedColumns(generated)
				node, err := n.WithChildren(ctx, triggerExecutor)
				return node, transform.NewTree, err
			} else {
				return plan.NewTriggerExecutor(n, triggerLogic, plan.UpdateTrigger, plan.TriggerTime(trigger.TriggerTime), sql.TriggerDefinition{
					Name:            trigger.TriggerName,
					CreateStatement: trigger.CreateTriggerString,
				}), transform.NewTree, nil
			}
		case *plan.DeleteFrom:
			// TODO: This should work correctly when there is only one table that
			//       has a trigger on it, but it won't work if a DELETE FROM JOIN
			//       is deleting from two tables that both have triggers. Seems
			//       like we need something like a MultipleTriggerExecutor node
			//       that could execute multiple triggers on the same row from its
			//       wrapped iterator. There is also an issue with running triggers
			//       because their field indexes assume the row they evaluate will
			//       only ever contain the columns from the single table the trigger
			//       is based on.
			if n.HasExplicitTargets() {
				return nil, transform.SameTree, fmt.Errorf("delete from with explicit target tables " +
					"does not support triggers; retry with single table deletes")
			}

			qFlags.Set(sql.QFlagTrigger)
			if trigger.TriggerTime == sqlparser.BeforeStr {
				triggerExecutor := plan.NewTriggerExecutor(n.Child, triggerLogic, plan.DeleteTrigger, plan.TriggerTime(trigger.TriggerTime), sql.TriggerDefinition{
					Name:            trigger.TriggerName,
					CreateStatement: trigger.CreateTriggerString,
				})
				node, err := n.WithChildren(ctx, triggerExecutor)
				return node, transform.NewTree, err
			} else {
				// TODO: add HasAfterTrigger flag for DeleteFrom node once DELETE...RETURNING has been implemented
				return plan.NewTriggerExecutor(n, triggerLogic, plan.DeleteTrigger, plan.TriggerTime(trigger.TriggerTime), sql.TriggerDefinition{
					Name:            trigger.TriggerName,
					CreateStatement: trigger.CreateTriggerString,
				}), transform.NewTree, nil
			}
		}

		return c.Node, transform.SameTree, nil
	})
}

// generatedColumnExprs returns the expressions of the generated columns of |schema|, whose generated expressions must
// be resolved, for plan.TriggerExecutor.GeneratedColumns: indexed by column position, with fields that index into a row
// of |schema|. It returns nil if |schema| has no generated columns.
func generatedColumnExprs(ctx *sql.Context, schema sql.Schema) []sql.Expression {
	var exprs []sql.Expression
	for i, col := range schema {
		if col.Generated == nil {
			continue
		}
		if exprs == nil {
			exprs = make([]sql.Expression, len(schema))
		}
		exprs[i] = transform.AssignColumnIndexes(ctx, col.Generated, schema)
	}
	return exprs
}

// withoutGeneratedColumns returns |n| without the generated columns it would compute again, if it is a BEFORE trigger
// executor. Like MySQL, generated columns are computed again once, after all BEFORE triggers ran, so only the outermost
// BEFORE trigger executor computes them, after its own trigger ran, and every BEFORE trigger sees the values computed
// before the triggers ran.
func withoutGeneratedColumns(n sql.Node) sql.Node {
	if executor, ok := n.(*plan.TriggerExecutor); ok && executor.TriggerTime == plan.BeforeTrigger && executor.GeneratedColumns != nil {
		return executor.WithGeneratedColumns(nil)
	}
	return n
}

// updateGeneratedColumnExprs returns the generated columns of the table that the single-table UPDATE |n| updates, for
// plan.TriggerExecutor.GeneratedColumns, or nil if there are none. When |n| already wraps a BEFORE trigger executor,
// its generated columns are returned, to be moved to the executor that wraps it. When |targetSchema| is non-nil (for
// ON DUPLICATE KEY UPDATE), its resolved generated columns are used directly; otherwise they are taken from the
// UPDATE's derived assignments.
func updateGeneratedColumnExprs(ctx *sql.Context, n *plan.Update, targetSchema sql.Schema, triggerTable string) []sql.Expression {
	if n.IsJoin {
		return updateJoinGeneratedColumnExprs(ctx, n, triggerTable)
	}
	if executor, ok := n.Child.(*plan.TriggerExecutor); ok && executor.TriggerTime == plan.BeforeTrigger {
		return executor.GeneratedColumns
	}
	if targetSchema != nil {
		return generatedColumnExprs(ctx, targetSchema)
	}
	source, ok := n.Child.(*plan.UpdateSource)
	if !ok || source.UpdateExprs == nil {
		return nil
	}
	table := getResolvedTable(ctx, source)
	if table == nil {
		return nil
	}
	tableSchema := table.Schema(ctx)
	schema := tableSchema.Copy()
	for _, col := range schema {
		col.Generated = nil
	}
	found := false
	for _, e := range source.UpdateExprs.DerivedUpdateExprs() {
		sf, ok := e.(*expression.SetField)
		if !ok {
			continue
		}
		gf, ok := sf.LeftChild.(*expression.GetField)
		if !ok {
			continue
		}
		idx := schema.IndexOfColName(gf.Name())
		if idx < 0 || tableSchema[idx].Generated == nil {
			continue
		}
		generated, ok := sf.RightChild.(*sql.ColumnDefaultValue)
		if !ok {
			continue
		}
		schema[idx].Generated = generated
		found = true
	}
	if !found {
		return nil
	}
	return generatedColumnExprs(ctx, schema)
}

// updateJoinGeneratedColumnExprs collects the generated columns of the triggered
// update targets, using positions in the full joined row.
func updateJoinGeneratedColumnExprs(ctx *sql.Context, n *plan.Update, triggerTable string) []sql.Expression {
	var exprs []sql.Expression
	child := n.Child
	for {
		executor, ok := child.(*plan.TriggerExecutor)
		if !ok {
			break
		}
		if exprs == nil && executor.GeneratedColumns != nil {
			exprs = slices.Clone(executor.GeneratedColumns)
		}
		child = executor.Left()
	}
	join, ok := child.(*plan.UpdateJoin)
	if !ok {
		return exprs
	}
	source, ok := join.Child.(*plan.UpdateSource)
	if !ok || source.UpdateExprs == nil {
		return exprs
	}
	schema := source.Child.Schema(ctx)
	for _, e := range source.UpdateExprs.DerivedUpdateExprs() {
		sf, ok := e.(*expression.SetField)
		if !ok {
			continue
		}
		gf, ok := sf.LeftChild.(*expression.GetField)
		if !ok {
			continue
		}
		target := join.UpdateTargets[strings.ToLower(gf.Table())]
		if target == nil || getTableName(ctx, target) != triggerTable {
			continue
		}
		idx := schema.IndexOf(gf.Name(), gf.Table())
		targetSchema := target.Schema(ctx)
		targetIdx := targetSchema.IndexOfColName(gf.Name())
		if idx < 0 || targetIdx < 0 || targetSchema[targetIdx].Generated == nil {
			continue
		}
		generated, ok := sf.RightChild.(*sql.ColumnDefaultValue)
		if !ok {
			continue
		}
		if exprs == nil {
			exprs = make([]sql.Expression, len(schema))
		}
		exprs[idx], _, _ = transform.Expr(ctx, generated, func(ctx *sql.Context, e sql.Expression) (sql.Expression, transform.TreeIdentity, error) {
			if field, ok := e.(*expression.GetField); ok {
				return field.WithIndex(schema.IndexOf(field.Name(), gf.Table())), transform.NewTree, nil
			}
			return e, transform.SameTree, nil
		})
	}
	return exprs
}

// getUpdateJoinSource looks for an UpdateJoin child in an Update node and get the UpdateSource and a map of table
// aliases
func getUpdateJoinSource(ctx *sql.Context, n sql.Node) (*plan.UpdateSource, map[string]string) {
	if updateNode, isUpdate := n.(*plan.Update); isUpdate {
		if updateJoin, isUpdateJoin := updateNode.Child.(*plan.UpdateJoin); isUpdateJoin {
			if updateSrc, isUpdateSrc := updateJoin.Child.(*plan.UpdateSource); isUpdateSrc {
				tableAliases := make(map[string]string)
				for alias, updateTarget := range updateJoin.UpdateTargets {
					tableAliases[alias] = getTableName(ctx, updateTarget)
				}
				return updateSrc, tableAliases
			}
		}
	}
	return nil, nil
}

// getTriggerLogic analyzes and returns the Node representing the trigger body for the trigger given, applied to the
// plan node given, which must be an insert, update, or delete.
func getTriggerLogic(ctx *sql.Context, a *Analyzer, n sql.Node, scope *plan.Scope, trigger *plan.CreateTrigger, qFlags *sql.QueryFlags) (sql.Node, error) {
	// For the reference to the row in the trigger table, we use the scope mechanism. This is a little strange because
	// scopes for subqueries work with the child schemas of a scope node, but we don't have such a node here. Instead we
	// fabricate one with the right properties (its child schema matches the table schema, with the right aliased name)
	var triggerLogic sql.Node
	var err error
	qFlags = nil

	switch trigger.TriggerEvent {
	case sqlparser.InsertStr:
		scopeNode := plan.NewProject(
			ctx,
			[]sql.Expression{expression.NewStar()},
			plan.NewTableAlias("new", trigger.Table),
		)
		s := (*plan.Scope)(nil).NewScope(scopeNode).WithMemos(scope.Memo(n).MemoNodes()).WithProcedureCache(scope.ProcedureCache())
		triggerLogic, _, err = a.analyzeWithSelector(ctx, trigger.Body, s, SelectAllBatches, DefaultRuleSelector, qFlags)
	case sqlparser.UpdateStr:
		var scopeNode *plan.Project
		if updateSrc, tableAliases := getUpdateJoinSource(ctx, n); updateSrc == nil {
			scopeNode = plan.NewProject(
				ctx,
				[]sql.Expression{expression.NewStar()},
				plan.NewCrossJoin(
					ctx,
					plan.NewTableAlias("old", trigger.Table),
					plan.NewTableAlias("new", trigger.Table),
				),
			)
		} else {
			updateSrcCols := updateSrc.Child.Schema(ctx)
			triggerTableName := getTableName(ctx, trigger.Table)
			maskedColNames := make([]string, len(updateSrcCols))
			for i, col := range updateSrcCols {
				// To avoid confusion when joined tables share a column name, we mask the column names from
				// non-triggered tables
				if col.Source == triggerTableName || tableAliases[col.Source] == triggerTableName {
					maskedColNames[i] = col.Name
				} else {
					maskedColNames[i] = ""
				}
			}
			// The scopeNode for an UpdateJoin should contain every column in the updateSource as new and old.
			scopeNode = plan.NewProject(
				ctx,
				[]sql.Expression{expression.NewStar()},
				plan.NewCrossJoin(
					ctx,
					plan.NewSubqueryAlias("old", "", updateSrc.Child).WithColumnNames(maskedColNames),
					plan.NewSubqueryAlias("new", "", updateSrc.Child).WithColumnNames(maskedColNames),
				),
			)
		}
		// Triggers are wrapped in prepend nodes, which means that the parent scope is included
		s := (*plan.Scope)(nil).NewScope(scopeNode).WithMemos(scope.Memo(n).MemoNodes()).WithProcedureCache(scope.ProcedureCache())
		triggerLogic, _, err = a.analyzeWithSelector(ctx, trigger.Body, s, SelectAllBatches, DefaultRuleSelector, qFlags)
	case sqlparser.DeleteStr:
		scopeNode := plan.NewProject(
			ctx,
			[]sql.Expression{expression.NewStar()},
			plan.NewTableAlias("old", trigger.Table),
		)
		// Triggers are wrapped in prepend nodes, which means that the parent scope is included
		s := scope.NewScope(scopeNode)
		triggerLogic, _, err = a.analyzeWithSelector(ctx, trigger.Body, s, SelectAllBatches, DefaultRuleSelector, qFlags)
	}

	return triggerLogic, err
}

// validateNoCircularUpdates returns an error if the trigger logic attempts to update the table that invoked it (or any
// table being updated in an outer scope of this analysis)
func validateNoCircularUpdates(ctx *sql.Context, trigger *plan.CreateTrigger, n sql.Node, scope *plan.Scope) error {
	var circularRef error
	transform.InspectWithOpaque(ctx, trigger.Body, func(ctx *sql.Context, node sql.Node) bool {
		switch node := node.(type) {
		case *plan.Update, *plan.InsertInto, *plan.DeleteFrom:
			for _, n := range append([]sql.Node{n}, scope.MemoNodes()...) {
				invokingTableName := getTableName(ctx, n)
				updatedTable := getTableName(ctx, node)
				// TODO: need to compare DB as well
				if updatedTable == invokingTableName {
					circularRef = sql.ErrTriggerTableInUse.New(updatedTable)
					return false
				}
			}
		}
		return true
	})

	return circularRef
}

func orderTriggersAndReverseAfter(triggers []*plan.CreateTrigger) []*plan.CreateTrigger {
	beforeTriggers, afterTriggers := plan.OrderTriggers(triggers)

	// Reverse the order of after triggers. This is because we always apply them to the Insert / Update / Delete node
	// that initiated the trigger, so after triggers, which wrap the Insert, need be applied in reverse order for them to
	// run in the correct order.
	for left, right := 0, len(afterTriggers)-1; left < right; left, right = left+1, right-1 {
		afterTriggers[left], afterTriggers[right] = afterTriggers[right], afterTriggers[left]
	}

	return append(beforeTriggers, afterTriggers...)
}

// errorInTrigger returns |err|, which loading |trigger| returned, as an error that names the trigger. A trigger that
// doesn't parse is error 1710; any other error keeps its own kind and code.
func errorInTrigger(trigger sql.TriggerDefinition, err error) error {
	if sql.ErrSyntaxError.Is(err) || sql.ErrTriggerCreateStatementInvalid.Is(err) {
		return sql.ErrErrorInTriggerBody.New(trigger.Name, err.Error())
	}
	return sql.ErrInTrigger.Wrap(err, trigger.Name)
}

func triggerEventsMatch(event plan.TriggerEvent, event2 string) bool {
	return strings.ToLower((string)(event)) == strings.ToLower(event2)
}
