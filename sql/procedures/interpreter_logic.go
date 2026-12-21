// Copyright 2025 Dolthub, Inc.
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

package procedures

import (
	"context"
	"errors"
	"fmt"
	"io"
	"strconv"
	"strings"
	"sync/atomic"

	"github.com/dolthub/go-mysql-server/sql"
	"github.com/dolthub/go-mysql-server/sql/expression"
	"github.com/dolthub/go-mysql-server/sql/transform"
	"github.com/dolthub/go-mysql-server/sql/types"

	"github.com/dolthub/vitess/go/mysql"
	ast "github.com/dolthub/vitess/go/vt/sqlparser"
)

// TableRef identifies a normalized (lowercase) database and table name referenced by a statement.
type TableRef struct {
	Db    string
	Table string
}

// InterpreterExpr is an interface that implements an interpreter. These are typically used for functions (which may be
// implemented as a set of operations that are interpreted during runtime).
type InterpreterExpr interface {
	SetStatementRunner(ctx *sql.Context, runner sql.StatementRunner) sql.Expression
}

// InterpreterNode is an interface that implements an interpreter. These are typically used for functions (which may be
// implemented as a set of operations that are interpreted during runtime).
type InterpreterNode interface {
	GetAsOf() sql.Expression
	GetRunner() sql.StatementRunner
	GetCatalog() sql.Catalog
	GetStatements() []*InterpreterOperation
	GetParamNames() []string
	SetStatementRunner(ctx *sql.Context, runner sql.StatementRunner) sql.Node
	SetSchema(sch sql.Schema)
}

// replaceVariablesInExpr walks an AST node and returns a copy with local routine variables and parameters
// substituted into matching ColName references, without mutating the original AST.
func replaceVariablesInExpr(ctx *sql.Context, stack *InterpreterStack, expr ast.SQLNode, asOf *ast.AsOf) (ast.SQLNode, error) {
	newExpr, _, err := transform.ASTWithSelector(expr, func(c transform.ASTContext) bool {
		switch c.Node.(type) {
		case *ast.Into, *ast.ValuesFuncExpr:
			return false
		}

		switch c.Parent.(type) {
		case *ast.AssignmentExpr, *ast.SetVarExpr:
			// Child 0 is the target column/variable Name; only transform Child 1 (the RHS Expr).
			return c.ChildNum != 0
		}

		return true
	}, func(n ast.SQLNode) (ast.SQLNode, transform.TreeIdentity, error) {
		switch e := n.(type) {
		case *ast.ColName:
			if !e.Qualifier.IsEmpty() {
				return e, transform.SameTree, nil
			}

			varName := strings.ToLower(e.Name.String())
			iv := stack.GetVariable(varName)
			if iv == nil {
				if !stack.HasSessionParam(varName) {
					return e, transform.SameTree, nil
				}

				spp := ctx.Session.GetStoredProcParam(varName)
				if spp == nil {
					return e, transform.SameTree, nil
				}

				iv = &InterpreterVariable{
					Value:      spp.Value,
					Type:       spp.Type,
					HasBeenSet: spp.HasBeenSet,
				}
			}

			return &ast.ColName{
				Name:          e.Name,
				Qualifier:     e.Qualifier,
				StoredProcVal: iv.ToAST(),
			}, transform.NewTree, nil
		case *ast.AliasedTableExpr:
			if e.AsOf == nil && asOf != nil {
				cp := *e
				cp.AsOf = asOf
				return &cp, transform.NewTree, nil
			}

			return e, transform.SameTree, nil
		case *ast.SetVarExpr:
			if e.Scope != ast.SetScope_User {
				if err := stack.SetVariable(e.Name.String(), e.Expr); err != nil {
					return nil, transform.SameTree, err
				}
			}

			return e, transform.SameTree, nil
		case *ast.Call:
			needsAsOf := e.AsOf == nil && asOf != nil
			needsQualifier := len(e.ProcName.Qualifier.String()) == 0
			if !needsAsOf && !needsQualifier {
				return e, transform.SameTree, nil
			}

			cp := *e
			if needsAsOf {
				cp.AsOf = asOf.Time
			}
			if needsQualifier {
				cp.ProcName.Qualifier = ast.NewTableIdent(stack.GetDatabase())
			}

			return &cp, transform.NewTree, nil
		case *ast.Insert, *ast.Delete, *ast.Update:
			if asOf != nil {
				return nil, transform.SameTree, sql.ErrProcedureCallAsOfReadOnly.New()
			}

			return e, transform.SameTree, nil
		default:
			return n, transform.SameTree, nil
		}
	})
	return newExpr, err
}

func query(ctx *sql.Context, runner sql.StatementRunner, stmt ast.Statement) (sql.Schema, sql.RowIter, error) {
	sch, rowIter, _, err := runner.QueryWithBindings(ctx, "", stmt, nil, nil)
	if err != nil {
		return nil, nil, err
	}
	var rows []sql.Row
	for {
		row, rErr := rowIter.Next(ctx)
		if rErr != nil {
			if rErr == io.EOF {
				break
			}
			if cErr := rowIter.Close(ctx); cErr != nil {
				return nil, nil, cErr
			}
			return nil, nil, rErr
		}
		rows = append(rows, row)
	}
	if err = rowIter.Close(ctx); err != nil {
		return nil, nil, err
	}
	return sch, sql.RowsToRowIter(rows...), nil
}

type funcReturnState struct {
	returnType sql.Type
	returned   bool
	value      any
}

// handleError handles errors that occur during the execution of a routine according to the defined handlers.
func handleError(ctx *sql.Context, runner sql.StatementRunner, stack *InterpreterStack, statements []*InterpreterOperation, counter int, err error, fnState *funcReturnState) (int, error) {
	if err == nil {
		return counter, nil
	}

	var matchingHandler *InterpreterHandler
	for _, handler := range stack.ListHandlers() {
		if errors.Is(err, expression.FetchEOF) {
			if handler.Condition == ast.DeclareHandlerCondition_NotFound {
				matchingHandler = handler
			}
			break
		}
		switch handler.Condition {
		case ast.DeclareHandlerCondition_MysqlErrorCode:
		case ast.DeclareHandlerCondition_SqlState:
		case ast.DeclareHandlerCondition_ConditionName:
		case ast.DeclareHandlerCondition_SqlWarning:
		case ast.DeclareHandlerCondition_NotFound:
		case ast.DeclareHandlerCondition_SqlException:
			matchingHandler = handler
			break
		}
	}

	if matchingHandler == nil {
		return -1, err
	}

	handlerOps := make([]*InterpreterOperation, 0, 1)
	err = ConvertStmt(&handlerOps, stack, matchingHandler.Statement)
	if err != nil {
		return -1, err
	}

	// TODO: While this does execute the handler queries, results are all discarded, because we currently only support
	//  returning one result schema. However, the effects of the queries should still apply, meaning
	//  SET/INSERT/UPDATE/etc queries still have an effect.
	// Tracking Issue: https://github.com/dolthub/dolt/issues/12199
	// Control flow operations (IF, CASE, loops) jump by returning a new counter, so the handler body must be
	// driven by a counter rather than a linear walk.
	for handlerCounter := 0; handlerCounter < len(handlerOps); handlerCounter++ {
		newHandlerCounter, _, _, rowIter, hErr := execOp(ctx, runner, stack, handlerOps[handlerCounter], handlerOps, nil, handlerCounter, fnState)
		if rowIter != nil {
			if drainErr := drainRowIter(ctx, rowIter); drainErr != nil && hErr == nil {
				hErr = drainErr
			}
		}
		if hErr != nil {
			return -1, hErr
		}
		if fnState != nil && fnState.returned {
			return counter, nil
		}
		handlerCounter = newHandlerCounter
	}

	switch matchingHandler.Action {
	case ast.DeclareHandlerAction_Continue:
		return counter, nil
	case ast.DeclareHandlerAction_Exit:
		remainingEndScopes := 1
		var newCounter int
		for newCounter = matchingHandler.Counter; newCounter < len(statements); newCounter++ {
			if remainingEndScopes == 0 {
				break
			}
			switch statements[newCounter].OpCode {
			case OpCode_ScopeBegin:
				remainingEndScopes++
			case OpCode_ScopeEnd:
				remainingEndScopes--
			default:
			}
		}
		return newCounter - 1, io.EOF
	case ast.DeclareHandlerAction_Undo:
		return -1, fmt.Errorf("DECLARE UNDO HANDLER is not supported")
	}
	return counter, nil
}

func execOp(ctx *sql.Context, runner sql.StatementRunner, stack *InterpreterStack, operation *InterpreterOperation, statements []*InterpreterOperation, asOf *ast.AsOf, counter int, fnState *funcReturnState) (int, sql.Schema, sql.RowIter, sql.RowIter, error) {
	switch operation.OpCode {
	case OpCode_Select:
		if counter == 2 {
			print()
		}
		selectStmt := operation.PrimaryData.(*ast.Select)
		if fnState != nil && selectStmt.Into == nil {
			return 0, nil, nil, nil, sql.ErrFunctionResultSetNotAllowed.New()
		}
		if newSelectStmt, err := replaceVariablesInExpr(ctx, stack, selectStmt, asOf); err == nil {
			selectStmt = newSelectStmt.(*ast.Select)
		} else {
			return 0, nil, nil, nil, err
		}

		if selectStmt.Into == nil {
			sch, rowIter, err := query(ctx, runner, selectStmt)
			if err != nil {
				return 0, nil, nil, nil, err
			}
			return counter, sch, rowIter, rowIter, nil
		}

		selectInto := selectStmt.Into
		selectCopy := *selectStmt
		selectCopy.Into = nil
		schema, rowIter, _, err := runner.QueryWithBindings(ctx, "", &selectCopy, nil, nil)
		if err != nil {
			return 0, nil, nil, nil, err
		}
		row, err := rowIter.Next(ctx)
		if err == io.EOF {
			if closeErr := rowIter.Close(ctx); closeErr != nil {
				return 0, nil, nil, nil, closeErr
			}
			if ctx.Session != nil {
				ctx.Session.Warn(&sql.Warning{
					Level:   "Warning",
					Code:    1329,
					Message: "No data - zero rows fetched, selected, or processed",
				})
			}
			for _, handler := range stack.ListHandlers() {
				if handler.Condition == ast.DeclareHandlerCondition_NotFound {
					return 0, nil, nil, nil, expression.FetchEOF
				}
			}
			return counter, nil, nil, nil, nil
		}
		if err != nil {
			_ = rowIter.Close(ctx)
			return 0, nil, nil, nil, err
		}
		if _, err = rowIter.Next(ctx); err != io.EOF {
			if rErr := rowIter.Close(ctx); rErr != nil {
				return 0, nil, nil, nil, rErr
			}
			if err == nil {
				return 0, nil, nil, nil, sql.ErrExpectedSingleRow.New()
			}
			return 0, nil, nil, nil, err
		}
		if err = rowIter.Close(ctx); err != nil {
			return 0, nil, nil, nil, err
		}
		if len(row) != len(selectInto.Variables) {
			return 0, nil, nil, nil, sql.ErrColumnNumberDoesNotMatch.New()
		}
		for i := range selectInto.Variables {
			intoVar := strings.ToLower(selectInto.Variables[i].String())
			if strings.HasPrefix(intoVar, "@") {
				val, varType, normErr := types.ConvertToUserVar(ctx, row[i], schema[i].Type, schema[i].Type)
				if normErr != nil {
					return 0, nil, nil, nil, normErr
				}
				err = ctx.SetUserVariable(ctx, intoVar, val, varType)
				if err != nil {
					return 0, nil, nil, nil, err
				}
				continue
			}
			intoVal, cErr := convertStoredProcTarget(ctx, stack, intoVar, row[i], schema[i].Type)
			if cErr != nil {
				return 0, nil, nil, nil, cErr
			}
			err = stack.SetVariable(intoVar, intoVal)
			if err != nil {
				if !stack.HasSessionParam(intoVar) {
					return 0, nil, nil, nil, err
				}
				err = ctx.Session.SetStoredProcParam(intoVar, intoVal)
				if err != nil {
					return 0, nil, nil, nil, err
				}
			}
		}

	case OpCode_Declare:
		declareStmt := operation.PrimaryData.(*ast.Declare)

		if cond := declareStmt.Condition; cond != nil {
			condName := strings.ToLower(cond.Name)
			stateVal := cond.SqlStateValue
			var num int64
			var err error
			if stateVal != "" {
				if len(stateVal) != 5 {
					return 0, nil, nil, nil, fmt.Errorf("SQLSTATE VALUE must be a string with length 5 consisting of only integers")
				}
				if stateVal[0:2] == "00" {
					return 0, nil, nil, nil, fmt.Errorf("invalid SQLSTATE VALUE: '%s'", stateVal)
				}
			} else {
				// use our own error
				num, err = strconv.ParseInt(string(cond.MysqlErrorCode.Val), 10, 64)
				if err != nil || num == 0 {
					err = fmt.Errorf("invalid value '%s' for MySQL error code", string(cond.MysqlErrorCode.Val))
					return 0, nil, nil, nil, err
				}
			}
			stack.NewCondition(condName, stateVal, num)
		}

		if cursor := declareStmt.Cursor; cursor != nil {
			cursorName := strings.ToLower(cursor.Name)
			stack.NewCursor(cursorName, cursor.SelectStmt)
		}

		if handler := declareStmt.Handler; handler != nil {
			if len(handler.ConditionValues) != 1 {
				return 0, nil, nil, nil, sql.ErrUnsupportedSyntax.New(ast.String(declareStmt))
			}

			hCond := handler.ConditionValues[0]
			switch hCond.ValueType {
			case ast.DeclareHandlerCondition_NotFound:
			case ast.DeclareHandlerCondition_SqlException:
			default:
				return 0, nil, nil, nil, sql.ErrUnsupportedSyntax.New(ast.String(declareStmt))
			}

			switch handler.Action {
			case ast.DeclareHandlerAction_Continue:
			case ast.DeclareHandlerAction_Exit:
			case ast.DeclareHandlerAction_Undo:
				return 0, nil, nil, nil, fmt.Errorf("unsupported handler action: %s", handler.Action)
			}

			stack.NewHandler(hCond.ValueType, handler.Action, handler.Statement, counter)
		}

		if vars := declareStmt.Variables; vars != nil {
			for _, decl := range vars.Names {
				varType, err := types.ColumnTypeToType(&vars.VarType)
				if err != nil {
					return 0, nil, nil, nil, err
				}
				varName := strings.ToLower(decl.String())
				if vars.VarType.Default == nil {
					stack.NewVariableWithValue(varName, varType, nil)
					continue
				}

				defaultVal, defaultType, err := evalRoutineExpr(ctx, runner, stack, vars.VarType.Default, asOf)
				if err != nil {
					return 0, nil, nil, nil, err
				}
				if defaultVal != nil {
					converted, _, err := types.TypeAwareConversion(ctx, defaultVal, defaultType, varType)
					if err != nil {
						return 0, nil, nil, nil, err
					}
					defaultVal = converted
				}
				stack.NewVariableWithValue(varName, varType, defaultVal)
			}
		}

	case OpCode_Signal:
		signalStmt := operation.PrimaryData.(*ast.Signal)
		var msgTxt string
		var sqlState string
		var mysqlErrNo int
		if signalStmt.ConditionName == "" {
			sqlState = signalStmt.SqlStateValue
			if sqlState[0:2] == "01" {
				return 0, nil, nil, nil, fmt.Errorf("warnings not yet implemented")
			}
		} else {
			cond := stack.GetCondition(signalStmt.ConditionName)
			if cond == nil {
				return 0, nil, nil, nil, sql.ErrDeclareConditionNotFound.New(signalStmt.ConditionName)
			}
			sqlState = cond.SQLState
			mysqlErrNo = int(cond.MySQLErrCode)
		}

		if len(sqlState) != 5 {
			return 0, nil, nil, nil, fmt.Errorf("SQLSTATE VALUE must be a string with length 5 consisting of only integers")
		}

		for _, item := range signalStmt.Info {
			switch item.ConditionItemName {
			case ast.SignalConditionItemName_MysqlErrno:
				switch val := item.Value.(type) {
				case *ast.SQLVal:
					num, err := strconv.ParseInt(string(val.Val), 10, 64)
					if err != nil || num == 0 {
						return 0, nil, nil, nil, fmt.Errorf("invalid value '%s' for MySQL error code", string(val.Val))
					}
					mysqlErrNo = int(num)
				case *ast.ColName:
					return 0, nil, nil, nil, fmt.Errorf("unsupported signal message text type: %T", val)
				default:
					return 0, nil, nil, nil, fmt.Errorf("invalid value '%v' for signal condition information item MESSAGE_TEXT", val)
				}
			case ast.SignalConditionItemName_MessageText:
				switch val := item.Value.(type) {
				case *ast.SQLVal:
					msgTxt = string(val.Val)
					if len(msgTxt) > 128 {
						return 0, nil, nil, nil, fmt.Errorf("signal condition information item MESSAGE_TEXT has max length of 128")
					}
				case *ast.ColName:
					return 0, nil, nil, nil, fmt.Errorf("unsupported signal message text type: %T", val)
				default:
					return 0, nil, nil, nil, fmt.Errorf("invalid value '%v' for signal condition information item MESSAGE_TEXT", val)
				}
			default:
				switch val := item.Value.(type) {
				case *ast.SQLVal:
					msgTxt = string(val.Val)
					if len(msgTxt) > 64 {
						return 0, nil, nil, nil, fmt.Errorf("signal condition information item %s has max length of 64", strings.ToUpper(string(item.ConditionItemName)))
					}
				default:
					return 0, nil, nil, nil, fmt.Errorf("invalid value '%v' for signal condition information item '%s''", item.Value, strings.ToUpper(string(item.ConditionItemName)))
				}
			}
		}

		if mysqlErrNo == 0 {
			switch sqlState[0:2] {
			case "01":
				mysqlErrNo = 1642
			case "02":
				mysqlErrNo = 1643
			default:
				mysqlErrNo = 1644
			}
		}

		if msgTxt == "" {
			switch sqlState[0:2] {
			case "00":
				return 0, nil, nil, nil, fmt.Errorf("invalid SQLSTATE VALUE: '%s'", sqlState)
			case "01":
				msgTxt = "Unhandled user-defined warning condition"
			case "02":
				msgTxt = "Unhandled user-defined not found condition"
			default:
				msgTxt = "Unhandled user-defined exception condition"
			}
		}

		return 0, nil, nil, nil, mysql.NewSQLError(mysqlErrNo, sqlState, "%s", msgTxt)

	case OpCode_Open:
		openCur := operation.PrimaryData.(*ast.OpenCursor)
		cursor := stack.GetCursor(openCur.Name)
		if cursor == nil {
			return 0, nil, nil, nil, sql.ErrCursorNotFound.New(openCur.Name)
		}
		if cursor.RowIter != nil {
			return 0, nil, nil, nil, sql.ErrCursorAlreadyOpen.New(openCur.Name)
		}
		stmt, err := replaceVariablesInExpr(ctx, stack, cursor.SelectStmt, asOf)
		if err != nil {
			return 0, nil, nil, nil, err
		}
		schema, rowIter, _, err := runner.QueryWithBindings(ctx, "", stmt.(ast.Statement), nil, nil)
		if err != nil {
			return 0, nil, nil, nil, err
		}
		cursor.Schema = schema
		cursor.RowIter = rowIter

	case OpCode_Fetch:
		fetchCur := operation.PrimaryData.(*ast.FetchCursor)
		cursor := stack.GetCursor(fetchCur.Name)
		if cursor == nil {
			return 0, nil, nil, nil, sql.ErrCursorNotFound.New(fetchCur.Name)
		}
		if cursor.RowIter == nil {
			return 0, nil, nil, nil, sql.ErrCursorNotOpen.New(fetchCur.Name)
		}
		row, err := cursor.RowIter.Next(ctx)
		if err != nil {
			if err == io.EOF {
				return 0, nil, nil, nil, expression.FetchEOF
			}
			return 0, nil, nil, nil, err
		}
		if len(row) != len(fetchCur.Variables) {
			return 0, nil, nil, nil, sql.ErrFetchIncorrectCount.New()
		}
		for i := range fetchCur.Variables {
			varName := strings.ToLower(fetchCur.Variables[i])
			if strings.HasPrefix(varName, "@") {
				val, varType, normErr := types.ConvertToUserVar(ctx, row[i], cursor.Schema[i].Type, cursor.Schema[i].Type)
				if normErr != nil {
					return 0, nil, nil, nil, normErr
				}
				err = ctx.SetUserVariable(ctx, varName, val, varType)
				if err != nil {
					return 0, nil, nil, nil, err
				}
				continue
			}
			fetchVal, cErr := convertStoredProcTarget(ctx, stack, varName, row[i], cursor.Schema[i].Type)
			if cErr != nil {
				return 0, nil, nil, nil, cErr
			}
			err = stack.SetVariable(varName, fetchVal)
			if err != nil {
				return 0, nil, nil, nil, err
			}
		}

	case OpCode_Close:
		closeCur := operation.PrimaryData.(*ast.CloseCursor)
		cursor := stack.GetCursor(closeCur.Name)
		if cursor == nil {
			return 0, nil, nil, nil, sql.ErrCursorNotFound.New(closeCur.Name)
		}
		if cursor.RowIter == nil {
			return 0, nil, nil, nil, sql.ErrCursorNotOpen.New(closeCur.Name)
		}
		if err := cursor.RowIter.Close(ctx); err != nil {
			return 0, nil, nil, nil, err
		}
		cursor.RowIter = nil

	case OpCode_Set:
		origSelectStmt := operation.PrimaryData.(*ast.Select)
		if origSelectStmt.SelectExprs == nil {
			panic("select stmt with no select exprs")
		}
		newStmt, err := replaceVariablesInExpr(ctx, stack, origSelectStmt, asOf)
		if err != nil {
			return 0, nil, nil, nil, err
		}
		selectStmt := newStmt.(*ast.Select)
		setSchema, rowIter, _, err := runner.QueryWithBindings(ctx, "", selectStmt, nil, nil)
		if err != nil {
			return 0, nil, nil, nil, err
		}
		row, err := rowIter.Next(ctx)
		if err != nil {
			if cErr := rowIter.Close(ctx); cErr != nil {
				return 0, nil, nil, nil, cErr
			}
			return 0, nil, nil, nil, err
		}
		if _, err = rowIter.Next(ctx); err != io.EOF {
			return 0, nil, nil, nil, err
		}
		if err = rowIter.Close(ctx); err != nil {
			return 0, nil, nil, nil, err
		}

		if len(setSchema) == 0 {
			return 0, nil, nil, nil, fmt.Errorf("expected non-empty schema evaluating SET expression")
		}
		setVal, cErr := convertStoredProcTarget(ctx, stack, operation.Target, row[0], setSchema[0].Type)
		if cErr != nil {
			return 0, nil, nil, nil, cErr
		}

		err = stack.SetVariable(operation.Target, setVal)
		if err != nil {
			if !stack.HasSessionParam(operation.Target) {
				return 0, nil, nil, nil, err
			}
			err = ctx.Session.SetStoredProcParam(operation.Target, setVal)
			if err != nil {
				return 0, nil, nil, nil, err
			}
		}

	case OpCode_Call:
		stmt, err := replaceVariablesInExpr(ctx, stack, operation.PrimaryData, asOf)
		if err != nil {
			return 0, nil, nil, nil, err
		}
		// put stack variables into session variables
		callStmt := stmt.(*ast.Call)
		stackToParam := make(map[*InterpreterVariable]*sql.StoredProcParam)
		for _, param := range callStmt.Params {
			colName, isColName := param.(*ast.ColName)
			if !isColName {
				continue
			}
			paramName := colName.Name.String()
			iv := stack.GetVariable(paramName)
			if iv == nil {
				continue
			}
			spp := &sql.StoredProcParam{
				Type:  iv.Type,
				Value: iv.Value,
			}
			spp = ctx.Session.NewStoredProcParam(paramName, spp)
			stackToParam[iv] = spp
		}
		sch, rowIter, err := query(ctx, runner, callStmt)
		if err != nil {
			return 0, nil, nil, nil, err
		}
		// assign stored proc params to stack variables
		for iv, spp := range stackToParam {
			iv.Value = spp.Value
		}

		return counter, sch, nil, rowIter, err

	case OpCode_If:
		origSelectStmt := operation.PrimaryData.(*ast.Select)
		if origSelectStmt.SelectExprs == nil {
			panic("select stmt with no select exprs")
		}
		newStmt, err := replaceVariablesInExpr(ctx, stack, origSelectStmt, asOf)
		if err != nil {
			return 0, nil, nil, nil, err
		}
		selectStmt := newStmt.(*ast.Select)
		_, rowIter, _, err := runner.QueryWithBindings(ctx, "", selectStmt, nil, nil)
		if err != nil {
			return 0, nil, nil, nil, err
		}
		row, err := rowIter.Next(ctx)
		if err != nil {
			return 0, nil, nil, nil, err
		}
		if _, err = rowIter.Next(ctx); err != io.EOF {
			return 0, nil, nil, nil, err
		}
		if err = rowIter.Close(ctx); err != nil {
			return 0, nil, nil, nil, err
		}

		// go to the appropriate block
		cond, _, err := types.Boolean.Convert(ctx, row[0])
		if err != nil {
			return 0, nil, nil, nil, err
		}
		if cond == nil || cond.(int8) == 0 {
			counter = operation.Index - 1 // index of the else block, offset by 1
		}

	case OpCode_Goto:
		// We must compare to the index - 1, so that the increment hits our target
		if counter <= operation.Index {
			for ; counter < operation.Index-1; counter++ {
				switch statements[counter].OpCode {
				case OpCode_ScopeBegin:
					stack.PushScope()
				case OpCode_ScopeEnd:
					stack.PopScope(ctx)
				default:
					// No-op
				}
			}
		} else {
			for ; counter > operation.Index-1; counter-- {
				if counter == -1 {
					print()
				}
				switch statements[counter].OpCode {
				case OpCode_ScopeBegin:
					stack.PopScope(ctx)
				case OpCode_ScopeEnd:
					stack.PushScope()
				default:
					// No-op
				}
			}
		}

	case OpCode_Execute:
		stmt, err := replaceVariablesInExpr(ctx, stack, operation.PrimaryData, asOf)
		if err != nil {
			return 0, nil, nil, nil, err
		}

		execStmt := stmt.(ast.Statement)
		if fnState != nil && isResultSetStatement(execStmt) {
			return 0, nil, nil, nil, sql.ErrFunctionResultSetNotAllowed.New()
		}

		defaultDb := stack.GetDatabase()
		if defaultDb == "" {
			defaultDb = ctx.GetCurrentDatabase()
		}
		if err := checkDMLAgainstActiveTables(ctx, defaultDb, execStmt); err != nil {
			return 0, nil, nil, nil, err
		}

		sch, rowIter, err := query(ctx, runner, execStmt)
		if err != nil {
			return 0, nil, nil, nil, err
		}
		return counter, sch, nil, rowIter, err

	case OpCode_Return:
		if fnState == nil {
			return 0, nil, nil, nil, sql.ErrReturnOnlyAllowedInFunction.New()
		}

		val, err := evalReturnOp(ctx, runner, stack, operation, fnState.returnType)
		if err != nil {
			return 0, nil, nil, nil, err
		}

		fnState.returned = true
		fnState.value = val
		return counter, nil, nil, nil, nil

	case OpCode_Exception:
		return 0, nil, nil, nil, operation.Error

	case OpCode_ScopeBegin:
		stack.PushScope()

	case OpCode_ScopeEnd:
		stack.PopScope(ctx)

	default:
		panic("unimplemented opcode")
	}

	return counter, nil, nil, nil, nil
}

// Call runs the contained operations on the given runner.
func Call(ctx *sql.Context, iNode InterpreterNode) (sql.RowIter, *InterpreterStack, error) {
	// A procedure called as part of another statement can't end that statement's transaction. As in MySQL, the CALL
	// fails before the procedure runs if any of its statements could.
	if ctx.IsSubStatement() {
		if err := subStatementOpsError(ctx, iNode.GetCatalog(), iNode.GetStatements()); err != nil {
			return nil, nil, err
		}
	}

	// Track the outermost call without replacing the caller's transaction.
	if !ctx.Session.IsInCall() {
		ctx.Session.SetInCall(true)
		defer func() {
			ctx.Session.SetInCall(false)
		}()
	}

	// Set up the initial state of the function
	counter := -1 // We increment before accessing, so start at -1
	stack := NewInterpreterStack()
	for _, paramName := range iNode.GetParamNames() {
		stack.RegisterSessionParam(paramName)
	}

	var asOf *ast.AsOf
	if asOfExpr := iNode.GetAsOf(); asOfExpr != nil {
		switch a := asOfExpr.(type) {
		case *expression.Literal:
			v, err := a.Eval(ctx, nil)
			if err != nil {
				return nil, nil, err
			}
			asOfStr := v.(string)
			asOf = &ast.AsOf{
				Time: ast.NewStrVal([]byte(asOfStr)),
			}
		default:
		}
	}

	var selIter sql.RowIter
	var selSch sql.Schema

	// Run the statements
	var rowIters []sql.RowIter
	var retSch sql.Schema
	runner := iNode.GetRunner()
	statements := iNode.GetStatements()
	if dbNode, isDbNode := iNode.(sql.Databaser); isDbNode {
		dbName := dbNode.Database().Name()
		stack.SetDatabase(dbName)
		// As in MySQL, the procedure's database is the current database while its body runs, so the statements of the
		// body, which are bound as they run, resolve unqualified names in it, and DATABASE() returns it.
		if prevDb := ctx.GetCurrentDatabase(); dbName != "" && !strings.EqualFold(prevDb, dbName) {
			ctx.SetCurrentDatabase(dbName)
			defer ctx.SetCurrentDatabase(prevDb)
		}
	}
	for {
		counter++
		if counter < 0 {
			panic("negative function counter")
		}
		if counter >= len(statements) {
			break
		}

		subCtx := sql.NewContext(ctx.Context, sql.WithSession(ctx.Session))
		if ctx.IsSubStatement() {
			subCtx = subCtx.WithSubStatement()
		}

		operation := statements[counter]
		runOp := func(opCtx *sql.Context) (int, sql.Schema, sql.RowIter, sql.RowIter, error) {
			newCounter, sch, newSelIter, rowIter, err := execOp(opCtx, runner, stack, operation, statements, asOf, counter, nil)
			if err != nil {
				hCounter, hErr := handleError(opCtx, runner, stack, statements, counter, err, nil)
				if hErr != nil && hErr != io.EOF {
					return 0, nil, nil, nil, hErr
				}
				if hErr == io.EOF {
					newCounter = hCounter
				} else {
					newCounter = counter
				}
			}
			return newCounter, sch, newSelIter, rowIter, nil
		}

		var (
			newCounter int
			sch        sql.Schema
			newSelIter sql.RowIter
			rowIter    sql.RowIter
			err        error
		)
		if ctx.IsInterpreted() {
			_, err = sql.RunInterpreted(subCtx, func(interpCtx *sql.Context) (struct{}, error) {
				var opErr error
				newCounter, sch, newSelIter, rowIter, opErr = runOp(interpCtx)
				return struct{}{}, opErr
			})
		} else {
			newCounter, sch, newSelIter, rowIter, err = runOp(subCtx)
		}
		if err != nil {
			return nil, nil, err
		}
		if rowIter != nil {
			rowIters = append(rowIters, rowIter)
			retSch = sch
		}
		if newSelIter != nil {
			selIter = newSelIter
			selSch = sch
		}
		counter = newCounter
	}

	if selIter != nil {
		iNode.SetSchema(selSch)
		return selIter, stack, nil
	}
	if len(rowIters) == 0 {
		iNode.SetSchema(types.OkResultSchema)
		rowIters = append(rowIters, sql.RowsToRowIter(sql.Row{types.NewOkResult(0)}))
	} else if retSch != nil {
		iNode.SetSchema(retSch)
	} else {
		// If we have rowIters but no meaningful schema, return OkResult
		// This ensures CALL statements always return proper result sets for MySQL protocol
		iNode.SetSchema(types.OkResultSchema)
		rowIters = []sql.RowIter{sql.RowsToRowIter(sql.Row{types.NewOkResult(0)})}
	}

	// TODO: return all rowIters
	return rowIters[len(rowIters)-1], stack, nil
}

type activeFunctionKey struct{}
type activeTablesKey struct{}

var sfSavepointCounter atomic.Uint64

// FunctionParamValue holds a bound parameter name, type, and evaluated argument value for a stored function call.
type FunctionParamValue struct {
	Name  string
	Type  sql.Type
	Value any
}

// CallFunction executes the compiled operations of a stored function and returns the converted scalar return value.
func CallFunction(
	ctx *sql.Context,
	runner sql.StatementRunner,
	dbName string,
	fnName string,
	params []FunctionParamValue,
	returnType sql.Type,
	statements []*InterpreterOperation,
	procs sql.ExternalStoredProcedureProvider,
	usedTables []TableRef,
) (retVal any, retErr error) {
	if runner == nil {
		return nil, fmt.Errorf("stored function %s cannot execute without statement runner", fnName)
	}

	// MySQL forbids direct or mutual recursion in stored functions.
	callKey := strings.ToLower(dbName) + "." + strings.ToLower(fnName)
	var active map[string]struct{}
	if existing, ok := ctx.Context.Value(activeFunctionKey{}).(map[string]struct{}); ok {
		if _, isRecursive := existing[callKey]; isRecursive {
			return nil, sql.ErrStoredFunctionRecursion.New()
		}
		active = make(map[string]struct{}, len(existing)+1)
		for k := range existing {
			active[k] = struct{}{}
		}
	} else {
		active = make(map[string]struct{}, 1)
	}
	active[callKey] = struct{}{}
	activeCtx := context.WithValue(ctx.Context, activeFunctionKey{}, active)

	// Merge tables used by the invoking statement with any outer statement tables so DML writes
	// targeting an already-in-use table are rejected with MySQL error 1442.
	existingTables, _ := ctx.Context.Value(activeTablesKey{}).(map[TableRef]struct{})
	if len(existingTables) > 0 || len(usedTables) > 0 {
		merged := make(map[TableRef]struct{}, len(existingTables)+len(usedTables))
		for t := range existingTables {
			merged[t] = struct{}{}
		}
		for _, t := range usedTables {
			merged[t] = struct{}{}
		}
		activeCtx = context.WithValue(activeCtx, activeTablesKey{}, merged)
	}

	// A stored function always executes as a sub-statement and cannot commit or run DDL.
	if err := subStatementOpsError(ctx, procs, statements); err != nil {
		return nil, err
	}

	// Create a per-invocation savepoint when supported by the session so that writes made by a failing
	// function call are rolled back without discarding earlier work in an explicit transaction.
	var (
		savepointName    string
		savepointCreated bool
		transSess        sql.TransactionSession
	)
	if ctx.GetTransaction() != nil {
		if ts, ok := ctx.Session.(sql.TransactionSession); ok {
			spName := fmt.Sprintf("__gms_sf_sp_%d__", sfSavepointCounter.Add(1))
			if err := ts.CreateSavepoint(ctx, ctx.GetTransaction(), spName); err == nil {
				savepointName = spName
				savepointCreated = true
				transSess = ts
			}
		}
	}
	if savepointCreated {
		defer func() {
			if retErr != nil {
				_ = transSess.RollbackToSavepoint(ctx, ctx.GetTransaction(), savepointName)
			}
			_ = transSess.ReleaseSavepoint(ctx, ctx.GetTransaction(), savepointName)
		}()
	}

	return sql.RunInterpreted(ctx, func(ctx *sql.Context) (any, error) {
		// Unqualified table and routine references inside the function resolve against its defining database.
		prevDb := ctx.GetCurrentDatabase()
		if dbName != "" && !strings.EqualFold(prevDb, dbName) {
			ctx.SetCurrentDatabase(dbName)
			defer ctx.SetCurrentDatabase(prevDb)
		}

		stack := NewInterpreterStack()
		defer func() {
			for !stack.Empty() {
				stack.PopScope(ctx)
			}
		}()

		if dbName != "" {
			stack.SetDatabase(dbName)
		}
		for _, p := range params {
			stack.NewVariableWithValue(p.Name, p.Type, p.Value)
		}

		fnState := &funcReturnState{returnType: returnType}
		counter := -1
		for {
			counter++
			if counter < 0 {
				panic("negative function counter")
			}
			if counter >= len(statements) {
				break
			}

			subCtx := ctx.WithContext(activeCtx).WithSubStatement()
			operation := statements[counter]

			newCounter, _, _, rowIter, err := execOp(subCtx, runner, stack, operation, statements, nil, counter, fnState)
			if rowIter != nil {
				if drainErr := drainRowIter(subCtx, rowIter); drainErr != nil && err == nil {
					err = drainErr
				}
			}
			if err != nil {
				hCounter, hErr := handleError(subCtx, runner, stack, statements, counter, err, fnState)
				if hErr != nil && hErr != io.EOF {
					return nil, hErr
				}
				if hErr == io.EOF {
					newCounter = hCounter
				} else {
					newCounter = counter
				}
			}
			if fnState.returned {
				return fnState.value, nil
			}
			counter = newCounter
		}

		return nil, sql.ErrStoredFunctionEndedWithoutReturn.New(fnName)
	})
}

func evalRoutineExpr(ctx *sql.Context, runner sql.StatementRunner, stack *InterpreterStack, expr ast.Expr, asOf *ast.AsOf) (any, sql.Type, error) {
	sel := &ast.Select{
		SelectExprs: ast.SelectExprs{&ast.AliasedExpr{Expr: expr}},
	}
	stmt, err := replaceVariablesInExpr(ctx, stack, sel, asOf)
	if err != nil {
		return nil, nil, err
	}

	sch, rowIter, err := query(ctx, runner, stmt.(ast.Statement))
	if err != nil {
		return nil, nil, err
	}

	row, err := rowIter.Next(ctx)
	if closeErr := rowIter.Close(ctx); closeErr != nil && err == nil {
		err = closeErr
	}
	if err != nil {
		if err == io.EOF {
			return nil, nil, nil
		}
		return nil, nil, err
	}
	if len(row) == 0 {
		return nil, nil, nil
	}

	if len(sch) == 0 {
		return nil, nil, fmt.Errorf("expected non-empty schema evaluating routine expression")
	}
	return row[0], sch[0].Type, nil
}

func isResultSetStatement(stmt ast.Statement) bool {
	switch s := stmt.(type) {
	case *ast.Select:
		return s.Into == nil
	case *ast.SetOp:
		return s.Into == nil
	case *ast.ParenSelect:
		return s.GetInto() == nil
	case *ast.Show, *ast.Explain, *ast.Analyze:
		return true
	default:
		return false
	}
}

func checkDMLAgainstActiveTables(ctx *sql.Context, defaultDb string, stmt ast.Statement) error {
	activeTables, ok := ctx.Context.Value(activeTablesKey{}).(map[TableRef]struct{})
	if !ok || len(activeTables) == 0 {
		return nil
	}

	for _, target := range extractDMLTargetTables(defaultDb, stmt) {
		if _, inUse := activeTables[target]; inUse {
			return sql.ErrTriggerTableInUse.New(target.Table)
		}
	}

	return nil
}

func makeTableRef(defaultDb string, tbl ast.TableName) TableRef {
	db := tbl.DbQualifier.String()
	if db == "" {
		db = defaultDb
	}
	return TableRef{
		Db:    strings.ToLower(db),
		Table: strings.ToLower(tbl.Name.String()),
	}
}

func collectTableExprRefs(defaultDb string, exprs ast.TableExprs, aliasMap map[string]TableRef, all *[]TableRef) {
	for _, te := range exprs {
		switch t := te.(type) {
		case *ast.AliasedTableExpr:
			if tblName, ok := t.Expr.(ast.TableName); ok && !tblName.Name.IsEmpty() {
				ref := makeTableRef(defaultDb, tblName)
				*all = append(*all, ref)
				aliasMap[ref.Table] = ref
				if !t.As.IsEmpty() {
					aliasMap[strings.ToLower(t.As.String())] = ref
				}
			}
		case *ast.JoinTableExpr:
			collectTableExprRefs(defaultDb, ast.TableExprs{t.LeftExpr, t.RightExpr}, aliasMap, all)
		case *ast.ParenTableExpr:
			collectTableExprRefs(defaultDb, t.Exprs, aliasMap, all)
		}
	}
}

func extractDMLTargetTables(defaultDb string, stmt ast.Statement) []TableRef {
	switch s := stmt.(type) {
	case *ast.Insert:
		if !s.Table.Name.IsEmpty() {
			return []TableRef{makeTableRef(defaultDb, s.Table)}
		}
	case *ast.Update:
		aliasMap := make(map[string]TableRef)
		var all []TableRef
		collectTableExprRefs(defaultDb, s.TableExprs, aliasMap, &all)
		if len(all) <= 1 {
			return all
		}

		var targets []TableRef
		for _, ue := range s.Exprs {
			if ue.Name == nil || ue.Name.Qualifier.IsEmpty() {
				return all
			}
			qual := strings.ToLower(ue.Name.Qualifier.Name.String())
			if ref, ok := aliasMap[qual]; ok {
				targets = append(targets, ref)
			} else {
				targets = append(targets, makeTableRef(defaultDb, ue.Name.Qualifier))
			}
		}
		return targets
	case *ast.Delete:
		aliasMap := make(map[string]TableRef)
		var all []TableRef
		collectTableExprRefs(defaultDb, s.TableExprs, aliasMap, &all)
		if len(s.Targets) == 0 {
			return all
		}

		targets := make([]TableRef, 0, len(s.Targets))
		for _, tgt := range s.Targets {
			if ref, ok := aliasMap[strings.ToLower(tgt.Name.String())]; ok && tgt.DbQualifier.IsEmpty() {
				targets = append(targets, ref)
			} else {
				targets = append(targets, makeTableRef(defaultDb, tgt))
			}
		}
		return targets
	case *ast.DDL:
		if s.Action == ast.TruncateStr && !s.Table.Name.IsEmpty() {
			return []TableRef{makeTableRef(defaultDb, s.Table)}
		}
	}

	return nil
}

func evalReturnOp(ctx *sql.Context, runner sql.StatementRunner, stack *InterpreterStack, operation *InterpreterOperation, returnType sql.Type) (any, error) {
	stmt, err := replaceVariablesInExpr(ctx, stack, operation.PrimaryData, nil)
	if err != nil {
		return nil, err
	}

	sch, rowIter, err := query(ctx, runner, stmt.(ast.Statement))
	if err != nil {
		return nil, err
	}

	row, err := rowIter.Next(ctx)
	if closeErr := rowIter.Close(ctx); closeErr != nil && err == nil {
		err = closeErr
	}
	if err != nil {
		if err == io.EOF {
			return nil, nil
		}
		return nil, err
	}
	if len(row) == 0 || row[0] == nil {
		return nil, nil
	}

	if len(sch) == 0 {
		return nil, fmt.Errorf("expected non-empty schema evaluating return expression")
	}
	converted, _, err := types.TypeAwareConversion(ctx, row[0], sch[0].Type, returnType)
	if err != nil {
		return nil, err
	}
	return converted, nil
}

func convertStoredProcTarget(ctx *sql.Context, stack *InterpreterStack, target string, val any, srcType sql.Type) (any, error) {
	if val == nil {
		return nil, nil
	}
	var dstType sql.Type
	if iv := stack.GetVariable(target); iv != nil && iv.Type != nil {
		dstType = iv.Type
	} else if spp := ctx.Session.GetStoredProcParam(target); spp != nil && spp.Type != nil {
		dstType = spp.Type
	}
	if dstType == nil {
		return val, nil
	}
	converted, _, err := types.TypeAwareConversion(ctx, val, srcType, dstType)
	return converted, err
}

func drainRowIter(ctx *sql.Context, iter sql.RowIter) error {
	for {
		_, err := iter.Next(ctx)
		if err == io.EOF {
			return iter.Close(ctx)
		}
		if err != nil {
			_ = iter.Close(ctx)
			return err
		}
	}
}
