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
	"reflect"
	"strconv"
	"strings"

	"github.com/dolthub/go-mysql-server/sql"
	"github.com/dolthub/go-mysql-server/sql/expression"
	"github.com/dolthub/go-mysql-server/sql/types"

	"github.com/dolthub/vitess/go/mysql"
	ast "github.com/dolthub/vitess/go/vt/sqlparser"
)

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
	SetStatementRunner(ctx *sql.Context, runner sql.StatementRunner) sql.Node
	SetSchema(sch sql.Schema)
}

var sqlNodeType = reflect.TypeOf((*ast.SQLNode)(nil)).Elem()

// replaceVariablesInExpr walks an AST node and returns a copy with local routine variables and parameters
// substituted into matching ColName references, without mutating the original AST.
func replaceVariablesInExpr(ctx *sql.Context, stack *InterpreterStack, expr ast.SQLNode, asOf *ast.AsOf) (ast.SQLNode, error) {
	newExpr, _, err := replaceVars(ctx, stack, expr, asOf)
	return newExpr, err
}

func replaceVars(ctx *sql.Context, stack *InterpreterStack, expr ast.SQLNode, asOf *ast.AsOf) (ast.SQLNode, bool, error) {
	if expr == nil {
		return nil, false, nil
	}

	recurse := func(child ast.SQLNode) (ast.SQLNode, bool, error) {
		return replaceVars(ctx, stack, child, asOf)
	}

	switch e := expr.(type) {
	case *ast.SQLVal, *ast.NullVal, ast.BoolVal, ast.ColIdent, ast.TableIdent, ast.TableName, *ast.StarExpr, *ast.Into, *ast.ValuesFuncExpr:
		return e, false, nil
	case *ast.ColName:
		if !e.Qualifier.IsEmpty() {
			return expr, false, nil
		}

		varName := strings.ToLower(e.Name.String())
		iv := stack.GetVariable(varName)
		if iv == nil {
			spp := ctx.Session.GetStoredProcParam(varName)
			if spp == nil {
				return expr, false, nil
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
		}, true, nil
	case *ast.AliasedTableExpr:
		newNode, changed, err := transformASTChildren(e, recurse)
		if err != nil {
			return nil, false, err
		}

		ate := newNode.(*ast.AliasedTableExpr)
		if ate.AsOf == nil && asOf != nil {
			if !changed {
				cp := *ate
				ate = &cp
				changed = true
			}
			ate.AsOf = asOf
		}

		return ate, changed, nil
	case *ast.Set:
		cp := *e
		exprs := make(ast.SetVarExprs, len(e.Exprs))
		for i, setExpr := range e.Exprs {
			newExpr, _, err := replaceVars(ctx, stack, setExpr.Expr, asOf)
			if err != nil {
				return nil, false, err
			}

			setCopy := *setExpr
			setCopy.Expr = newExpr.(ast.Expr)
			exprs[i] = &setCopy

			if setExpr.Scope == ast.SetScope_User {
				continue
			}

			err = stack.SetVariable(setExpr.Name.String(), newExpr)
			if err != nil {
				return nil, false, err
			}
		}

		cp.Exprs = exprs
		return &cp, true, nil
	case *ast.Call:
		newNode, changed, err := transformASTChildren(e, recurse)
		if err != nil {
			return nil, false, err
		}

		call := newNode.(*ast.Call)
		needsAsOf := call.AsOf == nil && asOf != nil
		needsQualifier := len(call.ProcName.Qualifier.String()) == 0
		if needsAsOf || needsQualifier {
			if !changed {
				cp := *call
				call = &cp
				changed = true
			}
			if needsAsOf {
				call.AsOf = asOf.Time
			}
			if needsQualifier {
				call.ProcName.Qualifier = ast.NewTableIdent(stack.GetDatabase())
			}
		}

		return call, changed, nil
	case *ast.AssignmentExpr:
		// Only substitute variables in the RHS value expression, never in the LHS target column name.
		newExpr, changed, err := replaceVars(ctx, stack, e.Expr, asOf)
		if err != nil || !changed {
			return e, false, err
		}

		cp := *e
		cp.Expr = newExpr.(ast.Expr)
		return &cp, true, nil
	case *ast.Insert, *ast.Delete, *ast.Update:
		if asOf != nil {
			return nil, false, sql.ErrProcedureCallAsOfReadOnly.New()
		}
	}

	return transformASTChildren(expr, recurse)
}

// transformASTChildren returns a copy-on-write version of node with all child ast.SQLNode values transformed by fn.
func transformASTChildren(node ast.SQLNode, fn func(ast.SQLNode) (ast.SQLNode, bool, error)) (ast.SQLNode, bool, error) {
	if node == nil {
		return nil, false, nil
	}

	v := reflect.ValueOf(node)
	switch v.Kind() {
	case reflect.Ptr:
		if v.IsNil() || v.Elem().Kind() != reflect.Struct {
			return node, false, nil
		}

		newStruct, changed, err := transformStructFields(v.Elem(), fn)
		if err != nil || !changed {
			return node, false, err
		}

		cp := reflect.New(v.Elem().Type())
		cp.Elem().Set(newStruct)
		return cp.Interface().(ast.SQLNode), true, nil
	case reflect.Struct:
		newStruct, changed, err := transformStructFields(v, fn)
		if err != nil || !changed {
			return node, false, err
		}

		return newStruct.Interface().(ast.SQLNode), true, nil
	case reflect.Slice:
		newSlice, changed, err := transformSliceElements(v, fn)
		if err != nil || !changed {
			return node, false, err
		}

		return newSlice.Interface().(ast.SQLNode), true, nil
	default:
		return node, false, nil
	}
}

func transformStructFields(v reflect.Value, fn func(ast.SQLNode) (ast.SQLNode, bool, error)) (reflect.Value, bool, error) {
	t := v.Type()
	numFields := v.NumField()
	var cp reflect.Value
	changed := false
	for i := 0; i < numFields; i++ {
		if !t.Field(i).IsExported() {
			continue
		}

		newFieldVal, fieldChanged, err := transformChildValue(v.Field(i), fn)
		if err != nil {
			return v, false, err
		}

		if !fieldChanged {
			continue
		}

		if !changed {
			cp = reflect.New(t).Elem()
			cp.Set(v)
			changed = true
		}

		cp.Field(i).Set(newFieldVal)
	}

	if !changed {
		return v, false, nil
	}

	return cp, true, nil
}

func transformSliceElements(v reflect.Value, fn func(ast.SQLNode) (ast.SQLNode, bool, error)) (reflect.Value, bool, error) {
	n := v.Len()
	var cp reflect.Value
	changed := false
	for i := 0; i < n; i++ {
		newElem, elemChanged, err := transformChildValue(v.Index(i), fn)
		if err != nil {
			return v, false, err
		}

		if !elemChanged {
			continue
		}

		if !changed {
			cp = reflect.MakeSlice(v.Type(), n, n)
			reflect.Copy(cp, v)
			changed = true
		}

		cp.Index(i).Set(newElem)
	}

	if !changed {
		return v, false, nil
	}

	return cp, true, nil
}

func transformChildValue(v reflect.Value, fn func(ast.SQLNode) (ast.SQLNode, bool, error)) (reflect.Value, bool, error) {
	if !v.IsValid() {
		return v, false, nil
	}

	switch v.Kind() {
	case reflect.Bool, reflect.Int, reflect.Int8, reflect.Int16, reflect.Int32, reflect.Int64,
		reflect.Uint, reflect.Uint8, reflect.Uint16, reflect.Uint32, reflect.Uint64, reflect.Uintptr,
		reflect.Float32, reflect.Float64, reflect.String:
		return v, false, nil
	}

	if v.Type().Implements(sqlNodeType) {
		switch v.Kind() {
		case reflect.Ptr, reflect.Interface:
			if v.IsNil() {
				return v, false, nil
			}
		case reflect.Slice:
			if v.Len() == 0 {
				return v, false, nil
			}
		}

		newNode, changed, err := fn(v.Interface().(ast.SQLNode))
		if err != nil || !changed {
			return v, false, err
		}

		return reflect.ValueOf(newNode), true, nil
	}

	switch v.Kind() {
	case reflect.Slice:
		elemKind := v.Type().Elem().Kind()
		if v.Len() == 0 || elemKind == reflect.Uint8 || elemKind == reflect.String {
			return v, false, nil
		}

		return transformSliceElements(v, fn)
	case reflect.Ptr:
		if v.IsNil() || v.Elem().Kind() != reflect.Struct {
			return v, false, nil
		}

		newStruct, changed, err := transformStructFields(v.Elem(), fn)
		if err != nil || !changed {
			return v, false, err
		}

		cp := reflect.New(v.Elem().Type())
		cp.Elem().Set(newStruct)
		return cp, true, nil
	case reflect.Struct:
		return transformStructFields(v, fn)
	default:
		return v, false, nil
	}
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

// handleError handles errors that occur during the execution of a procedure according to the defined handlers.
func handleError(ctx *sql.Context, runner sql.StatementRunner, stack *InterpreterStack, statements []*InterpreterOperation, counter int, err error) (int, error) {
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
		newHandlerCounter, _, _, rowIter, hErr := execOp(ctx, runner, stack, handlerOps[handlerCounter], handlerOps, nil, handlerCounter)
		if hErr != nil {
			return -1, hErr
		}
		if rowIter != nil {
			for {
				_, err = rowIter.Next(ctx)
				if err == io.EOF {
					break
				}
				if err != nil {
					return -1, err
				}
			}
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

func execOp(ctx *sql.Context, runner sql.StatementRunner, stack *InterpreterStack, operation *InterpreterOperation, statements []*InterpreterOperation, asOf *ast.AsOf, counter int) (int, sql.Schema, sql.RowIter, sql.RowIter, error) {
	switch operation.OpCode {
	case OpCode_Select:
		if counter == 2 {
			print()
		}
		selectStmt := operation.PrimaryData.(*ast.Select)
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
				err = ctx.SetUserVariable(ctx, intoVar, row[i], schema[i].Type)
				if err != nil {
					return 0, nil, nil, nil, err
				}
			}
			err = stack.SetVariable(intoVar, row[i])
			if err != nil {
				err = ctx.Session.SetStoredProcParam(intoVar, row[i])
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
				stack.NewVariableWithValue(varName, varType, vars.VarType.Default)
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
				err = ctx.SetUserVariable(ctx, varName, row[i], cursor.Schema[i].Type)
				if err != nil {
					return 0, nil, nil, nil, err
				}
				continue
			}
			err = stack.SetVariable(varName, row[i])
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
		_, rowIter, _, err := runner.QueryWithBindings(ctx, "", selectStmt, nil, nil)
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

		err = stack.SetVariable(operation.Target, row[0])
		if err != nil {
			err = ctx.Session.SetStoredProcParam(operation.Target, row[0])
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
		sch, rowIter, err := query(ctx, runner, stmt.(ast.Statement))
		if err != nil {
			return 0, nil, nil, nil, err
		}
		return counter, sch, nil, rowIter, err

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
		stack.SetDatabase(dbNode.Database().Name())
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
		newCounter, sch, newSelIter, rowIter, err := execOp(subCtx, runner, stack, operation, statements, asOf, counter)
		if err != nil {
			hCounter, hErr := handleError(subCtx, runner, stack, statements, counter, err)
			if hErr != nil && hErr != io.EOF {
				return nil, nil, hErr
			}
			if hErr == io.EOF {
				newCounter = hCounter
			} else {
				newCounter = counter
			}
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
) (any, error) {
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

	// A stored function always executes as a sub-statement and cannot commit or run DDL.
	if err := subStatementOpsError(ctx, procs, statements); err != nil {
		return nil, err
	}

	return sql.RunInterpreted(ctx, func(ctx *sql.Context) (any, error) {
		// Unqualified table and routine references inside the function resolve against its defining database.
		prevDb := ctx.GetCurrentDatabase()
		if dbName != "" && !strings.EqualFold(prevDb, dbName) {
			ctx.SetCurrentDatabase(dbName)
			defer ctx.SetCurrentDatabase(prevDb)
		}

		stack := NewInterpreterStack()
		if dbName != "" {
			stack.SetDatabase(dbName)
		}
		for _, p := range params {
			stack.NewVariableWithValue(p.Name, p.Type, p.Value)
		}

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

			if operation.OpCode == OpCode_Return {
				return evalReturnOp(subCtx, runner, stack, operation, returnType)
			}

			if operation.OpCode == OpCode_Select {
				if selStmt, ok := operation.PrimaryData.(*ast.Select); ok && selStmt.Into == nil {
					return nil, sql.ErrFunctionResultSetNotAllowed.New()
				}
			}

			newCounter, _, _, rowIter, err := execOp(subCtx, runner, stack, operation, statements, nil, counter)
			if rowIter != nil {
				if drainErr := drainRowIter(subCtx, rowIter); drainErr != nil && err == nil {
					err = drainErr
				}
			}
			if err != nil {
				hCounter, hErr := handleError(subCtx, runner, stack, statements, counter, err)
				if hErr != nil && hErr != io.EOF {
					return nil, hErr
				}
				if hErr == io.EOF {
					newCounter = hCounter
				} else {
					newCounter = counter
				}
			}
			counter = newCounter
		}

		return nil, sql.ErrStoredFunctionEndedWithoutReturn.New(fnName)
	})
}

func evalReturnOp(ctx *sql.Context, runner sql.StatementRunner, stack *InterpreterStack, operation *InterpreterOperation, returnType sql.Type) (any, error) {
	stmt, err := replaceVariablesInExpr(ctx, stack, operation.PrimaryData, nil)
	if err != nil {
		return nil, err
	}

	_, rowIter, err := query(ctx, runner, stmt.(ast.Statement))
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

	converted, _, err := returnType.Convert(ctx, row[0])
	if err != nil {
		return nil, err
	}
	return converted, nil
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
