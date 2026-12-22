// Copyright 2026 Dolthub, Inc.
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
	"fmt"
	"strings"
	"time"

	ast "github.com/dolthub/vitess/go/vt/sqlparser"

	"github.com/dolthub/go-mysql-server/sql"
	"github.com/dolthub/go-mysql-server/sql/types"
)

// StoredFunctionParam represents a parameter of a stored function.
type StoredFunctionParam struct {
	Name string
	Type sql.Type
}

// CompiledStoredFunction holds the parsed metadata and bytecode operations of a MySQL stored function.
type CompiledStoredFunction struct {
	Name            string
	DbName          string
	Definer         string
	Params          []StoredFunctionParam
	ReturnType      sql.Type
	Characteristics []ast.Characteristic
	SecurityInvoker bool
	IsDeterministic bool
	Comment         string
	CreateStatement string
	BodyString      string
	CreatedAt       time.Time
	ModifiedAt      time.Time
	SqlMode         string
	Ops             []*InterpreterOperation
}

// CompileStoredFunction parses and compiles a StoredFunctionDetails into a CompiledStoredFunction.
func CompileStoredFunction(ctx *sql.Context, dbName string, sfd sql.StoredFunctionDetails) (*CompiledStoredFunction, error) {
	opts := sql.NewSqlModeFromString(sfd.SqlMode).ParserOptions()
	stmt, err := ast.ParseWithOptions(ctx, sfd.CreateStatement, opts)
	if err != nil {
		return nil, sql.ErrFunctionCreateStatementInvalid.New(sfd.CreateStatement)
	}

	ddl, ok := stmt.(*ast.DDL)
	if !ok || ddl.FunctionSpec == nil {
		return nil, sql.ErrFunctionCreateStatementInvalid.New(sfd.CreateStatement)
	}

	spec := ddl.FunctionSpec
	params := make([]StoredFunctionParam, 0, len(spec.Params))
	for _, p := range spec.Params {
		paramType, err := types.ColumnTypeToType(&p.Type)
		if err != nil {
			return nil, err
		}

		params = append(params, StoredFunctionParam{
			Name: p.Name,
			Type: paramType,
		})
	}

	returnType, err := types.ColumnTypeToType(&spec.ReturnType)
	if err != nil {
		return nil, err
	}

	ops, err := Parse(spec.Body)
	if err != nil {
		return nil, err
	}

	var isDeterministic bool
	var securityInvoker bool
	var comment string
	for _, ch := range spec.Characteristics {
		switch ch.Type {
		case ast.CharacteristicValue_Deterministic:
			isDeterministic = true
		case ast.CharacteristicValue_NotDeterministic:
			isDeterministic = false
		case ast.CharacteristicValue_SqlSecurityInvoker:
			securityInvoker = true
		case ast.CharacteristicValue_Comment:
			comment = ch.Comment
		}
	}

	var bodyStr string
	if ddl.SubStatementPositionStart >= 0 &&
		ddl.SubStatementPositionEnd >= ddl.SubStatementPositionStart &&
		ddl.SubStatementPositionEnd <= len(sfd.CreateStatement) {
		bodyStr = strings.TrimSpace(sfd.CreateStatement[ddl.SubStatementPositionStart:ddl.SubStatementPositionEnd])
	}

	name := sfd.Name
	if name == "" {
		name = spec.FuncName.Name.String()
	}

	return &CompiledStoredFunction{
		Name:            name,
		DbName:          dbName,
		Definer:         spec.Definer,
		Params:          params,
		ReturnType:      returnType,
		Characteristics: spec.Characteristics,
		SecurityInvoker: securityInvoker,
		IsDeterministic: isDeterministic,
		Comment:         comment,
		CreateStatement: sfd.CreateStatement,
		BodyString:      bodyStr,
		CreatedAt:       sfd.CreatedAt,
		ModifiedAt:      sfd.ModifiedAt,
		SqlMode:         sfd.SqlMode,
		Ops:             ops,
	}, nil
}

// StoredFunctionCall is a sql.Expression representing an invocation of a user-defined stored function.
type StoredFunctionCall struct {
	fn         *CompiledStoredFunction
	args       []sql.Expression
	runner     sql.StatementRunner
	procs      sql.ExternalStoredProcedureProvider
	usedTables []TableRef
	qualified  bool
}

var _ sql.Expression = (*StoredFunctionCall)(nil)
var _ sql.FunctionExpression = (*StoredFunctionCall)(nil)
var _ sql.NonDeterministicExpression = (*StoredFunctionCall)(nil)
var _ sql.CollationCoercible = (*StoredFunctionCall)(nil)
var _ InterpreterExpr = (*StoredFunctionCall)(nil)

// NewStoredFunctionCall creates a new StoredFunctionCall expression.
func NewStoredFunctionCall(
	fn *CompiledStoredFunction,
	args []sql.Expression,
	procs sql.ExternalStoredProcedureProvider,
) *StoredFunctionCall {
	return &StoredFunctionCall{
		fn:    fn,
		args:  args,
		procs: procs,
	}
}

// WithQualifiedName returns a copy of this call that prints with its function's database name, for a call that was
// written with one.
func (c *StoredFunctionCall) WithQualifiedName() *StoredFunctionCall {
	cp := *c
	cp.qualified = true
	return &cp
}

// Resolved implements sql.Expression.
func (c *StoredFunctionCall) Resolved() bool {
	for _, arg := range c.args {
		if !arg.Resolved() {
			return false
		}
	}
	return true
}

// String implements fmt.Stringer / sql.Expression.
func (c *StoredFunctionCall) String() string {
	argStrs := make([]string, len(c.args))
	for i, arg := range c.args {
		argStrs[i] = arg.String()
	}

	if c.qualified && c.fn.DbName != "" {
		return fmt.Sprintf("%s.%s(%s)", c.fn.DbName, c.fn.Name, strings.Join(argStrs, ", "))
	}
	return fmt.Sprintf("%s(%s)", c.fn.Name, strings.Join(argStrs, ", "))
}

// DebugString implements sql.DebugStringer.
func (c *StoredFunctionCall) DebugString(ctx *sql.Context) string {
	return c.String()
}

// Type implements sql.Expression.
func (c *StoredFunctionCall) Type(ctx *sql.Context) sql.Type {
	return c.fn.ReturnType
}

// IsNullable implements sql.Expression.
func (c *StoredFunctionCall) IsNullable(ctx *sql.Context) bool {
	return true
}

// Children implements sql.Expression.
func (c *StoredFunctionCall) Children() []sql.Expression {
	return c.args
}

// WithChildren implements sql.Expression.
func (c *StoredFunctionCall) WithChildren(ctx *sql.Context, children ...sql.Expression) (sql.Expression, error) {
	if len(children) != len(c.args) {
		return nil, sql.ErrInvalidChildrenNumber.New(c, len(children), len(c.args))
	}
	cp := *c
	cp.args = children
	return &cp, nil
}

// FunctionName implements sql.FunctionExpression.
func (c *StoredFunctionCall) FunctionName() string {
	return c.fn.Name
}

// Description implements sql.FunctionExpression.
func (c *StoredFunctionCall) Description() string {
	return fmt.Sprintf("user-defined stored function %s", c.fn.Name)
}

// IsNonDeterministic implements sql.NonDeterministicExpression.
func (c *StoredFunctionCall) IsNonDeterministic() bool {
	return !c.fn.IsDeterministic
}

// IsVolatile implements [sql.VolatileExpression].
func (c *StoredFunctionCall) IsVolatile() bool {
	return c.IsNonDeterministic()
}

// CollationCoercibility implements sql.CollationCoercible.
func (c *StoredFunctionCall) CollationCoercibility(ctx *sql.Context) (sql.CollationID, byte) {
	if st, ok := c.fn.ReturnType.(sql.StringType); ok {
		return st.Collation(), 4
	}
	return sql.Collation_binary, 5
}

// DatabaseName returns the defining database name for this stored function call.
func (c *StoredFunctionCall) DatabaseName() string {
	return c.fn.DbName
}

// SetStatementRunner implements InterpreterExpr.
func (c *StoredFunctionCall) SetStatementRunner(ctx *sql.Context, runner sql.StatementRunner) sql.Expression {
	cp := *c
	cp.runner = runner
	return &cp
}

// SetUsedTables attaches the normalized tables referenced by the invoking statement so DML inside
// the function can reject writes to tables already in use by the caller.
func (c *StoredFunctionCall) SetUsedTables(tables []TableRef) sql.Expression {
	cp := *c
	cp.usedTables = tables
	return &cp
}

// Eval implements sql.Expression.
func (c *StoredFunctionCall) Eval(ctx *sql.Context, row sql.Row) (any, error) {
	params := make([]FunctionParamValue, len(c.fn.Params))
	for i, p := range c.fn.Params {
		val, err := c.args[i].Eval(ctx, row)
		if err != nil {
			return nil, err
		}

		if val != nil {
			converted, _, err := types.ConvertTemporalForStringTarget(ctx, val, c.args[i].Type(ctx), p.Type)
			if err != nil {
				return nil, err
			}
			val = converted
		}

		params[i] = FunctionParamValue{
			Name:  p.Name,
			Type:  p.Type,
			Value: val,
		}
	}

	return CallFunction(
		ctx,
		c.runner,
		c.fn.DbName,
		c.fn.Name,
		params,
		c.fn.ReturnType,
		c.fn.Ops,
		c.procs,
		c.usedTables,
	)
}

// ResolveStoredFunction resolves a MySQL stored function from the given DatabaseProvider using the standard
// sql.FunctionProvider contract. Both GMS's in-memory provider and Dolt's provider delegate to this helper. A stored
// function always belongs to a database, so it isn't found when |schema| is empty.
func ResolveStoredFunction(ctx *sql.Context, pro sql.DatabaseProvider, schema, name string) (sql.Function, bool) {
	if ctx == nil || pro == nil || schema == "" {
		return nil, false
	}

	db, err := pro.Database(ctx, schema)
	if err != nil {
		return nil, false
	}

	sfdb, ok := db.(sql.StoredFunctionDatabase)
	if !ok {
		return nil, false
	}

	sfd, found, err := sfdb.GetStoredFunction(ctx, name)
	if err != nil {
		return sql.FunctionN{
			Name: name,
			Fn: func(_ *sql.Context, _ ...sql.Expression) (sql.Expression, error) {
				return nil, err
			},
		}, true
	}
	if !found {
		return nil, false
	}

	procs, _ := pro.(sql.ExternalStoredProcedureProvider)

	return sql.FunctionN{
		Name: name,
		Fn: func(ctx *sql.Context, args ...sql.Expression) (sql.Expression, error) {
			compiled, err := CompileStoredFunction(ctx, db.Name(), sfd)
			if err != nil {
				return nil, err
			}

			if len(args) != len(compiled.Params) {
				qualName := fmt.Sprintf("%s.%s", db.Name(), compiled.Name)
				return nil, sql.ErrStoredFunctionIncorrectArgs.New(qualName, len(compiled.Params), len(args))
			}

			return NewStoredFunctionCall(compiled, args, procs), nil
		},
	}, true
}
