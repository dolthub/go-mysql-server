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

package window

import (
	"fmt"
	"strings"

	"github.com/dolthub/go-mysql-server/sql"
	"github.com/dolthub/go-mysql-server/sql/expression"
	"github.com/dolthub/go-mysql-server/sql/expression/function/aggregation"
	"github.com/dolthub/go-mysql-server/sql/transform"
	"github.com/dolthub/go-mysql-server/sql/types"
)

type NthValue struct {
	Child  sql.Expression
	N      sql.Expression
	window *sql.WindowDefinition
	id     sql.ColumnId
}

var _ sql.FunctionExpression = (*NthValue)(nil)
var _ sql.WindowAggregation = (*NthValue)(nil)
var _ sql.WindowAdaptableExpression = (*NthValue)(nil)
var _ sql.CollationCoercible = (*NthValue)(nil)

func NewNthValue(ctx *sql.Context, args ...sql.Expression) (sql.Expression, error) {
	if len(args) != 2 {
		return nil, sql.ErrInvalidArgumentNumber.New("NTH_VALUE", 2, len(args))
	}
	if _, err := parseNthValueArg(ctx, args[1], true); err != nil {
		return nil, err
	}
	return &NthValue{Child: args[0], N: args[1]}, nil
}

// parseNthValueArg validates and evaluates the 1-based positive integer argument N of NTH_VALUE.
func parseNthValueArg(ctx *sql.Context, e sql.Expression, allowDeferred bool) (int64, error) {
	if e == nil {
		return 0, sql.ErrWrongArguments.New("nth_value")
	}

	var invalid, hasBindVar, deferEval bool
	sql.Inspect(ctx, e, func(_ *sql.Context, expr sql.Expression) bool {
		if expr == nil {
			return true
		}
		switch expr.(type) {
		case *expression.GetField, *expression.UnresolvedColumn, *expression.Star:
			invalid = true
			return false
		case *expression.BindVar:
			hasBindVar = true
		case *expression.ProcedureParam:
			deferEval = true
		case sql.ExpressionWithNodes:
			// Match *plan.Subquery without importing sql/plan. Correlated subqueries are rejected
			// immediately; uncorrelated subqueries defer evaluation until execution has attached a NodeExecBuilder.
			if corr, ok := expr.(interface{ Correlated() sql.ColSet }); ok && !corr.Correlated().Empty() {
				invalid = true
				return false
			}
			deferEval = true
		default:
			if nonDet, ok := expr.(sql.NonDeterministicExpression); ok && nonDet.IsNonDeterministic() {
				invalid = true
				return false
			}
		}
		return true
	})
	if invalid {
		return 0, sql.ErrWrongArguments.New("nth_value")
	}
	if hasBindVar {
		if allowDeferred {
			return 0, nil
		}
		return 0, sql.ErrWrongArguments.New("nth_value")
	}
	if deferEval && allowDeferred {
		return 0, nil
	}

	if !types.IsInteger(e.Type(ctx)) {
		return 0, sql.ErrWrongArguments.New("nth_value")
	}
	val, err := e.Eval(ctx, nil)
	if err != nil || val == nil {
		return 0, sql.ErrWrongArguments.New("nth_value")
	}
	intVal, inRange, err := types.Int64.Convert(ctx, val)
	if err != nil || inRange != sql.InRange || intVal == nil {
		return 0, sql.ErrWrongArguments.New("nth_value")
	}
	n := intVal.(int64)
	if n <= 0 {
		return 0, sql.ErrWrongArguments.New("nth_value")
	}
	return n, nil
}

// Id implements sql.IdExpression
func (f *NthValue) Id() sql.ColumnId {
	return f.id
}

// WithId implements sql.IdExpression
func (f *NthValue) WithId(id sql.ColumnId) sql.IdExpression {
	ret := *f
	ret.id = id
	return &ret
}

// Description implements sql.FunctionExpression
func (f *NthValue) Description() string {
	return "returns value of argument from N-th row of window frame."
}

// Window implements sql.WindowExpression
func (f *NthValue) Window() *sql.WindowDefinition {
	return f.window
}

// Resolved implements sql.Expression
func (f *NthValue) Resolved() bool {
	return f.Child.Resolved() && f.N.Resolved() && windowResolved(f.window)
}

func (f *NthValue) String() string {
	sb := strings.Builder{}
	sb.WriteString(fmt.Sprintf("nth_value(%s, %s)", f.Child.String(), f.N.String()))
	if f.window != nil {
		sb.WriteString(" ")
		sb.WriteString(f.window.String())
	}
	return sb.String()
}

func (f *NthValue) DebugString(ctx *sql.Context) string {
	sb := strings.Builder{}
	sb.WriteString(fmt.Sprintf("nth_value(%s, %s)", sql.DebugString(ctx, f.Child), sql.DebugString(ctx, f.N)))
	if f.window != nil {
		sb.WriteString(" ")
		sb.WriteString(sql.DebugString(ctx, f.window))
	}
	return sb.String()
}

// FunctionName implements sql.FunctionExpression
func (f *NthValue) FunctionName() string {
	return "NTH_VALUE"
}

// Type implements sql.Expression
func (f *NthValue) Type(ctx *sql.Context) sql.Type {
	return f.Child.Type(ctx)
}

// CollationCoercibility implements sql.CollationCoercible
func (f *NthValue) CollationCoercibility(ctx *sql.Context) (collation sql.CollationID, coercibility byte) {
	return sql.GetCoercibility(ctx, f.Child)
}

// IsNullable implements sql.Expression
func (f *NthValue) IsNullable(ctx *sql.Context) bool {
	return true
}

// Eval implements sql.Expression
func (f *NthValue) Eval(ctx *sql.Context, row sql.Row) (interface{}, error) {
	return nil, sql.ErrWindowUnsupported.New(f.FunctionName())
}

// Children implements sql.Expression
func (f *NthValue) Children() []sql.Expression {
	if f == nil {
		return nil
	}
	return append(f.window.ToExpressions(), f.Child, f.N)
}

// WithChildren implements sql.Expression
func (f *NthValue) WithChildren(ctx *sql.Context, children ...sql.Expression) (sql.Expression, error) {
	windowLen := 0
	if f.window != nil {
		windowLen = f.window.ExpressionsLen()
	}
	expected := windowLen + 2
	if len(children) != expected {
		return nil, sql.ErrInvalidChildrenNumber.New(f, len(children), expected)
	}

	nf := *f
	window, err := f.window.FromExpressions(ctx, children[:windowLen])
	if err != nil {
		return nil, err
	}
	if _, err := parseNthValueArg(ctx, children[windowLen+1], true); err != nil {
		return nil, err
	}

	nf.Child = children[windowLen]
	nf.N = children[windowLen+1]
	nf.window = window

	return &nf, nil
}

// WithWindow implements sql.WindowAdaptableExpression
func (f *NthValue) WithWindow(ctx *sql.Context, window *sql.WindowDefinition) sql.WindowAdaptableExpression {
	nf := *f
	nf.window = window
	return &nf
}

func (f *NthValue) NewWindowFunction(ctx *sql.Context) (sql.WindowFunction, error) {
	n, err := parseNthValueArg(ctx, f.N, false)
	if err != nil {
		return nil, err
	}
	c, err := transform.Clone(ctx, f.Child)
	if err != nil {
		return nil, err
	}
	return aggregation.NewNthValueAgg(c, n).WithWindow(ctx, f.window)
}
