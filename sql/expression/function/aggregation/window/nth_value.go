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
)

type NthValue struct {
	Child  sql.Expression
	window *sql.WindowDefinition
	n      int
	id     sql.ColumnId
}

var _ sql.FunctionExpression = (*NthValue)(nil)
var _ sql.WindowAggregation = (*NthValue)(nil)
var _ sql.WindowAdaptableExpression = (*NthValue)(nil)
var _ sql.CollationCoercible = (*NthValue)(nil)

// NewNthValue creates a new NthValue node. The row number is constrained to a positive integer expression.Literal.
func NewNthValue(e ...sql.Expression) (*NthValue, error) {
	if len(e) != 2 {
		return nil, sql.ErrInvalidArgumentNumber.New("NTH_VALUE", 2, len(e))
	}
	n, err := expression.LiteralToInt(e[1])
	if err != nil || n == 0 {
		return nil, sql.ErrInvalidArgument.New("NTH_VALUE")
	}
	return &NthValue{Child: e[0], n: n}, nil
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
	return f.Child.Resolved() && windowResolved(f.window)
}

func (f *NthValue) String() string {
	sb := strings.Builder{}
	sb.WriteString(fmt.Sprintf("nth_value(%s, %d)", f.Child.String(), f.n))
	if f.window != nil {
		sb.WriteString(" ")
		sb.WriteString(f.window.String())
	}
	return sb.String()
}

func (f *NthValue) DebugString(ctx *sql.Context) string {
	sb := strings.Builder{}
	sb.WriteString(fmt.Sprintf("nth_value(%s, %d)", sql.DebugString(ctx, f.Child), f.n))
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

// CollationCoercibility implements the interface sql.CollationCoercible.
func (f *NthValue) CollationCoercibility(ctx *sql.Context) (collation sql.CollationID, coercibility byte) {
	return sql.GetCoercibility(ctx, f.Child)
}

// IsNullable implements sql.Expression
func (f *NthValue) IsNullable(ctx *sql.Context) bool {
	// the frame can have fewer than N rows
	return true
}

// Eval implements sql.Expression
func (f *NthValue) Eval(ctx *sql.Context, row sql.Row) (interface{}, error) {
	return nil, sql.ErrWindowUnsupported.New(f.FunctionName())
}

// Children implements sql.Expression
func (f *NthValue) Children() []sql.Expression {
	return append(f.window.ToExpressions(), f.Child)
}

// WithChildren implements sql.Expression
func (f *NthValue) WithChildren(ctx *sql.Context, children ...sql.Expression) (sql.Expression, error) {
	expected := f.window.ExpressionsLen() + 1
	if len(children) != expected {
		return nil, sql.ErrInvalidChildrenNumber.New(f, len(children), expected)
	}

	nf := *f
	window, err := f.window.FromExpressions(ctx, children[:len(children)-1])
	if err != nil {
		return nil, err
	}

	nf.Child = children[len(children)-1]
	nf.window = window

	return &nf, nil
}

// WithWindow implements sql.WindowAggregation
func (f *NthValue) WithWindow(ctx *sql.Context, window *sql.WindowDefinition) sql.WindowAdaptableExpression {
	nr := *f
	nr.window = window
	return &nr
}

func (f *NthValue) NewWindowFunction(ctx *sql.Context) (sql.WindowFunction, error) {
	c, err := transform.Clone(ctx, f.Child)
	if err != nil {
		return nil, err
	}
	return aggregation.NewNthValueAgg(c, f.n).WithWindow(ctx, f.window)
}
