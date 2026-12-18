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
	"strings"

	"github.com/dolthub/go-mysql-server/sql"
	"github.com/dolthub/go-mysql-server/sql/expression/function/aggregation"
	"github.com/dolthub/go-mysql-server/sql/types"
)

type CumeDist struct {
	window *sql.WindowDefinition
	id     sql.ColumnId
}

var _ sql.FunctionExpression = (*CumeDist)(nil)
var _ sql.WindowAggregation = (*CumeDist)(nil)
var _ sql.WindowAdaptableExpression = (*CumeDist)(nil)
var _ sql.CollationCoercible = (*CumeDist)(nil)

func NewCumeDist(ctx *sql.Context) sql.Expression {
	return &CumeDist{}
}

// Id implements sql.IdExpression
func (c *CumeDist) Id() sql.ColumnId {
	return c.id
}

// WithId implements sql.IdExpression
func (c *CumeDist) WithId(id sql.ColumnId) sql.IdExpression {
	ret := *c
	ret.id = id
	return &ret
}

// Description implements sql.FunctionExpression
func (c *CumeDist) Description() string {
	return "returns the cumulative distribution of a value within a group of values."
}

// Window implements sql.WindowExpression
func (c *CumeDist) Window() *sql.WindowDefinition {
	return c.window
}

func (c *CumeDist) Resolved() bool {
	return windowResolved(c.window)
}

func (c *CumeDist) String() string {
	sb := strings.Builder{}
	sb.WriteString("cume_dist()")
	if c.window != nil {
		sb.WriteString(" ")
		sb.WriteString(c.window.String())
	}
	return sb.String()
}

func (c *CumeDist) DebugString(ctx *sql.Context) string {
	sb := strings.Builder{}
	sb.WriteString("cume_dist()")
	if c.window != nil {
		sb.WriteString(" ")
		sb.WriteString(sql.DebugString(ctx, c.window))
	}
	return sb.String()
}

// FunctionName implements sql.FunctionExpression
func (c *CumeDist) FunctionName() string {
	return "CUME_DIST"
}

// Type implements sql.Expression
func (c *CumeDist) Type(ctx *sql.Context) sql.Type {
	return types.Float64
}

// CollationCoercibility implements sql.CollationCoercible
func (*CumeDist) CollationCoercibility(ctx *sql.Context) (collation sql.CollationID, coercibility byte) {
	return sql.Collation_binary, 5
}

// IsNullable implements sql.Expression
func (c *CumeDist) IsNullable(ctx *sql.Context) bool {
	return false
}

// Eval implements sql.Expression
func (c *CumeDist) Eval(ctx *sql.Context, row sql.Row) (interface{}, error) {
	return nil, sql.ErrWindowUnsupported.New(c.FunctionName())
}

// Children implements sql.Expression
func (c *CumeDist) Children() []sql.Expression {
	return c.window.ToExpressions()
}

// WithChildren implements sql.Expression
func (c *CumeDist) WithChildren(ctx *sql.Context, children ...sql.Expression) (sql.Expression, error) {
	window, err := c.window.FromExpressions(ctx, children)
	if err != nil {
		return nil, err
	}

	return c.WithWindow(ctx, window), nil
}

// WithWindow implements sql.WindowAdaptableExpression
func (c *CumeDist) WithWindow(ctx *sql.Context, window *sql.WindowDefinition) sql.WindowAdaptableExpression {
	nc := *c
	nc.window = window
	return &nc
}

func (c *CumeDist) NewWindowFunction(ctx *sql.Context) (sql.WindowFunction, error) {
	var orderBy []sql.Expression
	if c.window != nil {
		orderBy = c.window.OrderBy.ToExpressions()
	}
	return aggregation.NewCumeDist(orderBy), nil
}
