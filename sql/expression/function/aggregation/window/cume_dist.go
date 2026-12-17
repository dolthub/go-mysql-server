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
func (p *CumeDist) Id() sql.ColumnId {
	return p.id
}

// WithId implements sql.IdExpression
func (p *CumeDist) WithId(id sql.ColumnId) sql.IdExpression {
	ret := *p
	ret.id = id
	return &ret
}

// Description implements sql.FunctionExpression
func (p *CumeDist) Description() string {
	return "returns cumulative distribution value."
}

// Window implements sql.WindowExpression
func (p *CumeDist) Window() *sql.WindowDefinition {
	return p.window
}

func (p *CumeDist) Resolved() bool {
	return windowResolved(p.window)
}

func (p *CumeDist) String() string {
	sb := strings.Builder{}
	sb.WriteString("cume_dist()")
	if p.window != nil {
		sb.WriteString(" ")
		sb.WriteString(p.window.String())
	}
	return sb.String()
}

func (p *CumeDist) DebugString(ctx *sql.Context) string {
	sb := strings.Builder{}
	sb.WriteString("cume_dist()")
	if p.window != nil {
		sb.WriteString(" ")
		sb.WriteString(sql.DebugString(ctx, p.window))
	}
	return sb.String()
}

// FunctionName implements sql.FunctionExpression
func (p *CumeDist) FunctionName() string {
	return "CUME_DIST"
}

// Type implements sql.Expression
func (p *CumeDist) Type(ctx *sql.Context) sql.Type {
	return types.Float64
}

// CollationCoercibility implements the interface sql.CollationCoercible.
func (*CumeDist) CollationCoercibility(ctx *sql.Context) (collation sql.CollationID, coercibility byte) {
	return sql.Collation_binary, 5
}

// IsNullable implements sql.Expression
func (p *CumeDist) IsNullable(ctx *sql.Context) bool {
	return false
}

// Eval implements sql.Expression
func (p *CumeDist) Eval(ctx *sql.Context, row sql.Row) (interface{}, error) {
	return nil, sql.ErrWindowUnsupported.New(p.FunctionName())
}

// Children implements sql.Expression
func (p *CumeDist) Children() []sql.Expression {
	return p.window.ToExpressions()
}

// WithChildren implements sql.Expression
func (p *CumeDist) WithChildren(ctx *sql.Context, children ...sql.Expression) (sql.Expression, error) {
	window, err := p.window.FromExpressions(ctx, children)
	if err != nil {
		return nil, err
	}

	return p.WithWindow(ctx, window), nil
}

// WithWindow implements sql.WindowAggregation
func (p *CumeDist) WithWindow(ctx *sql.Context, window *sql.WindowDefinition) sql.WindowAdaptableExpression {
	nr := *p
	nr.window = window
	return &nr
}

func (p *CumeDist) NewWindowFunction(ctx *sql.Context) (sql.WindowFunction, error) {
	return aggregation.NewCumeDist(p.window.OrderBy.ToExpressions()), nil
}
