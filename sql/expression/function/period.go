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

package function

import (
	"fmt"

	"github.com/dolthub/go-mysql-server/sql"
	"github.com/dolthub/go-mysql-server/sql/expression"
	"github.com/dolthub/go-mysql-server/sql/types"
)

// PeriodAdd implements PERIOD_ADD(P, N): adds N months to the period P, given as YYMM or YYYYMM, and returns
// YYYYMM.
type PeriodAdd struct {
	expression.BinaryExpressionStub
}

var _ sql.FunctionExpression = (*PeriodAdd)(nil)
var _ sql.CollationCoercible = (*PeriodAdd)(nil)

// NewPeriodAdd creates a new PERIOD_ADD() function.
func NewPeriodAdd(ctx *sql.Context, period, months sql.Expression) sql.Expression {
	return &PeriodAdd{expression.BinaryExpressionStub{LeftChild: period, RightChild: months}}
}

// FunctionName implements sql.FunctionExpression
func (p *PeriodAdd) FunctionName() string {
	return "period_add"
}

// Description implements sql.FunctionExpression
func (p *PeriodAdd) Description() string {
	return "adds a number of months to a period given as YYMM or YYYYMM."
}

// String implements sql.Expression
func (p *PeriodAdd) String() string {
	return fmt.Sprintf("%s(%s,%s)", p.FunctionName(), p.LeftChild, p.RightChild)
}

// Type implements sql.Expression
func (p *PeriodAdd) Type(ctx *sql.Context) sql.Type {
	return types.Int64
}

// CollationCoercibility implements sql.CollationCoercible
func (*PeriodAdd) CollationCoercibility(ctx *sql.Context) (collation sql.CollationID, coercibility byte) {
	return sql.Collation_binary, 5
}

// WithChildren implements sql.Expression
func (p *PeriodAdd) WithChildren(ctx *sql.Context, children ...sql.Expression) (sql.Expression, error) {
	if len(children) != 2 {
		return nil, sql.ErrInvalidChildrenNumber.New(p, len(children), 2)
	}
	return NewPeriodAdd(ctx, children[0], children[1]), nil
}

// Eval implements sql.Expression
func (p *PeriodAdd) Eval(ctx *sql.Context, row sql.Row) (interface{}, error) {
	period, months, err := evalPeriodArgs(ctx, row, p.LeftChild, p.RightChild)
	if err != nil || period == nil || months == nil {
		return nil, err
	}
	if !validPeriod(*period) {
		return nil, sql.ErrWrongArguments.New(p.FunctionName())
	}
	// MySQL does this sum in unsigned 64-bit arithmetic, so a result before year 0 wraps around rather than failing
	return int64(monthToPeriod(periodToMonth(uint64(*period)) + uint64(*months))), nil
}

// PeriodDiff implements PERIOD_DIFF(P1, P2): the number of months between the periods P1 and P2, given as YYMM or
// YYYYMM.
type PeriodDiff struct {
	expression.BinaryExpressionStub
}

var _ sql.FunctionExpression = (*PeriodDiff)(nil)
var _ sql.CollationCoercible = (*PeriodDiff)(nil)

// NewPeriodDiff creates a new PERIOD_DIFF() function.
func NewPeriodDiff(ctx *sql.Context, period1, period2 sql.Expression) sql.Expression {
	return &PeriodDiff{expression.BinaryExpressionStub{LeftChild: period1, RightChild: period2}}
}

// FunctionName implements sql.FunctionExpression
func (p *PeriodDiff) FunctionName() string {
	return "period_diff"
}

// Description implements sql.FunctionExpression
func (p *PeriodDiff) Description() string {
	return "returns the number of months between two periods given as YYMM or YYYYMM."
}

// String implements sql.Expression
func (p *PeriodDiff) String() string {
	return fmt.Sprintf("%s(%s,%s)", p.FunctionName(), p.LeftChild, p.RightChild)
}

// Type implements sql.Expression
func (p *PeriodDiff) Type(ctx *sql.Context) sql.Type {
	return types.Int64
}

// CollationCoercibility implements sql.CollationCoercible
func (*PeriodDiff) CollationCoercibility(ctx *sql.Context) (collation sql.CollationID, coercibility byte) {
	return sql.Collation_binary, 5
}

// WithChildren implements sql.Expression
func (p *PeriodDiff) WithChildren(ctx *sql.Context, children ...sql.Expression) (sql.Expression, error) {
	if len(children) != 2 {
		return nil, sql.ErrInvalidChildrenNumber.New(p, len(children), 2)
	}
	return NewPeriodDiff(ctx, children[0], children[1]), nil
}

// Eval implements sql.Expression
func (p *PeriodDiff) Eval(ctx *sql.Context, row sql.Row) (interface{}, error) {
	period1, period2, err := evalPeriodArgs(ctx, row, p.LeftChild, p.RightChild)
	if err != nil || period1 == nil || period2 == nil {
		return nil, err
	}
	if !validPeriod(*period1) || !validPeriod(*period2) {
		return nil, sql.ErrWrongArguments.New(p.FunctionName())
	}
	return int64(periodToMonth(uint64(*period1))) - int64(periodToMonth(uint64(*period2))), nil
}

// evalPeriodArgs evaluates both arguments as integers, rounding as MySQL does. A nil result means SQL NULL.
func evalPeriodArgs(ctx *sql.Context, row sql.Row, left, right sql.Expression) (*int64, *int64, error) {
	l, err := evalPeriodArg(ctx, row, left)
	if err != nil || l == nil {
		return nil, nil, err
	}
	r, err := evalPeriodArg(ctx, row, right)
	if err != nil || r == nil {
		return nil, nil, err
	}
	return l, r, nil
}

func evalPeriodArg(ctx *sql.Context, row sql.Row, expr sql.Expression) (*int64, error) {
	val, err := expr.Eval(ctx, row)
	if err != nil || val == nil {
		return nil, err
	}
	converted, _, err := types.Int64.Convert(ctx, val)
	if err != nil && !sql.HandleConvertWarning(ctx, err) {
		return nil, err
	}
	i, ok := converted.(int64)
	if !ok {
		return nil, nil
	}
	return &i, nil
}

// validPeriod reports whether |period| is a YYMM or YYYYMM value with a month from 1 to 12, as MySQL requires.
func validPeriod(period int64) bool {
	return period > 0 && period%100 != 0 && period%100 <= 12
}

// periodToMonth converts a YYMM or YYYYMM period to a count of months. Two-digit years below 70 are 20YY, the rest
// 19YY.
func periodToMonth(period uint64) uint64 {
	if period == 0 {
		return 0
	}
	year := period / 100
	if year < 70 {
		year += 2000
	} else if year < 100 {
		year += 1900
	}
	return year*12 + period%100 - 1
}

// monthToPeriod converts a count of months back to a YYYYMM period.
func monthToPeriod(month uint64) uint64 {
	if month == 0 {
		return 0
	}
	year := month / 12
	if year < 100 {
		if year < 70 {
			year += 2000
		} else {
			year += 1900
		}
	}
	return year*100 + month%12 + 1
}
