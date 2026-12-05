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

// validPeriod reports whether |p| is a period in YYMM or YYYYMM format with a month from 1 to 12.
func validPeriod(p int64) bool {
	return p > 0 && p%100 > 0 && p%100 <= 12
}

// periodToMonths converts a valid period to a month count, mapping two-digit years like YEAR does.
func periodToMonths(p int64) int64 {
	year := int64(types.TwoDigitYear(int(p / 100)))
	return year*12 + p%100 - 1
}

// monthsToPeriod converts a month count back to a YYYYMM period. A count of 0 gives 0.
func monthsToPeriod(m int64) int64 {
	if m == 0 {
		return 0
	}
	year := int64(types.TwoDigitYear(int(m / 12)))
	return year*100 + m%12 + 1
}

// PeriodAdd adds N months to a period in YYMM or YYYYMM format and returns a YYYYMM period.
type PeriodAdd struct {
	expression.BinaryExpressionStub
}

var _ sql.FunctionExpression = (*PeriodAdd)(nil)
var _ sql.CollationCoercible = (*PeriodAdd)(nil)

// NewPeriodAdd returns a new PERIOD_ADD expression from |period| and |months| arguments.
func NewPeriodAdd(ctx *sql.Context, period, months sql.Expression) sql.Expression {
	return &PeriodAdd{expression.BinaryExpressionStub{LeftChild: period, RightChild: months}}
}

// FunctionName implements [sql.FunctionExpression].
func (p *PeriodAdd) FunctionName() string { return "period_add" }

// Description implements [sql.FunctionExpression].
func (p *PeriodAdd) Description() string {
	return "adds a number of months to a period in YYMM or YYYYMM format."
}

// Type implements [sql.Expression].
func (p *PeriodAdd) Type(ctx *sql.Context) sql.Type { return types.Int64 }

// CollationCoercibility implements [sql.CollationCoercible].
func (p *PeriodAdd) CollationCoercibility(ctx *sql.Context) (collation sql.CollationID, coercibility byte) {
	return sql.Collation_binary, 5
}

// IsNullable implements [sql.Expression].
func (p *PeriodAdd) IsNullable(ctx *sql.Context) bool { return true }

// String implements [fmt.Stringer].
func (p *PeriodAdd) String() string {
	return fmt.Sprintf("PERIOD_ADD(%s, %s)", p.LeftChild, p.RightChild)
}

// WithChildren implements [sql.Expression].
func (p *PeriodAdd) WithChildren(ctx *sql.Context, children ...sql.Expression) (sql.Expression, error) {
	if len(children) != 2 {
		return nil, sql.ErrInvalidChildrenNumber.New(p, len(children), 2)
	}
	return NewPeriodAdd(ctx, children[0], children[1]), nil
}

// Eval implements [sql.Expression].
func (p *PeriodAdd) Eval(ctx *sql.Context, row sql.Row) (any, error) {
	period, ok, err := evalInt64(ctx, p.LeftChild, row)
	if err != nil || !ok {
		return nil, err
	}
	months, ok, err := evalInt64(ctx, p.RightChild, row)
	if err != nil || !ok {
		return nil, err
	}
	if period == 0 {
		return int64(0), nil
	}
	if !validPeriod(period) {
		return nil, sql.ErrWrongArguments.New(p.FunctionName())
	}
	total := periodToMonths(period) + months
	if total < 0 {
		return nil, sql.ErrWrongArguments.New(p.FunctionName())
	}
	return monthsToPeriod(total), nil
}

// PeriodDiff returns the number of months between two periods in YYMM or YYYYMM format.
type PeriodDiff struct {
	expression.BinaryExpressionStub
}

var _ sql.FunctionExpression = (*PeriodDiff)(nil)
var _ sql.CollationCoercible = (*PeriodDiff)(nil)

// NewPeriodDiff returns a new PERIOD_DIFF expression from |period1| and |period2| arguments.
func NewPeriodDiff(ctx *sql.Context, period1, period2 sql.Expression) sql.Expression {
	return &PeriodDiff{expression.BinaryExpressionStub{LeftChild: period1, RightChild: period2}}
}

// FunctionName implements [sql.FunctionExpression].
func (p *PeriodDiff) FunctionName() string { return "period_diff" }

// Description implements [sql.FunctionExpression].
func (p *PeriodDiff) Description() string {
	return "returns the number of months between two periods in YYMM or YYYYMM format."
}

// Type implements [sql.Expression].
func (p *PeriodDiff) Type(ctx *sql.Context) sql.Type { return types.Int64 }

// CollationCoercibility implements [sql.CollationCoercible].
func (p *PeriodDiff) CollationCoercibility(ctx *sql.Context) (collation sql.CollationID, coercibility byte) {
	return sql.Collation_binary, 5
}

// IsNullable implements [sql.Expression].
func (p *PeriodDiff) IsNullable(ctx *sql.Context) bool { return true }

// String implements [fmt.Stringer].
func (p *PeriodDiff) String() string {
	return fmt.Sprintf("PERIOD_DIFF(%s, %s)", p.LeftChild, p.RightChild)
}

// WithChildren implements [sql.Expression].
func (p *PeriodDiff) WithChildren(ctx *sql.Context, children ...sql.Expression) (sql.Expression, error) {
	if len(children) != 2 {
		return nil, sql.ErrInvalidChildrenNumber.New(p, len(children), 2)
	}
	return NewPeriodDiff(ctx, children[0], children[1]), nil
}

// Eval implements [sql.Expression].
func (p *PeriodDiff) Eval(ctx *sql.Context, row sql.Row) (any, error) {
	period1, ok, err := evalInt64(ctx, p.LeftChild, row)
	if err != nil || !ok {
		return nil, err
	}
	period2, ok, err := evalInt64(ctx, p.RightChild, row)
	if err != nil || !ok {
		return nil, err
	}
	if !validPeriod(period1) || !validPeriod(period2) {
		return nil, sql.ErrWrongArguments.New(p.FunctionName())
	}
	return periodToMonths(period1) - periodToMonths(period2), nil
}
