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

	"github.com/dolthub/vitess/go/mysql"

	"github.com/dolthub/go-mysql-server/sql"
	"github.com/dolthub/go-mysql-server/sql/expression"
	"github.com/dolthub/go-mysql-server/sql/types"
)

// PeriodAdd adds a number of months to a period in YYMM or YYYYMM format, returning a YYYYMM period.
type PeriodAdd struct {
	expression.BinaryExpressionStub
}

var _ sql.FunctionExpression = (*PeriodAdd)(nil)
var _ sql.CollationCoercible = (*PeriodAdd)(nil)

// NewPeriodAdd returns a new PERIOD_ADD expression.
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
	period, ok, err := evalPeriodArgument(ctx, p.LeftChild, row)
	if err != nil || !ok {
		return nil, err
	}
	months, ok, err := evalPeriodArgument(ctx, p.RightChild, row)
	if err != nil || !ok {
		return nil, err
	}
	if !isValidPeriod(period) {
		return nil, sql.ErrWrongArguments.New(p.FunctionName())
	}
	return int64(monthToPeriod(periodToMonth(period) + uint64(months))), nil
}

// PeriodDiff returns the number of months between two periods in YYMM or YYYYMM format.
type PeriodDiff struct {
	expression.BinaryExpressionStub
}

var _ sql.FunctionExpression = (*PeriodDiff)(nil)
var _ sql.CollationCoercible = (*PeriodDiff)(nil)

// NewPeriodDiff returns a new PERIOD_DIFF expression.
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
	period1, ok, err := evalPeriodArgument(ctx, p.LeftChild, row)
	if err != nil || !ok {
		return nil, err
	}
	period2, ok, err := evalPeriodArgument(ctx, p.RightChild, row)
	if err != nil || !ok {
		return nil, err
	}
	if !isValidPeriod(period1) || !isValidPeriod(period2) {
		return nil, sql.ErrWrongArguments.New(p.FunctionName())
	}
	return int64(periodToMonth(period1)) - int64(periodToMonth(period2)), nil
}

// evalPeriodArgument evaluates |expr| as a signed 64-bit integer the way MySQL does for period arguments: unsigned
// values are reinterpreted as signed rather than clamped. It returns false if the value is NULL.
func evalPeriodArgument(ctx *sql.Context, expr sql.Expression, row sql.Row) (int64, bool, error) {
	val, err := expr.Eval(ctx, row)
	if err != nil || val == nil {
		return 0, false, err
	}
	if unsigned, isUnsigned := val.(uint64); isUnsigned {
		return int64(unsigned), true, nil
	}
	converted, _, err := types.Int64.Convert(ctx, val)
	if err != nil {
		ctx.Warn(mysql.ERTruncatedWrongValue, "%s", err.Error())
	}
	n, ok := converted.(int64)
	return n, ok, nil
}

// isValidPeriod reports whether |period| is a positive YYMM or YYYYMM value with a month from 1 to 12.
func isValidPeriod(period int64) bool {
	month := period % 100
	return period > 0 && month >= 1 && month <= 12
}

// periodToMonth converts a period to a count of months since year 0. Two-digit years below 70 are in the 2000s, and
// other two-digit years are in the 1900s. Arithmetic wraps like MySQL's unsigned 64-bit math.
func periodToMonth(period int64) uint64 {
	year := uint64(period) / 100
	year = expandTwoDigitPeriodYear(year)
	return year*12 + uint64(period)%100 - 1
}

// monthToPeriod converts a count of months since year 0 back to a YYYYMM period. Zero months maps to period 0.
func monthToPeriod(month uint64) uint64 {
	if month == 0 {
		return 0
	}
	year := expandTwoDigitPeriodYear(month / 12)
	return year*100 + month%12 + 1
}

func expandTwoDigitPeriodYear(year uint64) uint64 {
	switch {
	case year < 70:
		return year + 2000
	case year < 100:
		return year + 1900
	default:
		return year
	}
}
