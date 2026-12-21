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

package function

import (
	"fmt"
	"math"
	"strconv"

	"github.com/cockroachdb/apd/v3"
	"github.com/dolthub/vitess/go/mysql"

	"github.com/dolthub/go-mysql-server/sql"
	"github.com/dolthub/go-mysql-server/sql/expression"
	"github.com/dolthub/go-mysql-server/sql/types"
)

// Truncate truncates a number to a specified number of decimal places.
// If D is 0, the result has no decimal point or fractional part.
// D can be negative to cause D digits left of the decimal point of the value X to become zero.
// If X or D is NULL, the function returns NULL.
// All numbers are rounded toward zero.
type Truncate struct {
	expression.BinaryExpressionStub
}

var _ sql.FunctionExpression = (*Truncate)(nil)
var _ sql.CollationCoercible = (*Truncate)(nil)

// NewTruncate returns a new Truncate expression.
func NewTruncate(ctx *sql.Context, left, right sql.Expression) sql.Expression {
	return &Truncate{expression.BinaryExpressionStub{LeftChild: left, RightChild: right}}
}

const TruncateFunctionName = "truncate"

// FunctionName implements sql.FunctionExpression
func (t *Truncate) FunctionName() string {
	return TruncateFunctionName
}

// Description implements sql.FunctionExpression
func (t *Truncate) Description() string {
	return "truncate to specified number of decimal places"
}

// Children implements the Expression interface.
func (t *Truncate) Children() []sql.Expression {
	return t.BinaryExpressionStub.Children()
}

// Eval implements the Expression interface.
func (t *Truncate) Eval(ctx *sql.Context, row sql.Row) (interface{}, error) {
	// Evaluate the value to truncate
	val, err := t.LeftChild.Eval(ctx, row)
	if err != nil || val == nil {
		return nil, err
	}
	lType := t.LeftChild.Type(ctx)
	warned := false
	// Convert to DOUBLE first to match MySQL warning behavior
	_, _, err = types.TypeAwareConversion(ctx, val, lType, types.Float64)
	if err != nil && sql.ErrTruncatedIncorrect.Is(err) {
		warned = true
		ctx.Warn(mysql.ERTruncatedWrongValue, "%s", err.Error())
	}

	// Then convert to decimal for truncation logic
	origVal := val
	val, _, err = types.TypeAwareConversion(ctx, val, lType, types.InternalDecimalType)
	if err != nil && sql.ErrTruncatedIncorrect.Is(err) && !warned {
		ctx.Warn(mysql.ERTruncatedWrongValue, "%s", err.Error())
	}

	// Evaluate the precision
	scale, err := t.RightChild.Eval(ctx, row)
	if err != nil || scale == nil {
		return nil, err
	}
	scale, _, err = types.TypeAwareConversion(ctx, scale, t.RightChild.Type(ctx), types.Int32)
	if err != nil {
		if !sql.ErrTruncatedIncorrect.Is(err) {
			return nil, err
		}
		ctx.Warn(mysql.ERTruncatedWrongValue, "%s", err.Error())
	}
	s := scale.(int32)

	dec, ok := val.(*apd.Decimal)
	if !ok {
		// Only floating point values, and strings holding them, are too large for a DECIMAL.
		f, _, err := types.TypeAwareConversion(ctx, origVal, lType, types.Float64)
		if err != nil && !sql.ErrTruncatedIncorrect.Is(err) {
			return nil, err
		}
		return truncateFloat64(f.(float64), s), nil
	}

	if s > 0 {
		// if it's positive, it's to the right
		if s > types.DecimalTypeMaxScale {
			s = types.DecimalTypeMaxScale
		}
	} else {
		// if it's negative, it's to the left
		if s < -types.DecimalTypeMaxPrecision {
			s = -types.DecimalTypeMaxPrecision
		}
	}

	var res interface{}

	// Truncate the decimal value
	tmp := types.DecimalTruncate(dec, s)

	// Convert truncated value back to the appropriate type
	if types.IsSigned(lType) {
		res, _, err = types.Int64.Convert(ctx, tmp)
	} else if types.IsUnsigned(lType) {
		res, _, err = types.Uint64.Convert(ctx, tmp)
	} else if types.IsFloat(lType) {
		res, _, err = types.Float64.Convert(ctx, tmp)
	} else if types.IsDecimal(lType) {
		res = tmp
	} else if types.IsTextBlob(lType) {
		res, _, err = types.Float64.Convert(ctx, tmp)
	} else {
		res, _, err = types.Float64.Convert(ctx, tmp)
	}
	if err != nil && sql.ErrTruncatedIncorrect.Is(err) {
		ctx.Warn(mysql.ERTruncatedWrongValue, "%s", err.Error())
		err = nil
	}

	return res, err
}

// truncateFloat64 truncates |f|, a value too large for a DECIMAL, to |scale| decimal places toward zero. It follows
// the arithmetic MySQL uses for DOUBLE arguments, so that the results match.
func truncateFloat64(f float64, scale int32) float64 {
	places := int64(scale)
	if places < 0 {
		places = -places
	}
	pow := math.Inf(1)
	if places <= 308 {
		pow, _ = strconv.ParseFloat("1e"+strconv.FormatInt(places, 10), 64)
	}

	if scale < 0 {
		if math.IsInf(pow, 0) {
			return 0
		}
		return math.Trunc(f/pow) * pow
	}
	if math.IsInf(f*pow, 0) {
		return f
	}
	return math.Trunc(f*pow) / pow
}

// IsNullable implements the Expression interface.
func (t *Truncate) IsNullable(ctx *sql.Context) bool {
	return t.LeftChild.IsNullable(ctx) || t.RightChild.IsNullable(ctx)
}

func (t *Truncate) String() string {
	return fmt.Sprintf("%s(%s,%s)", t.FunctionName(), t.LeftChild.String(), t.RightChild.String())
}

// Resolved implements the Expression interface.
func (t *Truncate) Resolved() bool {
	return t.LeftChild.Resolved() && t.RightChild.Resolved()
}

// Type implements the Expression interface.
func (t *Truncate) Type(ctx *sql.Context) sql.Type {
	return numericRetType(t.LeftChild.Type(ctx))
}

// CollationCoercibility implements the interface sql.CollationCoercible.
func (*Truncate) CollationCoercibility(*sql.Context) (collation sql.CollationID, coercibility byte) {
	return sql.Collation_binary, 5
}

// WithChildren implements the Expression interface.
func (t *Truncate) WithChildren(ctx *sql.Context, children ...sql.Expression) (sql.Expression, error) {
	if len(children) != 2 {
		return nil, sql.ErrInvalidChildrenNumber.New(t, len(children), 2)
	}
	return NewTruncate(ctx, children[0], children[1]), nil
}
