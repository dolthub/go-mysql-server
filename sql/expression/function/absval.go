// Copyright 2020-2021 Dolthub, Inc.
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

	"github.com/cockroachdb/apd/v3"
	"github.com/dolthub/vitess/go/mysql"

	"github.com/dolthub/go-mysql-server/sql"
	"github.com/dolthub/go-mysql-server/sql/expression"
	"github.com/dolthub/go-mysql-server/sql/types"
)

// AbsVal is a function that takes the absolute value of a number
type AbsVal struct {
	expression.UnaryExpressionStub
}

var _ sql.FunctionExpression = (*AbsVal)(nil)
var _ sql.CollationCoercible = (*AbsVal)(nil)

// NewAbsVal creates a new AbsVal expression.
func NewAbsVal(ctx *sql.Context, e sql.Expression) sql.Expression {
	return &AbsVal{expression.UnaryExpressionStub{Child: e}}
}

// FunctionName implements sql.FunctionExpression
func (t *AbsVal) FunctionName() string {
	return "abs"
}

// Description implements sql.FunctionExpression
func (t *AbsVal) Description() string {
	return "returns the absolute value of an expression."
}

// Eval implements the Expression interface.
func (t *AbsVal) Eval(ctx *sql.Context, row sql.Row) (interface{}, error) {
	val, err := t.Child.Eval(ctx, row)

	if err != nil {
		return nil, err
	}

	if val == nil {
		return nil, nil
	}

	// Fucking Golang
	switch x := val.(type) {
	case uint, uint64, uint32, uint16, uint8:
		return x, nil
	case int:
		return absInt64(int64(x), t.FunctionName())
	case int64:
		return absInt64(x, t.FunctionName())
	case int32:
		return absInt64(int64(x), t.FunctionName())
	case int16:
		return absInt64(int64(x), t.FunctionName())
	case int8:
		return absInt64(int64(x), t.FunctionName())
	case float64:
		return math.Abs(x), nil
	case float32:
		if x < 0 {
			return -x, nil
		} else {
			return x, nil
		}
	case *apd.Decimal:
		res := new(apd.Decimal)
		return res.Abs(x), nil
	case bool:
		if x {
			return 1, nil
		}
		return 0, nil
	default:
		v, _, err := types.TypeAwareConversion(ctx, val, t.Child.Type(ctx), types.Float64)
		if err != nil {
			if !sql.ErrTruncatedIncorrect.Is(err) {
				return nil, err
			}
			ctx.Warn(mysql.ERTruncatedWrongValue, "%s", err.Error())
		}
		return math.Abs(v.(float64)), nil
	}
}

// String implements the fmt.Stringer interface.
func (t *AbsVal) String() string {
	return fmt.Sprintf("%s(%s)", t.FunctionName(), t.Child.String())
}

func (t *AbsVal) DebugString(ctx *sql.Context) string {
	return fmt.Sprintf("%s(%s)", t.FunctionName(), sql.DebugString(ctx, t.Child))
}

// IsNullable implements the Expression interface.
func (t *AbsVal) IsNullable(ctx *sql.Context) bool {
	return t.Child.IsNullable(ctx)
}

// WithChildren implements the Expression interface.
func (t *AbsVal) WithChildren(ctx *sql.Context, children ...sql.Expression) (sql.Expression, error) {
	if len(children) != 1 {
		return nil, sql.ErrInvalidChildrenNumber.New(t, len(children), 1)
	}
	return NewAbsVal(ctx, children[0]), nil
}

// absInt64 returns the absolute value of x as an int64. Signed integer
// arguments are widened to BIGINT, matching MySQL's ABS return type, so the
// smallest value of narrower integer types can be represented.
func absInt64(x int64, functionName string) (int64, error) {
	if x == math.MinInt64 {
		return 0, sql.ErrValueOutOfRange.New("BIGINT", functionName)
	}
	if x < 0 {
		return -x, nil
	}
	return x, nil
}

// Type implements the Expression interface.
func (t *AbsVal) Type(ctx *sql.Context) sql.Type {
	typ := t.Child.Type(ctx)
	if types.IsNumber(typ) {
		if types.IsSigned(typ) {
			return types.Int64
		}
		return typ
	}
	return types.Float64
}

// CollationCoercibility implements the interface sql.CollationCoercible.
func (*AbsVal) CollationCoercibility(ctx *sql.Context) (collation sql.CollationID, coercibility byte) {
	return sql.Collation_binary, 5
}
