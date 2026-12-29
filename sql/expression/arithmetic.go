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

package expression

import (
	"fmt"
	"math"
	"reflect"
	"regexp"
	"strconv"
	"strings"
	"time"

	"github.com/cockroachdb/apd/v3"
	"github.com/dolthub/vitess/go/mysql"
	"github.com/dolthub/vitess/go/vt/sqlparser"
	"gopkg.in/src-d/go-errors.v1"

	"github.com/dolthub/go-mysql-server/sql"
	"github.com/dolthub/go-mysql-server/sql/types"
)

var (
	// errUnableToCast means that we could not find common type for two arithemtic objects
	errUnableToCast = errors.NewKind("Unable to cast between types: %T, %T")

	// errUnableToEval means that we could not evaluate an expression
	errUnableToEval = errors.NewKind("Unable to evaluate an expression: %v %s %v")

	timeTypeRegex = regexp.MustCompile("[0-9]+")
)

func arithmeticWarning(ctx *sql.Context, errCode int, errMsg string) {
	if ctx != nil && ctx.Session != nil {
		ctx.Session.Warn(&sql.Warning{
			Level:   "Warning",
			Code:    errCode,
			Message: errMsg,
		})
	}
}

// ArithmeticOp implements an arithmetic expression. Since we had separate expressions
// for division and mod operation, we need to group all arithmetic together. Use this
// expression to define any arithmetic operation that is separately implemented from
// Arithmetic expression in the future.
type ArithmeticOp interface {
	sql.Expression
	BinaryExpression
	SetOpCount(int32)
	Operator() string
}

var _ ArithmeticOp = (*Arithmetic)(nil)
var _ sql.CollationCoercible = (*Arithmetic)(nil)

// Arithmetic expressions include plus, minus and multiplication (+, -, *) operations.
type Arithmetic struct {
	BinaryExpressionStub
	Op  string
	ops int32
	typ sql.Type
}

// NewArithmetic creates a new Arithmetic sql.Expression.
func NewArithmetic(left, right sql.Expression, op string) *Arithmetic {
	a := &Arithmetic{
		BinaryExpressionStub: BinaryExpressionStub{
			LeftChild:  left,
			RightChild: right,
		},
		Op: op,
	}
	ops := countArithmeticOps(a)
	setArithmeticOps(a, ops)
	return a
}

// NewPlus creates a new Arithmetic + sql.Expression.
func NewPlus(left, right sql.Expression) *Arithmetic {
	return NewArithmetic(left, right, sqlparser.PlusStr)
}

// NewMinus creates a new Arithmetic - sql.Expression.
func NewMinus(left, right sql.Expression) *Arithmetic {
	return NewArithmetic(left, right, sqlparser.MinusStr)
}

// NewMult creates a new Arithmetic * sql.Expression.
func NewMult(left, right sql.Expression) *Arithmetic {
	return NewArithmetic(left, right, sqlparser.MultStr)
}

func (a *Arithmetic) Operator() string {
	return a.Op
}

func (a *Arithmetic) SetOpCount(i int32) {
	a.ops = i
}

func (a *Arithmetic) String() string {
	return fmt.Sprintf("(%s %s %s)", a.LeftChild.String(), a.Op, a.RightChild.String())
}

func (a *Arithmetic) DebugString(ctx *sql.Context) string {
	return fmt.Sprintf("(%s %s %s)", sql.DebugString(ctx, a.LeftChild), a.Op, sql.DebugString(ctx, a.RightChild))
}

// IsNullable implements the sql.Expression interface.
func (a *Arithmetic) IsNullable(ctx *sql.Context) bool {
	typ := a.Type(ctx)
	if types.IsDatetimeType(typ) || types.IsTimestampType(typ) {
		return true
	}

	return a.BinaryExpressionStub.IsNullable(ctx)
}

// getReturnType returns the greatest type for given operation.
func (a *Arithmetic) getReturnType(ctx *sql.Context) sql.Type {
	// TODO: what if both BindVars? should be constant folded
	rTyp := a.RightChild.Type(ctx)
	if types.IsDeferredType(rTyp) {
		return rTyp
	}
	lTyp := a.LeftChild.Type(ctx)
	if types.IsDeferredType(lTyp) {
		return lTyp
	}

	// applies for + and - ops
	if isInterval(a.LeftChild) || isInterval(a.RightChild) {
		inputType, interval := lTyp, a.RightChild
		if isInterval(a.LeftChild) {
			inputType, interval = rTyp, a.LeftChild
		}
		// Conversion to the result type happens before applying the interval.
		// Preserve the operand's fractional seconds as well as any precision
		// introduced by the interval.
		precision := 0
		if dt, ok := inputType.(sql.DatetimeType); ok {
			precision = dt.Precision()
		}
		if i, ok := interval.(*Interval); ok {
			if strings.HasSuffix(i.Unit, "MICROSECOND") {
				precision = 6
			}
		} else {
			// External TimeDeltaExpression implementations can supply microseconds.
			precision = 6
		}
		return types.MustCreateDatetimeType(types.Datetime.Type(), precision)
	}

	if types.IsText(lTyp) || types.IsText(rTyp) {
		return types.Float64
	}

	if types.IsJSON(lTyp) || types.IsJSON(rTyp) {
		return types.Float64
	}

	if types.IsFloat(lTyp) || types.IsFloat(rTyp) {
		return types.Float64
	}

	if types.IsYear(lTyp) && types.IsYear(rTyp) {
		// MySQL just returns the largest int that fits
		return types.Uint64
	}

	// Bit types are integers
	if types.IsBit(lTyp) {
		lTyp = types.Int64
	}
	if types.IsBit(rTyp) {
		rTyp = types.Int64
	}

	// Dates are Integers
	if types.IsDateType(lTyp) {
		lTyp = types.Int64
	}
	if types.IsDateType(rTyp) {
		rTyp = types.Int64
	}

	// Datetime(0)/Timestamp(0) and Time(0) are treated as Int64, otherwise as Decimal
	if types.IsDatetimeType(lTyp) || types.IsTimestampType(lTyp) {
		if dtType, ok := lTyp.(sql.DatetimeType); ok {
			scale := uint8(dtType.Precision())
			if scale == 0 {
				lTyp = types.Int64
			} else {
				lTyp = types.MustCreateDecimalType(types.DecimalTypeMaxPrecision, scale)
			}
		}
	} else if timeType, ok := lTyp.(types.TimeType); ok {
		scale := uint8(timeType.Precision())
		if scale == 0 {
			lTyp = types.Int64
		} else {
			lTyp = types.MustCreateDecimalType(types.DecimalTypeMaxPrecision, scale)
		}
	}
	if types.IsDatetimeType(rTyp) || types.IsTimestampType(rTyp) {
		if dtType, ok := rTyp.(sql.DatetimeType); ok {
			scale := uint8(dtType.Precision())
			if scale == 0 {
				rTyp = types.Int64
			} else {
				rTyp = types.MustCreateDecimalType(types.DecimalTypeMaxPrecision, scale)
			}
		}
	} else if timeType, ok := rTyp.(types.TimeType); ok {
		scale := uint8(timeType.Precision())
		if scale == 0 {
			rTyp = types.Int64
		} else {
			rTyp = types.MustCreateDecimalType(types.DecimalTypeMaxPrecision, scale)
		}
	}

	if types.IsInteger(lTyp) && types.IsInteger(rTyp) {
		if types.IsUnsigned(lTyp) || types.IsUnsigned(rTyp) {
			if a.Op == sqlparser.MinusStr && sql.LoadSqlMode(ctx).ModeEnabled(sql.NO_UNSIGNED_SUBTRACTION) {
				return types.Int64
			}
			return types.Uint64
		}
		return types.Int64
	}

	if types.IsDecimal(lTyp) || types.IsDecimal(rTyp) {
		lDec, lErr := types.JoinDecimal(ctx, lTyp, lTyp)
		rDec, rErr := types.JoinDecimal(ctx, rTyp, rTyp)
		if lErr != nil || rErr != nil || !types.IsNumber(lTyp) || !types.IsNumber(rTyp) {
			if types.IsDecimal(lTyp) {
				return lTyp
			}
			return rTyp
		}
		lPrec, lScale := int(lDec.Precision()), int(lDec.Scale())
		rPrec, rScale := int(rDec.Precision()), int(rDec.Scale())

		// MySQL's result digits, so that every result value fits the type.
		var prec, scale int
		switch a.Op {
		case sqlparser.MultStr:
			scale = lScale + rScale
			prec = lPrec + rPrec
		default:
			scale = max(lScale, rScale)
			prec = max(lPrec-lScale, rPrec-rScale) + scale + 1
		}
		scale = min(scale, types.DecimalTypeMaxScale)
		prec = min(max(prec, scale), types.DecimalTypeMaxPrecision)
		// A column operand's values are shown at its scale, as AVG's are, and so are results.
		if types.IsColumnDecimal(lTyp) || types.IsColumnDecimal(rTyp) {
			return types.MustCreateColumnDecimalType(uint8(prec), uint8(scale))
		}
		return types.MustCreateDecimalType(uint8(prec), uint8(scale))
	}

	// When in doubt return float64
	return types.Float64
}

// Type implements the Expression interface
func (a *Arithmetic) Type(ctx *sql.Context) sql.Type {
	// Cache the return type for Arithmetic functions for performance.
	// We this here instead of NewArithmeticExpression because of placeholder expressions.
	if a.typ == nil {
		a.typ = a.getReturnType(ctx)
	}
	return a.typ
}

// CollationCoercibility implements the interface sql.CollationCoercible.
func (*Arithmetic) CollationCoercibility(ctx *sql.Context) (collation sql.CollationID, coercibility byte) {
	return sql.Collation_binary, 5
}

// WithChildren implements the Expression interface.
func (a *Arithmetic) WithChildren(ctx *sql.Context, children ...sql.Expression) (sql.Expression, error) {
	if len(children) != 2 {
		return nil, sql.ErrInvalidChildrenNumber.New(a, len(children), 2)
	}
	// sanity check
	switch strings.ToLower(a.Op) {
	case sqlparser.DivStr:
		return NewDiv(children[0], children[1]), nil
	case sqlparser.ModStr:
		return NewMod(children[0], children[1]), nil
	}
	return NewArithmetic(children[0], children[1], a.Op), nil
}

// Eval implements the Expression interface.
func (a *Arithmetic) Eval(ctx *sql.Context, row sql.Row) (interface{}, error) {
	lVal, rVal, err := a.evalLeftRight(ctx, row)
	if err != nil {
		return nil, err
	}

	if lVal == nil || rVal == nil {
		return nil, nil
	}
	if types.IsInteger(a.Type(ctx)) {
		return a.evalInteger(ctx, lVal, rVal)
	}

	lVal, rVal, err = a.convertLeftRight(ctx, lVal, rVal)
	if err != nil {
		return nil, err
	}

	var result interface{}
	switch strings.ToLower(a.Op) {
	case sqlparser.PlusStr:
		result, err = plus(lVal, rVal)
	case sqlparser.MinusStr:
		result, err = minus(lVal, rVal)
	case sqlparser.MultStr:
		result, err = mult(lVal, rVal)
	}
	if err != nil {
		return nil, err
	}

	// Decimals must be rounded
	if res, ok := result.(*apd.Decimal); ok {
		if isOutermostArithmeticOp(a, a.ops) {
			finalScale, hasDiv := getFinalScale(ctx, row, a, 0)
			if hasDiv {
				// TODO: should always round regardless; we have bad Decimal defaults
				return sql.DecimalRound(res, finalScale)
			}
		}
	}

	return result, nil
}

// evalInteger evaluates integer arithmetic exactly and rejects results outside the signed or unsigned BIGINT range.
func (a *Arithmetic) evalInteger(ctx *sql.Context, lval, rval interface{}) (interface{}, error) {
	typ := a.Type(ctx)
	leftUnsigned := types.IsUnsigned(a.LeftChild.Type(ctx))
	rightUnsigned := types.IsUnsigned(a.RightChild.Type(ctx))
	if leftUnsigned != rightUnsigned || (!types.IsUnsigned(typ) && (leftUnsigned || rightUnsigned)) {
		return a.evalMixedInteger(ctx, typ, lval, rval)
	}

	lval, rval, err := a.convertLeftRight(ctx, lval, rval)
	if err != nil {
		return nil, err
	}

	switch left := lval.(type) {
	case uint64:
		right, ok := rval.(uint64)
		if !ok {
			return nil, errUnableToCast.New(lval, rval)
		}
		var result uint64
		switch strings.ToLower(a.Op) {
		case sqlparser.PlusStr:
			if right > math.MaxUint64-left {
				return nil, a.integerOutOfRange(typ)
			}
			result = left + right
		case sqlparser.MinusStr:
			if left < right {
				return nil, a.integerOutOfRange(typ)
			}
			result = left - right
		case sqlparser.MultStr:
			if right != 0 && left > math.MaxUint64/right {
				return nil, a.integerOutOfRange(typ)
			}
			result = left * right
		default:
			return nil, errUnableToEval.New(lval, a.Op, rval)
		}
		return result, nil
	case int64:
		right, ok := rval.(int64)
		if !ok {
			return nil, errUnableToCast.New(lval, rval)
		}
		var result int64
		switch strings.ToLower(a.Op) {
		case sqlparser.PlusStr:
			if (right > 0 && left > math.MaxInt64-right) || (right < 0 && left < math.MinInt64-right) {
				return nil, a.integerOutOfRange(typ)
			}
			result = left + right
		case sqlparser.MinusStr:
			if (right > 0 && left < math.MinInt64+right) || (right < 0 && left > math.MaxInt64+right) {
				return nil, a.integerOutOfRange(typ)
			}
			result = left - right
		case sqlparser.MultStr:
			if (left == math.MinInt64 && right == -1) || (right == math.MinInt64 && left == -1) ||
				(right != 0 && (left*right)/right != left) {
				return nil, a.integerOutOfRange(typ)
			}
			result = left * right
		default:
			return nil, errUnableToEval.New(lval, a.Op, rval)
		}
		return result, nil
	default:
		return nil, errUnableToCast.New(lval, rval)
	}
}

// integerMagnitude stores an integer as a sign and an unsigned magnitude.
type integerMagnitude struct {
	magnitude uint64
	negative  bool
}

// evalMixedInteger evaluates mixed signed and unsigned operands without decimal conversion.
func (a *Arithmetic) evalMixedInteger(ctx *sql.Context, typ sql.Type, lval, rval interface{}) (interface{}, error) {
	if types.IsUnsigned(typ) {
		return a.evalMixedUnsignedInteger(ctx, lval, rval)
	}

	left := integerMagnitudeFromValue(ctx, a.LeftChild.Type(ctx), lval)
	right := integerMagnitudeFromValue(ctx, a.RightChild.Type(ctx), rval)
	if strings.ToLower(a.Op) != sqlparser.MinusStr {
		return nil, errUnableToEval.New(lval, a.Op, rval)
	}
	if right.magnitude != 0 {
		right.negative = !right.negative
	}
	result, overflow := addIntegerMagnitudes(left, right)
	if overflow {
		return nil, a.integerOutOfRange(typ)
	}

	if result.negative {
		const minInt64Magnitude = uint64(math.MaxInt64) + 1
		if result.magnitude > minInt64Magnitude {
			return nil, a.integerOutOfRange(typ)
		}
		if result.magnitude == minInt64Magnitude {
			return int64(math.MinInt64), nil
		}
		return -int64(result.magnitude), nil
	}
	if result.magnitude > math.MaxInt64 {
		return nil, a.integerOutOfRange(typ)
	}
	return int64(result.magnitude), nil
}

// evalMixedUnsignedInteger evaluates an unsigned result without constructing intermediate signed magnitudes.
func (a *Arithmetic) evalMixedUnsignedInteger(ctx *sql.Context, lVal, rVal any) (any, error) {
	leftUnsigned := types.IsUnsigned(a.LeftChild.Type(ctx))
	var unsignedValue uint64
	var signedValue int64
	if leftUnsigned {
		if converted := convertValueToType(ctx, lVal, a.LeftChild.Type(ctx), types.Uint64); converted != nil {
			unsignedValue = converted.(uint64)
		}
		if converted := convertValueToType(ctx, rVal, a.RightChild.Type(ctx), types.Int64); converted != nil {
			signedValue = converted.(int64)
		}
	} else {
		if converted := convertValueToType(ctx, lVal, a.LeftChild.Type(ctx), types.Int64); converted != nil {
			signedValue = converted.(int64)
		}
		if converted := convertValueToType(ctx, rVal, a.RightChild.Type(ctx), types.Uint64); converted != nil {
			unsignedValue = converted.(uint64)
		}
	}

	negativeMagnitude := uint64(0)
	if signedValue < 0 {
		negativeMagnitude = uint64(-(signedValue + 1)) + 1
	}

	switch strings.ToLower(a.Op) {
	case sqlparser.PlusStr:
		if signedValue < 0 {
			if unsignedValue < negativeMagnitude {
				return nil, a.integerOutOfRange(types.Uint64)
			}
			return unsignedValue - negativeMagnitude, nil
		}
		positive := uint64(signedValue)
		if unsignedValue > math.MaxUint64-positive {
			return nil, a.integerOutOfRange(types.Uint64)
		}
		return unsignedValue + positive, nil
	case sqlparser.MinusStr:
		if leftUnsigned {
			if signedValue < 0 {
				if unsignedValue > math.MaxUint64-negativeMagnitude {
					return nil, a.integerOutOfRange(types.Uint64)
				}
				return unsignedValue + negativeMagnitude, nil
			}
			positive := uint64(signedValue)
			if unsignedValue < positive {
				return nil, a.integerOutOfRange(types.Uint64)
			}
			return unsignedValue - positive, nil
		}
		if signedValue < 0 || uint64(signedValue) < unsignedValue {
			return nil, a.integerOutOfRange(types.Uint64)
		}
		return uint64(signedValue) - unsignedValue, nil
	case sqlparser.MultStr:
		if signedValue == 0 || unsignedValue == 0 {
			return uint64(0), nil
		}
		if signedValue < 0 {
			return nil, a.integerOutOfRange(types.Uint64)
		}
		positive := uint64(signedValue)
		if unsignedValue > math.MaxUint64/positive {
			return nil, a.integerOutOfRange(types.Uint64)
		}
		return unsignedValue * positive, nil
	default:
		return nil, errUnableToEval.New(lVal, a.Op, rVal)
	}
}

// integerMagnitudeFromValue converts an integer operand without losing a signed value's sign.
func integerMagnitudeFromValue(ctx *sql.Context, typ sql.Type, val any) integerMagnitude {
	if types.IsUnsigned(typ) {
		converted := convertValueToType(ctx, val, typ, types.Uint64)
		if converted == nil {
			return integerMagnitude{}
		}
		return integerMagnitude{magnitude: converted.(uint64)}
	}

	converted := convertValueToType(ctx, val, typ, types.Int64)
	if converted == nil {
		return integerMagnitude{}
	}
	signed := converted.(int64)
	if signed >= 0 {
		return integerMagnitude{magnitude: uint64(signed)}
	}
	return integerMagnitude{
		magnitude: uint64(-(signed + 1)) + 1,
		negative:  true,
	}
}

// addIntegerMagnitudes adds two signed magnitudes and reports uint64 magnitude overflow.
func addIntegerMagnitudes(left, right integerMagnitude) (integerMagnitude, bool) {
	if left.negative == right.negative {
		if left.magnitude > math.MaxUint64-right.magnitude {
			return integerMagnitude{}, true
		}
		return integerMagnitude{
			magnitude: left.magnitude + right.magnitude,
			negative:  left.negative,
		}, false
	}
	if left.magnitude >= right.magnitude {
		return integerMagnitude{
			magnitude: left.magnitude - right.magnitude,
			negative:  left.negative && left.magnitude != right.magnitude,
		}, false
	}
	return integerMagnitude{
		magnitude: right.magnitude - left.magnitude,
		negative:  right.negative,
	}, false
}

// integerOutOfRange returns MySQL's BIGINT range error for this arithmetic expression.
func (a *Arithmetic) integerOutOfRange(typ sql.Type) error {
	typeName := "BIGINT"
	if types.IsUnsigned(typ) {
		typeName = "BIGINT UNSIGNED"
	}
	return sql.ErrIntegerOutOfRange.New(typeName, a.String())
}

func (a *Arithmetic) evalLeftRight(ctx *sql.Context, row sql.Row) (interface{}, interface{}, error) {
	var lval, rval interface{}
	var err error

	if i, ok := a.LeftChild.(TimeDeltaExpression); ok {
		lval, err = i.EvalDelta(ctx, row)
		if err != nil {
			return nil, nil, err
		}
	} else {
		lval, err = a.LeftChild.Eval(ctx, row)
		if err != nil {
			return nil, nil, err
		}
	}

	if i, ok := a.RightChild.(TimeDeltaExpression); ok {
		rval, err = i.EvalDelta(ctx, row)
		if err != nil {
			return nil, nil, err
		}
	} else {
		rval, err = a.RightChild.Eval(ctx, row)
		if err != nil {
			return nil, nil, err
		}
	}

	return lval, rval, nil
}

func (a *Arithmetic) convertLeftRight(ctx *sql.Context, lVal, rVal any) (any, any, error) {
	typ, lTyp, rTyp := a.Type(ctx), a.LeftChild.Type(ctx), a.RightChild.Type(ctx)
	if i, ok := lVal.(*TimeDelta); ok {
		lVal = i
	} else {
		// these are the types we specifically want to capture from we get from Type()
		if types.IsInteger(typ) || types.IsFloat(typ) || types.IsTime(typ) {
			lVal = convertValueToType(ctx, lVal, lTyp, typ)
		} else {
			lVal = convertToDecimalValue(ctx, lVal, lTyp, typ)
		}
	}

	if i, ok := rVal.(*TimeDelta); ok {
		rVal = i
	} else {
		// these are the types we specifically want to capture from we get from Type()
		if types.IsInteger(typ) || types.IsFloat(typ) || types.IsTime(typ) {
			rVal = convertValueToType(ctx, rVal, rTyp, typ)
		} else {
			rVal = convertToDecimalValue(ctx, rVal, rTyp, typ)
		}
	}

	return lVal, rVal, nil
}

func isInterval(expr sql.Expression) bool {
	_, ok := expr.(TimeDeltaExpression)
	return ok
}

// countArithmeticOps returns the number of arithmetic operators under the current node.
// This lets us count how many arithmetic operators used one after the other
func countArithmeticOps(e sql.Expression) int32 {
	if e == nil {
		return 0
	}

	if a, ok := e.(ArithmeticOp); ok {
		return countArithmeticOps(a.Left()) + countArithmeticOps(a.Right()) + 1
	}

	return 0
}

// setArithmeticOps will set ops number with number counted by countArithmeticOps. This allows
// us to keep track of whether the expression is the last arithmetic operation.
func setArithmeticOps(e sql.Expression, ops int32) {
	if e == nil {
		return
	}

	if a, ok := e.(ArithmeticOp); ok {
		a.SetOpCount(ops)
		setArithmeticOps(a.Left(), ops)
		setArithmeticOps(a.Right(), ops)
	}

	if tup, ok := e.(Tuple); ok {
		for _, expr := range tup {
			setArithmeticOps(expr, ops)
		}
	}

	return
}

// isOutermostArithmeticOp return whether the expression we're currently on is
// the last arithmetic operation of all continuous arithmetic operations.
func isOutermostArithmeticOp(e sql.Expression, opScale int32) bool {
	return opScale == countArithmeticOps(e)
}

// convertValueToType returns |val| converted into type |typ|.
// TODO: Simplify this and convertValueToDecimal to just use types.TypeAwareConversion
func convertValueToType(ctx *sql.Context, val any, origType, convType sql.Type) (res any) {
	if (types.IsTime(origType) && !types.IsTime(convType)) || (types.IsTimespan(origType) && !types.IsTimespan(convType)) {
		var err error
		val, _, err = types.TypeAwareConversion(ctx, val, origType, convType)
		if err != nil {
			ctx.Warn(mysql.ERTruncatedWrongValue, "%s", sql.ErrTruncatedIncorrect.New(origType.String(), val).Error())
		}
	}
	var cVal any
	var err error
	switch t := convType.(type) {
	case sql.DatetimeType:
		// TODO: is this still necessary?
		cVal, _, err = t.Convert(ctx, val)
		if err == nil {
			if timeVal, ok := cVal.(time.Time); ok && types.ZeroTime.Equal(timeVal) {
				ctx.Warn(mysql.ERTruncatedWrongValue, "%s", sql.ErrTruncatedIncorrect.New(convType.String(), val).Error())
				return nil
			}
		}
	default:
		cVal, _, err = convType.Convert(ctx, val)
	}
	if err != nil {
		// the value is interpreted as 0, but we need to match the type of the other valid value
		// to avoid additional conversion, the nil value is handled in each operation
		ctx.Warn(mysql.ERTruncatedWrongValue, "%s", sql.ErrTruncatedIncorrect.New(convType.String(), val).Error())
	}
	return cVal
}

func plus(lval, rval interface{}) (interface{}, error) {
	if lval == nil || rval == nil {
		return nil, nil
	}
	switch l := lval.(type) {
	case uint8:
		switch r := rval.(type) {
		case uint8:
			return l + r, nil
		}
	case int8:
		switch r := rval.(type) {
		case int8:
			return l + r, nil
		}
	case uint16:
		switch r := rval.(type) {
		case uint16:
			return l + r, nil
		}
	case int16:
		switch r := rval.(type) {
		case int16:
			return l + r, nil
		}
	case uint32:
		switch r := rval.(type) {
		case uint32:
			return l + r, nil
		}
	case int32:
		switch r := rval.(type) {
		case int32:
			return l + r, nil
		}
	case uint64:
		switch r := rval.(type) {
		case uint64:
			return l + r, nil
		}
	case int64:
		switch r := rval.(type) {
		case int64:
			return l + r, nil
		}
	case float32:
		switch r := rval.(type) {
		case float32:
			return l + r, nil
		}
	case float64:
		switch r := rval.(type) {
		case float64:
			return l + r, nil
		}
	case *apd.Decimal:
		switch r := rval.(type) {
		case *apd.Decimal:
			res := new(apd.Decimal)
			_, err := sql.DecimalCtx.Add(res, l, r)
			return res, err
		}
	case time.Time:
		switch r := rval.(type) {
		case *TimeDelta:
			return types.ValidateTime(r.Add(l)), nil
		case time.Time:
			return l.Unix() + r.Unix(), nil
		}
	case *TimeDelta:
		switch r := rval.(type) {
		case time.Time:
			return types.ValidateTime(l.Add(r)), nil
		}
	}

	return nil, errUnableToCast.New(lval, rval)
}

func minus(lval, rval interface{}) (interface{}, error) {
	if lval == nil || rval == nil {
		return nil, nil
	}
	switch l := lval.(type) {
	case uint8:
		switch r := rval.(type) {
		case uint8:
			return l - r, nil
		}
	case int8:
		switch r := rval.(type) {
		case int8:
			return l - r, nil
		}
	case uint16:
		switch r := rval.(type) {
		case uint16:
			return l - r, nil
		}
	case int16:
		switch r := rval.(type) {
		case int16:
			return l - r, nil
		}
	case uint32:
		switch r := rval.(type) {
		case uint32:
			return l - r, nil
		}
	case int32:
		switch r := rval.(type) {
		case int32:
			return l - r, nil
		}
	case uint64:
		switch r := rval.(type) {
		case uint64:
			return l - r, nil
		}
	case int64:
		switch r := rval.(type) {
		case int64:
			return l - r, nil
		}
	case float32:
		switch r := rval.(type) {
		case float32:
			return l - r, nil
		}
	case float64:
		switch r := rval.(type) {
		case float64:
			return l - r, nil
		}
	case *apd.Decimal:
		switch r := rval.(type) {
		case *apd.Decimal:
			res := new(apd.Decimal)
			_, err := sql.DecimalCtx.Sub(res, l, r)
			return res, err
		}
	case time.Time:
		switch r := rval.(type) {
		case *TimeDelta:
			return types.ValidateTime(r.Sub(l)), nil
		case time.Time:
			return l.Unix() - r.Unix(), nil
		}
	}

	return nil, errUnableToCast.New(lval, rval)
}

func mult(lval, rval interface{}) (interface{}, error) {
	switch l := lval.(type) {
	case uint8:
		switch r := rval.(type) {
		case uint8:
			return l * r, nil
		}
	case int8:
		switch r := rval.(type) {
		case int8:
			return l * r, nil
		}
	case uint16:
		switch r := rval.(type) {
		case uint16:
			return l * r, nil
		}
	case int16:
		switch r := rval.(type) {
		case int16:
			return l * r, nil
		}
	case uint32:
		switch r := rval.(type) {
		case uint32:
			return l * r, nil
		}
	case int32:
		switch r := rval.(type) {
		case int32:
			return l * r, nil
		}
	case uint64:
		switch r := rval.(type) {
		case uint64:
			return l * r, nil
		}
	case int64:
		switch r := rval.(type) {
		case int64:
			return l * r, nil
		}
	case float32:
		switch r := rval.(type) {
		case float32:
			return l * r, nil
		}
	case float64:
		switch r := rval.(type) {
		case float64:
			return l * r, nil
		}
	case *apd.Decimal:
		switch r := rval.(type) {
		case *apd.Decimal:
			res := new(apd.Decimal)
			_, err := sql.DecimalCtx.Mul(res, l, r)
			// MySQL has no negative zero: 0 * -1.5 is 0.0.
			if res.IsZero() {
				res.Negative = false
			}
			return res, err
		}
	}

	return nil, errUnableToCast.New(lval, rval)
}

// UnaryMinus is an unary minus operator.
type UnaryMinus struct {
	UnaryExpressionStub
	hexLiteral bool
}

var _ sql.Expression = (*UnaryMinus)(nil)
var _ sql.CollationCoercible = (*UnaryMinus)(nil)

// NewUnaryMinus creates a new UnaryMinus expression node.
func NewUnaryMinus(child sql.Expression) *UnaryMinus {
	return &UnaryMinus{UnaryExpressionStub: UnaryExpressionStub{Child: child}}
}

// NewUnaryMinusHexLiteral creates a UnaryMinus whose operand is a hex literal such as X'3132' or 0x3132.
func NewUnaryMinusHexLiteral(child sql.Expression) *UnaryMinus {
	return &UnaryMinus{UnaryExpressionStub: UnaryExpressionStub{Child: child}, hexLiteral: true}
}

// Eval implements the sql.Expression interface.
func (e *UnaryMinus) Eval(ctx *sql.Context, row sql.Row) (interface{}, error) {
	child, err := e.Child.Eval(ctx, row)
	if err != nil {
		return nil, err
	}

	if child == nil {
		return nil, nil
	}

	if !types.IsNumber(e.Child.Type(ctx)) {
		if b, ok := child.([]byte); ok && !e.hexLiteral {
			child, _, err = types.Float64.Convert(ctx, string(b))
		} else {
			child, _, err = types.TypeAwareConversion(ctx, child, e.Child.Type(ctx), types.Float64)
		}
		if err != nil {
			if !sql.ErrTruncatedIncorrect.Is(err) {
				child = 0.0
			}
			ctx.Warn(mysql.ERTruncatedWrongValue, "%s", err.Error())
		}
	}

	switch n := child.(type) {
	case float64:
		return -n, nil
	case float32:
		return -float64(n), nil
	case int8:
		return -int64(n), nil
	case int16:
		return -int64(n), nil
	case int32:
		return -int64(n), nil
	case int64:
		return e.negateInt64(n)
	case int:
		return e.negateInt64(int64(n))
	case uint:
		return e.negateUint64(uint64(n))
	case uint8:
		return -int64(n), nil
	case uint16:
		return -int64(n), nil
	case uint32:
		return -int64(n), nil
	case uint64:
		return e.negateUint64(n)
	case *apd.Decimal:
		res := new(apd.Decimal)
		res.Neg(n)
		// MySQL has no negative zero: -0.0 is 0.0.
		if res.IsZero() {
			res.Negative = false
		}
		return res, nil
	case string:
		// try getting int out of string value
		i, iErr := strconv.ParseInt(n, 10, 64)
		if iErr != nil {
			return nil, sql.ErrInvalidType.New(reflect.TypeOf(n))
		}
		return -i, nil
	case bool:
		if n {
			return int64(-1), nil
		}
		return int64(0), nil
	default:
		return nil, sql.ErrInvalidType.New(reflect.TypeOf(n))
	}
}

func (e *UnaryMinus) negateInt64(n int64) (interface{}, error) {
	if n == math.MinInt64 {
		if _, ok := e.Child.(*Literal); ok {
			dec := types.DecimalFromInt64(n)
			return dec.Neg(dec), nil
		}
		return nil, sql.ErrValueOutOfRange.New("BIGINT", fmt.Sprintf("%d", n))
	}
	return -n, nil
}

// negateUint64 returns n as a negative BIGINT, or an error when -n is below math.MinInt64.
func (e *UnaryMinus) negateUint64(n uint64) (interface{}, error) {
	if n > uint64(math.MaxInt64)+1 {
		if _, ok := e.Child.(*Literal); ok {
			dec := types.DecimalFromUint64(n)
			return dec.Neg(dec), nil
		}
		return nil, sql.ErrValueOutOfRange.New("BIGINT", fmt.Sprintf("-%d", n))
	}
	return -int64(n), nil
}

// literalNegationNeedsDecimal returns whether the child is an integer literal whose negation does not fit in a BIGINT.
func (e *UnaryMinus) literalNegationNeedsDecimal() bool {
	lit, ok := e.Child.(*Literal)
	if !ok {
		return false
	}
	// lit.Value() can be nil
	switch v := lit.Value().(type) {
	case int64:
		return v == math.MinInt64
	case uint64:
		return v > uint64(math.MaxInt64)+1
	}
	return false
}

// Type implements the sql.Expression interface. Like MySQL, negating any integer, YEAR or BIT value gives a BIGINT,
// negating a float gives a DOUBLE, and negating a non-numeric value gives a DOUBLE.
func (e *UnaryMinus) Type(ctx *sql.Context) sql.Type {
	typ := e.Child.Type(ctx)
	if !types.IsNumber(typ) {
		return types.Float64
	}
	if types.IsDecimal(typ) {
		return typ
	}
	if types.IsInteger(typ) || types.IsYear(typ) || types.IsBit(typ) {
		if e.literalNegationNeedsDecimal() {
			return types.InternalDecimalType
		}
		return types.Int64
	}
	return types.Float64
}

// CollationCoercibility implements the interface sql.CollationCoercible.
func (*UnaryMinus) CollationCoercibility(ctx *sql.Context) (collation sql.CollationID, coercibility byte) {
	return sql.Collation_binary, 5
}

func (e *UnaryMinus) String() string {
	return fmt.Sprintf("-%s", e.Child)
}

// WithChildren implements the Expression interface.
func (e *UnaryMinus) WithChildren(ctx *sql.Context, children ...sql.Expression) (sql.Expression, error) {
	if len(children) != 1 {
		return nil, sql.ErrInvalidChildrenNumber.New(e, len(children), 1)
	}
	return &UnaryMinus{UnaryExpressionStub: UnaryExpressionStub{Child: children[0]}, hexLiteral: e.hexLiteral}, nil
}
