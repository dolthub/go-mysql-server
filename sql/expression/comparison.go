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
	"strings"

	"gopkg.in/src-d/go-errors.v1"

	"github.com/dolthub/go-mysql-server/sql"
	"github.com/dolthub/go-mysql-server/sql/types"
)

var ErrInvalidRegexp = errors.NewKind("Invalid regular expression: %s")

// Comparer implements a comparison expression.
type Comparer interface {
	sql.Expression
	Compare(ctx *sql.Context, row sql.Row) (int, error)
	Left() sql.Expression
	Right() sql.Expression
}

// ErrNilOperand is returned if some or both of the comparison's operands is nil.
var ErrNilOperand = errors.NewKind("nil operand found in comparison")

// PreciseComparison searches an expression tree for comparison
// expressions that require a conversion or type promotion.
// This utility helps determine if filter predicates can be pushed down.
func PreciseComparison(ctx *sql.Context, e sql.Expression) bool {
	var imprecise bool
	sql.Inspect(ctx, e, func(ctx *sql.Context, expr sql.Expression) bool {
		if cmp, ok := expr.(Comparer); ok {
			left, right := cmp.Left().Type(ctx), cmp.Right().Type(ctx)

			// integer comparisons are exact
			if types.IsInteger(left) && types.IsInteger(right) {
				return true
			}

			// string type comparisons are exact
			if types.IsText(left) && types.IsText(right) {
				return true
			}

			if tupType, ok := right.(types.TupleType); ok {
				if tupleTypesMatch(left, tupType, types.IsInteger) || tupleTypesMatch(left, tupType, types.IsText) {
					return true
				}
				for _, right := range tupType {
					if !left.Equals(right) {
						imprecise = true
						return false
					}
				}
				return true
			}

			// comparisons with type conversions are sometimes imprecise
			// TODO: this sometimes leads to creating unnecessary filters
			//  for example, when comparing int key to decimal key (that is too large for integer).
			if !left.Equals(right) {
				imprecise = true
				return false
			}
		}
		return true
	})
	return !imprecise
}

func tupleTypesMatch(left sql.Type, tup types.TupleType, typeCb func(t sql.Type) bool) bool {
	if !typeCb(left) {
		return false
	}
	for _, right := range tup {
		if !typeCb(right) {
			return false
		}
	}
	return true
}

type comparison struct {
	BinaryExpressionStub
}

// disableRounding disables rounding for the given expression.
func disableRounding(expr sql.Expression) {
	setArithmeticOps(expr, -1)
	setDivOps(expr, -1)
}

func newComparison(left, right sql.Expression) comparison {
	disableRounding(left)
	disableRounding(right)
	return comparison{BinaryExpressionStub{left, right}}
}

// CollationCoercibility implements the interface sql.CollationCoercible.
func (c *comparison) CollationCoercibility(ctx *sql.Context) (collation sql.CollationID, coercibility byte) {
	leftCollation, leftCoercibility := sql.GetCoercibility(ctx, c.Left())
	rightCollation, rightCoercibility := sql.GetCoercibility(ctx, c.Right())
	return sql.ResolveCoercibility(leftCollation, leftCoercibility, rightCollation, rightCoercibility)
}

// NullUnsafeCompareTuples compares two Tuples, tracking the existence of NULL elements.
// If |hasNull| is false, then the comparison is valid for all null-unsafe (and null-safe) comparisons.
// If |hasNull| is true and |cmp| is nonzero, then the tuples should never compare equal,
// but all other null-unsafe comparisons should return NULL.
// If |hasNull| is true and |cmp| is zero, then all null-unsafe comparisons should return NULL.
func NullUnsafeCompareTuples(ctx *sql.Context, left, right []interface{}, elemTypes types.TupleType) (cmp int, hasNil bool, err error) {
	for i := range left {
		if left[i] == nil || right[i] == nil {
			hasNil = true
			continue
		}

		cmp, err = elemTypes[i].Compare(ctx, left[i], right[i])
		if err != nil {
			return 0, hasNil, err
		}
		if cmp != 0 {
			return cmp, hasNil, nil
		}
	}
	return 0, hasNil, nil
}

// Compare the two given values using the types of the expressions in the comparison.
// Since both types should be equal, it does not matter which type is used, but for
// reference, the left type is always used.
// |err| is ErrNilOperand if either input contains NULL, but |cmp| is still returned
// because for tuple inputs, Equals expressions can still evaluate to false even if a NULL is encountered.
func (c *comparison) Compare(ctx *sql.Context, row sql.Row) (cmp int, err error) {
	left, right, err := c.evalLeftAndRight(ctx, row)
	if err != nil {
		return 0, err
	}
	return c.compareValues(ctx, left, right)
}

// compareValues compares the already evaluated |left| and |right|.
func (c *comparison) compareValues(ctx *sql.Context, left, right any) (cmp int, err error) {
	if left == nil || right == nil {
		return 0, ErrNilOperand.New()
	}

	left, err = sql.UnwrapAny(ctx, left)
	if err != nil {
		return 0, err
	}

	right, err = sql.UnwrapAny(ctx, right)
	if err != nil {
		return 0, err
	}

	lTyp, rTyp := c.Left().Type(ctx), c.Right().Type(ctx)
	if types.IsTuple(lTyp) && types.IsTuple(rTyp) {
		left, _, err = lTyp.Convert(ctx, left)
		if err != nil {
			return 0, err
		}

		right, _, err = rTyp.Convert(ctx, right)
		if err != nil {
			return 0, err
		}

		var compareType sql.Type
		if types.TypesEqual(lTyp, rTyp) {
			compareType = lTyp
		} else {
			left, right, compareType, err = c.castLeftAndRight(ctx, left, right)
			if err != nil {
				return 0, err
			}
			compareType = collateCompareType(ctx, compareType, lTyp, rTyp, c.Left(), c.Right())
		}

		cmp, hasNull, err := NullUnsafeCompareTuples(ctx, left.([]interface{}), right.([]interface{}), compareType.(types.TupleType))
		if err != nil {
			return 0, err
		}
		if hasNull {
			// return |cmp| here, not 0. The Equals expression will check the value of cmp to detect the case where
			// the values can never be equal, even though one of them contained a NULL.
			return cmp, ErrNilOperand.New()
		}
		return cmp, nil
	}
	if types.TypesEqual(lTyp, rTyp) {
		return lTyp.Compare(ctx, left, right)
	}

	l, r, compareType, err := c.castLeftAndRight(ctx, left, right)
	if err != nil {
		return 0, err
	}

	// Set comparison relies on empty strings not being converted yet
	if types.IsSet(compareType) {
		return compareType.Compare(ctx, left, right)
	}
	return collateCompareType(ctx, compareType, lTyp, rTyp, c.Left(), c.Right()).Compare(ctx, l, r)
}

// collateCompareType returns |compareType|, the type that castLeftAndRight casts values of |lTyp| and |rTyp| to, with
// its string types in the collation that the operands resolve to. The cast itself gives them the default collation.
// |left| and |right| are the operands, or nil for an element of a row that has no expression of its own, such as a
// column of a subquery.
func collateCompareType(ctx *sql.Context, compareType, lTyp, rTyp sql.Type, left, right sql.Expression) sql.Type {
	switch t := compareType.(type) {
	case types.TupleType:
		lTupleType, lOk := lTyp.(types.TupleType)
		rTupleType, rOk := rTyp.(types.TupleType)
		if !lOk || !rOk || len(lTupleType) != len(t) || len(rTupleType) != len(t) {
			return compareType
		}
		collated := make(types.TupleType, len(t))
		for i := range t {
			collated[i] = collateCompareType(ctx, t[i], lTupleType[i], rTupleType[i], tupleElement(left, i), tupleElement(right, i))
		}
		return collated
	case sql.StringType:
		if !types.IsTextOnly(t) {
			return compareType
		}
		lCollation, lCoercibility := operandCoercibility(ctx, lTyp, left)
		rCollation, rCoercibility := operandCoercibility(ctx, rTyp, right)
		collation, _ := sql.ResolveCoercibility(lCollation, lCoercibility, rCollation, rCoercibility)
		return types.MustCreateString(t.Type(), t.Length(), collation)
	}
	return compareType
}

// tupleElement returns element |i| of |expr| if it is a Tuple that has one, and nil otherwise.
func tupleElement(expr sql.Expression, i int) sql.Expression {
	if tuple, ok := expr.(Tuple); ok && i < len(tuple) {
		return tuple[i]
	}
	return nil
}

// operandCoercibility returns the collation and coercibility of |expr|, or if it is nil those of a column of |typ|.
func operandCoercibility(ctx *sql.Context, typ sql.Type, expr sql.Expression) (sql.CollationID, byte) {
	if expr != nil {
		return sql.GetCoercibility(ctx, expr)
	}
	if collated, ok := typ.(sql.TypeWithCollation); ok {
		return collated.Collation(), sql.CoercibilityImplicit
	}
	return sql.Collation_binary, sql.CoercibilityIgnorable
}

// CompareValue the two given values using the types of the expressions in the comparison.
func (c *comparison) CompareValue(ctx *sql.Context, row sql.ValueRow) (int, error) {
	// TODO: avoid type assertions
	lv, err := c.LeftChild.(sql.ValueExpression).EvalValue(ctx, row)
	if err != nil {
		return 0, err
	}
	rv, err := c.RightChild.(sql.ValueExpression).EvalValue(ctx, row)
	if err != nil {
		return 0, err
	}

	if lv.IsNull() || rv.IsNull() {
		return 0, ErrNilOperand.New()
	}

	lTyp, rTyp := c.LeftChild.Type(ctx).(sql.ValueType), c.RightChild.Type(ctx).(sql.ValueType)
	if types.TypesEqual(lTyp, rTyp) {
		return lTyp.(sql.ValueType).CompareValue(ctx, lv, rv)
	}

	if types.IsNumber(lTyp) || types.IsNumber(rTyp) {
		if types.IsUnsigned(lTyp) && types.IsUnsigned(rTyp) {
			return types.Uint64.(sql.ValueType).CompareValue(ctx, lv, rv)
		}
		if types.IsSigned(lTyp) && types.IsSigned(rTyp) {
			return types.Int64.(sql.ValueType).CompareValue(ctx, lv, rv)
		}
		if types.IsDecimal(lTyp) || types.IsDecimal(rTyp) {
			return types.InternalDecimalType.(sql.ValueType).CompareValue(ctx, lv, rv)
		}
		return types.Float64.(sql.ValueType).CompareValue(ctx, lv, rv)
	}

	return lTyp.CompareValue(ctx, lv, rv)
}

// IsValueExpression returns whether every child supports sql.ValueExpression
func (c *comparison) IsValueExpression(ctx *sql.Context) bool {
	l, ok := c.LeftChild.(sql.ValueExpression)
	if !ok {
		return false
	}
	r, ok := c.RightChild.(sql.ValueExpression)
	if !ok {
		return false
	}
	// TODO: only allow comparisons between Integers, Floats, Decimals, Bits and Year for now
	if !types.IsComparableValueType(c.LeftChild.Type(ctx)) || !types.IsComparableValueType(c.RightChild.Type(ctx)) {
		return false
	}
	return l.IsValueExpression(ctx) && r.IsValueExpression(ctx)
}

func (c *comparison) evalLeftAndRight(ctx *sql.Context, row sql.Row) (interface{}, interface{}, error) {
	left, err := c.Left().Eval(ctx, row)
	if err != nil {
		return nil, nil, err
	}

	right, err := c.Right().Eval(ctx, row)
	if err != nil {
		return nil, nil, err
	}

	return left, right, nil
}

func (c *comparison) castLeftAndRight(ctx *sql.Context, left, right any) (any, any, sql.Type, error) {
	return castLeftAndRight(ctx, c.Left().Type(ctx), c.Right().Type(ctx), left, right)
}

// convertForTimeComparison converts |val| to a Timespan for TIME comparisons.
// Leading and trailing whitespace is trimmed because MySQL still compares padded valid TIME strings
// as TIME, whereas truncated or overflowing values fall back to non-TIME comparison.
func convertForTimeComparison(ctx *sql.Context, val any) (types.Timespan, bool) {
	unwrapped, err := sql.UnwrapAny(ctx, val)
	if err != nil {
		return 0, false
	}
	if b, ok := unwrapped.([]byte); ok {
		unwrapped = string(b)
	}
	if s, ok := unwrapped.(string); ok {
		unwrapped = strings.Trim(s, sql.NumericCutSet)
	}
	res, _, err := types.TimeMaxPrecision.Convert(ctx, unwrapped)
	if err != nil {
		return 0, false
	}
	ts, ok := res.(types.Timespan)
	return ts, ok
}

func castLeftAndRight(ctx *sql.Context, lTyp, rTyp sql.Type, left, right any) (any, any, sql.Type, error) {
	leftIsEnumOrSet := types.IsEnum(lTyp) || types.IsSet(lTyp)
	rightIsEnumOrSet := types.IsEnum(rTyp) || types.IsSet(rTyp)

	// Only convert if same Enum or Set
	if leftIsEnumOrSet && rightIsEnumOrSet && types.TypesEqual(lTyp, rTyp) {
		return left, right, lTyp, nil
	}

	// If right side is convertible to enum/set, convert. Otherwise, convert left side
	if leftIsEnumOrSet && (types.IsText(rTyp) || types.IsNumber(rTyp)) {
		if r, inRange, err := lTyp.Convert(ctx, right); inRange == sql.InRange && err == nil {
			return left, r, lTyp, nil
		}
		l, _, err := types.TypeAwareConversion(ctx, left, lTyp, rTyp)
		if err != nil {
			return nil, nil, nil, err
		}
		return l, right, rTyp, nil
	}
	// If left side is convertible to enum/set, convert. Otherwise, convert right side
	if rightIsEnumOrSet && (types.IsText(lTyp) || types.IsNumber(lTyp)) {
		if l, inRange, err := rTyp.Convert(ctx, left); inRange == sql.InRange && err == nil {
			return l, right, rTyp, nil
		}
		r, _, err := types.TypeAwareConversion(ctx, right, rTyp, lTyp)
		if err != nil {
			return nil, nil, nil, err
		}
		return left, r, lTyp, nil
	}

	leftIsTemporal := types.IsTime(lTyp) || types.IsTimespan(lTyp)
	rightIsTemporal := types.IsTime(rTyp) || types.IsTimespan(rTyp)
	if (leftIsTemporal && types.IsNumber(rTyp)) || (rightIsTemporal && types.IsNumber(lTyp)) {
		cmpType := types.GetCompareType(lTyp, rTyp)
		l, _, err := types.TypeAwareConversion(ctx, left, lTyp, cmpType)
		if err != nil {
			return nil, nil, nil, err
		}
		r, _, err := types.TypeAwareConversion(ctx, right, rTyp, cmpType)
		if err != nil {
			return nil, nil, nil, err
		}
		return l, r, cmpType, nil
	}

	if types.IsTimespan(lTyp) || types.IsTimespan(rTyp) {
		if !types.IsTime(lTyp) && !types.IsTime(rTyp) {
			if l, ok := convertForTimeComparison(ctx, left); ok {
				if r, ok := convertForTimeComparison(ctx, right); ok {
					return l, r, types.TimeMaxPrecision, nil
				}
			}
		}
	}

	if types.IsTuple(lTyp) && types.IsTuple(rTyp) {
		lTupleType, rTupleType := lTyp.(types.TupleType), rTyp.(types.TupleType)
		l := make([]interface{}, len(lTupleType))
		r := make([]interface{}, len(rTupleType))
		leftTuple := left.([]interface{})
		rightTuple := right.([]interface{})
		mergedTupleType := make(types.TupleType, len(lTupleType))
		for i, _ := range leftTuple {
			var err error
			l[i], r[i], mergedTupleType[i], err = castLeftAndRight(ctx, lTupleType[i], rTupleType[i], leftTuple[i], rightTuple[i])
			if err != nil {
				return nil, nil, nil, err
			}
		}
		return l, r, mergedTupleType, nil
	}

	if types.IsTime(lTyp) || types.IsTime(rTyp) {
		l, err := convertValue(ctx, left, ConvertToDatetime, lTyp, types.MaxDatetimePrecision, 0)
		if err != nil {
			return nil, nil, nil, err
		}
		r, err := convertValue(ctx, right, ConvertToDatetime, rTyp, types.MaxDatetimePrecision, 0)
		if err != nil {
			return nil, nil, nil, err
		}
		return l, r, types.DatetimeMaxPrecision, nil
	}

	// Rely on types.JSON.Compare to handle JSON comparisons
	if types.IsJSON(lTyp) || types.IsJSON(rTyp) {
		return left, right, types.JSON, nil
	}

	if types.IsBinaryType(lTyp) || types.IsBinaryType(rTyp) {
		l, err := convertValue(ctx, left, ConvertToBinary, lTyp, 0, 0)
		if err != nil {
			return nil, nil, nil, err
		}
		r, err := convertValue(ctx, right, ConvertToBinary, rTyp, 0, 0)
		if err != nil {
			return nil, nil, nil, err
		}
		return l, r, types.LongBlob, nil
	}

	if types.IsNumber(lTyp) || types.IsNumber(rTyp) {
		if types.IsDecimal(lTyp) || types.IsDecimal(rTyp) {
			// TODO: We need to set to the actual DECIMAL type
			l, err := convertValue(ctx, left, ConvertToDecimal, lTyp, 0, 0)
			if err != nil {
				return nil, nil, nil, err
			}
			r, err := convertValue(ctx, right, ConvertToDecimal, rTyp, 0, 0)
			if err != nil {
				return nil, nil, nil, err
			}
			var intDigits, scale uint8
			if lDec, ok := lTyp.(sql.DecimalType); ok {
				intDigits = max(intDigits, lDec.Precision()-lDec.Scale())
				scale = max(scale, lDec.Scale())
			}
			if rDec, ok := rTyp.(sql.DecimalType); ok {
				intDigits = max(intDigits, rDec.Precision()-rDec.Scale())
				scale = max(scale, rDec.Scale())
			}
			prec := min(intDigits+scale, types.DecimalTypeMaxPrecision)
			scale = min(scale, types.DecimalTypeMaxScale)
			retDec, err := types.CreateDecimalType(prec, scale)
			if err != nil {
				return nil, nil, nil, err
			}
			return l, r, retDec, nil
		}

		if types.IsFloat(lTyp) || types.IsFloat(rTyp) {
			l, err := convertValue(ctx, left, ConvertToDouble, lTyp, 0, 0)
			if err != nil {
				return nil, nil, nil, err
			}
			r, err := convertValue(ctx, right, ConvertToDouble, rTyp, 0, 0)
			if err != nil {
				return nil, nil, nil, err
			}
			if err != nil {
				return nil, nil, nil, err
			}

			return l, r, types.Float64, nil
		}

		if types.IsSigned(lTyp) && types.IsSigned(rTyp) {
			l, err := convertValue(ctx, left, ConvertToSigned, lTyp, 0, 0)
			if err != nil {
				return nil, nil, nil, err
			}
			r, err := convertValue(ctx, right, ConvertToSigned, rTyp, 0, 0)
			if err != nil {
				return nil, nil, nil, err
			}
			return l, r, types.Int64, nil
		}

		if types.IsUnsigned(lTyp) && types.IsUnsigned(rTyp) {
			l, err := convertValue(ctx, left, ConvertToUnsigned, lTyp, 0, 0)
			if err != nil {
				return nil, nil, nil, err
			}
			r, err := convertValue(ctx, right, ConvertToUnsigned, rTyp, 0, 0)
			if err != nil {
				return nil, nil, nil, err
			}
			return l, r, types.Uint64, nil
		}

		// Mixed signed and unsigned integers can't necessarily be represented as float64,
		// but can be represented as decimals.
		if types.IsInteger(lTyp) && types.IsInteger(rTyp) {
			l, err := convertValue(ctx, left, ConvertToDecimal, lTyp, 0, 0)
			if err != nil {
				return nil, nil, nil, err
			}
			r, err := convertValue(ctx, right, ConvertToDecimal, rTyp, 0, 0)
			if err != nil {
				return nil, nil, nil, err
			}
			return l, r, types.InternalDecimalType, nil
		}

		l, err := convertValue(ctx, left, ConvertToDouble, lTyp, 0, 0)
		if err != nil {
			return nil, nil, nil, err
		}
		r, err := convertValue(ctx, right, ConvertToDouble, rTyp, 0, 0)
		if err != nil {
			return nil, nil, nil, err
		}
		return l, r, types.Float64, nil
	}

	l, err := convertValue(ctx, left, ConvertToChar, lTyp, 0, 0)
	if err != nil {
		return nil, nil, nil, err
	}
	r, err := convertValue(ctx, right, ConvertToChar, rTyp, 0, 0)
	if err != nil {
		return nil, nil, nil, err
	}
	return l, r, types.LongText, nil
}

// Type implements the Expression interface.
func (*comparison) Type(ctx *sql.Context) sql.Type {
	return types.Boolean
}

// Left implements Comparer interface
func (c *comparison) Left() sql.Expression { return c.BinaryExpressionStub.LeftChild }

// Right implements Comparer interface
func (c *comparison) Right() sql.Expression { return c.BinaryExpressionStub.RightChild }

// Equality is an expression that may represent equality between two parameters (the equals operator is one such example).
type Equality interface {
	BinaryExpression
	RepresentsEquality() bool
	SwapParameters(ctx *sql.Context) (Equality, error)
	ToComparer(ctx *sql.Context) (Comparer, error)
}

// Equals is a comparison that checks an expression is equal to another.
type Equals struct {
	comparison
}

var _ sql.Expression = (*Equals)(nil)
var _ sql.CollationCoercible = (*Equals)(nil)
var _ Equality = (*Equals)(nil)

// NewEquals returns a new Equals expression.
func NewEquals(left sql.Expression, right sql.Expression) *Equals {
	return &Equals{newComparison(left, right)}
}

// CollationCoercibility implements the interface sql.CollationCoercible.
func (e *Equals) CollationCoercibility(ctx *sql.Context) (collation sql.CollationID, coercibility byte) {
	return sql.Collation_binary, 5
}

// Eval implements the Expression interface.
func (e *Equals) Eval(ctx *sql.Context, row sql.Row) (interface{}, error) {
	result, err := e.Compare(ctx, row)
	if err != nil {
		if ErrNilOperand.Is(err) {
			// If result != 0, then the inputs compare unequal even if one of them is a tuple containing NULL.
			if result != 0 {
				return false, nil
			}
			return nil, nil
		}

		return nil, err
	}

	return result == 0, nil
}

// WithChildren implements the Expression interface.
func (e *Equals) WithChildren(ctx *sql.Context, children ...sql.Expression) (sql.Expression, error) {
	if len(children) != 2 {
		return nil, sql.ErrInvalidChildrenNumber.New(e, len(children), 2)
	}
	return NewEquals(children[0], children[1]), nil
}

func (e *Equals) String() string {
	if e == nil {
		return ""
	}
	return fmt.Sprintf("(%s = %s)", e.Left(), e.Right())
}

func (e *Equals) DebugString(ctx *sql.Context) string {
	if e == nil {
		return ""
	}
	pr := sql.NewTreePrinter()
	_ = pr.WriteNode("Eq")
	children := []string{sql.DebugString(ctx, e.Left()), sql.DebugString(ctx, e.Right())}
	_ = pr.WriteChildren(children...)
	return pr.String()
}

// RepresentsEquality implements the Equality interface.
func (e *Equals) RepresentsEquality() bool {
	return true
}

// SwapParameters implements the Equality interface.
func (e *Equals) SwapParameters(ctx *sql.Context) (Equality, error) {
	return NewEquals(e.RightChild, e.LeftChild), nil
}

// ToComparer implements the Equality interface.
func (e *Equals) ToComparer(ctx *sql.Context) (Comparer, error) {
	return e, nil
}

// NullSafeEquals is a comparison that checks an expression is equal to
// another, where NULLs do not coalesce to NULL and two NULLs compare equal to
// each other.
type NullSafeEquals struct {
	comparison
}

var _ sql.Expression = (*NullSafeEquals)(nil)
var _ sql.CollationCoercible = (*NullSafeEquals)(nil)

// NewNullSafeEquals returns a new NullSafeEquals expression.
func NewNullSafeEquals(left sql.Expression, right sql.Expression) *NullSafeEquals {
	return &NullSafeEquals{newComparison(left, right)}
}

// Type implements the Expression interface.
func (e *NullSafeEquals) Type(ctx *sql.Context) sql.Type {
	return types.Boolean
}

// CollationCoercibility implements the interface sql.CollationCoercible.
func (e *NullSafeEquals) CollationCoercibility(ctx *sql.Context) (collation sql.CollationID, coercibility byte) {
	return sql.Collation_binary, 5
}

func (e *NullSafeEquals) Compare(ctx *sql.Context, row sql.Row) (int, error) {
	left, right, err := e.evalLeftAndRight(ctx, row)
	if err != nil {
		return 0, err
	}

	return nullSafeCompare(ctx, e.Left().Type(ctx), e.Right().Type(ctx), e.Left(), e.Right(), left, right)
}

// nullSafeCompare compares |left| and |right|, where two NULLs compare equal and a NULL never equals a non-NULL value.
// |lExpr| and |rExpr| are the expressions they are values of, or nil as for collateCompareType.
func nullSafeCompare(ctx *sql.Context, lTyp, rTyp sql.Type, lExpr, rExpr sql.Expression, left, right any) (int, error) {
	if left == nil && right == nil {
		return 0, nil
	} else if left == nil {
		return 1, nil
	} else if right == nil {
		return -1, nil
	}

	if types.TypesEqual(lTyp, rTyp) {
		return lTyp.Compare(ctx, left, right)
	}

	// For tuples, check for NULLs before each element is cast to a common type, since
	// casting can turn a non-NULL value into NULL (e.g. 1 cast to DATETIME).
	if types.IsTuple(lTyp) && types.IsTuple(rTyp) {
		lTupleType, rTupleType := lTyp.(types.TupleType), rTyp.(types.TupleType)
		leftTuple, lOk := left.([]any)
		rightTuple, rOk := right.([]any)
		if lOk && rOk &&
			len(leftTuple) == len(rightTuple) &&
			len(lTupleType) == len(leftTuple) &&
			len(rTupleType) == len(rightTuple) {
			for i := range leftTuple {
				cmp, err := nullSafeCompare(ctx, lTupleType[i], rTupleType[i], tupleElement(lExpr, i), tupleElement(rExpr, i), leftTuple[i], rightTuple[i])
				if err != nil {
					return 0, err
				}
				if cmp != 0 {
					return cmp, nil
				}
			}
			return 0, nil
		}
	}

	left, right, compareType, err := castLeftAndRight(ctx, lTyp, rTyp, left, right)
	if err != nil {
		return 0, err
	}

	return collateCompareType(ctx, compareType, lTyp, rTyp, lExpr, rExpr).Compare(ctx, left, right)
}

// Eval implements the Expression interface.
func (e *NullSafeEquals) Eval(ctx *sql.Context, row sql.Row) (interface{}, error) {
	result, err := e.Compare(ctx, row)
	if err != nil {
		return nil, err
	}

	return result == 0, nil
}

// IsNullable implements sql.Expression
func (e *NullSafeEquals) IsNullable(ctx *sql.Context) bool {
	return false
}

// WithChildren implements the Expression interface.
func (e *NullSafeEquals) WithChildren(ctx *sql.Context, children ...sql.Expression) (sql.Expression, error) {
	if len(children) != 2 {
		return nil, sql.ErrInvalidChildrenNumber.New(e, len(children), 2)
	}
	return NewNullSafeEquals(children[0], children[1]), nil
}

func (e *NullSafeEquals) String() string {
	return fmt.Sprintf("(%s <=> %s)", e.Left(), e.Right())
}

func (e *NullSafeEquals) DebugString(ctx *sql.Context) string {
	return fmt.Sprintf("(%s <=> %s)", sql.DebugString(ctx, e.Left()), sql.DebugString(ctx, e.Right()))
}

// GreaterThan is a comparison that checks an expression is greater than another.
type GreaterThan struct {
	comparison
}

var _ sql.Expression = (*GreaterThan)(nil)
var _ sql.ValueExpression = (*GreaterThan)(nil)
var _ sql.CollationCoercible = (*GreaterThan)(nil)

// NewGreaterThan creates a new GreaterThan expression.
func NewGreaterThan(left sql.Expression, right sql.Expression) *GreaterThan {
	return &GreaterThan{newComparison(left, right)}
}

// CollationCoercibility implements the interface sql.CollationCoercible.
func (gt *GreaterThan) CollationCoercibility(ctx *sql.Context) (collation sql.CollationID, coercibility byte) {
	return sql.Collation_binary, 5
}

// Eval implements the Expression interface.
func (gt *GreaterThan) Eval(ctx *sql.Context, row sql.Row) (interface{}, error) {
	result, err := gt.Compare(ctx, row)
	if err != nil {
		if ErrNilOperand.Is(err) {
			return nil, nil
		}

		return nil, err
	}

	return result == 1, nil
}

// WithChildren implements the Expression interface.
func (gt *GreaterThan) WithChildren(ctx *sql.Context, children ...sql.Expression) (sql.Expression, error) {
	if len(children) != 2 {
		return nil, sql.ErrInvalidChildrenNumber.New(gt, len(children), 2)
	}
	return NewGreaterThan(children[0], children[1]), nil
}

func (gt *GreaterThan) String() string {
	return fmt.Sprintf("(%s > %s)", gt.Left(), gt.Right())
}

func (gt *GreaterThan) DebugString(ctx *sql.Context) string {
	pr := sql.NewTreePrinter()
	_ = pr.WriteNode("GreaterThan")
	children := []string{sql.DebugString(ctx, gt.Left()), sql.DebugString(ctx, gt.Right())}
	_ = pr.WriteChildren(children...)
	return pr.String()
}

// EvalValue implements the sql.ValueExpression interface.
func (gt *GreaterThan) EvalValue(ctx *sql.Context, row sql.ValueRow) (sql.Value, error) {
	cmp, err := gt.CompareValue(ctx, row)
	if err != nil {
		if ErrNilOperand.Is(err) {
			return sql.NullValue, nil
		}
		return sql.NullValue, err
	}
	if cmp != 1 {
		return sql.FalseValue, nil
	}
	return sql.TrueValue, nil
}

// IsValueExpression implements the ValueExpression interface.
func (gt *GreaterThan) IsValueExpression(ctx *sql.Context) bool {
	return gt.comparison.IsValueExpression(ctx)
}

// LessThan is a comparison that checks an expression is less than another.
type LessThan struct {
	comparison
}

var _ sql.Expression = (*LessThan)(nil)
var _ sql.CollationCoercible = (*LessThan)(nil)

// NewLessThan creates a new LessThan expression.
func NewLessThan(left sql.Expression, right sql.Expression) *LessThan {
	return &LessThan{newComparison(left, right)}
}

// CollationCoercibility implements the interface sql.CollationCoercible.
func (lt *LessThan) CollationCoercibility(ctx *sql.Context) (collation sql.CollationID, coercibility byte) {
	return sql.Collation_binary, 5
}

// Eval implements the expression interface.
func (lt *LessThan) Eval(ctx *sql.Context, row sql.Row) (interface{}, error) {
	result, err := lt.Compare(ctx, row)
	if err != nil {
		if ErrNilOperand.Is(err) {
			return nil, nil
		}
		return nil, err
	}
	return result == -1, nil
}

// WithChildren implements the Expression interface.
func (lt *LessThan) WithChildren(ctx *sql.Context, children ...sql.Expression) (sql.Expression, error) {
	if len(children) != 2 {
		return nil, sql.ErrInvalidChildrenNumber.New(lt, len(children), 2)
	}
	return NewLessThan(children[0], children[1]), nil
}

func (lt *LessThan) String() string {
	return fmt.Sprintf("(%s < %s)", lt.Left(), lt.Right())
}

func (lt *LessThan) DebugString(ctx *sql.Context) string {
	pr := sql.NewTreePrinter()
	_ = pr.WriteNode("LessThan")
	children := []string{sql.DebugString(ctx, lt.Left()), sql.DebugString(ctx, lt.Right())}
	_ = pr.WriteChildren(children...)
	return pr.String()
}

// EvalValue implements the sql.ValueExpression interface.
func (lt *LessThan) EvalValue(ctx *sql.Context, row sql.ValueRow) (sql.Value, error) {
	cmp, err := lt.CompareValue(ctx, row)
	if err != nil {
		if ErrNilOperand.Is(err) {
			return sql.NullValue, nil
		}
		return sql.NullValue, err
	}
	if cmp != -1 {
		return sql.FalseValue, nil
	}
	return sql.TrueValue, nil
}

// IsValueExpression implements the ValueExpression interface.
func (lt *LessThan) IsValueExpression(ctx *sql.Context) bool {
	return lt.comparison.IsValueExpression(ctx)
}

// GreaterThanOrEqual is a comparison that checks an expression is greater or equal to
// another.
type GreaterThanOrEqual struct {
	comparison
}

var _ sql.Expression = (*GreaterThanOrEqual)(nil)
var _ sql.CollationCoercible = (*GreaterThanOrEqual)(nil)

// NewGreaterThanOrEqual creates a new GreaterThanOrEqual
func NewGreaterThanOrEqual(left sql.Expression, right sql.Expression) *GreaterThanOrEqual {
	return &GreaterThanOrEqual{newComparison(left, right)}
}

// CollationCoercibility implements the interface sql.CollationCoercible.
func (gte *GreaterThanOrEqual) CollationCoercibility(ctx *sql.Context) (collation sql.CollationID, coercibility byte) {
	return sql.Collation_binary, 5
}

// Eval implements the Expression interface.
func (gte *GreaterThanOrEqual) Eval(ctx *sql.Context, row sql.Row) (interface{}, error) {
	result, err := gte.Compare(ctx, row)
	if err != nil {
		if ErrNilOperand.Is(err) {
			return nil, nil
		}
		return nil, err
	}
	return result > -1, nil
}

// WithChildren implements the Expression interface.
func (gte *GreaterThanOrEqual) WithChildren(ctx *sql.Context, children ...sql.Expression) (sql.Expression, error) {
	if len(children) != 2 {
		return nil, sql.ErrInvalidChildrenNumber.New(gte, len(children), 2)
	}
	return NewGreaterThanOrEqual(children[0], children[1]), nil
}

func (gte *GreaterThanOrEqual) String() string {
	return fmt.Sprintf("(%s >= %s)", gte.Left(), gte.Right())
}

func (gte *GreaterThanOrEqual) DebugString(ctx *sql.Context) string {
	pr := sql.NewTreePrinter()
	_ = pr.WriteNode("GreaterThanOrEqual")
	children := []string{sql.DebugString(ctx, gte.Left()), sql.DebugString(ctx, gte.Right())}
	_ = pr.WriteChildren(children...)
	return pr.String()
}

// EvalValue implements the sql.ValueExpression interface.
func (gte *GreaterThanOrEqual) EvalValue(ctx *sql.Context, row sql.ValueRow) (sql.Value, error) {
	cmp, err := gte.CompareValue(ctx, row)
	if err != nil {
		if ErrNilOperand.Is(err) {
			return sql.NullValue, nil
		}
		return sql.NullValue, err
	}
	if cmp == -1 {
		return sql.FalseValue, nil
	}
	return sql.TrueValue, nil
}

// IsValueExpression implements the ValueExpression interface.
func (gte *GreaterThanOrEqual) IsValueExpression(ctx *sql.Context) bool {
	return gte.comparison.IsValueExpression(ctx)
}

// LessThanOrEqual is a comparison that checks an expression is equal or lower than
// another.
type LessThanOrEqual struct {
	comparison
}

var _ sql.Expression = (*LessThanOrEqual)(nil)
var _ sql.CollationCoercible = (*LessThanOrEqual)(nil)

// NewLessThanOrEqual creates a LessThanOrEqual expression.
func NewLessThanOrEqual(left sql.Expression, right sql.Expression) *LessThanOrEqual {
	return &LessThanOrEqual{newComparison(left, right)}
}

// CollationCoercibility implements the interface sql.CollationCoercible.
func (lte *LessThanOrEqual) CollationCoercibility(ctx *sql.Context) (collation sql.CollationID, coercibility byte) {
	return sql.Collation_binary, 5
}

// Eval implements the Expression interface.
func (lte *LessThanOrEqual) Eval(ctx *sql.Context, row sql.Row) (interface{}, error) {
	result, err := lte.Compare(ctx, row)
	if err != nil {
		if ErrNilOperand.Is(err) {
			return nil, nil
		}

		return nil, err
	}

	return result < 1, nil
}

// WithChildren implements the Expression interface.
func (lte *LessThanOrEqual) WithChildren(ctx *sql.Context, children ...sql.Expression) (sql.Expression, error) {
	if len(children) != 2 {
		return nil, sql.ErrInvalidChildrenNumber.New(lte, len(children), 2)
	}
	return NewLessThanOrEqual(children[0], children[1]), nil
}

func (lte *LessThanOrEqual) String() string {
	return fmt.Sprintf("(%s <= %s)", lte.Left(), lte.Right())
}

func (lte *LessThanOrEqual) DebugString(ctx *sql.Context) string {
	pr := sql.NewTreePrinter()
	_ = pr.WriteNode("LessThanOrEqual")
	children := []string{sql.DebugString(ctx, lte.Left()), sql.DebugString(ctx, lte.Right())}
	_ = pr.WriteChildren(children...)
	return pr.String()
}

// EvalValue implements the sql.ValueExpression interface.
func (lte *LessThanOrEqual) EvalValue(ctx *sql.Context, row sql.ValueRow) (sql.Value, error) {
	cmp, err := lte.CompareValue(ctx, row)
	if err != nil {
		if ErrNilOperand.Is(err) {
			return sql.NullValue, nil
		}
		return sql.NullValue, err
	}
	if cmp == 1 {
		return sql.FalseValue, nil
	}
	return sql.TrueValue, nil
}

// IsValueExpression implements the ValueExpression interface.
func (lte *LessThanOrEqual) IsValueExpression(ctx *sql.Context) bool {
	return lte.comparison.IsValueExpression(ctx)
}

var (
	// ErrUnsupportedInOperand is returned when there is an invalid righthand
	// operand in an IN operator.
	ErrUnsupportedInOperand = errors.NewKind("right operand in IN operation must be tuple, but is %T")
)
