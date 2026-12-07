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
	"strconv"
	"strings"
	"unicode/utf8"

	"github.com/cockroachdb/apd/v3"
	"github.com/dolthub/vitess/go/mysql"
	"github.com/dolthub/vitess/go/sqltypes"
	"gopkg.in/src-d/go-errors.v1"

	"github.com/dolthub/go-mysql-server/sql"
	"github.com/dolthub/go-mysql-server/sql/types"
)

// ErrConvertExpression is returned when a conversion is not possible.
var ErrConvertExpression = errors.NewKind("expression '%v': couldn't convert to %v")

const (
	// ConvertToBinary is a conversion to binary.
	ConvertToBinary = "binary"
	// ConvertToChar is a conversion to char.
	ConvertToChar = "char"
	// ConvertToNChar is a conversion to nchar.
	ConvertToNChar = "nchar"
	// ConvertToDate is a conversion to date.
	ConvertToDate = "date"
	// ConvertToDatetime is a conversion to datetime.
	ConvertToDatetime = "datetime"
	// ConvertToDecimal is a conversion to decimal.
	ConvertToDecimal = "decimal"
	// ConvertToFloat is a conversion to float.
	ConvertToFloat = "float"
	// ConvertToDouble is a conversion to double.
	ConvertToDouble = "double"
	// ConvertToJSON is a conversion to json.
	ConvertToJSON = "json"
	// ConvertToReal is a conversion to double.
	ConvertToReal = "real"
	// ConvertToSigned is a conversion to signed.
	ConvertToSigned = "signed"
	// ConvertToTime is a conversion to time.
	ConvertToTime = "time"
	// ConvertToYear isa convert to year.
	ConvertToYear = "year"
	// ConvertToUnsigned is a conversion to unsigned.
	ConvertToUnsigned = "unsigned"
)

// Convert represent a CAST(x AS T) or CONVERT(x, T) operation that casts x expression to type T.
type Convert struct {
	UnaryExpressionStub

	// convType is the type expressions will be converted to
	convType sql.Type
	// castToType is a string representation of the base type to which we are casting (e.g. "char", "float", "decimal")
	castToType string
	// typeLength is the optional length parameter for types that support it (e.g. "char(10)")
	typeLength int
	// hasTypeLength is true when a length was explicitly given for a string conversion, e.g. "char(0)". When it is
	// true, CHAR and BINARY conversions are truncated to |typeLength|.
	hasTypeLength bool
	// typeScale is the optional scale parameter for types that support it (e.g. "decimal(10, 2)")
	typeScale int
}

var _ sql.Expression = (*Convert)(nil)
var _ sql.CollationCoercible = (*Convert)(nil)

// CreateConvertType maps the castToType string to the matching type.
func CreateConvertType(castToType string, typeLength, typeScale int) (sql.Type, error) {
	var res sql.Type
	var err error
	switch strings.ToLower(castToType) {
	case ConvertToBinary:
		res = types.LongBlob
	case ConvertToChar, ConvertToNChar:
		res = types.LongText
	case ConvertToDate:
		res = types.Date
	case ConvertToDatetime:
		res, err = types.CreateDatetimeType(sqltypes.Datetime, typeLength)
	case ConvertToDecimal:
		res, err = createConvertedDecimalType(typeLength, typeScale)
	case ConvertToFloat:
		res = types.Float32
	case ConvertToDouble, ConvertToReal:
		res = types.Float64
	case ConvertToJSON:
		res = types.JSON
	case ConvertToSigned:
		res = types.Int64
	case ConvertToTime:
		res, err = types.CreateTimespanType(typeLength)
	case ConvertToUnsigned:
		res = types.Uint64
	case ConvertToYear:
		res = types.Year
	default:
		res = types.Null
	}
	if err != nil {
		return nil, err
	}
	return res, nil
}

// NewConvert creates a new Convert expression that will attempt to convert the specified expression |expr| into the
// |castToType| type. All optional parameters (i.e. typeLength, typeScale, and charset) are omitted and initialized
// to their zero values.
func NewConvert(expr sql.Expression, convType sql.Type, castToType string) *Convert {
	disableRounding(expr)
	return &Convert{
		UnaryExpressionStub: UnaryExpressionStub{Child: expr},
		convType:            convType,
		castToType:          strings.ToLower(castToType),
	}
}

// NewConvertWithLengthAndScale creates a new Convert expression that will attempt to convert |expr| into the
// |castToType| type, with |typeLength| specifying a length constraint of the converted type, and |typeScale| specifying
// a scale constraint of the converted type.
func NewConvertWithLengthAndScale(expr sql.Expression, convType sql.Type, castToType string, typeLength, typeScale int) *Convert {
	disableRounding(expr)
	return &Convert{
		UnaryExpressionStub: UnaryExpressionStub{Child: expr},
		convType:            convType,
		castToType:          strings.ToLower(castToType),
		typeLength:          typeLength,
		hasTypeLength:       typeLength > 0,
		typeScale:           typeScale,
	}
}

// NewConvertWithExplicitLength creates a new Convert expression like NewConvertWithLengthAndScale, but treats
// |typeLength| as an explicitly specified length even when it is 0, e.g. "char(0)".
func NewConvertWithExplicitLength(expr sql.Expression, convType sql.Type, castToType string, typeLength, typeScale int) *Convert {
	c := NewConvertWithLengthAndScale(expr, convType, castToType, typeLength, typeScale)
	c.hasTypeLength = true
	return c
}

// GetConvertToType returns which type the both left and right values should be converted to.
// If neither sql.Type represent number, then converted to string. Otherwise, we try to get
// the appropriate type to avoid any precision loss.
func GetConvertToType(l, r sql.Type) string {
	if types.Null == l {
		return GetConvertToType(r, r)
	}
	if types.Null == r {
		return GetConvertToType(l, l)
	}

	if !types.IsNumber(l) || !types.IsNumber(r) {
		// Special handling for BLOB types - preserve binary data
		if types.IsBlobType(l) || types.IsBlobType(r) {
			return ConvertToBinary
		}
		return ConvertToChar
	}

	if types.IsDecimal(l) || types.IsDecimal(r) {
		return ConvertToDecimal
	}
	if types.IsBit(l) || types.IsBit(r) {
		return ConvertToSigned
	}
	if types.IsUnsigned(l) && types.IsUnsigned(r) {
		return ConvertToUnsigned
	}
	if types.IsSigned(l) && types.IsSigned(r) {
		return ConvertToSigned
	}
	if types.IsInteger(l) && types.IsInteger(r) {
		return ConvertToSigned
	}

	return ConvertToChar
}

// IsNullable implements the Expression interface.
func (c *Convert) IsNullable(ctx *sql.Context) bool {
	switch c.castToType {
	case ConvertToDate, ConvertToDatetime, ConvertToBinary, ConvertToChar, ConvertToNChar:
		return true
	default:
		return c.Child.IsNullable(ctx)
	}
}

// Type implements the Expression interface.
func (c *Convert) Type(ctx *sql.Context) sql.Type {
	return c.convType
}

// CollationCoercibility implements the interface sql.CollationCoercible.
func (c *Convert) CollationCoercibility(ctx *sql.Context) (collation sql.CollationID, coercibility byte) {
	switch c.castToType {
	case ConvertToBinary:
		return sql.Collation_binary, 2
	case ConvertToChar, ConvertToNChar:
		return ctx.GetCollation(), 2
	case ConvertToDate:
		return sql.Collation_binary, 5
	case ConvertToDatetime:
		return sql.Collation_binary, 5
	case ConvertToDecimal:
		return sql.Collation_binary, 5
	case ConvertToDouble, ConvertToReal, ConvertToFloat:
		return sql.Collation_binary, 5
	case ConvertToJSON:
		return ctx.GetCharacterSet().BinaryCollation(), 2
	case ConvertToSigned:
		return sql.Collation_binary, 5
	case ConvertToTime:
		return sql.Collation_binary, 5
	case ConvertToUnsigned:
		return sql.Collation_binary, 5
	case ConvertToYear:
		return sql.Collation_binary, 5
	default:
		return sql.Collation_binary, 7
	}
}

// String implements the Stringer interface.
func (c *Convert) String() string {
	extraTypeInfo := ""
	if c.typeLength > 0 || c.hasTypeLength {
		if c.typeScale > 0 {
			extraTypeInfo = fmt.Sprintf("(%d,%d)", c.typeLength, c.typeScale)
		} else {
			extraTypeInfo = fmt.Sprintf("(%d)", c.typeLength)
		}
	}
	return fmt.Sprintf("convert(%v, %v%s)", c.Child, c.castToType, extraTypeInfo)
}

// DebugString implements the Expression interface.
func (c *Convert) DebugString(ctx *sql.Context) string {
	pr := sql.NewTreePrinter()
	_ = pr.WriteNode("convert")
	children := []string{
		fmt.Sprintf("type: %v", c.castToType),
	}

	if c.typeLength > 0 || c.hasTypeLength {
		children = append(children, fmt.Sprintf("typeLength: %v", c.typeLength))
	}

	if c.typeScale > 0 {
		children = append(children, fmt.Sprintf("typeScale: %v", c.typeScale))
	}

	children = append(children, sql.DebugString(ctx, c.Child))

	_ = pr.WriteChildren(children...)
	return pr.String()
}

// WithChildren implements the Expression interface.
func (c *Convert) WithChildren(ctx *sql.Context, children ...sql.Expression) (sql.Expression, error) {
	if len(children) != 1 {
		return nil, sql.ErrInvalidChildrenNumber.New(c, len(children), 1)
	}
	nc := *c
	nc.Child = children[0]
	disableRounding(nc.Child)
	return &nc, nil
}

// Eval implements the Expression interface.
func (c *Convert) Eval(ctx *sql.Context, row sql.Row) (interface{}, error) {
	if c.hasTypeLength && c.typeLength > 0 {
		switch c.castToType {
		case ConvertToBinary:
			if exceeded, err := sql.WarnIfMaxPacketSizeExceeded(ctx, "cast_as_binary", int64(c.typeLength), 0, 1); err != nil || exceeded {
				return nil, err
			}
		case ConvertToChar, ConvertToNChar:
			if exceeded, err := sql.WarnIfMaxPacketSizeExceeded(ctx, "cast_as_char", int64(c.typeLength), 0, 1); err != nil || exceeded {
				return nil, err
			}
		}
	}

	val, err := c.Child.Eval(ctx, row)
	if err != nil {
		return nil, err
	}

	if val == nil {
		return nil, nil
	}

	// Should always return nil, and a warning instead
	casted, err := convertValue(ctx, val, c.castToType, c.Child.Type(ctx), c.typeLength, c.typeScale)
	if err != nil {
		if c.castToType == ConvertToJSON {
			return nil, JsonFunctionError("cast_as_json", 1, err)
		}
		ctx.Warn(mysql.ERTruncatedWrongValue, "%s", err.Error())
		return nil, nil
	}

	if c.hasTypeLength {
		return c.truncateToTypeLength(ctx, casted), nil
	}

	return casted, nil
}

// truncateToTypeLength truncates the result of a CHAR or BINARY conversion to the explicitly specified type length,
// measured in characters for CHAR and in bytes for BINARY, and warns when any data is truncated.
func (c *Convert) truncateToTypeLength(ctx *sql.Context, val any) any {
	var truncated any
	var original string
	switch c.castToType {
	case ConvertToChar, ConvertToNChar:
		var s string
		switch v := val.(type) {
		case string:
			s = v
		case []byte:
			s = string(v)
		default:
			return val
		}

		if utf8.RuneCountInString(s) <= c.typeLength {
			return val
		}

		runes := 0
		for i := range s {
			if runes == c.typeLength {
				truncated = s[:i]
				break
			}
			runes++
		}
		original = s
	case ConvertToBinary:
		b, ok := val.([]byte)
		if !ok || len(b) <= c.typeLength {
			return val
		}

		truncated = b[:c.typeLength]
		original = string(b)
	default:
		return val
	}

	typeName := strings.ToUpper(c.castToType)
	if c.castToType == ConvertToNChar {
		typeName = strings.ToUpper(ConvertToChar)
	}
	ctx.Warn(mysql.ERTruncatedWrongValue, "Truncated incorrect %s(%d) value: '%s'", typeName, c.typeLength, original)
	return truncated
}

// convertValue converts a value from its current type to the specified target type for CAST/CONVERT operations.
// It handles type-specific conversion logic and applies length/scale constraints where applicable.
// If |typeLength| and |typeScale| are 0, they are ignored, otherwise they are used as constraints on the
// converted type where applicable (e.g. Char conversion supports only |typeLength|, Decimal conversion supports
// |typeLength| and |typeScale|).
// Only returns an error if converting to JSON, Date, and Datetime; the zero value is returned for float types.
// Nil is returned in all other cases.
func convertValue(ctx *sql.Context, val any, castTo string, origType sql.Type, typeLength, typeScale int) (any, error) {
	if val == nil {
		return nil, nil
	}
	var convType sql.Type
	var err error
	castTo = strings.ToLower(castTo)
	switch castTo {
	case ConvertToBinary:
		val, _, err = types.TypeAwareConversion(ctx, val, origType, types.LongBlob)
		if err != nil {
			return nil, nil
		}

		if types.IsTextOnly(origType) {
			// For string types we need to re-encode the string as we want the binary representation of the character set
			encoder := origType.(sql.StringType).Collation().CharacterSet().Encoder()
			encodedBytes, ok := encoder.Encode(val.([]byte))
			if !ok {
				return nil, fmt.Errorf("unable to re-encode string to convert to binary")
			}
			val = encodedBytes
		}
		if bb, ok := val.([]byte); ok && len(bb) < typeLength {
			val = append(bb, make([]byte, typeLength-len(bb))...)
		}
		return val, nil
	case ConvertToChar, ConvertToNChar:
		val, _, err = types.TypeAwareConversion(ctx, val, origType, types.LongText)
		if err != nil {
			return nil, nil
		}
		return val, nil
	case ConvertToJSON:
		val, _, err = types.JSON.Convert(ctx, val)
		if err != nil {
			return nil, err
		}
		return val, nil
	case ConvertToDate:
		val, _, err = types.Date.Convert(ctx, val)
		if err != nil && !sql.HandleConvertWarning(ctx, err) {
			return nil, err
		}
		return val, nil
	case ConvertToDatetime:
		var dtType sql.Type
		dtType, err = types.CreateDatetimeType(sqltypes.Datetime, typeLength)
		if err != nil {
			return nil, err
		}
		val, _, err = dtType.Convert(ctx, val)
		if err != nil && !sql.HandleConvertWarning(ctx, err) {
			return nil, err
		}
		return val, nil
	case ConvertToTime:
		var timeType sql.Type
		timeType, err = types.CreateTimespanType(typeLength)
		if err != nil {
			return nil, err
		}
		val, _, err = timeType.Convert(ctx, val)
		if err != nil && !sql.HandleConvertWarning(ctx, err) {
			return nil, err
		}
		return val, nil
	case ConvertToDecimal:
		convType, err = createConvertedDecimalType(typeLength, typeScale)
		if err != nil {
			return nil, err
		}
	case ConvertToFloat:
		convType = types.Float32
	case ConvertToDouble, ConvertToReal:
		convType = types.Float64
	case ConvertToSigned:
		if u, ok := val.(uint64); ok {
			return int64(u), nil
		}

		if str, ok := val.(string); ok {
			prefix, truncated := types.TruncateStringToInt(str)
			u, parseErr := strconv.ParseUint(strings.TrimPrefix(prefix, "+"), 10, 64)
			if u > math.MaxInt64 {
				// ParseUint saturates at MaxUint64 on overflow. MySQL returns its
				// signed complement with only a truncation warning in that case.
				if truncated || parseErr != nil {
					ctx.Warn(mysql.ERTruncatedWrongValue, "Truncated incorrect INTEGER value: '%s'", str)
				}

				if parseErr == nil {
					ctx.Warn(1105, "Cast to signed converted positive out-of-range integer to its negative complement")
				}

				return int64(u), nil
			}
		}

		convType = types.Int64
	case ConvertToUnsigned:
		convType = types.Uint64
	case ConvertToYear:
		convType = types.Uint64
	default:
		return nil, nil
	}

	var inRange sql.ConvertInRange
	origVal := val
	val, inRange, err = types.TypeAwareConversion(ctx, val, origType, convType)
	if err != nil {
		if types.ErrConvertToDecimalLimit.Is(err) {
			if decType, ok := convType.(sql.DecimalType); ok {
				if bound, ok := decimalBoundOf(decType, origVal); ok {
					ctx.Warn(mysql.ERWarnDataOutOfRange, "%s", err.Error())
					return bound, nil
				}
			}
		}
		if !sql.ErrTruncatedIncorrect.Is(err) {
			return convType.Zero(), nil
		}
		ctx.Warn(mysql.ERTruncatedWrongValue, "%s", err.Error())
	}
	if inRange != sql.InRange && castTo == ConvertToUnsigned {
		ctx.Warn(1105, "Cast to unsigned converted negative integer to its positive complement")
	}
	return val, nil
}

// decimalBoundOf returns the largest value of |decType| for a positive |val| and the smallest for a negative one, which
// is what MySQL converts a value outside of the range of a decimal type to.
func decimalBoundOf(decType sql.DecimalType, val any) (*apd.Decimal, bool) {
	dec, err := decType.ConvertToDecimal(val)
	if dec == nil || (err != nil && !sql.ErrTruncatedIncorrect.Is(err)) {
		return nil, false
	}
	bound := new(apd.Decimal)
	if _, err = apd.BaseContext.Sub(bound, decType.ExclusiveUpperBound(), apd.New(1, -int32(decType.Scale()))); err != nil {
		return nil, false
	}
	if dec.Negative {
		bound.Neg(bound)
	}
	return bound, true
}

// createConvertedDecimalType creates a new Decimal type with the specified |precision| and |scale|.
// if length and scale are zero, types.InternalDecimalType is returned
func createConvertedDecimalType(length, scale int) (sql.DecimalType, error) {
	if length > 0 || scale > 0 {
		dt, err := types.CreateColumnDecimalType(uint8(length), uint8(scale))
		if err != nil {
			return nil, err
		}
		return dt, nil
	}
	return types.InternalDecimalType, nil
}
