// Copyright 2022 Dolthub, Inc.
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

package types

import (
	"context"
	"encoding/hex"
	"errors"
	"fmt"
	"math"
	"reflect"
	"strconv"
	"strings"
	"time"
	"unicode"

	"github.com/cockroachdb/apd/v3"
	"github.com/dolthub/vitess/go/sqltypes"
	"github.com/dolthub/vitess/go/vt/proto/query"

	"github.com/dolthub/go-mysql-server/sql"
	"github.com/dolthub/go-mysql-server/sql/values"
)

var (
	// Boolean is a synonym for TINYINT(1)
	Boolean = MustCreateNumberTypeWithDisplayWidth(sqltypes.Int8, 1)
	// Int8 is an integer of 8 bits
	Int8 = MustCreateNumberType(sqltypes.Int8)
	// Uint8 is an unsigned integer of 8 bits
	Uint8 = MustCreateNumberType(sqltypes.Uint8)
	// Int16 is an integer of 16 bits
	Int16 = MustCreateNumberType(sqltypes.Int16)
	// Uint16 is an unsigned integer of 16 bits
	Uint16 = MustCreateNumberType(sqltypes.Uint16)
	// Int24 is an integer of 24 bits.
	Int24 = MustCreateNumberType(sqltypes.Int24)
	// Uint24 is an unsigned integer of 24 bits.
	Uint24 = MustCreateNumberType(sqltypes.Uint24)
	// Int32 is an integer of 32 bits.
	Int32 = MustCreateNumberType(sqltypes.Int32)
	// Uint32 is an unsigned integer of 32 bits.
	Uint32 = MustCreateNumberType(sqltypes.Uint32)
	// Int64 is an integer of 64 bytes.
	Int64 = MustCreateNumberType(sqltypes.Int64)
	// Uint64 is an unsigned integer of 64 bits.
	Uint64 = MustCreateNumberType(sqltypes.Uint64)
	// Float32 is a floating point number of 32 bits.
	Float32 = MustCreateNumberType(sqltypes.Float32)
	// Float64 is a floating point number of 64 bits.
	Float64 = MustCreateNumberType(sqltypes.Float64)

	// DecimalMaxUint64 represents the max value an uint64 can hold
	DecimalMaxUint64 = DecimalFromUint64(math.MaxUint64)
	// DecimalMaxInt64 represents the max value an int64 can hold
	DecimalMaxInt64 = DecimalFromInt64(math.MaxInt64)
	// DecimalMinInt64 represents the min value an int64 can hold
	DecimalMinInt64 = DecimalFromInt64(math.MinInt64)

	numberInt8ValueType    = reflect.TypeOf(int8(0))
	numberInt16ValueType   = reflect.TypeOf(int16(0))
	numberInt32ValueType   = reflect.TypeOf(int32(0))
	numberInt64ValueType   = reflect.TypeOf(int64(0))
	numberUint8ValueType   = reflect.TypeOf(uint8(0))
	numberUint16ValueType  = reflect.TypeOf(uint16(0))
	numberUint32ValueType  = reflect.TypeOf(uint32(0))
	numberUint64ValueType  = reflect.TypeOf(uint64(0))
	numberFloat32ValueType = reflect.TypeOf(float32(0))
	numberFloat64ValueType = reflect.TypeOf(float64(0))
)

type Round bool

const (
	ShouldTruncate Round = false
	ShouldRound    Round = true
)

type NumberTypeImpl_ struct {
	baseType     query.Type
	displayWidth int
	// zerofill is set for columns declared ZEROFILL. Values of these columns are padded with leading zeros up to
	// |displayWidth| when they are returned to a client.
	zerofill bool
	// unsigned is set for FLOAT and DOUBLE columns declared UNSIGNED or ZEROFILL, which don't accept negative values.
	// The base type of an integer type says whether it's unsigned.
	unsigned bool
}

// MaxDisplayWidth is the largest display width MySQL accepts for an integer column.
const MaxDisplayWidth = 255

var _ sql.Type = NumberTypeImpl_{}
var _ sql.ValueType = NumberTypeImpl_{}
var _ sql.CollationCoercible = NumberTypeImpl_{}
var _ sql.NumberType = NumberTypeImpl_{}
var _ sql.RoundingNumberType = NumberTypeImpl_{}

// CreateNumberType creates a NumberType.
func CreateNumberType(baseType query.Type) (sql.NumberType, error) {
	return CreateNumberTypeWithDisplayWidth(baseType, 0)
}

// CreateNumberTypeWithDisplayWidth creates a NumberType that includes optional |displayWidth| metadata. Note that
// MySQL only allows a |displayWidth| of 1 for Int8 (i.e. TINYINT(1)); any other combination of |displayWidth| and
// |baseType| is not supported and will cause this function to return an error.
func CreateNumberTypeWithDisplayWidth(baseType query.Type, displayWidth int) (sql.NumberType, error) {
	switch baseType {
	case sqltypes.Int8, sqltypes.Uint8, sqltypes.Int16, sqltypes.Uint16, sqltypes.Int24, sqltypes.Uint24,
		sqltypes.Int32, sqltypes.Uint32, sqltypes.Int64, sqltypes.Uint64, sqltypes.Float32, sqltypes.Float64:
		// displayWidth of 0 is valid for all types, displayWidth of 1 is only valid for Int8
		if displayWidth == 0 || (displayWidth == 1 && baseType == sqltypes.Int8) {
			return NumberTypeImpl_{
				baseType:     baseType,
				displayWidth: displayWidth,
			}, nil
		}
		return nil, fmt.Errorf("display width of %d is not valid for type %s", displayWidth, baseType.String())
	}
	return nil, fmt.Errorf("%v is not a valid number base type", baseType.String())
}

// CreateZerofillNumberType creates a NumberType declared ZEROFILL. ZEROFILL makes a column unsigned, so a signed
// integer |baseType| is changed to its unsigned counterpart, and a FLOAT or DOUBLE is made unsigned. A |displayWidth|
// of 0 uses MySQL's default width for the type, which for an integer is the number of digits of its largest value.
// Unlike other integer types, a ZEROFILL integer type keeps any display width from 1 to MaxDisplayWidth, since MySQL
// uses it to pad values. FLOAT and DOUBLE always use their default width.
func CreateZerofillNumberType(baseType query.Type, displayWidth int) (sql.NumberType, error) {
	if baseType == sqltypes.Float32 || baseType == sqltypes.Float64 {
		if displayWidth != 0 {
			return nil, fmt.Errorf("display width of %d is not valid for type %s", displayWidth, baseType.String())
		}
		t := NumberTypeImpl_{baseType: baseType, zerofill: true, unsigned: true}
		t.displayWidth = int(t.maxDigits())
		return t, nil
	}
	unsignedType, ok := unsignedIntegerTypes[baseType]
	if !ok {
		return nil, fmt.Errorf("ZEROFILL is not supported for type %s", baseType.String())
	}
	if displayWidth < 0 || displayWidth > MaxDisplayWidth {
		return nil, fmt.Errorf("display width of %d is not valid for type %s", displayWidth, baseType.String())
	}
	t := NumberTypeImpl_{
		baseType:     unsignedType,
		displayWidth: displayWidth,
		zerofill:     true,
	}
	if displayWidth == 0 {
		t.displayWidth = int(t.maxDigits())
	}
	return t, nil
}

// CreateUnsignedFloatType creates a FLOAT or DOUBLE type declared UNSIGNED, which doesn't accept negative values.
func CreateUnsignedFloatType(baseType query.Type) (sql.NumberType, error) {
	if baseType != sqltypes.Float32 && baseType != sqltypes.Float64 {
		return nil, fmt.Errorf("%v is not a floating point type", baseType.String())
	}
	return NumberTypeImpl_{baseType: baseType, unsigned: true}, nil
}

// MustCreateZerofillNumberType is the same as CreateZerofillNumberType except it panics on errors.
func MustCreateZerofillNumberType(baseType query.Type, displayWidth int) sql.NumberType {
	nt, err := CreateZerofillNumberType(baseType, displayWidth)
	if err != nil {
		panic(err)
	}
	return nt
}

// unsignedIntegerTypes maps each integer type to its unsigned counterpart.
var unsignedIntegerTypes = map[query.Type]query.Type{
	sqltypes.Int8:   sqltypes.Uint8,
	sqltypes.Uint8:  sqltypes.Uint8,
	sqltypes.Int16:  sqltypes.Uint16,
	sqltypes.Uint16: sqltypes.Uint16,
	sqltypes.Int24:  sqltypes.Uint24,
	sqltypes.Uint24: sqltypes.Uint24,
	sqltypes.Int32:  sqltypes.Uint32,
	sqltypes.Uint32: sqltypes.Uint32,
	sqltypes.Int64:  sqltypes.Uint64,
	sqltypes.Uint64: sqltypes.Uint64,
}

// MustCreateNumberType is the same as CreateNumberType except it panics on errors.
func MustCreateNumberType(baseType query.Type) sql.NumberType {
	nt, err := CreateNumberType(baseType)
	if err != nil {
		panic(err)
	}
	return nt
}

// MustCreateNumberTypeWithDisplayWidth is the same as CreateNumberTypeWithDisplayWidth except it panics on errors.
func MustCreateNumberTypeWithDisplayWidth(baseType query.Type, displayWidth int) sql.NumberType {
	nt, err := CreateNumberTypeWithDisplayWidth(baseType, displayWidth)
	if err != nil {
		panic(err)
	}
	return nt
}

// IsNumericType implements the NumberType interface.
func (t NumberTypeImpl_) IsNumericType() bool {
	return true
}

// Compare implements Type interface.
func (t NumberTypeImpl_) Compare(s context.Context, a interface{}, b interface{}) (int, error) {
	if hasNulls, res := CompareNulls(a, b); hasNulls {
		return res, nil
	}

	switch t.baseType {
	case sqltypes.Uint8, sqltypes.Uint16, sqltypes.Uint24, sqltypes.Uint32, sqltypes.Uint64:
		ca, _, err := convertToUint64(t, a, ShouldTruncate)
		if err != nil {
			return 0, err
		}
		cb, _, err := convertToUint64(t, b, ShouldTruncate)
		if err != nil {
			return 0, err
		}

		if ca == cb {
			return 0, nil
		}
		if ca < cb {
			return -1, nil
		}
		return +1, nil
	case sqltypes.Float32, sqltypes.Float64:
		ca, err := convertToFloat64(t, a)
		if err != nil {
			return 0, err
		}
		cb, err := convertToFloat64(t, b)
		if err != nil {
			return 0, err
		}

		if ca == cb {
			return 0, nil
		}
		if ca < cb {
			return -1, nil
		}
		return +1, nil
	default:
		ca, _, err := convertToInt64(t, a, ShouldTruncate)
		// TODO: handle sql.ErrTruncatedIncorrect error here
		if err != nil {
			ca = 0
		}
		// TODO: handle sql.ErrTruncatedIncorrect error here
		cb, _, err := convertToInt64(t, b, ShouldTruncate)
		if err != nil {
			cb = 0
		}

		if ca == cb {
			return 0, nil
		}
		if ca < cb {
			return -1, nil
		}
		return +1, nil
	}
}

// CompareValue implements the ValueType interface
func (t NumberTypeImpl_) CompareValue(ctx *sql.Context, a, b sql.Value) (int, error) {
	if hasNulls, res := CompareNullValues(a, b); hasNulls {
		return res, nil
	}

	switch t.baseType {
	case sqltypes.Uint8, sqltypes.Uint16, sqltypes.Uint24, sqltypes.Uint32, sqltypes.Uint64:
		ca, _, err := convertValueToUint64(ctx, a)
		if err != nil {
			return 0, err
		}
		cb, _, err := convertValueToUint64(ctx, b)
		if err != nil {
			return 0, err
		}

		if ca == cb {
			return 0, nil
		}
		if ca < cb {
			return -1, nil
		}
		return +1, nil
	case sqltypes.Float32, sqltypes.Float64:
		ca, err := convertValueToFloat64(ctx, a)
		if err != nil {
			return 0, err
		}
		cb, err := convertValueToFloat64(ctx, b)
		if err != nil {
			return 0, err
		}

		if ca == cb {
			return 0, nil
		}
		if ca < cb {
			return -1, nil
		}
		return +1, nil
	default:
		ca, _, err := convertValueToInt64(ctx, a)
		if err != nil {
			return 0, err
		}
		cb, _, err := convertValueToInt64(ctx, b)
		if err != nil {
			return 0, err
		}

		if ca == cb {
			return 0, nil
		}
		if ca < cb {
			return -1, nil
		}
		return +1, nil
	}
}

// Convert implements Type interface.
func (t NumberTypeImpl_) Convert(ctx context.Context, v interface{}) (interface{}, sql.ConvertInRange, error) {
	var err error
	if v == nil {
		return nil, sql.InRange, nil
	}

	if jv, ok := v.(sql.JSONWrapper); ok {
		v, err = jv.ToInterface(ctx)
		if err != nil {
			return nil, sql.InRange, err
		}
	}

	// TODO: This can be cleaned up a lot. The max/min values can be passed into the convert functions and checked
	//  there to avoid doing extra checks. Range checks seem to be inconsistent, sometimes we do them multiple times,
	//  sometimes we skip them altogether. We also do a lot of back and forth casting; for example, the int8 case will
	//  cast the value into an int64 during convertToInt64 and then cast it back to an int8.
	switch t.baseType {
	case sqltypes.Int8:
		num, inRange, err := convertToInt64(t, v, ShouldTruncate)
		if err != nil && !sql.ErrTruncatedIncorrect.Is(err) {
			return int8(num), inRange, err
		}
		if num > math.MaxInt8 {
			return int8(math.MaxInt8), sql.Overflow, nil
		}
		if num < math.MinInt8 {
			return int8(math.MinInt8), sql.Underflow, nil
		}
		return int8(num), sql.InRange, err
	case sqltypes.Uint8:
		num, inRange, err := convertToInt64(t, v, ShouldTruncate)
		if err != nil && !sql.ErrTruncatedIncorrect.Is(err) {
			return uint8(num), inRange, err
		}
		if num > math.MaxUint8 {
			return uint8(math.MaxUint8), sql.Overflow, nil
		}
		if num < 0 {
			return uint8(math.MaxUint8 + num + 1), sql.Underflow, nil
		}
		return uint8(num), sql.InRange, err
	case sqltypes.Int16:
		num, inRange, err := convertToInt64(t, v, ShouldTruncate)
		if err != nil && !sql.ErrTruncatedIncorrect.Is(err) {
			return int16(num), inRange, err
		}
		if num > math.MaxInt16 {
			return int16(math.MaxInt16), sql.Overflow, nil
		}
		if num < math.MinInt16 {
			return int16(math.MinInt16), sql.Underflow, nil
		}
		return int16(num), sql.InRange, err
	case sqltypes.Uint16:
		num, inRange, err := convertToInt64(t, v, ShouldTruncate)
		if err != nil && !sql.ErrTruncatedIncorrect.Is(err) {
			return uint16(num), inRange, err
		}
		if num > math.MaxUint16 {
			return uint16(math.MaxUint16), sql.Overflow, nil
		}
		if num < 0 {
			return uint16(math.MaxUint16 + num + 1), sql.Underflow, nil
		}
		return uint16(num), sql.InRange, err
	case sqltypes.Int24:
		num, inRange, err := convertToInt64(t, v, ShouldTruncate)
		if err != nil && !sql.ErrTruncatedIncorrect.Is(err) {
			return int32(num), inRange, err
		}
		if num > (1<<23 - 1) {
			return int32(1<<23 - 1), sql.Overflow, nil
		}
		if num < (-1 << 23) {
			return int32(-1 << 23), sql.Underflow, nil
		}
		return int32(num), sql.InRange, err
	case sqltypes.Uint24:
		num, inRange, err := convertToInt64(t, v, ShouldTruncate)
		if err != nil && !sql.ErrTruncatedIncorrect.Is(err) {
			return uint32(num), inRange, err
		}
		if num >= (1 << 24) {
			return uint32(1<<24 - 1), sql.Overflow, nil
		}
		if num < 0 {
			return uint32(1<<24 + num), sql.Underflow, nil
		}
		return uint32(num), sql.InRange, err
	case sqltypes.Int32:
		num, inRange, err := convertToInt64(t, v, ShouldTruncate)
		if err != nil && !sql.ErrTruncatedIncorrect.Is(err) {
			return int32(num), inRange, err
		}
		if num > math.MaxInt32 {
			return int32(math.MaxInt32), sql.Overflow, nil
		}
		if num < math.MinInt32 {
			return int32(math.MinInt32), sql.Underflow, nil
		}
		return int32(num), sql.InRange, err
	case sqltypes.Uint32:
		num, inRange, err := convertToInt64(t, v, ShouldTruncate)
		if err != nil && !sql.ErrTruncatedIncorrect.Is(err) {
			return uint32(num), inRange, err
		}
		if num > math.MaxUint32 {
			return uint32(math.MaxUint32), sql.Overflow, nil
		}
		if num < 0 {
			return uint32(math.MaxUint32 + num + 1), sql.Underflow, nil
		}
		return uint32(num), sql.InRange, err
	case sqltypes.Int64:
		return convertToInt64(t, v, ShouldTruncate)
	case sqltypes.Uint64:
		return convertToUint64(t, v, ShouldTruncate)
	case sqltypes.Float32:
		num, err := convertToFloat64(t, v)
		if err != nil && !sql.ErrTruncatedIncorrect.Is(err) {
			return float32(num), sql.InRange, err
		}
		if num > math.MaxFloat32 {
			return float32(math.MaxFloat32), sql.Overflow, nil
		}
		if t.unsigned && num <= 0 {
			if num < 0 {
				return float32(0), sql.Underflow, nil
			}
			// Don't keep a negative zero, which would be returned with a sign.
			num = 0
		}
		if num < -math.MaxFloat32 {
			return float32(-math.MaxFloat32), sql.Underflow, nil
		}
		return float32(num), sql.InRange, err
	case sqltypes.Float64:
		num, err := convertToFloat64(t, v)
		if t.unsigned && num <= 0 && (err == nil || sql.ErrTruncatedIncorrect.Is(err)) {
			if num < 0 {
				return float64(0), sql.Underflow, nil
			}
			num = 0
		}
		return num, sql.InRange, err
	default:
		return nil, sql.InRange, sql.ErrInvalidType.New(t.baseType.String())
	}
}

func (t NumberTypeImpl_) ConvertRound(ctx context.Context, v interface{}) (any, sql.ConvertInRange, error) {
	// This operates specifically on Integer base types and when v is a string
	if _, isStr := v.(string); !isStr {
		return t.Convert(ctx, v)
	}
	switch t.baseType {
	case sqltypes.Int8:
		num, inRange, err := convertToInt64(t, v, ShouldRound)
		if err != nil {
			return int8(num), inRange, err
		}
		if num > math.MaxInt8 {
			return int8(math.MaxInt8), sql.Overflow, nil
		}
		if num < math.MinInt8 {
			return int8(math.MinInt8), sql.Underflow, nil
		}
		return int8(num), sql.InRange, nil
	case sqltypes.Uint8:
		num, inRange, err := convertToInt64(t, v, ShouldRound)
		if err != nil {
			return uint8(num), inRange, err
		}
		if num > math.MaxUint8 {
			return uint8(math.MaxUint8), sql.Overflow, nil
		}
		if num < 0 {
			return uint8(math.MaxUint8 + num + 1), sql.Underflow, nil
		}
		return uint8(num), sql.InRange, nil
	case sqltypes.Int16:
		num, inRange, err := convertToInt64(t, v, ShouldRound)
		if err != nil {
			return int16(num), inRange, err
		}
		if num > math.MaxInt16 {
			return int16(math.MaxInt16), sql.Overflow, nil
		}
		if num < math.MinInt16 {
			return int16(math.MinInt16), sql.Underflow, nil
		}
		return int16(num), sql.InRange, nil
	case sqltypes.Uint16:
		num, inRange, err := convertToInt64(t, v, ShouldRound)
		if err != nil {
			return uint16(num), inRange, err
		}
		if num > math.MaxUint16 {
			return uint16(math.MaxUint16), sql.Overflow, nil
		}
		if num < 0 {
			return uint16(math.MaxUint16 + num + 1), sql.Underflow, nil
		}
		return uint16(num), sql.InRange, nil
	case sqltypes.Int24:
		num, inRange, err := convertToInt64(t, v, ShouldRound)
		if err != nil {
			return int32(num), inRange, err
		}
		if num > (1<<23 - 1) {
			return int32(1<<23 - 1), sql.Overflow, nil
		}
		if num < (-1 << 23) {
			return int32(-1 << 23), sql.Underflow, nil
		}
		return int32(num), sql.InRange, nil
	case sqltypes.Uint24:
		num, inRange, err := convertToInt64(t, v, ShouldRound)
		if err != nil {
			return uint32(num), inRange, err
		}
		if num >= (1 << 24) {
			return uint32(1<<24 - 1), sql.Overflow, nil
		}
		if num < 0 {
			return uint32(1<<24 + num), sql.Underflow, nil
		}
		return uint32(num), sql.InRange, nil
	case sqltypes.Int32:
		num, inRange, err := convertToInt64(t, v, ShouldRound)
		if err != nil {
			return int32(num), inRange, err
		}
		if num > math.MaxInt32 {
			return int32(math.MaxInt32), sql.Overflow, nil
		}
		if num < math.MinInt32 {
			return int32(math.MinInt32), sql.Underflow, nil
		}
		return int32(num), sql.InRange, nil
	case sqltypes.Uint32:
		num, inRange, err := convertToInt64(t, v, ShouldRound)
		if err != nil {
			return uint32(num), inRange, err
		}
		if num > math.MaxUint32 {
			return uint32(math.MaxUint32), sql.Overflow, nil
		}
		if num < 0 {
			return uint32(math.MaxUint32 + num + 1), sql.Underflow, nil
		}
		return uint32(num), sql.InRange, nil
	case sqltypes.Int64:
		return convertToInt64(t, v, ShouldRound)
	case sqltypes.Uint64:
		return convertToUint64(t, v, ShouldRound)
	default:
		return t.Convert(ctx, v)
	}
}

// MaxTextResponseByteLength implements the Type interface
func (t NumberTypeImpl_) MaxTextResponseByteLength(*sql.Context) uint32 {
	// MySQL reports the display width as the column length of a ZEROFILL column, even though values with more digits
	// than the display width are returned unpadded and longer.
	if t.zerofill {
		return uint32(t.displayWidth)
	}
	return t.maxDigits()
}

// maxDigits returns the most characters a value of this type needs in a text response.
func (t NumberTypeImpl_) maxDigits() uint32 {
	// MySQL integer type limits: https://dev.mysql.com/doc/refman/8.0/en/integer-types.html
	// This is for a text response format, NOT a binary encoding
	switch t.baseType {
	case sqltypes.Uint8:
		return 3
	case sqltypes.Int8:
		return 4
	case sqltypes.Uint16:
		return 5
	case sqltypes.Int16:
		return 6
	case sqltypes.Uint24:
		return 8
	case sqltypes.Int24:
		return 9
	case sqltypes.Uint32:
		return 10
	case sqltypes.Int32:
		return 11
	case sqltypes.Uint64:
		return 20
	case sqltypes.Int64:
		return 20
	case sqltypes.Float32:
		return 12
	case sqltypes.Float64:
		return 22
	default:
		panic(fmt.Sprintf("%v is not a valid number base type", t.baseType.String()))
	}
}

// Equals implements the Type interface.
func (t NumberTypeImpl_) Equals(otherType sql.Type) bool {
	return t.baseType == otherType.Type()
}

// Promote implements the Type interface.
func (t NumberTypeImpl_) Promote() sql.Type {
	switch t.baseType {
	case sqltypes.Int8, sqltypes.Int16, sqltypes.Int24, sqltypes.Int32, sqltypes.Int64:
		return Int64
	case sqltypes.Uint8, sqltypes.Uint16, sqltypes.Uint24, sqltypes.Uint32, sqltypes.Uint64:
		return Uint64
	case sqltypes.Float32, sqltypes.Float64:
		return Float64
	default:
		panic(sql.ErrInvalidBaseType.New(t.baseType.String(), "number"))
	}
}

func (t NumberTypeImpl_) SQLInt8(ctx *sql.Context, dest []byte, v interface{}) ([]byte, error) {
	num, _, err := convertToInt64(t, v, false)
	if err != nil {
		return nil, err
	}
	if num > math.MaxInt8 {
		num = int64(math.MaxInt8)
	} else if num < math.MinInt8 {
		num = int64(math.MinInt8)
	}
	dest = strconv.AppendInt(dest, num, 10)
	return dest, nil
}

func (t NumberTypeImpl_) SQLInt16(ctx *sql.Context, dest []byte, v interface{}) ([]byte, error) {
	num, _, err := convertToInt64(t, v, false)
	if err != nil {
		return nil, err
	}
	if num > math.MaxInt16 {
		num = int64(math.MaxInt16)
	} else if num < math.MinInt16 {
		num = int64(math.MinInt16)
	}
	dest = strconv.AppendInt(dest, num, 10)
	return dest, nil
}

func (t NumberTypeImpl_) SQLInt24(ctx *sql.Context, dest []byte, v interface{}) ([]byte, error) {
	num, _, err := convertToInt64(t, v, false)
	if err != nil {
		return nil, err
	}
	if num > (1<<23 - 1) {
		num = int64(1<<23 - 1)
	} else if num < (-1 << 23) {
		num = int64(-1 << 23)
	}
	dest = strconv.AppendInt(dest, num, 10)
	return dest, nil
}

func (t NumberTypeImpl_) SQLInt32(ctx *sql.Context, dest []byte, v interface{}) ([]byte, error) {
	num, _, err := convertToInt64(t, v, false)
	if err != nil {
		return nil, err
	}
	if num > math.MaxInt32 {
		num = math.MaxInt32
	} else if num < math.MinInt32 {
		num = math.MinInt32
	}
	dest = strconv.AppendInt(dest, num, 10)
	return dest, nil
}

func (t NumberTypeImpl_) SQLInt64(ctx *sql.Context, dest []byte, v interface{}) ([]byte, error) {
	vt, _, err := convertToInt64(t, v, false)
	if err != nil {
		return nil, err
	}
	dest = strconv.AppendInt(dest, vt, 10)
	return dest, nil
}

func (t NumberTypeImpl_) SQLUint8(ctx *sql.Context, dest []byte, v interface{}) ([]byte, error) {
	num, _, err := convertToUint64(t, v, false)
	if err != nil {
		return nil, err
	}
	if num > math.MaxUint8 {
		num = uint64(math.MaxUint8)
	}
	dest = strconv.AppendUint(dest, num, 10)

	return dest, nil
}

func (t NumberTypeImpl_) SQLUint16(ctx *sql.Context, dest []byte, v interface{}) ([]byte, error) {
	num, _, err := convertToUint64(t, v, false)
	if err != nil {
		return nil, err
	}
	if num > math.MaxUint16 {
		num = uint64(math.MaxUint16)
	}
	dest = strconv.AppendUint(dest, num, 10)

	return dest, nil
}

func (t NumberTypeImpl_) SQLUint24(ctx *sql.Context, dest []byte, v interface{}) ([]byte, error) {
	num, _, err := convertToUint64(t, v, false)
	if err != nil {
		return nil, err
	}
	if num > (1<<24 - 1) {
		num = uint64(1<<24 - 1)
	}
	dest = strconv.AppendUint(dest, num, 10)

	return dest, nil
}

func (t NumberTypeImpl_) SQLUint32(ctx *sql.Context, dest []byte, v interface{}) ([]byte, error) {
	num, _, err := convertToUint64(t, v, false)
	if err != nil {
		return nil, err
	}
	if num > math.MaxUint32 {
		num = uint64(math.MaxUint32)
	}
	dest = strconv.AppendUint(dest, num, 10)

	return dest, nil
}

func (t NumberTypeImpl_) SQLUint64(ctx *sql.Context, dest []byte, v interface{}) ([]byte, error) {
	num, _, err := convertToUint64(t, v, false)
	if err != nil {
		return nil, err
	}
	if num > math.MaxUint64 {
		num = uint64(math.MaxUint64)
	}
	dest = strconv.AppendUint(dest, num, 10)

	return dest, nil
}

func (t NumberTypeImpl_) SQLFloat64(ctx *sql.Context, dest []byte, v interface{}) ([]byte, error) {
	num, err := convertToFloat64(t, v)
	if err != nil && !sql.ErrTruncatedIncorrect.Is(err) {
		return nil, err
	}
	dest = strconv.AppendFloat(dest, num, 'g', -1, 64)
	return dest, nil
}

func (t NumberTypeImpl_) SQLFloat32(ctx *sql.Context, dest []byte, v interface{}) ([]byte, error) {
	num, err := convertToFloat64(t, v)
	if err != nil {
		return nil, err
	}
	if num > math.MaxFloat32 {
		num = float64(math.MaxFloat32)
	} else if num < -math.MaxFloat32 {
		num = float64(-math.MaxFloat32)
	}
	dest = strconv.AppendFloat(dest, num, 'g', -1, 32)
	return dest, nil
}

// SQL implements Type interface.
func (t NumberTypeImpl_) SQL(ctx *sql.Context, dest []byte, v interface{}) (sqltypes.Value, error) {
	if v == nil {
		return sqltypes.NULL, nil
	}

	var err error
	if jv, ok := v.(sql.JSONWrapper); ok {
		v, err = jv.ToInterface(ctx)
		if err != nil {
			return sqltypes.Value{}, err
		}
	}

	stop := len(dest)

	switch t.baseType {
	case sqltypes.Int8:
		dest, err = t.SQLInt8(ctx, dest, v)
	case sqltypes.Int16:
		dest, err = t.SQLInt16(ctx, dest, v)
	case sqltypes.Int24:
		dest, err = t.SQLInt24(ctx, dest, v)
	case sqltypes.Int32:
		dest, err = t.SQLInt32(ctx, dest, v)
	case sqltypes.Int64:
		dest, err = t.SQLInt64(ctx, dest, v)
	case sqltypes.Uint8:
		dest, err = t.SQLUint8(ctx, dest, v)
	case sqltypes.Uint16:
		dest, err = t.SQLUint16(ctx, dest, v)
	case sqltypes.Uint24:
		dest, err = t.SQLUint24(ctx, dest, v)
	case sqltypes.Uint32:
		dest, err = t.SQLUint32(ctx, dest, v)
	case sqltypes.Uint64:
		dest, err = t.SQLUint64(ctx, dest, v)
	case sqltypes.Float32:
		dest, err = t.SQLFloat32(ctx, dest, v)
	case sqltypes.Float64:
		dest, err = t.SQLFloat64(ctx, dest, v)
	default:
		return sqltypes.Value{}, sql.ErrInvalidType.New(t.baseType.String())
	}

	if sql.ErrInvalidValue.Is(err) || sql.ErrTruncatedIncorrect.Is(err) {
		switch str := v.(type) {
		case []byte:
			dest = str
		case string:
			dest = append(dest, str...)
		default:
			return sqltypes.Value{}, err
		}
		return sqltypes.MakeTrusted(t.baseType, dest[stop:]), nil
	} else if err != nil {
		return sqltypes.Value{}, err
	}

	val := t.zeroPad(dest[stop:])
	return sqltypes.MakeTrusted(t.baseType, val), nil
}

// zeroPad pads |val|, the text of a value, with leading zeros up to the display width if this type is ZEROFILL.
func (t NumberTypeImpl_) zeroPad(val []byte) []byte {
	if !t.zerofill {
		return val
	}
	return zeroPadTo(val, t.displayWidth)
}

// zeroPadTo pads |val|, the text of a number, with leading zeros up to |width| characters. Like MySQL, it doesn't
// shorten a longer value. ZEROFILL types are unsigned, so |val| has no sign.
func zeroPadTo(val []byte, width int) []byte {
	if len(val) >= width {
		return val
	}
	padded := make([]byte, width)
	pad := width - len(val)
	for i := 0; i < pad; i++ {
		padded[i] = '0'
	}
	copy(padded[pad:], val)
	return padded
}

// SQLValue implements ValueType interface.
func (t NumberTypeImpl_) SQLValue(ctx *sql.Context, v sql.Value, dest []byte) (sqltypes.Value, error) {
	if v.IsNull() {
		return sqltypes.NULL, nil
	}

	switch t.baseType {
	case sqltypes.Int8:
		x := values.ReadInt8(v.Val)
		dest = strconv.AppendInt(dest, int64(x), 10)
	case sqltypes.Int16:
		x := values.ReadInt16(v.Val)
		dest = strconv.AppendInt(dest, int64(x), 10)
	case sqltypes.Int24:
		x := values.ReadInt24(v.Val)
		dest = strconv.AppendInt(dest, int64(x), 10)
	case sqltypes.Int32:
		x := values.ReadInt32(v.Val)
		dest = strconv.AppendInt(dest, int64(x), 10)
	case sqltypes.Int64:
		x := values.ReadInt64(v.Val)
		dest = strconv.AppendInt(dest, x, 10)
	case sqltypes.Uint8:
		x := values.ReadUint8(v.Val)
		dest = strconv.AppendUint(dest, uint64(x), 10)
	case sqltypes.Uint16:
		x := values.ReadUint16(v.Val)
		dest = strconv.AppendUint(dest, uint64(x), 10)
	case sqltypes.Uint24:
		x := values.ReadUint24(v.Val)
		dest = strconv.AppendUint(dest, uint64(x), 10)
	case sqltypes.Uint32:
		x := values.ReadUint32(v.Val)
		dest = strconv.AppendUint(dest, uint64(x), 10)
	case sqltypes.Uint64:
		x := values.ReadUint64(v.Val)
		dest = strconv.AppendUint(dest, x, 10)
	case sqltypes.Float32:
		x := values.ReadFloat32(v.Val)
		dest = strconv.AppendFloat(dest, float64(x), 'f', -1, 32)
	case sqltypes.Float64:
		x := values.ReadFloat64(v.Val)
		dest = strconv.AppendFloat(dest, x, 'f', -1, 64)
	default:
		panic(sql.ErrInvalidBaseType.New(t.baseType.String(), "number"))
	}

	return sqltypes.MakeTrusted(t.baseType, t.zeroPad(dest)), nil
}

// String implements Type interface.
func (t NumberTypeImpl_) String() string {
	if t.unsigned {
		// An unsigned FLOAT or DOUBLE. MySQL doesn't show their default display width.
		name := NumberTypeImpl_{baseType: t.baseType}.String() + " unsigned"
		if t.zerofill {
			name += " zerofill"
		}
		return name
	}
	if t.zerofill {
		// ZEROFILL integer types are always unsigned, and keep their display width.
		name := strings.TrimSuffix(NumberTypeImpl_{baseType: t.baseType}.String(), " unsigned")
		return fmt.Sprintf("%s(%d) unsigned zerofill", name, t.displayWidth)
	}
	switch t.baseType {
	case sqltypes.Int8:
		// MySQL 8.1.0 only honors display width for signed TINYINT fields
		if t.displayWidth != 0 {
			return fmt.Sprintf("tinyint(%d)", t.displayWidth)
		}
		return "tinyint"
	case sqltypes.Uint8:
		return "tinyint unsigned"
	case sqltypes.Int16:
		return "smallint"
	case sqltypes.Uint16:
		return "smallint unsigned"
	case sqltypes.Int24:
		return "mediumint"
	case sqltypes.Uint24:
		return "mediumint unsigned"
	case sqltypes.Int32:
		return "int"
	case sqltypes.Uint32:
		return "int unsigned"
	case sqltypes.Int64:
		return "bigint"
	case sqltypes.Uint64:
		return "bigint unsigned"
	case sqltypes.Float32:
		return "float"
	case sqltypes.Float64:
		return "double"
	default:
		panic(fmt.Sprintf("%v is not a valid number base type", t.baseType.String()))
	}
}

// Type implements Type interface.
func (t NumberTypeImpl_) Type() query.Type {
	return t.baseType
}

// ValueType implements Type interface.
func (t NumberTypeImpl_) ValueType() reflect.Type {
	switch t.baseType {
	case sqltypes.Int8:
		return numberInt8ValueType
	case sqltypes.Uint8:
		return numberUint8ValueType
	case sqltypes.Int16:
		return numberInt16ValueType
	case sqltypes.Uint16:
		return numberUint16ValueType
	case sqltypes.Int24:
		return numberInt32ValueType
	case sqltypes.Uint24:
		return numberUint32ValueType
	case sqltypes.Int32:
		return numberInt32ValueType
	case sqltypes.Uint32:
		return numberUint32ValueType
	case sqltypes.Int64:
		return numberInt64ValueType
	case sqltypes.Uint64:
		return numberUint64ValueType
	case sqltypes.Float32:
		return numberFloat32ValueType
	case sqltypes.Float64:
		return numberFloat64ValueType
	default:
		panic(fmt.Sprintf("%v is not a valid number base type", t.baseType.String()))
	}
}

// Zero implements Type interface.
func (t NumberTypeImpl_) Zero() any {
	switch t.baseType {
	case sqltypes.Int8:
		return int8(0)
	case sqltypes.Uint8:
		return uint8(0)
	case sqltypes.Int16:
		return int16(0)
	case sqltypes.Uint16:
		return uint16(0)
	case sqltypes.Int24:
		return int32(0)
	case sqltypes.Uint24:
		return uint32(0)
	case sqltypes.Int32:
		return int32(0)
	case sqltypes.Uint32:
		return uint32(0)
	case sqltypes.Int64:
		return int64(0)
	case sqltypes.Uint64:
		return uint64(0)
	case sqltypes.Float32:
		return float32(0)
	case sqltypes.Float64:
		return float64(0)
	default:
		panic(fmt.Sprintf("%v is not a valid number base type", t.baseType.String()))
	}
}

// CollationCoercibility implements sql.CollationCoercible interface.
func (NumberTypeImpl_) CollationCoercibility(ctx *sql.Context) (collation sql.CollationID, coercibility byte) {
	return sql.Collation_binary, 5
}

// IsFloat implements NumberType interface.
func (t NumberTypeImpl_) IsFloat() bool {
	switch t.baseType {
	case sqltypes.Float32, sqltypes.Float64:
		return true
	}
	return false
}

// IsSigned implements NumberType interface.
func (t NumberTypeImpl_) IsSigned() bool {
	if t.unsigned {
		return false
	}
	switch t.baseType {
	case sqltypes.Int8, sqltypes.Int16, sqltypes.Int24, sqltypes.Int32, sqltypes.Int64, sqltypes.Float32, sqltypes.Float64:
		return true
	}
	return false
}

// DisplayWidth implements NumberType interface.
func (t NumberTypeImpl_) DisplayWidth() int {
	return t.displayWidth
}

// IsZerofill returns whether this type was declared ZEROFILL.
func (t NumberTypeImpl_) IsZerofill() bool {
	return t.zerofill
}

// WithoutZerofill returns this type without ZEROFILL or its display width, but still unsigned if it was. Expressions
// other than a column reference use this for their result type, since MySQL pads only the values of the column itself.
func (t NumberTypeImpl_) WithoutZerofill() NumberTypeImpl_ {
	if !t.zerofill {
		return t
	}
	return NumberTypeImpl_{baseType: t.baseType, unsigned: t.unsigned}
}

// IsZerofill returns whether |t| is a numeric type declared ZEROFILL.
func IsZerofill(t sql.Type) bool {
	switch t := t.(type) {
	case NumberTypeImpl_:
		return t.zerofill
	case DecimalType_:
		return t.zerofill
	}
	return false
}

// WithoutZerofill returns |t| without ZEROFILL if it is a numeric type declared ZEROFILL, and |t| otherwise. The type
// stays unsigned.
func WithoutZerofill(t sql.Type) sql.Type {
	switch nt := t.(type) {
	case NumberTypeImpl_:
		if nt.zerofill {
			return nt.WithoutZerofill()
		}
	case DecimalType_:
		if nt.zerofill {
			nt.zerofill = false
			return nt
		}
	}
	return t
}

// WithoutNumericAttributes returns |t| without ZEROFILL, and without UNSIGNED if it's a FLOAT, DOUBLE or DECIMAL.
// It is used to compare a type with the standard number types, like Uint32 or Float64, and to combine types.
func WithoutNumericAttributes(t sql.Type) sql.Type {
	switch nt := t.(type) {
	case NumberTypeImpl_:
		if nt.zerofill || nt.unsigned {
			return NumberTypeImpl_{baseType: nt.baseType}
		}
	case DecimalType_:
		if nt.zerofill || nt.unsigned {
			nt.zerofill, nt.unsigned = false, false
			return nt
		}
	}
	return t
}

// HasUnsignedAttribute returns whether |t| is an unsigned integer type, or a FLOAT, DOUBLE or DECIMAL declared
// UNSIGNED or ZEROFILL. Unlike IsUnsigned, it's true for unsigned types that aren't integers.
func HasUnsignedAttribute(t sql.Type) bool {
	switch nt := t.(type) {
	case NumberTypeImpl_:
		if nt.unsigned {
			return true
		}
	case DecimalType_:
		return nt.unsigned
	}
	return IsUnsigned(t)
}

func convertToInt64(t NumberTypeImpl_, v any, round Round) (int64, sql.ConvertInRange, error) {
	switch v := v.(type) {
	case time.Time:
		// TODO: types.TypeAwareConversion() should be used a majority of the time as the original precision should be
		//  preserved. Use MaxDatetimePrecision to cover cases that avoid that code path for now.
		i64, err := DatetimeMaxPrecision.(datetimeType).toNumericInt64(v)
		if err != nil {
			return 0, sql.InRange, err
		}
		return i64, sql.InRange, nil
	case Timespan:
		return TimeMaxPrecision.(TimespanType_).toNumericInt64(v), sql.InRange, nil
	case int:
		return int64(v), sql.InRange, nil
	case int8:
		return int64(v), sql.InRange, nil
	case int16:
		return int64(v), sql.InRange, nil
	case int32:
		return int64(v), sql.InRange, nil
	case int64:
		return v, sql.InRange, nil
	case uint:
		return int64(v), sql.InRange, nil
	case uint8:
		return int64(v), sql.InRange, nil
	case uint16:
		return int64(v), sql.InRange, nil
	case uint32:
		return int64(v), sql.InRange, nil
	case uint64:
		if v > math.MaxInt64 {
			return math.MaxInt64, sql.Overflow, nil
		}
		return int64(v), sql.InRange, nil
	case float32:
		if v > float32(math.MaxInt64) {
			return math.MaxInt64, sql.Overflow, nil
		}
		if v < float32(math.MinInt64) {
			return math.MinInt64, sql.Underflow, nil
		}
		return int64(math.Round(float64(v))), sql.InRange, nil
	case float64:
		if math.IsNaN(v) {
			return 0, sql.InRange, sql.ErrInvalidValue.New(v, t.String())
		}
		if v > float64(math.MaxInt64) {
			return math.MaxInt64, sql.Overflow, nil
		}
		if v < float64(math.MinInt64) {
			return math.MinInt64, sql.Underflow, nil
		}
		return int64(math.Round(v)), sql.InRange, nil
	case *apd.Decimal:
		if v.Cmp(DecimalMaxInt64) > 0 {
			return math.MaxInt64, sql.Overflow, nil
		}
		if v.Cmp(DecimalMinInt64) < 0 {
			return math.MinInt64, sql.Underflow, nil
		}
		return DecimalRoundedIntPart(v), sql.InRange, nil
	case []byte:
		i, err := strconv.ParseInt(hex.EncodeToString(v), 16, 64)
		if err != nil {
			return 0, sql.InRange, sql.ErrInvalidValue.New(v, t.String())
		}
		return i, sql.InRange, nil
	case string:
		var err error
		if round {
			// An integer column accepts a dangling exponent, as in "1E".
			truncStr, didTrunc := TruncateStringToDouble(v, false)
			if didTrunc {
				err = sql.ErrTruncatedIncorrect.New(t, v)
			}
			// Parse first an integer, which allows for more values than float64
			i, pErr := strconv.ParseInt(truncStr, 10, 64)
			if pErr == nil {
				return i, sql.InRange, err
			}
			// If that fails, try as a float
			f, pErr := strconv.ParseFloat(truncStr, 64)
			if pErr != nil {
				return 0, sql.InRange, sql.ErrInvalidValue.New(v, t.String())
			}
			i, inRange, _ := convertToInt64(t, f, round)
			return i, inRange, err
		}
		truncStr, didTrunc := TruncateStringToInt(v)
		if didTrunc {
			err = sql.ErrTruncatedIncorrect.New(t, v)
		}
		i, pErr := strconv.ParseInt(truncStr, 10, 64)
		if pErr == nil {
			return i, sql.InRange, err
		}
		return 0, sql.InRange, sql.ErrInvalidValue.New(v, t.String())
	case bool:
		if v {
			return 1, sql.InRange, nil
		}
		return 0, sql.InRange, nil
	case nil:
		return 0, sql.InRange, nil
	default:
		return 0, sql.InRange, sql.ErrInvalidValueType.New(v, t.String())
	}
}

func convertToUint64(t NumberTypeImpl_, v any, round Round) (uint64, sql.ConvertInRange, error) {
	switch v := v.(type) {
	case time.Time:
		// TODO: types.TypeAwareConversion() should be used a majority of the time as the original precision should be
		//  preserved. Use MaxDatetimePrecision to cover cases that avoid that code path for now.
		i64, err := DatetimeMaxPrecision.(datetimeType).toNumericInt64(v)
		if err != nil {
			return 0, sql.InRange, err
		}
		return uint64(i64), sql.InRange, nil
	case Timespan:
		i64 := TimeMaxPrecision.(TimespanType_).toNumericInt64(v)
		if i64 < 0 {
			return uint64(i64), sql.Underflow, nil
		}
		return uint64(i64), sql.InRange, nil
	case int:
		if v < 0 {
			return uint64(v), sql.Underflow, nil
		}
		return uint64(v), sql.InRange, nil
	case int8:
		if v < 0 {
			return uint64(math.MaxUint64 - uint(-v-1)), sql.Underflow, nil
		}
		return uint64(v), sql.InRange, nil
	case int16:
		if v < 0 {
			return uint64(math.MaxUint64 - uint(-v-1)), sql.Underflow, nil
		}
		return uint64(v), sql.InRange, nil
	case int32:
		if v < 0 {
			return uint64(math.MaxUint64 - uint(-v-1)), sql.Underflow, nil
		}
		return uint64(v), sql.InRange, nil
	case int64:
		if v < 0 {
			return uint64(math.MaxUint64 - uint(-v-1)), sql.Underflow, nil
		}
		return uint64(v), sql.InRange, nil
	case uint:
		return uint64(v), sql.InRange, nil
	case uint8:
		return uint64(v), sql.InRange, nil
	case uint16:
		return uint64(v), sql.InRange, nil
	case uint32:
		return uint64(v), sql.InRange, nil
	case uint64:
		return v, sql.InRange, nil
	case float32:
		if v > float32(math.MaxInt64) {
			return math.MaxUint64, sql.Overflow, nil
		}
		if v < 0 {
			return uint64(math.MaxUint64 - uint(-v-1)), sql.Underflow, nil
		}
		return uint64(math.Round(float64(v))), sql.InRange, nil
	case float64:
		if math.IsNaN(v) {
			return 0, sql.InRange, sql.ErrInvalidValue.New(v, t.String())
		}
		if v >= float64(math.MaxUint64) {
			return math.MaxUint64, sql.Overflow, nil
		}
		if v < 0 {
			return uint64(math.MaxUint64 - uint(-v-1)), sql.Underflow, nil
		}
		return uint64(math.Round(v)), sql.InRange, nil
	case *apd.Decimal:
		if v.Cmp(DecimalMaxUint64) > 0 {
			return math.MaxUint64, sql.Overflow, nil
		}
		if v.Cmp(apd.New(0, 0)) < 0 {
			newVal := new(apd.Decimal)
			_, err := sql.DecimalCtx.Sub(newVal, DecimalMaxUint64, v)
			if err != nil {
				return math.MaxUint64, sql.Overflow, err
			}
			return DecimalIntPartUint64(newVal), sql.Underflow, nil
		}
		return DecimalIntPartUint64(v), sql.InRange, nil
	case []byte:
		i, err := strconv.ParseUint(hex.EncodeToString(v), 16, 64)
		if err != nil {
			return 0, sql.InRange, sql.ErrInvalidValue.New(v, t.String())
		}
		return i, sql.InRange, nil
	case string:
		var err error
		if round {
			truncStr, didTrunc := TruncateStringToDouble(v, false)
			if didTrunc {
				err = sql.ErrTruncatedIncorrect.New(t, v)
			}
			// Parse first an integer, which allows for more values than float64
			i, pErr := strconv.ParseUint(truncStr, 10, 64)
			if pErr == nil {
				return i, sql.InRange, err
			}
			// If that fails, try as a float
			f, pErr := strconv.ParseFloat(truncStr, 64)
			if pErr != nil {
				return 0, sql.InRange, sql.ErrInvalidValue.New(v, t.String())
			}
			i, inRange, _ := convertToUint64(t, f, round)
			return i, inRange, err
		}
		truncStr, didTrunc := TruncateStringToInt(v)
		if didTrunc {
			err = sql.ErrTruncatedIncorrect.New(t, v)
		}
		var neg bool
		if truncStr[0] == '+' {
			truncStr = truncStr[1:]
		} else if truncStr[0] == '-' {
			truncStr = truncStr[1:]
			neg = true
		}
		// Parse first as an integer, which allows for more values than float64
		i, pErr := strconv.ParseUint(truncStr, 10, 64)
		// Number is too large for uint64, return max value and OutOfRange
		if errors.Is(pErr, strconv.ErrRange) {
			return math.MaxUint64, sql.Overflow, nil
		}
		if neg {
			return math.MaxUint64 - i + 1, sql.Underflow, err
		}
		return i, sql.InRange, err
	case bool:
		if v {
			return 1, sql.InRange, nil
		}
		return 0, sql.InRange, nil
	case nil:
		return 0, sql.InRange, nil
	default:
		return 0, sql.InRange, sql.ErrInvalidValueType.New(v, t.String())
	}
}

func convertToFloat64(t NumberTypeImpl_, v interface{}) (float64, error) {
	switch v := v.(type) {
	case time.Time:
		// TODO: types.TypeAwareConversion() should be used a majority of the time as the original precision should be
		//  preserved. Use MaxDatetimePrecision to cover cases that avoid that code path for now.
		return DatetimeMaxPrecision.ToFloat64(v)
	case Timespan:
		return TimeMaxPrecision.ToFloat64(v)
	case int:
		return float64(v), nil
	case int8:
		return float64(v), nil
	case int16:
		return float64(v), nil
	case int32:
		return float64(v), nil
	case int64:
		return float64(v), nil
	case uint:
		return float64(v), nil
	case uint8:
		return float64(v), nil
	case uint16:
		return float64(v), nil
	case uint32:
		return float64(v), nil
	case uint64:
		return float64(v), nil
	case float32:
		return float64(v), nil
	case float64:
		return v, nil
	case *apd.Decimal:
		f, _ := v.Float64()
		return f, nil
	case []byte:
		i, err := strconv.ParseUint(hex.EncodeToString(v), 16, 64)
		if err != nil {
			return 0, sql.ErrInvalidValue.New(v, t.String())
		}
		return float64(i), nil
	case string:
		var err error
		truncStr, didTrunc := TruncateStringToDouble(v, true)
		if didTrunc {
			err = sql.ErrTruncatedIncorrect.New(t, v)
		}
		f, _ := strconv.ParseFloat(truncStr, 64)
		return f, err
	case bool:
		if v {
			return 1, nil
		}
		return 0, nil
	case nil:
		return 0, nil
	default:
		return 0, sql.ErrInvalidValueType.New(v, t.String())
	}
}

func convertValueToInt64(ctx *sql.Context, v sql.Value) (int64, sql.ConvertInRange, error) {
	switch v.Typ {
	case sqltypes.Int8:
		return int64(values.ReadInt8(v.Val)), sql.InRange, nil
	case sqltypes.Int16:
		return int64(values.ReadInt16(v.Val)), sql.InRange, nil
	case sqltypes.Int24:
		return int64(values.ReadInt24(v.Val)), sql.InRange, nil
	case sqltypes.Int32:
		return int64(values.ReadInt32(v.Val)), sql.InRange, nil
	case sqltypes.Int64:
		return values.ReadInt64(v.Val), sql.InRange, nil
	case sqltypes.Uint8:
		return int64(values.ReadUint8(v.Val)), sql.InRange, nil
	case sqltypes.Uint16:
		return int64(values.ReadUint16(v.Val)), sql.InRange, nil
	case sqltypes.Uint24:
		return int64(values.ReadUint24(v.Val)), sql.InRange, nil
	case sqltypes.Uint32:
		return int64(values.ReadUint32(v.Val)), sql.InRange, nil
	case sqltypes.Uint64:
		x := values.ReadUint64(v.Val)
		if x > math.MaxInt64 {
			return math.MaxInt64, sql.Overflow, nil
		}
		return int64(x), sql.InRange, nil
	case sqltypes.Float32:
		x := values.ReadFloat32(v.Val)
		if x > float32(math.MaxInt64) {
			return math.MaxInt64, sql.Overflow, nil
		}
		if x < float32(math.MinInt64) {
			return math.MinInt64, sql.Underflow, nil
		}
		return int64(math.Round(float64(x))), sql.InRange, nil
	case sqltypes.Float64:
		x := values.ReadFloat64(v.Val)
		if x > float64(math.MaxInt64) {
			return math.MaxInt64, sql.Overflow, nil
		}
		if x < float64(math.MinInt64) {
			return math.MinInt64, sql.Underflow, nil
		}
		return int64(math.Round(x)), sql.InRange, nil
	case sqltypes.Decimal:
		x := values.ReadDecimal(v.Val)
		if x.Cmp(DecimalMaxInt64) > 0 {
			return math.MaxInt64, sql.Overflow, nil
		}
		if x.Cmp(DecimalMinInt64) < 0 {
			return math.MinInt64, sql.Underflow, nil
		}
		return DecimalRoundedIntPart(x), sql.InRange, nil
	case sqltypes.Bit:
		x := values.ReadUint64(v.Val)
		if x > math.MaxInt64 {
			return math.MaxInt64, sql.Overflow, nil
		}
		return int64(x), sql.InRange, nil
	case sqltypes.Year:
		return int64(values.ReadUint16(v.Val)), sql.InRange, nil
	default:
		return 0, sql.InRange, sql.ErrInvalidBaseType.New(v.Typ.String(), "number")
	}
}

func convertValueToUint64(ctx *sql.Context, v sql.Value) (uint64, sql.ConvertInRange, error) {
	switch v.Typ {
	case sqltypes.Int8:
		return uint64(values.ReadInt8(v.Val)), sql.InRange, nil
	case sqltypes.Int16:
		return uint64(values.ReadInt16(v.Val)), sql.InRange, nil
	case sqltypes.Int24:
		return uint64(values.ReadInt24(v.Val)), sql.InRange, nil
	case sqltypes.Int32:
		return uint64(values.ReadInt32(v.Val)), sql.InRange, nil
	case sqltypes.Int64:
		return uint64(values.ReadInt64(v.Val)), sql.InRange, nil
	case sqltypes.Uint8:
		return uint64(values.ReadUint8(v.Val)), sql.InRange, nil
	case sqltypes.Uint16:
		return uint64(values.ReadUint16(v.Val)), sql.InRange, nil
	case sqltypes.Uint24:
		return uint64(values.ReadUint24(v.Val)), sql.InRange, nil
	case sqltypes.Uint32:
		return uint64(values.ReadUint32(v.Val)), sql.InRange, nil
	case sqltypes.Uint64:
		return values.ReadUint64(v.Val), sql.InRange, nil
	case sqltypes.Float32:
		x := values.ReadFloat32(v.Val)
		if x > float32(math.MaxUint64) {
			return math.MaxUint64, sql.Overflow, nil
		}
		if x < 0 {
			return uint64(x), sql.Underflow, nil
		}
		return uint64(math.Round(float64(x))), sql.InRange, nil
	case sqltypes.Float64:
		x := values.ReadFloat64(v.Val)
		if x > float64(math.MaxUint64) {
			return math.MaxUint64, sql.Overflow, nil
		}
		if x < 0 {
			return uint64(x), sql.Underflow, nil
		}
		return uint64(math.Round(x)), sql.InRange, nil
	case sqltypes.Decimal:
		x := values.ReadDecimal(v.Val)
		if x.Cmp(DecimalMaxUint64) > 0 {
			return math.MaxUint64, sql.Overflow, nil
		}
		if x.Cmp(apd.New(0, 0)) < 0 {
			newVal := new(apd.Decimal)
			_, err := sql.DecimalCtx.Sub(newVal, DecimalMaxUint64, x)
			if err != nil {
				return math.MaxUint64, sql.Overflow, err
			}
			return DecimalIntPartUint64(newVal), sql.Underflow, nil
		}
		return DecimalIntPartUint64(x), sql.InRange, nil
	case sqltypes.Bit:
		return values.ReadUint64(v.Val), sql.InRange, nil
	case sqltypes.Year:
		return uint64(values.ReadUint16(v.Val)), sql.InRange, nil
	default:
		return 0, sql.InRange, sql.ErrInvalidBaseType.New(v.Typ.String(), "number")
	}
}

func convertValueToFloat64(ctx *sql.Context, v sql.Value) (float64, error) {
	switch v.Typ {
	case sqltypes.Int8:
		return float64(values.ReadInt8(v.Val)), nil
	case sqltypes.Int16:
		return float64(values.ReadInt16(v.Val)), nil
	case sqltypes.Int24:
		return float64(values.ReadInt24(v.Val)), nil
	case sqltypes.Int32:
		return float64(values.ReadInt32(v.Val)), nil
	case sqltypes.Int64:
		return float64(values.ReadInt64(v.Val)), nil
	case sqltypes.Uint8:
		return float64(values.ReadUint8(v.Val)), nil
	case sqltypes.Uint16:
		return float64(values.ReadUint16(v.Val)), nil
	case sqltypes.Uint24:
		return float64(values.ReadUint24(v.Val)), nil
	case sqltypes.Uint32:
		return float64(values.ReadUint32(v.Val)), nil
	case sqltypes.Uint64:
		return float64(values.ReadUint64(v.Val)), nil
	case sqltypes.Float32:
		return float64(values.ReadFloat32(v.Val)), nil
	case sqltypes.Float64:
		return values.ReadFloat64(v.Val), nil
	case sqltypes.Decimal:
		x := values.ReadDecimal(v.Val)
		f, _ := x.Float64()
		return f, nil
	case sqltypes.Bit:
		return float64(values.ReadUint64(v.Val)), nil
	case sqltypes.Year:
		return float64(values.ReadUint16(v.Val)), nil
	default:
		return 0, sql.ErrInvalidBaseType.New(v.Typ.String(), "number")
	}
}

// CoalesceInt converts a int8/int16/... to int
func CoalesceInt(val interface{}) (int, bool) {
	switch v := val.(type) {
	case int:
		return v, true
	case int8:
		return int(v), true
	case int16:
		return int(v), true
	case int32:
		return int(v), true
	case int64:
		return int(v), true
	case uint8:
		return int(v), true
	case uint16:
		return int(v), true
	case uint32:
		return int(v), true
	case uint64:
		return int(v), true
	default:
		return 0, false
	}
}

const (
	// IntCutSet is the set of characters that should be trimmed from the beginning and end of a string
	//   when converting to a signed or unsigned integer
	IntCutSet = " \t"

	// NumericCutSet is the set of characters to trim from a string before converting it to a number.
	NumericCutSet = " \t\n\r\v\f"
)

// TruncateStringToInt trims any whitespace from s, then truncates the string to the left most characters that make
// up a valid integer. Empty strings are converted "0". Additionally, returns a flag indicating if truncation occurred.
func TruncateStringToInt(s string) (string, bool) {
	var seenDigit bool
	s = strings.Trim(s, IntCutSet)
	i, n := 0, len(s)
	for ; i < n; i++ {
		c := rune(s[i])
		if unicode.IsDigit(c) {
			seenDigit = true
			continue
		}
		if i == 0 && (c == '-' || c == '+') {
			continue
		}
		break
	}
	if !seenDigit {
		return "0", i != n
	}
	return s[:i], i != n
}

// TruncateStringToDouble returns the longest prefix of |s| that is a
// valid double, after trimming surrounding whitespace, and reports
// whether any characters after that prefix were truncated.
//
// The prefix is "0" if |s| does not begin with a number.
//
// An exponent marker and optional sign with no digits after them
// are dropped from the prefix, and count as truncation only if
// |truncExp| is true.
func TruncateStringToDouble(s string, truncExp bool) (prefix string, truncated bool) {
	// expIndex is the exponent marker's position. It follows a digit,
	// so 0 means no exponent has been seen.
	var signIndex, expIndex int
	var seenDigit, seenDot bool
	s = strings.Trim(s, NumericCutSet)
	i, n := 0, len(s)
	for ; i < n; i++ {
		char := rune(s[i])
		if unicode.IsDigit(char) {
			seenDigit = true
			continue
		}
		// A decimal point is only valid before the exponent.
		if char == '.' && !seenDot && expIndex == 0 {
			seenDot = true
			continue
		}
		if (char == 'e' || char == 'E') && expIndex == 0 && seenDigit {
			expIndex = i
			signIndex = i + 1 // allow a sign following exponent
			continue
		}
		if i == signIndex && (char == '-' || char == '+') {
			continue
		}
		break
	}
	if !seenDigit {
		return "0", i != n
	}
	// The scan ended on the exponent marker or its sign, so the
	// exponent has no digits.
	if expIndex != 0 && !unicode.IsDigit(rune(s[i-1])) {
		return s[:expIndex], i != n || truncExp
	}
	return s[:i], i != n
}
