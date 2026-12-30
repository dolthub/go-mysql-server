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
	"fmt"
	"math/big"
	"reflect"
	"strconv"
	"time"

	"github.com/cockroachdb/apd/v3"
	"github.com/dolthub/vitess/go/sqltypes"
	"github.com/dolthub/vitess/go/vt/proto/query"
	"gopkg.in/src-d/go-errors.v1"

	"github.com/dolthub/go-mysql-server/sql"
	"github.com/dolthub/go-mysql-server/sql/values"
)

const (
	// DecimalTypeMaxPrecision returns the maximum precision allowed for the Decimal type.
	DecimalTypeMaxPrecision = 65
	// DecimalTypeMaxScale returns the maximum scale allowed for the Decimal type, assuming the
	// maximum precision is used. For a maximum scale that is relative to the precision of a given
	// decimal type, use its MaximumScale function.
	DecimalTypeMaxScale = 30

	// DecimalNaN is NaN special value represented in bytes.
	DecimalNaN = 0xc000
	// DecimalPosInf is positive Infinity special value represented in bytes.
	DecimalPosInf = 0xd000
	// DecimalNegInf is negative Infinity special value represented in bytes.
	DecimalNegInf = 0xf000
)

var (
	ErrConvertingToDecimal   = errors.NewKind("value %v is not a valid Decimal")
	ErrConvertToDecimalLimit = errors.NewKind("Out of range value for column of Decimal type ")
	ErrMarshalNullDecimal    = errors.NewKind("Decimal cannot marshal a null value")

	decimalValueType = reflect.TypeOf(&apd.Decimal{})
)

type DecimalType_ struct {
	exclusiveUpperBound *apd.Decimal
	definesColumn       bool
	precision           uint8
	scale               uint8
	// unsigned is set for columns declared UNSIGNED or ZEROFILL, which don't accept negative values.
	unsigned bool
	// zerofill is set for columns declared ZEROFILL. Values of these columns are padded with leading zeros when they
	// are returned to a client.
	zerofill bool
}

// InternalDecimalType is a special DecimalType that is used internally for Decimal comparisons. Not intended for usage
// from integrators.
var InternalDecimalType sql.DecimalType = DecimalType_{
	exclusiveUpperBound: apd.New(1, int32(65)),
	definesColumn:       false,
	precision:           65,
	scale:               30,
}

// CreateDecimalType creates a DecimalType for NON-TABLE-COLUMN.
func CreateDecimalType(precision uint8, scale uint8) (sql.DecimalType, error) {
	return createDecimalType(precision, scale, false)
}

// CreateColumnDecimalType creates a DecimalType for VALID-TABLE-COLUMN. Creating a decimal type for a column ensures that
// when operating on instances of this type, the result will be restricted to the defined precision and scale.
func CreateColumnDecimalType(precision uint8, scale uint8) (sql.DecimalType, error) {
	return createDecimalType(precision, scale, true)
}

// createDecimalType creates a DecimalType using given precision, scale
// and whether this type defines a valid table column.
func createDecimalType(precision uint8, scale uint8, definesColumn bool) (sql.DecimalType, error) {
	// check for limits for column defined types only
	if scale > DecimalTypeMaxScale {
		return nil, sql.ErrTooBigScale.New(scale, DecimalTypeMaxScale)
	}
	if precision > DecimalTypeMaxPrecision {
		return nil, sql.ErrTooBigPrecision.New(precision, DecimalTypeMaxPrecision)
	}
	if scale > precision {
		return nil, fmt.Errorf("Scale %v cannot be larger than the precision %v", scale, precision)
	}

	if precision == 0 {
		precision = 10
	}
	return DecimalType_{
		exclusiveUpperBound: apd.New(1, int32(precision-scale)),
		definesColumn:       definesColumn,
		precision:           precision,
		scale:               scale,
	}, nil
}

// CreateUnsignedColumnDecimalType creates a DecimalType for a table column declared UNSIGNED, which doesn't accept
// negative values. A |zerofill| column is also padded with leading zeros up to the width of its largest value when
// its values are returned to a client. ZEROFILL makes a column unsigned, so a ZEROFILL column must use this.
func CreateUnsignedColumnDecimalType(precision uint8, scale uint8, zerofill bool) (sql.DecimalType, error) {
	t, err := createDecimalType(precision, scale, true)
	if err != nil {
		return nil, err
	}
	dt := t.(DecimalType_)
	dt.unsigned = true
	dt.zerofill = zerofill
	return dt, nil
}

// CreateLiteralDecimalType is only used for literal decimal values that does not have
// the precision and scale limit. The limit only applies to column or cast types.
func CreateLiteralDecimalType(precision, scale uint8) sql.DecimalType {
	return DecimalType_{
		exclusiveUpperBound: apd.New(1, int32(precision-scale)),
		definesColumn:       false,
		precision:           precision,
		scale:               scale,
	}
}

// MustCreateDecimalType is the same as CreateDecimalType except it panics on errors and for NON-TABLE-COLUMN.
func MustCreateDecimalType(precision uint8, scale uint8) sql.DecimalType {
	dt, err := CreateDecimalType(precision, scale)
	if err != nil {
		panic(err)
	}
	return dt
}

// MustCreateColumnDecimalType is the same as CreateDecimalType except it panics on errors and for VALID-TABLE-COLUMN.
func MustCreateColumnDecimalType(precision uint8, scale uint8) sql.DecimalType {
	dt, err := CreateColumnDecimalType(precision, scale)
	if err != nil {
		panic(err)
	}
	return dt
}

// Type implements Type interface.
func (t DecimalType_) Type() query.Type {
	return sqltypes.Decimal
}

// Compare implements Type interface.
func (t DecimalType_) Compare(s context.Context, a interface{}, b interface{}) (int, error) {
	if hasNulls, res := CompareNulls(a, b); hasNulls {
		return res, nil
	}
	ad, err := t.ConvertToDecimal(a)
	if err != nil {
		return 0, err
	}
	bd, err := t.ConvertToDecimal(b)
	if err != nil {
		return 0, err
	}

	return CompareDecimals(ad, bd), nil
}

// CompareValue implements the ValueType interface
func (t DecimalType_) CompareValue(ctx *sql.Context, a, b sql.Value) (int, error) {
	if hasNulls, res := CompareNullValues(a, b); hasNulls {
		return res, nil
	}
	aDec, err := convertValueToDecimal(ctx, a)
	if err != nil {
		return 0, err
	}
	bDec, err := convertValueToDecimal(ctx, b)
	if err != nil {
		return 0, err
	}

	return CompareDecimals(aDec, bDec), nil
}

// Convert implements Type interface.
func (t DecimalType_) Convert(c context.Context, v interface{}) (interface{}, sql.ConvertInRange, error) {
	dec, err := t.ConvertToDecimal(v)
	if err != nil && !sql.ErrTruncatedIncorrect.Is(err) {
		return nil, sql.InRange, err
	}
	if dec == nil {
		return nil, sql.InRange, nil
	}
	res, inRange, cErr := t.BoundsCheck(dec)
	if cErr != nil {
		return nil, inRange, cErr
	}
	if t.unsigned && res.Negative {
		if !res.IsZero() {
			return new(apd.Decimal), sql.Underflow, nil
		}
		// Don't keep a negative zero, which would be returned with a sign.
		res.Negative = false
	}
	return res, inRange, err
}

func (t DecimalType_) ConvertToDecimal(v interface{}) (*apd.Decimal, error) {
	if v == nil {
		return nil, nil
	}

	switch value := v.(type) {
	case bool:
		if value {
			return t.ConvertToDecimal(DecimalFromInt64(1))
		} else {
			return t.ConvertToDecimal(apd.New(0, 0))
		}
	case int:
		return t.ConvertToDecimal(int64(value))
	case uint:
		return t.ConvertToDecimal(uint64(value))
	case int8:
		return t.ConvertToDecimal(int64(value))
	case uint8:
		return t.ConvertToDecimal(uint64(value))
	case int16:
		return t.ConvertToDecimal(int64(value))
	case uint16:
		return t.ConvertToDecimal(uint64(value))
	case int32:
		return t.ConvertToDecimal(DecimalFromInt64(int64(value)))
	case uint32:
		return t.ConvertToDecimal(uint64(value))
	case int64:
		return t.ConvertToDecimal(DecimalFromInt64(value))
	case uint64:
		return t.ConvertToDecimal(DecimalFromUint64(value))
	case float32:
		return t.ConvertToDecimal(DecimalFromFloat64(float64(value)))
	case float64:
		return t.ConvertToDecimal(DecimalFromFloat64(value))
	case string:
		truncStr, didTrunc := TruncateStringToDouble(value, true)
		// An out-of-range exponent such as "1e99999999999" fails to parse.
		res, _, err := apd.NewFromString(truncStr)
		if err != nil {
			return nil, err
		}
		dec, err := t.ConvertToDecimal(res)
		if err == nil && didTrunc {
			err = sql.ErrTruncatedIncorrect.New(t, value)
		}
		return dec, err
	case *big.Float:
		return t.ConvertToDecimal(value.Text('f', -1))
	case *big.Int:
		return t.ConvertToDecimal(value.Text(10))
	case *big.Rat:
		return t.ConvertToDecimal(new(big.Float).SetRat(value))
	case *apd.Decimal:
		newVal := new(*value)
		if t.definesColumn && value.Exponent != -int32(t.scale) {
			var err error
			newVal, err = sql.DecimalRound(value, int32(t.scale))
			if err != nil {
				return nil, err
			}
		}
		return newVal, nil
	case []uint8:
		return t.ConvertToDecimal(string(value))
	case time.Time:
		if ZeroTime.Equal(value) {
			return t.ConvertToDecimal(apd.New(0, 0))
		}
		dec, err := DatetimeMaxPrecision.ToDecimal(value)
		if err != nil {
			return nil, err
		}
		return t.ConvertToDecimal(dec)
	case Timespan:
		dec, err := TimeMaxPrecision.ToDecimal(value)
		if err != nil {
			return nil, err
		}
		return t.ConvertToDecimal(dec)
	case JSONDocument:
		return t.ConvertToDecimal(value.Val)
	}

	return nil, ErrConvertingToDecimal.New(v)
}

func (t DecimalType_) BoundsCheck(v *apd.Decimal) (*apd.Decimal, sql.ConvertInRange, error) {
	newVal := new(*v)
	if -v.Exponent > int32(t.scale) {
		// TODO : add 'Data truncated' warning
		var err error
		newVal, err = sql.DecimalRound(v, int32(t.scale))
		if err != nil {
			return nil, sql.InRange, err
		}
	}
	// TODO add shortcut for common case
	// ex: certain num of bits fast tracks OK
	tmp := new(apd.Decimal)
	if tmp.Abs(newVal).Cmp(t.exclusiveUpperBound) >= 0 {
		return nil, sql.InRange, ErrConvertToDecimalLimit.New()
	}
	return newVal, sql.InRange, nil
}

// Equals implements the Type interface.
func (t DecimalType_) Equals(otherType sql.Type) bool {
	if ot, ok := otherType.(DecimalType_); ok {
		return t.precision == ot.precision && t.scale == ot.scale
	}
	return false
}

// MaxTextResponseByteLength implements the Type interface
func (t DecimalType_) MaxTextResponseByteLength(*sql.Context) uint32 {
	if t.unsigned {
		// An unsigned value has no sign. This is also the width a ZEROFILL value is padded to.
		return uint32(t.unsignedWidth())
	}
	if t.scale == 0 {
		// if no digits are reserved for the right-hand side of the decimal point,
		// just return precision plus one byte for sign
		return uint32(t.precision + 1)
	} else {
		// otherwise return precision plus one byte for sign plus one byte for the decimal point
		return uint32(t.precision + 2)
	}
}

// unsignedWidth returns the most characters an unsigned value of this type needs: its digits, and a decimal point if
// it has a scale.
func (t DecimalType_) unsignedWidth() int {
	if t.scale == 0 {
		return int(t.precision)
	}
	return int(t.precision) + 1
}

// zeroPad pads |val|, the text of a value, with leading zeros if this type is ZEROFILL.
func (t DecimalType_) zeroPad(val []byte) []byte {
	if !t.zerofill {
		return val
	}
	return zeroPadTo(val, t.unsignedWidth())
}

// Promote implements the Type interface.
func (t DecimalType_) Promote() sql.Type {
	if t.definesColumn {
		return MustCreateColumnDecimalType(DecimalTypeMaxPrecision, t.scale)
	}
	return MustCreateDecimalType(DecimalTypeMaxPrecision, t.scale)
}

// SQL implements Type interface.
func (t DecimalType_) SQL(ctx *sql.Context, dest []byte, v interface{}) (sqltypes.Value, error) {
	if v == nil {
		return sqltypes.NULL, nil
	}
	value, err := t.ConvertToDecimal(v)
	if err != nil {
		return sqltypes.Value{}, err
	}
	// TODO: reslice?
	dest = t.AppendStringFixedDecimal(dest, value)
	return sqltypes.MakeTrusted(sqltypes.Decimal, t.zeroPad(dest)), nil
}

func (t DecimalType_) SQLValue(ctx *sql.Context, v sql.Value, dest []byte) (sqltypes.Value, error) {
	if v.IsNull() {
		return sqltypes.NULL, nil
	}
	var buf apd.Decimal
	values.ReadDecimalInto(v.Val, &buf)
	dest = t.AppendStringFixedDecimal(dest, &buf)
	return sqltypes.MakeTrusted(sqltypes.Decimal, t.zeroPad(dest)), nil
}

// String implements Type interface.
func (t DecimalType_) String() string {
	str := fmt.Sprintf("decimal(%v,%v)", t.precision, t.scale)
	if t.unsigned {
		str += " unsigned"
	}
	if t.zerofill {
		str += " zerofill"
	}
	return str
}

// ValueType implements Type interface.
func (t DecimalType_) ValueType() reflect.Type {
	return decimalValueType
}

// Zero implements Type interface.
func (t DecimalType_) Zero() interface{} {
	// The zero value should have the same scale as the type
	return apd.New(0, -int32(t.scale))
}

// CollationCoercibility implements sql.CollationCoercible interface.
func (DecimalType_) CollationCoercibility(ctx *sql.Context) (collation sql.CollationID, coercibility byte) {
	return sql.Collation_binary, 5
}

// ExclusiveUpperBound implements DecimalType interface.
func (t DecimalType_) ExclusiveUpperBound() *apd.Decimal {
	return t.exclusiveUpperBound
}

// MaximumScale implements DecimalType interface.
func (t DecimalType_) MaximumScale() uint8 {
	if t.precision >= DecimalTypeMaxScale {
		return DecimalTypeMaxScale
	}
	return t.precision
}

// Precision implements DecimalType interface.
func (t DecimalType_) Precision() uint8 {
	return t.precision
}

// Scale implements DecimalType interface.
func (t DecimalType_) Scale() uint8 {
	return t.scale
}

// DecimalValueStringFixed returns the string for the given decimal value.
// If the decimal type value is for the valid table column only, it should use scale defined by the column.
// Otherwise, the result value should use its own precision and scale.
func (t DecimalType_) DecimalValueStringFixed(v *apd.Decimal) string {
	if t.definesColumn {
		if -int32(t.scale) != v.Exponent {
			v, _ = sql.DecimalRound(v, int32(t.scale))
		}
	}
	return v.Text('f')
}

// AppendStringFixedDecimal appends the decimal value to the given []byte dest.
// If the decimal type value is for the valid table column only, it should use scale defined by the column.
// Otherwise, the result value should use its own precision and scale.
func (t DecimalType_) AppendStringFixedDecimal(dest []byte, v *apd.Decimal) []byte {
	if t.definesColumn {
		if -int32(t.scale) != v.Exponent {
			v, _ = sql.DecimalRound(v, int32(t.scale))
		}
	}
	return v.Append(dest, 'f')
}

func convertValueToDecimal(ctx *sql.Context, v sql.Value) (*apd.Decimal, error) {
	switch v.Typ {
	case sqltypes.Int8:
		x := values.ReadInt8(v.Val)
		return DecimalFromInt64(int64(x)), nil
	case sqltypes.Int16:
		x := values.ReadInt16(v.Val)
		return DecimalFromInt64(int64(x)), nil
	case sqltypes.Int32:
		x := values.ReadInt32(v.Val)
		return DecimalFromInt64(int64(x)), nil
	case sqltypes.Int64:
		x := values.ReadInt64(v.Val)
		return DecimalFromInt64(x), nil
	case sqltypes.Uint8:
		x := values.ReadUint8(v.Val)
		return DecimalFromInt64(int64(x)), nil
	case sqltypes.Uint16:
		x := values.ReadUint16(v.Val)
		return DecimalFromInt64(int64(x)), nil
	case sqltypes.Uint32:
		x := values.ReadUint32(v.Val)
		return DecimalFromInt64(int64(x)), nil
	case sqltypes.Uint64:
		x := values.ReadUint64(v.Val)
		return DecimalFromUint64(x), nil
	case sqltypes.Float32:
		x := values.ReadFloat32(v.Val)
		return DecimalFromFloat32(x), nil
	case sqltypes.Float64:
		x := values.ReadFloat64(v.Val)
		return DecimalFromFloat64(x), nil
	case sqltypes.Decimal:
		x := values.ReadDecimal(v.Val)
		return x, nil
	case sqltypes.Bit:
		x := values.ReadUint64(v.Val)
		return DecimalFromUint64(x), nil
	case sqltypes.Year:
		x := values.ReadUint16(v.Val)
		return DecimalFromInt64(int64(x)), nil
	case sqltypes.Date:
		x := values.ReadDate(v.Val)
		s := x.UTC().Unix()
		return DecimalFromInt64(s), nil
	case sqltypes.Time:
		x := values.ReadInt64(v.Val)
		return DecimalFromInt64(x), nil
	case sqltypes.Datetime, sqltypes.Timestamp:
		x := values.ReadDatetime(v.Val)
		return DecimalFromInt64(x.UTC().Unix()), nil
	case sqltypes.Text, sqltypes.Blob:
		var err error
		if v.Val == nil {
			v.Val, err = v.WrappedVal.Unwrap(ctx)
			if err != nil {
				return nil, err
			}
		}
		x := values.ReadString(v.Val)
		res, _, err := apd.NewFromString(x)
		if err != nil {
			return nil, err
		}
		return res, nil
	default:
		return nil, ErrConvertingToDecimal.New(v)
	}
}

// IsDecimalType implements the sql.DecimalType
func (t DecimalType_) IsDecimalType() bool {
	return true
}

// CompareDecimals compares *apd.Decimal values.
// It handles special values, NaN and +/-Infinity.
func CompareDecimals(a, b *apd.Decimal) int {
	if (a.Form == apd.NaN && b.Form == apd.NaN) ||
		(a.Form == apd.Infinite && b.Form == apd.Infinite && a.Negative == b.Negative) {
		return 0
	}
	if a.Form == apd.NaN {
		return 1
	}
	if b.Form == apd.NaN {
		return -1
	}
	return a.Cmp(b)
}

// DecimalFromFloat32 returns *apd.Decimal set from given float32.
func DecimalFromFloat32(f float32) *apd.Decimal {
	dec := new(apd.Decimal)
	s := strconv.FormatFloat(float64(f), 'f', -1, 32)
	dec, _, err := dec.SetString(s)
	if err != nil {
		panic(err)
	}
	return dec
}

// DecimalFromFloat64 returns *apd.Decimal set from given float64.
func DecimalFromFloat64(f float64) *apd.Decimal {
	dec := new(apd.Decimal)
	dec, err := dec.SetFloat64(f)
	if err != nil {
		panic(err)
	}
	return dec
}

// DecimalFromInt64 returns *apd.Decimal set from given int64 with 0 scale.
func DecimalFromInt64(x int64) *apd.Decimal {
	return apd.New(x, 0)
}

// DecimalFromUint64 returns *apd.Decimal set from given uint64 value.
func DecimalFromUint64(x uint64) *apd.Decimal {
	dec := new(apd.Decimal)
	dec.Coeff.SetMathBigInt(new(big.Int).SetUint64(x))
	dec.Exponent = 0
	return dec
}

// DecimalRoundedIntPart rounds the decimal value to 0 scale and returns the integer part int64.
func DecimalRoundedIntPart(val *apd.Decimal) int64 {
	v, _ := sql.DecimalRound(val, 0)
	i, _ := v.Int64()
	return i
}

// DecimalTruncatedIntPart truncates the decimal value to 0 scale and returns the integer part int64.
func DecimalTruncatedIntPart(val *apd.Decimal) int64 {
	v := DecimalTruncate(val, 0)
	i, _ := v.Int64()
	return i
}

// DecimalIntPartUint64 rounds the decimal value to 0 scale and returns the integer part uint64.
func DecimalIntPartUint64(val *apd.Decimal) uint64 {
	v, _ := sql.DecimalRound(val, 0)
	return v.Coeff.Uint64()
}

// DecimalDiv divides and rounds to a given scale. If 'truncate' is false, it rounds.
func DecimalDiv(a, b *apd.Decimal, scale int32, truncate bool) *apd.Decimal {
	res := new(apd.Decimal)
	// need to set precision for decimal context because it does division operation.
	p := a.NumDigits()
	if a.Exponent > 0 {
		p += int64(a.Exponent)
	}
	if b.Exponent < 0 {
		p += int64(-b.Exponent)
	}
	if scale > 0 {
		p += int64(scale)
	}
	if truncate {
		// give it buffer of 2 additional scale to avoid the result to be rounded
		p += 2
	}
	c := sql.DecimalCtx.WithPrecision(uint32(p))
	_, err := c.Quo(res, a, b)
	if err != nil {
		panic(err)
	}

	if truncate {
		c.Rounding = apd.RoundDown
	}
	_, err = c.Quantize(res, res, -scale)
	if err != nil {
		panic(err)
	}

	if res.IsZero() {
		res.Negative = false
		res.Exponent = 0
	}
	return res
}

// DecimalMod mods the given values.
func DecimalMod(a, b *apd.Decimal) (*apd.Decimal, error) {
	res := new(apd.Decimal)
	p := a.NumDigits()
	if bnd := b.NumDigits(); p < bnd {
		p = bnd
	}
	// need to set precision for decimal context because it does division operation.
	_, err := sql.DecimalCtx.WithPrecision(uint32(p)).Rem(res, a, b)
	// apd keeps the sign of the dividend for a zero remainder (e.g. -5 % 5 = -0), but MySQL has no negative zero
	if res.IsZero() {
		res.Negative = false
	}
	return res, err
}

// DecimalPadToScale returns |val| with at least |scale| digits after the decimal point, adding trailing zeros. It
// returns |val| itself when it already has that many.
func DecimalPadToScale(val *apd.Decimal, scale int32) *apd.Decimal {
	if val.Exponent <= -scale {
		return val
	}
	padded := new(apd.Decimal)
	ctx := apd.BaseContext.WithPrecision(uint32(val.NumDigits()) + uint32(scale) + 1)
	if _, err := ctx.Quantize(padded, val, -scale); err != nil {
		return val
	}
	return padded
}

// DecimalTruncate truncates the decimal to given scale. It rounds down.
// 5.45 truncated with scale of 1 = 5.40
// 545 truncated with scale of -1 = 540
func DecimalTruncate(val *apd.Decimal, scale int32) *apd.Decimal {
	if -scale > val.Exponent {
		p := val.NumDigits()
		if scale > 0 {
			p += int64(scale)
		}
		ctx := sql.DecimalCtx.WithPrecision(uint32(p))
		ctx.Rounding = apd.RoundDown
		newVal := new(*val)
		_, err := ctx.Quantize(newVal, val, -scale)
		if err != nil {
			panic(err)
		}
		if newVal.IsZero() {
			newVal.Negative = false
			newVal.Exponent = 0
		}
		return newVal
	}
	return val
}

// FormatColumnDefault implements [sql.ColumnDefaultFormatter].
func (DecimalType_) FormatColumnDefault(val interface{}) (string, bool) {
	if d, ok := val.(*apd.Decimal); ok {
		return d.Text('f'), true
	}
	return "", false
}

func DateToNumber(t time.Time) (res int) {
	y, m, d := t.Date()
	res += y * 100 * 100
	res += int(m) * 100
	res += d
	return
}

func TimeToNumber(t time.Time) (res float64) {
	h, m, s, us := t.Hour(), t.Minute(), t.Second(), t.Nanosecond()/1000
	res += float64(h * 100 * 100)
	res += float64(m * 100)
	res += float64(s)
	res += float64(us) / 1_000_000
	return
}

func DateTimeToNumber(t time.Time) (res float64) {
	if ZeroTime.Equal(t) {
		return 0
	}
	date := DateToNumber(t)
	time := TimeToNumber(t)

	res += float64(date) * 1_00_00_00
	// it's possible for hour > 100
	if time >= 1000_00_00 {
		res *= 10
	}
	res += time
	return res
}
