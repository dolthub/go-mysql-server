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
	"testing"
	"time"

	"github.com/cockroachdb/apd/v3"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
	"gopkg.in/src-d/go-errors.v1"

	"github.com/dolthub/go-mysql-server/sql"
	"github.com/dolthub/go-mysql-server/sql/types"
)

var (
	date2001               = time.Date(2001, time.January, 1, 0, 0, 0, 0, time.UTC)
	datetime2001noon       = time.Date(2001, time.January, 1, 12, 0, 0, 0, time.UTC)
	datetime2001noon123    = time.Date(2001, time.January, 1, 12, 0, 0, 123000000, time.UTC)
	datetime2001noon123456 = time.Date(2001, time.January, 1, 12, 0, 0, 123456000, time.UTC)
)

func TestPlus(t *testing.T) {
	bigDecimal, _, _ := apd.NewFromString("3720481604718463778705849469618542795")
	var testCases = []struct {
		name  string
		left  sql.Expression
		right sql.Expression
		exp   interface{}
		skip  bool
	}{
		{
			left:  NewLiteral(1, types.Uint32),
			right: NewLiteral(1, types.Uint32),
			exp:   uint64(2),
		},
		{
			left:  NewLiteral(1, types.Uint64),
			right: NewLiteral(1, types.Uint64),
			exp:   uint64(2),
		},
		{
			left:  NewLiteral(1, types.Int32),
			right: NewLiteral(1, types.Int32),
			exp:   int64(2),
		},
		{
			left:  NewLiteral(1, types.Int64),
			right: NewLiteral(1, types.Int64),
			exp:   int64(2),
		},
		{
			left:  NewLiteral(0, types.Int64),
			right: NewLiteral(0, types.Int64),
			exp:   int64(0),
		},
		{
			left:  NewLiteral(-1, types.Int64),
			right: NewLiteral(1, types.Int64),
			exp:   int64(0),
		},
		{
			left:  NewLiteral(1, types.Float32),
			right: NewLiteral(1, types.Float32),
			exp:   float64(2),
		},
		{
			left:  NewLiteral(1, types.Float64),
			right: NewLiteral(1, types.Float64),
			exp:   float64(2),
		},
		{
			left:  NewLiteral(0.1459, types.Float64),
			right: NewLiteral(3.0, types.Float64),
			exp:   3.1459,
		},
		{
			left:  NewLiteral(apd.New(1, 0), types.MustCreateDecimalType(10, 0)),
			right: NewLiteral(apd.New(1, 0), types.MustCreateDecimalType(10, 0)),
			exp:   "2",
		},
		{
			left:  NewLiteral(apd.New(1000, -3), types.MustCreateDecimalType(10, 3)), // 1.000
			right: NewLiteral(apd.New(1, 0), types.MustCreateDecimalType(10, 0)),
			exp:   "2.000",
		},
		{
			left:  NewLiteral(apd.New(1000, -3), types.MustCreateDecimalType(10, 3)),   // 1.000
			right: NewLiteral(apd.New(100000, -5), types.MustCreateDecimalType(10, 5)), // 1.00000
			exp:   "2.00000",
		},
		{
			left:  NewLiteral(apd.New(1459, -4), types.MustCreateDecimalType(10, 4)), // 0.1459
			right: NewLiteral(apd.New(3, 0), types.MustCreateDecimalType(10, 0)),     // 3
			exp:   "3.1459",
		},
		{
			left:  NewLiteral(apd.New(1459, -4), types.MustCreateDecimalType(10, 4)), // 0.1459
			right: NewLiteral(bigDecimal, types.MustCreateDecimalType(10, 0)),        // 3720481604718463778705849469618542795
			exp:   "3720481604718463778705849469618542795.1459",
		},
		{
			left:  NewLiteral(2001, types.Year),
			right: NewLiteral(2002, types.Year),
			exp:   uint64(4003),
		},
		{
			left:  NewLiteral(date2001, types.Date),
			right: NewLiteral(date2001, types.Date),
			exp:   int64(40020202),
		},
		{
			left:  NewLiteral(datetime2001noon, types.Date),
			right: NewLiteral(datetime2001noon, types.Date),
			exp:   int64(40020202),
		},
		{
			left:  NewLiteral(datetime2001noon123456, types.Date),
			right: NewLiteral(datetime2001noon123456, types.Date),
			exp:   int64(40020202),
		},
		{
			left:  NewLiteral(datetime2001noon, types.Datetime),
			right: NewLiteral(datetime2001noon, types.Datetime),
			exp:   int64(40020202240000),
		},
		{
			left:  NewLiteral(datetime2001noon123456, types.Datetime),
			right: NewLiteral(datetime2001noon123456, types.Datetime),
			exp:   int64(40020202240000),
		},
		{
			left:  NewLiteral(datetime2001noon123, types.Datetime3),
			right: NewLiteral(datetime2001noon123, types.Datetime3),
			exp:   "40020202240000.246",
		},
		{
			left:  NewLiteral(datetime2001noon123456, types.DatetimeMaxPrecision),
			right: NewLiteral(datetime2001noon123456, types.DatetimeMaxPrecision),
			exp:   "40020202240000.246912",
		},
		{
			left:  NewLiteral("1", types.Text),
			right: NewLiteral("1", types.Text),
			exp:   float64(2),
		},
		{
			left:  NewLiteral("1", types.Text),
			right: NewLiteral(1.0, types.Float64),
			exp:   float64(2),
		},
		{
			left:  NewLiteral(1, types.MustCreateBitType(1)),
			right: NewLiteral(0, types.MustCreateBitType(1)),
			exp:   int64(1),
		},
		{
			left:  NewLiteral("2018-05-01", types.LongText),
			right: NewInterval(NewLiteral(int64(1), types.Int64), "DAY"),
			exp:   time.Date(2018, time.May, 2, 0, 0, 0, 0, time.UTC),
		},
		{
			left:  NewInterval(NewLiteral(int64(1), types.Int64), "DAY"),
			right: NewLiteral("2018-05-01", types.LongText),
			exp:   time.Date(2018, time.May, 2, 0, 0, 0, 0, time.UTC),
		},
	}

	for _, tt := range testCases {
		ctx := sql.NewEmptyContext()
		name := fmt.Sprintf("%s(%v)+%s(%v)", tt.left.Type(ctx), tt.left, tt.right.Type(ctx), tt.right)
		t.Run(name, func(t *testing.T) {
			require := require.New(t)
			if tt.skip {
				t.Skip()
			}
			f := NewPlus(tt.left, tt.right)
			result, err := f.Eval(sql.NewEmptyContext(), nil)
			require.NoError(err)
			if dec, ok := result.(*apd.Decimal); ok {
				result = dec.Text('f')
			}
			assert.Equal(t, tt.exp, result)
		})
	}
}

func TestMinus(t *testing.T) {
	var testCases = []struct {
		name  string
		left  sql.Expression
		right sql.Expression
		exp   interface{}
		skip  bool
	}{
		{
			left:  NewLiteral(1, types.Uint32),
			right: NewLiteral(1, types.Uint32),
			exp:   uint64(0),
		},
		{
			left:  NewLiteral(1, types.Uint64),
			right: NewLiteral(1, types.Uint64),
			exp:   uint64(0),
		},
		{
			left:  NewLiteral(1, types.Int32),
			right: NewLiteral(1, types.Int32),
			exp:   int64(0),
		},
		{
			left:  NewLiteral(1, types.Int64),
			right: NewLiteral(1, types.Int64),
			exp:   int64(0),
		},
		{
			left:  NewLiteral(0, types.Int64),
			right: NewLiteral(0, types.Int64),
			exp:   int64(0),
		},
		{
			left:  NewLiteral(-1, types.Int64),
			right: NewLiteral(1, types.Int64),
			exp:   int64(-2),
		},
		{
			left:  NewLiteral(1, types.Float32),
			right: NewLiteral(1, types.Float32),
			exp:   float64(0),
		},
		{
			left:  NewLiteral(1, types.Float64),
			right: NewLiteral(1, types.Float64),
			exp:   float64(0),
		},
		{
			left:  NewLiteral(0.1459, types.Float64),
			right: NewLiteral(3.0, types.Float64),
			exp:   -2.8541,
		},
		{
			left:  NewLiteral(apd.New(1, 0), types.MustCreateDecimalType(10, 0)),
			right: NewLiteral(apd.New(1, 0), types.MustCreateDecimalType(10, 0)),
			exp:   "0",
		},
		{
			left:  NewLiteral(apd.New(1000, -3), types.MustCreateDecimalType(10, 3)), // 1.000
			right: NewLiteral(apd.New(1, 0), types.MustCreateDecimalType(10, 0)),
			exp:   "0.000",
		},
		{
			left:  NewLiteral(apd.New(1000, -3), types.MustCreateDecimalType(10, 3)),   // 1.000
			right: NewLiteral(apd.New(100000, -5), types.MustCreateDecimalType(10, 5)), // 1.00000
			exp:   "0.00000",
		},
		{
			left:  NewLiteral(apd.New(1459, -4), types.MustCreateDecimalType(10, 4)), // 0.1459
			right: NewLiteral(apd.New(3, 0), types.MustCreateDecimalType(10, 0)),     // 3
			exp:   "-2.8541",
		},
		{
			left:  NewLiteral(2002, types.Year),
			right: NewLiteral(2001, types.Year),
			exp:   uint64(1),
		},
		{
			left:  NewLiteral(date2001, types.Date),
			right: NewLiteral(date2001, types.Date),
			exp:   int64(0),
		},
		{
			skip:  true, // need to trim just the date portion
			left:  NewLiteral(datetime2001noon, types.Date),
			right: NewLiteral(datetime2001noon, types.Date),
			exp:   int64(0),
		},
		{
			skip:  true, // need to trim just the date portion
			left:  NewLiteral(datetime2001noon123456, types.Date),
			right: NewLiteral(datetime2001noon123456, types.Date),
			exp:   int64(0),
		},
		{
			left:  NewLiteral(datetime2001noon, types.Datetime),
			right: NewLiteral(datetime2001noon, types.Datetime),
			exp:   int64(0),
		},
		{
			left:  NewLiteral(datetime2001noon123456, types.Datetime),
			right: NewLiteral(datetime2001noon123456, types.Datetime),
			exp:   int64(0),
		},
		{
			left:  NewLiteral(datetime2001noon123, types.Datetime3),
			right: NewLiteral(datetime2001noon123, types.Datetime3),
			exp:   "0.000",
		},
		{
			skip:  true, // need to use precision as exponent
			left:  NewLiteral(datetime2001noon123456, types.DatetimeMaxPrecision),
			right: NewLiteral(datetime2001noon123456, types.DatetimeMaxPrecision),
			exp:   "0.000000",
		},
		{
			left:  NewLiteral("1", types.Text),
			right: NewLiteral("1", types.Text),
			exp:   float64(0),
		},
		{
			left:  NewLiteral("1", types.Text),
			right: NewLiteral(1.0, types.Float64),
			exp:   float64(0),
		},
		{
			left:  NewLiteral(1, types.MustCreateBitType(1)),
			right: NewLiteral(0, types.MustCreateBitType(1)),
			exp:   int64(1),
		},
		{
			left:  NewLiteral("2018-05-01", types.LongText),
			right: NewInterval(NewLiteral(int64(1), types.Int64), "DAY"),
			exp:   time.Date(2018, time.April, 30, 0, 0, 0, 0, time.UTC),
		},
	}

	for _, tt := range testCases {
		ctx := sql.NewEmptyContext()
		name := fmt.Sprintf("%s(%v)-%s(%v)", tt.left.Type(ctx), tt.left, tt.right.Type(ctx), tt.right)
		t.Run(name, func(t *testing.T) {
			require := require.New(t)
			if tt.skip {
				t.Skip()
			}
			f := NewMinus(tt.left, tt.right)
			result, err := f.Eval(sql.NewEmptyContext(), nil)
			require.NoError(err)
			if dec, ok := result.(*apd.Decimal); ok {
				result = dec.Text('f')
			}
			assert.Equal(t, tt.exp, result)
		})
	}
}

// Positive literals that the planner stores as UNSIGNED TINYINT, SMALLINT or INT are signed operands, as in MySQL.
func TestMinusCompactUnsignedLiteral(t *testing.T) {
	ctx := sql.NewEmptyContext()

	m := NewMinus(NewLiteral(int8(1), types.Int8), NewLiteral(uint16(32768), types.Uint16))
	require.Equal(t, types.Int64, m.Type(ctx))
	result, err := m.Eval(ctx, nil)
	require.NoError(t, err)
	require.Equal(t, int64(-32767), result)

	m = NewMinus(NewLiteral(int8(1), types.Int8), NewLiteral(uint64(2), types.Uint64))
	require.Equal(t, types.Uint64, m.Type(ctx))
	_, err = m.Eval(ctx, nil)
	require.True(t, sql.ErrIntegerOutOfRange.Is(err))
}

func TestMult(t *testing.T) {
	var testCases = []struct {
		name  string
		left  sql.Expression
		right sql.Expression
		exp   interface{}
		err   *errors.Kind
		skip  bool
	}{
		{
			left:  NewLiteral(1, types.Uint32),
			right: NewLiteral(1, types.Uint32),
			exp:   uint64(1),
		},
		{
			left:  NewLiteral(1, types.Uint64),
			right: NewLiteral(1, types.Uint64),
			exp:   uint64(1),
		},
		{
			left:  NewLiteral(1, types.Int32),
			right: NewLiteral(1, types.Int32),
			exp:   int64(1),
		},
		{
			left:  NewLiteral(1, types.Int64),
			right: NewLiteral(1, types.Int64),
			exp:   int64(1),
		},
		{
			left:  NewLiteral(0, types.Int64),
			right: NewLiteral(0, types.Int64),
			exp:   int64(0),
		},
		{
			left:  NewLiteral(-1, types.Int64),
			right: NewLiteral(1, types.Int64),
			exp:   int64(-1),
		},
		{
			left:  NewLiteral(1, types.Float32),
			right: NewLiteral(1, types.Float32),
			exp:   float64(1),
		},
		{
			left:  NewLiteral(1, types.Float64),
			right: NewLiteral(1, types.Float64),
			exp:   float64(1),
		},
		{
			left:  NewLiteral(0.1459, types.Float64),
			right: NewLiteral(3.0, types.Float64),
			exp:   0.4377,
		},
		{
			left:  NewLiteral(3.1459, types.Float64),
			right: NewLiteral(3.0, types.Float64),
			exp:   9.4377,
		},
		{
			left:  NewLiteral(apd.New(1, 0), types.MustCreateDecimalType(10, 0)),
			right: NewLiteral(apd.New(1, 0), types.MustCreateDecimalType(10, 0)),
			exp:   "1",
		},
		{
			left:  NewLiteral(apd.New(1000, -3), types.MustCreateDecimalType(10, 3)), // 1.000
			right: NewLiteral(apd.New(1, 0), types.MustCreateDecimalType(10, 0)),
			exp:   "1.000",
		},
		{
			left:  NewLiteral(apd.New(1000, -3), types.MustCreateDecimalType(10, 3)),   // 1.000
			right: NewLiteral(apd.New(100000, -5), types.MustCreateDecimalType(10, 5)), // 1.00000
			exp:   "1.00000000",
		},
		{
			left:  NewLiteral(apd.New(1459, -4), types.MustCreateDecimalType(10, 4)), // 0.1459
			right: NewLiteral(apd.New(3, 0), types.MustCreateDecimalType(10, 0)),     // 3
			exp:   "0.4377",
		},
		{
			left:  NewLiteral(apd.New(31459, -4), types.MustCreateDecimalType(10, 4)), // 3.1459
			right: NewLiteral(apd.New(3, 0), types.MustCreateDecimalType(10, 0)),      // 3
			exp:   "9.4377",
		},
		{
			left:  NewLiteral(2002, types.Year),
			right: NewLiteral(2001, types.Year),
			exp:   uint64(4006002),
		},
		{
			left:  NewLiteral(date2001, types.Date),
			right: NewLiteral(date2001, types.Date),
			exp:   int64(400404142030201),
		},
		{
			left:  NewLiteral(datetime2001noon, types.Date),
			right: NewLiteral(datetime2001noon, types.Date),
			exp:   int64(400404142030201),
		},
		{
			left:  NewLiteral(datetime2001noon123456, types.Date),
			right: NewLiteral(datetime2001noon123456, types.Date),
			exp:   int64(400404142030201),
		},
		{
			left:  NewLiteral(datetime2001noon, types.Datetime),
			right: NewLiteral(datetime2001noon, types.Datetime),
			err:   sql.ErrIntegerOutOfRange,
		},
		{
			left:  NewLiteral(datetime2001noon123456, types.Datetime),
			right: NewLiteral(datetime2001noon123456, types.Datetime),
			err:   sql.ErrIntegerOutOfRange,
		},
		{
			left:  NewLiteral(datetime2001noon123, types.Datetime3),
			right: NewLiteral(datetime2001noon123, types.Datetime3),
			exp:   "400404146832630176884875520.015129000000",
		},
		{
			left:  NewLiteral(datetime2001noon123456, types.DatetimeMaxPrecision),
			right: NewLiteral(datetime2001noon123456, types.DatetimeMaxPrecision),
			exp:   "400404146832630195134087741.455241383936000000",
		},
		{
			left:  NewLiteral("10", types.Text),
			right: NewLiteral("10", types.Text),
			exp:   float64(100),
		},
		{
			left:  NewLiteral("10", types.Text),
			right: NewLiteral(10.0, types.Float64),
			exp:   float64(100),
		},
		{
			left:  NewLiteral(1, types.MustCreateBitType(1)),
			right: NewLiteral(0, types.MustCreateBitType(1)),
			exp:   int64(0),
		},
	}

	for _, tt := range testCases {
		ctx := sql.NewEmptyContext()
		name := fmt.Sprintf("%s(%v)*%s(%v)", tt.left.Type(ctx), tt.left, tt.right.Type(ctx), tt.right)
		t.Run(name, func(t *testing.T) {
			require := require.New(t)
			if tt.skip {
				t.Skip()
			}
			f := NewMult(tt.left, tt.right)
			result, err := f.Eval(sql.NewEmptyContext(), nil)
			if tt.err != nil {
				require.Error(err)
				require.True(tt.err.Is(err), fmt.Sprintf("Expected: '%s'\nReceived:'%s'", tt.err, err.Error()))
				return
			}
			require.NoError(err)
			if dec, ok := result.(*apd.Decimal); ok {
				result = dec.Text('f')
			}
			assert.Equal(t, tt.exp, result)
		})
	}
}

func TestMod(t *testing.T) {
	// TODO: make this match the others
	var testCases = []struct {
		name        string
		left, right int64
		expected    string
		null        bool
	}{
		{"1 % 1", 1, 1, "0", false},
		{"8 % 3", 8, 3, "2", false},
		{"1 % 3", 1, 3, "1", false},
		{"0 % -1024", 0, -1024, "0", false},
		{"-1 % 2", -1, 2, "-1", false},
		{"1 % -2", 1, -2, "1", false},
		{"-1 % -2", -1, -2, "-1", false},
		{"1 % 0", 1, 0, "0", true},
		{"0 % 0", 0, 0, "0", true},
		{"0.5 % 0.24", 0, 0, "0.02", true},
		{"12385865823658963784136.5 % 24852.24", 0, 0, "24264.50", true},
		{"24852.5 % 12385865823658963784136.24", 0, 0, "24852.5", true},
	}

	for _, tt := range testCases {
		t.Run(tt.name, func(t *testing.T) {
			require := require.New(t)
			result, err := NewMod(
				NewLiteral(tt.left, types.Int64),
				NewLiteral(tt.right, types.Int64),
			).Eval(sql.NewEmptyContext(), sql.NewRow())
			require.NoError(err)
			if tt.null {
				require.Nil(result)
			} else {
				r, ok := result.(*apd.Decimal)
				require.True(ok)
				require.Equal(tt.expected, r.Text('f'))
			}
		})
	}
}

func TestUnaryMinus(t *testing.T) {
	testCases := []struct {
		name     string
		input    interface{}
		typ      sql.Type
		expected interface{}
	}{
		{"int8", int8(1), types.Int8, int64(-1)},
		{"int16", int16(1), types.Int16, int64(-1)},
		{"int24", int32(1), types.Int24, int64(-1)},
		{"int32", int32(1), types.Int32, int64(-1)},
		{"int64", int64(1), types.Int64, int64(-1)},
		{"int", int(1), types.Int32, int64(-1)},
		{"negative int", int(-4), types.Int32, int64(4)},
		{"zero int", int(0), types.Int32, int64(0)},
		{"uint", uint(1), types.Uint32, int64(-1)},
		{"uint8", uint8(1), types.Uint8, int64(-1)},
		{"max uint8", uint8(math.MaxUint8), types.Uint8, int64(-math.MaxUint8)},
		{"uint16", uint16(1), types.Uint16, int64(-1)},
		{"max uint16", uint16(math.MaxUint16), types.Uint16, int64(-math.MaxUint16)},
		{"uint24", uint32(1), types.Uint24, int64(-1)},
		{"uint32", uint32(1), types.Uint32, int64(-1)},
		{"max uint32", uint32(math.MaxUint32), types.Uint32, int64(-math.MaxUint32)},
		{"uint64", uint64(1), types.Uint64, int64(-1)},
		{"uint64 min bigint", uint64(math.MaxInt64) + 1, types.Uint64, int64(math.MinInt64)},
		{"bool true", true, types.Boolean, int64(-1)},
		{"bool false", false, types.Boolean, int64(0)},
		{"year", int16(2026), types.Year, int64(-2026)},
		{"bit", uint64(5), types.MustCreateBitType(8), int64(-5)},
		{"float32", float32(1.5), types.Float32, float64(-1.5)},
		{"float64", float64(1), types.Float64, float64(-1)},
		{"int text", "1", types.LongText, float64(-1)},
		{"float text", "1.2", types.LongText, float64(-1.2)},
		{"nil", nil, types.LongText, nil},
		{"binary text", []byte("12"), types.LongBlob, float64(-12)},
		{"max uint64 literal", uint64(math.MaxUint64), types.Uint64, "-18446744073709551615"},
		{"uint64 literal below min bigint", uint64(math.MaxInt64) + 2, types.Uint64, "-9223372036854775809"},
		{"minint8", int8(math.MinInt8), types.Int8, int64(128)},
		{"minint16", int16(math.MinInt16), types.Int16, int64(32768)},
		{"minint32", int32(math.MinInt32), types.Int32, int64(2147483648)},
		{"minint64", int64(math.MinInt64), types.Int64, "9223372036854775808"},
	}

	for _, tt := range testCases {
		t.Run(tt.name, func(t *testing.T) {
			f := NewUnaryMinus(NewLiteral(tt.input, tt.typ))
			result, err := f.Eval(sql.NewEmptyContext(), nil)
			require.NoError(t, err)
			if dt, ok := result.(*apd.Decimal); ok {
				require.Equal(t, tt.expected, dt.Text('f'))
			} else {
				require.Equal(t, tt.expected, result)
			}
		})
	}
}

func TestUnaryMinusOutOfRange(t *testing.T) {
	testCases := []struct {
		name  string
		input interface{}
		typ   sql.Type
	}{
		{"max uint64", uint64(math.MaxUint64), types.Uint64},
		{"uint64 below min bigint", uint64(math.MaxInt64) + 2, types.Uint64},
		{"max bit64", uint64(math.MaxUint64), types.MustCreateBitType(64)},
	}

	for _, tt := range testCases {
		t.Run(tt.name, func(t *testing.T) {
			f := NewUnaryMinus(NewGetField(0, tt.typ, "c", true))
			_, err := f.Eval(sql.NewEmptyContext(), sql.NewRow(tt.input))
			require.True(t, sql.ErrValueOutOfRange.Is(err), "unexpected error: %v", err)
		})
	}
}

func TestUnaryMinusHexLiteral(t *testing.T) {
	ctx := sql.NewEmptyContext()
	hex := NewLiteral([]byte("12"), types.LongBlob)

	result, err := NewUnaryMinusHexLiteral(hex).Eval(ctx, nil)
	require.NoError(t, err)
	require.Equal(t, float64(-12594), result)

	result, err = NewUnaryMinus(hex).Eval(ctx, nil)
	require.NoError(t, err)
	require.Equal(t, float64(-12), result)

	folded, err := NewUnaryMinusHexLiteral(hex).WithChildren(ctx, hex)
	require.NoError(t, err)
	result, err = folded.Eval(ctx, nil)
	require.NoError(t, err)
	require.Equal(t, float64(-12594), result)
}

func TestUnaryMinusType(t *testing.T) {
	ctx := sql.NewEmptyContext()
	testCases := []struct {
		name     string
		input    interface{}
		typ      sql.Type
		expected sql.Type
	}{
		{"int8", int8(1), types.Int8, types.Int64},
		{"int16", int16(1), types.Int16, types.Int64},
		{"int24", int32(1), types.Int24, types.Int64},
		{"int32", int32(1), types.Int32, types.Int64},
		{"int64", int64(1), types.Int64, types.Int64},
		{"min int64 literal", int64(math.MinInt64), types.Int64, types.InternalDecimalType},
		{"max uint64 literal", uint64(math.MaxUint64), types.Uint64, types.InternalDecimalType},
		{"min bigint uint64 literal", uint64(math.MaxInt64) + 1, types.Uint64, types.Int64},
		{"uint8", uint8(1), types.Uint8, types.Int64},
		{"uint16", uint16(1), types.Uint16, types.Int64},
		{"uint24", uint32(1), types.Uint24, types.Int64},
		{"uint32", uint32(1), types.Uint32, types.Int64},
		{"uint64", uint64(1), types.Uint64, types.Int64},
		{"boolean", true, types.Boolean, types.Int64},
		{"year", int16(2026), types.Year, types.Int64},
		{"bit", uint64(5), types.MustCreateBitType(8), types.Int64},
		{"float32", float32(1), types.Float32, types.Float64},
		{"float64", float64(1), types.Float64, types.Float64},
		{"decimal", "1.5", types.MustCreateDecimalType(5, 2), types.MustCreateDecimalType(5, 2)},
		{"text", "1", types.LongText, types.Float64},
		{"null", nil, types.Null, types.Float64},
	}

	for _, tt := range testCases {
		t.Run(tt.name, func(t *testing.T) {
			f := NewUnaryMinus(NewLiteral(tt.input, tt.typ))
			require.Equal(t, tt.expected, f.Type(ctx))
		})
	}
}

// Results:
// BenchmarkPlusHighScaleDecimals-16          3770235	       308.2 ns/op
func BenchmarkPlusHighScaleDecimals(b *testing.B) {
	require := require.New(b)
	ctx := sql.NewEmptyContext()
	p := NewPlus(
		NewLiteral(types.DecimalFromFloat64(0.123456789), types.MustCreateDecimalType(types.DecimalTypeMaxPrecision, types.DecimalTypeMaxScale)),
		NewLiteral(types.DecimalFromFloat64(0.987654321), types.MustCreateDecimalType(types.DecimalTypeMaxPrecision, types.DecimalTypeMaxScale)),
	)
	var res interface{}
	var err error
	for i := 0; i < b.N; i++ {
		res, err = p.Eval(ctx, nil)
		require.NoError(err)
	}
	if dec, ok := res.(*apd.Decimal); ok {
		res = dec.Text('f')
	}
	exp := "1.111111110"
	if res != exp {
		b.Logf("Expected %v, got %v", exp, res)
	}
}

// Results:
// BenchmarkMinusHighScaleDecimals-16          3570638	       318.9 ns/op
func BenchmarkMinusHighScaleDecimals(b *testing.B) {
	require := require.New(b)
	ctx := sql.NewEmptyContext()
	m := NewMinus(
		NewLiteral(types.DecimalFromFloat64(0.123456789), types.MustCreateDecimalType(types.DecimalTypeMaxPrecision, types.DecimalTypeMaxScale)),
		NewLiteral(types.DecimalFromFloat64(0.987654321), types.MustCreateDecimalType(types.DecimalTypeMaxPrecision, types.DecimalTypeMaxScale)),
	)
	var res interface{}
	var err error
	for i := 0; i < b.N; i++ {
		res, err = m.Eval(ctx, nil)
		require.NoError(err)
	}
	if dec, ok := res.(*apd.Decimal); ok {
		res = dec.Text('f')
	}
	exp := "-0.864197532"
	if res != exp {
		b.Logf("Expected %v, got %v", exp, res)
	}
}

// Results:
// BenchmarkMultHighScaleDecimals-16          3579982	       330.5 ns/op
func BenchmarkMultHighScaleDecimals(b *testing.B) {
	require := require.New(b)
	ctx := sql.NewEmptyContext()
	m := NewMult(
		NewLiteral(types.DecimalFromFloat64(0.123456789), types.MustCreateDecimalType(types.DecimalTypeMaxPrecision, types.DecimalTypeMaxScale)),
		NewLiteral(types.DecimalFromFloat64(0.987654321), types.MustCreateDecimalType(types.DecimalTypeMaxPrecision, types.DecimalTypeMaxScale)),
	)
	var res interface{}
	var err error
	for i := 0; i < b.N; i++ {
		res, err = m.Eval(ctx, nil)
		require.NoError(err)
	}
	if dec, ok := res.(*apd.Decimal); ok {
		res = dec.Text('f')
	}
	exp := "0.121932631112635269"
	if res != exp {
		b.Logf("Expected %v, got %v", exp, res)
	}
}

// Interval arithmetic must preserve precision both when converting its operand
// and when serializing its result.
func TestIntervalArithmeticPrecision(t *testing.T) {
	ctx := sql.NewEmptyContext()
	for _, tc := range []struct {
		name      string
		typ       sql.Type
		input     interface{}
		unit      string
		amount    interface{}
		op        string
		reverse   bool
		precision int
		expected  string
	}{
		{"reported addition", types.DatetimeMaxPrecision, "2026-01-02 12:34:56.527248", "MICROSECOND", int64(1), "+", false, 6, "2026-01-02 12:34:56.527249"},
		{"reported subtraction", types.DatetimeMaxPrecision, "2026-01-02 12:34:56.527248", "HOUR", int64(12), "-", false, 6, "2026-01-02 00:34:56.527248"},
		{"below rounding midpoint", types.DatetimeMaxPrecision, "2026-01-02 12:34:56.127248", "DAY", int64(1), "+", false, 6, "2026-01-03 12:34:56.127248"},
		{"reversed addition", types.DatetimeMaxPrecision, "2026-01-02 12:34:56.527248", "MICROSECOND", int64(1), "+", true, 6, "2026-01-02 12:34:56.527249"},
		{"carry into next day", types.DatetimeMaxPrecision, "2026-01-02 23:59:59.999999", "MICROSECOND", int64(1), "+", false, 6, "2026-01-03 00:00:00.000000"},
		{"borrow from previous day", types.DatetimeMaxPrecision, "2026-01-03 00:00:00.000000", "MICROSECOND", int64(1), "-", false, 6, "2026-01-02 23:59:59.999999"},
		{"zero precision", types.Datetime, "2026-01-02 12:34:56", "SECOND", int64(1), "+", false, 0, "2026-01-02 12:34:57"},
		{"interval adds precision", types.Datetime, "2026-01-02 12:34:56", "MICROSECOND", int64(1), "+", false, 6, "2026-01-02 12:34:56.000001"},
		{"milliseconds", types.MustCreateDatetimeType(types.Datetime.Type(), 3), "2026-01-02 12:34:56.527", "HOUR", int64(1), "+", false, 3, "2026-01-02 13:34:56.527"},
		{"milliseconds plus microsecond", types.MustCreateDatetimeType(types.Datetime.Type(), 3), "2026-01-02 12:34:56.527", "MICROSECOND", int64(1), "+", false, 6, "2026-01-02 12:34:56.527001"},
		{"timestamp becomes datetime", types.MustCreateDatetimeType(types.Timestamp.Type(), 6), "2026-01-02 12:34:56.527248", "HOUR", int64(1), "+", false, 6, "2026-01-02 13:34:56.527248"},
		{"date plus microsecond", types.Date, "2026-01-02", "MICROSECOND", int64(1), "+", false, 6, "2026-01-02 00:00:00.000001"},
		{"composite", types.Datetime, "2026-01-02 12:34:56", "SECOND_MICROSECOND", "1.000001", "+", false, 6, "2026-01-02 12:34:57.000001"},
	} {
		t.Run(tc.name, func(t *testing.T) {
			value, _, err := tc.typ.Convert(ctx, tc.input)
			require.NoError(t, err)
			var left sql.Expression = NewGetField(0, tc.typ, "d", true)
			amountType := sql.Type(types.Int64)
			if _, ok := tc.amount.(string); ok {
				amountType = types.LongText
			}
			var right sql.Expression = NewInterval(NewLiteral(tc.amount, amountType), tc.unit)
			if tc.reverse {
				left, right = right, left
			}
			expr := NewArithmetic(left, right, tc.op)
			expectedType := types.MustCreateDatetimeType(types.Datetime.Type(), tc.precision)
			require.Equal(t, expectedType, expr.Type(ctx))
			actual, err := expr.Eval(ctx, sql.Row{value})
			require.NoError(t, err)
			expected, _, err := expectedType.Convert(ctx, tc.expected)
			require.NoError(t, err)
			require.Equal(t, expected, actual)
			serialized, err := expr.Type(ctx).SQL(ctx, nil, actual)
			require.NoError(t, err)
			require.Equal(t, tc.expected, serialized.ToString())
			actual, err = expr.Eval(ctx, sql.Row{nil})
			require.NoError(t, err)
			require.Nil(t, actual)
		})
	}
}

// An integrator can implement TimeDeltaExpression without using *Interval.
type externalInterval struct {
	*Interval
}

func TestExternalIntervalArithmeticPrecision(t *testing.T) {
	ctx := sql.NewEmptyContext()
	interval := &externalInterval{NewInterval(NewLiteral(int64(1), types.Int64), "MICROSECOND")}
	expr := NewPlus(NewLiteral(datetime2001noon, types.Datetime), interval)
	require.Equal(t, types.DatetimeMaxPrecision, expr.Type(ctx))
	actual, err := expr.Eval(ctx, nil)
	require.NoError(t, err)
	require.Equal(t, datetime2001noon.Add(time.Microsecond), actual)
}
