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
	"fmt"
	"math"
	"testing"
	"time"

	"github.com/dolthub/vitess/go/sqltypes"
	"github.com/dolthub/vitess/go/vt/sqlparser"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"github.com/dolthub/go-mysql-server/sql"
)

func TestFloatCovert(t *testing.T) {
	tests := []struct {
		length   string
		scale    string
		expected sql.Type
		err      bool
	}{
		{"20", "2", Float32, false},
		{"-1", "", nil, true},
		{"54", "", nil, true},
		{"", "", Float32, false},
		{"0", "", Float32, false},
		{"24", "", Float32, false},
		{"25", "", Float64, false},
		{"53", "", Float64, false},
	}

	for _, test := range tests {
		t.Run(fmt.Sprintf("%v %v %v", test.length, test.scale, test.err), func(t *testing.T) {
			var precision *sqlparser.SQLVal = nil
			var scale *sqlparser.SQLVal = nil

			if test.length != "" {
				precision = &sqlparser.SQLVal{
					Type: sqlparser.IntVal,
					Val:  []byte(test.length),
				}
			}

			if test.scale != "" {
				scale = &sqlparser.SQLVal{
					Type: sqlparser.IntVal,
					Val:  []byte(test.scale),
				}
			}

			ct := &sqlparser.ColumnType{
				Type:   "FLOAT",
				Scale:  scale,
				Length: precision,
			}
			res, err := ColumnTypeToType(ct)
			if test.err {
				assert.Error(t, err)
			} else {
				assert.Equal(t, test.expected, res)
			}
		})
	}
}

func TestColumnTypeToType_Time(t *testing.T) {
	tests := []struct {
		length   string
		expected sql.Type
		err      bool
	}{
		{"", Time, false},
		{"0", Time, false},
		{"1", MustCreateTimespanType(1), false},
		{"2", MustCreateTimespanType(2), false},
		{"3", MustCreateTimespanType(3), false},
		{"4", MustCreateTimespanType(4), false},
		{"5", MustCreateTimespanType(5), false},
		{"6", TimeMaxPrecision, false},
		{"7", nil, true},
	}

	for _, test := range tests {
		t.Run(fmt.Sprintf("%v %v", test.length, test.err), func(t *testing.T) {
			var precision *sqlparser.SQLVal

			if test.length != "" {
				precision = &sqlparser.SQLVal{
					Type: sqlparser.IntVal,
					Val:  []byte(test.length),
				}
			}

			ct := &sqlparser.ColumnType{
				Type:   "TIME",
				Length: precision,
			}
			res, err := ColumnTypeToType(ct)
			if test.err {
				assert.Error(t, err)
			} else {
				assert.Equal(t, test.expected, res)
			}
		})
	}
}

func TestColumnCharTypes(t *testing.T) {
	tests := []struct {
		typ string
		len int64
		exp sql.Type
	}{
		{
			typ: "nchar varchar",
			len: 10,
			exp: StringType{baseType: sqltypes.VarChar, maxCharLength: 10, maxByteLength: 30, collation: 33},
		},
		{
			typ: "char varying",
			len: 10,
			exp: StringType{baseType: sqltypes.VarChar, maxCharLength: 10, maxByteLength: 40},
		},
		{
			typ: "nchar varying",
			len: 10,
			exp: StringType{baseType: sqltypes.VarChar, maxCharLength: 10, maxByteLength: 30, collation: 33},
		},
		{
			typ: "national char varying",
			len: 10,
			exp: StringType{baseType: sqltypes.VarChar, maxCharLength: 10, maxByteLength: 30, collation: 33},
		},
	}

	for _, test := range tests {
		t.Run(fmt.Sprintf("%v %v", test.typ, test.exp), func(t *testing.T) {
			ct := &sqlparser.ColumnType{
				Type:   test.typ,
				Length: &sqlparser.SQLVal{Type: sqlparser.IntVal, Val: []byte(fmt.Sprintf("%v", test.len))},
			}
			res, err := ColumnTypeToType(ct)
			assert.NoError(t, err)
			assert.Equal(t, test.exp, res)
		})
	}
}

func TestGeneralizeTypes(t *testing.T) {
	decimalType := MustCreateDecimalType(DecimalTypeMaxPrecision, DecimalTypeMaxScale)
	uint64DecimalType := MustCreateDecimalType(DecimalTypeMaxPrecision, 0)
	uint64SystemVariable := NewSystemUintType("max_join_size", 1, math.MaxUint64)

	tests := []struct {
		typeA    sql.Type
		typeB    sql.Type
		expected sql.Type
	}{
		{Float64, Float32, Float64},
		{Float64, Int32, Float64},
		{Int24, Float32, Float64},
		{decimalType, Float64, Float64},
		{decimalType, Int32, decimalType},
		{Int64, decimalType, decimalType},
		{MustCreateDecimalType(10, 2), Int32, MustCreateDecimalType(12, 2)},
		{MustCreateDecimalType(32, 0), MustCreateDecimalType(3, 2), MustCreateDecimalType(34, 2)},
		{Uint64, Int32, uint64DecimalType},
		{Int24, Uint64, uint64DecimalType},
		{Uint64, Uint8, Uint64},
		{Uint24, Uint64, Uint64},
		{Int64, Uint32, Int64},
		{Int24, Int64, Int64},
		{Int8, Int64, Int64},
		{Uint32, Int24, Int64},
		{Uint24, Uint32, Uint32},
		{Int32, Int8, Int32},
		{Uint24, Int32, Int32},
		{Uint24, Int24, Int32},
		{Uint8, Uint24, Uint24},
		{Int24, Uint8, Int24},
		{Int8, Int24, Int24},
		{Int8, Uint16, Int24},
		{Uint16, Uint8, Uint16},
		{Int16, Int16, Int16},
		{Int8, Int16, Int16},
		{Uint8, Int8, Int16},
		{Uint8, Uint8, Uint8},
		{Int8, Int8, Int8},
		{Boolean, Int64, Int64},
		{Boolean, Boolean, Boolean},
		{Text, Text, Text},
		{Text, LongText, LongText},
		{Text, Float64, LongText},
		{Int64, Text, LongText},
		{Int8, Null, Int8},
		{uint64SystemVariable, Int8, uint64DecimalType},
		{Int8, uint64SystemVariable, uint64DecimalType},
		{Time, Time, Time},
		{Time, Date, Datetime},
		{Date, Date, Date},
		{Date, Timestamp, Datetime},
		{Timestamp, Timestamp, Timestamp},
		{Timestamp, TimestampMaxPrecision, TimestampMaxPrecision},
		{Timestamp, Datetime, Datetime},
		{Null, Int64, Int64},
		{Null, Null, Null},
	}
	for _, test := range tests {
		t.Run(fmt.Sprintf("%v %v %v", test.typeA, test.typeB, test.expected), func(t *testing.T) {
			res := GeneralizeTypes(test.typeA, test.typeB)
			assert.Equal(t, test.expected, res)
		})
	}
}

// TestTypeAwareConversionExtendedType is a regression test for
// https://github.com/dolthub/doltgresql/issues/2980: converting a value between two distinct
// sql.ExtendedType implementations (e.g. Doltgres's int4 vs. numeric(10,2)) must go through
// ConvertToType, which knows how to convert between two ExtendedTypes, rather than the plain
// Convert method, which only accepts a value already shaped like the target's own zero value and
// would otherwise error (or silently pass the value through unconverted, at the Case.Eval call
// site) whenever the two ExtendedTypes aren't identical.
func TestTypeAwareConversionExtendedType(t *testing.T) {
	intLike := sql.FakeExtendedType{Name: "int_like", ZeroVal: int32(0)}
	numericLike := sql.FakeExtendedType{Name: "numeric_like", ZeroVal: float64(0)}

	result, inRange, err := TypeAwareConversion(sql.NewEmptyContext(), int32(5), intLike, numericLike)
	require.NoError(t, err)
	require.Equal(t, sql.InRange, inRange)
	require.Equal(t, float64(5), result)

	result, inRange, err = TypeAwareConversion(sql.NewEmptyContext(), float64(5), numericLike, intLike)
	require.NoError(t, err)
	require.Equal(t, sql.InRange, inRange)
	require.Equal(t, int32(5), result)

	// Identical extended types should be returned as-is rather than round-tripped through
	// ConvertToType.
	result, inRange, err = TypeAwareConversion(sql.NewEmptyContext(), int32(5), intLike, intLike)
	require.NoError(t, err)
	require.Equal(t, sql.InRange, inRange)
	require.Equal(t, int32(5), result)
}

// TestTypeAwareConversionBitToText is a regression test for
// https://github.com/dolthub/dolt/issues/12641: casting a BIT value to CHAR or
// BINARY must yield the value's bytes, matching MySQL, not the decimal text of
// the value. BIT values are stored as uint64, and without a BIT branch here the
// value fell through to the LongText / LongBlob conversion, which renders the
// decimal digits (e.g. uint64(0x4142) became "16706" instead of "AB").
func TestTypeAwareConversionBitToText(t *testing.T) {
	bit16 := MustCreateBitType(16)

	result, inRange, err := TypeAwareConversion(sql.NewEmptyContext(), uint64(0x4142), bit16, LongText)
	require.NoError(t, err)
	require.Equal(t, sql.InRange, inRange)
	require.Equal(t, "AB", result)

	result, inRange, err = TypeAwareConversion(sql.NewEmptyContext(), uint64(0x4142), bit16, LongBlob)
	require.NoError(t, err)
	require.Equal(t, sql.InRange, inRange)
	require.Equal(t, []byte{0x41, 0x42}, result)

	// A BIT(9) value occupies two bytes, big-endian.
	bit9 := MustCreateBitType(9)
	result, inRange, err = TypeAwareConversion(sql.NewEmptyContext(), uint64(0x100), bit9, LongText)
	require.NoError(t, err)
	require.Equal(t, sql.InRange, inRange)
	require.Equal(t, "\x01\x00", result)

	// Numeric targets are unaffected: a BIT still converts to its integer value.
	result, inRange, err = TypeAwareConversion(sql.NewEmptyContext(), uint64(0x4142), bit16, Int64)
	require.NoError(t, err)
	require.Equal(t, sql.InRange, inRange)
	require.Equal(t, int64(16706), result)
}

func TestFormatTemporalForJSON(t *testing.T) {
	d := time.Date(2020, 2, 29, 0, 0, 0, 0, time.UTC)
	dt := time.Date(2020, 2, 29, 12, 34, 56, 789000000, time.UTC)
	ts := Timespan(45296_000000)
	negTS := Timespan(-3723_456000)

	tests := []struct {
		name     string
		val      any
		origType sql.Type
		expected any
	}{
		{"nil", nil, Date, nil},
		{"date", d, Date, "2020-02-29"},
		{"datetime(0)", dt, Datetime, "2020-02-29 12:34:56.789000"},
		{"datetime(3)", dt, Datetime3, "2020-02-29 12:34:56.789000"},
		{"timestamp", dt, Timestamp, "2020-02-29 12:34:56.789000"},
		{"time(0)", ts, Time, "12:34:56.000000"},
		{"negative time(3)", negTS, MustCreateTimespanType(3), "-01:02:03.456000"},
		{"non-temporal passthrough", int64(42), Int64, int64(42)},
		{"mismatched runtime value passthrough", "2020-02-29", Date, "2020-02-29"},
	}

	for _, tc := range tests {
		t.Run(tc.name, func(t *testing.T) {
			res := FormatTemporalForJSON(tc.val, tc.origType)
			require.Equal(t, tc.expected, res)
		})
	}
}

func TestConvertToUserVar(t *testing.T) {
	ctx := sql.NewEmptyContext()
	strType := CreateLongText(ctx.GetCollation())
	d := time.Date(2020, 8, 1, 0, 0, 0, 0, time.UTC)
	dt := time.Date(2020, 8, 1, 12, 34, 56, 0, time.UTC)
	dtFrac := time.Date(2020, 8, 1, 12, 34, 56, 123000000, time.UTC)
	ts := Timespan(45296_000000)
	tsFrac := Timespan(45296_780000)

	tests := []struct {
		name         string
		val          any
		srcType      sql.Type
		fallbackType sql.Type
		expectedVal  any
		expectedType sql.Type
	}{
		{"date", d, Date, DatetimeMaxPrecision, "2020-08-01", strType},
		{"datetime(0)", dt, Datetime, DatetimeMaxPrecision, "2020-08-01 12:34:56", strType},
		{"datetime(3)", dtFrac, Datetime3, DatetimeMaxPrecision, "2020-08-01 12:34:56.123", strType},
		{"time.Time with non-temporal srcType whole sec", dt, LongText, DatetimeMaxPrecision, "2020-08-01 12:34:56", strType},
		{"time.Time with non-temporal srcType sub-sec", dtFrac, LongText, DatetimeMaxPrecision, "2020-08-01 12:34:56.123000", strType},
		{"time(0)", ts, Time, TimeMaxPrecision, "12:34:56", strType},
		{"time(2)", tsFrac, MustCreateTimespanType(2), TimeMaxPrecision, "12:34:56.78", strType},
		{"Timespan with non-temporal srcType whole sec", ts, LongText, TimeMaxPrecision, "12:34:56", strType},
		{"Timespan with non-temporal srcType sub-sec", tsFrac, LongText, TimeMaxPrecision, "12:34:56.780000", strType},
		{"non-temporal passthrough", int64(7), Int64, Int64, int64(7), Int64},
		{"nil passthrough", nil, Date, Null, nil, Null},
	}

	for _, tc := range tests {
		t.Run(tc.name, func(t *testing.T) {
			val, typ, err := ConvertToUserVar(ctx, tc.val, tc.srcType, tc.fallbackType)
			require.NoError(t, err)
			require.Equal(t, tc.expectedVal, val)
			require.Equal(t, tc.expectedType, typ)
		})
	}
}

func TestTypeAwareConversionTemporal(t *testing.T) {
	ctx := sql.NewEmptyContext()
	d := time.Date(2020, 2, 29, 0, 0, 0, 0, time.UTC)
	ts := Timespan(45296_000000)
	vc := MustCreateStringWithDefaults(sqltypes.VarChar, 30)
	en := MustCreateEnumType([]string{"2020-02-29", "12:34:56"}, sql.Collation_Default)
	st := MustCreateSetType([]string{"2020-02-29", "12:34:56"}, sql.Collation_Default)

	val, _, err := TypeAwareConversion(ctx, d, Date, vc)
	require.NoError(t, err)
	require.Equal(t, "2020-02-29", val)

	val, _, err = TypeAwareConversion(ctx, ts, Time, vc)
	require.NoError(t, err)
	require.Equal(t, "12:34:56", val)

	val, _, err = TypeAwareConversion(ctx, d, Date, en)
	require.NoError(t, err)
	require.Equal(t, uint16(1), val)

	val, _, err = TypeAwareConversion(ctx, ts, Time, st)
	require.NoError(t, err)
	require.Equal(t, uint64(2), val)

	// String fallback value with DATE origType falls through cleanly to convType.Convert.
	val, _, err = TypeAwareConversion(ctx, "2020-01-00", Date, vc)
	require.NoError(t, err)
	require.Equal(t, "2020-01-00", val)

	// Implicit conversion of a temporal value to JSON is rejected (only explicit CAST handles it).
	_, _, err = TypeAwareConversion(ctx, d, Date, JSON)
	require.Error(t, err)

	// TypeAwareConversionRound rounds temporal numeric values via RoundingNumberType.
	dtFrac := time.Date(2020, 2, 29, 12, 34, 56, 789000000, time.UTC)
	val, _, err = TypeAwareConversionRound(ctx, dtFrac, Datetime3, Int64)
	require.NoError(t, err)
	require.Equal(t, int64(20200229123457), val)
}
