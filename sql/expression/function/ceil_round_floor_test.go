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
	"math"
	"testing"

	"github.com/cockroachdb/apd/v3"
	"github.com/stretchr/testify/require"
	"gopkg.in/src-d/go-errors.v1"

	"github.com/dolthub/go-mysql-server/sql"
	"github.com/dolthub/go-mysql-server/sql/expression"
	"github.com/dolthub/go-mysql-server/sql/types"
)

// TestCeilAndFloorDoNotMutateDecimalInput verifies rounding expressions leave shared decimal values unchanged.
func TestCeilAndFloorDoNotMutateDecimalInput(t *testing.T) {
	ctx := sql.NewEmptyContext()
	decimalType := types.MustCreateDecimalType(10, 2)
	input := apd.New(1234, -2)
	row := sql.NewRow(input)
	field := expression.NewGetField(0, decimalType, "", false)

	ceilResult, err := NewCeil(ctx, field).Eval(ctx, row)
	require.NoError(t, err)
	require.Equal(t, int64(13), ceilResult)
	require.Equal(t, "12.34", input.String())

	floorResult, err := NewFloor(ctx, field).Eval(ctx, row)
	require.NoError(t, err)
	require.Equal(t, int64(12), floorResult)
	require.Equal(t, "12.34", input.String())
}

func TestCeil(t *testing.T) {
	testCases := []struct {
		name     string
		rowType  sql.Type
		row      sql.Row
		expected interface{}
		err      *errors.Kind
	}{
		{"float64 is nil", types.Float64, sql.NewRow(nil), nil, nil},
		{"float64 is ok", types.Float64, sql.NewRow(5.8), int64(6), nil},
		{"float32 is nil", types.Float32, sql.NewRow(nil), nil, nil},
		{"float32 is ok", types.Float32, sql.NewRow(float32(5.8)), int64(6), nil},
		{"int32 is nil", types.Int32, sql.NewRow(nil), nil, nil},
		{"int32 is ok", types.Int32, sql.NewRow(int32(6)), int64(6), nil},
		{"int64 is nil", types.Int64, sql.NewRow(nil), nil, nil},
		{"int64 is ok", types.Int64, sql.NewRow(int64(6)), int64(6), nil},
		{"blob is nil", types.Blob, sql.NewRow(nil), nil, nil},
		{"blob is ok", types.Blob, sql.NewRow([]byte{1, 2, 3}), 66051.0, nil},
		{"string int is ok", types.Text, sql.NewRow("1"), 1.0, nil},
		{"string float is ok", types.Text, sql.NewRow("1.2"), 2.0, nil},
		{"empty string is 0", types.Text, sql.NewRow(""), 0.0, nil},
		{"strings are truncated", types.Text, sql.NewRow("1.2abc"), 2.0, nil},
		{"completely invalid string is truncated to 0", types.Text, sql.NewRow("notavalue"), 0.0, nil},
		{"float notation is properly truncated", types.Text, sql.NewRow("1.234e2blah"), 124.0, nil},
	}

	for _, tt := range testCases {
		ctx := sql.NewEmptyContext()
		f := NewCeil(ctx, expression.NewGetField(0, tt.rowType, "", false))

		t.Run(tt.name, func(t *testing.T) {
			require := require.New(t)
			exprs := f.Children()
			require.True(len(exprs) > 0 && len(exprs) < 3)
			require.NotNil(exprs[0])

			result, err := f.Eval(sql.NewEmptyContext(), tt.row)
			if tt.err != nil {
				require.Error(err)
				require.True(tt.err.Is(err))
			} else {
				require.NoError(err)
				require.Equal(tt.expected, result)
			}

			// unsigned -> unsigned, signed -> signed, everything else -> double
			resType := f.Type(ctx)
			if types.IsUnsigned(tt.rowType) {
				require.True(resType.Equals(types.Uint64))
			} else if types.IsNumber(tt.rowType) {
				require.True(resType.Equals(types.Int64))
			} else {
				require.True(resType.Equals(types.Float64))
			}
			require.False(f.IsNullable(ctx))
		})
	}
}

func TestFloor(t *testing.T) {
	testCases := []struct {
		name     string
		rowType  sql.Type
		row      sql.Row
		expected interface{}
		err      *errors.Kind
	}{
		{"float64 is nil", types.Float64, sql.NewRow(nil), nil, nil},
		{"float64 is ok", types.Float64, sql.NewRow(5.8), int64(5), nil},
		{"float32 is nil", types.Float32, sql.NewRow(nil), nil, nil},
		{"float32 is ok", types.Float32, sql.NewRow(float32(5.8)), int64(5), nil},
		{"int32 is nil", types.Int32, sql.NewRow(nil), nil, nil},
		{"int32 is ok", types.Int32, sql.NewRow(int32(6)), int64(6), nil},
		{"int64 is nil", types.Int64, sql.NewRow(nil), nil, nil},
		{"int64 is ok", types.Int64, sql.NewRow(int64(6)), int64(6), nil},
		{"blob is nil", types.Blob, sql.NewRow(nil), nil, nil},
		{"blob is ok", types.Blob, sql.NewRow([]byte{1, 2, 3}), float64(66051), nil},
		{"string int is ok", types.Text, sql.NewRow("1"), float64(1), nil},
		{"string float is ok", types.Text, sql.NewRow("1.2"), float64(1), nil},
		{"empty string is 0", types.Text, sql.NewRow(""), 0.0, nil},
		{"strings are truncated", types.Text, sql.NewRow("1.2abc"), float64(1), nil},
		{"completely invalid string is truncated to 0", types.Text, sql.NewRow("notavalue"), 0.0, nil},
		{"float notation is properly truncated", types.Text, sql.NewRow("1.234e2blah"), 123.0, nil},
	}

	for _, tt := range testCases {
		ctx := sql.NewEmptyContext()
		f := NewFloor(ctx, expression.NewGetField(0, tt.rowType, "", false))

		t.Run(tt.name, func(t *testing.T) {
			require := require.New(t)
			exprs := f.Children()
			require.True(len(exprs) > 0 && len(exprs) < 3)
			require.NotNil(exprs[0])

			result, err := f.Eval(sql.NewEmptyContext(), tt.row)
			if tt.err != nil {
				require.Error(err)
				require.True(tt.err.Is(err))
			} else {
				require.NoError(err)
				require.Equal(tt.expected, result)
			}

			// signed -> signed, unsigned -> unsigned, everything else -> double
			resType := f.Type(ctx)
			if types.IsUnsigned(tt.rowType) {
				require.True(resType.Equals(types.Uint64))
			} else if types.IsNumber(tt.rowType) {
				require.True(resType.Equals(types.Int64))
			} else {
				require.True(resType.Equals(types.Float64))
			}
			require.False(f.IsNullable(ctx))
		})
	}
}

func TestRound(t *testing.T) {
	testCases := []struct {
		name  string
		xExpr sql.Expression
		dExpr sql.Expression
		exp   interface{}
		err   *errors.Kind
	}{
		{
			name:  "float64 is nil",
			xExpr: expression.NewLiteral(nil, types.Null),
			exp:   nil,
		},
		{
			name:  "float64 without d",
			xExpr: expression.NewLiteral(5.8, types.Float64),
			exp:   6.0,
		},
		{
			name:  "float64 with nil d",
			xExpr: expression.NewLiteral(5.855, types.Float64),
			dExpr: expression.NewLiteral(nil, types.Null),
			exp:   nil,
		},
		{
			name:  "float64 with d",
			xExpr: expression.NewLiteral(5.855, types.Float64),
			dExpr: expression.NewLiteral(2, types.Int32),
			exp:   5.86,
		},
		{
			name:  "float64 with negative d",
			xExpr: expression.NewLiteral(52.855, types.Float64),
			dExpr: expression.NewLiteral(-1, types.Int32),
			exp:   50.0,
		},
		{
			name:  "float64 with negative d",
			xExpr: expression.NewLiteral(52.855, types.Float64),
			dExpr: expression.NewLiteral(-2, types.Int32),
			exp:   100.0,
		},
		{
			name:  "float64 with large d",
			xExpr: expression.NewLiteral(1234567890.0987654321, types.Float64),
			dExpr: expression.NewLiteral(999_999_999, types.Int32),
			exp:   1234567890.0987654321,
		},
		{
			name:  "float64 with large negative d",
			xExpr: expression.NewLiteral(52.855, types.Float64),
			dExpr: expression.NewLiteral(-999_999_999, types.Int32),
			exp:   0.0,
		},
		{
			name:  "float64 with float d",
			xExpr: expression.NewLiteral(5.855, types.Float64),
			dExpr: expression.NewLiteral(2.123, types.Float64),
			exp:   5.86,
		},
		{
			name:  "float64 with float negative d",
			xExpr: expression.NewLiteral(52.855, types.Float64),
			dExpr: expression.NewLiteral(-1.0, types.Float64),
			exp:   50.0,
		},
		{
			name:  "float64 with blob d",
			xExpr: expression.NewLiteral(5.855, types.Float64),
			dExpr: expression.NewLiteral([]byte{'1', '2', '3'}, types.Blob),
			exp:   5.855,
		},

		{
			name:  "float32 without d",
			xExpr: expression.NewLiteral(5.8, types.Float32),
			exp:   6.0,
		},
		{
			name:  "float32 with d",
			xExpr: expression.NewLiteral(5.855, types.Float32),
			dExpr: expression.NewLiteral(2, types.Int32),
			exp:   5.86,
		},
		{
			name:  "float32 with negative d",
			xExpr: expression.NewLiteral(52.855, types.Float32),
			dExpr: expression.NewLiteral(-1, types.Int32),
			exp:   50.0,
		},
		{
			name:  "float32 with float d",
			xExpr: expression.NewLiteral(5.855, types.Float32),
			dExpr: expression.NewLiteral(2.123, types.Float64),
			exp:   5.86,
		},
		{
			name:  "float32 with float negative d",
			xExpr: expression.NewLiteral(52.855, types.Float32),
			dExpr: expression.NewLiteral(-1.0, types.Float32),
			exp:   50.0,
		},
		{
			name:  "float32 with blob d",
			xExpr: expression.NewLiteral(5.855, types.Float32),
			dExpr: expression.NewLiteral([]byte{'1', '2', '3'}, types.Blob),
			exp:   5.855,
		},

		{
			name:  "int64 without d",
			xExpr: expression.NewLiteral(5, types.Int64),
			exp:   int64(5),
		},
		{
			name:  "int64 with d",
			xExpr: expression.NewLiteral(5, types.Int64),
			dExpr: expression.NewLiteral(2, types.Int32),
			exp:   int64(5),
		},
		{
			name:  "int64 with negative d",
			xExpr: expression.NewLiteral(52, types.Int64),
			dExpr: expression.NewLiteral(-1, types.Int32),
			exp:   int64(50),
		},
		{
			name:  "int64 with float d",
			xExpr: expression.NewLiteral(5, types.Int64),
			dExpr: expression.NewLiteral(2.123, types.Float64),
			exp:   int64(5),
		},
		{
			name:  "int64 with float negative d",
			xExpr: expression.NewLiteral(52, types.Int64),
			dExpr: expression.NewLiteral(-1.0, types.Float32),
			exp:   int64(50),
		},
		{
			name:  "int64 with blob d",
			xExpr: expression.NewLiteral(5, types.Int64),
			dExpr: expression.NewLiteral([]byte{'1', '2', '3'}, types.Blob),
			exp:   int64(5),
		},

		{
			name:  "int32 without d",
			xExpr: expression.NewLiteral(5, types.Int32),
			exp:   int64(5),
		},
		{
			name:  "int32 with d",
			xExpr: expression.NewLiteral(5, types.Int32),
			dExpr: expression.NewLiteral(2, types.Int32),
			exp:   int64(5),
		},
		{
			name:  "int32 with negative d",
			xExpr: expression.NewLiteral(52, types.Int32),
			dExpr: expression.NewLiteral(-1, types.Int32),
			exp:   int64(50),
		},
		{
			name:  "int32 with float d",
			xExpr: expression.NewLiteral(5, types.Int32),
			dExpr: expression.NewLiteral(2.123, types.Float64),
			exp:   int64(5),
		},
		{
			name:  "int32 with float negative d",
			xExpr: expression.NewLiteral(52, types.Int32),
			dExpr: expression.NewLiteral(-1.0, types.Float32),
			exp:   int64(50),
		},
		{
			name:  "int32 with blob d",
			xExpr: expression.NewLiteral(5, types.Int32),
			dExpr: expression.NewLiteral([]byte{'1', '2', '3'}, types.Blob),
			exp:   int64(5),
		},

		{
			name:  "int16 without d",
			xExpr: expression.NewLiteral(5, types.Int16),
			exp:   int64(5),
		},
		{
			name:  "int16 with d",
			xExpr: expression.NewLiteral(5, types.Int16),
			dExpr: expression.NewLiteral(2, types.Int32),
			exp:   int64(5),
		},
		{
			name:  "int16 with negative d",
			xExpr: expression.NewLiteral(52, types.Int16),
			dExpr: expression.NewLiteral(-1, types.Int32),
			exp:   int64(50),
		},
		{
			name:  "int16 with float d",
			xExpr: expression.NewLiteral(5, types.Int16),
			dExpr: expression.NewLiteral(2.123, types.Float64),
			exp:   int64(5),
		},
		{
			name:  "int16 with float negative d",
			xExpr: expression.NewLiteral(52, types.Int16),
			dExpr: expression.NewLiteral(-1.0, types.Float32),
			exp:   int64(50),
		},
		{
			name:  "int16 with blob d",
			xExpr: expression.NewLiteral(5, types.Int16),
			dExpr: expression.NewLiteral([]byte{'1', '2', '3'}, types.Blob),
			exp:   int64(5),
		},

		{
			name:  "int8 without d",
			xExpr: expression.NewLiteral(5, types.Int16),
			exp:   int64(5),
		},
		{
			name:  "int8 with d",
			xExpr: expression.NewLiteral(5, types.Int8),
			dExpr: expression.NewLiteral(2, types.Int32),
			exp:   int64(5),
		},
		{
			name:  "int8 with negative d",
			xExpr: expression.NewLiteral(52, types.Int8),
			dExpr: expression.NewLiteral(-1, types.Int32),
			exp:   int64(50),
		},
		{
			name:  "int8 with float d",
			xExpr: expression.NewLiteral(5, types.Int8),
			dExpr: expression.NewLiteral(2.123, types.Float64),
			exp:   int64(5),
		},
		{
			name:  "int8 with float negative d",
			xExpr: expression.NewLiteral(52, types.Int8),
			dExpr: expression.NewLiteral(-1.0, types.Float32),
			exp:   int64(50),
		},
		{
			name:  "int8 with blob d",
			xExpr: expression.NewLiteral(5, types.Int8),
			dExpr: expression.NewLiteral([]byte{'1', '2', '3'}, types.Blob),
			exp:   int64(5),
		},

		{
			name:  "uint64 without d",
			xExpr: expression.NewLiteral(5, types.Uint64),
			exp:   uint64(5),
		},
		{
			name:  "uint64 with d",
			xExpr: expression.NewLiteral(5, types.Uint64),
			dExpr: expression.NewLiteral(2, types.Int32),
			exp:   uint64(5),
		},
		{
			name:  "uint64 with negative d",
			xExpr: expression.NewLiteral(52, types.Uint64),
			dExpr: expression.NewLiteral(-1, types.Int32),
			exp:   uint64(50),
		},
		{
			name:  "uint64 with float d",
			xExpr: expression.NewLiteral(5, types.Uint64),
			dExpr: expression.NewLiteral(2.123, types.Float64),
			exp:   uint64(5),
		},
		{
			name:  "uint64 with float negative d",
			xExpr: expression.NewLiteral(52, types.Uint64),
			dExpr: expression.NewLiteral(-1.0, types.Float32),
			exp:   uint64(50),
		},
		{
			name:  "uint64 with blob d",
			xExpr: expression.NewLiteral(5, types.Uint64),
			dExpr: expression.NewLiteral([]byte{'1', '2', '3'}, types.Blob),
			exp:   uint64(5),
		},

		{
			name:  "uint32 without d",
			xExpr: expression.NewLiteral(5, types.Uint32),
			exp:   uint64(5),
		},
		{
			name:  "uint32 with d",
			xExpr: expression.NewLiteral(5, types.Uint32),
			dExpr: expression.NewLiteral(2, types.Int32),
			exp:   uint64(5),
		},
		{
			name:  "uint32 with negative d",
			xExpr: expression.NewLiteral(52, types.Uint32),
			dExpr: expression.NewLiteral(-1, types.Int32),
			exp:   uint64(50),
		},
		{
			name:  "uint32 with float d",
			xExpr: expression.NewLiteral(5, types.Uint32),
			dExpr: expression.NewLiteral(2.123, types.Float64),
			exp:   uint64(5),
		},
		{
			name:  "uint32 with float negative d",
			xExpr: expression.NewLiteral(52, types.Uint32),
			dExpr: expression.NewLiteral(-1.0, types.Float32),
			exp:   uint64(50),
		},
		{
			name:  "uint32 with blob d",
			xExpr: expression.NewLiteral(5, types.Uint32),
			dExpr: expression.NewLiteral([]byte{'1', '2', '3'}, types.Blob),
			exp:   uint64(5),
		},

		{
			name:  "uint16 without d",
			xExpr: expression.NewLiteral(5, types.Uint16),
			exp:   uint64(5),
		},
		{
			name:  "uint16 with d",
			xExpr: expression.NewLiteral(5, types.Uint16),
			dExpr: expression.NewLiteral(2, types.Int32),
			exp:   uint64(5),
		},
		{
			name:  "uint16 with negative d",
			xExpr: expression.NewLiteral(52, types.Uint16),
			dExpr: expression.NewLiteral(-1, types.Int32),
			exp:   uint64(50),
		},
		{
			name:  "uint16 with float d",
			xExpr: expression.NewLiteral(5, types.Uint16),
			dExpr: expression.NewLiteral(2.123, types.Float64),
			exp:   uint64(5),
		},
		{
			name:  "uint16 with float negative d",
			xExpr: expression.NewLiteral(52, types.Uint16),
			dExpr: expression.NewLiteral(-1.0, types.Float32),
			exp:   uint64(50),
		},
		{
			name:  "uint16 with blob d",
			xExpr: expression.NewLiteral(5, types.Uint16),
			dExpr: expression.NewLiteral([]byte{'1', '2', '3'}, types.Blob),
			exp:   uint64(5),
		},

		{
			name:  "int8 without d",
			xExpr: expression.NewLiteral(5, types.Uint8),
			exp:   uint64(5),
		},
		{
			name:  "int8 with d",
			xExpr: expression.NewLiteral(5, types.Uint8),
			dExpr: expression.NewLiteral(2, types.Int32),
			exp:   uint64(5),
		},
		{
			name:  "int8 with negative d",
			xExpr: expression.NewLiteral(52, types.Uint8),
			dExpr: expression.NewLiteral(-1, types.Int32),
			exp:   uint64(50),
		},
		{
			name:  "int8 with float d",
			xExpr: expression.NewLiteral(5, types.Uint8),
			dExpr: expression.NewLiteral(2.123, types.Float64),
			exp:   uint64(5),
		},
		{
			name:  "int8 with float negative d",
			xExpr: expression.NewLiteral(52, types.Uint8),
			dExpr: expression.NewLiteral(-1.0, types.Float32),
			exp:   uint64(50),
		},
		{
			name:  "int8 with blob d",
			xExpr: expression.NewLiteral(5, types.Uint8),
			dExpr: expression.NewLiteral([]byte{'1', '2', '3'}, types.Blob),
			exp:   uint64(5),
		},

		{
			name:  "empty text int",
			xExpr: expression.NewLiteral("", types.Text),
			exp:   0.0,
		},
		{
			name:  "text int without d",
			xExpr: expression.NewLiteral("5", types.Text),
			exp:   5.0,
		},
		{
			name:  "text int with d",
			xExpr: expression.NewLiteral("5", types.Text),
			dExpr: expression.NewLiteral(2, types.Int32),
			exp:   5.0,
		},
		{
			name:  "text int with negative d",
			xExpr: expression.NewLiteral("52", types.Text),
			dExpr: expression.NewLiteral(-1, types.Int32),
			exp:   50.0,
		},
		{
			name:  "text int with float d",
			xExpr: expression.NewLiteral("5", types.Text),
			dExpr: expression.NewLiteral(2.123, types.Float64),
			exp:   5.0,
		},
		{
			name:  "text int with float negative d",
			xExpr: expression.NewLiteral("52", types.Text),
			dExpr: expression.NewLiteral(-1.0, types.Float32),
			exp:   50.0,
		},
		{
			name:  "text int with blob d",
			xExpr: expression.NewLiteral("5", types.Text),
			dExpr: expression.NewLiteral([]byte{'1', '2', '3'}, types.Blob),
			exp:   5.0,
		},

		{
			name:  "text float without d",
			xExpr: expression.NewLiteral("5.8", types.Text),
			exp:   6.0,
		},
		{
			name:  "text float with d",
			xExpr: expression.NewLiteral("5.855", types.Text),
			dExpr: expression.NewLiteral(2, types.Int32),
			exp:   5.86,
		},
		{
			name:  "text float with negative d",
			xExpr: expression.NewLiteral("52.855", types.Text),
			dExpr: expression.NewLiteral(-1, types.Int32),
			exp:   50.0,
		},
		{
			name:  "text float with float d",
			xExpr: expression.NewLiteral("5.855", types.Text),
			dExpr: expression.NewLiteral(2.123, types.Float64),
			exp:   5.86,
		},
		{
			name:  "text float with float negative d",
			xExpr: expression.NewLiteral("52.855", types.Text),
			dExpr: expression.NewLiteral(-1.0, types.Float32),
			exp:   50.0,
		},
		{
			name:  "text float with blob d",
			xExpr: expression.NewLiteral(5, types.Text),
			dExpr: expression.NewLiteral([]byte{'1', '2', '3'}, types.Blob),
			exp:   5.0,
		},

		{
			name:  "blob is nil",
			xExpr: expression.NewLiteral(nil, types.Blob),
			dExpr: expression.NewLiteral(nil, types.Int32),
			exp:   nil,
		},
		{
			name:  "blob is ok",
			xExpr: expression.NewLiteral([]byte{'1', '2', '3'}, types.Blob),
			exp:   123.0,
		},

		{
			name:  "invalid text float is just 0.0",
			xExpr: expression.NewLiteral("notafloat", types.Text),
			dExpr: expression.NewLiteral("stillnotafloat", types.Text),
			exp:   0.0,
		},
		{
			name:  "invalid text float with d is just 0.0",
			xExpr: expression.NewLiteral("notafloat", types.Text),
			exp:   0.0,
		},
		{
			name:  "text float truncates rounds down",
			xExpr: expression.NewLiteral("123.456abc", types.Text),
			exp:   123.0,
		},
		{
			name:  "text float truncates rounds up",
			xExpr: expression.NewLiteral("123.999abc", types.Text),
			exp:   124.0,
		},
		{
			name:  "text float with d truncates",
			xExpr: expression.NewLiteral("123.456abc", types.Text),
			dExpr: expression.NewLiteral("1abc", types.Text),
			exp:   123.5,
		},
		{
			name:  "text float signed notation truncates",
			xExpr: expression.NewLiteral("+1.23456e2abcefg", types.Text),
			exp:   123.0,
		},
		{
			name:  "text float signed notation with d",
			xExpr: expression.NewLiteral("+1.23456e2abcde", types.Text),
			dExpr: expression.NewLiteral("0.2e1abcde", types.Text),
			exp:   123.0,
		},
	}

	for _, tt := range testCases {
		ctx := sql.NewEmptyContext()
		t.Run(tt.name, func(t *testing.T) {
			f, err := NewRound(ctx, tt.xExpr, tt.dExpr)
			require.NoError(t, err)

			res, err := f.Eval(sql.NewEmptyContext(), nil)
			if tt.err != nil {
				require.Error(t, err)
				require.True(t, tt.err.Is(err))
				return
			}
			require.NoError(t, err)
			require.Equal(t, tt.exp, res)
		})
	}
}

func TestNumericFunctionsAboveBigintMax(t *testing.T) {
	ctx := sql.NewEmptyContext()

	unsigned := expression.NewLiteral(uint64(math.MaxUint64), types.Uint64)
	round, err := NewRound(ctx, unsigned)
	require.NoError(t, err)
	for _, f := range []sql.Expression{
		round,
		NewTruncate(ctx, unsigned, expression.NewLiteral(int32(0), types.Int32)),
		NewCeil(ctx, unsigned),
		NewFloor(ctx, unsigned),
	} {
		require.Equal(t, types.Uint64, f.Type(ctx), f.String())
		res, err := f.Eval(ctx, nil)
		require.NoError(t, err)
		require.Equal(t, uint64(math.MaxUint64), res, f.String())
	}

	dec, _, err := apd.NewFromString("99999999999999999999.99")
	require.NoError(t, err)
	column := func(precision uint8) sql.Expression {
		dt, err := types.CreateColumnDecimalType(precision, 2)
		require.NoError(t, err)
		return expression.NewGetField(0, dt, "d", false)
	}
	field := column(30)
	for _, tt := range []struct {
		f   sql.Expression
		exp string
	}{
		{NewCeil(ctx, field), "100000000000000000000"},
		{NewFloor(ctx, field), "99999999999999999999"},
	} {
		require.Equal(t, types.MustCreateDecimalType(29, 0), tt.f.Type(ctx))
		res, err := tt.f.Eval(ctx, sql.NewRow(dec))
		require.NoError(t, err)
		require.Equal(t, tt.exp, res.(*apd.Decimal).String())
	}

	for precision, exp := range map[uint8]sql.Type{
		19: types.Int64,
		20: types.MustCreateDecimalType(19, 0),
	} {
		f := NewCeil(ctx, column(precision))
		require.Equal(t, exp, f.Type(ctx))
	}

	negative, _, err := apd.NewFromString("-0.50")
	require.NoError(t, err)
	res, err := NewCeil(ctx, field).Eval(ctx, sql.NewRow(negative))
	require.NoError(t, err)
	require.Equal(t, "0", res.(*apd.Decimal).String())
}
