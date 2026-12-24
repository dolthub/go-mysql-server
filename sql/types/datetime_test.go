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
	"math"
	"reflect"
	"testing"
	"time"

	"github.com/cockroachdb/apd/v3"
	sqltypes "github.com/dolthub/vitess/go/sqltypes"
	"github.com/dolthub/vitess/go/vt/proto/query"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"github.com/dolthub/go-mysql-server/sql"
)

func TestDatetimeCompare(t *testing.T) {
	ctx := sql.NewEmptyContext()
	tests := []struct {
		typ         sql.Type
		val1        interface{}
		val2        interface{}
		expectedCmp int
	}{
		{Date, nil, 0, 1},
		{Datetime, 0, nil, -1},
		{Timestamp, nil, nil, 0},

		{Date, time.Date(2012, 12, 12, 12, 12, 12, 12, time.UTC),
			time.Date(2012, 12, 12, 12, 24, 24, 24, time.UTC), 0},
		{Date, time.Date(2012, 12, 12, 12, 12, 12, 12, time.UTC),
			"2010-06-03", 1},
		{Date, "2010-06-03 06:03:11",
			time.Date(2012, 12, 12, 12, 12, 12, 12, time.UTC), -1},
		{Datetime, time.Date(2012, 12, 12, 12, 12, 12, 12, time.UTC),
			time.Date(2012, 12, 12, 12, 24, 24, 24, time.UTC), -1},
		{Datetime, time.Date(2012, 12, 12, 12, 12, 12, 12, time.UTC),
			"2010-06-03", 1},
		{Datetime, "2010-06-03 06:03:11",
			time.Date(2010, 6, 3, 6, 3, 11, 0, time.UTC), 0},
		{Datetime, "2010-06-03 06:03:11", "2010-06-03 06:03:11", 0},
		{DatetimeMaxPrecision, "2010-06-03 06:03:11.123456", "2010-06-03 06:03:11", 1},
		{DatetimeMaxPrecision, "2010-06-03 06:03:11", "2010-06-03 06:03:11.123456", -1},
		{DatetimeMaxPrecision, "2010-06-03 06:03:11.123456111", "2010-06-03 06:03:11.123456333", 0},
		{Datetime3, "2010-06-03 06:03:11.123", "2010-06-03 06:03:11", 1},
		{Datetime3, "2010-06-03 06:03:11", "2010-06-03 06:03:11.123", -1},
		{Datetime3, "2010-06-03 06:03:11.123456", "2010-06-03 06:03:11.123789", -1},
		{Timestamp, time.Date(2012, 12, 12, 12, 12, 12, 12, time.UTC),
			time.Date(2012, 12, 12, 12, 24, 24, 24, time.UTC), -1},
		{Timestamp, time.Date(2012, 12, 12, 12, 12, 12, 12, time.UTC),
			"2010-06-03", 1},
		{Timestamp, "2010-06-03 06:03:11",
			time.Date(2010, 6, 3, 6, 3, 11, 0, time.UTC), 0},
	}

	for _, test := range tests {
		t.Run(fmt.Sprintf("%v %v", test.val1, test.val2), func(t *testing.T) {
			cmp, err := test.typ.Compare(ctx, test.val1, test.val2)
			require.NoError(t, err)
			assert.Equal(t, test.expectedCmp, cmp)
		})
	}
}

func TestDatetimeCreate(t *testing.T) {
	tests := []struct {
		baseType     query.Type
		expectedType datetimeType
		expectedErr  bool
	}{
		{baseType: sqltypes.Date, expectedType: datetimeType{baseType: sqltypes.Date}},
		{baseType: sqltypes.Datetime, expectedType: datetimeType{baseType: sqltypes.Datetime}},
		{baseType: sqltypes.Timestamp, expectedType: datetimeType{baseType: sqltypes.Timestamp}},
	}

	for _, test := range tests {
		t.Run(fmt.Sprintf("%v", test.baseType), func(t *testing.T) {
			typ, err := CreateDatetimeType(test.baseType, 0)
			if test.expectedErr {
				assert.Error(t, err)
			} else {
				require.NoError(t, err)
				assert.Equal(t, test.expectedType, typ)
			}
		})
	}
}

func TestDatetimeCreateInvalidBaseTypes(t *testing.T) {
	tests := []struct {
		baseType     query.Type
		expectedType datetimeType
		expectedErr  bool
	}{
		{sqltypes.Binary, datetimeType{}, true},
		{sqltypes.Bit, datetimeType{}, true},
		{sqltypes.Blob, datetimeType{}, true},
		{sqltypes.Char, datetimeType{}, true},
		{sqltypes.Decimal, datetimeType{}, true},
		{sqltypes.Enum, datetimeType{}, true},
		{sqltypes.Expression, datetimeType{}, true},
		{sqltypes.Float32, datetimeType{}, true},
		{sqltypes.Float64, datetimeType{}, true},
		{sqltypes.Geometry, datetimeType{}, true},
		{sqltypes.Int16, datetimeType{}, true},
		{sqltypes.Int24, datetimeType{}, true},
		{sqltypes.Int32, datetimeType{}, true},
		{sqltypes.Int64, datetimeType{}, true},
		{sqltypes.Int8, datetimeType{}, true},
		{sqltypes.Null, datetimeType{}, true},
		{sqltypes.Set, datetimeType{}, true},
		{sqltypes.Text, datetimeType{}, true},
		{sqltypes.Time, datetimeType{}, true},
		{sqltypes.TypeJSON, datetimeType{}, true},
		{sqltypes.Uint16, datetimeType{}, true},
		{sqltypes.Uint24, datetimeType{}, true},
		{sqltypes.Uint32, datetimeType{}, true},
		{sqltypes.Uint64, datetimeType{}, true},
		{sqltypes.Uint8, datetimeType{}, true},
		{sqltypes.VarBinary, datetimeType{}, true},
		{sqltypes.VarChar, datetimeType{}, true},
		{sqltypes.Year, datetimeType{}, true},
	}

	for _, test := range tests {
		t.Run(fmt.Sprintf("%v", test.baseType), func(t *testing.T) {
			typ, err := CreateDatetimeType(test.baseType, 0)
			if test.expectedErr {
				assert.Error(t, err)
			} else {
				require.NoError(t, err)
				assert.Equal(t, test.expectedType, typ)
			}
		})
	}
}

func TestDatetimeConvert(t *testing.T) {
	ctx := sql.NewEmptyContext()
	type testcase struct {
		typ         sql.Type
		val         any
		expectedVal any
		expectedErr bool
	}
	tests := []testcase{
		{Date, nil, nil, false},
		{Date, time.Date(2012, 12, 12, 12, 12, 12, 12, time.UTC), time.Date(2012, 12, 12, 0, 0, 0, 0, time.UTC), false},
		{Date, "2010-06-03", time.Date(2010, 6, 3, 0, 0, 0, 0, time.UTC), false},
		{Date, "2010-6-3", time.Date(2010, 6, 3, 0, 0, 0, 0, time.UTC), false},
		{Date, "2010-6-03", time.Date(2010, 6, 3, 0, 0, 0, 0, time.UTC), false},
		{Date, "2010-06-3", time.Date(2010, 6, 3, 0, 0, 0, 0, time.UTC), false},
		{Date, "2010-06-03 12:12:12", time.Date(2010, 6, 3, 0, 0, 0, 0, time.UTC), false},
		{Date, "2010-06-03 12:12:12.000012", time.Date(2010, 6, 3, 0, 0, 0, 0, time.UTC), false},
		{Date, "2010-06-03T12:12:12Z", time.Date(2010, 6, 3, 0, 0, 0, 0, time.UTC), false},
		{Date, "2010-06-03T12:12:12.000012Z", time.Date(2010, 6, 3, 0, 0, 0, 0, time.UTC), false},
		{Date, "20100603", time.Date(2010, 6, 3, 0, 0, 0, 0, time.UTC), false},
		{Date, "20100603121212", time.Date(2010, 6, 3, 0, 0, 0, 0, time.UTC), false},
		{Date, " 2010-06-03", time.Date(2010, 6, 3, 0, 0, 0, 0, time.UTC), true},
		{Date, "2010-06-03 ", time.Date(2010, 6, 3, 0, 0, 0, 0, time.UTC), true},
		{Date, " 2010-06-03 ", time.Date(2010, 6, 3, 0, 0, 0, 0, time.UTC), true},
		{Date, "\t2010-06-03\n", time.Date(2010, 6, 3, 0, 0, 0, 0, time.UTC), true},

		{DatetimeMaxPrecision, nil, nil, false},
		{DatetimeMaxPrecision, time.Date(2012, 12, 12, 12, 12, 12, 12, time.UTC),
			time.Date(2012, 12, 12, 12, 12, 12, 0, time.UTC), false},
		{DatetimeMaxPrecision, time.Date(2012, 12, 12, 12, 12, 12, 12345, time.UTC),
			time.Date(2012, 12, 12, 12, 12, 12, 12000, time.UTC), false},
		{DatetimeMaxPrecision, "2010-06-03", time.Date(2010, 6, 3, 0, 0, 0, 0, time.UTC), false},
		{DatetimeMaxPrecision, "2010-6-3", time.Date(2010, 6, 3, 0, 0, 0, 0, time.UTC), false},
		{DatetimeMaxPrecision, "2010-06-3", time.Date(2010, 6, 3, 0, 0, 0, 0, time.UTC), false},
		{DatetimeMaxPrecision, "2010-6-03", time.Date(2010, 6, 3, 0, 0, 0, 0, time.UTC), false},
		{DatetimeMaxPrecision, "2010-06-03 12:12:12", time.Date(2010, 6, 3, 12, 12, 12, 0, time.UTC), false},
		{DatetimeMaxPrecision, "2010-06-03 12:12:12.000012", time.Date(2010, 6, 3, 12, 12, 12, 12000, time.UTC), false},
		{DatetimeMaxPrecision, "20100603", time.Date(2010, 6, 3, 0, 0, 0, 0, time.UTC), false},
		{DatetimeMaxPrecision, "20100603121212", time.Date(2010, 6, 3, 12, 12, 12, 0, time.UTC), false},
		{DatetimeMaxPrecision, " 2010-06-03 12:12:12.000012 ", time.Date(2010, 6, 3, 12, 12, 12, 12000, time.UTC), false},
		{DatetimeMaxPrecision, "2010-06-03T12:12:12Z", time.Date(2010, 6, 3, 12, 12, 12, 0, time.UTC), false},
		{DatetimeMaxPrecision, "2010-06-03T12:12:12.000012Z", time.Date(2010, 6, 3, 12, 12, 12, 12000, time.UTC), false},
		{DatetimeMaxPrecision, "2010-6-3 12:12:12", time.Date(2010, 6, 3, 12, 12, 12, 0, time.UTC), false},
		{DatetimeMaxPrecision, "2010-6-13 12:12:12", time.Date(2010, 6, 13, 12, 12, 12, 0, time.UTC), false},
		{DatetimeMaxPrecision, "2010-10-3 12:12:12", time.Date(2010, 10, 3, 12, 12, 12, 0, time.UTC), false},
		{DatetimeMaxPrecision, "2010-10-3 12:12:2", time.Date(2010, 10, 3, 12, 12, 2, 0, time.UTC), false},
		{DatetimeMaxPrecision, "2010-10-3 12:2:2", time.Date(2010, 10, 3, 12, 2, 2, 0, time.UTC), false},
		{DatetimeMaxPrecision, "2010-06-03 12:3", time.Date(2010, 6, 3, 12, 3, 0, 0, time.UTC), false},
		{DatetimeMaxPrecision, "2010-06-03 12:34", time.Date(2010, 6, 3, 12, 34, 0, 0, time.UTC), false},
		{DatetimeMaxPrecision, "2010-06-03 12:34:", time.Date(2010, 6, 3, 12, 34, 0, 0, time.UTC), false},
		{DatetimeMaxPrecision, "2010-06-03 12:34:.", time.Date(2010, 6, 3, 12, 34, 0, 0, time.UTC), false},
		{DatetimeMaxPrecision, "2010-06-03 12:34:5", time.Date(2010, 6, 3, 12, 34, 5, 0, time.UTC), false},
		{DatetimeMaxPrecision, "2010-06-03 12:34:56", time.Date(2010, 6, 3, 12, 34, 56, 0, time.UTC), false},
		{DatetimeMaxPrecision, "2010-06-03 12:34:56.", time.Date(2010, 6, 3, 12, 34, 56, 0, time.UTC), false},
		{DatetimeMaxPrecision, "2010-06-03 12:34:56.7", time.Date(2010, 6, 3, 12, 34, 56, 700000000, time.UTC), false},
		{DatetimeMaxPrecision, "2010-06-03 12:34:56.78", time.Date(2010, 6, 3, 12, 34, 56, 780000000, time.UTC), false},
		{DatetimeMaxPrecision, "2010-06-03 12:34:56.789", time.Date(2010, 6, 3, 12, 34, 56, 789000000, time.UTC), false},

		{Datetime3, nil, nil, false},
		{Datetime3, time.Date(2012, 12, 12, 12, 12, 12, 12345678, time.UTC),
			time.Date(2012, 12, 12, 12, 12, 12, 12000000, time.UTC), false},
		{Datetime3, time.Date(2012, 12, 12, 12, 12, 12, 12345678, time.UTC),
			time.Date(2012, 12, 12, 12, 12, 12, 12000000, time.UTC), false},
		{Datetime3, "2010-06-03 12:12:12.123456", time.Date(2010, 6, 3, 12, 12, 12, 123000000, time.UTC), false},
		{Datetime3, "2010-06-03T12:12:12.123456Z", time.Date(2010, 6, 3, 12, 12, 12, 123000000, time.UTC), false},
		{Datetime3, "2010-06-03 12:34:56.7", time.Date(2010, 6, 3, 12, 34, 56, 700000000, time.UTC), false},
		{Datetime3, "2010-06-03 12:34:56.78", time.Date(2010, 6, 3, 12, 34, 56, 780000000, time.UTC), false},
		{Datetime3, "2010-06-03 12:34:56.789", time.Date(2010, 6, 3, 12, 34, 56, 789000000, time.UTC), false},

		{Datetime, nil, nil, false},
		{Datetime, time.Date(2012, 12, 12, 12, 12, 12, 12345678, time.UTC),
			time.Date(2012, 12, 12, 12, 12, 12, 0, time.UTC), false},
		{Datetime, time.Date(2012, 12, 12, 12, 12, 12, 12345678, time.UTC),
			time.Date(2012, 12, 12, 12, 12, 12, 0, time.UTC), false},
		{Datetime, "2010-06-03 12:12:12.123456", time.Date(2010, 6, 3, 12, 12, 12, 0, time.UTC), false},
		{Datetime, "2010-06-03T12:12:12.123456Z", time.Date(2010, 6, 3, 12, 12, 12, 0, time.UTC), false},
		{Datetime, "2010-06-03 12:34:56.7", time.Date(2010, 6, 3, 12, 34, 57, 0, time.UTC), false},
		{Datetime, "2010-06-03 12:34:56.78", time.Date(2010, 6, 3, 12, 34, 57, 0, time.UTC), false},
		{Datetime, "2010-06-03 12:34:56.789", time.Date(2010, 6, 3, 12, 34, 57, 0, time.UTC), false},

		{TimestampMaxPrecision, nil, nil, false},
		{TimestampMaxPrecision, time.Date(2012, 12, 12, 12, 12, 12, 12, time.UTC),
			time.Date(2012, 12, 12, 12, 12, 12, 0, time.UTC), false},
		{TimestampMaxPrecision, time.Date(2012, 12, 12, 12, 12, 12, 12345, time.UTC),
			time.Date(2012, 12, 12, 12, 12, 12, 12000, time.UTC), false},
		{TimestampMaxPrecision, "2010-06-03", time.Date(2010, 6, 3, 0, 0, 0, 0, time.UTC), false},
		{TimestampMaxPrecision, "2010-6-3", time.Date(2010, 6, 3, 0, 0, 0, 0, time.UTC), false},
		{TimestampMaxPrecision, "2010-6-03", time.Date(2010, 6, 3, 0, 0, 0, 0, time.UTC), false},
		{TimestampMaxPrecision, "2010-06-3", time.Date(2010, 6, 3, 0, 0, 0, 0, time.UTC), false},
		{TimestampMaxPrecision, "2010-06-03 12:12:12", time.Date(2010, 6, 3, 12, 12, 12, 0, time.UTC), false},
		{TimestampMaxPrecision, "2010-06-03 12:12:12.000012", time.Date(2010, 6, 3, 12, 12, 12, 12000, time.UTC), false},
		{TimestampMaxPrecision, "2010-06-03T12:12:12Z", time.Date(2010, 6, 3, 12, 12, 12, 0, time.UTC), false},
		{TimestampMaxPrecision, "2010-06-03T12:12:12.000012Z", time.Date(2010, 6, 3, 12, 12, 12, 12000, time.UTC), false},
		{TimestampMaxPrecision, "20100603", time.Date(2010, 6, 3, 0, 0, 0, 0, time.UTC), false},
		{TimestampMaxPrecision, "20100603121212", time.Date(2010, 6, 3, 12, 12, 12, 0, time.UTC), false},
		{TimestampMaxPrecision, time.Date(2012, 12, 12, 12, 12, 12, 12345, time.UTC).UTC().String(), time.Date(2012, 12, 12, 12, 12, 12, 12000, time.UTC), false},

		{MustCreateDatetimeType(sqltypes.Timestamp, 3), nil, nil, false},
		{MustCreateDatetimeType(sqltypes.Timestamp, 3), time.Date(2012, 12, 12, 12, 12, 12, 12345678, time.UTC),
			time.Date(2012, 12, 12, 12, 12, 12, 12000000, time.UTC), false},
		{MustCreateDatetimeType(sqltypes.Timestamp, 3), time.Date(2012, 12, 12, 12, 12, 12, 12345678, time.UTC),
			time.Date(2012, 12, 12, 12, 12, 12, 12000000, time.UTC), false},
		{MustCreateDatetimeType(sqltypes.Timestamp, 3), "2010-06-03 12:12:12.123456", time.Date(2010, 6, 3, 12, 12, 12, 123000000, time.UTC), false},
		{MustCreateDatetimeType(sqltypes.Timestamp, 3), "2010-06-03T12:12:12.123456Z", time.Date(2010, 6, 3, 12, 12, 12, 123000000, time.UTC), false},
		{MustCreateDatetimeType(sqltypes.Timestamp, 3), "2010-06-03 12:34:56.7", time.Date(2010, 6, 3, 12, 34, 56, 700000000, time.UTC), false},
		{MustCreateDatetimeType(sqltypes.Timestamp, 3), "2010-06-03 12:34:56.78", time.Date(2010, 6, 3, 12, 34, 56, 780000000, time.UTC), false},
		{MustCreateDatetimeType(sqltypes.Timestamp, 3), "2010-06-03 12:34:56.789", time.Date(2010, 6, 3, 12, 34, 56, 789000000, time.UTC), false},

		{Timestamp, nil, nil, false},
		{Timestamp, time.Date(2012, 12, 12, 12, 12, 12, 12345678, time.UTC),
			time.Date(2012, 12, 12, 12, 12, 12, 0, time.UTC), false},
		{Timestamp, time.Date(2012, 12, 12, 12, 12, 12, 12345678, time.UTC),
			time.Date(2012, 12, 12, 12, 12, 12, 0, time.UTC), false},
		{Timestamp, "2010-06-03 12:12:12.123456", time.Date(2010, 6, 3, 12, 12, 12, 0, time.UTC), false},
		{Timestamp, "2010-06-03T12:12:12.123456Z", time.Date(2010, 6, 3, 12, 12, 12, 0, time.UTC), false},
		{Timestamp, "2010-06-03 12:34:56.7", time.Date(2010, 6, 3, 12, 34, 57, 0, time.UTC), false},
		{Timestamp, "2010-06-03 12:34:56.78", time.Date(2010, 6, 3, 12, 34, 57, 0, time.UTC), false},
		{Timestamp, "2010-06-03 12:34:56.789", time.Date(2010, 6, 3, 12, 34, 57, 0, time.UTC), false},

		{Date, "0000-01-01 00:00:00", time.Date(0, 1, 1, 0, 0, 0, 0, time.UTC), false},
		{Date, "0500-01-01 00:00:00", time.Date(500, 1, 1, 0, 0, 0, 0, time.UTC), false},
		{Date, time.Date(10000, 1, 1, 1, 1, 1, 1, time.UTC), nil, true},
		{Date, "", nil, true},
		{Date, "0500-01-01", time.Date(500, 1, 1, 0, 0, 0, 0, time.UTC), false},
		{Date, "10000-01-01", nil, true},
		{Date, int(0), ZeroTime, false},
		{Date, int8(0), ZeroTime, false},
		{Date, int16(0), ZeroTime, false},
		{Date, int32(0), ZeroTime, false},
		{Date, int64(0), ZeroTime, false},
		{Date, uint(0), ZeroTime, false},
		{Date, uint8(0), ZeroTime, false},
		{Date, uint16(0), ZeroTime, false},
		{Date, uint32(0), ZeroTime, false},
		{Date, uint64(0), ZeroTime, false},
		{Date, float32(0), ZeroTime, false},
		{Date, float64(0), ZeroTime, false},
		{Date, "00-00-00", ZeroTime, false},
		{Date, "0000-00-00", ZeroTime, false},
		{Date, "0000-00-00 00:00:00.000000", ZeroTime, false},
		{Date, "0000-00-00 00:00:00", ZeroTime, false},
		{Date, "0000-00-00.00:00:00", ZeroTime, false},

		{Date, []byte{0}, nil, true},

		{DatetimeMaxPrecision, "0500-01-01 01:01:01", time.Date(500, 1, 1, 1, 1, 1, 0, time.UTC), false},
		{DatetimeMaxPrecision, "0000-01-01 00:00:00", time.Date(0, 1, 1, 0, 0, 0, 0, time.UTC), false},
		{DatetimeMaxPrecision, time.Date(10000, 1, 1, 1, 1, 1, 1, time.UTC), nil, true},
		{DatetimeMaxPrecision, int(0), ZeroTime, false},
		{DatetimeMaxPrecision, int8(0), ZeroTime, false},
		{DatetimeMaxPrecision, int16(0), ZeroTime, false},
		{DatetimeMaxPrecision, int32(0), ZeroTime, false},
		{DatetimeMaxPrecision, int64(0), ZeroTime, false},
		{DatetimeMaxPrecision, uint(0), ZeroTime, false},
		{DatetimeMaxPrecision, uint8(0), ZeroTime, false},
		{DatetimeMaxPrecision, uint16(0), ZeroTime, false},
		{DatetimeMaxPrecision, uint32(0), ZeroTime, false},
		{DatetimeMaxPrecision, uint64(0), ZeroTime, false},
		{DatetimeMaxPrecision, float32(0), ZeroTime, false},
		{DatetimeMaxPrecision, float64(0), ZeroTime, false},
		{DatetimeMaxPrecision, "00-00-00", ZeroTime, false},
		{DatetimeMaxPrecision, "0000-00-00", ZeroTime, false},
		{DatetimeMaxPrecision, "0000-00-00 00:00:00.000000", ZeroTime, false},
		{DatetimeMaxPrecision, "0000-00-00 00:00:00", ZeroTime, false},
		{DatetimeMaxPrecision, "0000-00-00.00:00:00", ZeroTime, false},

		{DatetimeMaxPrecision, []byte{0}, nil, true},

		{TimestampMaxPrecision, time.Date(1960, 1, 1, 1, 1, 1, 1, time.UTC), nil, true},
		{TimestampMaxPrecision, "1970-01-01 00:00:00", nil, true},
		{TimestampMaxPrecision, "1970-01-01 00:00:01", time.Date(1970, 1, 1, 0, 0, 1, 0, time.UTC), false},
		{TimestampMaxPrecision, time.Date(2040, 1, 1, 1, 1, 1, 1, time.UTC), nil, true},
		{TimestampMaxPrecision, int(0), ZeroTime, false},
		{TimestampMaxPrecision, int8(0), ZeroTime, false},
		{TimestampMaxPrecision, int16(0), ZeroTime, false},
		{TimestampMaxPrecision, int32(0), ZeroTime, false},
		{TimestampMaxPrecision, int64(0), ZeroTime, false},
		{TimestampMaxPrecision, uint(0), ZeroTime, false},
		{TimestampMaxPrecision, uint8(0), ZeroTime, false},
		{TimestampMaxPrecision, uint16(0), ZeroTime, false},
		{TimestampMaxPrecision, uint32(0), ZeroTime, false},
		{TimestampMaxPrecision, uint64(0), ZeroTime, false},
		{TimestampMaxPrecision, float32(0), ZeroTime, false},
		{TimestampMaxPrecision, float64(0), ZeroTime, false},
		{TimestampMaxPrecision, "00-00-00", ZeroTime, false},
		{TimestampMaxPrecision, "0000-00-00", ZeroTime, false},
		{TimestampMaxPrecision, "0000-00-00 00:00:00.000000", ZeroTime, false},
		{TimestampMaxPrecision, "0000-00-00 00:00:00", ZeroTime, false},
		{TimestampMaxPrecision, "0000-00-00.00:00:00", ZeroTime, false},
		{TimestampMaxPrecision, []byte{0}, nil, true},

		{Date, int(1), nil, true},
		{Date, int8(1), nil, true},
		{Date, int16(1), nil, true},
		{Date, int32(1), nil, true},
		{Date, int64(1), nil, true},
		{Date, uint(1), nil, true},
		{Date, uint8(1), nil, true},
		{Date, uint16(1), nil, true},
		{Date, uint32(1), nil, true},
		{Date, uint64(1), nil, true},
		{Date, float32(1), nil, true},
		{Date, float64(1), nil, true},

		{DatetimeMaxPrecision, int(1), nil, true},
		{DatetimeMaxPrecision, int8(1), nil, true},
		{DatetimeMaxPrecision, int16(1), nil, true},
		{DatetimeMaxPrecision, int32(1), nil, true},
		{DatetimeMaxPrecision, int64(1), nil, true},
		{DatetimeMaxPrecision, uint(1), nil, true},
		{DatetimeMaxPrecision, uint8(1), nil, true},
		{DatetimeMaxPrecision, uint16(1), nil, true},
		{DatetimeMaxPrecision, uint32(1), nil, true},
		{DatetimeMaxPrecision, uint64(1), nil, true},
		{DatetimeMaxPrecision, float32(1), nil, true},
		{DatetimeMaxPrecision, float64(1), nil, true},

		{TimestampMaxPrecision, int(1), nil, true},
		{TimestampMaxPrecision, int8(1), nil, true},
		{TimestampMaxPrecision, int16(1), nil, true},
		{TimestampMaxPrecision, int32(1), nil, true},
		{TimestampMaxPrecision, int64(1), nil, true},
		{TimestampMaxPrecision, uint(1), nil, true},
		{TimestampMaxPrecision, uint8(1), nil, true},
		{TimestampMaxPrecision, uint16(1), nil, true},
		{TimestampMaxPrecision, uint32(1), nil, true},
		{TimestampMaxPrecision, uint64(1), nil, true},
		{TimestampMaxPrecision, float32(1), nil, true},
		{TimestampMaxPrecision, float64(1), nil, true},
	}

	for _, test := range tests {
		t.Run(fmt.Sprintf("%v %v %v", test.typ, test.val, test.expectedVal), func(t *testing.T) {
			val, _, err := test.typ.Convert(ctx, test.val)
			if test.expectedErr {
				assert.Error(t, err)
			}
			assert.Equal(t, test.expectedVal, val)
			if val != nil {
				assert.Equal(t, test.typ.ValueType(), reflect.TypeOf(val))
			}
		})
	}
}

func TestDatetimeConvertOffset(t *testing.T) {
	// without a session, an offset is read in UTC whatever the host's zone
	ctx := context.Background()
	tests := []struct {
		typ         sql.Type
		val         string
		expectedVal any
	}{
		{Datetime, "2026-04-01 06:30:00+02:00", time.Date(2026, 4, 1, 4, 30, 0, 0, time.UTC)},
		{Datetime, "2026-04-01 06:30:00-05:30", time.Date(2026, 4, 1, 12, 0, 0, 0, time.UTC)},
		{Datetime, "2026-04-01 06:30:00+14:00", time.Date(2026, 3, 31, 16, 30, 0, 0, time.UTC)},
		{Datetime, "2026-04-01 06:30:00-14:00", time.Date(2026, 4, 1, 20, 30, 0, 0, time.UTC)},
		{Datetime, "2026-04-01 06:30:00+00:00", time.Date(2026, 4, 1, 6, 30, 0, 0, time.UTC)},
		{Datetime, "2026-04-01T06:30:00+02:00", time.Date(2026, 4, 1, 4, 30, 0, 0, time.UTC)},
		{Datetime, "2026-04-01 06:30:00+02:00 \t", time.Date(2026, 4, 1, 4, 30, 0, 0, time.UTC)},
		{DatetimeMaxPrecision, "2026-04-01 06:30:00.123456+02:00", time.Date(2026, 4, 1, 4, 30, 0, 123456000, time.UTC)},
		{Timestamp, "2026-04-01 06:30:00+02:00", time.Date(2026, 4, 1, 4, 30, 0, 0, time.UTC)},
		{Date, "2026-04-02 01:00:00+02:00", time.Date(2026, 4, 1, 0, 0, 0, 0, time.UTC)},
		{Time, "2026-04-02 01:00:00+02:00", Timespan(23 * 60 * 60 * 1_000_000)},
		{Datetime, "2026-04-01 06:30:00-00:00", nil},
		{Datetime, "2026-04-01 06:30:00+14:01", nil},
		{Datetime, "2026-04-01 06:30:00-14:01", nil},
		{Datetime, "2026-04-01 06:30:00+02:60", nil},
	}
	for _, test := range tests {
		t.Run(fmt.Sprintf("%v %v", test.typ, test.val), func(t *testing.T) {
			val, _, err := test.typ.Convert(ctx, test.val)
			if test.expectedVal == nil {
				assert.True(t, sql.ErrIncorrectValue.Is(err), "expected ErrIncorrectValue, got %v", err)
				return
			}
			require.NoError(t, err)
			assert.Equal(t, test.expectedVal, val)
		})
	}
}

func mustDecimal(s string) *apd.Decimal {
	d, _, err := apd.NewFromString(s)
	if err != nil {
		panic(err)
	}
	return d
}

// TestDatetimeConvertNumber covers MySQL's number_to_datetime() rules: a number is read as a bare YY_MM_DD,
// YYYY_MM_DD, YY_MM_DD_HH_MM_SS, or YYYY_MM_DD_HH_MM_SS value, with a two digit year below 70 landing in the 2000s and the
// rest in the 1900s. The ranges between those four forms hold no valid date and are rejected.
func TestDatetimeConvertNumber(t *testing.T) {
	ctx := sql.NewEmptyContext()
	tests := []struct {
		typ         sql.Type
		val         any
		expectedVal any
		expectedErr bool
	}{
		// YYYY_MM_DD
		{DatetimeMaxPrecision, 2010_06_03, time.Date(2010, 6, 3, 0, 0, 0, 0, time.UTC), false},
		{DatetimeMaxPrecision, 9999_12_31, time.Date(9999, 12, 31, 0, 0, 0, 0, time.UTC), false},
		{DatetimeMaxPrecision, 1000_01_01, time.Date(1000, 1, 1, 0, 0, 0, 0, time.UTC), false},

		// YYYY_MM_DD_HH_MM_SS
		{DatetimeMaxPrecision, int64(2010_06_03_12_12_13), time.Date(2010, 6, 3, 12, 12, 13, 0, time.UTC), false},
		{DatetimeMaxPrecision, int64(1000_01_01_00_00_00), time.Date(1000, 1, 1, 0, 0, 0, 0, time.UTC), false},
		{DatetimeMaxPrecision, int64(9999_12_31_23_59_59), time.Date(9999, 12, 31, 23, 59, 59, 0, time.UTC), false},

		// YY_MM_DD, with the century filled in around YY_PART_YEAR
		{DatetimeMaxPrecision, 101, time.Date(2000, 1, 1, 0, 0, 0, 0, time.UTC), false},
		{DatetimeMaxPrecision, 10_06_03, time.Date(2010, 6, 3, 0, 0, 0, 0, time.UTC), false},
		{DatetimeMaxPrecision, 69_12_31, time.Date(2069, 12, 31, 0, 0, 0, 0, time.UTC), false},
		{DatetimeMaxPrecision, 70_01_01, time.Date(1970, 1, 1, 0, 0, 0, 0, time.UTC), false},
		{DatetimeMaxPrecision, 99_12_31, time.Date(1999, 12, 31, 0, 0, 0, 0, time.UTC), false},

		// YY_MM_DD_HH_MM_SS
		{DatetimeMaxPrecision, int64(10_10_00_00_0), time.Date(2000, 1, 1, 0, 0, 0, 0, time.UTC), false},
		{DatetimeMaxPrecision, int64(10_06_03_12_12_13), time.Date(2010, 6, 3, 12, 12, 13, 0, time.UTC), false},
		{DatetimeMaxPrecision, int64(69_12_31_23_59_59), time.Date(2069, 12, 31, 23, 59, 59, 0, time.UTC), false},
		{DatetimeMaxPrecision, int64(70_01_01_00_00_00), time.Date(1970, 1, 1, 0, 0, 0, 0, time.UTC), false},
		{DatetimeMaxPrecision, int64(99_12_31_23_59_59), time.Date(1999, 12, 31, 23, 59, 59, 0, time.UTC), false},

		// Numbers past the last two digit form are read as they are, without a century
		{DatetimeMaxPrecision, int64(9991231235959), time.Date(999, 12, 31, 23, 59, 59, 0, time.UTC), false},

		// The gaps between the forms hold no valid date
		{DatetimeMaxPrecision, 100, nil, true},
		{DatetimeMaxPrecision, 692000, nil, true},
		{DatetimeMaxPrecision, 1000000, nil, true},
		{DatetimeMaxPrecision, int64(100000000), nil, true},
		{DatetimeMaxPrecision, int64(692000000000), nil, true},
		{DatetimeMaxPrecision, int64(100000000000000), nil, true},

		// Out of range and impossible dates
		{DatetimeMaxPrecision, -20100603, nil, true},
		{DatetimeMaxPrecision, uint64(math.MaxUint64), nil, true},
		{DatetimeMaxPrecision, 2010_06_31, nil, true},
		{DatetimeMaxPrecision, 2010_02_29, nil, true},
		{DatetimeMaxPrecision, 2012_02_29, time.Date(2012, 2, 29, 0, 0, 0, 0, time.UTC), false},
		{DatetimeMaxPrecision, int64(2010_06_03_24_59_59), nil, true},
		{DatetimeMaxPrecision, int64(2010_06_03_12_60_13), nil, true},
		{DatetimeMaxPrecision, int64(2010_06_03_12_12_60), nil, true},

		// NO_ZERO_IN_DATE rejects a zero month or day
		{DatetimeMaxPrecision, 20100003, nil, true},
		{DatetimeMaxPrecision, 20100600, nil, true},

		// Every width of integer takes the same path
		{DatetimeMaxPrecision, int8(101), time.Date(2000, 1, 1, 0, 0, 0, 0, time.UTC), false},
		{DatetimeMaxPrecision, int16(20101), time.Date(2002, 1, 1, 0, 0, 0, 0, time.UTC), false},
		{DatetimeMaxPrecision, int32(2010_06_03), time.Date(2010, 6, 3, 0, 0, 0, 0, time.UTC), false},
		{DatetimeMaxPrecision, uint8(101), time.Date(2000, 1, 1, 0, 0, 0, 0, time.UTC), false},
		{DatetimeMaxPrecision, uint16(2_01_01), time.Date(2002, 1, 1, 0, 0, 0, 0, time.UTC), false},
		{DatetimeMaxPrecision, uint32(2010_06_03), time.Date(2010, 6, 3, 0, 0, 0, 0, time.UTC), false},
		{DatetimeMaxPrecision, uint64(2010_06_03_12_12_13), time.Date(2010, 6, 3, 12, 12, 13, 0, time.UTC), false},

		// The fractional part of a float or decimal becomes fractional seconds
		{DatetimeMaxPrecision, float64(20100603121213), time.Date(2010, 6, 3, 12, 12, 13, 0, time.UTC), false},
		{DatetimeMaxPrecision, 2010_06_03_12_12_13.5, time.Date(2010, 6, 3, 12, 12, 13, 500000000, time.UTC), false},
		{DatetimeMaxPrecision, 2010_06_03.25, time.Date(2010, 6, 3, 0, 0, 0, 250000000, time.UTC), false},
		{DatetimeMaxPrecision, -0.1, nil, true},
		{DatetimeMaxPrecision, math.NaN(), nil, true},
		{DatetimeMaxPrecision, 1e30, nil, true},
		{DatetimeMaxPrecision, mustDecimal("20100603121213.123456"), time.Date(2010, 6, 3, 12, 12, 13, 123456000, time.UTC), false},
		{DatetimeMaxPrecision, mustDecimal("20100603121213.1234564"), time.Date(2010, 6, 3, 12, 12, 13, 123456000, time.UTC), false},
		{DatetimeMaxPrecision, mustDecimal("20100603"), time.Date(2010, 6, 3, 0, 0, 0, 0, time.UTC), false},
		{DatetimeMaxPrecision, mustDecimal("-20100603"), nil, true},

		// Fractional seconds are rounded to the precision of the type
		{Datetime, 2010_06_03_12_12_13.5, time.Date(2010, 6, 3, 12, 12, 14, 0, time.UTC), false},
		{Datetime3, 2010_06_03_12_12_13.5, time.Date(2010, 6, 3, 12, 12, 13, 500000000, time.UTC), false},

		// A DATE drops the time portion, and a TIMESTAMP is bounded by the epoch
		{Date, int64(2010_06_03_12_12_13), time.Date(2010, 6, 3, 0, 0, 0, 0, time.UTC), false},
		{Date, 10_06_03, time.Date(2010, 6, 3, 0, 0, 0, 0, time.UTC), false},
		{TimestampMaxPrecision, int64(1970_01_01_00_00_00), nil, true},
		{TimestampMaxPrecision, int64(2038_01_19_03_14_08), nil, true},
		{TimestampMaxPrecision, int64(2010_06_03_12_12_13), time.Date(2010, 6, 3, 12, 12, 13, 0, time.UTC), false},
		{TimestampMaxPrecision, int64(1970_01_01_00_00_01), time.Date(1970, 1, 1, 0, 0, 1, 0, time.UTC), false},
		{TimestampMaxPrecision, int64(2038_01_19_03_14_07), time.Date(2038, 1, 19, 3, 14, 7, 0, time.UTC), false},
	}

	for _, test := range tests {
		t.Run(fmt.Sprintf("%v %v %v", test.typ, test.val, test.expectedVal), func(t *testing.T) {
			val, _, err := test.typ.Convert(ctx, test.val)
			if test.expectedErr {
				assert.Error(t, err)
				return
			}
			require.NoError(t, err)
			assert.Equal(t, test.expectedVal, val)
		})
	}
}

func TestDatetimeString(t *testing.T) {
	tests := []struct {
		typ         sql.Type
		expectedStr string
	}{
		{MustCreateDatetimeType(sqltypes.Date, 0), "date"},
		{MustCreateDatetimeType(sqltypes.Datetime, 0), "datetime"},
		{datetimeType{baseType: sqltypes.Datetime, precision: 3}, "datetime(3)"},
		{datetimeType{baseType: sqltypes.Datetime, precision: 6}, "datetime(6)"},
		{MustCreateDatetimeType(sqltypes.Timestamp, 0), "timestamp"},
		{MustCreateDatetimeType(sqltypes.Timestamp, 3), "timestamp(3)"},
		{MustCreateDatetimeType(sqltypes.Timestamp, 6), "timestamp(6)"},
	}

	for _, test := range tests {
		t.Run(fmt.Sprintf("%v %v", test.typ, test.expectedStr), func(t *testing.T) {
			str := test.typ.String()
			assert.Equal(t, test.expectedStr, str)
		})
	}
}

func TestDatetimeZero(t *testing.T) {
	_, ok := MustCreateDatetimeType(sqltypes.Date, 0).Zero().(time.Time)
	require.True(t, ok)
	_, ok = MustCreateDatetimeType(sqltypes.Datetime, 0).Zero().(time.Time)
	require.True(t, ok)
	_, ok = MustCreateDatetimeType(sqltypes.Timestamp, 0).Zero().(time.Time)
	require.True(t, ok)
}

func TestDatetimeOverflowUnderflow(t *testing.T) {
	ctx := sql.NewEmptyContext()
	tests := []struct {
		typ         sql.DatetimeType
		val         interface{}
		expectError bool
	}{
		{Timestamp, "1969-12-31 23:59:59", true},
		{Timestamp, "2038-01-19 03:14:08", true},
		{Date, Date.MinimumTime().Format("2006-01-02"), false},
		{Date, Date.MaximumTime().Format("2006-01-02"), false},
		{Datetime, Datetime.MinimumTime().Format("2006-01-02 15:04:05"), false},
		{Datetime, Datetime.MaximumTime().Format("2006-01-02 15:04:05"), false},
		{Timestamp, Timestamp.MinimumTime().Format("2006-01-02 15:04:05"), false},
		{Timestamp, Timestamp.MaximumTime().Format("2006-01-02 15:04:05"), false},
	}

	for _, tt := range tests {
		t.Run(tt.typ.String()+"_"+tt.val.(string), func(t *testing.T) {
			_, inRange, err := tt.typ.Convert(ctx, tt.val)

			if tt.expectError {
				require.True(t, err != nil || inRange != sql.InRange,
					"expected error or out-of-range but got neither; err: %v, inRange: %v", err, inRange)
			} else {
				require.NoError(t, err)
				require.Equal(t, sql.InRange, inRange)
			}
		})
	}
}

func TestMySQLPunct(t *testing.T) {
	validPunct := []rune("!\"#$%&'()*+,-./:;<=>?@[\\]^_`{|}~")
	for _, punct := range validPunct {
		t.Run(fmt.Sprintf("%c is valid MySQL Punctuation", punct), func(t *testing.T) {
			res := isMySQLPunct(punct)
			require.True(t, res)
		})
	}
	invalidPunct := []rune(" \n\t\r\f\v±£")
	for _, punct := range invalidPunct {
		t.Run(fmt.Sprintf("%c is NOT valid MySQL Punctuation", punct), func(t *testing.T) {
			res := isMySQLPunct(punct)
			require.False(t, res)
		})
	}
}

// TestDatetimePrecisionFromString checks parsed fractions rather than datetime delimiters.
func TestDatetimePrecisionFromString(t *testing.T) {
	for _, tc := range []struct {
		input     string
		precision int
	}{
		{"2026-01-02", 0},
		{"2026-01-02 12:34:56", 0},
		{"2026-01-02 12:34:56.1", 1},
		{"2026-01-02 12:34:56.1200", 4},
		{"2026-01-02T12:34:56.1200", 4},
		{"20260102123456.1200", 4},
		{"2026.01.02", 0},
		{"2026.01.02.12.34.56", 0},
		{"2026.01.02.12.34.56.1200", 4},
		{"2026-01-02 12:34:56.9999999", 6},
		{"2026-01-02 12:34:56.1200junk", 4},
		{"2026-01-02T12:34:56,1200", 0},
		{"2026-00-03", 0},
		{"2026-01-00", 0},
		{"2026-00-03 12:34:56.1200", 4},
		{"2026-00-32", 6},
		{"2026-13-00", 6},
		{"2025-02-30", 6},
		{"2026-01-02 25:00:00", 6},
		{"invalid datetime", 6},
		{"", 6},
	} {
		t.Run(tc.input, func(t *testing.T) { require.Equal(t, tc.precision, DatetimePrecisionFromString(tc.input)) })
	}
}

// nilAnyWrapper is a wrapper whose value is nil.
type nilAnyWrapper struct{}

var _ sql.AnyWrapper = nilAnyWrapper{}

func (nilAnyWrapper) UnwrapAny(context.Context) (interface{}, error) {
	return nil, nil
}

func (nilAnyWrapper) IsExactLength() bool {
	return false
}

func (nilAnyWrapper) MaxByteLength() int64 {
	return 0
}

func (nilAnyWrapper) Compare(context.Context, interface{}) (int, bool, error) {
	return 0, false, nil
}

func (nilAnyWrapper) Hash() interface{} {
	return nil
}

// TestDatetimeSQLPartialConversions checks what SQL writes for values that Convert truncates, or converts to nil.
func TestDatetimeSQLPartialConversions(t *testing.T) {
	ctx := sql.NewEmptyContext()
	for _, test := range []struct {
		typ      sql.DatetimeType
		val      any
		expected string
		err      bool
	}{
		// A value that unwraps to nil is written as the zero time.
		{Datetime, nilAnyWrapper{}, "0000-00-00 00:00:00", false},
		{Date, nilAnyWrapper{}, "0000-00-00", false},
		{Timestamp, nilAnyWrapper{}, "0000-00-00 00:00:00", false},
		// A string with trailing characters is written as the datetime it starts with.
		{Datetime, "2020-01-02 10:11:12abc", "2020-01-02 10:11:12", false},
		{Datetime, "2020-01-02 10:11:12.5xyz", "2020-01-02 10:11:13", false},
		{Date, "2020-01-02abc", "2020-01-02", false},
		{Timestamp, "2020-01-02abc", "2020-01-02 00:00:00", false},
		// A value that Convert can't convert, with only a warning, is written as the zero time.
		{Datetime, int64(1), "0000-00-00 00:00:00", false},
		{Datetime, false, "0000-00-00 00:00:00", false},
		{Datetime, time.Date(10000, 1, 1, 0, 0, 0, 0, time.UTC), "0000-00-00 00:00:00", false},
		{Timestamp, time.Date(1960, 1, 1, 0, 0, 0, 0, time.UTC), "0000-00-00 00:00:00", false},
		{Datetime, time.Date(2020, 1, 2, 10, 11, 12, 600_000_000, time.UTC), "2020-01-02 10:11:13", false},
		{Date, time.Date(2020, 1, 2, 10, 11, 12, 0, time.UTC), "2020-01-02", false},
		// Other errors are returned.
		{Datetime, "abc", "", true},
		{Datetime, " 2020-01-02", "", true},
		{Datetime, true, "", true},
		{Datetime, struct{}{}, "", true},
	} {
		t.Run(fmt.Sprintf("%s %v", test.typ, test.val), func(t *testing.T) {
			res, err := test.typ.SQL(ctx, nil, test.val)
			if test.err {
				require.Error(t, err)
				return
			}
			require.NoError(t, err)
			require.Equal(t, test.expected, res.ToString())
		})
	}
}

// TestDatetimeComparePartialConversions checks Compare for values that Convert converts to nil or with a warning.
func TestDatetimeComparePartialConversions(t *testing.T) {
	ctx := sql.NewEmptyContext()
	tm := time.Date(2020, 1, 2, 10, 11, 12, 0, time.UTC)

	cmp, err := Datetime.Compare(ctx, nilAnyWrapper{}, tm)
	require.NoError(t, err)
	require.Equal(t, 1, cmp)
	cmp, err = Datetime.Compare(ctx, tm, nilAnyWrapper{})
	require.NoError(t, err)
	require.Equal(t, 1, cmp)

	_, err = Datetime.Compare(ctx, "2020-01-02 10:11:12abc", tm)
	require.True(t, sql.ErrTruncatedIncorrect.Is(err), "%v", err)
	_, err = Datetime.Compare(ctx, tm, time.Date(10000, 1, 1, 0, 0, 0, 0, time.UTC))
	require.True(t, sql.ErrTruncatedIncorrect.Is(err), "%v", err)

	cmp, err = Datetime.Compare(ctx, time.Date(2020, 1, 2, 10, 11, 12, 400_000_000, time.UTC), "2020-01-02 10:11:12")
	require.NoError(t, err)
	require.Equal(t, 0, cmp)
	cmp, err = Date.Compare(ctx, tm, time.Date(2020, 1, 2, 23, 0, 0, 0, time.UTC))
	require.NoError(t, err)
	require.Equal(t, 0, cmp)
}

func TestDatetimeCompareAndSQLNoAllocs(t *testing.T) {
	ctx := sql.NewEmptyContext()
	var a any = time.Date(2026, 1, 10, 10, 0, 0, 0, time.UTC)
	var b any = time.Date(2026, 2, 10, 10, 0, 0, 0, time.UTC)

	cmp, err := Datetime.Compare(ctx, a, b)
	require.NoError(t, err)
	require.Equal(t, -1, cmp)
	require.Equal(t, float64(0), testing.AllocsPerRun(100, func() {
		_, _ = Datetime.Compare(ctx, a, b)
	}))

	dest := make([]byte, 0, 64)
	res, err := Datetime.SQL(ctx, dest, a)
	require.NoError(t, err)
	require.Equal(t, "2026-01-10 10:00:00", res.ToString())
	require.Equal(t, float64(0), testing.AllocsPerRun(100, func() {
		_, _ = Datetime.SQL(ctx, dest, a)
	}))
}
