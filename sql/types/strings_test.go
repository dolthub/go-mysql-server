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
	"reflect"
	"strings"
	"testing"
	"time"

	"github.com/dolthub/vitess/go/sqltypes"
	"github.com/dolthub/vitess/go/vt/proto/query"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"github.com/dolthub/go-mysql-server/sql"
	"github.com/dolthub/go-mysql-server/testutils"
)

func TestStringCompare(t *testing.T) {
	ctx := sql.NewEmptyContext()
	tests := []struct {
		typ         sql.StringType
		val1        interface{}
		val2        interface{}
		expectedCmp int
	}{
		{MustCreateBinary(sqltypes.Binary, 10), nil, 0, 1},
		{MustCreateStringWithDefaults(sqltypes.Text, 10), 0, nil, -1},
		{MustCreateStringWithDefaults(sqltypes.VarChar, 10), nil, nil, 0},

		{MustCreateStringWithDefaults(sqltypes.VarChar, 10), 0, 1, -1},
		{MustCreateStringWithDefaults(sqltypes.VarChar, 10), []byte{0}, true, -1},
		{MustCreateStringWithDefaults(sqltypes.VarChar, 10), false, 1, -1},
		{MustCreateStringWithDefaults(sqltypes.VarChar, 10), 1, 0, 1},
		{MustCreateStringWithDefaults(sqltypes.VarChar, 10), true, "false", -1},
		{MustCreateStringWithDefaults(sqltypes.VarChar, 10), 1, false, 1},
		{MustCreateStringWithDefaults(sqltypes.VarChar, 10), 1, 1, 0},
		{MustCreateStringWithDefaults(sqltypes.VarChar, 10), true, 1, 0},
		{MustCreateStringWithDefaults(sqltypes.VarChar, 10), "True", true, 1},
		{MustCreateStringWithDefaults(sqltypes.VarChar, 10), false, true, -1},
		{MustCreateStringWithDefaults(sqltypes.VarChar, 10), "0x12345de", "0xed54321", -1},
		{MustCreateStringWithDefaults(sqltypes.VarChar, 10), "0xed54321", "0x12345de", 1},
		{MustCreateStringWithDefaults(sqltypes.VarChar, 10), []byte("254"), 254, 0},
		{MustCreateStringWithDefaults(sqltypes.VarChar, 10), []byte("254"), 254.5, -1},
		{MustCreateStringWithDefaults(sqltypes.Char, 10), "a", "a ", 0},
		{MustCreateStringWithDefaults(sqltypes.Char, 10), "a ", "a", 0},
		{MustCreateStringWithDefaults(sqltypes.Char, 10), "a  ", "a", 0},
		{MustCreateStringWithDefaults(sqltypes.Char, 10), "a", "b", -1},
		{MustCreateStringWithDefaults(sqltypes.Char, 10), "a ", "b", -1},
		{MustCreateStringWithDefaults(sqltypes.VarChar, 10), "a", "a ", -1},

		// Sanity checks that behavior is consistent
		{MustCreateBinary(sqltypes.Binary, 10), 0, 1, -1},
		{MustCreateBinary(sqltypes.Binary, 10), []byte{0}, true, -1},
		{MustCreateBinary(sqltypes.Binary, 10), false, 1, -1},
		{MustCreateBinary(sqltypes.Binary, 10), []byte("254"), 254, 0},
		{MustCreateBinary(sqltypes.Blob, 10), 0, 1, -1},
		{MustCreateBinary(sqltypes.Blob, 10), []byte{0}, true, -1},
		{MustCreateBinary(sqltypes.Blob, 10), false, 1, -1},
		{MustCreateBinary(sqltypes.Blob, 10), []byte("254"), 254, 0},
		{MustCreateStringWithDefaults(sqltypes.Char, 10), 0, 1, -1},
		{MustCreateStringWithDefaults(sqltypes.Char, 10), []byte{0}, true, -1},
		{MustCreateStringWithDefaults(sqltypes.Char, 10), false, 1, -1},
		{MustCreateStringWithDefaults(sqltypes.Char, 10), []byte("254"), 254, 0},
		{MustCreateStringWithDefaults(sqltypes.Text, 10), 0, 1, -1},
		{MustCreateStringWithDefaults(sqltypes.Text, 10), []byte{0}, true, -1},
		{MustCreateStringWithDefaults(sqltypes.Text, 10), false, 1, -1},
		{MustCreateStringWithDefaults(sqltypes.Text, 10), []byte("254"), 254, 0},
		{MustCreateBinary(sqltypes.VarBinary, 10), []byte{0}, true, -1},
		{MustCreateBinary(sqltypes.VarBinary, 10), false, 1, -1},
		{MustCreateBinary(sqltypes.VarBinary, 10), 0, 1, -1},
		{MustCreateBinary(sqltypes.VarBinary, 10), []byte("254"), 254, 0},
	}

	for _, test := range tests {
		t.Run(fmt.Sprintf("%v %v", test.val1, test.val2), func(t *testing.T) {
			cmp, err := test.typ.Compare(ctx, test.val1, test.val2)
			require.NoError(t, err)
			assert.Equal(t, test.expectedCmp, cmp)
		})
	}
}

func TestStringCreateBlob(t *testing.T) {
	tests := []struct {
		baseType     query.Type
		length       int64
		expectedType StringType
		expectedErr  bool
	}{
		{sqltypes.Binary, 10,
			StringType{10, 10, sqltypes.Binary, sql.Collation_binary}, false},
		{sqltypes.Blob, 10,
			StringType{TinyTextBlobMax, TinyTextBlobMax, sqltypes.Blob, sql.Collation_binary}, false},
		{sqltypes.Char, 10,
			StringType{10, 10, sqltypes.Binary, sql.Collation_binary}, false},
		{sqltypes.Text, 10,
			StringType{TinyTextBlobMax, TinyTextBlobMax, sqltypes.Blob, sql.Collation_binary}, false},
		{sqltypes.VarBinary, 10,
			StringType{10, 10, sqltypes.VarBinary, sql.Collation_binary}, false},
		{sqltypes.VarChar, 10,
			StringType{10, 10, sqltypes.VarBinary, sql.Collation_binary}, false},
	}

	for _, test := range tests {
		t.Run(fmt.Sprintf("%v %v", test.baseType, test.length), func(t *testing.T) {
			typ, err := CreateBinary(test.baseType, test.length)
			if test.expectedErr {
				assert.Error(t, err)
			} else {
				require.NoError(t, err)
				assert.Equal(t, test.expectedType, typ)
			}
		})
	}
}

func TestStringCreateBlobInvalidBaseTypes(t *testing.T) {
	tests := []struct {
		baseType     query.Type
		length       int64
		expectedType StringType
		expectedErr  bool
	}{
		{sqltypes.Bit, 10, StringType{}, true},
		{sqltypes.Date, 10, StringType{}, true},
		{sqltypes.Datetime, 10, StringType{}, true},
		{sqltypes.Decimal, 10, StringType{}, true},
		{sqltypes.Enum, 10, StringType{}, true},
		{sqltypes.Expression, 10, StringType{}, true},
		{sqltypes.Float32, 10, StringType{}, true},
		{sqltypes.Float64, 10, StringType{}, true},
		{sqltypes.Geometry, 10, StringType{}, true},
		{sqltypes.Int16, 10, StringType{}, true},
		{sqltypes.Int24, 10, StringType{}, true},
		{sqltypes.Int32, 10, StringType{}, true},
		{sqltypes.Int64, 10, StringType{}, true},
		{sqltypes.Int8, 10, StringType{}, true},
		{sqltypes.Null, 10, StringType{}, true},
		{sqltypes.Set, 10, StringType{}, true},
		{sqltypes.Time, 10, StringType{}, true},
		{sqltypes.Timestamp, 10, StringType{}, true},
		{sqltypes.TypeJSON, 10, StringType{}, true},
		{sqltypes.Uint16, 10, StringType{}, true},
		{sqltypes.Uint24, 10, StringType{}, true},
		{sqltypes.Uint32, 10, StringType{}, true},
		{sqltypes.Uint64, 10, StringType{}, true},
		{sqltypes.Uint8, 10, StringType{}, true},
		{sqltypes.Year, 10, StringType{}, true},
	}

	for _, test := range tests {
		t.Run(fmt.Sprintf("%v %v", test.baseType, test.length), func(t *testing.T) {
			typ, err := CreateBinary(test.baseType, test.length)
			if test.expectedErr {
				assert.Error(t, err)
			} else {
				require.NoError(t, err)
				assert.Equal(t, test.expectedType, typ)
			}
		})
	}
}

func TestStringCreateString(t *testing.T) {
	tests := []struct {
		baseType             query.Type
		length               int64
		collation            sql.CollationID
		expectedType         StringType
		expectedMaxTextBytes uint32
		expectedErr          bool
	}{
		{sqltypes.Binary, 10, sql.Collation_binary,
			StringType{10, 10, sqltypes.Binary, sql.Collation_binary},
			10, false},
		{sqltypes.Blob, 10, sql.Collation_binary,
			StringType{TinyTextBlobMax, TinyTextBlobMax, sqltypes.Blob, sql.Collation_binary},
			TinyTextBlobMax, false},
		{sqltypes.Char, 10, sql.Collation_Default,
			StringType{10, 40, sqltypes.Char, sql.Collation_Default},
			40, false},
		{sqltypes.Text, 10, sql.Collation_Default,
			StringType{TinyTextBlobMax / sql.Collation_Default.CharacterSet().MaxLength(), TinyTextBlobMax, sqltypes.Text, sql.Collation_Default},
			uint32(TinyTextBlobMax * sql.Collation_Default.CharacterSet().MaxLength()), false},
		{sqltypes.Text, 1000, sql.Collation_Default,
			StringType{TextBlobMax / sql.Collation_Default.CharacterSet().MaxLength(), TextBlobMax, sqltypes.Text, sql.Collation_Default},
			uint32(TextBlobMax * sql.Collation_Default.CharacterSet().MaxLength()), false},
		{sqltypes.Text, 1000000, sql.Collation_Default,
			StringType{MediumTextBlobMax / sql.Collation_Default.CharacterSet().MaxLength(), MediumTextBlobMax, sqltypes.Text, sql.Collation_Default},
			uint32(MediumTextBlobMax * sql.Collation_Default.CharacterSet().MaxLength()), false},
		{sqltypes.Text, LongTextBlobMax, sql.Collation_Default,
			StringType{LongTextBlobMax / sql.Collation_Default.CharacterSet().MaxLength(), LongTextBlobMax, sqltypes.Text, sql.Collation_Default},
			uint32(LongTextBlobMax), false},
		{sqltypes.VarBinary, 10, sql.Collation_binary,
			StringType{10, 10, sqltypes.VarBinary, sql.Collation_binary},
			10, false},
		{sqltypes.VarChar, 10, sql.Collation_Default,
			StringType{10, 40, sqltypes.VarChar, sql.Collation_Default},
			40, false},
		{sqltypes.Char, 10, sql.Collation_binary,
			StringType{10, 10, sqltypes.Binary, sql.Collation_binary},
			10, false},
		{sqltypes.Text, 10, sql.Collation_binary,
			StringType{TinyTextBlobMax, TinyTextBlobMax, sqltypes.Blob, sql.Collation_binary},
			TinyTextBlobMax, false},
		{sqltypes.VarChar, 10, sql.Collation_binary,
			StringType{10, 10, sqltypes.VarBinary, sql.Collation_binary},
			10, false},

		// Out of bounds error cases
		{sqltypes.Binary, charBinaryMax + 1, sql.Collation_binary, StringType{}, 0, true},
		{sqltypes.Blob, LongTextBlobMax + 1, sql.Collation_binary, StringType{}, 0, true},
		{sqltypes.Char, charBinaryMax + 1, sql.Collation_Default, StringType{}, 0, true},
		{sqltypes.Text, LongTextBlobMax + 1, sql.Collation_Default, StringType{}, 0, true},

		// JSON strings can also come in over the wire as VARBINARY types, and JSON allows a much larger length limit (1GB).
		{sqltypes.VarBinary, MaxJsonFieldByteLength + 1, sql.Collation_binary, StringType{}, 0, true},
		{sqltypes.VarChar, varcharVarbinaryMax + 1, sql.Collation_Default, StringType{}, 0, true},

		// Default collation is not valid for these types
		{sqltypes.Binary, 10, sql.Collation_Default, StringType{}, 0, true},
		{sqltypes.Blob, 10, sql.Collation_Default, StringType{}, 0, true},
		{sqltypes.VarBinary, 10, sql.Collation_Default, StringType{}, 0, true},
	}

	ctx := sql.NewContext(
		context.Background(),
		sql.WithSession(sql.NewBaseSession()),
	)

	for _, test := range tests {
		t.Run(fmt.Sprintf("%v %v %v", test.baseType, test.length, test.collation), func(t *testing.T) {
			typ, err := CreateString(test.baseType, test.length, test.collation)
			if test.expectedErr {
				assert.Error(t, err)
			} else {
				require.NoError(t, err)
				assert.Equal(t, test.expectedType, typ)
				assert.Equal(t, test.expectedMaxTextBytes, typ.MaxTextResponseByteLength(ctx))
			}
		})
	}
}

func TestStringCreateStringInvalidBaseTypes(t *testing.T) {
	tests := []struct {
		baseType     query.Type
		length       int64
		collation    sql.CollationID
		expectedType StringType
		expectedErr  bool
	}{
		{sqltypes.Bit, 10, sql.Collation_Default, StringType{}, true},
		{sqltypes.Date, 10, sql.Collation_Default, StringType{}, true},
		{sqltypes.Datetime, 10, sql.Collation_Default, StringType{}, true},
		{sqltypes.Decimal, 10, sql.Collation_Default, StringType{}, true},
		{sqltypes.Enum, 10, sql.Collation_Default, StringType{}, true},
		{sqltypes.Expression, 10, sql.Collation_Default, StringType{}, true},
		{sqltypes.Float32, 10, sql.Collation_Default, StringType{}, true},
		{sqltypes.Float64, 10, sql.Collation_Default, StringType{}, true},
		{sqltypes.Geometry, 10, sql.Collation_Default, StringType{}, true},
		{sqltypes.Int16, 10, sql.Collation_Default, StringType{}, true},
		{sqltypes.Int24, 10, sql.Collation_Default, StringType{}, true},
		{sqltypes.Int32, 10, sql.Collation_Default, StringType{}, true},
		{sqltypes.Int64, 10, sql.Collation_Default, StringType{}, true},
		{sqltypes.Int8, 10, sql.Collation_Default, StringType{}, true},
		{sqltypes.Null, 10, sql.Collation_Default, StringType{}, true},
		{sqltypes.Set, 10, sql.Collation_Default, StringType{}, true},
		{sqltypes.Time, 10, sql.Collation_Default, StringType{}, true},
		{sqltypes.Timestamp, 10, sql.Collation_Default, StringType{}, true},
		{sqltypes.TypeJSON, 10, sql.Collation_Default, StringType{}, true},
		{sqltypes.Uint16, 10, sql.Collation_Default, StringType{}, true},
		{sqltypes.Uint24, 10, sql.Collation_Default, StringType{}, true},
		{sqltypes.Uint32, 10, sql.Collation_Default, StringType{}, true},
		{sqltypes.Uint64, 10, sql.Collation_Default, StringType{}, true},
		{sqltypes.Uint8, 10, sql.Collation_Default, StringType{}, true},
		{sqltypes.Year, 10, sql.Collation_Default, StringType{}, true},
	}

	for _, test := range tests {
		t.Run(fmt.Sprintf("%v %v %v", test.baseType, test.length, test.collation), func(t *testing.T) {
			typ, err := CreateString(test.baseType, test.length, test.collation)
			if test.expectedErr {
				assert.Error(t, err)
			} else {
				require.NoError(t, err)
				assert.Equal(t, test.expectedType, typ)
			}
		})
	}
}

// sqlModeSession reports a fixed sql_mode, since this package cannot import the system variable registry.
type sqlModeSession struct {
	*sql.BaseSession
	sqlMode string
}

func (s sqlModeSession) GetSessionVariable(ctx *sql.Context, name string) (interface{}, error) {
	if strings.EqualFold(name, sql.SqlModeSessionVar) {
		return s.sqlMode, nil
	}
	return s.BaseSession.GetSessionVariable(ctx, name)
}

func newContextWithSqlMode(sqlMode string) *sql.Context {
	return sql.NewContext(context.Background(), sql.WithSession(sqlModeSession{BaseSession: sql.NewBaseSession(), sqlMode: sqlMode}))
}

func TestStringConvertInvalidUTF8IsStrictByDefault(t *testing.T) {
	invalidUTF8 := []byte{0x98, 0x76, 0x54}
	_, _, err := MustCreateStringWithDefaults(sqltypes.VarChar, 10).Convert(sql.NewEmptyContext(), invalidUTF8)
	require.Error(t, err)

	val, _, err := MustCreateStringWithDefaults(sqltypes.VarChar, 10).Convert(newContextWithSqlMode(""), invalidUTF8)
	require.NoError(t, err)
	assert.Equal(t, "", val)
}

func TestStringConvert(t *testing.T) {
	// The invalid UTF-8 cases below expect non-strict truncation.
	ctx := newContextWithSqlMode("")
	tests := []struct {
		typ         sql.StringType
		val         interface{}
		expectedVal interface{}
		expectedErr bool
	}{
		{MustCreateBinary(sqltypes.Binary, 3), nil, nil, false},
		{MustCreateBinary(sqltypes.Blob, 3), nil, nil, false},
		{MustCreateStringWithDefaults(sqltypes.Char, 7), nil, nil, false},
		{MustCreateStringWithDefaults(sqltypes.Text, 7), nil, nil, false},
		{MustCreateBinary(sqltypes.VarBinary, 3), nil, nil, false},
		{MustCreateStringWithDefaults(sqltypes.VarChar, 7), nil, nil, false},

		{MustCreateBinary(sqltypes.Binary, 4), []byte{'1'}, []byte{'1', 0, 0, 0}, false},
		{MustCreateBinary(sqltypes.Blob, 4), []byte{'1'}, []byte{'1'}, false},
		{MustCreateStringWithDefaults(sqltypes.Char, 7), "abcde", "abcde", false},
		{MustCreateStringWithDefaults(sqltypes.Text, 7), "abcde", "abcde", false},
		{MustCreateBinary(sqltypes.VarBinary, 7), "abcde", []byte("abcde"), false},
		{MustCreateStringWithDefaults(sqltypes.VarChar, 7), "abcde", "abcde", false},
		{MustCreateStringWithDefaults(sqltypes.Char, 7), "a ", "a", false},
		{MustCreateStringWithDefaults(sqltypes.Char, 7), "a  ", "a", false},
		{MustCreateStringWithDefaults(sqltypes.VarChar, 7), "a ", "a ", false},
		{MustCreateStringWithDefaults(sqltypes.Char, 3), "a   ", "a", false},
		{MustCreateStringWithDefaults(sqltypes.Char, 3), "abc ", "abc", false},

		{MustCreateStringWithDefaults(sqltypes.Char, 4), int(1), "1", false},
		{MustCreateStringWithDefaults(sqltypes.Text, 4), int8(2), "2", false},
		{MustCreateStringWithDefaults(sqltypes.VarChar, 4), int16(3), "3", false},
		{MustCreateStringWithDefaults(sqltypes.Char, 4), int32(4), "4", false},
		{MustCreateStringWithDefaults(sqltypes.Text, 4), int64(5), "5", false},
		{MustCreateStringWithDefaults(sqltypes.VarChar, 4), uint(10), "10", false},
		{MustCreateStringWithDefaults(sqltypes.Char, 4), uint8(11), "11", false},
		{MustCreateStringWithDefaults(sqltypes.Text, 4), uint16(12), "12", false},
		{MustCreateStringWithDefaults(sqltypes.VarChar, 4), uint32(13), "13", false},
		{MustCreateStringWithDefaults(sqltypes.Char, 4), uint64(14), "14", false},
		{MustCreateStringWithDefaults(sqltypes.Text, 4), float32(9.875), "9.875", false},
		{MustCreateStringWithDefaults(sqltypes.VarChar, 7), float64(11583.5), "11583.5", false},
		{MustCreateStringWithDefaults(sqltypes.Char, 4), []byte("abcd"), "abcd", false},
		{MustCreateStringWithDefaults(sqltypes.VarChar, 40), time.Date(2019, 12, 12, 12, 12, 12, 0, time.UTC), "2019-12-12 12:12:12", false},

		{MustCreateBinary(sqltypes.Binary, 3), "abcd", nil, true},
		{MustCreateBinary(sqltypes.Blob, 3), strings.Repeat("0", TinyTextBlobMax+1), nil, true},
		{MustCreateStringWithDefaults(sqltypes.Char, 3), "abcd", nil, true},
		{MustCreateStringWithDefaults(sqltypes.Text, 3),
			strings.Repeat("𒁏", int(TinyTextBlobMax/sql.Collation_Default.CharacterSet().MaxLength())+1),
			nil, true},
		{MustCreateBinary(sqltypes.VarBinary, 3), []byte{01, 02, 03, 04}, nil, true},
		{MustCreateStringWithDefaults(sqltypes.VarChar, 3), []byte("abcd"), nil, true},
		{MustCreateStringWithDefaults(sqltypes.Char, 20), JSONDocument{Val: nil}, "null", false},
		{MustCreateStringWithDefaults(sqltypes.Char, 20), JSONDocument{Val: map[string]interface{}{"a": 1}}, `{"a": 1}`, false},
		{MustCreateStringWithDefaults(sqltypes.Char, 20), NewLazyJSONDocument([]byte(`{"a":1}`)), `{"a": 1}`, false},

		{MustCreateStringWithDefaults(sqltypes.Char, 10), []byte{0x98, 0x76, 0x54}, "", false},
		{MustCreateStringWithDefaults(sqltypes.VarChar, 10), []byte{0x98, 0x76, 0x54}, "", false},
		{MustCreateStringWithDefaults(sqltypes.Text, 10), []byte{0x98, 0x76, 0x54}, "", false},
		{MustCreateBinary(sqltypes.Binary, 10), []byte{0x98, 0x76, 0x54}, []byte{0x98, 0x76, 0x54, 0x0, 0x0, 0x0, 0x0, 0x0, 0x0, 0x0}, false},
		{MustCreateBinary(sqltypes.VarBinary, 10), []byte{0x98, 0x76, 0x54}, []byte{0x98, 0x76, 0x54}, false},
		{MustCreateBinary(sqltypes.Blob, 10), []byte{0x98, 0x76, 0x54}, []byte{0x98, 0x76, 0x54}, false},

		{MustCreateStringWithDefaults(sqltypes.Char, 10), string([]byte{0x98, 0x76, 0x54}), "", false},
		{MustCreateStringWithDefaults(sqltypes.VarChar, 10), string([]byte{0x98, 0x76, 0x54}), "", false},
		{MustCreateStringWithDefaults(sqltypes.Text, 10), string([]byte{0x98, 0x76, 0x54}), "", false},
		{MustCreateBinary(sqltypes.Binary, 10), string([]byte{0x98, 0x76, 0x54}), []byte{0x98, 0x76, 0x54, 0x0, 0x0, 0x0, 0x0, 0x0, 0x0, 0x0}, false},
		{MustCreateBinary(sqltypes.VarBinary, 10), string([]byte{0x98, 0x76, 0x54}), []byte{0x98, 0x76, 0x54}, false},
		{MustCreateBinary(sqltypes.Blob, 10), string([]byte{0x98, 0x76, 0x54}), []byte{0x98, 0x76, 0x54}, false},
	}

	for _, test := range tests {
		t.Run(fmt.Sprintf("%v %v %v", test.typ, test.val, test.expectedVal), func(t *testing.T) {
			val, _, err := test.typ.Convert(ctx, test.val)
			if test.expectedErr {
				assert.Error(t, err)
			} else {
				require.NoError(t, err)
				assert.Equal(t, test.expectedVal, val)
				if val != nil {
					assert.Equal(t, test.typ.ValueType(), reflect.TypeOf(val))
				}
			}
		})
	}
}

func TestStringString(t *testing.T) {
	tests := []struct {
		typ         sql.Type
		expectedStr string
	}{
		{MustCreateBinary(sqltypes.Binary, 10), "binary(10)"},
		{MustCreateBinary(sqltypes.Binary, charBinaryMax), fmt.Sprintf("binary(%v)", charBinaryMax)},
		{MustCreateBinary(sqltypes.Blob, 0), "tinyblob"},
		{MustCreateBinary(sqltypes.Blob, TinyTextBlobMax-1), "tinyblob"},
		{MustCreateBinary(sqltypes.Blob, TinyTextBlobMax), "tinyblob"},
		{MustCreateBinary(sqltypes.Blob, TinyTextBlobMax+1), "blob"},
		{MustCreateBinary(sqltypes.Blob, TextBlobMax-1), "blob"},
		{MustCreateBinary(sqltypes.Blob, TextBlobMax), "blob"},
		{MustCreateBinary(sqltypes.Blob, TextBlobMax+1), "mediumblob"},
		{MustCreateBinary(sqltypes.Blob, MediumTextBlobMax-1), "mediumblob"},
		{MustCreateBinary(sqltypes.Blob, MediumTextBlobMax), "mediumblob"},
		{MustCreateBinary(sqltypes.Blob, MediumTextBlobMax+1), "longblob"},
		{MustCreateBinary(sqltypes.Blob, LongTextBlobMax), "longblob"},
		{MustCreateString(sqltypes.Char, 10, sql.Collation_Default), "char(10)"},
		{MustCreateString(sqltypes.Char, charBinaryMax, sql.Collation_Default), fmt.Sprintf("char(%v)", charBinaryMax)},
		{MustCreateString(sqltypes.Text, 0, sql.Collation_Default), "tinytext"},
		{MustCreateString(sqltypes.Text, TinyTextBlobMax, sql.Collation_Default), "tinytext"},
		{MustCreateString(sqltypes.Text, TinyTextBlobMax+1, sql.Collation_Default), "text"},
		{MustCreateString(sqltypes.Text, TextBlobMax, sql.Collation_Default), "text"},
		{MustCreateString(sqltypes.Text, TextBlobMax+1, sql.Collation_Default), "mediumtext"},
		{MustCreateString(sqltypes.Text, MediumTextBlobMax, sql.Collation_Default), "mediumtext"},
		{MustCreateString(sqltypes.Text, MediumTextBlobMax+1, sql.Collation_Default), "longtext"},
		{MustCreateString(sqltypes.Text, LongTextBlobMax-1, sql.Collation_Default), "longtext"},
		{MustCreateString(sqltypes.Text, LongTextBlobMax, sql.Collation_Default), "longtext"},
		{MustCreateBinary(sqltypes.VarBinary, 10), "varbinary(10)"},
		{MustCreateBinary(sqltypes.VarBinary, varcharVarbinaryMax), fmt.Sprintf("varbinary(%v)", varcharVarbinaryMax)},
		{MustCreateString(sqltypes.VarChar, 10, sql.Collation_Default), "varchar(10)"},
		{MustCreateString(sqltypes.VarChar, varcharVarbinaryMax, sql.Collation_Default),
			fmt.Sprintf("varchar(%v)", varcharVarbinaryMax)},
		{MustCreateString(sqltypes.Char, 10, sql.Collation_Default.CharacterSet().BinaryCollation()),
			fmt.Sprintf("char(10) COLLATE %v", sql.Collation_Default.CharacterSet().BinaryCollation())},
		{MustCreateString(sqltypes.Char, 10, sql.Collation_utf16_general_ci), "char(10) CHARACTER SET utf16 COLLATE utf16_general_ci"},
		{MustCreateString(sqltypes.Text, 10, sql.Collation_ascii_general_ci), "tinytext CHARACTER SET ascii COLLATE ascii_general_ci"},
		{MustCreateString(sqltypes.VarChar, 10, sql.Collation_latin1_bin), "varchar(10) CHARACTER SET latin1 COLLATE latin1_bin"},
	}

	for _, test := range tests {
		t.Run(fmt.Sprintf("%v %v", test.typ, test.expectedStr), func(t *testing.T) {
			str := test.typ.String()
			assert.Equal(t, test.expectedStr, str)
		})
	}
}

func TestStringComparePadAttribute(t *testing.T) {
	// https://github.com/dolthub/dolt/issues/12503
	ctx := sql.NewEmptyContext()
	tests := []struct {
		name     string
		typ      sql.Type
		left     string
		right    string
		expected int
	}{
		{
			name:     "utf8mb4_0900_ai_ci NO PAD distinguishes trailing space",
			typ:      MustCreateString(sqltypes.Text, 100, sql.Collation_utf8mb4_0900_ai_ci),
			left:     "a",
			right:    "a ",
			expected: -1,
		},
		{
			name:     "utf8mb4_general_ci PAD SPACE ignores trailing space",
			typ:      MustCreateString(sqltypes.Text, 100, sql.Collation_utf8mb4_general_ci),
			left:     "a",
			right:    "a ",
			expected: 0,
		},
		{
			name:     "utf8mb4_bin PAD SPACE ignores trailing space",
			typ:      MustCreateString(sqltypes.VarChar, 100, sql.Collation_utf8mb4_bin),
			left:     "a",
			right:    "a ",
			expected: 0,
		},
		{
			name:     "CHAR NO PAD ignores trailing space",
			typ:      MustCreateString(sqltypes.Char, 100, sql.Collation_utf8mb4_0900_ai_ci),
			left:     "a",
			right:    "a ",
			expected: 0,
		},
		{
			name:     "VARBINARY distinguishes trailing space",
			typ:      MustCreateBinary(sqltypes.VarBinary, 100),
			left:     "a",
			right:    "a ",
			expected: -1,
		},
	}

	for _, test := range tests {
		t.Run(test.name, func(t *testing.T) {
			cmp, err := test.typ.Compare(ctx, test.left, test.right)
			require.NoError(t, err)
			assert.Equal(t, test.expected, cmp)
		})
	}
}

type bufferedStringWrapper struct {
	*testutils.MockStringWrapper
	payload         []byte
	unwrapIntoCalls int
}

func (b *bufferedStringWrapper) UnwrapBytesInto(_ context.Context, buf *sql.ByteBuffer) ([]byte, error) {
	b.unwrapIntoCalls++
	dst := buf.Reserve(len(b.payload))
	copy(dst, b.payload)
	return dst, nil
}

func TestStringTypeSQLWithBuffer(t *testing.T) {
	ctx := sql.NewEmptyContext()
	payload := strings.Repeat("hello world ", 1000)

	t.Run("text StringWrapper avoids ConvertToBytes copy", func(t *testing.T) {
		buf := sql.NewByteBuffer(4096)
		w := testutils.NewMockStringWrapper(payload)

		val, err := Text.(StringType).SQLWithBuffer(ctx, buf, w)
		require.NoError(t, err)
		require.Equal(t, payload, val.ToString())
	})

	t.Run("text BufferedBytesUnwrapper writes into ByteBuffer", func(t *testing.T) {
		buf := sql.NewByteBuffer(4096)
		w := &bufferedStringWrapper{
			MockStringWrapper: testutils.NewMockStringWrapper(payload),
			payload:           []byte(payload),
		}

		val, err := Text.(StringType).SQLWithBuffer(ctx, buf, w)
		require.NoError(t, err)
		require.Equal(t, 1, w.unwrapIntoCalls)
		require.Equal(t, payload, val.ToString())
	})

	t.Run("blob and varbinary handle wrappers and strings", func(t *testing.T) {
		buf := sql.NewByteBuffer(4096)
		w := &bufferedStringWrapper{
			MockStringWrapper: testutils.NewMockStringWrapper(payload),
			payload:           []byte(payload),
		}

		val, err := Blob.(StringType).SQLWithBuffer(ctx, buf, w)
		require.NoError(t, err)
		require.Equal(t, 1, w.unwrapIntoCalls)
		require.Equal(t, []byte(payload), val.Raw())

		val2, err := MustCreateBinary(sqltypes.VarBinary, 100).(StringType).SQLWithBuffer(ctx, buf, "abc")
		require.NoError(t, err)
		require.Equal(t, []byte("abc"), val2.Raw())

		val3, err := MustCreateBinary(sqltypes.Binary, 5).(StringType).SQLWithBuffer(ctx, buf, "abc")
		require.NoError(t, err)
		require.Equal(t, []byte("abc\x00\x00"), val3.Raw())
	})

	t.Run("ConvertToBytes StringWrapper preserves non-empty dest prefix", func(t *testing.T) {
		dest := append([]byte(nil), "prefix"...)
		w := testutils.NewMockStringWrapper("val")

		out, inRange, err := ConvertToBytes(ctx, w, Text, dest)
		require.NoError(t, err)
		require.Equal(t, sql.InRange, inRange)
		require.Equal(t, []byte("val"), out)
	})
}
