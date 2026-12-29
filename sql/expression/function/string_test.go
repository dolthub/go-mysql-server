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
	"fmt"
	"math"
	"strings"
	"testing"
	"time"

	"github.com/stretchr/testify/require"

	"github.com/dolthub/go-mysql-server/sql"
	"github.com/dolthub/go-mysql-server/sql/expression"
	"github.com/dolthub/go-mysql-server/sql/types"
	"github.com/dolthub/go-mysql-server/sql/variables"
	"github.com/dolthub/go-mysql-server/testutils"
)

func TestAsciiFunc(t *testing.T) {
	f := sql.Function1{Name: "ascii", Fn: NewAscii}
	tf := NewTestFactory(f.Fn)
	tf.AddSucceeding(nil, nil)
	tf.AddSucceeding(uint8(0), "")
	tf.AddSucceeding(uint8(115), "string")
	tf.AddSucceeding(uint8(49), true)
	tf.AddSucceeding(uint8(50), time.Date(2020, 1, 1, 0, 0, 0, 0, time.UTC))
	tf.AddSignedVariations(uint8(48), 0)
	tf.AddUnsignedVariations(uint8(48), 0)
	tf.AddFloatVariations(uint8(54), 6.0)
	tf.Test(t, nil, nil)
}

func TestOrdFunc(t *testing.T) {
	f := sql.Function1{Name: "ord", Fn: NewOrd}
	tf := NewTestFactory(f.Fn)
	tf.AddSucceeding(nil, nil)
	tf.AddSucceeding(int64(0), "")
	tf.AddSucceeding(int64(115), "string")
	tf.AddSucceeding(int64(49826), "¢")
	tf.AddSucceeding(int64(49838), "®®")
	tf.AddSucceeding(int64(49), true)
	tf.AddSucceeding(int64(50), time.Date(2020, 1, 1, 0, 0, 0, 0, time.UTC))
	tf.AddSignedVariations(int64(48), 0)
	tf.AddUnsignedVariations(int64(48), 0)
	tf.AddFloatVariations(int64(54), 6.0)
	tf.Test(t, nil, nil)
}

func TestAsciiAndOrdUnwrapStrings(t *testing.T) {
	ctx := sql.NewEmptyContext()
	wrapped := expression.NewLiteral(testutils.NewMockStringWrapper("string"), types.LongText)

	ascii, err := NewAscii(ctx, wrapped).Eval(ctx, nil)
	require.NoError(t, err)
	require.Equal(t, uint8(115), ascii)

	ord, err := NewOrd(ctx, wrapped).Eval(ctx, nil)
	require.NoError(t, err)
	require.Equal(t, int64(115), ord)
}

func TestHexFunc(t *testing.T) {
	f := sql.Function1{Name: "hex", Fn: NewHex}
	tf := NewTestFactory(f.Fn)
	tf.AddSucceeding(nil, nil)
	tf.AddSucceeding("8F", []byte("\x8f"))
	tf.AddSignedVariations("FFFFFFFFFFFFFFFF", -1)
	tf.AddUnsignedVariations("5", 5)
	tf.AddFloatVariations("5", 4.5)
	tf.AddFloatVariations("5", 5.4)
	tf.AddSucceeding("FFFFFFFFFFFFFFFF", uint64(math.MaxUint64))
	tf.AddSucceeding("74657374", "test")
	tf.AddSignedVariations("FFFFFFFFFFFFFFF0", -16)
	tf.AddSignedVariations("FFFFFFFFFFFFFF00", -256)
	tf.AddSignedVariations("FFFFFFFFFFFFFE00", -512)
	tf.AddFloatVariations("FFFFFFFFFFFFFFFF", -0.5)
	tf.AddFloatVariations("FFFFFFFFFFFFFFFF", -1.4)
	tf.AddSucceeding("323032302D30322D30342031343A31303A33322E353030303030", time.Date(2020, 2, 4, 14, 10, 32, 500000000, time.UTC))
	tf.AddSucceeding("323032302D30322D30342031343A31303A33322E303030353030", time.Date(2020, 2, 4, 14, 10, 32, 500000, time.UTC))
	tf.AddSucceeding("323032302D30322D30342031343A31303A33322E303030303035", time.Date(2020, 2, 4, 14, 10, 32, 5000, time.UTC))
	tf.AddSucceeding("323032302D30322D30342031343A31303A33322E303030303030", time.Date(2020, 2, 4, 14, 10, 32, 500, time.UTC))

	tf.Test(t, nil, nil)
}

func TestUnhexFunc(t *testing.T) {
	f := sql.Function1{Name: "unhex", Fn: NewUnhex}
	tf := NewTestFactory(f.Fn)
	tf.AddSucceeding(nil, nil)
	tf.AddSucceeding([]byte("MySQL"), "4D7953514C")
	tf.AddSucceeding([]byte{0x1, 0x23, 0x45, 0x67, 0x89, 0xab, 0xcd, 0xef}, "0123456789abcdef")
	tf.AddSucceeding([]byte{0x8f}, "8F")
	tf.AddSucceeding([]byte{0x8f}, "8f")
	tf.AddSucceeding([]byte{0x0b}, "B")
	tf.AddSucceeding(nil, "gh")
	tf.AddSignedVariations([]byte{0x35}, 35)
	tf.AddSignedVariations([]byte{0x01}, 1)
	tf.AddSignedVariations(nil, -1)
	tf.AddUnsignedVariations([]byte{0x35}, 35)
	tf.AddFloatVariations(nil, 35.5)
	tf.AddSucceeding(nil, time.Now())

	tf.Test(t, nil, nil)
}

func TestHexRoundTrip(t *testing.T) {
	tests := []struct {
		val interface{}
		typ sql.Type
		out string
	}{
		{"1B", types.Text, "1B"},
		{"C", types.Text, "0C"},
		{"8F", types.Text, "8F"},
		{"ABCD", types.Text, "ABCD"},
		{int64(1), types.Int64, "01"},
		{int8(11), types.Int64, "11"},
		{uint16(375), types.Int64, "0375"},
	}

	for _, test := range tests {
		t.Run(fmt.Sprintf("%v %s", test.val, test.typ.String()), func(t *testing.T) {
			lit := expression.NewLiteral(test.val, test.typ)
			ctx := sql.NewEmptyContext()
			f := NewHex(ctx, NewUnhex(ctx, lit))
			res, err := f.Eval(sql.NewEmptyContext(), nil)
			require.NoError(t, err)
			require.Equal(t, test.out, res)
		})
	}
}

func TestBinFunc(t *testing.T) {
	f := sql.Function1{Name: "bin", Fn: NewBin}
	tf := NewTestFactory(f.Fn)
	tf.AddSucceeding(nil, nil)
	tf.AddSucceeding("1100", "12")
	tf.AddSucceeding("0", "TEST")
	tf.AddSucceeding("11111100100", time.Date(2020, 1, 1, 0, 0, 0, 0, time.UTC))
	tf.AddSignedVariations("1100", 12)
	tf.AddUnsignedVariations("1100", 12)
	tf.AddFloatVariations("1100", 12.5)
	tf.AddSignedVariations("1111111111111111111111111111111111111111111111111111111111110100", -12)
	tf.AddFloatVariations("1111111111111111111111111111111111111111111111111111111111110100", -12.5)
	tf.Test(t, nil, nil)
}

func TestBitLength(t *testing.T) {
	f := sql.Function1{Name: "bit_length", Fn: NewBitlength}
	tf := NewTestFactory(f.Fn)
	tf.AddSucceeding(nil, nil)
	tf.AddSucceeding(32, "test")
	tf.AddSucceeding(8, true)
	tf.AddSucceeding(8, 0)
	tf.AddSucceeding(16, 10)
	tf.AddSucceeding(24, -10)
	tf.Test(t, nil, nil)
}

func TestQuote(t *testing.T) {
	ctx := sql.NewContextWithVariables(t.Context(), variables.NewEngineVariables())
	f := sql.Function1{Name: "quote", Fn: NewQuote}
	tf := NewTestFactory(f.Fn)
	tf.AddSucceeding(nil, nil)
	tf.AddSucceeding("'test'", "test")
	tf.AddSucceeding("'0'", false)
	tf.AddSucceeding("'1'", true)
	tf.AddSucceeding("'12345'", 12345)
	tf.AddSucceeding("'\\\\, \\', \\0, \\\032'", "\\, ', \000, \032")
	tf.Test(t, ctx, nil)
}

func TestQuoteMaxAllowedPacket(t *testing.T) {
	const maxPacket = 1024
	emptyCtx := sql.NewEmptyContext()
	require.True(t, NewQuote(emptyCtx, expression.NewGetField(0, types.LongText, "s", false)).IsNullable(emptyCtx))

	testCases := []struct {
		name      string
		input     string
		expectLen int
		warn      bool
	}{
		{"plain string at limit", strings.Repeat("a", 1022), 1024, false},
		{"plain string over limit", strings.Repeat("a", 1023), -1, true},
		{"single quotes at limit", strings.Repeat("'", 511), 1024, false},
		{"single quotes over limit", strings.Repeat("'", 512), -1, true},
		{"backslashes at limit", strings.Repeat("\\", 511), 1024, false},
		{"backslashes over limit", strings.Repeat("\\", 512), -1, true},
		{"null bytes at limit", strings.Repeat("\x00", 511), 1024, false},
		{"null bytes over limit", strings.Repeat("\x00", 512), -1, true},
		{"ctrl-z at limit", strings.Repeat("\032", 511), 1024, false},
		{"ctrl-z over limit", strings.Repeat("\032", 512), -1, true},
	}

	for _, tt := range testCases {
		t.Run(tt.name, func(t *testing.T) {
			require := require.New(t)
			ctx := sql.NewContextWithVariables(t.Context(), variables.NewEngineVariables())
			require.NoError(ctx.SetSessionVariable(ctx, sql.MaxAllowedPacketSessionVar, int64(maxPacket)))

			f := NewQuote(ctx, expression.NewLiteral(tt.input, types.LongText))
			v, err := f.Eval(ctx, nil)
			require.NoError(err)

			if tt.warn {
				require.Nil(v)
				require.Len(ctx.Warnings(), 1)
				require.Equal(1301, ctx.Warnings()[0].Code)
				require.Equal("Result of quote() was larger than max_allowed_packet (1024) - truncated", ctx.Warnings()[0].Message)
			} else {
				require.Empty(ctx.Warnings())
				str, ok := v.(string)
				require.True(ok)
				require.Len(str, tt.expectLen)
			}
		})
	}
}
