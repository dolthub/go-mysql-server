// Copyright 2020-2024 Dolthub, Inc.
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
	"strings"
	"testing"

	"github.com/stretchr/testify/require"

	"github.com/dolthub/go-mysql-server/sql"
	"github.com/dolthub/go-mysql-server/sql/expression"
	"github.com/dolthub/go-mysql-server/sql/types"
	"github.com/dolthub/go-mysql-server/sql/variables"
)

func TestInsert(t *testing.T) {
	f := NewInsert(
		sql.NewEmptyContext(),
		expression.NewGetField(0, types.LongText, "", false),
		expression.NewGetField(1, types.Int64, "", false),
		expression.NewGetField(2, types.Int64, "", false),
		expression.NewGetField(3, types.LongText, "", false),
	)
	require.True(t, f.IsNullable(sql.NewEmptyContext()))

	testCases := []struct {
		name     string
		row      sql.Row
		expected interface{}
		err      bool
	}{
		{"null str", sql.NewRow(nil, 1, 2, "new"), nil, false},
		{"null pos", sql.NewRow("hello", nil, 2, "new"), nil, false},
		{"null length", sql.NewRow("hello", 1, nil, "new"), nil, false},
		{"null newStr", sql.NewRow("hello", 1, 2, nil), nil, false},
		{"empty string", sql.NewRow("", 1, 2, "new"), "", false},
		{"position is 0", sql.NewRow("hello", 0, 2, "new"), "hello", false},
		{"position is negative", sql.NewRow("hello", -1, 2, "new"), "hello", false},
		{"negative length", sql.NewRow("hello", 1, -1, "new"), "new", false},
		{"position beyond string length", sql.NewRow("hello", 10, 2, "new"), "hello", false},
		{"normal insertion", sql.NewRow("hello", 2, 2, "xyz"), "hxyzlo", false},
		{"insert at beginning", sql.NewRow("hello", 1, 2, "xyz"), "xyzllo", false},
		{"insert at end", sql.NewRow("hello", 5, 1, "xyz"), "hellxyz", false},
		{"replace entire string", sql.NewRow("hello", 1, 5, "world"), "world", false},
		{"length exceeds string", sql.NewRow("hello", 3, 10, "world"), "heworld", false},
		{"empty replacement", sql.NewRow("hello", 2, 2, ""), "hlo", false},
		{"zero length", sql.NewRow("hello", 3, 0, "xyz"), "hexyzllo", false},
		{"negative length from middle", sql.NewRow("hello", 3, -1, "xyz"), "hexyz", false},
		{"negative length from beginning", sql.NewRow("hello", 1, -5, "xyz"), "xyz", false},
		{"large positive length", sql.NewRow("hello", 2, 100, "xyz"), "hxyz", false},
		{"length exactly matches remaining", sql.NewRow("hello", 3, 3, "xyz"), "hexyz", false},
		// https://github.com/dolthub/go-mysql-server/issues/4050
		{"multibyte replace", sql.NewRow("héllo", 2, 1, "X"), "hXllo", false},
		{"multibyte position after multibyte char", sql.NewRow("héllo", 5, 1, "X"), "héllX", false},
		{"multibyte negative length", sql.NewRow("héllo", 3, -1, "ö"), "héö", false},
		{"multibyte cjk", sql.NewRow("日本語テキスト", 3, 2, "ab"), "日本abキスト", false},
		{"multibyte position beyond character length", sql.NewRow("héllo", 7, 1, "X"), "héllo", false},
	}

	for _, tt := range testCases {
		t.Run(tt.name, func(t *testing.T) {
			t.Helper()
			require := require.New(t)
			ctx := sql.NewContextWithVariables(t.Context(), variables.NewEngineVariables())

			v, err := f.Eval(ctx, tt.row)
			if tt.err {
				require.Error(err)
			} else {
				require.NoError(err)
				require.Equal(tt.expected, v)
			}
		})
	}
}

func TestInsertMaxAllowedPacket(t *testing.T) {
	const maxPacket = 1024
	testCases := []struct {
		name     string
		str      string
		pos      int64
		length   int64
		newStr   string
		expected interface{}
		warn     bool
	}{
		{"exactly at limit", strings.Repeat("a", 512), 1, 0, strings.Repeat("b", 512), strings.Repeat("b", 512) + strings.Repeat("a", 512), false},
		{"over limit by one byte", strings.Repeat("a", 512), 1, 0, strings.Repeat("b", 513), nil, true},
		{"replace slice at limit", strings.Repeat("a", 600), 1, 100, strings.Repeat("b", 524), strings.Repeat("b", 524) + strings.Repeat("a", 500), false},
		{"replace slice over limit", strings.Repeat("a", 600), 1, 100, strings.Repeat("b", 525), nil, true},
		{"negative length at limit", strings.Repeat("a", 600), 100, -1, strings.Repeat("b", 925), strings.Repeat("a", 99) + strings.Repeat("b", 925), false},
		{"negative length over limit", strings.Repeat("a", 600), 100, -1, strings.Repeat("b", 926), nil, true},
		{"position out of bounds does not warn", strings.Repeat("a", 600), 999, 0, strings.Repeat("b", 600), strings.Repeat("a", 600), false},
		{"position zero does not warn", strings.Repeat("a", 600), 0, 0, strings.Repeat("b", 600), strings.Repeat("a", 600), false},
		{"multibyte at limit", strings.Repeat("a", 512), 1, 0, strings.Repeat("\xc3\xa9", 256), strings.Repeat("\xc3\xa9", 256) + strings.Repeat("a", 512), false},
		{"multibyte over limit", strings.Repeat("a", 512), 1, 0, strings.Repeat("\xc3\xa9", 257), nil, true},
	}

	for _, tt := range testCases {
		t.Run(tt.name, func(t *testing.T) {
			require := require.New(t)
			ctx := sql.NewContextWithVariables(t.Context(), variables.NewEngineVariables())
			require.NoError(ctx.SetSessionVariable(ctx, sql.MaxAllowedPacketSessionVar, int64(maxPacket)))

			f := NewInsert(
				ctx,
				expression.NewLiteral(tt.str, types.LongText),
				expression.NewLiteral(tt.pos, types.Int64),
				expression.NewLiteral(tt.length, types.Int64),
				expression.NewLiteral(tt.newStr, types.LongText),
			)
			v, err := f.Eval(ctx, nil)
			require.NoError(err)
			require.Equal(tt.expected, v)

			if tt.warn {
				require.Len(ctx.Warnings(), 1)
				require.Equal(1301, ctx.Warnings()[0].Code)
				require.Equal("Result of insert() was larger than max_allowed_packet (1024) - truncated", ctx.Warnings()[0].Message)
			} else {
				require.Empty(ctx.Warnings())
			}
		})
	}
}
