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
	"strings"
	"testing"

	"github.com/stretchr/testify/require"

	"github.com/dolthub/go-mysql-server/sql"
	"github.com/dolthub/go-mysql-server/sql/expression"
	"github.com/dolthub/go-mysql-server/sql/types"
	"github.com/dolthub/go-mysql-server/sql/variables"
)

func TestReverse(t *testing.T) {
	f := NewReverse(sql.NewEmptyContext(), expression.NewGetField(0, types.LongText, "", false))
	testCases := []struct {
		name     string
		row      sql.Row
		expected interface{}
		err      bool
	}{
		{"null input", sql.NewRow(nil), nil, false},
		{"empty string", sql.NewRow(""), "", false},
		{"handles numbers as strings", sql.NewRow(123), "321", false},
		{"valid string", sql.NewRow("foobar"), "raboof", false},
	}
	for _, tt := range testCases {
		t.Run(tt.name, func(t *testing.T) {
			t.Helper()
			require := require.New(t)
			ctx := sql.NewEmptyContext()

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

func TestRepeat(t *testing.T) {
	f := NewRepeat(
		sql.NewEmptyContext(),
		expression.NewGetField(0, types.LongText, "", false),
		expression.NewGetField(1, types.Int32, "", false),
	)
	require.True(t, f.IsNullable(sql.NewEmptyContext()))

	testCases := []struct {
		name     string
		row      sql.Row
		expected interface{}
		err      bool
	}{
		{"null input", sql.NewRow(nil), nil, false},
		{"empty string", sql.NewRow("", 2), "", false},
		{"count is zero", sql.NewRow("foo", 0), "", false},
		{"count is negative", sql.NewRow("foo", -2), "foo", true},
		{"valid string", sql.NewRow("foobar", 2), "foobarfoobar", false},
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

func TestReplace(t *testing.T) {
	f := NewReplace(
		sql.NewEmptyContext(),
		expression.NewGetField(0, types.LongText, "", false),
		expression.NewGetField(1, types.LongText, "", false),
		expression.NewGetField(2, types.LongText, "", false),
	)
	require.True(t, f.IsNullable(sql.NewEmptyContext()))

	testCases := []struct {
		name     string
		row      sql.Row
		expected interface{}
		err      bool
	}{
		{"null inputs", sql.NewRow(nil), nil, false},
		{"empty str", sql.NewRow("", "foo", "bar"), "", false},
		{"empty fromStr", sql.NewRow("foobarfoobar", "", "car"), "foobarfoobar", false},
		{"empty toStr", sql.NewRow("foobarfoobar", "bar", ""), "foofoo", false},
		{"valid strings", sql.NewRow("foobarfoobar", "bar", "car"), "foocarfoocar", false},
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

func TestReplaceMaxAllowedPacket(t *testing.T) {
	const maxPacket = 1024
	testCases := []struct {
		name     string
		str      string
		fromStr  string
		toStr    string
		expected interface{}
		warn     bool
	}{
		{"exactly at limit", strings.Repeat("a", 512), "a", "bb", strings.Repeat("b", 1024), false},
		{"over limit by one byte", strings.Repeat("a", 512) + "c", "a", "bb", nil, true},
		{"multibyte expansion at limit", strings.Repeat("a", 512), "a", "\xc3\xa9", strings.Repeat("\xc3\xa9", 512), false},
		{"multibyte expansion over limit", strings.Repeat("a", 512) + "c", "a", "\xc3\xa9", nil, true},
		{"no match within limit", strings.Repeat("a", 1024), "z", "bbbb", strings.Repeat("a", 1024), false},
		{"shrinking replacement", strings.Repeat("ab", 512), "ab", "c", strings.Repeat("c", 512), false},
		{"empty fromStr within limit", strings.Repeat("a", 1024), "", "bb", strings.Repeat("a", 1024), false},
	}

	for _, tt := range testCases {
		t.Run(tt.name, func(t *testing.T) {
			require := require.New(t)
			ctx := sql.NewContextWithVariables(t.Context(), variables.NewEngineVariables())
			require.NoError(ctx.SetSessionVariable(ctx, sql.MaxAllowedPacketSessionVar, int64(maxPacket)))

			f := NewReplace(
				ctx,
				expression.NewLiteral(tt.str, types.LongText),
				expression.NewLiteral(tt.fromStr, types.LongText),
				expression.NewLiteral(tt.toStr, types.LongText),
			)
			v, err := f.Eval(ctx, nil)
			require.NoError(err)
			require.Equal(tt.expected, v)

			if tt.warn {
				require.Len(ctx.Warnings(), 1)
				require.Equal(1301, ctx.Warnings()[0].Code)
				require.Equal("Result of replace() was larger than max_allowed_packet (1024) - truncated", ctx.Warnings()[0].Message)
			} else {
				require.Empty(ctx.Warnings())
			}
		})
	}
}
