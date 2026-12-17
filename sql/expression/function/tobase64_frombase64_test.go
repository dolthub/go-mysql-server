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

func TestBase64(t *testing.T) {
	ctx := sql.NewEmptyContext()
	fTo := NewToBase64(ctx, expression.NewGetField(0, types.LongText, "", false))
	require.True(t, fTo.IsNullable(ctx))
	fFrom := NewFromBase64(ctx, expression.NewGetField(0, types.LongText, "", false))

	testCases := []struct {
		name     string
		row      sql.Row
		expected interface{}
		err      bool
	}{
		// Use a MySQL server to get expected values if updating/adding to this!
		{"null input", sql.NewRow(nil), nil, false},
		{"single_line", sql.NewRow([]byte("foo")), string("Zm9v"), false},
		{"multi_line", sql.NewRow(
			[]byte("Gallia est omnis divisa in partes tres, quarum unam " +
				"incolunt Belgae, aliam Aquitani, tertiam qui ipsorum lingua Celtae, " +
				"nostra Galli appellantur")),
			"R2FsbGlhIGVzdCBvbW5pcyBkaXZpc2EgaW4gcGFydGVzIHRyZXMsIHF1YXJ1bSB1bmFtIGluY29s\n" +
				"dW50IEJlbGdhZSwgYWxpYW0gQXF1aXRhbmksIHRlcnRpYW0gcXVpIGlwc29ydW0gbGluZ3VhIENl\n" +
				"bHRhZSwgbm9zdHJhIEdhbGxpIGFwcGVsbGFudHVy", false},
		{"empty_input", sql.NewRow([]byte{}), string(""), false},
		{"symbols", sql.NewRow([]byte("!@#$% %^&*()_+\r\n\t{};")), string("IUAjJCUgJV4mKigpXysNCgl7fTs="),
			false},
	}

	for _, tt := range testCases {
		t.Run(tt.name, func(t *testing.T) {
			t.Helper()
			require := require.New(t)
			ctx := sql.NewContextWithVariables(t.Context(), variables.NewEngineVariables())
			v, err := fTo.Eval(ctx, tt.row)

			if tt.err {
				require.Error(err)
			} else {
				require.NoError(err)
				require.Equal(tt.expected, v)

				ctx = sql.NewEmptyContext()
				v2, err := fFrom.Eval(ctx, sql.NewRow(v))
				require.NoError(err)
				require.Equal(sql.NewRow(v2), tt.row)
			}
		})
	}
}

func TestToBase64MaxAllowedPacket(t *testing.T) {
	const maxPacket = 1024
	testCases := []struct {
		name      string
		input     string
		expectLen int
		warn      bool
	}{
		{"empty input", "", 0, false},
		{"under limit with newlines", strings.Repeat("a", 756), 1021, false},
		{"over limit by one byte", strings.Repeat("a", 757), -1, true},
		{"base64 fits but newlines push over limit", strings.Repeat("a", 768), -1, true},
	}

	for _, tt := range testCases {
		t.Run(tt.name, func(t *testing.T) {
			require := require.New(t)
			ctx := sql.NewContextWithVariables(t.Context(), variables.NewEngineVariables())
			require.NoError(ctx.SetSessionVariable(ctx, sql.MaxAllowedPacketSessionVar, int64(maxPacket)))

			f := NewToBase64(ctx, expression.NewLiteral(tt.input, types.LongText))
			v, err := f.Eval(ctx, nil)
			require.NoError(err)

			if tt.warn {
				require.Nil(v)
				require.Len(ctx.Warnings(), 1)
				require.Equal(1301, ctx.Warnings()[0].Code)
				require.Equal("Result of to_base64() was larger than max_allowed_packet (1024) - truncated", ctx.Warnings()[0].Message)
			} else {
				require.Empty(ctx.Warnings())
				str, ok := v.(string)
				require.True(ok)
				require.Len(str, tt.expectLen)
			}
		})
	}
}
