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

func TestConcat(t *testing.T) {
	t.Run("concat multiple arguments", func(t *testing.T) {
		require := require.New(t)
		f, err := NewConcat(sql.NewEmptyContext(), expression.NewLiteral("foo", types.LongText),
			expression.NewLiteral(5, types.LongText),
			expression.NewLiteral(true, types.Boolean),
		)
		require.NoError(err)

		v, err := f.Eval(sql.NewContextWithVariables(t.Context(), variables.NewEngineVariables()), nil)
		require.NoError(err)
		require.Equal("foo51", v)
	})

	t.Run("some argument is nil", func(t *testing.T) {
		require := require.New(t)
		f, err := NewConcat(sql.NewEmptyContext(), expression.NewLiteral("foo", types.LongText),
			expression.NewLiteral(nil, types.LongText),
			expression.NewLiteral(true, types.Boolean),
		)
		require.NoError(err)

		v, err := f.Eval(sql.NewContextWithVariables(t.Context(), variables.NewEngineVariables()), nil)
		require.NoError(err)
		require.Equal(nil, v)
	})
}

func TestConcatMaxAllowedPacket(t *testing.T) {
	const maxPacket = 1024
	lit := func(v interface{}) sql.Expression { return expression.NewLiteral(v, types.LongText) }
	testCases := []struct {
		name     string
		args     []sql.Expression
		expected interface{}
		warn     bool
	}{
		{"under limit", []sql.Expression{lit(strings.Repeat("a", 500)), lit(strings.Repeat("b", 500))}, strings.Repeat("a", 500) + strings.Repeat("b", 500), false},
		{"exactly at limit", []sql.Expression{lit(strings.Repeat("a", 1000)), lit(strings.Repeat("b", 24))}, strings.Repeat("a", 1000) + strings.Repeat("b", 24), false},
		{"over limit", []sql.Expression{lit(strings.Repeat("a", 1000)), lit(strings.Repeat("b", 25))}, nil, true},
		{"multi-byte at limit", []sql.Expression{lit(strings.Repeat("é", 500)), lit(strings.Repeat("é", 12))}, strings.Repeat("é", 512), false},
		{"multi-byte over limit counts bytes", []sql.Expression{lit(strings.Repeat("é", 512)), lit("x")}, nil, true},
		{"null argument after limit exceeded warns", []sql.Expression{lit(strings.Repeat("a", 1000)), lit(strings.Repeat("b", 25)), lit(nil)}, nil, true},
		{"null argument before limit exceeded does not warn", []sql.Expression{lit(strings.Repeat("a", 1000)), lit(nil), lit(strings.Repeat("b", 25))}, nil, false},
	}

	for _, tt := range testCases {
		t.Run(tt.name, func(t *testing.T) {
			require := require.New(t)
			ctx := sql.NewContextWithVariables(t.Context(), variables.NewEngineVariables())
			require.NoError(ctx.SetSessionVariable(ctx, sql.MaxAllowedPacketSessionVar, int64(maxPacket)))

			f, err := NewConcat(ctx, tt.args...)
			require.NoError(err)
			v, err := f.Eval(ctx, nil)
			require.NoError(err)
			require.Equal(tt.expected, v)

			if tt.warn {
				require.Len(ctx.Warnings(), 1)
				require.Equal(1301, ctx.Warnings()[0].Code)
				require.Equal("Result of concat() was larger than max_allowed_packet (1024) - truncated", ctx.Warnings()[0].Message)
			} else {
				require.Empty(ctx.Warnings())
			}
		})
	}
}

func TestNewConcat(t *testing.T) {
	require := require.New(t)

	_, err := NewConcat(sql.NewEmptyContext(), expression.NewLiteral(nil, types.LongText))
	require.NoError(err)

	_, err = NewConcat(sql.NewEmptyContext(), expression.NewLiteral(nil, types.LongText), expression.NewLiteral(nil, types.Int64))
	require.NoError(err)

	_, err = NewConcat(
		sql.NewEmptyContext(),
		expression.NewLiteral(nil, types.LongText),
		expression.NewLiteral(nil, types.Boolean),
		expression.NewLiteral(nil, types.Int64),
		expression.NewLiteral(nil, types.LongText),
	)
	require.NoError(err)
}
