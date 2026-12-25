// Copyright 2024 Dolthub, Inc.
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

func TestSpace(t *testing.T) {
	tests := []struct {
		name string
		arg  sql.Expression
		exp  interface{}
		err  bool
		skip bool
	}{
		{
			name: "null argument",
			arg:  nil,
			exp:  nil,
			err:  false,
		},
		{
			name: "zero",
			arg:  expression.NewLiteral(int64(0), types.Int64),
			exp:  "",
			err:  false,
		},
		{
			name: "one",
			arg:  expression.NewLiteral(int64(1), types.Int64),
			exp:  " ",
			err:  false,
		},
		{
			name: "ten",
			arg:  expression.NewLiteral(int64(10), types.Int64),
			exp:  "          ",
			err:  false,
		},
		{
			name: "negative",
			arg:  expression.NewLiteral(int64(-1), types.Int64),
			exp:  "",
			err:  false,
		},
		{
			name: "float32 rounds down",
			arg:  expression.NewLiteral(float32(1.1), types.Float32),
			exp:  " ",
			err:  false,
		},
		{
			name: "float64 rounds down",
			arg:  expression.NewLiteral(1.1, types.Float64),
			exp:  " ",
			err:  false,
		},
		{
			name: "decimal rounds down",
			arg:  expression.NewLiteral(types.DecimalFromFloat64(1.1), types.DecimalType_{}),
			exp:  " ",
			err:  false,
		},
		{
			name: "float32 rounds up",
			arg:  expression.NewLiteral(float32(1.99), types.Float32),
			exp:  "  ",
			err:  false,
		},
		{
			name: "float64 rounds up",
			arg:  expression.NewLiteral(1.99, types.Float64),
			exp:  "  ",
			err:  false,
		},
		{
			name: "decimal rounds up",
			arg:  expression.NewLiteral(types.DecimalFromFloat64(1.99), types.DecimalType_{}),
			exp:  "  ",
			err:  false,
		},
		{
			name: "negative float32 is 0",
			arg:  expression.NewLiteral(float32(-12.34), types.Float32),
			exp:  "",
			err:  false,
		},
		{
			name: "negative float64 is 0",
			arg:  expression.NewLiteral(-12.34, types.Float64),
			exp:  "",
			err:  false,
		},
		{
			name: "negative decimal is 0",
			arg:  expression.NewLiteral(types.DecimalFromFloat64(-12.34), types.DecimalType_{}),
			exp:  "",
			err:  false,
		},
		{
			name: "empty string is 0",
			arg:  expression.NewLiteral("notanumber", types.Text),
			exp:  "",
			err:  false,
		},
		{
			name: "numerical string",
			arg:  expression.NewLiteral("10", types.Text),
			exp:  "          ",
			err:  false,
		},
		{
			// we don't do truncation yet
			// https://github.com/dolthub/dolt/issues/7302
			name: "scientific string is truncated",
			arg:  expression.NewLiteral("1e1", types.Text),
			exp:  "",
			err:  false,
			skip: true,
		},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			if tt.skip {
				t.Skip()
			}

			ctx := sql.NewContextWithVariables(t.Context(), variables.NewEngineVariables())
			f := NewSpace(ctx, tt.arg)

			res, err := f.Eval(ctx, nil)
			if tt.err {
				require.Error(t, err)
				return
			}

			require.NoError(t, err)
			require.Equal(t, tt.exp, res)
		})
	}
}

func TestSpaceBoundedAllocations(t *testing.T) {
	const count = 100_000
	ctx := sql.NewContextWithVariables(t.Context(), variables.NewEngineVariables())
	f := NewSpace(ctx, expression.NewLiteral(int64(count), types.Int64))

	res, err := f.Eval(ctx, nil)
	require.NoError(t, err)
	spaces, ok := res.(string)
	require.True(t, ok)
	require.Equal(t, strings.Repeat(" ", count), spaces)

	allocations := testing.AllocsPerRun(1, func() {
		_, err := f.Eval(ctx, nil)
		require.NoError(t, err)
	})
	// A linear construction should not allocate once per output byte.
	require.Less(t, allocations, float64(count)/100)
}

func TestSpaceIsNullable(t *testing.T) {
	ctx := sql.NewEmptyContext()
	f := NewSpace(ctx, expression.NewGetField(0, types.Int64, "n", false))
	require.True(t, f.IsNullable(ctx))
}
