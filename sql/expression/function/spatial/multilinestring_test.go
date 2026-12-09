// Copyright 2020-2022 Dolthub, Inc.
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

package spatial

import (
	"testing"

	"github.com/stretchr/testify/require"

	"github.com/dolthub/go-mysql-server/sql"
	"github.com/dolthub/go-mysql-server/sql/expression"
	"github.com/dolthub/go-mysql-server/sql/types"
)

func TestMultiLineString(t *testing.T) {
	line1 := types.LineString{
		Points: []types.Point{
			{X: 0, Y: 0},
			{X: 1, Y: 1},
		},
	}
	line2 := types.LineString{
		Points: []types.Point{
			{X: 0, Y: 0},
			{X: 1, Y: 0},
		},
	}
	line3 := types.LineString{
		Points: []types.Point{
			{X: 0, Y: 0},
			{X: 1, Y: 0},
			{X: 1, Y: 1},
		},
	}
	tests := []struct {
		name string
		args []sql.Expression
		exp  any
		err  error
	}{
		{
			name: "create valid multilinestring",
			args: []sql.Expression{
				expression.NewLiteral(line1, types.LineStringType{}),
			},
			exp: types.MultiLineString{
				Lines: []types.LineString{
					line1,
				},
			},
		},
		{
			name: "create valid multilinestring with multiple linestrings",
			args: []sql.Expression{
				expression.NewLiteral(line1, types.LineStringType{}),
				expression.NewLiteral(line2, types.LineStringType{}),
				expression.NewLiteral(line3, types.LineStringType{}),
			},
			exp: types.MultiLineString{
				Lines: []types.LineString{
					line1,
					line2,
					line3,
				},
			},
		},
		{
			name: "invalid multilinestring with null",
			args: []sql.Expression{
				expression.NewLiteral(nil, types.Null),
			},
			err: sql.ErrIllegalGISValue.New("NULL"),
		},
	}

	ctx := sql.NewEmptyContext()
	for _, test := range tests {
		t.Run(test.name, func(t *testing.T) {
			f, err := NewMultiLineString(ctx, test.args...)
			require.NoError(t, err)

			res, err := f.Eval(ctx, nil)
			if test.err != nil {
				require.EqualError(t, err, test.err.Error())
				return
			}
			require.NoError(t, err)
			require.Equal(t, test.exp, res)
		})
	}
}
