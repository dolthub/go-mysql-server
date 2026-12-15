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

package spatial

import (
	"testing"

	"github.com/stretchr/testify/require"

	"github.com/dolthub/go-mysql-server/sql"
	"github.com/dolthub/go-mysql-server/sql/expression"
	"github.com/dolthub/go-mysql-server/sql/types"
)

func TestPolygon(t *testing.T) {
	point00 := types.Point{X: 0, Y: 0}
	point01 := types.Point{X: 0, Y: 1}
	point10 := types.Point{X: 1, Y: 0}
	point11 := types.Point{X: 1, Y: 1}
	triangle1 := types.Polygon{
		Lines: []types.LineString{
			{
				Points: []types.Point{
					point00,
					point10,
					point11,
					point00,
				},
			},
		},
	}
	triangle2 := types.Polygon{
		Lines: []types.LineString{
			{
				Points: []types.Point{
					point00,
					point11,
					point10,
					point00,
				},
			},
		},
	}
	square := types.Polygon{
		Lines: []types.LineString{
			{
				Points: []types.Point{
					point00,
					point10,
					point11,
					point01,
					point00,
				},
			},
		},
	}

	tests := []struct {
		name string
		args []sql.Expression
		exp  any
		err  error
	}{
		{
			name: "create valid polygon",
			args: []sql.Expression{
				expression.NewLiteral(triangle1.Lines[0], types.LineStringType{}),
			},
			exp: triangle1,
		},
		{
			name: "create valid polygon with multiple linestrings",
			args: []sql.Expression{
				expression.NewLiteral(triangle1.Lines[0], types.LineStringType{}),
				expression.NewLiteral(triangle2.Lines[0], types.LineStringType{}),
				expression.NewLiteral(square.Lines[0], types.LineStringType{}),
			},
			exp: types.Polygon{
				Lines: []types.LineString{
					triangle1.Lines[0],
					triangle2.Lines[0],
					square.Lines[0],
				},
			},
		},
		{
			name: "create invalid using invalid linestring",
			args: []sql.Expression{
				expression.NewLiteral(
					types.LineString{
						Points: []types.Point{
							point00,
						},
					},
					types.LineStringType{},
				),
			},
			err: sql.ErrInvalidGISData.New("polygon"),
		},
		{
			name: "create invalid using non-linearring linestring",
			args: []sql.Expression{
				expression.NewLiteral(
					types.LineString{
						Points: []types.Point{
							point00,
							point00,
						},
					},
					types.LineStringType{},
				),
			},
			err: sql.ErrInvalidGISData.New("polygon"),
		},
		{
			name: "invalid linestring with null",
			args: []sql.Expression{
				expression.NewLiteral(nil, types.Null),
			},
			err: sql.ErrIllegalGISValue.New("NULL"),
		},
	}

	ctx := sql.NewEmptyContext()
	for _, test := range tests {
		t.Run(test.name, func(t *testing.T) {
			f, err := NewPolygon(sql.NewEmptyContext(), test.args...)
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
