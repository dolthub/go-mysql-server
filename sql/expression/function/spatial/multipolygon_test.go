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

func TestMultiPolygon(t *testing.T) {
	poly1 := types.Polygon{
		Lines: []types.LineString{
			{
				Points: []types.Point{
					{X: 0, Y: 0},
					{X: 1, Y: 0},
					{X: 1, Y: 1},
					{X: 0, Y: 0},
				},
			},
		},
	}
	poly2 := types.Polygon{
		Lines: []types.LineString{
			{
				Points: []types.Point{
					{X: 0, Y: 0},
					{X: 0, Y: 1},
					{X: 1, Y: 1},
					{X: 0, Y: 0},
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
			name: "create valid multipolygon",
			args: []sql.Expression{
				expression.NewLiteral(poly1, types.PolygonType{}),
			},
			exp: types.MultiPolygon{
				Polygons: []types.Polygon{
					poly1,
				},
			},
		},
		{
			name: "create valid multipolygon with multiple polygons",
			args: []sql.Expression{
				expression.NewLiteral(poly1, types.PolygonType{}),
				expression.NewLiteral(poly2, types.PolygonType{}),
			},
			exp: types.MultiPolygon{
				Polygons: []types.Polygon{
					poly1,
					poly2,
				},
			},
		},
		{
			name: "invalid multipolygon with null",
			args: []sql.Expression{
				expression.NewLiteral(nil, types.Null),
			},
			err: sql.ErrIllegalGISValue.New("NULL"),
		},
	}

	ctx := sql.NewEmptyContext()
	for _, test := range tests {
		t.Run(test.name, func(t *testing.T) {
			f, err := NewMultiPolygon(ctx, test.args...)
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
