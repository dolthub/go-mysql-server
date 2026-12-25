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

func TestGeomColl(t *testing.T) {
	point := types.Point{X: 1, Y: 2}
	line := types.LineString{Points: []types.Point{{X: 1, Y: 2}, {X: 3, Y: 4}}}
	poly := types.Polygon{Lines: []types.LineString{{Points: []types.Point{{X: 0, Y: 0}, {X: 1, Y: 1}, {X: 1, Y: 0}, {X: 0, Y: 0}}}}}
	mpoint := types.MultiPoint{Points: []types.Point{point, point}}
	mline := types.MultiLineString{Lines: []types.LineString{line, line}}
	mpoly := types.MultiPolygon{Polygons: []types.Polygon{poly, poly}}
	gColl := types.GeomColl{}
	tests := []struct {
		name string
		args []sql.Expression
		exp  any
		err  error
	}{
		{
			name: "create valid empty geometrycollection",
			args: []sql.Expression{},
			exp: types.GeomColl{
				Geoms: []types.GeometryValue{},
			},
		},
		{
			name: "create valid geometrycollection with every geometry",
			args: []sql.Expression{
				expression.NewLiteral(point, types.PointType{}),
				expression.NewLiteral(line, types.LineStringType{}),
				expression.NewLiteral(poly, types.PolygonType{}),
				expression.NewLiteral(mpoint, types.MultiPointType{}),
				expression.NewLiteral(mline, types.MultiLineStringType{}),
				expression.NewLiteral(mpoly, types.MultiPolygonType{}),
				expression.NewLiteral(gColl, types.GeomCollType{}),
			},
			exp: types.GeomColl{
				Geoms: []types.GeometryValue{
					point,
					line,
					poly,
					mpoint,
					mline,
					mpoly,
					gColl,
				},
			},
		},
		{
			name: "invalid geometrycollection with null",
			args: []sql.Expression{
				expression.NewLiteral(nil, types.Null),
				expression.NewLiteral(point, types.PointType{}),
			},
			err: sql.ErrIllegalGISValue.New("NULL"),
		},
	}

	ctx := sql.NewEmptyContext()
	for _, test := range tests {
		t.Run(test.name, func(t *testing.T) {
			f, err := NewGeomColl(ctx, test.args...)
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
