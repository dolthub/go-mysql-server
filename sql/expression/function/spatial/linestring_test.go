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

func TestLineString(t *testing.T) {
	point12 := types.Point{X: 1, Y: 2}
	point34 := types.Point{X: 3, Y: 4}
	point56 := types.Point{X: 5, Y: 6}
	tests := []struct {
		name string
		args []sql.Expression
		exp  any
		err  error
	}{
		{
			name: "valid linestring with points",
			args: []sql.Expression{
				expression.NewLiteral(point12, types.PointType{}),
				expression.NewLiteral(point34, types.PointType{}),
				expression.NewLiteral(point56, types.PointType{}),
			},
			exp: types.LineString{
				Points: []types.Point{
					{X: 1, Y: 2},
					{X: 3, Y: 4},
					{X: 5, Y: 6},
				},
			},
		},
		{
			name: "invalid linestring with null",
			args: []sql.Expression{
				expression.NewLiteral(nil, types.Null),
				expression.NewLiteral(point12, types.PointType{}),
			},
			err: sql.ErrIllegalGISValue.New("NULL"),
		},
	}

	ctx := sql.NewEmptyContext()
	for _, test := range tests {
		t.Run(test.name, func(t *testing.T) {
			f, err := NewLineString(ctx, test.args...)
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
