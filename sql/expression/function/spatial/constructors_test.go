// Copyright 2026 Dolthub, Inc.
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

func TestConstructorsNullArgumentError(t *testing.T) {
	ctx := sql.NewEmptyContext()
	null := expression.NewLiteral(nil, types.Null)
	point := expression.NewLiteral(types.Point{X: 1, Y: 1}, types.PointType{})

	tests := []struct {
		name    string
		newFunc func(*sql.Context, ...sql.Expression) (sql.Expression, error)
		args    []sql.Expression
	}{
		{name: "linestring", newFunc: NewLineString, args: []sql.Expression{null, point}},
		{name: "polygon", newFunc: NewPolygon, args: []sql.Expression{null}},
		{name: "multipoint", newFunc: NewMultiPoint, args: []sql.Expression{null}},
		{name: "multilinestring", newFunc: NewMultiLineString, args: []sql.Expression{null}},
		{name: "multipolygon", newFunc: NewMultiPolygon, args: []sql.Expression{null}},
		{name: "geometrycollection", newFunc: NewGeomColl, args: []sql.Expression{null, point}},
	}

	for _, test := range tests {
		t.Run(test.name, func(t *testing.T) {
			f, err := test.newFunc(ctx, test.args...)
			require.NoError(t, err)

			_, err = f.Eval(ctx, nil)
			require.Error(t, err)
			require.True(t, sql.ErrIllegalGISValue.Is(err))
			require.EqualError(t, err, "illegal non geometric 'NULL' value found during parsing")
		})
	}
}
