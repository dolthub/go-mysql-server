// Copyright 2026 Dolthub, Inc.
//
// Licensed under the Apache License, Version 2.0 (the "License");
// you may not use this file except in compliance with the License.
// You may obtain a copy of the License at
//
//	http://www.apache.org/licenses/LICENSE-2.0
//
// Unless required by applicable law or agreed to in writing, software
// distributed under the License is distributed on an "AS IS" BASIS,
// WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
// See the License for the specific language governing permissions and
// limitations under the License.

package iters

import (
	"io"
	"testing"

	"github.com/stretchr/testify/require"

	"github.com/dolthub/go-mysql-server/sql"
	"github.com/dolthub/go-mysql-server/sql/expression"
	"github.com/dolthub/go-mysql-server/sql/types"
)

func TestSortIterReleasesReturnedRows(t *testing.T) {
	ctx := sql.NewEmptyContext()
	sortConditions := sql.SortConditions{
		{
			Expr:         expression.NewGetField(0, types.Int32, "col1", false),
			Order:        sql.Ascending,
			NullOrdering: sql.NullsFirst,
		},
	}
	iter := NewSortIter(sortConditions, sql.RowsToRowIter(sql.NewRow(int32(3)), sql.NewRow(int32(1)), sql.NewRow(int32(2))))

	for i := 1; i <= 3; i++ {
		row, err := iter.Next(ctx)
		require.NoError(t, err)
		require.Equal(t, sql.NewRow(int32(i)), row)
		require.Nil(t, iter.sortedRows[i-1])
	}
	_, err := iter.Next(ctx)
	require.Equal(t, io.EOF, err)
	require.NoError(t, iter.Close(ctx))
}
