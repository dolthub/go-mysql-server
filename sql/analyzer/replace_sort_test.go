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

package analyzer

import (
	"testing"

	"github.com/stretchr/testify/require"

	"github.com/dolthub/go-mysql-server/memory"
	"github.com/dolthub/go-mysql-server/sql"
	"github.com/dolthub/go-mysql-server/sql/plan"
	"github.com/dolthub/go-mysql-server/sql/planbuilder"
	"github.com/dolthub/go-mysql-server/sql/transform"
	"github.com/dolthub/go-mysql-server/sql/types"
)

func TestReplaceIdxSortProjectAliases(t *testing.T) {
	// https://github.com/dolthub/dolt/issues/11504
	db := memory.NewDatabase("db")
	pro := memory.NewDBProvider(db)
	ctx := newContext(pro)
	ctx.SetCurrentDatabase("db")

	pkSchema := sql.NewPrimaryKeySchema(sql.Schema{
		{Name: "id", Type: types.Int32, Source: "t", PrimaryKey: true},
	}, 0)
	require.NoError(t, db.CreateTable(ctx, "t", pkSchema, sql.Collation_Default, ""))

	a := NewDefault(pro)

	tests := []struct {
		name      string
		query     string
		wantIndex bool
	}{
		{
			name:      "duplicate alias ordinal on negated expression keeps sort",
			query:     "SELECT id AS x, -id AS x FROM t ORDER BY 2 LIMIT 1",
			wantIndex: false,
		},
		{
			name:      "duplicate alias ordinal on primary key uses index",
			query:     "SELECT id AS x, -id AS x FROM t ORDER BY 1 LIMIT 1",
			wantIndex: true,
		},
		{
			name:      "derived table alias ordinal traces through projection to index",
			query:     "SELECT d.id AS x FROM (SELECT id FROM t) d ORDER BY 1 LIMIT 3",
			wantIndex: true,
		},
		{
			name:      "distinct derived table explicit sort key traces through projection to index",
			query:     "SELECT DISTINCT d.id AS x FROM (SELECT id FROM t) d ORDER BY d.id LIMIT 3",
			wantIndex: true,
		},
	}

	for _, tc := range tests {
		t.Run(tc.name, func(t *testing.T) {
			b := planbuilder.New(ctx, a.Catalog, nil)
			parsed, _, _, qFlags, err := b.Parse(tc.query, nil, false)
			require.NoError(t, err)

			analyzed, err := a.Analyze(ctx, parsed, nil, qFlags)
			require.NoError(t, err)

			var hasSort, hasIdx bool
			transform.InspectWithOpaque(ctx, analyzed, func(ctx *sql.Context, n sql.Node) bool {
				switch n.(type) {
				case *plan.Sort, *plan.TopN:
					hasSort = true
				case *plan.IndexedTableAccess:
					hasIdx = true
				}
				return true
			})

			require.Equal(t, tc.wantIndex, hasIdx, "plan:\n%s", sql.DebugString(ctx, analyzed))
			require.Equal(t, !tc.wantIndex, hasSort, "plan:\n%s", sql.DebugString(ctx, analyzed))
		})
	}
}
