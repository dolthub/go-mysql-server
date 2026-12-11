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
	"context"
	"testing"

	"github.com/stretchr/testify/require"

	"github.com/dolthub/go-mysql-server/memory"
	"github.com/dolthub/go-mysql-server/sql"
	"github.com/dolthub/go-mysql-server/sql/expression"
	"github.com/dolthub/go-mysql-server/sql/expression/function"
	"github.com/dolthub/go-mysql-server/sql/plan"
	"github.com/dolthub/go-mysql-server/sql/transform"
	"github.com/dolthub/go-mysql-server/sql/types"
)

func TestReplaceOrderByRand(t *testing.T) {
	// https://github.com/dolthub/dolt/issues/11900
	db := memory.NewDatabase("testdb")
	ctx := sql.NewContext(context.Background(), sql.WithSession(memory.NewSession(sql.NewBaseSession(), memory.NewDBProvider(db))))
	tbl, resolvedTable := newMockOrdinalTable(t, ctx, db, 100, 10)

	randFn, err := function.NewRand(ctx)
	require.NoError(t, err)

	seededRandFn, err := function.NewRand(ctx, lit(42))
	require.NoError(t, err)

	topN := func(conds []sql.SortCondition, limit int64, child sql.Node) sql.Node {
		return plan.NewTopN(conds, lit(limit), child)
	}
	randCond := []sql.SortCondition{{Expr: randFn, Order: sql.Ascending}}

	tests := []struct {
		name      string
		inputPlan sql.Node
		rewritten bool
	}{
		{name: "simple_order_by_rand", inputPlan: topN(randCond, 5, resolvedTable), rewritten: true},
		{name: "reject_seeded_rand", inputPlan: topN([]sql.SortCondition{{Expr: seededRandFn, Order: sql.Ascending}}, 5, resolvedTable)},
		{name: "reject_multiple_sort_conditions", inputPlan: topN(
			[]sql.SortCondition{randCond[0], {Expr: expression.NewGetField(0, types.Int64, "id", false), Order: sql.Ascending}},
			5, resolvedTable,
		)},
		{name: "reject_zero_limit", inputPlan: topN(randCond, 0, resolvedTable)},
		{name: "reject_negative_limit", inputPlan: topN(randCond, -1, resolvedTable)},
		{name: "reject_limit_exceeding_max_limit", inputPlan: topN(randCond, 15, resolvedTable)},
		{name: "reject_filter", inputPlan: topN(randCond, 5, plan.NewFilter(ctx, expression.NewLiteral(true, types.Boolean), resolvedTable))},
		{name: "reject_calc_found_rows", inputPlan: topN(randCond, 5, resolvedTable).(*plan.TopN).WithCalcFoundRows(true)},
		{name: "reject_non_addressable_table", inputPlan: topN(randCond, 5, plan.NewResolvedTable(&nonAddressableTable{tbl.Table}, db, nil))},
	}

	for _, tc := range tests {
		t.Run(tc.name, func(t *testing.T) {
			res, same, err := replaceOrderByRand(ctx, nil, tc.inputPlan, nil, nil, nil)
			require.NoError(t, err)
			require.Equal(t, tc.rewritten, same == transform.NewTree)
			if tc.rewritten {
				_, isRandomSample := res.(*plan.RandomSample)
				require.True(t, isRandomSample)
			}
		})
	}
}

// newMockOrdinalTable builds a mock table with |count| rows and an ordinal
// primary index capped at |maxLimit|.
func newMockOrdinalTable(
	t *testing.T,
	ctx *sql.Context,
	db *memory.Database,
	count uint64,
	maxLimit int64,
) (*mockOrdinalTable, *plan.ResolvedTable) {
	t.Helper()
	sch := sql.NewPrimaryKeySchema(sql.Schema{
		{Name: "id", Type: types.Int64, Nullable: false, Source: "tbl", PrimaryKey: true},
		{Name: "val", Type: types.Text, Nullable: true, Source: "tbl"},
	})
	base := memory.NewTable(ctx, db, "tbl", sch, nil)
	idxs, err := base.GetIndexes(ctx)
	require.NoError(t, err)
	idx := &mockOrdinalIndex{Index: idxs[0].(*memory.Index), count: count, maxLimit: maxLimit}
	tbl := &mockOrdinalTable{Table: base, idx: idx}
	return tbl, plan.NewResolvedTable(tbl, db, nil)
}

type mockOrdinalIndex struct {
	*memory.Index
	count    uint64
	maxLimit int64
}

var _ sql.OrdinalIndex = (*mockOrdinalIndex)(nil)

// Count implements [sql.OrdinalIndex].
func (m *mockOrdinalIndex) Count(*sql.Context) (uint64, error) { return m.count, nil }

// MaxSampleLimit implements [sql.OrdinalIndex].
func (m *mockOrdinalIndex) MaxSampleLimit(*sql.Context, uint64) int64 { return m.maxLimit }

type mockOrdinalTable struct {
	*memory.Table
	idx sql.Index
}

var _ sql.IndexAddressableTable = (*mockOrdinalTable)(nil)

// GetIndexes implements [sql.IndexAddressableTable].
func (m *mockOrdinalTable) GetIndexes(*sql.Context) ([]sql.Index, error) {
	return []sql.Index{m.idx}, nil
}

type nonAddressableTable struct {
	sql.Table
}
