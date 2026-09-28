// Copyright 2022 DoltHub, Inc.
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

package aggregation

import (
	"context"
	"io"
	"testing"

	"github.com/stretchr/testify/require"

	"github.com/dolthub/go-mysql-server/memory"
	"github.com/dolthub/go-mysql-server/sql"
	"github.com/dolthub/go-mysql-server/sql/expression"
	"github.com/dolthub/go-mysql-server/sql/types"
)

func TestWindowPartitionIter(t *testing.T) {
	tests := []struct {
		Name     string
		Iter     *WindowPartitionIter
		Expected []sql.Row
	}{
		{
			Name: "group by",
			Iter: NewWindowPartitionIter(
				&WindowPartition{
					PartitionBy: partitionByX,
					SortBy:      sortByW,
					Aggs: []*Aggregation{
						NewAggregation(lastX, NewGroupByFramer()),
						NewAggregation(firstY, NewGroupByFramer()),
						NewAggregation(sumZ, NewGroupByFramer()),
					},
				},
			),
			Expected: []sql.Row{
				{"forest", "leaf", "27"},
				{"desert", "sand", "23"},
			},
		},
		{
			Name: "partition level desc",
			Iter: NewWindowPartitionIter(
				&WindowPartition{
					PartitionBy: partitionByX,
					SortBy:      sortByWDesc,
					Aggs: []*Aggregation{
						NewAggregation(lastX, NewPartitionFramer()),
						NewAggregation(firstY, NewPartitionFramer()),
						NewAggregation(sumZ, NewPartitionFramer()),
					},
				}),
			Expected: []sql.Row{
				{"forest", "wildflower", "27"},
				{"forest", "wildflower", "27"},
				{"forest", "wildflower", "27"},
				{"forest", "wildflower", "27"},
				{"forest", "wildflower", "27"},
				{"desert", "mummy", "23"},
				{"desert", "mummy", "23"},
				{"desert", "mummy", "23"},
				{"desert", "mummy", "23"},
			},
		},
	}

	for _, tt := range tests {
		t.Run(tt.Name, func(t *testing.T) {
			db := memory.NewDatabase("test")
			pro := memory.NewDBProvider(db)
			ctx := sql.NewContext(context.Background(), sql.WithSession(memory.NewSession(sql.NewBaseSession(), pro)))

			tt.Iter.child = mustNewRowIter(t, db, ctx)
			res, err := sql.RowIterToRows(ctx, tt.Iter)
			require.NoError(t, err)
			require.Equal(t, tt.Expected, decimalsAsStrings(res))
		})
	}
}

func mustNewRowIter(t *testing.T, db *memory.Database, ctx *sql.Context) sql.RowIter {
	childSchema := sql.NewPrimaryKeySchema(sql.Schema{
		{Name: "w", Type: types.Int64, Nullable: true},
		{Name: "x", Type: types.Text, Nullable: true},
		{Name: "y", Type: types.Text, Nullable: true},
		{Name: "z", Type: types.Int32, Nullable: true},
	})
	table := memory.NewTable(sql.NewEmptyContext(), db, "test", childSchema, nil)

	rows := []sql.Row{
		{int64(1), "forest", "leaf", int32(4)},
		{int64(2), "forest", "bark", int32(4)},
		{int64(3), "forest", "canopy", int32(6)},
		{int64(4), "forest", "bug", int32(3)},
		{int64(5), "forest", "wildflower", int32(10)},
		{int64(6), "desert", "sand", int32(4)},
		{int64(7), "desert", "cactus", int32(6)},
		{int64(8), "desert", "scorpion", int32(8)},
		{int64(9), "desert", "mummy", int32(5)},
	}

	for _, r := range rows {
		require.NoError(t, table.Insert(ctx, r))
	}

	pIter, err := table.Partitions(ctx)
	require.NoError(t, err)

	p, err := pIter.Next(ctx)
	require.NoError(t, err)

	child, err := table.PartitionRows(ctx, p)
	require.NoError(t, err)
	return child
}

func TestWindowPartition_MaterializeInput(t *testing.T) {
	db := memory.NewDatabase("test")
	pro := memory.NewDBProvider(db)
	ctx := sql.NewContext(context.Background(), sql.WithSession(memory.NewSession(sql.NewBaseSession(), pro)))

	i := WindowPartitionIter{
		w: &WindowPartition{
			PartitionBy: partitionByX,
			SortBy:      sortByW,
		},
		child: mustNewRowIter(t, db, ctx),
	}

	buf, ordering, err := i.materializeInput(ctx)
	require.NoError(t, err)
	expBuf := sql.WindowBuffer{
		{int64(6), "desert", "sand", int32(4)},
		{int64(7), "desert", "cactus", int32(6)},
		{int64(8), "desert", "scorpion", int32(8)},
		{int64(9), "desert", "mummy", int32(5)},
		{int64(1), "forest", "leaf", int32(4)},
		{int64(2), "forest", "bark", int32(4)},
		{int64(3), "forest", "canopy", int32(6)},
		{int64(4), "forest", "bug", int32(3)},
		{int64(5), "forest", "wildflower", int32(10)},
	}
	require.Equal(t, expBuf, buf)
	expOrd := []int{5, 6, 7, 8, 0, 1, 2, 3, 4}
	require.Equal(t, expOrd, ordering)
}

// TestWindowPartition_MaterializeInputTracksOriginalOrder verifies sorted rows stay paired with their source positions.
func TestWindowPartition_MaterializeInputTracksOriginalOrder(t *testing.T) {
	ctx := sql.NewEmptyContext()
	input := []sql.Row{
		{"b", 2, "b2"},
		{"a", nil, "a-null"},
		{"b", 1, "b1"},
		{"a", 1, "a1-first"},
		{"a", 1, "a1-second"},
	}
	iter := WindowPartitionIter{
		w: &WindowPartition{
			PartitionBy: []sql.Expression{expression.NewGetField(0, types.Text, "partition_key", false)},
			SortBy: sql.SortConditions{{
				Expr:         expression.NewGetField(1, types.Int64, "sort_key", true),
				NullOrdering: sql.NullsFirst,
			}},
		},
		child: sql.RowsToRowIter(input...),
	}

	buf, ordering, err := iter.materializeInput(ctx)
	require.NoError(t, err)
	require.Equal(t, sql.WindowBuffer{
		{"a", nil, "a-null"},
		{"a", 1, "a1-first"},
		{"a", 1, "a1-second"},
		{"b", 1, "b1"},
		{"b", 2, "b2"},
	}, buf)
	require.Equal(t, []int{1, 3, 4, 2, 0}, ordering)
}

func TestWindowPartition_InitializePartitions(t *testing.T) {
	ctx := sql.NewEmptyContext()
	i := NewWindowPartitionIter(
		&WindowPartition{
			PartitionBy: partitionByX,
		})
	i.input = []sql.Row{
		{int64(1), "forest", "leaf", int32(4)},
		{int64(2), "forest", "bark", int32(4)},
		{int64(3), "forest", "canopy", int32(6)},
		{int64(4), "forest", "bug", int32(3)},
		{int64(5), "forest", "wildflower", int32(10)},
		{int64(6), "desert", "sand", int32(4)},
		{int64(7), "desert", "cactus", int32(6)},
		{int64(8), "desert", "scorpion", int32(8)},
		{int64(9), "desert", "mummy", int32(5)},
	}
	partitions, err := i.initializePartitions(ctx)
	require.NoError(t, err)
	expPartitions := []sql.WindowInterval{
		{Start: 0, End: 5},
		{Start: 5, End: 9},
	}
	require.ElementsMatch(t, expPartitions, partitions)
}

func TestWindowPartition_MaterializeOutput(t *testing.T) {
	t.Run("non nil input", func(t *testing.T) {
		ctx := sql.NewEmptyContext()
		i := NewWindowPartitionIter(
			&WindowPartition{
				PartitionBy: partitionByX,
				Aggs: []*Aggregation{
					NewAggregation(sumZ, NewGroupByFramer()),
				},
			})
		i.input = []sql.Row{
			{int64(1), "forest", "leaf", 4},
			{int64(2), "forest", "bark", 4},
			{int64(3), "forest", "canopy", 6},
			{int64(4), "forest", "bug", 3},
			{int64(5), "forest", "wildflower", 10},
			{int64(6), "desert", "sand", 4},
			{int64(7), "desert", "cactus", 6},
			{int64(8), "desert", "scorpion", 8},
			{int64(9), "desert", "mummy", 5},
		}
		i.partitions = []sql.WindowInterval{{Start: 0, End: 5}, {Start: 5, End: 9}}
		i.outputOrdering = []int{5, 1, 2, 3, 4, 0, 6, 7, 8}
		output, err := i.materializeOutput(ctx)
		require.NoError(t, err)
		expOutput := []sql.Row{
			{"23"},
			{"27"},
		}
		require.Equal(t, expOutput, decimalsAsStrings([]sql.Row(output)))
	})

	t.Run("cancelled context", func(t *testing.T) {
		cctx, cancel := context.WithCancel(context.Background())
		defer cancel()
		ctx := sql.NewEmptyContext().WithContext(cctx)
		sum := &cancellingWindowFunction{WindowFunction: sumZ, cancel: cancel}
		i := NewWindowPartitionIter(
			&WindowPartition{
				PartitionBy: partitionByX,
				Aggs: []*Aggregation{
					NewAggregation(sum, NewPartitionFramer()),
				},
			})
		i.input = []sql.Row{
			{int64(1), "forest", "leaf", 4},
			{int64(2), "forest", "bark", 4},
			{int64(3), "forest", "canopy", 6},
		}
		i.partitions = []sql.WindowInterval{{Start: 0, End: 3}}
		i.outputOrdering = []int{0, 1, 2}
		output, err := i.materializeOutput(ctx)
		require.ErrorIs(t, err, context.Canceled)
		require.Nil(t, output)
		require.Equal(t, 1, sum.computed)
	})

	t.Run("nil input", func(t *testing.T) {
		ctx := sql.NewEmptyContext()
		i := NewWindowPartitionIter(
			&WindowPartition{
				PartitionBy: partitionByX,
				Aggs: []*Aggregation{
					NewAggregation(sumZ, NewGroupByFramer()),
				},
			})
		i.input = []sql.Row{}
		i.partitions = []sql.WindowInterval{{}}
		i.outputOrdering = []int{}
		output, err := i.materializeOutput(ctx)
		require.Equal(t, io.EOF, err)
		require.ElementsMatch(t, nil, output)
	})
}

// cancellingWindowFunction cancels the query the first time it computes a row,
// standing in for a client that disconnects while a window is being evaluated.
type cancellingWindowFunction struct {
	sql.WindowFunction
	cancel   context.CancelFunc
	computed int
}

func (f *cancellingWindowFunction) Compute(ctx *sql.Context, interval sql.WindowInterval, buf sql.WindowBuffer) (interface{}, error) {
	f.computed++
	f.cancel()
	return f.WindowFunction.Compute(ctx, interval, buf)
}
