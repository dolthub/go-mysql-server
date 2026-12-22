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

package rowexec

import (
	"io"
	"math/rand/v2"

	"github.com/dolthub/go-mysql-server/sql"
	"github.com/dolthub/go-mysql-server/sql/iters"
	"github.com/dolthub/go-mysql-server/sql/plan"
)

// buildRandomSample executes a [plan.RandomSample] node by drawing random
// positions with sampleOrdinals and fetching each row via
// [sql.OrdinalIndex.OrdinalLookup].
//
// It re-checks [plan.MaxSampleSize] against the live index count because
// dynamic limits, session sort_buffer_size changes, or uncommitted writes can
// disqualify ordinal sampling at execution time. In those cases it delegates
// to buildTopN using the preserved SortConditions.
func (b *BaseBuilder) buildRandomSample(
	ctx *sql.Context,
	n *plan.RandomSample,
	row sql.Row,
) (sql.RowIter, error) {
	span, ctx := ctx.Span("plan.RandomSample")

	limit, err := iters.GetInt64Value(ctx, n.Limit)
	if err != nil {
		span.End()
		return nil, err
	}
	if limit <= 0 {
		span.End()
		return sql.RowsToRowIter(), nil
	}

	count, ok, err := n.Index.OrdinalCount(ctx)
	if err != nil {
		span.End()
		return nil, err
	}

	maxSize := plan.MaxSampleSize(ctx, count)
	sampleSize := min(uint64(limit), count)
	if !ok || sampleSize > uint64(maxSize) {
		span.End()
		return b.buildTopN(ctx, plan.NewTopN(n.SortConditions, n.Limit, n.Child), row)
	}
	if count == 0 {
		span.End()
		return sql.RowsToRowIter(), nil
	}

	ordinals := sampleOrdinals(count, sampleSize)
	idxTbl := n.Table.IndexedAccess(ctx, sql.IndexLookup{Index: n.Index})
	var iter sql.RowIter = &randomSampleIter{
		idxTbl:   idxTbl,
		index:    n.Index,
		ordinals: ordinals,
	}
	if mtn, ok := n.Child.(sql.MutableTableNode); ok {
		if vct, ok := plan.FindVirtualColumnTable(mtn.WrappedTable()); ok {
			iter, err = b.buildVirtualColumnTable(ctx, vct, iter, row)
			if err != nil {
				span.End()
				return nil, err
			}
		}
	}
	return sql.NewSpanIter(span, iter), nil
}

type randomSampleIter struct {
	idxTbl   sql.IndexedTable
	index    sql.OrdinalIndex
	ordinals []uint64
	pos      int
}

func (it *randomSampleIter) Next(ctx *sql.Context) (sql.Row, error) {
	for it.pos < len(it.ordinals) {
		ord := it.ordinals[it.pos]
		it.pos++

		lookup, err := it.index.OrdinalLookup(ctx, ord)
		if err != nil {
			return nil, err
		}
		partIter, err := it.idxTbl.LookupPartitions(ctx, lookup)
		if err != nil {
			return nil, err
		}
		row, ok, err := readSingleLookupRow(ctx, it.idxTbl, partIter)
		if err != nil {
			return nil, err
		}
		if ok {
			return row, nil
		}
	}
	return nil, io.EOF
}

func (it *randomSampleIter) Close(_ *sql.Context) error {
	return nil
}

func readSingleLookupRow(ctx *sql.Context, idxTbl sql.IndexedTable, partIter sql.PartitionIter) (sql.Row, bool, error) {
	defer partIter.Close(ctx)
	for {
		part, err := partIter.Next(ctx)
		if err == io.EOF {
			return nil, false, nil
		}
		if err != nil {
			return nil, false, err
		}
		rowIter, err := idxTbl.PartitionRows(ctx, part)
		if err != nil {
			return nil, false, err
		}
		row, err := rowIter.Next(ctx)
		closeErr := rowIter.Close(ctx)
		if err == io.EOF {
			if closeErr != nil {
				return nil, false, closeErr
			}
			continue
		}
		if err != nil {
			return nil, false, err
		}
		if closeErr != nil {
			return nil, false, closeErr
		}
		return row, true, nil
	}
}

// sampleOrdinals returns |size| distinct 0-based ordinals in [0, |count|) in
// uniformly random order.
//
// It uses Floyd's sampling algorithm to select distinct positions in O(|size|)
// time, then shuffles the result because Floyd's selection order is biased
// toward higher indices.
func sampleOrdinals(count, size uint64) []uint64 {
	selected := make(map[uint64]struct{}, size)
	ordinals := make([]uint64, 0, size)
	for j := count - size; j < count; j++ {
		r := rand.Uint64N(j + 1)
		if _, exists := selected[r]; exists {
			r = j
		}
		selected[r] = struct{}{}
		ordinals = append(ordinals, r)
	}
	rand.Shuffle(len(ordinals), func(i, j int) {
		ordinals[i], ordinals[j] = ordinals[j], ordinals[i]
	})
	return ordinals
}
