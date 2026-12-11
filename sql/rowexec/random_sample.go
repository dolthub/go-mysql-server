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
	"math/rand/v2"

	"github.com/dolthub/go-mysql-server/sql"
	"github.com/dolthub/go-mysql-server/sql/iters"
	"github.com/dolthub/go-mysql-server/sql/plan"
)

// buildRandomSample executes a [plan.RandomSample] node by drawing random
// positions with sampleOrdinals and fetching rows via
// [sql.NewOrdinalIndexLookup].
//
// It re-checks [plan.MaxSampleLimit] against the live index count because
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

	count, err := n.Index.Count(ctx)
	if err != nil {
		span.End()
		return nil, err
	}

	maxLimit := plan.MaxSampleLimit(ctx, n.Index, count)
	sampleSize := min(uint64(limit), count)
	if maxLimit <= 0 || sampleSize > uint64(maxLimit) {
		span.End()
		return b.buildTopN(ctx, plan.NewTopN(n.SortConditions, n.Limit, n.Child), row)
	}
	if count == 0 {
		span.End()
		return sql.RowsToRowIter(), nil
	}

	ordinals := sampleOrdinals(count, sampleSize)
	lookup := sql.NewOrdinalIndexLookup(n.Index, ordinals...)
	indexedTable := n.Table.IndexedAccess(ctx, lookup)

	partIter, err := indexedTable.LookupPartitions(ctx, lookup)
	if err != nil {
		span.End()
		return nil, err
	}

	tableIter := sql.NewTableRowIter(ctx, indexedTable, partIter)
	return sql.NewSpanIter(span, tableIter), nil
}

// sampleOrdinals returns |size| distinct 0-based ordinals in [0, |count|) in
// uniformly random order.
//
// It uses Floyd's sampling algorithm to select distinct positions in O(|size|)
// time without retry loops even when |size| approaches |count|, then shuffles
// the result because Floyd's selection order is biased toward higher indices.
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
