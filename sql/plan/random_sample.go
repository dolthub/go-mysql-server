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

package plan

import (
	"fmt"
	"math"

	"github.com/dolthub/go-mysql-server/sql"
	"github.com/dolthub/go-mysql-server/sql/types"
	"github.com/dolthub/go-mysql-server/sql/variables"
)

const (
	// bytesPerSampledOrdinal estimates the memory per sampled ordinal across the
	// result slice (8 bytes) and the hash set (~16 bytes including map overhead).
	bytesPerSampledOrdinal = 24
	// randomSeekPenalty weights a random seek above a sequential row read to
	// account for cold-cache misses and per-page decode overhead, ensuring
	// RandomSample only runs when it beats TopN by a clear margin.
	randomSeekPenalty = 2
)

// RandomSample draws up to Limit distinct rows uniformly at random from Index
// on Table.
//
// Execution seeks sampled ordinals directly when the sample size fits within
// MaxSampleSize, and otherwise delegates to TopN using SortConditions.
type RandomSample struct {
	UnaryNode
	Table          sql.IndexAddressableTable
	Index          sql.OrdinalIndex
	Limit          sql.Expression
	SortConditions sql.SortConditions
}

var _ sql.Node = (*RandomSample)(nil)
var _ sql.Expressioner = (*RandomSample)(nil)
var _ sql.CollationCoercible = (*RandomSample)(nil)

// NewRandomSample returns a RandomSample node wrapping |tableNode|.
func NewRandomSample(
	tableNode sql.TableNode,
	idx sql.OrdinalIndex,
	limit sql.Expression,
	sortConds sql.SortConditions,
) *RandomSample {
	return &RandomSample{
		UnaryNode:      UnaryNode{Child: tableNode},
		Table:          sql.GetUnderlyingTable(tableNode.UnderlyingTable()).(sql.IndexAddressableTable),
		Index:          idx,
		Limit:          limit,
		SortConditions: sortConds,
	}
}

// VirtualColumnTable returns the VirtualColumnTable wrapped by Child, if any.
func (r *RandomSample) VirtualColumnTable() (*VirtualColumnTable, bool) {
	switch t := r.Child.(type) {
	case *IndexedTableAccess:
		return FindVirtualColumnTable(t.Table)
	case sql.MutableTableNode:
		return FindVirtualColumnTable(t.WrappedTable())
	default:
		return nil, false
	}
}

// OrdinalRanges returns the [sql.OrdinalRanges] sampled from Child, delegating
// to [sql.OrdinalIndex.OrdinalRanges] for an IndexedTableAccess or wrapping
// [sql.OrdinalIndex.OrdinalCount] otherwise.
func (r *RandomSample) OrdinalRanges(ctx *sql.Context) (sql.OrdinalRanges, bool, error) {
	if ita, ok := r.Child.(*IndexedTableAccess); ok {
		return r.Index.OrdinalRanges(ctx, ita.lookup.Ranges)
	}
	n, ok, err := r.Index.OrdinalCount(ctx)
	if err != nil || !ok || n == 0 {
		return nil, ok, err
	}
	return sql.OrdinalRanges{{Start: 0, Stop: n}}, true, nil
}

// MaxSampleSize returns the largest sample size eligible for RandomSample on
// a table of |totalRows| rows, taking the minimum of the seek-versus-scan
// break-even threshold and maxMemorySampleSize.
//
// Each random ordinal seek traverses roughly log2(N) tree levels at a
// randomSeekPenalty cost multiplier, whereas a sequential scan reads N rows
// once. Random seeks stay cheaper while:
//
//	K * randomSeekPenalty * log2(N) < N
//	K < N / (randomSeekPenalty * log2(N))
func MaxSampleSize(ctx *sql.Context, totalRows uint64) int64 {
	var seekLimit int64 = 1
	if totalRows >= 2 {
		seekLimit = max(1, int64(float64(totalRows)/(randomSeekPenalty*math.Log2(float64(totalRows)))))
	}
	return min(maxMemorySampleSize(ctx), seekLimit)
}

// Resolved implements [sql.Node].
func (r *RandomSample) Resolved() bool {
	if !r.UnaryNode.Resolved() || !r.Limit.Resolved() {
		return false
	}
	for _, sc := range r.SortConditions {
		if !sc.Expr.Resolved() {
			return false
		}
	}
	return true
}

// String implements [sql.Node].
func (r *RandomSample) String() string {
	pr := sql.NewTreePrinter()
	suffix := ""
	if ita, ok := r.Child.(*IndexedTableAccess); ok && ita.lookup.Ranges != nil {
		suffix = ", " + ita.lookup.Ranges.DebugString(ita.ctx)
	}
	_ = pr.WriteNode("RandomSample(%s, %s, %s%s)", r.Child.(sql.TableNode).Name(), r.Index.ID(), r.Limit.String(), suffix)
	return pr.String()
}

// WithChildren implements [sql.Node].
func (r *RandomSample) WithChildren(ctx *sql.Context, children ...sql.Node) (sql.Node, error) {
	if len(children) != 1 {
		return nil, sql.ErrInvalidChildrenNumber.New(r, len(children), 1)
	}
	tn, ok := children[0].(sql.TableNode)
	if !ok {
		return nil, fmt.Errorf("expected child to be sql.TableNode, got %T", children[0])
	}
	tbl, ok := sql.GetUnderlyingTable(tn.UnderlyingTable()).(sql.IndexAddressableTable)
	if !ok {
		return nil, fmt.Errorf("expected underlying table to be sql.IndexAddressableTable, got %T", tn.UnderlyingTable())
	}
	ret := *r
	ret.Child = tn
	ret.Table = tbl
	return &ret, nil
}

// Expressions implements [sql.Expressioner].
func (r *RandomSample) Expressions() []sql.Expression {
	exprs := make([]sql.Expression, 0, 1+len(r.SortConditions))
	exprs = append(exprs, r.Limit)
	exprs = append(exprs, r.SortConditions.ToExpressions()...)
	return exprs
}

// WithExpressions implements [sql.Expressioner].
func (r *RandomSample) WithExpressions(ctx *sql.Context, exprs ...sql.Expression) (sql.Node, error) {
	want := 1 + len(r.SortConditions)
	if len(exprs) != want {
		return nil, sql.ErrInvalidChildrenNumber.New(r, len(exprs), want)
	}
	ret := *r
	ret.Limit = exprs[0]
	ret.SortConditions = r.SortConditions.FromExpressions(ctx, exprs[1:]...)
	return &ret, nil
}

// CollationCoercibility implements [sql.CollationCoercible].
func (r *RandomSample) CollationCoercibility(ctx *sql.Context) (collation sql.CollationID, coercibility byte) {
	return sql.GetCoercibility(ctx, r.Child)
}

// IsReadOnly implements [sql.ReadOnlyNode].
func (r *RandomSample) IsReadOnly() bool {
	return true
}

// maxMemorySampleSize computes how many entries of the selected-ordinal set
// fit in sort_buffer_size.
//
// Because there is no dedicated random-sampling variable, reusing
// sort_buffer_size bounds per-query sampling memory with the standard sort
// budget, falling back to [variables.DefaultSortBufferSize] when unavailable.
func maxMemorySampleSize(ctx *sql.Context) int64 {
	bytes := int64(variables.DefaultSortBufferSize)
	if ctx != nil && ctx.Session != nil {
		if val, err := ctx.GetSessionVariable(ctx, "sort_buffer_size"); err == nil && val != nil {
			if bufSize, _, err := types.Int64.Convert(ctx, val); err == nil {
				if n, ok := bufSize.(int64); ok && n > 0 {
					bytes = n
				}
			}
		}
	}
	return max(1, bytes/bytesPerSampledOrdinal)
}
