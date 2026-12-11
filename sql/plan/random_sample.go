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

	"github.com/dolthub/go-mysql-server/sql"
	"github.com/dolthub/go-mysql-server/sql/types"
)

const (
	// defaultSampleLimit caps ordinal sampling when sort_buffer_size is
	// unavailable on the session.
	defaultSampleLimit = 1024
	// sampleMapEntryBytes approximates the per-entry memory footprint of
	// the deduplication map used while drawing distinct ordinals.
	sampleMapEntryBytes = 24
)

// RandomSample draws a uniform random sample of rows from a [sql.OrdinalIndex]
// to satisfy an unseeded ORDER BY RAND() LIMIT query.
//
// Without ordinal sampling, ORDER BY RAND() LIMIT K must scan the full table
// and maintain a top-K heap. When the sample size fits within MaxSampleLimit,
// execution seeks K random positions directly. Otherwise it falls back to TopN
// using SortConditions.
type RandomSample struct {
	UnaryNode
	// Table is the index-addressable table backing ordinal lookups.
	Table sql.IndexAddressableTable
	// Index is the ordinal index sampled during execution.
	Index sql.OrdinalIndex
	// Limit evaluates to the maximum number of rows to return.
	Limit sql.Expression
	// SortConditions preserves the original ORDER BY RAND() clause for TopN
	// fallback.
	SortConditions sql.SortConditions
}

var _ sql.Node = (*RandomSample)(nil)
var _ sql.Expressioner = (*RandomSample)(nil)
var _ sql.CollationCoercible = (*RandomSample)(nil)

// NewRandomSample returns a RandomSample node wrapping |tableNode|.
func NewRandomSample(
	tableNode sql.TableNode,
	table sql.IndexAddressableTable,
	idx sql.OrdinalIndex,
	limit sql.Expression,
	sortConds sql.SortConditions,
) *RandomSample {
	return &RandomSample{
		UnaryNode:      UnaryNode{Child: tableNode},
		Table:          table,
		Index:          idx,
		Limit:          limit,
		SortConditions: sortConds,
	}
}

// MaxSampleLimit returns the largest sample size eligible for RandomSample on
// |idx| given |totalRows|, taking the minimum of the engine's seek threshold
// and maxMemorySampleLimit.
//
// Both the analyzer and executor call this function so planning and runtime
// fallback decisions agree.
func MaxSampleLimit(ctx *sql.Context, idx sql.OrdinalIndex, totalRows uint64) int64 {
	return min(maxMemorySampleLimit(ctx), idx.MaxSampleLimit(ctx, totalRows))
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
	_ = pr.WriteNode("RandomSample(%s, %s, %s)", r.Table.Name(), r.Index.ID(), r.Limit.String())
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
	idxTbl, ok := tn.UnderlyingTable().(sql.IndexAddressableTable)
	if !ok {
		return nil, fmt.Errorf("expected underlying table to be sql.IndexAddressableTable, got %T", tn.UnderlyingTable())
	}
	ret := *r
	ret.Child = tn
	ret.Table = idxTbl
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

// maxMemorySampleLimit computes how many deduplication-map entries fit in
// MySQL's [sort_buffer_size] session variable (default 256 KiB, min 32 KiB).
//
// Because MySQL has no dedicated random-sampling variable, reusing
// sort_buffer_size bounds per-query sampling memory with the standard sort
// budget, falling back to defaultSampleLimit when unavailable.
//
// [sort_buffer_size]: https://dev.mysql.com/doc/refman/8.4/en/server-system-variables.html#sysvar_sort_buffer_size
func maxMemorySampleLimit(ctx *sql.Context) int64 {
	if ctx == nil || ctx.Session == nil {
		return defaultSampleLimit
	}
	val, err := ctx.GetSessionVariable(ctx, "sort_buffer_size")
	if err != nil || val == nil {
		return defaultSampleLimit
	}
	bufSize, _, err := types.Int64.Convert(ctx, val)
	if err != nil {
		return defaultSampleLimit
	}
	bytes, ok := bufSize.(int64)
	if !ok || bytes <= 0 {
		return defaultSampleLimit
	}
	return max(1, bytes/sampleMapEntryBytes)
}
