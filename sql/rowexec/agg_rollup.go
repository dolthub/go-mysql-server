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
	"sort"

	"github.com/dolthub/go-mysql-server/sql"
	"github.com/dolthub/go-mysql-server/sql/hash"
	"github.com/dolthub/go-mysql-server/sql/plan"
	"github.com/dolthub/go-mysql-server/sql/types"
)

// rollupGroup is one output row of GROUP BY ... WITH ROLLUP: a group of the first |level| grouping expressions. A
// group with every grouping expression is an ordinary group; the others are super-aggregate rows.
type rollupGroup struct {
	values  sql.Row
	buffers []sql.AggregationBuffer
	level   int
}

// groupByRollupIter computes GROUP BY ... WITH ROLLUP. Every input row updates one group at each level, from all of
// the grouping expressions down to none, so each super-aggregate row is computed from the input rows themselves:
// aggregates that can't be combined from sub-totals, such as COUNT(DISTINCT) or GROUP_CONCAT, are correct too.
// Rows come out as MySQL returns them: ordered by the grouping expressions, each super-aggregate row after the rows
// it sums up.
type groupByRollupIter struct {
	selectedExprs []sql.Expression
	groupByExprs  []sql.Expression
	// groupingIndexes holds, for each selected expression, the grouping expression it returns, or -1
	groupingIndexes []int
	child           sql.RowIter
	groups          map[uint64]*rollupGroup
	ordered         []*rollupGroup
	keySch          sql.Schema
	pos             int
	computed        bool
}

func newGroupByRollupIter(
	ctx *sql.Context,
	selectedExprs, groupByExprs []sql.Expression,
	child sql.RowIter,
) *groupByRollupIter {
	keySch := make(sql.Schema, len(groupByExprs)+1)
	keySch[0] = &sql.Column{Type: types.Int64}
	for i := range groupByExprs {
		keySch[i+1] = &sql.Column{Type: groupByExprs[i].Type(ctx), Nullable: true}
	}
	return &groupByRollupIter{
		selectedExprs:   selectedExprs,
		groupByExprs:    groupByExprs,
		groupingIndexes: plan.RollupGroupingIndexes(selectedExprs, groupByExprs),
		child:           child,
		groups:          make(map[uint64]*rollupGroup),
		keySch:          keySch,
	}
}

func (i *groupByRollupIter) Next(ctx *sql.Context) (sql.Row, error) {
	if !i.computed {
		i.computed = true
		if err := i.compute(ctx); err != nil {
			return nil, err
		}
		if err := i.sort(ctx); err != nil {
			return nil, err
		}
	}

	if i.pos >= len(i.ordered) {
		return nil, io.EOF
	}
	group := i.ordered[i.pos]
	i.pos++

	row, err := evalBuffers(ctx, group.buffers)
	if err != nil {
		return nil, err
	}
	// A super-aggregate row returns NULL for the grouping expressions it leaves out
	for j, groupingIdx := range i.groupingIndexes {
		if groupingIdx >= group.level {
			row[j] = nil
		}
	}
	return row, nil
}

func (i *groupByRollupIter) compute(ctx *sql.Context) error {
	values := make(sql.Row, len(i.groupByExprs))
	keyRow := make(sql.Row, len(i.groupByExprs)+1)
	for {
		row, err := i.child.Next(ctx)
		if err == io.EOF {
			return nil
		}
		if err != nil {
			return err
		}

		for j, expr := range i.groupByExprs {
			values[j], err = expr.Eval(ctx, row)
			if err != nil {
				return err
			}
		}

		for level := len(i.groupByExprs); level >= 0; level-- {
			keyRow[0] = int64(level)
			for j := range values {
				if j < level {
					keyRow[j+1] = groupingKeyValue(ctx, i.groupByExprs[j], values[j])
				} else {
					keyRow[j+1] = nil
				}
			}
			key, err := hash.HashOf(ctx, i.keySch, keyRow)
			if err != nil {
				return err
			}

			group, ok := i.groups[key]
			if !ok {
				group = &rollupGroup{level: level, values: values.Copy()}
				group.buffers = make([]sql.AggregationBuffer, len(i.selectedExprs))
				for j, a := range i.selectedExprs {
					group.buffers[j], err = newAggregationBuffer(ctx, a)
					if err != nil {
						return err
					}
				}
				i.groups[key] = group
				i.ordered = append(i.ordered, group)
			}
			if err := updateBuffers(ctx, group.buffers, row); err != nil {
				return err
			}
		}
	}
}

// sort orders the groups by their grouping values, NULL first, and puts each super-aggregate row after the groups it
// sums up.
func (i *groupByRollupIter) sort(ctx *sql.Context) error {
	var sortErr error
	sort.SliceStable(i.ordered, func(a, b int) bool {
		ga, gb := i.ordered[a], i.ordered[b]
		for j, expr := range i.groupByExprs {
			aRolled, bRolled := j >= ga.level, j >= gb.level
			if aRolled || bRolled {
				// The super-aggregate row comes after the groups it covers
				return !aRolled && bRolled
			}
			av, bv := ga.values[j], gb.values[j]
			if av == nil || bv == nil {
				if av == nil && bv == nil {
					continue
				}
				return av == nil
			}
			cmp, err := expr.Type(ctx).Compare(ctx, av, bv)
			if err != nil {
				sortErr = err
				return false
			}
			if cmp != 0 {
				return cmp < 0
			}
		}
		return false
	})
	return sortErr
}

// groupingKeyValue returns the value to hash for a grouping expression, as groupByGroupingIter does: values of
// extended types that don't hash canonically are serialized first.
func groupingKeyValue(ctx *sql.Context, expr sql.Expression, v interface{}) interface{} {
	if extTyp, ok := expr.Type(ctx).(sql.ExtendedType); ok && !hash.HashesCanonically(v) {
		if val, err := extTyp.SerializeValue(ctx, v); err == nil {
			return string(val)
		}
	}
	return v
}

func (i *groupByRollupIter) Close(ctx *sql.Context) error {
	i.Dispose(ctx)
	i.groups = nil
	i.ordered = nil
	return i.child.Close(ctx)
}

func (i *groupByRollupIter) Dispose(ctx *sql.Context) {
	for _, group := range i.ordered {
		for _, b := range group.buffers {
			if b != nil {
				b.Dispose(ctx)
			}
		}
	}
}
