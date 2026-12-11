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
	"github.com/dolthub/go-mysql-server/sql"
	"github.com/dolthub/go-mysql-server/sql/expression/function"
	"github.com/dolthub/go-mysql-server/sql/iters"
	"github.com/dolthub/go-mysql-server/sql/plan"
	"github.com/dolthub/go-mysql-server/sql/transform"
)

const primaryIndexID = "PRIMARY"

// replaceOrderByRand rewrites an unseeded ORDER BY RAND() LIMIT [plan.TopN]
// over a base table into a [plan.RandomSample] over a [sql.OrdinalIndex].
//
// This rule runs after insertTopNNodes, so LIMIT/ORDER BY pairs are already
// folded into [plan.TopN]. Plans with filters, multiple sort keys, seeded
// RAND(N), SQL_CALC_FOUND_ROWS, or a static limit exceeding
// [plan.MaxSampleLimit] are left unchanged because ordinal seeks must sample
// uniformly across the entire index.
func replaceOrderByRand(
	ctx *sql.Context,
	a *Analyzer,
	n sql.Node,
	scope *plan.Scope,
	sel RuleSelector,
	qFlags *sql.QueryFlags,
) (sql.Node, transform.TreeIdentity, error) {
	return transform.Node(ctx, n, func(ctx *sql.Context, node sql.Node) (sql.Node, transform.TreeIdentity, error) {
		topN, ok := node.(*plan.TopN)
		if !ok || topN.CalcFoundRows {
			return node, transform.SameTree, nil
		}
		sortConds, limit, child := topN.GetSortConditions(), topN.Limit, topN.Child

		if len(sortConds) != 1 {
			return node, transform.SameTree, nil
		}
		randFn, ok := sortConds[0].Expr.(*function.Rand)
		if !ok || randFn.Child != nil {
			return node, transform.SameTree, nil
		}

		var proj *plan.Project
		if p, ok := child.(*plan.Project); ok {
			proj, child = p, p.Child
		}
		var alias *plan.TableAlias
		if a, ok := child.(*plan.TableAlias); ok {
			alias, child = a, a.Child
		}
		// TODO(dolthub/dolt#11900): Avoid scanning filtered ORDER BY RAND() LIMIT queries by mapping contiguous IndexedTableAccess key ranges to [startOrd, endOrd) on OrdinalIndex.
		resTbl, ok := child.(*plan.ResolvedTable)
		if !ok {
			return node, transform.SameTree, nil
		}

		idxTbl, ok := resTbl.UnderlyingTable().(sql.IndexAddressableTable)
		if !ok {
			return node, transform.SameTree, nil
		}

		idxs, err := idxTbl.GetIndexes(ctx)
		if err != nil {
			return nil, transform.SameTree, err
		}

		candidate := selectOrdinalIndex(idxs)
		if candidate == nil {
			return node, transform.SameTree, nil
		}

		if k, err := iters.GetInt64Value(ctx, limit); err == nil {
			if k <= 0 {
				return node, transform.SameTree, nil
			}
			if totalRows, err := candidate.Count(ctx); err == nil {
				maxLimit := plan.MaxSampleLimit(ctx, candidate, totalRows)
				if maxLimit <= 0 || (totalRows > 0 && min(uint64(k), totalRows) > uint64(maxLimit)) {
					return node, transform.SameTree, nil
				}
			}
		}

		var ret sql.Node = plan.NewRandomSample(resTbl, idxTbl, candidate, limit, sortConds)
		if alias != nil {
			ret, err = alias.WithChildren(ctx, ret)
			if err != nil {
				return nil, transform.SameTree, err
			}
		}
		if proj != nil {
			ret, err = proj.WithChildren(ctx, ret)
			if err != nil {
				return nil, transform.SameTree, err
			}
		}
		return ret, transform.NewTree, nil
	})
}

// selectOrdinalIndex returns the primary [sql.OrdinalIndex] from |idxs| when
// present, or the first available one otherwise. Preferring the primary index
// avoids secondary-to-primary key lookups during row fetches.
func selectOrdinalIndex(idxs []sql.Index) sql.OrdinalIndex {
	var candidate sql.OrdinalIndex
	for _, idx := range idxs {
		ordIdx, ok := idx.(sql.OrdinalIndex)
		if !ok {
			continue
		}
		if idx.ID() == primaryIndexID {
			return ordIdx
		}
		if candidate == nil {
			candidate = ordIdx
		}
	}
	return candidate
}
