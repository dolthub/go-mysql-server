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

// replaceOrderByRand rewrites an unseeded ORDER BY RAND() LIMIT [plan.TopN]
// over a base table into a [plan.RandomSample] over a [sql.OrdinalIndex].
//
// This rule runs after insertTopNNodes, so LIMIT/ORDER BY pairs are already
// folded into [plan.TopN]. Plans that cannot be satisfied by simple random
// sampling over the full index within [plan.MaxSampleSize] are left unchanged.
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
		// TODO(dolthub/dolt#11900): Support filtered ORDER BY RAND() LIMIT queries by mapping IndexedTableAccess key ranges to ordinal ranges on OrdinalIndex.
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

		// Prefer the primary index to avoid secondary-to-primary key lookups
		// during row fetches.
		candidate, totalRows, ok, err := findOrdinalIndex(ctx, idxs)
		if err != nil {
			return nil, transform.SameTree, err
		}
		if !ok {
			return node, transform.SameTree, nil
		}

		if k, err := iters.GetInt64Value(ctx, limit); err == nil {
			if k <= 0 {
				return node, transform.SameTree, nil
			}
			maxSize := plan.MaxSampleSize(ctx, totalRows)
			if totalRows > 0 && min(uint64(k), totalRows) > uint64(maxSize) {
				return node, transform.SameTree, nil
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

// findOrdinalIndex returns the primary [sql.OrdinalIndex] from |idxs| when
// available, or the first supported [sql.OrdinalIndex] otherwise.
func findOrdinalIndex(ctx *sql.Context, idxs []sql.Index) (sql.OrdinalIndex, uint64, bool, error) {
	var fallback sql.OrdinalIndex
	var fallbackRows uint64
	for _, idx := range idxs {
		ordIdx, ok := idx.(sql.OrdinalIndex)
		if !ok {
			continue
		}
		isPrimary := ordIdx.ID() == sql.PrimaryIndexID
		if !isPrimary && fallback != nil {
			continue
		}
		rows, ok, err := ordIdx.OrdinalCount(ctx)
		if err != nil {
			return nil, 0, false, err
		}
		if !ok {
			continue
		}
		if isPrimary {
			return ordIdx, rows, true, nil
		}
		fallback, fallbackRows = ordIdx, rows
	}
	return fallback, fallbackRows, fallback != nil, nil
}
