// Copyright 2021 Dolthub, Inc.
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
	"github.com/dolthub/go-mysql-server/sql/expression"
	"github.com/dolthub/go-mysql-server/sql/expression/function"
	"github.com/dolthub/go-mysql-server/sql/iters"
	"github.com/dolthub/go-mysql-server/sql/plan"
	"github.com/dolthub/go-mysql-server/sql/transform"
)

// replaceLimitSort handles special cases for Limit over Sort queries,
// including Limit(Sort(...)) and Limit(Offset(Sort(...))).
//
// Eligible unseeded ORDER BY RAND() LIMIT queries over a [sql.OrdinalIndex]
// whose sample size fits within [plan.MaxSampleSize] are rewritten into a
// [plan.RandomSample]. All other matching Limit/Sort shapes are folded into
// a [plan.TopN].
func replaceLimitSort(ctx *sql.Context, a *Analyzer, n sql.Node, scope *plan.Scope, sel RuleSelector, qFlags *sql.QueryFlags) (sql.Node, transform.TreeIdentity, error) {
	return transform.Node(ctx, n, func(ctx *sql.Context, node sql.Node) (sql.Node, transform.TreeIdentity, error) {
		limit, ok := node.(*plan.Limit)
		if !ok {
			return node, transform.SameTree, nil
		}
		child := limit.Child
		offset, ok := child.(*plan.Offset)
		if ok {
			child = offset.Child
		}
		proj, ok := child.(*plan.Project)
		if ok {
			child = proj.Child
		}
		sort, ok := child.(*plan.Sort)
		if !ok {
			return node, transform.SameTree, nil
		}

		newNode, err := replaceSort(ctx, limit, offset, sort)
		if err != nil {
			return nil, transform.SameTree, err
		}
		if proj != nil {
			newNode, err = proj.WithChildren(ctx, newNode)
			if err != nil {
				return nil, transform.SameTree, err
			}
			// For doltgres generate_series(...) to work correctly, the original limit node must remain.
			newNode, err = limit.WithCalcFoundRows(false).WithChildren(ctx, newNode)
			if err != nil {
				return nil, transform.SameTree, err
			}
		}
		return newNode, transform.NewTree, nil
	})
}

func replaceSort(ctx *sql.Context, limit *plan.Limit, offset *plan.Offset, sort *plan.Sort) (sql.Node, error) {
	if offset != nil {
		topN := plan.NewTopN(sort.SortConditions, expression.NewPlus(limit.Limit, offset.Offset), sort.Child).WithCalcFoundRows(limit.CalcFoundRows)
		return offset.WithChildren(ctx, topN)
	}
	if sampled, ok, err := replaceOrderByRand(ctx, limit, sort); err != nil || ok {
		return sampled, err
	}
	return plan.NewTopN(sort.SortConditions, limit.Limit, sort.Child).WithCalcFoundRows(limit.CalcFoundRows), nil
}

// replaceOrderByRand rewrites an unseeded ORDER BY RAND() LIMIT over a base
// table into a [plan.RandomSample] when an eligible [sql.OrdinalIndex] is
// available and the sample size fits within [plan.MaxSampleSize].
func replaceOrderByRand(ctx *sql.Context, limit *plan.Limit, sort *plan.Sort) (sql.Node, bool, error) {
	if limit.CalcFoundRows || len(sort.SortConditions) != 1 {
		return nil, false, nil
	}
	randFn, ok := sort.SortConditions[0].Expr.(*function.Rand)
	if !ok || randFn.Child != nil {
		return nil, false, nil
	}

	child := sort.Child
	var proj *plan.Project
	if p, ok := child.(*plan.Project); ok {
		proj, child = p, p.Child
	}
	var alias *plan.TableAlias
	if a, ok := child.(*plan.TableAlias); ok {
		alias, child = a, a.Child
	}
	resTbl, ok := child.(*plan.ResolvedTable)
	if !ok {
		return nil, false, nil
	}

	idxTbl, ok := sql.GetUnderlyingTable(resTbl.UnderlyingTable()).(sql.IndexAddressableTable)
	if !ok {
		return nil, false, nil
	}
	idxs, err := idxTbl.GetIndexes(ctx)
	if err != nil {
		return nil, false, err
	}

	candidate, totalRows, ok, err := findOrdinalIndex(ctx, idxs)
	if err != nil || !ok {
		return nil, false, err
	}

	if k, err := iters.GetInt64Value(ctx, limit.Limit); err == nil {
		if k <= 0 {
			return nil, false, nil
		}
		maxSize := plan.MaxSampleSize(ctx, totalRows)
		if totalRows > 0 && min(uint64(k), totalRows) > uint64(maxSize) {
			return nil, false, nil
		}
	}

	var ret sql.Node = plan.NewRandomSample(resTbl, idxTbl, candidate, limit.Limit, sort.SortConditions)
	if alias != nil {
		ret, err = alias.WithChildren(ctx, ret)
		if err != nil {
			return nil, false, err
		}
	}
	if proj != nil {
		ret, err = proj.WithChildren(ctx, ret)
		if err != nil {
			return nil, false, err
		}
	}
	return ret, true, nil
}

// findOrdinalIndex returns the first [sql.OrdinalIndex] in idxs that reports
// an exact ordinal count.
func findOrdinalIndex(ctx *sql.Context, idxs []sql.Index) (sql.OrdinalIndex, uint64, bool, error) {
	for _, idx := range idxs {
		ordIdx, ok := idx.(sql.OrdinalIndex)
		if !ok {
			continue
		}
		rows, ok, err := ordIdx.OrdinalCount(ctx)
		if err != nil {
			return nil, 0, false, err
		}
		if ok {
			return ordIdx, rows, true, nil
		}
	}
	return nil, 0, false, nil
}
