package analyzer

import (
	"slices"

	"github.com/dolthub/go-mysql-server/sql"
	"github.com/dolthub/go-mysql-server/sql/expression"
	"github.com/dolthub/go-mysql-server/sql/plan"
	"github.com/dolthub/go-mysql-server/sql/sets"
	"github.com/dolthub/go-mysql-server/sql/transform"
)

// pullUpSort pulls [plan.Sort] above cardinality-reducing operators when sort
// keys remain available from the reduced output so sorting runs on fewer rows.
//
// It runs after replaceIdxSort so index-backed sorts are already eliminated,
// and before assignExecIndexes so column IDs remain authoritative.
func pullUpSort(ctx *sql.Context, a *Analyzer, n sql.Node, scope *plan.Scope, sel RuleSelector, qFlags *sql.QueryFlags) (sql.Node, transform.TreeIdentity, error) {
	if !n.Resolved() {
		return n, transform.SameTree, nil
	}
	return transform.NodeWithCtx(ctx, n, nil, func(ctx *sql.Context, c transform.Context) (sql.Node, transform.TreeIdentity, error) {
		d, ok := c.Node.(*plan.Distinct)
		if !ok {
			return c.Node, transform.SameTree, nil
		}
		pulled, changed, err := pullUpSortAboveDistinct(ctx, d, c.Parent)
		if err != nil || !changed {
			return c.Node, transform.SameTree, err
		}
		return pulled, transform.NewTree, nil
	})
}

// pullUpSortAboveDistinct rewrites |d| to place an underlying [plan.Sort] above
// [plan.Distinct] when every sort key matches a projected output column.
//
// It declines for DISTINCT ON (which depends on sorting below deduplication)
// and when |parent| is a [plan.Limit] or [plan.Offset] with an unreferenced
// computed projection, preserving early termination.
func pullUpSortAboveDistinct(ctx *sql.Context, d *plan.Distinct, parent sql.Node) (sql.Node, bool, error) {
	if len(d.DistinctOn()) > 0 {
		return nil, false, nil
	}

	// Unwrap an optional Project between Distinct and Sort. Without one,
	// Distinct keeps the full row schema so Sort can move above directly.
	child := d.Child
	proj, hasProj := child.(*plan.Project)
	if hasProj {
		child = proj.Child
	}
	sort, ok := child.(*plan.Sort)
	if !ok || len(sort.SortConditions) == 0 {
		return nil, false, nil
	}
	if !hasProj {
		return plan.NewSort(sort.SortConditions, plan.NewDistinct(sort.Child)), true, nil
	}

	_, hasLimit := parent.(*plan.Limit)
	if !hasLimit {
		_, hasLimit = parent.(*plan.Offset)
	}

	// Iterate backwards so the first projection owning an ID wins.
	var unrefComputed sets.FastIntSet
	byId := make(map[sql.ColumnId]int, len(proj.Projections))
	for j, pe := range slices.Backward(proj.Projections) {
		byId[proj.ColId(j)] = j
		unwrapped := unwrapAliasExpr(pe)
		if ide, ok := unwrapped.(sql.IdExpression); ok {
			byId[ide.Id()] = j
		}
		if hasLimit {
			switch unwrapped.(type) {
			case nil, *expression.GetField, *expression.Literal:
			default:
				unrefComputed.Add(j)
			}
		}
	}

	var byExpr map[string]int
	newConds := make(sql.SortConditions, len(sort.SortConditions))
	for i, sc := range sort.SortConditions {
		j, found := 0, false
		if ide, ok := sc.Expr.(sql.IdExpression); ok && ide.Id() != 0 {
			j, found = byId[ide.Id()]
		}
		if !found {
			target := unwrapAliasExpr(sc.Expr)
			if target == nil || transform.InspectExpr(ctx, target, func(ctx *sql.Context, child sql.Expression) bool {
				nd, ok := child.(sql.NonDeterministicExpression)
				return ok && nd.IsNonDeterministic()
			}) {
				return nil, false, nil
			}
			if byExpr == nil {
				byExpr = make(map[string]int, len(proj.Projections))
				for k, pe := range slices.Backward(proj.Projections) {
					if e := unwrapAliasExpr(pe); e != nil {
						byExpr[e.String()] = k
					}
				}
			}
			if j, found = byExpr[target.String()]; !found {
				return nil, false, nil
			}
		}

		unrefComputed.Remove(j)
		newConds[i] = sc
		switch pe := proj.Projections[j].(type) {
		case *expression.Literal, *expression.ProcedureParam, *expression.GetField:
			newConds[i].Expr = pe
		default:
			id := proj.ColId(j)
			if id == 0 {
				return nil, false, nil
			}
			name := pe.String()
			if alias, ok := pe.(*expression.Alias); ok {
				name = alias.Name()
			}
			newConds[i].Expr = expression.NewGetField(j, pe.Type(ctx), name, pe.IsNullable(ctx)).WithId(id)
		}
	}

	if !unrefComputed.Empty() {
		return nil, false, nil
	}

	newProj, err := proj.WithChildren(ctx, sort.Child)
	if err != nil {
		return nil, false, err
	}
	return plan.NewSort(newConds, plan.NewDistinct(newProj)), true, nil
}

// unwrapAliasExpr returns the child expression of |e| when |e| is an
// [expression.Alias], or |e| itself.
func unwrapAliasExpr(e sql.Expression) sql.Expression {
	if a, ok := e.(*expression.Alias); ok {
		return a.Child
	}
	return e
}
