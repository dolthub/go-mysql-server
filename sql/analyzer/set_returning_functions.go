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
	"github.com/dolthub/go-mysql-server/sql/expression"
	"github.com/dolthub/go-mysql-server/sql/plan"
	"github.com/dolthub/go-mysql-server/sql/transform"
)

// expandSetReturningFunctions sets IncludesNestedIters on every Project with a set-returning function in its
// projections, which expands those functions into rows. A Project only expands a single level of set-returning
// functions, so those nested inside the arguments of others, such as srf(1, srf(1, 3)), are first split into a
// Project per level. This must run before exec indexes are assigned.
func expandSetReturningFunctions(ctx *sql.Context, a *Analyzer, node sql.Node, scope *plan.Scope, sel RuleSelector, qFlags *sql.QueryFlags) (sql.Node, transform.TreeIdentity, error) {
	return transform.NodeWithOpaque(ctx, node, func(ctx *sql.Context, n sql.Node) (sql.Node, transform.TreeIdentity, error) {
		project, ok := n.(*plan.Project)
		if !ok || project.IncludesNestedIters {
			return n, transform.SameTree, nil
		}
		maxLevel := 0
		for _, proj := range project.Projections {
			maxLevel = max(maxLevel, srfLevel(proj))
		}
		if maxLevel == 0 {
			return n, transform.SameTree, nil
		}
		newNode, err := splitNestedSRFs(ctx, project, maxLevel)
		return newNode, transform.NewTree, err
	})
}

// splitNestedSRFs returns |project| with its set-returning functions below |maxLevel| moved into a Project per level
// beneath it. Each of those passes through the fields referenced by the levels above it, along with its set-returning
// functions, which the levels above read by name.
func splitNestedSRFs(ctx *sql.Context, project *plan.Project, maxLevel int) (sql.Node, error) {
	levels := make([][]sql.Expression, maxLevel)
	var rewrite func(expr sql.Expression) (sql.Expression, error)
	rewrite = func(expr sql.Expression) (sql.Expression, error) {
		level := srfLevel(expr)
		if children := expr.Children(); len(children) > 0 {
			newChildren := make([]sql.Expression, len(children))
			for i, child := range children {
				var err error
				if newChildren[i], err = rewrite(child); err != nil {
					return nil, err
				}
			}
			var err error
			if expr, err = expr.WithChildren(ctx, newChildren...); err != nil {
				return nil, err
			}
		}
		if !isSetReturningExpr(expr) || level == maxLevel {
			return expr, nil
		}
		name := expr.String()
		levels[level] = append(levels[level], expression.NewAlias(ctx, name, expr))
		return expression.NewGetField(0, expr.Type(ctx), name, true), nil
	}

	newProjections := make([]sql.Expression, len(project.Projections))
	for i, proj := range project.Projections {
		var err error
		if newProjections[i], err = rewrite(proj); err != nil {
			return nil, err
		}
	}

	inners := make([]*plan.Project, maxLevel)
	referenced := newProjections
	created := make(map[string]struct{})
	for level := maxLevel - 1; level >= 1; level-- {
		for _, srf := range levels[level] {
			created[srf.(*expression.Alias).Name()] = struct{}{}
		}
		var passthrough []sql.Expression
		seen := make(map[string]struct{})
		for _, expr := range referenced {
			transform.InspectExpr(ctx, expr, func(ctx *sql.Context, e sql.Expression) bool {
				if gf, ok := e.(*expression.GetField); ok {
					if _, ok = created[gf.Name()]; !ok {
						if _, ok = seen[gf.String()]; !ok {
							seen[gf.String()] = struct{}{}
							passthrough = append(passthrough, gf)
						}
					}
				}
				return false
			})
		}
		inners[level] = plan.NewProject(ctx, append(passthrough, levels[level]...), nil).WithIncludesNestedIters(true)
		referenced = append(referenced, levels[level]...)
	}

	child := project.Child
	for level := 1; level < maxLevel; level++ {
		var err error
		if child, err = inners[level].WithChildren(ctx, child); err != nil {
			return nil, err
		}
	}
	newProject, err := project.WithIncludesNestedIters(true).WithExpressions(ctx, newProjections...)
	if err != nil {
		return nil, err
	}
	return newProject.WithChildren(ctx, child)
}

// srfLevel returns one more than the deepest level within the arguments of a set-returning function, or the deepest
// level within any other expression.
func srfLevel(expr sql.Expression) int {
	childLevel := 0
	for _, child := range expr.Children() {
		childLevel = max(childLevel, srfLevel(child))
	}
	if isSetReturningExpr(expr) {
		return childLevel + 1
	}
	return childLevel
}

// isSetReturningExpr returns whether the expression is a set-returning function.
func isSetReturningExpr(expr sql.Expression) bool {
	rie, ok := expr.(sql.RowIterExpression)
	return ok && rie.ReturnsRowIter()
}
