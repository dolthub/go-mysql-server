// Copyright 2020-2021 Dolthub, Inc.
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
	"strings"

	"github.com/dolthub/go-mysql-server/sql"
	"github.com/dolthub/go-mysql-server/sql/expression"
	"github.com/dolthub/go-mysql-server/sql/transform"
)

// Project is a projection of certain expression from the children node.
type Project struct {
	UnaryNode
	// AliasDeps maps string representations of projected GetField expressions to whether it is projected alias
	// dependency
	AliasDeps map[string]bool
	deps      sql.ColSet
	sch       sql.Schema
	ctx       *sql.Context
	// Projections are the expressions to be projected on the row returned by the child node
	Projections []sql.Expression
	// colIds stores each projected expression's output column ID from binding.
	colIds []sql.ColumnId
	// deferAllowed is true when the planbuilder allows the projection evaluation to be deferred; see CanDefer.
	deferAllowed bool
	// IncludesNestedIters is true when the projection includes nested iterators because of expressions that return
	// a RowIter.
	IncludesNestedIters bool
}

var _ sql.Expressioner = (*Project)(nil)
var _ sql.Node = (*Project)(nil)
var _ sql.Projector = (*Project)(nil)
var _ sql.CollationCoercible = (*Project)(nil)

// NewProject creates a new projection.
func NewProject(ctx *sql.Context, expressions []sql.Expression, child sql.Node) *Project {
	return &Project{
		UnaryNode:   UnaryNode{child},
		ctx:         ctx,
		Projections: expressions,
	}
}

// findDefault finds the matching GetField in the node's Schema and fills the default value in the column.
func findDefault(ctx *sql.Context, node sql.Node, gf *expression.GetField) *sql.ColumnDefaultValue {
	colSet := sql.NewColSet()
	switch n := node.(type) {
	case TableIdNode:
		colSet = n.Columns()
	case *GroupBy:
		return findDefault(ctx, n.Child, gf)
	case *HashLookup:
		return findDefault(ctx, n.Child, gf)
	case *Filter:
		return findDefault(ctx, n.Child, gf)
	case *JoinNode:
		if defVal := findDefault(ctx, n.Left(), gf); defVal != nil {
			return defVal
		}
		if defVal := findDefault(ctx, n.Right(), gf); defVal != nil {
			return defVal
		}
		return nil
	default:
		return nil
	}

	if !colSet.Contains(gf.Id()) {
		return nil
	}

	sch := node.Schema(ctx)

	idx, ok := colSet.Ordinal(gf.Id())
	if !ok {
		return nil
	}
	return sch[idx].Default
}

func unwrapGetField(expr sql.Expression) *expression.GetField {
	switch e := expr.(type) {
	case *expression.GetField:
		return e
	case *expression.Alias:
		return unwrapGetField(e.Child)
	default:
		return nil
	}
}

// ExprDeps returns a column set of the ids referenced
// in this list of expressions.
func ExprDeps(ctx *sql.Context, exprs ...sql.Expression) sql.ColSet {
	var deps sql.ColSet
	for _, e := range exprs {
		sql.Inspect(ctx, e, func(ctx *sql.Context, e sql.Expression) bool {
			switch e := e.(type) {
			case sql.IdExpression:
				deps.Add(e.Id())
			case *Subquery:
				deps.Union(e.Correlated())
			default:
			}
			return true
		})
	}
	return deps
}

// Schema implements the Node interface.
func (p *Project) Schema(ctx *sql.Context) sql.Schema {
	if p.sch == nil {
		p.sch = make(sql.Schema, len(p.Projections))
		for i, expr := range p.Projections {
			p.sch[i] = transform.ExpressionToColumn(ctx, expr, AliasSubqueryString(ctx, expr))
			if gf := unwrapGetField(expr); gf != nil {
				p.sch[i].Default = findDefault(ctx, p.Child, gf)
			}
		}
	}
	return p.sch
}

// Resolved implements the Resolvable interface.
func (p *Project) Resolved() bool {
	return p.UnaryNode.Child.Resolved() &&
		expression.ExpressionsResolved(p.Projections...)
}

func (p *Project) IsReadOnly() bool {
	return p.Child.IsReadOnly()
}

// Describe implements the sql.Describable interface.
func (p *Project) Describe(ctx *sql.Context, options sql.DescribeOptions) string {
	pr := sql.NewTreePrinter()
	_ = pr.WriteNode("Project")
	var exprs = make([]string, len(p.Projections))
	for i, expr := range p.Projections {
		exprs[i] = sql.Describe(ctx, expr, options)
	}
	columns := fmt.Sprintf("columns: [%s]", strings.Join(exprs, ", "))
	_ = pr.WriteChildren(columns, sql.Describe(ctx, p.Child, options))
	return pr.String()
}

// String implements the fmt.Stringer interface.
func (p *Project) String() string {
	return p.Describe(p.ctx, sql.DescribeOptions{
		Analyze:   false,
		Estimates: false,
		Debug:     false,
	})
}

// DebugString implements the sql.DebugStringer interface.
func (p *Project) DebugString(ctx *sql.Context) string {
	return p.Describe(ctx, sql.DescribeOptions{
		Analyze:   false,
		Estimates: false,
		Debug:     true,
	})
}

// Expressions implements the Expressioner interface.
func (p *Project) Expressions() []sql.Expression {
	return p.Projections
}

// ProjectedExprs implements sql.Projector
func (p *Project) ProjectedExprs() []sql.Expression {
	return p.Projections
}

// WithChildren implements the Node interface.
func (p *Project) WithChildren(ctx *sql.Context, children ...sql.Node) (sql.Node, error) {
	if len(children) != 1 {
		return nil, sql.ErrInvalidChildrenNumber.New(p, len(children), 1)
	}
	np := *p
	np.Child = children[0]
	np.sch = nil
	return &np, nil
}

// CollationCoercibility implements the interface sql.CollationCoercible.
func (p *Project) CollationCoercibility(ctx *sql.Context) (collation sql.CollationID, coercibility byte) {
	return sql.GetCoercibility(ctx, p.Child)
}

// WithExpressions implements the Expressioner interface.
func (p *Project) WithExpressions(ctx *sql.Context, exprs ...sql.Expression) (sql.Node, error) {
	if len(exprs) != len(p.Projections) {
		return nil, sql.ErrInvalidChildrenNumber.New(p, len(exprs), len(p.Projections))
	}
	np := *p
	np.Projections = exprs
	np.sch = nil
	return &np, nil
}

// IsColumnProjection returns whether every expression in |projections| is a column of the input row, possibly aliased.
// Such a projection only selects and reorders the values of each row: it evaluates nothing and doesn't use the
// session, so it can be deferred to the goroutine that converts result rows to wire format.
func IsColumnProjection(projections []sql.Expression) bool {
	for _, e := range projections {
		if a, ok := e.(*expression.Alias); ok {
			e = a.Child
		}
		if _, ok := e.(*expression.GetField); !ok {
			return false
		}
	}
	return true
}

// CanDefer returns whether the projection evaluation can be deferred to row spooling, which allows us to avoid a
// separate iterator for the project node. That requires the planbuilder to have allowed it with WithCanDefer, and
// the projection to select only columns, since rows are spooled on a different goroutine than the one running the
// query; see IsColumnProjection.
func (p *Project) CanDefer() bool {
	return p.deferAllowed && IsColumnProjection(p.Projections)
}

// WithCanDefer returns a new Project that allows its evaluation to be deferred to row spooling if |canDefer| is true.
// CanDefer reports whether it can be.
func (p *Project) WithCanDefer(canDefer bool) *Project {
	np := *p
	np.deferAllowed = canDefer
	return &np
}

// WithIncludesNestedIters returns a new Project with the IncludesNestedIters field set to the given value.
func (p *Project) WithIncludesNestedIters(includesNestedIters bool) *Project {
	np := *p
	np.IncludesNestedIters = includesNestedIters
	np.deferAllowed = false
	return &np
}

// WithAliasDeps returns a new Project with the AliasDeps field set to the given map.AliasDeps maps string
// representations of projected GetField expressions to whether it is projected alias dependency
func (p *Project) WithAliasDeps(aliasDeps map[string]bool) *Project {
	np := *p
	np.AliasDeps = aliasDeps
	return &np
}

// ColId returns the output [sql.ColumnId] for projected expression |i|,
// preferring the expression's own [sql.IdExpression] ID and falling back to
// the binding ID recorded on |p|.
func (p *Project) ColId(i int) sql.ColumnId {
	if i < len(p.Projections) {
		if ide, ok := p.Projections[i].(sql.IdExpression); ok && ide.Id() != 0 {
			return ide.Id()
		}
	}
	if i < len(p.colIds) {
		return p.colIds[i]
	}
	return 0
}

// WithColIds returns a copy of |p| with output column IDs set to |ids|.
func (p *Project) WithColIds(ids []sql.ColumnId) *Project {
	np := *p
	np.colIds = ids
	return &np
}
