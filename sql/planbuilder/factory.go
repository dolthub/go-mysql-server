// Copyright 2023 Dolthub, Inc.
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

package planbuilder

import (
	"math"
	"strings"

	"github.com/dolthub/go-mysql-server/sql"
	"github.com/dolthub/go-mysql-server/sql/expression"
	"github.com/dolthub/go-mysql-server/sql/plan"
	"github.com/dolthub/go-mysql-server/sql/transform"
	"github.com/dolthub/go-mysql-server/sql/types"
)

// factory functions should apply all optimizations to an expression
// that are always costing/simplification wins. Each function will be a series
// of optimizations local to this specific node.
//
// TODO: split this into a factory object/package when we start memoizing the plan
// TODO: switch statement for each type
// TODO: logging when optimizations triggered

type factory struct {
	debug bool
}

func (f *factory) log(ctx *sql.Context, s string) {
	if f.debug {
		ctx.GetLogger().Info(s)
	}
}

func (f *factory) buildProject(ctx *sql.Context, p *plan.Project, subquery bool) (sql.Node, error) {
	{
		// todo generalize this. proj->proj with subquery expression alias
		// references are one problem.
		if sqa, _ := p.Child.(*plan.SubqueryAlias); sqa != nil && p.Schema(ctx).Equals(sqa.Schema(ctx)) {
			f.log(ctx, "eliminated projection")
			return sqa, nil
		}
	}

	{
		// project->project=>project
		if p2, _ := p.Child.(*plan.Project); p2 != nil {
			if !subquery {
				// it is important to bisect subquery expression alias inputs
				// into a separate projection with current exec impl
				adjGraph := make(map[sql.ColumnId]sql.Expression, 0)
				for _, e := range p2.Projections {
					// inner projections track/collapse alias refs
					_, err := aliasTrackAndReplace(ctx, adjGraph, e)
					if err != nil {
						return nil, err
					}
				}

				var newP []sql.Expression
				for _, e := range p.Projections {
					//outer projections are the ones we want, with aliases replaced
					newE, err := aliasTrackAndReplace(ctx, adjGraph, e)
					if err != nil {
						return nil, err
					}
					newP = append(newP, newE)
				}
				return plan.NewProject(ctx, newP, p2.Child), nil
			}
		}
	}
	return p, nil
}

func aliasTrackAndReplace(ctx *sql.Context, adj map[sql.ColumnId]sql.Expression, e sql.Expression) (sql.Expression, error) {
	var id sql.ColumnId
	if ide, ok := e.(sql.IdExpression); ok {
		id = ide.Id()
	}
	newE, _, err := transform.Expr(ctx, e, func(ctx *sql.Context, e sql.Expression) (sql.Expression, transform.TreeIdentity, error) {
		switch e := e.(type) {
		case *expression.GetField:
			if a, _ := adj[sql.ColumnId(e.Index())]; a != nil {
				if _, ok := a.(*expression.Alias); ok {
					// prefer outer-most field reference, is case-sensitive
					return a, transform.NewTree, nil
				}
			}
		default:
		}
		return e, transform.SameTree, nil
	})
	if err != nil {
		return nil, err
	}
	if id > 0 {
		adj[id] = newE
	}
	return newE, nil
}

func isStringCastType(castToType string) bool {
	switch strings.ToLower(castToType) {
	case expression.ConvertToChar, expression.ConvertToNChar, expression.ConvertToBinary:
		return true
	default:
		return false
	}
}

func charCastMaxBytesPerChar(ctx *sql.Context, castToType, charset string) int64 {
	if charset != "" {
		if cs, err := sql.ParseCharacterSet(charset); err == nil && cs.MaxLength() > 0 {
			return cs.MaxLength()
		}
	}

	if strings.ToLower(castToType) == expression.ConvertToNChar {
		return sql.CharacterSet_utf8mb3.MaxLength()
	}

	if ctx != nil && ctx.Session != nil {
		if maxLen := ctx.GetCharacterSet().MaxLength(); maxLen > 0 {
			return maxLen
		}
	}

	return sql.Collation_Default.CharacterSet().MaxLength()
}

func (f *factory) buildConvert(ctx *sql.Context, expr sql.Expression, castToType, charset string, typeLength, typeScale int, hasTypeLength, explicit bool) (sql.Expression, error) {
	convType, err := expression.CreateConvertType(castToType, typeLength, typeScale)
	if err != nil {
		return nil, err
	}

	var n *expression.Convert
	truncates := hasTypeLength && isStringCastType(castToType)

	// MySQL rejects display widths above 4294967295 for CHAR/NCHAR/BINARY conversions with error 1439,
	// and CHAR/NCHAR widths whose max byte length overflows uint32 with error 1690.
	if truncates {
		if int64(typeLength) > math.MaxUint32 {
			return nil, sql.ErrTooBigDisplayWidth.New("cast as char", math.MaxUint32)
		}

		if strings.ToLower(castToType) != expression.ConvertToBinary {
			maxCharBytes := charCastMaxBytesPerChar(ctx, castToType, charset)
			if int64(typeLength) > math.MaxUint32/maxCharBytes {
				return nil, sql.ErrIntegerOutOfRange.New("char(n)", "cast_as_char")
			}
		}

		n = expression.NewConvertWithExplicitLength(expr, convType, castToType, typeLength, typeScale)
	} else {
		n = expression.NewConvertWithLengthAndScale(expr, convType, castToType, typeLength, typeScale)
	}

	// The converted type of a CHAR or BINARY conversion doesn't carry its length, so a conversion that may truncate
	// its input can't be eliminated even when the types match.
	// Explicit integer casts carry different decimal precision metadata from their operands, even when the SQL types
	// are equal.
	if !truncates && expr.Type(ctx).Equals(n.Type(ctx)) && (!explicit || !types.IsInteger(n.Type(ctx))) {
		f.log(ctx, "eliminated convert")
		return expr, nil
	}

	if types.IsText(n.Type(ctx)) && types.IsEnum(expr.Type(ctx)) {
		newNode, err := n.WithChildren(ctx, expression.NewEnumToString(expr))
		if err != nil {
			return nil, err
		}
		return newNode, nil
	}
	return n, nil
}

func (f *factory) buildJoin(ctx *sql.Context, l, r sql.Node, op plan.JoinType, cond sql.Expression) (sql.Node, error) {
	{
		// fold empty joins
		// TODO: shouldn't be allowed for right outer joins or full outer joins
		// https://github.com/dolthub/dolt/issues/10445
		if _, empty := l.(*plan.EmptyTable); empty {
			f.log(ctx, "folded empty table join")
			return plan.NewEmptyTableWithSchema(append(l.Schema(ctx), r.Schema(ctx)...)), nil
		}
		// TODO: shouldn't be allowed for full outer joins either https://github.com/dolthub/dolt/issues/10445
		if _, empty := r.(*plan.EmptyTable); empty && !op.IsLeftOuter() {
			f.log(ctx, "folded empty table join")
			return plan.NewEmptyTableWithSchema(append(l.Schema(ctx), r.Schema(ctx)...)), nil
		}
	}

	// TODO: transpose BEFORE folding empty table joins https://github.com/dolthub/dolt/issues/10445
	{
		// transpose right joins
		if op.IsRightOuter() {
			f.log(ctx, "transposed right join")
			return f.buildJoin(ctx, r, l, plan.JoinTypeLeftOuter, cond)
		}
		if op == plan.JoinTypeLateralRight {
			f.log(ctx, "transposed right join")
			return f.buildJoin(ctx, r, l, plan.JoinTypeLateralLeft, cond)
		}
	}
	return plan.NewJoin(ctx, l, r, op, cond), nil
}

func (f *factory) buildTableAlias(name string, child sql.Node) (plan.TableIdNode, error) {
	{
		// deduplicate tableAlias->tableAlias and tableAlias->subqueryAlias
		switch n := child.(type) {
		case *plan.TableAlias:
			return n.WithName(name).(plan.TableIdNode), nil
		case *plan.SubqueryAlias:
			return n.WithName(name).(plan.TableIdNode), nil
		case plan.TableIdNode:
			return plan.NewTableAlias(name, child).WithId(n.Id()).WithColumns(n.Columns()), nil
		default:
			return plan.NewTableAlias(name, child), nil
		}
	}
}

// buildDistinct will wrap the child node in a distinct node depending on the Sort nodes and Projections there.
// If the sort fields are a subset of the projection fields:
//
//	project(sort(table)) -> sort(distinct(project(table)))
//
// otherwise, it is:
//
//	project(sort(table)) -> distinct(sort(project(table)))
//
// With DISTINCT ON columns, we may use columns that are not referenced by the projection, and therefore it must be
// pushed under it. This also means that the sort node has to be pushed under distinct as well.
func (f *factory) buildDistinct(ctx *sql.Context, child sql.Node, refsSubquery bool, distinctOn []sql.Expression) (sql.Node, error) {
	if len(distinctOn) > 0 {
		if proj, isProj := child.(*plan.Project); isProj {
			if sort, isSort := proj.Child.(*plan.Sort); isSort {
				dMap := make(map[string]struct{})
				for _, expr := range distinctOn {
					dMap[strings.ToLower(expr.String())] = struct{}{}
				}
				minMatching := min(len(distinctOn), len(sort.SortConditions))
				for i := 0; i < minMatching; i++ {
					if _, ok := dMap[strings.ToLower(sort.SortConditions[i].Expr.String())]; !ok {
						return nil, sql.ErrDistinctOnMatchOrderBy.New()
					}
				}
			}
			distinct := plan.NewDistinct(proj.Child, distinctOn...)
			proj.Child = distinct
			return proj, nil
		}
	} else if proj, isProj := child.(*plan.Project); isProj {
		// TODO: if projection columns are just primary key, distinct is no-op
		// TODO: distinct literals are just one row
		if sort, isSort := proj.Child.(*plan.Sort); isSort {
			if rewritten, ok := rewriteDistinctSortConditions(ctx, proj.Projections, sort.SortConditions); ok {
				proj.Child = sort.Child
				// collapse potential redundant project->project
				proj, err := f.buildProject(ctx, proj, refsSubquery)
				if err != nil {
					return nil, err
				}
				sort.SortConditions = rewritten
				sort.Child = plan.NewDistinct(proj, distinctOn...)
				return sort, nil
			}
		}
	}
	return plan.NewDistinct(child, distinctOn...), nil
}

// rewriteDistinctSortConditions rewrites |sortConditions| to reference outputs
// of |projections| so sorting can run above Distinct(Project(...)).
//
// Each matched alias becomes a GetField referencing its projected column ID,
// avoiding reads of columns dropped by Project. It returns false if any sort
// term does not match an output of |projections|.
func rewriteDistinctSortConditions(
	ctx *sql.Context,
	projections []sql.Expression,
	sortConditions sql.SortConditions,
) (sql.SortConditions, bool) {
	byId := make(map[sql.ColumnId]sql.Expression, len(projections))
	byExpr := make(map[string]sql.Expression, len(projections)*2)

	for _, p := range projections {
		switch p := p.(type) {
		case *expression.GetField:
			if p.Id() != 0 {
				byId[p.Id()] = p
			}
			byExpr[strings.ToLower(p.String())] = p
		case *expression.Alias:
			if p.Id() == 0 {
				continue
			}
			ref := expression.NewGetField(int(p.Id()), p.Type(ctx), p.Name(), p.IsNullable(ctx))
			byId[p.Id()] = ref
			byExpr[strings.ToLower(p.String())] = ref
			byExpr[strings.ToLower(p.Child.String())] = ref
		case *expression.Literal:
			byExpr[strings.ToLower(p.String())] = p
		}
	}

	rewritten := make(sql.SortConditions, len(sortConditions))
	for i, s := range sortConditions {
		var match sql.Expression
		if gf, ok := s.Expr.(*expression.GetField); ok && gf.Id() != 0 {
			match = byId[gf.Id()]
		}
		if match == nil {
			match = byExpr[strings.ToLower(s.Expr.String())]
		}
		if match == nil {
			return nil, false
		}
		s.Expr = match
		rewritten[i] = s
	}
	return rewritten, true
}

func (f *factory) buildSort(ctx *sql.Context, child sql.Node, exprs sql.SortConditions, deps sql.ColSet, subquery bool) (sql.Node, error) {
	{
		// The default binder behavior adds a projection before and after
		// sort nodes for alias dependency correctness. In many cases the sort
		// does not reference an alias, and it is beneficial to hoist the inner
		// projection which lets the optimizer (1) remove redundant projections
		// and usually (2) more aggressively prune table columns.
		// (proj ->) sort -> proj -> child
		// =>
		// (proj ->) proj -> sort -> child
		// =>
		// (proj ->) sort -> child
		if p, ok := child.(*plan.Project); ok {
			var aliases []sql.Expression
			var aliasCols sql.ColSet
			for _, p := range p.Projections {
				if a, ok := p.(*expression.Alias); ok {
					aliasCols.Add(a.Id())
					aliases = append(aliases, p)
				}
			}
			if !aliasCols.Intersects(deps) {
				newP := plan.NewProject(ctx, p.Projections, plan.NewSort(exprs, p.Child))
				return f.buildProject(ctx, newP, subquery)
			}
		}
	}

	return plan.NewSort(exprs, child), nil
}
