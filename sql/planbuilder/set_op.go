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
	"fmt"

	ast "github.com/dolthub/vitess/go/vt/sqlparser"

	"github.com/dolthub/go-mysql-server/sql"
	"github.com/dolthub/go-mysql-server/sql/expression"
	"github.com/dolthub/go-mysql-server/sql/plan"
	"github.com/dolthub/go-mysql-server/sql/transform"
	"github.com/dolthub/go-mysql-server/sql/types"
)

func hasRecursiveCte(ctx *sql.Context, node sql.Node) bool {
	hasRCTE := false
	transform.InspectWithOpaque(ctx, node, func(ctx *sql.Context, n sql.Node) bool {
		if _, ok := n.(*plan.RecursiveTable); ok {
			hasRCTE = true
			return false
		}
		return true
	})
	return hasRCTE
}

// buildSetOp builds the [plan.SetOp] tree for |u| and, when |mergeSchemas| is
// true, converts mismatched column types once across all leaves.
func (b *Builder) buildSetOp(inScope *scope, u *ast.SetOp, mergeSchemas bool) (outScope *scope) {
	var leftScope, rightScope *scope
	if inner := unwrapSetOpBranch(u.Left); inner != nil {
		leftScope = b.buildSetOp(inScope, inner, false)
	} else {
		leftScope = b.buildSelectStmt(inScope, u.Left)
	}
	if inner := unwrapSetOpBranch(u.Right); inner != nil {
		rightScope = b.buildSetOp(inScope, inner, false)
	} else {
		rightScope = b.buildSelectStmt(inScope, u.Right)
	}

	var setOpType int
	switch u.Type {
	case ast.UnionStr, ast.UnionAllStr, ast.UnionDistinctStr:
		setOpType = plan.UnionType
	case ast.IntersectStr, ast.IntersectAllStr, ast.IntersectDistinctStr:
		setOpType = plan.IntersectType
	case ast.ExceptStr, ast.ExceptAllStr, ast.ExceptDistinctStr:
		setOpType = plan.ExceptType
	default:
		b.handleErr(fmt.Errorf("unknown union type %s", u.Type))
	}

	if setOpType != plan.UnionType {
		if hasRecursiveCte(b.ctx, leftScope.node) {
			b.handleErr(sql.ErrRecursiveCTENotUnion.New())
		}
		if hasRecursiveCte(b.ctx, rightScope.node) {
			b.handleErr(sql.ErrRecursiveCTENotUnion.New())
		}
	}

	// all is not distinct
	distinct := true
	switch u.Type {
	case ast.UnionAllStr, ast.IntersectAllStr, ast.ExceptAllStr:
		distinct = false
	}

	b.validateSetOpOrderBy(u.OrderBy)

	// mysql errors for order by right projection
	orderByScope := b.analyzeOrderBy(leftScope, leftScope, u.OrderBy)

	b.tabId++
	tabId := b.tabId
	mergedCols := b.mergeSetOpScopeColumns(leftScope.cols, rightScope.cols, tabId)
	mergedById := make(map[columnId]scopeColumn, len(mergedCols))
	var colSet sql.ColSet
	for _, c := range mergedCols {
		colSet.Add(sql.ColumnId(c.id))
		if _, ok := mergedById[c.id]; !ok {
			mergedById[c.id] = c
		}
	}
	// ORDER BY should use the type and nullability of the corresponding merged column
	for i, c := range orderByScope.cols {
		if merged, ok := mergedById[c.id]; ok {
			orderByScope.cols[i].scalar = nil
			orderByScope.cols[i].typ = merged.typ
			orderByScope.cols[i].nullable = merged.nullable
		}
	}
	sortConditions := b.buildSortConditions(orderByScope, transform.NewTree)

	limit := b.buildLimit(inScope, u.Limit)
	offset := b.buildOffset(inScope, u.Limit)
	n, ok := leftScope.node.(*plan.SetOp)
	if ok {
		if len(n.SortConditions) > 0 {
			if len(sortConditions) > 0 {
				err := sql.ErrConflictingExternalQuery.New()
				b.handleErr(err)
			}
			sortConditions = n.SortConditions
		}
		if n.Limit != nil {
			if limit != nil {
				err := fmt.Errorf("conflicing external LIMIT")
				b.handleErr(err)
			}
			limit = n.Limit
		}
		if n.Offset != nil {
			if offset != nil {
				err := fmt.Errorf("conflicing external OFFSET")
				b.handleErr(err)
			}
			offset = n.Offset
		}
		leftScope.node = plan.NewSetOp(n.SetOpType, n.Left(), n.Right(), n.Distinct, nil, nil, nil).WithColumns(n.Columns()).WithId(n.Id())
	}

	ret := plan.NewSetOp(setOpType, leftScope.node, rightScope.node, distinct, limit, offset, sortConditions).WithId(tabId).WithColumns(colSet)
	outScope = leftScope
	if mergeSchemas {
		outScope.node = b.mergeSetOpSchemas(ret.(*plan.SetOp))
	} else {
		outScope.node = ret
	}
	outScope.cols = mergedCols
	return
}

// unwrapSetOpBranch returns the inner [ast.SetOp] when |branch| is a nested
// set operation without outer clauses, or nil otherwise.
func unwrapSetOpBranch(branch ast.SelectStatement) *ast.SetOp {
	switch s := branch.(type) {
	case *ast.SetOp:
		if s.With == nil {
			return s
		}
	case *ast.ParenSelect:
		if len(s.OrderBy) == 0 && s.Limit == nil {
			if inner, ok := s.Select.(*ast.SetOp); ok && inner.With == nil {
				return inner
			}
		}
	}
	return nil
}

// validateSetOpOrderBy checks the ORDER BY clause in a set op for any possible errors
func (b *Builder) validateSetOpOrderBy(order ast.OrderBy) {
	for i, o := range order {
		expr := unwrapExpression(o.Expr)
		switch e := expr.(type) {
		case *ast.ColName:
			qualifier := e.Qualifier.Name.String()
			if len(qualifier) != 0 {
				b.handleErr(ErrQualifiedOrderBy.New(qualifier))
			}
			continue
		case *ast.SQLVal:
			continue
		}

		ast.Walk(func(node ast.SQLNode) (bool, error) {
			fe, ok := node.(*ast.FuncExpr)
			if !ok {
				return true, nil
			}
			if fe.Over != nil {
				b.handleErr(sql.ErrSetOpOrderByAggregation.New(i + 1))
				return false, nil
			}
			if isAgg, err := IsAggregateFunc(b.ctx, fe.Name.Lowered()); err == nil && isAgg {
				b.handleErr(sql.ErrSetOpOrderByAggregation.New(i + 1))
				return false, nil
			}
			return true, nil
		}, expr)
	}
}

func (b *Builder) mergeSetOpScopeColumns(left, right []scopeColumn, tabId sql.TableId) []scopeColumn {
	lLen, rLen := len(left), len(right)
	if lLen != rLen {
		err := ErrSelectsDifferentLength.New(lLen, rLen)
		b.handleErr(err)
	}

	merged := make([]scopeColumn, len(left))
	for i := range left {
		merged[i] = scopeColumn{
			tableId:     tabId,
			db:          left[i].db,
			table:       left[i].table,
			col:         left[i].col,
			originalCol: left[i].originalCol,
			id:          left[i].id,
			typ:         types.GeneralizeTypes(left[i].typ, right[i].typ),
			nullable:    left[i].nullable || right[i].nullable,
		}
	}
	return merged
}

// mergeSetOpSchemas wraps every leaf of |u| in a projection converting
// mismatched column types to one common type across the full tree.
func (b *Builder) mergeSetOpSchemas(u *plan.SetOp) sql.Node {
	leaves := collectSetOpLeaves(u)
	numCols := len(leaves[0].Schema(b.ctx))
	for _, leaf := range leaves[1:] {
		if n := len(leaf.Schema(b.ctx)); n != numCols {
			b.handleErr(ErrSelectsDifferentLength.New(numCols, n))
		}
	}

	targets, hasDiff := b.computeSetOpTargets(leaves, numCols)
	if !hasDiff {
		return u
	}
	return b.applySetOpTargets(u, targets)
}

// setOpColTarget holds the merged conversion target for one set operation
// column across all branches.
type setOpColTarget struct {
	// typ is the accumulated column type across visited branches.
	typ sql.Type
	// convertTo is the target conversion kind passed to buildConvert.
	convertTo string
	// length is the DECIMAL precision for the target conversion.
	length int
	// scale is the DECIMAL scale for the target conversion.
	scale int
	// hasDiff reports whether branches disagree on this column's type.
	hasDiff bool
}

// collectSetOpLeaves returns all non-[plan.SetOp] leaf nodes of |root| in
// left-to-right order without recursing on deep chains.
func collectSetOpLeaves(root *plan.SetOp) []sql.Node {
	var leaves []sql.Node
	stack := []sql.Node{root}
	for len(stack) > 0 {
		n := stack[len(stack)-1]
		stack = stack[:len(stack)-1]
		if so, ok := n.(*plan.SetOp); ok {
			stack = append(stack, so.Right(), so.Left())
			continue
		}
		leaves = append(leaves, n)
	}
	return leaves
}

// computeSetOpTargets determines the common conversion target for each column
// across |leaves| and reports whether any column needs conversion.
func (b *Builder) computeSetOpTargets(leaves []sql.Node, numCols int) ([]setOpColTarget, bool) {
	firstSchema := leaves[0].Schema(b.ctx)
	targets := make([]setOpColTarget, numCols)
	for i := range numCols {
		targets[i].typ = firstSchema[i].Type
	}

	hasDiff := false
	for _, leaf := range leaves[1:] {
		s := leaf.Schema(b.ctx)
		for i := range numCols {
			colType := s[i].Type
			if targets[i].typ.Equals(colType) {
				continue
			}
			targets[i].hasDiff = true
			hasDiff = true

			switch {
			case types.IsNullType(colType):
				if targets[i].convertTo == "" {
					targets[i].convertTo, targets[i].length, targets[i].scale = setOpConvertType(b.ctx, targets[i].typ, colType)
				}
			case types.IsNullType(targets[i].typ):
				targets[i].typ = colType
				targets[i].convertTo, targets[i].length, targets[i].scale = setOpConvertType(b.ctx, colType, types.Null)
			default:
				targets[i].convertTo, targets[i].length, targets[i].scale = setOpConvertType(b.ctx, targets[i].typ, colType)
				convType, err := expression.CreateConvertType(targets[i].convertTo, targets[i].length, targets[i].scale)
				if err != nil {
					b.handleErr(err)
				}
				targets[i].typ = convType
			}
		}
	}
	return targets, hasDiff
}

// applySetOpTargets wraps each leaf of |n| in a projection applying |targets|
// to columns whose types differed across branches.
func (b *Builder) applySetOpTargets(n sql.Node, targets []setOpColTarget) sql.Node {
	if so, ok := n.(*plan.SetOp); ok {
		left := b.applySetOpTargets(so.Left(), targets)
		right := b.applySetOpTargets(so.Right(), targets)
		ret, err := so.WithChildren(b.ctx, left, right)
		if err != nil {
			b.handleErr(err)
		}
		return ret
	}

	s := n.Schema(b.ctx)
	ids := colIdsForRel(b.ctx, n)
	exprs := make([]sql.Expression, len(s))
	for i := range s {
		exprs[i] = expression.NewGetFieldWithTable(int(ids[i]), 0, s[i].Type, s[i].DatabaseSource, s[i].Source, s[i].Name, s[i].Nullable)
		if !targets[i].hasDiff {
			continue
		}
		conv, err := b.f.buildConvert(b.ctx, exprs[i], targets[i].convertTo, "", targets[i].length, targets[i].scale, false, false)
		if err != nil {
			b.handleErr(err)
		}
		exprs[i] = expression.NewAlias(b.ctx, s[i].Name, conv)
	}
	return plan.NewProject(b.ctx, exprs, n)
}

// colIdsForRel returns the padded column set returned by a node,
// with 0's filled in for non-aliasable columns
func colIdsForRel(ctx *sql.Context, n sql.Node) []sql.ColumnId {
	var ids []sql.ColumnId
	switch n := n.(type) {
	case *plan.Project:
		for _, p := range n.Projections {
			if ide, ok := p.(sql.IdExpression); ok {
				ids = append(ids, ide.Id())
			} else {
				ids = append(ids, 0)
			}
		}
		return ids
	case *plan.SetOp:
		// SetOp nodes need to preserve original schema order to avoid column scrambling in nested UNIONs
		return colIdsForRel(ctx, n.Left())
	case plan.TableIdNode:
		return n.Columns().Ordered()
	default:
		return colIdsForRel(ctx, n.Children()[0])
	}
}

// setOpConvertType returns the conversion target, length, and scale for a set
// operation column combining |l| and |r|.
func setOpConvertType(ctx *sql.Context, l, r sql.Type) (string, int, int) {
	convertTo := expression.GetConvertToType(l, r)
	lNumOrNull := types.IsNumber(l) || types.IsNullType(l)
	rNumOrNull := types.IsNumber(r) || types.IsNullType(r)
	hasFloat := types.IsFloat(l) || types.IsFloat(r)

	if convertTo == expression.ConvertToChar && lNumOrNull && rNumOrNull && hasFloat {
		// Combine floats with other numbers or NULL as DOUBLE instead of strings.
		// DECIMAL and float stay DECIMAL because SUM of integers returns float.
		return expression.ConvertToDouble, 0, 0
	}
	if convertTo == expression.ConvertToDecimal && !hasFloat {
		// Align both sides to one scale so equal values like 5 and 5.00 match.
		precision, scale := setOpDecimalPrecisionAndScale(ctx, l, r)
		return convertTo, precision, scale
	}
	return convertTo, 0, 0
}

// setOpDecimalPrecisionAndScale returns the DECIMAL precision and scale for a
// set operation column combining |l| and |r|. The result fits the integer
// digits of either side and the larger scale, capped at the DECIMAL limits.
func setOpDecimalPrecisionAndScale(ctx *sql.Context, l, r sql.Type) (int, int) {
	lWhole, lScale := decimalWholeDigitsAndScale(ctx, l)
	rWhole, rScale := decimalWholeDigitsAndScale(ctx, r)
	scale := min(max(lScale, rScale), types.DecimalTypeMaxScale)
	precision := min(max(lWhole, rWhole)+scale, types.DecimalTypeMaxPrecision)
	return precision, scale
}

// decimalWholeDigitsAndScale returns the integer digit count and scale needed
// to hold any value of |t| in a DECIMAL column.
func decimalWholeDigitsAndScale(ctx *sql.Context, t sql.Type) (int, int) {
	if svt, ok := t.(sql.SystemVariableType); ok {
		t = svt.UnderlyingType()
	}
	if types.IsNullType(t) {
		return 0, 0
	}
	if dt, ok := t.(sql.DecimalType); ok {
		return int(dt.Precision() - dt.Scale()), int(dt.Scale())
	}
	digits := int(t.MaxTextResponseByteLength(ctx))
	if types.IsSigned(t) && digits > 0 {
		// Subtract one byte for the sign character.
		digits--
	}
	return digits, 0
}
