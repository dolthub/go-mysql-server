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

	"github.com/dolthub/vitess/go/sqltypes"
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

// buildSetOp builds the [plan.SetOp] plan for |u| and unifies mismatched column
// types across all of its operands.
//
// Tree construction runs before type coercion so every operand converts once to
// the final joined column types instead of accumulating pairwise conversions
// down a chain of set operations.
func (b *Builder) buildSetOp(inScope *scope, u *ast.SetOp) *scope {
	outScope, root := b.buildSetOpTree(inScope, u)
	conversions, err := joinSetOpColumns(b.ctx, root)
	if err != nil {
		b.handleErr(err)
	}
	if conversions != nil {
		outScope.node, err = convertSetOpOperands(b.ctx, b.f, root, conversions)
		if err != nil {
			b.handleErr(err)
		}
	}
	return outScope
}

// buildSetOpTree builds the nested [plan.SetOp] nodes for |u| without operand
// conversions so the root can unify column types once across all operands.
func (b *Builder) buildSetOpTree(inScope *scope, u *ast.SetOp) (*scope, *plan.SetOp) {
	buildOperand := func(stmt ast.SelectStatement) *scope {
		if inner := unwrapSetOpBranch(stmt); inner != nil {
			branchScope := inScope
			if inner.With != nil {
				branchScope = b.buildWith(inScope, inner.With)
			}
			outScope, _ := b.buildSetOpTree(branchScope, inner)
			return outScope
		}
		return b.buildSelectStmt(inScope, stmt)
	}
	leftScope := buildOperand(u.Left)
	rightScope := buildOperand(u.Right)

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
	setOp := ret.(*plan.SetOp)
	outScope := leftScope
	outScope.node = setOp
	outScope.cols = mergedCols
	return outScope, setOp
}

// unwrapSetOpBranch returns the inner [ast.SetOp] when |branch| is a nested
// set operation without outer ORDER BY or LIMIT clauses, or nil otherwise.
func unwrapSetOpBranch(branch ast.SelectStatement) *ast.SetOp {
	for {
		switch s := branch.(type) {
		case *ast.SetOp:
			return s
		case *ast.ParenSelect:
			if len(s.OrderBy) > 0 || s.Limit != nil {
				return nil
			}
			branch = s.Select
		default:
			return nil
		}
	}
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

// columnConversion holds the unified conversion parameters for one set
// operation column across all operands.
type columnConversion struct {
	// target is the joined column type across visited operands.
	target sql.Type
	// kind is the conversion kind passed to buildConvert, or empty when no
	// conversion is needed.
	kind string
	// length is the DECIMAL precision passed to buildConvert.
	length int
	// scale is the DECIMAL scale passed to buildConvert.
	scale int
	// integersAsDecimal is set when a DECIMAL target only exists to hold mixed
	// sign integers. Unlike a real DECIMAL, it joins with a float as DOUBLE.
	integersAsDecimal bool
}

// joinSetOpColumns joins the column types across every operand of |root|. It
// returns nil when all operands already share identical column types.
func joinSetOpColumns(ctx *sql.Context, root *plan.SetOp) ([]columnConversion, error) {
	var conversions []columnConversion
	hasDiff := false
	if err := joinSetOpNode(ctx, root, &conversions, &hasDiff); err != nil {
		return nil, err
	}
	if !hasDiff {
		return nil, nil
	}
	return conversions, nil
}

// joinSetOpNode folds the operand schemas of |node| into |conversions| in
// left-to-right order and records whether any column requires conversion.
func joinSetOpNode(ctx *sql.Context, node sql.Node, conversions *[]columnConversion, hasDiff *bool) error {
	if setOp, ok := node.(*plan.SetOp); ok {
		if err := joinSetOpNode(ctx, setOp.Left(), conversions, hasDiff); err != nil {
			return err
		}
		return joinSetOpNode(ctx, setOp.Right(), conversions, hasDiff)
	}

	schema := node.Schema(ctx)
	if *conversions == nil {
		*conversions = make([]columnConversion, len(schema))
		for i := range schema {
			(*conversions)[i].target = schema[i].Type
		}
		return nil
	}
	if len(schema) != len(*conversions) {
		return ErrSelectsDifferentLength.New(len(*conversions), len(schema))
	}

	cols := *conversions
	for i := range schema {
		colType := schema[i].Type
		conv := &cols[i]
		if types.IsDecimal(colType) {
			conv.integersAsDecimal = false
		}
		if conv.target.Equals(colType) {
			continue
		}
		*hasDiff = true

		if types.IsNullType(colType) {
			if types.IsTime(conv.target) {
				// A NULL operand does not widen a temporal set column.
				continue
			}
			if conv.kind == "" {
				c, err := joinSetOpType(ctx, conv.target, conv.target)
				if err != nil {
					return err
				}
				// Preserve the narrower non-NULL target in case another operand widens it.
				c.target = conv.target
				*conv = c
			}
			continue
		}
		if types.IsNullType(conv.target) {
			if types.IsTime(colType) {
				conv.target = colType
				continue
			}
			c, err := joinSetOpType(ctx, colType, colType)
			if err != nil {
				return err
			}
			c.target = colType
			*conv = c
			continue
		}
		target := conv.target
		if conv.integersAsDecimal && types.IsDecimal(target) && types.IsFloat(colType) {
			target = types.Int64
		}
		c, err := joinSetOpType(ctx, target, colType)
		if err != nil {
			return err
		}
		c.integersAsDecimal = c.integersAsDecimal || conv.integersAsDecimal
		*conv = c
	}
	return nil
}

// convertSetOpOperands wraps each operand of |node| in a projection applying
// |conversions| to columns whose types differed across operands.
func convertSetOpOperands(ctx *sql.Context, f *factory, node sql.Node, conversions []columnConversion) (sql.Node, error) {
	if setOp, ok := node.(*plan.SetOp); ok {
		left, err := convertSetOpOperands(ctx, f, setOp.Left(), conversions)
		if err != nil {
			return nil, err
		}
		right, err := convertSetOpOperands(ctx, f, setOp.Right(), conversions)
		if err != nil {
			return nil, err
		}
		return setOp.WithChildren(ctx, left, right)
	}

	schema := node.Schema(ctx)
	ids := colIdsForRel(ctx, node)
	exprs := make([]sql.Expression, len(schema))
	for i := range schema {
		exprs[i] = expression.NewGetFieldWithTable(int(ids[i]), 0, schema[i].Type, schema[i].DatabaseSource, schema[i].Source, schema[i].Name, schema[i].Nullable)
		conv := &conversions[i]
		if conv.kind == "" {
			if types.IsTime(conv.target) && types.IsNullType(schema[i].Type) {
				exprs[i] = expression.NewAlias(ctx, schema[i].Name, expression.NewLiteral(nil, conv.target))
			}
			continue
		}
		converted, err := f.buildConvert(ctx, exprs[i], conv.kind, "", conv.length, conv.scale, false, false)
		if err != nil {
			return nil, err
		}
		exprs[i] = expression.NewAlias(ctx, schema[i].Name, converted)
	}
	return plan.NewProject(ctx, exprs, node), nil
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

// joinSetOpType returns the columnConversion for a set operation column
// combining non-NULL types |l| and |r|.
func joinSetOpType(ctx *sql.Context, l, r sql.Type) (columnConversion, error) {
	kind := expression.GetConvertToType(l, r)
	hasFloat := types.IsFloat(l) || types.IsFloat(r)

	integersAsDecimal := kind == expression.ConvertToSigned && isMixedSignBigintUnsigned(l, r)
	if integersAsDecimal {
		// CAST AS SIGNED would wrap BIGINT UNSIGNED values above MaxInt64 (e.g.
		// 18446744073709551615 becomes -1). MySQL combines BIGINT UNSIGNED with
		// a signed integer as DECIMAL(20,0), which holds both ranges.
		kind = expression.ConvertToDecimal
	}

	if kind == expression.ConvertToChar && types.IsNumber(l) && types.IsNumber(r) && hasFloat {
		// Combine floats with other numbers as DOUBLE instead of strings.
		// DECIMAL and float stay DECIMAL because SUM of integers returns float.
		return columnConversion{target: types.Float64, kind: expression.ConvertToDouble}, nil
	}
	if kind == expression.ConvertToDecimal && !hasFloat {
		// Align both sides to one scale so equal values like 5 and 5.00 match.
		dt, err := types.JoinDecimal(ctx, l, r)
		if err != nil {
			return columnConversion{}, err
		}
		return columnConversion{
			target:            dt,
			kind:              kind,
			length:            int(dt.Precision()),
			scale:             int(dt.Scale()),
			integersAsDecimal: integersAsDecimal,
		}, nil
	}
	joined, err := expression.CreateConvertType(kind, 0, 0)
	if err != nil {
		return columnConversion{}, err
	}
	return columnConversion{target: joined, kind: kind}, nil
}

// isMixedSignBigintUnsigned returns whether one of |l| and |r| is BIGINT
// UNSIGNED and the other is a signed integer type.
func isMixedSignBigintUnsigned(l, r sql.Type) bool {
	isBigintUnsigned := func(t sql.Type) bool {
		return types.IsInteger(t) && t.Type() == sqltypes.Uint64
	}
	return (isBigintUnsigned(l) && types.IsSigned(r)) || (isBigintUnsigned(r) && types.IsSigned(l))
}
