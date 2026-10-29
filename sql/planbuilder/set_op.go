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

func (b *Builder) buildSetOp(inScope *scope, u *ast.SetOp) (outScope *scope) {
	leftScope := b.buildSelectStmt(inScope, u.Left)
	rightScope := b.buildSelectStmt(inScope, u.Right)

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
	outScope.node = b.mergeSetOpSchemas(ret.(*plan.SetOp))
	outScope.cols = mergedCols
	return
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

func (b *Builder) mergeSetOpSchemas(u *plan.SetOp) sql.Node {
	ls, rs := u.Left().Schema(b.ctx), u.Right().Schema(b.ctx)
	if len(ls) != len(rs) {
		err := ErrSelectsDifferentLength.New(len(ls), len(rs))
		b.handleErr(err)
	}

	leftIds := colIdsForRel(b.ctx, u.Left())
	rightIds := colIdsForRel(b.ctx, u.Right())

	les, res := make([]sql.Expression, len(ls)), make([]sql.Expression, len(rs))
	hasdiff := false
	var err error
	for i := range ls {
		// todo: proj col ids should align with input column ids
		les[i] = expression.NewGetFieldWithTable(int(leftIds[i]), 0, ls[i].Type, ls[i].DatabaseSource, ls[i].Source, ls[i].Name, ls[i].Nullable)
		res[i] = expression.NewGetFieldWithTable(int(rightIds[i]), 0, rs[i].Type, rs[i].DatabaseSource, rs[i].Source, rs[i].Name, rs[i].Nullable)
		if ls[i].Type.Equals(rs[i].Type) {
			continue
		}
		hasdiff = true

		// try to get optimal type to convert both into
		convertTo := expression.GetConvertToType(ls[i].Type, rs[i].Type)
		var typeLength, typeScale int
		if convertTo == expression.ConvertToChar && types.IsNumber(ls[i].Type) && types.IsNumber(rs[i].Type) && (types.IsFloat(ls[i].Type) || types.IsFloat(rs[i].Type)) {
			// an integer and a float are combined as a double, not compared as strings
			// TODO: MySQL also combines a DECIMAL and a float as a double, but SUM of integers is a float here
			//  and a DECIMAL in MySQL, so doing that would change UNIONs of SUM with a DECIMAL
			convertTo = expression.ConvertToDouble
		} else if convertTo == expression.ConvertToDecimal && !types.IsFloat(ls[i].Type) && !types.IsFloat(rs[i].Type) {
			// both sides need the same scale, or equal values like 5 and 5.00 are not treated as equal
			typeLength, typeScale = setOpDecimalPrecisionAndScale(ls[i].Type, rs[i].Type)
		}

		// TODO: Principled type coercion...
		les[i], err = b.f.buildConvert(b.ctx, les[i], convertTo, "", typeLength, typeScale, false, false)
		res[i], err = b.f.buildConvert(b.ctx, res[i], convertTo, "", typeLength, typeScale, false, false)

		// Preserve schema names across the conversion.
		les[i] = expression.NewAlias(b.ctx, ls[i].Name, les[i])
		res[i] = expression.NewAlias(b.ctx, rs[i].Name, res[i])
	}
	var ret sql.Node = u
	if hasdiff {
		ret, err = u.WithChildren(
			b.ctx,
			plan.NewProject(b.ctx, les, u.Left()),
			plan.NewProject(b.ctx, res, u.Right()),
		)
		if err != nil {
			b.handleErr(err)
		}
	}
	return ret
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

// setOpDecimalPrecisionAndScale returns the precision and scale of the DECIMAL that the columns of a set operation are
// converted to when one side is a DECIMAL and the other a DECIMAL or an integer. Like MySQL, it has room for the
// integer digits of either side and the larger of the two scales.
func setOpDecimalPrecisionAndScale(l, r sql.Type) (int, int) {
	lWhole, lScale := decimalWholeDigitsAndScale(l)
	rWhole, rScale := decimalWholeDigitsAndScale(r)
	scale := min(max(lScale, rScale), types.DecimalTypeMaxScale)
	precision := min(max(lWhole, rWhole)+scale, types.DecimalTypeMaxPrecision)
	return precision, scale
}

// decimalWholeDigitsAndScale returns the number of integer digits and the scale needed to hold any value of the
// given DECIMAL or integer type.
func decimalWholeDigitsAndScale(t sql.Type) (int, int) {
	if dt, ok := t.(sql.DecimalType); ok {
		return int(dt.Precision() - dt.Scale()), int(dt.Scale())
	}
	switch t.Type() {
	case sqltypes.Int8, sqltypes.Uint8:
		return 3, 0
	case sqltypes.Int16, sqltypes.Uint16:
		return 5, 0
	case sqltypes.Int24:
		return 7, 0
	case sqltypes.Uint24:
		return 8, 0
	case sqltypes.Int32, sqltypes.Uint32:
		return 10, 0
	case sqltypes.Int64:
		return 19, 0
	default:
		return 20, 0
	}
}
