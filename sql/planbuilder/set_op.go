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
	"github.com/dolthub/go-mysql-server/sql/expression/function"
	"github.com/dolthub/go-mysql-server/sql/expression/function/aggregation"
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
		for i, conv := range conversions {
			if types.IsDecimal(conv.target) {
				outScope.cols[i].typ = conv.target
			}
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
	colTypes := setOpOperandTypes(ctx, node)
	if *conversions == nil {
		*conversions = make([]columnConversion, len(colTypes))
		for i, colType := range colTypes {
			(*conversions)[i].target = colType
			if !schema[i].Type.Equals(colType) {
				*hasDiff = true
				c, err := joinSetOpType(ctx, colType, colType)
				if err != nil {
					return err
				}
				(*conversions)[i] = c
			}
		}
		return nil
	}
	if len(colTypes) != len(*conversions) {
		return ErrSelectsDifferentLength.New(len(*conversions), len(colTypes))
	}

	cols := *conversions
	for i, colType := range colTypes {
		conv := &cols[i]
		if conv.target.Equals(colType) && (conv.kind != "" || schema[i].Type.Equals(colType)) {
			continue
		}
		*hasDiff = true

		if types.IsNullType(colType) {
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
			c, err := joinSetOpType(ctx, colType, colType)
			if err != nil {
				return err
			}
			c.target = colType
			*conv = c
			continue
		}
		c, err := joinSetOpType(ctx, conv.target, colType)
		if err != nil {
			return err
		}
		*conv = c
	}
	return nil
}

// setOpOperandTypes returns the column types of set operation operand |n| as
// they join with the other operands. [aggregation.Sum] and [aggregation.Avg]
// report DOUBLE, but MySQL types them as DECIMAL when their argument is exact.
// Columns that are DOUBLE only for that reason are returned as DECIMAL, so the
// returned type can differ from the type in the schema of |n|.
func setOpOperandTypes(ctx *sql.Context, n sql.Node) []sql.Type {
	schema := n.Schema(ctx)
	colTypes := make([]sql.Type, len(schema))
	for i := range schema {
		colTypes[i] = schema[i].Type
	}
	proj := topProject(n)
	if proj == nil || len(proj.Projections) != len(colTypes) {
		return colTypes
	}
	var resolver *exactTypeResolver
	for i, e := range proj.Projections {
		if !types.IsFloat(colTypes[i]) {
			continue
		}
		if resolver == nil {
			resolver = &exactTypeResolver{defs: columnDefinitions(ctx, proj.Child)}
		}
		if t, ok := resolver.exactType(ctx, e); ok {
			colTypes[i] = t
		}
	}
	return colTypes
}

// topProject returns the [plan.Project] that produces the columns of |n|, or
// nil if |n| has no such projection.
func topProject(n sql.Node) *plan.Project {
	for {
		switch nn := n.(type) {
		case *plan.Project:
			return nn
		case *plan.SubqueryAlias, *plan.Sort, *plan.Limit, *plan.Offset, *plan.Distinct, *plan.TopN:
			n = nn.Children()[0]
		default:
			return nil
		}
	}
}

// columnDefinitions maps the ids of the columns defined in |n| and its
// descendants to the expressions that define them.
func columnDefinitions(ctx *sql.Context, n sql.Node) map[sql.ColumnId]sql.Expression {
	defs := make(map[sql.ColumnId]sql.Expression)
	addDefs := func(exprs []sql.Expression) {
		for _, e := range exprs {
			if _, ok := e.(*expression.GetField); ok {
				continue
			}
			if ide, ok := e.(sql.IdExpression); ok && ide.Id() != 0 {
				defs[ide.Id()] = e
			}
		}
	}
	transform.InspectWithOpaque(ctx, n, func(ctx *sql.Context, n sql.Node) bool {
		switch nn := n.(type) {
		case *plan.Project:
			addDefs(nn.Projections)
		case *plan.GroupBy:
			addDefs(nn.SelectDeps)
		case *plan.Window:
			addDefs(nn.SelectExprs)
		case *plan.SubqueryAlias:
			if proj := topProject(nn.Child); proj != nil {
				ids := nn.Columns().Ordered()
				if len(ids) == len(proj.Projections) {
					for i, id := range ids {
						defs[id] = proj.Projections[i]
					}
				}
			}
		}
		return true
	})
	return defs
}

// exactTypeResolver finds the DECIMAL types MySQL gives expressions that are
// typed DOUBLE here only because they are built from SUM or AVG.
type exactTypeResolver struct {
	defs map[sql.ColumnId]sql.Expression
	// resolving guards against column definitions that refer to each other.
	resolving sql.ColSet
}

// exactType returns the exact numeric or NULL type MySQL gives |e|, or false
// if |e| is approximate, not numeric, or not understood.
func (r *exactTypeResolver) exactType(ctx *sql.Context, e sql.Expression) (sql.Type, bool) {
	if t := e.Type(ctx); !types.IsFloat(t) {
		return t, types.IsNumber(t) || types.IsNullType(t)
	}
	switch e := e.(type) {
	case *expression.Alias:
		return r.exactType(ctx, e.Child)
	case *expression.GetField:
		def, ok := r.defs[e.Id()]
		if !ok || r.resolving.Contains(e.Id()) {
			return nil, false
		}
		r.resolving.Add(e.Id())
		defer r.resolving.Remove(e.Id())
		return r.exactType(ctx, def)
	case *plan.Subquery:
		colTypes := setOpOperandTypes(ctx, e.Query)
		if len(colTypes) != 1 || !types.IsDecimal(colTypes[0]) {
			return nil, false
		}
		return colTypes[0], true
	case *aggregation.Sum:
		return r.widenedType(ctx, e.Child, 22, 0)
	case *aggregation.Avg:
		return r.widenedType(ctx, e.Child, expression.DivPrecisionIncrement, expression.DivPrecisionIncrement)
	case *aggregation.Max, *aggregation.Min, *expression.UnaryMinus, *function.AbsVal, *function.Coalesce, *function.IfNull:
		return r.joinedType(ctx, e.Children()...)
	case *function.NullIf:
		return r.exactType(ctx, e.LeftChild)
	case *function.If:
		return r.joinedType(ctx, e.Children()[1:]...)
	case *expression.Case:
		var values []sql.Expression
		for _, branch := range e.Branches {
			values = append(values, branch.Value)
		}
		if e.Else != nil {
			values = append(values, e.Else)
		}
		return r.joinedType(ctx, values...)
	case *function.Round:
		return r.roundedType(ctx, e)
	case *expression.Arithmetic:
		return r.arithmeticType(ctx, e)
	case *expression.Div:
		return r.widenedType(ctx, e.LeftChild, expression.DivPrecisionIncrement, expression.DivPrecisionIncrement, e.RightChild)
	default:
		return nil, false
	}
}

// joinedType returns the DECIMAL type that holds the values of all of |exprs|.
func (r *exactTypeResolver) joinedType(ctx *sql.Context, exprs ...sql.Expression) (sql.DecimalType, bool) {
	var joined sql.Type = types.Null
	for _, e := range exprs {
		t, ok := r.exactType(ctx, e)
		if !ok {
			return nil, false
		}
		dt, err := types.JoinDecimal(ctx, joined, t)
		if err != nil {
			return nil, false
		}
		joined = dt
	}
	dt, ok := joined.(sql.DecimalType)
	return dt, ok
}

// widenedType returns the type of |e| with its precision and scale increased.
// It returns false unless |e| and all of |others| are exact.
func (r *exactTypeResolver) widenedType(ctx *sql.Context, e sql.Expression, precision, scale int, others ...sql.Expression) (sql.Type, bool) {
	for _, other := range others {
		if _, ok := r.exactType(ctx, other); !ok {
			return nil, false
		}
	}
	dt, ok := r.joinedType(ctx, e)
	if !ok {
		return nil, false
	}
	return cappedDecimalType(int(dt.Precision())+precision, int(dt.Scale())+scale)
}

func (r *exactTypeResolver) roundedType(ctx *sql.Context, round *function.Round) (sql.Type, bool) {
	dt, ok := r.joinedType(ctx, round.Num)
	if !ok {
		return nil, false
	}
	places := 0
	if round.Dec != nil {
		lit, ok := round.Dec.(*expression.Literal)
		if !ok {
			return dt, true
		}
		val, _, err := types.Int64.Convert(ctx, lit.Value())
		if err != nil || val == nil {
			return dt, true
		}
		places = int(min(max(val.(int64), 0), int64(dt.Scale())))
	}
	// Rounding can carry into one more integer digit.
	return cappedDecimalType(int(dt.Precision())-int(dt.Scale())+places+1, places)
}

func (r *exactTypeResolver) arithmeticType(ctx *sql.Context, a *expression.Arithmetic) (sql.Type, bool) {
	left, ok := r.joinedType(ctx, a.LeftChild)
	if !ok {
		return nil, false
	}
	right, ok := r.joinedType(ctx, a.RightChild)
	if !ok {
		return nil, false
	}
	switch a.Op {
	case ast.PlusStr, ast.MinusStr:
		joined, err := types.JoinDecimal(ctx, left, right)
		if err != nil {
			return nil, false
		}
		return cappedDecimalType(int(joined.Precision())+1, int(joined.Scale()))
	case ast.MultStr:
		return cappedDecimalType(int(left.Precision())+int(right.Precision()), int(left.Scale())+int(right.Scale()))
	default:
		return nil, false
	}
}

func cappedDecimalType(precision, scale int) (sql.Type, bool) {
	dt, err := types.CreateColumnDecimalType(
		uint8(min(precision, types.DecimalTypeMaxPrecision)),
		uint8(min(scale, types.DecimalTypeMaxScale)),
	)
	return dt, err == nil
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

	if kind == expression.ConvertToSigned && isMixedSignBigintUnsigned(l, r) {
		// CAST AS SIGNED would wrap BIGINT UNSIGNED values above MaxInt64 (e.g.
		// 18446744073709551615 becomes -1). MySQL combines BIGINT UNSIGNED with
		// a signed integer as DECIMAL(20,0), which holds both ranges.
		kind = expression.ConvertToDecimal
	}

	if hasFloat && types.IsNumber(l) && types.IsNumber(r) {
		// MySQL combines a float with any other number, DECIMAL included, as
		// DOUBLE. A DECIMAL target would turn doubles outside its range into 0.
		return columnConversion{target: types.Float64, kind: expression.ConvertToDouble}, nil
	}
	if kind == expression.ConvertToDecimal {
		// Align both sides to one scale so equal values like 5 and 5.00 match.
		dt, err := types.JoinDecimal(ctx, l, r)
		if err != nil {
			return columnConversion{}, err
		}
		return columnConversion{
			target: dt,
			kind:   kind,
			length: int(dt.Precision()),
			scale:  int(dt.Scale()),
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
