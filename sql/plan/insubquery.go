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
	"slices"

	"github.com/dolthub/go-mysql-server/sql"
	"github.com/dolthub/go-mysql-server/sql/expression"
	"github.com/dolthub/go-mysql-server/sql/hash"
	"github.com/dolthub/go-mysql-server/sql/types"
)

// InSubquery is an expression that checks an expression is in the result of a subquery. It's in the plan package,
// instead of the expression package, because Subquery is itself in the plan package (because it functions more like a
// plan node than an expression in its evaluation).
type InSubquery struct {
	expression.BinaryExpressionStub
	ctx *sql.Context
}

var _ sql.Expression = (*InSubquery)(nil)
var _ sql.CollationCoercible = (*InSubquery)(nil)
var _ InSubqueryExpression = (*InSubquery)(nil)

// InSubqueryExpression is an expression of the form `left IN (subquery)`. Integrators that replace InSubquery with their
// own implementation can implement this interface so that the analyzer is able to apply the same transformations, such
// as unnesting the subquery into a semi join.
type InSubqueryExpression interface {
	sql.Expression
	// Left returns the left operand of the IN expression.
	Left() sql.Expression
	// Right returns the right operand of the IN expression, which is usually a *Subquery.
	Right() sql.Expression
	// NewJoinFilter returns an equality expression comparing |left| to |right|, which is used as the join condition
	// when the subquery is unnested into a join. |left| is the left operand of this expression, and |right| is the
	// projection of the subquery. Returns false if no such filter can be constructed, in which case the expression is
	// not unnested.
	NewJoinFilter(ctx *sql.Context, left, right sql.Expression) (sql.Expression, bool, error)
}

// Type implements sql.Expression
func (in *InSubquery) Type(ctx *sql.Context) sql.Type {
	return types.Boolean
}

// CollationCoercibility implements the interface sql.CollationCoercible.
func (*InSubquery) CollationCoercibility(ctx *sql.Context) (collation sql.CollationID, coercibility byte) {
	return sql.Collation_binary, 5
}

// NewInSubquery creates an InSubquery expression.
func NewInSubquery(ctx *sql.Context, left sql.Expression, right sql.Expression) *InSubquery {
	return &InSubquery{expression.BinaryExpressionStub{LeftChild: left, RightChild: right}, ctx}
}

var nilKey, _ = hash.HashOf(nil, nil, sql.NewRow(nil))

// allRowsKey and rowsWithNullKey are the keys putAllRows keeps rows of several columns under, each as a [][]any.
var allRowsKey, _ = hash.HashOf(nil, nil, sql.NewRow("all rows"))
var rowsWithNullKey, _ = hash.HashOf(nil, nil, sql.NewRow("rows with null"))

// Eval implements the Expression interface.
func (in *InSubquery) Eval(ctx *sql.Context, row sql.Row) (interface{}, error) {
	typ := in.LeftChild.Type(ctx).Promote()
	left, err := in.LeftChild.Eval(ctx, row)
	if err != nil {
		return nil, err
	}

	// The NULL handling for IN expressions is tricky. According to
	// https://dev.mysql.com/doc/refman/8.0/en/comparison-operators.html#operator_in:
	// To comply with the SQL standard, IN() returns NULL not only if the expression on the left hand side is NULL, but
	// also if no match is found in the list and one of the expressions in the list is NULL.
	// However, there's a strange edge case. NULL IN (empty list) return 0, not NULL.
	leftNull := left == nil

	left, _, err = typ.Convert(ctx, left)
	if err != nil {
		return nil, err
	}

	switch right := in.RightChild.(type) {
	case *Subquery:
		if types.NumColumns(typ) != types.NumColumns(right.Type(ctx)) {
			return nil, sql.ErrInvalidOperandColumns.New(types.NumColumns(typ), types.NumColumns(right.Type(ctx)))
		}

		rTyp := right.Type(ctx)

		values, err := right.HashMultiple(ctx, row)
		if err != nil {
			return nil, err
		}

		// NULL IN (list) returns NULL. NULL IN (empty list) returns 0
		if leftNull {
			if values.Size() == 0 {
				return false, nil
			}
			return nil, nil
		}

		if tupleType, ok := rTyp.(types.TupleType); ok {
			if leftTuple, ok := left.([]any); ok && len(leftTuple) == len(tupleType) {
				return tupleInRows(ctx, leftTuple, tupleType, values)
			}
		}

		// convert left to right's type
		nLeft, _, err := rTyp.Convert(ctx, left)
		if err != nil {
			return false, nil
		}

		key, err := hash.HashOf(ctx, sql.Schema{&sql.Column{Type: rTyp}}, sql.NewRow(nLeft))
		if err != nil {
			return nil, err
		}

		val, notFoundErr := values.Get(key)
		if notFoundErr != nil {
			if _, nilValNotFoundErr := values.Get(nilKey); nilValNotFoundErr == nil {
				return nil, nil
			}
			return false, nil
		}

		val, _, err = rTyp.Convert(ctx, val)
		if err != nil {
			return false, nil
		}

		cmp, err := rTyp.Compare(ctx, left, val)
		if err != nil {
			return nil, err
		}

		return cmp == 0, nil

	default:
		return nil, expression.ErrUnsupportedInOperand.New(right)
	}
}

// tupleInRows returns whether |left| is in |values|, the hashed rows of a subquery whose columns have |rowType|: true if
// a row equals it, nil if none does but one would if its NULLs or those of |left| were known, and false otherwise.
func tupleInRows(ctx *sql.Context, left []any, rowType types.TupleType, values sql.KeyValueCache) (any, error) {
	// A row that equals |left| but for a NULL has another hash, so such rows are compared one by one: only those that
	// hold a NULL, unless |left| holds one.
	candidatesKey := allRowsKey
	if !slices.Contains(left, nil) {
		candidatesKey = rowsWithNullKey
		// A value that cannot be converted to its column's type equals none of the column's values.
		if converted, _, err := rowType.Convert(ctx, left); err == nil {
			sch := make(sql.Schema, len(rowType))
			for i, typ := range rowType {
				sch[i] = &sql.Column{Type: typ}
			}
			key, err := hash.HashOf(ctx, sch, converted.([]any))
			if err != nil {
				return nil, err
			}
			if val, err := values.Get(key); err == nil {
				cmp, _, err := expression.NullUnsafeCompareTuples(ctx, left, val.([]any), rowType)
				if err != nil {
					return nil, err
				}
				if cmp == 0 {
					return true, nil
				}
			}
		}
	}

	candidates, err := values.Get(candidatesKey)
	if err != nil {
		return false, nil
	}
	for _, row := range candidates.([][]any) {
		cmp, _, err := expression.NullUnsafeCompareTuples(ctx, left, row, rowType)
		if err == nil && cmp == 0 {
			return nil, nil
		}
	}
	return false, nil
}

// WithChildren implements the Expression interface.
func (in *InSubquery) WithChildren(ctx *sql.Context, children ...sql.Expression) (sql.Expression, error) {
	if len(children) != 2 {
		return nil, sql.ErrInvalidChildrenNumber.New(in, len(children), 2)
	}
	return NewInSubquery(ctx, children[0], children[1]), nil
}

// NewJoinFilter implements the InSubqueryExpression interface.
func (in *InSubquery) NewJoinFilter(ctx *sql.Context, left, right sql.Expression) (sql.Expression, bool, error) {
	return expression.NewEquals(left, right), true, nil
}

// Describe implements the sql.Describable interface
func (in *InSubquery) Describe(ctx *sql.Context, options sql.DescribeOptions) string {
	pr := sql.NewTreePrinter()
	_ = pr.WriteNode("InSubquery")
	children := []string{fmt.Sprintf("left: %s", sql.Describe(ctx, in.Left(), options)),
		fmt.Sprintf("right: %s", sql.Describe(ctx, in.Right(), options))}
	_ = pr.WriteChildren(children...)
	return pr.String()
}

// String implements the fmt.Stringer interface
func (in *InSubquery) String() string {
	return fmt.Sprintf("(%s IN %s)", in.Left(), in.Right())
}

// DebugString implements the sql.DebugStringer interface
func (in *InSubquery) DebugString(ctx *sql.Context) string {
	return in.Describe(ctx, sql.DescribeOptions{
		Analyze:   false,
		Estimates: false,
		Debug:     true,
	})
}

// Children implements the Expression interface.
func (in *InSubquery) Children() []sql.Expression {
	return []sql.Expression{in.LeftChild, in.RightChild}
}

// Dispose implements sql.Disposable
func (in *InSubquery) Dispose(ctx *sql.Context) {
	if sq, ok := in.RightChild.(*Subquery); ok {
		sq.Dispose(ctx)
	}
}

// NewNotInSubquery creates a new NotInSubquery expression.
func NewNotInSubquery(ctx *sql.Context, left sql.Expression, right sql.Expression) sql.Expression {
	return expression.NewNot(NewInSubquery(ctx, left, right))
}
