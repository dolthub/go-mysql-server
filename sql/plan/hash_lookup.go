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

package plan

import (
	"fmt"
	"sync"

	"github.com/dolthub/go-mysql-server/sql"
	"github.com/dolthub/go-mysql-server/sql/expression"
	"github.com/dolthub/go-mysql-server/sql/hash"
	"github.com/dolthub/go-mysql-server/sql/types"
)

// NewHashLookup returns a node that performs an indexed hash lookup
// of cached rows for fulfilling RowIter() calls. In particular, this
// node sits directly on top of a `CachedResults` node and has two
// expressions: a projection for hashing the Child row results and
// another projection for hashing the parent row values when
// performing a lookup. When RowIter is called, if cached results are
// available, it fulfills the RowIter call by performing a hash lookup
// on the projected results. If cached results are not available, it
// simply delegates to the child.
func NewHashLookup(ctx *sql.Context, n sql.Node, rightEntryKey sql.Expression, leftProbeKey sql.Expression, joinType JoinType) *HashLookup {
	var compareType sql.Type
	if et, ok := leftProbeKey.Type(ctx).(sql.ExtendedType); ok {
		// TODO: We must use Postgres functions for the comparison rather than a type!
		compareType = sql.GetCommonExtendedType(ctx, et, rightEntryKey.Type(ctx).(sql.ExtendedType))
	} else {
		compareType = hashKeyCompareType(ctx, leftProbeKey, rightEntryKey)
	}
	return &HashLookup{
		UnaryNode:     UnaryNode{n},
		RightEntryKey: rightEntryKey,
		LeftProbeKey:  leftProbeKey,
		CompareType:   compareType,
		Mutex:         new(sync.Mutex),
		JoinType:      joinType,
		keySch:        hashKeySchema(compareType),
	}
}

// hashKeyCompareType returns the type that = compares left and right as, in
// the collation it compares them under. For two tuples it is the tuple of
// their elements' compare types. Converting both sides of a join to it before
// hashing gives values that compare as equal the same hash.
func hashKeyCompareType(ctx *sql.Context, left, right sql.Expression) sql.Type {
	leftTuple, leftOk := left.(expression.Tuple)
	rightTuple, rightOk := right.(expression.Tuple)
	if leftOk && rightOk && len(leftTuple) == len(rightTuple) {
		if len(leftTuple) == 1 {
			return hashKeyCompareType(ctx, leftTuple[0], rightTuple[0])
		}
		tupleType := make(types.TupleType, len(leftTuple))
		for i := range leftTuple {
			leftType := leftTuple[i].Type(ctx)
			if types.IsJSON(leftType) != types.IsJSON(rightTuple[i].Type(ctx)) {
				// TODO: JSON compares a number or a string in ways that no
				//  single type to convert both sides to reproduces.
				tupleType[i] = leftType
				continue
			}
			tupleType[i] = hashKeyCompareType(ctx, leftTuple[i], rightTuple[i])
		}
		return tupleType
	}

	leftType, rightType := left.Type(ctx), right.Type(ctx)
	if _, ok := leftType.(sql.ExtendedType); ok {
		return leftType
	}
	// A string or a number is compared with an ENUM or a SET as a member of it.
	leftIsEnumOrSet, rightIsEnumOrSet := isEnumOrSet(leftType), isEnumOrSet(rightType)
	if leftIsEnumOrSet && !rightIsEnumOrSet && (types.IsText(rightType) || types.IsNumber(rightType)) {
		return leftType
	}
	if rightIsEnumOrSet && !leftIsEnumOrSet && (types.IsText(leftType) || types.IsNumber(leftType)) {
		return rightType
	}
	compareType := types.GetCompareType(leftType, rightType)
	if stringType, ok := compareType.(sql.StringType); ok && types.IsTextOnly(stringType) && !leftType.Equals(rightType) {
		collation, _ := sql.ResolveCoercibilityExpressions(ctx, 0, left, right)
		return types.MustCreateString(stringType.Type(), stringType.Length(), collation)
	}
	return compareType
}

func isEnumOrSet(typ sql.Type) bool {
	return types.IsEnum(typ) || types.IsSet(typ)
}

// hashKeySchema returns the schema of a tuple key converted to compareType,
// which hash.HashOf needs to hash strings by their collation, or nil if the
// key is a single value.
func hashKeySchema(compareType sql.Type) sql.Schema {
	tupleType, ok := compareType.(types.TupleType)
	if !ok {
		return nil
	}
	sch := make(sql.Schema, len(tupleType))
	for i, typ := range tupleType {
		sch[i] = &sql.Column{Type: typ}
	}
	return sch
}

type HashLookup struct {
	UnaryNode
	RightEntryKey sql.Expression
	LeftProbeKey  sql.Expression
	CompareType   sql.Type
	Mutex         *sync.Mutex
	Lookup        *map[interface{}][]sql.Row
	keySch        sql.Schema
	JoinType      JoinType
}

var _ sql.Node = (*HashLookup)(nil)
var _ sql.Expressioner = (*HashLookup)(nil)
var _ sql.CollationCoercible = (*HashLookup)(nil)
var _ sql.Describable = (*HashLookup)(nil)

func (n *HashLookup) Expressions() []sql.Expression {
	return []sql.Expression{n.RightEntryKey, n.LeftProbeKey}
}

func (n *HashLookup) IsReadOnly() bool {
	return n.Child.IsReadOnly()
}

func (n *HashLookup) WithExpressions(ctx *sql.Context, exprs ...sql.Expression) (sql.Node, error) {
	if len(exprs) != 2 {
		return nil, sql.ErrInvalidChildrenNumber.New(n, len(exprs), 2)
	}
	ret := *n
	ret.RightEntryKey = exprs[0]
	ret.LeftProbeKey = exprs[1]
	return &ret, nil
}

func (n *HashLookup) String() string {
	pr := sql.NewTreePrinter()
	_ = pr.WriteNode("HashLookup")
	children := make([]string, 3)
	children[0] = fmt.Sprintf("left-key: %s", n.LeftProbeKey)
	children[1] = fmt.Sprintf("right-key: %s", n.RightEntryKey)
	children[2] = n.Child.String()
	_ = pr.WriteChildren(children...)
	return pr.String()
}

func (n *HashLookup) DebugString(ctx *sql.Context) string {
	pr := sql.NewTreePrinter()
	_ = pr.WriteNode("HashLookup")
	children := make([]string, 3)
	children[0] = fmt.Sprintf("left-key: %s", sql.DebugString(ctx, n.LeftProbeKey))
	children[1] = fmt.Sprintf("right-key: %s", sql.DebugString(ctx, n.RightEntryKey))
	children[2] = sql.DebugString(ctx, n.Child)
	_ = pr.WriteChildren(children...)
	return pr.String()
}

func (n *HashLookup) Describe(ctx *sql.Context, options sql.DescribeOptions) string {
	pr := sql.NewTreePrinter()
	_ = pr.WriteNode("HashLookup")
	children := make([]string, 3)
	children[0] = fmt.Sprintf("left-key: %s", sql.Describe(ctx, n.LeftProbeKey, options))
	children[1] = fmt.Sprintf("right-key: %s", sql.Describe(ctx, n.RightEntryKey, options))
	children[2] = sql.Describe(ctx, n.Child, options)
	_ = pr.WriteChildren(children...)
	return pr.String()
}

func (n *HashLookup) WithChildren(ctx *sql.Context, children ...sql.Node) (sql.Node, error) {
	if len(children) != 1 {
		return nil, sql.ErrInvalidChildrenNumber.New(n, len(children), 1)
	}
	nn := *n
	nn.UnaryNode.Child = children[0]
	return &nn, nil
}

// CollationCoercibility implements the interface sql.CollationCoercible.
func (n *HashLookup) CollationCoercibility(ctx *sql.Context) (collation sql.CollationID, coercibility byte) {
	return sql.GetCoercibility(ctx, n.Child)
}

// convertHashKey converts key, a value of keyType, to compareType, element by
// element if it is a tuple. The conversion knows keyType because the value
// alone does not tell an ENUM or a SET from a number.
func convertHashKey(ctx *sql.Context, key any, keyType, compareType sql.Type) (any, error) {
	tuple, isTuple := key.([]any)
	keyTypes, keyOk := keyType.(types.TupleType)
	compareTypes, compareOk := compareType.(types.TupleType)
	if !isTuple || !keyOk || !compareOk || len(keyTypes) != len(tuple) || len(compareTypes) != len(tuple) {
		converted, _, err := types.TypeAwareConversion(ctx, key, keyType, compareType)
		if err != nil && isEnumOrSet(compareType) {
			// Not a member of the ENUM or SET, so equal to none of its values.
			return nil, nil
		}
		return converted, err
	}
	converted := make([]any, len(tuple))
	for i, v := range tuple {
		var err error
		converted[i], err = convertHashKey(ctx, v, keyTypes[i], compareTypes[i])
		if err != nil && !sql.ErrTruncatedIncorrect.Is(err) {
			return nil, err
		}
	}
	return converted, nil
}

// GetHashKey converts a tuple expression returning []interface{} into something comparable.
// Fast paths a few smaller slices into fixed size arrays, puts everything else
// through string serialization and a hash for now. It is OK to hash lossy here
// as the join condition is still evaluated after the matching rows are returned.
func (n *HashLookup) GetHashKey(ctx *sql.Context, e sql.Expression, row sql.Row) (any, sql.ConvertInRange, error) {
	key, err := e.Eval(ctx, row)
	if err != nil {
		return nil, sql.InRange, err
	}
	if et, ok := e.Type(ctx).(sql.ExtendedType); ok {
		key, _, err = n.CompareType.(sql.ExtendedType).ConvertToType(ctx, et, key, 'i')
	} else {
		key, err = convertHashKey(ctx, key, e.Type(ctx), n.CompareType)
	}
	if types.ErrValueNotNil.Is(err) {
		// The LHS expression was NullType. This is allowed.
		return nil, sql.InRange, nil
	}
	if err != nil && !sql.ErrTruncatedIncorrect.Is(err) {
		// Truncated warning is already thrown elsewhere.
		return nil, sql.InRange, err
	}
	if s, ok := key.([]any); ok {
		h, err := hash.HashOf(ctx, n.keySch, s)
		return h, sql.InRange, err
	}
	// byte slices are not hashable
	if k, ok := key.([]byte); ok {
		return string(k), sql.InRange, nil
	}
	return hash.HashOfSimple(ctx, key, n.CompareType)
}

func (n *HashLookup) Dispose(ctx *sql.Context) {
	n.Lookup = nil
}
