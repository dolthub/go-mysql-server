// Copyright 2022 Dolthub, Inc.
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
	"github.com/dolthub/go-mysql-server/sql/types"
)

// RecursiveCte is defined by two subqueries
// connected with a union:
//
//	ex => WITH RECURSIVE [name]([Columns]) as ([Init] UNION [Rec]) ...
//
// [Init] is a non-recursive select statement, and [Rec] selects from
// the recursive relation [name] until exhaustion. Note that if [Rec] is
// not recursive, the optimizer will fold the RecursiveCte into a
// SubqueryAlias.
//
// The node is executed as follows:
//  1. First, iterate the [Init] subquery.
//  2. Collect the outputs of [Init] in a [temporary] buffer.
//  3. When the iterator is exhausted, populate the recursive
//     [working] table with the [temporary] buffer.
//  4. Iterate [Rec], collecting outputs in the [temporary] buffer.
//  5. Repeat steps (3) and (4) until [temporary] is empty.
//
// A RecursiveCte, its [Init], and its [Rec] have the same
// projection count and types. [Init] will be resolved before
// [Rec] or [RecursiveCte] to share schema types.
type RecursiveCte struct {
	cols sql.ColSet

	union   *SetOp
	Working *RecursiveTable

	name        string
	ColumnNames []string

	schema sql.Schema
	id     sql.TableId
}

var _ sql.Node = (*RecursiveCte)(nil)
var _ sql.Nameable = (*RecursiveCte)(nil)
var _ sql.RenameableNode = (*RecursiveCte)(nil)
var _ sql.Expressioner = (*RecursiveCte)(nil)
var _ sql.CollationCoercible = (*RecursiveCte)(nil)
var _ TableIdNode = (*RecursiveCte)(nil)

func NewRecursiveCte(initial, recursive sql.Node, name string, outputCols []string, deduplicate bool, l sql.Expression, sc sql.SortConditions) *RecursiveCte {
	return &RecursiveCte{
		ColumnNames: outputCols,
		union: &SetOp{
			SetOpType:      UnionType,
			BinaryNode:     BinaryNode{left: initial, right: recursive},
			Distinct:       deduplicate,
			Limit:          l,
			SortConditions: sc,
		},
		name: name,
	}
}

// WithId implements sql.TableIdNode
func (r *RecursiveCte) WithId(id sql.TableId) TableIdNode {
	ret := *r
	ret.id = id
	return &ret
}

// Id implements sql.TableIdNode
func (r *RecursiveCte) Id() sql.TableId {
	return r.id
}

// WithColumns implements sql.TableIdNode
func (r *RecursiveCte) WithColumns(set sql.ColSet) TableIdNode {
	ret := *r
	ret.cols = set
	return &ret
}

// ColumnNames implements sql.TableIdNode
func (r *RecursiveCte) Columns() sql.ColSet {
	return r.cols
}

func (r *RecursiveCte) WithName(s string) sql.Node {
	ret := *r
	ret.name = s
	return &ret
}

// Name implements sql.Nameable
func (r *RecursiveCte) Name() string {
	return r.name
}

func (r *RecursiveCte) IsReadOnly() bool {
	return r.union.BinaryNode.left.IsReadOnly() && r.union.BinaryNode.right.IsReadOnly()
}

// Left implements sql.BinaryNode
func (r *RecursiveCte) Left() sql.Node {
	return r.union.left
}

// Right implements sql.BinaryNode
func (r *RecursiveCte) Right() sql.Node {
	return r.union.right
}

func (r *RecursiveCte) Union() *SetOp {
	return r.union
}

// WithSchema inherits [Init]'s schema at resolve time
func (r *RecursiveCte) WithSchema(s sql.Schema) *RecursiveCte {
	nr := *r
	nr.schema = s
	return &nr
}

// WithWorking populates the [working] table with a common schema
func (r *RecursiveCte) WithWorking(t *RecursiveTable) *RecursiveCte {
	nr := *r
	nr.Working = t
	return &nr
}

// Schema implements sql.Node
func (r *RecursiveCte) Schema(ctx *sql.Context) sql.Schema {
	return r.schema
}

// WithChildren implements sql.Node
func (r *RecursiveCte) WithChildren(ctx *sql.Context, children ...sql.Node) (sql.Node, error) {
	ret := *r
	s, err := r.union.WithChildren(ctx, children...)
	if err != nil {
		return nil, err
	}
	ret.union = s.(*SetOp)
	return &ret, nil
}

func (r *RecursiveCte) Opaque() bool {
	return true
}

func (r *RecursiveCte) Resolved() bool {
	return r.union.Resolved()
}

func (r *RecursiveCte) Children() []sql.Node {
	return r.union.Children()
}

// CollationCoercibility implements the interface sql.CollationCoercible.
func (*RecursiveCte) CollationCoercibility(ctx *sql.Context) (collation sql.CollationID, coercibility byte) {
	return sql.Collation_binary, 7
}

func (r *RecursiveCte) Expressions() []sql.Expression {
	return r.union.Expressions()
}

func (r *RecursiveCte) WithExpressions(ctx *sql.Context, exprs ...sql.Expression) (sql.Node, error) {
	ret := *r
	s, err := r.union.WithExpressions(ctx, exprs...)
	if err != nil {
		return nil, err
	}
	ret.union = s.(*SetOp)
	return &ret, nil
}

// String implements sql.Node
func (r *RecursiveCte) String() string {
	pr := sql.NewTreePrinter()
	_ = pr.WriteNode("RecursiveCTE")
	pr.WriteChildren(r.union.String())
	return pr.String()
}

// DebugString implements sql.Node
func (r *RecursiveCte) DebugString(ctx *sql.Context) string {
	pr := sql.NewTreePrinter()
	_ = pr.WriteNode("RecursiveCTE")
	pr.WriteChildren(sql.DebugString(ctx, r.union))
	return pr.String()
}

// Type implements sql.Node
func (r *RecursiveCte) Type(ctx *sql.Context) sql.Type {
	cols := r.schema
	if len(cols) == 1 {
		return cols[0].Type
	}
	ts := make([]sql.Type, len(cols))
	for i, c := range cols {
		ts[i] = c.Type
	}
	return types.CreateTuple(ts...)
}

// IsNullable implements sql.Node
func (r *RecursiveCte) IsNullable(ctx *sql.Context) bool {
	return true
}

func NewRecursiveTable(n string, s sql.Schema) *RecursiveTable {
	return &RecursiveTable{
		name:   n,
		schema: s,
	}
}

// RecursiveTable is the working table of a RecursiveCte, which reads the
// rows produced by the previous step of the recursion. Each evaluation of the
// RecursiveCte supplies its rows at execution time.
type RecursiveTable struct {
	cols   sql.ColSet
	name   string
	schema sql.Schema
	id     sql.TableId
}

var _ sql.Node = (*RecursiveTable)(nil)
var _ sql.NameableNode = (*RecursiveTable)(nil)
var _ sql.RenameableNode = (*RecursiveTable)(nil)
var _ TableIdNode = (*RecursiveTable)(nil)
var _ sql.CollationCoercible = (*RecursiveTable)(nil)

// WithId implements sql.TableIdNode
func (r *RecursiveTable) WithId(id sql.TableId) TableIdNode {
	// currently recursive table pointers need to be stable at execution time
	r.id = id
	return r
}

// Id implements sql.TableIdNode
func (r *RecursiveTable) Id() sql.TableId {
	return r.id
}

// WithColumns implements sql.TableIdNode
func (r *RecursiveTable) WithColumns(set sql.ColSet) TableIdNode {
	// currently recursive table pointers need to be stable at execution time
	r.cols = set
	return r
}

// Columns implements sql.TableIdNode
func (r *RecursiveTable) Columns() sql.ColSet {
	return r.cols
}

func (r *RecursiveTable) WithName(s string) sql.Node {
	ret := *r
	r.name = s
	return &ret
}

func (r *RecursiveTable) Resolved() bool {
	return true
}

func (r *RecursiveTable) Name() string {
	return r.name
}

func (r *RecursiveTable) IsReadOnly() bool {
	return true
}

func (r *RecursiveTable) String() string {
	return fmt.Sprintf("RecursiveTable(%s)", r.name)
}

func (r *RecursiveTable) Schema(ctx *sql.Context) sql.Schema {
	return r.schema
}

func (r *RecursiveTable) Children() []sql.Node {
	return nil
}

func (r *RecursiveTable) WithChildren(ctx *sql.Context, children ...sql.Node) (sql.Node, error) {
	return r, nil
}

// CollationCoercibility implements the interface sql.CollationCoercible.
func (*RecursiveTable) CollationCoercibility(ctx *sql.Context) (collation sql.CollationID, coercibility byte) {
	return sql.Collation_binary, 7
}

// ReferencesOuterRecursiveTable reports whether a relation reads a recursive
// working table owned by a CTE outside the relation.
func ReferencesOuterRecursiveTable(node sql.Node) bool {
	return referencesOuterRecursiveTable(node, nil)
}

// referencesOuterRecursiveTable tracks the working tables bound by recursive
// terms so a self-contained recursive CTE can still be cached.
func referencesOuterRecursiveTable(node sql.Node, bound []*RecursiveTable) bool {
	switch n := node.(type) {
	case *RecursiveTable:
		return !slices.Contains(bound, n)
	case *RecursiveCte:
		return referencesOuterRecursiveTable(n.Left(), bound) ||
			referencesOuterRecursiveTable(n.Right(), append(bound, n.Working))
	case sql.UnaryNode:
		return referencesOuterRecursiveTable(n.Child(), bound)
	case sql.BinaryNode:
		return referencesOuterRecursiveTable(n.Left(), bound) || referencesOuterRecursiveTable(n.Right(), bound)
	}
	for _, child := range node.Children() {
		if referencesOuterRecursiveTable(child, bound) {
			return true
		}
	}
	return false
}
