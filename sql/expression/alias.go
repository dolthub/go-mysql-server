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

package expression

import (
	"fmt"

	"github.com/dolthub/vitess/go/vt/sqlparser"

	"github.com/dolthub/go-mysql-server/sql"
	"github.com/dolthub/go-mysql-server/sql/types"
)

// AliasReference is a named reference to an aliased expression.
type AliasReference struct {
	name string
}

// NewAliasReference creates a new AliasReference from the specified alias name.
func NewAliasReference(name string) *AliasReference {
	return &AliasReference{name}
}

func (a AliasReference) Name() string {
	return a.name
}

func (a AliasReference) Table() string {
	return ""
}

func (a AliasReference) String() string {
	return a.name
}

func (a AliasReference) Resolved() bool {
	return false
}

func (a AliasReference) IsNullable(ctx *sql.Context) bool {
	return true
}

func (a AliasReference) Children() []sql.Expression {
	return []sql.Expression{}
}

func (a AliasReference) Type(ctx *sql.Context) sql.Type {
	return types.Null
}

// CollationCoercibility implements the interface sql.CollationCoercible.
func (AliasReference) CollationCoercibility(ctx *sql.Context) (collation sql.CollationID, coercibility byte) {
	return sql.Collation_binary, 7
}

func (a AliasReference) Eval(ctx *sql.Context, row sql.Row) (interface{}, error) {
	return nil, fmt.Errorf("tried to call eval on an unresolved AliasReference")
}

func (a AliasReference) WithChildren(ctx *sql.Context, children ...sql.Expression) (sql.Expression, error) {
	if len(children) != 0 {
		return nil, sql.ErrInvalidChildrenNumber.New(a, len(children), 0)
	}
	return NewAliasReference(a.name), nil
}

var _ sql.Expression = (*AliasReference)(nil)
var _ sql.CollationCoercible = (*AliasReference)(nil)

// Alias is a node that gives a name to an expression.
type Alias struct {
	UnaryExpressionStub
	name           string
	unreferencable bool
	id             sql.ColumnId
	ctx            *sql.Context
}

var _ sql.Expression = (*Alias)(nil)
var _ sql.IdExpression = (*Alias)(nil)
var _ sql.CollationCoercible = (*Alias)(nil)

// NewAlias returns a new Alias node.
func NewAlias(ctx *sql.Context, name string, expr sql.Expression) *Alias {
	return &Alias{UnaryExpressionStub{expr}, name, false, 0, ctx}
}

// AsUnreferencable marks the alias outside of scope referencing
func (e *Alias) AsUnreferencable() *Alias {
	ret := *e
	ret.unreferencable = true
	return &ret
}

func (e *Alias) Unreferencable() bool {
	return e.unreferencable
}

func (e *Alias) WithId(id sql.ColumnId) sql.IdExpression {
	ret := *e
	ret.id = id
	return &ret
}

func (e *Alias) Id() sql.ColumnId {
	return e.id
}

// Type returns the type of the expression.
func (e *Alias) Type(ctx *sql.Context) sql.Type {
	return e.Child.Type(ctx)
}

// CollationCoercibility implements the interface sql.CollationCoercible.
func (e *Alias) CollationCoercibility(ctx *sql.Context) (collation sql.CollationID, coercibility byte) {
	return sql.GetCoercibility(ctx, e.Child)
}

// Eval implements the Expression interface.
func (e *Alias) Eval(ctx *sql.Context, row sql.Row) (interface{}, error) {
	return e.Child.Eval(ctx, row)
}

// Describe implements the sql.Describable interface
func (e *Alias) Describe(ctx *sql.Context, options sql.DescribeOptions) string {
	if options.Debug {
		if e.unreferencable {
			return fmt.Sprintf("%s->%s", sql.Describe(ctx, e.Child, options), e.name)
		} else {
			return fmt.Sprintf("%s->%s:%d", sql.Describe(ctx, e.Child, options), e.name, e.id)
		}
	}
	name := sqlparser.String(sqlparser.NewColIdent(e.name))
	return fmt.Sprintf("%s as %s", sql.Describe(ctx, e.Child, options), name)
}

func (e *Alias) String() string {
	return e.Describe(e.ctx, sql.DescribeOptions{
		Debug: false,
	})
}

func (e *Alias) DebugString(ctx *sql.Context) string {
	return e.Describe(ctx, sql.DescribeOptions{
		Debug: true,
	})
}

// WithChildren implements the Expression interface.
func (e *Alias) WithChildren(ctx *sql.Context, children ...sql.Expression) (sql.Expression, error) {
	if len(children) != 1 {
		return nil, sql.ErrInvalidChildrenNumber.New(e, len(children), 1)
	}
	// Keep the column id (and referencability) so that references to this alias still resolve by id rather than by
	// name, which is ambiguous when multiple aliases share the same name (such as unaliased calls to the same function).
	ret := *e
	ret.Child = children[0]
	ret.ctx = ctx
	return &ret, nil
}

// Name implements the Nameable interface.
func (e *Alias) Name() string { return e.name }
