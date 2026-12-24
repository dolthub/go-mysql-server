// Copyright 2026 Dolthub, Inc.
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
	"github.com/dolthub/go-mysql-server/sql"
	"github.com/dolthub/go-mysql-server/sql/types"
)

// Default returns the default expression set for a column
func Default(col *sql.Column) (sql.Expression, error) {
	if col.Generated == nil {
		if col.Default != nil {
			return WrapExpression(col.Default.Expr), nil
		}
		if col.Nullable {
			return NewLiteral(nil, types.Null), nil
		}
	}
	return nil, sql.ErrFieldNoDefaultValue.New(col.Name)
}

// NoDefaultValue is an explicit DEFAULT inserted into a NOT NULL column that has no default value. As in MySQL,
// evaluating it fails with ErrFieldNoDefaultValue. If the insert ignores errors, it evaluates to NULL instead, and
// the insert replaces the NULL with the column type's zero value, as it does for an omitted column.
type NoDefaultValue struct {
	colName string
	ignore  bool
}

var _ sql.Expression = (*NoDefaultValue)(nil)
var _ sql.CollationCoercible = (*NoDefaultValue)(nil)

// NewNoDefaultValue returns a NoDefaultValue for the column named |colName|.
func NewNoDefaultValue(colName string, ignore bool) *NoDefaultValue {
	return &NoDefaultValue{colName: colName, ignore: ignore}
}

// Resolved implements sql.Expression
func (d *NoDefaultValue) Resolved() bool {
	return true
}

// String implements sql.Expression
func (d *NoDefaultValue) String() string {
	return "DEFAULT"
}

// Type implements sql.Expression
func (d *NoDefaultValue) Type(ctx *sql.Context) sql.Type {
	return types.Null
}

// IsNullable implements sql.Expression
func (d *NoDefaultValue) IsNullable(ctx *sql.Context) bool {
	return true
}

// Eval implements sql.Expression
func (d *NoDefaultValue) Eval(ctx *sql.Context, row sql.Row) (interface{}, error) {
	if d.ignore {
		return nil, nil
	}
	return nil, sql.ErrFieldNoDefaultValue.New(d.colName)
}

// Children implements sql.Expression
func (d *NoDefaultValue) Children() []sql.Expression {
	return nil
}

// WithChildren implements sql.Expression
func (d *NoDefaultValue) WithChildren(ctx *sql.Context, children ...sql.Expression) (sql.Expression, error) {
	if len(children) != 0 {
		return nil, sql.ErrInvalidChildrenNumber.New(d, len(children), 0)
	}
	return d, nil
}

// CollationCoercibility implements the interface sql.CollationCoercible.
func (d *NoDefaultValue) CollationCoercibility(ctx *sql.Context) (collation sql.CollationID, coercibility byte) {
	return sql.Collation_binary, 6
}
