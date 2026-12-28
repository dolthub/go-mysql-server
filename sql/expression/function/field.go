// Copyright 2024 Dolthub, Inc.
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

package function

import (
	"fmt"
	"strings"

	"github.com/dolthub/go-mysql-server/sql"
	"github.com/dolthub/go-mysql-server/sql/types"
)

// Field joins several strings together.
type Field struct {
	args []sql.Expression
}

var _ sql.FunctionExpression = (*Field)(nil)
var _ sql.CollationCoercible = (*Field)(nil)

// NewField creates a new Field UDF.
func NewField(ctx *sql.Context, args ...sql.Expression) (sql.Expression, error) {
	if len(args) < 2 {
		return nil, sql.ErrInvalidArgumentNumber.New("FIELD", "2 or more", len(args))
	}

	return &Field{args}, nil
}

// FunctionName implements sql.FunctionExpression
func (f *Field) FunctionName() string {
	return "field"
}

// Description implements sql.FunctionExpression
func (f *Field) Description() string {
	return "returns the string at index number."
}

// Type implements the Expression interface.
func (f *Field) Type(ctx *sql.Context) sql.Type {
	return types.Int64
}

// CollationCoercibility implements the interface sql.CollationCoercible.
func (f *Field) CollationCoercibility(ctx *sql.Context) (sql.CollationID, byte) {
	if len(f.args) == 0 {
		return sql.Collation_binary, sql.CoercibilityNumeric
	}
	for _, arg := range f.args {
		if types.IsNumber(arg.Type(ctx)) {
			return sql.Collation_binary, sql.CoercibilityNumeric
		}
	}
	_, coercibility := sql.ResolveCoercibilityExpressions(ctx, sql.CollationAllowNumericConv, f.args[0])
	return sql.Collation_binary, coercibility
}

// IsNullable implements the Expression interface.
func (f *Field) IsNullable(ctx *sql.Context) bool {
	return false
}

// String implements the Stringer interface.
func (f *Field) String() string {
	var args = make([]string, len(f.args))
	for i, arg := range f.args {
		args[i] = arg.String()
	}
	return fmt.Sprintf("%s(%s)", f.FunctionName(), strings.Join(args, ","))
}

// WithChildren implements the Expression interface.
func (*Field) WithChildren(ctx *sql.Context, children ...sql.Expression) (sql.Expression, error) {
	return NewField(ctx, children...)
}

// Resolved implements the Expression interface.
func (f *Field) Resolved() bool {
	for _, arg := range f.args {
		if !arg.Resolved() {
			return false
		}
	}
	return true
}

// Children implements the Expression interface.
func (f *Field) Children() []sql.Expression {
	return f.args
}

// Eval implements the Expression interface.
func (f *Field) Eval(ctx *sql.Context, row sql.Row) (interface{}, error) {
	if f.args[0] == nil {
		return int64(0), nil
	}

	key, err := f.args[0].Eval(ctx, row)
	if err != nil {
		return nil, err
	}

	if key == nil {
		return int64(0), nil
	}

	hasTemporal, hasNumeric := false, false
	for _, arg := range f.args {
		if arg == nil {
			continue
		}
		typ := arg.Type(ctx)
		if types.IsTime(typ) || types.IsTimespan(typ) {
			hasTemporal = true
		} else if types.IsNumber(typ) {
			hasNumeric = true
		}
	}

	if hasTemporal && hasNumeric {
		keyNum, _, _ := types.TypeAwareConversion(ctx, key, f.args[0].Type(ctx), types.Float64)
		keyF, ok := keyNum.(float64)
		if !ok {
			return int64(0), nil
		}
		for i := 1; i < len(f.args); i++ {
			if f.args[i] == nil {
				continue
			}
			val, err := f.args[i].Eval(ctx, row)
			if err != nil {
				return nil, err
			}
			if val == nil {
				continue
			}
			valNum, _, _ := types.TypeAwareConversion(ctx, val, f.args[i].Type(ctx), types.Float64)
			if valF, ok := valNum.(float64); ok && keyF == valF {
				return int64(i), nil
			}
		}
		return int64(0), nil
	}

	key, _, err = types.TypeAwareConversion(ctx, key, f.args[0].Type(ctx), types.LongText)
	if err != nil {
		return nil, err
	}
	key, err = sql.UnwrapAny(ctx, key)
	if err != nil {
		return nil, err
	}

	var val interface{}
	for i := 1; i < len(f.args); i++ {
		if f.args[i] == nil {
			continue
		}

		val, err = f.args[i].Eval(ctx, row)
		if err != nil {
			return nil, err
		}

		if val == nil {
			continue
		}

		val, _, err = types.TypeAwareConversion(ctx, val, f.args[i].Type(ctx), types.LongText)
		if err != nil {
			return nil, err
		}
		val, err = sql.UnwrapAny(ctx, val)
		if err != nil {
			return nil, err
		}

		if strings.EqualFold(key.(string), val.(string)) {
			return int64(i), nil
		}
	}

	return int64(0), nil
}
