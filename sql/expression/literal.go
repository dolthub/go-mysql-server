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
	"context"
	"fmt"
	"strings"
	"time"

	"github.com/cockroachdb/apd/v3"
	"github.com/dolthub/vitess/go/vt/proto/query"
	"github.com/dolthub/vitess/go/vt/sqlparser"

	"github.com/dolthub/go-mysql-server/sql"
	"github.com/dolthub/go-mysql-server/sql/types"
)

// Literal represents a literal expression (string, number, bool, ...).
type Literal struct {
	Val               interface{}
	Typ               sql.Type
	val2              sql.Value
	isTemporalLiteral bool
}

var _ sql.Expression = &Literal{}
var _ sql.ValueExpression = &Literal{}
var _ sql.CollationCoercible = &Literal{}
var _ sqlparser.Injectable = &Literal{}

// NewLiteral creates a new Literal expression.
func NewLiteral(value interface{}, fieldType sql.Type) *Literal {
	val2, _ := sql.ConvertToValue(value)
	return &Literal{
		Val:  value,
		val2: val2,
		Typ:  fieldType,
	}
}

// NewTemporalLiteral creates a Literal parsed from DATE'...', TIME'...', or TIMESTAMP'...' syntax
// so String() preserves its typed temporal form when serialized in defaults, generated columns, and CHECKs.
func NewTemporalLiteral(value interface{}, fieldType sql.Type) *Literal {
	lit := NewLiteral(value, fieldType)
	lit.isTemporalLiteral = true
	return lit
}

// NewTrue creates a new Literal that represents a true boolean
// TODO: replace NewLiteral(true, types.Boolean) calls with call to NewTrue
func NewTrue() *Literal {
	return NewLiteral(true, types.Boolean)
}

// NewFalse creates a new Literal that represents a false boolean
// TODO: replace NewLiteral(false, types.Boolean) calls with call to NewFalse
func NewFalse() *Literal {
	return NewLiteral(false, types.Boolean)
}

// Resolved implements the Expression interface.
func (lit *Literal) Resolved() bool {
	return true
}

// IsNullable implements the Expression interface.
func (lit *Literal) IsNullable(ctx *sql.Context) bool {
	return lit.Val == nil
}

// Type implements the Expression interface.
func (lit *Literal) Type(ctx *sql.Context) sql.Type {
	if lit.Typ == nil {
		return types.Null
	}
	return lit.Typ
}

// CollationCoercibility implements the interface sql.CollationCoercible.
func (lit *Literal) CollationCoercibility(ctx *sql.Context) (collation sql.CollationID, coercibility byte) {
	if lit.Typ == nil || types.IsNullType(lit.Typ) {
		return sql.Collation_binary, sql.CoercibilityIgnorable
	}
	if types.IsText(lit.Typ) {
		collation, _ = lit.Typ.CollationCoercibility(ctx)
		return collation, sql.CoercibilityCoercible
	}
	return sql.Collation_binary, sql.CoercibilityNumeric
}

// Eval implements the Expression interface.
func (lit *Literal) Eval(ctx *sql.Context, row sql.Row) (interface{}, error) {
	return lit.Val, nil
}

func (lit *Literal) String() string {
	switch litVal := lit.Val.(type) {
	case int, int8, int16, int32, int64, uint, uint8, uint16, uint32, uint64:
		return fmt.Sprintf("%d", litVal)
	case string:
		if lit.Typ != nil {
			switch lit.Typ.Type() {
			// utf8 charset cannot encode binary string
			case query.Type_VARBINARY, query.Type_BINARY:
				return fmt.Sprintf("0x%X", litVal)
			}
		}
		return QuoteStringLiteral(litVal)
	case *apd.Decimal:
		return litVal.Text('f')
	case []byte:
		return fmt.Sprintf("0x%X", litVal)
	case time.Time:
		if lit.isTemporalLiteral {
			if dtType, ok := lit.Typ.(sql.DatetimeType); ok {
				if s, err := dtType.ToString(litVal); err == nil {
					if dtType.Type() == query.Type_DATE {
						return "DATE" + QuoteStringLiteral(s)
					}
					return "TIMESTAMP" + QuoteStringLiteral(s)
				}
			}
		}
		if lit.Typ != nil && lit.Typ.Type() == query.Type_DATE {
			return QuoteStringLiteral(litVal.Format("2006-01-02"))
		}
		return QuoteStringLiteral(litVal.Format(sql.TimestampDatetimeLayout))
	case types.Timespan:
		if lit.isTemporalLiteral {
			if timeType, ok := lit.Typ.(types.TimeType); ok {
				if s, err := timeType.ToString(litVal); err == nil {
					return "TIME" + QuoteStringLiteral(s)
				}
			}
		}
		return QuoteStringLiteral(litVal.String())
	case sql.JSONWrapper:
		jsonString, err := types.JsonToMySqlString(context.Background(), litVal)
		if err == nil {
			return fmt.Sprintf("CAST(%s AS JSON)", QuoteStringLiteral(jsonString))
		}
		return QuoteStringLiteral(fmt.Sprint(litVal))
	case types.GeometryValue:
		serialized := litVal.Serialize()
		return fmt.Sprintf("ST_GeomFromWKB(0x%X, %d)", serialized[types.SRIDSize:], litVal.GetSRID())
	case nil:
		return "NULL"
	default:
		return fmt.Sprint(litVal)
	}
}

// QuoteStringLiteral returns |value| quoted as a string literal, for the string form of a Literal. As an exported
// variable, it allows integrators to quote literals for their own dialect.
var QuoteStringLiteral func(value string) string = quoteSQLString

func quoteSQLString(value string) string {
	// Conversion of \' to \'\' is required because this string will be interpreted by the SQL engine.
	escaped := strings.ReplaceAll(value, "'", "''")
	escaped = strings.ReplaceAll(escaped, "\\", "\\\\")
	return fmt.Sprintf("'%s'", escaped)
}

func (lit *Literal) DebugString(ctx *sql.Context) string {
	typeStr := lit.Typ.String()
	switch v := lit.Val.(type) {
	case string:
		return fmt.Sprintf("%s (%s)", v, typeStr)
	case []byte:
		return fmt.Sprintf("BLOB(%s)", string(v))
	case nil:
		return fmt.Sprintf("NULL (%s)", typeStr)
	case int, uint, int8, uint8, int16, uint16, int32, uint32, int64, uint64:
		return fmt.Sprintf("%d (%s)", v, typeStr)
	case float32, float64:
		return fmt.Sprintf("%f (%s)", v, typeStr)
	case bool:
		return fmt.Sprintf("%t (%s)", v, typeStr)
	case *apd.Decimal:
		return fmt.Sprintf("%s (%s)", v.Text('f'), typeStr)
	default:
		return fmt.Sprintf("%s (%s)", v, typeStr)
	}
}

// WithChildren implements the Expression interface.
func (lit *Literal) WithChildren(ctx *sql.Context, children ...sql.Expression) (sql.Expression, error) {
	if len(children) != 0 {
		return nil, sql.ErrInvalidChildrenNumber.New(lit, len(children), 0)
	}
	return lit, nil
}

// Children implements the Expression interface.
func (*Literal) Children() []sql.Expression {
	return nil
}

// EvalValue implements the sql.ValueExpression interface.
func (lit *Literal) EvalValue(ctx *sql.Context, row sql.ValueRow) (sql.Value, error) {
	return lit.val2, nil
}

// IsValueExpression implements the ValueExpression interface.
func (lit *Literal) IsValueExpression(ctx *sql.Context) bool {
	return types.IsInteger(lit.Typ)
}

// Value returns the literal value.
func (lit *Literal) Value() interface{} {
	return lit.Val
}

func (lit *Literal) WithResolvedChildren(ctx context.Context, children []any) (any, error) {
	if len(children) != 0 {
		return nil, sql.ErrInvalidChildrenNumber.New(lit, len(children), 0)
	}
	return lit, nil
}
