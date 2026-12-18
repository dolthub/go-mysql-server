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

package function

import (
	"fmt"
	"strings"

	"github.com/cockroachdb/apd/v3"
	"github.com/dolthub/vitess/go/mysql"

	"github.com/dolthub/go-mysql-server/sql"
	"github.com/dolthub/go-mysql-server/sql/expression"
	"github.com/dolthub/go-mysql-server/sql/types"
)

type UnaryFunc struct {
	expression.UnaryExpressionStub
	// The type returned by the function
	RetType sql.Type
	// Name is the name of the function
	Name string
}

func NewUnaryFunc(arg sql.Expression, name string, returnType sql.Type) *UnaryFunc {
	return &UnaryFunc{
		UnaryExpressionStub: expression.UnaryExpressionStub{Child: arg},
		Name:                name,
		RetType:             returnType,
	}
}

// FunctionName implements sql.FunctionExpression
func (uf *UnaryFunc) FunctionName() string {
	return strings.ToLower(uf.Name)
}

// EvalChild is a convenience function for safely evaluating a child expression
func (uf *UnaryFunc) EvalChild(ctx *sql.Context, row sql.Row) (interface{}, error) {
	if uf.Child == nil {
		return nil, nil
	}

	return uf.Child.Eval(ctx, row)
}

// String implements the fmt.Stringer interface.
func (uf *UnaryFunc) String() string {
	return fmt.Sprintf("%s(%s)", uf.FunctionName(), uf.Child.String())
}

// Type implements the Expression interface.
func (uf *UnaryFunc) Type(ctx *sql.Context) sql.Type {
	return uf.RetType
}

// evalInt64 evaluates |expr| against |row| and coerces the result
// to an int64, recording any conversion warnings on |ctx|. It
// returns (0, false, nil) if the evaluated value is SQL NULL.
func evalInt64(ctx *sql.Context, expr sql.Expression, row sql.Row) (int64, bool, error) {
	if expr == nil {
		return 0, false, nil
	}
	v, err := expr.Eval(ctx, row)
	if err != nil || v == nil {
		return 0, false, err
	}
	c, _, err := types.TypeAwareConversion(ctx, v, expr.Type(ctx), types.Int64)
	if err != nil {
		ctx.Warn(mysql.ERTruncatedWrongValue, "%s", err.Error())
	}
	n, ok := c.(int64)
	return n, ok, nil
}

// evalDecimal evaluates |expr| against |row| and converts the result to a decimal, recording a warning on |ctx| for
// values that are truncated during the conversion. It returns (nil, false, nil) if the evaluated value is SQL NULL.
func evalDecimal(ctx *sql.Context, expr sql.Expression, row sql.Row) (*apd.Decimal, bool, error) {
	if expr == nil {
		return nil, false, nil
	}
	v, err := expr.Eval(ctx, row)
	if err != nil || v == nil {
		return nil, false, err
	}
	var d any
	// Blob type here is not interpreted as a hexadecimal
	if typ := expr.Type(ctx); types.IsBlobType(typ) {
		d, _, err = types.InternalDecimalType.Convert(ctx, v)
	} else {
		d, _, err = types.TypeAwareConversion(ctx, v, typ, types.InternalDecimalType)
	}
	if err != nil {
		if !sql.ErrTruncatedIncorrect.Is(err) {
			return nil, false, err
		}
		ctx.Warn(mysql.ERTruncatedWrongValue, "%s", err.Error())
	}
	dec, ok := d.(*apd.Decimal)
	if !ok {
		dec = new(apd.Decimal)
	}
	return dec, true, nil
}

// evalString evaluates |expr| against |row| and coerces the result
// to a string in the given target collation. It returns ("", false, nil)
// if the evaluated value is SQL NULL.
func evalString(ctx *sql.Context, expr sql.Expression, row sql.Row, targetCollation sql.CollationID) (string, bool, error) {
	if expr == nil {
		return "", false, nil
	}
	v, err := expr.Eval(ctx, row)
	if err != nil || v == nil {
		return "", false, err
	}
	c, _, err := types.TypeAwareConversion(ctx, v, expr.Type(ctx), types.LongText)
	if err != nil {
		return "", false, err
	}
	s, _, err := sql.Unwrap[string](ctx, c)
	if err != nil {
		return "", false, err
	}

	if targetCollation == sql.Collation_Unspecified {
		return s, true, nil
	}

	targetCharset := targetCollation.CharacterSet()
	targetEncoder := targetCharset.Encoder()
	if targetEncoder == nil || targetCharset == sql.CharacterSet_binary || targetCharset == sql.CharacterSet_utf8mb4 {
		return s, true, nil
	}

	// Transcode to target character set to ensure all characters are valid.
	b := []byte(s)
	if _, ok := targetEncoder.Encode(b); !ok {
		return "", false, sql.ErrCannotConvertString.New(
			types.FormatInvalidByteForError(b),
			sql.CharacterSet_utf8mb4.Name(),
			targetCharset.Name(),
		)
	}

	return s, true, nil
}

// unwrapBytes returns the bytes held by |v|, which is a []byte or a
// [sql.BytesWrapper]. It returns an error for any other type, because
// [sql.Unwrap] returns nil bytes without an error in that case.
func unwrapBytes(ctx *sql.Context, v interface{}) ([]byte, error) {
	b, ok, err := sql.Unwrap[[]byte](ctx, v)
	if err != nil {
		return nil, err
	}
	if !ok {
		return nil, sql.ErrInvalidType.New(fmt.Sprintf("%T", v))
	}
	return b, nil
}

// timeFuncPrecFromType returns the resulting precision for time functions based on the type of the input argument.
func timeFuncPrecFromType(typ sql.Type) (int, bool) {
	switch t := typ.(type) {
	case sql.NullType, types.YearType_:
		return 0, true
	case types.TimeType:
		return t.Precision(), true
	case sql.DatetimeType:
		return t.Precision(), true
	case sql.DecimalType:
		return min(int(t.Scale()), types.MaxDatetimePrecision), true
	case sql.NumberType:
		if t.IsFloat() {
			return types.MaxDatetimePrecision, true
		}
		return 0, true
	// TODO: StringType arguments infer the precision based on the actual string value
	default:
		return 0, false
	}
}
