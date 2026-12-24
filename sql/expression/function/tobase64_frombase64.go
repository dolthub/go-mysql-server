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
	"encoding/base64"
	"fmt"
	"reflect"
	"strings"

	"github.com/dolthub/go-mysql-server/sql/encodings"
	"github.com/dolthub/go-mysql-server/sql/types"

	"github.com/dolthub/go-mysql-server/sql"
	"github.com/dolthub/go-mysql-server/sql/expression"
)

// base64MaxLineLen is the line-wrap width used by MySQL TO_BASE64, which
// inserts a '\n' after every 76 encoded characters.
const base64MaxLineLen = 76

// ToBase64 is a function to encode a string to the Base64 format
// using the same dialect that MySQL's TO_BASE64 uses
type ToBase64 struct {
	expression.UnaryExpressionStub
}

var _ sql.FunctionExpression = (*ToBase64)(nil)
var _ sql.CollationCoercible = (*ToBase64)(nil)

// NewToBase64 creates a new ToBase64 expression.
func NewToBase64(ctx *sql.Context, e sql.Expression) sql.Expression {
	return &ToBase64{expression.UnaryExpressionStub{Child: e}}
}

// FunctionName implements sql.FunctionExpression
func (t *ToBase64) FunctionName() string {
	return "to_base64"
}

// Description implements sql.FunctionExpression
func (t *ToBase64) Description() string {
	return "encodes the string str in base64 format."
}

// Eval implements the Expression interface.
func (t *ToBase64) Eval(ctx *sql.Context, row sql.Row) (interface{}, error) {
	val, err := t.Child.Eval(ctx, row)

	if err != nil {
		return nil, err
	}

	if val == nil {
		return nil, nil
	}

	var strBytes []byte
	if types.IsTextOnly(t.Child.Type(ctx)) {
		val, _, err = t.Child.Type(ctx).Convert(ctx, val)
		if err != nil {
			return nil, sql.ErrInvalidType.New(reflect.TypeOf(val))
		}
		// For string types we need to re-encode the internal string so that we get the correct base64 output
		encoder := t.Child.Type(ctx).(sql.StringType).Collation().CharacterSet().Encoder()
		encodedBytes, ok := encoder.Encode(encodings.StringToBytes(val.(string)))
		if !ok {
			return nil, fmt.Errorf("unable to re-encode string for TO_BASE64 function")
		}
		strBytes = encodedBytes
	} else {
		val, _, err = types.TypeAwareConversion(ctx, val, t.Child.Type(ctx), types.LongBlob)
		if err != nil {
			return nil, sql.ErrInvalidType.New(reflect.TypeOf(val))
		}
		strBytes, err = unwrapBytes(ctx, val)
		if err != nil {
			return nil, err
		}
	}

	if len(strBytes) == 0 {
		return "", nil
	}

	encodedLen := int64(base64.StdEncoding.EncodedLen(len(strBytes)))
	newlines := (encodedLen - 1) / base64MaxLineLen
	if exceeded, err := sql.WarnIfMaxPacketSizeExceeded(ctx, t.FunctionName(), encodedLen+newlines, 0, 1); err != nil || exceeded {
		return nil, err
	}

	encoded := base64.StdEncoding.EncodeToString(strBytes)

	lenEncoded := len(encoded)
	if lenEncoded <= base64MaxLineLen {
		return encoded, nil
	}

	var out strings.Builder
	start := 0
	end := base64MaxLineLen
	for {
		out.WriteString(encoded[start:end] + "\n")
		start += base64MaxLineLen
		end += base64MaxLineLen
		if end >= lenEncoded {
			out.WriteString(encoded[start:lenEncoded])
			break
		}
	}

	return out.String(), nil
}

// String implements the fmt.Stringer interface.
func (t *ToBase64) String() string {
	return fmt.Sprintf("%s(%s)", t.FunctionName(), t.Child)
}

// IsNullable implements the Expression interface. Results larger than
// @@max_allowed_packet are NULL even when the argument is not.
func (t *ToBase64) IsNullable(ctx *sql.Context) bool {
	return true
}

// WithChildren implements the Expression interface.
func (t *ToBase64) WithChildren(ctx *sql.Context, children ...sql.Expression) (sql.Expression, error) {
	if len(children) != 1 {
		return nil, sql.ErrInvalidChildrenNumber.New(t, len(children), 1)
	}
	return NewToBase64(ctx, children[0]), nil
}

// Type implements the Expression interface.
func (t *ToBase64) Type(ctx *sql.Context) sql.Type {
	return types.LongText
}

// CollationCoercibility implements the interface sql.CollationCoercible.
func (*ToBase64) CollationCoercibility(ctx *sql.Context) (collation sql.CollationID, coercibility byte) {
	return ctx.GetCollation(), 4
}

// FromBase64 is a function to decode a Base64-formatted string
// using the same dialect that MySQL's FROM_BASE64 uses
type FromBase64 struct {
	expression.UnaryExpressionStub
}

var _ sql.FunctionExpression = (*FromBase64)(nil)
var _ sql.CollationCoercible = (*FromBase64)(nil)

// NewFromBase64 creates a new FromBase64 expression.
func NewFromBase64(ctx *sql.Context, e sql.Expression) sql.Expression {
	return &FromBase64{expression.UnaryExpressionStub{Child: e}}
}

// FunctionName implements sql.FunctionExpression
func (t *FromBase64) FunctionName() string {
	return "from_base64"
}

// Description implements sql.FunctionExpression
func (t *FromBase64) Description() string {
	return "decodes the base64-encoded string str."
}

// Eval implements the Expression interface.
func (t *FromBase64) Eval(ctx *sql.Context, row sql.Row) (interface{}, error) {
	b, ok, err := evalASCIIBytes(ctx, t.Child, row)
	if err != nil || !ok {
		return nil, err
	}

	decoded, ok := decodeBase64(b)
	if !ok {
		return nil, nil
	}

	return decoded, nil
}

// String implements the fmt.Stringer interface.
func (t *FromBase64) String() string {
	return fmt.Sprintf("%s(%s)", t.FunctionName(), t.Child)
}

// IsNullable implements the Expression interface.
func (t *FromBase64) IsNullable(ctx *sql.Context) bool {
	return true
}

// WithChildren implements the Expression interface.
func (t *FromBase64) WithChildren(ctx *sql.Context, children ...sql.Expression) (sql.Expression, error) {
	if len(children) != 1 {
		return nil, sql.ErrInvalidChildrenNumber.New(t, len(children), 1)
	}
	return NewFromBase64(ctx, children[0]), nil
}

// Type implements the Expression interface.
func (t *FromBase64) Type(ctx *sql.Context) sql.Type {
	return types.LongBlob
}

// CollationCoercibility implements the interface sql.CollationCoercible.
func (*FromBase64) CollationCoercibility(ctx *sql.Context) (collation sql.CollationID, coercibility byte) {
	return sql.Collation_binary, 4
}

// evalASCIIBytes evaluates |expr| against |row| and encodes the result into an
// ASCII-compatible byte slice. It returns (nil, false, nil) when the value is
// SQL NULL or cannot be represented in the target encoding.
//
// Byte-oriented parsers expect single-byte ASCII characters without embedded
// zero bytes, so wide character sets (ucs2, utf16, utf16le, and utf32) are
// encoded as Latin-1 while other character sets use their own encoding.
func evalASCIIBytes(ctx *sql.Context, expr sql.Expression, row sql.Row) ([]byte, bool, error) {
	if expr == nil {
		return nil, false, nil
	}
	v, err := expr.Eval(ctx, row)
	if err != nil || v == nil {
		return nil, false, err
	}

	str, collation, err := types.ConvertToCollatedString(ctx, v, expr.Type(ctx))
	if err != nil {
		return nil, false, err
	}

	cs := collation.CharacterSet()
	switch cs {
	case sql.CharacterSet_ucs2,
		sql.CharacterSet_utf16,
		sql.CharacterSet_utf16le,
		sql.CharacterSet_utf32:
		cs = sql.CharacterSet_latin1
	}

	b, ok := cs.Encoder().Encode(encodings.StringToBytes(str))
	if !ok {
		return nil, false, nil
	}
	return b, true, nil
}

// decodeBase64 decodes standard base64 bytes after removing ignored whitespace.
// It returns (nil, false) for invalid bytes, incomplete 4-character groups, or
// malformed padding, matching [FROM_BASE64].
//
// Whitespace removal skips tab, newline, carriage return, and space per
// [TO_BASE64], as well as vertical tab, form feed, and nbspByte.
//
// [FROM_BASE64]: https://dev.mysql.com/doc/refman/8.4/en/string-functions.html#function_from-base64
// [TO_BASE64]: https://dev.mysql.com/doc/refman/8.4/en/string-functions.html#function_to-base64
func decodeBase64(src []byte) ([]byte, bool) {
	cleaned := make([]byte, 0, len(src))
	for _, b := range src {
		if !base64Whitespace[b] {
			cleaned = append(cleaned, b)
		}
	}

	dst := make([]byte, base64.StdEncoding.DecodedLen(len(cleaned)))
	n, err := base64.StdEncoding.Decode(dst, cleaned)
	if err != nil {
		return nil, false
	}
	return dst[:n], true
}

// nbspByte is the Latin-1 encoding of the non-breaking space character.
const nbspByte = 0xa0

// base64Whitespace marks bytes ignored as whitespace during base64 decoding.
var base64Whitespace = [256]bool{
	'\t':     true,
	'\n':     true,
	'\v':     true,
	'\f':     true,
	'\r':     true,
	' ':      true,
	nbspByte: true,
}
