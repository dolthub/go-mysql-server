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
	"strings"

	"github.com/dolthub/go-mysql-server/sql"
	"github.com/dolthub/go-mysql-server/sql/types"
)

// Space implements the sql function "space" which returns a string with the number of spaces specified by the argument
type Space struct {
	*UnaryFunc
}

var _ sql.FunctionExpression = (*Space)(nil)
var _ sql.CollationCoercible = (*Space)(nil)

func NewSpace(ctx *sql.Context, arg sql.Expression) sql.Expression {
	return &Space{NewUnaryFunc(arg, "SPACE", types.LongText)}
}

// Description implements sql.FunctionExpression
func (s *Space) Description() string {
	return "return a string of the specified number of spaces."
}

// CollationCoercibility implements the interface sql.CollationCoercible.
func (s *Space) CollationCoercibility(ctx *sql.Context) (collation sql.CollationID, coercibility byte) {
	return sql.Collation_binary, 5
}

// IsNullable implements the Expression interface. Results larger than
// @@max_allowed_packet are NULL even when the argument is not.
func (s *Space) IsNullable(ctx *sql.Context) bool {
	return true
}

// Eval implements the sql.Expression interface
func (s *Space) Eval(ctx *sql.Context, row sql.Row) (interface{}, error) {
	v, ok, err := evalInt64(ctx, s.Child, row)
	if err != nil || !ok {
		return nil, err
	}

	if v <= 0 {
		return "", nil
	}

	if exceeded, err := sql.WarnIfMaxPacketSizeExceeded(ctx, s.FunctionName(), 0, v, 1); err != nil || exceeded {
		return nil, err
	}

	return strings.Repeat(" ", int(v)), nil
}

// WithChildren implements the sql.Expression interface
func (s *Space) WithChildren(ctx *sql.Context, children ...sql.Expression) (sql.Expression, error) {
	if len(children) != 1 {
		return nil, sql.ErrInvalidChildrenNumber.New(s, len(children), 1)
	}
	return NewSpace(ctx, children[0]), nil
}
