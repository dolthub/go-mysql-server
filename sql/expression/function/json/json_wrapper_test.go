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

package json

import (
	"testing"

	"github.com/stretchr/testify/require"

	"github.com/dolthub/go-mysql-server/sql"
	"github.com/dolthub/go-mysql-server/sql/expression"
	"github.com/dolthub/go-mysql-server/sql/types"
	"github.com/dolthub/go-mysql-server/testutils"
)

// https://github.com/dolthub/dolt/issues/12626
func TestJSONFunctionsWithWrappedStrings(t *testing.T) {
	ctx := sql.NewEmptyContext()
	doc := expression.NewGetField(0, types.JSON, "doc", true)
	str := func(i int) sql.Expression {
		return expression.NewGetField(i, types.LongText, "s", true)
	}
	row := sql.NewRow(
		types.MustJSON(`{"a":"x","b":2}`),
		testutils.NewMockStringWrapper("$.a"),
		testutils.NewMockStringWrapper("one"),
		testutils.NewMockStringWrapper("x"),
		testutils.NewMockStringWrapper(`"x"`),
		testutils.NewMockStringWrapper("$.b"),
	)

	newFn := func(f func(*sql.Context, ...sql.Expression) (sql.Expression, error), args ...sql.Expression) sql.Expression {
		e, err := f(ctx, args...)
		require.NoError(t, err)
		return e
	}

	tests := []struct {
		name     string
		expr     sql.Expression
		expected interface{}
	}{
		{"json_value", newFn(NewJsonValue, doc, str(5)), "2"},
		{"json_extract", newFn(NewJSONExtract, doc, str(1)), types.MustJSON(`"x"`)},
		{"json_contains", newFn(NewJSONContains, doc, expression.NewLiteral(`"x"`, types.LongText), str(1)), true},
		{"json_length", newFn(NewJsonLength, doc, str(1)), 1},
		{"json_contains_path", newFn(NewJSONContainsPath, doc, str(2), str(1)), true},
		{"json_search", newFn(NewJSONSearch, doc, str(2), str(3)), types.MustJSON(`"$.a"`)},
		{"json_set", newFn(NewJSONSet, doc, str(1), expression.NewLiteral("y", types.LongText)), types.MustJSON(`{"a":"y","b":2}`)},
		{"json_quote", NewJSONQuote(ctx, str(3)), `"x"`},
		{"json_unquote", NewJSONUnquote(ctx, str(4)), "x"},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			res, err := tt.expr.Eval(ctx, row)
			require.NoError(t, err)
			require.Equal(t, tt.expected, res)
		})
	}
}
