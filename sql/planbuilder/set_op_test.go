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

package planbuilder

import (
	"testing"

	"github.com/stretchr/testify/require"

	"github.com/dolthub/go-mysql-server/sql"
	"github.com/dolthub/go-mysql-server/sql/expression"
	"github.com/dolthub/go-mysql-server/sql/types"
)

// testSetOpTypeResolver resolves integers to BIGINT, even when both sides already match, and declines all other types.
type testSetOpTypeResolver struct{}

var _ sql.SetOpTypeResolver = testSetOpTypeResolver{}

func (testSetOpTypeResolver) ResolveSetOpType(ctx *sql.Context, left, right sql.Type) (sql.Type, bool, error) {
	if types.IsInteger(left) && types.IsInteger(right) {
		return types.Int64, true, nil
	}
	return nil, false, nil
}

func (testSetOpTypeResolver) ConvertSetOpColumn(ctx *sql.Context, expr sql.Expression, target sql.Type) (sql.Expression, error) {
	return expression.NewConvert(expr, target, expression.ConvertToSigned), nil
}

func TestSetOpTypeResolver(t *testing.T) {
	tests := []struct {
		name     string
		query    string
		resolver sql.SetOpTypeResolver
		expected sql.Type
	}{
		{
			name:     "matching types are kept without a resolver",
			query:    "SELECT 1 UNION ALL SELECT 2",
			expected: types.Int8,
		},
		{
			name:     "matching types are still resolved",
			query:    "SELECT 1 UNION ALL SELECT 2",
			resolver: testSetOpTypeResolver{},
			expected: types.Int64,
		},
		{
			name:     "nested operands are all resolved",
			query:    "SELECT 1 UNION ALL SELECT 2 UNION ALL SELECT 300",
			resolver: testSetOpTypeResolver{},
			expected: types.Int64,
		},
		{
			name:     "declined types use the default conversion",
			query:    "SELECT 1 UNION ALL SELECT 'a'",
			resolver: testSetOpTypeResolver{},
			expected: types.LongText,
		},
		{
			name:     "a declined operand converts the previously resolved operands",
			query:    "SELECT 1 UNION ALL SELECT 2 UNION ALL SELECT 'a'",
			resolver: testSetOpTypeResolver{},
			expected: types.LongText,
		},
	}
	for _, test := range tests {
		t.Run(test.name, func(t *testing.T) {
			ctx := sql.NewEmptyContext()
			cat := tableFunctionTestCatalog{
				overrides: sql.EngineOverrides{Builder: sql.BuilderOverrides{SetOpTypeResolver: test.resolver}},
			}
			b := New(ctx, cat, nil)
			node, _, _, _, err := b.Parse(test.query, nil, false)
			require.NoError(t, err)
			var checkOperands func(n sql.Node)
			checkOperands = func(n sql.Node) {
				sch := n.Schema(ctx)
				require.Len(t, sch, 1)
				require.True(t, test.expected.Equals(sch[0].Type), "expected %s but found %s", test.expected, sch[0].Type)
				if len(n.Children()) == 2 {
					for _, child := range n.Children() {
						checkOperands(child)
					}
				}
			}
			checkOperands(node)
		})
	}
}
