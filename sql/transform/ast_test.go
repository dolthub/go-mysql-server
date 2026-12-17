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

package transform

import (
	"testing"

	"github.com/dolthub/vitess/go/vt/sqlparser"
	"github.com/stretchr/testify/require"
)

func TestASTTransform(t *testing.T) {
	stmt, err := sqlparser.Parse("SELECT a + b FROM t WHERE c = a")
	require.NoError(t, err)

	// No-op transform returns SameTree and the original pointer.
	sameStmt, same, err := AST(stmt, func(n sqlparser.SQLNode) (sqlparser.SQLNode, TreeIdentity, error) {
		return n, SameTree, nil
	})
	require.NoError(t, err)
	require.Equal(t, SameTree, same)
	require.Same(t, stmt, sameStmt)

	// Transform replacing ColName "a" with "x" does not mutate original AST.
	newStmt, same, err := AST(stmt, func(n sqlparser.SQLNode) (sqlparser.SQLNode, TreeIdentity, error) {
		col, ok := n.(*sqlparser.ColName)
		if !ok || col.Name.Lowered() != "a" {
			return n, SameTree, nil
		}

		return sqlparser.NewColName("x"), NewTree, nil
	})
	require.NoError(t, err)
	require.Equal(t, NewTree, same)
	require.Equal(t, "select a + b from t where c = a", sqlparser.String(stmt))
	require.Equal(t, "select x + b from t where c = x", sqlparser.String(newStmt))

	// Selector skips transforming WHERE subtree.
	selStmt, same, err := ASTWithSelector(stmt, func(c ASTContext) bool {
		_, isWhere := c.Node.(*sqlparser.Where)
		return !isWhere
	}, func(n sqlparser.SQLNode) (sqlparser.SQLNode, TreeIdentity, error) {
		col, ok := n.(*sqlparser.ColName)
		if !ok || col.Name.Lowered() != "a" {
			return n, SameTree, nil
		}

		return sqlparser.NewColName("x"), NewTree, nil
	})
	require.NoError(t, err)
	require.Equal(t, NewTree, same)
	require.Equal(t, "select x + b from t where c = a", sqlparser.String(selStmt))
}
