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

package procedures

import (
	"testing"

	ast "github.com/dolthub/vitess/go/vt/sqlparser"
	"github.com/stretchr/testify/require"

	"github.com/dolthub/go-mysql-server/sql"
	"github.com/dolthub/go-mysql-server/sql/types"
)

func collectStoredProcVals(node ast.SQLNode) map[string]string {
	found := make(map[string]string)
	_ = ast.Walk(func(n ast.SQLNode) (bool, error) {
		if col, ok := n.(*ast.ColName); ok && col.StoredProcVal != nil {
			found[col.Name.Lowered()] = ast.String(col.StoredProcVal)
		}

		return true, nil
	}, node)
	return found
}

func TestReplaceVariablesInExpr(t *testing.T) {
	ctx := sql.NewEmptyContext()
	stack := NewInterpreterStack()
	stack.SetDatabase("mydb")
	stack.PushScope()
	stack.NewVariableWithValue("x", types.Int64, int64(42))
	stack.NewVariableWithValue("y", types.Int64, int64(7))

	t.Run("substitutes without mutating original AST", func(t *testing.T) {
		queries := []string{
			"SELECT x + y, -x, (x BETWEEN y AND 100), CASE WHEN x > y THEN x ELSE y END",
			"SELECT a FROM t1 JOIN t2 ON t1.id = t2.id AND t1.v = x WHERE t2.v = y GROUP BY x HAVING COUNT(*) > y ORDER BY x LIMIT y",
			"WITH cte AS (SELECT x AS v) SELECT v FROM cte WHERE v = y",
			"SELECT x INTO y FROM t WHERE a = x",
		}

		for _, q := range queries {
			stmt, err := ast.Parse(q)
			require.NoError(t, err, q)

			origVals := collectStoredProcVals(stmt)
			require.Empty(t, origVals, "fresh AST should not have StoredProcVal: %s", q)

			replaced, err := replaceVariablesInExpr(ctx, stack, stmt, nil)
			require.NoError(t, err, q)
			require.NotSame(t, stmt, replaced, q)

			// Original AST must remain untouched.
			require.Empty(t, collectStoredProcVals(stmt), "original AST was mutated: %s", q)

			// Replaced AST must have substituted variables.
			gotVals := collectStoredProcVals(replaced)
			require.Equal(t, "42", gotVals["x"], q)
			if q != "SELECT x INTO y FROM t WHERE a = x" {
				require.Equal(t, "7", gotVals["y"], q)
			}
		}
	})

	t.Run("does not substitute UPDATE LHS column name or VALUES(col)", func(t *testing.T) {
		upd, err := ast.Parse("UPDATE t SET x = y WHERE id = x ORDER BY y LIMIT x")
		require.NoError(t, err)

		replaced, err := replaceVariablesInExpr(ctx, stack, upd, nil)
		require.NoError(t, err)
		require.Empty(t, collectStoredProcVals(upd))

		updReplaced := replaced.(*ast.Update)
		require.Nil(t, updReplaced.Exprs[0].Name.StoredProcVal, "LHS target column must not be substituted")
		rhsCol := updReplaced.Exprs[0].Expr.(*ast.ColName)
		require.NotNil(t, rhsCol.StoredProcVal)
		require.Equal(t, "7", ast.String(rhsCol.StoredProcVal))

		ins, err := ast.Parse("INSERT INTO t (x) VALUES (y) ON DUPLICATE KEY UPDATE x = VALUES(x) + y")
		require.NoError(t, err)

		insReplaced, err := replaceVariablesInExpr(ctx, stack, ins, nil)
		require.NoError(t, err)
		require.Empty(t, collectStoredProcVals(ins))

		insNode := insReplaced.(*ast.Insert)
		require.Nil(t, insNode.OnDup[0].Name.StoredProcVal)
		bin := insNode.OnDup[0].Expr.(*ast.BinaryExpr)
		valFunc := bin.Left.(*ast.ValuesFuncExpr)
		require.Nil(t, valFunc.Name.StoredProcVal, "VALUES(col) must not be substituted")
		require.Equal(t, "7", ast.String(bin.Right.(*ast.ColName).StoredProcVal))
	})

	t.Run("returns same node when no variables match", func(t *testing.T) {
		stmt, err := ast.Parse("SELECT col1 + 1 FROM t WHERE col2 = 2")
		require.NoError(t, err)

		replaced, err := replaceVariablesInExpr(ctx, stack, stmt, nil)
		require.NoError(t, err)
		require.Same(t, stmt, replaced)
	})

	t.Run("rejects DML under AS OF and propagates AS OF to tables and calls", func(t *testing.T) {
		asOf := &ast.AsOf{Time: ast.NewStrVal([]byte("HEAD"))}

		for _, q := range []string{
			"INSERT INTO t VALUES (x)",
			"UPDATE t SET a = x",
			"DELETE FROM t WHERE a = x",
		} {
			stmt, err := ast.Parse(q)
			require.NoError(t, err)

			_, err = replaceVariablesInExpr(ctx, stack, stmt, asOf)
			require.Error(t, err)
			require.True(t, sql.ErrProcedureCallAsOfReadOnly.Is(err))
		}

		sel, err := ast.Parse("SELECT a FROM t")
		require.NoError(t, err)

		selReplaced, err := replaceVariablesInExpr(ctx, stack, sel, asOf)
		require.NoError(t, err)
		require.Nil(t, sel.(*ast.Select).From[0].(*ast.AliasedTableExpr).AsOf)
		require.Equal(t, asOf, selReplaced.(*ast.Select).From[0].(*ast.AliasedTableExpr).AsOf)

		call, err := ast.Parse("CALL p(x)")
		require.NoError(t, err)

		callReplaced, err := replaceVariablesInExpr(ctx, stack, call, asOf)
		require.NoError(t, err)
		callNode := callReplaced.(*ast.Call)
		require.Equal(t, "mydb", callNode.ProcName.Qualifier.String())
		require.Equal(t, asOf.Time, callNode.AsOf)
		require.Equal(t, "42", ast.String(callNode.Params[0].(*ast.ColName).StoredProcVal))
		require.Empty(t, call.(*ast.Call).ProcName.Qualifier.String())
	})
}
