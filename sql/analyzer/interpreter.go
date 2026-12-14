// Copyright 2022 Dolthub, Inc.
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

package analyzer

import (
	"github.com/dolthub/go-mysql-server/sql"
	"github.com/dolthub/go-mysql-server/sql/plan"
	"github.com/dolthub/go-mysql-server/sql/procedures"
	"github.com/dolthub/go-mysql-server/sql/transform"
)

// interpreter hands the engine to any interpreter nodes and expressions, including inside subqueries.
func interpreter(ctx *sql.Context, a *Analyzer, n sql.Node, scope *plan.Scope, sel RuleSelector, qFlags *sql.QueryFlags) (sql.Node, transform.TreeIdentity, error) {
	return applyInterpreter(ctx, a.Runner, n)
}

func applyInterpreter(ctx *sql.Context, runner sql.StatementRunner, n sql.Node) (sql.Node, transform.TreeIdentity, error) {
	newNode, sameNode, err := transform.Node(ctx, n, func(ctx *sql.Context, node sql.Node) (sql.Node, transform.TreeIdentity, error) {
		if interp, ok := node.(procedures.InterpreterNode); ok {
			return interp.SetStatementRunner(ctx, runner), transform.NewTree, nil
		}
		return node, transform.SameTree, nil
	})
	if err != nil {
		return nil, transform.SameTree, err
	}

	newNode, sameExpr, err := transform.NodeExprs(ctx, newNode, func(ctx *sql.Context, expr sql.Expression) (sql.Expression, transform.TreeIdentity, error) {
		switch e := expr.(type) {
		case procedures.InterpreterExpr:
			return e.SetStatementRunner(ctx, runner), transform.NewTree, nil
		case *plan.Subquery:
			newQuery, sameQuery, err := applyInterpreter(ctx, runner, e.Query)
			if err != nil {
				return nil, transform.SameTree, err
			}
			if sameQuery {
				return e, transform.SameTree, nil
			}
			return e.WithQuery(newQuery), transform.NewTree, nil
		default:
			return expr, transform.SameTree, nil
		}
	})
	if err != nil {
		return nil, transform.SameTree, err
	}

	return newNode, sameNode && sameExpr, err
}
