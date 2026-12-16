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
	"strings"

	"github.com/dolthub/go-mysql-server/sql"
	"github.com/dolthub/go-mysql-server/sql/plan"
	"github.com/dolthub/go-mysql-server/sql/procedures"
	"github.com/dolthub/go-mysql-server/sql/transform"
)

// interpreter hands the engine to any interpreter nodes and expressions, including inside subqueries.
func interpreter(ctx *sql.Context, a *Analyzer, n sql.Node, scope *plan.Scope, sel RuleSelector, qFlags *sql.QueryFlags) (sql.Node, transform.TreeIdentity, error) {
	usedTables := collectStatementTables(ctx, n)
	return applyInterpreter(ctx, a.Runner, n, usedTables, qFlags)
}

func collectStatementTables(ctx *sql.Context, n sql.Node) []procedures.TableRef {
	seen := make(map[procedures.TableRef]struct{})
	var tables []procedures.TableRef
	addTable := func(dbName, tblName string) {
		if tblName == "" {
			return
		}
		if dbName == "" && ctx != nil {
			dbName = ctx.GetCurrentDatabase()
		}
		ref := procedures.TableRef{
			Db:    strings.ToLower(dbName),
			Table: strings.ToLower(tblName),
		}
		if _, ok := seen[ref]; !ok {
			seen[ref] = struct{}{}
			tables = append(tables, ref)
		}
	}

	var walkNode func(node sql.Node)
	walkNode = func(node sql.Node) {
		if node == nil {
			return
		}

		transform.InspectWithOpaque(ctx, node, func(ctx *sql.Context, cur sql.Node) bool {
			switch t := cur.(type) {
			case *plan.ResolvedTable:
				if t.Table != nil && t.Table.Name() != "dual" {
					dbName := ""
					if t.SqlDatabase != nil {
						dbName = t.SqlDatabase.Name()
					}
					addTable(dbName, t.Table.Name())
				}
			case *plan.IndexedTableAccess:
				if t.TableNode != nil && t.TableNode.Name() != "dual" {
					dbName := ""
					if t.Database() != nil {
						dbName = t.Database().Name()
					}
					addTable(dbName, t.TableNode.Name())
				}
			case *plan.InsertInto:
				walkNode(t.Destination)
			case *plan.Update:
				walkNode(t.Child)
			case *plan.DeleteFrom:
				walkNode(t.Child)
			}

			if exprer, ok := cur.(sql.Expressioner); ok {
				for _, e := range exprer.Expressions() {
					sql.Inspect(ctx, e, func(ctx *sql.Context, sub sql.Expression) bool {
						if sq, ok := sub.(*plan.Subquery); ok {
							walkNode(sq.Query)
						}
						return true
					})
				}
			}
			return true
		})
	}

	walkNode(n)
	return tables
}

func applyInterpreter(ctx *sql.Context, runner sql.StatementRunner, n sql.Node, usedTables []procedures.TableRef, qFlags *sql.QueryFlags) (sql.Node, transform.TreeIdentity, error) {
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
		case *procedures.StoredFunctionCall:
			qFlags.Set(sql.QFlagStoredFunction)
			updated := e.SetStatementRunner(ctx, runner).(*procedures.StoredFunctionCall)
			if len(usedTables) > 0 {
				return updated.SetUsedTables(usedTables), transform.NewTree, nil
			}
			return updated, transform.NewTree, nil
		case procedures.InterpreterExpr:
			return e.SetStatementRunner(ctx, runner), transform.NewTree, nil
		case *plan.Subquery:
			newQuery, sameQuery, err := applyInterpreter(ctx, runner, e.Query, usedTables, qFlags)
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
