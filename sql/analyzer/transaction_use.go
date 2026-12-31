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

package analyzer

import (
	"github.com/dolthub/go-mysql-server/sql"
	"github.com/dolthub/go-mysql-server/sql/plan"
	"github.com/dolthub/go-mysql-server/sql/transform"
)

// UsesTransaction returns whether |n| makes a transaction active in MySQL. Statements that access no tables don't.
func UsesTransaction(ctx *sql.Context, n sql.Node, qFlags *sql.QueryFlags) bool {
	if _, isCall := n.(*plan.Call); isCall || implicitlyCommits(n, qFlags) {
		return true
	}

	usesTable := false
	transform.InspectWithOpaque(ctx, n, func(ctx *sql.Context, node sql.Node) bool {
		switch node := node.(type) {
		case sql.TableNode:
			usesTable = usesTable || !plan.IsDualTable(node.UnderlyingTable())
		case sql.TableFunction:
			usesTable = true
		}
		return !usesTable
	})
	if usesTable {
		return true
	}

	transform.InspectExpressions(ctx, n, func(ctx *sql.Context, e sql.Expression) bool {
		if subquery, ok := e.(*plan.Subquery); ok {
			usesTable = usesTable || UsesTransaction(ctx, subquery.Query, nil)
		}
		return !usesTable
	})
	return usesTable
}

// implicitlyCommits returns whether |n| commits the current transaction before it runs.
func implicitlyCommits(n sql.Node, qFlags *sql.QueryFlags) bool {
	if createTable, ok := n.(*plan.CreateTable); ok && createTable.Temporary() {
		return false
	}
	if qFlags.DdlIsSet() {
		return true
	}
	switch n.(type) {
	case *plan.DropTable:
		// DROP TEMPORARY TABLE is the only kind that doesn't set a query flag.
		return qFlags == nil
	case *plan.CreateUser, *plan.AlterUser, *plan.DropUser, *plan.RenameUser,
		*plan.CreateRole, *plan.DropRole,
		*plan.Grant, *plan.GrantRole, *plan.GrantProxy,
		*plan.Revoke, *plan.RevokeRole, *plan.RevokeProxy,
		*plan.AlterEvent:
		return true
	case *plan.Block:
		// ALTER TABLE sets a query flag, so a block without one is the body of a trigger or procedure.
		return false
	default:
		return plan.IsDDLNode(n)
	}
}
