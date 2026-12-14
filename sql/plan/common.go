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

package plan

import (
	"strings"

	"github.com/dolthub/go-mysql-server/sql"
	"github.com/dolthub/go-mysql-server/sql/expression"
	"github.com/dolthub/go-mysql-server/sql/mysql_db"
	"github.com/dolthub/go-mysql-server/sql/transform"
)

// IsUnary returns whether the node is unary or not.
func IsUnary(node sql.Node) bool {
	return len(node.Children()) == 1
}

// IsBinary returns whether the node is binary or not.
func IsBinary(node sql.Node) bool {
	return len(node.Children()) == 2
}

// NillaryWithChildren is a node with no children. This is a common WithChildren implementation for all nodes that have none.
func NillaryWithChildren(node sql.Node, children ...sql.Node) (sql.Node, error) {
	if len(children) != 0 {
		return nil, sql.ErrInvalidChildrenNumber.New(node, len(children), 0)
	}
	return node, nil
}

// UnaryNode is a node that has only one child.
// TODO: UnaryNode should implement sql.Node but is missing some functions
type UnaryNode struct {
	// TODO: plan.UnaryNode should implement sql.UnaryNode by having a Child() function. This means making the Child
	//  field private so that there's not a naming conflict.
	Child sql.Node
}

// Schema implements the Node interface.
func (n *UnaryNode) Schema(ctx *sql.Context) sql.Schema {
	return n.Child.Schema(ctx)
}

// Resolved implements the Resolvable interface.
func (n UnaryNode) Resolved() bool {
	return n.Child.Resolved()
}

// Children implements the Node interface.
func (n UnaryNode) Children() []sql.Node {
	return []sql.Node{n.Child}
}

// BinaryNode is a node with two children.
// TODO: BinaryNode should implement sql.Node but is missing some functions
type BinaryNode struct {
	left  sql.Node
	right sql.Node
}

func (n BinaryNode) Left() sql.Node {
	return n.left
}

func (n BinaryNode) Right() sql.Node {
	return n.right
}

// Children implements the Node interface.
func (n BinaryNode) Children() []sql.Node {
	return []sql.Node{n.left, n.right}
}

// Resolved implements the Resolvable interface.
func (n BinaryNode) Resolved() bool {
	return n.left.Resolved() && n.right.Resolved()
}

// BlockRowIter is an iterator that produces rows. It is an extended interface over RowIter. This is primarily used
// by block statements. In order to track the schema of a sql.RowIter from nested blocks, this extended row iter returns
// the relevant information inside of the iter itself. In addition, the most specific top-level Node for that iter is
// returned, as stored procedures use that Node to determine whether the iter represents a SELECT statement.
type BlockRowIter interface {
	sql.RowIter
	// RepresentingNode returns the Node that most directly represents this RowIter. For example, in the case of
	// an IF/ELSE block, the RowIter represents the Node where the condition evaluated to true.
	RepresentingNode() sql.Node
	// Schema returns the schema of this RowIter.
	Schema(ctx *sql.Context) sql.Schema
}

// NodeRepresentsSelect attempts to walk a sql.Node to determine if it represents a SELECT statement.
func NodeRepresentsSelect(ctx *sql.Context, s sql.Node) bool {
	if s == nil {
		return false
	}

	// Special case for calling procedures that call other procedures.
	switch node := s.(type) {
	case *Call:
		return NodeRepresentsSelect(ctx, node.Procedure)
	case *Procedure:
		return NodeRepresentsSelect(ctx, node.ExternalProc)
	case *Block:
		for _, stmt := range node.statements {
			if NodeRepresentsSelect(ctx, stmt) {
				return true
			}
		}
		return false
	}

	isSelect := false
	// All SELECT statements, including those that do not specify a table (using "dual"), have a TableNode.
	transform.InspectWithOpaque(ctx, s, func(ctx *sql.Context, node sql.Node) bool {
		switch node.(type) {
		case *AlterAutoIncrement, *AlterIndex, *CreateForeignKey, *CreateIndex, *CreateTable, *CreateTrigger,
			*DeleteFrom, *DropForeignKey, *InsertInto, *ShowCreateTable, *ShowIndexes, *Truncate, *Update, *Into:
			return false
		case sql.Table:
			isSelect = true
			return false
		default:
			return true
		}
	})
	return isSelect
}

// getTableName attempts to fetch the table name from the node. If not found directly on the node, searches the
// children. Returns the first table name found, regardless of whether there are more, therefore this is only intended
// to be used in situations where only a single table is expected to be found.
func getTableName(nodeToSearch sql.Node) string {
	nodeStack := []sql.Node{nodeToSearch}
	for len(nodeStack) > 0 {
		node := nodeStack[len(nodeStack)-1]
		nodeStack = nodeStack[:len(nodeStack)-1]
		switch n := node.(type) {
		case *TableAlias:
			if n.UnaryNode != nil {
				nodeStack = append(nodeStack, n.UnaryNode.Child)
				continue
			}
		case sql.TableNode:
			return n.UnderlyingTable().Name()
		case *UnresolvedTable:
			return n.name
		case *IndexedTableAccess:
			return n.Name()
		case sql.TableWrapper:
			return n.Underlying().Name()
		}
		nodeStack = append(nodeStack, node.Children()...)
	}
	return ""
}

// GetUpdateTargetIds takes a node and returns the id of each table modified by a SetField, keyed by the lowercased
// table name or alias that the SetField uses.
func GetUpdateTargetIds(ctx *sql.Context, node sql.Node) map[string]sql.TableId {
	ret := make(map[string]sql.TableId)

	transform.InspectExpressions(ctx, node, func(ctx *sql.Context, e sql.Expression) bool {
		switch e := e.(type) {
		case *expression.SetField:
			gf := e.LeftChild.(*expression.GetField)
			ret[strings.ToLower(gf.Table())] = gf.TableId()
			return false
		}

		return true
	})

	return ret
}

// GetTableSourcesById returns the table sources of |node|, such as the tables and derived tables of a FROM clause, by
// table id. It does not look inside derived tables, CTEs or views, whose tables are not sources of |node|.
func GetTableSourcesById(node sql.Node) map[sql.TableId]sql.Node {
	ret := make(map[sql.TableId]sql.Node)
	transform.Inspect(node, func(n sql.Node) bool {
		if tn, ok := n.(TableIdNode); ok {
			ret[tn.Id()] = n
			return false
		}
		return true
	})
	return ret
}

// GetDatabaseName attempts to fetch the database name from the node.
func GetDatabaseName(node sql.Node) string {
	database := GetDatabase(node)
	if database != nil {
		return database.Name()
	}
	return ""
}

// GetDatabase attempts to fetch the database from the node. If not found directly on the node, searches the children.
// Returns the first database found, regardless of whether there are more, therefore this is only intended to be used in
// situations where only a single database is expected to be found. Unlike how tables are handled in most nodes,
// databases may be stored as a string field. Therefore, there will be situations where a database exists on a node but
// cannot be found through inspection.
func GetDatabase(node sql.Node) sql.Database {
	nodeStack := []sql.Node{node}
	for len(nodeStack) > 0 {
		n := nodeStack[len(nodeStack)-1]
		nodeStack = nodeStack[:len(nodeStack)-1]
		switch n := n.(type) {
		case sql.Databaser:
			return n.Database()
		case *ResolvedTable:
			return n.SqlDatabase
		case *UnresolvedTable:
			return n.Database()
		case *IndexedTableAccess:
			return n.Database()
		}
		nodeStack = append(nodeStack, n.Children()...)
	}
	return nil
}

// CheckPrivilegeNameForDatabase returns the name of the database to check privileges for, which may not be the result
// of db.Name()
func CheckPrivilegeNameForDatabase(db sql.Database) string {
	if db == nil {
		return ""
	}

	checkDbName := db.Name()
	if pdb, ok := db.(mysql_db.PrivilegedDatabase); ok {
		db = pdb.Unwrap()
	}
	if adb, ok := db.(sql.AliasedDatabase); ok {
		checkDbName = adb.AliasedName()
	}
	return checkDbName
}
