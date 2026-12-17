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

package plan

import (
	"github.com/dolthub/go-mysql-server/sql"
	"github.com/dolthub/go-mysql-server/sql/types"
)

// CreateFunction represents a CREATE FUNCTION DDL statement.
type CreateFunction struct {
	ddlNode ddlNode

	StoredFuncDetails sql.StoredFunctionDetails
	BodyString        string
}

var _ sql.Node = (*CreateFunction)(nil)
var _ sql.Databaser = (*CreateFunction)(nil)
var _ sql.DebugStringer = (*CreateFunction)(nil)
var _ sql.CollationCoercible = (*CreateFunction)(nil)

// NewCreateFunction returns a *CreateFunction node.
func NewCreateFunction(
	db sql.Database,
	storedFuncDetails sql.StoredFunctionDetails,
	bodyString string,
) *CreateFunction {
	return &CreateFunction{
		ddlNode:           ddlNode{db},
		StoredFuncDetails: storedFuncDetails,
		BodyString:        bodyString,
	}
}

// Database implements the sql.Databaser interface.
func (c *CreateFunction) Database() sql.Database {
	return c.ddlNode.Db
}

// WithDatabase implements the sql.Databaser interface.
func (c *CreateFunction) WithDatabase(database sql.Database) (sql.Node, error) {
	cp := *c
	cp.ddlNode.Db = database
	return &cp, nil
}

// Resolved implements the sql.Node interface.
func (c *CreateFunction) Resolved() bool {
	return c.ddlNode.Resolved()
}

// IsReadOnly implements the sql.Node interface.
func (c *CreateFunction) IsReadOnly() bool {
	return false
}

// Schema implements the sql.Node interface.
func (c *CreateFunction) Schema(ctx *sql.Context) sql.Schema {
	return types.OkResultSchema
}

// Children implements the sql.Node interface.
func (c *CreateFunction) Children() []sql.Node {
	return []sql.Node{}
}

// WithChildren implements the sql.Node interface.
func (c *CreateFunction) WithChildren(ctx *sql.Context, children ...sql.Node) (sql.Node, error) {
	if len(children) != 0 {
		return nil, sql.ErrInvalidChildrenNumber.New(c, len(children), 0)
	}
	return c, nil
}

// CollationCoercibility implements the interface sql.CollationCoercible.
func (*CreateFunction) CollationCoercibility(ctx *sql.Context) (collation sql.CollationID, coercibility byte) {
	return sql.Collation_binary, 7
}

// String implements the sql.Node interface.
func (c *CreateFunction) String() string {
	return c.StoredFuncDetails.CreateStatement
}

// DebugString implements the sql.DebugStringer interface.
func (c *CreateFunction) DebugString(ctx *sql.Context) string {
	return c.StoredFuncDetails.CreateStatement
}
