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
	"fmt"
	"strings"

	"github.com/dolthub/go-mysql-server/sql"
	"github.com/dolthub/go-mysql-server/sql/types"
)

// DropFunction represents a DROP FUNCTION DDL statement.
type DropFunction struct {
	Db           sql.Database
	FunctionName string
	IfExists     bool
}

var _ sql.Databaser = (*DropFunction)(nil)
var _ sql.Node = (*DropFunction)(nil)
var _ sql.CollationCoercible = (*DropFunction)(nil)

// NewDropFunction creates a new *DropFunction node.
func NewDropFunction(db sql.Database, functionName string, ifExists bool) *DropFunction {
	return &DropFunction{
		Db:           db,
		IfExists:     ifExists,
		FunctionName: strings.ToLower(functionName),
	}
}

// Resolved implements the sql.Node interface.
func (d *DropFunction) Resolved() bool {
	_, ok := d.Db.(sql.UnresolvedDatabase)
	return !ok
}

// IsReadOnly implements the sql.Node interface.
func (d *DropFunction) IsReadOnly() bool {
	return false
}

// String implements the sql.Node interface.
func (d *DropFunction) String() string {
	ifExists := ""
	if d.IfExists {
		ifExists = "IF EXISTS "
	}
	return fmt.Sprintf("DROP FUNCTION %s%s", ifExists, d.FunctionName)
}

// Schema implements the sql.Node interface.
func (d *DropFunction) Schema(ctx *sql.Context) sql.Schema {
	return types.OkResultSchema
}

// Children implements the sql.Node interface.
func (d *DropFunction) Children() []sql.Node {
	return nil
}

// WithChildren implements the sql.Node interface.
func (d *DropFunction) WithChildren(ctx *sql.Context, children ...sql.Node) (sql.Node, error) {
	return NillaryWithChildren(d, children...)
}

// CollationCoercibility implements the interface sql.CollationCoercible.
func (*DropFunction) CollationCoercibility(ctx *sql.Context) (collation sql.CollationID, coercibility byte) {
	return sql.Collation_binary, 7
}

// Database implements the sql.Databaser interface.
func (d *DropFunction) Database() sql.Database {
	return d.Db
}

// WithDatabase implements the sql.Databaser interface.
func (d *DropFunction) WithDatabase(db sql.Database) (sql.Node, error) {
	nd := *d
	nd.Db = db
	return &nd, nil
}
