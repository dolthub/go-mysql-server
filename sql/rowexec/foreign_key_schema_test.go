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

package rowexec

import (
	"strings"
	"testing"

	"github.com/dolthub/vitess/go/vt/sqlparser"
	"github.com/stretchr/testify/require"

	"github.com/dolthub/go-mysql-server/memory"
	"github.com/dolthub/go-mysql-server/sql"
	"github.com/dolthub/go-mysql-server/sql/plan"
	"github.com/dolthub/go-mysql-server/sql/planbuilder"
	"github.com/dolthub/go-mysql-server/sql/types"
)

type testSchemaDB struct {
	*memory.Database
	schemaName string
	schemas    map[string]*testSchemaDB
}

var _ sql.SchemaDatabase = (*testSchemaDB)(nil)
var _ sql.DatabaseSchema = (*testSchemaDB)(nil)

func newTestSchemaDB(name string) *testSchemaDB {
	db := &testSchemaDB{
		Database: memory.NewDatabase(name),
		schemas:  make(map[string]*testSchemaDB),
	}
	return db
}

func (d *testSchemaDB) addSchema(schemaName string) *testSchemaDB {
	sdb := &testSchemaDB{
		Database:   memory.NewDatabase(d.Name()),
		schemaName: schemaName,
		schemas:    d.schemas,
	}
	d.schemas[strings.ToLower(schemaName)] = sdb
	return sdb
}

func (d *testSchemaDB) SchemaName() string {
	return d.schemaName
}

func (d *testSchemaDB) SupportsDatabaseSchemas() bool {
	return true
}

func (d *testSchemaDB) CreateSchema(_ *sql.Context, schemaName string) error {
	d.addSchema(schemaName)
	return nil
}

func (d *testSchemaDB) DropSchema(_ *sql.Context, schemaName string) error {
	delete(d.schemas, strings.ToLower(schemaName))
	return nil
}

func (d *testSchemaDB) GetSchema(_ *sql.Context, schemaName string) (sql.DatabaseSchema, bool, error) {
	sdb, ok := d.schemas[strings.ToLower(schemaName)]
	return sdb, ok, nil
}

func (d *testSchemaDB) AllSchemas(_ *sql.Context) ([]sql.DatabaseSchema, error) {
	out := make([]sql.DatabaseSchema, 0, len(d.schemas))
	for _, s := range d.schemas {
		out = append(out, s)
	}
	return out, nil
}

func (d *testSchemaDB) GetTableInsensitive(ctx *sql.Context, tblName string) (sql.Table, bool, error) {
	tbl, ok, err := d.Database.GetTableInsensitive(ctx, tblName)
	if err != nil || !ok {
		return tbl, ok, err
	}
	return &testSchemaTable{
		Table: tbl.(*memory.Table),
		db:    d,
	}, true, nil
}

type testSchemaTable struct {
	*memory.Table
	db             *testSchemaDB
	droppedSchemas []string
	addedFks       []sql.ForeignKeyConstraint
	declaredFks    []sql.ForeignKeyConstraint
	referencedFks  []sql.ForeignKeyConstraint
}

var _ sql.ForeignKeyTable = (*testSchemaTable)(nil)
var _ sql.DatabaseSchemaTable = (*testSchemaTable)(nil)

func (t *testSchemaTable) DatabaseSchema() sql.DatabaseSchema {
	return t.db
}

func (t *testSchemaTable) GetDeclaredForeignKeys(ctx *sql.Context) ([]sql.ForeignKeyConstraint, error) {
	if t.declaredFks != nil {
		return t.declaredFks, nil
	}
	return t.Table.GetDeclaredForeignKeys(ctx)
}

func (t *testSchemaTable) GetReferencedForeignKeys(ctx *sql.Context) ([]sql.ForeignKeyConstraint, error) {
	if t.referencedFks != nil {
		return t.referencedFks, nil
	}
	return t.Table.GetReferencedForeignKeys(ctx)
}

func (t *testSchemaTable) AddForeignKey(ctx *sql.Context, fk sql.ForeignKeyConstraint) error {
	t.addedFks = append(t.addedFks, fk)
	return t.Table.AddForeignKey(ctx, fk)
}

func (t *testSchemaTable) DropForeignKey(ctx *sql.Context, fkName string, tableName string, schemaName string) error {
	t.droppedSchemas = append(t.droppedSchemas, schemaName)
	if schemaName != t.db.schemaName {
		return sql.ErrForeignKeyNotFound.New(fkName, tableName)
	}
	return t.Table.DropForeignKey(ctx, fkName, tableName, schemaName)
}

func TestForeignKeySchemaPropagation(t *testing.T) {
	rootDB := newTestSchemaDB("testdb")
	s1 := rootDB.addSchema("s1")
	s2 := rootDB.addSchema("s2")
	pro := memory.NewDBProvider(rootDB)
	ctx := newContext(pro)
	ctx.SetCurrentDatabase("testdb")

	pkSch := sql.NewPrimaryKeySchema(sql.Schema{
		{Name: "a", Type: types.Int32, PrimaryKey: true},
	}, 0)
	childSch := sql.NewPrimaryKeySchema(sql.Schema{
		{Name: "id", Type: types.Int32, PrimaryKey: true},
		{Name: "a", Type: types.Int32},
	}, 0)

	require.NoError(t, createTable(t, ctx, s1, "p", pkSch, false, false))
	require.NoError(t, createTable(t, ctx, s1, "c", childSch, false, false))
	require.NoError(t, createTable(t, ctx, s2, "p", pkSch, false, false))

	// Create foreign key on s1.c referencing s1.p when s1 is not on default schema.
	createFk := plan.NewAlterAddForeignKey(&sql.ForeignKeyConstraint{
		Name:           "fk_s1",
		Database:       "testdb",
		SchemaName:     "s1",
		Table:          "c",
		Columns:        []string{"a"},
		ParentDatabase: "testdb",
		ParentSchema:   "s1",
		ParentTable:    "p",
		ParentColumns:  []string{"a"},
	})
	createFk.DbProvider = pro
	iter, err := DefaultBuilder.Build(ctx, createFk, nil)
	require.NoError(t, err)
	_, err = sql.RowIterToRows(ctx, iter)
	require.NoError(t, err)

	// Rename foreign key in schema s1.
	renameFk := plan.NewAlterRenameForeignKey("testdb", "c", "fk_s1", "fk_s1_renamed")
	renameFk.SchemaName = "s1"
	renameFk.DbProvider = pro
	iter, err = DefaultBuilder.Build(ctx, renameFk, nil)
	require.NoError(t, err)
	_, err = sql.RowIterToRows(ctx, iter)
	require.NoError(t, err)

	// Drop foreign key in schema s1.
	dropFk := plan.NewAlterDropForeignKey("testdb", "c", "fk_s1_renamed")
	dropFk.SchemaName = "s1"
	dropFk.DbProvider = pro
	iter, err = DefaultBuilder.Build(ctx, dropFk, nil)
	require.NoError(t, err)
	_, err = sql.RowIterToRows(ctx, iter)
	require.NoError(t, err)

	// Dropping s1.p when s2.p references it must not be treated as self-referential.
	parentTblRaw, ok, err := s1.GetTableInsensitive(ctx, "p")
	require.NoError(t, err)
	require.True(t, ok)
	parentTbl := parentTblRaw.(*testSchemaTable)
	parentTbl.referencedFks = []sql.ForeignKeyConstraint{
		{
			Name:           "fk_cross_schema_same_name",
			Database:       "testdb",
			SchemaName:     "s2",
			Table:          "p",
			ParentDatabase: "testdb",
			ParentSchema:   "s1",
			ParentTable:    "p",
		},
	}
	dropTbl := plan.NewDropTable([]sql.Node{plan.NewResolvedTable(parentTbl, s1, nil)}, false)
	_, err = DefaultBuilder.Build(ctx, dropTbl, nil)
	require.True(t, sql.ErrForeignKeyDropTable.Is(err), "expected ErrForeignKeyDropTable, got %v", err)

	// Dropping s1.c passes fk.SchemaName to DropForeignKey.
	childTblRaw, ok, err := s1.GetTableInsensitive(ctx, "c")
	require.NoError(t, err)
	require.True(t, ok)
	childTbl := childTblRaw.(*testSchemaTable)
	childTbl.declaredFks = []sql.ForeignKeyConstraint{
		{
			Name:           "fk_s1_drop",
			Database:       "testdb",
			SchemaName:     "s1",
			Table:          "c",
			ParentDatabase: "testdb",
			ParentSchema:   "s1",
			ParentTable:    "p",
		},
	}
	require.NoError(t, childTbl.Table.AddForeignKey(ctx, childTbl.declaredFks[0]))
	dropChild := plan.NewDropTable([]sql.Node{plan.NewResolvedTable(childTbl, s1, nil)}, false)
	iter, err = DefaultBuilder.Build(ctx, dropChild, nil)
	require.NoError(t, err)
	_, err = sql.RowIterToRows(ctx, iter)
	require.NoError(t, err)
	require.Equal(t, []string{"s1"}, childTbl.droppedSchemas)

	// Verify planbuilder populates SchemaName on CREATE TABLE foreign keys when TableName has a SchemaQualifier.
	cat := &planbuilderTestCatalog{pro: pro}
	b := planbuilder.New(ctx, cat, nil)
	parsed, err := sqlparser.Parse("CREATE TABLE self_ref (id INT PRIMARY KEY, pid INT, FOREIGN KEY (pid) REFERENCES self_ref(id))")
	require.NoError(t, err)
	ddl := parsed.(*sqlparser.DDL)
	ddl.Table.SchemaQualifier = sqlparser.NewTableIdent("s1")
	fkDef := ddl.TableSpec.Constraints[0].Details.(*sqlparser.ForeignKeyDefinition)
	fkDef.ReferencedTable.SchemaQualifier = sqlparser.NewTableIdent("s1")

	node, _, err := b.BindOnly(ddl, "", nil)
	require.NoError(t, err)
	ct, ok := node.(*plan.CreateTable)
	require.True(t, ok)
	require.Len(t, ct.ForeignKeys(), 1)
	require.Equal(t, "s1", ct.ForeignKeys()[0].SchemaName)
	require.Equal(t, "s1", ct.ForeignKeys()[0].ParentSchema)
	require.True(t, ct.ForeignKeys()[0].IsSelfReferential())
}

type planbuilderTestCatalog struct {
	sql.Catalog
	pro *memory.DbProvider
}

func (c *planbuilderTestCatalog) Database(ctx *sql.Context, db string) (sql.Database, error) {
	return c.pro.Database(ctx, db)
}

func (c *planbuilderTestCatalog) HasDatabase(ctx *sql.Context, db string) bool {
	return c.pro.HasDatabase(ctx, db)
}

func (c *planbuilderTestCatalog) AuthorizationHandler() sql.AuthorizationHandler {
	return sql.NoopAuthorizationHandlerFactory{}.CreateHandler(c)
}

func (c *planbuilderTestCatalog) Overrides() sql.EngineOverrides {
	return sql.EngineOverrides{}
}
