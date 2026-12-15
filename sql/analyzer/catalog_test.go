// Copyright 2021 Dolthub, Inc.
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
	"testing"

	"github.com/stretchr/testify/require"

	"github.com/dolthub/go-mysql-server/memory"
	"github.com/dolthub/go-mysql-server/sql"
)

func TestAllDatabases(t *testing.T) {
	require := require.New(t)

	var dbs = []sql.Database{
		memory.NewDatabase("a"),
		memory.NewDatabase("b"),
		memory.NewDatabase("c"),
	}

	c := NewCatalog(sql.NewDatabaseProvider(dbs...), sql.EngineOverrides{})

	databases := c.AllDatabases(sql.NewEmptyContext())
	require.Equal(4, len(databases))
	require.Equal("information_schema", databases[0].Name())
	require.Equal(dbs, databases[1:])
}

func TestCatalogDatabase(t *testing.T) {
	require := require.New(t)

	mydb := memory.NewDatabase("foo")
	c := NewCatalog(sql.NewDatabaseProvider(mydb), sql.EngineOverrides{})

	db, err := c.Database(sql.NewEmptyContext(), "flo")
	require.EqualError(err, "database not found: flo, maybe you mean foo?")
	require.Nil(db)

	db, err = c.Database(sql.NewEmptyContext(), "foo")
	require.NoError(err)
	require.Equal(mydb, db)
}

func TestCatalogTable(t *testing.T) {
	require := require.New(t)

	db := memory.NewDatabase("foo")
	pro := memory.NewDBProvider(db)
	ctx := newContext(pro)
	c := NewCatalog(pro, sql.EngineOverrides{})

	table, _, err := c.Table(ctx, "foo", "bar")
	require.EqualError(err, "table not found: bar")
	require.Nil(table)

	mytable := memory.NewTable(ctx, db, "bar", sql.PrimaryKeySchema{PkOrdinals: []int{}}, db.GetForeignKeyCollection())
	db.AddTable("bar", mytable)

	table, _, err = c.Table(ctx, "foo", "baz")
	require.EqualError(err, "table not found: baz, maybe you mean bar?")
	require.Nil(table)

	table, _, err = c.Table(ctx, "foo", "bar")
	require.NoError(err)
	require.Equal(mytable, table)

	table, _, err = c.Table(ctx, "foo", "BAR")
	require.NoError(err)
	require.Equal(mytable, table)
}

func TestCatalogUnlockTables(t *testing.T) {
	require := require.New(t)
	db := memory.NewDatabase("db")
	pro := memory.NewDBProvider(db)
	c := NewCatalog(pro, sql.EngineOverrides{})
	ctx := newContext(pro)

	t1 := newLockableTable(memory.NewTable(ctx, db, "t1", sql.PrimaryKeySchema{}, db.GetForeignKeyCollection()))
	t2 := newLockableTable(memory.NewTable(ctx, db, "t2", sql.PrimaryKeySchema{}, db.GetForeignKeyCollection()))
	db.AddTable("t1", t1)
	db.AddTable("t2", t2)

	ctx.SetCurrentDatabase(db.Name())
	c.LockTable(ctx, "t1")
	c.LockTable(ctx, "t2")

	require.NoError(c.UnlockTables(ctx, ctx.ID()))

	require.Equal(1, t1.unlocks)
	require.Equal(1, t2.unlocks)
}

func TestCatalogReturnsUnwrappedDatabaseWithAuthEnabled(t *testing.T) {
	require := require.New(t)

	db1 := memory.NewDatabase("db1")
	db2 := memory.NewDatabase("db2")
	pro := memory.NewDBProvider(db1, db2)
	c := NewCatalog(pro, sql.EngineOverrides{})
	c.MySQLDb.AddRootAccount()

	c.AuthHandler = &testAuthHandler{
		allowedDbs:    map[string]bool{"db1": true},
		allowedTables: map[string]bool{"db1.visible": true},
	}

	ctx := newContext(pro)
	visibleTbl := memory.NewTable(ctx, db1, "visible", sql.PrimaryKeySchema{}, db1.GetForeignKeyCollection())
	hiddenTbl := memory.NewTable(ctx, db1, "hiddentbl", sql.PrimaryKeySchema{}, db1.GetForeignKeyCollection())
	db1.AddTable("visible", visibleTbl)
	db1.AddTable("hiddentbl", hiddenTbl)

	// Authorized database is returned directly without any wrapper.
	gotDb, err := c.Database(ctx, "db1")
	require.NoError(err)
	require.Same(db1, gotDb)

	// Unauthorized database is rejected.
	_, err = c.Database(ctx, "db2")
	require.True(sql.ErrDatabaseAccessDeniedForUser.Is(err))
	require.False(c.HasDatabase(ctx, "db2"))
	require.True(c.HasDatabase(ctx, "db1"))

	// AllDatabases returns only authorized databases, unwrapped.
	allDbs := c.AllDatabases(ctx)
	require.Len(allDbs, 2)
	require.Equal("information_schema", allDbs[0].Name())
	require.Same(db1, allDbs[1])

	// Authorized table succeeds; unauthorized table fails.
	gotTbl, gotTblDb, err := c.Table(ctx, "db1", "visible")
	require.NoError(err)
	require.Equal("visible", gotTbl.Name())
	require.Same(db1, gotTblDb)

	_, _, err = c.Table(ctx, "db1", "hiddentbl")
	require.True(sql.ErrTableAccessDeniedForUser.Is(err))

	// Similar table suggestion does not leak unauthorized tables.
	c.AuthHandler = &testAuthHandler{
		allowedDbs:    map[string]bool{"db1": true},
		allowedTables: map[string]bool{"db1.visible": true, "db1.hiddentb": true},
	}
	_, _, err = c.Table(ctx, "db1", "hiddentb")
	require.EqualError(err, "table not found: hiddentb")
}

type testAuthHandler struct {
	sql.NoopAuthorizationHandler
	allowedDbs    map[string]bool
	allowedTables map[string]bool
}

func (h *testAuthHandler) CheckDatabase(ctx *sql.Context, state sql.AuthorizationQueryState, dbName string) error {
	if !h.allowedDbs[dbName] {
		return sql.ErrDatabaseAccessDeniedForUser.New("tester", dbName)
	}
	return nil
}

func (h *testAuthHandler) CheckTable(ctx *sql.Context, state sql.AuthorizationQueryState, dbName string, schemaName string, tableName string) error {
	if !h.allowedTables[dbName+"."+tableName] {
		return sql.ErrTableAccessDeniedForUser.New("tester", tableName)
	}
	return nil
}

type lockableTable struct {
	sql.Table
	unlocks int
}

func (l *lockableTable) IgnoreSessionData() bool {
	return true
}

func (l *lockableTable) UnderlyingTable() *memory.Table {
	return nil
}

func newLockableTable(t sql.Table) *lockableTable {
	return &lockableTable{Table: t}
}

var _ sql.Lockable = (*lockableTable)(nil)

func (l *lockableTable) Lock(ctx *sql.Context, write bool) error {
	return nil
}

func (l *lockableTable) Unlock(ctx *sql.Context, id uint32) error {
	l.unlocks++
	return nil
}
