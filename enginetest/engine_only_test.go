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

package enginetest_test

import (
	"context"
	sql2 "database/sql"
	"fmt"
	"io"
	"runtime"
	"slices"
	"strings"
	"testing"
	"time"

	"github.com/dolthub/vitess/go/sqltypes"
	"github.com/dolthub/vitess/go/vt/sqlparser"
	"github.com/pmezard/go-difflib/difflib"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
	"gopkg.in/src-d/go-errors.v1"

	sqle "github.com/dolthub/go-mysql-server"
	"github.com/dolthub/go-mysql-server/enginetest"
	"github.com/dolthub/go-mysql-server/enginetest/queries"
	"github.com/dolthub/go-mysql-server/enginetest/setup"
	"github.com/dolthub/go-mysql-server/memory"
	"github.com/dolthub/go-mysql-server/server"
	"github.com/dolthub/go-mysql-server/sql"
	"github.com/dolthub/go-mysql-server/sql/analyzer"
	"github.com/dolthub/go-mysql-server/sql/expression"
	"github.com/dolthub/go-mysql-server/sql/expression/function"
	"github.com/dolthub/go-mysql-server/sql/plan"
	"github.com/dolthub/go-mysql-server/sql/planbuilder"
	"github.com/dolthub/go-mysql-server/sql/rowexec"
	"github.com/dolthub/go-mysql-server/sql/transform"
	"github.com/dolthub/go-mysql-server/sql/types"
	"github.com/dolthub/go-mysql-server/sql/variables"
)

// This file is for tests of the engine that we are very sure do not rely on a particular database implementation. They
// use the default in-memory implementation harness, but in principle they do not rely on it being correct (beyond
// the ability to create databases and tables without panicking) and don't test the implementation itself. Despite this,
// most test methods dispatch to exported Test functions in the enginetest package, so that integrators can run those
// tests against their own implementations if they choose.
//
// Tests that rely on a correct implementation of the in-memory database (memory package) should go in
// memory_engine_test.go

func TestSessionSelectLimit(t *testing.T) {
	enginetest.TestSessionSelectLimit(t, enginetest.NewDefaultMemoryHarness())
}

func TestVariables(t *testing.T) {
	enginetest.TestVariables(t, enginetest.NewDefaultMemoryHarness())
}

func TestVariableErrors(t *testing.T) {
	enginetest.TestVariableErrors(t, enginetest.NewDefaultMemoryHarness())
}

func TestWarnings(t *testing.T) {
	harness := enginetest.NewDefaultMemoryHarness()
	if harness.IsUsingServer() {
		t.Skip("tracking issue: https://github.com/dolthub/dolt/issues/6921 and the one mentioned inside this issue as well")
	}
	t.Run("sequential", func(t *testing.T) {
		enginetest.TestWarnings(t, harness)
	})

	harness = enginetest.NewMemoryHarness("parallel", testNumPartitions, nil)
	t.Run("parallel", func(t *testing.T) {
		enginetest.TestWarnings(t, harness)
	})
}

func TestClearWarnings(t *testing.T) {
	harness := enginetest.NewDefaultMemoryHarness()
	if harness.IsUsingServer() {
		// TODO: needs more investigation on this test
		t.Skip("tracking issue: https://github.com/dolthub/dolt/issues/6921 and the one mentioned inside this issue as well")
	}
	enginetest.TestClearWarnings(t, harness)
}

func TestUse(t *testing.T) {
	enginetest.TestUse(t, enginetest.NewDefaultMemoryHarness())
}

func TestNoDatabaseSelected(t *testing.T) {
	enginetest.TestNoDatabaseSelected(t, enginetest.NewDefaultMemoryHarness())
}

func TestTracing(t *testing.T) {
	harness := enginetest.NewDefaultMemoryHarness()
	if harness.IsUsingServer() {
		t.Skip("this test depends on Context, which ServerEngine does not depend on or update the current context")
	}
	enginetest.TestTracing(t, harness)
}

func TestCurrentTimestamp(t *testing.T) {
	enginetest.TestCurrentTimestamp(t, enginetest.NewDefaultMemoryHarness())
}

// TODO: it's not currently possible to test this via harness, because the underlying table implementations are added to
// the database, rather than the wrapper tables. We need a better way of inspecting lock state to test this properly.
// Also, currently locks are entirely implementation dependent, so there isn't much to test except that lock and unlock
// are being called.
func TestLocks(t *testing.T) {
	require := require.New(t)

	harness := enginetest.NewDefaultMemoryHarness()
	ctx := enginetest.NewContext(harness)
	db := harness.NewDatabases("db")[0].(*memory.HistoryDatabase)
	t1 := newLockableTable(memory.NewTable(ctx, db.BaseDatabase, "t1", sql.PrimaryKeySchema{}, db.GetForeignKeyCollection()))
	t2 := newLockableTable(memory.NewTable(ctx, db.BaseDatabase, "t2", sql.PrimaryKeySchema{}, db.GetForeignKeyCollection()))
	t3 := memory.NewTable(ctx, db.BaseDatabase, "t3", sql.PrimaryKeySchema{}, db.GetForeignKeyCollection())
	db.AddTable("t1", t1)
	db.AddTable("t2", t2)
	db.AddTable("t3", t3)

	analyzer := analyzer.NewDefault(harness.Provider())
	engine := sqle.New(analyzer, &sqle.Config{EngineVariables: harness.EngineVariables()})

	ctx.SetCurrentDatabase("db")
	_, iter, _, err := engine.Query(ctx, "LOCK TABLES t1 READ, t2 WRITE, t3 READ")
	require.NoError(err)

	_, err = sql.RowIterToRows(ctx, iter)
	require.NoError(err)

	ctx = enginetest.NewContext(harness)
	ctx.SetCurrentDatabase("db")
	_, iter, _, err = engine.Query(ctx, "UNLOCK TABLES")
	require.NoError(err)

	_, err = sql.RowIterToRows(ctx, iter)
	require.NoError(err)

	require.Equal(1, t1.readLocks)
	require.Equal(0, t1.writeLocks)
	require.Equal(1, t1.unlocks)
	require.Equal(0, t2.readLocks)
	require.Equal(1, t2.writeLocks)
	require.Equal(1, t2.unlocks)
}

type lockableTable struct {
	sql.Table
	readLocks  int
	writeLocks int
	unlocks    int
}

func (l *lockableTable) IgnoreSessionData() bool {
	return true
}

func (l *lockableTable) UnderlyingTable() *memory.Table {
	return l.Table.(*memory.Table)
}

func newLockableTable(t sql.Table) *lockableTable {
	return &lockableTable{Table: t}
}

var _ sql.Lockable = (*lockableTable)(nil)

func (l *lockableTable) Lock(ctx *sql.Context, write bool) error {
	if write {
		l.writeLocks++
	} else {
		l.readLocks++
	}
	return nil
}

func (l *lockableTable) Unlock(ctx *sql.Context, id uint32) error {
	l.unlocks++
	return nil
}

type analyzerTestCase struct {
	name          string
	query         string
	planGenerator func(*testing.T, *sql.Context, enginetest.QueryEngine) sql.Node
	err           *errors.Kind
}

func TestShowProcessList(t *testing.T) {
	require := require.New(t)

	addr1 := "127.0.0.1:34567"
	addr2 := "127.0.0.1:34568"
	username := "foo"

	p := sqle.NewProcessListWithVariables(variables.NewEngineVariables())
	p.AddConnection(1, addr1)
	p.AddConnection(2, addr2)
	sess := sql.NewBaseSessionWithClientServer("0.0.0.0:3306", sql.Client{Address: addr1, User: username}, 1)
	p.ConnectionReady(sess)
	ctx := sql.NewContext(context.Background(), sql.WithPid(1), sql.WithSession(sess), sql.WithProcessList(p))

	ctx, err := p.BeginQuery(ctx, "SELECT foo")
	require.NoError(err)

	p.AddTableProgress(ctx.Pid(), "a", 5)
	p.AddTableProgress(ctx.Pid(), "b", 6)

	sess = sql.NewBaseSessionWithClientServer("0.0.0.0:3306", sql.Client{Address: addr2, User: username}, 2)
	p.ConnectionReady(sess)
	ctx = sql.NewContext(context.Background(), sql.WithPid(2), sql.WithSession(sess), sql.WithProcessList(p))
	ctx, err = p.BeginQuery(ctx, "SELECT bar")
	require.NoError(err)

	p.AddTableProgress(ctx.Pid(), "foo", 2)

	p.UpdateTableProgress(1, "a", 3)
	p.UpdateTableProgress(1, "a", 1)
	p.UpdatePartitionProgress(1, "a", "a-1", 7)
	p.UpdatePartitionProgress(1, "a", "a-2", 9)
	p.UpdateTableProgress(1, "b", 2)
	p.UpdateTableProgress(2, "foo", 1)

	n := plan.NewShowProcessList(true)

	iter, err := rowexec.NewBuilder(nil, sql.EngineOverrides{}).Build(ctx, n, nil)
	require.NoError(err)
	rows, err := sql.RowIterToRows(ctx, iter)
	require.NoError(err)

	expected := []sql.Row{
		{int64(1), username, addr1, nil, "Query", int64(0),
			`
a (4/5 partitions)
 ├─ a-1 (7/? rows)
 └─ a-2 (9/? rows)

b (2/6 partitions)
`, "SELECT foo"},
		{int64(2), username, addr2, nil, "Query", int64(0), "\nfoo (1/2 partitions)\n", "SELECT bar"},
	}

	require.ElementsMatch(expected, rows)
}

func TestConcurrentProcessList(t *testing.T) {
	enginetest.TestConcurrentProcessList(t, enginetest.NewDefaultMemoryHarness())
}

func getRuleFrom(rules []analyzer.Rule, id analyzer.RuleId) *analyzer.Rule {
	for _, rule := range rules {
		if rule.Id == id {
			return &rule
		}
	}

	return nil
}

// wrapper around sql.Table to make it not indexable
type nonIndexableTable struct {
	*memory.Table
}

var _ memory.MemTable = (*nonIndexableTable)(nil)

func (t *nonIndexableTable) IgnoreSessionData() bool {
	return true
}

func TestLockTables(t *testing.T) {
	require := require.New(t)
	db := memory.NewDatabase("db")
	ctx := sql.NewEmptyContext()

	t1 := newLockableTable(memory.NewTable(ctx, db.BaseDatabase, "foo", sql.PrimaryKeySchema{}, nil))
	t2 := newLockableTable(memory.NewTable(ctx, db.BaseDatabase, "bar", sql.PrimaryKeySchema{}, nil))
	node := plan.NewLockTables([]*plan.TableLock{
		{plan.NewResolvedTable(t1, nil, nil), true},
		{plan.NewResolvedTable(t2, nil, nil), false},
	})
	node.Catalog = analyzer.NewCatalog(sql.NewDatabaseProvider(), sql.EngineOverrides{})

	_, err := rowexec.NewBuilder(nil, sql.EngineOverrides{}).Build(sql.NewEmptyContext(), node, nil)

	require.NoError(err)

	require.Equal(1, t1.writeLocks)
	require.Equal(0, t1.readLocks)
	require.Equal(1, t2.readLocks)
	require.Equal(0, t2.writeLocks)
}

func TestUnlockTables(t *testing.T) {
	require := require.New(t)
	db := memory.NewDatabase("db")
	ctx := sql.NewEmptyContext()

	t1 := newLockableTable(memory.NewTable(ctx, db.BaseDatabase, "foo", sql.PrimaryKeySchema{}, db.GetForeignKeyCollection()))
	t2 := newLockableTable(memory.NewTable(ctx, db.BaseDatabase, "bar", sql.PrimaryKeySchema{}, db.GetForeignKeyCollection()))
	t3 := newLockableTable(memory.NewTable(ctx, db.BaseDatabase, "baz", sql.PrimaryKeySchema{}, db.GetForeignKeyCollection()))
	db.AddTable("foo", t1)
	db.AddTable("bar", t2)
	db.AddTable("baz", t3)

	catalog := analyzer.NewCatalog(sql.NewDatabaseProvider(db), sql.EngineOverrides{})

	ctx.SetCurrentDatabase("db")
	catalog.LockTable(ctx, "foo")
	catalog.LockTable(ctx, "bar")

	err := catalog.UnlockTables(ctx, ctx.ID())
	require.NoError(err)

	require.Equal(1, t1.unlocks)
	require.Equal(1, t2.unlocks)
	require.Equal(0, t3.unlocks)
}

var _ sql.PartitionCounter = (*nonIndexableTable)(nil)

func (t *nonIndexableTable) PartitionCount(ctx *sql.Context) (int64, error) {
	return t.Table.PartitionCount(ctx)
}

var analyzerTestCases = []analyzerTestCase{
	{
		name:  "show tables as of",
		query: "SHOW TABLES AS OF 'abc123'",
		planGenerator: func(t *testing.T, ctx *sql.Context, engine enginetest.QueryEngine) sql.Node {
			db, err := engine.EngineAnalyzer().Catalog.Database(ctx, "mydb")
			require.NoError(t, err)
			return plan.NewShowTables(db, false, expression.NewLiteral("abc123", types.LongText))
		},
	},
	{
		name:  "show tables as of, from",
		query: "SHOW TABLES FROM foo AS OF 'abc123'",
		planGenerator: func(t *testing.T, ctx *sql.Context, engine enginetest.QueryEngine) sql.Node {
			db, err := engine.EngineAnalyzer().Catalog.Database(ctx, "foo")
			require.NoError(t, err)
			return plan.NewShowTables(db, false, expression.NewLiteral("abc123", types.LongText))
		},
	},
	{
		name:  "show tables as of, function call",
		query: "SHOW TABLES FROM foo AS OF GREATEST('abc123', 'cde456')",
		planGenerator: func(t *testing.T, ctx *sql.Context, engine enginetest.QueryEngine) sql.Node {
			db, err := engine.EngineAnalyzer().Catalog.Database(ctx, "foo")
			require.NoError(t, err)
			greatest, err := function.NewGreatest(
				ctx,
				expression.NewLiteral("abc123", types.LongText),
				expression.NewLiteral("cde456", types.LongText),
			)
			require.NoError(t, err)
			return plan.NewShowTables(db, false, greatest)
		},
	},
	{
		name:  "show tables as of, timestamp",
		query: "SHOW TABLES FROM foo AS OF TIMESTAMP('20200101:120000Z')",
		planGenerator: func(t *testing.T, ctx *sql.Context, engine enginetest.QueryEngine) sql.Node {
			db, err := engine.EngineAnalyzer().Catalog.Database(ctx, "foo")
			require.NoError(t, err)
			datetime, err := function.NewDatetime(
				ctx,
				expression.NewLiteral("20200101:120000Z", types.LongText),
			)
			require.NoError(t, err)
			return plan.NewShowTables(db, false, datetime)
		},
	},
	{
		name:  "show tables as of, naked literal",
		query: "SHOW TABLES AS OF abc123",
		planGenerator: func(t *testing.T, ctx *sql.Context, engine enginetest.QueryEngine) sql.Node {
			db, err := engine.EngineAnalyzer().Catalog.Database(ctx, "mydb")
			require.NoError(t, err)
			return plan.NewShowTables(db, false, expression.NewLiteral("abc123", types.LongText))
		},
	},
}

// Grab bag tests for testing analysis of various nodes that are difficult to verify through other means
func TestAnalyzer_Exp(t *testing.T) {
	harness := enginetest.NewDefaultMemoryHarness()
	harness.Setup(setup.MydbData, setup.FooData)
	for _, tt := range analyzerTestCases {
		t.Run(tt.name, func(t *testing.T) {
			e, err := harness.NewEngine(t)
			require.NoError(t, err)

			ctx := enginetest.NewContext(harness)
			b := planbuilder.New(ctx, e.EngineAnalyzer().Catalog, e.EngineEventScheduler())
			parsed, _, _, _, err := b.Parse(tt.query, nil, false)
			require.NoError(t, err)

			analyzed, err := e.EngineAnalyzer().Analyze(ctx, parsed, nil, nil)
			if tt.err != nil {
				require.Error(t, err)
				assert.True(t, tt.err.Is(err))
			} else {
				assertNodesEqualWithDiff(t, tt.planGenerator(t, ctx, e), analyzed)
			}
		})
	}
}

func assertNodesEqualWithDiff(t *testing.T, expected, actual sql.Node) {
	if !assert.Equal(t, expected, actual) {
		ctx := sql.NewEmptyContext()
		expectedStr := sql.DebugString(ctx, expected)
		actualStr := sql.DebugString(ctx, actual)
		diff, err := difflib.GetUnifiedDiffString(difflib.UnifiedDiff{
			A:        difflib.SplitLines(expectedStr),
			B:        difflib.SplitLines(actualStr),
			FromFile: "expected",
			FromDate: "",
			ToFile:   "actual",
			ToDate:   "",
			Context:  1,
		})
		require.NoError(t, err)

		if len(diff) > 0 {
			fmt.Println(diff)
		}
	}
}

func TestRecursiveViewDefinition(t *testing.T) {
	enginetest.TestRecursiveViewDefinition(t, enginetest.NewDefaultMemoryHarness())
}

func TestShowCharset(t *testing.T) {
	iterForAllImplemented := func(t *testing.T) []sql.Row {
		var rows []sql.Row
		iter := sql.NewCharacterSetsIterator()
		for charset, ok := iter.Next(); ok; charset, ok = iter.Next() {
			if charset.Encoder != nil {
				rows = append(rows, sql.Row{
					charset.Name,
					charset.Description,
					charset.DefaultCollation.String(),
					uint64(charset.MaxLength),
				})
			}
		}
		return rows
	}

	tests := []struct {
		Query  string
		RowGen func(t *testing.T) []sql.Row
	}{
		{
			Query:  "SHOW CHARACTER SET;",
			RowGen: iterForAllImplemented,
		},
		{
			Query:  "SHOW CHARSET;",
			RowGen: iterForAllImplemented,
		},
		{
			Query: "SHOW CHARSET LIKE 'utf8%'",
			RowGen: func(t *testing.T) []sql.Row {
				var rows []sql.Row
				iter := sql.NewCharacterSetsIterator()
				for charset, ok := iter.Next(); ok; charset, ok = iter.Next() {
					if charset.Encoder != nil && strings.HasPrefix(charset.Name, "utf8") {
						rows = append(rows, sql.Row{
							charset.Name,
							charset.Description,
							charset.DefaultCollation.String(),
							uint64(charset.MaxLength),
						})
					}
				}
				return rows
			},
		},
		{
			Query: "SHOW CHARSET WHERE Charset='binary'",
			RowGen: func(t *testing.T) []sql.Row {
				var rows []sql.Row
				iter := sql.NewCharacterSetsIterator()
				for charset, ok := iter.Next(); ok; charset, ok = iter.Next() {
					if charset.Encoder != nil && charset.Name == "binary" {
						rows = append(rows, sql.Row{
							charset.Name,
							charset.Description,
							charset.DefaultCollation.String(),
							uint64(charset.MaxLength),
						})
					}
				}
				return rows
			},
		},
		{
			Query: `SHOW CHARSET WHERE Charset = 'foo'`,
			RowGen: func(t *testing.T) []sql.Row {
				var rows []sql.Row
				iter := sql.NewCharacterSetsIterator()
				for charset, ok := iter.Next(); ok; charset, ok = iter.Next() {
					if charset.Encoder != nil && charset.Name == "foo" {
						rows = append(rows, sql.Row{
							charset.Name,
							charset.Description,
							charset.DefaultCollation.String(),
							uint64(charset.MaxLength),
						})
					}
				}
				return rows
			},
		},
	}

	harness := enginetest.NewMemoryHarness("", 1, nil)
	e := enginetest.MustNewEngine(t, harness)
	defer e.Close()
	for _, test := range tests {
		enginetest.TestQuery(t, harness, e, queries.QueryTest{
			Query:    test.Query,
			Expected: test.RowGen(t),
		})
	}
}

func TestEngineJoinOps(t *testing.T) {
	enginetest.TestJoinOps(t, enginetest.NewDefaultMemoryHarness(), enginetest.EngineOnlyJoinOpTests)
}

func TestTableFunctions(t *testing.T) {
	harness := enginetest.NewDefaultMemoryHarness()
	harness.Setup(setup.MydbData)

	databaseProvider := harness.NewDatabaseProvider()
	testDatabaseProvider := enginetest.NewTestProvider(
		&databaseProvider,
		SimpleTableFunction{},
		memory.IntSequenceTable{},
		memory.LookupSequenceTable{},
		memory.PointLookupTable{},
		memory.RequiredLookupTable{},
		memory.TableFunc{},
		memory.ExponentialDistTable{},
		memory.NormalDistTable{})

	engine := enginetest.NewEngineWithProviderAndVariables(t, harness, testDatabaseProvider, harness.EngineVariables())
	harness = harness.WithProvider(engine.Analyzer.Catalog.DbProvider)

	engine.EngineAnalyzer().ExecBuilder = rowexec.NewBuilder(nil, sql.EngineOverrides{})
	engine.EngineAnalyzer().ExecBuilder.Runner = engine

	engine, err := enginetest.RunSetupScripts(harness.NewContext(), engine, setup.MydbData, true)
	require.NoError(t, err)
	_ = harness.NewSession()

	for _, test := range queries.TableFunctionScriptTests {
		enginetest.TestScriptWithEngine(t, engine, harness, test)
	}

	projectionTests := []struct {
		name     string
		query    string
		wantRows []sql.Row
		wantCols []string
	}{
		{
			name:     "select list",
			query:    "SELECT two FROM simple_table_function()",
			wantRows: []sql.Row{{123}},
			wantCols: []string{"two"},
		},
		{
			name:     "table alias",
			query:    "SELECT f.two FROM simple_table_function() AS f",
			wantRows: []sql.Row{{123}},
			wantCols: []string{"two"},
		},
		{
			name:     "where",
			query:    "SELECT 1 FROM simple_table_function() WHERE two = 123",
			wantRows: []sql.Row{{1}},
			wantCols: []string{"two"},
		},
		{
			name:     "order by",
			query:    "SELECT 1 FROM simple_table_function() ORDER BY two",
			wantRows: []sql.Row{{1}},
			wantCols: []string{"two"},
		},
		{
			name:     "join condition",
			query:    "SELECT t.i FROM table_func('i', 123) AS t JOIN simple_table_function() AS f ON t.i = f.two",
			wantRows: []sql.Row{{123}},
			wantCols: []string{"two"},
		},
		{
			name:     "count star",
			query:    "SELECT COUNT(*) FROM simple_table_function()",
			wantRows: []sql.Row{{1}},
			wantCols: []string{},
		},
		{
			name:     "select star",
			query:    "SELECT * FROM simple_table_function()",
			wantRows: []sql.Row{{"foo", 123}},
			wantCols: []string{"one", "two"},
		},
	}
	for _, tt := range projectionTests {
		t.Run("projection from "+tt.name, func(t *testing.T) {
			ctx := enginetest.NewContext(harness)
			enginetest.TestQueryWithContext(t, ctx, engine, harness, tt.query, tt.wantRows, nil, nil, nil)

			node, err := engine.AnalyzeQuery(ctx, tt.query)
			require.NoError(t, err)
			gotCols := []string{}
			transform.Inspect(node, func(n sql.Node) bool {
				if f, ok := n.(SimpleTableFunction); ok {
					for _, col := range f.Schema(ctx) {
						gotCols = append(gotCols, col.Name)
					}
				}
				return true
			})
			require.Equal(t, tt.wantCols, gotCols)
		})
	}

	t.Run("projection from column list", func(t *testing.T) {
		query := "SELECT f.y FROM simple_table_function() AS f"
		stmt, err := sqlparser.Parse(query)
		require.NoError(t, err)
		// Only integrators with their own parser can produce a column list here.
		tableFunc := stmt.(*sqlparser.Select).From[0].(*sqlparser.TableFuncExpr)
		tableFunc.Columns = sqlparser.Columns{sqlparser.NewColIdent("x"), sqlparser.NewColIdent("y")}

		ctx := enginetest.NewContext(harness)
		node, err := engine.PrepareParsedQuery(ctx, query, query, stmt)
		require.NoError(t, err)
		node, err = engine.Analyzer.Analyze(ctx, node, nil, nil)
		require.NoError(t, err)
		transform.Inspect(node, func(n sql.Node) bool {
			if alias, ok := n.(*plan.TableAlias); ok {
				require.Len(t, alias.Schema(ctx), 1)
				require.Equal(t, "y", alias.Schema(ctx)[0].Name)
				require.Equal(t, "two", alias.Child.Schema(ctx)[0].Name)
			}
			return true
		})
	})
}

func TestExternalProcedures(t *testing.T) {
	harness := enginetest.NewDefaultMemoryHarness()
	harness.Setup(setup.MydbData)
	for _, script := range queries.ExternalProcedureTests {
		func() {
			e, err := harness.NewEngine(t)
			require.NoError(t, err)
			defer func() {
				_ = e.Close()
			}()
			enginetest.TestScriptWithEngine(t, e, harness, script)
		}()
	}
}

// TestExternalProcedureWithUnresolvableCurrentDatabase calls an external stored procedure while the current database
// can't be resolved. An integrator's procedure might be what repairs that.
func TestExternalProcedureWithUnresolvableCurrentDatabase(t *testing.T) {
	harness := enginetest.NewDefaultMemoryHarness()
	if harness.IsUsingServer() {
		t.Skip("sets an unresolvable current database directly on the sql.Context, which can't be done over the wire")
	}
	harness.Setup(setup.MydbData)
	e, err := harness.NewEngine(t)
	require.NoError(t, err)
	defer e.Close()

	ctx := enginetest.NewContext(harness)
	ctx.SetCurrentDatabase("missing")
	query := func(q string) ([]sql.Row, error) {
		_, iter, _, err := e.Query(ctx, q)
		if err != nil {
			return nil, err
		}
		return sql.RowIterToRows(ctx, iter)
	}

	_, err = query("SET @outparam = 5")
	require.NoError(t, err)
	_, err = query("CALL memory_inout_add(@outparam, 11)")
	require.NoError(t, err)
	rows, err := query("SELECT @outparam")
	require.NoError(t, err)
	require.Equal(t, []sql.Row{{int64(16)}}, rows)

	// A procedure that isn't external belongs to the current database
	_, err = query("CALL not_external()")
	require.True(t, sql.ErrDatabaseNotFound.Is(err), "unexpected error: %v", err)
}

func TestCallAsOf(t *testing.T) {
	harness := enginetest.NewDefaultMemoryHarness()
	enginetest.CreateVersionedTestData(t, harness)
	for _, script := range queries.CallAsofScripts {
		func() {
			e, err := harness.NewEngine(t)
			require.NoError(t, err)
			defer func() {
				_ = e.Close()
			}()
			enginetest.TestScriptWithEngine(t, e, harness, script)
		}()
	}
}

func TestTriggerViewWarning(t *testing.T) {
	// Old versions of Dolt could create view triggers.
	// Check that users in this state can still write to
	// regular table.
	harness := enginetest.NewDefaultMemoryHarness()
	harness.Setup(setup.MydbData, setup.MytableData)
	e, err := harness.NewEngine(t)
	assert.NoError(t, err)

	prov := e.EngineAnalyzer().Catalog.DbProvider.(*memory.DbProvider)
	db, err := prov.Database(nil, "mydb")
	assert.NoError(t, err)

	baseDb := db.(*memory.HistoryDatabase).BaseDatabase
	err = baseDb.CreateTrigger(nil, sql.TriggerDefinition{
		Name: "view_trig",
		// TODO: this trigger statement still wouldn't parse correctly in MySQL if it was created on a table. Update to
		// a trigger that would otherwise be valid.
		CreateStatement: "CREATE TRIGGER view_trig BEFORE INSERT ON myview FOR EACH ROW SET i=i+2",
	})
	assert.NoError(t, err)

	ctx := harness.NewContext()
	ctx.SetCurrentDatabase("mydb")
	enginetest.CreateNewConnectionForServerEngine(ctx, e)

	// A statement builds only the triggers of the tables it writes, so writing another table doesn't load the view's
	// trigger and doesn't warn about it.
	enginetest.TestQueryWithContext(t, ctx, e, harness, "insert into mytable values (4, 'fourth row')", []sql.Row{{types.NewOkResult(1)}}, nil, nil, nil)
	enginetest.TestQueryWithContext(t, ctx, e, harness, "SHOW WARNINGS", []sql.Row{}, nil, nil, nil)
	// TODO: this is not correct. MySQL allows inserting into views. https://github.com/dolthub/dolt/issues/10292
	enginetest.AssertErrWithCtx(t, e, harness, ctx, "insert into myview values (5, 'fifth row')", nil, nil, "expected insert destination to be resolved or unresolved table")
}

func TestCollationCoercion(t *testing.T) {
	harness := enginetest.NewDefaultMemoryHarness()
	if harness.IsUsingServer() {
		t.Skip("TODO: need further investigation")
	}
	harness.Setup(setup.MydbData)
	engine, err := harness.NewEngine(t)
	require.NoError(t, err)
	defer engine.Close()

	ctx := harness.NewContext()
	ctx.SetCurrentDatabase("mydb")

	for _, statement := range queries.CollationCoercionSetup {
		enginetest.RunQueryWithContext(t, engine, harness, ctx, statement)
	}

	for _, test := range queries.CollationCoercionTests {
		coercibilityQuery := fmt.Sprintf(`SELECT COERCIBILITY(%s) FROM temp_tbl LIMIT 1;`, test.Parameters)
		collationQuery := fmt.Sprintf(`SELECT COLLATION(%s) FROM temp_tbl LIMIT 1;`, test.Parameters)
		for i, query := range []string{coercibilityQuery, collationQuery} {
			t.Run(query, func(t *testing.T) {
				_, iter, _, err := engine.Query(ctx, query)
				if test.Error {
					if err == nil {
						_, err := sql.RowIterToRows(ctx, iter)
						require.Error(t, err)
					} else {
						require.Error(t, err)
					}
				} else {
					require.NoError(t, err)
					rows, err := sql.RowIterToRows(ctx, iter)
					require.NoError(t, err)
					require.Equal(t, 1, len(rows))
					require.Equal(t, 1, len(rows[0]))
					if i == 0 {
						num, _, err := types.Int64.Convert(ctx, rows[0][0])
						require.NoError(t, err)
						require.Equal(t, test.Coercibility, num.(int64))
					} else {
						str, _, err := types.LongText.Convert(ctx, rows[0][0])
						require.NoError(t, err)
						require.Equal(t, test.Collation.Name(), str.(string))
					}
				}
			})
		}
	}
}

func TestRegex(t *testing.T) {
	harness := enginetest.NewDefaultMemoryHarness()
	regexSetup := []setup.SetupScript{
		{
			"CREATE TABLE tests(pk int primary key, str text, pattern text, flags text);",
			"INSERT INTO tests VALUES (1, 'testing', 'TESTING', 'ci');",
		},
	}
	setupsScripts := append(setup.SimpleSetup, regexSetup)
	harness.Setup(setupsScripts...)
	engine, err := harness.NewEngine(t)
	require.NoError(t, err)
	defer engine.Close()

	ctx := enginetest.NewContext(harness)
	for _, tt := range queries.RegexTests {
		t.Run(tt.Query, func(t *testing.T) {
			if harness.SkipQueryTest(tt.Query) {
				t.Skipf("Skipping query plan for %s", tt.Query)
			}
			if tt.ExpectedErr == nil {
				enginetest.TestQueryWithContext(t, ctx, engine, harness, tt.Query, tt.Expected, nil, nil, nil)
			} else {
				newCtx := ctx.WithQuery(tt.Query)
				_, iter, _, err := engine.Query(newCtx, tt.Query)
				if err == nil {
					_, err = sql.RowIterToRows(newCtx, iter)
					require.Error(t, err)
				}
			}
		})
	}
	// For some reason, not all GitHub actions will find this in the queries package, so it's added here directly
	for _, test := range []queries.ScriptTest{
		{
			Name: "REGEXP case sensitivity",
			SetUpScript: []string{
				"CREATE TABLE test1 (v1 TEXT);",
				"CREATE TABLE test2 (v1 TEXT COLLATE utf8mb4_0900_bin);",
				"CREATE TABLE test3 (v1 TEXT COLLATE utf8mb4_0900_ai_ci);",
				"CREATE TABLE test4 (v1 TEXT) COLLATE utf8mb4_0900_ai_ci;",
				"INSERT INTO test1 VALUES ('abcDEF'), ('abcdef');",
				"INSERT INTO test2 VALUES ('abcDEF'), ('abcdef');",
				"INSERT INTO test3 VALUES ('abcDEF'), ('abcdef');",
				"INSERT INTO test4 VALUES ('abcDEF'), ('abcdef');",
			},
			Assertions: []queries.ScriptTestAssertion{
				{
					Query: "SELECT * FROM test1 WHERE v1 REGEXP 'def' ORDER BY v1;",
					Expected: []sql.Row{
						{"abcdef"},
					},
				},
				{
					Query: "SELECT * FROM test2 WHERE v1 REGEXP 'def' ORDER BY v1;",
					Expected: []sql.Row{
						{"abcdef"},
					},
				},
				{
					Query: "SELECT * FROM test3 WHERE v1 REGEXP 'def' ORDER BY v1;",
					Expected: []sql.Row{
						{"abcDEF"}, {"abcdef"},
					},
				},
				{
					Query: "SELECT * FROM test4 WHERE v1 REGEXP 'def' ORDER BY v1;",
					Expected: []sql.Row{
						{"abcDEF"}, {"abcdef"},
					},
				},
			},
		},
		{
			Name: "REGEXP caching behavior",
			SetUpScript: []string{
				"CREATE TABLE test (v1 TEXT, v2 INT, v3 INT);",
				"INSERT INTO test VALUES ('abc', 1, 2), ('[d-i]+', 2, 3), ('ghi', 3, 4);",
			},
			Assertions: []queries.ScriptTestAssertion{
				{
					Query:    "SELECT REGEXP_LIKE('abc def ghi', 'abc') FROM test;",
					Expected: []sql.Row{{1}, {1}, {1}},
				},
				{
					Query:    "SELECT REGEXP_LIKE('abc def ghi', v1) FROM test;",
					Expected: []sql.Row{{1}, {1}, {1}},
				},
				{
					Query:    "SELECT REGEXP_INSTR('abc def ghi', '[a-z]+', 1, 2) FROM test;",
					Expected: []sql.Row{{5}, {5}, {5}},
				},
				{
					Query:    "SELECT REGEXP_INSTR('abc def ghi', v1, 1, 1) FROM test;",
					Expected: []sql.Row{{1}, {5}, {9}},
				},
				{
					Query:    "SELECT REGEXP_INSTR('abc def ghi', '[a-z]+', v2, v3) FROM test;",
					Expected: []sql.Row{{5}, {9}, {0}},
				},
				{
					Query:    "SELECT REGEXP_SUBSTR('abc def ghi', '[a-z]+', 1, 2) FROM test;",
					Expected: []sql.Row{{"def"}, {"def"}, {"def"}},
				},
				{
					Query:    "SELECT REGEXP_SUBSTR('abc def ghi', v1, 1, 1) FROM test;",
					Expected: []sql.Row{{"abc"}, {"def"}, {"ghi"}},
				},
				{
					Query:    "SELECT REGEXP_SUBSTR('abc def ghi', '[a-z]+', v2, v3) FROM test;",
					Expected: []sql.Row{{"def"}, {"ghi"}, {nil}},
				},
			},
		},
	} {
		enginetest.TestScript(t, harness, test)
	}
	for _, test := range queries.RegexScriptTests {
		enginetest.TestScript(t, harness, test)
	}
	// We force garbage collection twice as we have two levels of finalizers on our regex objects, and we want to make
	// sure that neither of them panic.
	runtime.GC()
	runtime.GC()
}

var _ sql.ProjectedTableFunction = (*SimpleTableFunction)(nil)
var _ sql.CollationCoercible = (*SimpleTableFunction)(nil)
var _ sql.ExecSourceRel = (*SimpleTableFunction)(nil)

// SimpleTableFunction an extremely simple implementation of TableFunction for testing.
// When evaluated, returns a single row: {"foo", 123}
type SimpleTableFunction struct {
	returnedResults bool
	id              sql.TableId
	cols            sql.ColSet
	// projections is nil until WithProjections is called.
	projections []string
}

func (s SimpleTableFunction) WithId(id sql.TableId) plan.TableIdNode {
	s.id = id
	return s
}

func (s SimpleTableFunction) Id() sql.TableId {
	return s.id
}

func (s SimpleTableFunction) WithColumns(set sql.ColSet) plan.TableIdNode {
	s.cols = set
	return s
}

func (s SimpleTableFunction) Columns() sql.ColSet {
	return s.cols
}

func (s SimpleTableFunction) NewInstance(_ *sql.Context, _ sql.Database, _ []sql.Expression) (sql.Node, error) {
	return SimpleTableFunction{}, nil
}

// WithProjections implements [sql.ProjectedTableFunction].
func (s SimpleTableFunction) WithProjections(_ *sql.Context, colNames []string) (sql.TableFunction, error) {
	s.projections = colNames
	return s, nil
}

func (s SimpleTableFunction) RowIter(ctx *sql.Context, r sql.Row) (sql.RowIter, error) {
	if s.returnedResults == true {
		return nil, io.EOF
	}
	s.returnedResults = true
	return &SimpleTableFunctionRowIter{sch: s.Schema(ctx)}, nil
}

func (s SimpleTableFunction) IsReadOnly() bool {
	return true
}

func (s SimpleTableFunction) Resolved() bool {
	return true
}

func (s SimpleTableFunction) String() string {
	return "SimpleTableFunction"
}

func (s SimpleTableFunction) Schema(ctx *sql.Context) sql.Schema {
	schema := []*sql.Column{
		&sql.Column{
			Name: "one",
			Type: types.TinyText,
		},
		&sql.Column{
			Name: "two",
			Type: types.Int64,
		},
	}
	if s.projections == nil {
		return schema
	}

	return slices.DeleteFunc(schema, func(col *sql.Column) bool {
		return !slices.Contains(s.projections, col.Name)
	})
}

func (s SimpleTableFunction) Children() []sql.Node {
	return []sql.Node{}
}

func (s SimpleTableFunction) WithChildren(ctx *sql.Context, children ...sql.Node) (sql.Node, error) {
	return s, nil
}

// CollationCoercibility implements the interface sql.CollationCoercible.
func (SimpleTableFunction) CollationCoercibility(ctx *sql.Context) (collation sql.CollationID, coercibility byte) {
	return sql.Collation_binary, 7
}

func (s SimpleTableFunction) Expressions() []sql.Expression {
	return []sql.Expression{}
}

func (s SimpleTableFunction) WithExpressions(ctx *sql.Context, exprs ...sql.Expression) (sql.Node, error) {
	return s, nil
}

func (s SimpleTableFunction) Database() sql.Database {
	return nil
}

func (s SimpleTableFunction) WithDatabase(_ sql.Database) (sql.Node, error) {
	return s, nil
}

func (s SimpleTableFunction) Name() string {
	return "simple_table_function"
}

func (s SimpleTableFunction) Description() string {
	return "SimpleTableFunction"
}

var _ sql.RowIter = (*SimpleTableFunctionRowIter)(nil)

type SimpleTableFunctionRowIter struct {
	sch             sql.Schema
	returnedResults bool
}

func (itr *SimpleTableFunctionRowIter) Next(_ *sql.Context) (sql.Row, error) {
	if itr.returnedResults {
		return nil, io.EOF
	}

	itr.returnedResults = true
	row := make(sql.Row, len(itr.sch))
	for i, col := range itr.sch {
		row[i] = map[string]any{"one": "foo", "two": 123}[col.Name]
	}
	return row, nil
}

func (itr *SimpleTableFunctionRowIter) Close(_ *sql.Context) error {
	return nil
}

func TestTimestampBindingsCanBeConverted(t *testing.T) {
	db, close := newDatabase()
	defer close()

	_, err := db.Exec("CREATE TABLE mytable (t TIMESTAMP)")
	require.NoError(t, err)

	// All we are doing in this test is ensuring that writing a timestamp to the
	// database does not throw an error.
	_, err = db.Exec("INSERT INTO mytable (t) VALUES (?)", time.Now())
	require.NoError(t, err)
}

func TestTimestampBindingsCanBeCompared(t *testing.T) {
	db, close := newDatabase()
	defer close()

	_, err := db.Exec("CREATE TABLE mytable (t TIMESTAMP)")
	require.NoError(t, err)

	// We'll insert both of these timestamps and then try and filter them.
	t0 := time.Date(2022, 01, 01, 0, 0, 0, 0, time.UTC)
	t1 := t0.Add(1 * time.Minute)

	_, err = db.Exec("INSERT INTO mytable (t) VALUES (?)", t0)
	require.NoError(t, err)
	_, err = db.Exec("INSERT INTO mytable (t) VALUES (?)", t1)
	require.NoError(t, err)

	var count int
	err = db.QueryRow("SELECT COUNT(1) FROM mytable WHERE t > ?", t0).Scan(&count)
	require.NoError(t, err)
	require.Equal(t, 1, count)
}

type exhaustedMemory struct{}

func (exhaustedMemory) UsedMemory() uint64 { return 2 }
func (exhaustedMemory) MaxMemory() uint64  { return 1 }

func TestCountDistinctMemoryLimit(t *testing.T) {
	db := memory.NewDatabase("mydb")
	pro := memory.NewDBProvider(db)
	e := sqle.NewDefault(pro)
	newCtx := func(opts ...sql.ContextOption) *sql.Context {
		opts = append(opts, sql.WithSession(memory.NewSession(sql.NewBaseSessionWithVariables(e.Variables()), pro)))
		ctx := e.NewContext(context.Background(), opts...)
		ctx.SetCurrentDatabase("mydb")
		return ctx
	}

	for _, q := range []string{"CREATE TABLE t (i int primary key)", "INSERT INTO t VALUES (1), (2), (3)"} {
		ctx := newCtx()
		_, iter, _, err := e.Query(ctx, q)
		require.NoError(t, err)
		_, err = sql.RowIterToRows(ctx, iter)
		require.NoError(t, err)
	}

	ctx := newCtx(sql.WithMemoryManager(sql.NewMemoryManager(exhaustedMemory{})))
	_, iter, _, err := e.Query(ctx, "SELECT COUNT(DISTINCT i) FROM t")
	if err == nil {
		_, err = sql.RowIterToRows(ctx, iter)
	}

	require.True(t, sql.ErrNoMemoryAvailable.Is(err), "unexpected error: %v", err)
	require.Zero(t, ctx.Memory.NumCaches())

	for _, tt := range []struct {
		query    string
		expected []sql.Row
	}{
		{
			query:    "SELECT COUNT(DISTINCT i), COUNT(DISTINCT i, i) FROM t",
			expected: []sql.Row{{int64(3), int64(3)}},
		},
		{
			query:    "SELECT CAST(i % 2 AS SIGNED), COUNT(DISTINCT i) FROM t GROUP BY i % 2 ORDER BY i % 2",
			expected: []sql.Row{{int64(0), int64(1)}, {int64(1), int64(2)}},
		},
	} {
		t.Run(tt.query, func(t *testing.T) {
			ctx := newCtx()
			_, iter, _, err := e.Query(ctx, tt.query)
			require.NoError(t, err)
			rows, err := sql.RowIterToRows(ctx, iter)
			require.NoError(t, err)
			require.Equal(t, tt.expected, rows)
			require.Zero(t, ctx.Memory.NumCaches())
		})
	}
}

// TestTemporalCastPrecision checks the client error metadata and the largest valid precision.
func TestTemporalCastPrecision(t *testing.T) {
	db := memory.NewDatabase("mydb")
	pro := memory.NewDBProvider(db)
	e := sqle.NewDefault(pro)
	ctx := e.NewContext(context.Background(), sql.WithSession(memory.NewSession(sql.NewBaseSessionWithVariables(e.Variables()), pro)))

	for _, query := range []string{
		"SELECT CAST('2020-01-01' AS DATETIME(7))",
		"SELECT CONVERT('2020-01-01', DATETIME(7))",
		"SELECT CAST('10:00:00' AS TIME(7))",
		"SELECT CONVERT('10:00:00', TIME(7))",
	} {
		t.Run(query, func(t *testing.T) {
			_, _, _, err := e.Query(ctx, query)
			require.True(t, sql.ErrTooBigPrecision.Is(err), "unexpected error: %v", err)
			require.EqualError(t, err, "Too big precision 7 specified. Maximum is 6.")
			mysqlErr := sql.CastSQLError(err)
			require.Equal(t, 1426, mysqlErr.Number())
			require.Equal(t, "42000", mysqlErr.SQLState())
		})
	}

	for _, query := range []string{
		"SELECT CAST(CAST('10:00:00.123456' AS TIME(6)) AS CHAR)",
		"SELECT CAST(CONVERT('10:00:00.123456', TIME(6)) AS CHAR)",
	} {
		t.Run(query, func(t *testing.T) {
			_, iter, _, err := e.Query(ctx, query)
			require.NoError(t, err)
			rows, err := sql.RowIterToRows(ctx, iter)
			require.NoError(t, err)
			require.Equal(t, []sql.Row{{"10:00:00.123456"}}, rows)
		})
	}

	for _, query := range []string{
		"SELECT CAST(CAST('2020-01-01 10:00:00.123456' AS DATETIME(6)) AS CHAR)",
		"SELECT CAST(CONVERT('2020-01-01 10:00:00.123456', DATETIME(6)) AS CHAR)",
	} {
		t.Run(query, func(t *testing.T) {
			_, iter, _, err := e.Query(ctx, query)
			require.NoError(t, err)
			rows, err := sql.RowIterToRows(ctx, iter)
			require.NoError(t, err)
			require.Equal(t, []sql.Row{{"2020-01-01 10:00:00.123456"}}, rows)
		})
	}
}

func TestColumnStatisticsWithoutPrivileges(t *testing.T) {
	db := memory.NewDatabase("mydb")
	pro := memory.NewDBProvider(db)
	e := sqle.NewDefault(pro)
	ctx := e.NewContext(context.Background(), sql.WithSession(memory.NewSession(sql.NewBaseSessionWithVariables(e.Variables()), pro)))

	_, iter, _, err := e.Query(ctx, "SELECT * FROM information_schema.column_statistics")
	require.NoError(t, err)
	rows, err := sql.RowIterToRows(ctx, iter)
	require.NoError(t, err)
	require.Empty(t, rows)
}

// TestAlterTableWithBadSchema is a backwards compatibility test that
// ensures tables made with old versions of the engine can be altered.
func TestAlterTableWithBadSchema(t *testing.T) {
	harness := enginetest.NewDefaultMemoryHarness()
	pro := harness.Provider()
	harness.NewDatabases("mydb")
	ctx := harness.NewContext()
	sqlDb, err := pro.Database(ctx, "mydb")
	require.NoError(t, err)
	db := sqlDb.(*memory.HistoryDatabase)

	sch := sql.NewPrimaryKeySchema(sql.Schema{
		{Name: "a", Type: types.MustCreateStringWithDefaults(sqltypes.VarChar, 16383), Source: "mytable"},
		{Name: "b", Type: types.MustCreateStringWithDefaults(sqltypes.VarChar, 16383), Source: "mytable"},
		{Name: "c", Type: types.MustCreateStringWithDefaults(sqltypes.VarChar, 16383), Source: "mytable"},
	})

	harness.NewTableAsOf(db, "mytable", sch, nil)

	engine, err := harness.NewEngine(t)
	require.NoError(t, err)

	tests := []struct {
		name string
		q    string
		err  bool
	}{
		{
			name: "noop modify triggers validation",
			q:    "alter table mytable rename column a to d",
			err:  true,
		},
		{
			name: "partial update with invalid final schema fails",
			q:    "alter table mytable modify column a varchar(100), modify column b varchar(100)",
			err:  true,
		},
		{
			name: "update with valid final schema succeeds",
			q:    "alter table mytable modify column a varchar(100), modify column b varchar(100), modify column c varchar(100)",
			err:  false,
		},
		{
			name: "mixed update add with invalid final schema fails",
			q:    "alter table mytable modify column a varchar(100), modify column b varchar(100), modify column c varchar(100), add column d varchar(max)",
			err:  true,
		},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			ctx := harness.NewContext()
			ctx.SetCurrentDatabase("mydb")
			_, iter, _, err := engine.Query(ctx, tt.q)
			// errors should analyze time, not execution time
			if tt.err {
				require.Error(t, err)
			} else {
				require.NoError(t, err)
				_, err = sql.RowIterToRows(ctx, iter)
				require.NoError(t, err)
			}
		})
	}
}

func newDatabase() (*sql2.DB, func()) {
	// Grab an empty port so that tests do not fail if a specific port is already in use
	port, err := sql.GetEmptyPort()
	if err != nil {
		panic(err)
	}

	harness := enginetest.NewDefaultMemoryHarness()
	pro := harness.Provider()
	harness.NewDatabases("mydb")

	engine := sqle.New(analyzer.NewDefault(pro), &sqle.Config{
		IncludeRootAccount: true,
		EngineVariables:    harness.EngineVariables(),
	})
	cfg := server.Config{
		Protocol: "tcp",
		Address:  fmt.Sprintf("localhost:%d", port),
	}
	srv, err := server.NewServer(cfg, engine, sql.ContextFactoryWithVariables(engine.Variables()), harness.SessionBuilder(), nil)
	if err != nil {
		panic(err)
	}
	go srv.Start()

	db, err := sql2.Open("mysql", fmt.Sprintf("root:@tcp(localhost:%d)/mydb", port))
	if err != nil {
		panic(err)
	}
	return db, func() { srv.Close() }
}

// TestFailedAutocommitWriteOverServerSeesLaterCommits checks, over a real client connection, that a connection whose
// autocommit write failed reads what another connection committed after the failure.
func TestFailedAutocommitWriteOverServerSeesLaterCommits(t *testing.T) {
	for _, test := range []struct {
		name         string
		setup        []string
		failingWrite string
	}{
		{
			name:         "duplicate key insert",
			failingWrite: "INSERT INTO documents VALUES ('doc-a', 'alice-tenant')",
		},
		{
			name:         "multi-row insert failing on its second row",
			failingWrite: "INSERT INTO documents VALUES ('doc-z', 'zed-tenant'), ('doc-a', 'alice-tenant')",
		},
		{
			name:         "duplicate key update",
			setup:        []string{"INSERT INTO documents VALUES ('doc-z', 'zed-tenant')"},
			failingWrite: "UPDATE documents SET id = 'doc-a' WHERE id = 'doc-z'",
		},
	} {
		t.Run(test.name, func(t *testing.T) {
			db, stopServer := newDatabase()
			defer stopServer()
			defer db.Close()
			ctx := context.Background()

			other, err := db.Conn(ctx)
			require.NoError(t, err)
			defer other.Close()
			setup := append([]string{
				"CREATE TABLE documents (id VARCHAR(128) PRIMARY KEY, tenant VARCHAR(128))",
				"INSERT INTO documents VALUES ('doc-a', 'alice-tenant')",
			}, test.setup...)
			for _, query := range setup {
				_, err = other.ExecContext(ctx, query)
				require.NoError(t, err)
			}

			failing, err := db.Conn(ctx)
			require.NoError(t, err)
			defer failing.Close()
			countDocuments := func(conn *sql2.Conn) int {
				var count int
				require.NoError(t, conn.QueryRowContext(ctx, "SELECT COUNT(*) FROM documents").Scan(&count))
				return count
			}
			before := countDocuments(failing)

			_, err = failing.ExecContext(ctx, test.failingWrite)
			require.ErrorContains(t, err, "duplicate primary key")
			_, err = other.ExecContext(ctx, "INSERT INTO documents VALUES ('doc-b', 'bob-tenant')")
			require.NoError(t, err)

			require.Equal(t, before+1, countDocuments(failing))
			require.Equal(t, before+1, countDocuments(failing))
		})
	}
}

func TestClearAutocommitTransactionOnError(t *testing.T) {
	harness := enginetest.NewDefaultMemoryHarness()
	harness.NewDatabases("mydb")
	engine, err := harness.NewEngine(t)
	require.NoError(t, err)

	// The queries are parsed up front so that QueryWithBindings takes its pre-parsed path, which is what a server
	// using the prepared statement protocol does.
	parse := func(t *testing.T, ctx *sql.Context, query string) sqlparser.Statement {
		stmt, _, err := sql.DefaultMySQLParser.ParseOneWithOptions(ctx, query, sql.LoadSqlMode(ctx).ParserOptions())
		require.NoError(t, err)
		return stmt
	}

	for _, query := range []string{
		"select * from doesnotexist",
		"select doesnotexist(1)",
		"insert into doesnotexist values (1)",
	} {
		t.Run(query, func(t *testing.T) {
			ctx := harness.NewContext()
			ctx.SetCurrentDatabase("mydb")
			_, _, _, err := engine.QueryWithBindings(ctx, query, parse(t, ctx, query), nil, nil)
			require.Error(t, err)
			require.Nil(t, ctx.GetTransaction())
		})
	}

	t.Run("explicit transaction is left in place", func(t *testing.T) {
		ctx := harness.NewContext()
		ctx.SetCurrentDatabase("mydb")
		_, iter, _, err := engine.Query(ctx, "start transaction")
		require.NoError(t, err)
		_, err = sql.RowIterToRows(ctx, iter)
		require.NoError(t, err)
		require.NotNil(t, ctx.GetTransaction())

		query := "select * from doesnotexist"
		_, _, _, err = engine.QueryWithBindings(ctx, query, parse(t, ctx, query), nil, nil)
		require.Error(t, err)
		require.NotNil(t, ctx.GetTransaction())
	})
}

func TestInvalidGeneratedExpressions(t *testing.T) {
	for _, script := range queries.InvalidGeneratedExpressionScripts {
		enginetest.TestScript(t, enginetest.NewDefaultMemoryHarness(), script)
	}
}

type closeCountingTable struct {
	name   string
	schema sql.Schema
	rows   []sql.Row
	opened int
	closed int
}

func (ct *closeCountingTable) Name() string                     { return ct.name }
func (ct *closeCountingTable) String() string                   { return ct.name }
func (ct *closeCountingTable) Schema(_ *sql.Context) sql.Schema { return ct.schema }
func (ct *closeCountingTable) Collation() sql.CollationID       { return sql.Collation_Default }

type closeCountingDB struct {
	*memory.Database
	extraTable sql.Table
}

func (db *closeCountingDB) GetTableInsensitive(ctx *sql.Context, tblName string) (sql.Table, bool, error) {
	if strings.EqualFold(tblName, db.extraTable.Name()) {
		return db.extraTable, true, nil
	}

	return db.Database.GetTableInsensitive(ctx, tblName)
}

type singlePartition struct{}

func (singlePartition) Key() []byte { return []byte("0") }

func (ct *closeCountingTable) Partitions(_ *sql.Context) (sql.PartitionIter, error) {
	return sql.PartitionsToPartitionIter(singlePartition{}), nil
}

func (ct *closeCountingTable) PartitionRows(_ *sql.Context, _ sql.Partition) (sql.RowIter, error) {
	ct.opened++
	return &closeCountingIter{
		RowIter: sql.RowsToRowIter(ct.rows...),
		onClose: func() { ct.closed++ },
	}, nil
}

type closeCountingIter struct {
	sql.RowIter
	onClose func()
	done    bool
}

func (ci *closeCountingIter) Close(ctx *sql.Context) error {
	if !ci.done {
		ci.done = true
		ci.onClose()
	}

	return ci.RowIter.Close(ctx)
}

func TestStoredFunctionClosesCursorsOnExit(t *testing.T) {
	tracked := &closeCountingTable{
		name: "cur_tbl",
		schema: sql.Schema{
			{Name: "id", Type: types.Int32, Source: "cur_tbl"},
		},
		rows: []sql.Row{{int32(1)}, {int32(2)}, {int32(3)}},
	}

	memDB := memory.NewDatabase("mydb")
	db := &closeCountingDB{Database: memDB, extraTable: tracked}
	pro := memory.NewDBProvider(db)
	engine := sqle.NewDefault(pro)
	defer engine.Close()

	newCtx := func() *sql.Context {
		sess := memory.NewSession(sql.NewBaseSessionWithVariables(engine.Variables()), pro)
		ctx := sql.NewContext(context.Background(), sql.WithSession(sess))
		ctx.SetCurrentDatabase("mydb")
		return ctx
	}

	exec := func(query string) ([]sql.Row, error) {
		ctx := newCtx()
		_, iter, _, err := engine.Query(ctx, query)
		if err != nil {
			return nil, err
		}

		return sql.RowIterToRows(ctx, iter)
	}

	_, err := exec(`CREATE FUNCTION f_cur_ret() RETURNS INT READS SQL DATA
BEGIN
	DECLARE v INT DEFAULT 0;
	DECLARE c CURSOR FOR SELECT id FROM cur_tbl;
	OPEN c;
	FETCH c INTO v;
	RETURN v;
END`)
	require.NoError(t, err)

	_, err = exec(`CREATE FUNCTION f_cur_err() RETURNS INT READS SQL DATA
BEGIN
	DECLARE v INT DEFAULT 0;
	DECLARE c CURSOR FOR SELECT id FROM cur_tbl;
	OPEN c;
	FETCH c INTO v;
	SIGNAL SQLSTATE '45000' SET MESSAGE_TEXT = 'fail';
	RETURN v;
END`)
	require.NoError(t, err)

	tracked.opened, tracked.closed = 0, 0
	rows, err := exec("SELECT f_cur_ret()")
	require.NoError(t, err)
	require.Equal(t, []sql.Row{{int32(1)}}, rows)
	require.Equal(t, 1, tracked.opened)
	require.Equal(t, 1, tracked.closed)

	tracked.opened, tracked.closed = 0, 0
	_, err = exec("SELECT f_cur_err()")
	require.Error(t, err)
	require.Equal(t, 1, tracked.opened)
	require.Equal(t, 1, tracked.closed)
}
