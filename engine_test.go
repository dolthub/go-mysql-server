// Copyright 2023-2024 Dolthub, Inc.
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

package sqle

import (
	"context"
	"testing"
	"time"

	"github.com/dolthub/vitess/go/vt/proto/query"
	"github.com/stretchr/testify/require"

	"github.com/dolthub/go-mysql-server/memory"
	"github.com/dolthub/go-mysql-server/sql"
	"github.com/dolthub/go-mysql-server/sql/analyzer"
	"github.com/dolthub/go-mysql-server/sql/expression"
	"github.com/dolthub/go-mysql-server/sql/plan"
	"github.com/dolthub/go-mysql-server/sql/rowexec"
	"github.com/dolthub/go-mysql-server/sql/types"
	"github.com/dolthub/go-mysql-server/sql/variables"
)

func TestBindingsToExprs(t *testing.T) {
	type tc struct {
		Name     string
		Bindings map[string]*query.BindVariable
		Result   map[string]sql.Expression
		Err      bool
	}

	cases := []tc{
		{
			"Empty",
			map[string]*query.BindVariable{},
			map[string]sql.Expression{},
			false,
		},
		{
			"BadInt",
			map[string]*query.BindVariable{
				"v1": &query.BindVariable{Type: query.Type_INT8, Value: []byte("axqut")},
			},
			nil,
			true,
		},
		{
			"BadUint",
			map[string]*query.BindVariable{
				"v1": &query.BindVariable{Type: query.Type_UINT8, Value: []byte("-12")},
			},
			nil,
			true,
		},
		{
			"BadDecimal",
			map[string]*query.BindVariable{
				"v1": &query.BindVariable{Type: query.Type_DECIMAL, Value: []byte("axqut")},
			},
			nil,
			true,
		},
		{
			"BadBit",
			map[string]*query.BindVariable{
				"v1": &query.BindVariable{Type: query.Type_BIT, Value: []byte{byte(0), byte(0), byte(0), byte(0), byte(0), byte(0), byte(0), byte(0), byte(0)}},
			},
			nil,
			true,
		},
		{
			"BadDate",
			map[string]*query.BindVariable{
				"v1": &query.BindVariable{Type: query.Type_DATE, Value: []byte("baddate")},
			},
			nil,
			true,
		},
		{
			"BadYear",
			map[string]*query.BindVariable{
				"v1": &query.BindVariable{Type: query.Type_YEAR, Value: []byte("asdf")},
			},
			nil,
			true,
		},
		{
			"BadDatetime",
			map[string]*query.BindVariable{
				"v1": &query.BindVariable{Type: query.Type_DATETIME, Value: []byte("baddatetime")},
			},
			nil,
			true,
		},
		{
			"BadTimestamp",
			map[string]*query.BindVariable{
				"v1": &query.BindVariable{Type: query.Type_TIMESTAMP, Value: []byte("badtimestamp")},
			},
			nil,
			true,
		},
		{
			"SomeTypes",
			map[string]*query.BindVariable{
				"i8":        &query.BindVariable{Type: query.Type_INT8, Value: []byte("12")},
				"u64":       &query.BindVariable{Type: query.Type_UINT64, Value: []byte("4096")},
				"bin":       &query.BindVariable{Type: query.Type_VARBINARY, Value: []byte{byte(0xC0), byte(0x00), byte(0x10)}},
				"text":      &query.BindVariable{Type: query.Type_TEXT, Value: []byte("four score and seven years ago...")},
				"bit":       &query.BindVariable{Type: query.Type_BIT, Value: []byte{byte(0x0f)}},
				"date":      &query.BindVariable{Type: query.Type_DATE, Value: []byte("2020-10-20")},
				"year":      &query.BindVariable{Type: query.Type_YEAR, Value: []byte("2020")},
				"datetime":  &query.BindVariable{Type: query.Type_DATETIME, Value: []byte("2020-10-20T12:00:00Z")},
				"timestamp": &query.BindVariable{Type: query.Type_TIMESTAMP, Value: []byte("2020-10-20T12:00:00Z")},
			},
			map[string]sql.Expression{
				"i8":        expression.NewLiteral(int64(12), types.Int64),
				"u64":       expression.NewLiteral(uint64(4096), types.Uint64),
				"bin":       expression.NewLiteral([]byte{byte(0xC0), byte(0x00), byte(0x10)}, types.MustCreateBinary(query.Type_VARBINARY, int64(3))),
				"text":      expression.NewLiteral("four score and seven years ago...", types.MustCreateStringWithDefaults(query.Type_TEXT, 33)),
				"bit":       expression.NewLiteral(uint64(0x0f), types.MustCreateBitType(types.BitTypeMaxBits)),
				"date":      expression.NewLiteral(time.Date(2020, time.Month(10), 20, 0, 0, 0, 0, time.UTC), types.Date),
				"year":      expression.NewLiteral(int16(2020), types.Year),
				"datetime":  expression.NewLiteral(time.Date(2020, time.Month(10), 20, 12, 0, 0, 0, time.UTC), types.MustCreateDatetimeType(query.Type_DATETIME, 6)),
				"timestamp": expression.NewLiteral(time.Date(2020, time.Month(10), 20, 12, 0, 0, 0, time.UTC), types.MustCreateDatetimeType(query.Type_TIMESTAMP, 6)),
			},
			false,
		},
	}

	ctx := sql.NewEmptyContext()
	for _, c := range cases {
		t.Run(c.Name, func(t *testing.T) {
			res, err := bindingsToExprs(ctx, c.Bindings)
			if !c.Err {
				require.NoError(t, err)
				require.Equal(t, c.Result, res)
			} else {
				require.Error(t, err, "%v", res)
			}
		})
	}
}

// wrapper around sql.Table to make it not indexable
type nonIndexableTable struct {
	*memory.Table
}

var _ memory.MemTable = (*nonIndexableTable)(nil)

func (t *nonIndexableTable) IgnoreSessionData() bool {
	return true
}

func getRuleFrom(rules []analyzer.Rule, id analyzer.RuleId) *analyzer.Rule {
	for _, rule := range rules {
		if rule.Id == id {
			return &rule
		}
	}

	return nil
}

// TODO: this was an analyzer test, but we don't have a mock process list for it to use, so it has to be here
func TestTrackProcess(t *testing.T) {
	require := require.New(t)

	db := memory.NewDatabase("db")
	provider := memory.NewDBProvider(db)
	a := analyzer.NewDefault(provider)
	vars := variables.NewEngineVariables()
	sess := memory.NewSession(sql.NewBaseSessionWithVariables(vars), provider)

	pl := NewProcessListWithVariables(vars)
	ctx := sql.NewContextWithVariables(context.Background(), vars, sql.WithPid(1), sql.WithProcessList(pl), sql.WithSession(sess))

	node := plan.NewInnerJoin(
		ctx,
		plan.NewResolvedTable(&nonIndexableTable{memory.NewPartitionedTable(ctx, db.BaseDatabase, "foo", sql.PrimaryKeySchema{}, nil, 2)}, nil, nil),
		plan.NewResolvedTable(memory.NewPartitionedTable(ctx, db.BaseDatabase, "bar", sql.PrimaryKeySchema{}, nil, 4), nil, nil),
		expression.NewLiteral(int64(1), types.Int64),
	)

	pl.AddConnection(ctx.Session.ID(), "localhost")
	pl.ConnectionReady(ctx.Session)
	ctx, err := ctx.ProcessList.BeginQuery(ctx, "SELECT foo")
	require.NoError(err)

	rule := getRuleFrom(analyzer.OnceAfterAll, analyzer.TrackProcessId)
	result, _, err := rule.Apply(ctx, a, node, nil, analyzer.DefaultRuleSelector, nil)
	require.NoError(err)

	processes := ctx.ProcessList.Processes()
	require.Len(processes, 1)
	require.Equal("SELECT foo", processes[0].Query)
	require.Equal(
		map[string]sql.TableProgress{
			"foo": {
				Progress:           sql.Progress{Name: "foo", Done: 0, Total: 2},
				PartitionsProgress: map[string]sql.PartitionProgress{},
			},
			"bar": {
				Progress:           sql.Progress{Name: "bar", Done: 0, Total: 4},
				PartitionsProgress: map[string]sql.PartitionProgress{},
			},
		},
		processes[0].Progress)

	join, ok := result.(*plan.JoinNode)
	require.True(ok)
	require.Equal(plan.JoinTypeInner, join.JoinType())

	lhs, ok := join.Left().(*plan.ResolvedTable)
	require.True(ok)
	_, ok = lhs.Table.(*plan.ProcessTable)
	require.True(ok)

	rhs, ok := join.Right().(*plan.ResolvedTable)
	require.True(ok)
	_, ok = rhs.Table.(*plan.ProcessTable)
	require.True(ok)

	iter, err := rowexec.NewBuilder(nil, sql.EngineOverrides{}).Build(ctx, result, nil)
	require.NoError(err)
	iter, _, err = rowexec.FinalizeIters(ctx, result, nil, iter, false)
	require.NoError(err)
	_, err = sql.RowIterToRows(ctx, iter)
	require.NoError(err)

	// Closing the iterator does not end the query; that is the responsibility of whoever called BeginQuery.
	processes = ctx.ProcessList.Processes()
	require.Len(processes, 1)
	require.Equal(sql.ProcessCommandQuery, processes[0].Command)
	require.NoError(ctx.Err())

	ctx.ProcessList.EndQuery(ctx)
	processes = ctx.ProcessList.Processes()
	require.Len(processes, 1)
	require.Equal(sql.ProcessCommandSleep, processes[0].Command)
	require.Error(ctx.Err())
}

// TestEventCallsProcedureThatCommits checks that an event body isn't a statement run as part of another statement, so
// it can call a procedure that commits, while a trigger the event body fires still can't.
func TestEventCallsProcedureThatCommits(t *testing.T) {
	db := memory.NewDatabase("mydb")
	pro := memory.NewDBProvider(db)
	e := NewDefault(pro)
	defer e.Close()
	newCtx := func() *sql.Context {
		ctx := e.NewContext(context.Background(), sql.WithSession(memory.NewSession(sql.NewBaseSessionWithVariables(e.Variables()), pro)))
		ctx.SetCurrentDatabase("mydb")
		return ctx
	}
	query := func(q string) ([]sql.Row, error) {
		ctx := newCtx()
		_, iter, _, err := e.Query(ctx, q)
		if err != nil {
			return nil, err
		}
		return sql.RowIterToRows(ctx, iter)
	}
	for _, q := range []string{
		"create table lg (id int primary key)",
		"create table other (id int primary key)",
		"create table t (id int primary key)",
		"create procedure p_commit(v int) begin insert into lg values (v); commit; end",
		"create trigger trg after insert on t for each row call p_commit(new.id)",
	} {
		_, err := query(q)
		require.NoError(t, err, q)
	}

	err := e.executeEvent(newCtx(), "mydb", "create event ev on schedule at current_timestamp do begin insert into other values (40); call p_commit(41); insert into other values (42); end", "root", "localhost")
	require.NoError(t, err)
	rows, err := query("select (select group_concat(id order by id) from other), (select group_concat(id order by id) from lg)")
	require.NoError(t, err)
	require.Equal(t, []sql.Row{{"40,42", "41"}}, rows)

	err = e.executeEvent(newCtx(), "mydb", "create event ev on schedule at current_timestamp do insert into t values (50)", "root", "localhost")
	require.True(t, sql.ErrCommitNotAllowedInSubStatement.Is(err), "unexpected error: %v", err)
}

// TestInterpretedQueryErrorKeepsTransaction checks that a failing query run from an interpreted function doesn't end
// the autocommit transaction, which belongs to the statement running the function, while a failing top-level query
// still ends its own.
func TestInterpretedQueryErrorKeepsTransaction(t *testing.T) {
	db := memory.NewDatabase("mydb")
	pro := memory.NewDBProvider(db)
	e := NewDefault(pro)
	defer e.Close()
	ctx := e.NewContext(context.Background(), sql.WithSession(memory.NewSession(sql.NewBaseSessionWithVariables(e.Variables()), pro)))
	ctx.SetCurrentDatabase("mydb")

	_, _, _, err := e.Query(ctx, "select * from missing")
	require.Error(t, err)
	require.Nil(t, ctx.GetTransaction())

	require.NoError(t, e.beginTransaction(ctx))
	tx := ctx.GetTransaction()
	require.NotNil(t, tx)
	_, err = sql.RunInterpreted(ctx, func(ctx *sql.Context) (sql.RowIter, error) {
		_, iter, _, err := e.Query(ctx, "select * from missing")
		return iter, err
	})
	require.Error(t, err)
	require.Equal(t, tx, ctx.GetTransaction())
}

// TestAllowDDLInPreparedStatementsGlobalAndTriggerSubStatement verifies that enabling
// allow_ddl_in_prepared_statements globally applies to new sessions and that DDL executed via a
// prepared statement inside a trigger still fails with ER 1422.
func TestAllowDDLInPreparedStatementsGlobalAndTriggerSubStatement(t *testing.T) {
	db := memory.NewDatabase("mydb")
	pro := memory.NewDBProvider(db)
	e := NewDefault(pro)
	defer e.Close()

	newCtx := func() *sql.Context {
		ctx := e.NewContext(context.Background(), sql.WithSession(memory.NewSession(sql.NewBaseSessionWithVariables(e.Variables()), pro)))
		ctx.SetCurrentDatabase("mydb")
		return ctx
	}

	exec := func(ctx *sql.Context, q string) ([]sql.Row, error) {
		_, iter, _, err := e.Query(ctx, q)
		if err != nil {
			return nil, err
		}

		return sql.RowIterToRows(ctx, iter)
	}

	setupCtx := newCtx()
	for _, q := range []string{
		"create table items (id int)",
		`create procedure apply_migration(in migration_sql longtext)
begin
  set @migration_sql = migration_sql;
  prepare migration_statement from @migration_sql;
  execute migration_statement;
  deallocate prepare migration_statement;
end`,
		"set global allow_ddl_in_prepared_statements = 1",
	} {
		_, err := exec(setupCtx, q)
		require.NoError(t, err, q)
	}

	// A new session inherits the global allow_ddl_in_prepared_statements setting.
	sessionCtx := newCtx()
	_, err := exec(sessionCtx, "call apply_migration('create procedure p() select 42')")
	require.NoError(t, err)

	rows, err := exec(sessionCtx, "call p()")
	require.NoError(t, err)
	require.Equal(t, []sql.Row{{int8(42)}}, rows)

	_, err = exec(sessionCtx, "call apply_migration('create trigger tr before insert on items for each row set new.id = new.id + 1')")
	require.NoError(t, err)

	_, err = exec(sessionCtx, "insert into items values (9)")
	require.NoError(t, err)

	rows, err = exec(sessionCtx, "select id from items")
	require.NoError(t, err)
	require.Equal(t, []sql.Row{{int32(10)}}, rows)

	// Calling a procedure that prepares and executes DDL from inside a trigger must still be rejected.
	_, err = exec(sessionCtx, "create table t_fire (id int)")
	require.NoError(t, err)

	_, err = exec(sessionCtx, "create trigger tr_fire after insert on t_fire for each row call apply_migration('create procedure p_bad() select 1')")
	require.NoError(t, err)

	_, err = exec(sessionCtx, "insert into t_fire values (1)")
	require.True(t, sql.ErrCommitNotAllowedInSubStatement.Is(err), "unexpected error: %v", err)
}

func TestColumnDefaultOverride(t *testing.T) {
	overrides := sql.EngineOverrides{Builder: sql.BuilderOverrides{
		ColumnDefault: func(_ *sql.Context, col *sql.Column) *sql.ColumnDefaultValue {
			if col.Name == "v" || col.Name == "own" {
				return sql.NewUnresolvedColumnDefaultValue("7")
			}
			return nil
		},
	}}
	pro := memory.NewDBProvider(memory.NewDatabase("mydb"))
	engine := New(analyzer.NewBuilder(pro).AddOverrides(overrides).Build(), nil)
	ctx := engine.NewContext(context.Background(), sql.WithSession(memory.NewSession(sql.NewBaseSessionWithVariables(engine.Variables()), pro)))
	ctx.SetCurrentDatabase("mydb")

	exec := func(query string) []sql.Row {
		_, iter, _, err := engine.Query(ctx, query)
		require.NoError(t, err, query)
		rows, err := sql.RowIterToRows(ctx, iter)
		require.NoError(t, err, query)
		return rows
	}

	exec("create table t (pk int primary key, v int not null, own int default 3, other int)")
	exec("insert into t (pk) values (1)")
	exec("insert into t values (2, default, default, default), (3, 1, null, 1), (4, 1, 1, 1), (5, 1, 1, 1)")
	exec("update t set v = default, own = default, other = default where pk = 4")
	exec("insert into t values (5, 2, 2, 2) on duplicate key update v = default")
	require.Equal(t, []sql.Row{
		{int32(1), int32(7), int32(3), nil},
		{int32(2), int32(7), int32(3), nil},
		{int32(3), int32(1), nil, int32(1)},
		{int32(4), int32(7), int32(3), nil},
		{int32(5), int32(7), int32(1), int32(1)},
	}, exec("select * from t order by pk"))

	// The override's default is never stored on the column.
	require.Equal(t, []sql.Row{{nil}}, exec("select column_default from information_schema.columns where table_name = 't' and column_name = 'v'"))
}
