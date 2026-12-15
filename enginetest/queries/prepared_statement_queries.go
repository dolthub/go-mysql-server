package queries

import (
	"math"
	"time"

	"github.com/dolthub/vitess/go/vt/sqlparser"

	"github.com/dolthub/go-mysql-server/sql"
	"github.com/dolthub/go-mysql-server/sql/plan"
	"github.com/dolthub/go-mysql-server/sql/types"
)

var PreparedScriptTests = []ScriptTest{
	{
		Name: "table_count optimization refreshes result",
		SetUpScript: []string{
			"create table a (a int primary key);",
			"insert into a values (0), (1), (2);",
		},
		Assertions: []ScriptTestAssertion{
			{
				Query:    "prepare cnt from 'select count(*) from a';",
				Expected: []sql.Row{{types.OkResult{Info: plan.PrepareInfo{}}}},
			},
			{
				Query:    "execute cnt",
				Expected: []sql.Row{{3}},
			},
			{
				Query: "insert into a values (3), (4)",
				Expected: []sql.Row{
					{types.OkResult{RowsAffected: 2}},
				},
			},
			{
				Query:    "execute cnt",
				Expected: []sql.Row{{5}},
			},
		},
	},
	{
		Name:        "bad prepare",
		SetUpScript: []string{},
		Assertions: []ScriptTestAssertion{
			{
				Query:          "prepare s from 'prepare t from ?'",
				ExpectedErrStr: "syntax error at position 17 near ':v1'",
			},
			{
				Query:          "prepare s from 'a very real query'",
				ExpectedErrStr: "syntax error at position 2 near 'a'",
			},
			{
				Query:       "deallocate prepare idontexist",
				ExpectedErr: sql.ErrUnknownPreparedStatement,
			},
		},
	},
	{
		Name:        "simple select case no bindings",
		SetUpScript: []string{},
		Assertions: []ScriptTestAssertion{
			{
				Query:       "execute s",
				ExpectedErr: sql.ErrUnknownPreparedStatement,
			},
			{
				Query: "prepare s from 'select 1'",
				Expected: []sql.Row{
					{types.OkResult{Info: plan.PrepareInfo{}}},
				},
			},
			{
				Query: "execute s",
				Expected: []sql.Row{
					{1},
				},
			},
			{
				Query: "deallocate prepare s",
				Expected: []sql.Row{
					{types.OkResult{}},
				},
			},
			{
				Query:       "execute s",
				ExpectedErr: sql.ErrUnknownPreparedStatement,
			},
		},
	},
	{
		Name: "simple select case one binding",
		SetUpScript: []string{
			"set @a = 1",
			"set @b = 100",
			"set @c = 'abc'",
			"set @schema = 'reserved name'",
		},
		Assertions: []ScriptTestAssertion{
			{
				Query: "prepare s from 'select ?'",
				Expected: []sql.Row{
					{types.OkResult{Info: plan.PrepareInfo{}}},
				},
			},
			{
				Query:          "execute s",
				ExpectedErrStr: "bind variable not provided: 'v1'",
			},
			{
				Query: "execute s using @abc",
				Expected: []sql.Row{
					{nil},
				},
			},
			{
				Query:          "execute s using @a, @b, @c, @abc",
				ExpectedErrStr: "invalid arguments. expected: 1, found: 4",
			},
			{
				Query: "execute s using @a",
				Expected: []sql.Row{
					{1},
				},
			},
			{
				Query: "execute s using @b",
				Expected: []sql.Row{
					{100},
				},
			},
			{
				Query: "execute s using @c",
				Expected: []sql.Row{
					{"abc"},
				},
			},
			{
				Query: "execute s using @schema",
				Expected: []sql.Row{
					{"reserved name"},
				},
			},
			{
				Query: "deallocate prepare s",
				Expected: []sql.Row{
					{types.OkResult{}},
				},
			},
			{
				Query:       "execute s using @a",
				ExpectedErr: sql.ErrUnknownPreparedStatement,
			},
		},
	},
	{
		Name: "prepare with time type binding",
		SetUpScript: []string{
			"create table t (d date, dt datetime, t time, ts timestamp);",
			"set @d = date('2001-02-03');",
			"set @dt = datetime('2001-02-03 12:34:56');",
			"set @t = time('12:34:56');",
			"set @ts = timestamp('2001-02-03 12:34:56');",
			"prepare s from 'select ?';",
			"prepare sd from 'insert into t(d) values(?)';",
			"prepare sdt from 'insert into t(dt) values(?)';",
			"prepare st from 'insert into t(t) values(?)';",
			"prepare sts from 'insert into t(ts) values(?)';",
		},
		Assertions: []ScriptTestAssertion{
			{
				Query: "execute s using @d;",
				Expected: []sql.Row{
					{time.Date(2001, time.February, 3, 0, 0, 0, 0, time.UTC)},
				},
			},
			{
				Query: "execute s using @dt;",
				Expected: []sql.Row{
					{time.Date(2001, time.February, 3, 12, 34, 56, 0, time.UTC)},
				},
			},
			{
				// types.Timespan not supported as bindvar
				Skip:  true,
				Query: "execute s using @t;",
				Expected: []sql.Row{
					{"12:34:56"},
				},
			},
			{
				Query: "execute s using @ts;",
				Expected: []sql.Row{
					{time.Date(2001, time.February, 3, 12, 34, 56, 0, time.UTC)},
				},
			},
			{
				SkipResultCheckOnServerEngine: true,
				Query:                         "execute sd using @d;",
				Expected: []sql.Row{
					{types.NewOkResult(1)},
				},
			},
			{
				SkipResultCheckOnServerEngine: true,
				Query:                         "execute sdt using @dt;",
				Expected: []sql.Row{
					{types.NewOkResult(1)},
				},
			},
			{
				// types.Timespan not supported as bindvar
				Skip:                          true,
				SkipResultCheckOnServerEngine: true,
				Query:                         "execute st using @t;",
				Expected: []sql.Row{
					{types.NewOkResult(1)},
				},
			},
			{
				SkipResultCheckOnServerEngine: true,
				Query:                         "execute sts using @ts;",
				Expected: []sql.Row{
					{types.NewOkResult(1)},
				},
			},
			{
				// TODO: should also select t when we fix that
				Query: "select d, dt, ts from t",
				Expected: []sql.Row{
					{time.Date(2001, time.February, 3, 0, 0, 0, 0, time.UTC), nil, nil},
					{nil, time.Date(2001, time.February, 3, 12, 34, 56, 0, time.UTC), nil},
					{nil, nil, time.Date(2001, time.February, 3, 12, 34, 56, 0, time.UTC)},
				},
			},
		},
	},
	{
		// https://github.com/dolthub/dolt/issues/11411
		Name: "prepared unsigned BIGINT arithmetic rejects overflow",
		// MySQL-only: PostgreSQL does not support unsigned integer types.
		Dialect: "mysql",
		SetUpScript: []string{
			"CREATE TABLE prepared_integer_bounds (id INT PRIMARY KEY, u BIGINT UNSIGNED)",
			"INSERT INTO prepared_integer_bounds VALUES (1, 18446744073709551615)",
			"SET @zero = 0, @one = 1",
			"PREPARE add_to_unsigned FROM 'SELECT u + ? FROM prepared_integer_bounds'",
		},
		Assertions: []ScriptTestAssertion{
			{
				Query:    "EXECUTE add_to_unsigned USING @zero",
				Expected: []sql.Row{{uint64(math.MaxUint64)}},
			},
			{
				Query:       "EXECUTE add_to_unsigned USING @one",
				ExpectedErr: sql.ErrIntegerOutOfRange,
			},
		},
	},
	{
		Name: "prepare with decimal type binding",
		SetUpScript: []string{
			"create table t (d decimal);",
			"set @d = cast(123.45 as Decimal(5,2));",
			"prepare s from 'select ?';",
			"prepare sd from 'insert into t values(?)';",
		},
		Assertions: []ScriptTestAssertion{
			{
				Query: "execute s using @d;",
				Expected: []sql.Row{
					{"123.45"},
				},
			},
			{
				Skip:                          true,
				SkipResultCheckOnServerEngine: true,
				Query:                         "execute sd using @d;",
				Expected: []sql.Row{
					{"123.45"},
				},
			},
			{
				Skip:  true,
				Query: "select * from t",
				Expected: []sql.Row{
					{"123.45"},
				},
			},
		},
	},
	// https://github.com/dolthub/dolt/issues/4989
	{
		Name: "Test invalid binary decimal parameters",
		SetUpScript: []string{
			"CREATE TABLE decimal_bindings(id INT PRIMARY KEY AUTO_INCREMENT,decimal_col DECIMAL(9,2))",
			"PREPARE stmt FROM 'INSERT INTO decimal_bindings(decimal_col) VALUES (?)'",
			"SET @a=_binary\"X'10'\"",
		},
		Assertions: []ScriptTestAssertion{
			{Query: "EXECUTE stmt USING @a", ExpectedErr: sql.ErrInvalidValue},
			{Query: "SELECT COUNT(*) FROM decimal_bindings", Expected: []sql.Row{{int64(0)}}},
		},
	},
	{
		Name: "prepare insert",
		SetUpScript: []string{
			"set @a = 123",
			"set @b = 'abc'",
			"create table t (i int, j varchar(100))",
		},
		Assertions: []ScriptTestAssertion{
			{
				Query: "prepare s from 'insert into t values (?,?)'",
				Expected: []sql.Row{
					{types.OkResult{Info: plan.PrepareInfo{}}},
				},
			},
			{
				Query:          "execute s using @a",
				ExpectedErrStr: "bind variable not provided: 'v2'",
			},
			{
				// execute depends on prepare stmt for whether to use 'query' or 'exec' from go sql driver.
				SkipResultCheckOnServerEngine: true,
				Query:                         "execute s using @a, @b",
				Expected: []sql.Row{
					{types.OkResult{RowsAffected: 1}},
				},
			},
			{
				Query: "select * from t order by i",
				Expected: []sql.Row{
					{123, "abc"},
				},
			},
			{
				Query: "deallocate prepare s",
				Expected: []sql.Row{
					{types.OkResult{}},
				},
			},
			{
				Query:       "execute s using @a",
				ExpectedErr: sql.ErrUnknownPreparedStatement,
			},
			{
				Query: "prepare s from 'insert into t values (100, \"def\")'",
				Expected: []sql.Row{
					{types.OkResult{Info: plan.PrepareInfo{}}},
				},
			},
			{
				// execute depends on prepare stmt for whether to use 'query' or 'exec' from go sql driver.
				SkipResultCheckOnServerEngine: true,
				Query:                         "execute s;",
				Expected: []sql.Row{
					{types.OkResult{RowsAffected: 1}},
				},
			},
			{
				Query: "select * from t order by i",
				Expected: []sql.Row{
					{100, "def"},
					{123, "abc"},
				},
			},
			{
				Query: "deallocate prepare s",
				Expected: []sql.Row{
					{types.OkResult{}},
				},
			},
		},
	},
	{
		Name: "prepare update",
		SetUpScript: []string{
			"set @a = 1;",
			"set @b = 'abc';",
			"create table t (i int, j varchar(100));",
			"insert into t values (1, ''), (2, ''), (3, '');",
		},
		Assertions: []ScriptTestAssertion{
			{
				Query: "prepare s from 'update t set j = ? where i = ?'",
				Expected: []sql.Row{
					{types.OkResult{Info: plan.PrepareInfo{}}},
				},
			},
			{
				Query:          "execute s using @a",
				ExpectedErrStr: "bind variable not provided: 'v2'",
			},
			{
				SkipResultCheckOnServerEngine: true,
				Query:                         "execute s using @b, @a",
				Expected: []sql.Row{
					{types.OkResult{
						RowsAffected: 1,
						Info: plan.UpdateInfo{
							Matched: 1,
							Updated: 1,
						},
					}},
				},
			},
			{
				Query: "select * from t order by i",
				Expected: []sql.Row{
					{1, "abc"},
					{2, ""},
					{3, ""},
				},
			},
			{
				Query: "deallocate prepare s",
				Expected: []sql.Row{
					{types.OkResult{}},
				},
			},
			{
				Query: "prepare s from 'update t set j = \"def\" where i = 2'",
				Expected: []sql.Row{
					{types.OkResult{Info: plan.PrepareInfo{}}},
				},
			},
			{
				// execute depends on prepare stmt for whether to use 'query' or 'exec' from go sql driver.
				SkipResultCheckOnServerEngine: true,
				Query:                         "execute s;",
				Expected: []sql.Row{
					{types.OkResult{
						RowsAffected: 1,
						Info: plan.UpdateInfo{
							Matched: 1,
							Updated: 1,
						},
					}},
				},
			},
			{
				Query: "select * from t order by i",
				Expected: []sql.Row{
					{1, "abc"},
					{2, "def"},
					{3, ""},
				},
			},
			{
				Query: "deallocate prepare s",
				Expected: []sql.Row{
					{types.OkResult{}},
				},
			},
		},
	},
	{
		Name: "prepare delete",
		SetUpScript: []string{
			"set @a = 1;",
			"create table t (i int, j varchar(100));",
			"insert into t values (1, 'abc'), (2, 'def'), (3, 'ghi');",
		},
		Assertions: []ScriptTestAssertion{
			{
				Query: "prepare s from 'delete from t where i = ?'",
				Expected: []sql.Row{
					{types.OkResult{Info: plan.PrepareInfo{}}},
				},
			},
			{
				SkipResultCheckOnServerEngine: true,
				Query:                         "execute s using @a",
				Expected: []sql.Row{
					{types.OkResult{RowsAffected: 1}},
				},
			},
			{
				Query: "select * from t order by i",
				Expected: []sql.Row{
					{2, "def"},
					{3, "ghi"},
				},
			},
			{
				Query: "deallocate prepare s",
				Expected: []sql.Row{
					{types.OkResult{}},
				},
			},
			{
				Query: "prepare s from 'delete from t where i = 2'",
				Expected: []sql.Row{
					{types.OkResult{Info: plan.PrepareInfo{}}},
				},
			},
			{
				// execute depends on prepare stmt for whether to use 'query' or 'exec' from go sql driver.
				SkipResultCheckOnServerEngine: true,
				Query:                         "execute s;",
				Expected: []sql.Row{
					{types.OkResult{RowsAffected: 1}},
				},
			},
			{
				Query: "select * from t order by i",
				Expected: []sql.Row{
					{3, "ghi"},
				},
			},
			{
				Query: "deallocate prepare s",
				Expected: []sql.Row{
					{types.OkResult{}},
				},
			},
		},
	},
	{
		Name:        "prepare create table",
		SetUpScript: []string{},
		Assertions: []ScriptTestAssertion{
			{
				Query: "prepare stmt from 'create table t (i int);' ",
				Expected: []sql.Row{
					{types.OkResult{Info: plan.PrepareInfo{}}},
				},
			},
			{
				SkipResultCheckOnServerEngine: true,
				Query:                         "execute stmt",
				Expected: []sql.Row{
					{types.OkResult{}},
				},
			},
			{
				Query:       "execute stmt",
				ExpectedErr: sql.ErrTableAlreadyExists,
			},
			{
				Query: "show create table t",
				Expected: []sql.Row{
					{"t", "CREATE TABLE `t` (\n" +
						"  `i` int\n" +
						") ENGINE=InnoDB DEFAULT CHARSET=utf8mb4 COLLATE=utf8mb4_0900_bin"},
				},
			},
		},
	},
	{
		Name: "prepare create index",
		SetUpScript: []string{
			"create table t (i int);",
			"insert into t values (0), (1), (2);",
		},
		Assertions: []ScriptTestAssertion{
			{
				Query: "show create table t;",
				Expected: []sql.Row{
					{"t", "CREATE TABLE `t` (\n" +
						"  `i` int\n" +
						") ENGINE=InnoDB DEFAULT CHARSET=utf8mb4 COLLATE=utf8mb4_0900_bin"},
				},
			},
			{
				Query: "prepare stmt from 'create index idx on t (i)';",
				Expected: []sql.Row{
					{types.OkResult{
						Info: plan.PrepareInfo{},
					}},
				},
			},
			{
				SkipResultCheckOnServerEngine: true,
				Query:                         "execute stmt",
				Expected: []sql.Row{
					{types.OkResult{}},
				},
			},
			{
				Query:       "execute stmt",
				ExpectedErr: sql.ErrDuplicateKey,
			},
			{
				Query: "show create table t;",
				Expected: []sql.Row{
					{"t", "CREATE TABLE `t` (\n" +
						"  `i` int,\n" +
						"  KEY `idx` (`i`)\n" +
						") ENGINE=InnoDB DEFAULT CHARSET=utf8mb4 COLLATE=utf8mb4_0900_bin"},
				},
			},
		},
	},
	{
		Name:        "prepare create database",
		SetUpScript: []string{},
		Assertions: []ScriptTestAssertion{
			{
				Query: "prepare stmt from 'create database prepdb;' ",
				Expected: []sql.Row{
					{types.OkResult{Info: plan.PrepareInfo{}}},
				},
			},
			{
				SkipResultCheckOnServerEngine: true,
				Query:                         "execute stmt",
				Expected: []sql.Row{
					{types.OkResult{
						RowsAffected: 1,
					}},
				},
			},
			{
				Query:       "execute stmt",
				ExpectedErr: sql.ErrDatabaseExists,
			},
			{
				Query: "show create database prepdb",
				Expected: []sql.Row{
					{"prepdb", "CREATE DATABASE `prepdb` /*!40100 DEFAULT CHARACTER SET utf8mb4 COLLATE utf8mb4_0900_bin */"},
				},
			},
		},
	},
	{
		Name:        "prepare create event",
		SetUpScript: []string{},
		Assertions: []ScriptTestAssertion{
			{
				Query:       "prepare bad from 'create event e on schedule at current_timestamp do select 1';",
				ExpectedErr: sql.ErrUnsupportedPreparedStatement,
			},
			{
				Query:       "prepare bad from 'alter event e do select 2';",
				ExpectedErr: sql.ErrUnsupportedPreparedStatement,
			},
			{
				Query:       "prepare bad from 'drop event if exists e';",
				ExpectedErr: sql.ErrUnsupportedPreparedStatement,
			},
		},
	},
	{
		Name:        "prepare create procedure",
		SetUpScript: []string{},
		Assertions: []ScriptTestAssertion{
			{
				Query:       "prepare bad from 'create procedure p(i int) select 1';",
				ExpectedErr: sql.ErrUnsupportedPreparedStatement,
			},
			{
				Query:       "prepare bad from 'drop procedure if exists p';",
				ExpectedErr: sql.ErrUnsupportedPreparedStatement,
			},
		},
	},
	{
		Name: "prepare create trigger",
		SetUpScript: []string{
			"create table t (i int);",
		},
		Assertions: []ScriptTestAssertion{
			{
				Query:       "prepare bad from 'create trigger tr before insert on t for each row set new.i = new.i + 1';",
				ExpectedErr: sql.ErrUnsupportedPreparedStatement,
			},
			{
				Query:       "prepare bad from 'drop trigger if exists tr';",
				ExpectedErr: sql.ErrUnsupportedPreparedStatement,
			},
		},
	},
	{
		Name: "prepare create view",
		SetUpScript: []string{
			"create table t (i int);",
			"insert into t values (1), (2);",
		},
		Assertions: []ScriptTestAssertion{
			{
				Query: "prepare stmt from '  create view v as select i from t order by i;  ';",
				Expected: []sql.Row{
					{types.OkResult{Info: plan.PrepareInfo{}}},
				},
			},
			{
				SkipResultCheckOnServerEngine: true,
				Query:                         "execute stmt;",
				Expected: []sql.Row{
					{types.OkResult{}},
				},
			},
			{
				Query: "select * from v;",
				Expected: []sql.Row{
					{1},
					{2},
				},
			},
			{
				Query: "prepare drop_v from 'drop view v';",
				Expected: []sql.Row{
					{types.OkResult{Info: plan.PrepareInfo{}}},
				},
			},
			{
				SkipResultCheckOnServerEngine: true,
				Query:                         "execute drop_v;",
				Expected: []sql.Row{
					{types.OkResult{}},
				},
			},
		},
	},
	{
		Name: "prepare routine, trigger, and event DDL with allow_ddl_in_prepared_statements",
		SetUpScript: []string{
			"create table t (i int);",
		},
		Assertions: []ScriptTestAssertion{
			{
				Query:    "select @@allow_ddl_in_prepared_statements;",
				Expected: []sql.Row{{int8(0)}},
			},
			{
				Query:    "set @@allow_ddl_in_prepared_statements = 1;",
				Expected: []sql.Row{{types.OkResult{}}},
			},
			{
				Query: "prepare create_p from '  create procedure p(in x int) select x + 1;  ';",
				Expected: []sql.Row{
					{types.OkResult{Info: plan.PrepareInfo{}}},
				},
			},
			{
				SkipResultCheckOnServerEngine: true,
				Query:                         "execute create_p;",
				Expected: []sql.Row{
					{types.OkResult{}},
				},
			},
			{
				Query:    "call p(41);",
				Expected: []sql.Row{{42}},
			},
			{
				Query: "prepare drop_p from 'drop procedure p';",
				Expected: []sql.Row{
					{types.OkResult{Info: plan.PrepareInfo{}}},
				},
			},
			{
				SkipResultCheckOnServerEngine: true,
				Query:                         "execute drop_p;",
				Expected: []sql.Row{
					{types.OkResult{}},
				},
			},
			{
				Query: "prepare create_tr from '  create trigger tr before insert on t for each row set new.i = new.i + 1;  ';",
				Expected: []sql.Row{
					{types.OkResult{Info: plan.PrepareInfo{}}},
				},
			},
			{
				SkipResultCheckOnServerEngine: true,
				Query:                         "execute create_tr;",
				Expected: []sql.Row{
					{types.OkResult{}},
				},
			},
			{
				Query: "insert into t values (10);",
				Expected: []sql.Row{
					{types.OkResult{RowsAffected: 1}},
				},
			},
			{
				Query:    "select * from t;",
				Expected: []sql.Row{{11}},
			},
			{
				Query: "prepare drop_tr from 'drop trigger tr';",
				Expected: []sql.Row{
					{types.OkResult{Info: plan.PrepareInfo{}}},
				},
			},
			{
				SkipResultCheckOnServerEngine: true,
				Query:                         "execute drop_tr;",
				Expected: []sql.Row{
					{types.OkResult{}},
				},
			},
			{
				Query: "prepare create_ev from 'create event ev on schedule at current_timestamp + interval 1 hour do select 1';",
				Expected: []sql.Row{
					{types.OkResult{Info: plan.PrepareInfo{}}},
				},
			},
			{
				SkipResultCheckOnServerEngine: true,
				Query:                         "execute create_ev;",
				Expected: []sql.Row{
					{types.OkResult{}},
				},
			},
			{
				Query: "prepare alter_ev from 'alter event ev do select 2';",
				Expected: []sql.Row{
					{types.OkResult{Info: plan.PrepareInfo{}}},
				},
			},
			{
				SkipResultCheckOnServerEngine: true,
				Query:                         "execute alter_ev;",
				Expected: []sql.Row{
					{types.OkResult{}},
				},
			},
			{
				Query: "prepare drop_ev from 'drop event ev';",
				Expected: []sql.Row{
					{types.OkResult{Info: plan.PrepareInfo{}}},
				},
			},
			{
				SkipResultCheckOnServerEngine: true,
				Query:                         "execute drop_ev;",
				Expected: []sql.Row{
					{types.OkResult{}},
				},
			},
			{
				Query:    "set @@allow_ddl_in_prepared_statements = 0;",
				Expected: []sql.Row{{types.OkResult{}}},
			},
			{
				Query:       "prepare bad from 'create procedure p2() select 1';",
				ExpectedErr: sql.ErrUnsupportedPreparedStatement,
			},
		},
	},
	{
		Name: "prepare DDL inside stored procedure migration runner",
		SetUpScript: []string{
			"create table repro_items (id int);",
			`create procedure apply_migration(in migration_sql longtext)
begin
  set @migration_sql = migration_sql;
  prepare migration_statement from @migration_sql;
  execute migration_statement;
  deallocate prepare migration_statement;
end`,
		},
		Assertions: []ScriptTestAssertion{
			{
				SkipResultCheckOnServerEngine: true,
				Query:                         "call apply_migration('insert into repro_items (id) values (10)');",
				Expected:                      []sql.Row{{types.OkResult{}}},
			},
			{
				SkipResultCheckOnServerEngine: true,
				Query:                         "call apply_migration('create view repro_view as select id from repro_items order by id');",
				Expected:                      []sql.Row{{types.OkResult{}}},
			},
			{
				Query:    "select * from repro_view;",
				Expected: []sql.Row{{10}},
			},
			{
				Query:       "call apply_migration('create procedure migrated_procedure() select 1');",
				ExpectedErr: sql.ErrUnsupportedPreparedStatement,
			},
			{
				Query:       "call apply_migration('create trigger migrated_trigger before insert on repro_items for each row set new.id = new.id + 1');",
				ExpectedErr: sql.ErrUnsupportedPreparedStatement,
			},
			{
				Query:    "set @@allow_ddl_in_prepared_statements = 1;",
				Expected: []sql.Row{{types.OkResult{}}},
			},
			{
				SkipResultCheckOnServerEngine: true,
				Query:                         "call apply_migration('create procedure migrated_procedure() select 1');",
				Expected:                      []sql.Row{{types.OkResult{}}},
			},
			{
				Query:    "call migrated_procedure();",
				Expected: []sql.Row{{1}},
			},
			{
				SkipResultCheckOnServerEngine: true,
				Query:                         "call apply_migration('create procedure multi_stmt_proc(in x int) begin insert into repro_items (id) values (x); insert into repro_items (id) values (x + 1); end;');",
				Expected:                      []sql.Row{{types.OkResult{}}},
			},
			{
				SkipResultCheckOnServerEngine: true,
				Query:                         "call apply_migration('create trigger migrated_trigger before insert on repro_items for each row set new.id = new.id + 1');",
				Expected:                      []sql.Row{{types.OkResult{}}},
			},
			{
				SkipResultCheckOnServerEngine: true,
				Query:                         "call multi_stmt_proc(20);",
				Expected:                      []sql.Row{{types.OkResult{RowsAffected: 1}}},
			},
			{
				Query:    "select * from repro_view;",
				Expected: []sql.Row{{10}, {21}, {22}},
			},
			{
				SkipResultCheckOnServerEngine: true,
				Query:                         "call apply_migration('drop trigger migrated_trigger');",
				Expected:                      []sql.Row{{types.OkResult{}}},
			},
			{
				SkipResultCheckOnServerEngine: true,
				Query:                         "call apply_migration('drop procedure migrated_procedure');",
				Expected:                      []sql.Row{{types.OkResult{}}},
			},
			{
				Query:    "set @@allow_ddl_in_prepared_statements = 0;",
				Expected: []sql.Row{{types.OkResult{}}},
			},
		},
	},
	{
		Name: "prepare alter table column",
		SetUpScript: []string{
			"create table t (i int);",
			"insert into t values (0), (1), (2);",
		},
		Assertions: []ScriptTestAssertion{
			{
				Query: "prepare stmt from 'alter table t add column j int';",
				Expected: []sql.Row{
					{types.OkResult{Info: plan.PrepareInfo{}}},
				},
			},
			{
				SkipResultCheckOnServerEngine: true,
				Query:                         "execute stmt;",
				Expected: []sql.Row{
					{types.OkResult{}},
				},
			},
			{
				Query:       "execute stmt;",
				ExpectedErr: sql.ErrColumnExists,
			},
			{
				Query: "show columns from t",
				Expected: []sql.Row{
					{"i", "int", "YES", "", nil, ""},
					{"j", "int", "YES", "", nil, ""},
				},
			},
			{
				Query: "select * from t order by i",
				Expected: []sql.Row{
					{0, nil},
					{1, nil},
					{2, nil},
				},
			},

			{
				Query: "prepare stmt from 'alter table t change column j k int';",
				Expected: []sql.Row{
					{types.OkResult{Info: plan.PrepareInfo{}}},
				},
			},
			{
				SkipResultCheckOnServerEngine: true,
				Query:                         "execute stmt;",
				Expected:                      []sql.Row{{types.OkResult{}}},
			},
			{
				Query:       "execute stmt;",
				ExpectedErr: sql.ErrTableColumnNotFound,
			},
			{
				Query: "show columns from t",
				Expected: []sql.Row{
					{"i", "int", "YES", "", nil, ""},
					{"k", "int", "YES", "", nil, ""},
				},
			},
			{
				Query: "select * from t order by i",
				Expected: []sql.Row{
					{0, nil},
					{1, nil},
					{2, nil},
				},
			},

			{
				Query: "prepare stmt from 'alter table t drop column k';",
				Expected: []sql.Row{
					{types.OkResult{Info: plan.PrepareInfo{}}},
				},
			},
			{
				SkipResultCheckOnServerEngine: true,
				Query:                         "execute stmt;",
				Expected:                      []sql.Row{{types.OkResult{}}},
			},
			{
				Query:       "execute stmt;",
				ExpectedErr: sql.ErrTableColumnNotFound,
			},
			{
				Query: "show columns from t",
				Expected: []sql.Row{
					{"i", "int", "YES", "", nil, ""},
				},
			},
			{
				Query: "select * from t order by i",
				Expected: []sql.Row{
					{0},
					{1},
					{2},
				},
			},
		},
	},
	{
		Name: "prepare alter table index",
		SetUpScript: []string{
			"create table t (i int, j int);",
		},
		Assertions: []ScriptTestAssertion{
			{
				Query: "prepare stmt from 'alter table t add primary key (i)';",
				Expected: []sql.Row{
					{types.OkResult{Info: plan.PrepareInfo{}}},
				},
			},
			{
				SkipResultCheckOnServerEngine: true,
				Query:                         "execute stmt;",
				Expected: []sql.Row{
					{types.OkResult{}},
				},
			},
			{
				Query:       "execute stmt;",
				ExpectedErr: sql.ErrMultiplePrimaryKeysDefined,
			},
			{
				Query: "show create table t;",
				Expected: []sql.Row{
					{"t", "CREATE TABLE `t` (\n" +
						"  `i` int NOT NULL,\n" +
						"  `j` int,\n" +
						"  PRIMARY KEY (`i`)\n" +
						") ENGINE=InnoDB DEFAULT CHARSET=utf8mb4 COLLATE=utf8mb4_0900_bin"},
				},
			},
			{
				Query: "prepare stmt from 'alter table t drop primary key';",
				Expected: []sql.Row{
					{types.OkResult{Info: plan.PrepareInfo{}}},
				},
			},
			{
				SkipResultCheckOnServerEngine: true,
				Query:                         "execute stmt;",
				Expected: []sql.Row{
					{types.OkResult{}},
				},
			},
			{
				Query:       "execute stmt;",
				ExpectedErr: sql.ErrCantDropFieldOrKey,
			},
			{
				Query: "show create table t;",
				Expected: []sql.Row{
					{"t", "CREATE TABLE `t` (\n" +
						"  `i` int NOT NULL,\n" +
						"  `j` int\n" +
						") ENGINE=InnoDB DEFAULT CHARSET=utf8mb4 COLLATE=utf8mb4_0900_bin"},
				},
			},

			{
				Query: "prepare stmt from 'alter table t add unique index idx (j)';",
				Expected: []sql.Row{
					{types.OkResult{Info: plan.PrepareInfo{}}},
				},
			},
			{
				SkipResultCheckOnServerEngine: true,
				Query:                         "execute stmt;",
				Expected: []sql.Row{
					{types.OkResult{}},
				},
			},
			{
				Query:       "execute stmt;",
				ExpectedErr: sql.ErrDuplicateKey,
			},
			{
				Query: "show create table t;",
				Expected: []sql.Row{
					{"t", "CREATE TABLE `t` (\n" +
						"  `i` int NOT NULL,\n" +
						"  `j` int,\n" +
						"  UNIQUE KEY `idx` (`j`)\n" +
						") ENGINE=InnoDB DEFAULT CHARSET=utf8mb4 COLLATE=utf8mb4_0900_bin"},
				},
			},
		},
	},
	{
		Name: "prepare alter table foreign key constraint",
		SetUpScript: []string{
			"create table parent (i int primary key);",
			"create table child (x int primary key);",
		},
		Assertions: []ScriptTestAssertion{
			{
				Query: "prepare stmt from 'alter table child add constraint fk foreign key (x) references parent(i)';",
				Expected: []sql.Row{
					{types.OkResult{Info: plan.PrepareInfo{}}},
				},
			},
			{
				SkipResultCheckOnServerEngine: true,
				Query:                         "execute stmt;",
				Expected: []sql.Row{
					{types.OkResult{}},
				},
			},
			{
				Query:       "execute stmt;",
				ExpectedErr: sql.ErrForeignKeyDuplicateName,
			},
			{
				Query: "show create table child;",
				Expected: []sql.Row{
					{"child", "CREATE TABLE `child` (\n" +
						"  `x` int NOT NULL,\n" +
						"  PRIMARY KEY (`x`),\n" +
						"  CONSTRAINT `fk` FOREIGN KEY (`x`) REFERENCES `parent` (`i`)\n" +
						") ENGINE=InnoDB DEFAULT CHARSET=utf8mb4 COLLATE=utf8mb4_0900_bin"},
				},
			},

			{
				Query: "prepare stmt from 'alter table child drop constraint fk';",
				Expected: []sql.Row{
					{types.OkResult{Info: plan.PrepareInfo{}}},
				},
			},
			{
				SkipResultCheckOnServerEngine: true,
				Query:                         "execute stmt;",
				Expected: []sql.Row{
					{types.OkResult{}},
				},
			},
			{
				Query:       "execute stmt;",
				ExpectedErr: sql.ErrUnknownConstraint,
			},
			{
				Query: "show create table child;",
				Expected: []sql.Row{
					{"child", "CREATE TABLE `child` (\n" +
						"  `x` int NOT NULL,\n" +
						"  PRIMARY KEY (`x`)\n" +
						") ENGINE=InnoDB DEFAULT CHARSET=utf8mb4 COLLATE=utf8mb4_0900_bin"},
				},
			},
		},
	},
	{
		Name: "prepare alter table check constraint",
		SetUpScript: []string{
			"create table t (i int);",
		},
		Assertions: []ScriptTestAssertion{
			{
				Query: "prepare stmt from 'alter table t add constraint chk check (i > 0)';",
				Expected: []sql.Row{
					{types.OkResult{Info: plan.PrepareInfo{}}},
				},
			},
			{
				SkipResultCheckOnServerEngine: true,
				Query:                         "execute stmt;",
				Expected: []sql.Row{
					{types.OkResult{}},
				},
			},
			{
				Query:       "execute stmt;",
				ExpectedErr: sql.ErrDuplicateCheckName,
			},
			{
				Query: "show create table t;",
				Expected: []sql.Row{
					{"t", "CREATE TABLE `t` (\n" +
						"  `i` int,\n" +
						"  CONSTRAINT `chk` CHECK ((`i` > 0))\n" +
						") ENGINE=InnoDB DEFAULT CHARSET=utf8mb4 COLLATE=utf8mb4_0900_bin"},
				},
			},

			{
				Query: "prepare stmt from 'alter table t drop check chk';",
				Expected: []sql.Row{
					{types.OkResult{Info: plan.PrepareInfo{}}},
				},
			},
			{
				// TODO: should return OkResult
				Query:    "execute stmt;",
				Expected: []sql.Row{},
			},
			{
				Query:       "execute stmt;",
				ExpectedErr: sql.ErrUnknownConstraint,
			},
			{
				Query: "show create table t;",
				Expected: []sql.Row{
					{"t", "CREATE TABLE `t` (\n" +
						"  `i` int\n" +
						") ENGINE=InnoDB DEFAULT CHARSET=utf8mb4 COLLATE=utf8mb4_0900_bin"},
				},
			},
		},
	},
	{
		Name: "prepare using user vars",
		SetUpScript: []string{
			"create table t (i int primary key);",
			"insert into t values (0), (1), (2);",
			"set @num = 123",
			"set @bad = 'bad'",
			"set @a = 'select * from t order by i'",
			"set @b = concat('select 1',' + 1')",
			"set @c = 'select 1 from dual limit ?'",
			"set @d = 'select @num'",
		},
		Assertions: []ScriptTestAssertion{
			{
				// non-existent vars is the same as preparing with NULL
				Query:          "prepare stmt from @asdf",
				ExpectedErrStr: "syntax error at position 5 near 'NULL'",
			},
			{
				Query:          "prepare stmt from @num",
				ExpectedErrStr: "syntax error at position 4 near '123'",
			},
			{
				Query:          "prepare stmt from @bad",
				ExpectedErrStr: "syntax error at position 4 near 'bad'",
			},
			{
				Query: "prepare stmt from @a",
				Expected: []sql.Row{
					{types.OkResult{Info: plan.PrepareInfo{}}},
				},
			},
			{
				Query: "execute stmt",
				Expected: []sql.Row{
					{0},
					{1},
					{2},
				},
			},
			{
				Query: "prepare stmt from @b",
				Expected: []sql.Row{
					{types.OkResult{Info: plan.PrepareInfo{}}},
				},
			},
			{
				Query: "execute stmt",
				Expected: []sql.Row{
					{2},
				},
			},
			{
				Query: "prepare stmt from @c",
				Expected: []sql.Row{
					{types.OkResult{Info: plan.PrepareInfo{}}},
				},
			},
			{
				Query: "execute stmt using @num",
				Expected: []sql.Row{
					{1},
				},
			},
			{
				Query: "prepare stmt from @d",
				Expected: []sql.Row{
					{types.OkResult{Info: plan.PrepareInfo{}}},
				},
			},
			{
				Query: "execute stmt",
				Expected: []sql.Row{
					{123},
				},
			},
		},
	},
	{
		Name: "Complex join query with foreign key constraints",
		SetUpScript: []string{
			"CREATE TABLE `users` (`id` int NOT NULL AUTO_INCREMENT, `username` varchar(255) NOT NULL, PRIMARY KEY (`id`));",
			"CREATE TABLE `tweet` ( `id` int NOT NULL AUTO_INCREMENT, `user_id` int NOT NULL, `content` text NOT NULL, `timestamp` bigint NOT NULL, PRIMARY KEY (`id`), KEY `tweet_user_id` (`user_id`), CONSTRAINT `0qpfesgd` FOREIGN KEY (`user_id`) REFERENCES `users` (`id`));",
			"INSERT INTO `users` (`id`,`username`) VALUES (1,'huey'), (2,'zaizee'), (3,'mickey');",
			"INSERT INTO `tweet` (`id`,`user_id`,`content`,`timestamp`) VALUES (1,1,'meow',1647463727), (2,1,'purr',1647463727), (3,2,'hiss',1647463727), (4,3,'woof',1647463727);",
			"set @u2 = 'u2';",
			"set @u3 = 'u3';",
			"set @u4 = 'u4';",
		},
		Assertions: []ScriptTestAssertion{
			{
				Query: "prepare s from 'SELECT `t1`.`username`, COUNT(`t1`.`id`) AS `ct` FROM ((SELECT `t2`.`id`, `t2`.`content`, `t3`.`username` FROM `tweet` AS `t2` INNER JOIN `users` AS `t3` ON (`t2`.`user_id` = `t3`.`id`) WHERE (`t3`.`username` = ?)) UNION (SELECT `t4`.`id`, `t4`.`content`, `t5`.`username` FROM `tweet` AS `t4` INNER JOIN `users` AS `t5` ON (`t4`.`user_id` = `t5`.`id`) WHERE (`t5`.`username` IN (?, ?)))) AS `t1` GROUP BY `t1`.`username` ORDER BY COUNT(`t1`.`id`) DESC'",
				Expected: []sql.Row{
					{types.OkResult{Info: plan.PrepareInfo{}}},
				},
			},
			{
				Query:    "execute s using @u3, @u2, @u4",
				Expected: []sql.Row{},
			},
		},
	},
	{
		// https://github.com/dolthub/dolthub-issues/issues/489
		Name: "Large character data",
		SetUpScript: []string{
			"CREATE TABLE `test` (`id` int NOT NULL AUTO_INCREMENT, `data` blob NOT NULL, PRIMARY KEY (`id`))",
		},
		Assertions: []ScriptTestAssertion{
			{
				Query: `INSERT INTO test (data) values (?)`,
				Bindings: map[string]sqlparser.Expr{
					// Vitess chooses VARBINARY as the bindvar type if the client sends CHAR data
					// If we change how Vitess interprets client bindvar types, we should update this test
					// Or better yet: have a test harness that uses the server directly
					"v1": sqlparser.NewStrVal([]byte(
						"abcdefghijklmnopqrstuvwxyzabcdefghijklmnopqrstuvwxyzabcdefghijklmnopqrstuvwxyzabcdefghijklmnopqrstuvwxyz" +
							"abcdefghijklmnopqrstuvwxyzabcdefghijklmnopqrstuvwxyzabcdefghijklmnopqrstuvwxyzabcdefghijklmnopqrstuvwxyz" +
							"abcdefghijklmnopqrstuvwxyzabcdefghijklmnopqrstuvwxyzabcdefghijklmnopqrstuvwxyzabcdefghijklmnopqrstuvwxyz" +
							"abcdefghijklmnopqrstuvwxyzabcdefghijklmnopqrstuvwxyzabcdefghijklmnopqrstuvwxyzabcdefghijklmnopqrstuvwxyz" +
							"abcdefghijklmnopqrstuvwxyzabcdefghijklmnopqrstuvwxyzabcdefghijklmnopqrstuvwxyzabcdefghijklmnopqrstuvwxyz" +
							"abcdefghijklmnopqrstuvwxyzabcdefghijklmnopqrstuvwxyzabcdefghijklmnopqrstuvwxyzabcdefghijklmnopqrstuvwxyz" +
							"abcdefghijklmnopqrstuvwxyzabcdefghijklmnopqrstuvwxyzabcdefghijklmnopqrstuvwxyzabcdefghijklmnopqrstuvwxyz" +
							"abcdefghijklmnopqrstuvwxyzabcdefghijklmnopqrstuvwxyzabcdefghijklmnopqrstuvwxyzabcdefghijklmnopqrstuvwxyz" +
							"abcdefghijklmnopqrstuvwxyzabcdefghijklmnopqrstuvwxyzabcdefghijklmnopqrstuvwxyzabcdefghijklmnopqrstuvwxyz" +
							"abcdefghijklmnopqrstuvwxyzabcdefghijklmnopqrstuvwxyzabcdefghijklmnopqrstuvwxyzabcdefghijklmnopqrstuvwxyz" +
							"abcdefghijklmnopqrstuvwxyzabcdefghijklmnopqrstuvwxyzabcdefghijklmnopqrstuvwxyzabcdefghijklmnopqrstuvwxyz" +
							"abcdefghijklmnopqrstuvwxyzabcdefghijklmnopqrstuvwxyzabcdefghijklmnopqrstuvwxyzabcdefghijklmnopqrstuvwxyz" +
							"")),
				},
				Expected: []sql.Row{{types.OkResult{
					RowsAffected: 1,
					InsertID:     1,
				}}},
			},
		},
	},
	// https://github.com/dolthub/dolt/issues/11907
	{
		Name: "prepare IN predicate with parameter and collation",
		SetUpScript: []string{
			"CREATE TABLE t (id INT PRIMARY KEY, label VARCHAR(96) CHARACTER SET utf8mb4 COLLATE utf8mb4_unicode_ci);",
			"INSERT INTO t VALUES (1, 'café'), (2, 'cafe'), (3, 'other');",
			"SET @val = 'cafe';",
		},
		Assertions: []ScriptTestAssertion{
			{
				Query:    "PREPARE stmt FROM 'SELECT id FROM t WHERE label IN (?) ORDER BY id';",
				Expected: []sql.Row{{types.OkResult{Info: plan.PrepareInfo{}}}},
			},
			{
				Query:    "EXECUTE stmt USING @val;",
				Expected: []sql.Row{{1}, {2}},
			},
		},
	},
	{
		// https://github.com/dolthub/dolt/issues/12794
		Name:    "SHOW INDEX with WHERE clause and prepared parameter",
		Dialect: "mysql",
		SetUpScript: []string{
			"CREATE TABLE k (id INT PRIMARY KEY, a INT, KEY ka (a));",
			"CREATE TABLE k16 (c1 INT PRIMARY KEY, c2 INT, c3 INT, c4 INT, c5 INT, c6 INT, c7 INT, c8 INT, c9 INT, c10 INT, c11 INT, c12 INT, c13 INT, c14 INT, c15 INT, c16 INT, KEY ka (c2));",
			"CREATE TABLE names (k VARCHAR(50));",
			"INSERT INTO names VALUES ('ka');",
			"SET @k1 = 'ka';",
			"SET @k2 = 'missing';",
		},
		Assertions: []ScriptTestAssertion{
			{
				Query:    "PREPARE stmt FROM 'SHOW INDEX FROM k WHERE key_name = ?';",
				Expected: []sql.Row{{types.OkResult{Info: plan.PrepareInfo{}}}},
			},
			{
				Query: "EXECUTE stmt USING @k1;",
				Expected: []sql.Row{
					{"k", 1, "ka", 1, "a", "A", 0, nil, nil, "YES", "BTREE", "", "", "YES", nil},
				},
			},
			{
				Query:    "EXECUTE stmt USING @k2;",
				Expected: []sql.Row{},
			},
			{
				Query: "SHOW INDEX FROM k WHERE key_name = ?",
				Bindings: map[string]sqlparser.Expr{
					"v1": sqlparser.NewStrVal([]byte("KA")),
				},
				Expected: []sql.Row{
					{"k", 1, "ka", 1, "a", "A", 0, nil, nil, "YES", "BTREE", "", "", "YES", nil},
				},
			},
			{
				Query: "SHOW INDEX FROM k WHERE key_name = ?",
				Bindings: map[string]sqlparser.Expr{
					"v1": sqlparser.NewStrVal([]byte("missing")),
				},
				Expected: []sql.Row{},
			},
			{
				Query: "SHOW INDEX FROM k WHERE Key_name IN (SELECT k FROM names)",
				Expected: []sql.Row{
					{"k", 1, "ka", 1, "a", "A", 0, nil, nil, "YES", "BTREE", "", "", "YES", nil},
				},
			},
			{
				Query: "SHOW INDEX FROM k16 WHERE Key_name IN (SELECT k FROM names)",
				Expected: []sql.Row{
					{"k16", 1, "ka", 1, "c2", "A", 0, nil, nil, "YES", "BTREE", "", "", "YES", nil},
				},
			},
			{
				Query: "SHOW INDEX FROM k WHERE EXISTS (SELECT 1 FROM names WHERE names.k = Key_name)",
				Expected: []sql.Row{
					{"k", 1, "ka", 1, "a", "A", 0, nil, nil, "YES", "BTREE", "", "", "YES", nil},
				},
			},
			{
				Query:       "SHOW INDEX FROM k WHERE bogus = 1",
				ExpectedErr: sql.ErrColumnNotFound,
			},
		},
	},
}
