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

package queries

import (
	"github.com/dolthub/go-mysql-server/sql"
	"github.com/dolthub/go-mysql-server/sql/plan"
	"github.com/dolthub/go-mysql-server/sql/types"
)

// ExpressionsScriptTests contains self-contained expressions script tests.
var ExpressionsScriptTests = []ScriptTest{
	{
		Name:    "<=> and row comparisons use the collation their operands resolve to",
		Dialect: "mysql",
		SetUpScript: []string{
			"CREATE TABLE names (pk INT PRIMARY KEY, a VARCHAR(60) COLLATE utf8mb4_0900_ai_ci, b VARCHAR(20) COLLATE utf8mb4_0900_ai_ci, x VARCHAR(20) COLLATE utf8mb4_0900_bin, n INT);",
			"INSERT INTO names VALUES (1, 'ab', 'AB', 'AB', 1), (2, 'cd', 'xx', 'cd', 2), (3, NULL, 'EF', NULL, 3);",
			"CREATE TABLE listed (pk INT PRIMARY KEY, b VARCHAR(20) COLLATE utf8mb4_0900_ai_ci, n INT);",
			"INSERT INTO listed VALUES (1, 'AB', 1), (2, 'CD', 2), (3, NULL, 3);",
		},
		Assertions: []ScriptTestAssertion{
			{
				Query:    "SELECT pk, a = b, a <=> b, b <=> a FROM names ORDER BY pk",
				Expected: []sql.Row{{1, true, true, true}, {2, false, false, false}, {3, nil, false, false}},
			},
			{
				Query:    "SELECT pk, a <=> x, x <=> a FROM names ORDER BY pk",
				Expected: []sql.Row{{1, false, false}, {2, true, true}, {3, true, true}},
			},
			{
				Query:    "SELECT pk, a <=> 'AB', a <=> 'AB' COLLATE utf8mb4_0900_bin FROM names ORDER BY pk",
				Expected: []sql.Row{{1, true, false}, {2, false, false}, {3, false, false}},
			},
			{
				Query:    "SELECT pk, (a, n) = (b, n), (a, n) <=> (b, n), (a, n) <> (b, n) FROM names ORDER BY pk",
				Expected: []sql.Row{{1, true, true, false}, {2, false, false, true}, {3, nil, false, nil}},
			},
			{
				Query:    "SELECT pk, (a, n) = ('AB', 1), (a, n) = ('AB' COLLATE utf8mb4_0900_bin, 1) FROM names ORDER BY pk",
				Expected: []sql.Row{{1, true, false}, {2, false, false}, {3, false, false}},
			},
			{
				Query:    "SELECT pk, (a, n) > (b, 0), (a, n) >= (b, n), (a, n) < (b, 9) FROM names ORDER BY pk",
				Expected: []sql.Row{{1, true, true, true}, {2, false, false, true}, {3, nil, nil, nil}},
			},
			{
				Query:    "SELECT pk, (a, (b, n)) = (b, (a, n)) FROM names WHERE a IS NOT NULL ORDER BY pk",
				Expected: []sql.Row{{1, true}, {2, false}},
			},
			{
				Query:    "SELECT pk, (a, n) IN ((b, n), ('zz', 9)), (a, n) IN (('AB', 1), ('CD', 2)), (a, n) NOT IN (('AB', 1)) FROM names ORDER BY pk",
				Expected: []sql.Row{{1, true, true, false}, {2, false, true, true}, {3, nil, false, true}},
			},
			{
				Query:    "SELECT pk FROM names WHERE (a, n) IN (SELECT b, n FROM listed) ORDER BY pk",
				Expected: []sql.Row{{1}, {2}},
			},
			{
				Query:    "SELECT pk, (a, n) = (SELECT b, n FROM listed WHERE listed.pk = names.pk) FROM names ORDER BY pk",
				Expected: []sql.Row{{1, true}, {2, true}, {3, nil}},
			},
		},
	},
	{
		// MySQL starts a comment at "--" only when whitespace or a control character follows it:
		// https://dev.mysql.com/doc/refman/8.4/en/ansi-diff-comments.html
		Name:    "-- starts a comment only before whitespace",
		Dialect: "mysql",
		SetUpScript: []string{
			"CREATE TABLE acct (id int primary key, bal int);",
			"INSERT INTO acct VALUES (1, 10), (2, 20), (3, 30);",
		},
		Assertions: []ScriptTestAssertion{
			{
				Query:    "UPDATE acct SET bal=5--1 WHERE id=1;",
				Expected: []sql.Row{{types.OkResult{RowsAffected: 1, Info: plan.UpdateInfo{Matched: 1, Updated: 1}}}},
			},
			{
				Query:    "SELECT * FROM acct ORDER BY id;",
				Expected: []sql.Row{{1, 6}, {2, 20}, {3, 30}},
			},
			{
				Query:    "SELECT 5---1, 5--(1), 1--1--1;",
				Expected: []sql.Row{{4, 6, 3}},
			},
			{
				Query:    "SELECT 5 -- 1\n+ 1;",
				Expected: []sql.Row{{6}},
			},
			{
				Query:    "SELECT 5 --\t1\n+ 1;",
				Expected: []sql.Row{{6}},
			},
			{
				Query:    "SELECT 5 --",
				Expected: []sql.Row{{5}},
			},
			{
				Query:       "SELECT 1\n---- a banner line",
				ExpectedErr: sql.ErrSyntaxError,
			},
		},
	},

	{
		Name:    "coalesce tests",
		Dialect: "mysql",
		SetUpScript: []string{
			"create table c select coalesce(NULL, 1);",
		},
		Assertions: []ScriptTestAssertion{
			{
				Query: "select * from c;",
				Expected: []sql.Row{
					{1},
				},
			},
			{
				Query: "select COLUMN_NAME, DATA_TYPE from INFORMATION_SCHEMA.COLUMNS where TABLE_NAME='c';",
				Expected: []sql.Row{
					{"coalesce(NULL, 1)", "int"},
				},
			},
			{
				// The result type holds the digits of every argument, not just the first and last.
				Query:           "select coalesce(NULL, 1000000, 1.5), coalesce(NULL, 1.5, 123.456), coalesce(NULL, 18446744073709551615, 1.5)",
				ExpectedColumns: sql.Schema{{Name: "coalesce(NULL, 1000000, 1.5)", Type: types.MustCreateColumnDecimalType(11, 1)}, {Name: "coalesce(NULL, 1.5, 123.456)", Type: types.MustCreateColumnDecimalType(6, 3)}, {Name: "coalesce(NULL, 18446744073709551615, 1.5)", Type: types.MustCreateColumnDecimalType(21, 1)}},
				Expected:        []sql.Row{{"1000000.0", "1.500", "18446744073709551615.0"}},
			},
		},
	},
	{
		Name: "different cases of function name should result in the same outcome",
		SetUpScript: []string{
			"create table t (b binary(2) primary key);",
		},
		Assertions: []ScriptTestAssertion{
			{
				Query:       "select hex(*) from t;",
				ExpectedErr: sql.ErrSyntaxError,
			},
			{
				Query:       "select HEX(*) from t;",
				ExpectedErr: sql.ErrSyntaxError,
			},
			{
				Query:       "select HeX(*) from t;",
				ExpectedErr: sql.ErrSyntaxError,
			},
		},
	},
	{
		Name:    "name_const queries",
		Dialect: "mysql",
		SetUpScript: []string{
			"create table t (i int primary key);",
			"insert into t values (1), (2), (3);",
		},
		Assertions: []ScriptTestAssertion{
			{
				Query: "select name_const(123, 123)",
				ExpectedColumns: sql.Schema{
					{Name: "123", Type: types.Int8, Nullable: false},
				},
				Expected: []sql.Row{
					{123},
				},
			},
			{
				Query: "select name_const('abc', 123)",
				ExpectedColumns: sql.Schema{
					{Name: "abc", Type: types.Int8, Nullable: false},
				},
				Expected: []sql.Row{
					{123},
				},
			},
			{
				Query: "select name_const('abc', 'abc')",
				ExpectedColumns: sql.Schema{
					{Name: "abc", Type: types.Text, Nullable: false},
				},
				Expected: []sql.Row{
					{"abc"},
				},
			},
			{
				Query: "select name_const(date '2000-01-02', 123)",
				ExpectedColumns: sql.Schema{
					{Name: "2000-01-02", Type: types.Int8, Nullable: false},
				},
				Expected: []sql.Row{
					{123},
				},
			},
			{
				Query:          "select name_const('abc', date '2001-02-03')",
				ExpectedErrStr: "Incorrect arguments to NAME_CONST",
			},

			{
				Query:          "select name_const('abc', 1+1)",
				ExpectedErrStr: "Incorrect arguments to NAME_CONST",
			},
			{
				Query:          "select name_const(1+1, 123)",
				ExpectedErrStr: "Incorrect arguments to NAME_CONST",
			},
			{
				Query:          "select name_const(i, 123) from t",
				ExpectedErrStr: "Incorrect arguments to NAME_CONST",
			},
			{
				Query:          "select name_const(123, i) from t",
				ExpectedErrStr: "Incorrect arguments to NAME_CONST",
			},
			{
				Query:          "select name_const()",
				ExpectedErrStr: "incorrect parameter count in the call to native function NAME_CONST",
			},
			{
				Query:          "select name_const(1)",
				ExpectedErrStr: "incorrect parameter count in the call to native function NAME_CONST",
			},
			{
				Query:          "select name_const(1, 2, 3)",
				ExpectedErrStr: "incorrect parameter count in the call to native function NAME_CONST",
			},
		},
	},
	{
		Name: "coalesce with system types",
		SetUpScript: []string{
			"create table t as select @@admin_port as port1, @@port as port2, COALESCE(@@admin_port, @@port) as\n port3;",
		},
		Assertions: []ScriptTestAssertion{
			{
				Query: "describe t;",
				Expected: []sql.Row{
					{"port1", "bigint", "YES", "", nil, ""},
					{"port2", "bigint", "YES", "", nil, ""},
					{"port3", "bigint", "YES", "", nil, ""},
				},
			},
		},
	},

	{
		Name:    "not expression optimization",
		Dialect: "mysql",
		SetUpScript: []string{
			"create table t (i int);",
			"insert into t values (123);",
		},
		Assertions: []ScriptTestAssertion{
			{
				Query: "select * from t where 1 = (not(not(i)))",
				Expected: []sql.Row{
					{123},
				},
			},
			{
				Query: "select * from t where true = (not(not(i)))",
				Expected: []sql.Row{
					{123},
				},
			},
			{
				Query: "select * from t where true = (not(not(i = 123)))",
				Expected: []sql.Row{
					{123},
				},
			},
			{
				Query: "select * from t where false = (not(not(i != 123)))",
				Expected: []sql.Row{
					{123},
				},
			},
			{
				Query: "select * from t where i != (false or i);",
				Expected: []sql.Row{
					{123},
				},
			},
			{
				Query: "select * from t where ((true and -1) >= 0);",
				Expected: []sql.Row{
					{123},
				},
			},
		},
	},
	{
		Name: "tinyint column does not restrict IF or IFNULL output",
		// https://github.com/dolthub/dolt/issues/9321
		SetUpScript: []string{
			"create table t0 (c0 tinyint);",
			"insert into t0 values (null);",
		},
		Assertions: []ScriptTestAssertion{
			{
				Query: "select ifnull(t0.c0, 128) as ref0 from t0",
				Expected: []sql.Row{
					{128},
				},
			},
			{
				Query:    "select if(t0.c0 = 1, t0.c0, 128) as ref0 from t0",
				Expected: []sql.Row{{128}},
			},
		},
	},
	{
		// https://github.com/dolthub/dolt/issues/10243
		Dialect: "mysql",
		Name:    "OR filters are simplified to correct type",
		SetUpScript: []string{
			"create table t0(c1 boolean)",
			"insert into t0 values (true)",
			"create table t1(c1 int)",
			"insert into t1 values (2)",
		},
		Assertions: []ScriptTestAssertion{
			{
				Query:    "select 1 from t0 where (19 or 's') != (7 != t0.c1);",
				Expected: []sql.Row{},
			},
			{
				Query:    "SELECT * FROM t1 WHERE NOT EXISTS (SELECT 1 FROM t0 WHERE ((((19)OR('s')))!=(((7)!=(t0.c1)))));",
				Expected: []sql.Row{{2}},
			},
		},
	},
	{
		Name: "Between filter",
		SetUpScript: []string{
			"create table test(x int, y int, z int);",
			`insert into test values
                     (null, 0, 0),
                     (1, null, 1),
                     (2, 2, null),
                     (3, 2, 4),
                     (4, 2, 3),
                     (5, 6, 7),
                     (6, 6, 5),
                     (7, 8, 7),
                     (8, 9, 7)`,
		},
		Assertions: []ScriptTestAssertion{
			{
				Query: `select x, y, z,
       						(x between y and z), (x between x and z), (x between y and x), (x between y and y),
       						(x between x and x) from test order by x`,
				Expected: []sql.Row{
					{nil, 0, 0, nil, nil, nil, nil, nil},
					{1, nil, 1, nil, true, nil, nil, true},
					{2, 2, nil, nil, nil, true, true, true},
					{3, 2, 4, true, true, true, false, true},
					{4, 2, 3, false, false, true, false, true},
					{5, 6, 7, false, true, false, false, true},
					{6, 6, 5, false, false, true, true, true},
					{7, 8, 7, false, true, false, false, true},
					{8, 9, 7, false, false, false, false, true},
				},
			},
			{
				Query:    "select x from test where (x between y and z) order by x",
				Expected: []sql.Row{{3}},
			},
			{
				Query:    "select x from test where (x between x and z) order by x",
				Expected: []sql.Row{{1}, {3}, {5}, {7}},
			},
			{
				Query:    "select x from test where (x between y and x) order by x",
				Expected: []sql.Row{{2}, {3}, {4}, {6}},
			},
			{
				Query:    "select x from test where (x between y and y) order by x",
				Expected: []sql.Row{{2}, {6}},
			},
			{
				Query:    "select x from test where (x between x and x) order by x",
				Expected: []sql.Row{{1}, {2}, {3}, {4}, {5}, {6}, {7}, {8}},
			},
		},
	},
	{
		Name:    "chained comparisons group left",
		Dialect: "mysql",
		Assertions: []ScriptTestAssertion{
			{
				Query:    "SELECT 1 < 2 = 1",
				Expected: []sql.Row{{true}},
			},
			{
				Query:    "SELECT (1,2) < (1,3) = 1",
				Expected: []sql.Row{{true}},
			},
		},
	},
	{
		Name:    "string functions of non-null arguments are nullable due to max_allowed_packet",
		Dialect: "mysql",
		SetUpScript: []string{
			"set session max_allowed_packet = 1024;",
			"set session sql_mode = '';",
			"create table big_parts (a varchar(600) not null, b varchar(600) not null, k int not null, s varchar(800) not null, q varchar(600) not null);",
			"insert into big_parts values (repeat('a', 600), repeat('b', 600), 1025, repeat('a', 800), repeat('''', 600));",
			"create table one_row (i int);",
			"insert into one_row values (1);",
		},
		Assertions: []ScriptTestAssertion{
			{
				Query:    "select length(a) from big_parts where not exists (select 1 from one_row where concat(big_parts.a, big_parts.b) = 'z');",
				Expected: []sql.Row{{600}},
			},
			{
				Query:    "select length(a) from big_parts where not exists (select 1 from one_row where concat_ws(',', big_parts.a, big_parts.b) = 'z');",
				Expected: []sql.Row{{600}},
			},
			{
				Query:    "select length(a) from big_parts where not exists (select 1 from one_row where repeat(big_parts.a, 2) = 'z');",
				Expected: []sql.Row{{600}},
			},
			{
				Query:    "select length(a) from big_parts where not exists (select 1 from one_row where lpad(big_parts.a, 1025, 'x') = 'z');",
				Expected: []sql.Row{{600}},
			},
			{
				Query:    "select length(a) from big_parts where not exists (select 1 from one_row where rpad(big_parts.a, 1025, 'x') = 'z');",
				Expected: []sql.Row{{600}},
			},
			{
				Query:    "select length(a) from big_parts where not exists (select 1 from one_row where space(big_parts.k) = 'z');",
				Expected: []sql.Row{{600}},
			},
			{
				Query:    "select length(a) from big_parts where not exists (select 1 from one_row where replace(big_parts.a, 'a', 'bb') = 'z');",
				Expected: []sql.Row{{600}},
			},
			{
				Query:    "select length(a) from big_parts where not exists (select 1 from one_row where insert(big_parts.a, 1, 0, big_parts.b) = 'z');",
				Expected: []sql.Row{{600}},
			},
			{
				Query:    "select length(a) from big_parts where not exists (select 1 from one_row where to_base64(big_parts.s) = 'z');",
				Expected: []sql.Row{{600}},
			},
			{
				Query:    "select length(a) from big_parts where not exists (select 1 from one_row where quote(big_parts.q) = 'z');",
				Expected: []sql.Row{{600}},
			},
			{
				Query:    "select length(a) from big_parts where not exists (select 1 from one_row where export_set(big_parts.k, big_parts.a, big_parts.b, ',', 2) = 'z');",
				Expected: []sql.Row{{600}},
			},
			{
				Query:            "create table concat_result as select concat(a, b) as c from big_parts;",
				SkipResultsCheck: true,
			},
			{
				Query:    "select c from concat_result;",
				Expected: []sql.Row{{nil}},
			},
			{
				Query:            "create table concat_ws_result as select concat_ws(',', a, b) as c from big_parts;",
				SkipResultsCheck: true,
			},
			{
				Query:    "select c from concat_ws_result;",
				Expected: []sql.Row{{nil}},
			},
			{
				Query:            "create table repeat_result as select repeat(a, 2) as c from big_parts;",
				SkipResultsCheck: true,
			},
			{
				Query:    "select c from repeat_result;",
				Expected: []sql.Row{{nil}},
			},
			{
				Query:            "create table lpad_result as select lpad(a, 1025, 'x') as c from big_parts;",
				SkipResultsCheck: true,
			},
			{
				Query:    "select c from lpad_result;",
				Expected: []sql.Row{{nil}},
			},
			{
				Query:            "create table rpad_result as select rpad(a, 1025, 'x') as c from big_parts;",
				SkipResultsCheck: true,
			},
			{
				Query:    "select c from rpad_result;",
				Expected: []sql.Row{{nil}},
			},
			{
				Query:            "create table space_result as select space(k) as c from big_parts;",
				SkipResultsCheck: true,
			},
			{
				Query:    "select c from space_result;",
				Expected: []sql.Row{{nil}},
			},
			{
				Query:            "create table replace_result as select replace(a, 'a', 'bb') as c from big_parts;",
				SkipResultsCheck: true,
			},
			{
				Query:    "select c from replace_result;",
				Expected: []sql.Row{{nil}},
			},
			{
				Query:            "create table insert_result as select insert(a, 1, 0, b) as c from big_parts;",
				SkipResultsCheck: true,
			},
			{
				Query:    "select c from insert_result;",
				Expected: []sql.Row{{nil}},
			},
			{
				Query:            "create table to_base64_result as select to_base64(s) as c from big_parts;",
				SkipResultsCheck: true,
			},
			{
				Query:    "select c from to_base64_result;",
				Expected: []sql.Row{{nil}},
			},
			{
				Query:            "create table quote_result as select quote(q) as c from big_parts;",
				SkipResultsCheck: true,
			},
			{
				Query:    "select c from quote_result;",
				Expected: []sql.Row{{nil}},
			},
			{
				Query:            "create table export_set_result as select export_set(k, a, b, ',', 2) as c from big_parts;",
				SkipResultsCheck: true,
			},
			{
				Query:    "select c from export_set_result;",
				Expected: []sql.Row{{nil}},
			},
		},
	},
	{
		// https://github.com/dolthub/dolt/issues/12514
		Name:    "string functions respect max_allowed_packet",
		Dialect: "mysql",
		SetUpScript: []string{
			"set session max_allowed_packet = 1024;",
			"set session sql_mode = 'STRICT_TRANS_TABLES,NO_ENGINE_SUBSTITUTION';",
			"create table max_packet_t (pk int primary key, v text);",
		},
		Assertions: []ScriptTestAssertion{
			{
				Query:                           "select length(space(1024)), length(space(1025));",
				Expected:                        []sql.Row{{1024, nil}},
				ExpectedWarning:                 1301,
				ExpectedWarningsCount:           1,
				ExpectedWarningMessageSubstring: "Result of space() was larger than max_allowed_packet (1024) - truncated",
			},
			{
				Query:                           "select space(1e308);",
				Expected:                        []sql.Row{{nil}},
				ExpectedWarning:                 1301,
				ExpectedWarningsCount:           1,
				ExpectedWarningMessageSubstring: "Result of space() was larger than max_allowed_packet (1024) - truncated",
			},
			{
				Query:                           "select space(281474976710657), space(281474976710656);",
				Expected:                        []sql.Row{{nil, nil}},
				ExpectedWarning:                 1301,
				ExpectedWarningsCount:           2,
				ExpectedWarningMessageSubstring: "Result of space() was larger than max_allowed_packet (1024) - truncated",
			},
			{
				Query:                           "select length(repeat('x', 1024)), length(repeat('x', 1025));",
				Expected:                        []sql.Row{{1024, nil}},
				ExpectedWarning:                 1301,
				ExpectedWarningsCount:           1,
				ExpectedWarningMessageSubstring: "Result of repeat() was larger than max_allowed_packet (1024) - truncated",
			},
			{
				Query:                           "select repeat('x', 2147483647);",
				Expected:                        []sql.Row{{nil}},
				ExpectedWarning:                 1301,
				ExpectedWarningsCount:           1,
				ExpectedWarningMessageSubstring: "Result of repeat() was larger than max_allowed_packet (1024) - truncated",
			},
			{
				Query:                           "select length(lpad('x', 1024, 'y')), length(lpad('x', 1025, 'y'));",
				Expected:                        []sql.Row{{1024, nil}},
				ExpectedWarning:                 1301,
				ExpectedWarningsCount:           1,
				ExpectedWarningMessageSubstring: "Result of lpad() was larger than max_allowed_packet (1024) - truncated",
			},
			{
				Query:                           "select lpad('x', 1e308, 'y'), rpad('x', 1e308, 'y');",
				Expected:                        []sql.Row{{nil, nil}},
				ExpectedWarning:                 1301,
				ExpectedWarningsCount:           2,
				ExpectedWarningMessageSubstring: "was larger than max_allowed_packet (1024) - truncated",
			},
			{
				Query:                           "select length(rpad('x', 1024, 'y')), length(rpad('x', 1025, 'y'));",
				Expected:                        []sql.Row{{1024, nil}},
				ExpectedWarning:                 1301,
				ExpectedWarningsCount:           1,
				ExpectedWarningMessageSubstring: "Result of rpad() was larger than max_allowed_packet (1024) - truncated",
			},
			{
				Query:                           "select length(concat(repeat('x', 1000), repeat('y', 24))), length(concat(repeat('x', 1000), repeat('y', 25)));",
				Expected:                        []sql.Row{{1024, nil}},
				ExpectedWarning:                 1301,
				ExpectedWarningsCount:           1,
				ExpectedWarningMessageSubstring: "Result of concat() was larger than max_allowed_packet (1024) - truncated",
			},
			{
				Query:                           "select length(concat(repeat('é', 500), repeat('é', 12))), length(concat(repeat('é', 512), 'x'));",
				Expected:                        []sql.Row{{1024, nil}},
				ExpectedWarning:                 1301,
				ExpectedWarningsCount:           1,
				ExpectedWarningMessageSubstring: "Result of concat() was larger than max_allowed_packet (1024) - truncated",
			},
			{
				Query:                           "select length(concat_ws(',', repeat('x', 511), repeat('y', 512))), length(concat_ws(',', repeat('x', 512), repeat('y', 512)));",
				Expected:                        []sql.Row{{1024, nil}},
				ExpectedWarning:                 1301,
				ExpectedWarningsCount:           1,
				ExpectedWarningMessageSubstring: "Result of concat_ws() was larger than max_allowed_packet (1024) - truncated",
			},
			{
				Query:    "select length(concat_ws(',', repeat('x', 512), null, repeat('y', 511))), concat_ws(null, repeat('x', 1000), repeat('y', 1000));",
				Expected: []sql.Row{{1024, nil}},
			},
			{
				Query:                           "select concat(repeat('x', 1000), repeat('y', 1000), null), concat(repeat('x', 1000), null, repeat('y', 1000));",
				Expected:                        []sql.Row{{nil, nil}},
				ExpectedWarning:                 1301,
				ExpectedWarningsCount:           1,
				ExpectedWarningMessageSubstring: "Result of concat() was larger than max_allowed_packet (1024) - truncated",
			},
			{
				Query:          "insert into max_packet_t values (3, concat(repeat('x', 1000), repeat('y', 25)));",
				ExpectedErrStr: "Result of concat() was larger than max_allowed_packet (1024) - truncated",
			},
			{
				Query:                           "select length(replace(repeat('a', 512), 'a', 'bb')), length(replace(concat(repeat('a', 512), 'c'), 'a', 'bb'));",
				Expected:                        []sql.Row{{1024, nil}},
				ExpectedWarning:                 1301,
				ExpectedWarningsCount:           1,
				ExpectedWarningMessageSubstring: "Result of replace() was larger than max_allowed_packet (1024) - truncated",
			},
			{
				Query:          "insert into max_packet_t values (3, replace(repeat('a', 600), 'a', 'bb'));",
				ExpectedErrStr: "Result of replace() was larger than max_allowed_packet (1024) - truncated",
			},
			{
				Query:                           "select length(insert(repeat('a', 512), 1, 0, repeat('b', 512))), length(insert(repeat('a', 512), 1, 0, repeat('b', 513)));",
				Expected:                        []sql.Row{{1024, nil}},
				ExpectedWarning:                 1301,
				ExpectedWarningsCount:           1,
				ExpectedWarningMessageSubstring: "Result of insert() was larger than max_allowed_packet (1024) - truncated",
			},
			{
				Query:          "insert into max_packet_t values (3, insert(repeat('a', 512), 1, 0, repeat('b', 513)));",
				ExpectedErrStr: "Result of insert() was larger than max_allowed_packet (1024) - truncated",
			},
			{
				Query:                           "select length(to_base64(repeat('a', 756))), length(to_base64(repeat('a', 757)));",
				Expected:                        []sql.Row{{1021, nil}},
				ExpectedWarning:                 1301,
				ExpectedWarningsCount:           1,
				ExpectedWarningMessageSubstring: "Result of to_base64() was larger than max_allowed_packet (1024) - truncated",
			},
			{
				Query:          "insert into max_packet_t values (3, to_base64(repeat('a', 757)));",
				ExpectedErrStr: "Result of to_base64() was larger than max_allowed_packet (1024) - truncated",
			},
			{
				Query:                           "select length(quote(repeat('a', 1022))), length(quote(repeat('a', 1023)));",
				Expected:                        []sql.Row{{1024, nil}},
				ExpectedWarning:                 1301,
				ExpectedWarningsCount:           1,
				ExpectedWarningMessageSubstring: "Result of quote() was larger than max_allowed_packet (1024) - truncated",
			},
			{
				Query:                           "select length(quote(repeat('''', 511))), length(quote(repeat('''', 512)));",
				Expected:                        []sql.Row{{1024, nil}},
				ExpectedWarning:                 1301,
				ExpectedWarningsCount:           1,
				ExpectedWarningMessageSubstring: "Result of quote() was larger than max_allowed_packet (1024) - truncated",
			},
			{
				Query:          "insert into max_packet_t values (3, quote(repeat('''', 512)));",
				ExpectedErrStr: "Result of quote() was larger than max_allowed_packet (1024) - truncated",
			},
			{
				Query:                           "select length(export_set(1, repeat('a', 511), repeat('b', 511), ',,', 2)), length(export_set(1, repeat('a', 511), repeat('b', 511), ',,,', 2));",
				Expected:                        []sql.Row{{1024, nil}},
				ExpectedWarning:                 1301,
				ExpectedWarningsCount:           1,
				ExpectedWarningMessageSubstring: "Result of export_set() was larger than max_allowed_packet (1024) - truncated",
			},
			{
				Query:          "insert into max_packet_t values (3, export_set(1, repeat('a', 511), repeat('b', 511), ',,,', 2));",
				ExpectedErrStr: "Result of export_set() was larger than max_allowed_packet (1024) - truncated",
			},
			{
				Query:                           "select length(cast('abc' as binary(1024))), length(cast('abc' as binary(1025)));",
				Expected:                        []sql.Row{{1024, nil}},
				ExpectedWarning:                 1301,
				ExpectedWarningsCount:           1,
				ExpectedWarningMessageSubstring: "Result of cast_as_binary() was larger than max_allowed_packet (1024) - truncated",
			},
			{
				Query:                           "select length(cast('abc' as binary(4294967295))), length(convert('abc', binary(4294967295)));",
				Expected:                        []sql.Row{{nil, nil}},
				ExpectedWarning:                 1301,
				ExpectedWarningsCount:           2,
				ExpectedWarningMessageSubstring: "Result of cast_as_binary() was larger than max_allowed_packet (1024) - truncated",
			},
			{
				Query:                           "select length(cast('abc' as char(1024))), length(cast('abc' as char(1025)));",
				Expected:                        []sql.Row{{3, nil}},
				ExpectedWarning:                 1301,
				ExpectedWarningsCount:           1,
				ExpectedWarningMessageSubstring: "Result of cast_as_char() was larger than max_allowed_packet (1024) - truncated",
			},
			{
				Query:                           "select length(cast('abc' as char(1073741823))), length(cast('abc' as nchar(1431655765)));",
				Expected:                        []sql.Row{{nil, nil}},
				ExpectedWarning:                 1301,
				ExpectedWarningsCount:           2,
				ExpectedWarningMessageSubstring: "Result of cast_as_char() was larger than max_allowed_packet (1024) - truncated",
			},
			{
				Query:                           "select length(cast('abc' as char(1073741824) character set latin1));",
				Expected:                        []sql.Row{{nil}},
				ExpectedWarning:                 1301,
				ExpectedWarningsCount:           1,
				ExpectedWarningMessageSubstring: "Result of cast_as_char() was larger than max_allowed_packet (1024) - truncated",
			},
			{
				Query:                           "select cast(null as binary(1025)), cast(null as char(1025));",
				Expected:                        []sql.Row{{nil, nil}},
				ExpectedWarning:                 1301,
				ExpectedWarningsCount:           2,
				ExpectedWarningMessageSubstring: "was larger than max_allowed_packet (1024) - truncated",
			},
			{
				Query:                 "select cast(v as binary(1025)) from max_packet_t;",
				Expected:              []sql.Row{},
				ExpectedWarningsCount: 0,
			},
			{
				Query:       "select cast('abc' as binary(4294967296));",
				ExpectedErr: sql.ErrTooBigDisplayWidth,
			},
			{
				Query:       "select cast('abc' as binary(99999999999999999999));",
				ExpectedErr: sql.ErrTooBigDisplayWidth,
			},
			{
				Query:       "select cast('abc' as char(1073741824));",
				ExpectedErr: sql.ErrIntegerOutOfRange,
			},
			{
				Query:          "insert into max_packet_t values (1, cast('abc' as binary(1025)));",
				ExpectedErrStr: "Result of cast_as_binary() was larger than max_allowed_packet (1024) - truncated",
			},
			{
				Query:          "insert into max_packet_t values (1, cast('abc' as char(1025)));",
				ExpectedErrStr: "Result of cast_as_char() was larger than max_allowed_packet (1024) - truncated",
			},
			{
				Query:          "insert into max_packet_t values (1, space(1e308));",
				ExpectedErrStr: "Result of space() was larger than max_allowed_packet (1024) - truncated",
			},
			{
				Query:          "insert into max_packet_t select 1, space(1e308);",
				ExpectedErrStr: "Result of space() was larger than max_allowed_packet (1024) - truncated",
			},
			{
				Query:    "select count(*) from max_packet_t;",
				Expected: []sql.Row{{0}},
			},
			{
				Query:                           "insert ignore into max_packet_t values (1, space(1e308));",
				Expected:                        []sql.Row{{types.NewOkResult(1)}},
				ExpectedWarning:                 1301,
				ExpectedWarningsCount:           1,
				ExpectedWarningMessageSubstring: "Result of space() was larger than max_allowed_packet (1024) - truncated",
			},
			{
				Query:          "update max_packet_t set v = space(1e308) where pk = 1;",
				ExpectedErrStr: "Result of space() was larger than max_allowed_packet (1024) - truncated",
			},
			{
				Query:          "update max_packet_t set v = cast('abc' as binary(1025)) where pk = 1;",
				ExpectedErrStr: "Result of cast_as_binary() was larger than max_allowed_packet (1024) - truncated",
			},
			{
				Query:          "insert into max_packet_t values (1, 'ok') on duplicate key update v = space(1e308);",
				ExpectedErrStr: "Result of space() was larger than max_allowed_packet (1024) - truncated",
			},
			{
				Query:                           "update ignore max_packet_t set v = space(1e308) where pk = 1;",
				Expected:                        []sql.Row{{types.OkResult{Info: plan.UpdateInfo{Matched: 1}}}},
				ExpectedWarning:                 1301,
				ExpectedWarningsCount:           1,
				ExpectedWarningMessageSubstring: "Result of space() was larger than max_allowed_packet (1024) - truncated",
			},
			{
				Query:                           "update ignore max_packet_t set v = cast('abc' as binary(1025)) where pk = 1;",
				Expected:                        []sql.Row{{types.OkResult{Info: plan.UpdateInfo{Matched: 1}}}},
				ExpectedWarning:                 1301,
				ExpectedWarningsCount:           1,
				ExpectedWarningMessageSubstring: "Result of cast_as_binary() was larger than max_allowed_packet (1024) - truncated",
			},
			{
				Query:    "set session sql_mode = '';",
				Expected: []sql.Row{{types.NewOkResult(0)}},
			},
			{
				Query:                           "insert into max_packet_t values (2, space(1e308));",
				Expected:                        []sql.Row{{types.NewOkResult(1)}},
				ExpectedWarning:                 1301,
				ExpectedWarningsCount:           1,
				ExpectedWarningMessageSubstring: "Result of space() was larger than max_allowed_packet (1024) - truncated",
			},
			{
				Query:                           "update max_packet_t set v = space(1e308) where pk = 2;",
				Expected:                        []sql.Row{{types.OkResult{Info: plan.UpdateInfo{Matched: 1}}}},
				ExpectedWarning:                 1301,
				ExpectedWarningsCount:           1,
				ExpectedWarningMessageSubstring: "Result of space() was larger than max_allowed_packet (1024) - truncated",
			},
			{
				Query:    "select pk, v is null from max_packet_t order by pk;",
				Expected: []sql.Row{{1, true}, {2, true}},
			},
		},
	},
	{
		// https://github.com/dolthub/dolt/issues/12684
		Name:    "star arguments in scalar function calls",
		Dialect: "mysql",
		SetUpScript: []string{
			"create table t (i int primary key);",
			"insert into t values (1);",
		},
		Assertions: []ScriptTestAssertion{
			{
				Query:       "SELECT ABS(*)",
				ExpectedErr: sql.ErrSyntaxError,
			},
			{
				Query:       "SELECT LEFT(*, 1)",
				ExpectedErr: sql.ErrSyntaxError,
			},
			{
				Query:       "SELECT COALESCE(*)",
				ExpectedErr: sql.ErrSyntaxError,
			},
			{
				Query:       "SELECT ST_GEOHASH(*, 0, 0)",
				ExpectedErr: sql.ErrSyntaxError,
			},
			{
				Query:       "SELECT ABS(*) FROM t",
				ExpectedErr: sql.ErrSyntaxError,
			},
			{
				Query:       "SELECT ABS(t.*) FROM t",
				ExpectedErr: sql.ErrSyntaxError,
			},
		},
	},
	{
		Name:    "IF, IFNULL and CASE read a system variable's type in either argument",
		Dialect: "mysql",
		Assertions: []ScriptTestAssertion{
			{
				Query:    "select if(false, 1, @@max_join_size), case when false then 1 else @@max_join_size end, if(true, @@max_join_size, 1);",
				Expected: []sql.Row{{"18446744073709551615", "18446744073709551615", "18446744073709551615"}},
			},
		},
	},
}
