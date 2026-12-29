// Copyright 2023 Dolthub, Inc.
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
	"time"

	"github.com/dolthub/go-mysql-server/sql"
	"github.com/dolthub/go-mysql-server/sql/types"
)

var ViewScripts = []ScriptTest{
	{
		Name: "existing views",
		SetUpScript: []string{
			"create view v as select 1;",
			"create table t (i int);",
			"insert into t values (1);",
		},
		Assertions: []ScriptTestAssertion{
			{
				Query: "create view if not exists v as select 2;",
				Expected: []sql.Row{
					{types.NewOkResult(0)},
				},
			},
			{
				Query:    "select * from v;",
				Expected: []sql.Row{{1}},
			},
			{
				Query: "create view if not exists t as select 2;",
				Expected: []sql.Row{
					{types.NewOkResult(0)},
				},
			},
			{
				Query:    "select * from t;",
				Expected: []sql.Row{{1}},
			},
		},
	},
	{
		Name: "can't create view with same name as existing table",
		SetUpScript: []string{
			"create table t (i int);",
		},
		Assertions: []ScriptTestAssertion{
			{
				Query:       "create view t as select 1",
				ExpectedErr: sql.ErrTableAlreadyExists,
			},
		},
	},
	{
		Name: "can't create table with same name as existing view",
		SetUpScript: []string{
			"create view t as select 1",
		},
		Assertions: []ScriptTestAssertion{
			{
				Query:       "create table t (i int);",
				ExpectedErr: sql.ErrTableAlreadyExists,
			},
		},
	},
	{
		Name: "multi database view",
		SetUpScript: []string{
			"Create database base;",
			"Create table base.xy (x int primary key, y int);",
			"Insert into base.xy values (1, 2);",
			"Create database live;",
			"create view live.xy as select base.xy.x AS x, base.xy.y AS y from base.xy;",
		},
		Assertions: []ScriptTestAssertion{
			{
				Query:    "SELECT database()",
				Expected: []sql.Row{{"mydb"}},
			},
			{
				Query:    "SELECT * from live.xy;",
				Expected: []sql.Row{{1, 2}},
			},
		},
	},
	{
		Name: "view of join with projections",
		SetUpScript: []string{
			`
CREATE TABLE tab1 (
  pk int NOT NULL,
  col0 int,
  col1 float,
  col2 text,
  col3 int,
  col4 float,
  col5 text,
  PRIMARY KEY (pk),
  KEY idx_tab1_0 (col0),
  KEY idx_tab1_1 (col1),
  KEY idx_tab1_3 (col3),
  KEY idx_tab1_4 (col4)
)`,
			"insert into tab1 values (6, 0, 52.14, 'jxmel', 22, 2.27, 'pzxbn')",
		},
		Assertions: []ScriptTestAssertion{
			{
				Query:    "CREATE VIEW view_2_tab1_157 AS SELECT pk, col0 FROM tab1 WHERE NOT ((col0 IN (SELECT col3 FROM tab1 WHERE ((col0 IS NULL) OR col3 > 5 OR col3 <= 50 OR col1 < 83.11))) OR col0 > 75)",
				Expected: []sql.Row{{types.OkResult{}}},
			},
			{
				Query:    "select pk, col0 from view_2_tab1_157",
				Expected: []sql.Row{{6, 0}},
			},
		},
	},
	{
		Name: "view with expression name",
		SetUpScript: []string{
			`create view v as select 2+2`,
		},
		Assertions: []ScriptTestAssertion{
			{
				Query:    "SELECT * from v;",
				Expected: []sql.Row{{4}},
				ExpectedColumns: sql.Schema{
					{
						Name: "2+2",
						Type: types.Int64,
					},
				},
			},
		},
	},
	{
		Name: "view with column names",
		SetUpScript: []string{
			`CREATE TABLE xy (x int primary key, y int);`,
			`create view v_today(today) as select CURRENT_DATE()`,
			`CREATE VIEW xyv (u,v) AS SELECT * from xy;`,
		},
		Assertions: []ScriptTestAssertion{
			{
				Query:    "SELECT * from xyv;",
				Expected: []sql.Row{},
				ExpectedColumns: sql.Schema{
					{
						Name: "u",
						Type: types.Int32,
					},
					{
						Name: "v",
						Type: types.Int32,
					},
				},
			},
			{
				Query: "SELECT * from v_today;",
				ExpectedColumns: sql.Schema{
					{
						Name: "today",
						Type: types.Date,
					},
				},
			},
			{
				Dialect:  "mysql",
				Query:    "select data_type from information_schema.columns where table_name = 'v_today';",
				Expected: []sql.Row{{"date"}},
			},
			{
				Query:       "CREATE VIEW xyv (u) AS SELECT * from xy;",
				ExpectedErr: sql.ErrInvalidColumnNumber,
			},
		},
	},
	{
		// https://github.com/dolthub/dolt/issues/10741
		Name: "view with explicit column list renames literal columns",
		SetUpScript: []string{
			`CREATE TABLE t (id int primary key, name varchar(10));`,
			`INSERT INTO t VALUES (1, 'alice'), (2, 'bob');`,
			`CREATE VIEW v (id, name, tag) AS SELECT id, name, 'abc' FROM t;`,
			`CREATE VIEW v_renamed (id, name, status) AS SELECT id, name, 'active' FROM t;`,
		},
		Assertions: []ScriptTestAssertion{
			{
				Query: "SELECT * FROM v;",
				Expected: []sql.Row{
					{1, "alice", "abc"},
					{2, "bob", "abc"},
				},
			},
			{
				Query: "SELECT v.tag FROM v WHERE v.tag = 'abc';",
				Expected: []sql.Row{
					{"abc"},
					{"abc"},
				},
			},
			{
				Query: "SELECT tag FROM v WHERE tag = 'abc';",
				Expected: []sql.Row{
					{"abc"},
					{"abc"},
				},
			},
			{
				Query:    "SELECT * FROM v WHERE v.tag = 'xyz';",
				Expected: []sql.Row{},
			},
			{
				Query: "SELECT v.abc FROM v;",
				// The explicit column list names this column 'tag', so 'abc' (the literal value) is not accessible.
				ExpectedErr: sql.ErrTableColumnNotFound,
			},
			{
				Query: "SELECT v_renamed.status FROM v_renamed WHERE v_renamed.status = 'active';",
				// The explicit column list names this column 'status', while the literal value is 'active'.
				Expected: []sql.Row{
					{"active"},
					{"active"},
				},
			},
			{
				Query:       "SELECT v_renamed.active FROM v_renamed;",
				ExpectedErr: sql.ErrTableColumnNotFound,
			},
			{
				Query: "SELECT column_name FROM information_schema.columns WHERE table_name = 'v' AND table_schema = database() ORDER BY ordinal_position;",
				Expected: []sql.Row{
					{"id"},
					{"name"},
					{"tag"},
				},
			},
		},
	},
	{
		Name: "view with explicit column list supports various literal and expression types",
		SetUpScript: []string{
			`CREATE VIEW v (str_col, int_col, decimal_col, float_col, null_col, bool_col, hex_col, bit_col, func_col, expr_col) AS SELECT 'abc', 1, 1.5, 1.5e0, NULL, TRUE, 0x41, b'1010', abs(-5), 1 + 1;`,
		},
		Assertions: []ScriptTestAssertion{
			{
				Query:    "SELECT * FROM v;",
				Expected: []sql.Row{{"abc", 1, "1.5", float64(1.5), nil, true, []byte{0x41}, uint64(10), 5, 2}},
			},
			{
				Query:    "SELECT v.str_col FROM v WHERE v.str_col = 'abc';",
				Expected: []sql.Row{{"abc"}},
			},
			{
				Query:    "SELECT str_col FROM v WHERE str_col = 'abc';",
				Expected: []sql.Row{{"abc"}},
			},
			{
				Query:    "SELECT int_col FROM v WHERE int_col = 1;",
				Expected: []sql.Row{{1}},
			},
			{
				Query:    "SELECT decimal_col FROM v WHERE decimal_col = 1.5;",
				Expected: []sql.Row{{"1.5"}},
			},
			{
				Query:    "SELECT float_col FROM v WHERE float_col = 1.5e0;",
				Expected: []sql.Row{{float64(1.5)}},
			},
			{
				Query:    "SELECT null_col FROM v WHERE null_col IS NULL;",
				Expected: []sql.Row{{nil}},
			},
			{
				Query:    "SELECT bool_col FROM v WHERE bool_col = TRUE;",
				Expected: []sql.Row{{true}},
			},
			{
				Query:    "SELECT hex_col FROM v;",
				Expected: []sql.Row{{[]byte{0x41}}},
			},
			{
				Query:    "SELECT bit_col FROM v;",
				Expected: []sql.Row{{uint64(10)}},
			},
			{
				Query:    "SELECT func_col FROM v WHERE func_col = 5;",
				Expected: []sql.Row{{5}},
			},
			{
				Query:    "SELECT expr_col FROM v WHERE expr_col = 2;",
				Expected: []sql.Row{{2}},
			},
			{
				Query: "SELECT column_name FROM information_schema.columns WHERE table_name = 'v' AND table_schema = database() ORDER BY ordinal_position;",
				Expected: []sql.Row{
					{"str_col"},
					{"int_col"},
					{"decimal_col"},
					{"float_col"},
					{"null_col"},
					{"bool_col"},
					{"hex_col"},
					{"bit_col"},
					{"func_col"},
					{"expr_col"},
				},
			},
		},
	},
	{
		Name: "view with numeric column name supports dotted and backtick access",
		SetUpScript: []string{
			"CREATE VIEW v AS SELECT 'abc', 1, 123, 1 AS `2b`, 1.5, 1.5e0, NULL, TRUE, 0x41, b'1010', abs(1), 1 + 1;",
		},
		Assertions: []ScriptTestAssertion{
			{
				Query:    "SELECT v.abc FROM v;",
				Expected: []sql.Row{{"abc"}},
			},
			{
				Query:    "SELECT v.`abc` FROM v;",
				Expected: []sql.Row{{"abc"}},
			},
			{
				Query:    "SELECT v.1 FROM v;",
				Expected: []sql.Row{{1}},
			},
			{
				Query:    "SELECT v.`1` FROM v;",
				Expected: []sql.Row{{1}},
			},
			{
				Query:    "SELECT v.123 FROM v;",
				Expected: []sql.Row{{123}},
			},
			{
				Query:    "SELECT v.`123` FROM v;",
				Expected: []sql.Row{{123}},
			},
			{
				Query:    "SELECT v.2b FROM v;",
				Expected: []sql.Row{{1}},
			},
			{
				Query:    "SELECT v.`2b` FROM v;",
				Expected: []sql.Row{{1}},
			},
			{
				Query:    "SELECT v.`1.5` FROM v;",
				Expected: []sql.Row{{"1.5"}},
			},
			{
				Query:    "SELECT v.`1.5e0` FROM v;",
				Expected: []sql.Row{{float64(1.5)}},
			},
			{
				Query:    "SELECT v.NULL FROM v;",
				Expected: []sql.Row{{nil}},
			},
			{
				Query:    "SELECT v.`NULL` FROM v;",
				Expected: []sql.Row{{nil}},
			},
			{
				Query:    "SELECT v.true FROM v;",
				Expected: []sql.Row{{true}},
			},
			{
				Query:    "SELECT v.`true` FROM v;",
				Expected: []sql.Row{{true}},
			},
			{
				Query:    "SELECT v.0x41 FROM v;",
				Expected: []sql.Row{{[]byte{0x41}}},
			},
			{
				Query:    "SELECT v.`0x41` FROM v;",
				Expected: []sql.Row{{[]byte{0x41}}},
			},
			{
				Query:    "SELECT v.`b'1010'` FROM v;",
				Expected: []sql.Row{{uint64(10)}},
			},
			{
				Query:       "SELECT v.abs(1) FROM v;",
				ExpectedErr: sql.ErrStoredFunctionDoesNotExist,
			},
			{
				Query:    "SELECT v.`abs(1)` FROM v;",
				Expected: []sql.Row{{1}},
			},
			{
				Query:    "SELECT v.`1 + 1` FROM v;",
				Expected: []sql.Row{{2}},
			},
			{
				Query:    "SELECT mydb.v.1 FROM v;",
				Expected: []sql.Row{{1}},
			},
			{
				Query:    "SELECT mydb.v.`1` FROM v;",
				Expected: []sql.Row{{1}},
			},
			{
				Query:    "SELECT mydb.v.123 FROM v;",
				Expected: []sql.Row{{123}},
			},
			{
				Query:    "SELECT mydb.v.2b FROM v;",
				Expected: []sql.Row{{1}},
			},
			{
				Query:    "SELECT mydb.v.0x41 FROM v;",
				Expected: []sql.Row{{[]byte{0x41}}},
			},
			{
				Query:       "SELECT v.-1 FROM v;",
				ExpectedErr: sql.ErrSyntaxError,
			},
		},
	},
	{
		Name: "view columns retain original case",
		SetUpScript: []string{
			`CREATE TABLE strs ( id int NOT NULL AUTO_INCREMENT,
                                 str  varchar(15) NOT NULL,
                                 PRIMARY KEY (id));`,
			`CREATE VIEW caseSensitive AS SELECT id as AbCdEfG FROM strs;`,
		},
		Assertions: []ScriptTestAssertion{
			{
				Query:    "SELECT * from caseSensitive;",
				Expected: []sql.Row{},
				ExpectedColumns: sql.Schema{
					{
						Name: "AbCdEfG",
						Type: types.Int32,
					},
				},
			},
		},
	},
	{
		Name: "check view with escaped strings",
		SetUpScript: []string{
			`CREATE TABLE strs ( id int NOT NULL AUTO_INCREMENT,
                                 str  varchar(15) NOT NULL,
                                 PRIMARY KEY (id));`,
			`CREATE VIEW quotes AS SELECT * FROM strs WHERE str IN ('joe''s',
                                                                    "jan's",
                                                                    'mia\\''s',
                                                                    'bob\'s'
                                                                   );`,
			`INSERT INTO strs VALUES (0,"joe's");`,
			`INSERT INTO strs VALUES (0,"mia\\'s");`,
			`INSERT INTO strs VALUES (0,"bob's");`,
			`INSERT INTO strs VALUES (0,"joe's");`,
			`INSERT INTO strs VALUES (0,"notInView");`,
			`INSERT INTO strs VALUES (0,"jan's");`,
		},
		Assertions: []ScriptTestAssertion{
			{
				Query: "SELECT * from quotes order by id",
				Expected: []sql.Row{
					{1, "joe's"},
					{2, "mia\\'s"},
					{3, "bob's"},
					{4, "joe's"},
					{6, "jan's"}},
			},
		},
	},
	{
		Name: "show view",
		SetUpScript: []string{
			"create table xy (x int primary key, y int)",
			"create view v as select * from xy",
		},
		Assertions: []ScriptTestAssertion{
			{
				Query:    "show keys from v",
				Expected: []sql.Row{},
			},
			{
				Query:    "show index from v from mydb",
				Expected: []sql.Row{},
			},
			{
				Query:    "show index from v where Column_name = 'x'",
				Expected: []sql.Row{},
			},
		},
	},
	{
		Name: "views with defaults",
		SetUpScript: []string{
			"create table t (i int primary key, j int default 100);",
			"insert into t(i) values (1);",
			"create table tt (ii int primary key, jj int default (pow(11, 2)));",
			"insert into tt values (1, default), (3, 4);",
			"create view v as select * from t;",
			"create view v1 as select i, j + 10 as jj from t;",
			"create view vv as select i, ii, j, jj, i + ii + j + jj from t join tt where i = ii;",
		},
		Assertions: []ScriptTestAssertion{
			{
				Query: "show full columns from v;",
				Expected: []sql.Row{
					{"i", "int", nil, "NO", "", nil, "", "", ""},
					{"j", "int", nil, "YES", "", "100", "", "", ""},
				},
			},
			{
				Query: "show columns from v;",
				Expected: []sql.Row{
					{"i", "int", "NO", "", nil, ""},
					{"j", "int", "YES", "", "100", ""},
				},
			},
			{
				Query: "describe v;",
				Expected: []sql.Row{
					{"i", "int", "NO", "", nil, ""},
					{"j", "int", "YES", "", "100", ""},
				},
			},
			{
				Query: "select * from v",
				Expected: []sql.Row{
					{1, 100},
				},
			},
			{
				Query: "show full columns from v1;",
				Expected: []sql.Row{
					{"i", "int", nil, "NO", "", nil, "", "", ""},
					{"jj", "bigint", nil, "YES", "", nil, "", "", ""},
				},
			},
			{
				Query: "show columns from v1;",
				Expected: []sql.Row{
					{"i", "int", "NO", "", nil, ""},
					{"jj", "bigint", "YES", "", nil, ""},
				},
			},
			{
				Query: "describe v1;",
				Expected: []sql.Row{
					{"i", "int", "NO", "", nil, ""},
					{"jj", "bigint", "YES", "", nil, ""},
				},
			},
			{
				Query: "select * from v1",
				Expected: []sql.Row{
					{1, 110},
				},
			},
			{
				Query: "show full columns from vv;",
				Expected: []sql.Row{
					{"i", "int", nil, "NO", "", nil, "", "", ""},
					{"ii", "int", nil, "NO", "", nil, "", "", ""},
					{"j", "int", nil, "YES", "", "100", "", "", ""},
					{"jj", "int", nil, "YES", "", "power(11, 2)", "DEFAULT_GENERATED", "", ""},
					{"i + ii + j + jj", "bigint", nil, "YES", "", nil, "", "", ""},
				},
			},
			{
				Query: "show columns from vv;",
				Expected: []sql.Row{
					{"i", "int", "NO", "", nil, ""},
					{"ii", "int", "NO", "", nil, ""},
					{"j", "int", "YES", "", "100", ""},
					{"jj", "int", "YES", "", "power(11, 2)", "DEFAULT_GENERATED"},
					{"i + ii + j + jj", "bigint", "YES", "", nil, ""},
				},
			},
			{
				Query: "describe vv;",
				Expected: []sql.Row{
					{"i", "int", "NO", "", nil, ""},
					{"ii", "int", "NO", "", nil, ""},
					{"j", "int", "YES", "", "100", ""},
					{"jj", "int", "YES", "", "power(11, 2)", "DEFAULT_GENERATED"},
					{"i + ii + j + jj", "bigint", "YES", "", nil, ""},
				},
			},
			{
				Query: "select * from vv",
				Expected: []sql.Row{
					{1, 1, 100, 121, 223},
				},
			},
		},
	},
	{
		// https://github.com/dolthub/dolt/issues/10902
		Name: "SHOW CREATE VIEW returns stored definition regardless of underlying object state",
		SetUpScript: []string{
			"CREATE TABLE t (pk int PRIMARY KEY, c1 varchar(20));",
			"CREATE VIEW v AS SELECT * FROM t;",
			"DROP TABLE t;",
			"CREATE TABLE t_chain (pk int PRIMARY KEY, c1 int);",
			"CREATE VIEW v1 AS SELECT * FROM t_chain;",
			"CREATE VIEW v2 AS SELECT pk FROM v1;",
			"DROP VIEW v1;",
			"CREATE TABLE t1 (pk int PRIMARY KEY, c1 int);",
			"CREATE TABLE t2 (pk int PRIMARY KEY, c1 int);",
			"CREATE VIEW v_union AS SELECT pk, c1 FROM t1 UNION SELECT pk, c1 FROM t2;",
			"DROP TABLE t1;",
			"DROP TABLE t2;",
		},
		Assertions: []ScriptTestAssertion{
			{
				Query: "SHOW CREATE VIEW v;",
				Expected: []sql.Row{{
					"v",
					"CREATE VIEW `v` AS SELECT * FROM t",
					"utf8mb4",
					"utf8mb4_0900_bin",
				}},
			},
			{
				Query: "SHOW CREATE VIEW v2;",
				Expected: []sql.Row{{
					"v2",
					"CREATE VIEW `v2` AS SELECT pk FROM v1",
					"utf8mb4",
					"utf8mb4_0900_bin",
				}},
			},
			{
				Query: "SHOW CREATE VIEW v_union;",
				Expected: []sql.Row{{
					"v_union",
					"CREATE VIEW `v_union` AS SELECT pk, c1 FROM t1 UNION SELECT pk, c1 FROM t2",
					"utf8mb4",
					"utf8mb4_0900_bin",
				}},
			},
			{
				Query:       "SHOW CREATE VIEW v1;",
				ExpectedErr: sql.ErrTableNotFound,
			},
			{
				Query:       "SHOW CREATE VIEW no_such_view;",
				ExpectedErr: sql.ErrTableNotFound,
			},
		},
	},
	{
		Name:    "renaming views with RENAME TABLE ... TO .. statement",
		Dialect: "mysql",
		SetUpScript: []string{
			"create table t1 (id int primary key, v1 int);",
			"create view v1 as select * from t1;",
		},
		Assertions: []ScriptTestAssertion{
			{
				Query:    "show tables;",
				Expected: []sql.Row{{"t1"}, {"v1"}},
			},
			{
				Query:    "rename table v1 to view1",
				Expected: []sql.Row{{types.OkResult{RowsAffected: 0}}},
			},
			{
				Query:    "show tables;",
				Expected: []sql.Row{{"t1"}, {"view1"}},
			},
			{
				Query:    "rename table view1 to newViewName, t1 to newTableName",
				Expected: []sql.Row{{types.OkResult{RowsAffected: 0}}},
			},
			{
				Query:    "show tables;",
				Expected: []sql.Row{{"newTableName"}, {"newViewName"}},
			},
		},
	},
	{
		Name:    "renaming views with ALTER TABLE ... RENAME .. statement should fail",
		Dialect: "mysql",
		SetUpScript: []string{
			"create table t1 (id int primary key, v1 int);",
			"create view v1 as select * from t1;",
		},
		Assertions: []ScriptTestAssertion{
			{
				Query:    "show tables;",
				Expected: []sql.Row{{"t1"}, {"v1"}},
			},
			{
				Query:       "alter table v1 rename to view1",
				ExpectedErr: sql.ErrExpectedTableFoundView,
			},
			{
				Query:    "show tables;",
				Expected: []sql.Row{{"t1"}, {"v1"}},
			},
		},
	},
	{
		Name: "Querying existing view that references non-existing table",
		SetUpScript: []string{
			"CREATE TABLE a(id int primary key, col1 int);",
			"CREATE VIEW b AS SELECT * FROM a;",
			"CREATE VIEW f AS SELECT col1 AS npk FROM a;",
			"RENAME TABLE a TO d;",
		},
		Assertions: []ScriptTestAssertion{
			{
				Query:       "CREATE VIEW g AS SELECT * FROM nonexistenttable;",
				ExpectedErr: sql.ErrTableNotFound,
			},
			{
				// TODO: ALTER VIEWs are not supported
				Skip:        true,
				Query:       "ALTER VIEW b AS SELECT * FROM nonexistenttable;",
				ExpectedErr: sql.ErrTableNotFound,
			},
			{
				Query:       "SELECT * FROM b;",
				ExpectedErr: sql.ErrInvalidRefInView,
			},
			{
				Query:    "RENAME TABLE d TO a;",
				Expected: []sql.Row{{types.NewOkResult(0)}},
			},
			{
				Query:    "SELECT * FROM b;",
				Expected: []sql.Row{},
			},
			{
				Query:    "ALTER TABLE a RENAME COLUMN col1 TO newcol;",
				Expected: []sql.Row{{types.NewOkResult(0)}},
			},
			{
				// TODO: View definition should have 'SELECT *' be expanded to each column of the referenced table
				Skip:        true,
				Query:       "SELECT * FROM b;",
				ExpectedErr: sql.ErrInvalidRefInView,
			},
			{
				Query:       "SELECT * FROM f;",
				ExpectedErr: sql.ErrInvalidRefInView,
			},
		},
	},
	{
		Name: "nested views in correlated subquery",
		SetUpScript: []string{
			"CREATE TABLE base (id BIGINT, name VARCHAR(255), created_at VARCHAR(255));",
			"INSERT INTO base VALUES (1,'a','x'),(2,'b','y'),(3,'a','z');",
			"CREATE TABLE k AS SELECT id, name, created_at, ROW_NUMBER() OVER (ORDER BY id) AS sk FROM base;",
			"CREATE VIEW vl AS SELECT id, sk FROM k;",
			"CREATE VIEW vr AS SELECT name, created_at, sk FROM k;",
			"CREATE VIEW t AS SELECT l.id AS id, r.name AS name, r.created_at AS created_at FROM vl l LEFT JOIN vr r ON l.sk = r.sk;",
		},
		Assertions: []ScriptTestAssertion{
			{
				Query:    "SELECT t1.id FROM t t1 WHERE EXISTS (SELECT 1 FROM t t5 WHERE t5.id = t1.id);",
				Expected: []sql.Row{{1}, {2}, {3}},
			},
		},
	},
	{
		// https://github.com/dolthub/dolt/issues/11407
		Name: "view referenced in subquery with filter on projected literal alias",
		SetUpScript: []string{
			"CREATE TABLE base (name VARCHAR(255));",
			"INSERT INTO base VALUES (NULL);",
			"CREATE VIEW v AS SELECT name FROM base;",
		},
		Assertions: []ScriptTestAssertion{
			{
				Query:    `SELECT sq.b FROM (SELECT t1.name AS v, 1 AS b FROM v AS t1) AS sq WHERE if(sq.v <> 'x', 1, sq.b);`,
				Expected: []sql.Row{{1}},
			},
		},
	},
	{
		// https://github.com/dolthub/dolt/issues/11501
		Name: "nested view with self EXISTS subquery",
		SetUpScript: []string{
			"CREATE TABLE t__base (c_pk BIGINT NOT NULL, c1 BIGINT);",
			"INSERT INTO t__base VALUES (1, 10), (2, 20);",
			"CREATE VIEW t1 AS SELECT c_pk, c1 FROM (SELECT c_pk, c1 FROM t__base) AS eq_ns_1;",
		},
		Assertions: []ScriptTestAssertion{
			{
				Query:    "SELECT * FROM t1 a WHERE EXISTS (SELECT 1 FROM t1 b WHERE b.c_pk = a.c_pk);",
				Expected: []sql.Row{{1, 10}, {2, 20}},
			},
		},
	},
	{
		Name:    "views that reference each other",
		Dialect: "mysql",
		SetUpScript: []string{
			"CREATE TABLE bt (a BIGINT);",
			"CREATE VIEW va AS SELECT * FROM bt;",
			"CREATE VIEW vc AS SELECT * FROM va;",
			"DROP TABLE bt;",
			"RENAME TABLE vc TO bt;",
		},
		Assertions: []ScriptTestAssertion{
			{
				Query:          "SELECT * FROM va;",
				ExpectedErrStr: "`mydb`.`va` contains view recursion",
			},
			{
				Query:          "SELECT * FROM bt;",
				ExpectedErrStr: "`mydb`.`bt` contains view recursion",
			},
			{
				Query:       "SELECT * FROM (SELECT * FROM va) s;",
				ExpectedErr: sql.ErrViewRecursion,
			},
			{
				Query:       "CREATE VIEW vz AS SELECT * FROM va;",
				ExpectedErr: sql.ErrViewRecursion,
			},
		},
	},
	{
		// https://github.com/dolthub/dolt/issues/12141
		Name: "filtering view by column",
		SetUpScript: []string{
			"CREATE TABLE t0(c0 INT, c1 INT, c2 INT);",
			"INSERT INTO t0 VALUES (10, 20, 30);",
			"CREATE VIEW v0(c0, c1, c2) AS SELECT c0 + 1, c1 + 1, c2 + 1 FROM t0;",
		},
		Assertions: []ScriptTestAssertion{
			{
				Query:    `SELECT * FROM v0 WHERE c0 = 11;`,
				Expected: []sql.Row{{11, 21, 31}},
			},
			{
				Query:    `SELECT * FROM v0 WHERE c0 = 31;`,
				Expected: []sql.Row{},
			},
			{
				Query:    `SELECT * FROM v0 WHERE c1 = 21;`,
				Expected: []sql.Row{{11, 21, 31}},
			},
			{
				Query:    `SELECT * FROM v0 WHERE c1 = 31;`,
				Expected: []sql.Row{},
			},
			{
				Query:    `SELECT * FROM v0 WHERE c2 = 31;`,
				Expected: []sql.Row{{11, 21, 31}},
			},
			{
				Query:    `SELECT * FROM v0 WHERE c2 = 11;`,
				Expected: []sql.Row{},
			},
		},
	},
}

var ViewCreateInSubroutineTests = []ScriptTest{
	//TODO: Match MySQL behavior (https://github.com/dolthub/dolt/issues/8053)
	{
		// Skipped because we return an error even though MySQL supports this.
		Name: "procedure contains CREATE VIEW AS",
		Assertions: []ScriptTestAssertion{
			{
				Query: "CREATE PROCEDURE foo() CREATE VIEW bar AS SELECT 1;",
				Skip:  true,
			},
			{
				Query: "CALL foo();",
				Skip:  true,
			},
			{
				Query:    "SELECT * from bar;",
				Expected: []sql.Row{{1}},
				Skip:     true,
			},
		},
	},
	{
		Name: "event contains CREATE VIEW AS",
		Assertions: []ScriptTestAssertion{
			{
				// Tests that the query doesn't panic.
				Query: "CREATE EVENT foo ON SCHEDULE EVERY 1 YEAR DO CREATE VIEW bar AS SELECT 1;",
			},
		},
	},
	{
		// https://github.com/dolthub/dolt/issues/9738
		Name: "CREATE VIEW with parentheses around SELECT",
		SetUpScript: []string{
			"CREATE TABLE test_table (id INT, name VARCHAR(50), active BOOLEAN);",
			"INSERT INTO test_table VALUES (1, 'Alice', true), (2, 'Bob', false), (3, 'Charlie', true);",
			"CREATE TABLE task_history (id INT, task VARCHAR(100), db_id INT, started_at DATETIME, ended_at DATETIME, duration INT, task_details TEXT);",
			"INSERT INTO task_history VALUES (1, 'Task 1', 1, '2023-01-01 10:00:00', '2023-01-01 11:00:00', 3600000, 'Task details 1'), (2, 'Task 2', 2, '2023-01-02 10:00:00', '2023-01-02 12:00:00', 7200000, 'Task details 2');",
		},
		Assertions: []ScriptTestAssertion{
			{
				Query: "CREATE VIEW simple_view AS (SELECT id, name FROM test_table WHERE active = true);",
				Expected: []sql.Row{
					{types.NewOkResult(0)},
				},
			},
			{
				Query:    "SELECT * FROM simple_view ORDER BY id;",
				Expected: []sql.Row{{1, "Alice"}, {3, "Charlie"}},
			},
			{
				Query: "CREATE VIEW complex_view AS (SELECT id, name, CONCAT('user_', id) AS user_id FROM test_table WHERE active = true);",
				Expected: []sql.Row{
					{types.NewOkResult(0)},
				},
			},
			{
				Query:    "SELECT * FROM complex_view ORDER BY id;",
				Expected: []sql.Row{{1, "Alice", "user_1"}, {3, "Charlie", "user_3"}},
			},
			{
				Query: "CREATE OR REPLACE VIEW v_tasks AS (SELECT id, task, CONCAT('database_', db_id) AS database_qualified_id, started_at, ended_at, CAST(duration AS DOUBLE) / 1000 AS duration_seconds, task_details AS details FROM task_history);",
				Expected: []sql.Row{
					{types.NewOkResult(0)},
				},
			},
			{
				Query:    "SELECT * FROM v_tasks ORDER BY id;",
				Expected: []sql.Row{{1, "Task 1", "database_1", time.Date(2023, time.January, 1, 10, 0, 0, 0, time.UTC), time.Date(2023, time.January, 1, 11, 0, 0, 0, time.UTC), 3600.0, "Task details 1"}, {2, "Task 2", "database_2", time.Date(2023, time.January, 2, 10, 0, 0, 0, time.UTC), time.Date(2023, time.January, 2, 12, 0, 0, 0, time.UTC), 7200.0, "Task details 2"}},
			}},
	},
	{
		Name: "trigger contains CREATE VIEW AS",
		SetUpScript: []string{
			"CREATE TABLE t (pk INT PRIMARY KEY);",
		},
		Assertions: []ScriptTestAssertion{
			{
				// As in MySQL, a trigger can't contain a statement that commits implicitly.
				Query:       "CREATE TRIGGER foo AFTER UPDATE ON t FOR EACH ROW BEGIN CREATE VIEW bar AS SELECT 1; END;",
				ExpectedErr: sql.ErrCommitNotAllowedInSubStatement,
			},
		},
	},
}

var BrokenViewScriptTests = []ScriptTest{
	{
		Name: "renaming table name that is referenced in existing view",
		SetUpScript: []string{
			"create table t1 (id int primary key, v1 int);",
			"insert into t1 values (1,1);",
			"create view v1 as select * from t1;",
		},
		Assertions: []ScriptTestAssertion{
			{
				Query:    "select * from v1;",
				Expected: []sql.Row{{1, 1}},
			},
			{
				Query:    "rename table t1 to t2;",
				Expected: []sql.Row{{types.OkResult{}}},
			},
			{
				Query:    "show tables;",
				Expected: []sql.Row{{"myview"}, {"t2"}, {"v1"}},
			},
			{
				Query:          "select * from v1;",
				ExpectedErrStr: "View 'v1' references invalid table(s) or column(s) or function(s) or definer/invoker of view lack rights to use them",
			},
			{
				Query:                 "show create view v1;",
				Expected:              []sql.Row{{"v1", "CREATE VIEW `v1` AS select * from t1", "utf8mb4", "utf8mb4_0900_bin"}},
				ExpectedWarningsCount: 1,
			},
			{
				Query:    "show warnings;",
				Expected: []sql.Row{{"Warning", 1356, "View 'v1' references invalid table(s) or column(s) or function(s) or definer/invoker of view lack rights to use them"}},
			},
		},
	},
}
