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
	"github.com/dolthub/go-mysql-server/sql"
	"github.com/dolthub/go-mysql-server/sql/plan"
	"github.com/dolthub/go-mysql-server/sql/types"
)

var GeneratedColumnTests = []ScriptTest{
	{
		// https://github.com/dolthub/dolt/issues/11388
		Name:    "empty insert with default and generated columns",
		Dialect: "mysql",
		SetUpScript: []string{
			"create table t (a int default 1, b int generated always as (a + 1))",
			"create table mixed_generated_t (a int default 1, b int generated always as (a + 1))",
			"create table stored_t (a int default 1, b int generated always as (a + 1) stored)",
			"create table later_t (b int generated always as (a + 1), a int default 1)",
			"create table invisible_base_t (a int default 1 invisible, b int generated always as (a + 1))",
			"create table invisible_generated_t (a int default 1, b int generated always as (a + 1) invisible)",
			"create table select_empty_t (a int default 1, b int generated always as (a + 1))",
		},
		Assertions: []ScriptTestAssertion{
			{
				Query:    "insert into t values ()",
				Expected: []sql.Row{{types.NewOkResult(1)}},
			},
			{
				Query:    "insert into t () values ()",
				Expected: []sql.Row{{types.NewOkResult(1)}},
			},
			{
				Query:    "select a, b from t",
				Expected: []sql.Row{{1, 2}, {1, 2}},
			},
			{
				Query:    "insert into t (b, a) values (default, default)",
				Expected: []sql.Row{{types.NewOkResult(1)}},
			},
			{
				Query:    "select a, b from t",
				Expected: []sql.Row{{1, 2}, {1, 2}, {1, 2}},
			},
			{
				Query:       "insert into mixed_generated_t values (), (3, default)",
				ExpectedErr: sql.ErrInsertIntoMismatchValueCount,
			},
			{
				Query:       "insert into mixed_generated_t values (3, default), ()",
				ExpectedErr: sql.ErrInsertIntoMismatchValueCount,
			},
			{
				Query:    "select a, b from mixed_generated_t",
				Expected: []sql.Row{},
			},
			{
				Query:    "insert into mixed_generated_t values (default, default), (3, default)",
				Expected: []sql.Row{{types.NewOkResult(2)}},
			},
			{
				Query:    "select a, b from mixed_generated_t",
				Expected: []sql.Row{{1, 2}, {3, 4}},
			},
			{
				Query:    "insert into stored_t values (), ()",
				Expected: []sql.Row{{types.NewOkResult(2)}},
			},
			{
				Query:    "select a, b from stored_t",
				Expected: []sql.Row{{1, 2}, {1, 2}},
			},
			{
				Query:    "insert into later_t values ()",
				Expected: []sql.Row{{types.NewOkResult(1)}},
			},
			{
				Query:    "select b, a from later_t",
				Expected: []sql.Row{{2, 1}},
			},
			{
				Query:    "insert into invisible_base_t values (), ()",
				Expected: []sql.Row{{types.NewOkResult(2)}},
			},
			{
				Query:    "select a, b from invisible_base_t",
				Expected: []sql.Row{{1, 2}, {1, 2}},
			},
			{
				Query:    "insert into invisible_generated_t values ()",
				Expected: []sql.Row{{types.NewOkResult(1)}},
			},
			{
				Query:    "select a, b from invisible_generated_t",
				Expected: []sql.Row{{1, 2}},
			},
			{
				Query:       "insert into select_empty_t select 9, 10 where 1 = 0",
				ExpectedErr: sql.ErrGeneratedColumnValue,
			},
			{
				Query:    "insert into select_empty_t (a) select 9 where 1 = 0",
				Expected: []sql.Row{{types.NewOkResult(0)}},
			},
			{
				Query:    "select a, b from select_empty_t",
				Expected: []sql.Row{},
			},
		},
	},
	{
		Name: "stored generated column",
		SetUpScript: []string{
			"create table t1 (a int primary key, b int as (a + 1) stored)",
		},
		Assertions: []ScriptTestAssertion{
			{
				Query: "show create table t1",
				// TODO: double parens here is a bug
				Expected: []sql.Row{{"t1",
					"CREATE TABLE `t1` (\n" +
						"  `a` int NOT NULL,\n" +
						"  `b` int GENERATED ALWAYS AS ((`a` + 1)) STORED,\n" +
						"  PRIMARY KEY (`a`)\n" +
						") ENGINE=InnoDB DEFAULT CHARSET=utf8mb4 COLLATE=utf8mb4_0900_bin"}},
			},
			{
				Query: "show columns from t1",
				Expected: []sql.Row{
					{"a", "int", "NO", "PRI", nil, ""},
					{"b", "int", "YES", "", nil, "STORED GENERATED"},
				},
			},
			{
				Query:       "insert into t1 values (1,2)",
				ExpectedErr: sql.ErrGeneratedColumnValue,
			},
			{
				Query:       "insert into t1(a,b) values (1,2)",
				ExpectedErr: sql.ErrGeneratedColumnValue,
			},
			{
				Query:    "select * from t1 order by a",
				Expected: []sql.Row{},
			},
			{
				Query:    "insert into t1(a) values (1), (2), (3)",
				Expected: []sql.Row{{types.NewOkResult(3)}},
			},
			{
				Query:    "select * from t1 order by a",
				Expected: []sql.Row{{1, 2}, {2, 3}, {3, 4}},
			},
			{
				Query:    "insert into t1(a,b) values (4, DEFAULT)",
				Expected: []sql.Row{{types.NewOkResult(1)}},
			},
			{
				Query:    "select * from t1 where b = 5 order by a",
				Expected: []sql.Row{{4, 5}},
			},
			{
				Query:    "insert into t1 values (5, DEFAULT)",
				Expected: []sql.Row{{types.NewOkResult(1)}},
			},
			{
				Query:    "select * from t1 where a = 5",
				Expected: []sql.Row{{5, 6}},
			},
			{
				Query:       "update t1 set b = b + 1",
				ExpectedErr: sql.ErrGeneratedColumnValue,
			},
			{
				Query:    "update t1 set a = 10 where a = 1",
				Expected: []sql.Row{{NewUpdateResult(1, 1)}},
			},
			{
				Query:    "select * from t1 order by a",
				Expected: []sql.Row{{2, 3}, {3, 4}, {4, 5}, {5, 6}, {10, 11}},
			},
			{
				Query:    "delete from t1 where b = 11",
				Expected: []sql.Row{{types.NewOkResult(1)}},
			},
			{
				Query:    "select * from t1 order by a",
				Expected: []sql.Row{{2, 3}, {3, 4}, {4, 5}, {5, 6}},
			},
			{
				Query:    "select count(*) from t1",
				Expected: []sql.Row{{4}},
			},
		},
	},
	{
		Name: "generated column with DEFAULT in UPDATE clause (issue #9438)",
		SetUpScript: []string{
			"create table t (i int primary key, j int generated always as (i + 10))",
			"insert into t (i) values (1), (2), (3)",
		},
		Assertions: []ScriptTestAssertion{
			{
				Query:    "select * from t order by i",
				Expected: []sql.Row{{1, 11}, {2, 12}, {3, 13}},
			},
			{
				Query:    "update t set j = default",
				Expected: []sql.Row{{NewUpdateResult(3, 0)}}, // 3 rows matched, 0 changed (values already correct)
			},
			{
				Query:    "select * from t order by i",
				Expected: []sql.Row{{1, 11}, {2, 12}, {3, 13}}, // Values should remain the same
			},
			{
				Query:    "update t set i = 5 where i = 1", // This should update both i and j (through generation)
				Expected: []sql.Row{{NewUpdateResult(1, 1)}},
			},
			{
				Query:    "select * from t order by i",
				Expected: []sql.Row{{2, 12}, {3, 13}, {5, 15}}, // j should be updated to i + 10 = 15
			},
			{
				Query:    "update t set j = default where i = 5", // Explicit DEFAULT on specific row
				Expected: []sql.Row{{NewUpdateResult(1, 0)}},     // 1 row matched, 0 changed (value already correct)
			},
			{
				Query:    "select * from t where i = 5",
				Expected: []sql.Row{{5, 15}}, // Value should still be correct
			},
			{
				Query:       "update t set j = 99", // Should still fail for non-DEFAULT values
				ExpectedErr: sql.ErrGeneratedColumnValue,
			},
		},
	},
	{
		Name: "generated column with DEFAULT in VALUES clause (issue #9428)",
		SetUpScript: []string{
			"create table t (i int generated always as (1 + 1))",
		},
		Assertions: []ScriptTestAssertion{
			{
				Query:    "insert into t values (default)",
				Expected: []sql.Row{{types.NewOkResult(1)}},
			},
			{
				Query:    "select * from t",
				Expected: []sql.Row{{2}},
			},
			{
				Query:    "insert into t values (default), (default)",
				Expected: []sql.Row{{types.NewOkResult(2)}},
			},
			{
				Query:    "select * from t order by i",
				Expected: []sql.Row{{2}, {2}, {2}},
			},
			{
				Query:       "insert into t values (5)",
				ExpectedErr: sql.ErrGeneratedColumnValue,
			},
		},
	},
	{
		Name: "Add stored column first with literal",
		SetUpScript: []string{
			"CREATE TABLE t16(pk BIGINT PRIMARY KEY, v1 BIGINT DEFAULT '4')",
			"INSERT INTO t16 (pk) VALUES (1), (2)",
			"ALTER TABLE t16 ADD COLUMN v2 BIGINT AS (5) STORED FIRST",
		},
		Assertions: []ScriptTestAssertion{
			{
				Query:    "SELECT * FROM t16",
				Expected: []sql.Row{{5, 1, 4}, {5, 2, 4}},
			},
			{
				Query:    "select count(*) from t16",
				Expected: []sql.Row{{2}},
			},
		},
	},
	{
		Name: "Add stored column first with expression",
		SetUpScript: []string{
			"CREATE TABLE t17(pk BIGINT PRIMARY KEY, v1 BIGINT)",
			"INSERT INTO t17 VALUES (1, 3), (2, 4)",
			"ALTER TABLE t17 ADD COLUMN v2 BIGINT AS (v1 + 2) STORED FIRST",
		},
		Assertions: []ScriptTestAssertion{
			{
				Query:    "SELECT * FROM t17",
				Expected: []sql.Row{{5, 1, 3}, {6, 2, 4}},
			},
			{
				Query:    "select count(*) from t17",
				Expected: []sql.Row{{2}},
			},
		},
	},
	{
		Name: "index on stored generated column",
		SetUpScript: []string{
			"create table t1 (a int primary key, b int as (a + 1) stored)",
		},
		Assertions: []ScriptTestAssertion{
			{
				Query:    "create index i1 on t1(b)",
				Expected: []sql.Row{{types.NewOkResult(0)}},
			},
			{
				Query: "show create table t1",
				Expected: []sql.Row{{"t1",
					"CREATE TABLE `t1` (\n" +
						"  `a` int NOT NULL,\n" +
						"  `b` int GENERATED ALWAYS AS ((`a` + 1)) STORED,\n" +
						"  PRIMARY KEY (`a`),\n" +
						"  KEY `i1` (`b`)\n" +
						") ENGINE=InnoDB DEFAULT CHARSET=utf8mb4 COLLATE=utf8mb4_0900_bin"}},
			},
			{
				Query:    "insert into t1(a) values (1), (2)",
				Expected: []sql.Row{{types.NewOkResult(2)}},
			},
			{
				Query:    "select * from t1 where b = 2 order by a",
				Expected: []sql.Row{{1, 2}},
			},
			{
				Query:    "select * from t1 order by a",
				Expected: []sql.Row{{1, 2}, {2, 3}},
			},
			{
				Query:    "select * from t1 order by b",
				Expected: []sql.Row{{1, 2}, {2, 3}},
			},
			{
				Query:    "update t1 set a = 10 where a = 1",
				Expected: []sql.Row{{NewUpdateResult(1, 1)}},
			},
			{
				Query:    "select * from t1 where b = 11 order by a",
				Expected: []sql.Row{{10, 11}},
			},
			{
				Query:    "delete from t1 where b = 11",
				Expected: []sql.Row{{types.NewOkResult(1)}},
			},
			{
				Query:    "select * from t1 where b = 3 order by a",
				Expected: []sql.Row{{2, 3}},
			},
		},
	},
	{
		Name: "modify stored generated enum evaluates new expression",
		SetUpScript: []string{
			"create table t (id int primary key, z enum('a', 'b') as ('a') stored, w varchar(10) as (concat(z)) stored)",
			"insert into t (id) values (1)",
		},
		Assertions: []ScriptTestAssertion{
			{
				Query:    "alter table t modify column z enum('b', 'a') as ('a') stored",
				Expected: []sql.Row{{types.NewOkResult(0)}},
			},
			{
				Query:    "select id, z, w from t",
				Expected: []sql.Row{{1, "a", "a"}},
			},
			{
				Query:    "alter table t modify column z enum('b') as ('b') stored",
				Expected: []sql.Row{{types.NewOkResult(0)}},
			},
			{
				Query:    "select id, z, w from t",
				Expected: []sql.Row{{1, "b", "b"}},
			},
		},
	},
	{
		Name: "modify stored generated expression rebuilds rows and indexes",
		SetUpScript: []string{
			"create table t (id int primary key, x int, y int, z int as (x + y) stored, index iz (z))",
			"insert into t (id, x, y) values (1, 2, 3), (2, 10, 20), (3, null, 4)",
		},
		Assertions: []ScriptTestAssertion{
			{
				Query:    "alter table t modify column z int as (x * y) stored",
				Expected: []sql.Row{{types.NewOkResult(0)}},
			},
			{
				Query:    "select id, z, x * y from t order by id",
				Expected: []sql.Row{{1, 6, 6}, {2, 200, 200}, {3, nil, nil}},
			},
			{
				Query:           "select id from t where z = 6",
				Expected:        []sql.Row{{1}},
				ExpectedIndexes: []string{"iz"},
			},
			{
				Query:           "select id from t where z = 5",
				Expected:        []sql.Row{},
				ExpectedIndexes: []string{"iz"},
			},
			{
				Query:           "select id from t where z = 200",
				Expected:        []sql.Row{{2}},
				ExpectedIndexes: []string{"iz"},
			},
			{
				Query:           "select id from t where z = 30",
				Expected:        []sql.Row{},
				ExpectedIndexes: []string{"iz"},
			},
		},
	},
	{
		Name: "change stored generated expression rebuilds dependent columns",
		SetUpScript: []string{
			"create table t (id int primary key, x int, y int, z int as (x + y) stored, w int as (z + 1) stored, v int as (w + 1) virtual, index iz (z), index iw (w))",
			"insert into t (id, x, y) values (1, 2, 3), (2, 10, 20)",
		},
		Assertions: []ScriptTestAssertion{
			{
				Query:    "alter table t change column z z int as (x * y) stored",
				Expected: []sql.Row{{types.NewOkResult(0)}},
			},
			{
				Query:    "select id, z, w, v from t order by id",
				Expected: []sql.Row{{1, 6, 7, 8}, {2, 200, 201, 202}},
			},
			{
				Query:           "select id from t where z = 6",
				Expected:        []sql.Row{{1}},
				ExpectedIndexes: []string{"iz"},
			},
			{
				Query:           "select id from t where z = 5",
				Expected:        []sql.Row{},
				ExpectedIndexes: []string{"iz"},
			},
			{
				Query:           "select id from t where w = 7",
				Expected:        []sql.Row{{1}},
				ExpectedIndexes: []string{"iw"},
			},
			{
				Query:           "select id from t where w = 6",
				Expected:        []sql.Row{},
				ExpectedIndexes: []string{"iw"},
			},
		},
	},
	{
		Name: "update after modifying stored generated expression",
		SetUpScript: []string{
			"create table t (id int primary key, x int, y int, z int as (x + y) stored)",
			"insert into t (id, x, y) values (1, 2, 3)",
			"alter table t modify column z int as (x * y) stored",
		},
		Assertions: []ScriptTestAssertion{
			{
				Query: "update t set x = 4 where id = 1",
				Expected: []sql.Row{{types.OkResult{
					RowsAffected: 1,
					Info: plan.UpdateInfo{
						Matched: 1,
						Updated: 1,
					},
				}}},
			},
			{
				Query:    "insert into t (id, x, y) values (2, 5, 6)",
				Expected: []sql.Row{{types.NewOkResult(1)}},
			},
			{
				Query:    "select id, x, y, z from t order by id",
				Expected: []sql.Row{{1, 4, 3, 12}, {2, 5, 6, 30}},
			},
			{
				Query:    "alter table t modify column z int as (x * y) stored first",
				Expected: []sql.Row{{types.NewOkResult(0)}},
			},
			{
				Query: "update t set x = 7, y = 8 where id = 1",
				Expected: []sql.Row{{types.OkResult{
					RowsAffected: 1,
					Info: plan.UpdateInfo{
						Matched: 1,
						Updated: 1,
					},
				}}},
			},
			{
				Query:    "select id, x, y, z from t order by id",
				Expected: []sql.Row{{1, 7, 8, 56}, {2, 5, 6, 30}},
			},
		},
	},
	{
		Name: "rename stored generated column preserves indexes",
		SetUpScript: []string{
			"create table t (id int primary key, x int, y int, z int as (x + y) stored, w int as (x * y + 1) stored, index iz (z), index iw (w))",
			"insert into t (id, x, y) values (1, 2, 3), (2, 10, 20)",
		},
		Assertions: []ScriptTestAssertion{
			{
				Query:    "alter table t change column z total int as (x * y) stored",
				Expected: []sql.Row{{types.NewOkResult(0)}},
			},
			{
				Query:    "select id, total, w from t order by id",
				Expected: []sql.Row{{1, 6, 7}, {2, 200, 201}},
			},
			{
				Query:           "select id from t where total = 6",
				Expected:        []sql.Row{{1}},
				ExpectedIndexes: []string{"iz"},
			},
			{
				Query:           "select id from t where w = 7",
				Expected:        []sql.Row{{1}},
				ExpectedIndexes: []string{"iw"},
			},
		},
	},
	{
		Name: "modify stored generated column changes value type",
		SetUpScript: []string{
			"CREATE TABLE generated_type_repro (id INT PRIMARY KEY, x INT, z DATETIME AS ('2020-01-01') STORED)",
			"INSERT INTO generated_type_repro(id, x) VALUES (1, 2)",
		},
		Assertions: []ScriptTestAssertion{
			{
				Query:    "ALTER TABLE generated_type_repro MODIFY COLUMN z BIGINT AS (x * 10) STORED",
				Expected: []sql.Row{{types.NewOkResult(0)}},
			},
			{
				Query:    "SELECT id, z FROM generated_type_repro",
				Expected: []sql.Row{{1, int64(20)}},
			},
		},
	},
	{
		Name: "modify stored generated enum adds label",
		SetUpScript: []string{
			"CREATE TABLE generated_enum_repro (id INT PRIMARY KEY, z ENUM('a','b') AS ('a') STORED, INDEX iz(z))",
			"INSERT INTO generated_enum_repro(id) VALUES (1)",
		},
		Assertions: []ScriptTestAssertion{
			{
				Query:    "ALTER TABLE generated_enum_repro MODIFY COLUMN z ENUM('a','b','c') AS ('c') STORED",
				Expected: []sql.Row{{types.NewOkResult(0)}},
			},
			{
				Query:    "INSERT INTO generated_enum_repro(id) VALUES (2)",
				Expected: []sql.Row{{types.NewOkResult(1)}},
			},
			{
				Query:    "SELECT id, z FROM generated_enum_repro ORDER BY id",
				Expected: []sql.Row{{1, "c"}, {2, "c"}},
			},
			{
				Query:           "SELECT id FROM generated_enum_repro WHERE z = 'c' ORDER BY id",
				Expected:        []sql.Row{{1}, {2}},
				ExpectedIndexes: []string{"iz"},
			},
		},
	},
	{
		Name: "rename multiple stored generated columns preserves indexes",
		SetUpScript: []string{
			"CREATE TABLE rename_repro (id INT PRIMARY KEY, a INT AS (id + 1) STORED, b INT AS (id + 2) STORED, INDEX ia(a), INDEX ib(b), INDEX iab(a,b))",
			"INSERT INTO rename_repro(id) VALUES (1)",
		},
		Assertions: []ScriptTestAssertion{
			{
				Query:    "ALTER TABLE rename_repro CHANGE a aa INT AS (id + 10) STORED, CHANGE b bb INT AS (id + 20) STORED",
				Expected: []sql.Row{{types.NewOkResult(0)}},
			},
			{
				Query:    "SELECT id, aa, bb FROM rename_repro",
				Expected: []sql.Row{{1, 11, 21}},
			},
			{
				Dialect: "mysql",
				Query:   "SHOW CREATE TABLE rename_repro",
				Expected: []sql.Row{{"rename_repro", "CREATE TABLE `rename_repro` (\n" +
					"  `id` int NOT NULL,\n" +
					"  `aa` int GENERATED ALWAYS AS ((`id` + 10)) STORED,\n" +
					"  `bb` int GENERATED ALWAYS AS ((`id` + 20)) STORED,\n" +
					"  PRIMARY KEY (`id`),\n" +
					"  KEY `ia` (`aa`),\n" +
					"  KEY `iab` (`aa`,`bb`),\n" +
					"  KEY `ib` (`bb`)\n" +
					") ENGINE=InnoDB DEFAULT CHARSET=utf8mb4 COLLATE=utf8mb4_0900_bin"}},
			},
			{
				Query:    "SELECT index_name, seq_in_index, column_name FROM information_schema.statistics WHERE table_schema = DATABASE() AND table_name = 'rename_repro' ORDER BY index_name, seq_in_index",
				Expected: []sql.Row{{"ia", 1, "aa"}, {"iab", 1, "aa"}, {"iab", 2, "bb"}, {"ib", 1, "bb"}, {"PRIMARY", 1, "id"}},
			},
			{
				Query:           "SELECT id FROM rename_repro FORCE INDEX (ia) WHERE aa = 11",
				Expected:        []sql.Row{{1}},
				ExpectedIndexes: []string{"ia"},
			},
			{
				Query:           "SELECT id FROM rename_repro FORCE INDEX (ib) WHERE bb = 21",
				Expected:        []sql.Row{{1}},
				ExpectedIndexes: []string{"ib"},
			},
			{
				Query:           "SELECT id FROM rename_repro FORCE INDEX (iab) WHERE aa = 11 AND bb = 21",
				Expected:        []sql.Row{{1}},
				ExpectedIndexes: []string{"iab"},
			},
		},
	},
	{
		Name: "creating index on stored generated column",
		SetUpScript: []string{
			"create table t1 (a int primary key, b int as (a + 1) stored)",
			"insert into t1(a) values (1), (2)",
		},
		Assertions: []ScriptTestAssertion{
			{
				Query:    "create index i1 on t1(b)",
				Expected: []sql.Row{{types.NewOkResult(0)}},
			},
			{
				Query: "show create table t1",
				Expected: []sql.Row{{"t1",
					"CREATE TABLE `t1` (\n" +
						"  `a` int NOT NULL,\n" +
						"  `b` int GENERATED ALWAYS AS ((`a` + 1)) STORED,\n" +
						"  PRIMARY KEY (`a`),\n" +
						"  KEY `i1` (`b`)\n" +
						") ENGINE=InnoDB DEFAULT CHARSET=utf8mb4 COLLATE=utf8mb4_0900_bin"}},
			},
			{
				Query:    "select * from t1 where b = 2 order by a",
				Expected: []sql.Row{{1, 2}},
			},
			{
				Query:    "select * from t1 order by a",
				Expected: []sql.Row{{1, 2}, {2, 3}},
			},
			{
				Query:    "select * from t1 order by b",
				Expected: []sql.Row{{1, 2}, {2, 3}},
			},
			{
				Query:    "select count(*) from t1",
				Expected: []sql.Row{{2}},
			},
		},
	},
	{
		Name: "creating index on stored generated column with type conversion",
		SetUpScript: []string{
			"create table t1 (a int primary key, b float generated always as (a + 1) stored)",
			"insert into t1(a) values (1), (2)",
		},
		Assertions: []ScriptTestAssertion{
			{
				Query:    "create index i1 on t1(b)",
				Expected: []sql.Row{{types.NewOkResult(0)}},
			},
			{
				Query: "show create table t1",
				Expected: []sql.Row{{"t1",
					"CREATE TABLE `t1` (\n" +
						"  `a` int NOT NULL,\n" +
						"  `b` float GENERATED ALWAYS AS ((`a` + 1)) STORED,\n" +
						"  PRIMARY KEY (`a`),\n" +
						"  KEY `i1` (`b`)\n" +
						") ENGINE=InnoDB DEFAULT CHARSET=utf8mb4 COLLATE=utf8mb4_0900_bin"}},
			},
			{
				Query:    "select * from t1 where b = 2 order by a",
				Expected: []sql.Row{{1, float64(2)}},
			},
			{
				Query:    "select * from t1 order by a",
				Expected: []sql.Row{{1, float64(2)}, {2, float64(3)}},
			},
			{
				Query:    "select * from t1 order by b",
				Expected: []sql.Row{{1, float64(2)}, {2, float64(3)}},
			},
		},
	},
	{
		Name: "creating index on stored generated column within multi-alter statement",
		SetUpScript: []string{
			"create table t1 (a int primary key, b int as (a + 1) stored)",
			"insert into t1(a) values (1), (2)",
		},
		Assertions: []ScriptTestAssertion{
			{
				Query:    "alter table t1 add column c int as (b+1) stored, add index b1(b), add column d int as (b+2) stored",
				Expected: []sql.Row{{types.NewOkResult(0)}},
			},
			{
				Query: "show create table t1",
				Expected: []sql.Row{{"t1",
					"CREATE TABLE `t1` (\n" +
						"  `a` int NOT NULL,\n" +
						"  `b` int GENERATED ALWAYS AS ((`a` + 1)) STORED,\n" +
						"  `c` int GENERATED ALWAYS AS ((`b` + 1)) STORED,\n" +
						"  `d` int GENERATED ALWAYS AS ((`b` + 2)) STORED,\n" +
						"  PRIMARY KEY (`a`),\n" +
						"  KEY `b1` (`b`)\n" +
						") ENGINE=InnoDB DEFAULT CHARSET=utf8mb4 COLLATE=utf8mb4_0900_bin"}},
			},
			{
				Query:    "select * from t1 where b = 2 order by a",
				Expected: []sql.Row{{1, 2, 3, 4}},
			},
			{
				Query:    "select * from t1 order by a",
				Expected: []sql.Row{{1, 2, 3, 4}, {2, 3, 4, 5}},
			},
			{
				Query:    "select * from t1 order by b",
				Expected: []sql.Row{{1, 2, 3, 4}, {2, 3, 4, 5}},
			},
			{
				Query:    "select count(*) from t1",
				Expected: []sql.Row{{2}},
			},
		},
	},
	{
		Name: "creating unique index on stored generated column",
		SetUpScript: []string{
			"create table t1 (a int primary key, b int as (a * a) stored, c int as (0) stored)",
			"insert into t1(a) values (-1), (-2)",
		},
		Assertions: []ScriptTestAssertion{
			{
				Query:    "create unique index i1 on t1(b)",
				Expected: []sql.Row{{types.NewOkResult(0)}},
			},
			{
				Query: "show create table t1",
				Expected: []sql.Row{{"t1",
					"CREATE TABLE `t1` (\n" +
						"  `a` int NOT NULL,\n" +
						"  `b` int GENERATED ALWAYS AS ((`a` * `a`)) STORED,\n" +
						"  `c` int GENERATED ALWAYS AS (0) STORED,\n" +
						"  PRIMARY KEY (`a`),\n" +
						"  UNIQUE KEY `i1` (`b`)\n" +
						") ENGINE=InnoDB DEFAULT CHARSET=utf8mb4 COLLATE=utf8mb4_0900_bin"}},
			},
			{
				Query:    "select * from t1 where b = 4 order by a",
				Expected: []sql.Row{{-2, 4, 0}},
			},
			{
				Query:    "select * from t1 order by a",
				Expected: []sql.Row{{-2, 4, 0}, {-1, 1, 0}},
			},
			{
				Query:    "select * from t1 order by b",
				Expected: []sql.Row{{-1, 1, 0}, {-2, 4, 0}},
			},
			{
				Query:       "insert into t1(a) values (2)",
				ExpectedErr: sql.ErrUniqueKeyViolation,
			},
			{
				Query:       "create unique index i2 on t1(c)",
				ExpectedErr: sql.ErrUniqueKeyViolation,
			},
		},
	},
	{
		Name: "creating index on virtual generated column",
		SetUpScript: []string{
			"create table t1 (a int primary key, b int as (a + 1) virtual)",
			"insert into t1(a) values (1), (2)",
		},
		Assertions: []ScriptTestAssertion{
			{
				Query:    "create index i1 on t1(b)",
				Expected: []sql.Row{{types.NewOkResult(0)}},
			},
			{
				// SHOW CREATE TABLE is MySQL syntax.
				Dialect: "mysql",
				Query:   "show create table t1",
				Expected: []sql.Row{{"t1",
					"CREATE TABLE `t1` (\n" +
						"  `a` int NOT NULL,\n" +
						"  `b` int GENERATED ALWAYS AS ((`a` + 1)),\n" +
						"  PRIMARY KEY (`a`),\n" +
						"  KEY `i1` (`b`)\n" +
						") ENGINE=InnoDB DEFAULT CHARSET=utf8mb4 COLLATE=utf8mb4_0900_bin"}},
			},
			{
				Query:    "select * from t1 where b = 2 order by a",
				Expected: []sql.Row{{1, 2}},
			},
			{
				Query:    "select * from t1 order by a",
				Expected: []sql.Row{{1, 2}, {2, 3}},
			},
			{
				Query:    "select * from t1 order by b",
				Expected: []sql.Row{{1, 2}, {2, 3}},
			},
			{
				Query:    "select count(*) from t1",
				Expected: []sql.Row{{2}},
			},
		},
	},
	{
		Name: "virtual column preceding primary key used in index",
		SetUpScript: []string{
			"create table t (pk int primary key, a int, b int);",
			"insert into t values (1, 10, 100), (2, 20, 200), (3, 30, 300);",
			"alter table t add column gen1 int generated always as (a * 2) virtual;",
			"create index idx_gen1 on t(gen1);",
			"alter table t add column gen2 int generated always as (b * 2) virtual after pk;",
			"create index idx_a on t(a);",
		},
		Assertions: []ScriptTestAssertion{
			{
				Query: "SELECT * FROM t;",
				Expected: []sql.Row{
					{1, 200, 10, 100, 20},
					{2, 400, 20, 200, 40},
					{3, 600, 30, 300, 60},
				},
			},
			{
				Query:              "select pk from t where a = 10",
				Expected:           []sql.Row{{1}},
				CheckIndexedAccess: true,
				ExpectedIndexes:    []string{"idx_a"},
			},
			{
				Query:              "select pk from t where gen1 = 20",
				Expected:           []sql.Row{{1}},
				CheckIndexedAccess: true,
				ExpectedIndexes:    []string{"idx_gen1"},
			},
			{
				Query:              "select pk from t where a = 20",
				Expected:           []sql.Row{{2}},
				CheckIndexedAccess: true,
				ExpectedIndexes:    []string{"idx_a"},
			},
			{
				Query:              "select pk from t where a = 30",
				Expected:           []sql.Row{{3}},
				CheckIndexedAccess: true,
				ExpectedIndexes:    []string{"idx_a"},
			},
			{
				Query:              "select pk from t where gen1 = 20",
				Expected:           []sql.Row{{1}},
				CheckIndexedAccess: true,
				ExpectedIndexes:    []string{"idx_gen1"},
			},
		},
	},
	{
		Name: "creating index on stored generated column with type conversion",
		SetUpScript: []string{
			"create table t1 (a int primary key, b float generated always as (a + 1) stored)",
			"insert into t1(a) values (1), (2)",
		},
		Assertions: []ScriptTestAssertion{
			{
				Query:    "create index i1 on t1(b)",
				Expected: []sql.Row{{types.NewOkResult(0)}},
			},
			{
				Query: "show create table t1",
				Expected: []sql.Row{{"t1",
					"CREATE TABLE `t1` (\n" +
						"  `a` int NOT NULL,\n" +
						"  `b` float GENERATED ALWAYS AS ((`a` + 1)) STORED,\n" +
						"  PRIMARY KEY (`a`),\n" +
						"  KEY `i1` (`b`)\n" +
						") ENGINE=InnoDB DEFAULT CHARSET=utf8mb4 COLLATE=utf8mb4_0900_bin"}},
			},
			{
				Query:    "select * from t1 where b = 2 order by a",
				Expected: []sql.Row{{1, float64(2)}},
			},
			{
				Query:    "select * from t1 order by a",
				Expected: []sql.Row{{1, float64(2)}, {2, float64(3)}},
			},
			{
				Query:    "select * from t1 order by b",
				Expected: []sql.Row{{1, float64(2)}, {2, float64(3)}},
			},
		},
	},
	{
		Name: "creating index on virtual generated column with type conversion",
		SetUpScript: []string{
			"create table t1 (a int primary key, b float generated always as (a + 1))",
			"insert into t1(a) values (1), (2)",
		},
		Assertions: []ScriptTestAssertion{
			{
				Query:    "create index i1 on t1(b)",
				Expected: []sql.Row{{types.NewOkResult(0)}},
			},
			{
				// SHOW CREATE TABLE is MySQL syntax.
				Dialect: "mysql",
				Query:   "show create table t1",
				Expected: []sql.Row{{"t1",
					"CREATE TABLE `t1` (\n" +
						"  `a` int NOT NULL,\n" +
						"  `b` float GENERATED ALWAYS AS ((`a` + 1)),\n" +
						"  PRIMARY KEY (`a`),\n" +
						"  KEY `i1` (`b`)\n" +
						") ENGINE=InnoDB DEFAULT CHARSET=utf8mb4 COLLATE=utf8mb4_0900_bin"}},
			},
			{
				Query:    "select * from t1 where b = 2 order by a",
				Expected: []sql.Row{{1, float64(2)}},
			},
			{
				Query:    "select * from t1 order by a",
				Expected: []sql.Row{{1, float64(2)}, {2, float64(3)}},
			},
			{
				Query:    "select * from t1 order by b",
				Expected: []sql.Row{{1, float64(2)}, {2, float64(3)}},
			},
		},
	},
	{
		Name: "index on stored generated column and one non-generated column",
		SetUpScript: []string{
			"create table t1 (a int primary key, b int as (a + 1) stored, c int)",
		},
		Assertions: []ScriptTestAssertion{
			{
				Query:    "create index i1 on t1(b,c)",
				Expected: []sql.Row{{types.NewOkResult(0)}},
			},
			{
				Query: "show create table t1",
				Expected: []sql.Row{{"t1",
					"CREATE TABLE `t1` (\n" +
						"  `a` int NOT NULL,\n" +
						"  `b` int GENERATED ALWAYS AS ((`a` + 1)) STORED,\n" +
						"  `c` int,\n" +
						"  PRIMARY KEY (`a`),\n" +
						"  KEY `i1` (`b`,`c`)\n" +
						") ENGINE=InnoDB DEFAULT CHARSET=utf8mb4 COLLATE=utf8mb4_0900_bin"}},
			},
			{
				Query:    "insert into t1(a,c) values (1,3)",
				Expected: []sql.Row{{types.NewOkResult(1)}},
			},
			{
				Query:    "select * from t1 where b = 2 and c = 3 order by a",
				Expected: []sql.Row{{1, 2, 3}},
			},
			{
				Query:    "insert into t1(a,c) values (2,4)",
				Expected: []sql.Row{{types.NewOkResult(1)}},
			},
			{
				Query:    "delete from t1 where b = 3 and c = 4",
				Expected: []sql.Row{{types.NewOkResult(1)}},
			},
			{
				Query:    "select * from t1 order by a",
				Expected: []sql.Row{{1, 2, 3}},
			},
			{
				Query:    "update t1 set a = 5, c = 10 where b = 2 and c = 3",
				Expected: []sql.Row{{NewUpdateResult(1, 1)}},
			},
			{
				Query:    "select * from t1 where b = 6 and c = 10 order by a",
				Expected: []sql.Row{{5, 6, 10}},
			},
			{
				Query:    "select * from t1 order by a",
				Expected: []sql.Row{{5, 6, 10}},
			},
		},
	},
	{
		Name: "add new generated column",
		SetUpScript: []string{
			"create table t1 (a int primary key, b int)",
			"insert into t1 values (1,2), (2,3), (3,4)",
		},
		Assertions: []ScriptTestAssertion{
			{
				Query:    "alter table t1 add column c int as (a + b) stored",
				Expected: []sql.Row{{types.NewOkResult(0)}},
			},
			{
				Query:    "select * from t1 order by a",
				Expected: []sql.Row{{1, 2, 3}, {2, 3, 5}, {3, 4, 7}},
			},
			{
				Query: "show create table t1",
				Expected: []sql.Row{{"t1",
					"CREATE TABLE `t1` (\n" +
						"  `a` int NOT NULL,\n" +
						"  `b` int,\n" +
						"  `c` int GENERATED ALWAYS AS ((`a` + `b`)) STORED,\n" +
						"  PRIMARY KEY (`a`)\n" +
						") ENGINE=InnoDB DEFAULT CHARSET=utf8mb4 COLLATE=utf8mb4_0900_bin"}},
			},
			{
				Query:    "select count(*) from t1",
				Expected: []sql.Row{{3}},
			},
		},
	},
	{
		Name: "stored generated column with spaces",
		SetUpScript: []string{
			"create table tt (`col 1` int, `col 2` int);",
		},
		Assertions: []ScriptTestAssertion{
			{
				Query: "create table t (`col 1` int, `col 2` int, `col 3` int generated always as (`col 1` + `col 2` + pow(`col 1`, `col 2`)) stored);",
				Expected: []sql.Row{
					{types.NewOkResult(0)},
				},
			},
			{
				Query: "show create table t",
				Expected: []sql.Row{
					{"t", "CREATE TABLE `t` (\n" +
						"  `col 1` int,\n" +
						"  `col 2` int,\n" +
						"  `col 3` int GENERATED ALWAYS AS (((`col 1` + `col 2`) + power(`col 1`, `col 2`))) STORED\n" +
						") ENGINE=InnoDB DEFAULT CHARSET=utf8mb4 COLLATE=utf8mb4_0900_bin"},
				},
			},
			{
				Query: "insert into t (`col 1`, `col 2`) values (1, 2);",
				Expected: []sql.Row{
					{types.NewOkResult(1)},
				},
			},
			{
				Query: "select * from t",
				Expected: []sql.Row{
					{1, 2, 4},
				},
			},
			{
				Query:    "select count(*) from t",
				Expected: []sql.Row{{1}},
			},
			{
				Query: "alter table tt add column `col 3` int generated always as (`col 1` + `col 2` + pow(`col 1`, `col 2`)) stored;",
				Expected: []sql.Row{
					{types.NewOkResult(0)},
				},
			},
			{
				Query: "show create table tt",
				Expected: []sql.Row{
					{"tt", "CREATE TABLE `tt` (\n" +
						"  `col 1` int,\n" +
						"  `col 2` int,\n" +
						"  `col 3` int GENERATED ALWAYS AS (((`col 1` + `col 2`) + power(`col 1`, `col 2`))) STORED\n" +
						") ENGINE=InnoDB DEFAULT CHARSET=utf8mb4 COLLATE=utf8mb4_0900_bin"},
				},
			},
			{
				Query: "insert into tt (`col 1`, `col 2`) values (1, 2);",
				Expected: []sql.Row{
					{types.NewOkResult(1)},
				},
			},
			{
				Query: "select * from tt",
				Expected: []sql.Row{
					{1, 2, 4},
				},
			},
			{
				Query:    "select count(*) from tt",
				Expected: []sql.Row{{1}},
			},
		},
	},
	{
		Name: "virtual generated column with spaces",
		SetUpScript: []string{
			"create table tt (`col 1` int, `col 2` int);",
		},
		Assertions: []ScriptTestAssertion{
			{
				Query: "create table t (`col 1` int, `col 2` int, `col 3` int generated always as (`col 1` + `col 2` + pow(`col 1`, `col 2`)) virtual);",
				Expected: []sql.Row{
					{types.NewOkResult(0)},
				},
			},
			{
				Query: "show create table t",
				Expected: []sql.Row{
					{"t", "CREATE TABLE `t` (\n" +
						"  `col 1` int,\n" +
						"  `col 2` int,\n" +
						"  `col 3` int GENERATED ALWAYS AS (((`col 1` + `col 2`) + power(`col 1`, `col 2`)))\n" +
						") ENGINE=InnoDB DEFAULT CHARSET=utf8mb4 COLLATE=utf8mb4_0900_bin"},
				},
			},
			{
				Query: "insert into t (`col 1`, `col 2`) values (1, 2);",
				Expected: []sql.Row{
					{types.NewOkResult(1)},
				},
			},
			{
				Query: "select * from t",
				Expected: []sql.Row{
					{1, 2, 4},
				},
			},
			{
				Query:    "select count(*) from t",
				Expected: []sql.Row{{1}},
			},
			{
				Query: "alter table tt add column `col 3` int generated always as (`col 1` + `col 2` + pow(`col 1`, `col 2`)) virtual;",
				Expected: []sql.Row{
					{types.NewOkResult(0)},
				},
			},
			{
				Query: "show create table tt",
				Expected: []sql.Row{
					{"tt", "CREATE TABLE `tt` (\n" +
						"  `col 1` int,\n" +
						"  `col 2` int,\n" +
						"  `col 3` int GENERATED ALWAYS AS (((`col 1` + `col 2`) + power(`col 1`, `col 2`)))\n" +
						") ENGINE=InnoDB DEFAULT CHARSET=utf8mb4 COLLATE=utf8mb4_0900_bin"},
				},
			},
			{
				Query: "insert into tt (`col 1`, `col 2`) values (1, 2);",
				Expected: []sql.Row{
					{types.NewOkResult(1)},
				},
			},
			{
				Query: "select * from tt",
				Expected: []sql.Row{
					{1, 2, 4},
				},
			},
			{
				Query:    "select count(*) from tt",
				Expected: []sql.Row{{1}},
			},
		},
	},
	{
		Name: "Add virtual column first with literal",
		SetUpScript: []string{
			"CREATE TABLE t16(pk BIGINT PRIMARY KEY, v1 BIGINT DEFAULT '4')",
			"INSERT INTO t16 (pk) VALUES (1), (2)",
			"ALTER TABLE t16 ADD COLUMN v2 BIGINT AS (5) VIRTUAL FIRST",
		},
		Assertions: []ScriptTestAssertion{
			{
				Query:    "SELECT * FROM t16",
				Expected: []sql.Row{{5, 1, 4}, {5, 2, 4}},
			},
			{
				Query:    "select count(*) from t16",
				Expected: []sql.Row{{2}},
			},
		},
	},
	{
		Name: "Add virtual column first with expression",
		SetUpScript: []string{
			"CREATE TABLE t17(pk BIGINT PRIMARY KEY, v1 BIGINT)",
			"INSERT INTO t17 VALUES (1, 3), (2, 4)",
			"ALTER TABLE t17 ADD COLUMN v2 BIGINT AS (v1 + 2) VIRTUAL FIRST",
		},
		Assertions: []ScriptTestAssertion{
			{
				Query:    "SELECT * FROM t17",
				Expected: []sql.Row{{5, 1, 3}, {6, 2, 4}},
			},
			{
				Query:    "SELECT count(*) FROM t17",
				Expected: []sql.Row{{2}},
			},
		},
	},
	{
		Name: "virtual column inserts, updates, deletes",
		SetUpScript: []string{
			"create table t1 (a int primary key, b int generated always as (a + 1) virtual)",
		},
		Assertions: []ScriptTestAssertion{
			{
				Query:    "insert into t1 (a) values (1), (2), (3)",
				Expected: []sql.Row{{types.NewOkResult(3)}},
			},
			{
				Query:    "select * from t1 order by a",
				Expected: []sql.Row{{1, 2}, {2, 3}, {3, 4}},
			},
			{
				Query: "update t1 set a = 4 where a = 3",
				Expected: []sql.Row{{types.OkResult{
					RowsAffected: 1,
					Info: plan.UpdateInfo{
						Matched: 1,
						Updated: 1,
					}},
				}},
			},
			{
				Query:    "select * from t1 order by a",
				Expected: []sql.Row{{1, 2}, {2, 3}, {4, 5}},
			},
			{
				Query:    "delete from t1 where a = 2",
				Expected: []sql.Row{{types.OkResult{RowsAffected: 1}}},
			},
			{
				Query:    "select * from t1 order by a",
				Expected: []sql.Row{{1, 2}, {4, 5}},
			},
			{
				Query:       "update t1 set b = b + 1",
				ExpectedErr: sql.ErrGeneratedColumnValue,
			},
		},
	},
	{
		Name: "virtual column with check constraint",
		SetUpScript: []string{
			"create table t1 (a int primary key, b int, c int generated always as (b + 1) virtual, check (b > 0))",
			"insert into t1 (a, b) values (1, 1)",
		},
		Assertions: []ScriptTestAssertion{
			{
				Query:       "insert into t1 (a, b) values (2, -1)",
				ExpectedErr: sql.ErrCheckConstraintViolated,
			},
			{
				Query:       "update t1 set b = -1",
				ExpectedErr: sql.ErrCheckConstraintViolated,
			},
		},
	},
	{
		Name: "virtual column selects",
		SetUpScript: []string{
			"create table t1 (a int primary key, b int generated always as (a + 1) virtual)",
			"create table t2 (c int primary key, d int generated always as (c - 1) virtual)",
		},
		Assertions: []ScriptTestAssertion{
			{
				Query:    "insert into t1 (a) values (1), (2), (3)",
				Expected: []sql.Row{{types.NewOkResult(3)}},
			},
			{
				Query:    "select * from t1 order by a",
				Expected: []sql.Row{{1, 2}, {2, 3}, {3, 4}},
			},
			{
				Query:    "insert into t2 (c) values (1), (2), (3)",
				Expected: []sql.Row{{types.NewOkResult(3)}},
			},
			{
				Query:    "select * from t2 order by c",
				Expected: []sql.Row{{1, 0}, {2, 1}, {3, 2}},
			},
			{
				Query:    "select * from t1 where b = 2 order by a",
				Expected: []sql.Row{{1, 2}},
			},
			{
				Query:    "select * from t2 where d = 2 order by c",
				Expected: []sql.Row{{3, 2}},
			},
			{
				Query:           "select sum(b) from t1 where b > 2",
				ExpectedColumns: sql.Schema{{Name: "sum(b)", Type: types.MustCreateColumnDecimalType(32, 0)}},
				Expected:        []sql.Row{{"7"}},
			},
			{
				Query:           "select sum(d) from t2 where d >= 1",
				ExpectedColumns: sql.Schema{{Name: "sum(d)", Type: types.MustCreateColumnDecimalType(32, 0)}},
				Expected:        []sql.Row{{"3"}},
			},
			{
				Query:    "select a, (select b from t1 t1a where t1a.a = t1.a+1) from t1 order by a",
				Expected: []sql.Row{{1, 3}, {2, 4}, {3, nil}},
			},
			{
				Query:    "select c, (select d from t2 t2a where t2a.c = t2.c+1) from t2 order by c",
				Expected: []sql.Row{{1, 1}, {2, 2}, {3, nil}},
			},
			{
				Query:    "select * from t1 join t2 on a = c order by a",
				Expected: []sql.Row{{1, 2, 1, 0}, {2, 3, 2, 1}, {3, 4, 3, 2}},
			},
			{
				Query:    "select * from t1 join t2 on a = d order by a",
				Expected: []sql.Row{{1, 2, 2, 1}, {2, 3, 3, 2}},
			},
			{
				Query:    "select * from t1 join t2 on b = d order by a",
				Expected: []sql.Row{{1, 2, 3, 2}},
			},
			{
				Query:    "select * from t1 join (select * from t2) as t3 on b = d order by a",
				Expected: []sql.Row{{1, 2, 3, 2}},
			},
		},
	},
	// https://github.com/dolthub/dolt/issues/8323
	{
		Name: "Test virtual-column filtering and sorting",
		SetUpScript: []string{
			"CREATE TABLE virtual_one(pk INT PRIMARY KEY,j INT,value INT AS(pk*pk))",
			"INSERT INTO virtual_one(pk,j) VALUES(-1,1),(2,1),(-3,1)",
			"CREATE TABLE virtual_two(pk INT PRIMARY KEY,j INT,k INT,value INT AS(pk*pk))",
			"INSERT INTO virtual_two(pk,j,k) VALUES(-1,1,2),(2,1,2),(-3,1,2)",
		},
		Assertions: []ScriptTestAssertion{
			{Query: "SELECT value FROM virtual_one ORDER BY value", Expected: []sql.Row{{int32(1)}, {int32(4)}, {int32(9)}}},
			{Query: "SELECT pk FROM virtual_one WHERE value>1 ORDER BY pk", Expected: []sql.Row{{int32(-3)}, {int32(2)}}},
			{Query: "SELECT value FROM virtual_two ORDER BY value", Expected: []sql.Row{{int32(1)}, {int32(4)}, {int32(9)}}},
			{Query: "SELECT pk FROM virtual_two WHERE value>1 ORDER BY pk", Expected: []sql.Row{{int32(-3)}, {int32(2)}}},
		},
	},
	{
		Name: "virtual column in triggers",
		SetUpScript: []string{
			"create table t1 (a int primary key, b int generated always as (a + 1) virtual)",
			"create table t2 (c int primary key, d int generated always as (c - 1) virtual)",
		},
		Assertions: []ScriptTestAssertion{
			{
				Query:    "insert into t1 (a) values (1), (2), (3)",
				Expected: []sql.Row{{types.NewOkResult(3)}},
			},
			{
				Query:    "insert into t2 (c) values (1), (2), (3)",
				Expected: []sql.Row{{types.NewOkResult(3)}},
			},
			{
				Query:    "create trigger t1insert before insert on t1 for each row insert into t2 (c) values (new.b + 1)",
				Expected: []sql.Row{{types.NewOkResult(0)}},
			},
			{
				Query:    "insert into t1 (a) values (4), (5)",
				Expected: []sql.Row{{types.NewOkResult(2)}},
			},
			{
				Query:    "select * from t1 order by a",
				Expected: []sql.Row{{1, 2}, {2, 3}, {3, 4}, {4, 5}, {5, 6}},
			},
			{
				Query:    "select * from t2 order by c",
				Expected: []sql.Row{{1, 0}, {2, 1}, {3, 2}, {6, 5}, {7, 6}},
			},
			{
				Query:    "select count(*) from t1",
				Expected: []sql.Row{{5}},
			},
			{
				Query:    "select count(*) from t2",
				Expected: []sql.Row{{5}},
			},
		},
	},
	{
		Name: "virtual column json extract",
		SetUpScript: []string{
			"create table t1 (a int primary key, j json, b int generated always as (j->>'$.b') virtual)",
		},
		Assertions: []ScriptTestAssertion{
			{
				Query:    `insert into t1 (a, j) values (1, '{"a": 1, "b": 2}'), (2, '{"a": 1}'), (3, '{"b": "300"}')`,
				Expected: []sql.Row{{types.NewOkResult(3)}},
			},
			{
				Query: "select * from t1 order by a",
				Expected: []sql.Row{
					{1, types.MustJSON(`{"a": 1, "b": 2}`), 2},
					{2, types.MustJSON(`{"a": 1}`), nil},
					{3, types.MustJSON(`{"b": "300"}`), 300}},
			},
			{
				Query:    "select count(*) from t1",
				Expected: []sql.Row{{3}},
			},
		},
	},
	{
		Name: "virtual column with function",
		SetUpScript: []string{
			"create table t1 (a varchar(255) primary key, b varchar(255), c varchar(512) generated always as (concat(a,b)) virtual)",
		},
		Assertions: []ScriptTestAssertion{
			{
				Query:    `insert into t1 (a, b) values ('abc', '123'), ('def', null), ('ghi', '')`,
				Expected: []sql.Row{{types.NewOkResult(3)}},
			},
			{
				Query: "select * from t1 order by a",
				Expected: []sql.Row{
					{"abc", "123", "abc123"},
					{"def", nil, nil},
					{"ghi", "", "ghi"},
				},
			},
			{
				Query:    "select count(*) from t1",
				Expected: []sql.Row{{3}},
			},
		},
	},
	{
		Name: "physical columns added after virtual one",
		SetUpScript: []string{
			"create table t (pk int primary key, col1 int as (pk + 1));",
			"insert into t (pk) values (1), (3)",
			"alter table t add index idx1 (col1, pk);",
			"alter table t add index idx2 (col1);",
			"alter table t add column col2 int;",
			"alter table t add column col3 int;",
			"insert into t (pk, col2, col3) values (2, 4, 5);",
		},
		Assertions: []ScriptTestAssertion{
			{
				Query: "select * from t order by pk",
				Expected: []sql.Row{
					{1, 2, nil, nil},
					{2, 3, 4, 5},
					{3, 4, nil, nil},
				},
			},
			{
				Query: "select * from t where col1 = 2",
				Expected: []sql.Row{
					{1, 2, nil, nil},
				},
			},
			{
				Query: "select * from t where col1 = 3 and pk = 2",
				Expected: []sql.Row{
					{2, 3, 4, 5},
				},
			},
			{
				Query: "select * from t where pk = 2",
				Expected: []sql.Row{
					{2, 3, 4, 5},
				},
			},
			{
				Query:    "select count(*) from t",
				Expected: []sql.Row{{3}},
			},
		},
	},
	{
		Name: "virtual column ordering",
		SetUpScript: []string{
			// virtual is the default for generated columns
			"create table t1 (v1 int generated always as (2), a int, v2 int generated always as (a + v1), c int)",
		},
		Assertions: []ScriptTestAssertion{
			{
				Query:    "insert into t1 (a, c) values (1,5), (3,7)",
				Expected: []sql.Row{{types.NewOkResult(2)}},
			},
			{
				Query:    "insert into t1 (c, a) values (5,6), (7,8)",
				Expected: []sql.Row{{types.NewOkResult(2)}},
			},
			{
				Query: "select * from t1 order by a",
				Expected: []sql.Row{
					{2, 1, 3, 5},
					{2, 3, 5, 7},
					{2, 6, 8, 5},
					{2, 8, 10, 7},
				},
			},
			{
				Query: "update t1 set a = 4 where a = 3",
				Expected: []sql.Row{{types.OkResult{
					RowsAffected: 1,
					Info: plan.UpdateInfo{
						Matched: 1,
						Updated: 1,
					}},
				}},
			},
			{
				Query: "select * from t1 order by a",
				Expected: []sql.Row{
					{2, 1, 3, 5},
					{2, 4, 6, 7},
					{2, 6, 8, 5},
					{2, 8, 10, 7},
				},
			},
			{
				Query:    "delete from t1 where v2 = 6",
				Expected: []sql.Row{{types.OkResult{RowsAffected: 1}}},
			},
			{
				Query: "select * from t1 order by a",
				Expected: []sql.Row{
					{2, 1, 3, 5},
					{2, 6, 8, 5},
					{2, 8, 10, 7},
				},
			},
		},
	},
	{
		Name: "adding a virtual column",
		SetUpScript: []string{
			"create table t1 (a int primary key, b int)",
		},
		Assertions: []ScriptTestAssertion{
			{
				Query:    "insert into t1 (a, b) values (1, 2), (3, 4)",
				Expected: []sql.Row{{types.NewOkResult(2)}},
			},
			{
				Query:    "alter table t1 add column c int generated always as (a + b) virtual",
				Expected: []sql.Row{{types.NewOkResult(0)}},
			},
			{
				Query:    "select * from t1 order by a",
				Expected: []sql.Row{{1, 2, 3}, {3, 4, 7}},
			},
			{
				Query:    "select count(*) from t1",
				Expected: []sql.Row{{2}},
			},
		},
	},
	{
		Name: "creating index on virtual generated column",
		SetUpScript: []string{
			"create table t1 (a int primary key, b int as (a + 1) virtual)",
			"insert into t1(a) values (1), (2)",
		},
		Assertions: []ScriptTestAssertion{
			{
				Query:    "create index i1 on t1(b)",
				Expected: []sql.Row{{types.NewOkResult(0)}},
			},
			{
				// SHOW CREATE TABLE is MySQL syntax.
				Dialect: "mysql",
				Query:   "show create table t1",
				Expected: []sql.Row{{"t1",
					"CREATE TABLE `t1` (\n" +
						"  `a` int NOT NULL,\n" +
						"  `b` int GENERATED ALWAYS AS ((`a` + 1)),\n" +
						"  PRIMARY KEY (`a`),\n" +
						"  KEY `i1` (`b`)\n" +
						") ENGINE=InnoDB DEFAULT CHARSET=utf8mb4 COLLATE=utf8mb4_0900_bin"}},
			},
			{
				Query:    "select * from t1 where b = 2 order by a",
				Expected: []sql.Row{{1, 2}},
			},
			{
				Query:    "select * from t1 order by a",
				Expected: []sql.Row{{1, 2}, {2, 3}},
			},
			{
				Query:    "select * from t1 order by b",
				Expected: []sql.Row{{1, 2}, {2, 3}},
			},
		},
	},
	{
		Name: "virtual column index",
		SetUpScript: []string{
			"create table t1 (a int primary key, b int, c int generated always as (a + b) virtual, index idx_c (c))",
			"insert into t1 (a, b) values (1, 2), (3, 4)",
		},
		Assertions: []ScriptTestAssertion{
			{
				Query:    "select * from t1 where c = 7",
				Expected: []sql.Row{{3, 4, 7}},
			},
			{
				Query:    "select * from t1 where c = 8",
				Expected: []sql.Row{},
			},
			{
				Query:    "update t1 set b = 5 where c = 3",
				Expected: []sql.Row{{NewUpdateResult(1, 1)}},
			},
			{
				Query: "select * from t1 order by a",
				Expected: []sql.Row{
					{1, 5, 6},
					{3, 4, 7},
				},
			},
			{
				Query:    "select count(*) from t1",
				Expected: []sql.Row{{2}},
			},
			{
				Query: "select * from t1 where c = 6",
				Expected: []sql.Row{
					{1, 5, 6},
				},
			},
			{
				Query:    "delete from t1 where c = 6",
				Expected: []sql.Row{{types.NewOkResult(1)}},
			},
			{
				Query: "select * from t1 order by a",
				Expected: []sql.Row{
					{3, 4, 7},
				},
			},
		},
	},
	{
		Name: "virtual column index survives DROP COLUMN on an unrelated column",
		SetUpScript: []string{
			"create table t1 (id int primary key, c1 int, c2 int, junk int, sum int generated always as (c1 + c2) virtual, index idx_sum (sum))",
			"insert into t1 (id, c1, c2, junk) values (1, 2, 3, 999), (2, 1, 4, 999)",
		},
		Assertions: []ScriptTestAssertion{
			{
				Query:           "select id from t1 where sum = 5 order by id",
				Expected:        []sql.Row{{1}, {2}},
				ExpectedIndexes: []string{"idx_sum"},
			},
			{
				Query:    "alter table t1 drop column junk",
				Expected: []sql.Row{{types.NewOkResult(0)}},
			},
			{
				Query:           "select id from t1 where sum = 5 order by id",
				Expected:        []sql.Row{{1}, {2}},
				ExpectedIndexes: []string{"idx_sum"},
			},
			{
				Query:    "insert into t1 (id, c1, c2) values (3, 10, -5)",
				Expected: []sql.Row{{types.NewOkResult(1)}},
			},
			{
				Query:           "select id from t1 where sum = 5 order by id",
				Expected:        []sql.Row{{1}, {2}, {3}},
				ExpectedIndexes: []string{"idx_sum"},
			},
		},
	},
	{
		Name: "virtual column index survives DROP COLUMN of a column between the generated column's dependencies",
		SetUpScript: []string{
			"create table t1 (id int primary key, c1 int, junk int, c2 int, sum int generated always as (c1 + c2) virtual, index idx_sum (sum))",
			"insert into t1 (id, c1, junk, c2) values (1, 2, 999, 3), (2, 1, 999, 4)",
		},
		Assertions: []ScriptTestAssertion{
			{
				Query:           "select id from t1 where sum = 5 order by id",
				Expected:        []sql.Row{{1}, {2}},
				ExpectedIndexes: []string{"idx_sum"},
			},
			{
				Query:    "alter table t1 drop column junk",
				Expected: []sql.Row{{types.NewOkResult(0)}},
			},
			{
				Query:           "select id from t1 where sum = 5 order by id",
				Expected:        []sql.Row{{1}, {2}},
				ExpectedIndexes: []string{"idx_sum"},
			},
			{
				Query:    "select id, sum from t1 order by id",
				Expected: []sql.Row{{1, 5}, {2, 5}},
			},
		},
	},
	{
		Name: "virtual column index survives MODIFY COLUMN reordering a base column",
		SetUpScript: []string{
			"create table t1 (id int primary key, c1 int, c2 int, sum int generated always as (c1 + c2) virtual, index idx_sum (sum))",
			"insert into t1 (id, c1, c2) values (1, 2, 3), (2, 1, 4)",
		},
		Assertions: []ScriptTestAssertion{
			{
				Query:           "select id from t1 where sum = 5 order by id",
				Expected:        []sql.Row{{1}, {2}},
				ExpectedIndexes: []string{"idx_sum"},
			},
			{
				Query:    "alter table t1 modify column c1 int after c2",
				Expected: []sql.Row{{types.NewOkResult(0)}},
			},
			{
				Query:           "select id from t1 where sum = 5 order by id",
				Expected:        []sql.Row{{1}, {2}},
				ExpectedIndexes: []string{"idx_sum"},
			},
		},
	},
	{
		Name: "virtual column index survives ADD PRIMARY KEY on an unrelated column",
		SetUpScript: []string{
			"create table t1 (id int, c1 int, c2 int, sum int generated always as (c1 + c2) virtual, index idx_sum (sum))",
			"insert into t1 (id, c1, c2) values (1, 2, 3), (2, 1, 4)",
		},
		Assertions: []ScriptTestAssertion{
			{
				Query:           "select id from t1 where sum = 5 order by id",
				Expected:        []sql.Row{{1}, {2}},
				ExpectedIndexes: []string{"idx_sum"},
			},
			{
				Query:    "alter table t1 add primary key (id)",
				Expected: []sql.Row{{types.NewOkResult(0)}},
			},
			{
				Query:           "select id from t1 where sum = 5 order by id",
				Expected:        []sql.Row{{1}, {2}},
				ExpectedIndexes: []string{"idx_sum"},
			},
		},
	},
	{
		Name: "virtual column index survives DROP PRIMARY KEY",
		SetUpScript: []string{
			"create table t1 (id int primary key, c1 int, c2 int, sum int generated always as (c1 + c2) virtual, index idx_sum (sum))",
			"insert into t1 (id, c1, c2) values (1, 2, 3), (2, 1, 4)",
		},
		Assertions: []ScriptTestAssertion{
			{
				Query:           "select id from t1 where sum = 5 order by id",
				Expected:        []sql.Row{{1}, {2}},
				ExpectedIndexes: []string{"idx_sum"},
			},
			{
				Query:    "alter table t1 drop primary key",
				Expected: []sql.Row{{types.NewOkResult(0)}},
			},
			{
				Query:           "select id from t1 where sum = 5 order by id",
				Expected:        []sql.Row{{1}, {2}},
				ExpectedIndexes: []string{"idx_sum"},
			},
		},
	},
	{
		Name: "virtual column index survives ADD COLUMN on an unrelated column",
		SetUpScript: []string{
			"create table t1 (id int primary key, c1 int, c2 int, sum int generated always as (c1 + c2) virtual, index idx_sum (sum))",
			"insert into t1 (id, c1, c2) values (1, 2, 3), (2, 1, 4)",
		},
		Assertions: []ScriptTestAssertion{
			{
				Query:           "select id from t1 where sum = 5 order by id",
				Expected:        []sql.Row{{1}, {2}},
				ExpectedIndexes: []string{"idx_sum"},
			},
			{
				Query:    "alter table t1 add column junk int",
				Expected: []sql.Row{{types.NewOkResult(0)}},
			},
			{
				Query:           "select id from t1 where sum = 5 order by id",
				Expected:        []sql.Row{{1}, {2}},
				ExpectedIndexes: []string{"idx_sum"},
			},
		},
	},
	{
		Name: "unique virtual column index survives DROP COLUMN on an unrelated column",
		SetUpScript: []string{
			"create table t1 (id int primary key, c1 int, c2 int, junk int, sum int generated always as (c1 + c2) virtual, unique index idx_sum (sum))",
			"insert into t1 (id, c1, c2, junk) values (1, 2, 3, 999), (2, 10, 20, 999)",
		},
		Assertions: []ScriptTestAssertion{
			{
				Query:           "select id from t1 where sum = 5 order by id",
				Expected:        []sql.Row{{1}},
				ExpectedIndexes: []string{"idx_sum"},
			},
			{
				Query:           "select id from t1 where sum = 30 order by id",
				Expected:        []sql.Row{{2}},
				ExpectedIndexes: []string{"idx_sum"},
			},
			{
				Query:    "alter table t1 drop column junk",
				Expected: []sql.Row{{types.NewOkResult(0)}},
			},
			{
				Query:           "select id from t1 where sum = 5 order by id",
				Expected:        []sql.Row{{1}},
				ExpectedIndexes: []string{"idx_sum"},
			},
			{
				Query:           "select id from t1 where sum = 30 order by id",
				Expected:        []sql.Row{{2}},
				ExpectedIndexes: []string{"idx_sum"},
			},
			{
				Query:       "insert into t1 (id, c1, c2) values (3, 1, 4)",
				ExpectedErr: sql.ErrUniqueKeyViolation,
			},
			{
				Query:    "insert into t1 (id, c1, c2) values (4, 100, 100)",
				Expected: []sql.Row{{types.NewOkResult(1)}},
			},
			{
				Query:    "select id from t1 where sum = 200",
				Expected: []sql.Row{{4}},
			},
		},
	},
	{
		Name: "virtual column index survives DROP COLUMN on an unrelated column, keyless table",
		SetUpScript: []string{
			"create table t1 (id int, c1 int, c2 int, junk int, sum int generated always as (c1 + c2) virtual, index idx_sum (sum))",
			"insert into t1 (id, c1, c2, junk) values (1, 2, 3, 999), (2, 1, 4, 999)",
		},
		Assertions: []ScriptTestAssertion{
			{
				Query:           "select id from t1 where sum = 5 order by id",
				Expected:        []sql.Row{{1}, {2}},
				ExpectedIndexes: []string{"idx_sum"},
			},
			{
				Query:    "alter table t1 drop column junk",
				Expected: []sql.Row{{types.NewOkResult(0)}},
			},
			{
				Query:           "select id from t1 where sum = 5 order by id",
				Expected:        []sql.Row{{1}, {2}},
				ExpectedIndexes: []string{"idx_sum"},
			},
			{
				Query:    "insert into t1 (id, c1, c2) values (3, 10, -5)",
				Expected: []sql.Row{{types.NewOkResult(1)}},
			},
			{
				Query:           "select id from t1 where sum = 5 order by id",
				Expected:        []sql.Row{{1}, {2}, {3}},
				ExpectedIndexes: []string{"idx_sum"},
			},
		},
	},
	{
		Name: "virtual column index survives MODIFY COLUMN reordering the generated column itself",
		SetUpScript: []string{
			"create table t1 (id int primary key, c1 int, c2 int, sum int generated always as (c1 + c2) virtual, index idx_sum (sum))",
			"insert into t1 (id, c1, c2) values (1, 2, 3), (2, 1, 4)",
		},
		Assertions: []ScriptTestAssertion{
			{
				Query:           "select id from t1 where sum = 5 order by id",
				Expected:        []sql.Row{{1}, {2}},
				ExpectedIndexes: []string{"idx_sum"},
			},
			{
				Query:    "alter table t1 modify column sum int generated always as (c1 + c2) virtual after c1",
				Expected: []sql.Row{{types.NewOkResult(0)}},
			},
			{
				Query:           "select id from t1 where sum = 5 order by id",
				Expected:        []sql.Row{{1}, {2}},
				ExpectedIndexes: []string{"idx_sum"},
			},
		},
	},
	{
		Name: "virtual column index on a keyless table",
		SetUpScript: []string{
			"create table t1 (j json, v int generated always as (j->>'$.a') virtual, index idx_v (v))",
			"insert into t1(j) values ('{\"a\": 1}'), ('{\"a\": 2}'), ('{\"b\": 3}')",
		},
		Assertions: []ScriptTestAssertion{
			{
				Query:    "select * from t1 where v = 2",
				Expected: []sql.Row{{"{\"a\": 2}", 2}},
			},
			{
				Query:    "select count(*) from t1",
				Expected: []sql.Row{{3}},
			},
			{
				Query:    "update t1 set j = '{\"a\": 5}' where v = 2",
				Expected: []sql.Row{{NewUpdateResult(1, 1)}},
			},
			{
				Query: "select * from t1 order by v",
				Expected: []sql.Row{
					{"{\"b\": 3}", nil},
					{"{\"a\": 1}", 1},
					{"{\"a\": 5}", 5}},
			},
			{
				Query:    "delete from t1 where v = 5",
				Expected: []sql.Row{{types.NewOkResult(1)}},
			},
			{
				Query: "select * from t1 order by v",
				Expected: []sql.Row{
					{"{\"b\": 3}", nil},
					{"{\"a\": 1}", 1},
				},
			},
		},
	},
	{
		// The indexed virtual column precedes a stored column, so the stored column's output ordinal is greater than
		// the number of stored columns. The duplicate row exercises keyless row cardinality.
		Name: "virtual column index on a keyless table, virtual column precedes a stored column",
		SetUpScript: []string{
			"create table t (a int, g int as (a + 0), n int, key (g))",
			"insert into t (a, n) values (1, 1), (1, 1), (2, 20)",
		},
		Assertions: []ScriptTestAssertion{
			{
				Query:           "select * from t where g = 1",
				Expected:        []sql.Row{{1, 1, 1}, {1, 1, 1}},
				ExpectedIndexes: []string{"g"},
			},
			{
				Query:           "select n from t where g = 2",
				Expected:        []sql.Row{{20}},
				ExpectedIndexes: []string{"g"},
			},
			{
				Query:    "update t set n = 10 where g = 2",
				Expected: []sql.Row{{NewUpdateResult(1, 1)}},
			},
			{
				Query:    "delete from t where g = 1",
				Expected: []sql.Row{{types.NewOkResult(2)}},
			},
			{
				Query:    "select * from t",
				Expected: []sql.Row{{2, 2, 10}},
			},
		},
	},
	{
		Name: "creating index on virtual generated column with type conversion",
		SetUpScript: []string{
			"create table t1 (a int primary key, b float generated always as (a + 1))",
			"insert into t1(a) values (1), (2)",
		},
		Assertions: []ScriptTestAssertion{
			{
				Query:    "create index i1 on t1(b)",
				Expected: []sql.Row{{types.NewOkResult(0)}},
			},
			{
				// SHOW CREATE TABLE is MySQL syntax.
				Dialect: "mysql",
				Query:   "show create table t1",
				Expected: []sql.Row{{"t1",
					"CREATE TABLE `t1` (\n" +
						"  `a` int NOT NULL,\n" +
						"  `b` float GENERATED ALWAYS AS ((`a` + 1)),\n" +
						"  PRIMARY KEY (`a`),\n" +
						"  KEY `i1` (`b`)\n" +
						") ENGINE=InnoDB DEFAULT CHARSET=utf8mb4 COLLATE=utf8mb4_0900_bin"}},
			},
			{
				Query:    "select * from t1 where b = 2 order by a",
				Expected: []sql.Row{{1, float64(2)}},
			},
			{
				Query:    "select * from t1 order by a",
				Expected: []sql.Row{{1, float64(2)}, {2, float64(3)}},
			},
			{
				Query:    "select * from t1 order by b",
				Expected: []sql.Row{{1, float64(2)}, {2, float64(3)}},
			},
		},
	},
	{
		Name: "creating index on virtual generated column within multi-alter statement",
		SetUpScript: []string{
			"create table t1 (a int primary key, b int as (a + 1) virtual)",
			"insert into t1(a) values (1), (2)",
		},
		Assertions: []ScriptTestAssertion{
			{
				Query:    "alter table t1 add column c int as (b+1) stored, add index b1(b), add column d int as (b+2) stored",
				Expected: []sql.Row{{types.NewOkResult(0)}},
			},
			{
				// SHOW CREATE TABLE is MySQL syntax.
				Dialect: "mysql",
				Query:   "show create table t1",
				Expected: []sql.Row{{"t1",
					"CREATE TABLE `t1` (\n" +
						"  `a` int NOT NULL,\n" +
						"  `b` int GENERATED ALWAYS AS ((`a` + 1)),\n" +
						"  `c` int GENERATED ALWAYS AS ((`b` + 1)) STORED,\n" +
						"  `d` int GENERATED ALWAYS AS ((`b` + 2)) STORED,\n" +
						"  PRIMARY KEY (`a`),\n" +
						"  KEY `b1` (`b`)\n" +
						") ENGINE=InnoDB DEFAULT CHARSET=utf8mb4 COLLATE=utf8mb4_0900_bin"}},
			},
			{
				Query:    "select * from t1 where b = 2 order by a",
				Expected: []sql.Row{{1, 2, 3, 4}},
			},
			{
				Query:    "select * from t1 order by a",
				Expected: []sql.Row{{1, 2, 3, 4}, {2, 3, 4, 5}},
			},
			{
				Query:    "select * from t1 order by b",
				Expected: []sql.Row{{1, 2, 3, 4}, {2, 3, 4, 5}},
			},
			{
				Query:    "select count(*) from t1",
				Expected: []sql.Row{{2}},
			},
		},
	},
	{
		Name: "creating unique index on virtual generated column",
		SetUpScript: []string{
			"create table t1 (a int primary key, b int as (a * a) virtual, c int as (0) virtual)",
			"insert into t1(a) values (-1), (-2)",
		},
		Assertions: []ScriptTestAssertion{
			{
				Query:    "create unique index i1 on t1(b)",
				Expected: []sql.Row{{types.NewOkResult(0)}},
			},
			{
				// SHOW CREATE TABLE is MySQL syntax.
				Dialect: "mysql",
				Query:   "show create table t1",
				Expected: []sql.Row{{"t1",
					"CREATE TABLE `t1` (\n" +
						"  `a` int NOT NULL,\n" +
						"  `b` int GENERATED ALWAYS AS ((`a` * `a`)),\n" +
						"  `c` int GENERATED ALWAYS AS (0),\n" +
						"  PRIMARY KEY (`a`),\n" +
						"  UNIQUE KEY `i1` (`b`)\n" +
						") ENGINE=InnoDB DEFAULT CHARSET=utf8mb4 COLLATE=utf8mb4_0900_bin"}},
			},
			{
				Query:    "select * from t1 where b = 4 order by a",
				Expected: []sql.Row{{-2, 4, 0}},
			},
			{
				Query:    "select * from t1 order by a",
				Expected: []sql.Row{{-2, 4, 0}, {-1, 1, 0}},
			},
			{
				Query:    "select * from t1 order by b",
				Expected: []sql.Row{{-1, 1, 0}, {-2, 4, 0}},
			},
			{
				Query:       "insert into t1(a) values (2)",
				ExpectedErr: sql.ErrUniqueKeyViolation,
				Skip:        true, // https://github.com/dolthub/go-mysql-server/issues/2643
			},
			{
				Query:       "create unique index i2 on t1(c)",
				ExpectedErr: sql.ErrUniqueKeyViolation,
				Skip:        true, // https://github.com/dolthub/go-mysql-server/issues/2643
			},
		},
	},
	{
		Name: "illegal table definitions",
		SetUpScript: []string{
			"create table t2 (a int generated always as (2), b int)",
		},
		Assertions: []ScriptTestAssertion{
			{
				Query:       "create table t1 (a int generated always as (2), b int, primary key (a))",
				ExpectedErr: sql.ErrVirtualColumnPrimaryKey,
			},
			{
				Query:       "create table t1 (a int generated always as (2), b int, primary key (a, b))",
				ExpectedErr: sql.ErrVirtualColumnPrimaryKey,
			},
			{
				Query:       "alter table t2 add primary key (a)",
				ExpectedErr: sql.ErrVirtualColumnPrimaryKey,
			},
			{
				Query:       "alter table t2 add primary key (a, b)",
				ExpectedErr: sql.ErrVirtualColumnPrimaryKey,
			},
		},
	},
	{
		Name: "generated columns in primary key",
		SetUpScript: []string{
			"create table t2 (a int, b int generated always as (a + 2) stored, primary key (b))",
			"create table t3 (a int, b int generated always as (a + 2) stored, primary key (a, b))",
		},
		Assertions: []ScriptTestAssertion{
			{
				Query:    "insert into t2 (a) values (1), (2)",
				Expected: []sql.Row{{types.NewOkResult(2)}},
			},
			{
				Query:    "select count(*) from t2",
				Expected: []sql.Row{{2}},
			},
			{
				Query: "select * from t2 order by a",
				Expected: []sql.Row{
					{1, 3},
					{2, 4},
				},
			},
			{
				Query: "select * from t2 where b = 4",
				Expected: []sql.Row{
					{2, 4},
				},
			},
			{
				Query:    "insert into t3 (a) values (1), (2)",
				Expected: []sql.Row{{types.NewOkResult(2)}},
			},
			{
				Query:    "select count(*) from t3",
				Expected: []sql.Row{{2}},
			},
			{
				Query: "select * from t3 order by a",
				Expected: []sql.Row{
					{1, 3},
					{2, 4},
				},
			},
			{
				Query: "select * from t3 where a = 2 and b = 4",
				Expected: []sql.Row{
					{2, 4},
				},
			},
		},
	},
	{
		// https://github.com/dolthub/dolt/issues/8968
		Name: "can select all columns from table with generated column",
		SetUpScript: []string{
			"create table t(pk int primary key, j1 json)",
			`insert into t values (1, '{"name": "foo"}')`,
			"alter table t add column g1 varchar(100) generated always as (json_unquote(json_extract(`j1`, '$.name')))",
		},
		Assertions: []ScriptTestAssertion{
			{
				Query:    "select * from t",
				Expected: []sql.Row{{1, `{"name":"foo"}`, "foo"}},
			},
			{
				Query:    "select pk, j1, g1 from t",
				Expected: []sql.Row{{1, `{"name":"foo"}`, "foo"}},
			},
			{
				Query:    "select pk, g1 from t",
				Expected: []sql.Row{{1, "foo"}},
			},
			{
				Query:    "select g1 from t",
				Expected: []sql.Row{{"foo"}},
			},
			{
				Query:    "select j1, g1 from t",
				Expected: []sql.Row{{`{"name":"foo"}`, "foo"}},
			},
			{
				Query:    "select j1 from t",
				Expected: []sql.Row{{`{"name":"foo"}`}},
			},
			{
				Query:    "select pk, j1 from t",
				Expected: []sql.Row{{1, `{"name":"foo"}`}},
			},
		},
	},
	{
		// See https://github.com/dolthub/dolt/issues/8881
		Name: "INSERT ON DUPLICATE KEY UPDATE with an index over a virtual generated column",
		SetUpScript: []string{
			"CREATE TABLE odku_v (id int PRIMARY KEY, base int, vcol int AS (base + 100) VIRTUAL, UNIQUE KEY uk_v (vcol));",
			"INSERT INTO odku_v (id, base) VALUES (1, 10), (2, 20);",
			"INSERT INTO odku_v (id, base) VALUES (2, 55) ON DUPLICATE KEY UPDATE base = 99;",
		},
		Assertions: []ScriptTestAssertion{
			{
				Query:    "SELECT id, base, vcol FROM odku_v ORDER BY id;",
				Expected: []sql.Row{{1, 10, 110}, {2, 99, 199}},
			},
			{
				Query:              "SELECT id FROM odku_v WHERE vcol = 199;",
				Expected:           []sql.Row{{2}},
				CheckIndexedAccess: true,
				ExpectedIndexes:    []string{"uk_v"},
			},
			{
				Query:              "SELECT id FROM odku_v WHERE vcol = 120;",
				Expected:           []sql.Row{},
				CheckIndexedAccess: true,
				ExpectedIndexes:    []string{"uk_v"},
			},
		},
	},
	{
		// See https://github.com/dolthub/doltgresql/issues/3789
		Name: "INSERT ON DUPLICATE KEY UPDATE reads the existing row's virtual columns",
		SetUpScript: []string{
			"CREATE TABLE odku_vt (id int PRIMARY KEY, x int, v int AS (x * 10) VIRTUAL, w int AS (v + 1) VIRTUAL);",
			"INSERT INTO odku_vt (id, x) VALUES (1, 1);",
		},
		Assertions: []ScriptTestAssertion{
			{
				Query:    "INSERT INTO odku_vt (id, x) VALUES (1, 5) AS n ON DUPLICATE KEY UPDATE x = n.x + odku_vt.w;",
				Expected: []sql.Row{{types.NewOkResult(2)}},
			},
			{
				Query:    "SELECT * FROM odku_vt;",
				Expected: []sql.Row{{1, 16, 160, 161}},
			},
			{
				Query:    "INSERT INTO odku_vt (id, x) VALUES (1, 2) ON DUPLICATE KEY UPDATE x = VALUES(x) + v;",
				Expected: []sql.Row{{types.NewOkResult(2)}},
			},
			{
				Query:    "SELECT * FROM odku_vt;",
				Expected: []sql.Row{{1, 162, 1620, 1621}},
			},
		},
	},
	{
		// https://github.com/dolthub/doltgresql/issues/3789
		// Not in IndexedExpressionsScriptTests, which doltgres also runs: ON DUPLICATE KEY UPDATE is MySQL-only syntax.
		Name: "DML: INSERT ON DUPLICATE KEY UPDATE alongside a functional index",
		SetUpScript: []string{
			"CREATE TABLE test (pk INT PRIMARY KEY, c1 VARCHAR(20), c2 VARCHAR(20));",
			"CREATE INDEX idx1 ON test ((LENGTH(c2)));",
			"CREATE TABLE test2 (pk INT PRIMARY KEY, c1 VARCHAR(20));",
			"CREATE INDEX idx2 ON test2 ((LENGTH(c1)));",
			"CREATE INDEX idx3 ON test2 ((UPPER(c1)));",
			"CREATE TABLE test3 (pk INT PRIMARY KEY, c1 VARCHAR(20), c2 VARCHAR(20));",
			"CREATE INDEX idx4 ON test3 ((LENGTH(c2)));",
			"CREATE TABLE log (msg VARCHAR(100));",
			"CREATE TRIGGER trig BEFORE UPDATE ON test3 FOR EACH ROW INSERT INTO log VALUES (CONCAT(old.c1, '>', new.c1, ':', old.c2, '>', new.c2));",
			"INSERT INTO test VALUES (1, 'a', 'x');",
			"INSERT INTO test2 VALUES (1, 'a');",
			"INSERT INTO test3 VALUES (1, 'a', 'x');",
		},
		Assertions: []ScriptTestAssertion{
			{
				Query:    "INSERT INTO test (pk, c1, c2) VALUES (1, 'ZZZ', 'Y') AS n ON DUPLICATE KEY UPDATE c1 = n.c1;",
				Expected: []sql.Row{{types.NewOkResult(2)}},
			},
			{
				Query:    "SELECT * FROM test;",
				Expected: []sql.Row{{1, "ZZZ", "x"}},
			},
			{
				Query:    "INSERT INTO test (c2, c1, pk) VALUES ('Y', 'QQ', 1) ON DUPLICATE KEY UPDATE c1 = VALUES(c1);",
				Expected: []sql.Row{{types.NewOkResult(2)}},
			},
			{
				Query:    "SELECT * FROM test;",
				Expected: []sql.Row{{1, "QQ", "x"}},
			},
			{
				Query:    "INSERT INTO test VALUES (1, 'RR', 'yy') AS n ON DUPLICATE KEY UPDATE c2 = n.c2, c1 = CONCAT(test.c1, n.c1);",
				Expected: []sql.Row{{types.NewOkResult(2)}},
			},
			{
				Query:           "SELECT pk, c1, c2 FROM test WHERE LENGTH(c2) = 2;",
				Expected:        []sql.Row{{1, "QQRR", "yy"}},
				ExpectedIndexes: []string{"idx1"},
			},
			{
				Query:    "INSERT INTO test2 VALUES (1, 'bbb') AS n ON DUPLICATE KEY UPDATE c1 = n.c1;",
				Expected: []sql.Row{{types.NewOkResult(2)}},
			},
			{
				Query:           "SELECT pk, c1 FROM test2 WHERE UPPER(c1) = 'BBB';",
				Expected:        []sql.Row{{1, "bbb"}},
				ExpectedIndexes: []string{"idx3"},
			},
			{
				Query:    "INSERT INTO test3 VALUES (1, 'ZZZ', 'Y') AS n ON DUPLICATE KEY UPDATE c1 = n.c1;",
				Expected: []sql.Row{{types.NewOkResult(2)}},
			},
			{
				Query:    "SELECT * FROM test3;",
				Expected: []sql.Row{{1, "ZZZ", "x"}},
			},
			{
				Query:    "SELECT * FROM log;",
				Expected: []sql.Row{{"a>ZZZ:x>x"}},
			},
		},
	},
	{
		// See https://github.com/dolthub/dolt/issues/8881
		Name: "REPLACE INTO with an index over a virtual generated column",
		SetUpScript: []string{
			"CREATE TABLE replace_v (id int PRIMARY KEY, base int, vcol int AS (base + 100) VIRTUAL, UNIQUE KEY uk_v (vcol));",
			"INSERT INTO replace_v (id, base) VALUES (1, 10), (2, 20);",
			"REPLACE INTO replace_v (id, base) VALUES (2, 88);",
		},
		Assertions: []ScriptTestAssertion{
			{
				Query:    "SELECT id, base, vcol FROM replace_v ORDER BY id;",
				Expected: []sql.Row{{1, 10, 110}, {2, 88, 188}},
			},
			{
				Query:              "SELECT id FROM replace_v WHERE vcol = 188;",
				Expected:           []sql.Row{{2}},
				CheckIndexedAccess: true,
				ExpectedIndexes:    []string{"uk_v"},
			},
			{
				Query:              "SELECT id FROM replace_v WHERE vcol = 120;",
				Expected:           []sql.Row{},
				CheckIndexedAccess: true,
				ExpectedIndexes:    []string{"uk_v"},
			},
		},
	},
	{
		Name: "virtual column index survives creating another expression index",
		SetUpScript: []string{
			"create table t1 (a int primary key, b int)",
			"insert into t1 values (1, 10), (2, 20)",
			"create index idx1 on t1 ((b * 2))",
			"create index idx2 on t1 ((b + 1))",
		},
		Assertions: []ScriptTestAssertion{
			{
				Query: "show create table t1",
				Expected: []sql.Row{{"t1",
					"CREATE TABLE `t1` (\n" +
						"  `a` int NOT NULL,\n" +
						"  `b` int,\n" +
						"  PRIMARY KEY (`a`),\n" +
						"  KEY `idx1` (((b * 2))),\n" +
						"  KEY `idx2` (((b + 1)))\n" +
						") ENGINE=InnoDB DEFAULT CHARSET=utf8mb4 COLLATE=utf8mb4_0900_bin"}},
			},
			{
				Query:    "select a from t1 where (b * 2) = 40",
				Expected: []sql.Row{{2}},
			},
		},
	},
	{
		Name: "information_schema.columns describes generated columns",
		SetUpScript: []string{
			"create table t1 (a int primary key, b int generated always as (a + 1) stored, c int as (a * 2) virtual, d int as (0) stored, e int default (a + 1))",
		},
		Assertions: []ScriptTestAssertion{
			{
				Query: "select column_name, column_default, extra, generation_expression from information_schema.columns where table_name = 't1' order by ordinal_position",
				Expected: []sql.Row{
					{"a", nil, "", ""},
					{"b", nil, "STORED GENERATED", "(`a` + 1)"},
					{"c", nil, "VIRTUAL GENERATED", "(`a` * 2)"},
					{"d", nil, "STORED GENERATED", "0"},
					{"e", "(`a` + 1)", "DEFAULT_GENERATED", ""},
				},
			},
		},
	},
	{
		Name: "dropping a column read by a generated column is rejected",
		SetUpScript: []string{
			"create table t1 (pk int primary key, a int, b int, s int as (a + b) stored)",
			"create table t2 (pk int primary key, a int, b int, v int as (a + b) virtual)",
			"insert into t1 (pk, a, b) values (1, 1, 2)",
			"insert into t2 (pk, a, b) values (1, 1, 2)",
		},
		Assertions: []ScriptTestAssertion{
			{
				Query:       "alter table t1 drop column b",
				ExpectedErr: sql.ErrColumnGeneratedColumnDependency,
			},
			{
				Query:       "alter table t2 drop column b",
				ExpectedErr: sql.ErrColumnGeneratedColumnDependency,
			},
			{
				Query:    "insert into t1 (pk, a) values (2, 3)",
				Expected: []sql.Row{{types.NewOkResult(1)}},
			},
			{
				Query:    "alter table t1 drop column s",
				Expected: []sql.Row{{types.NewOkResult(0)}},
			},
			{
				Query:    "alter table t1 drop column b",
				Expected: []sql.Row{{types.NewOkResult(0)}},
			},
		},
	},
	{
		// https://github.com/dolthub/dolt/issues/12238
		Name: "multi-table update and insert assigning generated columns",
		SetUpScript: []string{
			"create table t0 (a int, g int as (a + 1) stored)",
			"create table t1 (x int)",
			"create table t2 (a int, g int as (a + 1) virtual)",
			"create table t3 (id int primary key, a int, g int as (a + 1) stored)",
			"insert into t0 (a) values (1)",
			"insert into t1 values (1)",
			"insert into t2 (a) values (1)",
			"insert into t3 (id, a) values (1, 1)",
		},
		Assertions: []ScriptTestAssertion{
			{
				Query:       "update t0 set g = 0",
				ExpectedErr: sql.ErrGeneratedColumnValue,
			},
			{
				Query:       "update t0, t1 set t0.g = 0",
				ExpectedErr: sql.ErrGeneratedColumnValue,
			},
			{
				Query:          "update t0, t1 set t0.g = 0",
				ExpectedErrStr: `The value specified for generated column "g" in table "t0" is not allowed.`,
			},
			{
				Query:    "select a, g from t0",
				Expected: []sql.Row{{1, 2}},
			},
			{
				Query:       "update t2, t1 set t2.g = 0",
				ExpectedErr: sql.ErrGeneratedColumnValue,
			},
			{
				Query:          "update t2, t1 set t2.g = 0",
				ExpectedErrStr: `The value specified for generated column "g" in table "t2" is not allowed.`,
			},
			{
				Query:       "update t0, (select 1 as one) d set t0.g = 0",
				ExpectedErr: sql.ErrGeneratedColumnValue,
			},
			{
				Query:          "update t0, (select 1 as one) d set t0.g = 0",
				ExpectedErrStr: `The value specified for generated column "g" in table "t0" is not allowed.`,
			},
			{
				Query:       "insert into t3 (id, a) values (1, 2) on duplicate key update g = 0",
				ExpectedErr: sql.ErrGeneratedColumnValue,
			},
			{
				Query:          "insert into t3 (id, a) values (1, 2) on duplicate key update g = 0",
				ExpectedErrStr: `The value specified for generated column "g" in table "t3" is not allowed.`,
			},
		},
	},
	{
		// https://github.com/dolthub/dolt/issues/12238
		Name: "generated column error names the base table for an alias",
		SetUpScript: []string{
			"create table t0 (a int, g int as (a + 1) stored)",
			"create table t1 (x int)",
			"insert into t0 (a) values (1)",
			"insert into t1 values (1)",
		},
		Assertions: []ScriptTestAssertion{
			{
				Query:          "update t0 as x set x.g = 0",
				ExpectedErrStr: `The value specified for generated column "g" in table "t0" is not allowed.`,
			},
			{
				Query:       "update t0 as x, t1 set x.g = 0",
				ExpectedErr: sql.ErrGeneratedColumnValue,
			},
			{
				Query:          "update t0 as x, t1 set x.g = 0",
				ExpectedErrStr: `The value specified for generated column "g" in table "t0" is not allowed.`,
			},
		},
	},
	{
		// https://github.com/dolthub/dolt/issues/12238
		Name: "update assigning a column that shares a generated column's name in another table",
		SetUpScript: []string{
			"create table t1 (x int primary key, g int as (x + 1) stored)",
			"create table t2 (b int primary key, g int)",
			"insert into t1 (x) values (1)",
			"insert into t2 values (1, 5)",
		},
		Assertions: []ScriptTestAssertion{
			{
				Query:    "update t1, t2 set t2.g = 9",
				Expected: []sql.Row{{NewUpdateResult(2, 1)}},
			},
			{
				Query:    "select b, g from t2",
				Expected: []sql.Row{{1, 9}},
			},
			{
				Query:       "update t2, t1 set t1.g = 0",
				ExpectedErr: sql.ErrGeneratedColumnValue,
			},
			{
				Query:          "update t2, t1 set t1.g = 0",
				ExpectedErrStr: `The value specified for generated column "g" in table "t1" is not allowed.`,
			},
			{
				Query:    "select x, g from t1",
				Expected: []sql.Row{{1, 2}},
			},
		},
	},
	{
		// https://github.com/dolthub/dolt/issues/12238
		Name: "same-named generated column through aliases",
		SetUpScript: []string{
			"create table t1 (x int primary key, g int as (x + 1) stored)",
			"create table t2 (b int primary key, g int)",
			"insert into t1 (x) values (1)",
			"insert into t2 values (1, 5)",
		},
		Assertions: []ScriptTestAssertion{
			{
				Query:    "update t1 as q, t2 as p set p.g = 9",
				Expected: []sql.Row{{NewUpdateResult(2, 1)}},
			},
			{
				Query:    "select b, g from t2",
				Expected: []sql.Row{{1, 9}},
			},
			{
				Query:       "update t2 as p, t1 as q set q.g = 0",
				ExpectedErr: sql.ErrGeneratedColumnValue,
			},
			{
				Query:          "update t2 as p, t1 as q set q.g = 0",
				ExpectedErrStr: `The value specified for generated column "g" in table "t1" is not allowed.`,
			},
			{
				Query:    "select x, g from t1",
				Expected: []sql.Row{{1, 2}},
			},
		},
	},
	{
		// https://github.com/dolthub/dolt/issues/12340
		Name: "show columns with timestampdiff microsecond stored generated column",
		SetUpScript: []string{
			"create table t (id int primary key, start_at datetime(6), end_at datetime(6), elapsed bigint generated always as (TIMESTAMPDIFF(MICROSECOND, start_at, end_at)) stored)",
		},
		Assertions: []ScriptTestAssertion{
			{
				Query:    "show columns from t",
				Expected: []sql.Row{{"id", "int", "NO", "PRI", nil, ""}, {"start_at", "datetime(6)", "YES", "", nil, ""}, {"end_at", "datetime(6)", "YES", "", nil, ""}, {"elapsed", "bigint", "YES", "", nil, "STORED GENERATED"}},
			},
		},
	},
	{
		// https://github.com/dolthub/dolt/issues/12340
		Name: "insert with timestampdiff microsecond stored generated column",
		SetUpScript: []string{
			"create table t (id int primary key, start_at datetime(6), end_at datetime(6), elapsed bigint generated always as (TIMESTAMPDIFF(MICROSECOND, start_at, end_at)) stored)",
		},
		Assertions: []ScriptTestAssertion{
			{
				Query:    "insert into t (id, start_at, end_at) values (1, '2026-01-01 00:00:00.000001', '2026-01-01 00:00:00.000003')",
				Expected: []sql.Row{{types.NewOkResult(1)}},
			},
			{
				Query:    "select id, elapsed from t",
				Expected: []sql.Row{{1, 2}},
			},
		},
	},
	{
		// https://github.com/dolthub/dolt/issues/12340
		Name: "information schema columns with timestampdiff microsecond stored generated column in another database",
		SetUpScript: []string{
			"create database bad_gen",
			"create database good_meta",
			"create table good_meta.ok (id int primary key)",
			"create table bad_gen.t (id int primary key, start_at datetime(6), end_at datetime(6), elapsed bigint generated always as (TIMESTAMPDIFF(MICROSECOND, start_at, end_at)) stored)",
		},
		Assertions: []ScriptTestAssertion{
			{
				Query:    "select column_name from information_schema.columns where table_schema = 'good_meta' and table_name = 'ok'",
				Expected: []sql.Row{{"id"}},
			},
		},
	},
	{
		// https://github.com/dolthub/dolt/issues/12268
		Name: "modify column cannot change whether a column is virtual",
		SetUpScript: []string{
			"create table v (pk int primary key, a int, g int as (a * 2) virtual, x varchar(10))",
			"insert into v (pk, a, x) values (1, 1, 'one'), (2, 5, 'two')",
			"create table s (pk int primary key, a int, g int as (a * 2) stored, x varchar(10))",
			"insert into s (pk, a, x) values (1, 1, 'one'), (2, 5, 'two')",
			"create table p (pk int primary key, a int, g int, x varchar(10))",
			"insert into p values (1, 1, 100, 'one'), (2, 5, 200, 'two')",
		},
		Assertions: []ScriptTestAssertion{
			{
				Query:       "alter table v modify column g int as (a * 2) stored",
				ExpectedErr: sql.ErrUnsupportedOnGeneratedColumn,
			},
			{
				Query:       "alter table v change column g g int as (a * 2) stored",
				ExpectedErr: sql.ErrUnsupportedOnGeneratedColumn,
			},
			{
				Query:       "alter table v modify column g int",
				ExpectedErr: sql.ErrUnsupportedOnGeneratedColumn,
			},
			{
				Query:       "alter table v add column y int, modify column g int as (a * 2) stored",
				ExpectedErr: sql.ErrUnsupportedOnGeneratedColumn,
			},
			{
				Query:    "select pk, g, x from v order by pk",
				Expected: []sql.Row{{1, 2, "one"}, {2, 10, "two"}},
			},
			{
				Query:       "alter table s modify column g int as (a * 2) virtual",
				ExpectedErr: sql.ErrUnsupportedOnGeneratedColumn,
			},
			{
				Query:    "select pk, g, x from s order by pk",
				Expected: []sql.Row{{1, 2, "one"}, {2, 10, "two"}},
			},
			{
				Query:       "alter table p modify column g int as (a * 3) virtual",
				ExpectedErr: sql.ErrUnsupportedOnGeneratedColumn,
			},
			{
				Query:    "alter table p modify column g int as (a * 3) stored",
				Expected: []sql.Row{{types.NewOkResult(0)}},
			},
			{
				Query:    "select pk, g, x from p order by pk",
				Expected: []sql.Row{{1, 3, "one"}, {2, 15, "two"}},
			},
			{
				Query:    "alter table s modify column g int",
				Expected: []sql.Row{{types.NewOkResult(0)}},
			},
			{
				Query:    "select pk, g, x from s order by pk",
				Expected: []sql.Row{{1, 2, "one"}, {2, 10, "two"}},
			},
		},
	},
	{
		// https://github.com/dolthub/go-mysql-server/pull/4371
		Name:    "ORDER BY RAND() LIMIT evaluates virtual generated columns",
		Dialect: "mysql",
		SetUpScript: []string{
			"CREATE TABLE t (id INT PRIMARY KEY, a INT NOT NULL, v INT AS (a * 10) VIRTUAL)",
			`INSERT INTO t (id, a)
WITH RECURSIVE seq(n) AS (SELECT 1 UNION ALL SELECT n + 1 FROM seq WHERE n < 100)
SELECT n, n FROM seq`,
		},
		Assertions: []ScriptTestAssertion{
			{
				Query:    "SELECT COUNT(DISTINCT id), COUNT(*) FROM (SELECT id, a, v FROM t ORDER BY RAND() LIMIT 3) s WHERE v = a * 10",
				Expected: []sql.Row{{3, 3}},
			},
			{
				Query:    "SELECT COUNT(DISTINCT v), COUNT(*) FROM (SELECT v FROM t ORDER BY RAND() LIMIT 3) s WHERE v IS NOT NULL AND v % 10 = 0",
				Expected: []sql.Row{{3, 3}},
			},
		},
	},
	{
		// https://github.com/dolthub/dolt/issues/11338
		Name: "generated columns cannot read themselves or later generated columns",
		// The error is MySQL's, and PostgreSQL has its own rules for generated columns.
		Dialect: "mysql",
		SetUpScript: []string{
			"create table t (a int, b int as (a + 1), c int as (b + 1))",
			"create table u (a int, b int as (c + 1), c int)",
			"create table w (a int, b int as (a + 1), c int as (b + 1))",
			"create table dd (a int, z int as (a + 1), y int as (z + 1), c int)",
			"create table g (a int, c int default (a + 1))",
			"create table f (a int default (1), pk int primary key)",
			"create index i on f ((a + 1))",
			"alter table f add column z int",
		},
		Assertions: []ScriptTestAssertion{
			{
				Query:       "create table c1 (a int, b int as (a + c) virtual, c int as (a + 1) virtual)",
				ExpectedErr: sql.ErrGeneratedColumnNonPrior,
			},
			{
				Query:       "create table c1 (a int, b int as (c + 1) stored, c int as (a + 1) stored)",
				ExpectedErr: sql.ErrGeneratedColumnNonPrior,
			},
			{
				Query:       "create table c1 (a int, b int as (b + 1))",
				ExpectedErr: sql.ErrGeneratedColumnNonPrior,
			},
			{
				Query:       "create table c1 (a int, b int as (coalesce(a, abs(`C`))), c int as (a + 1))",
				ExpectedErr: sql.ErrGeneratedColumnNonPrior,
			},
			{
				Query:       "create table c1 (b int as (c + 1), c int default (5))",
				ExpectedErr: sql.ErrGeneratedColumnNonPrior,
			},
			{
				Query:       "create table c1 (b datetime as (c), c datetime default (now()))",
				ExpectedErr: sql.ErrGeneratedColumnNonPrior,
			},
			{
				Query:       "create temporary table c1 (b int as (c + 1), c int as (a + 1), a int)",
				ExpectedErr: sql.ErrGeneratedColumnNonPrior,
			},
			{
				Query:    "create table c2 (b int as (c + 1), c int)",
				Expected: []sql.Row{{types.NewOkResult(0)}},
			},
			{
				Query:    "create table c3 (b int as (c + 1), c int default 5)",
				Expected: []sql.Row{{types.NewOkResult(0)}},
			},
			{
				Query:    "create table c4 (b datetime as (c), c timestamp default current_timestamp)",
				Expected: []sql.Row{{types.NewOkResult(0)}},
			},
			{
				Query:    "create table c5 (c int default (5), b int as (c + 1))",
				Expected: []sql.Row{{types.NewOkResult(0)}},
			},
			{
				Query:    "create table c6 (a int, b int as (a + 1), c int as (b + 1))",
				Expected: []sql.Row{{types.NewOkResult(0)}},
			},
			{
				Query:       "alter table t modify column b int as (a + 1) after c",
				ExpectedErr: sql.ErrGeneratedColumnNonPrior,
			},
			{
				Query:       "alter table t modify column c int as (b + 1) first",
				ExpectedErr: sql.ErrGeneratedColumnNonPrior,
			},
			{
				Query:       "alter table t modify column b int as (c + 1)",
				ExpectedErr: sql.ErrGeneratedColumnNonPrior,
			},
			{
				Query:       "alter table t modify column b int as (b + 1)",
				ExpectedErr: sql.ErrGeneratedColumnNonPrior,
			},
			{
				Query:       "alter table t add column z int as (b + 1) first",
				ExpectedErr: sql.ErrGeneratedColumnNonPrior,
			},
			{
				Query:       "alter table t add column z int as (b + 1) after a",
				ExpectedErr: sql.ErrGeneratedColumnNonPrior,
			},
			{
				Query:       "alter table u modify column c int as (a + 1) stored",
				ExpectedErr: sql.ErrGeneratedColumnNonPrior,
			},
			{
				Query:       "alter table u modify column c int default (a + 1)",
				ExpectedErr: sql.ErrGeneratedColumnNonPrior,
			},
			{
				Query:       "alter table u alter column c set default (a + 1)",
				ExpectedErr: sql.ErrGeneratedColumnNonPrior,
			},
			{
				// rejected statements leave the tables unchanged
				Query:    "insert into t (a) values (1)",
				Expected: []sql.Row{{types.NewOkResult(1)}},
			},
			{
				Query:    "select * from t",
				Expected: []sql.Row{{1, 2, 3}},
			},
			{
				Query:    "alter table t add column y int as (b + 1) after b",
				Expected: []sql.Row{{types.NewOkResult(0)}},
			},
			{
				Query:    "alter table t add column x int as (c + 1)",
				Expected: []sql.Row{{types.NewOkResult(0)}},
			},
			{
				Query:    "select a, b, y, c, x from t",
				Expected: []sql.Row{{1, 2, 3, 3, 4}},
			},
			{
				// only the order that the whole statement leaves behind matters
				Query:    "alter table w modify column b int as (a + 1) after c, modify column c int as (a + 2)",
				Expected: []sql.Row{{types.NewOkResult(0)}},
			},
			{
				Query:    "insert into w (a) values (1)",
				Expected: []sql.Row{{types.NewOkResult(1)}},
			},
			{
				Query:    "select * from w",
				Expected: []sql.Row{{1, 3, 2}},
			},
			{
				Query:       "alter table w modify column b int as (a + 1) first, modify column c int as (b + 1) first",
				ExpectedErr: sql.ErrGeneratedColumnNonPrior,
			},
			{
				// a dropped column's references go with it
				Query:    "alter table dd drop column y, modify column z int as (a + 1) after c",
				Expected: []sql.Row{{types.NewOkResult(0)}},
			},
			{
				Query:    "alter table g alter column c drop default, add column b int as (c + 1) first",
				Expected: []sql.Row{{types.NewOkResult(0)}},
			},
			{
				// the hidden column behind a functional index doesn't count
				Query:    "alter table f modify column a int default (1) after z",
				Expected: []sql.Row{{types.NewOkResult(0)}},
			},
			{
				// adding a generated column before an already-stored expression default column is rejected
				Query:       "alter table f add column bad int as (a + 1) first",
				ExpectedErr: sql.ErrGeneratedColumnNonPrior,
			},
			{
				// moving a generated column before an existing generated column that reads it is allowed
				Query:    "alter table u modify column c int as (a + 1) stored first",
				Expected: []sql.Row{{types.NewOkResult(0)}},
			},
		},
	},
	{
		// https://github.com/dolthub/dolt/issues/11338
		Name:    "generated column ordering with renamed columns",
		Dialect: "mysql",
		SetUpScript: []string{
			"create table t (a int, b int as (a + 1), c int as (b + 1))",
			"create table ts (a int, b int as (a + 1) stored, c int as (b + 1) stored)",
			"create table w (a int, b int as (a + 1), c int as (b + 1))",
			"create table r (a int, k int, c int as (a + 1))",
			"create table d (a int default (5), b int as (a + 1))",
			"create table base (a int, b int as (a + 1))",
		},
		Assertions: []ScriptTestAssertion{
			{
				// moving a renamed generated column before a generated column it reads is rejected
				Query:       "alter table t change column c c2 int as (b + 1) first",
				ExpectedErr: sql.ErrGeneratedColumnNonPrior,
			},
			{
				// self-reference under a new column name is rejected
				Query:       "alter table t change column c c2 int as (c2 + 1)",
				ExpectedErr: sql.ErrGeneratedColumnNonPrior,
			},
			{
				// c goes on to read b2; moving b2 after c is rejected (MySQL rejects renaming any referenced column with 3108)
				Query:       "alter table t change column b b2 int as (a + 1) after c",
				ExpectedErr: sql.ErrGeneratedColumnNonPrior,
			},
			{
				// case-insensitive match on renamed generated column
				Query:       "alter table t change column B b2 int as (a + 1) after c",
				ExpectedErr: sql.ErrGeneratedColumnNonPrior,
			},
			{
				// stored generated columns follow the same rule
				Query:       "alter table ts change column b b2 int as (a + 1) stored after c",
				ExpectedErr: sql.ErrGeneratedColumnNonPrior,
			},
			{
				// renaming the reader column and moving the referenced generated column after its new name
				Query:       "alter table t rename column c to c2, modify column b int as (a + 1) after c2",
				ExpectedErr: sql.ErrGeneratedColumnNonPrior,
			},
			{
				// adding a generated column before a generated column that is then renamed in the same statement
				Query:       "alter table t add column z int as (b + 1) first, rename column b to b2",
				ExpectedErr: sql.ErrGeneratedColumnNonPrior,
			},
			{
				// renaming a generated column in place preserves downstream reads
				Query:    "alter table t rename column b to b2",
				Expected: []sql.Row{{types.NewOkResult(0)}},
			},
			{
				// after renaming b to b2, moving c before b2 or b2 after c is still rejected
				Query:       "alter table t modify column c int as (b2 + 1) first",
				ExpectedErr: sql.ErrGeneratedColumnNonPrior,
			},
			{
				Query:       "alter table t modify column b2 int as (a + 1) after c",
				ExpectedErr: sql.ErrGeneratedColumnNonPrior,
			},
			{
				Query:    "insert into t (a) values (1)",
				Expected: []sql.Row{{types.NewOkResult(1)}},
			},
			{
				Query:    "select a, b2, c from t",
				Expected: []sql.Row{{1, 2, 3}},
			},
			{
				// renaming a generated column via CHANGE COLUMN in place works
				Query:    "alter table t change column c c2 int as (b2 + 1)",
				Expected: []sql.Row{{types.NewOkResult(0)}},
			},
			{
				Query:    "select a, b2, c2 from t",
				Expected: []sql.Row{{1, 2, 3}},
			},
			{
				// renaming a stored generated column in place preserves downstream reads and ordering enforcement
				Query:    "alter table ts rename column b to b2",
				Expected: []sql.Row{{types.NewOkResult(0)}},
			},
			{
				Query:       "alter table ts modify column b2 int as (a + 1) stored after c",
				ExpectedErr: sql.ErrGeneratedColumnNonPrior,
			},
			{
				Query:    "insert into ts (a) values (1)",
				Expected: []sql.Row{{types.NewOkResult(1)}},
			},
			{
				Query:    "select a, b2, c from ts",
				Expected: []sql.Row{{1, 2, 3}},
			},
			{
				// simultaneous rename and reorder is allowed when the reader no longer reads the moved column
				Query:    "alter table w change column b b2 int as (a + 1) after c, modify column c int as (a + 2)",
				Expected: []sql.Row{{types.NewOkResult(0)}},
			},
			{
				Query:    "insert into w (a) values (1)",
				Expected: []sql.Row{{types.NewOkResult(1)}},
			},
			{
				Query:    "select a, c, b2 from w",
				Expected: []sql.Row{{1, 3, 2}},
			},
			{
				// renaming an anchor column used in AFTER
				Query:       "alter table r rename column k to k2, add column z int as (c + 1) after k2",
				ExpectedErr: sql.ErrGeneratedColumnNonPrior,
			},
			{
				Query:    "alter table r rename column k to k2, add column z int as (c + 1) after c",
				Expected: []sql.Row{{types.NewOkResult(0)}},
			},
			{
				Query:    "insert into r (a, k2) values (5, 10)",
				Expected: []sql.Row{{types.NewOkResult(1)}},
			},
			{
				Query:    "select a, k2, c, z from r",
				Expected: []sql.Row{{5, 10, 6, 7}},
			},
			{
				// moving a renamed expression-default column after a generated column that reads it is rejected
				Query:       "alter table d change column a a2 int default (5) after b",
				ExpectedErr: sql.ErrGeneratedColumnNonPrior,
			},
			{
				// renaming an expression-default column in place is allowed
				Query:    "alter table d rename column a to a2",
				Expected: []sql.Row{{types.NewOkResult(0)}},
			},
			{
				Query:    "insert into d () values ()",
				Expected: []sql.Row{{types.NewOkResult(1)}},
			},
			{
				Query:    "select a2, b from d",
				Expected: []sql.Row{{5, 6}},
			},
			{
				// renaming a regular column read by a generated column and moving it after the generated column is allowed
				Query:    "alter table base rename column a to a2",
				Expected: []sql.Row{{types.NewOkResult(0)}},
			},
			{
				Query:    "alter table base change column a2 a3 int after b",
				Expected: []sql.Row{{types.NewOkResult(0)}},
			},
			{
				Query:    "insert into base (a3) values (10)",
				Expected: []sql.Row{{types.NewOkResult(1)}},
			},
			{
				Query:    "select b, a3 from base",
				Expected: []sql.Row{{11, 10}},
			},
			{
				// renaming a later regular column and giving it an expression default or making it generated is rejected
				Query:       "alter table base change column a3 a4 int default (5)",
				ExpectedErr: sql.ErrGeneratedColumnNonPrior,
			},
			{
				Query:       "alter table base change column a3 a4 int as (1) stored",
				ExpectedErr: sql.ErrGeneratedColumnNonPrior,
			},
			{
				// moving it before the generated column while converting it to a generated column is allowed
				Query:    "alter table base change column a3 a4 int as (1) stored first",
				Expected: []sql.Row{{types.NewOkResult(0)}},
			},
		},
	},
	{
		// https://github.com/dolthub/dolt/issues/12237
		Name: "ALTER COLUMN SET DEFAULT is rejected on generated columns",
		SetUpScript: []string{
			"CREATE TABLE t (b0 INT, v INT GENERATED ALWAYS AS (b0 + 1) VIRTUAL, s INT GENERATED ALWAYS AS (b0 + 1) STORED);",
			"CREATE TABLE m (a INT, b INT);",
			"INSERT INTO t (b0) VALUES (1);",
		},
		Assertions: []ScriptTestAssertion{
			{
				Query:       "ALTER TABLE t ALTER COLUMN v SET DEFAULT 5;",
				ExpectedErr: sql.ErrGeneratedColumnWithDefault,
			},
			{
				Query:       "ALTER TABLE t ALTER COLUMN s SET DEFAULT 5;",
				ExpectedErr: sql.ErrGeneratedColumnWithDefault,
			},
			{
				Query:       "ALTER TABLE t ALTER COLUMN V SET DEFAULT 5;",
				ExpectedErr: sql.ErrGeneratedColumnWithDefault,
			},
			{
				Query:       "ALTER TABLE t ALTER COLUMN v SET DEFAULT (b0 + 2);",
				ExpectedErr: sql.ErrGeneratedColumnWithDefault,
			},
			{
				Query:       "ALTER TABLE t ALTER COLUMN s SET DEFAULT (5);",
				ExpectedErr: sql.ErrGeneratedColumnWithDefault,
			},
			{
				Query:       "ALTER TABLE m MODIFY COLUMN b INT AS (a + 1) STORED, ALTER COLUMN b SET DEFAULT 5;",
				ExpectedErr: sql.ErrGeneratedColumnWithDefault,
			},
			{
				// DROP DEFAULT on generated columns is a no-op in MySQL and preserves the generation expression.
				Query:    "ALTER TABLE t ALTER COLUMN v DROP DEFAULT;",
				Expected: []sql.Row{{types.NewOkResult(0)}},
			},
			{
				Query:    "ALTER TABLE t ALTER COLUMN S DROP DEFAULT;",
				Expected: []sql.Row{{types.NewOkResult(0)}},
			},
			{
				Query:    "ALTER TABLE m MODIFY COLUMN b INT AS (a + 1) STORED, ALTER COLUMN b DROP DEFAULT;",
				Expected: []sql.Row{{types.NewOkResult(0)}},
			},
			{
				Query:    "INSERT INTO m (a) VALUES (10);",
				Expected: []sql.Row{{types.NewOkResult(1)}},
			},
			{
				Query:    "SELECT * FROM m;",
				Expected: []sql.Row{{10, 11}},
			},
			{
				Query:    "INSERT INTO t (b0) VALUES (2);",
				Expected: []sql.Row{{types.NewOkResult(1)}},
			},
			{
				Query:    "SELECT * FROM t ORDER BY b0;",
				Expected: []sql.Row{{1, 2, 2}, {2, 3, 3}},
			},
		},
	},
}

var BrokenGeneratedColumnTests = []ScriptTest{
	{
		Name: "update a virtual column with a trigger",
		SetUpScript: []string{
			"create table t1 (a int primary key, b int, c int generated always as (a + b) virtual)",
			"create table t2 (a int primary key)",
			"create trigger t1insert before update on t1 for each row set new.c = 2",
		},
		Assertions: []ScriptTestAssertion{
			{
				// Not sure if this should be an error at trigger creation time or execution time
				Query:       "insert into t1 (a, b) values (1, 2), (3, 4)",
				ExpectedErr: sql.ErrGeneratedColumnValue,
			},
		},
	},
}
