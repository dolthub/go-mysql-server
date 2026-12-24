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
	"time"

	"github.com/dolthub/vitess/go/sqltypes"

	"github.com/dolthub/go-mysql-server/sql"
	"github.com/dolthub/go-mysql-server/sql/expression"
	"github.com/dolthub/go-mysql-server/sql/expression/function/aggregation"
	"github.com/dolthub/go-mysql-server/sql/types"
	"github.com/dolthub/go-mysql-server/testutils"
)

// WindowFunctionsScriptTests tests window function queries such as rank, dense_rank, percent_rank,
// first_value, last_value, lead, lag, and the bitwise aggregate functions.
var WindowFunctionsScriptTests = []ScriptTest{
	{
		Name: "window SUM over a DECIMAL column is exact",
		SetUpScript: []string{
			"CREATE TABLE decimal_windows (id int primary key, d decimal(6,2))",
			"INSERT INTO decimal_windows VALUES (1, 0.10), (2, 0.20), (3, NULL), (4, 0.30), (5, NULL)",
		},
		Assertions: []ScriptTestAssertion{
			{
				Query: "SELECT id, SUM(d) OVER (ORDER BY id) FROM decimal_windows ORDER BY id",
				Expected: []sql.Row{
					{1, "0.10"},
					{2, "0.30"},
					{3, "0.30"},
					{4, "0.60"},
					{5, "0.60"},
				},
			},
			{
				Query: "SELECT id, SUM(d) OVER (ORDER BY id ROWS BETWEEN 1 PRECEDING AND 1 FOLLOWING) FROM decimal_windows ORDER BY id",
				Expected: []sql.Row{
					{1, "0.30"},
					{2, "0.30"},
					{3, "0.50"},
					{4, "0.30"},
					{5, "0.30"},
				},
			},
			{
				// Frames holding only NULLs, or no rows at all, still sum to NULL.
				Query: "SELECT id, SUM(d) OVER (ORDER BY id ROWS BETWEEN 2 FOLLOWING AND 3 FOLLOWING) FROM decimal_windows ORDER BY id",
				Expected: []sql.Row{
					{1, "0.30"},
					{2, "0.30"},
					{3, nil},
					{4, nil},
					{5, nil},
				},
			},
		},
	},
	{
		Name: "nondeterministic window expressions are evaluated independently",
		SetUpScript: []string{
			"CREATE TABLE nondeterministic_windows (id int primary key)",
			"INSERT INTO nondeterministic_windows VALUES (1), (2)",
		},
		Assertions: []ScriptTestAssertion{
			{
				Query: "SELECT id, a = b AS same FROM (SELECT id, FIRST_VALUE(UUID()) OVER (ORDER BY id) AS a, FIRST_VALUE(UUID()) OVER (ORDER BY id) AS b FROM nondeterministic_windows) q ORDER BY id",
				Expected: []sql.Row{
					{1, false},
					{2, false},
				},
			},
			{
				Query:    "SELECT COUNT(DISTINCT a), COUNT(DISTINCT b), MIN(a <> b) FROM (SELECT FIRST_VALUE(UUID()) OVER (ORDER BY id ROWS BETWEEN UNBOUNDED PRECEDING AND CURRENT ROW) AS a, FIRST_VALUE(UUID()) OVER (ORDER BY id ROWS BETWEEN UNBOUNDED PRECEDING AND CURRENT ROW) AS b FROM nondeterministic_windows) q",
				Expected: []sql.Row{{int64(1), int64(1), true}},
			},
			{
				Query:    "SELECT COUNT(DISTINCT a), COUNT(DISTINCT b), MIN(a <> b) FROM (SELECT LAST_VALUE(UUID()) OVER (ORDER BY id ROWS BETWEEN CURRENT ROW AND UNBOUNDED FOLLOWING) AS a, LAST_VALUE(UUID()) OVER (ORDER BY id ROWS BETWEEN CURRENT ROW AND UNBOUNDED FOLLOWING) AS b FROM nondeterministic_windows) q",
				Expected: []sql.Row{{int64(1), int64(1), true}},
			},
		},
	},
	{
		Name: "regexp functions inside window aggregates are evaluated in every partition",
		SetUpScript: []string{
			"CREATE TABLE regexp_windows (g int primary key, v int not null, s varchar(8) not null)",
			"INSERT INTO regexp_windows VALUES (0, 10, 'a'), (1, 50, 'a'), (2, 7, 'b')",
		},
		Assertions: []ScriptTestAssertion{
			{
				Query:           "SELECT g, SUM(CASE WHEN REGEXP_LIKE(s, 'a') THEN v ELSE 0 END) OVER (PARTITION BY g) AS total FROM regexp_windows ORDER BY g",
				ExpectedColumns: sql.Schema{{Name: "g", Type: types.Int32}, {Name: "total", Type: types.MustCreateColumnDecimalType(32, 0)}},
				Expected: []sql.Row{
					{0, "10"},
					{1, "50"},
					{2, "0"},
				},
			},
			{
				Query:           "SELECT g, SUM(REGEXP_INSTR(s, 'a')) OVER (PARTITION BY g) AS pos FROM regexp_windows ORDER BY g",
				ExpectedColumns: sql.Schema{{Name: "g", Type: types.Int32}, {Name: "pos", Type: types.MustCreateColumnDecimalType(32, 0)}},
				Expected: []sql.Row{
					{0, "1"},
					{1, "1"},
					{2, "0"},
				},
			},
			{
				Query: "SELECT g, MAX(REGEXP_SUBSTR(s, 'a')) OVER (PARTITION BY g) AS m FROM regexp_windows ORDER BY g",
				Expected: []sql.Row{
					{0, "a"},
					{1, "a"},
					{2, nil},
				},
			},
			{
				Query: "SELECT g, MAX(REGEXP_REPLACE(s, 'a', 'x')) OVER (PARTITION BY g) AS m FROM regexp_windows ORDER BY g",
				Expected: []sql.Row{
					{0, "x"},
					{1, "x"},
					{2, "b"},
				},
			},
		},
	},
	{
		Name: "window function over grouped one-column input",
		SetUpScript: []string{
			"CREATE TABLE grouped_window (id INT PRIMARY KEY, g INT, k INT, v INT)",
			"INSERT INTO grouped_window VALUES (1,0,2,10), (2,0,1,20), (3,1,1,30)",
			"CREATE TABLE nullable_grouped_window (id INT PRIMARY KEY, g INT)",
			"INSERT INTO nullable_grouped_window VALUES (1,NULL), (2,NULL), (3,1), (4,1), (5,2)",
		},
		Assertions: []ScriptTestAssertion{
			{
				Query:    "SELECT g, ROW_NUMBER() OVER (ORDER BY g) AS r FROM grouped_window GROUP BY g ORDER BY g",
				Expected: []sql.Row{{0, int64(1)}, {1, int64(2)}},
			},
			{
				Query:    "SELECT g, ROW_NUMBER() OVER (PARTITION BY g ORDER BY g) AS r FROM grouped_window GROUP BY g ORDER BY g",
				Expected: []sql.Row{{0, int64(1)}, {1, int64(1)}},
			},
			{
				Query:    "SELECT g, ROW_NUMBER() OVER (ORDER BY COUNT(*)) AS r FROM grouped_window GROUP BY g ORDER BY g",
				Expected: []sql.Row{{0, int64(2)}, {1, int64(1)}},
			},
			{
				Query:    "SELECT g, ROW_NUMBER() OVER (ORDER BY g) + 10 AS r FROM grouped_window GROUP BY g ORDER BY g",
				Expected: []sql.Row{{0, int64(11)}, {1, int64(12)}},
			},
			{
				Query:    "SELECT g, ROW_NUMBER() OVER (ORDER BY g) AS r FROM grouped_window GROUP BY g HAVING g = 1 ORDER BY g",
				Expected: []sql.Row{{1, int64(1)}},
			},
			{
				Query:    "SELECT g, ROW_NUMBER() OVER (ORDER BY g) AS r FROM grouped_window GROUP BY g HAVING COUNT(*) = 2 ORDER BY g",
				Expected: []sql.Row{{0, int64(1)}},
			},
			{
				// https://github.com/dolthub/dolt/issues/12283
				Query:       "SELECT COUNT(*), v, LAG(v) OVER (ORDER BY id) AS prev FROM grouped_window HAVING prev IS NULL",
				ExpectedErr: sql.ErrWindowAliasInHaving,
			},
			{
				Query:       "SELECT g, COUNT(*) AS n, LAG(g) OVER (ORDER BY g) AS prev FROM grouped_window GROUP BY g HAVING prev IS NOT NULL",
				ExpectedErr: sql.ErrWindowAliasInHaving,
			},
			{
				Query:       "SELECT g, ROW_NUMBER() OVER (ORDER BY g) + 1 AS r FROM grouped_window GROUP BY g HAVING r > 1",
				ExpectedErr: sql.ErrWindowAliasInHaving,
			},
			{
				Query:       "SELECT g, RANK() OVER (ORDER BY g) AS r FROM grouped_window GROUP BY g HAVING COUNT(*) > 1 AND r > 1",
				ExpectedErr: sql.ErrWindowAliasInHaving,
			},
			{
				Query:       "SELECT g, SUM(v) AS s, SUM(SUM(v)) OVER (ORDER BY g) AS running FROM grouped_window GROUP BY g HAVING running > 30",
				ExpectedErr: sql.ErrWindowAliasInHaving,
			},
			{
				Query:       "SELECT g, ROW_NUMBER() OVER (ORDER BY g) AS r FROM grouped_window GROUP BY g HAVING (SELECT r) > 1",
				ExpectedErr: sql.ErrWindowAliasInHaving,
			},
			{
				Query:    "SELECT g, COUNT(*) AS n, ROW_NUMBER() OVER (PARTITION BY g ORDER BY g) AS r FROM grouped_window GROUP BY g ORDER BY g",
				Expected: []sql.Row{{0, int64(2), int64(1)}, {1, int64(1), int64(1)}},
			},
			{
				Query:    "SELECT g, ROW_NUMBER() OVER (PARTITION BY g ORDER BY g) AS r, COUNT(*) AS n FROM grouped_window GROUP BY g ORDER BY g",
				Expected: []sql.Row{{0, int64(1), int64(2)}, {1, int64(1), int64(1)}},
			},
			{
				Query:    "SELECT g, COUNT(*) AS n, ROW_NUMBER() OVER (PARTITION BY g ORDER BY g) AS r FROM nullable_grouped_window GROUP BY g ORDER BY g IS NOT NULL, g",
				Expected: []sql.Row{{nil, int64(2), int64(1)}, {1, int64(2), int64(1)}, {2, int64(1), int64(1)}},
			},
			{
				Query:    "SELECT ROW_NUMBER() OVER (ORDER BY g) + g AS mixed FROM grouped_window GROUP BY g ORDER BY g",
				Expected: []sql.Row{{int64(1)}, {int64(3)}},
			},
			{
				Query:    "SELECT COUNT(*) + ROW_NUMBER() OVER (ORDER BY g) AS mixed FROM grouped_window GROUP BY g",
				Expected: []sql.Row{{int64(3)}, {int64(3)}},
			},
			{
				Query:       "SELECT SUM(ROW_NUMBER() OVER (ORDER BY g)) FROM grouped_window GROUP BY g",
				ExpectedErr: sql.ErrWindowInvalidWindowFuncUse,
			},
		},
	},
	{
		Name: "window function is considered an aggregate function for group by validation",
		SetUpScript: []string{
			"CREATE TABLE window_gb_outer (id INT PRIMARY KEY, a INT)",
			"CREATE TABLE window_gb_inner (x INT)",
			"INSERT INTO window_gb_outer VALUES (1,1), (2,2), (3,3)",
			"INSERT INTO window_gb_inner VALUES (1), (1), (2)",
		},
		Assertions: []ScriptTestAssertion{
			{
				Query: "SELECT id FROM window_gb_outer WHERE EXISTS (SELECT ROW_NUMBER() OVER (ORDER BY x) FROM window_gb_inner WHERE window_gb_inner.x = window_gb_outer.a GROUP BY window_gb_inner.x) ORDER BY id",
				Expected: []sql.Row{
					{1}, {2},
				},
			},
		},
	},
	{
		Name: "literal window expressions over zero-width projected rows",
		SetUpScript: []string{
			"CREATE TABLE literal_windows (x int, g int)",
			"INSERT INTO literal_windows VALUES (1, 1), (2, 1), (3, 2)",
		},
		Assertions: []ScriptTestAssertion{
			{
				Query:    "SELECT COUNT(*) OVER () FROM literal_windows",
				Expected: []sql.Row{{int64(3)}, {int64(3)}, {int64(3)}},
			},
			{
				Query:           "SELECT SUM(1) OVER () FROM literal_windows",
				ExpectedColumns: sql.Schema{{Name: "SUM(1) OVER ()", Type: types.MustCreateColumnDecimalType(25, 0)}},
				Expected:        []sql.Row{{"3"}, {"3"}, {"3"}},
			},
			{
				Query:    "SELECT COUNT(0) OVER (PARTITION BY 1 + 0) FROM literal_windows",
				Expected: []sql.Row{{int64(3)}, {int64(3)}, {int64(3)}},
			},
			{
				Query:    "SELECT RANK() OVER () FROM literal_windows",
				Expected: []sql.Row{{uint64(1)}, {uint64(1)}, {uint64(1)}},
			},
			{
				Query:    "SELECT RANK() OVER (ORDER BY 1 + 0) FROM literal_windows",
				Expected: []sql.Row{{uint64(1)}, {uint64(1)}, {uint64(1)}},
			},
			{
				Query:    "SELECT DENSE_RANK() OVER () FROM literal_windows",
				Expected: []sql.Row{{uint64(1)}, {uint64(1)}, {uint64(1)}},
			},
			{
				Query:    "SELECT PERCENT_RANK() OVER () FROM literal_windows",
				Expected: []sql.Row{{float64(0)}, {float64(0)}, {float64(0)}},
			},
		},
	},
	{
		Name: "INET_NTOA round trip above signed 32-bit range",
		SetUpScript: []string{
			"CREATE TABLE inet_ntoa_test (ip VARCHAR(15))",
			"INSERT INTO inet_ntoa_test VALUES ('192.0.2.1')",
		},
		Query: `SELECT INET_NTOA(
			FIRST_VALUE(INET_ATON(ip)) OVER ()
		) FROM inet_ntoa_test`,
		Expected: []sql.Row{{"192.0.2.1"}},
	},
	{
		Name: "HOUR over a time-valued window result",
		SetUpScript: []string{
			"CREATE TABLE window_time_values (v VARCHAR(8))",
			"INSERT INTO window_time_values VALUES ('13:04:05')",
		},
		Query:    "SELECT HOUR(FIRST_VALUE(v) OVER ()) FROM window_time_values",
		Expected: []sql.Row{{13}},
	},
	{
		// https://github.com/dolthub/dolt/issues/11512
		Name: "customer reproduction: HOUR over a time-valued window result",
		SetUpScript: []string{
			"CREATE TABLE t(v VARCHAR(8))",
			"INSERT INTO t VALUES ('13:04:05')",
		},
		Query:    "SELECT HOUR(FIRST_VALUE(v) OVER ()) AS actual FROM t",
		Expected: []sql.Row{{13}},
	},
	{
		// https://github.com/dolthub/dolt/issues/11470
		Name:    "Window AVG drops a non-NULL nonnumeric VARCHAR",
		Dialect: "mysql",
		SetUpScript: []string{
			"CREATE TABLE t(id INT PRIMARY KEY, v VARCHAR(8));",
			"INSERT INTO t VALUES (1, 'aa'), (2, NULL), (3, '10');",
		},
		Assertions: []ScriptTestAssertion{
			{
				Query: `SELECT id,
       AVG(v) OVER (
         ORDER BY id
         ROWS BETWEEN CURRENT ROW AND CURRENT ROW
       ) AS wf
FROM t
ORDER BY id;`,
				Expected: []sql.Row{
					{1, float64(0)},
					{2, nil},
					{3, float64(10)},
				},
			},
			{
				Query: `SELECT id,
       AVG(v) OVER (
         ORDER BY id
         ROWS BETWEEN UNBOUNDED PRECEDING AND CURRENT ROW
       ) AS wf_avg,
       SUM(v) OVER (
         ORDER BY id
         ROWS BETWEEN UNBOUNDED PRECEDING AND CURRENT ROW
       ) AS wf_sum
FROM t
ORDER BY id;`,
				Expected: []sql.Row{
					{1, float64(0), float64(0)},
					{2, float64(0), float64(0)},
					{3, float64(5), float64(10)},
				},
			},
		},
	},
	{
		Name: "window functions preserve correlated subquery columns",
		SetUpScript: []string{
			"CREATE TABLE window_correlated (id INT PRIMARY KEY, c0 INT, c1 INT)",
			"INSERT INTO window_correlated VALUES (1, 10, 100), (2, 10, 200), (3, 20, 300)",
		},
		Assertions: []ScriptTestAssertion{
			{
				Query: "SELECT id, COUNT(*) OVER (PARTITION BY c0) AS w, (SELECT COUNT(*) FROM window_correlated t2 WHERE t2.c0 = t.c0) AS r FROM window_correlated t ORDER BY id",
				Expected: []sql.Row{
					{1, int64(2), int64(2)},
					{2, int64(2), int64(2)},
					{3, int64(1), int64(1)},
				},
			},
			{
				Query:           "SELECT id, ROW_NUMBER() OVER (ORDER BY id) AS rn, (SELECT SUM(t2.c1) FROM window_correlated t2 WHERE t2.c0 = t.c0) AS s FROM window_correlated t ORDER BY id",
				ExpectedColumns: sql.Schema{{Name: "id", Type: types.Int32}, {Name: "rn", Type: types.Int64}, {Name: "s", Type: types.MustCreateColumnDecimalType(32, 0)}},
				Expected: []sql.Row{
					{1, int64(1), "300"},
					{2, int64(2), "300"},
					{3, int64(3), "300"},
				},
			},
		},
	},
	{
		Name: "window function and correlated scalar subquery writes (CTAS and INSERT SELECT)",
		SetUpScript: []string{
			"CREATE TABLE m0 (id INT PRIMARY KEY, c0 INT)",
			"INSERT INTO m0 VALUES (1, 10), (2, 20)",
			"CREATE TABLE r (id INT PRIMARY KEY, rn INT, c INT)",
		},
		Assertions: []ScriptTestAssertion{
			{
				Query: "CREATE TABLE c AS SELECT id, " +
					"ROW_NUMBER() OVER (ORDER BY id) AS rn, " +
					"(SELECT COUNT(*) FROM m0 x WHERE x.c0 = m0.c0) AS c " +
					"FROM m0",
			},
			{
				Query:    "SELECT id, c FROM c ORDER BY id",
				Expected: []sql.Row{{1, 1}, {2, 1}},
			},
			{
				// TODO: Doltgres does not yet translate built-in bigint expression types for INSERT sources.
				Dialect: "mysql",
				Query: "INSERT INTO r SELECT id, " +
					"ROW_NUMBER() OVER (ORDER BY id), " +
					"(SELECT COUNT(*) FROM m0 x WHERE x.c0 = m0.c0) " +
					"FROM m0",
			},
			{
				Dialect:  "mysql",
				Query:    "SELECT id, rn, c FROM r ORDER BY id",
				Expected: []sql.Row{{1, 1, 1}, {2, 2, 1}},
			},
		},
	},
	{
		Name: "ceil and floor do not mutate shared decimal window results",
		SetUpScript: []string{
			"CREATE TABLE decimal_window_values (id BIGINT, d DECIMAL(10,2))",
			"INSERT INTO decimal_window_values VALUES (1, 12.34), (2, 12.34), (3, -12.34), (4, -12.34)",
		},
		Assertions: []ScriptTestAssertion{
			{
				Query: "SELECT id, d, CEIL(d), FLOOR(d) FROM (SELECT id, MAX(d) OVER (PARTITION BY d) AS d FROM decimal_window_values) s ORDER BY id",
				Expected: []sql.Row{
					{int64(1), "12.34", int64(13), int64(12)},
					{int64(2), "12.34", int64(13), int64(12)},
					{int64(3), "-12.34", int64(-12), int64(-13)},
					{int64(4), "-12.34", int64(-12), int64(-13)},
				},
			},
		},
	},
	{
		Name: "window functions, empty table",
		SetUpScript: []string{
			"CREATE TABLE empty_tbl (a int, b int)",
		},
		Assertions: []ScriptTestAssertion{
			{
				Query:    `SELECT a, rank() over (order by b) FROM empty_tbl order by a`,
				Expected: []sql.Row{},
			},
			{
				Query:    `SELECT a, dense_rank() over (order by b) FROM empty_tbl order by a`,
				Expected: []sql.Row{},
			},
			{
				Query:    `SELECT a, percent_rank() over (order by b) FROM empty_tbl order by a`,
				Expected: []sql.Row{},
			},
		},
	},
	{
		Name: "window functions, rank/dense_rank/percent_rank partitioned by subject",
		SetUpScript: []string{
			"CREATE TABLE results (name varchar(20), subject varchar(20), mark int)",
			"INSERT INTO results VALUES ('Pratibha', 'Maths', 100),('Ankita','Science',80),('Swarna','English',100),('Ankita','Maths',65),('Pratibha','Science',80),('Swarna','Science',50),('Pratibha','English',70),('Swarna','Maths',85),('Ankita','English',90)",
		},
		Assertions: []ScriptTestAssertion{
			{
				Query: `SELECT subject, name, mark, rank() OVER (partition by subject order by mark desc ) FROM results order by subject, mark desc, name`,
				Expected: []sql.Row{
					{"English", "Swarna", 100, uint64(1)},
					{"English", "Ankita", 90, uint64(2)},
					{"English", "Pratibha", 70, uint64(3)},
					{"Maths", "Pratibha", 100, uint64(1)},
					{"Maths", "Swarna", 85, uint64(2)},
					{"Maths", "Ankita", 65, uint64(3)},
					{"Science", "Ankita", 80, uint64(1)},
					{"Science", "Pratibha", 80, uint64(1)},
					{"Science", "Swarna", 50, uint64(3)},
				},
			},
			{
				Query: `SELECT subject, name, mark, dense_rank() OVER (partition by subject order by mark desc ) FROM results order by subject, mark desc, name`,
				Expected: []sql.Row{
					{"English", "Swarna", 100, uint64(1)},
					{"English", "Ankita", 90, uint64(2)},
					{"English", "Pratibha", 70, uint64(3)},
					{"Maths", "Pratibha", 100, uint64(1)},
					{"Maths", "Swarna", 85, uint64(2)},
					{"Maths", "Ankita", 65, uint64(3)},
					{"Science", "Ankita", 80, uint64(1)},
					{"Science", "Pratibha", 80, uint64(1)},
					{"Science", "Swarna", 50, uint64(2)},
				},
			},
			{
				Query: `SELECT subject, name, mark, percent_rank() OVER (partition by subject order by mark desc ) FROM results order by subject, mark desc, name`,
				Expected: []sql.Row{
					{"English", "Swarna", 100, float64(0)},
					{"English", "Ankita", 90, float64(0.5)},
					{"English", "Pratibha", 70, float64(1)},
					{"Maths", "Pratibha", 100, float64(0)},
					{"Maths", "Swarna", 85, float64(0.5)},
					{"Maths", "Ankita", 65, float64(1)},
					{"Science", "Ankita", 80, float64(0)},
					{"Science", "Pratibha", 80, float64(0)},
					{"Science", "Swarna", 50, float64(1)},
				},
			},
		},
	},
	{
		Name: "window functions, rank/percent_rank/first_value/last_value/lead/lag",
		SetUpScript: []string{
			"CREATE TABLE t1 (a INTEGER PRIMARY KEY, b INTEGER, c integer)",
			"INSERT INTO t1 VALUES (0,0,0), (1,1,1), (2,2,0), (3,0,0), (4,1,0), (5,3,0)",
		},
		Assertions: []ScriptTestAssertion{
			{
				Query: `SELECT a, percent_rank() over (order by b) FROM t1 order by a`,
				Expected: []sql.Row{
					{0, 0.0},
					{1, 0.4},
					{2, 0.8},
					{3, 0.0},
					{4, 0.4},
					{5, 1.0},
				},
			},
			{
				Query: `SELECT a, rank() over (order by b) FROM t1 order by a`,
				Expected: []sql.Row{
					{0, uint64(1)},
					{1, uint64(3)},
					{2, uint64(5)},
					{3, uint64(1)},
					{4, uint64(3)},
					{5, uint64(6)},
				},
			},
			{
				Query: `SELECT a, dense_rank() over (order by b) FROM t1 order by a`,
				Expected: []sql.Row{
					{0, uint64(1)},
					{1, uint64(2)},
					{2, uint64(3)},
					{3, uint64(1)},
					{4, uint64(2)},
					{5, uint64(4)},
				},
			},
			{
				Query: `SELECT a, percent_rank() over (order by b desc) FROM t1 order by a`,
				Expected: []sql.Row{
					{0, 0.8},
					{1, 0.4},
					{2, 0.2},
					{3, 0.8},
					{4, 0.4},
					{5, 0.0},
				},
			},
			{
				Query: `SELECT a, rank() over (order by b desc) FROM t1 order by a`,
				Expected: []sql.Row{
					{0, uint64(5)},
					{1, uint64(3)},
					{2, uint64(2)},
					{3, uint64(5)},
					{4, uint64(3)},
					{5, uint64(1)},
				},
			},
			{
				Query: `SELECT a, dense_rank() over (order by b desc) FROM t1 order by a`,
				Expected: []sql.Row{
					{0, uint64(4)},
					{1, uint64(3)},
					{2, uint64(2)},
					{3, uint64(4)},
					{4, uint64(3)},
					{5, uint64(1)},
				},
			},
			{
				Query: `SELECT a, percent_rank() over (partition by c order by b) FROM t1 order by a`,
				Expected: []sql.Row{
					{0, 0.0},
					{1, 0.0},
					{2, 0.75},
					{3, 0.0},
					{4, 0.5},
					{5, 1.0},
				},
			},
			{
				Query: `SELECT a, rank() over (partition by c order by b) FROM t1 order by a`,
				Expected: []sql.Row{
					{0, uint64(1)},
					{1, uint64(1)},
					{2, uint64(4)},
					{3, uint64(1)},
					{4, uint64(3)},
					{5, uint64(5)},
				},
			},
			{
				Query: `SELECT a, dense_rank() over (partition by c order by b) FROM t1 order by a`,
				Expected: []sql.Row{
					{0, uint64(1)},
					{1, uint64(1)},
					{2, uint64(3)},
					{3, uint64(1)},
					{4, uint64(2)},
					{5, uint64(4)},
				},
			},
			{
				Query: `SELECT a, percent_rank() over (partition by b order by c) FROM t1 order by a`,
				Expected: []sql.Row{
					{0, 0.0},
					{1, 1.0},
					{2, 0.0},
					{3, 0.0},
					{4, 0.0},
					{5, 0.0},
				},
			},
			{
				Query: `SELECT a, rank() over (partition by b order by c) FROM t1 order by a`,
				Expected: []sql.Row{
					{0, uint64(1)},
					{1, uint64(2)},
					{2, uint64(1)},
					{3, uint64(1)},
					{4, uint64(1)},
					{5, uint64(1)},
				},
			},
			{
				Query: `SELECT a, dense_rank() over (partition by b order by c) FROM t1 order by a`,
				Expected: []sql.Row{
					{0, uint64(1)},
					{1, uint64(2)},
					{2, uint64(1)},
					{3, uint64(1)},
					{4, uint64(1)},
					{5, uint64(1)},
				},
			},
			{
				// no order by clause -> all rows are peers
				Query: `SELECT a, percent_rank() over (partition by b) FROM t1 order by a`,
				Expected: []sql.Row{
					{0, 0.0},
					{1, 0.0},
					{2, 0.0},
					{3, 0.0},
					{4, 0.0},
					{5, 0.0},
				},
			},
			{
				// no order by clause -> all rows are peers
				Query: `SELECT a, rank() over (partition by b) FROM t1 order by a`,
				Expected: []sql.Row{
					{0, uint64(1)},
					{1, uint64(1)},
					{2, uint64(1)},
					{3, uint64(1)},
					{4, uint64(1)},
					{5, uint64(1)},
				},
			},
			{
				// no order by clause -> all rows are peers
				Query: `SELECT a, dense_rank() over (partition by b) FROM t1 order by a`,
				Expected: []sql.Row{
					{0, uint64(1)},
					{1, uint64(1)},
					{2, uint64(1)},
					{3, uint64(1)},
					{4, uint64(1)},
					{5, uint64(1)},
				},
			},
			{
				Query: `SELECT a, first_value(b) over (partition by c order by b) FROM t1 order by a`,
				Expected: []sql.Row{
					{0, 0},
					{1, 1},
					{2, 0},
					{3, 0},
					{4, 0},
					{5, 0},
				},
			},
			{
				Query: `SELECT a, first_value(a) over (partition by b order by a ASC, c ASC) FROM t1 order by a`,
				Expected: []sql.Row{
					{0, 0},
					{1, 1},
					{2, 2},
					{3, 0},
					{4, 1},
					{5, 5},
				},
			},
			{
				Query: `SELECT a, first_value(a-1) over (partition by b order by a ASC, c ASC) FROM t1 order by a`,
				Expected: []sql.Row{
					{0, -1},
					{1, 0},
					{2, 1},
					{3, -1},
					{4, 0},
					{5, 4},
				},
			},
			{
				Query: `SELECT a, first_value(c) over (partition by b order by a) FROM t1 order by a*b,a`,
				Expected: []sql.Row{
					{0, 0},
					{3, 0},
					{1, 1},
					{2, 0},
					{4, 1},
					{5, 0},
				},
			},
			{
				Query: `SELECT a, lead(a) over (partition by c order by a) FROM t1 order by a`,
				Expected: []sql.Row{
					{0, 2},
					{1, nil},
					{2, 3},
					{3, 4},
					{4, 5},
					{5, nil},
				},
			},
			{
				Query: `SELECT a, lead(a, 1) over (partition by c order by a) FROM t1 order by a`,
				Expected: []sql.Row{
					{0, 2},
					{1, nil},
					{2, 3},
					{3, 4},
					{4, 5},
					{5, nil},
				},
			},
			{
				Query: `SELECT a, lead(a+2) over (partition by c order by a) FROM t1 order by a`,
				Expected: []sql.Row{
					{0, 4},
					{1, nil},
					{2, 5},
					{3, 6},
					{4, 7},
					{5, nil},
				},
			},
			{
				Query: `SELECT a, lead(a, 1, a-1) over (partition by c order by a) FROM t1 order by a`,
				Expected: []sql.Row{
					{0, 2},
					{1, 0},
					{2, 3},
					{3, 4},
					{4, 5},
					{5, 4},
				},
			},
			{
				Query: `SELECT a, lead(a, 0) over (partition by c order by a) FROM t1 order by a`,
				Expected: []sql.Row{
					{0, 0},
					{1, 1},
					{2, 2},
					{3, 3},
					{4, 4},
					{5, 5},
				},
			},
			{
				Query: `SELECT a, lead(a, 1, -1) over (partition by c order by a) FROM t1 order by a`,
				Expected: []sql.Row{
					{0, 2},
					{1, -1},
					{2, 3},
					{3, 4},
					{4, 5},
					{5, -1},
				},
			},
			{
				Query: `SELECT a, lead(a, 3, -1) over (partition by c order by a) FROM t1 order by a`,
				Expected: []sql.Row{
					{0, 4},
					{1, -1},
					{2, 5},
					{3, -1},
					{4, -1},
					{5, -1},
				},
			},
			{
				Query: `SELECT a, lead('s') over (partition by c order by a) FROM t1 order by a`,
				Expected: []sql.Row{
					{0, "s"},
					{1, nil},
					{2, "s"},
					{3, "s"},
					{4, "s"},
					{5, nil},
				},
			},
			{
				Query: `SELECT a, last_value(b) over (partition by c order by b) FROM t1 order by a`,
				Expected: []sql.Row{
					{0, 0},
					{1, 1},
					{2, 2},
					{3, 0},
					{4, 1},
					{5, 3},
				},
			},
			{
				Query: `SELECT a, last_value(a) over (partition by b order by a ASC, c ASC) FROM t1 order by a`,
				Expected: []sql.Row{
					{0, 0},
					{1, 1},
					{2, 2},
					{3, 3},
					{4, 4},
					{5, 5},
				},
			},
			{
				Query: `SELECT a, last_value(a-1) over (partition by b order by a ASC, c ASC) FROM t1 order by a`,
				Expected: []sql.Row{
					{0, -1},
					{1, 0},
					{2, 1},
					{3, 2},
					{4, 3},
					{5, 4},
				},
			},
			{
				Query: `SELECT a, last_value(c) over (partition by b order by c) FROM t1 order by a*b,a`,
				Expected: []sql.Row{
					{0, 0},
					{3, 0},
					{1, 1},
					{2, 0},
					{4, 0},
					{5, 0},
				},
			},
			{
				Query: `SELECT a, lag(a) over (partition by c order by a) FROM t1 order by a`,
				Expected: []sql.Row{
					{0, nil},
					{1, nil},
					{2, 0},
					{3, 2},
					{4, 3},
					{5, 4},
				},
			},
			{
				Query: `SELECT a, lag(a, 1) over (partition by c order by a) FROM t1 order by a`,
				Expected: []sql.Row{
					{0, nil},
					{1, nil},
					{2, 0},
					{3, 2},
					{4, 3},
					{5, 4},
				},
			},
			{
				Query: `SELECT a, lag(a+2) over (partition by c order by a) FROM t1 order by a`,
				Expected: []sql.Row{
					{0, nil},
					{1, nil},
					{2, 2},
					{3, 4},
					{4, 5},
					{5, 6},
				},
			},
			{
				Query: `SELECT a, lag(a, 1, a-1) over (partition by c order by a) FROM t1 order by a`,
				Expected: []sql.Row{
					{0, -1},
					{1, 0},
					{2, 0},
					{3, 2},
					{4, 3},
					{5, 4},
				},
			},
			{
				Query: `SELECT a, lag(a, 0) over (partition by c order by a) FROM t1 order by a`,
				Expected: []sql.Row{
					{0, 0},
					{1, 1},
					{2, 2},
					{3, 3},
					{4, 4},
					{5, 5},
				},
			},
			{
				Query: `SELECT a, lag(a, 1, -1) over (partition by c order by a) FROM t1 order by a`,
				Expected: []sql.Row{
					{0, -1},
					{1, -1},
					{2, 0},
					{3, 2},
					{4, 3},
					{5, 4},
				},
			},
			{
				Query: `SELECT a, lag(a, 3, -1) over (partition by c order by a) FROM t1 order by a`,
				Expected: []sql.Row{
					{0, -1},
					{1, -1},
					{2, -1},
					{3, -1},
					{4, 0},
					{5, 2},
				},
			},
			{
				Query: `SELECT a, lag('s') over (partition by c order by a) FROM t1 order by a`,
				Expected: []sql.Row{
					{0, nil},
					{1, nil},
					{2, "s"},
					{3, "s"},
					{4, "s"},
					{5, "s"},
				},
			},
			{
				Query:       "SELECT a, lag(a, -1) over (partition by c) FROM t1",
				ExpectedErr: expression.ErrInvalidOffset,
			},
			{
				Query:       "SELECT a, lag(a, 's') over (partition by c) FROM t1",
				ExpectedErr: expression.ErrInvalidOffset,
			},
		},
	},
	{
		Name:    "FIRST_VALUE nullability for empty frames",
		Dialect: "mysql",
		SetUpScript: []string{
			"CREATE TABLE first_value_input (id INT PRIMARY KEY, v INT NOT NULL)",
			"INSERT INTO first_value_input VALUES (1, 10)",
			`CREATE TABLE first_value_output AS
				SELECT id, FIRST_VALUE(v) OVER (
					ORDER BY id ROWS BETWEEN 2 FOLLOWING AND 2 FOLLOWING
				) AS wf FROM first_value_input`,
		},
		Query:    "SELECT id, wf FROM first_value_output",
		Expected: []sql.Row{{1, nil}},
	},
	{
		// https://github.com/dolthub/dolt/issues/11471
		Name:    "customer reproduction: FIRST_VALUE nullability for empty frames",
		Dialect: "mysql",
		SetUpScript: []string{
			"CREATE TABLE t(id INT PRIMARY KEY, v INT NOT NULL)",
			"INSERT INTO t VALUES (1,10)",
			`CREATE TABLE out_w AS
				SELECT id,
					FIRST_VALUE(v) OVER (
						ORDER BY id ROWS BETWEEN 2 FOLLOWING AND 2 FOLLOWING
					) AS wf
				FROM t`,
		},
		Query:    "SELECT id, wf FROM out_w",
		Expected: []sql.Row{{1, nil}},
	},
	{
		// https://github.com/dolthub/dolt/issues/11941
		Name:    "customer reproduction: CTAS materializes untyped NULL",
		Dialect: "mysql",
		SetUpScript: []string{
			"CREATE TABLE t(id INT PRIMARY KEY, g INT)",
			"INSERT INTO t VALUES (1,1),(2,2)",
			`CREATE TABLE out_t AS
				SELECT id,
				       FIRST_VALUE(NULL) OVER (
				         PARTITION BY g
				         RANGE BETWEEN CURRENT ROW AND CURRENT ROW
				       ) AS wf
				FROM t`,
		},
		Assertions: []ScriptTestAssertion{
			{
				Query:    "SELECT id, wf FROM out_t ORDER BY id",
				Expected: []sql.Row{{1, nil}, {2, nil}},
			},
			{
				Query:    "SHOW CREATE TABLE out_t",
				Expected: []sql.Row{{"out_t", "CREATE TABLE `out_t` (\n  `id` int NOT NULL,\n  `wf` varbinary(0)\n) ENGINE=InnoDB DEFAULT CHARSET=utf8mb4 COLLATE=utf8mb4_0900_bin"}},
			},
		},
	},
	{
		// https://github.com/dolthub/dolt/issues/11468
		Name: "FIRST_VALUE receives star placeholder",
		SetUpScript: []string{
			"CREATE TABLE t(id INT PRIMARY KEY, v INT NOT NULL)",
			"INSERT INTO t VALUES (1, 10), (2, 20)",
		},
		Assertions: []ScriptTestAssertion{
			{
				Query:       "SELECT FIRST_VALUE(*) OVER (ORDER BY id) AS first_row FROM t",
				ExpectedErr: sql.ErrSyntaxError,
			},
		},
	},
	{
		Name: "bitwise window aggregates",
		SetUpScript: []string{
			"CREATE TABLE bitwise_window_values (id INT PRIMARY KEY, v INT)",
			"INSERT INTO bitwise_window_values VALUES (1, 1), (2, 3)",
		},
		Query: `SELECT id,
			BIT_AND(v) OVER (ORDER BY id ROWS BETWEEN UNBOUNDED PRECEDING AND CURRENT ROW),
			BIT_OR(v) OVER (ORDER BY id ROWS BETWEEN UNBOUNDED PRECEDING AND CURRENT ROW),
			BIT_XOR(v) OVER (ORDER BY id ROWS BETWEEN UNBOUNDED PRECEDING AND CURRENT ROW)
			FROM bitwise_window_values ORDER BY id`,
		Expected: []sql.Row{
			{1, uint64(1), uint64(1), uint64(1)},
			{2, uint64(1), uint64(3), uint64(2)},
		},
	},
	{
		// https://github.com/dolthub/dolt/issues/11390
		Name: "customer reproduction: bitwise window aggregates",
		SetUpScript: []string{
			"CREATE TABLE t(id INT PRIMARY KEY, v INT)",
			"INSERT INTO t VALUES (1, 1), (2, 3)",
		},
		Assertions: []ScriptTestAssertion{
			{Query: "SELECT BIT_AND(v) AS ordinary_bit_and FROM t", Expected: []sql.Row{{uint64(1)}}},
			{
				Query: `SELECT id, BIT_AND(v) OVER (
					ORDER BY id ROWS BETWEEN UNBOUNDED PRECEDING AND CURRENT ROW
				) AS wf FROM t ORDER BY id`,
				Expected: []sql.Row{{1, uint64(1)}, {2, uint64(1)}},
			},
			{
				Query: `SELECT id, BIT_OR(v) OVER (
					ORDER BY id ROWS BETWEEN UNBOUNDED PRECEDING AND CURRENT ROW
				) AS wf FROM t ORDER BY id`,
				Expected: []sql.Row{{1, uint64(1)}, {2, uint64(3)}},
			},
			{
				Query: `SELECT id, BIT_XOR(v) OVER (
					ORDER BY id ROWS BETWEEN UNBOUNDED PRECEDING AND CURRENT ROW
				) AS wf FROM t ORDER BY id`,
				Expected: []sql.Row{{1, uint64(1)}, {2, uint64(2)}},
			},
		},
	},
	{
		Name: "window functions, bit_and/bit_or/bit_xor",
		SetUpScript: []string{
			"CREATE TABLE t2 (a int, b int, c int)",
			"INSERT INTO t2 VALUES (1,1,1), (3,2,2), (7,4,5)",
		},
		Assertions: []ScriptTestAssertion{
			{
				Query:    `SELECT bit_and(a), bit_or(b), bit_xor(c) FROM t2`,
				Expected: []sql.Row{{uint64(1), uint64(7), uint64(6)}},
			},
		},
	},
	{
		Name: "window functions, bit_and/bit_or/bit_xor over non-numeric column",
		SetUpScript: []string{
			"CREATE TABLE t3 (x varchar(100))",
			"INSERT INTO t3 VALUES ('these'), ('are'), ('strings')",
		},
		Assertions: []ScriptTestAssertion{
			{
				Query:    `SELECT bit_and(x) from t3`,
				Expected: []sql.Row{{uint64(0)}},
			},
			{
				Query:    `SELECT bit_or(x) from t3`,
				Expected: []sql.Row{{uint64(0)}},
			},
			{
				Query:    `SELECT bit_xor(x) from t3`,
				Expected: []sql.Row{{uint64(0)}},
			},
		},
	},
	{
		Name: "window functions, bit_and/bit_or/bit_xor over empty table",
		SetUpScript: []string{
			"CREATE TABLE t4 (x int)",
		},
		Assertions: []ScriptTestAssertion{
			{
				Query:    `SELECT bit_and(x) from t4`,
				Expected: []sql.Row{{^uint64(0)}},
			},
			{
				Query:    `SELECT bit_or(x) from t4`,
				Expected: []sql.Row{{uint64(0)}},
			},
			{
				Query:    `SELECT bit_xor(x) from t4`,
				Expected: []sql.Row{{uint64(0)}},
			},
		},
	},
	{
		Name: "unary negation of ROW_NUMBER",
		SetUpScript: []string{
			"CREATE TABLE row_number_values (id INT PRIMARY KEY, g INT, k INT NOT NULL)",
			"INSERT INTO row_number_values VALUES (1, 0, 0), (2, 0, 1)",
		},
		Query: `SELECT id, -(ROW_NUMBER() OVER (
			PARTITION BY g ORDER BY k, id
			ROWS BETWEEN UNBOUNDED PRECEDING AND CURRENT ROW
		)) FROM row_number_values ORDER BY id`,
		Expected: []sql.Row{{1, int64(-1)}, {2, int64(-2)}},
	},
	{
		// https://github.com/dolthub/dolt/issues/11420
		Name: "customer reproduction: unary negation of ROW_NUMBER",
		SetUpScript: []string{
			"CREATE TABLE t(id INT PRIMARY KEY,g INT,k INT NOT NULL,v INT NOT NULL)",
			"INSERT INTO t VALUES (1,0,0,10),(2,0,1,20)",
		},
		Query: `SELECT id,
			-(ROW_NUMBER() OVER (
				PARTITION BY g
				ORDER BY k ASC,id ASC
				ROWS BETWEEN UNBOUNDED PRECEDING AND CURRENT ROW
			)) AS wf
			FROM t
			ORDER BY id`,
		Expected: []sql.Row{{1, int64(-1)}, {2, int64(-2)}},
	},
	{
		Name: "window functions, row_number partitioned by multiple columns",
		SetUpScript: []string{
			"CREATE TABLE t5 (a INTEGER, b INTEGER)",
			"INSERT INTO t5 VALUES (0,0), (0,1), (1,0), (1,1)",
		},
		Assertions: []ScriptTestAssertion{
			{
				Query: `SELECT a, b, row_number() over (partition by a, b) FROM t5 order by a, b`,
				Expected: []sql.Row{
					{0, 0, 1},
					{0, 1, 1},
					{1, 0, 1},
					{1, 1, 1},
				},
			},
		},
	},
	{
		Name: "window functions, row_number partitioned by NULL keys",
		SetUpScript: []string{
			"CREATE TABLE nullable_partition_keys (id INT PRIMARY KEY, g INT NULL)",
			"INSERT INTO nullable_partition_keys VALUES (1, NULL), (2, NULL), (3, 1)",
		},
		Query: "SELECT id, ROW_NUMBER() OVER (PARTITION BY g ORDER BY id) FROM nullable_partition_keys ORDER BY id",
		Expected: []sql.Row{
			{int64(1), int64(1)},
			{int64(2), int64(2)},
			{int64(3), int64(1)},
		},
	},
	{
		Name: "case-sensitive literals in window expressions",
		Query: `SELECT
			FIRST_VALUE(ASCII('a')) OVER (),
			FIRST_VALUE(ASCII('A')) OVER ()`,
		Expected: []sql.Row{{uint8(97), uint8(65)}},
	},
	{
		// https://github.com/dolthub/dolt/issues/11497
		Name: "customer reproduction: case-sensitive literals in window expressions",
		SetUpScript: []string{
			"CREATE TABLE t(id INT PRIMARY KEY, v INT NOT NULL)",
			"INSERT INTO t VALUES (1,10),(2,20)",
		},
		Query: `SELECT id,
			FIRST_VALUE(ASCII('a')) OVER (ORDER BY id) AS lower_literal,
			FIRST_VALUE(ASCII('A')) OVER (ORDER BY id) AS upper_literal
			FROM t
			ORDER BY id`,
		Expected: []sql.Row{{1, uint8(97), uint8(65)}, {2, uint8(97), uint8(65)}},
	},
	{
		Name: "sibling window aggregates with different frames",
		SetUpScript: []string{
			"CREATE TABLE distinct_window_frames (id INT PRIMARY KEY, g INT, v INT NOT NULL)",
			"INSERT INTO distinct_window_frames VALUES (1, 0, 10), (2, 0, 20)",
		},
		Assertions: []ScriptTestAssertion{
			{
				Query: `SELECT id,
			SUM(v) OVER (PARTITION BY g ORDER BY id ROWS BETWEEN UNBOUNDED PRECEDING AND UNBOUNDED FOLLOWING),
			SUM(v) OVER (PARTITION BY g ORDER BY id ROWS BETWEEN UNBOUNDED PRECEDING AND CURRENT ROW)
			FROM distinct_window_frames ORDER BY id`,
				ExpectedColumns: sql.Schema{{Name: "id", Type: types.Int32}, {Name: "SUM(v) OVER (PARTITION BY g ORDER BY id ROWS BETWEEN UNBOUNDED PRECEDING AND UNBOUNDED FOLLOWING)", Type: types.MustCreateColumnDecimalType(32, 0)}, {Name: "SUM(v) OVER (PARTITION BY g ORDER BY id ROWS BETWEEN UNBOUNDED PRECEDING AND CURRENT ROW)", Type: types.MustCreateColumnDecimalType(32, 0)}},
				Expected: []sql.Row{
					{1, "30", "10"},
					{2, "30", "30"},
				},
			},
		},
	},
	{
		// https://github.com/dolthub/dolt/issues/11419
		Name: "customer reproduction: correlated scalar subquery in window ordering",
		SetUpScript: []string{
			"CREATE TABLE window_correlated_order (id INT PRIMARY KEY, g INT, v INT NOT NULL)",
			"CREATE TABLE window_correlated_delta (g INT PRIMARY KEY, delta INT NOT NULL)",
			"INSERT INTO window_correlated_order VALUES (1, 0, 10), (2, 0, 20)",
			"INSERT INTO window_correlated_delta VALUES (0, 7)",
		},
		Assertions: []ScriptTestAssertion{
			{
				Query: `SELECT t.id,
			SUM(t.v) OVER (
				PARTITION BY t.g
				ORDER BY (SELECT d.delta FROM window_correlated_delta d WHERE d.g = t.g), t.id
				ROWS BETWEEN UNBOUNDED PRECEDING AND CURRENT ROW
			) AS wf
			FROM window_correlated_order t
			ORDER BY t.id`,
				ExpectedColumns: sql.Schema{{Name: "id", Type: types.Int32}, {Name: "wf", Type: types.MustCreateColumnDecimalType(32, 0)}},
				Expected:        []sql.Row{{1, "10"}, {2, "30"}},
			},
		},
	},
	{
		// https://github.com/dolthub/dolt/issues/11392
		Name: "customer reproduction: MySQL distinct aggregate window behavior",
		// PostgreSQL rejects these forms with different errors and SQLSTATEs.
		Dialect: "mysql",
		Assertions: []ScriptTestAssertion{
			{
				Query:       "SELECT COUNT(DISTINCT *) OVER () FROM (SELECT 1 AS v) t",
				ExpectedErr: sql.ErrSyntaxError,
			},
			{
				Query:          "SELECT COUNT(DISTINCT v) OVER (ORDER BY id ROWS BETWEEN UNBOUNDED PRECEDING AND CURRENT ROW) FROM (SELECT 1 AS id, 1 AS v UNION ALL SELECT 2, 1 UNION ALL SELECT 3, 2) t",
				ExpectedErrStr: "This version of MySQL doesn't yet support '<window function>(DISTINCT ..)' (errno 1235) (sqlstate 42000)",
			},
			{
				Query:          "SELECT COUNT(DISTINCT v, id) OVER () FROM (SELECT 1 AS id, 1 AS v UNION ALL SELECT 2, 1) t",
				ExpectedErrStr: "This version of MySQL doesn't yet support '<window function>(DISTINCT ..)' (errno 1235) (sqlstate 42000)",
			},
			{
				Query:          "SELECT SUM(DISTINCT v) OVER (ORDER BY id ROWS BETWEEN 1 PRECEDING AND CURRENT ROW) FROM (SELECT 1 AS id, 1 AS v UNION ALL SELECT 2, 1 UNION ALL SELECT 3, 2) t",
				ExpectedErrStr: "This version of MySQL doesn't yet support '<window function>(DISTINCT ..)' (errno 1235) (sqlstate 42000)",
			},
			{
				Query:          "SELECT AVG(DISTINCT v) OVER () FROM (SELECT 1.00 AS v UNION ALL SELECT 1.00 UNION ALL SELECT 4.00) t",
				ExpectedErrStr: "This version of MySQL doesn't yet support '<window function>(DISTINCT ..)' (errno 1235) (sqlstate 42000)",
			},
			{
				Query:    "SELECT MIN(DISTINCT v) OVER () FROM (SELECT 1 AS v UNION ALL SELECT 2) t",
				Expected: []sql.Row{{1}, {1}},
			},
			{
				Query:    "SELECT MAX(DISTINCT v) OVER () FROM (SELECT 1 AS v UNION ALL SELECT 2) t",
				Expected: []sql.Row{{2}, {2}},
			},
		},
	},
	{
		// https://github.com/dolthub/dolt/issues/11395
		Name: "customer reproduction: sibling window aggregates with different frames",
		SetUpScript: []string{
			"CREATE TABLE t(id INT PRIMARY KEY, g INT, v INT NOT NULL)",
			"INSERT INTO t VALUES (1, 0, 10), (2, 0, 20)",
		},
		Assertions: []ScriptTestAssertion{
			{
				Query: `SELECT id,
			SUM(v) OVER (
				PARTITION BY g ORDER BY id
				ROWS BETWEEN UNBOUNDED PRECEDING AND UNBOUNDED FOLLOWING
			) AS full_v,
			SUM(v) OVER (
				PARTITION BY g ORDER BY id
				ROWS BETWEEN UNBOUNDED PRECEDING AND CURRENT ROW
			) AS running_v
			FROM t
			ORDER BY id`,
				ExpectedColumns: sql.Schema{{Name: "id", Type: types.Int32}, {Name: "full_v", Type: types.MustCreateColumnDecimalType(32, 0)}, {Name: "running_v", Type: types.MustCreateColumnDecimalType(32, 0)}},
				Expected:        []sql.Row{{1, "30", "10"}, {2, "30", "30"}},
			},
		},
	},
	{
		Name:    "LIKE escape characters in window expressions",
		Dialect: "mysql",
		Query: `SELECT
			FIRST_VALUE('a%' LIKE 'a!%' ESCAPE '!') OVER (),
			FIRST_VALUE('a%' LIKE 'a!%' ESCAPE '#') OVER ()`,
		Expected: []sql.Row{{true, false}},
	},
	{
		Name: "JSON_LENGTH paths in window expressions",
		Query: `SELECT
			FIRST_VALUE(JSON_LENGTH('{"a":[1,2]}', '$.a')) OVER (),
			FIRST_VALUE(JSON_LENGTH('{"a":[1,2]}', '$')) OVER ()`,
		Expected: []sql.Row{{2, 1}},
	},
	{
		Name: "JSON_SEARCH paths in window expressions",
		Query: `SELECT
			JSON_UNQUOTE(FIRST_VALUE(JSON_SEARCH('["abc"]', 'one', 'abc')) OVER ()),
			JSON_UNQUOTE(FIRST_VALUE(JSON_SEARCH('["abc"]', 'one', 'abc', NULL, NULL)) OVER ())`,
		Expected: []sql.Row{{"$[0]", nil}},
	},
	{
		Name: "JSON_VALUE return types in window expressions",
		Query: `SELECT
			FIRST_VALUE(JSON_VALUE('{"a":"12"}', '$.a', 'signed')) OVER (),
			FIRST_VALUE(JSON_VALUE('{"a":"12"}', '$.a', 'char')) OVER ()`,
		Expected: []sql.Row{{int64(12), `"12"`}},
	},
	{
		// https://github.com/dolthub/dolt/issues/11498
		Name:    "customer reproduction: LIKE escape characters in window expressions",
		Dialect: "mysql",
		SetUpScript: []string{
			"CREATE TABLE t(id INT PRIMARY KEY)",
			"INSERT INTO t VALUES (1),(2)",
		},
		Assertions: []ScriptTestAssertion{
			{
				Query: `SELECT id,
					FIRST_VALUE(IF('a%' LIKE 'a!%' ESCAPE '!', 1, 0))
						OVER (ORDER BY id) AS escape_bang,
					FIRST_VALUE(IF('a%' LIKE 'a!%' ESCAPE '#', 1, 0))
						OVER (ORDER BY id) AS escape_hash
					FROM t
					ORDER BY id`,
				Expected: []sql.Row{{1, int32(1), int32(0)}, {2, int32(1), int32(0)}},
			},
			{
				Query: `SELECT 'a%' LIKE 'a!%' ESCAPE '!' AS scalar_bang,
					'a%' LIKE 'a!%' ESCAPE '#' AS scalar_hash`,
				Expected: []sql.Row{{true, false}},
			},
		},
	},
	{
		Name:    "current time precision in window expressions",
		Dialect: "mysql",
		Query: `SELECT FIRST_VALUE(LENGTH(CURRENT_TIME(6))) OVER (
			ROWS BETWEEN CURRENT ROW AND CURRENT ROW
		)`,
		Expected: []sql.Row{{int32(15)}},
	},
	{
		// https://github.com/dolthub/dolt/issues/11543
		Name:    "customer reproduction: current time precision in window expressions",
		Dialect: "mysql",
		Query: `SELECT length_now, LENGTH(current_time_value) FROM (
			SELECT FIRST_VALUE(LENGTH(CURRENT_TIME(6))) OVER (ROWS BETWEEN CURRENT ROW AND CURRENT ROW) AS length_now,
				FIRST_VALUE(CURRENT_TIME(6)) OVER (ROWS BETWEEN CURRENT ROW AND CURRENT ROW) AS current_time_value
		) customer_reproduction`,
		Expected: []sql.Row{{int32(15), int32(15)}},
	},
	{
		Name: "identical expressions over different windows should produce different results",
		SetUpScript: []string{
			"CREATE TABLE t(a INT, b INT);",
			"INSERT INTO t(a, b) VALUES (1, 1), (1, 2), (1, 3), (2, 4), (2, 5), (2, 6);",
		},
		Assertions: []ScriptTestAssertion{
			{
				Query:           "SELECT SUM(b) OVER (PARTITION BY a ORDER BY b) FROM t ORDER BY 1;",
				ExpectedColumns: sql.Schema{{Name: "SUM(b) OVER (PARTITION BY a ORDER BY b)", Type: types.MustCreateColumnDecimalType(32, 0)}},
				Expected:        []sql.Row{{"1"}, {"3"}, {"4"}, {"6"}, {"9"}, {"15"}},
			},
			{
				Query:           "SELECT SUM(b) OVER (ORDER BY b) FROM t ORDER BY 1;",
				ExpectedColumns: sql.Schema{{Name: "SUM(b) OVER (ORDER BY b)", Type: types.MustCreateColumnDecimalType(32, 0)}},
				Expected:        []sql.Row{{"1"}, {"3"}, {"6"}, {"10"}, {"15"}, {"21"}},
			},
			{
				Query:           "SELECT SUM(b) OVER (PARTITION BY a ORDER BY b), SUM(b) OVER (ORDER BY b) FROM t ORDER BY 1;",
				ExpectedColumns: sql.Schema{{Name: "SUM(b) OVER (PARTITION BY a ORDER BY b)", Type: types.MustCreateColumnDecimalType(32, 0)}, {Name: "SUM(b) OVER (ORDER BY b)", Type: types.MustCreateColumnDecimalType(32, 0)}},
				Expected: []sql.Row{
					{"1", "1"},
					{"3", "3"},
					{"4", "10"},
					{"6", "6"},
					{"9", "15"},
					{"15", "21"},
				},
			},
		},
	},
	{
		Name: "sibling NTILE expressions with different bucket counts",
		SetUpScript: []string{
			"CREATE TABLE ntile_counts (id INT PRIMARY KEY, g INT)",
			"INSERT INTO ntile_counts VALUES (1, 0), (2, 0), (3, 0), (4, 0)",
		},
		Query: `SELECT id,
			NTILE(2) OVER (PARTITION BY g ORDER BY id),
			NTILE(3) OVER (PARTITION BY g ORDER BY id)
			FROM ntile_counts ORDER BY id`,
		Expected: []sql.Row{
			{1, uint64(1), uint64(1)},
			{2, uint64(1), uint64(1)},
			{3, uint64(2), uint64(2)},
			{4, uint64(2), uint64(3)},
		},
	},
	{
		// https://github.com/dolthub/dolt/issues/11466
		Name: "customer reproduction: sibling NTILE expressions with different bucket counts",
		SetUpScript: []string{
			"CREATE TABLE t(id INT PRIMARY KEY, g INT, v INT NOT NULL)",
			"INSERT INTO t VALUES (1,0,10),(2,0,20),(3,0,30),(4,0,40)",
		},
		Query: `SELECT id,
			NTILE(2) OVER (PARTITION BY g ORDER BY id) AS n2,
			NTILE(3) OVER (PARTITION BY g ORDER BY id) AS n3
			FROM t
			ORDER BY id`,
		Expected: []sql.Row{
			{1, uint64(1), uint64(1)},
			{2, uint64(1), uint64(1)},
			{3, uint64(2), uint64(2)},
			{4, uint64(2), uint64(3)},
		},
	},
	{
		Name:    "ntile tests",
		Dialect: "mysql",
		SetUpScript: []string{
			"create table t (i int primary key, j int);",
			"insert into t values (1, 1), (2, 1), (3, 1), (4, 1), (5, 1), (6, 2), (7, 2), (8, 2), (9, 2), (10, 2);",
		},
		Assertions: []ScriptTestAssertion{
			{
				// NTILE.String must include the bucket count so window expression deduplication does not
				// reuse NTILE(2) for NTILE(3), which assigns different buckets on the same input rows.
				Query: "select i, ntile(2) over(order by i), ntile(3) over(order by i) from t where i <= 3;",
				Expected: []sql.Row{
					{1, uint64(1), uint64(1)},
					{2, uint64(1), uint64(2)},
					{3, uint64(2), uint64(3)},
				},
			},
			{
				Query:       "select i, ntile(0) over() from t;",
				ExpectedErr: sql.ErrInvalidArgument,
			},
			{
				Query:       "select i, ntile(9223372036854775808) over() from t;",
				ExpectedErr: sql.ErrInvalidArgument,
			},
			{
				Query:       "select i, ntile(18446744073709551615) over() from t;",
				ExpectedErr: sql.ErrInvalidArgument,
			},
			{
				Query: "select i, ntile(100) over() from t;",
				Expected: []sql.Row{
					{1, uint64(1)},
					{2, uint64(2)},
					{3, uint64(3)},
					{4, uint64(4)},
					{5, uint64(5)},
					{6, uint64(6)},
					{7, uint64(7)},
					{8, uint64(8)},
					{9, uint64(9)},
					{10, uint64(10)},
				},
			},
			{
				Query: "select i, ntile(10) over() from t;",
				Expected: []sql.Row{
					{1, uint64(1)},
					{2, uint64(2)},
					{3, uint64(3)},
					{4, uint64(4)},
					{5, uint64(5)},
					{6, uint64(6)},
					{7, uint64(7)},
					{8, uint64(8)},
					{9, uint64(9)},
					{10, uint64(10)},
				},
			},
			{
				Query: "select i, ntile(9) over() from t;",
				Expected: []sql.Row{
					{1, uint64(1)},
					{2, uint64(1)},
					{3, uint64(2)},
					{4, uint64(3)},
					{5, uint64(4)},
					{6, uint64(5)},
					{7, uint64(6)},
					{8, uint64(7)},
					{9, uint64(8)},
					{10, uint64(9)},
				},
			},
			{
				Query: "select i, ntile(8) over() from t;",
				Expected: []sql.Row{
					{1, uint64(1)},
					{2, uint64(1)},
					{3, uint64(2)},
					{4, uint64(2)},
					{5, uint64(3)},
					{6, uint64(4)},
					{7, uint64(5)},
					{8, uint64(6)},
					{9, uint64(7)},
					{10, uint64(8)},
				},
			},
			{
				Query: "select i, ntile(7) over() from t;",
				Expected: []sql.Row{
					{1, uint64(1)},
					{2, uint64(1)},
					{3, uint64(2)},
					{4, uint64(2)},
					{5, uint64(3)},
					{6, uint64(3)},
					{7, uint64(4)},
					{8, uint64(5)},
					{9, uint64(6)},
					{10, uint64(7)},
				},
			},
			{
				Query: "select i, ntile(6) over() from t;",
				Expected: []sql.Row{
					{1, uint64(1)},
					{2, uint64(1)},
					{3, uint64(2)},
					{4, uint64(2)},
					{5, uint64(3)},
					{6, uint64(3)},
					{7, uint64(4)},
					{8, uint64(4)},
					{9, uint64(5)},
					{10, uint64(6)},
				},
			},
			{
				Query: "select i, ntile(5) over() from t;",
				Expected: []sql.Row{
					{1, uint64(1)},
					{2, uint64(1)},
					{3, uint64(2)},
					{4, uint64(2)},
					{5, uint64(3)},
					{6, uint64(3)},
					{7, uint64(4)},
					{8, uint64(4)},
					{9, uint64(5)},
					{10, uint64(5)},
				},
			},
			{
				Query: "select i, ntile(4) over() from t;",
				Expected: []sql.Row{
					{1, uint64(1)},
					{2, uint64(1)},
					{3, uint64(1)},
					{4, uint64(2)},
					{5, uint64(2)},
					{6, uint64(2)},
					{7, uint64(3)},
					{8, uint64(3)},
					{9, uint64(4)},
					{10, uint64(4)},
				},
			},
			{
				Query: "select i, ntile(3) over() from t;",
				Expected: []sql.Row{
					{1, uint64(1)},
					{2, uint64(1)},
					{3, uint64(1)},
					{4, uint64(1)},
					{5, uint64(2)},
					{6, uint64(2)},
					{7, uint64(2)},
					{8, uint64(3)},
					{9, uint64(3)},
					{10, uint64(3)},
				},
			},
			{
				Query: "select i, ntile(2) over() from t;",
				Expected: []sql.Row{
					{1, uint64(1)},
					{2, uint64(1)},
					{3, uint64(1)},
					{4, uint64(1)},
					{5, uint64(1)},
					{6, uint64(2)},
					{7, uint64(2)},
					{8, uint64(2)},
					{9, uint64(2)},
					{10, uint64(2)},
				},
			},
			{
				Query: "select i, ntile(1) over() from t;",
				Expected: []sql.Row{
					{1, uint64(1)},
					{2, uint64(1)},
					{3, uint64(1)},
					{4, uint64(1)},
					{5, uint64(1)},
					{6, uint64(1)},
					{7, uint64(1)},
					{8, uint64(1)},
					{9, uint64(1)},
					{10, uint64(1)},
				},
			},
			{
				Query: "select i, j, ntile(2) over(partition by j) from t;",
				Expected: []sql.Row{
					{1, 1, uint64(1)},
					{2, 1, uint64(1)},
					{3, 1, uint64(1)},
					{4, 1, uint64(2)},
					{5, 1, uint64(2)},
					{6, 2, uint64(1)},
					{7, 2, uint64(1)},
					{8, 2, uint64(1)},
					{9, 2, uint64(2)},
					{10, 2, uint64(2)},
				},
			},
		},
	},
	{
		// https://github.com/dolthub/dolt/issues/6899
		Name: "window function tests",
		SetUpScript: []string{
			"CREATE TABLE c (c_id INT PRIMARY KEY, bill TEXT);",
			"CREATE TABLE o (o_id INT PRIMARY KEY, c_id INT, ship TEXT);",
			"INSERT INTO c VALUES (1, 'CA'), (2, 'TX'), (3, 'MA'), (4, 'TX'), (5, NULL), (6, 'FL');",
			"INSERT INTO o VALUES (10, 1, 'CA'), (20, 1, 'CA'), (30, 1, 'CA'), (40, 2, 'CA'), (50, 2, 'TX'), (60, 2, NULL), (70, 4, 'WY'), (80, 4, NULL), (90, 6, 'WA');",
		},
		Assertions: []ScriptTestAssertion{
			{
				Query:    "select row_number() over () as rn from o where c_id=-999",
				Expected: []sql.Row{},
			},
			{
				// TODO: valid query in Postgres. https://github.com/dolthub/doltgresql/issues/1796
				Dialect:  "mysql",
				Query:    "select row_number() over () as rn from o where c_id=1",
				Expected: []sql.Row{{1}, {2}, {3}},
			},
			{
				Query:    "select rank() over() as rnk from o where c_id=-999",
				Expected: []sql.Row{},
			},
			{
				// TODO: valid query in Postgres. https://github.com/dolthub/doltgresql/issues/1796
				Dialect: "mysql",
				Query:   "select o_id, c_id, rank() over(order by o_id) as rnk from o where c_id=1",
				Expected: []sql.Row{
					{10, 1, uint64(1)},
					{20, 1, uint64(2)},
					{30, 1, uint64(3)},
				},
			},
			{
				Query:    "select dense_rank() over() as rnk from o where c_id=-999",
				Expected: []sql.Row{},
			},
			{
				// TODO: valid query in Postgres. But Postgres orders nil at the end. Maybe rewrite query to filter out
				//  ship=null https://github.com/dolthub/doltgresql/issues/1796
				Dialect: "mysql",
				Query:   "select ship, dense_rank() over (order by ship) as drnk from o where c_id in (1, 2) order by ship",
				Expected: []sql.Row{
					{nil, uint64(1)},
					{"CA", uint64(2)},
					{"CA", uint64(2)},
					{"CA", uint64(2)},
					{"CA", uint64(2)},
					{"TX", uint64(3)},
				},
			},
			{
				Query:    "select count(*) from o where c_id=-999",
				Expected: []sql.Row{{0}},
			},
		},
	},
	{
		Name:    "window aggregate over grouped aggregate",
		Dialect: "mysql",
		SetUpScript: []string{
			"SET @@sql_mode = ''",
			"CREATE TABLE grouped_window_values (grp INT, ord INT, val INT)",
			"INSERT INTO grouped_window_values VALUES (1, 1, 10), (1, 1, 5), (1, 2, 7), (2, 1, 3), (2, 2, 4)",
		},
		Assertions: []ScriptTestAssertion{
			{
				Query:           "SELECT grp, ord, SUM(SUM(val)) OVER (PARTITION BY grp ORDER BY ord ROWS BETWEEN UNBOUNDED PRECEDING AND CURRENT ROW) AS running_sum FROM grouped_window_values GROUP BY grp, ord ORDER BY grp, ord",
				ExpectedColumns: sql.Schema{{Name: "grp", Type: types.Int32}, {Name: "ord", Type: types.Int32}, {Name: "running_sum", Type: types.MustCreateColumnDecimalType(54, 0)}},
				Expected: []sql.Row{
					{1, 1, "15"},
					{1, 2, "22"},
					{2, 1, "3"},
					{2, 2, "7"},
				},
			},
			{
				Query:           "SELECT grp, ord, SUM(SUM(val)) OVER (PARTITION BY grp ORDER BY ord ROWS BETWEEN UNBOUNDED PRECEDING AND CURRENT ROW) AS running_sum, ROW_NUMBER() OVER (PARTITION BY grp ORDER BY ord) AS row_num FROM grouped_window_values GROUP BY grp, ord ORDER BY grp, ord",
				ExpectedColumns: sql.Schema{{Name: "grp", Type: types.Int32}, {Name: "ord", Type: types.Int32}, {Name: "running_sum", Type: types.MustCreateColumnDecimalType(54, 0)}, {Name: "row_num", Type: types.Int64}},
				Expected: []sql.Row{
					{1, 1, "15", int64(1)},
					{1, 2, "22", int64(2)},
					{2, 1, "3", int64(1)},
					{2, 2, "7", int64(2)},
				},
			},
			{
				Query:           "SELECT grp, ord, ROW_NUMBER() OVER (PARTITION BY grp ORDER BY ord) AS row_num, SUM(SUM(val)) OVER (PARTITION BY grp ORDER BY ord ROWS BETWEEN UNBOUNDED PRECEDING AND CURRENT ROW) AS running_sum FROM grouped_window_values GROUP BY grp, ord ORDER BY grp, ord",
				ExpectedColumns: sql.Schema{{Name: "grp", Type: types.Int32}, {Name: "ord", Type: types.Int32}, {Name: "row_num", Type: types.Int64}, {Name: "running_sum", Type: types.MustCreateColumnDecimalType(54, 0)}},
				Expected: []sql.Row{
					{1, 1, int64(1), "15"},
					{1, 2, int64(2), "22"},
					{2, 1, int64(1), "3"},
					{2, 2, int64(2), "7"},
				},
			},
			{
				Query:           "SELECT grp, ord, SUM(SUM(val)) OVER (PARTITION BY grp ORDER BY ord ROWS BETWEEN UNBOUNDED PRECEDING AND CURRENT ROW) AS running_sum FROM grouped_window_values GROUP BY grp, ord HAVING SUM(val) <> 3 ORDER BY grp, ord",
				ExpectedColumns: sql.Schema{{Name: "grp", Type: types.Int32}, {Name: "ord", Type: types.Int32}, {Name: "running_sum", Type: types.MustCreateColumnDecimalType(54, 0)}},
				Expected: []sql.Row{
					{1, 1, "15"},
					{1, 2, "22"},
					{2, 2, "4"},
				},
			},
		},
	},
	{
		// https://github.com/dolthub/dolt/issues/11410
		Name: "window SUM over all-NULL frames",
		SetUpScript: []string{
			"CREATE TABLE t(id INT PRIMARY KEY, v INT);",
			"INSERT INTO t VALUES (1, NULL);",
		},
		Assertions: []ScriptTestAssertion{
			{
				Query: `SELECT id,
					SUM(v) OVER (
						ORDER BY id
						ROWS BETWEEN CURRENT ROW AND CURRENT ROW
					) AS wf
				FROM t
				ORDER BY id;`,
				Expected: []sql.Row{{1, nil}},
			},
			{
				Query: `SELECT o.id,
					(SELECT SUM(i.v) FROM t AS i WHERE i.id = o.id) AS wf
				FROM t AS o
				ORDER BY o.id;`,
				Expected: []sql.Row{{1, nil}},
			},
		},
	},
	{
		// https://github.com/dolthub/dolt/issues/11410
		Name: "window SUM over mixed and all-NULL intervals",
		SetUpScript: []string{
			"CREATE TABLE window_sum_intervals (id INT PRIMARY KEY, g INT, v INT)",
			"INSERT INTO window_sum_intervals VALUES (1, 0, NULL), (2, 0, NULL), (3, 1, 5), (4, 1, NULL), (5, 2, NULL)",
		},
		Assertions: []ScriptTestAssertion{
			{
				Query: `SELECT id, SUM(v) OVER (
					ORDER BY id ROWS BETWEEN CURRENT ROW AND CURRENT ROW
				) FROM window_sum_intervals ORDER BY id`,
				ExpectedColumns: sql.Schema{{Name: "id", Type: types.Int32}, {Name: "SUM(v) OVER (\n\t\t\t\t\tORDER BY id ROWS BETWEEN CURRENT ROW AND CURRENT ROW\n\t\t\t\t)", Type: types.MustCreateColumnDecimalType(32, 0)}},
				Expected:        []sql.Row{{1, nil}, {2, nil}, {3, "5"}, {4, nil}, {5, nil}},
			},
			{
				Query: `SELECT id, SUM(v) OVER (
					ORDER BY id ROWS BETWEEN 1 PRECEDING AND CURRENT ROW
				) FROM window_sum_intervals ORDER BY id`,
				ExpectedColumns: sql.Schema{{Name: "id", Type: types.Int32}, {Name: "SUM(v) OVER (\n\t\t\t\t\tORDER BY id ROWS BETWEEN 1 PRECEDING AND CURRENT ROW\n\t\t\t\t)", Type: types.MustCreateColumnDecimalType(32, 0)}},
				Expected:        []sql.Row{{1, nil}, {2, nil}, {3, "5"}, {4, "5"}, {5, nil}},
			},
			{
				Query: `SELECT id, SUM(v) OVER (
					ORDER BY id ROWS BETWEEN CURRENT ROW AND 1 FOLLOWING
				) FROM window_sum_intervals ORDER BY id`,
				ExpectedColumns: sql.Schema{{Name: "id", Type: types.Int32}, {Name: "SUM(v) OVER (\n\t\t\t\t\tORDER BY id ROWS BETWEEN CURRENT ROW AND 1 FOLLOWING\n\t\t\t\t)", Type: types.MustCreateColumnDecimalType(32, 0)}},
				Expected:        []sql.Row{{1, nil}, {2, "5"}, {3, "5"}, {4, nil}, {5, nil}},
			},
			{
				Query: `SELECT id, SUM(v) OVER (
					ORDER BY id ROWS BETWEEN 1 FOLLOWING AND 2 FOLLOWING
				) FROM window_sum_intervals ORDER BY id`,
				ExpectedColumns: sql.Schema{{Name: "id", Type: types.Int32}, {Name: "SUM(v) OVER (\n\t\t\t\t\tORDER BY id ROWS BETWEEN 1 FOLLOWING AND 2 FOLLOWING\n\t\t\t\t)", Type: types.MustCreateColumnDecimalType(32, 0)}},
				Expected:        []sql.Row{{1, "5"}, {2, "5"}, {3, nil}, {4, nil}, {5, nil}},
			},
			{
				Query: `SELECT id, SUM(v) OVER (
					ORDER BY id ROWS BETWEEN UNBOUNDED PRECEDING AND UNBOUNDED FOLLOWING
				) FROM window_sum_intervals ORDER BY id`,
				ExpectedColumns: sql.Schema{{Name: "id", Type: types.Int32}, {Name: "SUM(v) OVER (\n\t\t\t\t\tORDER BY id ROWS BETWEEN UNBOUNDED PRECEDING AND UNBOUNDED FOLLOWING\n\t\t\t\t)", Type: types.MustCreateColumnDecimalType(32, 0)}},
				Expected:        []sql.Row{{1, "5"}, {2, "5"}, {3, "5"}, {4, "5"}, {5, "5"}},
			},
			{
				Query: `SELECT id, SUM(v) OVER (
					PARTITION BY g ORDER BY id ROWS BETWEEN UNBOUNDED PRECEDING AND CURRENT ROW
				) FROM window_sum_intervals ORDER BY id`,
				ExpectedColumns: sql.Schema{{Name: "id", Type: types.Int32}, {Name: "SUM(v) OVER (\n\t\t\t\t\tPARTITION BY g ORDER BY id ROWS BETWEEN UNBOUNDED PRECEDING AND CURRENT ROW\n\t\t\t\t)", Type: types.MustCreateColumnDecimalType(32, 0)}},
				Expected:        []sql.Row{{1, nil}, {2, nil}, {3, "5"}, {4, "5"}, {5, nil}},
			},
		},
	},
	{
		// https://github.com/dolthub/dolt/issues/11410
		Name: "nullable window aggregates over mixed and all-NULL intervals",
		SetUpScript: []string{
			"CREATE TABLE nullable_window_intervals (id INT PRIMARY KEY, v INT)",
			"INSERT INTO nullable_window_intervals VALUES (1, NULL), (2, NULL), (3, 5), (4, NULL), (5, NULL)",
		},
		Assertions: []ScriptTestAssertion{
			{
				Query: `SELECT id,
					AVG(v) OVER w, MIN(v) OVER w, MAX(v) OVER w,
					STDDEV_POP(v) OVER w, STDDEV_SAMP(v) OVER w,
					VAR_POP(v) OVER w, VAR_SAMP(v) OVER w, COUNT(v) OVER w
					FROM nullable_window_intervals
					WINDOW w AS (ORDER BY id ROWS BETWEEN CURRENT ROW AND CURRENT ROW)
					ORDER BY id`,
				ExpectedColumns: sql.Schema{{Name: "id", Type: types.Int32}, {Name: "AVG(v) OVER w", Type: types.MustCreateColumnDecimalType(14, 4)}, {Name: "MIN(v) OVER w", Type: types.Int32}, {Name: "MAX(v) OVER w", Type: types.Int32}, {Name: "STDDEV_POP(v) OVER w", Type: types.Float64}, {Name: "STDDEV_SAMP(v) OVER w", Type: types.Float64}, {Name: "VAR_POP(v) OVER w", Type: types.Float64}, {Name: "VAR_SAMP(v) OVER w", Type: types.Float64}, {Name: "COUNT(v) OVER w", Type: types.Int64}},
				Expected: []sql.Row{
					{1, nil, nil, nil, nil, nil, nil, nil, int64(0)},
					{2, nil, nil, nil, nil, nil, nil, nil, int64(0)},
					{3, "5.0000", 5, 5, float64(0), nil, float64(0), nil, int64(1)},
					{4, nil, nil, nil, nil, nil, nil, nil, int64(0)},
					{5, nil, nil, nil, nil, nil, nil, nil, int64(0)},
				},
			},
			{
				Query: `SELECT id,
					AVG(v) OVER w, MIN(v) OVER w, MAX(v) OVER w,
					STDDEV_POP(v) OVER w, STDDEV_SAMP(v) OVER w,
					VAR_POP(v) OVER w, VAR_SAMP(v) OVER w, COUNT(v) OVER w
					FROM nullable_window_intervals
					WINDOW w AS (ORDER BY id ROWS BETWEEN 1 PRECEDING AND CURRENT ROW)
					ORDER BY id`,
				ExpectedColumns: sql.Schema{{Name: "id", Type: types.Int32}, {Name: "AVG(v) OVER w", Type: types.MustCreateColumnDecimalType(14, 4)}, {Name: "MIN(v) OVER w", Type: types.Int32}, {Name: "MAX(v) OVER w", Type: types.Int32}, {Name: "STDDEV_POP(v) OVER w", Type: types.Float64}, {Name: "STDDEV_SAMP(v) OVER w", Type: types.Float64}, {Name: "VAR_POP(v) OVER w", Type: types.Float64}, {Name: "VAR_SAMP(v) OVER w", Type: types.Float64}, {Name: "COUNT(v) OVER w", Type: types.Int64}},
				Expected: []sql.Row{
					{1, nil, nil, nil, nil, nil, nil, nil, int64(0)},
					{2, nil, nil, nil, nil, nil, nil, nil, int64(0)},
					{3, "5.0000", 5, 5, float64(0), nil, float64(0), nil, int64(1)},
					{4, "5.0000", 5, 5, float64(0), nil, float64(0), nil, int64(1)},
					{5, nil, nil, nil, nil, nil, nil, nil, int64(0)},
				},
			},
			{
				Query: `SELECT id,
					AVG(v) OVER w, MIN(v) OVER w, MAX(v) OVER w,
					STDDEV_POP(v) OVER w, STDDEV_SAMP(v) OVER w,
					VAR_POP(v) OVER w, VAR_SAMP(v) OVER w, COUNT(v) OVER w
					FROM nullable_window_intervals
					WINDOW w AS (ORDER BY id ROWS BETWEEN CURRENT ROW AND 1 FOLLOWING)
					ORDER BY id`,
				ExpectedColumns: sql.Schema{{Name: "id", Type: types.Int32}, {Name: "AVG(v) OVER w", Type: types.MustCreateColumnDecimalType(14, 4)}, {Name: "MIN(v) OVER w", Type: types.Int32}, {Name: "MAX(v) OVER w", Type: types.Int32}, {Name: "STDDEV_POP(v) OVER w", Type: types.Float64}, {Name: "STDDEV_SAMP(v) OVER w", Type: types.Float64}, {Name: "VAR_POP(v) OVER w", Type: types.Float64}, {Name: "VAR_SAMP(v) OVER w", Type: types.Float64}, {Name: "COUNT(v) OVER w", Type: types.Int64}},
				Expected: []sql.Row{
					{1, nil, nil, nil, nil, nil, nil, nil, int64(0)},
					{2, "5.0000", 5, 5, float64(0), nil, float64(0), nil, int64(1)},
					{3, "5.0000", 5, 5, float64(0), nil, float64(0), nil, int64(1)},
					{4, nil, nil, nil, nil, nil, nil, nil, int64(0)},
					{5, nil, nil, nil, nil, nil, nil, nil, int64(0)},
				},
			},
		},
	},
	{
		// https://github.com/dolthub/dolt/issues/11381
		Name: "window aggregate functions with order by col",
		SetUpScript: []string{
			"CREATE TABLE t (id BIGINT, name VARCHAR(255));",
			"INSERT INTO t VALUES (1,'a'),(2,'a'),(3,'a');",
			"CREATE TABLE t2 (id BIGINT PRIMARY KEY, grp VARCHAR(10), val INT);",
			"INSERT INTO t2 VALUES (1,'a',10), (2,'a',20), (3,'b',30), (4,'b',5), (5,'c',15), (6,'c',25);",
		},
		Assertions: []ScriptTestAssertion{
			{
				Query:           "SELECT id, SUM(id)  OVER (ORDER BY name) FROM t ORDER BY id;",
				ExpectedColumns: sql.Schema{{Name: "id", Type: types.Int64}, {Name: "SUM(id)  OVER (ORDER BY name)", Type: types.MustCreateColumnDecimalType(41, 0)}},
				Expected: []sql.Row{
					{1, "6"},
					{2, "6"},
					{3, "6"},
				},
			},
			{
				Query:           "SELECT id, AVG(id)  OVER (ORDER BY name) FROM t ORDER BY id;",
				ExpectedColumns: sql.Schema{{Name: "id", Type: types.Int64}, {Name: "AVG(id)  OVER (ORDER BY name)", Type: types.MustCreateColumnDecimalType(23, 4)}},
				Expected: []sql.Row{
					{1, "2.0000"},
					{2, "2.0000"},
					{3, "2.0000"},
				},
			},
			{
				Query: "SELECT id, COUNT(id)  OVER (ORDER BY name) FROM t ORDER BY id;",
				Expected: []sql.Row{
					{1, 3},
					{2, 3},
					{3, 3},
				},
			},
			{
				Query: "SELECT id, MAX(val) OVER (ORDER BY grp) FROM t2 ORDER BY id;",
				Expected: []sql.Row{
					{1, 20},
					{2, 20},
					{3, 30},
					{4, 30},
					{5, 30},
					{6, 30},
				},
			},
			{
				Query: "SELECT id, MIN(val) OVER (ORDER BY grp) FROM t2 ORDER BY id;",
				Expected: []sql.Row{
					{1, 10},
					{2, 10},
					{3, 5},
					{4, 5},
					{5, 5},
					{6, 5},
				},
			},
			{
				// TODO: This test should work in Doltgres but panics.
				//  https://github.com/dolthub/doltgresql/issues/3038
				Dialect: "mysql",
				Query:   "SELECT id, STDDEV_POP(val) OVER (ORDER BY grp) FROM t2 ORDER BY id;",
				Expected: []sql.Row{
					{1, 5.0},
					{2, 5.0},
					{3, 9.60143218483576},
					{4, 9.60143218483576},
					{5, 8.539125638299666},
					{6, 8.539125638299666},
				},
			},
			{
				// TODO: This test should work in Doltgres but panics.
				//  https://github.com/dolthub/doltgresql/issues/3038
				Dialect: "mysql",
				Query:   "SELECT id, STDDEV_SAMP(val) OVER (ORDER BY grp) FROM t2 ORDER BY id;",
				Expected: []sql.Row{
					{1, 7.0710678118654755},
					{2, 7.0710678118654755},
					{3, 11.086778913041726},
					{4, 11.086778913041726},
					{5, 9.354143466934854},
					{6, 9.354143466934854},
				},
			},
			{
				// TODO: This test should work in Doltgres but panics.
				//  https://github.com/dolthub/doltgresql/issues/3038
				Dialect: "mysql",
				Query:   "SELECT id, VAR_POP(val) OVER (ORDER BY grp) FROM t2 ORDER BY id;",
				Expected: []sql.Row{
					{1, 25.0},
					{2, 25.0},
					{3, 92.1875},
					{4, 92.1875},
					{5, 72.91666666666667},
					{6, 72.91666666666667},
				},
			},
			{
				// TODO: This test should work in Doltgres but panics.
				//  https://github.com/dolthub/doltgresql/issues/3038
				Dialect: "mysql",
				Query:   "SELECT id, VAR_SAMP(val) OVER (ORDER BY grp) FROM t2 ORDER BY id;",
				Expected: []sql.Row{
					{1, 50.0},
					{2, 50.0},
					{3, 122.91666666666667},
					{4, 122.91666666666667},
					{5, 87.5},
					{6, 87.5},
				},
			},
			{
				Query: "SELECT id, JSON_ARRAYAGG(val) OVER (ORDER BY grp) FROM t2 ORDER BY id;",
				Expected: []sql.Row{
					{1, types.MustJSON(`[10, 20]`)},
					{2, types.MustJSON(`[10, 20]`)},
					{3, types.MustJSON(`[10, 20, 30, 5]`)},
					{4, types.MustJSON(`[10, 20, 30, 5]`)},
					{5, types.MustJSON(`[10, 20, 30, 5, 15, 25]`)},
					{6, types.MustJSON(`[10, 20, 30, 5, 15, 25]`)},
				},
			},
		},
	},
	{
		Name: "Window aggregations with empty OVER clause",
		SetUpScript: []string{
			"CREATE TABLE t(id INT PRIMARY KEY, v INT);",
			"INSERT INTO t VALUES (1,10),(2,20);",
		},
		Assertions: []ScriptTestAssertion{
			{
				// https://github.com/dolthub/dolt/issues/11428
				Query: "SELECT id, FIRST_VALUE(v) OVER () AS fv FROM t ORDER BY id;",
				Expected: []sql.Row{
					{1, 10},
					{2, 10},
				},
			},
			{
				Query: "SELECT id, LAST_VALUE(v) OVER () AS lv FROM t ORDER BY id;",
				Expected: []sql.Row{
					{1, 20},
					{2, 20},
				},
			},
			{
				Query: "SELECT id, LAG(v) OVER () AS l FROM t ORDER BY id;",
				Expected: []sql.Row{
					{1, nil},
					{2, 10},
				},
			},
			{
				Query: "SELECT id, LEAD(v) OVER () AS l FROM t ORDER BY id;",
				Expected: []sql.Row{
					{1, 20},
					{2, nil},
				},
			},
		},
	},
	{
		// https://github.com/dolthub/dolt/issues/11856
		Name: "ordered windows use the implicit RANGE peer frame",
		SetUpScript: []string{
			"CREATE TABLE t(id INT PRIMARY KEY, x INT, y INT, v INT, band INT, bor INT, bxor INT);",
			"INSERT INTO t VALUES (1,1,1,10,15,1,1),(2,1,2,20,11,3,3),(3,2,1,30,6,6,6);",
		},
		Assertions: []ScriptTestAssertion{
			{
				Query: "SELECT id, x, v, LAST_VALUE(v) OVER (ORDER BY x), LAST_VALUE(v) OVER (ORDER BY x RANGE BETWEEN UNBOUNDED PRECEDING AND CURRENT ROW), LAST_VALUE(v) OVER (ORDER BY x, id ROWS BETWEEN UNBOUNDED PRECEDING AND CURRENT ROW) FROM t ORDER BY id;",
				Expected: []sql.Row{
					{1, 1, 10, 20, 20, 10},
					{2, 1, 20, 20, 20, 20},
					{3, 2, 30, 30, 30, 30},
				},
			},
			{
				Query: "SELECT id, LAST_VALUE(v) OVER (ORDER BY x DESC), LAST_VALUE(v) OVER (ORDER BY x DESC RANGE BETWEEN UNBOUNDED PRECEDING AND CURRENT ROW) FROM t ORDER BY id;",
				Expected: []sql.Row{
					{1, 20, 20},
					{2, 20, 20},
					{3, 30, 30},
				},
			},
			{
				Query: "SELECT id, LAST_VALUE(v) OVER (ORDER BY x, y), LAST_VALUE(v) OVER (ORDER BY x, y RANGE BETWEEN UNBOUNDED PRECEDING AND CURRENT ROW) FROM t ORDER BY id;",
				Expected: []sql.Row{
					{1, 10, 10},
					{2, 20, 20},
					{3, 30, 30},
				},
			},
			{
				Query: "SELECT id, BIT_AND(band) OVER (ORDER BY x, y), BIT_AND(band) OVER (ORDER BY x, y RANGE BETWEEN UNBOUNDED PRECEDING AND CURRENT ROW), BIT_OR(bor) OVER (ORDER BY x, y), BIT_OR(bor) OVER (ORDER BY x, y RANGE BETWEEN UNBOUNDED PRECEDING AND CURRENT ROW), BIT_XOR(bxor) OVER (ORDER BY x, y), BIT_XOR(bxor) OVER (ORDER BY x, y RANGE BETWEEN UNBOUNDED PRECEDING AND CURRENT ROW) FROM t ORDER BY id;",
				Expected: []sql.Row{
					{1, uint64(15), uint64(15), uint64(1), uint64(1), uint64(1), uint64(1)},
					{2, uint64(11), uint64(11), uint64(3), uint64(3), uint64(2), uint64(2)},
					{3, uint64(2), uint64(2), uint64(7), uint64(7), uint64(4), uint64(4)},
				},
			},
			{
				Query: "SELECT id, BIT_AND(band) OVER (ORDER BY x), BIT_AND(band) OVER (ORDER BY x RANGE BETWEEN UNBOUNDED PRECEDING AND CURRENT ROW), BIT_OR(bor) OVER (ORDER BY x), BIT_OR(bor) OVER (ORDER BY x RANGE BETWEEN UNBOUNDED PRECEDING AND CURRENT ROW), BIT_XOR(bxor) OVER (ORDER BY x), BIT_XOR(bxor) OVER (ORDER BY x RANGE BETWEEN UNBOUNDED PRECEDING AND CURRENT ROW) FROM t ORDER BY id;",
				Expected: []sql.Row{
					{1, uint64(11), uint64(11), uint64(3), uint64(3), uint64(2), uint64(2)},
					{2, uint64(11), uint64(11), uint64(3), uint64(3), uint64(2), uint64(2)},
					{3, uint64(2), uint64(2), uint64(7), uint64(7), uint64(4), uint64(4)},
				},
			},
		},
	},
	{
		// https://github.com/dolthub/dolt/issues/11857
		Name: "ordered BIT_OR uses the implicit running RANGE frame",
		SetUpScript: []string{
			"CREATE TABLE t(x INT PRIMARY KEY, bor INT);",
			"INSERT INTO t VALUES (1,1),(2,2),(3,4);",
		},
		Assertions: []ScriptTestAssertion{
			{
				Query: "SELECT x, BIT_OR(bor) OVER (ORDER BY x), BIT_OR(bor) OVER (ORDER BY x RANGE BETWEEN UNBOUNDED PRECEDING AND CURRENT ROW) FROM t ORDER BY x;",
				Expected: []sql.Row{
					{1, uint64(1), uint64(1)},
					{2, uint64(3), uint64(3)},
					{3, uint64(7), uint64(7)},
				},
			},
		},
	},
	{
		Name: "ordered RANGE peer frames handle NULLs and partition resets",
		SetUpScript: []string{
			"CREATE TABLE t(p INT, id INT PRIMARY KEY, x INT, v INT, bor INT);",
			"INSERT INTO t VALUES (1,1,NULL,10,1),(1,2,NULL,20,2),(1,3,1,30,4),(2,4,NULL,40,8),(2,5,2,50,16);",
		},
		Assertions: []ScriptTestAssertion{
			{
				Query: "SELECT id, LAST_VALUE(v) OVER (PARTITION BY p ORDER BY x IS NOT NULL, x), LAST_VALUE(v) OVER (PARTITION BY p ORDER BY x IS NOT NULL, x RANGE BETWEEN UNBOUNDED PRECEDING AND CURRENT ROW), BIT_OR(bor) OVER (PARTITION BY p ORDER BY x IS NOT NULL, x), BIT_OR(bor) OVER (PARTITION BY p ORDER BY x IS NOT NULL, x RANGE BETWEEN UNBOUNDED PRECEDING AND CURRENT ROW) FROM t ORDER BY id;",
				Expected: []sql.Row{
					{1, 20, 20, uint64(3), uint64(3)},
					{2, 20, 20, uint64(3), uint64(3)},
					{3, 30, 30, uint64(7), uint64(7)},
					{4, 40, 40, uint64(8), uint64(8)},
					{5, 50, 50, uint64(24), uint64(24)},
				},
			},
			{
				Query: "SELECT id, LAST_VALUE(v) OVER (PARTITION BY p ORDER BY x IS NULL, x DESC), LAST_VALUE(v) OVER (PARTITION BY p ORDER BY x IS NULL, x DESC RANGE BETWEEN UNBOUNDED PRECEDING AND CURRENT ROW), BIT_OR(bor) OVER (PARTITION BY p ORDER BY x IS NULL, x DESC), BIT_OR(bor) OVER (PARTITION BY p ORDER BY x IS NULL, x DESC RANGE BETWEEN UNBOUNDED PRECEDING AND CURRENT ROW) FROM t ORDER BY id;",
				Expected: []sql.Row{
					{1, 20, 20, uint64(7), uint64(7)},
					{2, 20, 20, uint64(7), uint64(7)},
					{3, 30, 30, uint64(4), uint64(4)},
					{4, 40, 40, uint64(24), uint64(24)},
					{5, 50, 50, uint64(16), uint64(16)},
				},
			},
		},
	},
	{
		Name: "format with window function",
		SetUpScript: []string{
			"CREATE TABLE t(locale TINYINT);",
			"INSERT INTO t VALUES (1);",
		},
		Assertions: []ScriptTestAssertion{
			{
				// Invalid locale still works
				Query:                 "SELECT FORMAT(1, 0, FIRST_VALUE(locale) OVER ()) AS actual FROM t;",
				ExpectedWarningsCount: 1,
				ExpectedWarning:       1649,
				Expected: []sql.Row{
					{"1"},
				},
			},
		},
	},
	{
		Name: "validate window function in set op order by clause",
		SetUpScript: []string{
			"CREATE TABLE t(id INT PRIMARY KEY, v INT);",
			"INSERT INTO t VALUES (1,10),(2,20);",
		},
		Assertions: []ScriptTestAssertion{
			{
				Query:       `SELECT id,v FROM t WHERE id=1 UNION ALL SELECT id,v FROM t WHERE id=2 ORDER BY ROW_NUMBER() OVER (ORDER BY id);`,
				ExpectedErr: sql.ErrSetOpOrderByAggregation,
			},
		},
	},
	{
		Name: "count distinct text tuples through first value",
		SetUpScript: []string{
			"CREATE TABLE t (id INT PRIMARY KEY, a VARCHAR(16), b VARCHAR(16));",
			"INSERT INTO t VALUES (1, 'a,', 'b'), (2, 'a', ',b');",
		},
		Assertions: []ScriptTestAssertion{
			{
				Query: `SELECT FIRST_VALUE(actual_count) OVER () AS actual_count
FROM (
    SELECT COUNT(DISTINCT a, b) AS actual_count
    FROM t
) q;`,
				Expected: []sql.Row{{int64(2)}},
			},
		},
	},
	{
		Name: "count distinct blob tuples with null byte",
		SetUpScript: []string{
			"CREATE TABLE t (id INT PRIMARY KEY, a BLOB, b BLOB);",
			"INSERT INTO t VALUES (1, X'610062', X'63'), (2, X'61', X'620063');",
		},
		Assertions: []ScriptTestAssertion{
			{
				Query:    "SELECT COUNT(DISTINCT a, b) FROM t;",
				Expected: []sql.Row{{int64(2)}},
			},
		},
	},
	{
		Name: "TRIM with window function",
		SetUpScript: []string{
			"CREATE TABLE t(s VARCHAR(10));",
			"INSERT INTO t VALUES ('  a  ');",
		},
		Assertions: []ScriptTestAssertion{
			{
				Query: "SELECT TRIM(LEADING FROM FIRST_VALUE(s) OVER ()) AS actual FROM t;",
				Expected: []sql.Row{
					{"a  "},
				},
			},
			{
				Query: "SELECT TRIM(TRAILING FROM FIRST_VALUE(s) OVER ()) AS actual FROM t;",
				Expected: []sql.Row{
					{"  a"},
				},
			},
			{
				Query: "SELECT TRIM(BOTH FROM FIRST_VALUE(s) OVER ()) AS actual FROM t;",
				Expected: []sql.Row{
					{"a"},
				},
			},
		},
	},
	{
		// https://github.com/dolthub/dolt/issues/11855
		Name: "qualified window operands with colliding display strings",
		SetUpScript: []string{
			"CREATE TABLE t(id INT PRIMARY KEY, `a.b` INT);",
			"CREATE TABLE u(id INT PRIMARY KEY, b INT);",
			"INSERT INTO t VALUES (1,10),(2,10);",
			"INSERT INTO u VALUES (1,100),(2,200);",
		},
		Assertions: []ScriptTestAssertion{
			{
				Query:           "SELECT t.id, SUM(t.`a.b`) OVER () AS s1, SUM(`t.a`.b) OVER () AS s2 FROM t JOIN u AS `t.a` ON t.id = `t.a`.id ORDER BY t.id;",
				ExpectedColumns: sql.Schema{{Name: "id", Type: types.Int32}, {Name: "s1", Type: types.MustCreateColumnDecimalType(32, 0)}, {Name: "s2", Type: types.MustCreateColumnDecimalType(32, 0)}},
				Expected: []sql.Row{
					{1, "20", "300"},
					{2, "20", "300"},
				},
			},
			{
				Query:           "SELECT t.id, SUM(t.id) OVER (PARTITION BY t.`a.b`) AS s1, SUM(t.id) OVER (PARTITION BY `t.a`.b) AS s2 FROM t JOIN u AS `t.a` ON t.id = `t.a`.id ORDER BY t.id;",
				ExpectedColumns: sql.Schema{{Name: "id", Type: types.Int32}, {Name: "s1", Type: types.MustCreateColumnDecimalType(32, 0)}, {Name: "s2", Type: types.MustCreateColumnDecimalType(32, 0)}},
				Expected: []sql.Row{
					{1, "3", "1"},
					{2, "3", "2"},
				},
			},
			{
				Query:           "SELECT t.id, SUM(t.id) OVER (ORDER BY t.`a.b`) AS s1, SUM(t.id) OVER (ORDER BY `t.a`.b) AS s2 FROM t JOIN u AS `t.a` ON t.id = `t.a`.id ORDER BY t.id;",
				ExpectedColumns: sql.Schema{{Name: "id", Type: types.Int32}, {Name: "s1", Type: types.MustCreateColumnDecimalType(32, 0)}, {Name: "s2", Type: types.MustCreateColumnDecimalType(32, 0)}},
				Expected: []sql.Row{
					{1, "3", "1"},
					{2, "3", "3"},
				},
			},
		},
	},
	{
		// https://github.com/dolthub/dolt/issues/11465
		Name: "min window function empty leading rows",
		SetUpScript: []string{
			"CREATE TABLE t(id INT PRIMARY KEY, v INT not null);",
			"INSERT INTO t VALUES (1,10),(2,20),(3,30);",
		},
		Assertions: []ScriptTestAssertion{
			{
				Query: `SELECT id,
       MIN(v) OVER (
         ORDER BY id
         ROWS BETWEEN 2 PRECEDING AND 2 PRECEDING
       ) AS wf
FROM t
ORDER BY id;`,
				Expected: []sql.Row{
					{1, nil},
					{2, nil},
					{3, 10},
				},
			},
		},
	},
	{
		// https://github.com/dolthub/dolt/issues/11464
		Name: "CHAR PAD SPACE values do not split a window partition",
		// Doltgres uses its own PostgreSQL CHAR type, so this GMS StringType regression is MySQL-only.
		Dialect: "mysql",
		SetUpScript: []string{
			"CREATE TABLE t (id INT PRIMARY KEY, c CHAR(3), v INT)",
			"INSERT INTO t VALUES (1, 'a', 10), (2, 'a ', 20), (3, 'b', 30)",
		},
		Assertions: []ScriptTestAssertion{
			{
				Query:           "SELECT id, c, COUNT(*) OVER (PARTITION BY c) AS pc, SUM(v) OVER (PARTITION BY c) AS sv FROM t ORDER BY id",
				ExpectedColumns: sql.Schema{{Name: "id", Type: types.Int32}, {Name: "c", Type: types.MustCreateStringWithDefaults(sqltypes.Char, 3)}, {Name: "pc", Type: types.Int64}, {Name: "sv", Type: types.MustCreateColumnDecimalType(32, 0)}},
				Expected: []sql.Row{
					{int32(1), "a", int64(2), "30"},
					{int32(2), "a", int64(2), "30"},
					{int32(3), "b", int64(1), "30"},
				},
			},
			{
				Query:           "SELECT c, COUNT(*), SUM(v) FROM t GROUP BY c ORDER BY c",
				ExpectedColumns: sql.Schema{{Name: "c", Type: types.MustCreateStringWithDefaults(sqltypes.Char, 3)}, {Name: "COUNT(*)", Type: types.Int64}, {Name: "SUM(v)", Type: types.MustCreateColumnDecimalType(32, 0)}},
				Expected: []sql.Row{
					{"a", int64(2), "30"},
					{"b", int64(1), "30"},
				},
			},
			{
				Query: "SELECT DISTINCT c FROM t ORDER BY c",
				Expected: []sql.Row{
					{"a"},
					{"b"},
				},
			},
			{
				Query: "SELECT id FROM t WHERE c = 'a' ORDER BY id",
				Expected: []sql.Row{
					{int32(1)},
					{int32(2)},
				},
			},
		},
	},
	{
		// https://github.com/dolthub/dolt/issues/11418
		Name: "repeated window expression in ORDER BY",
		SetUpScript: []string{
			`CREATE TABLE t(id INT PRIMARY KEY, g INT, v INT NOT NULL);`,
			`INSERT INTO t VALUES (1, 0, 10), (2, 0, -2);`,
		},
		Assertions: []ScriptTestAssertion{
			{
				Query: `SELECT id, g,
       SUM(v) OVER (
         PARTITION BY g ORDER BY id ASC
         ROWS BETWEEN UNBOUNDED PRECEDING AND CURRENT ROW
       ) AS wf
FROM t
ORDER BY SUM(v) OVER (
           PARTITION BY g ORDER BY id ASC
           ROWS BETWEEN UNBOUNDED PRECEDING AND CURRENT ROW
         ), id;`,
				ExpectedColumns: sql.Schema{{Name: "id", Type: types.Int32}, {Name: "g", Type: types.Int32}, {Name: "wf", Type: types.MustCreateColumnDecimalType(32, 0)}},
				Expected: []sql.Row{
					{2, int64(0), "8"},
					{1, int64(0), "10"},
				},
			},
			{
				// test for non-deterministic function
				Query: `SELECT id, FIRST_VALUE(UUID()) OVER (ORDER BY id) AS f
FROM t
ORDER BY FIRST_VALUE(UUID()) OVER (ORDER BY id), id;`,
				Expected: []sql.Row{{1, testutils.UUIDStringValidator{}}, {2, testutils.UUIDStringValidator{}}},
			},
		},
	},
	{
		// https://github.com/dolthub/dolt/issues/11421
		Name: "exists subquery with window function",
		SetUpScript: []string{
			`CREATE TABLE t(id INT PRIMARY KEY, a INT);`,
			`CREATE TABLE u(x INT);`,
			`INSERT INTO t VALUES (1,1),(2,2),(3,3);`,
			`INSERT INTO u VALUES (1),(1),(2);`,
			`CREATE TABLE u2(x INT, y INT);`,
			`INSERT INTO u2 VALUES (1,10),(1,20),(2,30);`,
		},
		Assertions: []ScriptTestAssertion{
			{
				Query:    `SELECT id FROM t WHERE EXISTS (SELECT ROW_NUMBER() OVER () FROM u WHERE u.x = t.a) ORDER BY id;`,
				Expected: []sql.Row{{1}, {2}},
			},
			{
				Query:    "SELECT id FROM t WHERE NOT EXISTS (SELECT ROW_NUMBER() OVER () FROM u WHERE u.x = t.a) ORDER BY id",
				Expected: []sql.Row{{3}},
			},
			{
				Query:    "SELECT id FROM t WHERE EXISTS (SELECT ROW_NUMBER() OVER (PARTITION BY u2.y), RANK() OVER (ORDER BY u2.y) FROM u2 WHERE u2.x = t.a) ORDER BY id",
				Expected: []sql.Row{{1}, {2}},
			},
			{
				Query:    "SELECT id FROM t WHERE NOT EXISTS (SELECT ROW_NUMBER() OVER (PARTITION BY u2.y), RANK() OVER (ORDER BY u2.y) FROM u2 WHERE u2.x = t.a) ORDER BY id",
				Expected: []sql.Row{{3}},
			},
			{
				Query:    "SELECT id FROM t WHERE NOT EXISTS (SELECT ROW_NUMBER() OVER () FROM u) ORDER BY id",
				Expected: []sql.Row{},
			},
		},
	},
	{
		Name: "derived table with duplicate column names",
		Assertions: []ScriptTestAssertion{
			{
				Query:       `SELECT *, ROW_NUMBER() OVER () FROM (SELECT 1 AS a, 'x' AS a) t;`,
				ExpectedErr: sql.ErrDuplicateColumn,
			},
			{
				Query:       `SELECT * FROM (SELECT 1 AS a, 'x' AS a) t;`,
				ExpectedErr: sql.ErrDuplicateColumn,
			},
			{
				Query:       `SELECT * FROM (SELECT 1, 2) t(a, a);`,
				ExpectedErr: sql.ErrDuplicateColumn,
			},
		},
	},
	{
		Name: "window function reused inside a larger projection",
		SetUpScript: []string{
			"CREATE TABLE t (id INT PRIMARY KEY, two INT, four INT, ten INT, hundred INT)",
			"INSERT INTO t VALUES (1,0,0,0,10), (2,1,1,1,20), (3,0,2,2,30), (4,1,3,3,40)",
		},
		Assertions: []ScriptTestAssertion{
			{
				Query: `SELECT * FROM (
  SELECT count(*) OVER (PARTITION BY four ORDER BY ten) +
    sum(hundred) OVER (PARTITION BY two ORDER BY ten) AS total,
    count(*) OVER (PARTITION BY four ORDER BY ten) AS fourcount,
    sum(hundred) OVER (PARTITION BY two ORDER BY ten) AS twosum
    FROM t
) sub
WHERE total <> fourcount + twosum;`,
				Expected: []sql.Row{},
			},
		},
	},
	{
		// https://github.com/dolthub/dolt/issues/11558
		Name:    "default backslash escaping in LIKE expression inside window child",
		Dialect: "mysql",
		Assertions: []ScriptTestAssertion{
			{
				Query: "SELECT FIRST_VALUE('a_%' LIKE 'a\\_\\%') OVER () AS default_x1, " +
					"FIRST_VALUE('aX%' LIKE 'a\\_\\%') OVER () AS default_x2, " +
					"FIRST_VALUE('a_%' LIKE 'a!_!%' ESCAPE '!') OVER () AS explicit_x1, " +
					"FIRST_VALUE('aX%' LIKE 'a!_!%' ESCAPE '!') OVER () AS explicit_x2 " +
					"FROM (SELECT 1 AS z) q;",
				Expected: []sql.Row{
					{true, false, true, false},
				},
			},
		},
	},
	{
		Name:    "window over datetime columns that are converted to number",
		Dialect: "mysql",
		SetUpScript: []string{
			"create table t (i int primary key, d date, dt datetime(3));",
			"insert into t values (1, '2024-01-01', '2024-01-01 12:34:56.123'), (2, '2024-01-02', '2024-01-02 21:43:55.444');",
		},
		Assertions: []ScriptTestAssertion{
			{
				Query: "select i, first_value(d) over (order by i) + 0, first_value(dt) over (order by i) + 0 from t order by i;",
				Expected: []sql.Row{
					{1, 20240101, "20240101123456.123"},
					{2, 20240101, "20240101123456.123"},
				},
			},
		},
	},
	{
		// https://github.com/dolthub/dolt/issues/11504
		Name: "ORDER BY ordinal with DISTINCT over window functions",
		SetUpScript: []string{
			"CREATE TABLE w (id INT PRIMARY KEY, g INT NOT NULL, k INT NOT NULL);",
			"INSERT INTO w VALUES (1, 0, 0), (2, 0, 1), (3, 0, 2);",
		},
		Assertions: []ScriptTestAssertion{
			{
				Query:    "SELECT DISTINCT g, DENSE_RANK() OVER (PARTITION BY g ORDER BY k DESC) FROM w ORDER BY g, 2 DESC;",
				Expected: []sql.Row{{0, uint64(3)}, {0, uint64(2)}, {0, uint64(1)}},
			},
			{
				Query:    "SELECT DISTINCT g, RANK() OVER (PARTITION BY g ORDER BY k ASC) AS r FROM w ORDER BY g, 2;",
				Expected: []sql.Row{{0, uint64(1)}, {0, uint64(2)}, {0, uint64(3)}},
			},
		},
	},
	{
		// https://github.com/dolthub/dolt/issues/12684
		Name:    "star arguments in window functions",
		Dialect: "mysql",
		SetUpScript: []string{
			"create table t (i int primary key);",
			"insert into t values (1);",
		},
		Assertions: []ScriptTestAssertion{
			{
				Query:       "SELECT MAX(*) OVER () FROM t",
				ExpectedErr: sql.ErrSyntaxError,
			},
			{
				Query:       "SELECT ROW_NUMBER(*) OVER () FROM t",
				ExpectedErr: sql.ErrSyntaxError,
			},
			{
				Query:       "SELECT COUNT(t.*) OVER () FROM t",
				ExpectedErr: sql.ErrSyntaxError,
			},
			{
				Query:    "SELECT COUNT(*) OVER () FROM t",
				Expected: []sql.Row{{1}},
			},
		},
	},
	{
		Name: "cume_dist window function",
		SetUpScript: []string{
			"CREATE TABLE t1 (a INTEGER PRIMARY KEY, b INTEGER, c INTEGER)",
			"INSERT INTO t1 VALUES (0,0,0), (1,1,1), (2,2,0), (3,0,0), (4,1,0), (5,3,0)",
			"CREATE TABLE t_one (a INTEGER PRIMARY KEY)",
			"INSERT INTO t_one VALUES (1)",
			"CREATE TABLE t_empty (a INTEGER PRIMARY KEY)",
		},
		Assertions: []ScriptTestAssertion{
			{
				Query: `SELECT a, cume_dist() OVER (ORDER BY b) FROM t1 ORDER BY a`,
				Expected: []sql.Row{
					{0, float64(2) / float64(6)},
					{1, float64(4) / float64(6)},
					{2, float64(5) / float64(6)},
					{3, float64(2) / float64(6)},
					{4, float64(4) / float64(6)},
					{5, float64(1)},
				},
			},
			{
				Query: `SELECT a, cume_dist() OVER (ORDER BY b DESC) FROM t1 ORDER BY a`,
				Expected: []sql.Row{
					{0, float64(1)},
					{1, float64(4) / float64(6)},
					{2, float64(2) / float64(6)},
					{3, float64(1)},
					{4, float64(4) / float64(6)},
					{5, float64(1) / float64(6)},
				},
			},
			{
				Query: `SELECT a, cume_dist() OVER (PARTITION BY c ORDER BY b) FROM t1 ORDER BY a`,
				Expected: []sql.Row{
					{0, 0.4},
					{1, 1.0},
					{2, 0.8},
					{3, 0.4},
					{4, 0.6},
					{5, 1.0},
				},
			},
			{
				Query: `SELECT a, cume_dist() OVER (PARTITION BY b ORDER BY c) FROM t1 ORDER BY a`,
				Expected: []sql.Row{
					{0, 1.0},
					{1, 1.0},
					{2, 1.0},
					{3, 1.0},
					{4, 0.5},
					{5, 1.0},
				},
			},
			{
				Query: `SELECT a, cume_dist() OVER (PARTITION BY b) FROM t1 ORDER BY a`,
				Expected: []sql.Row{
					{0, 1.0},
					{1, 1.0},
					{2, 1.0},
					{3, 1.0},
					{4, 1.0},
					{5, 1.0},
				},
			},
			{
				Query: `SELECT a, cume_dist() OVER () FROM t1 ORDER BY a`,
				Expected: []sql.Row{
					{0, 1.0},
					{1, 1.0},
					{2, 1.0},
					{3, 1.0},
					{4, 1.0},
					{5, 1.0},
				},
			},
			{
				// Explicit frames are ignored for CUME_DIST().
				Query: `SELECT a, cume_dist() OVER (ORDER BY b ROWS BETWEEN 1 PRECEDING AND 1 FOLLOWING) FROM t1 ORDER BY a`,
				Expected: []sql.Row{
					{0, float64(2) / float64(6)},
					{1, float64(4) / float64(6)},
					{2, float64(5) / float64(6)},
					{3, float64(2) / float64(6)},
					{4, float64(4) / float64(6)},
					{5, float64(1)},
				},
			},
			{
				Query: `SELECT a, cume_dist() OVER (ORDER BY b ROWS BETWEEN CURRENT ROW AND CURRENT ROW) FROM t1 ORDER BY a`,
				Expected: []sql.Row{
					{0, float64(2) / float64(6)},
					{1, float64(4) / float64(6)},
					{2, float64(5) / float64(6)},
					{3, float64(2) / float64(6)},
					{4, float64(4) / float64(6)},
					{5, float64(1)},
				},
			},
			{
				Query:    `SELECT a, cume_dist() OVER (ORDER BY a) FROM t_one`,
				Expected: []sql.Row{{1, 1.0}},
			},
			{
				Query:    `SELECT a, cume_dist() OVER () FROM t_one`,
				Expected: []sql.Row{{1, 1.0}},
			},
			{
				Query:    `SELECT a, cume_dist() OVER (ORDER BY a) FROM t_empty`,
				Expected: []sql.Row{},
			},
			{
				Query: `SELECT a, b, cume_dist() OVER w FROM t1 WINDOW w AS (ORDER BY b) ORDER BY a`,
				Expected: []sql.Row{
					{0, 0, float64(2) / float64(6)},
					{1, 1, float64(4) / float64(6)},
					{2, 2, float64(5) / float64(6)},
					{3, 0, float64(2) / float64(6)},
					{4, 1, float64(4) / float64(6)},
					{5, 3, float64(1)},
				},
			},
			{
				Query: `SELECT a, b, cume_dist() OVER (w ORDER BY b) FROM t1 WINDOW w AS (PARTITION BY c) ORDER BY a`,
				Expected: []sql.Row{
					{0, 0, 0.4},
					{1, 1, 1.0},
					{2, 2, 0.8},
					{3, 0, 0.4},
					{4, 1, 0.6},
					{5, 3, 1.0},
				},
			},
			{
				Query: `SELECT a, cume_dist() OVER (ORDER BY b), percent_rank() OVER (ORDER BY b) FROM t1 ORDER BY a`,
				Expected: []sql.Row{
					{0, float64(2) / float64(6), 0.0},
					{1, float64(4) / float64(6), 0.4},
					{2, float64(5) / float64(6), 0.8},
					{3, float64(2) / float64(6), 0.0},
					{4, float64(4) / float64(6), 0.4},
					{5, float64(1), 1.0},
				},
			},
			{
				Query:       `SELECT cume_dist(1) OVER () FROM t1`,
				ExpectedErr: sql.ErrSyntaxError,
			},
			{
				Query:       `SELECT cume_dist() FROM t1`,
				ExpectedErr: sql.ErrSyntaxError,
			},
			{
				Query:       `SELECT cume_dist(DISTINCT a) OVER () FROM t1`,
				ExpectedErr: sql.ErrSyntaxError,
			},
		},
	},
	{
		Name:    "cume_dist window function (mysql)",
		Dialect: "mysql",
		SetUpScript: []string{
			"CREATE TABLE t1 (a INTEGER PRIMARY KEY, b INTEGER, c INTEGER)",
			"INSERT INTO t1 VALUES (0,0,0), (1,1,1), (2,2,0), (3,0,0), (4,1,0), (5,3,0)",
			"CREATE TABLE t_null (a INTEGER PRIMARY KEY, b INTEGER)",
			"INSERT INTO t_null VALUES (1, NULL), (2, NULL), (3, 1), (4, 2), (5, 2)",
		},
		Assertions: []ScriptTestAssertion{
			{
				Query: `SELECT a, b, cume_dist() OVER (ORDER BY b) FROM t_null ORDER BY a`,
				Expected: []sql.Row{
					{1, nil, 0.4},
					{2, nil, 0.4},
					{3, 1, 0.6},
					{4, 2, 1.0},
					{5, 2, 1.0},
				},
			},
			{
				Query: `SELECT a, b, cume_dist() OVER (ORDER BY b DESC) FROM t_null ORDER BY a`,
				Expected: []sql.Row{
					{1, nil, 1.0},
					{2, nil, 1.0},
					{3, 1, 0.6},
					{4, 2, 0.4},
					{5, 2, 0.4},
				},
			},
			{
				Query: `SELECT a, ROUND(cume_dist() OVER (ORDER BY b), 4) FROM t1 ORDER BY a`,
				Expected: []sql.Row{
					{0, 0.3333},
					{1, 0.6667},
					{2, 0.8333},
					{3, 0.3333},
					{4, 0.6667},
					{5, 1.0},
				},
			},
		},
	},
	{
		Name:    "cume_dist CTAS type and nullability",
		Dialect: "mysql",
		SetUpScript: []string{
			"CREATE TABLE cd_in (a INT PRIMARY KEY, b INT)",
			"INSERT INTO cd_in VALUES (0, 0), (1, 1)",
			"CREATE TABLE cd_out AS SELECT a, cume_dist() OVER (ORDER BY b) AS cd FROM cd_in",
		},
		Assertions: []ScriptTestAssertion{
			{
				Query:    "SELECT a, cd FROM cd_out ORDER BY a",
				Expected: []sql.Row{{0, 0.5}, {1, 1.0}},
			},
			{
				Query: "SHOW COLUMNS FROM cd_out WHERE Field = 'cd'",
				Expected: []sql.Row{
					{"cd", "double", "NO", "", nil, ""},
				},
			},
		},
	},
	{
		Name: "nth_value window function",
		SetUpScript: []string{
			"CREATE TABLE t1 (a INTEGER PRIMARY KEY, b INTEGER, c INTEGER)",
			"INSERT INTO t1 VALUES (0,0,0), (1,1,1), (2,2,0), (3,0,0), (4,1,0), (5,3,0)",
			"CREATE TABLE t_null (a INTEGER PRIMARY KEY, b INTEGER)",
			"INSERT INTO t_null VALUES (1, NULL), (2, NULL), (3, 1), (4, 2), (5, 2)",
			"CREATE TABLE t_empty (a INTEGER PRIMARY KEY)",
			"CREATE TABLE t_str (id INTEGER PRIMARY KEY, s VARCHAR(20))",
			"INSERT INTO t_str VALUES (1, 'alpha'), (2, 'beta'), (3, 'gamma')",
		},
		Assertions: []ScriptTestAssertion{
			{
				Query: `SELECT a, nth_value(a, 2) OVER (ORDER BY a) FROM t1 ORDER BY a`,
				Expected: []sql.Row{
					{0, nil},
					{1, 1},
					{2, 1},
					{3, 1},
					{4, 1},
					{5, 1},
				},
			},
			{
				Query: `SELECT a, nth_value(a, 1) OVER (ORDER BY a) FROM t1 ORDER BY a`,
				Expected: []sql.Row{
					{0, 0},
					{1, 0},
					{2, 0},
					{3, 0},
					{4, 0},
					{5, 0},
				},
			},
			{
				Query: `SELECT a, nth_value(a, 2) OVER (ORDER BY a DESC) FROM t1 ORDER BY a`,
				Expected: []sql.Row{
					{0, 4},
					{1, 4},
					{2, 4},
					{3, 4},
					{4, 4},
					{5, nil},
				},
			},
			{
				// Default frame with ORDER BY extends through all peers of the current row.
				Query: `SELECT a, nth_value(b, 2) OVER (ORDER BY b) FROM t1 ORDER BY a`,
				Expected: []sql.Row{
					{0, 0},
					{1, 0},
					{2, 0},
					{3, 0},
					{4, 0},
					{5, 0},
				},
			},
			{
				Query: `SELECT a, nth_value(b, 3) OVER (ORDER BY b) FROM t1 ORDER BY a`,
				Expected: []sql.Row{
					{0, nil},
					{1, 1},
					{2, 1},
					{3, nil},
					{4, 1},
					{5, 1},
				},
			},
			{
				Query: `SELECT a, nth_value(a, 2) OVER (ORDER BY b) FROM t1 ORDER BY a`,
				Expected: []sql.Row{
					{0, 3},
					{1, 3},
					{2, 3},
					{3, 3},
					{4, 3},
					{5, 3},
				},
			},
			{
				// Without ORDER BY the default frame is the entire partition.
				Query: `SELECT a, nth_value(a, 2) OVER () FROM t1 ORDER BY a`,
				Expected: []sql.Row{
					{0, 1},
					{1, 1},
					{2, 1},
					{3, 1},
					{4, 1},
					{5, 1},
				},
			},
			{
				Query: `SELECT a, nth_value(a, 2) OVER (PARTITION BY b) FROM t1 ORDER BY a`,
				Expected: []sql.Row{
					{0, 3},
					{1, 4},
					{2, nil},
					{3, 3},
					{4, 4},
					{5, nil},
				},
			},
			{
				Query: `SELECT a, nth_value(a, 2) OVER (PARTITION BY c ORDER BY a) FROM t1 ORDER BY a`,
				Expected: []sql.Row{
					{0, nil},
					{1, nil},
					{2, 2},
					{3, 2},
					{4, 2},
					{5, 2},
				},
			},
			{
				Query: `SELECT a, nth_value(a, 2) OVER (ORDER BY a ROWS BETWEEN UNBOUNDED PRECEDING AND UNBOUNDED FOLLOWING) FROM t1 ORDER BY a`,
				Expected: []sql.Row{
					{0, 1},
					{1, 1},
					{2, 1},
					{3, 1},
					{4, 1},
					{5, 1},
				},
			},
			{
				Query: `SELECT a, nth_value(a, 2) OVER (ORDER BY a ROWS BETWEEN 1 PRECEDING AND 1 FOLLOWING) FROM t1 ORDER BY a`,
				Expected: []sql.Row{
					{0, 1},
					{1, 1},
					{2, 2},
					{3, 3},
					{4, 4},
					{5, 5},
				},
			},
			{
				Query: `SELECT a, nth_value(a, 2) OVER (ORDER BY a ROWS BETWEEN 1 FOLLOWING AND 2 FOLLOWING) FROM t1 ORDER BY a`,
				Expected: []sql.Row{
					{0, 2},
					{1, 3},
					{2, 4},
					{3, 5},
					{4, nil},
					{5, nil},
				},
			},
			{
				Query: `SELECT a, nth_value(a, 2) OVER (ORDER BY a ROWS BETWEEN 2 PRECEDING AND 1 PRECEDING) FROM t1 ORDER BY a`,
				Expected: []sql.Row{
					{0, nil},
					{1, nil},
					{2, 1},
					{3, 2},
					{4, 3},
					{5, 4},
				},
			},
			{
				Query: `SELECT a, nth_value(a, 2) OVER (ORDER BY a RANGE BETWEEN 1 PRECEDING AND 1 FOLLOWING) FROM t1 ORDER BY a`,
				Expected: []sql.Row{
					{0, 1},
					{1, 1},
					{2, 2},
					{3, 3},
					{4, 4},
					{5, 5},
				},
			},
			{
				Query: `SELECT a, b,
					nth_value(b, 1) OVER (ORDER BY b RANGE BETWEEN 1 PRECEDING AND 1 FOLLOWING),
					nth_value(b, 3) OVER (ORDER BY b RANGE BETWEEN 1 PRECEDING AND 1 FOLLOWING),
					nth_value(b, 5) OVER (ORDER BY b RANGE BETWEEN 1 PRECEDING AND 1 FOLLOWING)
				FROM t1 ORDER BY a`,
				Expected: []sql.Row{
					{0, 0, 0, 1, nil},
					{1, 1, 0, 1, 2},
					{2, 2, 1, 2, nil},
					{3, 0, 0, 1, nil},
					{4, 1, 0, 1, 2},
					{5, 3, 2, nil, nil},
				},
			},
			{
				// Multiple sibling NTH_VALUE calls with different N on the same window must not collide.
				Query: `SELECT a, nth_value(a, 1) OVER (ORDER BY a), nth_value(a, 2) OVER (ORDER BY a), nth_value(a, 3) OVER (ORDER BY a) FROM t1 ORDER BY a`,
				Expected: []sql.Row{
					{0, 0, nil, nil},
					{1, 0, 1, nil},
					{2, 0, 1, 2},
					{3, 0, 1, 2},
					{4, 0, 1, 2},
					{5, 0, 1, 2},
				},
			},
			{
				Query: `SELECT a, b, nth_value(b, 1) OVER (ORDER BY a), nth_value(b, 2) OVER (ORDER BY a), nth_value(b, 3) OVER (ORDER BY a) FROM t_null ORDER BY a`,
				Expected: []sql.Row{
					{1, nil, nil, nil, nil},
					{2, nil, nil, nil, nil},
					{3, 1, nil, nil, 1},
					{4, 2, nil, nil, 1},
					{5, 2, nil, nil, 1},
				},
			},
			{
				Query: `SELECT a, nth_value(a + 10, 2) OVER (ORDER BY a) FROM t1 ORDER BY a`,
				Expected: []sql.Row{
					{0, nil},
					{1, 11},
					{2, 11},
					{3, 11},
					{4, 11},
					{5, 11},
				},
			},
			{
				Query: `SELECT id, nth_value(s, 2) OVER (ORDER BY id) FROM t_str ORDER BY id`,
				Expected: []sql.Row{
					{1, nil},
					{2, "beta"},
					{3, "beta"},
				},
			},
			{
				Query: `SELECT a, nth_value(a, 2) OVER w FROM t1 WINDOW w AS (ORDER BY a) ORDER BY a`,
				Expected: []sql.Row{
					{0, nil},
					{1, 1},
					{2, 1},
					{3, 1},
					{4, 1},
					{5, 1},
				},
			},
			{
				Query: `SELECT a, nth_value(a, 2) OVER (w ORDER BY a) FROM t1 WINDOW w AS (PARTITION BY c) ORDER BY a`,
				Expected: []sql.Row{
					{0, nil},
					{1, nil},
					{2, 2},
					{3, 2},
					{4, 2},
					{5, 2},
				},
			},
			{
				Query:    `SELECT a, nth_value(a, 1) OVER (ORDER BY a) FROM t_empty`,
				Expected: []sql.Row{},
			},
			{
				Query: `SELECT a, nth_value(a, +2) OVER (ORDER BY a) FROM t1 ORDER BY a`,
				Expected: []sql.Row{
					{0, nil},
					{1, 1},
					{2, 1},
					{3, 1},
					{4, 1},
					{5, 1},
				},
			},
			{
				Query: `SELECT a, nth_value(a, (2)) OVER (ORDER BY a) FROM t1 ORDER BY a`,
				Expected: []sql.Row{
					{0, nil},
					{1, 1},
					{2, 1},
					{3, 1},
					{4, 1},
					{5, 1},
				},
			},
			{
				Query: `SELECT a, nth_value(a, (1 + 1)) OVER (ORDER BY a) FROM t1 ORDER BY a`,
				Expected: []sql.Row{
					{0, nil},
					{1, 1},
					{2, 1},
					{3, 1},
					{4, 1},
					{5, 1},
				},
			},
			{
				Query:       `SELECT a, nth_value(a, 1) FROM t1`,
				ExpectedErr: sql.ErrSyntaxError,
			},
		},
	},
	{
		Name:    "nth_value window function (mysql)",
		Dialect: "mysql",
		SetUpScript: []string{
			"CREATE TABLE t1 (a INTEGER PRIMARY KEY, b INTEGER, c INTEGER)",
			"INSERT INTO t1 VALUES (0,0,0), (1,1,1), (2,2,0), (3,0,0), (4,1,0), (5,3,0)",
			"CREATE TABLE t_empty (a INTEGER PRIMARY KEY)",
			"SET @n_pos = 2",
			"SET @n_zero = 0",
			"SET @n_neg = -1",
			"SET @n_null = NULL",
			"SET @n_str = '2'",
			"SET @n_dec = 2.5",
		},
		Assertions: []ScriptTestAssertion{
			{
				Query: `SELECT a, nth_value(a, TRUE) OVER (ORDER BY a) FROM t1 ORDER BY a`,
				Expected: []sql.Row{
					{0, 0},
					{1, 0},
					{2, 0},
					{3, 0},
					{4, 0},
					{5, 0},
				},
			},
			{
				Query: `SELECT a, nth_value(a, CAST(2 AS UNSIGNED)) OVER (ORDER BY a) FROM t1 ORDER BY a`,
				Expected: []sql.Row{
					{0, nil},
					{1, 1},
					{2, 1},
					{3, 1},
					{4, 1},
					{5, 1},
				},
			},
			{
				Query: `SELECT a, nth_value(a, CAST(2 AS SIGNED)) OVER (ORDER BY a) FROM t1 ORDER BY a`,
				Expected: []sql.Row{
					{0, nil},
					{1, 1},
					{2, 1},
					{3, 1},
					{4, 1},
					{5, 1},
				},
			},
			{
				Query: `SELECT a, nth_value(a, @n_pos) OVER (ORDER BY a) FROM t1 ORDER BY a`,
				Expected: []sql.Row{
					{0, nil},
					{1, 1},
					{2, 1},
					{3, 1},
					{4, 1},
					{5, 1},
				},
			},
			{
				Query: `SELECT a, nth_value(a, (SELECT 2)) OVER (ORDER BY a) FROM t1 ORDER BY a`,
				Expected: []sql.Row{
					{0, nil},
					{1, 1},
					{2, 1},
					{3, 1},
					{4, 1},
					{5, 1},
				},
			},
			{
				Query: `SELECT a, nth_value(a, 9223372036854775807) OVER (ORDER BY a) FROM t1 ORDER BY a`,
				Expected: []sql.Row{
					{0, nil},
					{1, nil},
					{2, nil},
					{3, nil},
					{4, nil},
					{5, nil},
				},
			},
			{
				Query:       `SELECT a, nth_value(a, (SELECT a)) OVER (ORDER BY a) FROM t1`,
				ExpectedErr: sql.ErrWrongArguments,
			},
			{
				Query:       `SELECT a, nth_value(a, 0) OVER (ORDER BY a) FROM t1`,
				ExpectedErr: sql.ErrWrongArguments,
			},
			{
				Query:       `SELECT a, nth_value(a, 0) OVER (ORDER BY a) FROM t_empty`,
				ExpectedErr: sql.ErrWrongArguments,
			},
			{
				Query:       `SELECT a, nth_value(a, -1) OVER (ORDER BY a) FROM t1`,
				ExpectedErr: sql.ErrWrongArguments,
			},
			{
				Query:       `SELECT a, nth_value(a, NULL) OVER (ORDER BY a) FROM t1`,
				ExpectedErr: sql.ErrWrongArguments,
			},
			{
				Query:       `SELECT a, nth_value(a, 1.5) OVER (ORDER BY a) FROM t1`,
				ExpectedErr: sql.ErrWrongArguments,
			},
			{
				Query:       `SELECT a, nth_value(a, 1.0) OVER (ORDER BY a) FROM t1`,
				ExpectedErr: sql.ErrWrongArguments,
			},
			{
				Query:       `SELECT a, nth_value(a, 1e0) OVER (ORDER BY a) FROM t1`,
				ExpectedErr: sql.ErrWrongArguments,
			},
			{
				Query:       `SELECT a, nth_value(a, '2') OVER (ORDER BY a) FROM t1`,
				ExpectedErr: sql.ErrWrongArguments,
			},
			{
				Query:       `SELECT a, nth_value(a, 'abc') OVER (ORDER BY a) FROM t1`,
				ExpectedErr: sql.ErrWrongArguments,
			},
			{
				Query:       `SELECT a, nth_value(a, FALSE) OVER (ORDER BY a) FROM t1`,
				ExpectedErr: sql.ErrWrongArguments,
			},
			{
				Query:       `SELECT a, nth_value(a, a) OVER (ORDER BY a) FROM t1`,
				ExpectedErr: sql.ErrWrongArguments,
			},
			{
				Query:       `SELECT a, nth_value(a, 9223372036854775808) OVER (ORDER BY a) FROM t1`,
				ExpectedErr: sql.ErrWrongArguments,
			},
			{
				Query:       `SELECT a, nth_value(a, 18446744073709551615) OVER (ORDER BY a) FROM t1`,
				ExpectedErr: sql.ErrWrongArguments,
			},
			{
				Query:       `SELECT a, nth_value(a, 9999999999999999999999) OVER (ORDER BY a) FROM t1`,
				ExpectedErr: sql.ErrWrongArguments,
			},
			{
				Query:       `SELECT a, nth_value(a, RAND()) OVER (ORDER BY a) FROM t1`,
				ExpectedErr: sql.ErrWrongArguments,
			},
			{
				Query:       `SELECT a, nth_value(a, @n_zero) OVER (ORDER BY a) FROM t1`,
				ExpectedErr: sql.ErrWrongArguments,
			},
			{
				Query:       `SELECT a, nth_value(a, @n_neg) OVER (ORDER BY a) FROM t1`,
				ExpectedErr: sql.ErrWrongArguments,
			},
			{
				Query:       `SELECT a, nth_value(a, @n_null) OVER (ORDER BY a) FROM t1`,
				ExpectedErr: sql.ErrWrongArguments,
			},
			{
				Query:       `SELECT a, nth_value(a, @n_str) OVER (ORDER BY a) FROM t1`,
				ExpectedErr: sql.ErrWrongArguments,
			},
			{
				Query:       `SELECT a, nth_value(a, @n_dec) OVER (ORDER BY a) FROM t1`,
				ExpectedErr: sql.ErrWrongArguments,
			},
			{
				Query:       `SELECT a, nth_value(a) OVER (ORDER BY a) FROM t1`,
				ExpectedErr: sql.ErrInvalidArgumentNumber,
			},
			{
				Query:       `SELECT a, nth_value(a, 1, 2) OVER (ORDER BY a) FROM t1`,
				ExpectedErr: sql.ErrInvalidArgumentNumber,
			},
		},
	},
	{
		Name:    "nth_value CTAS nullability",
		Dialect: "mysql",
		SetUpScript: []string{
			"CREATE TABLE nv_in (id INT PRIMARY KEY, v INT NOT NULL, s VARCHAR(20) NOT NULL)",
			"INSERT INTO nv_in VALUES (1, 10, 'abc'), (2, 20, 'def')",
			"CREATE TABLE nv_out AS SELECT id, nth_value(v, 2) OVER (ORDER BY id) AS nv_int, nth_value(s, 2) OVER (ORDER BY id) AS nv_str FROM nv_in",
		},
		Assertions: []ScriptTestAssertion{
			{
				Query: "SELECT id, nv_int, nv_str FROM nv_out ORDER BY id",
				Expected: []sql.Row{
					{1, nil, nil},
					{2, 20, "def"},
				},
			},
			{
				Query: "SHOW COLUMNS FROM nv_out WHERE Field IN ('nv_int', 'nv_str')",
				Expected: []sql.Row{
					{"nv_int", "int", "YES", "", nil, ""},
					{"nv_str", "varchar(20)", "YES", "", nil, ""},
				},
			},
		},
	},
	{
		// MIN and MAX keep state from one frame to the next, and each frame
		// shape moves its ends differently. Values in s include pairs equal
		// under the collation, so the rows also pin which of two equal values
		// is returned.
		Name:    "window min and max over each frame shape",
		Dialect: "mysql",
		SetUpScript: []string{
			"create table w (id int primary key, g int, x int, s varchar(10) collate utf8mb4_0900_ai_ci);",
			"insert into w values (1,1,3,'b'),(2,1,null,null),(3,1,1,'a'),(4,1,4,'A'),(5,1,1,'c'),(6,2,5,'C'),(7,2,9,'b'),(8,2,null,null),(9,2,2,'B'),(10,2,6,'a');",
			"create table t (id int primary key, dc decimal(6,2), dt datetime);",
			"insert into t values (1,3.50,'2024-03-01 10:00:00'),(2,null,null),(3,12.25,'2023-12-31 23:59:59'),(4,3.5,'2024-05-05 00:00:00'),(5,7.10,'2022-01-01 00:00:00');",
		},
		Assertions: []ScriptTestAssertion{
			{
				Query: "select id, max(x) over w, min(x) over w, min(s) over w, max(s) over w from w window w as (partition by g) order by id;",
				Expected: []sql.Row{
					{1, 4, 1, "a", "c"},
					{2, 4, 1, "a", "c"},
					{3, 4, 1, "a", "c"},
					{4, 4, 1, "a", "c"},
					{5, 4, 1, "a", "c"},
					{6, 9, 2, "a", "C"},
					{7, 9, 2, "a", "C"},
					{8, 9, 2, "a", "C"},
					{9, 9, 2, "a", "C"},
					{10, 9, 2, "a", "C"},
				},
			},
			{
				Query: "select id, max(x) over w, min(x) over w, min(s) over w, max(s) over w from w window w as (partition by g order by id) order by id;",
				Expected: []sql.Row{
					{1, 3, 3, "b", "b"},
					{2, 3, 3, "b", "b"},
					{3, 3, 1, "a", "b"},
					{4, 4, 1, "a", "b"},
					{5, 4, 1, "a", "c"},
					{6, 5, 5, "C", "C"},
					{7, 9, 5, "b", "C"},
					{8, 9, 5, "b", "C"},
					{9, 9, 2, "b", "C"},
					{10, 9, 2, "a", "C"},
				},
			},
			{
				Query: "select id, max(x) over w, min(x) over w from w window w as (partition by g order by id rows between current row and unbounded following) order by id;",
				Expected: []sql.Row{
					{1, 4, 1},
					{2, 4, 1},
					{3, 4, 1},
					{4, 4, 1},
					{5, 1, 1},
					{6, 9, 2},
					{7, 9, 2},
					{8, 6, 2},
					{9, 6, 2},
					{10, 6, 6},
				},
			},
			{
				Query: "select id, max(x) over w, min(x) over w from w window w as (order by id rows between 2 preceding and 1 following) order by id;",
				Expected: []sql.Row{
					{1, 3, 3},
					{2, 3, 1},
					{3, 4, 1},
					{4, 4, 1},
					{5, 5, 1},
					{6, 9, 1},
					{7, 9, 1},
					{8, 9, 2},
					{9, 9, 2},
					{10, 6, 2},
				},
			},
			{
				Query: "select id, max(x) over w, min(x) over w from w window w as (order by id range between 1 preceding and 1 following) order by id;",
				Expected: []sql.Row{
					{1, 3, 3},
					{2, 3, 1},
					{3, 4, 1},
					{4, 4, 1},
					{5, 5, 1},
					{6, 9, 1},
					{7, 9, 5},
					{8, 9, 2},
					{9, 6, 2},
					{10, 6, 2},
				},
			},
			{
				Query: "select id, max(dc) over w, min(dt) over w from t window w as (order by id rows between 1 preceding and current row) order by id;",
				Expected: []sql.Row{
					{1, "3.50", time.Date(2024, 3, 1, 10, 0, 0, 0, time.UTC)},
					{2, "3.50", time.Date(2024, 3, 1, 10, 0, 0, 0, time.UTC)},
					{3, "12.25", time.Date(2023, 12, 31, 23, 59, 59, 0, time.UTC)},
					{4, "12.25", time.Date(2023, 12, 31, 23, 59, 59, 0, time.UTC)},
					{5, "7.10", time.Date(2022, 1, 1, 0, 0, 0, 0, time.UTC)},
				},
			},
			{
				// A window run again for each outer row starts from empty state: each
				// answer is the running maximum of the rows up to the outer row.
				Query: "select o.id, (select max(i.x) over (order by i.id) from w i where i.g = o.g and i.id <= o.id order by i.id desc limit 1) from w o order by o.id;",
				Expected: []sql.Row{
					{1, 3}, {2, 3}, {3, 3}, {4, 4}, {5, 4},
					{6, 5}, {7, 9}, {8, 9}, {9, 9}, {10, 9},
				},
			},
		},
	},
}

// WindowRowFramesScriptTests tests window functions using ROWS frame specifications.
var WindowRowFramesScriptTests = []ScriptTest{
	{
		Name: "window row frames",
		SetUpScript: []string{
			"CREATE TABLE a (x INTEGER PRIMARY KEY, y INTEGER, z INTEGER)",
			"INSERT INTO a VALUES (0,0,0), (1,1,0), (2,2,0), (3,0,0), (4,1,0), (5,3,0)",
		},
		Assertions: []ScriptTestAssertion{
			{
				Query:           `SELECT sum(y) over (partition by z order by x rows unbounded preceding) FROM a order by x`,
				ExpectedColumns: sql.Schema{{Name: "sum(y) over (partition by z order by x rows unbounded preceding)", Type: types.MustCreateColumnDecimalType(32, 0)}},
				Expected:        []sql.Row{{"0"}, {"1"}, {"3"}, {"3"}, {"4"}, {"7"}},
			},
			{
				Query:           `SELECT sum(y) over (partition by z order by x rows current row) FROM a order by x`,
				ExpectedColumns: sql.Schema{{Name: "sum(y) over (partition by z order by x rows current row)", Type: types.MustCreateColumnDecimalType(32, 0)}},
				Expected:        []sql.Row{{"0"}, {"1"}, {"2"}, {"0"}, {"1"}, {"3"}},
			},
			{
				Query:           `SELECT sum(y) over (partition by z order by x rows 2 preceding) FROM a order by x`,
				ExpectedColumns: sql.Schema{{Name: "sum(y) over (partition by z order by x rows 2 preceding)", Type: types.MustCreateColumnDecimalType(32, 0)}},
				Expected:        []sql.Row{{"0"}, {"1"}, {"3"}, {"3"}, {"3"}, {"4"}},
			},
			{
				Query:           `SELECT sum(y) over (partition by z order by x rows between current row and 1 following) FROM a order by x`,
				ExpectedColumns: sql.Schema{{Name: "sum(y) over (partition by z order by x rows between current row and 1 following)", Type: types.MustCreateColumnDecimalType(32, 0)}},
				Expected:        []sql.Row{{"1"}, {"3"}, {"2"}, {"1"}, {"4"}, {"3"}},
			},
			{
				Query:           `SELECT sum(y) over (partition by z order by x rows between 1 preceding and current row) FROM a order by x`,
				ExpectedColumns: sql.Schema{{Name: "sum(y) over (partition by z order by x rows between 1 preceding and current row)", Type: types.MustCreateColumnDecimalType(32, 0)}},
				Expected:        []sql.Row{{"0"}, {"1"}, {"3"}, {"2"}, {"1"}, {"4"}},
			},
			{
				Query:           `SELECT sum(y) over (partition by z order by x rows between current row and 2 following) FROM a order by x`,
				ExpectedColumns: sql.Schema{{Name: "sum(y) over (partition by z order by x rows between current row and 2 following)", Type: types.MustCreateColumnDecimalType(32, 0)}},
				Expected:        []sql.Row{{"3"}, {"3"}, {"3"}, {"4"}, {"4"}, {"3"}},
			},
			{
				Query:           `SELECT sum(y) over (partition by z order by x rows between current row and current row) FROM a order by x`,
				ExpectedColumns: sql.Schema{{Name: "sum(y) over (partition by z order by x rows between current row and current row)", Type: types.MustCreateColumnDecimalType(32, 0)}},
				Expected:        []sql.Row{{"0"}, {"1"}, {"2"}, {"0"}, {"1"}, {"3"}},
			},
			{
				Query:           `SELECT sum(y) over (partition by z order by x rows between current row and unbounded following) FROM a order by x`,
				ExpectedColumns: sql.Schema{{Name: "sum(y) over (partition by z order by x rows between current row and unbounded following)", Type: types.MustCreateColumnDecimalType(32, 0)}},
				Expected:        []sql.Row{{"7"}, {"7"}, {"6"}, {"4"}, {"4"}, {"3"}},
			},
			{
				Query:           `SELECT sum(y) over (partition by z order by x rows between 1 preceding and 1 following) FROM a order by x`,
				ExpectedColumns: sql.Schema{{Name: "sum(y) over (partition by z order by x rows between 1 preceding and 1 following)", Type: types.MustCreateColumnDecimalType(32, 0)}},
				Expected:        []sql.Row{{"1"}, {"3"}, {"3"}, {"3"}, {"4"}, {"4"}},
			},
			{
				Query:           `SELECT sum(y) over (partition by z order by x rows between 1 preceding and unbounded following) FROM a order by x`,
				ExpectedColumns: sql.Schema{{Name: "sum(y) over (partition by z order by x rows between 1 preceding and unbounded following)", Type: types.MustCreateColumnDecimalType(32, 0)}},
				Expected:        []sql.Row{{"7"}, {"7"}, {"7"}, {"6"}, {"4"}, {"4"}},
			},
			{
				Query:           `SELECT sum(y) over (partition by z order by x rows between unbounded preceding and unbounded following) FROM a order by x`,
				ExpectedColumns: sql.Schema{{Name: "sum(y) over (partition by z order by x rows between unbounded preceding and unbounded following)", Type: types.MustCreateColumnDecimalType(32, 0)}},
				Expected:        []sql.Row{{"7"}, {"7"}, {"7"}, {"7"}, {"7"}, {"7"}},
			},
			{
				Query:           `SELECT sum(y) over (partition by z order by x rows between 2 preceding and 1 preceding) FROM a order by x`,
				ExpectedColumns: sql.Schema{{Name: "sum(y) over (partition by z order by x rows between 2 preceding and 1 preceding)", Type: types.MustCreateColumnDecimalType(32, 0)}},
				Expected:        []sql.Row{{nil}, {"0"}, {"1"}, {"3"}, {"2"}, {"1"}},
			},
		},
	},
}

// WindowRangeFramesScriptTests tests window functions using RANGE frame specifications, including
// interval-based range boundaries over DATE columns.
var WindowRangeFramesScriptTests = []ScriptTest{
	{
		Name: "window range frames",
		SetUpScript: []string{
			"CREATE TABLE a (x INTEGER PRIMARY KEY, y INTEGER, z INTEGER)",
			"INSERT INTO a VALUES (0,0,0), (1,1,0), (2,2,0), (3,0,0), (4,1,0), (5,3,0)",
		},
		Assertions: []ScriptTestAssertion{
			{
				Query:           `SELECT sum(y) over (partition by z order by x range unbounded preceding) FROM a order by x`,
				ExpectedColumns: sql.Schema{{Name: "sum(y) over (partition by z order by x range unbounded preceding)", Type: types.MustCreateColumnDecimalType(32, 0)}},
				Expected:        []sql.Row{{"0"}, {"1"}, {"3"}, {"3"}, {"4"}, {"7"}},
			},
			{
				Query:           `SELECT sum(y) over (partition by z order by x range current row) FROM a order by x`,
				ExpectedColumns: sql.Schema{{Name: "sum(y) over (partition by z order by x range current row)", Type: types.MustCreateColumnDecimalType(32, 0)}},
				Expected:        []sql.Row{{"0"}, {"1"}, {"2"}, {"0"}, {"1"}, {"3"}},
			},
			{
				Query:           `SELECT sum(y) over (partition by z order by x range 2 preceding) FROM a order by x`,
				ExpectedColumns: sql.Schema{{Name: "sum(y) over (partition by z order by x range 2 preceding)", Type: types.MustCreateColumnDecimalType(32, 0)}},
				Expected:        []sql.Row{{"0"}, {"1"}, {"3"}, {"3"}, {"3"}, {"4"}},
			},
			{
				Query:           `SELECT sum(y) over (partition by z order by x range between current row and 1 following) FROM a order by x`,
				ExpectedColumns: sql.Schema{{Name: "sum(y) over (partition by z order by x range between current row and 1 following)", Type: types.MustCreateColumnDecimalType(32, 0)}},
				Expected:        []sql.Row{{"1"}, {"3"}, {"2"}, {"1"}, {"4"}, {"3"}},
			},
			{
				Query:           `SELECT sum(y) over (partition by z order by x range between 1 preceding and current row) FROM a order by x`,
				ExpectedColumns: sql.Schema{{Name: "sum(y) over (partition by z order by x range between 1 preceding and current row)", Type: types.MustCreateColumnDecimalType(32, 0)}},
				Expected:        []sql.Row{{"0"}, {"1"}, {"3"}, {"2"}, {"1"}, {"4"}},
			},
			{
				Query:           `SELECT sum(y) over (partition by z order by x range between current row and 2 following) FROM a order by x`,
				ExpectedColumns: sql.Schema{{Name: "sum(y) over (partition by z order by x range between current row and 2 following)", Type: types.MustCreateColumnDecimalType(32, 0)}},
				Expected:        []sql.Row{{"3"}, {"3"}, {"3"}, {"4"}, {"4"}, {"3"}},
			},
			{
				Query:           `SELECT sum(y) over (partition by z order by x range between current row and current row) FROM a order by x`,
				ExpectedColumns: sql.Schema{{Name: "sum(y) over (partition by z order by x range between current row and current row)", Type: types.MustCreateColumnDecimalType(32, 0)}},
				Expected:        []sql.Row{{"0"}, {"1"}, {"2"}, {"0"}, {"1"}, {"3"}},
			},
			{
				Query:           `SELECT sum(y) over (partition by z order by x range between current row and unbounded following) FROM a order by x`,
				ExpectedColumns: sql.Schema{{Name: "sum(y) over (partition by z order by x range between current row and unbounded following)", Type: types.MustCreateColumnDecimalType(32, 0)}},
				Expected:        []sql.Row{{"7"}, {"7"}, {"6"}, {"4"}, {"4"}, {"3"}},
			},
			{
				Query:           `SELECT sum(y) over (partition by z order by x range between 1 preceding and 1 following) FROM a order by x`,
				ExpectedColumns: sql.Schema{{Name: "sum(y) over (partition by z order by x range between 1 preceding and 1 following)", Type: types.MustCreateColumnDecimalType(32, 0)}},
				Expected:        []sql.Row{{"1"}, {"3"}, {"3"}, {"3"}, {"4"}, {"4"}},
			},
			{
				Query:           `SELECT sum(y) over (partition by z order by x range between 1 preceding and unbounded following) FROM a order by x`,
				ExpectedColumns: sql.Schema{{Name: "sum(y) over (partition by z order by x range between 1 preceding and unbounded following)", Type: types.MustCreateColumnDecimalType(32, 0)}},
				Expected:        []sql.Row{{"7"}, {"7"}, {"7"}, {"6"}, {"4"}, {"4"}},
			},
			{
				Query:           `SELECT sum(y) over (partition by z order by x range between unbounded preceding and unbounded following) FROM a order by x`,
				ExpectedColumns: sql.Schema{{Name: "sum(y) over (partition by z order by x range between unbounded preceding and unbounded following)", Type: types.MustCreateColumnDecimalType(32, 0)}},
				Expected:        []sql.Row{{"7"}, {"7"}, {"7"}, {"7"}, {"7"}, {"7"}},
			},
			{
				Query:           `SELECT sum(y) over (partition by z order by x range between 2 preceding and 1 preceding) FROM a order by x`,
				ExpectedColumns: sql.Schema{{Name: "sum(y) over (partition by z order by x range between 2 preceding and 1 preceding)", Type: types.MustCreateColumnDecimalType(32, 0)}},
				Expected:        []sql.Row{{nil}, {"0"}, {"1"}, {"3"}, {"2"}, {"1"}},
			},
			// range framing without an order by clause
			{
				Query:           `SELECT sum(y) over (partition by y range between unbounded preceding and unbounded following) FROM a order by x`,
				ExpectedColumns: sql.Schema{{Name: "sum(y) over (partition by y range between unbounded preceding and unbounded following)", Type: types.MustCreateColumnDecimalType(32, 0)}},
				Expected:        []sql.Row{{"0"}, {"2"}, {"2"}, {"0"}, {"2"}, {"3"}},
			},
			{
				Query:           `SELECT sum(y) over (partition by y range between unbounded preceding and current row) FROM a order by x`,
				ExpectedColumns: sql.Schema{{Name: "sum(y) over (partition by y range between unbounded preceding and current row)", Type: types.MustCreateColumnDecimalType(32, 0)}},
				Expected:        []sql.Row{{"0"}, {"2"}, {"2"}, {"0"}, {"2"}, {"3"}},
			},
			{
				Query:           `SELECT sum(y) over (partition by y range between current row and unbounded following) FROM a order by x`,
				ExpectedColumns: sql.Schema{{Name: "sum(y) over (partition by y range between current row and unbounded following)", Type: types.MustCreateColumnDecimalType(32, 0)}},
				Expected:        []sql.Row{{"0"}, {"2"}, {"2"}, {"0"}, {"2"}, {"3"}},
			},
			{
				Query:           `SELECT sum(y) over (partition by y range between current row and current row) FROM a order by x`,
				ExpectedColumns: sql.Schema{{Name: "sum(y) over (partition by y range between current row and current row)", Type: types.MustCreateColumnDecimalType(32, 0)}},
				Expected:        []sql.Row{{"0"}, {"2"}, {"2"}, {"0"}, {"2"}, {"3"}},
			},
		},
	},
	{
		// https://github.com/dolthub/dolt/issues/11858
		Name: "window range frames with nullable numeric bounds",
		SetUpScript: []string{
			"CREATE TABLE nullable_range_bounds (id INT PRIMARY KEY, k INT NULL, v INT NOT NULL)",
			"INSERT INTO nullable_range_bounds VALUES (1,NULL,10),(2,NULL,20),(3,1,30),(4,2,40),(5,4,50)",
		},
		Assertions: []ScriptTestAssertion{
			{
				Query: `SELECT id, k,
					SUM(v) OVER (
						ORDER BY k
						RANGE BETWEEN 1 PRECEDING AND CURRENT ROW
					) AS total
					FROM nullable_range_bounds
					ORDER BY id`,
				ExpectedColumns: sql.Schema{{Name: "id", Type: types.Int32}, {Name: "k", Type: types.Int32}, {Name: "total", Type: types.MustCreateColumnDecimalType(32, 0)}},
				Expected: []sql.Row{
					{1, nil, "30"},
					{2, nil, "30"},
					{3, 1, "30"},
					{4, 2, "70"},
					{5, 4, "50"},
				},
			},
			{
				Query: `SELECT id, k,
					SUM(v) OVER (
						ORDER BY k
						RANGE BETWEEN CURRENT ROW AND 1 FOLLOWING
					) AS total
					FROM nullable_range_bounds
					ORDER BY id`,
				ExpectedColumns: sql.Schema{{Name: "id", Type: types.Int32}, {Name: "k", Type: types.Int32}, {Name: "total", Type: types.MustCreateColumnDecimalType(32, 0)}},
				Expected: []sql.Row{
					{1, nil, "30"},
					{2, nil, "30"},
					{3, 1, "70"},
					{4, 2, "40"},
					{5, 4, "50"},
				},
			},
		},
	},
	{
		Name: "window range frames, fixed interval size",
		// These queries use MySQL's bare numeric interval literal ("interval 1 DAY"), which isn't
		// valid syntax in Postgres (Postgres requires a quoted quantity: "interval '1' DAY").
		// The equivalent quoted-quantity form is exercised below in the next ScriptTest.
		Dialect: "mysql",
		SetUpScript: []string{
			"CREATE TABLE b (x INTEGER PRIMARY KEY, y INTEGER, z INTEGER, date DATE)",
			"INSERT INTO b VALUES (0,0,0,'2022-01-26'), (1,0,0,'2022-01-27'), (2,0,0, '2022-01-28'), (3,1,0,'2022-01-29'), (4,1,0,'2022-01-30'), (5,3,0,'2022-01-31')",
		},
		Assertions: []ScriptTestAssertion{
			{
				Query:           `SELECT sum(y) over (partition by z order by date range between interval 2 DAY preceding and interval 1 DAY preceding) FROM b order by x`,
				ExpectedColumns: sql.Schema{{Name: "sum(y) over (partition by z order by date range between interval 2 DAY preceding and interval 1 DAY preceding)", Type: types.MustCreateColumnDecimalType(32, 0)}},
				Expected:        []sql.Row{{nil}, {"0"}, {"0"}, {"0"}, {"1"}, {"2"}},
			},
			{
				Query:           `SELECT sum(y) over (partition by z order by date range between interval 1 DAY preceding and interval 1 DAY following) FROM b order by x`,
				ExpectedColumns: sql.Schema{{Name: "sum(y) over (partition by z order by date range between interval 1 DAY preceding and interval 1 DAY following)", Type: types.MustCreateColumnDecimalType(32, 0)}},
				Expected:        []sql.Row{{"0"}, {"0"}, {"1"}, {"2"}, {"5"}, {"4"}},
			},
			{
				Query:           `SELECT sum(y) over (partition by z order by date range between interval 1 DAY following and interval 2 DAY following) FROM b order by x`,
				ExpectedColumns: sql.Schema{{Name: "sum(y) over (partition by z order by date range between interval 1 DAY following and interval 2 DAY following)", Type: types.MustCreateColumnDecimalType(32, 0)}},
				Expected:        []sql.Row{{"0"}, {"1"}, {"2"}, {"4"}, {"3"}, {nil}},
			},
			{
				Query:           `SELECT sum(y) over (partition by z order by date range interval 1 DAY preceding) FROM b order by x`,
				ExpectedColumns: sql.Schema{{Name: "sum(y) over (partition by z order by date range interval 1 DAY preceding)", Type: types.MustCreateColumnDecimalType(32, 0)}},
				Expected:        []sql.Row{{"0"}, {"0"}, {"0"}, {"1"}, {"2"}, {"4"}},
			},
			{
				Query:           `SELECT sum(y) over (partition by z order by date range between interval 1 DAY preceding and current row) FROM b order by x`,
				ExpectedColumns: sql.Schema{{Name: "sum(y) over (partition by z order by date range between interval 1 DAY preceding and current row)", Type: types.MustCreateColumnDecimalType(32, 0)}},
				Expected:        []sql.Row{{"0"}, {"0"}, {"0"}, {"1"}, {"2"}, {"4"}},
			},
			{
				Query:           `SELECT sum(y) over (partition by z order by date range between interval 1 DAY preceding and unbounded following) FROM b order by x`,
				ExpectedColumns: sql.Schema{{Name: "sum(y) over (partition by z order by date range between interval 1 DAY preceding and unbounded following)", Type: types.MustCreateColumnDecimalType(32, 0)}},
				Expected:        []sql.Row{{"5"}, {"5"}, {"5"}, {"5"}, {"5"}, {"4"}},
			},
			{
				Query:           `SELECT sum(y) over (partition by z order by date range between unbounded preceding and interval 1 DAY following) FROM b order by x`,
				ExpectedColumns: sql.Schema{{Name: "sum(y) over (partition by z order by date range between unbounded preceding and interval 1 DAY following)", Type: types.MustCreateColumnDecimalType(32, 0)}},
				Expected:        []sql.Row{{"0"}, {"0"}, {"1"}, {"2"}, {"5"}, {"5"}},
			},
		},
	},
	{
		// These queries compute RANGE frame boundaries as a DATE column offset by an INTERVAL.
		Name: "window range frames, variable interval size",
		SetUpScript: []string{
			"CREATE TABLE c (x INTEGER PRIMARY KEY, y INTEGER, z INTEGER, date DATE)",
			"INSERT INTO c VALUES (0,0,0,'2022-01-26'), (1,0,0,'2022-01-26'), (2,0,0, '2022-01-26'), (3,1,0,'2022-01-27'), (4,1,0,'2022-01-29'), (5,3,0,'2022-01-30'), (6,0,0, '2022-02-03'), (7,1,0,'2022-02-03'), (8,1,0,'2022-02-04'), (9,3,0,'2022-02-04')",
		},
		Assertions: []ScriptTestAssertion{
			{
				Query:           `SELECT sum(y) over (partition by z order by date range between interval '2' DAY preceding and interval '1' DAY preceding) FROM c order by x`,
				ExpectedColumns: sql.Schema{{Name: "sum(y) over (partition by z order by date range between interval '2' DAY preceding and interval '1' DAY preceding)", Type: types.MustCreateColumnDecimalType(32, 0)}},
				Expected:        []sql.Row{{nil}, {nil}, {nil}, {"0"}, {"1"}, {"1"}, {nil}, {nil}, {"1"}, {"1"}},
			},
			{
				Query:           `SELECT sum(y) over (partition by z order by date range between interval '1' DAY preceding and interval '1' DAY following) FROM c order by x`,
				ExpectedColumns: sql.Schema{{Name: "sum(y) over (partition by z order by date range between interval '1' DAY preceding and interval '1' DAY following)", Type: types.MustCreateColumnDecimalType(32, 0)}},
				Expected:        []sql.Row{{"1"}, {"1"}, {"1"}, {"1"}, {"4"}, {"4"}, {"5"}, {"5"}, {"5"}, {"5"}},
			},
			{
				Query:           `SELECT sum(y) over (partition by z order by date range between interval '1' DAY preceding and current row) FROM c order by x`,
				ExpectedColumns: sql.Schema{{Name: "sum(y) over (partition by z order by date range between interval '1' DAY preceding and current row)", Type: types.MustCreateColumnDecimalType(32, 0)}},
				Expected:        []sql.Row{{"0"}, {"0"}, {"0"}, {"1"}, {"1"}, {"4"}, {"1"}, {"1"}, {"5"}, {"5"}},
			},
			{
				Query:           `SELECT avg(y) over (partition by z order by date range between interval '1' DAY preceding and unbounded following) FROM c order by x`,
				ExpectedColumns: sql.Schema{{Name: "avg(y) over (partition by z order by date range between interval '1' DAY preceding and unbounded following)", Type: types.MustCreateColumnDecimalType(14, 4)}},
				Expected:        []sql.Row{{"1.0000"}, {"1.0000"}, {"1.0000"}, {"1.0000"}, {"1.5000"}, {"1.5000"}, {"1.2500"}, {"1.2500"}, {"1.2500"}, {"1.2500"}},
			},
			{
				Query:           `SELECT sum(y) over (partition by z order by date range between unbounded preceding and interval '1' DAY following) FROM c order by x`,
				ExpectedColumns: sql.Schema{{Name: "sum(y) over (partition by z order by date range between unbounded preceding and interval '1' DAY following)", Type: types.MustCreateColumnDecimalType(32, 0)}},
				Expected:        []sql.Row{{"1"}, {"1"}, {"1"}, {"1"}, {"5"}, {"5"}, {"10"}, {"10"}, {"10"}, {"10"}},
			},
			{
				Query:    `SELECT count(y) over (partition by z order by date range between interval '1' DAY following and interval '2' DAY following) FROM c order by x`,
				Expected: []sql.Row{{1}, {1}, {1}, {1}, {1}, {0}, {2}, {2}, {0}, {0}},
			},
			{
				Query:    `SELECT count(y) over (partition by z order by date range between interval '1' DAY preceding and interval '2' DAY following) FROM c order by x`,
				Expected: []sql.Row{{4}, {4}, {4}, {5}, {2}, {2}, {4}, {4}, {4}, {4}},
			},
			{
				Query:           "SELECT sum(y) over (partition by z order by date range interval 'e' DAY preceding) FROM c order by x",
				ExpectedColumns: sql.Schema{{Name: "sum(y) over (partition by z order by date range interval 'e' DAY preceding)", Type: types.MustCreateColumnDecimalType(32, 0)}},
				Expected:        []sql.Row{{"0"}, {"0"}, {"0"}, {"1"}, {"1"}, {"3"}, {"1"}, {"1"}, {"4"}, {"4"}},
			},
			{
				Query:       "SELECT sum(y) over (partition by z range between unbounded preceding and interval '1' DAY following) FROM c order by x",
				ExpectedErr: aggregation.ErrRangeInvalidOrderBy,
			},
		},
	},
	{
		// RANGE frame arithmetic (offset applied to the order-by expression) on a SET order-by column can
		// produce a value outside that SET's valid domain. https://github.com/dolthub/dolt/issues/11397
		Name: "window range frames, SET order-by column",
		// The SET syntax isn't supported in Postgres, so this script is restricted to the mysql dialect.
		Dialect: "mysql",
		SetUpScript: []string{
			"CREATE TABLE d (id INTEGER PRIMARY KEY, g INTEGER, s SET('x','y','z'), v INTEGER NOT NULL)",
			"INSERT INTO d VALUES (1, 0, 'x,y', 10), (2, 0, 'x,y,z', 20)",
		},
		Assertions: []ScriptTestAssertion{
			{
				Query:           `SELECT sum(v) over (partition by g order by s range between current row and 1 following) FROM d order by id`,
				ExpectedColumns: sql.Schema{{Name: "sum(v) over (partition by g order by s range between current row and 1 following)", Type: types.MustCreateColumnDecimalType(32, 0)}},
				Expected:        []sql.Row{{"10"}, {"20"}},
			},
		},
	},
	{
		// https://github.com/dolthub/dolt/issues/11469
		Name:    "window range frames, offset pushes BIT order-by value outside domain",
		Dialect: "mysql",
		SetUpScript: []string{
			"CREATE TABLE t(id INT PRIMARY KEY, k BIT(2), v INT);",
			"INSERT INTO t VALUES (1, b'01', 10), (2, b'01', 20), (3, b'11', 30);",
		},
		Assertions: []ScriptTestAssertion{
			{
				Query: `SELECT id,
       SUM(v) OVER (
         ORDER BY k
         RANGE BETWEEN CURRENT ROW AND 1 FOLLOWING
       ) AS wf
FROM t
ORDER BY id;`,
				ExpectedColumns: sql.Schema{{Name: "id", Type: types.Int32}, {Name: "wf", Type: types.MustCreateColumnDecimalType(32, 0)}},
				Expected: []sql.Row{
					{1, "30"},
					{2, "30"},
					{3, "30"},
				},
			},
		},
	},
	{
		Name: "windows without ORDER BY should be treated as RANGE BETWEEN UNBOUNDED PRECEDING AND UNBOUNDED FOLLOWING",
		SetUpScript: []string{
			"CREATE TABLE t(a INT, b INT);",
			"INSERT INTO t(a, b) VALUES (1, 1), (1, 2), (1, 3), (2, 4), (2, 5), (2, 6);",
		},
		Assertions: []ScriptTestAssertion{
			{
				Query:           "SELECT SUM(b) OVER (PARTITION BY a) FROM t ORDER BY 1;",
				ExpectedColumns: sql.Schema{{Name: "SUM(b) OVER (PARTITION BY a)", Type: types.MustCreateColumnDecimalType(32, 0)}},
				Expected:        []sql.Row{{"6"}, {"6"}, {"6"}, {"15"}, {"15"}, {"15"}},
			},
			{
				Query:           "SELECT SUM(b) OVER () FROM t ORDER BY 1;",
				ExpectedColumns: sql.Schema{{Name: "SUM(b) OVER ()", Type: types.MustCreateColumnDecimalType(32, 0)}},
				Expected:        []sql.Row{{"21"}, {"21"}, {"21"}, {"21"}, {"21"}, {"21"}},
			},
			{
				Query:           "SELECT SUM(b) OVER (PARTITION BY a), SUM(b) OVER () FROM t;",
				ExpectedColumns: sql.Schema{{Name: "SUM(b) OVER (PARTITION BY a)", Type: types.MustCreateColumnDecimalType(32, 0)}, {Name: "SUM(b) OVER ()", Type: types.MustCreateColumnDecimalType(32, 0)}},
				Expected: []sql.Row{
					{"6", "21"},
					{"6", "21"},
					{"6", "21"},
					{"15", "21"},
					{"15", "21"},
					{"15", "21"},
				},
			},
		},
	},
}

// NamedWindowsScriptTests tests the WINDOW clause, including window inheritance, merging, and errors.
var NamedWindowsScriptTests = []ScriptTest{
	{
		Name: "named windows",
		SetUpScript: []string{
			"CREATE TABLE a (x INTEGER PRIMARY KEY, y INTEGER, z INTEGER)",
			"INSERT INTO a VALUES (0,0,0), (1,1,0), (2,2,0), (3,0,0), (4,1,0), (5,3,0)",
		},
		Assertions: []ScriptTestAssertion{
			{
				Query:           `SELECT sum(y) over (w1) FROM a WINDOW w1 as (order by z) order by x`,
				ExpectedColumns: sql.Schema{{Name: "sum(y) over (w1)", Type: types.MustCreateColumnDecimalType(32, 0)}},
				Expected:        []sql.Row{{"7"}, {"7"}, {"7"}, {"7"}, {"7"}, {"7"}},
			},
			{
				// window names should not be case-sensitive
				Query:           `SELECT sum(y) over (w1) FROM a WINDOW W1 as (order by z) order by x`,
				ExpectedColumns: sql.Schema{{Name: "sum(y) over (w1)", Type: types.MustCreateColumnDecimalType(32, 0)}},
				Expected:        []sql.Row{{"7"}, {"7"}, {"7"}, {"7"}, {"7"}, {"7"}},
			},
			{
				Query:           `SELECT sum(y) over (w1) FROM a WINDOW w1 as (partition by z) order by x`,
				ExpectedColumns: sql.Schema{{Name: "sum(y) over (w1)", Type: types.MustCreateColumnDecimalType(32, 0)}},
				Expected:        []sql.Row{{"7"}, {"7"}, {"7"}, {"7"}, {"7"}, {"7"}},
			},
			{
				// A named window with an ORDER BY but no explicit frame must default to a running (cumulative)
				// frame, same as an equivalent inline OVER (...) clause -- not the full-partition frame. The
				// default-frame inference has to run against the referenced window's merged ORDER BY, not the
				// (possibly empty) ORDER BY on the OVER w reference itself.
				Query:           `SELECT sum(y) over w1 FROM a WINDOW w1 as (partition by z order by x) order by x`,
				ExpectedColumns: sql.Schema{{Name: "sum(y) over w1", Type: types.MustCreateColumnDecimalType(32, 0)}},
				Expected:        []sql.Row{{"0"}, {"1"}, {"3"}, {"3"}, {"4"}, {"7"}},
			},
			{
				Query:           `SELECT sum(y) over w FROM a WINDOW w as (partition by z order by x rows unbounded preceding) order by x`,
				ExpectedColumns: sql.Schema{{Name: "sum(y) over w", Type: types.MustCreateColumnDecimalType(32, 0)}},
				Expected:        []sql.Row{{"0"}, {"1"}, {"3"}, {"3"}, {"4"}, {"7"}},
			},
			{
				Query:           `SELECT sum(y) over w FROM a WINDOW w as (partition by z order by x rows current row) order by x`,
				ExpectedColumns: sql.Schema{{Name: "sum(y) over w", Type: types.MustCreateColumnDecimalType(32, 0)}},
				Expected:        []sql.Row{{"0"}, {"1"}, {"2"}, {"0"}, {"1"}, {"3"}},
			},
			{
				Query:           `SELECT sum(y) over (w) FROM a WINDOW w as (partition by z order by x rows 2 preceding) order by x`,
				ExpectedColumns: sql.Schema{{Name: "sum(y) over (w)", Type: types.MustCreateColumnDecimalType(32, 0)}},
				Expected:        []sql.Row{{"0"}, {"1"}, {"3"}, {"3"}, {"3"}, {"4"}},
			},
			{
				Query:    `SELECT row_number() over (w3) FROM a WINDOW w3 as (w2), w2 as (w1), w1 as (partition by z order by x) order by x`,
				Expected: []sql.Row{{int64(1)}, {int64(2)}, {int64(3)}, {int64(4)}, {int64(5)}, {int64(6)}},
			},
			{
				Query:       "SELECT sum(y) over (w1 partition by x) FROM a WINDOW w1 as (partition by z) order by x",
				ExpectedErr: sql.ErrInvalidWindowInheritance,
			},
			{
				Query:       "SELECT sum(y) over (w1 order by x) FROM a WINDOW w1 as (order by z) order by x",
				ExpectedErr: sql.ErrInvalidWindowInheritance,
			},
			{
				Query:       "SELECT sum(y) over (w1 rows unbounded preceding) FROM a WINDOW w1 as (range unbounded preceding) order by x",
				ExpectedErr: sql.ErrInvalidWindowInheritance,
			},
			{
				Query:       "SELECT sum(y) over (w3) FROM a WINDOW w1 as (w2), w2 as (w3), w3 as (w1) order by x",
				ExpectedErr: sql.ErrCircularWindowInheritance,
			},
			{
				// https://github.com/dolthub/dolt/issues/11426
				Query:       "SELECT sum(y) over w AS s FROM a WINDOW w AS (missing ORDER BY x) ORDER BY x",
				ExpectedErr: sql.ErrUnknownWindowName,
			},
			{
				Query:       "SELECT sum(y) over (w1) FROM a WINDOW w2 as (order by z) order by x",
				ExpectedErr: sql.ErrUnknownWindowName,
			},
			// TODO parser needs to differentiate between window replacement and copying -- window frames can't be copied
			// {
			// 	Query:       "SELECT sum(y) over w FROM a WINDOW (w) as (partition by z order by x rows unbounded preceding) order by x",
			// 	ExpectedErr: sql.ErrInvalidWindowInheritance,
			// },
		},
	},
	{
		// A named window with only a PARTITION BY (no ORDER BY) gets a full-partition default frame
		// baked in when it's built on its own. If a second window inherits from it and adds an ORDER
		// BY -- either through another named window (w2 AS (w1 ORDER BY id)) or an inline override
		// (OVER (w1 ORDER BY id)) -- that stale full-partition frame must not survive the merge; the
		// running sum implied by the newly-added ORDER BY has to win.
		Name: "named windows, inherited partition with added order by",
		SetUpScript: []string{
			"CREATE TABLE b (id INTEGER PRIMARY KEY, grp INTEGER, amt INTEGER)",
			"INSERT INTO b VALUES (1,1,10), (2,1,20), (3,1,30), (4,2,5), (5,2,15)",
		},
		Assertions: []ScriptTestAssertion{
			{
				Query:           `SELECT sum(amt) over w2 FROM b WINDOW w1 as (partition by grp), w2 as (w1 order by id) order by id`,
				ExpectedColumns: sql.Schema{{Name: "sum(amt) over w2", Type: types.MustCreateColumnDecimalType(32, 0)}},
				Expected:        []sql.Row{{"10"}, {"30"}, {"60"}, {"5"}, {"20"}},
			},
			{
				Query:           `SELECT sum(amt) over (w1 order by id) FROM b WINDOW w1 as (partition by grp) order by id`,
				ExpectedColumns: sql.Schema{{Name: "sum(amt) over (w1 order by id)", Type: types.MustCreateColumnDecimalType(32, 0)}},
				Expected:        []sql.Row{{"10"}, {"30"}, {"60"}, {"5"}, {"20"}},
			},
		},
	},
	{
		Name: "distinct window partition and order shapes do not collide",
		SetUpScript: []string{
			"CREATE TABLE t (id INT PRIMARY KEY, a INT, ab INT, bc INT, c INT, v INT)",
			"INSERT INTO t VALUES (1,0,0,2,0,10), (2,0,1,1,1,20), (3,1,0,1,0,30), (4,1,1,2,1,40)",
		},
		Assertions: []ScriptTestAssertion{
			{
				Query: `SELECT id,
       SUM(v) OVER (
         PARTITION BY a
         ORDER BY bc, id
         ROWS BETWEEN UNBOUNDED PRECEDING AND CURRENT ROW
       ) AS w1,
       SUM(v) OVER (
         PARTITION BY ab
         ORDER BY c, id
         ROWS BETWEEN UNBOUNDED PRECEDING AND CURRENT ROW
       ) AS w2
FROM t
ORDER BY id`,
				ExpectedColumns: sql.Schema{{Name: "id", Type: types.Int32}, {Name: "w1", Type: types.MustCreateColumnDecimalType(32, 0)}, {Name: "w2", Type: types.MustCreateColumnDecimalType(32, 0)}},
				Expected: []sql.Row{
					{int32(1), "30", "10"},
					{int32(2), "20", "20"},
					{int32(3), "30", "40"},
					{int32(4), "70", "60"},
				},
			},
		},
	},
	{
		// https://github.com/dolthub/dolt/issues/11912
		Name: "any_value with window functions",
		SetUpScript: []string{
			"use mydb;",
			"create table members (id bigint primary key, team text);",
			"insert into members values (3,'red'), (4,'red'),(5,'orange'),(6,'orange'),(7,'orange'),(8,'purple');",
		},
		Assertions: []ScriptTestAssertion{
			{
				Query:           "select id, sum(any_value(id)) over (order by id) from members order by 1 limit 2",
				ExpectedColumns: sql.Schema{{Name: "id", Type: types.Int64}, {Name: "sum(any_value(id)) over (order by id)", Type: types.MustCreateColumnDecimalType(41, 0)}},
				Expected:        []sql.Row{{3, "3"}, {4, "7"}},
			},
			{
				Query:           "select id, any_value(sum(id) over (order by id)) from members order by 1 limit 2",
				ExpectedColumns: sql.Schema{{Name: "id", Type: types.Int64}, {Name: "any_value(sum(id) over (order by id))", Type: types.MustCreateColumnDecimalType(41, 0)}},
				Expected:        []sql.Row{{3, "3"}, {4, "7"}},
			},
			{
				Query:           "select any_value(sum(id) over ()) from members order by 1 limit 2",
				ExpectedColumns: sql.Schema{{Name: "any_value(sum(id) over ())", Type: types.MustCreateColumnDecimalType(41, 0)}},
				Expected:        []sql.Row{{"33"}, {"33"}},
			},
		},
	},
}
