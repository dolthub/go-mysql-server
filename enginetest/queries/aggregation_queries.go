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

	"github.com/dolthub/go-mysql-server/sql"
	"github.com/dolthub/go-mysql-server/sql/analyzer/analyzererrors"
	"github.com/dolthub/go-mysql-server/sql/types"
)

// AggregationScriptTests contains self-contained aggregation script tests.
var AggregationScriptTests = []ScriptTest{
	{
		// https://github.com/dolthub/dolt/issues/10630
		Name:    "SUM and AVG of exact numbers are DECIMAL",
		Dialect: "mysql",
		SetUpScript: []string{
			"CREATE TABLE sa (id INT PRIMARY KEY, g INT, i INT, b BIGINT, u BIGINT UNSIGNED, d DECIMAL(10,3), f DOUBLE)",
			"INSERT INTO sa VALUES (1,1,5,9007199254740993,18446744073709551615,1.125,1.5), (2,1,NULL,2,18446744073709551615,2.250,NULL), (3,2,-7,1,1,NULL,2.5), (4,2,9,4,2,-0.001,3)",
			"CREATE TABLE st AS SELECT SUM(i), AVG(i), SUM(b), AVG(b), SUM(u), AVG(u), SUM(d), AVG(d), SUM(f), AVG(f) FROM sa",
		},
		Assertions: []ScriptTestAssertion{
			{
				Query: "SHOW CREATE TABLE st",
				Expected: []sql.Row{
					{"st", "CREATE TABLE `st` (\n" +
						"  `SUM(i)` decimal(32,0),\n" +
						"  `AVG(i)` decimal(14,4),\n" +
						"  `SUM(b)` decimal(41,0),\n" +
						"  `AVG(b)` decimal(23,4),\n" +
						"  `SUM(u)` decimal(42,0),\n" +
						"  `AVG(u)` decimal(24,4),\n" +
						"  `SUM(d)` decimal(32,3),\n" +
						"  `AVG(d)` decimal(14,7),\n" +
						"  `SUM(f)` double,\n" +
						"  `AVG(f)` double\n" +
						") ENGINE=InnoDB DEFAULT CHARSET=utf8mb4 COLLATE=utf8mb4_0900_bin"},
				},
			},
			{
				Query:           "SELECT * FROM st",
				ExpectedColumns: sql.Schema{{Name: "SUM(i)", Type: types.MustCreateColumnDecimalType(32, 0)}, {Name: "AVG(i)", Type: types.MustCreateColumnDecimalType(14, 4)}, {Name: "SUM(b)", Type: types.MustCreateColumnDecimalType(41, 0)}, {Name: "AVG(b)", Type: types.MustCreateColumnDecimalType(23, 4)}, {Name: "SUM(u)", Type: types.MustCreateColumnDecimalType(42, 0)}, {Name: "AVG(u)", Type: types.MustCreateColumnDecimalType(24, 4)}, {Name: "SUM(d)", Type: types.MustCreateColumnDecimalType(32, 3)}, {Name: "AVG(d)", Type: types.MustCreateColumnDecimalType(14, 7)}, {Name: "SUM(f)", Type: types.Float64}, {Name: "AVG(f)", Type: types.Float64}},
				Expected: []sql.Row{
					{"7", "2.3333", "9007199254741000", "2251799813685250.0000", "36893488147419103233", "9223372036854775808.2500", "3.374", "1.1246667", float64(7), float64(7) / 3},
				},
			},
			{
				// Integers are added exactly, past the 2^53 limit of DOUBLE.
				Query:           "SELECT SUM(b), SUM(u), AVG(u) FROM sa",
				ExpectedColumns: sql.Schema{{Name: "SUM(b)", Type: types.MustCreateColumnDecimalType(41, 0)}, {Name: "SUM(u)", Type: types.MustCreateColumnDecimalType(42, 0)}, {Name: "AVG(u)", Type: types.MustCreateColumnDecimalType(24, 4)}},
				Expected:        []sql.Row{{"9007199254741000", "36893488147419103233", "9223372036854775808.2500"}},
			},
			{
				Query:           "SELECT g, SUM(i), AVG(i), SUM(d), AVG(d) FROM sa GROUP BY g ORDER BY g",
				ExpectedColumns: sql.Schema{{Name: "g", Type: types.Int32}, {Name: "SUM(i)", Type: types.MustCreateColumnDecimalType(32, 0)}, {Name: "AVG(i)", Type: types.MustCreateColumnDecimalType(14, 4)}, {Name: "SUM(d)", Type: types.MustCreateColumnDecimalType(32, 3)}, {Name: "AVG(d)", Type: types.MustCreateColumnDecimalType(14, 7)}},
				Expected: []sql.Row{
					{1, "5", "5.0000", "3.375", "1.6875000"},
					{2, "2", "1.0000", "-0.001", "-0.0010000"},
				},
			},
			{
				// As in MySQL, AVG keeps more digits than its type shows, so 7/3 is 2.333333333 here
				// and not 2.3333.
				Query:           "SELECT AVG(i) * 100, AVG(d) * 3 FROM sa",
				ExpectedColumns: sql.Schema{{Name: "AVG(i) * 100", Type: types.MustCreateColumnDecimalType(14, 4)}, {Name: "AVG(d) * 3", Type: types.MustCreateColumnDecimalType(14, 7)}},
				Expected:        []sql.Row{{"233.3333", "3.3740000"}},
			},
			{
				Query:           "SELECT SUM(i), AVG(d) FROM sa WHERE id > 10",
				ExpectedColumns: sql.Schema{{Name: "SUM(i)", Type: types.MustCreateColumnDecimalType(32, 0)}, {Name: "AVG(d)", Type: types.MustCreateColumnDecimalType(14, 7)}},
				Expected:        []sql.Row{{nil, nil}},
			},
			{
				Query:           "SELECT id, SUM(i) OVER w, AVG(i) OVER w, SUM(d) OVER w, AVG(d) OVER w FROM sa WINDOW w AS (ORDER BY id ROWS BETWEEN 1 PRECEDING AND 1 FOLLOWING) ORDER BY id",
				ExpectedColumns: sql.Schema{{Name: "id", Type: types.Int32}, {Name: "SUM(i) OVER w", Type: types.MustCreateColumnDecimalType(32, 0)}, {Name: "AVG(i) OVER w", Type: types.MustCreateColumnDecimalType(14, 4)}, {Name: "SUM(d) OVER w", Type: types.MustCreateColumnDecimalType(32, 3)}, {Name: "AVG(d) OVER w", Type: types.MustCreateColumnDecimalType(14, 7)}},
				Expected: []sql.Row{
					{1, "5", "5.0000", "3.375", "1.6875000"},
					{2, "-2", "-1.0000", "3.375", "1.6875000"},
					{3, "2", "1.0000", "2.249", "1.1245000"},
					{4, "2", "1.0000", "-0.001", "-0.0010000"},
				},
			},
			{
				// MySQL has no negative zero.
				Query:           "SELECT 0 * -SUM(63), -SUM(0), 0 * -1.5",
				ExpectedColumns: sql.Schema{{Name: "0 * -SUM(63)", Type: types.MustCreateColumnDecimalType(25, 0)}, {Name: "-SUM(0)", Type: types.MustCreateColumnDecimalType(23, 0)}, {Name: "0 * -1.5", Type: types.MustCreateDecimalType(2, 1)}},
				Expected:        []sql.Row{{"0", "0", "0.0"}},
			},
			{
				// Decimal arithmetic has MySQL's result digits, so that every result fits its type.
				Query:    "CREATE TABLE ar SELECT d + d AS a, d - i AS s, d * d AS m, b * d AS bm FROM sa WHERE id = 1",
				Expected: []sql.Row{{types.NewOkResult(1)}},
			},
			{
				Query: "SHOW CREATE TABLE ar",
				Expected: []sql.Row{
					{"ar", "CREATE TABLE `ar` (\n" +
						"  `a` decimal(11,3),\n" +
						"  `s` decimal(14,3),\n" +
						"  `m` decimal(20,6),\n" +
						"  `bm` decimal(29,3)\n" +
						") ENGINE=InnoDB DEFAULT CHARSET=utf8mb4 COLLATE=utf8mb4_0900_bin"},
				},
			},
			{
				Query:    "SELECT * FROM ar",
				Expected: []sql.Row{{"2.250", "-3.875", "1.265625", "10133099161583617.125"}},
			},
			{
				Query:           "SELECT SUM(i) * 16, COALESCE(16 * AVG(-93), 36) FROM sa WHERE id = 1",
				ExpectedColumns: sql.Schema{{Name: "SUM(i) * 16", Type: types.MustCreateColumnDecimalType(35, 0)}, {Name: "COALESCE(16 * AVG(-93), 36)", Type: types.MustCreateColumnDecimalType(10, 4)}},
				Expected:        []sql.Row{{"80", "-1488.0000"}},
			},
			{
				Query:           "SELECT COALESCE(85 * AVG(39), 1000000), COALESCE(NULL, 1000000, AVG(39))",
				ExpectedColumns: sql.Schema{{Name: "COALESCE(85 * AVG(39), 1000000)", Type: types.MustCreateColumnDecimalType(15, 4)}, {Name: "COALESCE(NULL, 1000000, AVG(39))", Type: types.MustCreateColumnDecimalType(15, 4)}},
				Expected:        []sql.Row{{"3315.0000", "1000000.0000"}},
			},
		},
	},
	{
		// https://github.com/dolthub/dolt/issues/9987
		Name: "GROUP BY nil pointer dereference in Dispose when Next() never called",
		SetUpScript: []string{
			"CREATE TABLE test_table (id INT PRIMARY KEY, value INT, category VARCHAR(50))",
			"INSERT INTO test_table VALUES (1, 100, 'A'), (2, 200, 'B'), (3, 300, 'A')",
		},
		Assertions: []ScriptTestAssertion{
			{
				// LIMIT 0 causes the iterator to close without ever calling Next() on groupByIter
				// This leaves all buffer elements as nil causing panic in Dispose(), or empty depending data struct
				Query:    "SELECT category, SUM(value) FROM test_table GROUP BY category LIMIT 0",
				Expected: []sql.Row{},
			},
			{
				Query:    "SELECT category, COUNT(*) FROM test_table GROUP BY category LIMIT 0",
				Expected: []sql.Row{},
			},
			{
				Query:    "SELECT SUM(value) FROM test_table LIMIT 0",
				Expected: []sql.Row{},
			},
		},
	},
	{
		Name: "count nullable columns in a keyless table",
		SetUpScript: []string{
			"CREATE TABLE keyless_count (p BIGINT, q BIGINT, r BIGINT)",
			"INSERT INTO keyless_count VALUES (1, NULL, NULL), (2, 20, NULL), (2, 20, NULL), (3, 30, 300), (NULL, NULL, NULL)",
		},
		Assertions: []ScriptTestAssertion{
			{
				Query:    "SELECT COUNT(*) FROM keyless_count",
				Expected: []sql.Row{{5}},
			},
			{
				Query:    "SELECT COUNT(p) FROM keyless_count",
				Expected: []sql.Row{{4}},
			},
			{
				Query:    "SELECT COUNT(q) FROM keyless_count",
				Expected: []sql.Row{{3}},
			},
			{
				Query:    "SELECT COUNT(r) FROM keyless_count",
				Expected: []sql.Row{{1}},
			},
		},
	},
	{
		Name: "sqllogictest evidence/slt_lang_aggfunc.test",
		SetUpScript: []string{
			"CREATE TABLE t1( x INTEGER, y VARCHAR(8) )",
			"INSERT INTO t1 VALUES(1,'true')",
			"INSERT INTO t1 VALUES(0,'false')",
			"INSERT INTO t1 VALUES(NULL,'NULL')",
		},
		Query: "SELECT count(DISTINCT x) FROM t1",
		Expected: []sql.Row{
			{2},
		},
	},
	{
		Name:    "Group Concat Queries",
		Dialect: "mysql",
		SetUpScript: []string{
			"CREATE TABLE x (pk int)",
			"INSERT INTO x VALUES (1),(2),(3),(4),(NULL)",

			"create table t (o_id int, attribute longtext, value longtext)",
			"INSERT INTO t VALUES (2, 'color', 'red'), (2, 'fabric', 'silk')",
			"INSERT INTO t VALUES (3, 'color', 'green'), (3, 'shape', 'square')",

			"create table nulls(pk int)",
			"INSERT INTO nulls VALUES (NULL)",

			"CREATE TABLE group_concat_students (id INT PRIMARY KEY, first_name VARCHAR(20), last_name VARCHAR(20))",
			"INSERT INTO group_concat_students VALUES (1, 'Alice', 'Smith'), (2, 'Bob', 'Jones'), (3, 'Alice', 'Brown'), (4, 'Eve', NULL), (5, '', 'White')",
		},
		Assertions: []ScriptTestAssertion{
			{
				Query:    "SELECT GROUP_CONCAT(first_name, ' ', last_name ORDER BY id SEPARATOR '; ') FROM group_concat_students",
				Expected: []sql.Row{{"Alice Smith; Bob Jones; Alice Brown;  White"}},
			},
			{
				Query:    "SELECT GROUP_CONCAT(DISTINCT first_name, ' ', last_name ORDER BY id SEPARATOR '; ') FROM group_concat_students",
				Expected: []sql.Row{{"Alice Smith; Bob Jones; Alice Brown;  White"}},
			},
			{
				Query: `SELECT FIRST_VALUE(x) OVER () FROM (
					SELECT GROUP_CONCAT(v ORDER BY id SEPARATOR '|') AS x
					FROM (SELECT 1 AS id, '' AS v UNION ALL SELECT 2, 'a' UNION ALL SELECT 3, '') t
				) q`,
				Expected: []sql.Row{{"|a|"}},
			},
			{
				Query:    `SELECT group_concat(pk ORDER BY pk) FROM x;`,
				Expected: []sql.Row{{"1,2,3,4"}},
			},
			{
				Query:    `SELECT group_concat(DISTINCT pk ORDER BY pk) FROM x;`,
				Expected: []sql.Row{{"1,2,3,4"}},
			},
			{
				Query:    `SELECT group_concat(DISTINCT pk ORDER BY pk SEPARATOR '-') FROM x;`,
				Expected: []sql.Row{{"1-2-3-4"}},
			},
			{
				Query:    "SELECT group_concat(`attribute` ORDER BY `attribute`) FROM t group by o_id order by o_id asc",
				Expected: []sql.Row{{"color,fabric"}, {"color,shape"}},
			},
			{
				Query:    "SELECT group_concat(DISTINCT `attribute` ORDER BY value DESC SEPARATOR ';') FROM t group by o_id order by o_id asc",
				Expected: []sql.Row{{"fabric;color"}, {"shape;color"}},
			},
			{
				Query:    "SELECT group_concat(DISTINCT `attribute` ORDER BY `attribute`) FROM t",
				Expected: []sql.Row{{"color,fabric,shape"}},
			},
			{
				Query:    "SELECT group_concat(`attribute` ORDER BY `attribute`) FROM t",
				Expected: []sql.Row{{"color,color,fabric,shape"}},
			},
			{
				Query:    `SELECT group_concat((SELECT 2)) FROM x;`,
				Expected: []sql.Row{{"2,2,2,2,2"}},
			},
			{
				Query:    `SELECT group_concat(DISTINCT (SELECT 2)) FROM x;`,
				Expected: []sql.Row{{"2"}},
			},
			{
				Query:    "SELECT group_concat(DISTINCT `attribute` ORDER BY `attribute` ASC) FROM t",
				Expected: []sql.Row{{"color,fabric,shape"}},
			},
			{
				Query:    "SELECT group_concat(DISTINCT `attribute` ORDER BY `attribute` DESC) FROM t",
				Expected: []sql.Row{{"shape,fabric,color"}},
			},
			{
				Query:    `SELECT group_concat(pk) FROM nulls`,
				Expected: []sql.Row{{nil}},
			},
			{
				Query:       `SELECT group_concat((SELECT * FROM t LIMIT 1)) from t`,
				ExpectedErr: sql.ErrInvalidOperandColumns,
			},
			{
				Query:       `SELECT group_concat((SELECT * FROM x)) from t`,
				ExpectedErr: sql.ErrExpectedSingleRow,
			},
			{
				Query:    "SELECT group_concat(`attribute` order by attribute) FROM t where o_id=2 order by attribute",
				Expected: []sql.Row{{"color,fabric"}},
			},
			{
				Query:    "SELECT group_concat(`attribute` order by attribute desc) FROM t where o_id=2 order by attribute",
				Expected: []sql.Row{{"fabric,color"}},
			},
			{
				Query:    "SELECT group_concat(DISTINCT `attribute` ORDER BY value DESC SEPARATOR ';') FROM t group by o_id order by o_id asc",
				Expected: []sql.Row{{"fabric;color"}, {"shape;color"}},
			},
			{
				Query:    "SELECT group_concat(o_id order by o_id) FROM t WHERE `attribute`='color' order by o_id",
				Expected: []sql.Row{{"2,3"}},
			},
			{
				Query:    "SELECT group_concat(attribute order by attribute separator '') FROM t WHERE o_id=2 ORDER BY attribute",
				Expected: []sql.Row{{"colorfabric"}},
			},
		},
	},
	{
		Name:    "Group Concat with Subquery in ORDER BY",
		Dialect: "mysql",
		SetUpScript: []string{
			"CREATE TABLE test_data (id INT PRIMARY KEY, name VARCHAR(50), age INT, category VARCHAR(10))",
			`INSERT INTO test_data VALUES  
(1, 'Alice', 25, 'A'),
(2, 'Bob', 30, 'B'), 
(3, 'Charlie', 22, 'A'), 
(4, 'Diana', 28, 'C'), 
(5, 'Eve', 35, 'B'), 
(6, 'Frank', 26, 'A')`,
		},
		Assertions: []ScriptTestAssertion{
			{
				Query:    "SELECT category, group_concat(name ORDER BY (SELECT COUNT(*) FROM test_data t2 WHERE t2.category = test_data.category AND t2.age < test_data.age)) FROM test_data GROUP BY category ORDER BY category",
				Expected: []sql.Row{{"A", "Charlie,Alice,Frank"}, {"B", "Bob,Eve"}, {"C", "Diana"}},
			},
			{
				Query:    "SELECT group_concat(name ORDER BY (SELECT AVG(age) FROM test_data t2 WHERE t2.category = test_data.category), id) FROM test_data;",
				Expected: []sql.Row{{"Alice,Charlie,Frank,Diana,Bob,Eve"}},
			},
			{
				Query:    "SELECT category, group_concat(name ORDER BY (SELECT MAX(age) FROM test_data t2 WHERE t2.id <= test_data.id)) FROM test_data GROUP BY category ORDER BY category",
				Expected: []sql.Row{{"A", "Alice,Charlie,Frank"}, {"B", "Bob,Eve"}, {"C", "Diana"}},
			},
		},
	},
	{
		Name:    "Group Concat with Subquery in ORDER BY - Additional Edge Cases",
		Dialect: "mysql",
		SetUpScript: []string{
			"CREATE TABLE products (id INT PRIMARY KEY, name VARCHAR(50), price DECIMAL(10,2), category_id INT, supplier_id INT)",
			"CREATE TABLE categories (id INT PRIMARY KEY, name VARCHAR(50), priority INT)",
			"CREATE TABLE suppliers (id INT PRIMARY KEY, name VARCHAR(50), rating INT)",
			"INSERT INTO products VALUES (1, 'Laptop', 999.99, 1, 1), (2, 'Mouse', 25.50, 1, 2), (3, 'Keyboard', 75.00, 1, 1)",
			"INSERT INTO products VALUES (4, 'Chair', 150.00, 2, 3), (5, 'Desk', 300.00, 2, 3), (6, 'Monitor', 250.00, 1, 2)",
			"INSERT INTO categories VALUES (1, 'Electronics', 1), (2, 'Furniture', 2)",
			"INSERT INTO suppliers VALUES (1, 'TechCorp', 5), (2, 'GadgetInc', 4), (3, 'OfficeSupply', 3)",
		},
		Assertions: []ScriptTestAssertion{
			{
				Query:    "SELECT category_id, GROUP_CONCAT(name ORDER BY (SELECT rating FROM suppliers WHERE suppliers.id = products.supplier_id) DESC, id ASC) FROM products GROUP BY category_id ORDER BY category_id",
				Expected: []sql.Row{{1, "Laptop,Keyboard,Mouse,Monitor"}, {2, "Chair,Desk"}},
			},
			{
				Query:    "SELECT GROUP_CONCAT(name ORDER BY (SELECT COUNT(*) FROM products p2 WHERE p2.price < products.price), id) FROM products",
				Expected: []sql.Row{{"Mouse,Keyboard,Chair,Monitor,Desk,Laptop"}},
			},
			{
				Query:    "SELECT category_id, GROUP_CONCAT(DISTINCT supplier_id ORDER BY (SELECT rating FROM suppliers WHERE suppliers.id = products.supplier_id)) FROM products GROUP BY category_id",
				Expected: []sql.Row{{1, "2,1"}, {2, "3"}},
			},
			{
				Query:    "SELECT GROUP_CONCAT(name ORDER BY (SELECT priority FROM categories WHERE categories.id = products.category_id), price) FROM products",
				Expected: []sql.Row{{"Mouse,Keyboard,Monitor,Laptop,Chair,Desk"}},
			},
			{
				Query:    "SELECT category_id, GROUP_CONCAT(name ORDER BY (SELECT AVG(price) FROM products p2 WHERE p2.category_id = products.category_id) DESC, name) FROM products GROUP BY category_id ORDER BY category_id",
				Expected: []sql.Row{{1, "Keyboard,Laptop,Monitor,Mouse"}, {2, "Chair,Desk"}},
			},
		},
	},
	{
		Name:    "Group Concat Subquery ORDER BY Error Cases",
		Dialect: "mysql",
		SetUpScript: []string{
			"CREATE TABLE test_table (id INT PRIMARY KEY, name VARCHAR(50), value INT)",
			"INSERT INTO test_table VALUES (1, 'A', 10), (2, 'B', 20), (3, 'C', 30)",
		},
		Assertions: []ScriptTestAssertion{
			{
				Query:       "SELECT GROUP_CONCAT(name ORDER BY (SELECT name, value FROM test_table t2 WHERE t2.id = test_table.id)) FROM test_table",
				ExpectedErr: sql.ErrInvalidOperandColumns,
			},
			{
				Query:       "SELECT GROUP_CONCAT(name ORDER BY (SELECT value FROM test_table)) FROM test_table",
				ExpectedErr: sql.ErrExpectedSingleRow,
			},
		},
	},
	{
		Name:    "Group Concat Subquery ORDER BY Additional Edge Cases",
		Dialect: "mysql",
		SetUpScript: []string{
			"CREATE TABLE complex_test (id INT PRIMARY KEY, name VARCHAR(50), value INT, category VARCHAR(10), created_at DATE)",
			"INSERT INTO complex_test VALUES (1, 'Alpha', 100, 'X', '2023-01-01')",
			"INSERT INTO complex_test VALUES (2, 'Beta', 50, 'Y', '2023-01-15')",
			"INSERT INTO complex_test VALUES (3, 'Gamma', 75, 'X', '2023-02-01')",
			"INSERT INTO complex_test VALUES (4, 'Delta', 25, 'Z', '2023-02-15')",
			"INSERT INTO complex_test VALUES (5, 'Epsilon', 90, 'Y', '2023-03-01')",
		},
		Assertions: []ScriptTestAssertion{
			{
				// Test with subquery returning NULL values
				Query: "SELECT category, GROUP_CONCAT(name ORDER BY (SELECT CASE WHEN complex_test.value > 80 THEN NULL ELSE complex_test.value END), name) FROM complex_test GROUP BY category ORDER BY category",
				Expected: []sql.Row{
					{"X", "Alpha,Gamma"},
					{"Y", "Epsilon,Beta"},
					{"Z", "Delta"},
				},
			},
			{
				// Test with correlated subquery using multiple tables
				Query:    "SELECT GROUP_CONCAT(name ORDER BY (SELECT COUNT(*) FROM complex_test c2 WHERE c2.category = complex_test.category AND c2.value > complex_test.value), name) FROM complex_test",
				Expected: []sql.Row{{"Alpha,Delta,Epsilon,Beta,Gamma"}},
			},
			{
				// Test with subquery using multiple columns errors
				Query:       "SELECT category, GROUP_CONCAT(name ORDER BY (SELECT value, name FROM complex_test c2 WHERE c2.id <= complex_test.id) DESC) FROM complex_test GROUP BY category ORDER BY category",
				ExpectedErr: sql.ErrInvalidOperandColumns,
			},
			{
				// Test with subquery using aggregate functions with HAVING
				Query: "SELECT category, GROUP_CONCAT(name ORDER BY (SELECT AVG(value) FROM complex_test c2 WHERE c2.id <= complex_test.id HAVING AVG(value) > 50) DESC) FROM complex_test GROUP BY category ORDER BY category",
				Expected: []sql.Row{
					{"X", "Alpha,Gamma"},
					{"Y", "Beta,Epsilon"},
					{"Z", "Delta"},
				},
			},
			{
				// Test with DISTINCT and complex subquery
				Query:    "SELECT GROUP_CONCAT(DISTINCT category ORDER BY (SELECT SUM(value) FROM complex_test c2 WHERE c2.category = complex_test.category) DESC SEPARATOR '|') FROM complex_test",
				Expected: []sql.Row{{"X|Y|Z"}},
			},
			{
				// Test with nested subqueries
				Query:    "SELECT GROUP_CONCAT(name ORDER BY (SELECT SUM(value) FROM complex_test c2 WHERE c2.value != (SELECT MIN(value) FROM complex_test c3 where c3.id = complex_test.id))) FROM complex_test;",
				Expected: []sql.Row{{"Alpha,Epsilon,Gamma,Beta,Delta"}},
			},
		},
	},
	{
		Name:    "Group Concat Subquery ORDER BY Performance and Boundary Cases",
		Dialect: "mysql",
		SetUpScript: []string{
			"CREATE TABLE perf_test (id INT PRIMARY KEY, data VARCHAR(10), weight DECIMAL(5,2))",
			"INSERT INTO perf_test VALUES (1, 'A', 1.5), (2, 'B', 2.5), (3, 'C', 0.5), (4, 'D', 3.5), (5, 'E', 2.0)",
		},
		Assertions: []ScriptTestAssertion{
			{
				// Test with subquery returning same value for multiple rows (stability)
				Query:    "SELECT GROUP_CONCAT(data ORDER BY (SELECT 42), id) FROM perf_test",
				Expected: []sql.Row{{"A,B,C,D,E"}},
			},
			{
				// Test with subquery using LIMIT
				Query:    "SELECT GROUP_CONCAT(data ORDER BY (SELECT weight FROM perf_test p2 WHERE p2.id = perf_test.id LIMIT 1)) FROM perf_test",
				Expected: []sql.Row{{"C,A,E,B,D"}},
			},
			{
				// Test with very small decimal differences in ORDER BY subquery
				Query:    "SELECT GROUP_CONCAT(data ORDER BY (SELECT weight + 0.001 * perf_test.id FROM perf_test p2 WHERE p2.id = perf_test.id)) FROM perf_test",
				Expected: []sql.Row{{"C,A,E,B,D"}},
			},
		},
	},
	{
		Name: "Run through some complex queries with DISTINCT and aggregates",
		SetUpScript: []string{
			"CREATE TABLE tab1(col0 INTEGER, col1 INTEGER, col2 INTEGER)",
			"CREATE TABLE tab2(col0 INTEGER, col1 INTEGER, col2 INTEGER)",
			"INSERT INTO tab1 VALUES(51,14,96)",
			"INSERT INTO tab1 VALUES(85,5,59)",
			"INSERT INTO tab1 VALUES(91,47,68)",
			"INSERT INTO tab2 VALUES(64,77,40)",
			"INSERT INTO tab2 VALUES(75,67,58)",
			"INSERT INTO tab2 VALUES(46,51,23)",
			"CREATE TABLE mytable (pk int, v1 int)",
			"INSERT INTO mytable VALUES(1,1)",
			"INSERT INTO mytable VALUES(1,1)",
			"INSERT INTO mytable VALUES(2,2)",
			"INSERT INTO mytable VALUES(1,2)",
		},
		Assertions: []ScriptTestAssertion{
			{
				Query:           "SELECT - SUM( DISTINCT - - 71 ) AS col2 FROM tab2 cor0",
				ExpectedColumns: sql.Schema{{Name: "col2", Type: types.MustCreateColumnDecimalType(25, 0)}},
				Expected:        []sql.Row{{"-71"}},
			},
			{
				Query:           "SELECT - SUM ( DISTINCT - - 71 ) AS col2 FROM tab2 cor0",
				ExpectedColumns: sql.Schema{{Name: "col2", Type: types.MustCreateColumnDecimalType(25, 0)}},
				Expected:        []sql.Row{{"-71"}},
			},
			{
				Query:    "SELECT + MAX( DISTINCT ( - col0 ) ) FROM tab1 AS cor0",
				Expected: []sql.Row{{-51}},
			},
			{
				Query:           "SELECT SUM( DISTINCT + col1 ) * - 22 - - ( - COUNT( * ) ) col0 FROM tab1 AS cor0",
				ExpectedColumns: sql.Schema{{Name: "col0", Type: types.MustCreateColumnDecimalType(32, 0)}},
				Expected:        []sql.Row{{"-1455"}},
			},
			{
				Query:    "SELECT MIN (DISTINCT col1) from tab1 GROUP BY col0 ORDER BY col0",
				Expected: []sql.Row{{14}, {5}, {47}},
			},
			{
				Query:           "SELECT SUM (DISTINCT col1) from tab1 GROUP BY col0 ORDER BY col0",
				ExpectedColumns: sql.Schema{{Name: "SUM (DISTINCT col1)", Type: types.MustCreateColumnDecimalType(32, 0)}},
				Expected:        []sql.Row{{"14"}, {"5"}, {"47"}},
			},
			{
				Query:           "SELECT pk, SUM(DISTINCT v1), MAX(v1) FROM mytable GROUP BY pk ORDER BY pk",
				ExpectedColumns: sql.Schema{{Name: "pk", Type: types.Int32}, {Name: "SUM(DISTINCT v1)", Type: types.MustCreateColumnDecimalType(32, 0)}, {Name: "MAX(v1)", Type: types.Int32}},
				Expected:        []sql.Row{{int64(1), "3", int64(2)}, {int64(2), "2", int64(2)}},
			},
			{
				Query:    "SELECT pk, MIN(DISTINCT v1), MAX(DISTINCT v1) FROM mytable GROUP BY pk ORDER BY pk",
				Expected: []sql.Row{{int64(1), int64(1), int64(2)}, {int64(2), int64(2), int64(2)}},
			},
			{
				Query:           "SELECT SUM(DISTINCT pk * v1) from mytable",
				ExpectedColumns: sql.Schema{{Name: "SUM(DISTINCT pk * v1)", Type: types.MustCreateColumnDecimalType(41, 0)}},
				Expected:        []sql.Row{{"7"}},
			},
			{
				Query:    "SELECT SUM(DISTINCT POWER(v1, 2)) FROM mytable",
				Expected: []sql.Row{{float64(5)}},
			},
			{
				Query:    "SELECT + + 97 FROM tab1 GROUP BY tab1.col1",
				Expected: []sql.Row{{97}, {97}, {97}},
			},
			{
				Query:    "SELECT rand(10) FROM tab1 GROUP BY tab1.col1",
				Expected: []sql.Row{{0.5660920659323543}, {0.5660920659323543}, {0.5660920659323543}},
			},
			{
				Query:    "SELECT ALL - cor0.col0 * + cor0.col0 AS col2 FROM tab1 AS cor0 GROUP BY cor0.col0",
				Expected: []sql.Row{{-2601}, {-7225}, {-8281}},
			},
			{
				Query:    "SELECT cor0.col0 * cor0.col0 + cor0.col0 AS col2 FROM tab1 AS cor0 GROUP BY cor0.col0 order by 1",
				Expected: []sql.Row{{2652}, {7310}, {8372}},
			},
			{
				Query:    "SELECT - floor(cor0.col0) * ceil(cor0.col0) AS col2 FROM tab1 AS cor0 GROUP BY cor0.col0",
				Expected: []sql.Row{{-2601}, {-7225}, {-8281}},
			},
			{
				Query:    "SELECT col0 FROM tab1 AS cor0 GROUP BY cor0.col0",
				Expected: []sql.Row{{51}, {85}, {91}},
			},
			{
				Query:    "SELECT - cor0.col0 FROM tab1 AS cor0 GROUP BY cor0.col0",
				Expected: []sql.Row{{-51}, {-85}, {-91}},
			},
			{
				Query:    "SELECT col0 BETWEEN 2 and 4 from tab1 group by col0",
				Expected: []sql.Row{{false}, {false}, {false}},
			},
			{
				Query:       "SELECT col0, col1 FROM tab1 GROUP by col0;",
				ExpectedErr: analyzererrors.ErrValidationGroupBy,
			},
			{
				Query:       "SELECT col0, floor(col1) FROM tab1 GROUP by col0;",
				ExpectedErr: analyzererrors.ErrValidationGroupBy,
			},
			{
				Query:       "SELECT floor(cor0.col1) * ceil(cor0.col0) AS col2 FROM tab1 AS cor0 GROUP BY cor0.col0",
				ExpectedErr: analyzererrors.ErrValidationGroupBy,
			},
		},
	},
	{
		Name: "sum() and avg() on DECIMAL type column returns the DECIMAL type result",
		SetUpScript: []string{
			"create table decimal_table (id int, val decimal(18,16));",
			"insert into decimal_table values (1,-2.5633000000000384);",
			"insert into decimal_table values (2,2.5633000000000370);",
			"insert into decimal_table values (3,0.0000000000000004);",
		},
		Assertions: []ScriptTestAssertion{
			{
				Query:    "SELECT val FROM decimal_table;",
				Expected: []sql.Row{{"-2.5633000000000384"}, {"2.5633000000000370"}, {"0.0000000000000004"}},
			},
			{
				Query:    "SELECT sum(val) FROM decimal_table;",
				Expected: []sql.Row{{"-0.0000000000000010"}},
			},
			{
				Query:    "SELECT avg(val) FROM decimal_table;",
				Expected: []sql.Row{{"-0.00000000000000033333"}},
			},
		},
	},
	{
		Name: "sum() and avg() on non-DECIMAL type column returns the DOUBLE type result",
		SetUpScript: []string{
			"create table float_table (id int primary key, val1 double, val2 float);",
			"insert into float_table values (1,-2.5633000000000384, 2.3);",
			"insert into float_table values (2,2.5633000000000370, 2.4);",
			"insert into float_table values (3,0.0000000000000004, 5.3);",
		},
		Assertions: []ScriptTestAssertion{
			{
				Query:           "SELECT sum(id), sum(val1), sum(val2) FROM float_table ORDER BY id;",
				ExpectedColumns: sql.Schema{{Name: "sum(id)", Type: types.MustCreateColumnDecimalType(32, 0)}, {Name: "sum(val1)", Type: types.Float64}, {Name: "sum(val2)", Type: types.Float64}},
				Expected:        []sql.Row{{"6", -9.322676295501879e-16, 10.000000238418579}},
			},
			{
				Query:           "SELECT sum(id), sum(val1), sum(val2) FROM float_table ORDER BY id;",
				ExpectedColumns: sql.Schema{{Name: "sum(id)", Type: types.MustCreateColumnDecimalType(32, 0)}, {Name: "sum(val1)", Type: types.Float64}, {Name: "sum(val2)", Type: types.Float64}},
				Expected:        []sql.Row{{"6", -9.322676295501879e-16, 10.000000238418579}},
			},
			{
				Query:           "SELECT avg(id), avg(val1), avg(val2) FROM float_table ORDER BY id;",
				ExpectedColumns: sql.Schema{{Name: "avg(id)", Type: types.MustCreateColumnDecimalType(14, 4)}, {Name: "avg(val1)", Type: types.Float64}, {Name: "avg(val2)", Type: types.Float64}},
				Expected:        []sql.Row{{"2.0000", -3.107558765167293e-16, 3.333333412806193}},
			},
		},
	},
	{
		Name: "scalar subquery aggregate is scoped independently of outer aggregate",
		SetUpScript: []string{
			"CREATE TABLE subquery_aggregate_scope (id INT PRIMARY KEY, d DATETIME, tag VARCHAR(10));",
			"INSERT INTO subquery_aggregate_scope VALUES (1, '2020-01-01 00:00:00', 'keep'), (2, '2021-01-01 00:00:00', 'skip'), (3, '2030-01-01 00:00:00', 'skip');",
		},
		Assertions: []ScriptTestAssertion{
			{
				Query:    "SELECT MAX(d), (SELECT MAX(d) FROM subquery_aggregate_scope WHERE tag = 'keep') FROM subquery_aggregate_scope;",
				Expected: []sql.Row{{time.Date(2030, 1, 1, 0, 0, 0, 0, time.UTC), time.Date(2020, 1, 1, 0, 0, 0, 0, time.UTC)}},
			},
			{
				Query:           "SELECT SUM(id), (SELECT SUM(id) FROM subquery_aggregate_scope WHERE tag = 'keep') FROM subquery_aggregate_scope;",
				ExpectedColumns: sql.Schema{{Name: "SUM(id)", Type: types.MustCreateColumnDecimalType(32, 0)}, {Name: "(SELECT SUM(id) FROM subquery_aggregate_scope WHERE tag = 'keep')", Type: types.MustCreateColumnDecimalType(32, 0)}},
				Expected:        []sql.Row{{"6", "1"}},
			},
			{
				Query:    "SELECT COUNT(id), (SELECT COUNT(id) FROM subquery_aggregate_scope WHERE tag = 'keep') FROM subquery_aggregate_scope;",
				Expected: []sql.Row{{int64(3), int64(1)}},
			},
			{
				Query:           "SELECT AVG(id), (SELECT AVG(id) FROM subquery_aggregate_scope WHERE tag = 'keep') FROM subquery_aggregate_scope;",
				ExpectedColumns: sql.Schema{{Name: "AVG(id)", Type: types.MustCreateColumnDecimalType(14, 4)}, {Name: "(SELECT AVG(id) FROM subquery_aggregate_scope WHERE tag = 'keep')", Type: types.MustCreateColumnDecimalType(14, 4)}},
				Expected:        []sql.Row{{"2.0000", "1.0000"}},
			},
			{
				Query:    "SELECT MAX(id), (SELECT MAX(id) FROM subquery_aggregate_scope WHERE tag = 'keep') FROM subquery_aggregate_scope;",
				Expected: []sql.Row{{3, 1}},
			},
			{
				Query:    "SELECT MIN(id), (SELECT MIN(id) FROM subquery_aggregate_scope WHERE tag = 'skip') FROM subquery_aggregate_scope;",
				Expected: []sql.Row{{1, 2}},
			},
			{
				Query:    "SELECT MIN(d), (SELECT MIN(d) FROM subquery_aggregate_scope WHERE tag = 'skip') FROM subquery_aggregate_scope;",
				Expected: []sql.Row{{time.Date(2020, 1, 1, 0, 0, 0, 0, time.UTC), time.Date(2021, 1, 1, 0, 0, 0, 0, time.UTC)}},
			},
			{
				Query:    "SELECT MIN(d) AS min_d, (SELECT MIN(d) AS min_d FROM subquery_aggregate_scope WHERE tag = 'skip') FROM subquery_aggregate_scope;",
				Expected: []sql.Row{{time.Date(2020, 1, 1, 0, 0, 0, 0, time.UTC), time.Date(2021, 1, 1, 0, 0, 0, 0, time.UTC)}},
			},
		},
	},
	{
		Name: "correlated subquery references outer aggregate",
		SetUpScript: []string{
			"CREATE TABLE correlated_aggregate_scope (id INT PRIMARY KEY, grp INT, val INT);",
			"INSERT INTO correlated_aggregate_scope VALUES (1, 1, 1), (2, 1, 2), (3, 2, 1);",
			"CREATE TABLE correlated_aggregate_probe (probe INT);",
			"INSERT INTO correlated_aggregate_probe VALUES (1);",
			"CREATE TABLE correlated_aggregate_pair (grp INT, val INT);",
			"INSERT INTO correlated_aggregate_pair VALUES (1, 1);",
			"CREATE TABLE concat_scope (grp INT, val TEXT);",
			"INSERT INTO concat_scope VALUES (1, 'a'), (1, 'b'), (2, 'c');",
			"CREATE TABLE concat_probe (id INT);",
			"INSERT INTO concat_probe VALUES (1);",
		},
		Assertions: []ScriptTestAssertion{
			{
				// The primary key determines val, so HAVING may use it without grouping by val.
				Query:    "SELECT id, val FROM correlated_aggregate_scope GROUP BY id HAVING val > 1 ORDER BY id;",
				Expected: []sql.Row{{2, 2}},
			},
			{
				Dialect:  "mysql",
				Query:    "SELECT grp, (SELECT GROUP_CONCAT(a.val ORDER BY a.val SEPARATOR '|') FROM concat_probe p) FROM concat_scope a GROUP BY grp HAVING (SELECT GROUP_CONCAT(a.val ORDER BY a.val SEPARATOR '|') FROM concat_probe p) IS NOT NULL ORDER BY grp;",
				Expected: []sql.Row{{1, "a|b"}, {2, "c"}},
			},
			{
				Query:       "SELECT grp, (SELECT a.val FROM concat_probe p LIMIT 1) FROM concat_scope a GROUP BY grp ORDER BY grp;",
				ExpectedErr: analyzererrors.ErrValidationGroupBy,
			},
			{
				// A direct use of a.val remains invalid even when the same subquery aggregates a.val.
				Dialect:     "mysql",
				Query:       "SELECT grp, (SELECT GROUP_CONCAT(a.val ORDER BY a.val) FROM concat_probe p WHERE p.id = LENGTH(a.val)) FROM concat_scope a GROUP BY grp ORDER BY grp;",
				ExpectedErr: analyzererrors.ErrValidationGroupBy,
			},
			{
				Dialect:  "mysql",
				Query:    "SELECT grp FROM concat_scope a GROUP BY grp HAVING (SELECT GROUP_CONCAT(a.val) FROM concat_probe p) = 'c' ORDER BY grp;",
				Expected: []sql.Row{{2}},
			},
			{
				Dialect:  "mysql",
				Query:    "SELECT grp FROM concat_scope a GROUP BY grp HAVING (SELECT GROUP_CONCAT(a.val ORDER BY a.val) FROM concat_probe p) = 'c' ORDER BY grp;",
				Expected: []sql.Row{{2}},
			},
			{
				Dialect:  "mysql",
				Query:    "SELECT grp FROM concat_scope a GROUP BY grp HAVING (SELECT GROUP_CONCAT(a.val ORDER BY a.val) FROM concat_scope a) = 'a,b,c' ORDER BY grp;",
				Expected: []sql.Row{{1}, {2}},
			},
			{
				Query:           "SELECT grp, SUM(DISTINCT val) FROM correlated_aggregate_scope a GROUP BY grp HAVING EXISTS (SELECT 1 FROM correlated_aggregate_scope b WHERE SUM(DISTINCT a.val) = b.val) ORDER BY grp;",
				ExpectedColumns: sql.Schema{{Name: "grp", Type: types.Int32}, {Name: "SUM(DISTINCT val)", Type: types.MustCreateColumnDecimalType(32, 0)}},
				Expected:        []sql.Row{{2, "1"}},
			},
			{
				Query:    "SELECT grp FROM correlated_aggregate_scope a GROUP BY grp HAVING EXISTS (SELECT 1 FROM correlated_aggregate_scope b WHERE SUM(DISTINCT a.val) = b.val) ORDER BY grp;",
				Expected: []sql.Row{{2}},
			},
			{
				Query:    "SELECT grp FROM correlated_aggregate_scope a GROUP BY grp HAVING EXISTS (SELECT 1 WHERE COALESCE(SUM(a.val), 0) = 1) ORDER BY grp;",
				Expected: []sql.Row{{2}},
			},
			{
				Query:    "SELECT grp FROM correlated_aggregate_scope a GROUP BY grp HAVING EXISTS (SELECT 1 WHERE SUM(val) = 1) ORDER BY grp;",
				Expected: []sql.Row{{2}},
			},
			{
				// The aggregate crosses two subqueries but still belongs to the scope that provides a.val.
				Query:    "SELECT grp FROM correlated_aggregate_scope a GROUP BY grp HAVING EXISTS (SELECT 1 FROM correlated_aggregate_probe b WHERE EXISTS (SELECT 1 WHERE SUM(a.val) = b.probe)) ORDER BY grp;",
				Expected: []sql.Row{{2}},
			},
			{
				// Parenthesized selects preserve the outer aggregate's owning query scope.
				Query:    "SELECT grp FROM correlated_aggregate_scope a GROUP BY grp HAVING EXISTS ((SELECT 1 WHERE SUM(a.val) = 1)) ORDER BY grp;",
				Expected: []sql.Row{{2}},
			},
			{
				// Set operation arms bind outer aggregates through normal semantic resolution.
				Query:    "SELECT grp FROM correlated_aggregate_scope a GROUP BY grp HAVING EXISTS (SELECT 1 WHERE SUM(a.val) = 1 UNION ALL SELECT 1 WHERE FALSE) ORDER BY grp;",
				Expected: []sql.Row{{2}},
			},
			{
				// Aggregate arguments retain CTEs declared by their nested query.
				Query:    "SELECT grp FROM correlated_aggregate_scope a GROUP BY grp HAVING EXISTS (WITH q AS (SELECT 1 AS x) SELECT 1 HAVING SUM((SELECT x FROM q)) = 1) ORDER BY grp;",
				Expected: []sql.Row{{1}, {2}},
			},
			{
				// The middle a alias shadows outer a, so the deepest aggregate must belong to the middle query.
				Query:    "SELECT grp FROM correlated_aggregate_scope a GROUP BY grp HAVING EXISTS (SELECT 1 FROM correlated_aggregate_scope a HAVING EXISTS (SELECT 1 WHERE SUM(a.val) = 4)) ORDER BY grp;",
				Expected: []sql.Row{{1}, {2}},
			},
			{
				// The inner table has no val column, so normal name resolution should fall back to outer a.val.
				Query:    "SELECT grp FROM correlated_aggregate_scope a GROUP BY grp HAVING EXISTS (SELECT 1 FROM correlated_aggregate_probe b WHERE SUM(val) = b.probe) ORDER BY grp;",
				Expected: []sql.Row{{2}},
			},
			{
				// An unqualified local val shadows the outer column, so this aggregate stays in the subquery.
				Query:    "SELECT grp FROM correlated_aggregate_scope a GROUP BY grp HAVING EXISTS (SELECT 1 FROM correlated_aggregate_scope b HAVING SUM(val) = 4) ORDER BY grp;",
				Expected: []sql.Row{{1}, {2}},
			},
			{
				// Joins do not change ownership when every aggregate argument comes from the outer scope.
				Query:    "SELECT grp FROM correlated_aggregate_scope a GROUP BY grp HAVING EXISTS (SELECT 1 FROM correlated_aggregate_probe b JOIN correlated_aggregate_probe c ON b.probe = c.probe WHERE SUM(a.val) = b.probe) ORDER BY grp;",
				Expected: []sql.Row{{2}},
			},
			{
				// A local join argument makes the aggregate local even when another argument is correlated.
				Query:    "SELECT grp FROM correlated_aggregate_scope a GROUP BY grp, a.val HAVING EXISTS (SELECT 1 FROM correlated_aggregate_probe b JOIN correlated_aggregate_probe c ON b.probe = c.probe HAVING SUM(a.val + b.probe) > 0) ORDER BY grp;",
				Expected: []sql.Row{{1}, {1}, {2}},
			},
			{
				Query:    "SELECT grp FROM correlated_aggregate_scope a GROUP BY grp HAVING EXISTS (SELECT SUM(a.val) FROM correlated_aggregate_scope a HAVING SUM(a.val) = 4) ORDER BY grp;",
				Expected: []sql.Row{{1}, {2}},
			},
			{
				// Mixing outer a.val with inner b.val makes the aggregate belong to the inner query.
				Query:    "SELECT grp FROM correlated_aggregate_scope a GROUP BY grp, a.val HAVING EXISTS (SELECT SUM(a.val + b.val) FROM correlated_aggregate_scope b HAVING SUM(a.val + b.val) > 0) ORDER BY grp;",
				Expected: []sql.Row{{1}, {1}, {2}},
			},
			{
				// The deepest aggregate mixes top-level a.val and middle-level b.probe, so it belongs to the middle query.
				Query:    "SELECT grp FROM correlated_aggregate_scope a GROUP BY grp, a.val HAVING EXISTS (SELECT 1 FROM correlated_aggregate_probe b HAVING EXISTS (SELECT 1 WHERE SUM(a.val + b.probe) > 0)) ORDER BY grp;",
				Expected: []sql.Row{{1}, {1}, {2}},
			},
			{
				// An outer-only aggregate remains owned by the outer query and is valid without grouping by a.val.
				Query:    "SELECT a.grp FROM correlated_aggregate_scope a GROUP BY a.grp HAVING EXISTS (SELECT 1 FROM correlated_aggregate_pair b GROUP BY b.grp HAVING EXISTS (SELECT 1 WHERE SUM(a.val) > 1)) ORDER BY grp;",
				Expected: []sql.Row{{1}},
			},
			{
				// A local aggregate does not add a dependency to the outer query.
				Query:    "SELECT a.grp FROM correlated_aggregate_scope a GROUP BY a.grp HAVING EXISTS (SELECT 1 FROM correlated_aggregate_pair b GROUP BY b.grp HAVING EXISTS (SELECT 1 WHERE SUM(b.val) > 1)) ORDER BY grp;",
				Expected: []sql.Row{},
			},
			{
				// The mixed aggregate belongs to b's query, leaving a.val as an ungrouped outer dependency.
				Query:       "SELECT a.grp FROM correlated_aggregate_scope a GROUP BY a.grp HAVING EXISTS (SELECT 1 FROM correlated_aggregate_pair b GROUP BY b.grp HAVING EXISTS (SELECT 1 WHERE SUM(a.val + b.val) > 0)) ORDER BY grp;",
				ExpectedErr: analyzererrors.ErrValidationGroupByHaving,
			},
			{
				// Grouping the outer dependency makes the mixed aggregate valid.
				Query:    "SELECT a.grp FROM correlated_aggregate_scope a GROUP BY a.grp, a.val HAVING EXISTS (SELECT 1 FROM correlated_aggregate_pair b GROUP BY b.grp HAVING EXISTS (SELECT 1 WHERE SUM(a.val + b.val) > 0)) ORDER BY grp;",
				Expected: []sql.Row{{1}, {1}, {2}},
			},
		},
	},
	{
		Name: "having clause without groupby clause, all rows implicitly form a single aggregate group",
		SetUpScript: []string{
			"create table numbers (val int);",
			"insert into numbers values (1), (2), (3);",
			"insert into numbers values (2), (4);",
		},
		Assertions: []ScriptTestAssertion{
			{
				Query:    "select val from numbers;",
				Expected: []sql.Row{{1}, {2}, {3}, {2}, {4}},
			},
			{
				Query:    "select val as a from numbers having a = val;",
				Expected: []sql.Row{{1}, {2}, {3}, {2}, {4}},
			},
			{
				Query:    "select val as a from numbers group by val having a = val;",
				Expected: []sql.Row{{1}, {2}, {3}, {4}},
			},
			{
				Query:    "select val as a from numbers as t1 group by t1.val having a = t1.val;",
				Expected: []sql.Row{{1}, {2}, {3}, {4}},
			},
			{
				Query:    "select t1.val as a from numbers as t1 group by 1 having a = t1.val;",
				Expected: []sql.Row{{1}, {2}, {3}, {4}},
			},
			{
				Query:    "select t1.val as a from numbers as t1 having a = t1.val;",
				Expected: []sql.Row{{1}, {2}, {3}, {2}, {4}},
			},
			{
				Query:    "select count(*) from numbers having count(*) = 5;",
				Expected: []sql.Row{{5}},
			},
			{
				// MySQL returns `Unknown column 'val' in 'having clause'` error for this query,
				// but GMS builds GroupBy for any aggregate function.
				Skip:  true,
				Query: "select count(*) from numbers having count(*) > val;",
				// ExpectedErrStr:   "found HAVING clause with no GROUP BY", // not the exact error we want
			},
			{
				Query:    "select count(*) from numbers group by val having count(*) < val;",
				Expected: []sql.Row{{1}, {1}},
			},
		},
	},
	{
		Name: "parenthesized grouping columns in HAVING",
		SetUpScript: []string{
			"CREATE TABLE tab0 (col0 INT, col1 INT, col2 INT)",
			"INSERT INTO tab0 VALUES (1, 0, 10)",
		},
		Assertions: []ScriptTestAssertion{
			{
				Query:    "SELECT COUNT(*) FROM tab0 GROUP BY (col1), col2 HAVING col1 >= COUNT(*)",
				Expected: []sql.Row{},
			},
			{
				Query:    "SELECT COUNT(*) FROM tab0 GROUP BY ((tab0.col1)), ((tab0.col2)) HAVING tab0.col1 >= COUNT(*)",
				Expected: []sql.Row{},
			},
			{
				Query:    "SELECT COUNT(*) FROM tab0 GROUP BY col1, col2 HAVING col1 >= COUNT(*)",
				Expected: []sql.Row{},
			},
			{
				Query: "INSERT INTO tab0 VALUES (2, 2, 20), (3, 2, 20), (4, 3, 30), (5, NULL, 40)",
			},
			{
				Query:    "SELECT COUNT(*) FROM tab0 GROUP BY (col1), (col2) HAVING col1 >= COUNT(*) ORDER BY COUNT(*)",
				Expected: []sql.Row{{int64(1)}, {int64(2)}},
			},
			{
				Query:    "SELECT COUNT(*) FROM tab0 GROUP BY ((col1)), col2 HAVING col1 IS NULL",
				Expected: []sql.Row{{int64(1)}},
			},
			{
				Query:    "SELECT col1 AS grouping_key, COUNT(*) FROM tab0 GROUP BY ((grouping_key)), col2 HAVING grouping_key >= COUNT(*) ORDER BY grouping_key",
				Expected: []sql.Row{{int32(2), int64(2)}, {int32(3), int64(1)}},
			},
			{
				Query:    "SELECT COUNT(*) FROM tab0 GROUP BY ('constant')",
				Expected: []sql.Row{{int64(5)}},
			},
			{
				Query:    "SELECT COUNT(*) FROM tab0 GROUP BY ((1.5))",
				Expected: []sql.Row{{int64(5)}},
			},
		},
	},
	{
		Name: "using having and group by clauses in subquery ",
		SetUpScript: []string{
			"CREATE TABLE t (i int, t varchar(2));",
			"insert into t values (1, 'a'), (1, 'a2'), (2, 'b'), (3, 'c'), (3, 'c2'), (4, 'd'), (5, 'e'), (5, 'e2');", // , (6, 'f'), (7, 'g'), (7, 'g2')
		},
		Assertions: []ScriptTestAssertion{
			{
				Query:    "select i from t group by i having count(1) = 1 order by i asc",
				Expected: []sql.Row{{2}, {4}},
			},
			{
				Query:    "select i from t group by i having count(1) != 1 order by i asc",
				Expected: []sql.Row{{1}, {3}, {5}},
			},
			{
				Query:    "select * from t where i in (select i from t group by i having count(1) = 1) order by i, t asc;",
				Expected: []sql.Row{{2, "b"}, {4, "d"}},
			},
			{
				Query:    "select * from t where i in (select i from t group by i having count(1) != 1) order by i, t asc;",
				Expected: []sql.Row{{1, "a"}, {1, "a2"}, {3, "c"}, {3, "c2"}, {5, "e"}, {5, "e2"}},
			},
			{
				Query:    "select * from t where i in (select i from t where i = 2 group by i having count(1) = 1) order by i, t asc;",
				Expected: []sql.Row{{2, "b"}},
			},
			{
				Query:    "select * from t where i in (select i from t where i = 3 group by i having count(1) != 1) order by i, t asc;",
				Expected: []sql.Row{{3, "c"}, {3, "c2"}},
			},
			{
				Query:    "select * from t where i in (select i from t where i > 2 group by i having count(1) != 1) order by i, t asc;",
				Expected: []sql.Row{{3, "c"}, {3, "c2"}, {5, "e"}, {5, "e2"}},
			},
			{
				Query:    "select * from t where i in (select i from t where i > 2 group by i having count(1) != 1 order by i desc) order by i, t asc;",
				Expected: []sql.Row{{3, "c"}, {3, "c2"}, {5, "e"}, {5, "e2"}},
			},
			{
				Query:    "select * from t where i in (select i from t where i > 2 group by i having count(1) != 1) order by i desc, t asc;",
				Expected: []sql.Row{{5, "e"}, {5, "e2"}, {3, "c"}, {3, "c2"}},
			},
		},
	},
	{
		Name: "count distinct decimals",
		SetUpScript: []string{
			"create table t (i int, j int)",
			"insert into t values (1, 11), (11, 1)",
		},
		Assertions: []ScriptTestAssertion{
			{
				Query: "select count(distinct i, j) from t;",
				Expected: []sql.Row{
					{2},
				},
			},
			{
				Query: "select count(distinct cast(i as decimal), cast(j as decimal)) from t;",
				Expected: []sql.Row{
					{2},
				},
			},
		},
	},
	{
		Name:    "std, stdev, stddev_pop, variance, var_pop, var_samp tests",
		Dialect: "mysql",
		SetUpScript: []string{
			"create table t (i int);",
			"create table tt (i int, j int);",
			"insert into tt values (0, 1), (0, 2), (0, 3);",
			"insert into tt values (1, 123), (1, 456), (1, 789);",
			"create table td (v decimal(10,2));",
			"insert into td values (1.00), (2.00), (3.00);",
		},
		Assertions: []ScriptTestAssertion{
			{
				Query: "select std(i), stddev(i), stddev_pop(i), stddev_samp(i) from t;",
				Expected: []sql.Row{
					{nil, nil, nil, nil},
				},
			},
			{
				Query: "select variance(i), var_pop(i), var_samp(i) from t;",
				Expected: []sql.Row{
					{nil, nil, nil},
				},
			},
			{
				Query: "insert into t values (1);",
				Expected: []sql.Row{
					{types.NewOkResult(1)},
				},
			},
			{
				Query: "select std(i), stddev(i), stddev_pop(i), stddev_samp(i) from t;",
				Expected: []sql.Row{
					{0.0, 0.0, 0.0, nil},
				},
			},
			{
				Query: "select variance(i), var_pop(i), var_samp(i) from t;",
				Expected: []sql.Row{
					{0.0, 0.0, nil},
				},
			},
			{
				Query: "insert into t values (2);",
				Expected: []sql.Row{
					{types.NewOkResult(1)},
				},
			},
			{
				Query: "select std(i), stddev(i), stddev_pop(i), stddev_samp(i) from t;",
				Expected: []sql.Row{
					{0.5, 0.5, 0.5, 0.7071067811865476},
				},
			},
			{
				Query: "select variance(i), var_pop(i), var_samp(i) from t;",
				Expected: []sql.Row{
					{0.25, 0.25, 0.5},
				},
			},
			{
				Query: "insert into t values (3);",
				Expected: []sql.Row{
					{types.NewOkResult(1)},
				},
			},
			{
				Query: "select std(i), stddev(i), stddev_pop(i), stddev_samp(i) from t;",
				Expected: []sql.Row{
					{0.816496580927726, 0.816496580927726, 0.816496580927726, 1.0},
				},
			},
			{
				Query: "select variance(i), var_pop(i), var_samp(i) from t;",
				Expected: []sql.Row{
					{0.6666666666666666, 0.6666666666666666, 1.0},
				},
			},
			{
				Query: "insert into t values (null), (null);",
				Expected: []sql.Row{
					{types.NewOkResult(2)},
				},
			},
			{
				Query: "select std(i), stddev(i), stddev_pop(i), stddev_samp(i) from t;",
				Expected: []sql.Row{
					{0.816496580927726, 0.816496580927726, 0.816496580927726, 1.0},
				},
			},
			{
				Query: "select variance(i), var_pop(i), var_samp(i) from t;",
				Expected: []sql.Row{
					{0.6666666666666666, 0.6666666666666666, 1.0},
				},
			},
			{
				Query: "select i, std(j), stddev_samp(j) from tt group by i;",
				Expected: []sql.Row{
					{0, 0.816496580927726, 1.0},
					{1, 271.89336144893275, 333.0},
				},
			},
			{
				Query: "select i, variance(i), var_samp(i) from tt group by i;",
				Expected: []sql.Row{
					{0, 0.0, 0.0},
					{1, 0.0, 0.0},
				},
			},
			{
				Query: "select std(i) over(), std(j) over(), stddev_samp(j) over() from tt order by i;",
				Expected: []sql.Row{
					{0.5, 297.47660972475353, 325.86929895281634},
					{0.5, 297.47660972475353, 325.86929895281634},
					{0.5, 297.47660972475353, 325.86929895281634},
					{0.5, 297.47660972475353, 325.86929895281634},
					{0.5, 297.47660972475353, 325.86929895281634},
					{0.5, 297.47660972475353, 325.86929895281634},
				},
			},
			{
				Query: "select i, std(j) over(partition by i), stddev_samp(j) over(partition by i) from tt order by i;",
				Expected: []sql.Row{
					{0, 0.816496580927726, 1.0},
					{0, 0.816496580927726, 1.0},
					{0, 0.816496580927726, 1.0},
					{1, 271.89336144893275, 333.0},
					{1, 271.89336144893275, 333.0},
					{1, 271.89336144893275, 333.0},
				},
			},
			{
				Query: "select i, variance(i) over(), var_samp(i) over() from tt order by i;",
				Expected: []sql.Row{
					{0, 0.25, 0.3},
					{0, 0.25, 0.3},
					{0, 0.25, 0.3},
					{1, 0.25, 0.3},
					{1, 0.25, 0.3},
					{1, 0.25, 0.3},
				},
			},
			{
				Query: "select i, variance(j) over(partition by i), var_samp(i) over(partition by i) from tt order by i;",
				Expected: []sql.Row{
					{0, 0.6666666666666666, 0.0},
					{0, 0.6666666666666666, 0.0},
					{0, 0.6666666666666666, 0.0},
					{1, 73926.0, 0.0},
					{1, 73926.0, 0.0},
					{1, 73926.0, 0.0},
				},
			},
			{
				Query: "insert into tt values (null, null);",
				Expected: []sql.Row{
					{types.NewOkResult(1)},
				},
			},
			{
				Query: "select i, std(i) over(), std(j) over(), stddev_samp(j) over() from tt order by i;",
				Expected: []sql.Row{
					{nil, 0.5, 297.47660972475353, 325.86929895281634},
					{0, 0.5, 297.47660972475353, 325.86929895281634},
					{0, 0.5, 297.47660972475353, 325.86929895281634},
					{0, 0.5, 297.47660972475353, 325.86929895281634},
					{1, 0.5, 297.47660972475353, 325.86929895281634},
					{1, 0.5, 297.47660972475353, 325.86929895281634},
					{1, 0.5, 297.47660972475353, 325.86929895281634},
				},
			},
			{
				Query: "select i, std(j) over(partition by i), stddev_samp(j) over(partition by i) from tt order by i;",
				Expected: []sql.Row{
					{nil, nil, nil},
					{0, 0.816496580927726, 1.0},
					{0, 0.816496580927726, 1.0},
					{0, 0.816496580927726, 1.0},
					{1, 271.89336144893275, 333.0},
					{1, 271.89336144893275, 333.0},
					{1, 271.89336144893275, 333.0},
				},
			},
			{
				Query: "select i, variance(i) over(), var_samp(i) over() from tt order by i;",
				Expected: []sql.Row{
					{nil, 0.25, 0.3},
					{0, 0.25, 0.3},
					{0, 0.25, 0.3},
					{0, 0.25, 0.3},
					{1, 0.25, 0.3},
					{1, 0.25, 0.3},
					{1, 0.25, 0.3},
				},
			},
			{
				Query: "select i, variance(j) over(partition by i), var_samp(i) over(partition by i) from tt order by i;",
				Expected: []sql.Row{
					{nil, nil, nil},
					{0, 0.6666666666666666, 0.0},
					{0, 0.6666666666666666, 0.0},
					{0, 0.6666666666666666, 0.0},
					{1, 73926.0, 0.0},
					{1, 73926.0, 0.0},
					{1, 73926.0, 0.0},
				},
			},
			{
				Query: "select i, stddev_pop(j) over w, stddev_samp(j) over w, variance(j) over w, var_samp(i) over w from tt window w as (partition by i) order by i;",
				Expected: []sql.Row{
					{nil, nil, nil, nil, nil},
					{0, 0.816496580927726, 1.0, 0.6666666666666666, 0.0},
					{0, 0.816496580927726, 1.0, 0.6666666666666666, 0.0},
					{0, 0.816496580927726, 1.0, 0.6666666666666666, 0.0},
					{1, 271.89336144893275, 333.0, 73926.0, 0.0},
					{1, 271.89336144893275, 333.0, 73926.0, 0.0},
					{1, 271.89336144893275, 333.0, 73926.0, 0.0},
				},
			},
			{
				Query: "select std(v), stddev(v), stddev_pop(v), stddev_samp(v), variance(v), var_pop(v), var_samp(v) from td;",
				Expected: []sql.Row{
					{0.816496580927726, 0.816496580927726, 0.816496580927726, 1.0, 0.6666666666666666, 0.6666666666666666, 1.0},
				},
			},
		},
	},
	{
		Name:    "aggregations with date types",
		Dialect: "mysql",
		SetUpScript: []string{
			"create table t (i int primary key, d date, dt datetime, dt6 datetime(6), ts timestamp, ts6 timestamp(6));",
			"insert into t values (1, '2001-02-03', '2001-02-03 12:34:56', '2001-02-03 12:34:56.123456', '2001-02-03 12:34:56', '2001-02-03 12:34:56.123456');",
			"insert into t values (2, '2010-03-30', '2010-02-03 22:22:22', '2010-02-03 11:11:11.111111', '2010-03-30 22:22:22', '2010-03-30 11:11:11.111111');",
			"insert into t values (3, '2100-02-03', '2100-02-03 23:23:23', '2100-02-03 23:23:23.654321', '2001-02-03 23:23:23', '2001-02-03 23:23:23.654321');",
		},
		Assertions: []ScriptTestAssertion{
			{
				Query: "select sum(d), sum(dt), sum(dt6), sum(ts), sum(ts6) from t;",
				ExpectedColumns: sql.Schema{
					{Name: "sum(d)", Type: types.MustCreateColumnDecimalType(30, 0)},
					{Name: "sum(dt)", Type: types.MustCreateColumnDecimalType(36, 0)},
					{Name: "sum(dt6)", Type: types.MustCreateColumnDecimalType(42, 6)},
					{Name: "sum(ts)", Type: types.MustCreateColumnDecimalType(36, 0)},
					{Name: "sum(ts6)", Type: types.MustCreateColumnDecimalType(42, 6)},
				},
				Expected: []sql.Row{
					{"61110736", "61110609578001", "61110609466890.888888", "60120736578001", "60120736466890.888888"},
				},
			},
			{
				Query: "select var_pop(d), var_pop(dt), var_pop(dt6), var_pop(ts), var_pop(ts6) from t;",
				Expected: []sql.Row{
					{float64(199777143584.22263), float64(1.998000279462624e23), float64(1.998000479464689e23), float64(1.8050853600269382e21), float64(1.8050809093046277e21)},
				},
			},
		},
	},
	{
		Name:    "aggregate function with match",
		Dialect: "mysql",
		SetUpScript: []string{
			"CREATE TABLE test (pk INT PRIMARY KEY, doc TEXT, FULLTEXT idx (doc));",
			"INSERT INTO test VALUES (2, 'g hhhh aaaab ooooo aaaa'), (1, 'bbbb ff cccc ddd eee'), (4, 'AAAA aaaa aaaac aaaa Aaaa aaaa'), (3, 'aaaA ff j kkkk llllllll');",
		},
		Assertions: []ScriptTestAssertion{
			{
				// https://github.com/dolthub/dolt/issues/9761
				Skip:        true,
				Query:       "SELECT pk, count(pk), MATCH(doc) AGAINST('aaaa') AS relevancy FROM test ORDER BY relevancy DESC;",
				ExpectedErr: sql.ErrNonAggregatedColumnWithoutGroupBy,
			},
			{
				Query:    "SET SESSION sql_mode = REPLACE(@@SESSION.sql_mode, 'ONLY_FULL_GROUP_BY', '');",
				Expected: []sql.Row{{types.NewOkResult(0)}},
			},

			{
				Query:    "SELECT pk, count(pk), MATCH(doc) AGAINST('aaaa') AS relevancy FROM test ORDER BY relevancy DESC;",
				Expected: []sql.Row{{1, 4, float64(0)}},
			},
		},
	},
	{
		Name:    "nonaggregated column in aggregated query",
		Dialect: "mysql",
		SetUpScript: []string{
			"create table emptytable(i mediumint primary key, s varchar(20))",
			"create table mytable(i bigint primary key, s varchar(20))",
			"insert into mytable values (1, 'first'), (2, 'second'), (3, 'third');",
			"create table two_pk (pk1 tinyint, pk2 tinyint, c1 tinyint NOT NULL, primary key (pk1, pk2))",
			"insert into two_pk values (0,0,0), (0,1,10), (1,0,20), (1,1,30)",
		},
		Assertions: []ScriptTestAssertion{
			{
				Query:       "SELECT count(*), i, concat(i, i), 123, 'abc', concat('abc', 'def') FROM emptytable;",
				ExpectedErr: sql.ErrNonAggregatedColumnWithoutGroupBy,
			},
			{
				Query:       "SELECT count(*), i, concat(i, i), 123, 'abc', concat('abc', 'def') FROM mytable where false;",
				ExpectedErr: sql.ErrNonAggregatedColumnWithoutGroupBy,
			},
			{
				Query:       "SELECT pk1, SUM(c1) FROM two_pk",
				ExpectedErr: sql.ErrNonAggregatedColumnWithoutGroupBy,
			},
			{
				Query:    "SET SESSION sql_mode = REPLACE(@@SESSION.sql_mode, 'ONLY_FULL_GROUP_BY', '');",
				Expected: []sql.Row{{types.NewOkResult(0)}},
			},
			{
				Query: "SELECT count(*), i, concat(i, i), 123, 'abc', concat('abc', 'def') FROM emptytable;",
				Expected: []sql.Row{
					{0, nil, nil, 123, "abc", "abcdef"},
				},
			},
			{
				Query: "SELECT count(*), i, concat(i, i), 123, 'abc', concat('abc', 'def') FROM mytable where false;",
				Expected: []sql.Row{
					{0, nil, nil, 123, "abc", "abcdef"},
				},
			},
			{
				Query:           "SELECT pk1, SUM(c1) FROM two_pk",
				ExpectedColumns: sql.Schema{{Name: "pk1", Type: types.Int8}, {Name: "SUM(c1)", Type: types.MustCreateColumnDecimalType(25, 0)}},
				Expected:        []sql.Row{{0, "60"}},
			},
		},
	},
	{
		// https://github.com/dolthub/go-mysql-server/issues/4037
		Name: "ungrouped min/max aggregations on non-pk columns",
		SetUpScript: []string{
			"CREATE TABLE t (id int PRIMARY KEY, v int);",
			"INSERT INTO t VALUES (1, 10);",
			"CREATE TABLE c (a int, b int, v int, PRIMARY KEY (a, b));",
			"INSERT INTO c VALUES (1, 2, 20);",
		},
		Assertions: []ScriptTestAssertion{
			{
				Query:    "SELECT MAX(v) FROM t WHERE id = 1;",
				Expected: []sql.Row{{10}},
			},
			{
				Query:    "SELECT MIN(v) FROM t WHERE id = 1;",
				Expected: []sql.Row{{10}},
			},
			{
				Query:    "SELECT MAX(v) FROM t WHERE id IN (1);",
				Expected: []sql.Row{{10}},
			},
			{
				Query:    "SELECT MAX(v) FROM c WHERE a = 1 AND b = 2; ",
				Expected: []sql.Row{{20}},
			},
		},
	},
	{
		Name: "DISTINCT treats decimals with a different scale as equal",
		SetUpScript: []string{
			"CREATE TABLE t (id INT PRIMARY KEY, a DECIMAL(5,1), b DECIMAL(5,2));",
			"INSERT INTO t VALUES (1, 1.0, 1.00), (2, 2.5, 2.50), (3, 1.0, 1.00), (4, NULL, -0.00);",
		},
		Assertions: []ScriptTestAssertion{
			{
				Query:    "SELECT COUNT(*) FROM (SELECT DISTINCT CASE WHEN id = 1 THEN a ELSE b END AS x FROM t) s;",
				Expected: []sql.Row{{3}},
			},
			{
				Query:    "SELECT COUNT(*) FROM (SELECT DISTINCT CASE WHEN id = 4 THEN -0.0 ELSE 0.00 END AS x FROM t) s;",
				Expected: []sql.Row{{1}},
			},
		},
	},
	{
		Name: "COUNT(1) and COUNT(*) in the same select",
		SetUpScript: []string{
			"CREATE TABLE count_t (id INT PRIMARY KEY, c VARCHAR(10));",
			"INSERT INTO count_t VALUES (1, 'a'), (2, 'b'), (3, 'a');",
		},
		Assertions: []ScriptTestAssertion{
			{
				Query:    "SELECT COUNT(1), COUNT(*) FROM count_t;",
				Expected: []sql.Row{{3, 3}},
			},
			{
				Query:    "SELECT COUNT(*), COUNT(*) FROM count_t;",
				Expected: []sql.Row{{3, 3}},
			},
			{
				Query:    "SELECT COUNT(1), COUNT(1) FROM count_t;",
				Expected: []sql.Row{{3, 3}},
			},
			{
				Query:    "SELECT c, COUNT(1), COUNT(*) FROM count_t GROUP BY c ORDER BY c;",
				Expected: []sql.Row{{"a", 2, 2}, {"b", 1, 1}},
			},
			{
				Query:    "SELECT COUNT(1) AS n, COUNT(*) FROM count_t WHERE id > 1;",
				Expected: []sql.Row{{2, 2}},
			},
			{
				Query:       "SELECT id AS x, x AS y FROM count_t;",
				ExpectedErr: sql.ErrMisusedAlias,
			},
		},
	},
	{
		// https://github.com/dolthub/dolt/issues/12500
		Name: "derived table with bare count star and outer filter",
		SetUpScript: []string{
			"CREATE TABLE t (id INT PRIMARY KEY);",
			"CREATE TABLE t2 (id INT PRIMARY KEY);",
			"INSERT INTO t2 VALUES (1), (2);",
		},
		Assertions: []ScriptTestAssertion{
			{
				Query:    "SELECT * FROM (SELECT COUNT(*) AS c FROM t) sub WHERE c = 0;",
				Expected: []sql.Row{{0}},
			},
			{
				Query:    "SELECT * FROM (SELECT COUNT(*) AS c FROM t) sub WHERE sub.c = 0;",
				Expected: []sql.Row{{0}},
			},
			{
				Query:    "SELECT * FROM (SELECT COUNT(*) AS c FROM t) sub WHERE c = 1;",
				Expected: []sql.Row{},
			},
			{
				Query:    "SELECT c FROM (SELECT COUNT(*) AS c FROM t) sub WHERE c = 0;",
				Expected: []sql.Row{{0}},
			},
			{
				Query:    "SELECT * FROM (SELECT COUNT(*) FROM t) sub(c) WHERE c = 0;",
				Expected: []sql.Row{{0}},
			},
			{
				Query:    "SELECT * FROM (SELECT COUNT(*) AS c FROM t2) sub WHERE c = 2;",
				Expected: []sql.Row{{2}},
			},
			{
				Query:    "SELECT * FROM (SELECT COUNT(*) AS c FROM t2) sub WHERE c = 0;",
				Expected: []sql.Row{},
			},
			{
				Query:    "SELECT sub1.c, sub2.c FROM (SELECT COUNT(*) AS c FROM t) sub1 CROSS JOIN (SELECT COUNT(*) AS c FROM t2) sub2 WHERE sub1.c = 0 AND sub2.c = 2;",
				Expected: []sql.Row{{0, 2}},
			},
			{
				Query:    "SELECT COUNT(*) FROM (SELECT COUNT(*) AS c FROM t) sub WHERE c = 0;",
				Expected: []sql.Row{{1}},
			},
			{
				Query:    "SELECT * FROM (SELECT COUNT(1) AS c FROM t) sub WHERE c = 0;",
				Expected: []sql.Row{{0}},
			},
			{
				Query:    "SELECT * FROM (SELECT COUNT(id) AS c FROM t) sub WHERE c = 0;",
				Expected: []sql.Row{{0}},
			},
			{
				Query:    "WITH sub AS (SELECT COUNT(*) AS c FROM t) SELECT 1 FROM sub WHERE c = 0;",
				Expected: []sql.Row{{1}},
			},
			{
				Query:    "WITH sub(c) AS (SELECT COUNT(*) FROM t) SELECT c FROM sub WHERE c = 0;",
				Expected: []sql.Row{{0}},
			},
			{
				Query:    "SELECT * FROM (SELECT COUNT(*) AS c FROM t) sub;",
				Expected: []sql.Row{{0}},
			},
			{
				Query:    "SELECT * FROM (SELECT COUNT(*) AS c FROM t WHERE id >= 0) sub WHERE c = 0;",
				Expected: []sql.Row{{0}},
			},
			{
				Query:    "SELECT * FROM (SELECT COUNT(*) AS c FROM t GROUP BY id) sub WHERE c = 0;",
				Expected: []sql.Row{},
			},
			{
				Query:    "SELECT * FROM (SELECT MAX(id) AS m FROM t) sub WHERE m IS NULL;",
				Expected: []sql.Row{{nil}},
			},
			{
				Query:    "SELECT 1 FROM t HAVING COUNT(*) = 0;",
				Expected: []sql.Row{{1}},
			},
		},
	},
	{
		// https://github.com/dolthub/dolt/issues/12684
		Name:    "star arguments in aggregate functions",
		Dialect: "mysql",
		SetUpScript: []string{
			"create table t (i int primary key);",
			"insert into t values (1);",
		},
		Assertions: []ScriptTestAssertion{
			{
				Query:       "SELECT SUM(*) FROM t",
				ExpectedErr: sql.ErrSyntaxError,
			},
			{
				Query:       "SELECT GROUP_CONCAT(*) FROM t",
				ExpectedErr: sql.ErrSyntaxError,
			},
			{
				Query:       "SELECT COUNT(DISTINCT *) FROM t",
				ExpectedErr: sql.ErrSyntaxError,
			},
			{
				Query:       "SELECT COUNT(t.*) FROM t",
				ExpectedErr: sql.ErrSyntaxError,
			},
			{
				Query:    "SELECT COUNT(*) FROM t",
				Expected: []sql.Row{{1}},
			},
		},
	},
}

var GroupByScriptTests = []ScriptTest{
	{
		Name: "Basic order by/group by cases",
		SetUpScript: []string{
			"use mydb;",
			"create table members (id bigint primary key, team text);",
			"insert into members values (3,'red'), (4,'red'),(5,'orange'),(6,'orange'),(7,'orange'),(8,'purple');",
		},
		Assertions: []ScriptTestAssertion{
			{
				Query:    "select team as f from members order by id, f",
				Expected: []sql.Row{{"red"}, {"red"}, {"orange"}, {"orange"}, {"orange"}, {"purple"}},
			},
			{
				Query: "SELECT team, COUNT(*) FROM members GROUP BY team ORDER BY 2",
				Expected: []sql.Row{
					{"purple", int64(1)},
					{"red", int64(2)},
					{"orange", int64(3)},
				},
			},
			{
				Query: "SELECT team, COUNT(*) FROM members GROUP BY 1 ORDER BY 2",
				Expected: []sql.Row{
					{"purple", int64(1)},
					{"red", int64(2)},
					{"orange", int64(3)},
				},
			},
			{
				Query:       "SELECT team, COUNT(*) FROM members GROUP BY team ORDER BY columndoesnotexist",
				ExpectedErr: sql.ErrColumnNotFound,
			},
			{
				Query:    "SELECT DISTINCT BINARY t1.id as id FROM members AS t1 JOIN members AS t2 ON t1.id = t2.id WHERE t1.id > 0 ORDER BY BINARY t1.id",
				Expected: []sql.Row{{[]uint8{0x33}}, {[]uint8{0x34}}, {[]uint8{0x35}}, {[]uint8{0x36}}, {[]uint8{0x37}}, {[]uint8{0x38}}},
			},
			{
				Query:    "SELECT DISTINCT BINARY t1.id as id FROM members AS t1 JOIN members AS t2 ON t1.id = t2.id WHERE t1.id > 0 ORDER BY t1.id",
				Expected: []sql.Row{{[]uint8{0x33}}, {[]uint8{0x34}}, {[]uint8{0x35}}, {[]uint8{0x36}}, {[]uint8{0x37}}, {[]uint8{0x38}}},
			},
			{
				Query:    "SELECT DISTINCT t1.id as id FROM members AS t1 JOIN members AS t2 ON t1.id = t2.id WHERE t2.id > 0 ORDER BY t1.id",
				Expected: []sql.Row{{3}, {4}, {5}, {6}, {7}, {8}},
			},
			{
				// aliases from outer scopes can be used in a subquery's having clause.
				// https://github.com/dolthub/dolt/issues/4723
				Query:    "SELECT id as alias1, (SELECT alias1+1 group by alias1 having alias1 > 0) FROM members where id < 6;",
				Expected: []sql.Row{{3, 4}, {4, 5}, {5, 6}},
			},
			{
				// columns from outer scopes can be used in a subquery's having clause.
				// https://github.com/dolthub/dolt/issues/4723
				Query:    "SELECT id, (SELECT UPPER(team) having id > 3) as upper_team FROM members where id < 6;",
				Expected: []sql.Row{{3, nil}, {4, "RED"}, {5, "ORANGE"}},
			},
			{
				// When there is ambiguity between a reference in an outer scope and a reference in the current
				// scope, the reference in the innermost scope will be used.
				// https://github.com/dolthub/dolt/issues/4723
				Query:    "SELECT id, (SELECT -1 as id having id < 10) as upper_team FROM members where id < 6;",
				Expected: []sql.Row{{3, -1}, {4, -1}, {5, -1}},
			},
		},
	},
	{
		Name: "Group by BINARY: https://github.com/dolthub/dolt/issues/6179",
		SetUpScript: []string{
			"create table t (s varchar(100));",
			"insert into t values ('abc'), ('def');",
			"create table t1 (b binary(3));",
			"insert into t1 values ('abc'), ('abc'), ('def'), ('abc'), ('def');",
		},
		Assertions: []ScriptTestAssertion{
			{
				Query: "select binary s from t group by binary s order by binary s",
				Expected: []sql.Row{
					{[]uint8("abc")},
					{[]uint8("def")},
				},
			},
			{
				Query: "select count(b), b from t1 group by b order by b",
				Expected: []sql.Row{
					{3, []uint8("abc")},
					{2, []uint8("def")},
				},
			},
			{
				Query:       "select binary s from t group by binary s order by s",
				ExpectedErr: analyzererrors.ErrValidationGroupByOrderBy,
			},
		},
	},
	{
		Name: "https://github.com/dolthub/dolt/issues/3016",
		SetUpScript: []string{
			"CREATE TABLE `users` (`id` int NOT NULL AUTO_INCREMENT,  `username` varchar(255) NOT NULL,  PRIMARY KEY (`id`));",
			"INSERT INTO `users` (`id`,`username`) VALUES (1,'u2');",
			"INSERT INTO `users` (`id`,`username`) VALUES (2,'u3');",
			"INSERT INTO `users` (`id`,`username`) VALUES (3,'u4');",
			"CREATE TABLE `tweet` (`id` int NOT NULL AUTO_INCREMENT,  `user_id` int NOT NULL,  `content` text NOT NULL,  `timestamp` bigint NOT NULL,  PRIMARY KEY (`id`),  KEY `tweet_user_id` (`user_id`));",
			"INSERT INTO `tweet` (`id`,`user_id`,`content`,`timestamp`) VALUES (1,1,'meow',1647463727);",
			"INSERT INTO `tweet` (`id`,`user_id`,`content`,`timestamp`) VALUES (2,1,'purr',1647463727);",
			"INSERT INTO `tweet` (`id`,`user_id`,`content`,`timestamp`) VALUES (3,2,'hiss',1647463727);",
			"INSERT INTO `tweet` (`id`,`user_id`,`content`,`timestamp`) VALUES (4,3,'woof',1647463727);",
		},
		Assertions: []ScriptTestAssertion{
			{
				Query:    "SELECT t1.username, COUNT(t1.id) FROM ((SELECT t2.id, t2.content, t3.username FROM tweet AS t2 INNER JOIN users AS t3 ON (-t2.user_id = -t3.id) WHERE (t3.username = 'u3')) UNION (SELECT t4.id, t4.content, `t5`.`username` FROM `tweet` AS t4 INNER JOIN users AS t5 ON (-t4.user_id = -t5.id) WHERE (t5.username IN ('u2', 'u4')))) AS t1 GROUP BY `t1`.`username` ORDER BY 1,2 DESC;",
				Expected: []sql.Row{{"u2", 2}, {"u3", 1}, {"u4", 1}},
			},
			{
				Query:    "SELECT t1.username, COUNT(t1.id) AS ct FROM ((SELECT t2.id, t2.content, t3.username FROM tweet AS t2 INNER JOIN users AS t3 ON (-t2.user_id = -t3.id) WHERE (t3.username = 'u3')) UNION (SELECT t4.id, t4.content, `t5`.`username` FROM `tweet` AS t4 INNER JOIN users AS t5 ON (-t4.user_id = -t5.id) WHERE (t5.username IN ('u2', 'u4')))) AS t1 GROUP BY `t1`.`username` ORDER BY 1,2 DESC;",
				Expected: []sql.Row{{"u2", 2}, {"u3", 1}, {"u4", 1}},
			},
			{
				Query:    "SELECT COUNT(id) as ct, user_id as uid FROM tweet GROUP BY tweet.user_id ORDER BY COUNT(id), user_id;",
				Expected: []sql.Row{{1, 2}, {1, 3}, {2, 1}},
			},
			{
				Query:    "SELECT COUNT(tweet.id) as ct, user_id as uid FROM tweet GROUP BY tweet.user_id ORDER BY COUNT(id), user_id;",
				Expected: []sql.Row{{1, 2}, {1, 3}, {2, 1}},
			},
			{
				Query:    "SELECT COUNT(id) as ct, user_id as uid FROM tweet GROUP BY tweet.user_id ORDER BY COUNT(tweet.id), user_id;",
				Expected: []sql.Row{{1, 2}, {1, 3}, {2, 1}},
			},
			{
				Query:    "SELECT COUNT(id) as ct, user_id as uid FROM tweet GROUP BY tweet.user_id HAVING COUNT(tweet.id) > 0 ORDER BY COUNT(tweet.id), user_id;",
				Expected: []sql.Row{{1, 2}, {1, 3}, {2, 1}},
			},
			{
				Query:    "SELECT COUNT(id) as ct, user_id as uid FROM tweet WHERE tweet.id is NOT NULL GROUP BY tweet.user_id ORDER BY COUNT(tweet.id), user_id;",
				Expected: []sql.Row{{1, 2}, {1, 3}, {2, 1}},
			},
			{
				Query:    "SELECT COUNT(id) as ct, user_id as uid FROM tweet WHERE tweet.id is NOT NULL GROUP BY tweet.user_id HAVING COUNT(tweet.id) > 0 ORDER BY COUNT(tweet.id), user_id;",
				Expected: []sql.Row{{1, 2}, {1, 3}, {2, 1}},
			},
			{
				Query:    "SELECT COUNT(id) as ct, user_id as uid FROM tweet WHERE tweet.id is NOT NULL GROUP BY tweet.user_id HAVING COUNT(tweet.id) > 0 ORDER BY COUNT(tweet.id), user_id LIMIT 1;",
				Expected: []sql.Row{{1, 2}},
			},
		},
	},
	{
		Name: "Group by with decimal columns",
		// The server engine harness sends bind variables as strings, so the integer literals lose the type that
		// makes column_0 a decimal.
		SkipPrepared: true,
		Assertions: []ScriptTestAssertion{
			{
				Query:           "SELECT column_0, sum(column_1) FROM (values row(1.00,1), row(1.00,3), row(2,2), row(2,5), row(3,9)) a group by 1 order by 1;",
				ExpectedColumns: sql.Schema{{Name: "column_0", Type: types.MustCreateColumnDecimalType(3, 2)}, {Name: "sum(column_1)", Type: types.MustCreateColumnDecimalType(25, 0)}},
				Expected:        []sql.Row{{"1.00", "4"}, {"2.00", "7"}, {"3.00", "9"}},
			},
		},
	},
	{
		// https://github.com/dolthub/dolt/issues/4739
		Name: "Validation for use of non-aggregated columns with implicit grouping of all rows",
		SetUpScript: []string{
			"CREATE TABLE t (num INTEGER, val DOUBLE);",
			"INSERT INTO t VALUES (1, 0.01), (2,0.5);",
		},
		Assertions: []ScriptTestAssertion{
			{
				Query:       "SELECT AVG(val), LAST_VALUE(val) OVER w FROM t WINDOW w AS (ORDER BY num RANGE BETWEEN UNBOUNDED PRECEDING AND UNBOUNDED FOLLOWING);",
				ExpectedErr: sql.ErrNonAggregatedColumnWithoutGroupBy,
			},
			{
				Query:       "SELECT 1 + AVG(val) + 1, LAST_VALUE(val) OVER w FROM t WINDOW w AS (ORDER BY num RANGE BETWEEN UNBOUNDED PRECEDING AND UNBOUNDED FOLLOWING);",
				ExpectedErr: sql.ErrNonAggregatedColumnWithoutGroupBy,
			},
			{
				Query:       "SELECT AVG(1), 1 + LAST_VALUE(val) OVER w FROM t WINDOW w AS (ORDER BY num RANGE BETWEEN UNBOUNDED PRECEDING AND UNBOUNDED FOLLOWING);",
				ExpectedErr: sql.ErrNonAggregatedColumnWithoutGroupBy,
			},
			{
				Query:       "select AVG(val), val from t;",
				ExpectedErr: sql.ErrNonAggregatedColumnWithoutGroupBy,
			},
			{
				// Test validation for a derived table opaque node
				Query:       "select * from (SELECT AVG(val), LAST_VALUE(val) OVER w FROM t WINDOW w AS (ORDER BY num RANGE BETWEEN UNBOUNDED PRECEDING AND UNBOUNDED FOLLOWING)) as dt;",
				ExpectedErr: sql.ErrNonAggregatedColumnWithoutGroupBy,
			},
			{
				// Test validation for a union opaque node
				Query:       "select 1, 1 union SELECT AVG(val), LAST_VALUE(val) OVER w FROM t WINDOW w AS (ORDER BY num RANGE BETWEEN UNBOUNDED PRECEDING AND UNBOUNDED FOLLOWING);",
				ExpectedErr: sql.ErrNonAggregatedColumnWithoutGroupBy,
			},
			{
				// Test validation for a recursive CTE opaque node
				Query:       "select * from (with recursive a as (select 1 as c1, 1 as c2 union SELECT AVG(t.val), LAST_VALUE(t.val) OVER w FROM t WINDOW w AS (ORDER BY num RANGE BETWEEN UNBOUNDED PRECEDING AND UNBOUNDED FOLLOWING)) select * from a union select * from a limit 1) as dt;",
				ExpectedErr: sql.ErrNonAggregatedColumnWithoutGroupBy,
			},
		},
	},
	{
		Name: "group by with any_value()",
		SetUpScript: []string{
			"use mydb;",
			"create table members (id bigint primary key, team text);",
			"insert into members values (3,'red'), (4,'red'),(5,'orange'),(6,'orange'),(7,'orange'),(8,'purple');",
		},
		Assertions: []ScriptTestAssertion{
			{
				Query: "select @@global.sql_mode",
				Expected: []sql.Row{
					{"ONLY_FULL_GROUP_BY,STRICT_TRANS_TABLES,NO_ZERO_IN_DATE,NO_ZERO_DATE,ERROR_FOR_DIVISION_BY_ZERO,NO_ENGINE_SUBSTITUTION"},
				},
			},
			{
				Query: "select @@session.sql_mode",
				Expected: []sql.Row{
					{"ONLY_FULL_GROUP_BY,STRICT_TRANS_TABLES,NO_ZERO_IN_DATE,NO_ZERO_DATE,ERROR_FOR_DIVISION_BY_ZERO,NO_ENGINE_SUBSTITUTION"},
				},
			},
			{
				Query: "select any_value(id), any_value(team) from members order by id",
				Expected: []sql.Row{
					{3, "red"},
					{4, "red"},
					{5, "orange"},
					{6, "orange"},
					{7, "orange"},
					{8, "purple"},
				},
			},
		},
	},
	{
		// https://github.com/dolthub/dolt/issues/11912
		Name: "any_value() inside an aggregate function",
		SetUpScript: []string{
			"use mydb;",
			"create table members (id bigint primary key, team text);",
			"insert into members values (3,'red'), (4,'red'),(5,'orange'),(6,'orange'),(7,'orange'),(8,'purple');",
		},
		Assertions: []ScriptTestAssertion{
			{
				Query:    "select max(any_value(team)) from members",
				Expected: []sql.Row{{"red"}},
			},
			{
				Query:    "select any_value(max(team)) from members",
				Expected: []sql.Row{{"red"}},
			},
			{
				Query:    "select any_value(max(id) + 1) from members",
				Expected: []sql.Row{{int64(9)}},
			},
			{
				Query:    "select any_value(max(id) + min(id)) from members",
				Expected: []sql.Row{{int64(11)}},
			},
			{
				Query:    "select any_value(case when 1=1 then max(id) else 0 end) from members",
				Expected: []sql.Row{{int64(8)}},
			},
			{
				Query: "select any_value(group_concat(team order by id)) from members",
				// group_concat is a MySQL-specific aggregation function.
				Dialect:  "mysql",
				Expected: []sql.Row{{"red,red,orange,orange,orange,purple"}},
			},
			{
				Query:    "select max(any_value(any_value(id))) from members",
				Expected: []sql.Row{{8}},
			},
			{
				Query:           "select sum(any_value(id)) from members",
				ExpectedColumns: sql.Schema{{Name: "sum(any_value(id))", Type: types.MustCreateColumnDecimalType(41, 0)}},
				Expected:        []sql.Row{{"33"}},
			},
			{
				Query:    "select count(distinct any_value(team)) from members",
				Expected: []sql.Row{{3}},
			},
			{
				Query: "select group_concat(any_value(team) order by id) from members",
				// group_concat is a MySQL-specific aggregation function.
				Dialect:  "mysql",
				Expected: []sql.Row{{"red,red,orange,orange,orange,purple"}},
			},
			{
				Query:    "select any_value((select team from members where id = 3)) from members limit 1",
				Expected: []sql.Row{{"red"}},
			},
			{
				Query:       "select id, max(any_value(team)) from members",
				ExpectedErr: sql.ErrNonAggregatedColumnWithoutGroupBy,
			},
			{
				Query:       "select any_value() from members",
				ExpectedErr: sql.ErrInvalidArgumentNumber,
			},
			{
				Query:       "select any_value(id, team) from members",
				ExpectedErr: sql.ErrInvalidArgumentNumber,
			},
			{
				Query:       "select max(any_value()) from members",
				ExpectedErr: sql.ErrInvalidArgumentNumber,
			},
			{
				Query:       "select max(any_value(id, team)) from members",
				ExpectedErr: sql.ErrInvalidArgumentNumber,
			},
			{
				Query:       "select any_value(max(sum(id))) from members",
				ExpectedErr: sql.ErrInvalidGroupFuncUse,
			},
		},
	},
	{
		// https://github.com/dolthub/dolt/issues/11912
		Name: "invalid nested aggregate functions",
		SetUpScript: []string{
			"use mydb;",
			"create table members (id bigint primary key, team text);",
			"insert into members values (3,'red'), (4,'red'),(5,'orange'),(6,'orange'),(7,'orange'),(8,'purple');",
		},
		Assertions: []ScriptTestAssertion{
			{
				Query:       "select max(sum(id)) from members",
				ExpectedErr: sql.ErrInvalidGroupFuncUse,
			},
			{
				Query: "select max(group_concat(team)) from members",
				// group_concat is a MySQL-specific aggregation function.
				Dialect:     "mysql",
				ExpectedErr: sql.ErrInvalidGroupFuncUse,
			},
			{
				Query:       "select max(sum(count(id))) from members",
				ExpectedErr: sql.ErrInvalidGroupFuncUse,
			},
		},
	},
	{
		Name: "group by with strict errors",
		SetUpScript: []string{
			"use mydb;",
			"create table members (id bigint primary key, team text);",
			"insert into members values (3,'red'), (4,'red'),(5,'orange'),(6,'orange'),(7,'orange'),(8,'purple');",
		},
		Assertions: []ScriptTestAssertion{
			{
				Query: "select @@global.sql_mode",
				Expected: []sql.Row{
					{"ONLY_FULL_GROUP_BY,STRICT_TRANS_TABLES,NO_ZERO_IN_DATE,NO_ZERO_DATE,ERROR_FOR_DIVISION_BY_ZERO,NO_ENGINE_SUBSTITUTION"},
				},
			},
			{
				Query: "select @@session.sql_mode",
				Expected: []sql.Row{
					{"ONLY_FULL_GROUP_BY,STRICT_TRANS_TABLES,NO_ZERO_IN_DATE,NO_ZERO_DATE,ERROR_FOR_DIVISION_BY_ZERO,NO_ENGINE_SUBSTITUTION"},
				},
			},
			{
				Query:       "select id, team from members group by team",
				ExpectedErr: analyzererrors.ErrValidationGroupBy,
			},
		},
	},
	{
		Name: "Group by null handling",
		// https://github.com/dolthub/go-mysql-server/issues/1503
		SetUpScript: []string{
			"create table t (pk int primary key, c1 varchar(10));",
			"insert into t values (1, 'foo'), (2, 'foo'), (3, NULL);",
		},
		Assertions: []ScriptTestAssertion{
			{
				Query: "select c1, count(pk) from t group by c1;",
				Expected: []sql.Row{
					{"foo", 2},
					{nil, 1},
				},
			},
			{
				Query: "select c1, count(c1) from t group by c1;",
				Expected: []sql.Row{
					{"foo", 2},
					{nil, 0},
				},
			},
		},
	},
	{
		Name: "Group by true and 1",
		// https://github.com/dolthub/dolt/issues/9320
		Dialect: "mysql",
		SetUpScript: []string{
			"create table t0(c0 int)",
			"insert into t0(c0) values(1),(123)",
		},
		Assertions: []ScriptTestAssertion{
			{
				Query:    "select if(t0.c0 = 123, TRUE, t0.c0) AS ref0, min(t0.c0) as ref1 from t0 group by ref0",
				Expected: []sql.Row{{1, 1}},
			},
		},
	},
	{
		Name: "Group by null = 1",
		// https://github.com/dolthub/dolt/issues/9035
		SetUpScript: []string{
			"create table t0(c0 int, c1 int)",
			"insert into t0(c0, c1) values(NULL,1),(1,NULL)",
			"create table t1(id int primary key, c0 int, c1 int)",
			"insert into t1(id, c0, c1) values(1,NULL,NULL),(2,1,1),(3,1,NULL),(4,2,1),(5,NULL,1)",
		},
		Assertions: []ScriptTestAssertion{
			{
				Query:           "select t0.c0 = t0.c1 as ref0, sum(1) as ref1 from t0 group by ref0",
				ExpectedColumns: sql.Schema{{Name: "ref0", Type: types.Int8}, {Name: "ref1", Type: types.MustCreateColumnDecimalType(25, 0)}},
				Expected: []sql.Row{
					{nil, "2"},
				},
			},
			{
				Query:           "select t1.c0 = t1.c1 as ref0, sum(1) as ref1 from t1 group by ref0",
				ExpectedColumns: sql.Schema{{Name: "ref0", Type: types.Int8}, {Name: "ref1", Type: types.MustCreateColumnDecimalType(25, 0)}},
				Expected: []sql.Row{
					{nil, "3"},
					{true, "1"},
					{false, "1"},
				},
			},
		},
	},
	{
		Name: "valid group by order by queries",
		SetUpScript: []string{
			"create table t0(c0 int primary key, c1 int, c2 int, c3 int)",
			"insert into t0 values (3, 1, 3, 1), (4, 1, 7, 2), (5, 2, 9, 3),(6,2, 1, 3), (7,2, 2, 2),(8,3,2, 5)",
		},
		Assertions: []ScriptTestAssertion{
			{
				// group by primary key
				Query:    "select c1 from t0 group by c0 order by c2",
				Expected: []sql.Row{{2}, {2}, {3}, {1}, {1}, {2}},
			},
			{
				// order by aggregate
				Query:    "select c1 from t0 group by c1 order by min(c2)",
				Expected: []sql.Row{{2}, {3}, {1}},
			},
			{
				// order by alias for column in group by clause
				Query:    "select c1 as col from t0 group by c1 order by col",
				Expected: []sql.Row{{1}, {2}, {3}},
			},
			{
				// order by alias for aggregate column
				Query:    "select min(c0) as min, c1 from t0 group by c1 order by min",
				Expected: []sql.Row{{3, 1}, {5, 2}, {8, 3}},
			},
			{
				// order by multiple columns
				Query:    "select c1 from t0 group by c1, c2, c3 order by c2, c3",
				Expected: []sql.Row{{2}, {2}, {3}, {1}, {1}, {2}},
			},
			{
				// order by functionally dependent column
				Dialect:  "mysql",
				Query:    "select c1 from t0 where c2 = 3 group by c1 order by c2",
				Expected: []sql.Row{{1}},
			},
		},
	},
	// https://github.com/dolthub/dolt/issues/11911
	// https://github.com/dolthub/go-mysql-server/issues/3944
	{
		Name: "ANY_VALUE scalar function under ONLY_FULL_GROUP_BY",
		SetUpScript: []string{
			"CREATE TABLE t (a INT, b INT);",
			"INSERT INTO t VALUES (1, 10), (2, 20), (3, 30);",
			"CREATE TABLE t1 (id INT PRIMARY KEY, active INT, status INT);",
			"INSERT INTO t1 VALUES (1, 1, 10), (2, 0, 20), (3, 1, 30);",
		},
		Assertions: []ScriptTestAssertion{
			{
				Query:    "SELECT ANY_VALUE(a) FROM t;",
				Expected: []sql.Row{{1}, {2}, {3}},
			},
			{
				Query:    "SELECT ANY_VALUE(a), COUNT(*) FROM t;",
				Expected: []sql.Row{{1, 3}},
			},
			{
				Query:    "SELECT a, ANY_VALUE(b) FROM t GROUP BY a;",
				Expected: []sql.Row{{1, 10}, {2, 20}, {3, 30}},
			},
			{
				Query:       "SELECT ANY_VALUE(a) FROM t HAVING ANY_VALUE(a) > 1;",
				ExpectedErr: sql.ErrColumnNotFound,
			},
			{
				Query:       "SELECT ANY_VALUE(a) OVER () FROM t;",
				ExpectedErr: sql.ErrSyntaxError,
				Dialect:     "mysql",
			},
			{
				Query:    "SELECT ANY_VALUE(active), COUNT(*) FROM t1 GROUP BY active;",
				Expected: []sql.Row{{1, 2}, {0, 1}},
			},
			{
				Query:    "SELECT ANY_VALUE(status) AS s FROM t1 GROUP BY active HAVING s > 15 ORDER BY s;",
				Expected: []sql.Row{{20}},
			},
			{
				Query:       "SELECT active, status AS s FROM t1 GROUP BY active ORDER BY s;",
				ExpectedErr: analyzererrors.ErrValidationGroupBy,
			},
		},
	},
	{
		Name: "Scalar subqueries in grouped SELECT list with ONLY_FULL_GROUP_BY",
		SetUpScript: []string{
			"CREATE TABLE t1 (id INT PRIMARY KEY, active INT, status INT);",
			"INSERT INTO t1 VALUES (1, 1, 10), (2, 0, 20), (3, 1, 30);",
			"CREATE TABLE l(id INT, k INT);",
			"CREATE TABLE r(id INT, k INT);",
			"INSERT INTO l VALUES (1, 10), (2, 20);",
			"INSERT INTO r VALUES (1, 10), (3, 20);",
		},
		Assertions: []ScriptTestAssertion{
			{
				Query:    "SELECT (SELECT 1 FROM t1 LIMIT 1) AS s FROM t1 GROUP BY active;",
				Expected: []sql.Row{{int8(1)}, {int8(1)}},
			},
			{
				Query:    "SELECT (SELECT MAX(t9.id) FROM t1 AS t9 WHERE t9.active = t8.active) AS s FROM t1 AS t8 GROUP BY t8.active;",
				Expected: []sql.Row{{3}, {2}},
			},
			{
				Query:       "SELECT (SELECT MAX(t9.id) FROM t1 AS t9 WHERE t9.status = t8.status) AS s FROM t1 AS t8 GROUP BY t8.active;",
				ExpectedErr: analyzererrors.ErrValidationGroupBy,
			},
			{
				Query:    "SELECT COALESCE((SELECT 1 FROM t1 LIMIT 1), 0) AS s FROM t1 GROUP BY active;",
				Expected: []sql.Row{{int8(1)}, {int8(1)}},
			},
			{
				Query:    "SELECT active FROM t1 GROUP BY active ORDER BY (SELECT 1 FROM t1 LIMIT 1), active;",
				Expected: []sql.Row{{0}, {1}},
			},
			{
				Query:    "SELECT active FROM t1 GROUP BY active ORDER BY (SELECT MAX(t9.id) FROM t1 AS t9 WHERE t9.active = t1.active);",
				Expected: []sql.Row{{0}, {1}},
			},
			{
				Query:       "SELECT active FROM t1 GROUP BY active ORDER BY (SELECT MAX(t9.id) FROM t1 AS t9 WHERE t9.status = t1.status);",
				ExpectedErr: analyzererrors.ErrValidationGroupByOrderBy,
			},
			{
				Query:    "SELECT COUNT(*), (SELECT 1 FROM t1 LIMIT 1) FROM t1;",
				Expected: []sql.Row{{3, int8(1)}},
			},
			{
				Query:       "SELECT COUNT(*), (SELECT MAX(t9.id) FROM t1 AS t9 WHERE t9.active = t1.active) FROM t1;",
				ExpectedErr: sql.ErrNonAggregatedColumnWithoutGroupBy,
			},
			{
				Query:    "SELECT ANY_VALUE(active), (SELECT MAX(t9.id) FROM t1 AS t9 WHERE t9.active = t1.active) FROM t1;",
				Expected: []sql.Row{{1, 3}, {0, 2}, {1, 3}},
			},
			{
				Query:       "SELECT COUNT(*), ANY_VALUE(active), (SELECT MAX(t9.id) FROM t1 AS t9 WHERE t9.active = t1.active) FROM t1;",
				ExpectedErr: sql.ErrNonAggregatedColumnWithoutGroupBy,
			},
			{
				Query:    "SELECT l.k, (SELECT MAX(r2.id) FROM r AS r2 WHERE r2.id = l.id) FROM l JOIN r ON l.k = r.k GROUP BY l.k, l.id;",
				Expected: []sql.Row{{10, 1}, {20, nil}},
			},
			{
				Query:       "SELECT l.k, (SELECT MAX(r2.id) FROM r AS r2 WHERE r2.id = r.id) FROM l JOIN r ON l.k = r.k GROUP BY l.k, l.id;",
				ExpectedErr: analyzererrors.ErrValidationGroupBy,
			},
		},
	},
	{
		Name:    "grouped correlated references depend on the outer primary key",
		Dialect: "mysql",
		SetUpScript: []string{
			"SET SESSION sql_mode='ONLY_FULL_GROUP_BY'",
			"CREATE TABLE teams (id INT PRIMARY KEY, name VARCHAR(50), region VARCHAR(50))",
			"CREATE TABLE members (id INT PRIMARY KEY, team_id INT, name VARCHAR(50), FOREIGN KEY (team_id) REFERENCES teams(id))",
			"INSERT INTO teams VALUES (1,'Alpha','East'),(2,'Beta','West')",
			"INSERT INTO members VALUES (101,1,'A'),(102,1,'B'),(201,2,'C')",
			"CREATE TABLE teams_no_key (id INT, name VARCHAR(50), region VARCHAR(50))",
			"INSERT INTO teams_no_key SELECT * FROM teams",
		},
		Assertions: []ScriptTestAssertion{
			{
				Query:    "SELECT t.id, t.name, COUNT(m.id), (SELECT COUNT(*) FROM members m2 WHERE m2.team_id = t.id) FROM teams t LEFT JOIN members m ON m.team_id = t.id GROUP BY t.id, t.name ORDER BY t.id",
				Expected: []sql.Row{{1, "Alpha", 2, 2}, {2, "Beta", 1, 1}},
			},
			{
				// Grouping by the primary key also determines the correlated region.
				Query:    "SELECT t.id, COUNT(m.id), (SELECT COUNT(*) FROM members m2 WHERE m2.team_id = t.id AND t.region = 'East') FROM teams t LEFT JOIN members m ON m.team_id = t.id GROUP BY t.id ORDER BY t.id",
				Expected: []sql.Row{{1, 2, 2}, {2, 1, 0}},
			},
			{
				// Without the key, region must be grouped explicitly.
				Query:       "SELECT t.id, COUNT(m.id), (SELECT COUNT(*) FROM members m2 WHERE m2.team_id = t.id AND t.region = 'East') FROM teams_no_key t LEFT JOIN members m ON m.team_id = t.id GROUP BY t.id ORDER BY t.id",
				ExpectedErr: analyzererrors.ErrValidationGroupBy,
			},
		},
	},
	{
		Name: "functional dependence without a primary key",
		SetUpScript: []string{
			"create table teams (id varchar(8) not null, name varchar(16));",
			"create table members (team_id varchar(8), role varchar(8));",
			"insert into teams values ('a', 'alpha'), ('b', 'bravo');",
			"insert into members values ('a', 'x'), ('a', 'y'), ('a', 'z'), ('b', 'x');",
		},
		Assertions: []ScriptTestAssertion{
			{
				// an expression without column references has one value per group
				Query:    "select curdate() is not null, count(*) from members",
				Expected: []sql.Row{{true, 4}},
			},
			{
				Query:    "select now() is not null, team_id, count(*) from members group by team_id order by team_id",
				Expected: []sql.Row{{true, "a", 3}, {true, "b", 1}},
			},
			{
				// a correlated subquery whose outer references are all grouped columns has one value per group
				Query:    "select t.name, count(*), (select count(*) from members where team_id = t.id) from teams t group by t.id, t.name order by t.name",
				Expected: []sql.Row{{"alpha", 1, 3}, {"bravo", 1, 1}},
			},
			{
				Query:       "select team_id, role, count(*) from members group by team_id",
				ExpectedErr: analyzererrors.ErrValidationGroupBy,
			},
			{
				Query:       "select role, count(*) from members",
				ExpectedErr: sql.ErrNonAggregatedColumnWithoutGroupBy,
			},
			{
				Query:       "select t.name, count(*), (select count(*) from members where team_id = t.id) from teams t group by t.name",
				ExpectedErr: analyzererrors.ErrValidationGroupBy,
			},
		},
	},
	{
		Name: "group by with rollup",
		// Postgres has no WITH ROLLUP modifier; it spells this GROUP BY ROLLUP (...).
		Dialect: "mysql",
		SetUpScript: []string{
			"create table r (id int primary key, a int, b int, c varchar(5));",
			"insert into r values (1,1,1,'x'),(2,1,2,'y'),(3,2,3,'x'),(4,null,4,'z'),(5,2,5,null);",
		},
		Assertions: []ScriptTestAssertion{
			{
				// The NULL group comes first and the super-aggregate row, also NULL, comes last.
				Query:           "select a, sum(b) from r group by a with rollup;",
				ExpectedColumns: sql.Schema{{Name: "a", Type: types.Int32}, {Name: "sum(b)", Type: types.MustCreateColumnDecimalType(32, 0)}},
				Expected:        []sql.Row{{nil, "4"}, {1, "3"}, {2, "8"}, {nil, "15"}},
			},
			{
				Query: "select a, c, count(*) from r group by a, c with rollup;",
				Expected: []sql.Row{
					{nil, "z", 1},
					{nil, nil, 1},
					{1, "x", 1},
					{1, "y", 1},
					{1, nil, 2},
					{2, nil, 1},
					{2, "x", 1},
					{2, nil, 2},
					{nil, nil, 5},
				},
			},
			{
				// Super-aggregate rows are computed from the input rows, so aggregates that can't be combined from
				// sub-totals are right too.
				Query: "select coalesce(cast(a as char), concat('c:', c)) as k, count(distinct c) n, group_concat(distinct c order by c) g from r group by k with rollup;",
				Expected: []sql.Row{
					{"1", 2, "x,y"},
					{"2", 1, "x"},
					{"c:z", 1, "z"},
					{nil, 3, "x,y,z"},
				},
			},
			{
				Query:           "select a, sum(b) s from r group by a with rollup having s > 4;",
				ExpectedColumns: sql.Schema{{Name: "a", Type: types.Int32}, {Name: "s", Type: types.MustCreateColumnDecimalType(32, 0)}},
				Expected:        []sql.Row{{2, "8"}, {nil, "15"}},
			},
			{
				Query:           "select a, sum(b) s from r group by 1 with rollup order by s desc;",
				ExpectedColumns: sql.Schema{{Name: "a", Type: types.Int32}, {Name: "s", Type: types.MustCreateColumnDecimalType(32, 0)}},
				Expected:        []sql.Row{{nil, "15"}, {2, "8"}, {nil, "4"}, {1, "3"}},
			},
			{
				// A filter on a grouping column must not be pushed below the rollup.
				Query:           "select * from (select a, sum(b) s from r group by a with rollup) t where a is null;",
				ExpectedColumns: sql.Schema{{Name: "a", Type: types.Int32}, {Name: "s", Type: types.MustCreateColumnDecimalType(32, 0)}},
				Expected:        []sql.Row{{nil, "4"}, {nil, "15"}},
			},
			{
				Query:           "select * from (select a, sum(b) s from r group by a with rollup) t where s > 5;",
				ExpectedColumns: sql.Schema{{Name: "a", Type: types.Int32}, {Name: "s", Type: types.MustCreateColumnDecimalType(32, 0)}},
				Expected:        []sql.Row{{2, "8"}, {nil, "15"}},
			},
			{
				Query:    "select a, count(*) from r where id > 100 group by a with rollup;",
				Expected: []sql.Row{},
			},
			{
				Query:    "select count(*) from r group by a with rollup;",
				Expected: []sql.Row{{1}, {2}, {2}, {5}},
			},
			{
				Query:           "select a, sum(b) from r group by a with rollup limit 2;",
				ExpectedColumns: sql.Schema{{Name: "a", Type: types.Int32}, {Name: "sum(b)", Type: types.MustCreateColumnDecimalType(32, 0)}},
				Expected:        []sql.Row{{nil, "4"}, {1, "3"}},
			},
			{
				Query:       "select a + 1, count(*) from r group by a + 1 with rollup;",
				ExpectedErr: sql.ErrUnsupportedFeature,
			},
		},
	},
	{
		// https://github.com/dolthub/dolt/issues/11504
		Name: "ORDER BY ordinal with DISTINCT and GROUP BY",
		SetUpScript: []string{
			"CREATE TABLE t (id INT PRIMARY KEY, a INT, e DOUBLE);",
			"INSERT INTO t VALUES (1, 1, 0.5), (2, 2, -1.5), (3, 4, 2.25), (4, 3, -2), (5, 1, 3.5), (6, 7, 0), (7, 2, 1e10), (8, 0, -0.25);",
		},
		Assertions: []ScriptTestAssertion{
			{
				Query:    "SELECT DISTINCT CEIL(SUM(e)) FROM t GROUP BY a ORDER BY 1 LIMIT 4;",
				Expected: []sql.Row{{-2}, {0}, {3}, {4}},
			},
			{
				Query:    "SELECT DISTINCT a, SUM(e) AS s FROM t GROUP BY a ORDER BY 2 DESC LIMIT 4;",
				Expected: []sql.Row{{2, 9999999998.5}, {1, 4.0}, {4, 2.25}, {7, 0.0}},
			},
			{
				Query:    "SELECT DISTINCT a, MAX(e) - MIN(e) FROM t GROUP BY a ORDER BY 2 DESC, 1 LIMIT 4;",
				Expected: []sql.Row{{2, 10000000001.5}, {1, 3.0}, {0, 0.0}, {3, 0.0}},
			},
			{
				Query:    "SELECT DISTINCT a + 1, COUNT(*) FROM t GROUP BY a + 1 ORDER BY 1 DESC, 2 LIMIT 4;",
				Expected: []sql.Row{{8, 1}, {5, 1}, {4, 1}, {3, 2}},
			},
			{
				Query:    "SELECT DISTINCT CEIL(a) FROM t GROUP BY a HAVING SUM(e) > 0 ORDER BY 1;",
				Expected: []sql.Row{{1}, {2}, {4}},
			},
		},
	},
}
