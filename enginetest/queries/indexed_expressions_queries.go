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
	gmstypes "github.com/dolthub/go-mysql-server/sql/types"
)

var IndexedExpressionsScriptTests = []ScriptTest{
	{
		Name: "filtering: IN list",
		SetUpScript: []string{
			"CREATE TABLE t (pk INT PRIMARY KEY, name VARCHAR(100))",
			"INSERT INTO t VALUES (1,'Alice'),(2,'BOB'),(3,'Carol')",
			"CREATE INDEX idx_lower ON t ((LOWER(name)))",
		},
		Assertions: []ScriptTestAssertion{
			{
				Query:           "SELECT pk FROM t WHERE LOWER(name) IN ('alice', 'bob', 'carol')",
				Expected:        []sql.Row{{1}, {2}, {3}},
				ExpectedIndexes: []string{"idx_lower"},
			},
		},
	},
	{
		Name: "filtering: all comparison operators, both orderings",
		SetUpScript: []string{
			"CREATE TABLE test (pk INT PRIMARY KEY, c1 INT);",
			"INSERT INTO test VALUES (1, 100), (2, 200);",
			"CREATE INDEX idx1 ON test ((C1*10));",
		},
		Assertions: []ScriptTestAssertion{
			{
				Query:           "SELECT pk FROM test WHERE C1*10 = 1000;",
				Expected:        []sql.Row{{1}},
				ExpectedIndexes: []string{"idx1"},
			},
			{
				Query:           "SELECT pk FROM test WHERE (c1*10) = 1000;",
				Expected:        []sql.Row{{1}},
				ExpectedIndexes: []string{"idx1"},
			},
			{
				Query:           "SELECT pk FROM test WHERE 1000 = (c1*10);",
				Expected:        []sql.Row{{1}},
				ExpectedIndexes: []string{"idx1"},
			},
			{
				Query:           "SELECT pk FROM test WHERE (c1*10) >= 1000;",
				Expected:        []sql.Row{{1}, {2}},
				ExpectedIndexes: []string{"idx1"},
			},
			{
				Query:           "SELECT pk FROM test WHERE 1000 <= (c1*10);",
				Expected:        []sql.Row{{1}, {2}},
				ExpectedIndexes: []string{"idx1"},
			},
			{
				Query:           "SELECT pk, c1*10 FROM test WHERE (c1*10) > 1;",
				Expected:        []sql.Row{{1, 1000}, {2, 2000}},
				ExpectedIndexes: []string{"idx1"},
			},
			{
				Query:           "SELECT pk, c1*10 FROM test WHERE 1 < (c1*10);",
				Expected:        []sql.Row{{1, 1000}, {2, 2000}},
				ExpectedIndexes: []string{"idx1"},
			},
			{
				Query:           "SELECT pk FROM test WHERE (c1*10) < 2000;",
				Expected:        []sql.Row{{1}},
				ExpectedIndexes: []string{"idx1"},
			},
			{
				Query:           "SELECT pk FROM test WHERE 2000 > (c1*10);",
				Expected:        []sql.Row{{1}},
				ExpectedIndexes: []string{"idx1"},
			},
			{
				Query:           "SELECT pk FROM test WHERE (c1*10) <= 1000;",
				Expected:        []sql.Row{{1}},
				ExpectedIndexes: []string{"idx1"},
			},
			{
				Query:           "SELECT pk FROM test WHERE 1000 >= (c1*10);",
				Expected:        []sql.Row{{1}},
				ExpectedIndexes: []string{"idx1"},
			},
			{
				Query:           "SELECT pk FROM test WHERE (c1*10) <=> 1000;",
				Expected:        []sql.Row{{1}},
				ExpectedIndexes: []string{"idx1"},
			},
			{
				Query:           "SELECT pk FROM test WHERE 1000 <=> (c1*10);",
				Expected:        []sql.Row{{1}},
				ExpectedIndexes: []string{"idx1"},
			},
			{
				// != uses the index via a not-equal range scan; both orderings are supported.
				Query:           "SELECT pk FROM test WHERE c1*10 != 1000;",
				Expected:        []sql.Row{{2}},
				ExpectedIndexes: []string{"idx1"},
			},
			{
				Query:           "SELECT pk FROM test WHERE 1000 != (c1*10);",
				Expected:        []sql.Row{{2}},
				ExpectedIndexes: []string{"idx1"},
			},
			{
				// Equivalent expression, but not syntactically identical. Current implementation
				// is expected NOT to match this to the functional index.
				Query:           "SELECT pk FROM test WHERE 10*c1 = 1000;",
				Expected:        []sql.Row{{1}},
				ExpectedIndexes: []string{},
			},
			{
				// Equivalent expression, but not syntactically identical. Current implementation
				// is expected NOT to match this to the functional index.
				Query:           "SELECT pk FROM test WHERE (c1*5)*2 = 1000;",
				Expected:        []sql.Row{{1}},
				ExpectedIndexes: []string{},
			},
			{
				// Equivalent expression, but not syntactically identical. Current implementation
				// is expected NOT to match this to the functional index.
				Query:           "SELECT pk FROM test WHERE c1*10+0 = 1000;",
				Expected:        []sql.Row{{1}},
				ExpectedIndexes: []string{},
			},
		},
	},
	{
		Name: "filtering: IS NULL, IS NOT NULL, NULL-safe equality",
		SetUpScript: []string{
			"CREATE TABLE test (pk INT PRIMARY KEY, c1 INT);",
			"INSERT INTO test VALUES (1, NULL), (2, NULL), (3, 100);",
			"CREATE INDEX idx1 ON test ((c1*10));",
		},
		Assertions: []ScriptTestAssertion{
			{
				Query:           "SELECT pk FROM test WHERE c1*10 IS NULL ORDER BY pk;",
				Expected:        []sql.Row{{1}, {2}},
				ExpectedIndexes: []string{"idx1"},
			},
			{
				Query:           "SELECT pk FROM test WHERE c1*10 IS NOT NULL ORDER BY pk;",
				Expected:        []sql.Row{{3}},
				ExpectedIndexes: []string{"idx1"},
			},
			{
				Query:           "SELECT pk FROM test WHERE (c1*10) <=> NULL ORDER BY pk;",
				Expected:        []sql.Row{{1}, {2}},
				ExpectedIndexes: []string{"idx1"},
			},
			{
				Query:           "SELECT pk FROM test WHERE NULL <=> (c1*10) ORDER BY pk;",
				Expected:        []sql.Row{{1}, {2}},
				ExpectedIndexes: []string{"idx1"},
			},
			{
				Query:           "SELECT pk FROM test WHERE (c1*10) <=> 1000;",
				Expected:        []sql.Row{{3}},
				ExpectedIndexes: []string{"idx1"},
			},
			{
				Query:           "SELECT pk FROM test WHERE 1000 <=> (c1*10);",
				Expected:        []sql.Row{{3}},
				ExpectedIndexes: []string{"idx1"},
			},
			{
				Query:           "SELECT pk FROM test WHERE c1*10 = 1000;",
				Expected:        []sql.Row{{3}},
				ExpectedIndexes: []string{"idx1"},
			},
			{
				Query:    "UPDATE test SET c1 = NULL WHERE pk = 3;",
				Expected: []sql.Row{{gmstypes.OkResult{RowsAffected: 1, Info: plan.UpdateInfo{Matched: 1, Updated: 1}}}},
			},
			{
				Query:           "SELECT pk FROM test WHERE c1*10 IS NULL ORDER BY pk;",
				Expected:        []sql.Row{{1}, {2}, {3}},
				ExpectedIndexes: []string{"idx1"},
			},
			{
				Query:    "UPDATE test SET c1 = 101 WHERE pk = 1;",
				Expected: []sql.Row{{gmstypes.OkResult{RowsAffected: 1, Info: plan.UpdateInfo{Matched: 1, Updated: 1}}}},
			},
			{
				Query:           "SELECT pk FROM test WHERE c1*10 = 1010;",
				Expected:        []sql.Row{{1}},
				ExpectedIndexes: []string{"idx1"},
			},
		},
	},
	{
		Name: "filtering: LOWER function",
		SetUpScript: []string{
			"CREATE TABLE people (pk INT PRIMARY KEY, name VARCHAR(100));",
			"INSERT INTO people VALUES (1, 'Alice'), (2, 'ALICE'), (3, 'Bob'), (4, NULL);",
			"CREATE INDEX idx1 ON people ((LOWER(name)));",
		},
		Assertions: []ScriptTestAssertion{
			{
				Query:           "SELECT pk FROM people WHERE LOWER(name) = 'alice' ORDER BY pk;",
				Expected:        []sql.Row{{1}, {2}},
				ExpectedIndexes: []string{"idx1"},
			},
			{
				Query:           "SELECT pk FROM people WHERE LOWER(name) IS NULL;",
				Expected:        []sql.Row{{4}},
				ExpectedIndexes: []string{"idx1"},
			},
			{
				// NOTE: as in MySQL, functional indexes are not used for projection values
				Query:           "SELECT pk, LOWER(name) FROM people ORDER BY pk;",
				Expected:        []sql.Row{{1, "alice"}, {2, "alice"}, {3, "bob"}, {4, nil}},
				ExpectedIndexes: nil,
			},
		},
	},
	{
		Name: "filtering: multi-column functional expression",
		SetUpScript: []string{
			"CREATE TABLE test (pk INT PRIMARY KEY, c1 INT, c2 INT);",
			"INSERT INTO test VALUES (1, 10, 20), (2, 30, 40);",
			"CREATE UNIQUE INDEX idx1 ON test (((c1+c2)*10));",
		},
		Assertions: []ScriptTestAssertion{
			{
				Query:           "SELECT pk FROM test WHERE (c1+c2)*10 = 300;",
				Expected:        []sql.Row{{1}},
				ExpectedIndexes: []string{"idx1"},
			},
			{
				Query:           "SELECT pk FROM test WHERE (c1+c2)*10 = 700;",
				Expected:        []sql.Row{{2}},
				ExpectedIndexes: []string{"idx1"},
			},
		},
	},
	{
		Name: "joins: arithmetic expression",
		SetUpScript: []string{
			"CREATE TABLE test (pk INT PRIMARY KEY, c1 INT);",
			// NOTE: For the indexed access plan to be chosen, we need to populate enough test data
			"INSERT INTO test VALUES (1, 100), (2, 200), (3, -3), (4, -4), (5, -5), (6, -6), (7, -7), (8, -8), (9, -9), (10, -10), (11, -11), (12, -12), (13, -13), (14, -14), (15, -15), (16, -16), (17, -17), (18, -18), (19, -19), (20, -20), (21, -21), (22, -22), (23, -23), (24, -24), (25, -25), (26, -26), (27, -27), (28, -28), (29, -29);",

			// NOTE: The index must be unique in order for it to be used for strict lookups
			"CREATE UNIQUE INDEX idx1 ON test ((C1*10));",

			"CREATE TABLE t2 (t2pk INT PRIMARY KEY, t2c1 INT);",
			"INSERT INTO t2 VALUES (1, 1000), (2, -1), (3, -1), (4, -1), (5, -1), (6, -1), (7, -1), (8, -1), (9, -1), (10, -10);",
		},
		Assertions: []ScriptTestAssertion{
			{
				Query:           "SELECT /*+ LOOKUP_JOIN(test, t2) */ pk FROM test JOIN t2 ON (C1*10) = t2c1;",
				Expected:        []sql.Row{{1}},
				ExpectedIndexes: []string{"idx1"},
			},
			{
				Query:           "SELECT /*+ LOOKUP_JOIN(test, t2) */ pk FROM test JOIN t2 ON t2c1 = (c1*10);",
				Expected:        []sql.Row{{1}},
				ExpectedIndexes: []string{"idx1"},
			},
		},
	},
	{
		Name: "joins: LOWER() function expression",
		SetUpScript: []string{
			"CREATE TABLE test (pk INT PRIMARY KEY, c1 VARCHAR(100));",
			// NOTE: For the indexed access plan to be chosen, we need to populate enough test data for the
			//       lookup cost to be less than a hash join.
			"INSERT INTO test VALUES (1, 'ONE'), (2, 'TWO'), (3, 'THREE'), (4, 'FOUR'), (5, 'FIVE'), (6, 'SIX'), (7, 'SEVEN'), (8, 'EIGHT'), (9, 'NINE'), (10, 'TEN'), (11, 'ELEVEN'), (12, 'TWELVE'), (13, 'THIRTEEN'), (14, 'FOURTEEN'), (15, 'FIFTEEN'), (16, 'SIXTEEN'), (17, 'SEVENTEEN'), (18, 'EIGHTEEN'), (19, 'NINETEEN'), (20, 'TWENTY'), (21, 'TWENTY-ONE'), (22, 'TWENTY-TWO'), (23, 'TWENTY-THREE'), (24, 'TWENTY-FOUR'), (25, 'TWENTY-FIVE'), (26, 'TWENTY-SIX'), (27, 'TWENTY-SEVEN'), (28, 'TWENTY-EIGHT'), (29, 'TWENTY-NINE'), (30, 'THIRTY');",

			// NOTE: The index must be unique in order for it to be used for strict lookups
			"CREATE UNIQUE INDEX idx1 ON test ((LOWER(c1)));",

			"CREATE TABLE t2 (pk INT PRIMARY KEY, c1 VARCHAR(100));",
			"INSERT INTO t2 VALUES (1, 'one');",
		},
		Assertions: []ScriptTestAssertion{
			{
				Query:           "SELECT test.pk FROM test JOIN t2 ON lower(test.c1) = t2.c1;",
				Expected:        []sql.Row{{1}},
				ExpectedIndexes: []string{"idx1"},
			},
		},
	},
	{
		Name: "joins: expression with whitespace variations",
		SetUpScript: []string{
			"CREATE TABLE test (pk INT PRIMARY KEY, c1 INT);",
			// NOTE: For the indexed access plan to be chosen, we need to populate enough test data
			"INSERT INTO test VALUES (1, 100), (2, 200), (3, -3), (4, -4), (5, -5), (6, -6), (7, -7), (8, -8), (9, -9), (10, -10), (11, -11), (12, -12), (13, -13), (14, -14), (15, -15), (16, -16), (17, -17), (18, -18), (19, -19), (20, -20), (21, -21), (22, -22), (23, -23), (24, -24), (25, -25), (26, -26), (27, -27), (28, -28), (29, -29), (30, -30);",

			// NOTE: The index must be unique in order for it to be used for strict lookups in a lookup join
			"CREATE UNIQUE INDEX idx1 ON test ((c1*10));",

			"CREATE TABLE t2 (t2pk INT PRIMARY KEY, t2c1 INT);",
			"INSERT INTO t2 VALUES (1, 1000);",
		},
		Assertions: []ScriptTestAssertion{
			{
				Query:           "SELECT pk FROM test JOIN t2 ON (c1 * 10) = t2c1;",
				Expected:        []sql.Row{{1}},
				ExpectedIndexes: []string{"idx1"},
			},
		},
	},
	{
		Name: "joins: index used regardless of table order",
		SetUpScript: []string{
			"CREATE TABLE test (pk INT PRIMARY KEY, c1 INT);",
			"INSERT INTO test VALUES (1, 100), (2, 200), (3, 300), (4, 400), (5, 500), (6, 600), (7, 700), (8, 800), (9, 900), (10, 1000), (11, 1100), (12, 1200), (13, 1300), (14, 1400), (15, 1500), (16, 1600), (17, 1700), (18, 1800), (19, 1900), (20, 2000), (21, 2100), (22, 2200), (23, 2300), (24, 2400), (25, 2500), (26, 2600), (27, 2700), (28, 2800), (29, 2900), (30, 3000);",
			"CREATE UNIQUE INDEX idx1 ON test ((c1*10));",
			"CREATE TABLE t2 (id INT PRIMARY KEY, val INT);",
			"INSERT INTO t2 VALUES (1, 1000), (2, 3000), (3, 9999);",
		},
		Assertions: []ScriptTestAssertion{
			{
				Query:           "SELECT pk, id FROM test JOIN t2 ON c1*10 = val ORDER BY pk;",
				Expected:        []sql.Row{{1, 1}, {3, 2}},
				ExpectedIndexes: []string{"idx1"},
			},
			{
				Query:           "SELECT pk, id FROM t2 JOIN test ON val = c1*10 ORDER BY pk;",
				Expected:        []sql.Row{{1, 1}, {3, 2}},
				ExpectedIndexes: []string{"idx1"},
			},
		},
	},
	{
		Name: "joins: three table join",
		SetUpScript: []string{
			// NOTE: Need about 30 rows before lookup join becomes the best join plan
			"CREATE TABLE t1 (pk INT PRIMARY KEY, c1 INT, payload VARCHAR(20));",
			"INSERT INTO t1 VALUES (1, 100, 'a'), (2, 200, 'b'), (3, 300, 'c'), (4, 400, 'd'), (5, 500, 'e'), (6, 600, 'f'), (7, 700, 'g'), (8, 800, 'h'), (9, 900, 'i'), (10, 1000, 'j'), (11, 1100, 'k'), (12, 1200, 'l'), (13, 1300, 'm'), (14, 1400, 'n'), (15, 1500, 'o'), (16, 1600, 'p'), (17, 1700, 'q'), (18, 1800, 'r'), (19, 1900, 's'), (20, 2000, 't'), (21, 2100, 'u'), (22, 2200, 'v'), (23, 2300, 'w'), (24, 2400, 'x'), (25, 2500, 'y'), (26, 2600, 'z'), (27, 2700, 'aa'), (28, 2800, 'bb'), (29, 2900, 'cc'), (30, 3000, 'dd'), (31, 3100, 'ee'), (32, 3200, 'ff');",
			"CREATE UNIQUE INDEX idx_expr ON t1 ((c1*10));",

			"CREATE TABLE t2 (pk INT PRIMARY KEY, expr_val INT, category_id INT);",
			"INSERT INTO t2 VALUES (1, 1000, 10), (2, 3000, 10), (3, 8000, 20), (4, 12345, 30);",
			"CREATE INDEX idx_expr_val ON t2 (expr_val);",
			"CREATE INDEX idx_category_id ON t2 (category_id);",

			"CREATE TABLE t3 (pk INT PRIMARY KEY, category_id INT, label VARCHAR(20));",
			"INSERT INTO t3 VALUES (1, 10, 'keep'), (2, 20, 'keep'), (3, 30, 'drop');",
			"CREATE INDEX idx_category ON t3 (category_id);",
		},
		Assertions: []ScriptTestAssertion{
			{
				Query: `
				SELECT t1.pk, t2.pk, t3.label
				FROM t1
				JOIN t2 ON t1.c1*10 = t2.expr_val
				JOIN t3 ON t2.category_id = t3.category_id
				WHERE t3.label = 'keep'
				ORDER BY t1.pk
			`,
				Expected: []sql.Row{
					{1, 1, "keep"},
					{3, 2, "keep"},
					{8, 3, "keep"},
				},
				ExpectedIndexes: []string{"idx_category_id", "idx_category", "idx_expr"},
			},
		},
	},
	{
		Name: "joins: multiple expressions mixed with a plain column, all three key parts bound by the join condition",
		SetUpScript: []string{
			"CREATE TABLE test (pk INT PRIMARY KEY, c1 INT, c2 INT, c3 INT);",
			// NOTE: For the indexed access plan to be chosen, we need to populate enough test data
			"INSERT INTO test VALUES (1, 100, 1, 100), (2, 200, 2, 200), (3, 300, 3, 300), (4, 400, 4, 400), (5, 500, 5, 500), (6, 600, 6, 600), (7, 700, 7, 700), (8, 800, 8, 800), (9, 900, 9, 900), (10, 1000, 10, 1000), (11, 1100, 11, 1100), (12, 1200, 12, 1200), (13, 1300, 13, 1300), (14, 1400, 14, 1400), (15, 1500, 15, 1500), (16, 1600, 16, 1600), (17, 1700, 17, 1700), (18, 1800, 18, 1800), (19, 1900, 19, 1900), (20, 2000, 20, 2000), (21, 2100, 21, 2100), (22, 2200, 22, 2200), (23, 2300, 23, 2300), (24, 2400, 24, 2400), (25, 2500, 25, 2500), (26, 2600, 26, 2600), (27, 2700, 27, 2700), (28, 2800, 28, 2800), (29, 2900, 29, 2900), (30, 3000, 30, 3000);",

			// NOTE: The index must be unique in order for it to be used for strict lookups in a join
			"CREATE UNIQUE INDEX idx1 ON test ((c1*10), c2, (c3*10));",

			"CREATE TABLE t2 (t2pk INT PRIMARY KEY, a INT, b INT, c INT);",
			"INSERT INTO t2 VALUES (1, 1000, 1, 1000);",
		},
		Assertions: []ScriptTestAssertion{
			{
				Query:           "SELECT /*+ LOOKUP_JOIN(test, t2) */ pk FROM test JOIN t2 ON (c1*10) = a AND c2 = b AND (c3*10) = c;",
				Expected:        []sql.Row{{1}},
				ExpectedIndexes: []string{"idx1"},
			},
			{
				Query:           "SELECT /*+ LOOKUP_JOIN(test, t2) */ pk FROM test JOIN t2 ON (c3*10) = c AND a = (c1*10) AND c2 = b;",
				Expected:        []sql.Row{{1}},
				ExpectedIndexes: []string{"idx1"},
			},
		},
	},
	{
		Name: "joins: multiple expressions with no plain column in the composite key, used in join condition",
		SetUpScript: []string{
			"CREATE TABLE test (pk INT PRIMARY KEY, c1 INT, c2 INT);",
			// NOTE: For the indexed access plan to be chosen, we need to populate enough test data
			"INSERT INTO test VALUES (1, 1, 51), (2, 2, 52), (3, 3, 53), (4, 4, 54), (5, 5, 55), (6, 6, 56), (7, 7, 57), (8, 8, 58), (9, 9, 59), (10, 10, 60), (11, 11, 61), (12, 12, 62), (13, 13, 63), (14, 14, 64), (15, 15, 65), (16, 16, 66), (17, 17, 67), (18, 18, 68), (19, 19, 69), (20, 20, 70), (21, 21, 71), (22, 22, 72), (23, 23, 73), (24, 24, 74), (25, 25, 75), (26, 26, 76), (27, 27, 77), (28, 28, 78), (29, 29, 79), (30, 30, 80);",

			// NOTE: The index must be unique in order for it to be used for strict lookups in a join
			"CREATE UNIQUE INDEX idx1 ON test ((c1+c2), (c1*c2));",

			"CREATE TABLE t2 (t2pk INT PRIMARY KEY, a INT, b INT);",
			"INSERT INTO t2 VALUES (1, 52, 51);",
		},
		Assertions: []ScriptTestAssertion{
			{
				Query:           "SELECT /*+ LOOKUP_JOIN(test, t2) */ pk FROM test JOIN t2 ON (c1+c2) = a AND (c1*c2) = b;",
				Expected:        []sql.Row{{1}},
				ExpectedIndexes: []string{"idx1"},
			},
		},
	},
	{
		Name: "joins: multiple expressions, index used regardless of table order",
		SetUpScript: []string{
			"CREATE TABLE test (pk INT PRIMARY KEY, c1 INT, c2 INT);",
			"INSERT INTO test VALUES (1, 100, 1), (2, 200, 2), (3, 300, 3), (4, 400, 4), (5, 500, 5), (6, 600, 6), (7, 700, 7), (8, 800, 8), (9, 900, 9), (10, 1000, 10), (11, 1100, 11), (12, 1200, 12), (13, 1300, 13), (14, 1400, 14), (15, 1500, 15), (16, 1600, 16), (17, 1700, 17), (18, 1800, 18), (19, 1900, 19), (20, 2000, 20), (21, 2100, 21), (22, 2200, 22), (23, 2300, 23), (24, 2400, 24), (25, 2500, 25), (26, 2600, 26), (27, 2700, 27), (28, 2800, 28), (29, 2900, 29), (30, 3000, 30);",
			"CREATE UNIQUE INDEX idx1 ON test ((c1*10), c2);",
			"CREATE TABLE t2 (id INT PRIMARY KEY, a INT, b INT);",
			"INSERT INTO t2 VALUES (1, 1000, 1), (2, 3000, 3), (3, 9999, 99);",
		},
		Assertions: []ScriptTestAssertion{
			{
				Query:           "SELECT pk, id FROM test JOIN t2 ON c1*10 = a AND c2 = b ORDER BY pk;",
				Expected:        []sql.Row{{1, 1}, {3, 2}},
				ExpectedIndexes: []string{"idx1"},
			},
			{
				Query:           "SELECT pk, id FROM t2 JOIN test ON a = c1*10 AND b = c2 ORDER BY pk;",
				Expected:        []sql.Row{{1, 1}, {3, 2}},
				ExpectedIndexes: []string{"idx1"},
			},
		},
	},
	{
		Name: "projections: non-covering queries; index remains correct after ALTER TABLE ADD COLUMN",
		SetUpScript: []string{
			"CREATE TABLE test (pk INT PRIMARY KEY, c1 INT);",
			"INSERT INTO test VALUES (1, 100), (2, 200);",

			// NOTE: The index must be unique in order for it to be used for strict lookups in a join
			"CREATE UNIQUE INDEX idx1 ON test ((c1*10));",

			"CREATE TABLE t2 (t2pk INT PRIMARY KEY, t2c1 INT);",
			"INSERT INTO t2 VALUES (1, 1000);",
		},
		Assertions: []ScriptTestAssertion{
			{
				// Alter the table to add a column AFTER the system hidden column so we can
				// test that we still pull the values out of the row correctly when there
				// is a system hidden column before the field location.
				Query:    "ALTER TABLE test ADD COLUMN c2 INT;",
				Expected: []sql.Row{{gmstypes.NewOkResult(0)}},
			},
			{
				Query: "SELECT * FROM test;",
				Expected: []sql.Row{
					{1, 100, nil},
					{2, 200, nil},
				},
			},
			{
				Query:    "INSERT INTO test VALUES (1000, 101, 201);",
				Expected: []sql.Row{{gmstypes.NewOkResult(1)}},
			},
			{
				Query: "SELECT * FROM test;",
				Expected: []sql.Row{
					{1, 100, nil},
					{2, 200, nil},
					{1000, 101, 201},
				},
			},
			{
				// When we have a filter predicate that matches the function expression in
				// our index, we expect the index to be used to execute the query.
				Query:           "SELECT pk FROM test WHERE c1*10 = 1000;",
				Expected:        []sql.Row{{1}},
				ExpectedIndexes: []string{"idx1"},
			},
			{
				// We're projecting the indexed expression, but we don't use the index, because either the
				// table or the index needs to be scanned, so we just use the table. This matches MySQL's
				// behavior, where it doesn't use indexed expressions for projection values.
				Query:    "SELECT pk, c1*10 FROM test;",
				Expected: []sql.Row{{1, 1000}, {2, 2000}, {1000, 1010}},
			},
		},
	},
	{
		Name: "sorting: indexed expression used for sort",
		SetUpScript: []string{
			"CREATE TABLE test (pk INT PRIMARY KEY, c1 INT);",
			"INSERT INTO test VALUES (1, 20), (2, 10), (3, 30);",
			"CREATE INDEX idx1 ON test ((c1*10));",
		},
		Assertions: []ScriptTestAssertion{
			{
				// TODO: We don't currently use the secondary index for sort order, but this is an
				//       optimization we could add in the future.
				Skip:            true,
				Query:           "SELECT pk, c1*10 FROM test ORDER BY c1*10;",
				ExpectedIndexes: []string{"idx1"},
			},
		},
	},
	{
		Name: "index maintenance: secondary index kept in sync with INSERT/UPDATE/DELETE",
		SetUpScript: []string{
			"CREATE TABLE test (pk INT PRIMARY KEY, c1 INT, c2 INT);",
			"CREATE UNIQUE INDEX idx1 ON test ((c1*10));",
			"INSERT INTO test VALUES (1, 100, 5), (2, 200, 6);",
		},
		Assertions: []ScriptTestAssertion{
			{
				Query:           "SELECT pk FROM test WHERE c1*10 = 1000;",
				Expected:        []sql.Row{{1}},
				ExpectedIndexes: []string{"idx1"},
			},
			{
				Query:    "UPDATE test SET c1 = 101 WHERE pk = 1;",
				Expected: []sql.Row{{gmstypes.OkResult{RowsAffected: 1, Info: plan.UpdateInfo{Matched: 1, Updated: 1}}}},
			},
			{
				Query:           "SELECT pk FROM test WHERE c1*10 = 1000;",
				Expected:        []sql.Row{},
				ExpectedIndexes: []string{"idx1"},
			},
			{
				Query:           "SELECT pk FROM test WHERE c1*10 = 1010;",
				Expected:        []sql.Row{{1}},
				ExpectedIndexes: []string{"idx1"},
			},
			{
				Query:    "UPDATE test SET c2 = 999 WHERE pk = 1;",
				Expected: []sql.Row{{gmstypes.OkResult{RowsAffected: 1, Info: plan.UpdateInfo{Matched: 1, Updated: 1}}}},
			},
			{
				Query:           "SELECT pk FROM test WHERE c1*10 = 1010;",
				Expected:        []sql.Row{{1}},
				ExpectedIndexes: []string{"idx1"},
			},
			{
				Query:    "DELETE FROM test WHERE pk = 1;",
				Expected: []sql.Row{{gmstypes.NewOkResult(1)}},
			},
			{
				Query:           "SELECT pk FROM test WHERE c1*10 = 1010;",
				Expected:        []sql.Row{},
				ExpectedIndexes: []string{"idx1"},
			},
		},
	},
	{
		Name: "DML filtering: UPDATE and DELETE with expression in WHERE clause",
		SetUpScript: []string{
			"CREATE TABLE test (pk INT PRIMARY KEY, c1 INT, c2 INT);",
			"INSERT INTO test VALUES (1, 100, 0), (2, 200, 0), (3, 300, 0);",
			"CREATE UNIQUE INDEX idx1 ON test ((c1*10));",
		},
		Assertions: []ScriptTestAssertion{
			{
				Query:           "UPDATE test SET c2 = 7 WHERE c1*10 = 1000;",
				Expected:        []sql.Row{{gmstypes.OkResult{RowsAffected: 1, Info: plan.UpdateInfo{Matched: 1, Updated: 1}}}},
				ExpectedIndexes: []string{"idx1"},
			},
			{
				Query:    "SELECT pk, c2 FROM test ORDER BY pk;",
				Expected: []sql.Row{{1, 7}, {2, 0}, {3, 0}},
			},
			{
				Query:           "DELETE FROM test WHERE c1*10 = 2000;",
				Expected:        []sql.Row{{gmstypes.NewOkResult(1)}},
				ExpectedIndexes: []string{"idx1"},
			},
			{
				Query:    "SELECT pk FROM test ORDER BY pk;",
				Expected: []sql.Row{{1}, {3}},
			},
		},
	},
	{
		Name: "constraints: UNIQUE index enforces constraint on expression result",
		SetUpScript: []string{
			"CREATE TABLE test (pk INT PRIMARY KEY, c1 INT);",
			"CREATE UNIQUE INDEX idx1 ON test ((c1*10));",
			"INSERT INTO test VALUES (1, 100);",
		},
		Assertions: []ScriptTestAssertion{
			{
				Query:          "INSERT INTO test VALUES (2, 100);",
				ExpectedErrStr: "duplicate unique key given: [1000]",
			},
			{
				Query:          "INSERT INTO test VALUES (2, 100), (3, 101);",
				ExpectedErrStr: "duplicate unique key given: [1000]",
			},
			{
				Query:    "INSERT INTO test VALUES (2, 101);",
				Expected: []sql.Row{{gmstypes.NewOkResult(1)}},
			},
			{
				Query:          "UPDATE test SET c1 = 101 WHERE pk = 1;",
				ExpectedErrStr: "duplicate unique key given: [1010]",
			},
		},
	},
	{
		Name: "constraints: UNIQUE index allows multiple NULLs",
		SetUpScript: []string{
			"CREATE TABLE test (pk INT PRIMARY KEY, c1 INT);",
			"CREATE UNIQUE INDEX idx1 ON test ((c1*10));",
		},
		Assertions: []ScriptTestAssertion{
			{
				// MySQL allows multiple NULLs in a UNIQUE index because NULL != NULL.
				// The functional index must preserve this semantics.
				Query:    "INSERT INTO test VALUES (1, NULL), (2, NULL), (3, NULL);",
				Expected: []sql.Row{{gmstypes.NewOkResult(3)}},
			},
			{
				Query:           "SELECT pk FROM test WHERE c1*10 IS NULL ORDER BY pk;",
				Expected:        []sql.Row{{1}, {2}, {3}},
				ExpectedIndexes: []string{"idx1"},
			},
			{
				// Non-NULL values still trigger the uniqueness constraint.
				Query:          "INSERT INTO test VALUES (4, 100), (5, 100);",
				ExpectedErrStr: "duplicate unique key given: [1000]",
			},
		},
	},
	{
		Name: "constraints: CHECK constraints enforced and droppable alongside a functional index",
		SetUpScript: []string{
			"CREATE TABLE parent (pk INT PRIMARY KEY);",
			"INSERT INTO parent VALUES (1);",
			"CREATE TABLE test (pk INT PRIMARY KEY, c1 INT, c2 INT, CONSTRAINT chk1 CHECK (c1 > 0), UNIQUE KEY uk1 (c2));",
			"CREATE INDEX idx1 ON test ((c2*10));",
			"INSERT INTO test VALUES (1, 1, 1);",
		},
		Assertions: []ScriptTestAssertion{
			{
				Query:       "INSERT INTO test VALUES (2, -1, 2);",
				ExpectedErr: sql.ErrCheckConstraintViolated,
			},
			{
				Query:       "UPDATE test SET c1 = -1 WHERE pk = 1;",
				ExpectedErr: sql.ErrCheckConstraintViolated,
			},
			{
				Query:       "INSERT INTO test VALUES (1, 1, 1) ON DUPLICATE KEY UPDATE c1 = -1;",
				ExpectedErr: sql.ErrCheckConstraintViolated,
			},
			{
				Query:       "ALTER TABLE test ADD CONSTRAINT chk2 CHECK (c1 > 5);",
				ExpectedErr: sql.ErrCheckConstraintViolated,
			},
			{
				Query:    "ALTER TABLE test ADD CONSTRAINT fk1 FOREIGN KEY (c1) REFERENCES parent (pk);",
				Expected: []sql.Row{{gmstypes.NewOkResult(0)}},
			},
			{
				Query:    "ALTER TABLE test DROP CONSTRAINT fk1;",
				Expected: []sql.Row{{gmstypes.NewOkResult(0)}},
			},
			{
				Query:    "ALTER TABLE test DROP CONSTRAINT uk1;",
				Expected: []sql.Row{{gmstypes.NewOkResult(0)}},
			},
			{
				Query:            "ALTER TABLE test DROP CHECK chk1;",
				SkipResultsCheck: true,
			},
			{
				Query:    "INSERT INTO test VALUES (2, -1, 2);",
				Expected: []sql.Row{{gmstypes.NewOkResult(1)}},
			},
		},
	},
	{
		Dialect: "mysql",
		Name:    "constraints: CHECK constraints shown by SHOW CREATE TABLE alongside a functional index",
		SetUpScript: []string{
			"CREATE TABLE test (pk INT PRIMARY KEY, c1 INT, CONSTRAINT chk1 CHECK (c1 > 0));",
			"CREATE INDEX idx1 ON test ((c1*10));",
		},
		Assertions: []ScriptTestAssertion{
			{
				Query: "SHOW CREATE TABLE test;",
				Expected: []sql.Row{
					{
						"test",
						"CREATE TABLE `test` (\n" +
							"  `pk` int NOT NULL,\n" +
							"  `c1` int,\n" +
							"  PRIMARY KEY (`pk`),\n" +
							"  KEY `idx1` (((c1 * 10))),\n" +
							"  CONSTRAINT `chk1` CHECK ((`c1` > 0))\n" +
							") ENGINE=InnoDB DEFAULT CHARSET=utf8mb4 COLLATE=utf8mb4_0900_bin"},
				},
			},
		},
	},
	{
		Name: "DDL: DROP INDEX removes hidden system column",
		SetUpScript: []string{
			"CREATE TABLE test (pk INT PRIMARY KEY, c1 INT);",
			"INSERT INTO test VALUES (1, 100), (2, 200);",
			"CREATE UNIQUE INDEX idx1 ON test ((c1*10));",
		},
		Assertions: []ScriptTestAssertion{
			{
				// Assert that the system hidden column exists before dropping the index
				Query: "SHOW EXTENDED COLUMNS FROM test;",
				Expected: []sql.Row{
					{"pk", "int", "NO", "PRI", nil, ""},
					{"c1", "int", "YES", "", nil, ""},
					{"!hidden!idx1!0!0", "bigint", "YES", "UNI", nil, "VIRTUAL GENERATED"},
				},
			},
			{
				// Drop the index, which should remove the system hidden column
				Query:    "DROP INDEX idx1 ON test;",
				Expected: []sql.Row{{gmstypes.NewOkResult(0)}},
			},
			{
				// Assert that the system hidden column has been removed
				Query: "SHOW EXTENDED COLUMNS FROM test;",
				Expected: []sql.Row{
					{"pk", "int", "NO", "PRI", nil, ""},
					{"c1", "int", "YES", "", nil, ""},
				},
			},
		},
	},
	{
		Name: "DDL: create/drop/recreate index lifecycle",
		SetUpScript: []string{
			"CREATE TABLE test (pk INT PRIMARY KEY, c1 INT);",
			"INSERT INTO test VALUES (1, 100), (2, 200);",
		},
		Assertions: []ScriptTestAssertion{
			{
				Query:    "CREATE INDEX idx1 ON test ((c1*10));",
				Expected: []sql.Row{{gmstypes.NewOkResult(0)}},
			},
			{
				Query:    "DROP INDEX idx1 ON test;",
				Expected: []sql.Row{{gmstypes.NewOkResult(0)}},
			},
			{
				Query:    "CREATE INDEX idx1 ON test ((c1*10));",
				Expected: []sql.Row{{gmstypes.NewOkResult(0)}},
			},
			{
				Query: "SHOW EXTENDED COLUMNS FROM test;",
				Expected: []sql.Row{
					{"pk", "int", "NO", "PRI", nil, ""},
					{"c1", "int", "YES", "", nil, ""},
					{"!hidden!idx1!0!0", "bigint", "YES", "MUL", nil, "VIRTUAL GENERATED"},
				},
			},
			{
				Query:           "SELECT pk FROM test WHERE c1*10 = 1000;",
				Expected:        []sql.Row{{1}},
				ExpectedIndexes: []string{"idx1"},
			},
		},
	},
	{
		Name: "DDL: RENAME COLUMN blocked by functional index dependency",
		SetUpScript: []string{
			"CREATE TABLE test (pk INT PRIMARY KEY, c1 INT);",
			"INSERT INTO test VALUES (1, 100), (2, 200);",
			"CREATE UNIQUE INDEX idx1 ON test ((c1*10));",
		},
		Assertions: []ScriptTestAssertion{
			{
				Query:          "ALTER TABLE test RENAME COLUMN c1 TO c1_new;",
				ExpectedErrStr: "Column 'c1' has a functional index dependency and cannot be dropped or renamed.",
			},
		},
	},
	{
		Name: "DDL: DROP COLUMN blocked by functional index dependency",
		SetUpScript: []string{
			"CREATE TABLE test (pk INT PRIMARY KEY, c1 INT);",
			"CREATE INDEX idx1 ON test ((c1*10));",
		},
		Assertions: []ScriptTestAssertion{
			{
				Query:          "ALTER TABLE test DROP COLUMN c1;",
				ExpectedErrStr: "Column 'c1' has a functional index dependency and cannot be dropped or renamed.",
			},
		},
	},
	{
		Name: "DDL: functional index expressions may not contain subqueries, variables, or non-deterministic functions",
		SetUpScript: []string{
			"CREATE TABLE test (pk INT PRIMARY KEY, c1 INT);",
			"CREATE TABLE other (pk INT PRIMARY KEY);",
			"INSERT INTO test VALUES (1, 10), (2, 20);",
			"SET @x = 1;",
		},
		Assertions: []ScriptTestAssertion{
			{
				// A subquery reading the indexed table would recurse without bound when resolving the hidden column.
				Query:          "CREATE INDEX idx1 ON test (((SELECT 1 FROM test sq)));",
				ExpectedErrStr: "Expression of functional index 'idx1' contains a disallowed function.",
			},
			{
				Query:       "CREATE INDEX idx1 ON test (((SELECT 1 FROM other)));",
				ExpectedErr: sql.ErrFunctionalIndexFunctionNotAllowed,
			},
			{
				Query:       "CREATE INDEX idx1 ON test (((SELECT 1)));",
				ExpectedErr: sql.ErrFunctionalIndexFunctionNotAllowed,
			},
			{
				Query:       "CREATE INDEX idx1 ON test ((abs((SELECT 1)) + c1));",
				ExpectedErr: sql.ErrFunctionalIndexFunctionNotAllowed,
			},
			{
				Query:       "ALTER TABLE test ADD INDEX idx1 (((SELECT 1 FROM test sq)));",
				ExpectedErr: sql.ErrFunctionalIndexFunctionNotAllowed,
				// ALTER TABLE ... ADD INDEX is MySQL syntax.
				Dialect: "mysql",
			},
			{
				Query:       "ALTER TABLE test ADD INDEX idx1 (c1, ((SELECT 1)));",
				ExpectedErr: sql.ErrFunctionalIndexFunctionNotAllowed,
				// ALTER TABLE ... ADD INDEX is MySQL syntax.
				Dialect: "mysql",
			},
			{
				Query:       "CREATE INDEX idx1 ON test ((@x + c1));",
				ExpectedErr: sql.ErrFunctionalIndexFunctionNotAllowed,
				// Postgres has no user variables.
				Dialect: "mysql",
			},
			{
				Query:       "CREATE INDEX idx1 ON test ((@@max_connections + c1));",
				ExpectedErr: sql.ErrFunctionalIndexFunctionNotAllowed,
				// Postgres has no @@ system variable syntax.
				Dialect: "mysql",
			},
			{
				Query:       "CREATE INDEX idx1 ON test ((rand() + c1));",
				ExpectedErr: sql.ErrFunctionalIndexFunctionNotAllowed,
			},
			{
				Query:       "CREATE INDEX idx1 ON test ((uuid()));",
				ExpectedErr: sql.ErrFunctionalIndexFunctionNotAllowed,
			},
			{
				Query:       "CREATE INDEX idx1 ON test ((get_lock('l', 0)));",
				ExpectedErr: sql.ErrFunctionalIndexFunctionNotAllowed,
			},
			{
				Query:       "CREATE TABLE test2 (pk INT PRIMARY KEY, c1 INT, INDEX idx1 ((rand())));",
				ExpectedErr: sql.ErrFunctionalIndexFunctionNotAllowed,
				// Index definitions inside CREATE TABLE are MySQL syntax.
				Dialect: "mysql",
			},
			{
				// Rejected statements must not leave behind an index or hidden column.
				Query:    "SHOW EXTENDED COLUMNS FROM test;",
				Expected: []sql.Row{{"pk", "int", "NO", "PRI", nil, ""}, {"c1", "int", "YES", "", nil, ""}},
			},
			{
				Query:    "SELECT * FROM test ORDER BY pk;",
				Expected: []sql.Row{{1, 10}, {2, 20}},
			},
			{
				Query:    "CREATE INDEX idx1 ON test ((abs(c1) + 1));",
				Expected: []sql.Row{{gmstypes.NewOkResult(0)}},
			},
		},
	},
	{
		Name: "system hidden columns: not accessible via any SQL operation",
		SetUpScript: []string{
			"CREATE TABLE test (pk INT PRIMARY KEY, c1 INT);",
			"INSERT INTO test VALUES (1, 100), (2, 200);",

			// NOTE: The index must be unique in order for it to be used for strict lookups
			"CREATE UNIQUE INDEX idx1 ON test ((c1*10));",

			"CREATE TABLE t2 (t2pk INT PRIMARY KEY, t2c1 INT);",
			"INSERT INTO t2 VALUES (1, 1000);",
		},
		Assertions: []ScriptTestAssertion{
			{
				// SHOW COLUMNS should NOT report hidden system columns
				Query: "SHOW COLUMNS FROM test;",
				Expected: []sql.Row{
					{"pk", "int", "NO", "PRI", nil, ""},
					{"c1", "int", "YES", "", nil, ""},
				},
			},
			{
				// SHOW EXTENDED COLUMNS should report hidden system columns
				Query: "SHOW EXTENDED COLUMNS FROM test;",
				Expected: []sql.Row{
					{"pk", "int", "NO", "PRI", nil, ""},
					{"c1", "int", "YES", "", nil, ""},
					{"!hidden!idx1!0!0", "bigint", "YES", "UNI", nil, "VIRTUAL GENERATED"},
				},
			},
			{
				// information_schema.COLUMNS should NOT report hidden system columns
				Query: "SELECT table_name, column_name FROM information_schema.COLUMNS WHERE table_name='test';",
				Expected: []sql.Row{
					{"test", "pk"},
					{"test", "c1"},
				},
			},
			{
				// TODO: We skip this one on Doltgres, because the syntax error messages are slightly different and (this version of) ScriptTest doesn't let us specify just a substring of the error message.
				Dialect:        "mysql",
				Query:          "SELECT !hidden!idx1!0!0 FROM test;",
				ExpectedErrStr: "syntax error at position 16 near 'hidden'",
			},
			{
				Query:          "SELECT `!hidden!idx1!0!0` FROM test;",
				ExpectedErrStr: `column "!hidden!idx1!0!0" could not be found in any table in scope`,
			},
			{
				Query:          "SELECT '' + `!hidden!idx1!0!0` FROM test;",
				ExpectedErrStr: `column "!hidden!idx1!0!0" could not be found in any table in scope`,
			},
			{
				Query:          "SELECT pk FROM test WHERE `!hidden!idx1!0!0` > 0;",
				ExpectedErrStr: `column "!hidden!idx1!0!0" could not be found in any table in scope`,
			},
			{
				Query:          "ALTER TABLE test DROP COLUMN `!hidden!idx1!0!0`;",
				ExpectedErrStr: `column "!hidden!idx1!0!0" could not be found in any table in scope`,
			},
			{
				Query:          "ALTER TABLE test RENAME COLUMN `!hidden!idx1!0!0` TO `foobarbaz`;",
				ExpectedErrStr: `column "!hidden!idx1!0!0" could not be found in any table in scope`,
			},
			{
				Query:          "ALTER TABLE test MODIFY COLUMN `!hidden!idx1!0!0` INT NOT NULL;",
				ExpectedErrStr: `column "!hidden!idx1!0!0" could not be found in any table in scope`,
			},
			{
				Query:          "ALTER TABLE test ADD COLUMN c3 INT, MODIFY COLUMN `!hidden!idx1!0!0` INT NOT NULL;",
				ExpectedErrStr: `column "!hidden!idx1!0!0" could not be found in any table in scope`,
			},
			{
				Query:          "UPDATE test SET `!hidden!idx1!0!0` = 0;",
				ExpectedErrStr: `column "!hidden!idx1!0!0" could not be found in any table in scope`,
			},
		},
	},
	{
		// Doltgres and Dolt output for SHOW CREATE TABLE is different
		Dialect: "mysql",
		Name:    "system hidden columns: omitted from SHOW CREATE TABLE",
		SetUpScript: []string{
			"CREATE TABLE test (pk INT PRIMARY KEY, c1 INT, c2 VARCHAR(100));",
			"CREATE UNIQUE INDEX idx1 ON test ((c1*10));",
		},
		Assertions: []ScriptTestAssertion{
			{
				Query: "SHOW CREATE TABLE test;",
				Expected: []sql.Row{
					{
						"test",
						"CREATE TABLE `test` (\n" +
							"  `pk` int NOT NULL,\n" +
							"  `c1` int,\n" +
							"  `c2` varchar(100),\n" +
							"  PRIMARY KEY (`pk`),\n" +
							"  UNIQUE KEY `idx1` (((c1 * 10)))\n" +
							") ENGINE=InnoDB DEFAULT CHARSET=utf8mb4 COLLATE=utf8mb4_0900_bin"},
				},
			},
			{
				// SHOW EXTENDED COLUMNS should still reveal the hidden system column,
				// proving that SHOW CREATE TABLE is intentionally hiding it.
				Query: "SHOW EXTENDED COLUMNS FROM test;",
				Expected: []sql.Row{
					{"pk", "int", "NO", "PRI", nil, ""},
					{"c1", "int", "YES", "", nil, ""},
					{"c2", "varchar(100)", "YES", "", nil, ""},
					{"!hidden!idx1!0!0", "bigint", "YES", "UNI", nil, "VIRTUAL GENERATED"},
				},
			},
		},
	},
	{
		// Doltgres and Dolt output for SHOW CREATE TABLE is different
		Dialect: "mysql",
		Name:    "system hidden columns: omitted from SHOW CREATE TABLE after ALTER TABLE ADD COLUMN",
		SetUpScript: []string{
			"CREATE TABLE test (pk INT PRIMARY KEY, c1 INT);",
			"CREATE UNIQUE INDEX idx1 ON test ((c1*10));",
			"ALTER TABLE test ADD COLUMN c2 INT;",
		},
		Assertions: []ScriptTestAssertion{
			{
				Query: "SHOW CREATE TABLE test;",
				Expected: []sql.Row{
					{
						"test",
						"CREATE TABLE `test` (\n" +
							"  `pk` int NOT NULL,\n" +
							"  `c1` int,\n" +
							"  `c2` int,\n" +
							"  PRIMARY KEY (`pk`),\n" +
							"  UNIQUE KEY `idx1` (((c1 * 10)))\n" +
							") ENGINE=InnoDB DEFAULT CHARSET=utf8mb4 COLLATE=utf8mb4_0900_bin",
					},
				},
			},
		},
	},
	{
		Name: "subqueries: IN subquery",
		SetUpScript: []string{
			"CREATE TABLE test (pk INT PRIMARY KEY, c1 INT);",
			"INSERT INTO test VALUES (1, 100), (2, 200), (3, 300), (4, 400), (5, 500), (6, 600), (7, 700), (8, 800), (9, 900), (10, 1000), (11, 1100), (12, 1200), (13, 1300), (14, 1400), (15, 1500), (16, 1600), (17, 1700), (18, 1800), (19, 1900), (20, 2000), (21, 2100), (22, 2200), (23, 2300), (24, 2400), (25, 2500), (26, 2600), (27, 2700), (28, 2800), (29, 2900), (30, 3000);",
			"CREATE UNIQUE INDEX idx1 ON test ((c1*10));",

			"CREATE TABLE lookup (id INT PRIMARY KEY, val INT);",
			"INSERT INTO lookup VALUES (1, 1000), (2, 3000), (3, 9999);",
		},
		Assertions: []ScriptTestAssertion{
			{
				Query: `
				SELECT pk
				FROM test
				WHERE c1*10 IN (SELECT val FROM lookup)
				ORDER BY pk
			`,
				Expected: []sql.Row{
					{1},
					{3},
				},
				ExpectedIndexes: []string{"idx1"},
			},
		},
	},
	{
		Name: "subqueries: scalar subquery RHS",
		SetUpScript: []string{
			"CREATE TABLE test (pk INT PRIMARY KEY, c1 INT);",
			"INSERT INTO test VALUES (1, 100), (2, 200), (3, 300), (4, 400), (5, 500), (6, 600), (7, 700), (8, 800), (9, 900), (10, 1000), (11, 1100), (12, 1200), (13, 1300), (14, 1400), (15, 1500), (16, 1600), (17, 1700), (18, 1800), (19, 1900), (20, 2000), (21, 2100), (22, 2200), (23, 2300), (24, 2400), (25, 2500), (26, 2600), (27, 2700), (28, 2800), (29, 2900), (30, 3000);",
			"CREATE UNIQUE INDEX idx1 ON test ((c1*10));",

			"CREATE TABLE single_val (id INT PRIMARY KEY, v INT);",
			"INSERT INTO single_val VALUES (1, 2000), (2, 2), (3, 3), (4, 4), (5, 5), (6, 6), (7, 7), (8, 8), (9, 9), (10, 10), (11, 11), (12, 12), (13, 13), (14, 14), (15, 15), (16, 16), (17, 17), (18, 18), (19, 19), (20, 20), (21, 21), (22, 22), (23, 23), (24, 24), (25, 25), (26, 26), (27, 27), (28, 28), (29, 29), (30, 30);",
		},
		Assertions: []ScriptTestAssertion{
			{
				// Force a lookup join with a join hint so we can test the functional index
				Query: `
				SELECT /*+ lookup_join(single_val,test) */ pk
				FROM test
				WHERE c1*10 = (SELECT v FROM single_val WHERE id = 1)
			`,
				Expected:        []sql.Row{{2}},
				ExpectedIndexes: []string{"primary", "idx1"},
			},
		},
	},
	{
		Name: "subqueries: filter inside derived table",
		SetUpScript: []string{
			"CREATE TABLE test (pk INT PRIMARY KEY, c1 INT);",
			"INSERT INTO test VALUES (1, 100), (2, 200), (3, 300);",
			"CREATE UNIQUE INDEX idx1 ON test ((c1*10));",
		},
		Assertions: []ScriptTestAssertion{
			{
				Query: `
				SELECT *
				FROM (
					SELECT pk
					FROM test
					WHERE c1*10 = 2000
				) AS dt
			`,
				Expected: []sql.Row{
					{2},
				},
				ExpectedIndexes: []string{"idx1"},
			},
		},
	},
	{
		Name: "filtering: BETWEEN range scan",
		SetUpScript: []string{
			"CREATE TABLE test (pk INT PRIMARY KEY, c1 INT);",
			"INSERT INTO test VALUES (1, 10), (2, 20), (3, 30), (4, 40), (5, 50);",
			"CREATE INDEX idx1 ON test ((c1*10));",
		},
		Assertions: []ScriptTestAssertion{
			{
				// BETWEEN is rewritten to AND(GTE, LTE) before index planning, so both
				// range bounds use the functional index.
				Query:           "SELECT pk FROM test WHERE c1*10 BETWEEN 150 AND 350 ORDER BY pk;",
				Expected:        []sql.Row{{2}, {3}},
				ExpectedIndexes: []string{"idx1"},
			},
		},
	},
	{
		Name: "filtering: YEAR() function on date column",
		SetUpScript: []string{
			"CREATE TABLE events (pk INT PRIMARY KEY, created_at DATE);",
			"INSERT INTO events VALUES (1, '2023-03-15'), (2, '2024-01-01'), (3, '2024-07-04'), (4, '2025-12-31'), (5, NULL);",
			"CREATE INDEX idx_year ON events ((YEAR(created_at)));",
		},
		Assertions: []ScriptTestAssertion{
			{
				Query:           "SELECT pk FROM events WHERE YEAR(created_at) = 2024 ORDER BY pk;",
				Expected:        []sql.Row{{2}, {3}},
				ExpectedIndexes: []string{"idx_year"},
			},
			{
				Query:           "SELECT pk FROM events WHERE YEAR(created_at) < 2024;",
				Expected:        []sql.Row{{1}},
				ExpectedIndexes: []string{"idx_year"},
			},
			{
				Query:           "SELECT pk FROM events WHERE YEAR(created_at) IS NULL;",
				Expected:        []sql.Row{{5}},
				ExpectedIndexes: []string{"idx_year"},
			},
		},
	},
	{
		Name: "filtering: table alias does not prevent index use",
		SetUpScript: []string{
			"CREATE TABLE test (pk INT PRIMARY KEY, c1 INT);",
			"INSERT INTO test VALUES (1, 100), (2, 200), (3, 300);",
			"CREATE UNIQUE INDEX idx1 ON test ((c1*10));",
		},
		Assertions: []ScriptTestAssertion{
			{
				// When the query uses a table alias, column references carry the alias as
				// their table qualifier. The index matcher must handle this correctly.
				Query:           "SELECT t.pk FROM test t WHERE t.c1*10 = 1000;",
				Expected:        []sql.Row{{1}},
				ExpectedIndexes: []string{"idx1"},
			},
			{
				Query:           "SELECT t.pk FROM test AS t WHERE t.c1*10 = 2000;",
				Expected:        []sql.Row{{2}},
				ExpectedIndexes: []string{"idx1"},
			},
		},
	},
	{
		Name: "JSON functions",
		SetUpScript: []string{
			"CREATE TABLE events (id BIGINT UNSIGNED NOT NULL AUTO_INCREMENT PRIMARY KEY, payload JSON NOT NULL);",
			"INSERT INTO events (payload) VALUES (JSON_OBJECT('amount', 149, 'user_id', 42, 'event_type', 'purchase'));",
		},
		Assertions: []ScriptTestAssertion{
			{
				Query:    "select id, (CAST(JSON_UNQUOTE(JSON_EXTRACT(payload, '$.amount')) AS DECIMAL(10,2))) from events;",
				Expected: []sql.Row{{uint64(1), "149.00"}},
			},
			{
				Query:    "CREATE INDEX idx1 ON events ((CAST(JSON_UNQUOTE(JSON_EXTRACT(payload, '$.amount')) AS DECIMAL(10,2))));",
				Expected: []sql.Row{{gmstypes.NewOkResult(0)}},
			},
			{
				Query:           "SELECT id FROM events WHERE (CAST(JSON_UNQUOTE(JSON_EXTRACT(payload, '$.amount')) AS DECIMAL(10,2))) = 149.0;",
				Expected:        []sql.Row{{uint64(1)}},
				ExpectedIndexes: []string{"idx1"},
			},
		},
	},
	{
		Name: "JSON functions: multiple functional indexes",
		SetUpScript: []string{
			"CREATE TABLE events (id BIGINT UNSIGNED NOT NULL AUTO_INCREMENT PRIMARY KEY, payload JSON NOT NULL);",
			`INSERT INTO events (payload) VALUES
				('{"event_type": "purchase", "country": "US"}'),
				('{"event_type": "purchase", "country": "GB"}'),
				('{"event_type": "signup",   "country": "US"}'),
				('{"event_type": "signup",   "country": "GB"}'),
				('{"event_type": "purchase", "country": "CA"}');`,
		},
		Assertions: []ScriptTestAssertion{
			{
				Query:    "CREATE INDEX idx_event_type ON events ((JSON_UNQUOTE(JSON_EXTRACT(payload, '$.event_type'))));",
				Expected: []sql.Row{{gmstypes.NewOkResult(0)}},
			},
			{
				Query:           "SELECT COUNT(*) FROM events WHERE JSON_UNQUOTE(JSON_EXTRACT(payload, '$.event_type')) = 'purchase';",
				Expected:        []sql.Row{{int64(3)}},
				ExpectedIndexes: []string{"idx_event_type"},
			},
			{
				Query:    "CREATE INDEX idx_country ON events ((JSON_UNQUOTE(JSON_EXTRACT(payload, '$.country'))));",
				Expected: []sql.Row{{gmstypes.NewOkResult(0)}},
			},
			{
				Query:           "SELECT COUNT(*) FROM events WHERE JSON_UNQUOTE(JSON_EXTRACT(payload, '$.event_type')) = 'purchase';",
				Expected:        []sql.Row{{int64(3)}},
				ExpectedIndexes: []string{"idx_event_type"},
			},
			{
				Query:           "SELECT COUNT(*) FROM events WHERE JSON_UNQUOTE(JSON_EXTRACT(payload, '$.country')) = 'US';",
				Expected:        []sql.Row{{int64(2)}},
				ExpectedIndexes: []string{"idx_country"},
			},
		},
	},
	{
		Name: "functional index value remains correct after ALTER TABLE ADD COLUMN FIRST",
		SetUpScript: []string{
			"CREATE TABLE t (pk INT PRIMARY KEY, c1 INT);",
			"INSERT INTO t VALUES (1, 100), (2, 200);",
			"CREATE UNIQUE INDEX idx ON t ((c1 * 10));",
		},
		Assertions: []ScriptTestAssertion{
			{
				Query:    "ALTER TABLE t ADD COLUMN x INT DEFAULT 0 FIRST;",
				Expected: []sql.Row{{gmstypes.NewOkResult(0)}},
			},
			{
				Query:           "SELECT pk FROM t WHERE c1 * 10 = 1000;",
				Expected:        []sql.Row{{1}},
				ExpectedIndexes: []string{"idx"},
			},
			{
				Query:           "SELECT pk FROM t WHERE c1 * 10 = 2000;",
				Expected:        []sql.Row{{2}},
				ExpectedIndexes: []string{"idx"},
			},
		},
	},
	{
		Name: "virtual generated column index value remains correct after ALTER TABLE ADD COLUMN FIRST",
		SetUpScript: []string{
			"CREATE TABLE t (pk INT PRIMARY KEY, c1 INT, vc INT GENERATED ALWAYS AS (c1 * 10) VIRTUAL, INDEX idx_vc (vc));",
			"INSERT INTO t (pk, c1) VALUES (1, 100), (2, 200);",
		},
		Assertions: []ScriptTestAssertion{
			{
				Query:    "ALTER TABLE t ADD COLUMN x INT DEFAULT 0 FIRST;",
				Expected: []sql.Row{{gmstypes.NewOkResult(0)}},
			},
			{
				Query:           "SELECT pk FROM t WHERE vc = 1000;",
				Expected:        []sql.Row{{1}},
				ExpectedIndexes: []string{"idx_vc"},
			},
			{
				Query:           "SELECT pk FROM t WHERE vc = 2000;",
				Expected:        []sql.Row{{2}},
				ExpectedIndexes: []string{"idx_vc"},
			},
		},
	},
	{
		// TODO: Parser changes needed in order to support inline functional expression index
		Skip: true,
		Name: "create functional index inline in table definition",
		Assertions: []ScriptTestAssertion{
			{
				Query: `CREATE TABLE t (
  pk int NOT NULL,
  c1 int DEFAULT NULL,
  PRIMARY KEY (pk),
  KEY idx1 (((10 * c1)))
) `,

				Expected: []sql.Row{{gmstypes.NewOkResult(0)}},
			},
			{
				Query:    "INSERT INTO t VALUES (1, 100), (2, 200);",
				Expected: []sql.Row{{gmstypes.NewOkResult(2)}},
			},
			{
				Query:           "SELECT pk FROM t WHERE c1 * 10 = 1000;",
				Expected:        []sql.Row{{1}},
				ExpectedIndexes: []string{"idx1"},
			},
		},
	},
	{
		Name: "filtering: tuple IN with composite key",
		SetUpScript: []string{
			"CREATE TABLE t (pk1 INT, pk2 INT, pk3 INT, PRIMARY KEY (pk1, pk2, pk3), col1 INT, col2 INT, UNIQUE key secondary (col1, col2))",
			"INSERT INTO t VALUES (0, 0, 10, 100, 1000), (0, 1, 20, 200, 2000), (1, 0, 30, 300, 3000), (1, 1, 40, 400, 4000), (2, 3, 50, NULL, 5000)",
		},
		Assertions: []ScriptTestAssertion{
			{
				Query:           "SELECT pk1, pk2, pk3 FROM t WHERE (pk1, pk2) IN ((0, 1), (2, 3)) ORDER BY pk1, pk2",
				Expected:        []sql.Row{{0, 1, 20}, {2, 3, 50}},
				ExpectedIndexes: []string{"primary"},
			},
			{
				Query:           "SELECT pk1, pk2, pk3 FROM t WHERE pk1 = 0 and (pk3, pk2) IN ((10, 0), (20, 1)) ORDER BY pk1, pk2",
				Expected:        []sql.Row{{0, 0, 10}, {0, 1, 20}},
				ExpectedIndexes: []string{"primary"},
			},
			{
				// Single tuple element
				Query:           "SELECT pk1, pk2, pk3 FROM t WHERE (pk1, pk2) IN ((1, 0)) ORDER BY pk1",
				Expected:        []sql.Row{{1, 0, 30}},
				ExpectedIndexes: []string{"primary"},
			},
			{
				// No match
				Query:           "SELECT pk1, pk2, pk3 FROM t WHERE (pk1, pk2) IN ((9, 9))",
				Expected:        []sql.Row{},
				ExpectedIndexes: []string{"primary"},
			},
			{
				// Secondary index
				Query:           "SELECT * FROM t WHERE (col1, col2) IN ((200, 2000), (400, 4000))",
				Expected:        []sql.Row{{0, 1, 20, 200, 2000}, {1, 1, 40, 400, 4000}},
				ExpectedIndexes: []string{"secondary"},
			},
			{
				// No index
				Query:           "SELECT pk1, pk2, pk3 FROM t WHERE (pk2, pk3) IN ((1, 20))",
				Expected:        []sql.Row{{0, 1, 20}},
				ExpectedIndexes: []string{},
			},
			{
				// Correct behavior around nulls
				Query:           "SELECT * FROM t WHERE (col1, col2) IN ((200, 2000), (NULL, 5000))",
				Expected:        []sql.Row{{0, 1, 20, 200, 2000}},
				ExpectedIndexes: []string{"secondary"},
			},
		},
	},
	{
		Name: "!hidden! column name prefix is reserved",
		SetUpScript: []string{
			"create table t2 (pk int primary key, c1 int);",
		},
		Assertions: []ScriptTestAssertion{
			{
				Query:          "create table t (pk int primary key, `!hidden!idx!0` int);",
				ExpectedErrStr: "invalid column name: !hidden!idx!0",
			},
			{
				Query:          "create table t (pk int primary key, `!HIDDEN!idx!0` int);",
				ExpectedErrStr: "invalid column name: !HIDDEN!idx!0",
			},
			{
				Query:          "ALTER TABLE t2 RENAME COLUMN c1 TO `!hidden!idx!0`;",
				ExpectedErrStr: "invalid column name: !hidden!idx!0",
			},
		},
	},
	{
		Name: "composite indexes are used during tuple expression filters",
		SetUpScript: []string{
			"create table t (i int, j int, k int, primary key(i, j, k));",
			"insert into t values (1, 1, 1), (2, 2, 2), (3, 3, 3), (4, 4, 4), (5, 5, 5), (6, 6, 6), (7, 7, 7), (8, 8, 8), (9, 9, 9), (10, 10, 10);",
		},
		Assertions: []ScriptTestAssertion{
			{
				Query: "select * from t where (i, j, k) = (3, 3, 3);",
				Expected: []sql.Row{
					{3, 3, 3},
				},
				ExpectedIndexes: []string{"primary"},
			},
			{
				Query: "select * from t where (i, j, k) = (3, 3, 3) or (i, j, k) = (10, 10, 10);",
				Expected: []sql.Row{
					{3, 3, 3},
					{10, 10, 10},
				},
				ExpectedIndexes: []string{"primary"},
			},
			{
				Query: "select * from t where (k, j, i) = (3, 3, 3);",
				Expected: []sql.Row{
					{3, 3, 3},
				},
				ExpectedIndexes: []string{"primary"},
			},
			{
				Query: "select * from t where (i, j, k) > (2, 3, 4);",
				Expected: []sql.Row{
					{3, 3, 3},
					{4, 4, 4},
					{5, 5, 5},
					{6, 6, 6},
					{7, 7, 7},
					{8, 8, 8},
					{9, 9, 9},
					{10, 10, 10},
				},
				ExpectedIndexes: []string{"primary"},
			},
			{
				Query: "select * from t where (i, j, k) >= (2, 3, 4);",
				Expected: []sql.Row{
					{3, 3, 3},
					{4, 4, 4},
					{5, 5, 5},
					{6, 6, 6},
					{7, 7, 7},
					{8, 8, 8},
					{9, 9, 9},
					{10, 10, 10},
				},
				ExpectedIndexes: []string{"primary"},
			},
			{
				Query: "select * from t where (i, j, k) < (2, 3, 4);",
				Expected: []sql.Row{
					{1, 1, 1},
					{2, 2, 2},
				},
				ExpectedIndexes: []string{"primary"},
			},
			{
				Query: "select * from t where (i, j, k) <= (2, 3, 4);",
				Expected: []sql.Row{
					{1, 1, 1},
					{2, 2, 2},
				},
				ExpectedIndexes: []string{"primary"},
			},
			{
				Query: "select * from t where (i, j, k) > (5, 5, 5);",
				Expected: []sql.Row{
					{6, 6, 6},
					{7, 7, 7},
					{8, 8, 8},
					{9, 9, 9},
					{10, 10, 10},
				},
				ExpectedIndexes: []string{"primary"},
			},
			{
				Query: "select * from t where (i, j, k) >= (5, 5, 5);",
				Expected: []sql.Row{
					{5, 5, 5},
					{6, 6, 6},
					{7, 7, 7},
					{8, 8, 8},
					{9, 9, 9},
					{10, 10, 10},
				},
				ExpectedIndexes: []string{"primary"},
			},
			{
				Query: "select * from t where (i, j, k) < (5, 5, 5);",
				Expected: []sql.Row{
					{1, 1, 1},
					{2, 2, 2},
					{3, 3, 3},
					{4, 4, 4},
				},
				ExpectedIndexes: []string{"primary"},
			},
			{
				Query: "select * from t where (i, j, k) <= (5, 5, 5);",
				Expected: []sql.Row{
					{1, 1, 1},
					{2, 2, 2},
					{3, 3, 3},
					{4, 4, 4},
					{5, 5, 5},
				},
				ExpectedIndexes: []string{"primary"},
			},
			{
				Query: "select * from t where (k, j, i) > (2, 3, 4);",
				Expected: []sql.Row{
					{3, 3, 3},
					{4, 4, 4},
					{5, 5, 5},
					{6, 6, 6},
					{7, 7, 7},
					{8, 8, 8},
					{9, 9, 9},
					{10, 10, 10},
				},
				ExpectedIndexes: []string{"primary"},
			},
			{
				Query: "select * from t where (i, j, k) > (3, 3, 3) and (i, j, k) < (7, 7, 7);",
				Expected: []sql.Row{
					{4, 4, 4},
					{5, 5, 5},
					{6, 6, 6},
				},
				ExpectedIndexes: []string{"primary"},
			},
			{
				Query: "select * from t where (i, j, k) >= (3, 3, 3) and (i, j, k) < (7, 7, 7);",
				Expected: []sql.Row{
					{3, 3, 3},
					{4, 4, 4},
					{5, 5, 5},
					{6, 6, 6},
				},
				ExpectedIndexes: []string{"primary"},
			},
			{
				Query: "select * from t where (i, j, k) < (3, 3, 3) or (i, j, k) > (7, 7, 7);",
				Expected: []sql.Row{
					{1, 1, 1},
					{2, 2, 2},
					{8, 8, 8},
					{9, 9, 9},
					{10, 10, 10},
				},
				ExpectedIndexes: []string{"primary"},
			},
			{
				Query: "select * from t where (i, j, k) <= (3, 3, 3) or (i, j, k) >= (7, 7, 7);",
				Expected: []sql.Row{
					{1, 1, 1},
					{2, 2, 2},
					{3, 3, 3},
					{7, 7, 7},
					{8, 8, 8},
					{9, 9, 9},
					{10, 10, 10},
				},
				ExpectedIndexes: []string{"primary"},
			},
		},
	},
	{
		Name: "multiple expressions: mixed columns and expressions, filtering across all key parts",
		SetUpScript: []string{
			"CREATE TABLE test (pk INT PRIMARY KEY, name VARCHAR(100), age INT, c1 INT, c2 INT);",
			"INSERT INTO test VALUES (1, 'alice', 30, 1, 2), (2, 'bob', 40, 3, 4);",
			"CREATE INDEX idx1 ON test ((UPPER(name)), age, (c1 + c2));",
		},
		Assertions: []ScriptTestAssertion{
			{
				Query: "SHOW EXTENDED COLUMNS FROM test;",
				Expected: []sql.Row{
					{"pk", "int", "NO", "PRI", nil, ""},
					{"name", "varchar(100)", "YES", "", nil, ""},
					{"age", "int", "YES", "", nil, ""},
					{"c1", "int", "YES", "", nil, ""},
					{"c2", "int", "YES", "", nil, ""},
					{"!hidden!idx1!0!0", "varchar(100)", "YES", "MUL", nil, "VIRTUAL GENERATED"},
					{"!hidden!idx1!2!0", "bigint", "YES", "", nil, "VIRTUAL GENERATED"},
				},
			},
			{
				Query:           "SELECT pk FROM test WHERE UPPER(name) = 'ALICE' AND age = 30 AND c1 + c2 = 3;",
				Expected:        []sql.Row{{1}},
				ExpectedIndexes: []string{"idx1"},
			},
			{
				Query:           "SELECT pk FROM test WHERE UPPER(name) = 'BOB' AND age = 40 AND c1 + c2 = 7;",
				Expected:        []sql.Row{{2}},
				ExpectedIndexes: []string{"idx1"},
			},
		},
	},
	{
		// ALTER TABLE ... ADD INDEX is MySQL-specific syntax; Postgres (and so Doltgres) has no
		// equivalent clause and only supports creating indexes via CREATE INDEX.
		Dialect: "mysql",
		Name:    "multiple expressions: ALTER TABLE ADD INDEX",
		SetUpScript: []string{
			"CREATE TABLE test (pk INT PRIMARY KEY, name VARCHAR(100), age INT, c1 INT, c2 INT);",
			"INSERT INTO test VALUES (1, 'alice', 30, 1, 2), (2, 'bob', 40, 3, 4);",
			"ALTER TABLE test ADD INDEX idx1 ((UPPER(name)), age, (c1 + c2));",
		},
		Assertions: []ScriptTestAssertion{
			{
				Query: "SHOW EXTENDED COLUMNS FROM test;",
				Expected: []sql.Row{
					{"pk", "int", "NO", "PRI", nil, ""},
					{"name", "varchar(100)", "YES", "", nil, ""},
					{"age", "int", "YES", "", nil, ""},
					{"c1", "int", "YES", "", nil, ""},
					{"c2", "int", "YES", "", nil, ""},
					{"!hidden!idx1!0!0", "varchar(100)", "YES", "MUL", nil, "VIRTUAL GENERATED"},
					{"!hidden!idx1!2!0", "bigint", "YES", "", nil, "VIRTUAL GENERATED"},
				},
			},
			{
				Query:           "SELECT pk FROM test WHERE UPPER(name) = 'ALICE' AND age = 30 AND c1 + c2 = 3;",
				Expected:        []sql.Row{{1}},
				ExpectedIndexes: []string{"idx1"},
			},
			{
				Query:           "SELECT pk FROM test WHERE UPPER(name) = 'BOB' AND age = 40 AND c1 + c2 = 7;",
				Expected:        []sql.Row{{2}},
				ExpectedIndexes: []string{"idx1"},
			},
		},
	},
	{
		Name: "multiple expressions: expression-first ordering",
		SetUpScript: []string{
			"CREATE TABLE test (pk INT PRIMARY KEY, c1 INT, c2 INT, c3 INT);",
			"INSERT INTO test VALUES (1, 1, 2, 3), (2, 4, 5, 6);",
			"CREATE INDEX idx1 ON test ((c1 + c2), c3, (c1 * c2));",
		},
		Assertions: []ScriptTestAssertion{
			{
				Query: "SHOW EXTENDED COLUMNS FROM test;",
				Expected: []sql.Row{
					{"pk", "int", "NO", "PRI", nil, ""},
					{"c1", "int", "YES", "", nil, ""},
					{"c2", "int", "YES", "", nil, ""},
					{"c3", "int", "YES", "", nil, ""},
					{"!hidden!idx1!0!0", "bigint", "YES", "MUL", nil, "VIRTUAL GENERATED"},
					{"!hidden!idx1!2!0", "bigint", "YES", "", nil, "VIRTUAL GENERATED"},
				},
			},
			{
				Query:           "SELECT pk FROM test WHERE c1 + c2 = 3 AND c3 = 3 AND c1 * c2 = 2;",
				Expected:        []sql.Row{{1}},
				ExpectedIndexes: []string{"idx1"},
			},
		},
	},
	{
		Name: "multiple expressions: UNIQUE constraint enforced across all expressions",
		SetUpScript: []string{
			"CREATE TABLE test (pk INT PRIMARY KEY, c1 INT, c2 INT, c3 INT);",
			"CREATE UNIQUE INDEX idx1 ON test ((c1 * 10), c2, (c3 * 10));",
			"INSERT INTO test VALUES (1, 1, 2, 3);",
		},
		Assertions: []ScriptTestAssertion{
			{
				// Same three expression results as the existing row: violates uniqueness. The
				// exact formatting of the offending key's values in the error message is
				// backend-specific (e.g. memory concatenates values, Dolt comma-separates them),
				// so match on the error kind rather than an exact string.
				Query:       "INSERT INTO test VALUES (2, 1, 2, 3);",
				ExpectedErr: sql.ErrUniqueKeyViolation,
			},
			{
				// Only one of the three key parts differs: no violation.
				Query:    "INSERT INTO test VALUES (3, 1, 3, 3);",
				Expected: []sql.Row{{gmstypes.NewOkResult(1)}},
			},
		},
	},
	{
		Name: "multiple expressions: DDL lifecycle drops only the targeted index's hidden columns",
		SetUpScript: []string{
			"CREATE TABLE test (pk INT PRIMARY KEY, c1 INT, c2 INT, c3 INT);",
			"INSERT INTO test VALUES (1, 10, 20, 30);",
			"CREATE INDEX idx2 ON test ((c2 * 100));",
			"CREATE INDEX idx1 ON test ((c1 * 10), c2, (c3 * 10));",
		},
		Assertions: []ScriptTestAssertion{
			{
				Query: "SHOW EXTENDED COLUMNS FROM test;",
				Expected: []sql.Row{
					{"pk", "int", "NO", "PRI", nil, ""},
					{"c1", "int", "YES", "", nil, ""},
					{"c2", "int", "YES", "", nil, ""},
					{"c3", "int", "YES", "", nil, ""},
					{"!hidden!idx2!0!0", "bigint", "YES", "MUL", nil, "VIRTUAL GENERATED"},
					{"!hidden!idx1!0!0", "bigint", "YES", "MUL", nil, "VIRTUAL GENERATED"},
					{"!hidden!idx1!2!0", "bigint", "YES", "", nil, "VIRTUAL GENERATED"},
				},
			},
			{
				// Dropping idx1 must remove only its own hidden columns, leaving idx2's intact.
				Query:    "DROP INDEX idx1 ON test;",
				Expected: []sql.Row{{gmstypes.NewOkResult(0)}},
			},
			{
				Query: "SHOW EXTENDED COLUMNS FROM test;",
				Expected: []sql.Row{
					{"pk", "int", "NO", "PRI", nil, ""},
					{"c1", "int", "YES", "", nil, ""},
					{"c2", "int", "YES", "", nil, ""},
					{"c3", "int", "YES", "", nil, ""},
					{"!hidden!idx2!0!0", "bigint", "YES", "MUL", nil, "VIRTUAL GENERATED"},
				},
			},
			{
				Query:    "SELECT pk, c2*100 FROM test;",
				Expected: []sql.Row{{1, 2000}},
			},
			{
				Query:    "DROP INDEX idx2 ON test;",
				Expected: []sql.Row{{gmstypes.NewOkResult(0)}},
			},
			{
				Query: "SHOW EXTENDED COLUMNS FROM test;",
				Expected: []sql.Row{
					{"pk", "int", "NO", "PRI", nil, ""},
					{"c1", "int", "YES", "", nil, ""},
					{"c2", "int", "YES", "", nil, ""},
					{"c3", "int", "YES", "", nil, ""},
				},
			},
		},
	},
	{
		Name: "multiple expressions: DROP COLUMN blocked by dependency for every column referenced by an expression",
		SetUpScript: []string{
			"CREATE TABLE test (pk INT PRIMARY KEY, c1 INT, c2 INT, c3 INT);",
			"CREATE INDEX idx1 ON test ((c1 * 10), c2, (c3 * 10));",
		},
		Assertions: []ScriptTestAssertion{
			{
				Query:          "ALTER TABLE test DROP COLUMN c1;",
				ExpectedErrStr: "Column 'c1' has a functional index dependency and cannot be dropped or renamed.",
			},
			{
				Query:          "ALTER TABLE test DROP COLUMN c3;",
				ExpectedErrStr: "Column 'c3' has a functional index dependency and cannot be dropped or renamed.",
			},
		},
	},
	{
		Dialect: "mysql", // Doltgres and Dolt output for SHOW CREATE TABLE is different
		Name:    "multiple expressions: system hidden columns omitted from SHOW CREATE TABLE",
		SetUpScript: []string{
			"CREATE TABLE test (pk INT PRIMARY KEY, c1 INT, c2 INT, c3 INT);",
			"CREATE UNIQUE INDEX idx1 ON test ((c1 * 10), c2, (c3 * 10));",
		},
		Assertions: []ScriptTestAssertion{
			{
				Query: "SHOW CREATE TABLE test;",
				Expected: []sql.Row{
					{
						"test",
						"CREATE TABLE `test` (\n" +
							"  `pk` int NOT NULL,\n" +
							"  `c1` int,\n" +
							"  `c2` int,\n" +
							"  `c3` int,\n" +
							"  PRIMARY KEY (`pk`),\n" +
							"  UNIQUE KEY `idx1` (((c1 * 10)),`c2`,((c3 * 10)))\n" +
							") ENGINE=InnoDB DEFAULT CHARSET=utf8mb4 COLLATE=utf8mb4_0900_bin"},
				},
			},
		},
	},
	{
		// Doltgres and Dolt output for EXPLAIN and SHOW INDEX can differ from MySQL.
		Dialect: "mysql",
		Name:    "multiple expressions: plan proof -- composite range scan uses all key parts, mixing equality and inequality",
		SetUpScript: []string{
			"CREATE TABLE test (pk INT PRIMARY KEY, c1 INT, c2 INT);",
			"INSERT INTO test VALUES (1, 1, 10), (2, 1, 20), (3, 1, 30), (4, 2, 10);",
			"CREATE INDEX idx1 ON test ((c1 * 10), c2);",
		},
		Assertions: []ScriptTestAssertion{
			{
				Query: "EXPLAIN FORMAT=TREE SELECT pk FROM test WHERE c1 * 10 = 10 AND c2 > 15;",
				Expected: []sql.Row{
					{"Project"},
					{" ├─ columns: [test.pk]"},
					{" └─ IndexedTableAccess(test)"},
					{"     ├─ index: [test.!hidden!idx1!0!0,test.c2]"},
					{"     └─ filters: [{[10, 10], (15, ∞)}]"},
				},
			},
			{
				Query:           "SELECT pk FROM test WHERE c1 * 10 = 10 AND c2 > 15;",
				Expected:        []sql.Row{{2}, {3}},
				ExpectedIndexes: []string{"idx1"},
			},
		},
	},
	{
		Dialect: "mysql",
		Name:    "multiple expressions: plan proof -- all three key parts appear in the index range for a mixed index",
		SetUpScript: []string{
			"CREATE TABLE test (pk INT PRIMARY KEY, name VARCHAR(100), age INT, c1 INT, c2 INT);",
			"INSERT INTO test VALUES (1, 'alice', 30, 1, 2), (2, 'bob', 40, 3, 4);",
			"CREATE INDEX idx1 ON test ((UPPER(name)), age, (c1 + c2));",
		},
		Assertions: []ScriptTestAssertion{
			{
				Query: "EXPLAIN FORMAT=TREE SELECT pk FROM test WHERE UPPER(name) = 'ALICE' AND age = 30 AND c1 + c2 = 3;",
				Expected: []sql.Row{
					{"Project"},
					{" ├─ columns: [test.pk]"},
					{" └─ IndexedTableAccess(test)"},
					{"     ├─ index: [test.!hidden!idx1!0!0,test.age,test.!hidden!idx1!2!0]"},
					{"     └─ filters: [{[ALICE, ALICE], [30, 30], [3, 3]}]"},
				},
			},
		},
	},
	{
		Name: "multiple expressions: SHOW INDEX reports all key parts in the correct order",
		SetUpScript: []string{
			"CREATE TABLE test (pk INT PRIMARY KEY, c1 INT, c2 INT, c3 INT);",
			"CREATE INDEX idx1 ON test ((COALESCE(c1, 0)), c2, (COALESCE(c3, 0)));",
		},
		Assertions: []ScriptTestAssertion{
			{
				Query: "SELECT Seq_in_index, Column_name FROM information_schema.statistics WHERE table_name = 'test' AND index_name = 'idx1' ORDER BY Seq_in_index;",
				Expected: []sql.Row{
					{1, nil},
					{2, "c2"},
					{3, nil},
				},
			},
			{
				Query: "SELECT Seq_in_index, Column_name, Expression FROM information_schema.statistics WHERE table_name = 'test' AND index_name = 'idx1' ORDER BY Seq_in_index;",
				Expected: []sql.Row{
					{1, nil, "(coalesce(c1,0))"},
					{2, "c2", nil},
					{3, nil, "(coalesce(c3,0))"},
				},
			},
			{
				Query: "SHOW INDEX FROM test;",
				Expected: []sql.Row{
					{"test", 0, "PRIMARY", 1, "pk", "A", int64(0), nil, nil, "", "BTREE", "", "", "YES", nil},
					{"test", 1, "idx1", 1, nil, "A", int64(0), nil, nil, "", "BTREE", "", "", "YES", "(coalesce(c1,0))"},
					{"test", 1, "idx1", 2, "c2", "A", int64(0), nil, nil, "YES", "BTREE", "", "", "YES", nil},
					{"test", 1, "idx1", 3, nil, "A", int64(0), nil, nil, "", "BTREE", "", "", "YES", "(coalesce(c3,0))"},
				},
			},
		},
	},
	{
		Name: "functional index NULL field reflects the expression's actual nullability, not just the underlying column",
		SetUpScript: []string{
			"CREATE TABLE test (pk INT PRIMARY KEY, a VARCHAR(10) NOT NULL, b VARCHAR(10));",
			"CREATE UNIQUE INDEX idx_not_null ON test ((COALESCE(b, a)));",
			"CREATE UNIQUE INDEX idx_nullable ON test ((COALESCE(b, b)));",
		},
		Assertions: []ScriptTestAssertion{
			{
				Query: "SELECT Column_name, Expression LIKE '%coalesce(b,a)%', Nullable FROM information_schema.statistics WHERE table_name = 'test' AND index_name = 'idx_not_null';",
				Expected: []sql.Row{
					{nil, true, ""},
				},
			},
			{
				Query: "SELECT Column_name, Expression LIKE '%coalesce(b,b)%', Nullable FROM information_schema.statistics WHERE table_name = 'test' AND index_name = 'idx_nullable';",
				Expected: []sql.Row{
					{nil, true, "YES"},
				},
			},
			{
				Query:    "INSERT INTO test VALUES (1, 'x', NULL);",
				Expected: []sql.Row{{gmstypes.NewOkResult(1)}},
			},
		},
	},
	{
		Name: "multiple expressions: composite key correctly distinguishes rows sharing a subset of key parts",
		SetUpScript: []string{
			"CREATE TABLE test (pk INT PRIMARY KEY, c1 INT, c2 INT, c3 INT);",
			"CREATE INDEX idx1 ON test ((c1 * 10), c2, (c3 * 10));",
			"INSERT INTO test VALUES " +
				"(1, 1, 5, 1), " + // key (10, 5, 10)
				"(2, 1, 5, 2), " + // shares (c1*10, c2) with row 1, differs in (c3*10)
				"(3, 1, 6, 1), " + // shares (c1*10, c3*10) with row 1, differs in c2
				"(4, 2, 5, 1);", // shares (c2, c3*10) with row 1, differs in (c1*10)
		},
		Assertions: []ScriptTestAssertion{
			{
				Query:           "SELECT pk FROM test WHERE c1 * 10 = 10 AND c2 = 5 AND c3 * 10 = 10;",
				Expected:        []sql.Row{{1}},
				ExpectedIndexes: []string{"idx1"},
			},
			{
				Query:           "SELECT pk FROM test WHERE c1 * 10 = 10 AND c2 = 5 AND c3 * 10 = 20;",
				Expected:        []sql.Row{{2}},
				ExpectedIndexes: []string{"idx1"},
			},
			{
				Query:           "SELECT pk FROM test WHERE c1 * 10 = 10 AND c2 = 6 AND c3 * 10 = 10;",
				Expected:        []sql.Row{{3}},
				ExpectedIndexes: []string{"idx1"},
			},
			{
				Query:           "SELECT pk FROM test WHERE c1 * 10 = 20 AND c2 = 5 AND c3 * 10 = 10;",
				Expected:        []sql.Row{{4}},
				ExpectedIndexes: []string{"idx1"},
			},
			{
				Query:           "SELECT pk FROM test WHERE c1 * 10 = 10 AND c2 = 5 ORDER BY pk;",
				Expected:        []sql.Row{{1}, {2}},
				ExpectedIndexes: []string{"idx1"},
			},
		},
	},
	{
		// ADD COLUMN places the new stored column after the index's hidden virtual column, so the stored column's
		// output ordinal is greater than the number of stored columns.
		Name: "keyless table: column added after an expression index",
		SetUpScript: []string{
			"CREATE TABLE t (a INT);",
			"CREATE INDEX ix ON t ((a + 0));",
			"INSERT INTO t VALUES (1), (1), (2);",
			"ALTER TABLE t ADD COLUMN n INT;",
			"UPDATE t SET n = a * 10;",
		},
		Assertions: []ScriptTestAssertion{
			{
				Query:           "SELECT * FROM t WHERE a + 0 = 1;",
				Expected:        []sql.Row{{1, 10}, {1, 10}},
				ExpectedIndexes: []string{"ix"},
			},
			{
				Query:           "SELECT n FROM t WHERE a + 0 = 2;",
				Expected:        []sql.Row{{20}},
				ExpectedIndexes: []string{"ix"},
			},
		},
	},
	{
		// SHOW CREATE TABLE output is MySQL-specific; Doltgres covers the same behavior in its own tests.
		Dialect: "mysql",
		Name:    "index DDL preserves column defaults and expression index text",
		SetUpScript: []string{
			"CREATE TABLE e (id VARCHAR(20) PRIMARY KEY, a VARCHAR(20) NOT NULL, n VARCHAR(20), w VARCHAR(20) DEFAULT 'filled');",
			"INSERT INTO e (id, a, n) VALUES ('1', 'A', 'Foo'), ('2', 'B', 'Bar');",
			"CREATE UNIQUE INDEX e_ln ON e ((lower(n)));",
			"CREATE TABLE m (id VARCHAR(20) PRIMARY KEY, a VARCHAR(20) NOT NULL, n VARCHAR(20), w VARCHAR(20) DEFAULT 'filled');",
			"INSERT INTO m (id, a, n) VALUES ('1', 'Alpha', 'Foo'), ('2', 'Beta', 'Bar');",
			"CREATE UNIQUE INDEX m_an ON m (a, n);",
			"CREATE UNIQUE INDEX m_ln ON m ((lower(n)));",
		},
		Assertions: []ScriptTestAssertion{
			{
				Query: "SHOW CREATE TABLE e;",
				Expected: []sql.Row{
					{
						"e",
						"CREATE TABLE `e` (\n" +
							"  `id` varchar(20) NOT NULL,\n" +
							"  `a` varchar(20) NOT NULL,\n" +
							"  `n` varchar(20),\n" +
							"  `w` varchar(20) DEFAULT 'filled',\n" +
							"  PRIMARY KEY (`id`),\n" +
							"  UNIQUE KEY `e_ln` ((lower(n)))\n" +
							") ENGINE=InnoDB DEFAULT CHARSET=utf8mb4 COLLATE=utf8mb4_0900_bin",
					},
				},
			},
			{
				Query:    "DROP INDEX e_ln ON e;",
				Expected: []sql.Row{{gmstypes.NewOkResult(0)}},
			},
			{
				Query:    "CREATE UNIQUE INDEX e_ln ON e ((lower(n)));",
				Expected: []sql.Row{{gmstypes.NewOkResult(0)}},
			},
			{
				Query: "SHOW CREATE TABLE e;",
				Expected: []sql.Row{
					{
						"e",
						"CREATE TABLE `e` (\n" +
							"  `id` varchar(20) NOT NULL,\n" +
							"  `a` varchar(20) NOT NULL,\n" +
							"  `n` varchar(20),\n" +
							"  `w` varchar(20) DEFAULT 'filled',\n" +
							"  PRIMARY KEY (`id`),\n" +
							"  UNIQUE KEY `e_ln` ((lower(n)))\n" +
							") ENGINE=InnoDB DEFAULT CHARSET=utf8mb4 COLLATE=utf8mb4_0900_bin",
					},
				},
			},
			{
				Query:    "SELECT id, w FROM e WHERE lower(n) = 'foo';",
				Expected: []sql.Row{{"1", "filled"}},
			},
			{
				Query:    "DROP INDEX m_an ON m;",
				Expected: []sql.Row{{gmstypes.NewOkResult(0)}},
			},
			{
				Query:    "CREATE UNIQUE INDEX m_an ON m (a, n);",
				Expected: []sql.Row{{gmstypes.NewOkResult(0)}},
			},
			{
				Query:    "CREATE UNIQUE INDEX m_la ON m ((lower(a)));",
				Expected: []sql.Row{{gmstypes.NewOkResult(0)}},
			},
			{
				Query:    "DROP INDEX m_la ON m;",
				Expected: []sql.Row{{gmstypes.NewOkResult(0)}},
			},
			{
				Query: "SHOW CREATE TABLE m;",
				Expected: []sql.Row{
					{
						"m",
						"CREATE TABLE `m` (\n" +
							"  `id` varchar(20) NOT NULL,\n" +
							"  `a` varchar(20) NOT NULL,\n" +
							"  `n` varchar(20),\n" +
							"  `w` varchar(20) DEFAULT 'filled',\n" +
							"  PRIMARY KEY (`id`),\n" +
							"  UNIQUE KEY `m_an` (`a`,`n`),\n" +
							"  UNIQUE KEY `m_ln` ((lower(n)))\n" +
							") ENGINE=InnoDB DEFAULT CHARSET=utf8mb4 COLLATE=utf8mb4_0900_bin",
					},
				},
			},
			{
				Query:    "SELECT id, w FROM m WHERE lower(n) = 'bar';",
				Expected: []sql.Row{{"2", "filled"}},
			},
		},
	},
}
