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

package queries

import (
	"time"

	"github.com/dolthub/go-mysql-server/sql"
	"github.com/dolthub/go-mysql-server/sql/types"
)

var ProcedureLogicTests = []ScriptTest{
	{
		// When a loop is executed once before the first evaluation of the loop condition, we expect the stored
		// procedure to return the last result set from that first loop execution.
		Name: "REPEAT with OnceBefore returns first loop evaluation result set",
		SetUpScript: []string{
			`CREATE PROCEDURE p1()
	BEGIN
	SET @counter = 0;
	REPEAT
		SELECT 42 from dual;
		SET @counter = @counter + 1;
	UNTIL @counter >= 0
	END REPEAT;
	END`,
		},
		Assertions: []ScriptTestAssertion{
			{
				Query:    "CALL p1;",
				Expected: []sql.Row{{42}},
			},
		},
	},
	{
		// When a loop condition evals to false, we expect the stored procedure to return the last
		// result set from the previous loop execution.
		Name: "WHILE returns previous loop evaluation result set",
		SetUpScript: []string{
			`CREATE PROCEDURE p1()
	BEGIN
	SET @counter = 0;
	WHILE @counter <= 0 DO
		SET @counter = @counter + 1;
		SELECT CAST(@counter + 41 as SIGNED) from dual;
	END WHILE;
	END`,
		},
		Assertions: []ScriptTestAssertion{
			{
				Query:    "CALL p1;",
				Expected: []sql.Row{{42}},
			},
		},
	},

	{
		Name: "Simple SELECT",
		SetUpScript: []string{
			"CREATE PROCEDURE testabc(x DOUBLE, y DOUBLE) SELECT x*y",
		},
		Assertions: []ScriptTestAssertion{
			{
				Query: "CALL testabc(2, 3)",
				Expected: []sql.Row{
					{6.0},
				},
			},
			{
				Query: "CALL testabc(9, 9.5)",
				Expected: []sql.Row{
					{85.5},
				},
			},
		},
	},
	{
		Name: "Multiple SELECTs",
		SetUpScript: []string{
			"CREATE TABLE t1(pk VARCHAR(20) PRIMARY KEY)",
			"INSERT INTO t1 VALUES (3), (4), (50)",
			`CREATE PROCEDURE p1()
BEGIN
	SELECT * FROM t1;
	UPDATE t1 SET pk = CONCAT(pk, '0');
	SELECT * FROM t1;
	INSERT INTO t1 VALUES (1), (2);
	SELECT * FROM t1;
	REPLACE INTO t1 VALUES (1), (30);
	DELETE FROM t1 WHERE pk LIKE '%00';
END;`,
		},
		Assertions: []ScriptTestAssertion{
			{
				Query: "CALL p1()",
				Expected: []sql.Row{
					{"1"},
					{"2"},
					{"30"},
					{"40"},
					{"500"},
				},
			},
			{
				Query: "SELECT * FROM t1 ORDER BY 1",
				Expected: []sql.Row{
					{"1"},
					{"2"},
					{"30"},
					{"40"},
				},
			},
		},
	},
	{
		Name: "IF/ELSE with 1 SELECT at end",
		SetUpScript: []string{
			"SET @outparam = ''",
			`CREATE PROCEDURE p1(OUT s VARCHAR(200), N DOUBLE, m DOUBLE)
BEGIN
	SET s = '';
	IF n = m THEN SET s = 'equals';
	ELSE
		IF n > m THEN SET s = 'greater';
		ELSE SET s = 'less';
		END IF;
		SET s = CONCAT('is ', s, ' than');
	END IF;
	SET s = CONCAT(n, ' ', s, ' ', m, '.');
	SELECT s;
END;`,
			`CREATE PROCEDURE p2(s VARCHAR(200), N DOUBLE, m DOUBLE)
BEGIN
	SET s = '';
	IF n = m THEN SET s = 'equals';
	ELSE
		IF n > m THEN SET s = 'greater';
		ELSE SET s = 'less';
		END IF;
		SET s = CONCAT('is ', s, ' than');
	END IF;
	SET s = CONCAT(n, ' ', s, ' ', m, '.');
	SELECT s;
END;`,
		},
		Assertions: []ScriptTestAssertion{
			{
				Query: "CALL p1(@outparam, 1, 2)",
				Expected: []sql.Row{
					{
						"1 is less than 2.",
					},
				},
			},
			{
				Query: "SELECT @outparam",
				Expected: []sql.Row{
					{
						"1 is less than 2.",
					},
				},
			},
			{
				Query: "CALL p1(@outparam, null, 2)",
				Expected: []sql.Row{
					{
						nil,
					},
				},
			},
			{
				Query: "CALL p1(@outparam, 7, 4)",
				Expected: []sql.Row{
					{
						"7 is greater than 4.",
					},
				},
			},
			{
				Query: "SELECT @outparam",
				Expected: []sql.Row{
					{
						"7 is greater than 4.",
					},
				},
			},
			{
				Query: "CALL p1(@outparam, 5, 5)",
				Expected: []sql.Row{
					{
						"5 equals 5.",
					},
				},
			},
			{
				Query: "SELECT @outparam",
				Expected: []sql.Row{
					{
						"5 equals 5.",
					},
				},
			},
			{
				Query: "CALL p2(@outparam, 9, 3)",
				Expected: []sql.Row{
					{
						"9 is greater than 3.",
					},
				},
			},
			{ // Not affected as p2 has an IN param rather than OUT
				Query: "SELECT @outparam",
				Expected: []sql.Row{
					{
						"5 equals 5.",
					},
				},
			},
		},
	},
	{
		Name: "IF/ELSE with nested SELECT in branches",
		SetUpScript: []string{
			"CREATE TABLE t1(pk BIGINT PRIMARY KEY)",
			`CREATE PROCEDURE p1(x BIGINT)
BEGIN
	DELETE FROM t1;
	IF x < 10 THEN
		IF x = 0 THEN
			SELECT 1000;
		ELSEIF x = 1 THEN
			SELECT 1001;
		ELSE
			INSERT INTO t1 VALUES (3), (4), (5);
		END IF;
	ELSEIF x < 20 THEN
		IF x = 10 THEN
			INSERT INTO t1 VALUES (1), (2), (6), (7);
		ELSEIF x = 11 THEN
			INSERT INTO t1 VALUES (8), (9), (10), (11), (12);
			SELECT * FROM t1;
		ELSE
			SELECT 2002;
			SELECT 2003;
		END IF;
	END IF;
	INSERT INTO t1 VALUES (1), (2);
END;`,
		},
		Assertions: []ScriptTestAssertion{
			{
				Query: "CALL p1(0)",
				Expected: []sql.Row{
					{
						int64(1000),
					},
				},
			},
			{
				Query: "CALL p1(1)",
				Expected: []sql.Row{
					{
						int64(1001),
					},
				},
			},
			{
				SkipResultCheckOnServerEngine: true, // Affected-row counts still differ over the wire: https://github.com/dolthub/dolt/issues/6918
				Query:                         "CALL p1(2)",
				Expected: []sql.Row{
					{
						types.NewOkResult(2),
					},
				},
			},
			{
				Query:       "CALL p1(10)",
				ExpectedErr: sql.ErrPrimaryKeyViolation,
			},
			{
				Query: "CALL p1(11)",
				Expected: []sql.Row{
					{int64(8)},
					{int64(9)},
					{int64(10)},
					{int64(11)},
					{int64(12)},
				},
			},
			{
				Query: "CALL p1(12)",
				Expected: []sql.Row{
					{
						int64(2003),
					},
				},
			},
		},
	},
	{
		Name: "REPEAT loop over user variable",
		SetUpScript: []string{
			`CREATE PROCEDURE p1(p1 INT)
BEGIN
	SET @x = 0;
	REPEAT SET @x = @x + 1; UNTIL @x > p1 END REPEAT;
END`,
		},
		Assertions: []ScriptTestAssertion{
			// TODO: MySQL won't actually return *any* result set for these stored procedures. We have done work
			//       to filter out all but the last result set generated by the stored procedure, but we still
			//       need to filter out Result Sets that should be completely omitted.
			{
				Query:    "CALL p1(0)",
				Expected: []sql.Row{{types.NewOkResult(0)}},
			},
			{
				Query:    "CALL p1(1)",
				Expected: []sql.Row{{types.NewOkResult(0)}},
			},
			{
				Query:    "CALL p1(2)",
				Expected: []sql.Row{{types.NewOkResult(0)}},
			},
			{
				// https://github.com/dolthub/dolt/issues/6230
				Query:    "CALL p1(200)",
				Expected: []sql.Row{{types.NewOkResult(0)}},
			},
		},
	},
	{
		Name: "WHILE loop over user variable",
		SetUpScript: []string{
			`CREATE PROCEDURE p1(p1 INT)
BEGIN
	SET @x = 0;
	WHILE @x <= p1 DO
		SET @x = @x + 1;
	END WHILE;
END`,
		},
		Assertions: []ScriptTestAssertion{
			// TODO: MySQL won't actually return *any* result set for these stored procedures. We have done work
			//       to filter out all but the last result set generated by the stored procedure, but we still
			//       need to filter out Result Sets that should be completely omitted.
			{
				Query:    "CALL p1(0)",
				Expected: []sql.Row{{types.NewOkResult(0)}},
			},
			{
				Query:    "CALL p1(1)",
				Expected: []sql.Row{{types.NewOkResult(0)}},
			},
			{
				Query:    "CALL p1(2)",
				Expected: []sql.Row{{types.NewOkResult(0)}},
			},
		},
	},
	{
		Name: "CASE statements",
		SetUpScript: []string{
			`CREATE PROCEDURE p1(IN a BIGINT)
BEGIN
	DECLARE b VARCHAR(200) DEFAULT "";
	tloop: LOOP
		CASE
			WHEN a < 4 THEN
				SET b = CONCAT(b, "a");
				SET a = a + 1;
			WHEN a < 8 THEN
				SET b = CONCAT(b, "b");
				SET a = a + 1;
			ELSE
				LEAVE tloop;
		END CASE;
	END LOOP;
	SELECT b;
END;`,
			`CREATE PROCEDURE p2(IN a BIGINT)
BEGIN
	DECLARE b VARCHAR(200) DEFAULT "";
	tloop: LOOP
		CASE a
			WHEN 1 THEN
				SET b = CONCAT(b, "a");
				SET a = a + 1;
			WHEN 2 THEN
				SET b = CONCAT(b, "b");
				SET a = a + 1;
			WHEN 3 THEN
				SET b = CONCAT(b, "c");
				SET a = a + 1;
			ELSE
				LEAVE tloop;
		END CASE;
	END LOOP;
	SELECT b;
END;`,
			`CREATE PROCEDURE p3(IN a BIGINT)
BEGIN
	DECLARE b VARCHAR(200) DEFAULT "";
	tloop: LOOP
		CASE a
			WHEN 1 THEN
				SET b = CONCAT(b, "a");
				SET a = a + 1;
		END CASE;
	END LOOP;
	SELECT b;
END;`,
			`CREATE PROCEDURE p4(IN a BIGINT)
BEGIN
	DECLARE b VARCHAR(200) DEFAULT "";
	tloop: LOOP
		CASE
			WHEN a = 1 THEN
				SET b = CONCAT(b, "a");
				SET a = a + 1;
		END CASE;
	END LOOP;
	SELECT b;
END;`,
			`CREATE PROCEDURE p5(IN a BIGINT)
BEGIN
	DECLARE b VARCHAR(200) DEFAULT "";
	REPEAT
		CASE
			WHEN a <= 1 THEN
				SET b = CONCAT(b, "a");
				SET a = a + 1;
		END CASE;
	UNTIL a > 1
	END REPEAT;
	SELECT b;
END;`,
		},
		Assertions: []ScriptTestAssertion{
			{
				Query: "CALL p1(0)",
				Expected: []sql.Row{
					{"aaaabbbb"},
				},
			},
			{
				Query: "CALL p1(3)",
				Expected: []sql.Row{
					{"abbbb"},
				},
			},
			{
				Query: "CALL p1(6)",
				Expected: []sql.Row{
					{"bb"},
				},
			},
			{
				Query: "CALL p1(9)",
				Expected: []sql.Row{
					{""},
				},
			},
			{
				Query: "CALL p2(1)",
				Expected: []sql.Row{
					{"abc"},
				},
			},
			{
				Query: "CALL p2(2)",
				Expected: []sql.Row{
					{"bc"},
				},
			},
			{
				Query: "CALL p2(3)",
				Expected: []sql.Row{
					{"c"},
				},
			},
			{
				Query: "CALL p2(4)",
				Expected: []sql.Row{
					{""},
				},
			},
			{
				Query:          "CALL p3(1)",
				ExpectedErrStr: "Case not found for CASE statement (errno 1339) (sqlstate 20000)",
			},
			{
				Query:          "CALL p3(2)",
				ExpectedErrStr: "Case not found for CASE statement (errno 1339) (sqlstate 20000)",
			},
			{
				Query:          "CALL p4(1)",
				ExpectedErrStr: "Case not found for CASE statement (errno 1339) (sqlstate 20000)",
			},
			{
				Query:          "CALL p4(-1)",
				ExpectedErrStr: "Case not found for CASE statement (errno 1339) (sqlstate 20000)",
			},
			{
				Query: "CALL p5(0)",
				Expected: []sql.Row{
					{"aa"},
				},
			},
			{
				Query: "CALL p5(1)",
				Expected: []sql.Row{
					{"a"},
				},
			},
		},
	},
	{
		Name: "SELECT with JOIN and table aliases",
		SetUpScript: []string{
			"CREATE TABLE foo(a BIGINT PRIMARY KEY, b VARCHAR(20))",
			"INSERT INTO foo VALUES (1, 'd'), (2, 'e'), (3, 'f')",
			"CREATE TABLE bar(b VARCHAR(30) PRIMARY KEY, c BIGINT)",
			"INSERT INTO bar VALUES ('x', 3), ('y', 2), ('z', 1)",
			// Direct child is SELECT
			"CREATE PROCEDURE p1() SELECT f.a, bar.b, f.b FROM foo f INNER JOIN bar ON f.a = bar.c ORDER BY 1",
			// Direct child is BEGIN/END
			"CREATE PROCEDURE p2() BEGIN SELECT f.a, bar.b, f.b FROM foo f INNER JOIN bar ON f.a = bar.c ORDER BY 1; END;",
			// Direct child is IF
			"CREATE PROCEDURE p3() IF 0 = 0 THEN SELECT f.a, bar.b, f.b FROM foo f INNER JOIN bar ON f.a = bar.c ORDER BY 1; END IF;",
			// Direct child is BEGIN/END with preceding SELECT
			"CREATE PROCEDURE p4() BEGIN SELECT 7; SELECT f.a, bar.b, f.b FROM foo f INNER JOIN bar ON f.a = bar.c ORDER BY 1; END;",
			// Direct child is IF with preceding SELECT
			"CREATE PROCEDURE p5() IF 0 = 0 THEN SELECT 7; SELECT f.a, bar.b, f.b FROM foo f INNER JOIN bar ON f.a = bar.c ORDER BY 1; END IF;",
		},
		Assertions: []ScriptTestAssertion{
			{ // Enforces that this is the expected output from the query normally
				Query: "SELECT f.a, bar.b, f.b FROM foo f INNER JOIN bar ON f.a = bar.c ORDER BY 1",
				Expected: []sql.Row{
					{int64(1), "z", "d"},
					{int64(2), "y", "e"},
					{int64(3), "x", "f"},
				},
			},
			{
				Query: "CALL p1()",
				Expected: []sql.Row{
					{int64(1), "z", "d"},
					{int64(2), "y", "e"},
					{int64(3), "x", "f"},
				},
			},
			{
				Query: "CALL p2()",
				Expected: []sql.Row{
					{int64(1), "z", "d"},
					{int64(2), "y", "e"},
					{int64(3), "x", "f"},
				},
			},
			{
				Query: "CALL p3()",
				Expected: []sql.Row{
					{int64(1), "z", "d"},
					{int64(2), "y", "e"},
					{int64(3), "x", "f"},
				},
			},
			{
				Query: "CALL p4()",
				Expected: []sql.Row{
					{int64(1), "z", "d"},
					{int64(2), "y", "e"},
					{int64(3), "x", "f"},
				},
			},
			{
				Query: "CALL p5()",
				Expected: []sql.Row{
					{int64(1), "z", "d"},
					{int64(2), "y", "e"},
					{int64(3), "x", "f"},
				},
			},
		},
	},
	{
		Name: "Nested CALL in IF/ELSE branch",
		SetUpScript: []string{
			"CREATE TABLE t1(pk BIGINT PRIMARY KEY)",
			"INSERT INTO t1 VALUES (2), (3)",
			"CREATE PROCEDURE p1(INOUT x BIGINT) BEGIN IF X = 1 THEN CALL p2(10); ELSEIF x = 2 THEN CALL p2(100); ELSE CALL p2(X); END IF; END;",
			"CREATE PROCEDURE p2(INOUT y BIGINT) BEGIN SELECT pk * y FROM t1 ORDER BY 1; END;",
		},
		Assertions: []ScriptTestAssertion{
			{
				Query: "CALL p1(1)",
				Expected: []sql.Row{
					{int64(20)},
					{int64(30)},
				},
			},
			{
				Query: "CALL p1(2)",
				Expected: []sql.Row{
					{int64(200)},
					{int64(300)},
				},
			},
			{
				Query: "CALL p1(5)",
				Expected: []sql.Row{
					{int64(10)},
					{int64(15)},
				},
			},
		},
	},
	{
		Name: "INSERT INTO SELECT doesn't override SELECT",
		SetUpScript: []string{
			"CREATE TABLE t1(pk BIGINT PRIMARY KEY)",
			"CREATE TABLE t2(pk BIGINT PRIMARY KEY)",
			"INSERT INTO t1 VALUES (2), (3)",
			"INSERT INTO t2 VALUES (1)",
			`CREATE PROCEDURE p1(x BIGINT)
BEGIN
	DELETE FROM t2 WHERE pk > 1;
	INSERT INTO t2 SELECT pk FROM t1;
	SELECT * FROM t2;
	INSERT INTO t2 SELECT pk + 10 FROM t1;
	IF x = 1 THEN
		SELECT * FROM t2;
	END IF;
END;`,
		},
		Assertions: []ScriptTestAssertion{
			{
				Query: "CALL p1(0)",
				Expected: []sql.Row{
					{int64(1)},
					{int64(2)},
					{int64(3)},
				},
			},
			{
				Query: "CALL p1(1)",
				Expected: []sql.Row{
					{int64(1)},
					{int64(2)},
					{int64(3)},
					{int64(12)},
					{int64(13)},
				},
			},
		},
	},
	{
		Name: "Parameters resolve inside of INSERT",
		SetUpScript: []string{
			`CREATE TABLE items (
	id INT PRIMARY KEY AUTO_INCREMENT,
	item TEXT NOT NULL
);`,
			`CREATE PROCEDURE add_item (IN txt TEXT) MODIFIES SQL DATA
INSERT INTO items (item) VALUES (txt)`,
		},
		Assertions: []ScriptTestAssertion{
			{
				SkipResultCheckOnServerEngine: true, // call depends on stored procedure stmt for whether to use 'query' or 'exec' from go sql driver.
				Query:                         "CALL add_item('A test item');",
				Expected: []sql.Row{
					{types.OkResult{RowsAffected: 1, InsertID: 1}},
				},
			},
			{
				Query: "SELECT * FROM items;",
				Expected: []sql.Row{
					{1, "A test item"},
				},
			},
		},
	},
	{
		Name: "Parameters resolve inside of SELECT UNION",
		SetUpScript: []string{
			"CREATE TABLE t1(pk BIGINT PRIMARY KEY, v1 BIGINT)",
			"INSERT INTO t1 VALUES (1, 2)",
			"SELECT pk, v1 FROM t1 UNION SELECT 1, 2;",
			`CREATE PROCEDURE p1(x BIGINT, y BIGINT)
BEGIN
	SELECT pk+x, v1+y FROM t1 UNION SELECT x, y;
END;`,
			`CREATE PROCEDURE p2(u BIGINT, v BIGINT) SELECT pk+u, v1+v FROM t1 UNION SELECT u, v;`,
		},
		Assertions: []ScriptTestAssertion{
			{
				Query: "CALL p1(3, 4)",
				Expected: []sql.Row{
					{4, 6},
					{3, 4},
				},
			},
			{
				Query: "CALL p2(5, 6)",
				Expected: []sql.Row{
					{6, 8},
					{5, 6},
				},
			},
		},
	},
	{
		Name: "Parameters resolve inside of REPLACE",
		SetUpScript: []string{
			`CREATE TABLE items (
	id INT PRIMARY KEY AUTO_INCREMENT,
	item INT NOT NULL
);`,
			`CREATE PROCEDURE add_item (IN num INT) MODIFIES SQL DATA
BEGIN
	REPLACE INTO items (item) VALUES (5), (num), (num+1);
END`,
		},
		Assertions: []ScriptTestAssertion{
			{
				SkipResultCheckOnServerEngine: true, // call depends on stored procedure stmt for whether to use 'query' or 'exec' from go sql driver.
				Query:                         "CALL add_item(6);",
				Expected: []sql.Row{
					{types.NewOkResult(3)},
				},
			},
			{
				Query: "SELECT * FROM items ORDER BY 1;",
				Expected: []sql.Row{
					{1, 5},
					{2, 6},
					{3, 7},
				},
			},
		},
	},
	{
		Name: "Parameters resolve inside of INSERT INTO SELECT",
		SetUpScript: []string{
			"CREATE TABLE t1(pk BIGINT PRIMARY KEY)",
			"CREATE TABLE t2(pk BIGINT PRIMARY KEY)",
			"INSERT INTO t1 VALUES (1), (2)",
			`CREATE PROCEDURE p1(x BIGINT)
BEGIN
	TRUNCATE t2;
	INSERT INTO t2 SELECT pk+x FROM t1;
	SELECT * FROM t2;
END;`,
		},
		Assertions: []ScriptTestAssertion{
			{
				Query: "CALL p1(0)",
				Expected: []sql.Row{
					{int64(1)},
					{int64(2)},
				},
			},
			{
				Query: "CALL p1(5)",
				Expected: []sql.Row{
					{int64(6)},
					{int64(7)},
				},
			},
		},
	},
	{
		Name: "Subquery on SET user variable captures parameter",
		SetUpScript: []string{
			`CREATE PROCEDURE p1(x VARCHAR(20)) BEGIN SET @randomvar = (SELECT LENGTH(x)); SELECT @randomvar; END;`,
		},
		Assertions: []ScriptTestAssertion{
			{
				SkipResultCheckOnServerEngine: true, // the user var has null type, which returns nil value over the wire.
				Query:                         "CALL p1('hi')",
				Expected: []sql.Row{
					{int64(2)},
				},
			},
			{
				Query: "CALL p1('hello')",
				Expected: []sql.Row{
					{int64(5)},
				},
			},
		},
	},
	{
		Name: "Simple SELECT INTO",
		SetUpScript: []string{
			"CREATE PROCEDURE testabc(IN x DOUBLE, IN y DOUBLE, OUT abc DOUBLE) SELECT x*y INTO abc",
			"CALL testabc(2, 3, @res1)",
			"CALL testabc(9, 9.5, @res2)",
		},
		Assertions: []ScriptTestAssertion{
			{
				Query:    "SELECT @res1",
				Expected: []sql.Row{{float64(6)}},
			},
			{
				Query:    "SELECT @res2",
				Expected: []sql.Row{{float64(85.5)}},
			},
		},
	},
	{
		Name: "Multiple variables in SELECT INTO",
		SetUpScript: []string{
			"CREATE PROCEDURE new_proc(IN x DOUBLE, IN y DOUBLE, OUT abc DOUBLE, OUT def DOUBLE) SELECT x*y, x+y INTO abc, def",
			"CALL new_proc(2, 3, @res1, @res2)",
			"CALL new_proc(9, 9.5, @res3, @res4)",
		},
		Assertions: []ScriptTestAssertion{
			{
				Query:    "SELECT @res1, @res2",
				Expected: []sql.Row{{float64(6), float64(5)}},
			},
			{
				Query:    "SELECT @res3, @res4",
				Expected: []sql.Row{{float64(85.5), float64(18.5)}},
			},
		},
	},
	{
		Name: "SELECT INTO with condition",
		SetUpScript: []string{
			"CREATE TABLE inventory (item_id int primary key, shelf_id int, items varchar(100))",
			"INSERT INTO inventory VALUES (1, 1, 'a'), (2, 1, 'b'), (3, 2, 'c'), (4, 1, 'd'), (5, 4, 'e')",
			"CREATE PROCEDURE in_stock (IN p_id INT, OUT p_count INT) SELECT COUNT(*) FROM inventory WHERE shelf_id = p_id INTO p_count",
			"CALL in_stock(1, @shelf1)",
			"CALL in_stock(2, @shelf2)",
			"CALL in_stock(3, @shelf3)",
		},
		Assertions: []ScriptTestAssertion{
			{
				Query:    "SELECT @shelf1, @shelf2, @shelf3",
				Expected: []sql.Row{{3, 1, 0}},
			},
		},
	},
	{
		Name: "SELECT INTO with group by, order by and limit",
		SetUpScript: []string{
			"CREATE TABLE inventory (item_id int primary key, shelf_id int, item varchar(10))",
			"INSERT INTO inventory VALUES (1, 1, 'a'), (2, 1, 'b'), (3, 2, 'c'), (4, 1, 'd'), (5, 4, 'e')",
			"CREATE PROCEDURE first_shelf (OUT p_count INT) SELECT COUNT(*) FROM inventory GROUP BY shelf_id ORDER BY shelf_id ASC LIMIT 1 INTO p_count",
			"CREATE PROCEDURE last_shelf (OUT p_count INT) SELECT COUNT(*) FROM inventory GROUP BY shelf_id ORDER BY shelf_id DESC LIMIT 1 INTO p_count",
			"CALL first_shelf(@result1)",
			"CALL last_shelf(@result2)",
		},
		Assertions: []ScriptTestAssertion{
			{
				Query:    "SELECT @result1",
				Expected: []sql.Row{{3}},
			},
			{
				Query:    "SELECT @result2",
				Expected: []sql.Row{{1}},
			},
		},
	},
	{
		Name: "multiple SELECT INTO in begin end block",
		SetUpScript: []string{
			"CREATE TABLE inventory (item_id int primary key, shelf_id int, item varchar(10))",
			"INSERT INTO inventory VALUES (1, 1, 'a'), (2, 1, 'b'), (3, 2, 'c'), (4, 1, 'd'), (5, 4, 'e')",
			"CREATE PROCEDURE random_info(OUT p_count1 INT, OUT p_count2 VARCHAR(10)) BEGIN " +
				"SELECT COUNT(*) FROM inventory GROUP BY shelf_id ORDER BY shelf_id ASC LIMIT 1 INTO p_count1;" +
				"SELECT item INTO p_count2 FROM inventory WHERE shelf_id = 1 ORDER BY item DESC LIMIT 1; " +
				"END",
			"CALL random_info(@s1, @s2)",
		},
		Assertions: []ScriptTestAssertion{
			{
				Query:    "SELECT @s1, @s2",
				Expected: []sql.Row{{3, "d"}},
			},
		},
	},
	{
		Name: "multiple statement with single SELECT INTO in begin end block",
		SetUpScript: []string{
			"CREATE TABLE inventory (item_id int primary key, shelf_id int, item varchar(10))",
			"INSERT INTO inventory VALUES (1, 1, 'a'), (2, 1, 'b'), (3, 2, 'c'), (4, 1, 'd'), (5, 4, 'e')",
			`
CREATE PROCEDURE count_and_print(IN p_shelf_id INT, OUT p_count INT)
BEGIN
	SELECT item FROM inventory WHERE shelf_id = p_shelf_id ORDER BY item ASC;
	SELECT COUNT(*) INTO p_count FROM inventory WHERE shelf_id = p_shelf_id;
END`,
		},
		Assertions: []ScriptTestAssertion{
			{
				Query:    "CALL count_and_print(1, @total)",
				Expected: []sql.Row{{"a"}, {"b"}, {"d"}},
			},
			{
				Query:    "SELECT @total",
				Expected: []sql.Row{{3}},
			},
		},
	},
	{
		Name: "DECLARE variables, proper nesting support",
		SetUpScript: []string{
			`CREATE PROCEDURE p1(OUT x BIGINT)
BEGIN
	DECLARE a INT;
	DECLARE b MEDIUMINT;
	DECLARE c VARCHAR(20);
	SELECT 1, 2, 'a' INTO a, b, c;
	BEGIN
		DECLARE b MEDIUMINT;
		SET a = 4;
		SET b = 5;
	END;
	SET x = a + b;
	SELECT a, b, c;
END;`,
		},
		Assertions: []ScriptTestAssertion{
			{
				Query: "CALL p1(@x);",
				Expected: []sql.Row{
					{4, 2, "a"},
				},
			},
			{
				Query: "SELECT @x;",
				Expected: []sql.Row{
					{6},
				},
			},
		},
	},
	{
		Name: "DECLARE multiple variables, same statement",
		SetUpScript: []string{
			`CREATE PROCEDURE p1()
BEGIN
	DECLARE a, b, c INT;
	SELECT 2, 3, 4 INTO a, b, c;
	SELECT a + b + c;
END;`,
		},
		Assertions: []ScriptTestAssertion{
			{
				Query: "CALL p1();",
				Expected: []sql.Row{
					{9},
				},
			},
		},
	},
	{
		Name: "DECLARE variable shadows parameter",
		SetUpScript: []string{
			`CREATE PROCEDURE p1(INOUT x INT)
BEGIN
	DECLARE x INT;
	SET x = 5;
END;`,
		},
		Assertions: []ScriptTestAssertion{
			{
				Query:    "SET @x = 2;",
				Expected: []sql.Row{{types.NewOkResult(0)}},
			},
			{
				// TODO: Set statements don't return anything for whatever reason
				SkipResultCheckOnServerEngine: true,
				Query:                         "CALL p1(@x);",
				Expected: []sql.Row{
					{types.NewOkResult(0)},
				},
			},
			{
				Query: "SELECT @x;",
				Expected: []sql.Row{
					{2},
				},
			},
		},
	},
	{
		Name: "DECLARE CONDITION",
		SetUpScript: []string{
			`CREATE PROCEDURE p1(x INT)
BEGIN
	DECLARE specialty CONDITION FOR SQLSTATE '45000';
	DECLARE specialty2 CONDITION FOR SQLSTATE '02000';
	IF x = 0 THEN
		SIGNAL SQLSTATE '01000';
	ELSEIF x = 1 THEN
		SIGNAL SQLSTATE '45000'
			SET MESSAGE_TEXT = 'A custom error occurred 1';
	ELSEIF x = 2 THEN
		SIGNAL specialty
			SET MESSAGE_TEXT = 'A custom error occurred 2', MYSQL_ERRNO = 1002;
	ELSEIF x = 3 THEN
		SIGNAL specialty;
	ELSEIF x = 4 THEN
		SIGNAL specialty2;
	ELSE
		SIGNAL SQLSTATE '45000'
			SET MESSAGE_TEXT = 'An error occurred', MYSQL_ERRNO = 1001;
	END IF;
	BEGIN
		DECLARE specialty3 CONDITION FOR SQLSTATE '45000';
	END;
END;`,
		},
		Assertions: []ScriptTestAssertion{
			{
				Query:          "CALL p1(0)",
				ExpectedErrStr: "warnings not yet implemented",
			},
			{
				Query:          "CALL p1(1)",
				ExpectedErrStr: "A custom error occurred 1 (errno 1644) (sqlstate 45000)",
			},
			{
				Query:          "CALL p1(2)",
				ExpectedErrStr: "A custom error occurred 2 (errno 1002) (sqlstate 45000)",
			},
			{
				Query:          "CALL p1(3)",
				ExpectedErrStr: "Unhandled user-defined exception condition (errno 1644) (sqlstate 45000)",
			},
			{
				Query:          "CALL p1(4)",
				ExpectedErrStr: "Unhandled user-defined not found condition (errno 1643) (sqlstate 02000)",
			},
			{
				Query:          "CALL p1(5)",
				ExpectedErrStr: "An error occurred (errno 1001) (sqlstate 45000)",
			},
		},
	},
	{
		Name: "DECLARE CONDITION nesting priority",
		SetUpScript: []string{
			`CREATE PROCEDURE p1(x INT)
BEGIN
	DECLARE cond_name CONDITION FOR SQLSTATE '02000';
	BEGIN
		DECLARE cond_name CONDITION FOR SQLSTATE '45000';
		IF x = 0 THEN
			SIGNAL cond_name;
		END IF;
	END;
	SIGNAL cond_name;
END;`,
			`CREATE PROCEDURE p2(x INT)
BEGIN
	DECLARE cond_name CONDITION FOR SQLSTATE '45000';
	BEGIN
		DECLARE cond_name CONDITION FOR SQLSTATE '02000';
		IF x = 0 THEN
			SIGNAL cond_name;
		END IF;
	END;
	SIGNAL cond_name;
END;`,
		},
		Assertions: []ScriptTestAssertion{
			{
				Query:          "CALL p1(0)",
				ExpectedErrStr: "Unhandled user-defined exception condition (errno 1644) (sqlstate 45000)",
			},
			{
				Query:          "CALL p1(1)",
				ExpectedErrStr: "Unhandled user-defined not found condition (errno 1643) (sqlstate 02000)",
			},
			{
				Query:          "CALL p2(0)",
				ExpectedErrStr: "Unhandled user-defined not found condition (errno 1643) (sqlstate 02000)",
			},
			{
				Query:          "CALL p2(1)",
				ExpectedErrStr: "Unhandled user-defined exception condition (errno 1644) (sqlstate 45000)",
			},
		},
	},
	{
		Name: "FETCH multiple rows",
		SetUpScript: []string{
			`CREATE TABLE t1 (pk BIGINT PRIMARY KEY);`,
			`CREATE PROCEDURE p1()
BEGIN
	DECLARE a, b INT;
	DECLARE cur1 CURSOR FOR SELECT pk FROM t1;
	DELETE FROM t1;
    INSERT INTO t1 VALUES (1), (2);
    OPEN cur1;
    FETCH cur1 INTO a;
    FETCH cur1 INTO b;
    CLOSE cur1;
    SELECT a, b;
END;`,
		},
		Assertions: []ScriptTestAssertion{
			{
				Query: "CALL p1();",
				Expected: []sql.Row{
					{1, 2},
				},
			},
		},
	},
	{
		Name: "FETCH with multiple opens and closes",
		SetUpScript: []string{
			`CREATE TABLE t1 (pk BIGINT PRIMARY KEY);`,
			`CREATE PROCEDURE p1()
BEGIN
	DECLARE a, b INT;
	DECLARE cur1 CURSOR FOR SELECT pk FROM t1;
	DELETE FROM t1;
    INSERT INTO t1 VALUES (1);
    OPEN cur1;
    FETCH cur1 INTO a;
    CLOSE cur1;
	UPDATE t1 SET pk = 2;
    OPEN cur1;
    FETCH cur1 INTO b;
    CLOSE cur1;
    SELECT a, b;
END;`,
		},
		Assertions: []ScriptTestAssertion{
			{
				Query: "CALL p1();",
				Expected: []sql.Row{
					{1, 2},
				},
			},
		},
	},
	{
		Name: "issue 7458: proc params as limit values",
		SetUpScript: []string{
			"create table t (i int primary key);",
			"insert into t values (0), (1), (2), (3)",
			"CREATE PROCEDURE limited(the_limit int, the_offset bigint) SELECT * FROM t LIMIT the_limit OFFSET the_offset",
			"CREATE PROCEDURE limited_uns(the_limit int unsigned, the_offset bigint unsigned) SELECT * FROM t LIMIT the_limit OFFSET the_offset",
		},
		Assertions: []ScriptTestAssertion{
			{
				Query:    "call limited(1,0)",
				Expected: []sql.Row{{0}},
			},
			{
				Query:    "call limited(2,0)",
				Expected: []sql.Row{{0}, {1}},
			},
			{
				Query:    "call limited(2,2)",
				Expected: []sql.Row{{2}, {3}},
			},
			{
				Query:    "call limited_uns(2,2)",
				Expected: []sql.Row{{2}, {3}},
			},
			{
				Query:          "CREATE PROCEDURE limited_inv(the_limit CHAR(3), the_offset INT) SELECT * FROM t LIMIT the_limit OFFSET the_offset",
				ExpectedErrStr: "the variable 'the_limit' has a non-integer based type: char(3)",
			},
			{
				Query:          "CREATE PROCEDURE limited_inv(the_limit float, the_offset INT) SELECT * FROM t LIMIT the_limit OFFSET the_offset",
				ExpectedErrStr: "the variable 'the_limit' has a non-integer based type: float",
			},
		},
	},
	{
		Name: "FETCH captures state at OPEN",
		SetUpScript: []string{
			`CREATE TABLE t1 (pk BIGINT PRIMARY KEY);`,
			`CREATE PROCEDURE p1()
BEGIN
	DECLARE a, b INT;
	DECLARE cur1 CURSOR FOR SELECT pk FROM t1;
	DELETE FROM t1;
    INSERT INTO t1 VALUES (1);
    OPEN cur1;
	UPDATE t1 SET pk = 2;
    FETCH cur1 INTO a;
    CLOSE cur1;
    OPEN cur1;
    FETCH cur1 INTO b;
    CLOSE cur1;
    SELECT a, b;
END;`,
		},
		Assertions: []ScriptTestAssertion{
			{
				Query: "CALL p1();",
				Expected: []sql.Row{
					{1, 2},
				},
			},
		},
	},
	{
		Name: "FETCH implicitly closes",
		SetUpScript: []string{
			`CREATE TABLE t1 (pk BIGINT PRIMARY KEY);`,
			`CREATE PROCEDURE p1()
BEGIN
	DECLARE a INT;
	DECLARE cur1 CURSOR FOR SELECT pk FROM t1;
	DELETE FROM t1;
    INSERT INTO t1 VALUES (4);
    OPEN cur1;
    FETCH cur1 INTO a;
    SELECT a;
END;`,
		},
		Assertions: []ScriptTestAssertion{
			{
				Query: "CALL p1();",
				Expected: []sql.Row{
					{4},
				},
			},
		},
	},
	{
		Name: "IF and IF/ELSE blocks inside EXIT HANDLER",
		SetUpScript: []string{
			`CREATE PROCEDURE if_only()
BEGIN
	DECLARE v_flag BOOLEAN DEFAULT TRUE;
	DECLARE EXIT HANDLER FOR SQLEXCEPTION
	BEGIN
		IF v_flag THEN
			SET @result = 'HANDLED';
		END IF;
	END;
	INSERT INTO table_that_does_not_exist VALUES (1);
	SET @result = 'UNEXPECTED_SUCCESS';
END;`,
			`CREATE PROCEDURE if_else(flag BOOLEAN)
BEGIN
	DECLARE EXIT HANDLER FOR SQLEXCEPTION
	BEGIN
		IF flag THEN
			SET @result = 'HANDLED_TRUE';
		ELSE
			SET @result = 'HANDLED_FALSE';
		END IF;
	END;
	INSERT INTO table_that_does_not_exist VALUES (1);
	SET @result = 'UNEXPECTED_SUCCESS';
END;`,
			`CREATE PROCEDURE while_loop()
BEGIN
	DECLARE i INT DEFAULT 0;
	DECLARE EXIT HANDLER FOR SQLEXCEPTION
	BEGIN
		WHILE i < 3 DO
			SET i = i + 1;
		END WHILE;
		SET @result = i;
	END;
	INSERT INTO table_that_does_not_exist VALUES (1);
	SET @result = 'UNEXPECTED_SUCCESS';
END;`,
		},
		Assertions: []ScriptTestAssertion{
			{
				Query:    "CALL if_only();",
				Expected: []sql.Row{{types.NewOkResult(0)}},
			},
			{
				Query:    "SELECT @result;",
				Expected: []sql.Row{{"HANDLED"}},
			},
			{
				Query:    "CALL if_else(true);",
				Expected: []sql.Row{{types.NewOkResult(0)}},
			},
			{
				Query:    "SELECT @result;",
				Expected: []sql.Row{{"HANDLED_TRUE"}},
			},
			{
				Query:    "CALL if_else(false);",
				Expected: []sql.Row{{types.NewOkResult(0)}},
			},
			{
				Query:    "SELECT @result;",
				Expected: []sql.Row{{"HANDLED_FALSE"}},
			},
			{
				Query:    "CALL while_loop();",
				Expected: []sql.Row{{types.NewOkResult(0)}},
			},
			{
				Query:    "SELECT @result;",
				Expected: []sql.Row{{int64(3)}},
			},
		},
	},
	{
		Name: "SQLEXCEPTION declare handler",
		SetUpScript: []string{
			`DROP TABLE IF EXISTS t1;`,
			`CREATE TABLE t1 (pk BIGINT PRIMARY KEY);`,
			`CREATE PROCEDURE eof()
BEGIN
	DECLARE a, b INT DEFAULT 1;
    DECLARE cur1 CURSOR FOR SELECT * FROM t1;
    OPEN cur1;
    BEGIN
		DECLARE EXIT HANDLER FOR SQLEXCEPTION SET a = 7;
		tloop: LOOP
			FETCH cur1 INTO b;
            IF a > 1000 THEN
				LEAVE tloop;
            END IF;
		END LOOP;
    END;
    CLOSE cur1;
    SELECT a;
END;`,
			`CREATE PROCEDURE duplicate_key()
BEGIN
	DECLARE a, b INT DEFAULT 1;
	BEGIN
		DECLARE EXIT HANDLER FOR SQLEXCEPTION SET a = 7;
		INSERT INTO t1 values (0);
	END;
	SELECT a;
END;`,
		},
		Assertions: []ScriptTestAssertion{
			{
				// TODO: MySQL returns: ERROR: 1329: No data - zero rows fetched, selected, or processed
				Query:          "CALL eof();",
				ExpectedErrStr: "exhausted fetch iterator",
			},
			{
				Query:    "CALL duplicate_key();",
				Expected: []sql.Row{{1}},
			},
			{
				Query:    "CALL duplicate_key();",
				Expected: []sql.Row{{7}},
			},
		},
	},
	{
		Name: "DECLARE CONTINUE HANDLER",
		SetUpScript: []string{
			"CREATE TABLE t1(id CHAR(16) primary key, data INT)",
			"CREATE TABLE t2(i INT)",
			"CREATE TABLE t3(id CHAR(16) primary key, data INT)",
			`CREATE PROCEDURE curdemo()
BEGIN
  DECLARE done INT DEFAULT FALSE;
  DECLARE a CHAR(16);
  DECLARE b, c INT;
  DECLARE cur1 CURSOR FOR SELECT id,data FROM t1;
  DECLARE cur2 CURSOR FOR SELECT i FROM t2;
  DECLARE CONTINUE HANDLER FOR NOT FOUND SET done = TRUE;

  OPEN cur1;
  OPEN cur2;

  read_loop: LOOP
    FETCH cur1 INTO a, b;
    FETCH cur2 INTO c;
    IF done THEN
      LEAVE read_loop;
    END IF;
    IF b < c THEN
      INSERT INTO t3 VALUES (a,b);
    ELSE
      INSERT INTO t3 VALUES (a,c);
    END IF;
  END LOOP;

  CLOSE cur1;
  CLOSE cur2;
  SELECT "success";
END`,
		},
		Assertions: []ScriptTestAssertion{
			{
				Query:    "CALL curdemo()",
				Expected: []sql.Row{{"success"}},
			},
			{
				Query:    "SELECT * from t3",
				Expected: []sql.Row{},
			},
			{
				Query: "INSERT INTO t1 values ('a', 10), ('b', 20)",
			},
			{
				Query: "INSERT INTO t2 values (15), (15)",
			},
			{
				Query:    "CALL curdemo()",
				Expected: []sql.Row{{"success"}},
			},
			{
				Query:    "SELECT * from t3",
				Expected: []sql.Row{{"a", 10}, {"b", 15}},
			},
		},
	},
	// https://github.com/dolthub/dolt/issues/6742
	{
		Name: "Test cursor continue-handler checksum loops",
		SetUpScript: []string{
			"CREATE TABLE checksums(id INT AUTO_INCREMENT PRIMARY KEY,checksum VARCHAR(40))",
			"INSERT INTO checksums VALUES(1,SHA('macneale'))",
			`CREATE PROCEDURE calculate_checksum()
BEGIN
 DECLARE done INT DEFAULT 0;
 DECLARE current_checksum VARCHAR(40);
 DECLARE concat_string VARCHAR(10000) DEFAULT '';
 DECLARE cur CURSOR FOR SELECT checksum FROM checksums ORDER BY id;
 DECLARE CONTINUE HANDLER FOR NOT FOUND SET done=1;
 OPEN cur;
 read_loop: LOOP
  FETCH cur INTO current_checksum;
  IF done THEN LEAVE read_loop; END IF;
  SET concat_string=CONCAT(concat_string,current_checksum);
 END LOOP;
 CLOSE cur;
 INSERT INTO checksums(checksum) VALUES(SHA1(concat_string));
END`,
			"CALL calculate_checksum()",
		},
		Assertions: []ScriptTestAssertion{
			{Query: "SELECT * FROM checksums ORDER BY id", Expected: []sql.Row{{int32(1), "ca530ba53d2e3b54206e62c7ab257657b7367cc7"}, {int32(2), "89fa71febbc9effd2fa58c7441ad2ed899fcdcf1"}}},
		},
	},
	{
		Name: "DECLARE HANDLERs exit according to the block they were declared in",
		SetUpScript: []string{
			`DROP TABLE IF EXISTS t1;`,
			`CREATE TABLE t1 (pk BIGINT PRIMARY KEY);`,
			`CREATE PROCEDURE outer_declare()
BEGIN
	DECLARE a, b INT DEFAULT 1;
    DECLARE cur1 CURSOR FOR SELECT * FROM t1;
	DECLARE EXIT HANDLER FOR NOT FOUND SET a = 1001;
    OPEN cur1;
    BEGIN
		tloop: LOOP
			FETCH cur1 INTO b;
            IF a > 1000 THEN
				LEAVE tloop;
            END IF;
		END LOOP;
    END;
    CLOSE cur1;
    SELECT a;
END;`,
			`CREATE PROCEDURE inner_declare()
BEGIN
	DECLARE a, b INT DEFAULT 1;
    DECLARE cur1 CURSOR FOR SELECT * FROM t1;
	DECLARE EXIT HANDLER FOR NOT FOUND SET a = a + 1;
    OPEN cur1;
    BEGIN
		DECLARE EXIT HANDLER FOR NOT FOUND SET a = 1001;
		tloop: LOOP
			FETCH cur1 INTO b;
            IF a > 1000 THEN
				LEAVE tloop;
            END IF;
		END LOOP;
    END;
    CLOSE cur1;
    SELECT a;
END;`,
		},
		Assertions: []ScriptTestAssertion{
			{
				// TODO: Set statements don't return anything for whatever reason
				SkipResultCheckOnServerEngine: true,
				Query:                         "CALL outer_declare();",
				Expected: []sql.Row{
					{types.NewOkResult(0)},
				},
			},
			{
				Query: "CALL inner_declare();",
				Expected: []sql.Row{
					{1001},
				},
			},
		},
	},
	{
		Name: "Labeled BEGIN...END",
		SetUpScript: []string{
			`CREATE PROCEDURE p1()
BEGIN
	DECLARE a INT DEFAULT 1;
	tblock: BEGIN
		LOOP
			SET a = a + 3;
			LEAVE tblock;
		END LOOP;
	END;
	SELECT a;
END;`,
		},
		Assertions: []ScriptTestAssertion{
			{
				Query: "CALL p1();",
				Expected: []sql.Row{
					{4},
				},
			},
			{
				Query:       `CREATE PROCEDURE p2() BEGIN tblock: BEGIN ITERATE tblock; END; END;`,
				ExpectedErr: sql.ErrLoopLabelNotFound,
			},
		},
	},
	{
		Name: "REPEAT runs loop before first evaluation",
		SetUpScript: []string{
			`CREATE PROCEDURE p1()
BEGIN
	DECLARE a INT DEFAULT 10;
	REPEAT
		SET a = a * 5;
	UNTIL a > 0
	END REPEAT;
    SELECT a;
END;`,
		},
		Assertions: []ScriptTestAssertion{
			{
				Query: "CALL p1();",
				Expected: []sql.Row{
					{50},
				},
			},
		},
	},
	{
		Name: "WHILE runs evaluation before first loop",
		SetUpScript: []string{
			`CREATE PROCEDURE p1()
BEGIN
	DECLARE a INT DEFAULT 10;
	WHILE a < 10 DO
		SET a = a * 10;
	END WHILE;
    SELECT a;
END;`,
		},
		Assertions: []ScriptTestAssertion{
			{
				Query: "CALL p1();",
				Expected: []sql.Row{
					{10},
				},
			},
		},
	},
	{
		Name: "ITERATE and LEAVE LOOP",
		SetUpScript: []string{
			`CREATE TABLE t1 (pk BIGINT PRIMARY KEY);`,
			`INSERT INTO t1 VALUES (1), (2), (3), (4), (5), (6), (7), (8), (9)`,
			`CREATE PROCEDURE p1()
BEGIN
	DECLARE a, b INT DEFAULT 1;
    DECLARE cur1 CURSOR FOR SELECT * FROM t1;
	DECLARE EXIT HANDLER FOR NOT FOUND BEGIN END;
    OPEN cur1;
    BEGIN
		tloop: LOOP
			FETCH cur1 INTO b;
			SET a = (a + b) * 10;
            IF a < 1000 THEN
				ITERATE tloop;
			ELSE
				LEAVE tloop;
            END IF;
		END LOOP;
    END;
    CLOSE cur1;
    SELECT a;
END;`,
		},
		Assertions: []ScriptTestAssertion{
			{
				Query: "CALL p1();",
				Expected: []sql.Row{
					{2230},
				},
			},
		},
	},
	{
		Name: "ITERATE and LEAVE REPEAT",
		SetUpScript: []string{
			`CREATE TABLE t1 (pk BIGINT PRIMARY KEY);`,
			`INSERT INTO t1 VALUES (1), (2), (3), (4), (5), (6), (7), (8), (9)`,
			`CREATE PROCEDURE p1()
BEGIN
	DECLARE a, b INT DEFAULT 1;
    DECLARE cur1 CURSOR FOR SELECT * FROM t1;
	DECLARE EXIT HANDLER FOR NOT FOUND BEGIN END;
    OPEN cur1;
    BEGIN
		tloop: REPEAT
			FETCH cur1 INTO b;
			SET a = (a + b) * 10;
            IF a < 1000 THEN
				ITERATE tloop;
			ELSE
				LEAVE tloop;
            END IF;
		UNTIL false
		END REPEAT;
    END;
    CLOSE cur1;
    SELECT a;
END;`,
		},
		Assertions: []ScriptTestAssertion{
			{
				Query: "CALL p1();",
				Expected: []sql.Row{
					{2230},
				},
			},
		},
	},
	{
		Name: "ITERATE and LEAVE WHILE",
		SetUpScript: []string{
			`CREATE TABLE t1 (pk BIGINT PRIMARY KEY);`,
			`INSERT INTO t1 VALUES (1), (2), (3), (4), (5), (6), (7), (8), (9)`,
			`CREATE PROCEDURE p1()
BEGIN
	DECLARE a, b INT DEFAULT 1;
    DECLARE cur1 CURSOR FOR SELECT * FROM t1;
	DECLARE EXIT HANDLER FOR NOT FOUND BEGIN END;
    OPEN cur1;
    BEGIN
		tloop: WHILE true DO
			FETCH cur1 INTO b;
			SET a = (a + b) * 10;
            IF a < 1000 THEN
				ITERATE tloop;
			ELSE
				LEAVE tloop;
            END IF;
		END WHILE;
    END;
    CLOSE cur1;
    SELECT a;
END;`,
		},
		Assertions: []ScriptTestAssertion{
			{
				Query: "CALL p1();",
				Expected: []sql.Row{
					{2230},
				},
			},
		},
	},
	{
		Name: "Handle setting an uninitialized user variable",
		SetUpScript: []string{
			`CREATE PROCEDURE p1(INOUT param VARCHAR(10))
BEGIN
	SELECT param;
	SET param = '5';
END`,
		},
		Assertions: []ScriptTestAssertion{
			{
				Query: "CALL p1(@uservar4);",
				Expected: []sql.Row{
					{nil},
				},
			},
			{
				Query: "SELECT @uservar4;",
				Expected: []sql.Row{
					{"5"},
				},
			},
		},
	},
	{
		Name: "Dolt Issue #4980",
		SetUpScript: []string{
			`CREATE TABLE person_cal_entries (id VARCHAR(36) PRIMARY KEY, cal_entry_id_fk VARCHAR(36), person_id_fk VARCHAR(36));`,
			`CREATE TABLE personnel (id VARCHAR(36) PRIMARY KEY, event_id VARCHAR(36));`,
			`CREATE TABLE season_participants (person_id_fk VARCHAR(36), season_id_fk VARCHAR(36));`,
			`CREATE TABLE cal_entries (id VARCHAR(36) PRIMARY KEY, season_id_fk VARCHAR(36));`,
			`INSERT INTO personnel VALUES ('6140e23e-7b9b-11ed-a1eb-0242ac120002', 'c546abc4-7b9b-11ed-a1eb-0242ac120002');`,
			`INSERT INTO season_participants VALUES ('6140e23e-7b9b-11ed-a1eb-0242ac120002', '46d7041e-7b9b-11ed-a1eb-0242ac120002');`,
			`INSERT INTO cal_entries VALUES ('cb8ba301-6c27-4bf8-b99b-617082d72621', '46d7041e-7b9b-11ed-a1eb-0242ac120002');`,
			`CREATE PROCEDURE create_cal_entries_for_event(IN event_id VARCHAR(36))
BEGIN
    INSERT INTO person_cal_entries (id, cal_entry_id_fk, person_id_fk)
    SELECT 'd17cb898-7b9b-11ed-a1eb-0242ac120002' as id, event_id as cal_entry_id_fk, id as person_id_fk
    FROM personnel
    WHERE id IN (
        SELECT person_id_fk
        FROM season_participants
        WHERE season_id_fk = (
            SELECT season_id_fk
            FROM cal_entries
            WHERE id = event_id
        )
    );
END`,
		},
		Assertions: []ScriptTestAssertion{
			{
				SkipResultCheckOnServerEngine: true, // call depends on stored procedure stmt for whether to use 'query' or 'exec' from go sql driver.
				Query:                         "call create_cal_entries_for_event('cb8ba301-6c27-4bf8-b99b-617082d72621');",
				Expected: []sql.Row{
					{types.NewOkResult(1)},
				},
			},
			{
				Query: "SELECT * FROM person_cal_entries;",
				Expected: []sql.Row{
					{"d17cb898-7b9b-11ed-a1eb-0242ac120002", "cb8ba301-6c27-4bf8-b99b-617082d72621", "6140e23e-7b9b-11ed-a1eb-0242ac120002"},
				},
			},
		},
	},
	{
		Name: "Conditional expression where body has its own columns",
		SetUpScript: []string{
			"CREATE TABLE test (id INT);",
		},
		Assertions: []ScriptTestAssertion{
			{
				Query: `
CREATE PROCEDURE populate(IN val INT)
BEGIN
	IF (SELECT COUNT(*) FROM test where id = val) = 0 THEN
        INSERT INTO test (id) VALUES (val);
    END IF;
END;`,
				Expected: []sql.Row{{types.OkResult{}}},
			},
			{
				Query: "CALL populate(1);",
				Expected: []sql.Row{{types.OkResult{
					RowsAffected: 1,
				}}},
				SkipResultCheckOnServerEngine: true,
			},
			{
				Query: "SELECT * FROM test;",
				Expected: []sql.Row{
					{1},
				},
			},
		},
	},
	{
		Name: "Nested subquery in conditional expression where body has its own columns",
		SetUpScript: []string{
			"CREATE TABLE test (id INT);",
		},
		Assertions: []ScriptTestAssertion{
			{
				Query: `
CREATE PROCEDURE populate(IN val INT)
BEGIN
	IF (SELECT COUNT(*) FROM test where (select t2.id from test t2 where t2.id = test.id) = val) = 0 THEN
        INSERT INTO test (id) VALUES (val);
    END IF;
END;`,
				Expected: []sql.Row{{types.OkResult{}}},
			},
			{
				Query: "CALL populate(1);",
				Expected: []sql.Row{{types.OkResult{
					RowsAffected: 1,
				}}},
				SkipResultCheckOnServerEngine: true,
			},
			{
				Query: "SELECT * FROM test;",
				Expected: []sql.Row{
					{1},
				},
			},
		},
	},
	{
		Name: "Conditional expression with else doesn't have body columns in its scope",
		SetUpScript: []string{
			"CREATE TABLE test (id INT);",
		},
		Assertions: []ScriptTestAssertion{
			{
				Query: `
CREATE PROCEDURE populate(IN val INT)
BEGIN
	IF (SELECT COUNT(*) FROM test where id = val) = 0 THEN
        INSERT INTO test (id) VALUES (val);
    ELSE
		SELECT 0;
    END IF;
END;`,
				Expected: []sql.Row{{types.OkResult{}}},
			},
			{
				Query: "CALL populate(1);",
				Expected: []sql.Row{{types.OkResult{
					RowsAffected: 1,
				}}},
				SkipResultCheckOnServerEngine: true,
			},
			{
				Query: "SELECT * FROM test;",
				Expected: []sql.Row{
					{1},
				},
			},
		},
	},
	{
		Name: "HANDLERs ignore variables declared after them",
		SetUpScript: []string{
			`CREATE TABLE t1 (pk BIGINT PRIMARY KEY);`,
			`CREATE PROCEDURE p1()
BEGIN
	DECLARE dvar BIGINT DEFAULT 1;
	DECLARE cur1 CURSOR FOR SELECT * FROM t1;
    OPEN cur1;
	BEGIN
		DECLARE EXIT HANDLER FOR NOT FOUND SET dvar = 10;
		BEGIN
			DECLARE dvar BIGINT DEFAULT 2;
			BEGIN
				DECLARE dvar BIGINT DEFAULT 3;
				LOOP
					FETCH cur1 INTO dvar; # Handler is triggered here, but should only set the first "dvar"
				END LOOP;
            END;
		END;
    END;
    SELECT dvar;
END`,
		},
		Assertions: []ScriptTestAssertion{
			{
				Query: "CALL p1();",
				Expected: []sql.Row{
					{10},
				},
			},
		},
	},

	{
		Dialect: "mysql",
		Name:    "EXIT HANDLER FOR SQLEXCEPTION with multiple queries",
		SetUpScript: []string{
			`CREATE TABLE t1 (pk BIGINT PRIMARY KEY);`,
			`CREATE PROCEDURE p1()
BEGIN
	DECLARE EXIT HANDLER FOR SQLEXCEPTION
	BEGIN
		SET @var1 = 1;
		SET @var2 = 2;
		SET @var3 = 3;
	END;
	INSERT INTO TABLE_THAT_DOES_NOT_EXIST VALUES(1);
	SELECT 'IMPOSSIBLE' AS RESULT;
END;`,
			`CREATE PROCEDURE p2()
BEGIN
	DECLARE EXIT HANDLER FOR SQLEXCEPTION
	BEGIN
		INSERT INTO t1 VALUES(1);
		INSERT INTO t1 VALUES(2);
		INSERT INTO t1 VALUES(3);
	END;
	INSERT INTO TABLE_THAT_DOES_NOT_EXIST VALUES(1);
	SELECT 'IMPOSSIBLE' AS RESULT;
END;`,
			`CREATE PROCEDURE p3()
BEGIN
	DECLARE EXIT HANDLER FOR SQLEXCEPTION
	BEGIN
		INSERT INTO TABLE_THAT_DOES_NOT_EXIST VALUES(1);
	END;
	INSERT INTO TABLE_THAT_DOES_NOT_EXIST VALUES(1);
	SELECT 'IMPOSSIBLE' AS RESULT;
END;`,
		},
		Assertions: []ScriptTestAssertion{
			{
				Query: "CALL p1();",
				Expected: []sql.Row{
					{types.NewOkResult(0)},
				},
			},
			{
				Query: "SELECT @var1, @var2, @var3;",
				Expected: []sql.Row{
					{1, 2, 3},
				},
			},
			{
				Query: "CALL p2();",
				Expected: []sql.Row{
					{types.NewOkResult(0)}, // TODO: should be 1 Row Affected
				},
			},
			{
				Query: "SELECT * FROM t1;",
				Expected: []sql.Row{
					{1},
					{2},
					{3},
				},
			},
			{
				Query:       "CALL p3()",
				ExpectedErr: sql.ErrTableNotFound,
			},
		},
	},

	{
		Name:        "Duplicate parameter names",
		Query:       "CREATE PROCEDURE p1(abc DATETIME, abc DOUBLE) SELECT abc",
		ExpectedErr: sql.ErrDeclareVariableDuplicate,
	},
	{
		Name:        "Duplicate parameter names mixed casing",
		Query:       "CREATE PROCEDURE p1(abc DATETIME, ABC DOUBLE) SELECT abc",
		ExpectedErr: sql.ErrDeclareVariableDuplicate,
	},
	{
		Name:        "Invalid parameter type",
		Query:       "CREATE PROCEDURE p1(x FAKETYPE) SELECT x",
		ExpectedErr: sql.ErrSyntaxError,
	},
	{ // This statement is not allowed in stored procedures, and is caught by the vitess parser.
		Name:        "Invalid USE statement",
		Query:       `CREATE PROCEDURE p1() USE mydb`,
		ExpectedErr: sql.ErrSyntaxError,
	},
	{ // These statements are not allowed in stored procedures, and are caught by the vitess parser.
		Name: "Invalid LOCK/UNLOCK statements",
		SetUpScript: []string{
			"CREATE TABLE t1(pk BIGINT PRIMARY KEY)",
		},
		Assertions: []ScriptTestAssertion{
			{
				Query:       "CREATE PROCEDURE p1(x BIGINT) LOCK TABLES t1 READ",
				ExpectedErr: sql.ErrSyntaxError,
			},
			{
				Query:       "CREATE PROCEDURE p1(x BIGINT) UNLOCK TABLES",
				ExpectedErr: sql.ErrSyntaxError,
			},
		},
	},
	{
		// All DECLARE statements are only allowed under BEGIN/END blocks
		Name: "Top-level DECLARE statements",
		Assertions: []ScriptTestAssertion{
			{
				Query:       "DECLARE no_such_table CONDITION FOR SQLSTATE '42S02'",
				ExpectedErr: sql.ErrSyntaxError,
			},
			{
				Query:       "DECLARE no_such_table CONDITION FOR 1051",
				ExpectedErr: sql.ErrSyntaxError,
			},
			{
				Query:       "DECLARE a CHAR(16)",
				ExpectedErr: sql.ErrSyntaxError,
			},
			{
				Query:       "DECLARE cur2 CURSOR FOR SELECT i FROM test.t2",
				ExpectedErr: sql.ErrSyntaxError,
			},
			{
				Query:       "DECLARE CONTINUE HANDLER FOR NOT FOUND SET done = TRUE",
				ExpectedErr: sql.ErrSyntaxError,
			},
		},
	},
	{
		Name: "DECLARE CONDITION wrong positions",
		Assertions: []ScriptTestAssertion{
			{
				Query: `CREATE PROCEDURE p1(x INT)
BEGIN
	SELECT x;
	DECLARE cond_name CONDITION FOR SQLSTATE '45000';
END;`,
				ExpectedErr: sql.ErrDeclareConditionOrderInvalid,
			},
			{
				Query: `CREATE PROCEDURE p1(x INT)
BEGIN
	BEGIN
		SELECT x;
		DECLARE cond_name CONDITION FOR SQLSTATE '45000';
	END;
END;`,
				ExpectedErr: sql.ErrDeclareConditionOrderInvalid,
			},
			{
				Query: `CREATE PROCEDURE p1(x INT)
BEGIN
	IF x = 0 THEN
		DECLARE cond_name CONDITION FOR SQLSTATE '45000';
	END IF;
END;`,
				ExpectedErr: sql.ErrDeclareConditionOrderInvalid,
			},
			{
				Query: `CREATE PROCEDURE p1(x INT)
BEGIN
	IF x = 0 THEN
		SELECT x;
	ELSE
		DECLARE cond_name CONDITION FOR SQLSTATE '45000';
	END IF;
END;`,
				ExpectedErr: sql.ErrDeclareConditionOrderInvalid,
			},
		},
	},
	{
		Name: "DECLARE CONDITION duplicate name",
		Query: `CREATE PROCEDURE p1()
BEGIN
	DECLARE cond_name CONDITION FOR SQLSTATE '45000';
	DECLARE cond_name CONDITION FOR SQLSTATE '45000';
END;`,
		ExpectedErr: sql.ErrDeclareConditionDuplicate,
	},
	{ //TODO: change this test when we implement DECLARE CONDITION for MySQL error codes
		Name: "SIGNAL references condition name for MySQL error code",
		Query: `CREATE PROCEDURE p1(x INT)
BEGIN
	DECLARE mysql_err_code CONDITION FOR 1000;
	SIGNAL mysql_err_code;
END;`,
		ExpectedErr: sql.ErrUnsupportedSyntax,
	},
	{
		Name: "SIGNAL non-existent condition name",
		Query: `CREATE PROCEDURE p1(x INT)
BEGIN
	DECLARE abcdefg CONDITION FOR SQLSTATE '45000';
	SIGNAL abcdef;
END;`,
		ExpectedErr: sql.ErrDeclareConditionNotFound,
	},
	{
		Name: "Duplicate procedure name",
		SetUpScript: []string{
			"CREATE PROCEDURE test_proc(x DOUBLE, y DOUBLE) SELECT x*y",
		},
		Query:       "CREATE PROCEDURE test_proc(z VARCHAR(20)) SELECT z",
		ExpectedErr: sql.ErrStoredProcedureAlreadyExists,
	},
	{
		Name: "Broken procedure shouldn't break other procedures",
		SetUpScript: []string{
			"CREATE TABLE t (pk INT PRIMARY KEY, other INT);",
			"INSERT INTO t VALUES (1, 1), (2, 2), (3, 3);",
			"CREATE PROCEDURE fragile() select other from t;",
			"CREATE PROCEDURE stable() select pk from t;",
		},
		Assertions: []ScriptTestAssertion{
			{
				Query:    "CALL stable();",
				Expected: []sql.Row{{1}, {2}, {3}},
			},
			{
				Query:    "CALL fragile();",
				Expected: []sql.Row{{1}, {2}, {3}},
			},
			{
				Query:            "SHOW PROCEDURE STATUS LIKE 'stable'",
				SkipResultsCheck: true, // ensure that there's no error
			},
			{
				Query:            "SHOW PROCEDURE STATUS LIKE 'fragile'",
				SkipResultsCheck: true, // ensure that there's no error
			},
			{
				Query:    "alter table t drop other;",
				Expected: []sql.Row{{types.NewOkResult(0)}},
			},
			{
				Query:    "CALL stable();",
				Expected: []sql.Row{{1}, {2}, {3}},
			},
			{
				Query:          "CALL fragile();",
				ExpectedErrStr: "column \"other\" could not be found in any table in scope",
			},
			{
				Query:            "SHOW PROCEDURE STATUS LIKE 'stable'",
				SkipResultsCheck: true, // ensure that there's no error
			},
			{
				Query:            "SHOW PROCEDURE STATUS LIKE 'fragile'",
				SkipResultsCheck: true, // ensure that there's no error
			},
			{
				Query:    "ALTER TABLE t ADD COLUMN other INT",
				Expected: []sql.Row{{types.NewOkResult(0)}},
			},
			{
				Query:    "CALL stable();",
				Expected: []sql.Row{{1}, {2}, {3}},
			},
			{
				Query:    "CALL fragile();",
				Expected: []sql.Row{{nil}, {nil}, {nil}},
			},
			{
				Query:    "INSERT INTO t VALUES (4, 4), (5, 5), (6, 6);",
				Expected: []sql.Row{{types.NewOkResult(3)}},
			},
			{
				Query:    "CALL stable();",
				Expected: []sql.Row{{1}, {2}, {3}, {4}, {5}, {6}},
			},
			{
				Query:    "CALL fragile();",
				Expected: []sql.Row{{nil}, {nil}, {nil}, {4}, {5}, {6}},
			},
		},
	},
	{
		Name: "DECLARE name duplicate same type",
		Assertions: []ScriptTestAssertion{
			{
				Query: `CREATE PROCEDURE p1()
BEGIN
	DECLARE x INT;
	DECLARE x INT;
	SELECT 1;
END;`,
				ExpectedErr: sql.ErrDeclareVariableDuplicate,
			},
		},
	},
	{
		Name: "DECLARE name duplicate different type",
		Assertions: []ScriptTestAssertion{
			{
				Query: `CREATE PROCEDURE p1()
BEGIN
	DECLARE x INT;
	DECLARE x VARCHAR(20);
	SELECT 1;
END;`,
				ExpectedErr: sql.ErrDeclareVariableDuplicate,
			},
		},
	},
	{
		Name: "Variable, condition, and cursor in invalid order",
		Assertions: []ScriptTestAssertion{
			{
				Query: `CREATE PROCEDURE p1()
BEGIN
	DECLARE var_name INT;
	DECLARE cur_name CURSOR FOR SELECT 1;
	DECLARE cond_name CONDITION FOR SQLSTATE '45000';
	SELECT 1;
END;`,
				ExpectedErr: sql.ErrDeclareConditionOrderInvalid,
			},
			{
				Query: `CREATE PROCEDURE p2()
BEGIN
	DECLARE cond_name CONDITION FOR SQLSTATE '45000';
	DECLARE cur_name CURSOR FOR SELECT 1;
	DECLARE var_name INT;
	SELECT 1;
END;`,
				ExpectedErr: sql.ErrDeclareVariableOrderInvalid,
			},
			{
				Query: `CREATE PROCEDURE p3()
BEGIN
	DECLARE cond_name CONDITION FOR SQLSTATE '45000';
	DECLARE var_name INT;
	SELECT 1;
	DECLARE cur_name CURSOR FOR SELECT 1;
END;`,
				ExpectedErr: sql.ErrDeclareCursorOrderInvalid,
			},
		},
	},
	{
		Name: "FETCH non-existent cursor",
		Assertions: []ScriptTestAssertion{
			{
				Query: `CREATE PROCEDURE p1()
BEGIN
	DECLARE a INT;
	FETCH no_cursor INTO a;
END;`,
				ExpectedErr: sql.ErrCursorNotFound,
			},
		},
	},
	{
		Name: "OPEN non-existent cursor",
		Assertions: []ScriptTestAssertion{
			{
				Query: `CREATE PROCEDURE p1()
BEGIN
	OPEN no_cursor;
END;`,
				ExpectedErr: sql.ErrCursorNotFound,
			},
		},
	},
	{
		Name: "CLOSE non-existent cursor",
		Assertions: []ScriptTestAssertion{
			{
				Query: `CREATE PROCEDURE p1()
BEGIN
	CLOSE no_cursor;
END;`,
				ExpectedErr: sql.ErrCursorNotFound,
			},
		},
	},
	{
		Name: "CLOSE without OPEN",
		SetUpScript: []string{
			`CREATE PROCEDURE p1()
BEGIN
	DECLARE cur1 CURSOR FOR SELECT 1;
    CLOSE cur1;
END;`,
		},
		Assertions: []ScriptTestAssertion{
			{
				Query:       "CALL p1();",
				ExpectedErr: sql.ErrCursorNotOpen,
			},
		},
	},
	{
		Name: "OPEN repeatedly",
		SetUpScript: []string{
			`CREATE PROCEDURE p1()
BEGIN
	DECLARE cur1 CURSOR FOR SELECT 1;
    OPEN cur1;
    OPEN cur1;
END;`,
		},
		Assertions: []ScriptTestAssertion{
			{
				Query:       "CALL p1();",
				ExpectedErr: sql.ErrCursorAlreadyOpen,
			},
		},
	},
	{
		Name: "CLOSE repeatedly",
		SetUpScript: []string{
			`CREATE PROCEDURE p1()
BEGIN
	DECLARE cur1 CURSOR FOR SELECT 1;
    OPEN cur1;
    CLOSE cur1;
    CLOSE cur1;
END;`,
		},
		Assertions: []ScriptTestAssertion{
			{
				Query:       "CALL p1();",
				ExpectedErr: sql.ErrCursorNotOpen,
			},
		},
	},
	{
		Name: "With CTE using variable",
		SetUpScript: []string{
			`CREATE PROCEDURE p1()
BEGIN
	DECLARE v1 INT DEFAULT 1234;
	WITH cte as (SELECT v1)
	SELECT * FROM cte;
END;`,
		},
		Assertions: []ScriptTestAssertion{
			{
				Query: "CALL p1();",
				Expected: []sql.Row{
					{1234},
				},
			},
		},
	},
	{
		Name: "With CTE using parameter",
		SetUpScript: []string{
			`CREATE PROCEDURE p1(v1 int)
BEGIN
	WITH cte as (SELECT v1)
	SELECT * FROM cte;
END;`,
		},
		Assertions: []ScriptTestAssertion{
			{
				Query: "CALL p1(1234);",
				Expected: []sql.Row{
					{1234},
				},
			},
		},
	},
	{
		Name: "Dolt Issue #4480",
		SetUpScript: []string{
			"create table p1 (row_id int primary key, pred int, actual int)",
			"create table p2 (row_id int primary key, pred int, actual int)",
			"insert into p1 values (0, 0, 0), (1, 0, 1), (2, 1, 0), (3, 1, 1)",
			"insert into p2 values (0, 0, 0), (1, 0, 1), (2, 1, 0), (3, 1, 1)",
			`CREATE PROCEDURE computeSummary(c VARCHAR(200)) 
BEGIN
	with t as (
		select
			case
				when p1.pred = p2.actual then 1
			else 0
			end as correct,
			p1.actual
			from p1
			join p2
			on p1.row_id = p2.row_id
	)
	select
		sum(correct)/count(*),
		count(*) as row_num
		from t;
END;`,
		},
		Assertions: []ScriptTestAssertion{
			{
				Query:           "CALL computeSummary('i am not used');",
				ExpectedColumns: sql.Schema{{Name: "(sum(t.correct) / count(1))", Type: types.MustCreateColumnDecimalType(29, 4)}, {Name: "row_num", Type: types.Int64}},
				Expected: []sql.Row{
					{"0.5000", 4},
				},
			},
		},
	},
	{
		Name: "recursive procedure",
		SetUpScript: []string{
			`
create procedure recursive_proc(in counter int)
begin
  set counter := counter + 1;
  if counter > 3 then
    select concat('ended with value: ', counter) as result;
  else
    call recursive_proc(counter);
  end if;
end;`,
		},
		Assertions: []ScriptTestAssertion{
			{
				Query: "call recursive_proc(1);",
				Expected: []sql.Row{
					{"ended with value: 4"},
				},
			},
		},
	},
	{
		Name: "multi recursive procedures",
		SetUpScript: []string{
			`
create procedure procA(in counter int)
begin
  set counter := counter + 1;
  if counter > 3 then
    select concat('ended in procA with value: ', counter) as result;
  else
    call procB(counter);
  end if;
end;
`,
			`
create procedure procB(in counter int)
begin
  set counter := counter + 1;
  if counter > 3 then
    select concat('ended in procB with value: ', counter) as result;
  else
    call procA(counter);
  end if;
end;
`,
		},
		Assertions: []ScriptTestAssertion{
			{
				Query: "call procA(1);",
				Expected: []sql.Row{
					{"ended in procA with value: 4"},
				},
			},
			{
				Query: "call procB(1);",
				Expected: []sql.Row{
					{"ended in procB with value: 4"},
				},
			},
		},
	},
	{
		Dialect: "mysql",
		Name:    "stored procedure variables are not preserved across calls",
		SetUpScript: []string{
			`
create procedure set_user_var(in x varchar(64))
begin
  set @curr = x;
end;`,
			`
create procedure proc()
begin
  declare x varchar(64);
  set x = uuid();
  call set_user_var(x);
end;`,
		},
		Assertions: []ScriptTestAssertion{
			{
				SkipResultCheckOnServerEngine: true,
				Query:                         "call proc();",
				Expected: []sql.Row{
					{types.NewOkResult(0)},
				},
			},
			{
				SkipResultCheckOnServerEngine: true,
				Query:                         "set @prev = @curr;",
				Expected: []sql.Row{
					{types.NewOkResult(0)},
				},
			},
			{
				SkipResultCheckOnServerEngine: true,
				Query:                         "call proc();",
				Expected: []sql.Row{
					{types.NewOkResult(0)},
				},
			},
			{
				SkipResultCheckOnServerEngine: true,
				Query:                         "select @prev = @curr;",
				Expected: []sql.Row{
					{false},
				},
			},
		},
	},
	{
		Name: "user variables are usable within stored procedures",
		SetUpScript: []string{
			`
create procedure proc()
begin
  declare v int default 123;
  set @v = v;
end;
`,
		},
		Assertions: []ScriptTestAssertion{
			{
				Query:    "call proc();",
				Expected: []sql.Row{{types.NewOkResult(0)}},
			},
			{
				Query: "select @v;",
				Expected: []sql.Row{
					{123},
				},
			},
		},
	},
	{
		Name: "prepare statement inside of stored procedures",
		SetUpScript: []string{
			`
create procedure create_proc()
begin
  set @stmt = 'create table t (i int)';
  prepare stmt from @stmt;
  execute stmt;
  deallocate prepare stmt;
end;
`,
		},
		Assertions: []ScriptTestAssertion{
			{
				SkipResultCheckOnServerEngine: true,
				Query:                         "call create_proc();",
				Expected: []sql.Row{
					{types.NewOkResult(0)},
				},
			},
			{
				Query: "insert into t values (1), (2), (3);",
				Expected: []sql.Row{
					{types.NewOkResult(3)},
				},
			},
		},
	},
	{
		Name: "stored procedure with exists subquery",
		SetUpScript: []string{
			`
create procedure exists_proc1(in x int)
begin
	select 1 where exists (select x);
end;
`,
			`
create procedure exists_proc2(in x int)
begin
	select exists (select x);
end;
`,
		},
		Assertions: []ScriptTestAssertion{
			{
				Query: "call exists_proc1(1);",
				Expected: []sql.Row{
					{1},
				},
			},
			{
				Query: "call exists_proc1(0);",
				Expected: []sql.Row{
					{1},
				},
			},
			{
				Query: "call exists_proc2(1);",
				Expected: []sql.Row{
					{true},
				},
			},
			{
				Query: "call exists_proc2(0);",
				Expected: []sql.Row{
					{true},
				},
			},
		},
	},
	{
		Name: "stored procedure with subquery set operations",
		SetUpScript: []string{
			`create procedure sub_intersect() select(select 1 intersect select 2);`,
			`create procedure sub_except() select(select 1 except select 2);`,
			`
CREATE PROCEDURE test() 
	WITH RECURSIVE 
		data (str) AS (SELECT "test"), 
		positions (pos, chr) AS (
			SELECT 
				1, 
				LEFT(data.str,1) 
			FROM 
				data 
			UNION ALL 
			SELECT 
				pos + 1, 
				MID(data.str,pos+1,1) 
			FROM 
				positions 
			CROSS JOIN 
				data 
			WHERE 
				pos < LENGTH(data.str)
		) 
	SELECT 
		pos, chr 
	FROM 
		positions;`,
		},
		Assertions: []ScriptTestAssertion{
			{
				Query: "call sub_intersect();",
				Expected: []sql.Row{
					{nil},
				},
			},
			{
				Query: "call sub_except();",
				Expected: []sql.Row{
					{1},
				},
			},
			{
				Query: "call test();",
				Expected: []sql.Row{
					{1, "t"},
					{2, "e"},
					{3, "s"},
					{4, "t"},
				},
			},
		},
	},
	{
		Name: "Resolve procedure variable in IS expression",
		SetUpScript: []string{
			`CREATE PROCEDURE p1(IN v TEXT)
	BEGIN
	DECLARE v_text TEXT;
	SET v_text = v;
	select v_text is null;
	END`,
		},
		Assertions: []ScriptTestAssertion{
			{
				Query:    "call p1('abc')",
				Expected: []sql.Row{{false}},
			},
		},
	},
}

var ProcedureCallTests = []ScriptTest{
	{
		Name:    "unqualified names in another database's routines, triggers and views resolve in that database",
		Dialect: "mysql",
		SetUpScript: []string{
			"create database otherdb",
			"create table mydb.t (v varchar(20))",
			"insert into mydb.t values ('mydb t')",
			"create table mydb.log (msg varchar(100))",
			"create function mydb.f() returns varchar(20) deterministic return 'mydb f'",
			"create procedure mydb.q() insert into log values (concat_ws(',', database(), (select v from t), f()))",
			"create table otherdb.t (v varchar(20))",
			"insert into otherdb.t values ('otherdb t')",
			"create table otherdb.log (msg varchar(100))",
			"create table otherdb.src (id int primary key)",
			"create function otherdb.f() returns varchar(20) deterministic return 'otherdb f'",
			"create function otherdb.g() returns varchar(100) reads sql data return concat_ws(',', database(), (select v from t), f())",
			"create procedure otherdb.p(out r varchar(100)) set r = concat_ws(',', database(), (select v from t), f())",
			"create procedure otherdb.q() insert into log values (concat_ws(',', database(), (select v from t), f()))",
			"create procedure otherdb.r() call q()",
			"create procedure otherdb.fail() signal sqlstate '45000' set message_text = 'failed'",
			"use otherdb",
			"create view v as select v, f() as fv from t",
			"create view v2 as select * from v",
			"create trigger src_ai after insert on src for each row begin insert into log select concat_ws(',', v, f()) from t; call q(); end",
			"use mydb",
		},
		Assertions: []ScriptTestAssertion{
			{
				Query:    "select * from otherdb.v",
				Expected: []sql.Row{{"otherdb t", "otherdb f"}},
			},
			{
				Query:    "select * from otherdb.v2",
				Expected: []sql.Row{{"otherdb t", "otherdb f"}},
			},
			{
				Query:    "select otherdb.g()",
				Expected: []sql.Row{{"otherdb,otherdb t,otherdb f"}},
			},
			{
				Query:    "call otherdb.p(@r)",
				Expected: []sql.Row{{types.NewOkResult(0)}},
			},
			{
				Query:    "select @r, database()",
				Expected: []sql.Row{{"otherdb,otherdb t,otherdb f", "mydb"}},
			},
			{
				SkipResultCheckOnServerEngine: true, // the harness runs CALL with Query(), which discards the rows affected
				Query:                         "call otherdb.r()",
				Expected:                      []sql.Row{{types.NewOkResult(1)}},
			},
			{
				Query:    "insert into otherdb.src values (1)",
				Expected: []sql.Row{{types.NewOkResult(1)}},
			},
			{
				Query:    "select msg from otherdb.log order by msg",
				Expected: []sql.Row{{"otherdb t,otherdb f"}, {"otherdb,otherdb t,otherdb f"}, {"otherdb,otherdb t,otherdb f"}},
			},
			{
				Query:    "select count(*) from mydb.log",
				Expected: []sql.Row{{0}},
			},
			{
				Query:          "call otherdb.fail()",
				ExpectedErrStr: "failed (errno 1644) (sqlstate 45000)",
			},
			{
				Query:    "select database()",
				Expected: []sql.Row{{"mydb"}},
			},
			{
				SkipResultCheckOnServerEngine: true, // the harness runs CALL with Query(), which discards the rows affected
				Query:                         "call q()",
				Expected:                      []sql.Row{{types.NewOkResult(1)}},
			},
			{
				Query:    "select msg from mydb.log",
				Expected: []sql.Row{{"mydb,mydb t,mydb f"}},
			},
		},
	},
	{
		// https://github.com/dolthub/dolt/issues/9865
		Name:    "Stored procedure containing a transaction does not return EOF",
		Dialect: "mysql",
		SetUpScript: []string{
			"CREATE TABLE test_table (id INT PRIMARY KEY, name TEXT)",
			`CREATE PROCEDURE my_proc()
BEGIN
    START TRANSACTION;
    INSERT INTO test_table VALUES (1, 'test');
    COMMIT;
END`,
			`CREATE PROCEDURE empty_procedure()
BEGIN
END`,
		},
		Assertions: []ScriptTestAssertion{
			{
				Query:    "CALL my_proc()",
				Expected: []sql.Row{{types.OkResult{RowsAffected: 0, InsertID: 0, Info: nil}}},
			},
			{
				Query:    "SELECT * FROM test_table",
				Expected: []sql.Row{{1, "test"}},
			},
			{
				Query:    "CALL empty_procedure()",
				Expected: []sql.Row{{types.OkResult{RowsAffected: 0, InsertID: 0, Info: nil}}},
			},
		},
	},
	{
		// https://github.com/dolthub/dolt/issues/12356
		Name:    "CALL preserves caller writes in multi-statement transactions",
		Dialect: "mysql",
		SetUpScript: []string{
			"CREATE TABLE t (id INT PRIMARY KEY)",
			"INSERT INTO t VALUES (1), (2)",
			"CREATE PROCEDURE p() SELECT 1",
		},
		Assertions: []ScriptTestAssertion{
			{
				Query:    "START TRANSACTION",
				Expected: []sql.Row{},
			},
			{
				Query:    "DELETE FROM t WHERE id = 1",
				Expected: []sql.Row{{types.NewOkResult(1)}},
			},
			{
				Query:    "CALL p()",
				Expected: []sql.Row{{1}},
			},
			{
				Query:    "INSERT INTO t VALUES (3)",
				Expected: []sql.Row{{types.NewOkResult(1)}},
			},
			{
				Query:                         "COMMIT",
				Expected:                      []sql.Row{},
				SkipResultCheckOnServerEngine: true,
			},
			{
				Query:    "SELECT * FROM t ORDER BY id",
				Expected: []sql.Row{{2}, {3}},
			},
			{
				Query:    "SET autocommit = 0",
				Expected: []sql.Row{{types.NewOkResult(0)}},
			},
			{
				Query:    "DELETE FROM t WHERE id = 2",
				Expected: []sql.Row{{types.NewOkResult(1)}},
			},
			{
				Query:    "CALL p()",
				Expected: []sql.Row{{1}},
			},
			{
				Query:    "INSERT INTO t VALUES (4)",
				Expected: []sql.Row{{types.NewOkResult(1)}},
			},
			{
				Query:                         "COMMIT",
				Expected:                      []sql.Row{},
				SkipResultCheckOnServerEngine: true,
			},
			{
				Query:    "SET autocommit = 1",
				Expected: []sql.Row{{types.NewOkResult(0)}},
			},
			{
				Query:    "SELECT * FROM t ORDER BY id",
				Expected: []sql.Row{{3}, {4}},
			},
		},
	},
	{
		Name: "OUT param with SET",
		SetUpScript: []string{
			"SET @outparam = 5",
			"CREATE PROCEDURE testabc(OUT x BIGINT) SET x = 9",
			"CALL testabc(@outparam)",
		},
		Assertions: []ScriptTestAssertion{
			{
				Query: "SELECT @outparam",
				Expected: []sql.Row{
					{
						int64(9),
					},
				},
			},
		},
	},
	{
		Name: "OUT param without SET",
		SetUpScript: []string{
			"SET @outparam = 5",
			"CREATE PROCEDURE testabc(OUT x BIGINT) SELECT x",
			"CALL testabc(@outparam)",
		},
		Assertions: []ScriptTestAssertion{
			{
				Query: "SELECT @outparam",
				Expected: []sql.Row{
					{nil},
				},
			},
		},
	},
	{
		Name: "INOUT param with SET",
		SetUpScript: []string{
			"SET @outparam = 5",
			"CREATE PROCEDURE testabc(INOUT x BIGINT) BEGIN SET x = x + 1; SET x = x + 3; END;",
			"CALL testabc(@outparam)",
		},
		Assertions: []ScriptTestAssertion{
			{
				Query: "SELECT @outparam",
				Expected: []sql.Row{
					{
						int64(9),
					},
				},
			},
		},
	},
	{
		Name: "INOUT param without SET",
		SetUpScript: []string{
			"SET @outparam = 5",
			"CREATE PROCEDURE testabc(INOUT x BIGINT) SELECT x",
			"CALL testabc(@outparam)",
		},
		Assertions: []ScriptTestAssertion{
			{
				Query: "SELECT @outparam",
				Expected: []sql.Row{
					{
						int64(5),
					},
				},
			},
		},
	},
	{
		Name: "Nested CALL with INOUT param",
		SetUpScript: []string{
			"SET @outparam = 5",
			"CREATE PROCEDURE p3(INOUT z INT) BEGIN SET z = z * 111; END;",
			"CREATE PROCEDURE p2(INOUT y DOUBLE) BEGIN SET y = y + 4; CALL p3(y); END;",
			"CREATE PROCEDURE p1(INOUT x BIGINT) BEGIN SET x = 3; CALL p2(x); END;",
			"CALL p1(@outparam)",
		},
		Assertions: []ScriptTestAssertion{
			{
				Query: "SELECT @outparam",
				Expected: []sql.Row{
					{int64(777)},
				},
			},
		},
	},
	{
		Name: "OUT param without SET",
		SetUpScript: []string{
			"SET @outparam = 5",
			"CREATE PROCEDURE testabc(OUT x BIGINT) SELECT x",
			"CALL testabc(@outparam)",
		},
		Assertions: []ScriptTestAssertion{
			{
				Query: "SELECT @outparam",
				Expected: []sql.Row{
					{
						nil,
					},
				},
			},
		},
	},
	{
		Name: "Incompatible type for parameter",
		SetUpScript: []string{
			"CREATE PROCEDURE p1(x DATETIME) SELECT x",
		},
		Assertions: []ScriptTestAssertion{
			{
				Query:       "CALL p1('hi')",
				ExpectedErr: sql.ErrIncorrectValue,
			},
		},
	},
	{
		Name: "Incorrect parameter count",
		SetUpScript: []string{
			"CREATE PROCEDURE p1(x BIGINT, y BIGINT) SELECT x + y",
		},
		Assertions: []ScriptTestAssertion{
			{
				Query:       "CALL p1(1)",
				ExpectedErr: sql.ErrCallIncorrectParameterCount,
			},
			{
				Query:       "CALL p1(1, 2, 3)",
				ExpectedErr: sql.ErrCallIncorrectParameterCount,
			},
		},
	},
	{
		Name: "use procedure parameter in filter expressions and multiple statements",
		SetUpScript: []string{
			"CREATE TABLE inventory (store_id int, product varchar(5))",
			"INSERT INTO inventory VALUES (1, 'a'), (1, 'b'), (1, 'c'), (1, 'd'), (2, 'e'), (2, 'f'), (1, 'g'), (1, 'h'), (3, 'i')",
			"CREATE PROCEDURE proc1 (IN p_store_id INT) SELECT COUNT(*) FROM inventory WHERE store_id = p_store_id;",
			"CREATE PROCEDURE proc2 (IN p_store_id INT, OUT p_film_count INT) READS SQL DATA BEGIN SELECT COUNT(*) as counted FROM inventory WHERE store_id = p_store_id; SET p_film_count = 44; END ;",
		},
		Assertions: []ScriptTestAssertion{
			{
				Query: "CALL proc1(1)",
				Expected: []sql.Row{
					{
						int64(6),
					},
				},
			},
			{
				Query: "CALL proc1(2)",
				Expected: []sql.Row{
					{
						int64(2),
					},
				},
			}, {
				Query: "CALL proc1(4)",
				Expected: []sql.Row{
					{
						int64(0),
					},
				},
			}, {
				Query: "CALL proc2(3, @foo)",
				Expected: []sql.Row{
					{
						int64(1),
					},
				},
			}, {
				Query: "SELECT @foo",
				Expected: []sql.Row{
					{
						int64(44),
					},
				},
			},
		},
	},
	{
		Name: "Call procedures by their qualified name",
		SetUpScript: []string{
			"CREATE DATABASE otherdb",
			"CREATE PROCEDURE mydb.p1() SELECT 42",
			"CREATE PROCEDURE otherdb.p1() SELECT 43",
		},
		Assertions: []ScriptTestAssertion{
			{
				Query:    "CALL p1()",
				Expected: []sql.Row{{42}},
			},
			{
				Query:    "CALL mydb.p1()",
				Expected: []sql.Row{{42}},
			},
			{
				Query:    "CALL otherdb.p1()",
				Expected: []sql.Row{{43}},
			},
			{
				Query:    "USE otherdb",
				Expected: []sql.Row{},
			},
			{
				Query:    "CALL p1()",
				Expected: []sql.Row{{43}},
			},
		},
	},
	{
		Name: "String literals with escaped chars",
		SetUpScript: []string{
			`CREATE PROCEDURE joe(IN str VARCHAR(15)) SELECT CONCAT('joe''s bar:', str);`,
			`CREATE PROCEDURE jill(IN str VARCHAR(15)) SELECT CONCAT('jill\'s bar:', str);`,
			`CREATE PROCEDURE stan(IN str VARCHAR(15)) SELECT CONCAT("stan\'s bar:", str);`,
		},
		Assertions: []ScriptTestAssertion{
			{
				Query:    "CALL joe('open')",
				Expected: []sql.Row{{"joe's bar:open"}},
			},
			{
				Query:    "CALL jill('closed')",
				Expected: []sql.Row{{"jill's bar:closed"}},
			},
			{
				Query:    "CALL stan('quarantined')",
				Expected: []sql.Row{{"stan's bar:quarantined"}},
			},
		},
	},
	{
		Name: "Procedures with TimestampFuncExpr",
		SetUpScript: []string{
			`CREATE PROCEDURE after_2000(IN bday DATE) SELECT TIMESTAMPDIFF(YEAR, '2000-01-01', bday);`,
			`CREATE PROCEDURE add_month(IN bday DATE) SELECT TIMESTAMPADD(MONTH, 1, bday);`,
		},
		Assertions: []ScriptTestAssertion{
			{
				Query:    "CALL after_2000('2001-09-11')",
				Expected: []sql.Row{{1}},
			},
			{
				Query:    "CALL after_2000('2025-01-01')",
				Expected: []sql.Row{{25}},
			},
			{
				Query:    "CALL add_month('2001-09-11')",
				Expected: []sql.Row{{time.Date(2001, 10, 11, 0, 0, 0, 0, time.UTC)}},
			},
			{
				Query:    "CALL add_month('2025-01-01')",
				Expected: []sql.Row{{time.Date(2025, 2, 1, 0, 0, 0, 0, time.UTC)}},
			},
		},
	},
	{
		// https://github.com/dolthub/dolt/pull/7947/
		Name: "Call a procedure that needs subqueries resolved in an if condition",
		SetUpScript: []string{
			`CREATE PROCEDURE populate_if_empty()
				BEGIN
					IF (SELECT 0) = 0 THEN
						SELECT 'hi';
					END IF;
				END`,
		},
		Assertions: []ScriptTestAssertion{
			{
				Query:    "CALL populate_if_empty();",
				Expected: []sql.Row{{"hi"}},
			},
		},
	},
	{
		Name: "creating invalid procedure doesn't error until it is called",
		Assertions: []ScriptTestAssertion{
			{
				Query:    `CREATE PROCEDURE proc1 (OUT out_count INT) READS SQL DATA SELECT COUNT(*) FROM mytable WHERE i = 1 AND s = 'first row' AND func1(i);`,
				Expected: []sql.Row{{types.NewOkResult(0)}},
			},
			{
				Query:       "CALL proc1(@out_count);",
				ExpectedErr: sql.ErrTableNotFound,
			},
			{
				Query:    "CREATE TABLE mytable (i int, s varchar(128));",
				Expected: []sql.Row{{types.NewOkResult(0)}},
			},
			{
				Query:       "CALL proc1(@out_count);",
				ExpectedErr: sql.ErrFunctionNotFound,
			},
		},
	},
	{
		// A procedure called from a trigger runs in the trigger's statement, including through a nested CALL, and a
		// statement handled inside the procedure doesn't end it. TransactionTests checks rollback with the statement.
		Name: "CALL from a trigger runs in the trigger's statement",
		SetUpScript: []string{
			"create table t (id int primary key);",
			"create table t2 (id int primary key);",
			"create table t3 (id int primary key);",
			"create table n (id int primary key);",
			"create table h (id int primary key);",
			"create procedure p_t2(v int) insert into t2 values (v);",
			"create procedure p_t2_t3(v int) begin insert into t2 values (v); insert into t3 values (v); end;",
			"create procedure p_nested(v int) begin insert into t3 values (v); call p_t2(v); end;",
			"create procedure p_handler(v int) begin declare continue handler for sqlexception begin end; insert into missing values (v); insert into t2 values (v); end;",
			"create trigger trg after insert on t for each row call p_t2_t3(new.id);",
			"create trigger trg_n after insert on n for each row call p_nested(new.id);",
			"create trigger trg_h after insert on h for each row call p_handler(new.id);",
		},
		Assertions: []ScriptTestAssertion{
			{
				Query:    "insert into t values (1), (2), (3);",
				Expected: []sql.Row{{types.NewOkResult(3)}},
			},
			{
				Query:    "select (select group_concat(id order by id) from t), (select group_concat(id order by id) from t2), (select group_concat(id order by id) from t3);",
				Expected: []sql.Row{{"1,2,3", "1,2,3", "1,2,3"}},
			},
			{
				Query:    "insert into n values (4), (5);",
				Expected: []sql.Row{{types.NewOkResult(2)}},
			},
			{
				Query:    "select (select group_concat(id order by id) from n), (select group_concat(id order by id) from t2), (select group_concat(id order by id) from t3);",
				Expected: []sql.Row{{"4,5", "1,2,3,4,5", "1,2,3,4,5"}},
			},
			{
				// A statement that fails to plan, handled inside the procedure, doesn't end the trigger's statement.
				Query:    "insert into h values (7), (8), (9);",
				Expected: []sql.Row{{types.NewOkResult(3)}},
			},
			{
				Query:    "select (select group_concat(id order by id) from h), (select group_concat(id order by id) from t2);",
				Expected: []sql.Row{{"7,8,9", "1,2,3,4,5,7,8,9"}},
			},
		},
	},
	{
		// As in MySQL (ER_COMMIT_NOT_ALLOWED_IN_SF_OR_TRG), a procedure called from a trigger can't end the trigger's
		// statement's transaction. The CALL fails before the procedure runs if any of its statements could, even one
		// in a handler or in a branch that doesn't run. TransactionTests checks that the statement rolls back.
		Name: "CALL from a trigger can't end the trigger's statement",
		SetUpScript: []string{
			"create table lg (id int primary key);",
			"create table other (id int primary key, c int);",
			"create table other2 (id int primary key);",
			"create procedure p_commit(v int) begin insert into lg values (v); commit; end;",
			"create procedure p_rollback(v int) begin insert into lg values (v); rollback; end;",
			"create procedure p_start(v int) begin start transaction; insert into lg values (v); end;",
			"create procedure p_create(v int) begin insert into lg values (v); create table if not exists ct (id int primary key); end;",
			"create procedure p_alter(v int) alter table other add column c2 int;",
			"create procedure p_drop(v int) drop table if exists nosuch;",
			"create procedure p_rename(v int) rename table other2 to other3;",
			"create procedure p_truncate(v int) truncate table other;",
			"create procedure p_index(v int) create index ix on other (c);",
			"create procedure p_drop_view(v int) drop view if exists nosuch;",
			"create procedure p_user(v int) create user if not exists 'u1'@'%';",
			"create procedure p_drop_trigger(v int) drop trigger if exists nosuch;",
			"create procedure p_autocommit(v int) set @@autocommit = 1;",
			"create procedure p_unexecuted(v int) begin if v < 0 then commit; end if; insert into lg values (v); end;",
			"create procedure p_handler(v int) begin declare continue handler for sqlexception begin end; insert into lg values (v); commit; end;",
			"create procedure p_exit_rollback(v int) begin declare exit handler for sqlexception begin rollback; end; insert into lg values (v); end;",
			"create procedure p_nested(v int) begin insert into lg values (v); call p_commit(v + 10); end;",
			"create procedure p_prepared(v int) begin prepare s from 'commit'; execute s; end;",
			"create procedure p_outer_handler(ov int) begin declare continue handler for sqlexception set @h = concat(ifnull(@h, ''), 'h'); insert into lg values (ov); call p_commit(ov + 20); insert into lg values (ov + 10); end;",
			"create procedure p_user_var(v int) begin insert into lg values (v); set @autocommit = v; end;",
			"create table t_commit (id int primary key);",
			"create trigger trg_commit after insert on t_commit for each row call p_commit(new.id);",
			"create table t_rollback (id int primary key);",
			"create trigger trg_rollback after insert on t_rollback for each row call p_rollback(new.id);",
			"create table t_start (id int primary key);",
			"create trigger trg_start after insert on t_start for each row call p_start(new.id);",
			"create table t_create (id int primary key);",
			"create trigger trg_create after insert on t_create for each row call p_create(new.id);",
			"create table t_alter (id int primary key);",
			"create trigger trg_alter after insert on t_alter for each row call p_alter(new.id);",
			"create table t_drop (id int primary key);",
			"create trigger trg_drop after insert on t_drop for each row call p_drop(new.id);",
			"create table t_rename (id int primary key);",
			"create trigger trg_rename after insert on t_rename for each row call p_rename(new.id);",
			"create table t_truncate (id int primary key);",
			"create trigger trg_truncate after insert on t_truncate for each row call p_truncate(new.id);",
			"create table t_index (id int primary key);",
			"create trigger trg_index after insert on t_index for each row call p_index(new.id);",
			"create table t_drop_view (id int primary key);",
			"create trigger trg_drop_view after insert on t_drop_view for each row call p_drop_view(new.id);",
			"create table t_user (id int primary key);",
			"create trigger trg_user after insert on t_user for each row call p_user(new.id);",
			"create table t_drop_trigger (id int primary key);",
			"create trigger trg_drop_trigger after insert on t_drop_trigger for each row call p_drop_trigger(new.id);",
			"create table t_autocommit (id int primary key);",
			"create trigger trg_autocommit after insert on t_autocommit for each row call p_autocommit(new.id);",
			"create table t_unexecuted (id int primary key);",
			"create trigger trg_unexecuted after insert on t_unexecuted for each row call p_unexecuted(new.id);",
			"create table t_handler (id int primary key);",
			"create trigger trg_handler after insert on t_handler for each row call p_handler(new.id);",
			"create table t_exit_rollback (id int primary key);",
			"create trigger trg_exit_rollback after insert on t_exit_rollback for each row call p_exit_rollback(new.id);",
			"create table t_nested (id int primary key);",
			"create trigger trg_nested after insert on t_nested for each row call p_nested(new.id);",
			"create table t_prepared (id int primary key);",
			"create trigger trg_prepared after insert on t_prepared for each row call p_prepared(new.id);",
			"create table t_before (id int primary key);",
			"create trigger trg_before before insert on t_before for each row call p_commit(new.id);",
			"create table t_update (id int primary key, x int);",
			"insert into t_update values (1, 0), (2, 0);",
			"create trigger trg_update after update on t_update for each row call p_commit(new.id);",
			"create table t_delete (id int primary key);",
			"insert into t_delete values (1), (2);",
			"create trigger trg_delete after delete on t_delete for each row call p_commit(old.id);",
			"create table t_outer_handler (id int primary key);",
			"create trigger trg_outer_handler after insert on t_outer_handler for each row call p_outer_handler(new.id);",
			"create table t_user_var (id int primary key);",
			"create trigger trg_user_var after insert on t_user_var for each row call p_user_var(new.id);",
		},
		Assertions: []ScriptTestAssertion{
			{
				// A handler in the calling procedure catches the error from the nested CALL, which didn't run.
				Query:    "insert into t_outer_handler values (1), (2);",
				Expected: []sql.Row{{types.NewOkResult(2)}},
			},
			{
				Query:    "select (select group_concat(id order by id) from t_outer_handler), (select group_concat(id order by id) from lg), @h;",
				Expected: []sql.Row{{"1,2", "1,2,11,12", "hh"}},
			},
			{
				Query:    "delete from lg;",
				Expected: []sql.Row{{types.NewOkResult(4)}},
			},
			{
				// A user variable named autocommit isn't the system variable.
				Query:    "insert into t_user_var values (1), (2);",
				Expected: []sql.Row{{types.NewOkResult(2)}},
			},
			{
				Query:    "select (select group_concat(id order by id) from t_user_var), (select group_concat(id order by id) from lg), @autocommit, @@autocommit;",
				Expected: []sql.Row{{"1,2", "1,2", 2, 1}},
			},
			{
				Query:       "insert into t_commit values (1), (2);",
				ExpectedErr: sql.ErrCommitNotAllowedInSubStatement,
			},
			{
				Query:       "insert into t_rollback values (1), (2);",
				ExpectedErr: sql.ErrCommitNotAllowedInSubStatement,
			},
			{
				Query:       "insert into t_start values (1), (2);",
				ExpectedErr: sql.ErrCommitNotAllowedInSubStatement,
			},
			{
				Query:       "insert into t_create values (1), (2);",
				ExpectedErr: sql.ErrCommitNotAllowedInSubStatement,
			},
			{
				Query:       "insert into t_alter values (1), (2);",
				ExpectedErr: sql.ErrCommitNotAllowedInSubStatement,
			},
			{
				Query:       "insert into t_drop values (1), (2);",
				ExpectedErr: sql.ErrCommitNotAllowedInSubStatement,
			},
			{
				Query:       "insert into t_rename values (1), (2);",
				ExpectedErr: sql.ErrCommitNotAllowedInSubStatement,
			},
			{
				Query:       "insert into t_truncate values (1), (2);",
				ExpectedErr: sql.ErrCommitNotAllowedInSubStatement,
			},
			{
				Query:       "insert into t_index values (1), (2);",
				ExpectedErr: sql.ErrCommitNotAllowedInSubStatement,
			},
			{
				Query:       "insert into t_drop_view values (1), (2);",
				ExpectedErr: sql.ErrCommitNotAllowedInSubStatement,
			},
			{
				Query:       "insert into t_user values (1), (2);",
				ExpectedErr: sql.ErrCommitNotAllowedInSubStatement,
			},
			{
				Query:       "insert into t_drop_trigger values (1), (2);",
				ExpectedErr: sql.ErrCommitNotAllowedInSubStatement,
			},
			{
				// MySQL's ER_SP_CANT_SET_AUTOCOMMIT.
				Query:       "insert into t_autocommit values (1), (2);",
				ExpectedErr: sql.ErrSetAutocommitInSubStatement,
			},
			{
				Query:       "insert into t_unexecuted values (1), (2);",
				ExpectedErr: sql.ErrCommitNotAllowedInSubStatement,
			},
			{
				Query:       "insert into t_handler values (1), (2);",
				ExpectedErr: sql.ErrCommitNotAllowedInSubStatement,
			},
			{
				Query:       "insert into t_exit_rollback values (1), (2);",
				ExpectedErr: sql.ErrCommitNotAllowedInSubStatement,
			},
			{
				Query:       "insert into t_nested values (50), (51);",
				ExpectedErr: sql.ErrCommitNotAllowedInSubStatement,
			},
			{
				// A statement the procedure prepares is checked when it's executed.
				Query:       "insert into t_prepared values (1), (2);",
				ExpectedErr: sql.ErrCommitNotAllowedInSubStatement,
			},
			{
				Query:       "insert into t_before values (1), (2);",
				ExpectedErr: sql.ErrCommitNotAllowedInSubStatement,
			},
			{
				Query:       "update t_update set x = 1;",
				ExpectedErr: sql.ErrCommitNotAllowedInSubStatement,
			},
			{
				Query:       "delete from t_delete;",
				ExpectedErr: sql.ErrCommitNotAllowedInSubStatement,
			},
			{
				// None of the procedures' DDL ran.
				Query:    "select count(*) from information_schema.tables where table_schema = 'mydb' and table_name in ('ct', 'other3');",
				Expected: []sql.Row{{0}},
			},
			{
				Query:    "select count(*) from information_schema.columns where table_schema = 'mydb' and table_name = 'other';",
				Expected: []sql.Row{{2}},
			},
		},
	},
	{
		// As in MySQL, CREATE TRIGGER rejects a body with a statement that would end the trigger's statement's
		// transaction, even one that never runs. A CALL of a procedure that would is checked when it runs.
		Name: "CREATE TRIGGER rejects statements that end the transaction",
		SetUpScript: []string{
			"create table t (id int primary key);",
			"create table lg (id int primary key);",
			"create procedure p_commit(v int) begin insert into lg values (v); commit; end;",
		},
		Assertions: []ScriptTestAssertion{
			{
				Query:       "create trigger c1 after insert on t for each row begin commit; end",
				ExpectedErr: sql.ErrCommitNotAllowedInSubStatement,
			},
			{
				Query:       "create trigger c2 after insert on t for each row begin rollback; end",
				ExpectedErr: sql.ErrCommitNotAllowedInSubStatement,
			},
			{
				Query:       "create trigger c3 after insert on t for each row begin insert into lg values (new.id); start transaction; end",
				ExpectedErr: sql.ErrCommitNotAllowedInSubStatement,
			},
			{
				Query:       "create trigger c4 after insert on t for each row begin create table ct (id int primary key); end",
				ExpectedErr: sql.ErrCommitNotAllowedInSubStatement,
			},
			{
				Query:       "create trigger c5 after insert on t for each row begin alter table lg add column c int; end",
				ExpectedErr: sql.ErrCommitNotAllowedInSubStatement,
			},
			{
				Query:       "create trigger c6 after insert on t for each row begin drop table if exists nosuch; end",
				ExpectedErr: sql.ErrCommitNotAllowedInSubStatement,
			},
			{
				Query:       "create trigger c7 after insert on t for each row begin truncate table lg; end",
				ExpectedErr: sql.ErrCommitNotAllowedInSubStatement,
			},
			{
				Query:       "create trigger c8 after insert on t for each row begin create index ix on lg (id); end",
				ExpectedErr: sql.ErrCommitNotAllowedInSubStatement,
			},
			{
				Query:       "create trigger c9 after insert on t for each row begin create user 'u1'@'%'; end",
				ExpectedErr: sql.ErrCommitNotAllowedInSubStatement,
			},
			{
				Query:       "create trigger c10 after insert on t for each row begin if new.id < 0 then commit; end if; end",
				ExpectedErr: sql.ErrCommitNotAllowedInSubStatement,
			},
			{
				Query:       "create trigger c11 after insert on t for each row begin declare continue handler for sqlexception begin rollback; end; insert into lg values (new.id); end",
				ExpectedErr: sql.ErrCommitNotAllowedInSubStatement,
			},
			{
				Query:       "create trigger c12 before insert on t for each row set autocommit = 1",
				ExpectedErr: sql.ErrSetAutocommitInSubStatement,
			},
			{
				Query:       "create trigger c13 before insert on t for each row set @@session.autocommit = 0",
				ExpectedErr: sql.ErrSetAutocommitInSubStatement,
			},
			{
				// Savepoints and temporary tables don't end the transaction.
				Query:    "create trigger ok1 after update on t for each row begin savepoint s; create temporary table if not exists tt (id int primary key); drop temporary table if exists tt; release savepoint s; end",
				Expected: []sql.Row{{types.NewOkResult(0)}},
			},
			{
				Query:    "create trigger ok2 after insert on t for each row call p_commit(new.id)",
				Expected: []sql.Row{{types.NewOkResult(0)}},
			},
			{
				Query:    "select trigger_name from information_schema.triggers where trigger_schema = 'mydb' order by 1;",
				Expected: []sql.Row{{"ok1"}, {"ok2"}},
			},
			{
				Query:       "insert into t values (1);",
				ExpectedErr: sql.ErrCommitNotAllowedInSubStatement,
			},
		},
	},
	{
		// Only statements run as part of another statement are restricted. A procedure that ends the transaction can
		// still be called directly.
		Name: "CALL of a procedure that ends the transaction outside a trigger",
		SetUpScript: []string{
			"create table lg (id int primary key);",
			"create table other (id int primary key);",
			"create procedure p_commit(v int) begin insert into lg values (v); commit; end;",
			"create procedure p_create(v int) begin insert into lg values (v); create table if not exists ct (id int primary key); end;",
			"create procedure p_nested(v int) begin insert into lg values (v); call p_commit(v + 10); end;",
			"create table t (id int primary key);",
			"create trigger trg after insert on t for each row insert into other values (new.id);",
			"create procedure p_t(v int) begin insert into t values (v); commit; end;",
		},
		Assertions: []ScriptTestAssertion{
			{
				Query:            "call p_commit(1);",
				SkipResultsCheck: true,
			},
			{
				Query:            "call p_nested(2);",
				SkipResultsCheck: true,
			},
			{
				Query:            "call p_create(3);",
				SkipResultsCheck: true,
			},
			{
				// The trigger that the procedure's INSERT fires doesn't restrict the procedure's COMMIT.
				Query:            "call p_t(4);",
				SkipResultsCheck: true,
			},
			{
				Query:    "start transaction;",
				Expected: []sql.Row{},
			},
			{
				Query:    "insert into other values (5);",
				Expected: []sql.Row{{types.NewOkResult(1)}},
			},
			{
				// COMMIT in a directly called procedure ends the caller's transaction.
				Query:            "call p_commit(6);",
				SkipResultsCheck: true,
			},
			{
				// The server engine reports ROLLBACK as an OK result; the memory engine returns no rows.
				Query:            "rollback;",
				SkipResultsCheck: true,
			},
			{
				Query:    "select (select group_concat(id order by id) from lg), (select group_concat(id order by id) from t), (select group_concat(id order by id) from other), (select count(*) from ct);",
				Expected: []sql.Row{{"1,2,3,6,12", "4", "4,5", 0}},
			},
		},
	},
}

var NoDbProcedureTests = []ScriptTestAssertion{
	{
		Query:    "SHOW databases;",
		Expected: []sql.Row{{"information_schema"}, {"mydb"}, {"mysql"}},
	},
	{
		Query:    "SELECT database();",
		Expected: []sql.Row{{nil}},
	},
	{
		Query:    "CREATE PROCEDURE mydb.p5() SELECT 42;",
		Expected: []sql.Row{{types.NewOkResult(0)}},
	},
	{
		Query:            "SHOW CREATE PROCEDURE mydb.p5;",
		SkipResultsCheck: true,
	},
	{
		Query:       "SHOW CREATE PROCEDURE p5;",
		ExpectedErr: sql.ErrNoDatabaseSelected,
	},
	{
		Query:       "CALL p5();",
		ExpectedErr: sql.ErrNoDatabaseSelected,
	},
}

var CallAsofScripts = []ScriptTest{
	{
		Name: "AS OF propagates to nested CALLs",
		SetUpScript: []string{
			"CREATE PROCEDURE p1() BEGIN CALL p2(); END",
			"CREATE PROCEDURE p1a() BEGIN CALL p2() AS OF '2019-01-01'; END",
			"CREATE PROCEDURE p1b() BEGIN CALL p2a(); END",
			"CREATE PROCEDURE p2() BEGIN SELECT * FROM myhistorytable; END",
			"CREATE PROCEDURE p2a() BEGIN SELECT * FROM myhistorytable AS OF '2019-01-02'; END",
		},
		Assertions: []ScriptTestAssertion{
			{
				Query: "CALL p1();",
				Expected: []sql.Row{
					{int64(1), "first row, 3", "1"},
					{int64(2), "second row, 3", "2"},
					{int64(3), "third row, 3", "3"},
				},
			},
			{
				Query: "CALL p1a();",
				Expected: []sql.Row{
					{int64(1), "first row, 1"},
					{int64(2), "second row, 1"},
					{int64(3), "third row, 1"},
				},
			},
			{
				Query: "CALL p1b();",
				Expected: []sql.Row{
					{int64(1), "first row, 2"},
					{int64(2), "second row, 2"},
					{int64(3), "third row, 2"},
				},
			},
			{
				Query: "CALL p2();",
				Expected: []sql.Row{
					{int64(1), "first row, 3", "1"},
					{int64(2), "second row, 3", "2"},
					{int64(3), "third row, 3", "3"},
				},
			},
			{
				Query: "CALL p2a();",
				Expected: []sql.Row{
					{int64(1), "first row, 2"},
					{int64(2), "second row, 2"},
					{int64(3), "third row, 2"},
				},
			},
			{
				Query: "CALL p1() AS OF '2019-01-01';",
				Expected: []sql.Row{
					{int64(1), "first row, 1"},
					{int64(2), "second row, 1"},
					{int64(3), "third row, 1"},
				},
			},
			{
				Query: "CALL p1a() AS OF '2019-01-03';",
				Expected: []sql.Row{
					{int64(1), "first row, 1"},
					{int64(2), "second row, 1"},
					{int64(3), "third row, 1"},
				},
			},
			{
				Query: "CALL p1b() AS OF '2019-01-03';",
				Expected: []sql.Row{
					{int64(1), "first row, 2"},
					{int64(2), "second row, 2"},
					{int64(3), "third row, 2"},
				},
			},
			{
				Query: "CALL p2() AS OF '2019-01-01';",
				Expected: []sql.Row{
					{int64(1), "first row, 1"},
					{int64(2), "second row, 1"},
					{int64(3), "third row, 1"},
				},
			},
			{
				Query: "CALL p2a() AS OF '2019-01-03';",
				Expected: []sql.Row{
					{int64(1), "first row, 2"},
					{int64(2), "second row, 2"},
					{int64(3), "third row, 2"},
				},
			},
		},
	},
}
