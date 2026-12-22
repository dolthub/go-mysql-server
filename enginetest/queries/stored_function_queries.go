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

var StoredFunctionTests = []ScriptTest{
	{
		Name: "Basic scalar user-defined functions",
		SetUpScript: []string{
			`CREATE FUNCTION const_42() RETURNS INT DETERMINISTIC RETURN 42`,
			`CREATE FUNCTION add_two(a INT, b INT) RETURNS INT DETERMINISTIC RETURN a + b`,
			`CREATE FUNCTION greet(Name VARCHAR(50)) RETURNS VARCHAR(100) DETERMINISTIC RETURN CONCAT('Hello, ', Name, '!')`,
			`CREATE FUNCTION is_positive(x INT) RETURNS TINYINT DETERMINISTIC RETURN x > 0`,
			`CREATE FUNCTION calc_total(price DECIMAL(10,2), qty INT) RETURNS DECIMAL(10,2) DETERMINISTIC RETURN price * qty`,
		},
		Assertions: []ScriptTestAssertion{
			{
				Query:    `SELECT const_42()`,
				Expected: []sql.Row{{int32(42)}},
			},
			{
				Query:    `SELECT CONST_42()`,
				Expected: []sql.Row{{int32(42)}},
			},
			{
				Query:    `SELECT add_two(10, 25)`,
				Expected: []sql.Row{{int32(35)}},
			},
			{
				Query:    `SELECT add_two(-5, 3)`,
				Expected: []sql.Row{{int32(-2)}},
			},
			{
				Query:    `SELECT add_two(10, NULL)`,
				Expected: []sql.Row{{nil}},
			},
			{
				Query:    `SELECT greet('World')`,
				Expected: []sql.Row{{"Hello, World!"}},
			},
			{
				Query:    `SELECT greet(NULL)`,
				Expected: []sql.Row{{nil}},
			},
			{
				Query:    `SELECT is_positive(5), is_positive(0), is_positive(-3)`,
				Expected: []sql.Row{{int8(1), int8(0), int8(0)}},
			},
			{
				Query:    `SELECT calc_total(19.99, 3)`,
				Expected: []sql.Row{{"59.97"}},
			},
		},
	},
	{
		Name: "Compound BEGIN END blocks with control flow",
		SetUpScript: []string{
			`CREATE FUNCTION classify(x INT) RETURNS VARCHAR(20) DETERMINISTIC
BEGIN
	DECLARE res VARCHAR(20);
	IF x > 0 THEN
		SET res = 'positive';
	ELSEIF x < 0 THEN
		SET res = 'negative';
	ELSE
		SET res = 'zero';
	END IF;
	RETURN res;
END`,
			`CREATE FUNCTION sum_to_n(n INT) RETURNS INT DETERMINISTIC
BEGIN
	DECLARE i INT DEFAULT 1;
	DECLARE total INT DEFAULT 0;
	WHILE i <= n DO
		SET total = total + i;
		SET i = i + 1;
	END WHILE;
	RETURN total;
END`,
			`CREATE FUNCTION loop_with_leave(n INT) RETURNS INT DETERMINISTIC
BEGIN
	DECLARE i INT DEFAULT 0;
	myloop: LOOP
		SET i = i + 1;
		IF i >= n THEN
			LEAVE myloop;
		END IF;
	END LOOP;
	RETURN i;
END`,
			`CREATE FUNCTION case_label(x INT) RETURNS VARCHAR(20) DETERMINISTIC
BEGIN
	RETURN CASE
		WHEN x = 1 THEN 'one'
		WHEN x = 2 THEN 'two'
		ELSE 'other'
	END;
END`,
		},
		Assertions: []ScriptTestAssertion{
			{
				Query:    `SELECT classify(10), classify(0), classify(-4)`,
				Expected: []sql.Row{{"positive", "zero", "negative"}},
			},
			{
				Query:    `SELECT sum_to_n(5), sum_to_n(10), sum_to_n(0)`,
				Expected: []sql.Row{{int32(15), int32(55), int32(0)}},
			},
			{
				Query:    `SELECT loop_with_leave(7)`,
				Expected: []sql.Row{{int32(7)}},
			},
			{
				Query:    `SELECT case_label(1), case_label(2), case_label(99)`,
				Expected: []sql.Row{{"one", "two", "other"}},
			},
		},
	},
	{
		Name: "Stored functions with table lookups, views, filters, subqueries, and DML",
		SetUpScript: []string{
			`CREATE TABLE items (id INT PRIMARY KEY, name VARCHAR(50), price INT)`,
			`INSERT INTO items VALUES (1, 'apple', 10), (2, 'banana', 20), (3, 'cherry', 30)`,
			`CREATE FUNCTION double_val(x INT) RETURNS INT DETERMINISTIC RETURN x * 2`,
			`CREATE FUNCTION lookup_name(p_id INT) RETURNS VARCHAR(50) READS SQL DATA
BEGIN
	DECLARE res VARCHAR(50);
	SELECT name INTO res FROM items WHERE id = p_id;
	RETURN res;
END`,
			`CREATE VIEW item_summary AS SELECT id, double_val(price) AS doubled, lookup_name(id) AS looked_up FROM items`,
		},
		Assertions: []ScriptTestAssertion{
			{
				Query: `SELECT id, double_val(price), lookup_name(id) FROM items ORDER BY id`,
				Expected: []sql.Row{
					{int32(1), int32(20), "apple"},
					{int32(2), int32(40), "banana"},
					{int32(3), int32(60), "cherry"},
				},
			},
			{
				Query:    `SELECT lookup_name(999)`,
				Expected: []sql.Row{{nil}},
			},
			{
				Query: `SELECT * FROM item_summary ORDER BY id`,
				Expected: []sql.Row{
					{int32(1), int32(20), "apple"},
					{int32(2), int32(40), "banana"},
					{int32(3), int32(60), "cherry"},
				},
			},
			{
				Query:    `SELECT id FROM items WHERE double_val(price) > 30 ORDER BY id`,
				Expected: []sql.Row{{int32(2)}, {int32(3)}},
			},
			{
				Query:    `SELECT (SELECT double_val(21))`,
				Expected: []sql.Row{{int32(42)}},
			},
			{
				Query:    `SELECT id FROM items WHERE price = double_val(10)`,
				Expected: []sql.Row{{int32(2)}},
			},
			{
				Query:    `INSERT INTO items VALUES (4, 'date', double_val(25))`,
				Expected: []sql.Row{{types.NewOkResult(1)}},
			},
			{
				Query:    `SELECT price FROM items WHERE id = 4`,
				Expected: []sql.Row{{int32(50)}},
			},
			{
				Query:    `UPDATE items SET price = double_val(price) WHERE id = 1`,
				Expected: []sql.Row{{types.OkResult{RowsAffected: 1, Info: plan.UpdateInfo{Matched: 1, Updated: 1}}}},
			},
			{
				Query:    `SELECT price FROM items WHERE id = 1`,
				Expected: []sql.Row{{int32(20)}},
			},
		},
	},
	{
		Name: "Nested function calls, triggers, and stored procedures calling functions",
		SetUpScript: []string{
			`CREATE FUNCTION inc(x INT) RETURNS INT DETERMINISTIC RETURN x + 1`,
			`CREATE FUNCTION double_inc(x INT) RETURNS INT DETERMINISTIC RETURN inc(x) * 2`,
			`CREATE PROCEDURE call_double_inc(IN x INT) SELECT double_inc(x)`,
			`CREATE TABLE log_tbl (id INT PRIMARY KEY, val INT)`,
			`CREATE TRIGGER before_log_ins BEFORE INSERT ON log_tbl FOR EACH ROW SET NEW.val = double_inc(NEW.val)`,
		},
		Assertions: []ScriptTestAssertion{
			{
				Query:    `SELECT double_inc(5), inc(inc(10))`,
				Expected: []sql.Row{{int32(12), int32(12)}},
			},
			{
				Query:    `CALL call_double_inc(4)`,
				Expected: []sql.Row{{int32(10)}},
			},
			{
				Query:    `INSERT INTO log_tbl VALUES (1, 9)`,
				Expected: []sql.Row{{types.NewOkResult(1)}},
			},
			{
				Query:    `SELECT id, val FROM log_tbl`,
				Expected: []sql.Row{{int32(1), int32(20)}},
			},
		},
	},
	{
		Name: "Namespace separation, built-in precedence, and cross-database calls",
		SetUpScript: []string{
			`CREATE FUNCTION abs(x INT) RETURNS INT DETERMINISTIC RETURN x + 100`,
			`CREATE FUNCTION dual_name(x INT) RETURNS INT DETERMINISTIC RETURN x * 2`,
			`CREATE PROCEDURE dual_name(x INT) SELECT x * 3`,
			`CREATE TABLE t_ns (id INT PRIMARY KEY, v VARCHAR(20))`,
			`INSERT INTO t_ns VALUES (1, 'from_mydb')`,
			`CREATE FUNCTION read_t_ns(p_id INT) RETURNS VARCHAR(20) READS SQL DATA
BEGIN
	DECLARE res VARCHAR(20);
	SELECT v INTO res FROM t_ns WHERE id = p_id;
	RETURN res;
END`,
			`CREATE DATABASE other_udf_db`,
		},
		Assertions: []ScriptTestAssertion{
			{
				Query:    `SELECT abs(-5), mydb.abs(-5)`,
				Expected: []sql.Row{{int64(5), int32(95)}},
			},
			{
				Query:    `SELECT dual_name(5)`,
				Expected: []sql.Row{{int32(10)}},
			},
			{
				Query:    `CALL dual_name(5)`,
				Expected: []sql.Row{{int64(15)}},
			},
			{
				Query:       `SELECT mydb.length('abc')`,
				ExpectedErr: sql.ErrStoredFunctionDoesNotExist,
			},
			{
				Query:    `USE other_udf_db`,
				Expected: []sql.Row{},
			},
			{
				Query:    `SELECT mydb.dual_name(7), mydb.read_t_ns(1)`,
				Expected: []sql.Row{{int32(14), "from_mydb"}},
			},
			{
				Query:       `SELECT dual_name(7)`,
				ExpectedErr: sql.ErrFunctionNotFound,
			},
			{
				Query:    `USE mydb`,
				Expected: []sql.Row{},
			},
		},
	},
	{
		Name: "Unqualified calls in triggers and views resolve in the trigger's or view's database",
		SetUpScript: []string{
			`CREATE DATABASE other_udf_db`,
			`CREATE FUNCTION f(x INT) RETURNS INT DETERMINISTIC RETURN x + 100`,
			`CREATE FUNCTION only_mydb(x INT) RETURNS INT DETERMINISTIC RETURN f(x) + 1000`,
			`CREATE FUNCTION other_udf_db.f(x INT) RETURNS INT DETERMINISTIC RETURN x + 200`,
			`CREATE TABLE t (id INT PRIMARY KEY, a INT, b INT)`,
			`CREATE TRIGGER t_bi BEFORE INSERT ON t FOR EACH ROW SET NEW.a = f(NEW.id), NEW.b = only_mydb(NEW.id)`,
			`CREATE TRIGGER t_bu BEFORE UPDATE ON t FOR EACH ROW
BEGIN
	IF f(1) = 101 THEN
		SET NEW.a = f(NEW.a);
	END IF;
	SET NEW.b = other_udf_db.f(0);
END`,
			`CREATE VIEW v AS SELECT id, f(id) AS fid, only_mydb(id) AS oid FROM t`,
			`USE other_udf_db`,
		},
		Assertions: []ScriptTestAssertion{
			{
				Query:    `INSERT INTO mydb.t VALUES (1, 0, 0)`,
				Expected: []sql.Row{{types.NewOkResult(1)}},
			},
			{
				Query:    `SELECT * FROM mydb.t`,
				Expected: []sql.Row{{int32(1), int32(101), int32(1101)}},
			},
			{
				Query:    `UPDATE mydb.t SET a = 1`,
				Expected: []sql.Row{{types.OkResult{RowsAffected: 1, Info: plan.UpdateInfo{Matched: 1, Updated: 1}}}},
			},
			{
				// The view's calls resolve in mydb, and the statement's own in the session's database.
				Query:    `SELECT a, b, fid, oid, f(1) FROM mydb.t JOIN mydb.v USING (id)`,
				Expected: []sql.Row{{int32(101), int32(200), int32(101), int32(1101), int32(201)}},
			},
			{
				Query:       `SELECT only_mydb(1)`,
				ExpectedErr: sql.ErrFunctionNotFound,
			},
			{
				Query:           `SELECT f(1), mydb.f(1)`,
				Expected:        []sql.Row{{int32(201), int32(101)}},
				ExpectedColumns: sql.Schema{{Name: "f(1)", Type: types.Int32}, {Name: "mydb.f(1)", Type: types.Int32}},
			},
		},
	},
	{
		Name: "DROP FUNCTION, SHOW CREATE FUNCTION, SHOW FUNCTION STATUS, and information_schema",
		SetUpScript: []string{
			`CREATE FUNCTION f_meta(a INT, b VARCHAR(10)) RETURNS VARCHAR(50) DETERMINISTIC COMMENT 'test comment' RETURN CONCAT(b, a)`,
			`CREATE FUNCTION f_drop() RETURNS INT NO SQL RETURN 1`,
		},
		Assertions: []ScriptTestAssertion{
			{
				Query: `SHOW CREATE FUNCTION f_meta`,
				Expected: []sql.Row{{
					"f_meta",
					"ONLY_FULL_GROUP_BY,STRICT_TRANS_TABLES,NO_ZERO_IN_DATE,NO_ZERO_DATE,ERROR_FOR_DIVISION_BY_ZERO,NO_ENGINE_SUBSTITUTION",
					"CREATE FUNCTION f_meta(a INT, b VARCHAR(10)) RETURNS VARCHAR(50) DETERMINISTIC COMMENT 'test comment' RETURN CONCAT(b, a)",
					"utf8mb4",
					"utf8mb4_0900_bin",
					"utf8mb4_0900_bin",
				}},
			},
			{
				Query:            `SHOW FUNCTION STATUS LIKE 'f_meta'`,
				SkipResultsCheck: true,
			},
			{
				Query: `SELECT ROUTINE_SCHEMA, ROUTINE_NAME, ROUTINE_TYPE, DATA_TYPE, DTD_IDENTIFIER, ROUTINE_BODY, ROUTINE_DEFINITION, IS_DETERMINISTIC, SQL_DATA_ACCESS, ROUTINE_COMMENT FROM information_schema.ROUTINES WHERE ROUTINE_SCHEMA = 'mydb' AND ROUTINE_TYPE = 'FUNCTION' ORDER BY ROUTINE_NAME`,
				Expected: []sql.Row{
					{"mydb", "f_drop", "FUNCTION", "int", "int", "SQL", "RETURN 1", "NO", "NO SQL", ""},
					{"mydb", "f_meta", "FUNCTION", "varchar", "varchar(50)", "SQL", "RETURN CONCAT(b, a)", "YES", "CONTAINS SQL", "test comment"},
				},
			},
			{
				Query: `SELECT SPECIFIC_SCHEMA, SPECIFIC_NAME, ORDINAL_POSITION, PARAMETER_MODE, PARAMETER_NAME, DATA_TYPE, DTD_IDENTIFIER, ROUTINE_TYPE FROM information_schema.PARAMETERS WHERE SPECIFIC_SCHEMA = 'mydb' AND SPECIFIC_NAME = 'f_meta' ORDER BY ORDINAL_POSITION`,
				Expected: []sql.Row{
					{"mydb", "f_meta", uint64(0), nil, nil, "varchar", "varchar(50)", "FUNCTION"},
					{"mydb", "f_meta", uint64(1), "IN", "a", "int", "int", "FUNCTION"},
					{"mydb", "f_meta", uint64(2), "IN", "b", "varchar", "varchar(10)", "FUNCTION"},
				},
			},
			{
				Query:    `DROP FUNCTION f_drop`,
				Expected: []sql.Row{{types.NewOkResult(0)}},
			},
			{
				Query:       `SELECT f_drop()`,
				ExpectedErr: sql.ErrFunctionNotFound,
			},
			{
				Query:       `DROP FUNCTION f_drop`,
				ExpectedErr: sql.ErrStoredFunctionDoesNotExist,
			},
			{
				Query:    `DROP FUNCTION IF EXISTS f_drop`,
				Expected: []sql.Row{{types.NewOkResult(0)}},
			},
		},
	},
	{
		Name: "Stored function validation and runtime errors",
		SetUpScript: []string{
			`CREATE FUNCTION dup_fn() RETURNS INT DETERMINISTIC RETURN 1`,
			`CREATE FUNCTION maybe_ret(x INT) RETURNS INT DETERMINISTIC
BEGIN
	IF x > 0 THEN
		RETURN x;
	END IF;
END`,
			`CREATE FUNCTION rec_fn(x INT) RETURNS INT DETERMINISTIC
BEGIN
	IF x <= 0 THEN
		RETURN 0;
	END IF;
	RETURN rec_fn(x - 1);
END`,
			`CREATE FUNCTION commit_fn() RETURNS INT NOT DETERMINISTIC
BEGIN
	COMMIT;
	RETURN 1;
END`,
		},
		Assertions: []ScriptTestAssertion{
			{
				Query:       `CREATE FUNCTION dup_fn() RETURNS INT DETERMINISTIC RETURN 2`,
				ExpectedErr: sql.ErrStoredFunctionAlreadyExists,
			},
			{
				Query:       `CREATE FUNCTION dup_param(a INT, A INT) RETURNS INT DETERMINISTIC RETURN a`,
				ExpectedErr: sql.ErrDeclareVariableDuplicate,
			},
			{
				Query:       `CREATE FUNCTION no_return(x INT) RETURNS INT DETERMINISTIC BEGIN DECLARE y INT; END`,
				ExpectedErr: sql.ErrStoredFunctionNoReturn,
			},
			{
				Query:       `CREATE FUNCTION bad_select() RETURNS INT DETERMINISTIC BEGIN SELECT 1; RETURN 1; END`,
				ExpectedErr: sql.ErrFunctionResultSetNotAllowed,
			},
			{
				Query:       `CREATE FUNCTION bad_union() RETURNS INT DETERMINISTIC BEGIN SELECT 1 UNION SELECT 2; RETURN 1; END`,
				ExpectedErr: sql.ErrFunctionResultSetNotAllowed,
			},
			{
				Query:       `CREATE FUNCTION bad_show() RETURNS INT DETERMINISTIC BEGIN SHOW TABLES; RETURN 1; END`,
				ExpectedErr: sql.ErrFunctionResultSetNotAllowed,
			},
			{
				Query:       `CREATE FUNCTION bad_paren_union() RETURNS INT DETERMINISTIC BEGIN (SELECT 1) UNION (SELECT 2); RETURN 1; END`,
				ExpectedErr: sql.ErrFunctionResultSetNotAllowed,
			},
			{
				Query:       `CREATE FUNCTION bad_explain() RETURNS INT DETERMINISTIC BEGIN EXPLAIN SELECT 1; RETURN 1; END`,
				ExpectedErr: sql.ErrFunctionResultSetNotAllowed,
			},
			{
				Query:       `CREATE PROCEDURE proc_with_return() BEGIN RETURN 1; END`,
				ExpectedErr: sql.ErrReturnOnlyAllowedInFunction,
			},
			{
				Query:       `SELECT dup_fn(1)`,
				ExpectedErr: sql.ErrStoredFunctionIncorrectArgs,
			},
			{
				Query:    `SELECT maybe_ret(5)`,
				Expected: []sql.Row{{int32(5)}},
			},
			{
				Query:       `SELECT maybe_ret(-1)`,
				ExpectedErr: sql.ErrStoredFunctionEndedWithoutReturn,
			},
			{
				Query:       `SELECT rec_fn(3)`,
				ExpectedErr: sql.ErrStoredFunctionRecursion,
			},
			{
				Query:       `SELECT commit_fn()`,
				ExpectedErr: sql.ErrCommitNotAllowedInSubStatement,
			},
			{
				Query:       `CREATE TABLE t_bad_chk (id INT PRIMARY KEY, x INT CHECK (dup_fn() > 0))`,
				ExpectedErr: sql.ErrInvalidConstraintFunctionNotSupported,
			},
			{
				Query:       `CREATE TABLE t_bad_gen (id INT PRIMARY KEY, x INT, y INT GENERATED ALWAYS AS (dup_fn() + x))`,
				ExpectedErr: sql.ErrGeneratedColumnFunctionNotAllowed,
			},
			{
				Query:       `CREATE TABLE t_bad_def (id INT PRIMARY KEY, x INT DEFAULT (dup_fn()))`,
				ExpectedErr: sql.ErrDefaultValueFunctionNotAllowed,
			},
			{
				Query:    `CREATE TABLE t_ok_alter (id INT PRIMARY KEY, x INT)`,
				Expected: []sql.Row{{types.NewOkResult(0)}},
			},
			{
				Query:       `ALTER TABLE t_ok_alter ADD COLUMN y INT GENERATED ALWAYS AS (dup_fn() + x)`,
				ExpectedErr: sql.ErrGeneratedColumnFunctionNotAllowed,
			},
			{
				Query:       `ALTER TABLE t_ok_alter ALTER COLUMN x SET DEFAULT (dup_fn())`,
				ExpectedErr: sql.ErrDefaultValueFunctionNotAllowed,
			},
			{
				Query:       `SHOW CREATE FUNCTION nonexistent_fn`,
				ExpectedErr: sql.ErrStoredFunctionDoesNotExist,
			},
		},
	},
	{
		Name: "Local variable defaults, RETURN handlers, and caller parameter isolation",
		SetUpScript: []string{
			`CREATE TABLE two_rows (id INT PRIMARY KEY, v INT)`,
			`INSERT INTO two_rows VALUES (1, 10), (2, 20)`,
			`CREATE TABLE src (id INT PRIMARY KEY, bucket INT, qty INT)`,
			`INSERT INTO src VALUES (1, 2, 0), (2, 1, 0)`,
			`CREATE FUNCTION default_expr_fn(n INT) RETURNS INT DETERMINISTIC
BEGIN
	DECLARE result INT DEFAULT n + 1;
	RETURN result;
END`,
			`CREATE FUNCTION return_continue_handler() RETURNS INT READS SQL DATA
BEGIN
	DECLARE handled INT DEFAULT 0;
	DECLARE CONTINUE HANDLER FOR SQLEXCEPTION SET handled = 1;
	RETURN (SELECT v FROM two_rows);
	RETURN handled;
END`,
			`CREATE FUNCTION return_exit_handler() RETURNS INT READS SQL DATA
BEGIN
	DECLARE EXIT HANDLER FOR SQLEXCEPTION RETURN -1;
	RETURN (SELECT v FROM two_rows);
END`,
			`CREATE PROCEDURE callee_copy_bucket()
BEGIN
	UPDATE src SET qty = bucket;
END`,
			`CREATE PROCEDURE caller_with_bucket(IN bucket INT)
BEGIN
	CALL callee_copy_bucket();
END`,
			`CREATE FUNCTION fn_sum_bucket() RETURNS INT READS SQL DATA
BEGIN
	DECLARE total INT DEFAULT 0;
	SELECT SUM(bucket) INTO total FROM src;
	RETURN total;
END`,
			`CREATE PROCEDURE caller_calls_fn(IN bucket INT)
BEGIN
	SELECT fn_sum_bucket();
END`,
		},
		Assertions: []ScriptTestAssertion{
			{
				Query:    `SELECT default_expr_fn(20)`,
				Expected: []sql.Row{{int32(21)}},
			},
			{
				Query:    `SELECT return_continue_handler()`,
				Expected: []sql.Row{{int32(1)}},
			},
			{
				Query:    `SELECT return_exit_handler()`,
				Expected: []sql.Row{{int32(-1)}},
			},
			{
				Query:            `CALL caller_with_bucket(9)`,
				SkipResultsCheck: true,
			},
			{
				Query:    `SELECT id, qty FROM src ORDER BY id`,
				Expected: []sql.Row{{1, 2}, {2, 1}},
			},
			{
				Query:    `CALL caller_calls_fn(9)`,
				Expected: []sql.Row{{int32(3)}},
			},
		},
	},
	{
		Name: "Reject writes to tables used by invoking statement and rollback nested CALL under autocommit",
		SetUpScript: []string{
			`CREATE TABLE inventory (id INT PRIMARY KEY, qty INT)`,
			`INSERT INTO inventory VALUES (1, 9)`,
			`CREATE TABLE audit_log (id INT PRIMARY KEY, msg VARCHAR(50))`,
			`CREATE FUNCTION bump_qty(target_id INT) RETURNS INT MODIFIES SQL DATA
BEGIN
	UPDATE inventory SET qty = qty + 1 WHERE id = target_id;
	RETURN 1;
END`,
			`CREATE FUNCTION read_qty(target_id INT) RETURNS INT READS SQL DATA
BEGIN
	DECLARE q INT;
	SELECT qty INTO q FROM inventory WHERE id = target_id;
	RETURN q;
END`,
			`CREATE FUNCTION log_id(target_id INT) RETURNS INT MODIFIES SQL DATA
BEGIN
	INSERT INTO audit_log VALUES (target_id, 'logged');
	RETURN target_id;
END`,
			`CREATE PROCEDURE insert_audit_proc(p_id INT)
BEGIN
	INSERT INTO audit_log VALUES (p_id, 'from_proc');
END`,
			`CREATE FUNCTION call_proc_then_fail(p_id INT) RETURNS INT MODIFIES SQL DATA
BEGIN
	CALL insert_audit_proc(p_id);
	SIGNAL SQLSTATE '45000' SET MESSAGE_TEXT = 'boom';
	RETURN 1;
END`,
			`CREATE PROCEDURE update_inv_proc(target_id INT)
BEGIN
	UPDATE inventory SET qty = qty + 1 WHERE id = target_id;
END`,
			`CREATE FUNCTION bump_via_proc(target_id INT) RETURNS INT MODIFIES SQL DATA
BEGIN
	CALL update_inv_proc(target_id);
	RETURN 1;
END`,
			`CREATE TABLE batch_ids (id INT PRIMARY KEY)`,
			`INSERT INTO batch_ids VALUES (10), (20)`,
			`CREATE FUNCTION log_then_fail_on_second(p_id INT) RETURNS INT MODIFIES SQL DATA
BEGIN
	INSERT INTO audit_log VALUES (p_id, 'batch');
	IF p_id = 20 THEN
		SIGNAL SQLSTATE '45000' SET MESSAGE_TEXT = 'second row failed';
	END IF;
	RETURN p_id;
END`,
		},
		Assertions: []ScriptTestAssertion{
			{
				Query:       `SELECT bump_qty(id) FROM inventory`,
				ExpectedErr: sql.ErrTriggerTableInUse,
			},
			{
				Query:       `SELECT bump_via_proc(id) FROM inventory`,
				ExpectedErr: sql.ErrTriggerTableInUse,
			},
			{
				Query:    `SELECT id, qty FROM inventory`,
				Expected: []sql.Row{{1, 9}},
			},
			{
				Query:    `SELECT read_qty(id) FROM inventory`,
				Expected: []sql.Row{{int32(9)}},
			},
			{
				Query:    `SELECT log_id(id) FROM inventory`,
				Expected: []sql.Row{{int32(1)}},
			},
			{
				Query:    `SELECT id, msg FROM audit_log ORDER BY id`,
				Expected: []sql.Row{{1, "logged"}},
			},
			{
				Query:          `SELECT call_proc_then_fail(99)`,
				ExpectedErrStr: "boom (errno 1644) (sqlstate 45000)",
			},
			{
				Query:    `SELECT id, msg FROM audit_log ORDER BY id`,
				Expected: []sql.Row{{1, "logged"}},
			},
			{
				Query:          `SELECT log_then_fail_on_second(id) FROM batch_ids ORDER BY id`,
				ExpectedErrStr: "second row failed (errno 1644) (sqlstate 45000)",
			},
			{
				Query:    `SELECT id, msg FROM audit_log ORDER BY id`,
				Expected: []sql.Row{{1, "logged"}},
			},
		},
	},
	{
		Name: "Cursors in stored functions",
		SetUpScript: []string{
			`CREATE TABLE cur_data (id INT PRIMARY KEY, v INT)`,
			`INSERT INTO cur_data VALUES (1, 10), (2, 20), (3, 30)`,
			`CREATE FUNCTION cur_early_return(skip_first INT) RETURNS INT READS SQL DATA
BEGIN
	DECLARE val INT DEFAULT 0;
	DECLARE c CURSOR FOR SELECT v FROM cur_data ORDER BY id;
	OPEN c;
	FETCH c INTO val;
	IF skip_first = 0 THEN
		RETURN val;
	END IF;
	FETCH c INTO val;
	RETURN val;
END`,
			`CREATE FUNCTION cur_signal_err() RETURNS INT READS SQL DATA
BEGIN
	DECLARE val INT DEFAULT 0;
	DECLARE c CURSOR FOR SELECT v FROM cur_data ORDER BY id;
	OPEN c;
	FETCH c INTO val;
	SIGNAL SQLSTATE '45000' SET MESSAGE_TEXT = 'cursor aborted';
	RETURN val;
END`,
			`CREATE FUNCTION cur_nested_block() RETURNS INT READS SQL DATA
BEGIN
	DECLARE val INT DEFAULT 0;
	BEGIN
		DECLARE c CURSOR FOR SELECT v FROM cur_data ORDER BY id DESC;
		OPEN c;
		FETCH c INTO val;
		RETURN val;
	END;
END`,
		},
		Assertions: []ScriptTestAssertion{
			{
				Query:    `SELECT cur_early_return(0), cur_early_return(1)`,
				Expected: []sql.Row{{int32(10), int32(20)}},
			},
			{
				Query:          `SELECT cur_signal_err()`,
				ExpectedErrStr: "cursor aborted (errno 1644) (sqlstate 45000)",
			},
			{
				Query:    `SELECT cur_nested_block()`,
				Expected: []sql.Row{{int32(30)}},
			},
			{
				Query:    `SELECT id, cur_early_return(id - 1) FROM cur_data WHERE id <= 2 ORDER BY id`,
				Expected: []sql.Row{{1, int32(10)}, {2, int32(20)}},
			},
		},
	},
}
