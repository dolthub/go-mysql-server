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
	"github.com/dolthub/go-mysql-server/sql/types"
)

// StringFunctionsScriptTests contains self-contained string functions script tests.
var StringFunctionsScriptTests = []ScriptTest{

	{
		// https://github.com/dolthub/dolt/issues/9794
		Name: "UPDATE with TRIM function on TEXT column",
		SetUpScript: []string{
			"create table my_table (txt text);",
			"insert into my_table values('foobar');",
		},
		Assertions: []ScriptTestAssertion{
			{
				Query:            "update my_table set txt = trim(txt);",
				SkipResultsCheck: true,
			},
			{
				Query:    "select txt from my_table;",
				Expected: []sql.Row{{"foobar"}},
			},
		},
	},
	{
		// https://github.com/dolthub/dolt/issues/9794
		Name:    "String functions with TextStorage (comprehensive test)",
		Dialect: "mysql",
		SetUpScript: []string{
			"create table test_strings (id int primary key, content text);",
			"insert into test_strings values (1, '  Hello World  '), (2, 'Test String'), (3, 'LOWERCASE'), (4, 'abc123def');",
		},
		Assertions: []ScriptTestAssertion{
			{
				Query:    "select id, trim(content) from test_strings order by id;",
				Expected: []sql.Row{{1, "Hello World"}, {2, "Test String"}, {3, "LOWERCASE"}, {4, "abc123def"}},
			},
			{
				Query:    "select id, upper(content) from test_strings order by id;",
				Expected: []sql.Row{{1, "  HELLO WORLD  "}, {2, "TEST STRING"}, {3, "LOWERCASE"}, {4, "ABC123DEF"}},
			},
			{
				Query:    "select id, lower(content) from test_strings order by id;",
				Expected: []sql.Row{{1, "  hello world  "}, {2, "test string"}, {3, "lowercase"}, {4, "abc123def"}},
			},
			{
				Query:    "select id, reverse(content) from test_strings order by id;",
				Expected: []sql.Row{{1, "  dlroW olleH  "}, {2, "gnirtS tseT"}, {3, "ESACREWOL"}, {4, "fed321cba"}},
			},
			{
				Query:    "select id, substring(content, 1, 5) from test_strings order by id;",
				Expected: []sql.Row{{1, "  Hel"}, {2, "Test "}, {3, "LOWER"}, {4, "abc12"}},
			},
			{
				Query:    "select id, length(content) from test_strings order by id;",
				Expected: []sql.Row{{1, 15}, {2, 11}, {3, 9}, {4, 9}},
			},
			{
				Query:    "select id, left(content, 3) from test_strings order by id;",
				Expected: []sql.Row{{1, "  H"}, {2, "Tes"}, {3, "LOW"}, {4, "abc"}},
			},
			{
				Query:    "select id, right(content, 3) from test_strings order by id;",
				Expected: []sql.Row{{1, "d  "}, {2, "ing"}, {3, "ASE"}, {4, "def"}},
			},
			{
				Query:    "select id, ltrim(content) from test_strings order by id;",
				Expected: []sql.Row{{1, "Hello World  "}, {2, "Test String"}, {3, "LOWERCASE"}, {4, "abc123def"}},
			},
			{
				Query:    "select id, rtrim(content) from test_strings order by id;",
				Expected: []sql.Row{{1, "  Hello World"}, {2, "Test String"}, {3, "LOWERCASE"}, {4, "abc123def"}},
			},
			{
				Query:    "select id, replace(content, 'e', 'X') from test_strings order by id;",
				Expected: []sql.Row{{1, "  HXllo World  "}, {2, "TXst String"}, {3, "LOWERCASE"}, {4, "abc123dXf"}},
			},
			{
				Query:    "select id, repeat(substring(content, 1, 2), 2) from test_strings order by id;",
				Expected: []sql.Row{{1, "    "}, {2, "TeTe"}, {3, "LOLO"}, {4, "abab"}},
			},
			{
				Query:    "select id, lpad(content, 12, '*') from test_strings where id = 4;",
				Expected: []sql.Row{{4, "***abc123def"}},
			},
			{
				Query:    "select id, rpad(content, 12, '*') from test_strings where id = 4;",
				Expected: []sql.Row{{4, "abc123def***"}},
			},
			{
				Query:    "select id, locate('o', content) from test_strings order by id;",
				Expected: []sql.Row{{1, 7}, {2, 0}, {3, 2}, {4, 0}},
			},
			{
				Query:    "select id, position('o' in content) from test_strings order by id;",
				Expected: []sql.Row{{1, 7}, {2, 0}, {3, 2}, {4, 0}},
			},
			{
				Query:    "select id, substr(content, 2, 4) from test_strings order by id;",
				Expected: []sql.Row{{1, " Hel"}, {2, "est "}, {3, "OWER"}, {4, "bc12"}},
			},
			{
				Query:    "select id, mid(content, 3, 3) from test_strings order by id;",
				Expected: []sql.Row{{1, "Hel"}, {2, "st "}, {3, "WER"}, {4, "c12"}},
			},
			{
				Query:    "select id, char_length(content) from test_strings order by id;",
				Expected: []sql.Row{{1, 15}, {2, 11}, {3, 9}, {4, 9}},
			},
			{
				Query:    "select id, character_length(content) from test_strings order by id;",
				Expected: []sql.Row{{1, 15}, {2, 11}, {3, 9}, {4, 9}},
			},
			{
				Query:    "select id, octet_length(content) from test_strings order by id;",
				Expected: []sql.Row{{1, 15}, {2, 11}, {3, 9}, {4, 9}},
			},
			{
				Query:    "select id, lcase(content) from test_strings order by id;",
				Expected: []sql.Row{{1, "  hello world  "}, {2, "test string"}, {3, "lowercase"}, {4, "abc123def"}},
			},
			{
				Query:    "select id, ucase(content) from test_strings order by id;",
				Expected: []sql.Row{{1, "  HELLO WORLD  "}, {2, "TEST STRING"}, {3, "LOWERCASE"}, {4, "ABC123DEF"}},
			},
			{
				Query:    "select id, ascii(content) from test_strings order by id;",
				Expected: []sql.Row{{1, uint64(32)}, {2, uint64(84)}, {3, uint64(76)}, {4, uint64(97)}},
			},
			{
				Query:    "select id, hex(content) from test_strings where id = 4;",
				Expected: []sql.Row{{4, "616263313233646566"}},
			},
			{
				Query:    "select id, unhex(hex(content)) = content from test_strings where id = 4;",
				Expected: []sql.Row{{4, true}},
			},
			{
				Query:    "select id, substring_index(content, 'e', 1) from test_strings order by id;",
				Expected: []sql.Row{{1, "  H"}, {2, "T"}, {3, "LOWERCASE"}, {4, "abc123d"}},
			},
			{
				Query:    "select id, insert(content, 2, 3, 'XYZ') from test_strings where id = 4;",
				Expected: []sql.Row{{4, "aXYZ23def"}},
			},
			{
				Query:            "update test_strings set content = concat(trim(content), '!');",
				SkipResultsCheck: true,
			},
			{
				Query:    "select id, content from test_strings order by id;",
				Expected: []sql.Row{{1, "Hello World!"}, {2, "Test String!"}, {3, "LOWERCASE!"}, {4, "abc123def!"}},
			},
			{
				Query:    "SELECT CONCAT_WS(',', content, 'suffix') FROM test_strings WHERE id = 2;",
				Expected: []sql.Row{{"Test String!,suffix"}},
			},
			{
				Query:    "SELECT EXPORT_SET(5, content, 'off') FROM test_strings WHERE id = 2;",
				Expected: []sql.Row{{"Test String!,off,Test String!,off,off,off,off,off,off,off,off,off,off,off,off,off,off,off,off,off,off,off,off,off,off,off,off,off,off,off,off,off,off,off,off,off,off,off,off,off,off,off,off,off,off,off,off,off,off,off,off,off,off,off,off,off,off,off,off,off,off,off,off,off"}},
			},
			{
				Query:    "SELECT FIND_IN_SET('String', content) FROM test_strings WHERE id = 2;",
				Expected: []sql.Row{{int32(0)}},
			},
			{
				Query:    "SELECT MAKE_SET(3, content, 'second', 'third') FROM test_strings WHERE id = 2;",
				Expected: []sql.Row{{"Test String!,second"}},
			},
			{
				Query:    "SELECT SOUNDEX(content) FROM test_strings WHERE id = 2;",
				Expected: []sql.Row{{"T2323652"}},
			},
		},
	},
	{
		Name:    "substring function tests with wrappers",
		Dialect: "mysql",
		SetUpScript: []string{
			"create table tbl (t text);",
			"insert into tbl values ('abcdef');",
		},
		Assertions: []ScriptTestAssertion{
			{
				Query: "select left(t, 3) from tbl;",
				Expected: []sql.Row{
					{"abc"},
				},
			},
			{
				Query: "select right(t, 3) from tbl;",
				Expected: []sql.Row{
					{"def"},
				},
			},
			{
				Query: "select instr(t, 'bcd') from tbl;",
				Expected: []sql.Row{
					{2},
				},
			},
		},
	},
	{
		Name:    "INSTR with text columns and collations",
		Dialect: "mysql",
		SetUpScript: []string{
			`CREATE TABLE instr_text (
				id INT PRIMARY KEY,
				str LONGTEXT COLLATE utf8mb4_0900_ai_ci,
				sub_str LONGTEXT COLLATE utf8mb4_bin,
				cs_str LONGTEXT COLLATE utf8mb4_0900_as_cs)`,
			`INSERT INTO instr_text VALUES
				(1, 'foobar', 'BAR', 'foobar'),
				(2, 'foobar', 'xyz', 'foobar'),
				(3, 'ébar', 'bar', 'ébar'),
				(4, REPEAT('a', 20000), CONCAT(REPEAT('a', 19999), 'b'), REPEAT('a', 20000))`,
		},
		Assertions: []ScriptTestAssertion{
			{
				Query: `SELECT id, INSTR(str, sub_str), INSTR(cs_str, sub_str)
					FROM instr_text ORDER BY id`,
				Expected: []sql.Row{{1, 4, 0}, {2, 0, 0}, {3, 2, 2}, {4, 0, 0}},
			},
		},
	},

	// Set tests
	{
		Name:    "find_in_set tests",
		Dialect: "mysql",
		SetUpScript: []string{
			"create table set_tbl (i int primary key, s set('a','b','c'));",
			"insert into set_tbl values (0, '');",
			"insert into set_tbl values (1, 'a');",
			"insert into set_tbl values (2, 'b');",
			"insert into set_tbl values (3, 'c');",
			"insert into set_tbl values (4, 'a,b');",
			"insert into set_tbl values (6, 'b,c');",
			"insert into set_tbl values (7, 'a,c');",
			"insert into set_tbl values (8, 'a,b,c');",

			"create table collate_tbl (i int primary key, s varchar(10) collate utf8mb4_0900_ai_ci);",
			"insert into collate_tbl values (0, '');",
			"insert into collate_tbl values (1, 'a');",
			"insert into collate_tbl values (2, 'b');",
			"insert into collate_tbl values (3, 'c');",
			"insert into collate_tbl values (4, 'a,b');",
			"insert into collate_tbl values (6, 'b,c');",
			"insert into collate_tbl values (7, 'a,c');",
			"insert into collate_tbl values (8, 'a,b,c');",

			"create table text_tbl (i int primary key, s text);",
			"insert into text_tbl values (0, '');",
			"insert into text_tbl values (1, 'a');",
			"insert into text_tbl values (2, 'b');",
			"insert into text_tbl values (3, 'c');",
			"insert into text_tbl values (4, 'a,b');",
			"insert into text_tbl values (6, 'b,c');",
			"insert into text_tbl values (7, 'a,c');",
			"insert into text_tbl values (8, 'a,b,c');",

			"create table enum_tbl (i int primary key, s enum('a','b','c'));",
			"insert into enum_tbl values (0, 'a'), (1, 'b'), (2, 'c');",
			"select i, s, find_in_set('a', s) from enum_tbl;",
		},
		Assertions: []ScriptTestAssertion{
			{
				Query: "select i, find_in_set('a', s) from set_tbl;",
				Expected: []sql.Row{
					{0, 0},
					{1, 1},
					{2, 0},
					{3, 0},
					{4, 1},
					{6, 0},
					{7, 1},
					{8, 1},
				},
			},
			{
				Query: "select i, find_in_set('A', s) from collate_tbl;",
				Expected: []sql.Row{
					{0, 0},
					{1, 1},
					{2, 0},
					{3, 0},
					{4, 1},
					{6, 0},
					{7, 1},
					{8, 1},
				},
			},
			{
				Query: "select i, find_in_set('a', s) from text_tbl;",
				Expected: []sql.Row{
					{0, 0},
					{1, 1},
					{2, 0},
					{3, 0},
					{4, 1},
					{6, 0},
					{7, 1},
					{8, 1},
				},
			},
			{
				Query: "select i, find_in_set('a', s) from enum_tbl;",
				Expected: []sql.Row{
					{0, 1},
					{1, 0},
					{2, 0},
				},
			},
		},
	},
	{
		Name:    "pipes as concat mode",
		Dialect: "mysql",
		SetUpScript: []string{
			"create table names(first_name varchar(20), last_name varchar(20))",
			"insert into names values ('john', 'smith'), ('bob','burger')",
		},
		Assertions: []ScriptTestAssertion{
			{
				Query:    "select true || false",
				Expected: []sql.Row{{true}},
			},
			{
				Query:    "select '0' || '0'",
				Expected: []sql.Row{{false}},
			},
			{
				Query:    "select 'Hello' || ' ' || 'World'",
				Expected: []sql.Row{{false}},
			},
			{
				Query:    "select 1 || 0",
				Expected: []sql.Row{{true}},
			},
			{
				Query:    "select first_name || ' ' || last_name as full_name from names order by full_name",
				Expected: []sql.Row{{false}, {false}},
			},
			{
				Query:    "select 1 + 2 || 3 + 4",
				Expected: []sql.Row{{true}},
			},
			{
				Query:    "select true || 1 || 'abc'",
				Expected: []sql.Row{{true}},
			},
			{
				Query:    "select (1 || 2) || (3 || 4)",
				Expected: []sql.Row{{true}},
			},
			{
				Query:    "select (1 + 2) || (3 + 4)",
				Expected: []sql.Row{{true}},
			},
			{
				Query:    "select ((1 || 2) || 3) || 4",
				Expected: []sql.Row{{true}},
			},
			{
				Query:    "select ((1 + 2) || 3) + 4",
				Expected: []sql.Row{{5}},
			},
			{
				Query:    "SET SESSION sql_mode = CONCAT(@@SESSION.sql_mode, ',PIPES_AS_CONCAT');",
				Expected: []sql.Row{{types.NewOkResult(0)}},
			},
			{
				Query:    "select true || false",
				Expected: []sql.Row{{"10"}},
			},
			{
				Query:    "select '0' || '0'",
				Expected: []sql.Row{{"00"}},
			},
			{
				Query:    "select 'Hello' || ' ' || 'World'",
				Expected: []sql.Row{{"Hello World"}},
			},
			{
				Query:    "select 1 || 0",
				Expected: []sql.Row{{"10"}},
			},
			{
				Query:    "select first_name || ' ' || last_name as full_name from names order by full_name",
				Expected: []sql.Row{{"bob burger"}, {"john smith"}},
			},
			{
				Query:    "select 1 + 2 || 3 + 4",
				Expected: []sql.Row{{float64(28)}},
			},
			{
				Query:    "select true || 1 || 'abc'",
				Expected: []sql.Row{{"11abc"}},
			},
			{
				Query:    "select (1 || 2) || (3 || 4)",
				Expected: []sql.Row{{"1234"}},
			},
			{
				Query:    "select (1 + 2) || (3 + 4)",
				Expected: []sql.Row{{"37"}},
			},
			{
				Query:    "select ((1 || 2) || 3) || 4",
				Expected: []sql.Row{{"1234"}},
			},
			{
				Query:    "select ((1 + 2) || 3) + 4",
				Expected: []sql.Row{{float64(37)}},
			},
		},
	},
	{
		Name:    "UUIDs used in the wild.",
		Dialect: "mysql",
		SetUpScript: []string{
			"SET @uuid = '6ccd780c-baba-1026-9564-5b8c656024db'",
			"SET @binuuid = '0011223344556677'",
		},
		Assertions: []ScriptTestAssertion{
			{
				Query:    `SELECT IS_UUID(UUID())`,
				Expected: []sql.Row{{true}},
			},
			{
				Query:    `SELECT IS_UUID(@uuid)`,
				Expected: []sql.Row{{true}},
			},
			{
				Query:    `SELECT BIN_TO_UUID(UUID_TO_BIN(@uuid))`,
				Expected: []sql.Row{{"6ccd780c-baba-1026-9564-5b8c656024db"}},
			},
			{
				Query:    `SELECT BIN_TO_UUID(UUID_TO_BIN(@uuid, 1), 1)`,
				Expected: []sql.Row{{"6ccd780c-baba-1026-9564-5b8c656024db"}},
			},
			{
				// https://github.com/dolthub/dolt/issues/11457
				Query:    `SELECT BIN_TO_UUID(UUID_TO_BIN(@uuid), null)`,
				Expected: []sql.Row{{"6ccd780c-baba-1026-9564-5b8c656024db"}},
			},
			{
				Query:    `SELECT BIN_TO_UUID(UUID_TO_BIN(@uuid), 3000)`,
				Expected: []sql.Row{{"baba1026-780c-6ccd-9564-5b8c656024db"}},
			},
			{
				Query:    `SELECT BIN_TO_UUID(UUID_TO_BIN(@uuid), -10)`,
				Expected: []sql.Row{{"baba1026-780c-6ccd-9564-5b8c656024db"}},
			},
			{
				Query:    `SELECT UUID_TO_BIN(NULL)`,
				Expected: []sql.Row{{nil}},
			},
			{
				Query:    `SELECT HEX(UUID_TO_BIN(@uuid))`,
				Expected: []sql.Row{{"6CCD780CBABA102695645B8C656024DB"}},
			},
			{
				Query:       `SELECT UUID_TO_BIN(123)`,
				ExpectedErr: sql.ErrUuidUnableToParse,
			},
			{
				Query:       `SELECT BIN_TO_UUID(123)`,
				ExpectedErr: sql.ErrUuidUnableToParse,
			},
			{
				Query:    `SELECT BIN_TO_UUID(X'00112233445566778899aabbccddeeff')`,
				Expected: []sql.Row{{"00112233-4455-6677-8899-aabbccddeeff"}},
			},
			{
				Query:    `SELECT BIN_TO_UUID('0011223344556677')`,
				Expected: []sql.Row{{"30303131-3232-3333-3434-353536363737"}},
			},
			{
				Query:    `SELECT BIN_TO_UUID(@binuuid)`,
				Expected: []sql.Row{{"30303131-3232-3333-3434-353536363737"}},
			},
		},
	},
	{
		Name:    "LIKE expression with ESCAPE clause",
		Dialect: "mysql",
		SetUpScript: []string{
			"CREATE TABLE t(value VARCHAR(1), pattern VARCHAR(1));",
			"INSERT INTO t VALUES ('a', 'a');",
		},
		Assertions: []ScriptTestAssertion{
			{
				Query: "SELECT FIRST_VALUE(value LIKE pattern ESCAPE '') OVER () AS actual FROM t;",
				Expected: []sql.Row{
					{true},
				},
			},
		},
	},
	{
		// https://github.com/dolthub/dolt/issues/11910
		Name:    "LIKE default backslash escape and explicit ESCAPE clause",
		Dialect: "mysql",
		SetUpScript: []string{
			"CREATE TABLE t (id INT PRIMARY KEY, s VARCHAR(64) CHARACTER SET utf8mb4 COLLATE utf8mb4_bin);",
			"INSERT INTO t VALUES (1, '100%'), (2, '100_'), (3, '100\\\\'), (4, '100x'), (5, '100xx');",
		},
		Assertions: []ScriptTestAssertion{
			{
				Query:    "SELECT id FROM t WHERE s LIKE '100\\\\%' ORDER BY id;",
				Expected: []sql.Row{{1}},
			},
			{
				Query:    "SELECT id FROM t WHERE s LIKE '100#%' ESCAPE '#' ORDER BY id;",
				Expected: []sql.Row{{1}},
			},
			{
				Query:    "SELECT id FROM t WHERE s LIKE '100\\\\_' ORDER BY id;",
				Expected: []sql.Row{{2}},
			},
			{
				Query:    "SELECT id FROM t WHERE s LIKE '100#_' ESCAPE '#' ORDER BY id;",
				Expected: []sql.Row{{2}},
			},
			{
				Query:    "SELECT id FROM t WHERE s LIKE '100\\\\\\\\' ORDER BY id;",
				Expected: []sql.Row{{3}},
			},
			{
				Query:    "SELECT id FROM t WHERE s LIKE '100#\\\\' ESCAPE '#' ORDER BY id;",
				Expected: []sql.Row{{3}},
			},
		},
	},
	{
		// https://github.com/dolthub/dolt/issues/12606
		Name:    "FROM_BASE64 nullability, ENUM, SET, and utf16 columns",
		Dialect: "mysql",
		SetUpScript: []string{
			"CREATE TABLE t (id INT PRIMARY KEY, c VARCHAR(10) NOT NULL, e ENUM('YQ==', 'bad'), s SET('YQ==', 'x'));",
			"INSERT INTO t VALUES (1, 'YQ==', 'YQ==', 'YQ=='), (2, 'YQ', 'bad', 'YQ==,x');",
			"CREATE TABLE t_ctas AS SELECT FROM_BASE64(c) AS decoded FROM t;",
			"CREATE TABLE u (id INT PRIMARY KEY, c VARCHAR(10) CHARACTER SET utf16, e ENUM('中', 'YQ==') CHARACTER SET utf16);",
			"INSERT INTO u VALUES (1, '中YQ==', 'YQ=='), (2, ' YQ==', '中');",
		},
		Assertions: []ScriptTestAssertion{
			{
				Query:    "SELECT c FROM t WHERE FROM_BASE64(c) IS NULL;",
				Expected: []sql.Row{{"YQ"}},
			},
			{
				Query:    "SELECT is_nullable FROM information_schema.columns WHERE table_name = 't_ctas' AND column_name = 'decoded';",
				Expected: []sql.Row{{"YES"}},
			},
			{
				Query:    "SELECT id, FROM_BASE64(e), FROM_BASE64(s) FROM t ORDER BY id;",
				Expected: []sql.Row{{1, []byte("a"), []byte("a")}, {2, nil, nil}},
			},
			{
				Query:    "SELECT id, FROM_BASE64(c), FROM_BASE64(e) FROM u ORDER BY id;",
				Expected: []sql.Row{{1, nil, []byte("a")}, {2, []byte("a"), nil}},
			},
		},
	},
	{
		// https://github.com/dolthub/dolt/issues/12612
		Name:    "REVERSE and SUBSTRING return string types without numeric coercion",
		Dialect: "mysql",
		SetUpScript: []string{
			"CREATE TABLE r (id INT PRIMARY KEY, t TINYINT, i INT, b BIGINT, v VARCHAR(20), d DECIMAL(10, 2), l1 VARCHAR(20) CHARACTER SET latin1 COLLATE latin1_swedish_ci, bin VARBINARY(20));",
			"INSERT INTO r VALUES (1, 127, 2147483647, 9223372036854775807, '127', 12.30, 'abc', _binary 'abc'), (2, 105, 105, 105, '105', 0.05, '105', _binary '010'), (3, -5, -5, -5, '-5', -5.00, '-5', _binary 0x010203), (4, 100, 100, 100, '100', 100.00, '100', NULL);",
			"CREATE TABLE r_ctas AS SELECT id, REVERSE(t) AS rt, REVERSE(i) AS ri, REVERSE(d) AS rd, SUBSTRING(t, 2) AS st, SUBSTRING(t, 10) AS st10, SUBSTRING(i, 2, 2) AS si2 FROM r ORDER BY id;",
		},
		Assertions: []ScriptTestAssertion{
			{
				Query:    "SELECT REVERSE(t) AS rt, REVERSE(i) AS ri, REVERSE(b) AS rb, REVERSE(v) AS rv, REVERSE(d) AS rd FROM r ORDER BY id;",
				Expected: []sql.Row{{"721", "7463847412", "7085774586302733229", "721", "03.21"}, {"501", "501", "501", "501", "50.0"}, {"5-", "5-", "5-", "5-", "00.5-"}, {"001", "001", "001", "001", "00.001"}},
				ExpectedColumns: sql.Schema{
					{Name: "rt", Type: types.LongText},
					{Name: "ri", Type: types.LongText},
					{Name: "rb", Type: types.LongText},
					{Name: "rv", Type: types.LongText},
					{Name: "rd", Type: types.LongText},
				},
			},
			{
				Query:    "SELECT SUBSTRING(t, 2) AS st, SUBSTRING(i, 2) AS si, SUBSTRING(b, 2) AS sb, SUBSTRING(v, 2) AS sv, MID(i, 2) AS mi, SUBSTR(i, 2) AS ssi FROM r ORDER BY id;",
				Expected: []sql.Row{{"27", "147483647", "223372036854775807", "27", "147483647", "147483647"}, {"05", "05", "05", "05", "05", "05"}, {"5", "5", "5", "5", "5", "5"}, {"00", "00", "00", "00", "00", "00"}},
				ExpectedColumns: sql.Schema{
					{Name: "st", Type: types.LongText},
					{Name: "si", Type: types.LongText},
					{Name: "sb", Type: types.LongText},
					{Name: "sv", Type: types.LongText},
					{Name: "mi", Type: types.LongText},
					{Name: "ssi", Type: types.LongText},
				},
			},
			{
				Query:    "SELECT id, SUBSTRING(t, 10) AS st10, SUBSTRING(i, 10) AS si10 FROM r ORDER BY id;",
				Expected: []sql.Row{{1, "", "7"}, {2, "", ""}, {3, "", ""}, {4, "", ""}},
				ExpectedColumns: sql.Schema{
					{Name: "id", Type: types.Int32},
					{Name: "st10", Type: types.LongText},
					{Name: "si10", Type: types.LongText},
				},
			},
			{
				Query:    "SELECT REVERSE(127) AS r127, REVERSE(100) AS r100, REVERSE(2147483647) AS rmax, SUBSTRING(105, 2) AS s105, SUBSTRING(105, 10) AS s105_10, REVERSE(NULL) AS rn, SUBSTRING(NULL, 2) AS sn;",
				Expected: []sql.Row{{"721", "001", "7463847412", "05", "", nil, nil}},
				ExpectedColumns: sql.Schema{
					{Name: "r127", Type: types.LongText},
					{Name: "r100", Type: types.LongText},
					{Name: "rmax", Type: types.LongText},
					{Name: "s105", Type: types.LongText},
					{Name: "s105_10", Type: types.LongText},
					{Name: "rn", Type: types.LongText},
					{Name: "sn", Type: types.LongText},
				},
			},
			{
				Query:    "SELECT id, rt, ri, rd, st, st10, si2 FROM r_ctas ORDER BY id;",
				Expected: []sql.Row{{1, "721", "7463847412", "03.21", "27", "", "14"}, {2, "501", "501", "50.0", "05", "", "05"}, {3, "5-", "5-", "00.5-", "5", "", "5"}, {4, "001", "001", "00.001", "00", "", "00"}},
			},
			{
				Query:    "SELECT REVERSE(l1) AS rl1, SUBSTRING(l1, 2) AS sl1, REVERSE(bin) AS rbin, SUBSTRING(bin, 2) AS sbin FROM r WHERE id = 1;",
				Expected: []sql.Row{{"cba", "bc", "cba", "bc"}},
				ExpectedColumns: sql.Schema{
					{Name: "rl1", Type: types.CreateLongText(sql.Collation_latin1_swedish_ci)},
					{Name: "sl1", Type: types.CreateLongText(sql.Collation_latin1_swedish_ci)},
					{Name: "rbin", Type: types.LongBlob},
					{Name: "sbin", Type: types.LongBlob},
				},
			},
			{
				Query:    "SELECT HEX(REVERSE(bin)), HEX(SUBSTRING(bin, 2)), COLLATION(REVERSE(l1)), COLLATION(SUBSTRING(l1, 2)), COLLATION(REVERSE(bin)), COLLATION(SUBSTRING(bin, 2)) FROM r ORDER BY id;",
				Expected: []sql.Row{{"636261", "6263", "latin1_swedish_ci", "latin1_swedish_ci", "binary", "binary"}, {"303130", "3130", "latin1_swedish_ci", "latin1_swedish_ci", "binary", "binary"}, {"030201", "0203", "latin1_swedish_ci", "latin1_swedish_ci", "binary", "binary"}, {nil, nil, "latin1_swedish_ci", "latin1_swedish_ci", "binary", "binary"}},
			},
		},
	},
	{
		// https://github.com/dolthub/go-mysql-server/issues/3829
		Name:    "string functions with numeric, temporal, and NULL arguments resolve collation",
		Dialect: "mysql",
		SetUpScript: []string{
			"SET NAMES utf8mb4 COLLATE utf8mb4_0900_ai_ci",
			"CREATE TABLE numbers (n INT, d DECIMAL(10, 2), y YEAR, dt DATE, b BIT(4), s VARCHAR(10) CHARACTER SET latin1 COLLATE latin1_swedish_ci)",
			"INSERT INTO numbers VALUES (1, 2.50, 2024, '2024-01-01', b'1010', 'a')",
		},
		Assertions: []ScriptTestAssertion{
			{
				Query:    "SELECT CONCAT(1, 2), COLLATION(CONCAT(1, 2)), COERCIBILITY(CONCAT(1, 2))",
				Expected: []sql.Row{{"12", "utf8mb4_0900_ai_ci", uint64(4)}},
			},
			{
				Query:    "SELECT CONCAT(n, d), COLLATION(CONCAT(n, d)), COERCIBILITY(CONCAT(n, d)), CONCAT(y, 1), COLLATION(CONCAT(y, 1)), COERCIBILITY(CONCAT(y, 1)), CONCAT(y, y), COLLATION(CONCAT(y, y)), COERCIBILITY(CONCAT(y, y)), COLLATION(CONCAT(y, NULL)), COERCIBILITY(CONCAT(y, NULL)), COLLATION(CONCAT(dt, 1)), COERCIBILITY(CONCAT(dt, 1)) FROM numbers",
				Expected: []sql.Row{{"12.50", "utf8mb4_0900_ai_ci", uint64(4), "20241", "utf8mb4_0900_ai_ci", uint64(4), "20242024", "utf8mb4_0900_ai_ci", uint64(4), "utf8mb4_0900_ai_ci", uint64(4), "utf8mb4_0900_ai_ci", uint64(4)}},
			},
			{
				Query:    "SELECT COLLATION(CONCAT(1, NULL)), COERCIBILITY(CONCAT(1, NULL)), COLLATION(CONCAT(NULL, 1)), COERCIBILITY(CONCAT(NULL, 1)), COLLATION(CONCAT(NULL, NULL)), COERCIBILITY(CONCAT(NULL, NULL)), CHARSET(CONCAT(1, NULL)), CHARSET(CONCAT(NULL, NULL))",
				Expected: []sql.Row{{"utf8mb4_0900_ai_ci", uint64(4), "utf8mb4_0900_ai_ci", uint64(4), "binary", uint64(6), "utf8mb4", "binary"}},
			},
			{
				Query:    "SELECT CONCAT_WS(0, 1, 2), COLLATION(CONCAT_WS(0, 1, 2)), COERCIBILITY(CONCAT_WS(0, 1, 2)), COLLATION(CONCAT_WS(1, NULL, 2)), COERCIBILITY(CONCAT_WS(1, NULL, 2)), COLLATION(CONCAT_WS(NULL, NULL)), COERCIBILITY(CONCAT_WS(NULL, NULL))",
				Expected: []sql.Row{{"102", "utf8mb4_0900_ai_ci", uint64(4), "utf8mb4_0900_ai_ci", uint64(4), "binary", uint64(6)}},
			},
			{
				Query:    "SELECT ELT(1, 2, 3), COLLATION(ELT(1, 2, 3)), COERCIBILITY(ELT(1, 2, 3)), COLLATION(ELT(1, 2, NULL)), COERCIBILITY(ELT(1, 2, NULL)), COLLATION(ELT(1, NULL, NULL)), COERCIBILITY(ELT(1, NULL, NULL)), COLLATION(ELT(s, 1, 2)), COERCIBILITY(ELT(s, 1, 2)) FROM numbers",
				Expected: []sql.Row{{"2", "utf8mb4_0900_ai_ci", uint64(4), "utf8mb4_0900_ai_ci", uint64(4), "binary", uint64(6), "utf8mb4_0900_ai_ci", uint64(4)}},
			},
			{
				Query:    "SELECT COLLATION(LPAD(1, 3, 0)), COERCIBILITY(LPAD(1, 3, 0)), COLLATION(RPAD(1, 3, 0)), COERCIBILITY(RPAD(1, 3, 0)), COLLATION(REPLACE(1, 1, s)), COERCIBILITY(REPLACE(1, 1, s)), COLLATION(INSERT(1, 1, 1, s)), COERCIBILITY(INSERT(1, 1, 1, s)) FROM numbers",
				Expected: []sql.Row{{"utf8mb4_0900_ai_ci", uint64(4), "utf8mb4_0900_ai_ci", uint64(4), "utf8mb4_0900_ai_ci", uint64(4), "utf8mb4_0900_ai_ci", uint64(4)}},
			},
			{
				Query:    "SELECT COLLATION(REVERSE(123)), COERCIBILITY(REVERSE(123)), COLLATION(REPEAT(123, s)), COERCIBILITY(REPEAT(123, s)), COLLATION(LOWER(123)), COERCIBILITY(LOWER(123)), COLLATION(UPPER(123)), COERCIBILITY(UPPER(123)), COLLATION(LEFT(123, 2)), COERCIBILITY(LEFT(123, 2)), COLLATION(RIGHT(123, 2)), COERCIBILITY(RIGHT(123, 2)), COLLATION(SUBSTR(123, 1, 2)), COERCIBILITY(SUBSTR(123, 1, 2)), COLLATION(SUBSTRING_INDEX(123, '2', 1)), COERCIBILITY(SUBSTRING_INDEX(123, '2', 1)) FROM numbers",
				Expected: []sql.Row{{"utf8mb4_0900_ai_ci", uint64(4), "utf8mb4_0900_ai_ci", uint64(4), "utf8mb4_0900_ai_ci", uint64(4), "utf8mb4_0900_ai_ci", uint64(4), "utf8mb4_0900_ai_ci", uint64(4), "utf8mb4_0900_ai_ci", uint64(4), "utf8mb4_0900_ai_ci", uint64(4), "utf8mb4_0900_ai_ci", uint64(4)}},
			},
			{
				Query:    "SELECT COLLATION(TRIM(123)), COERCIBILITY(TRIM(123)), COLLATION(LTRIM(123)), COERCIBILITY(LTRIM(123)), COLLATION(RTRIM(123)), COERCIBILITY(RTRIM(123)), COLLATION(TRIM(s FROM 123)), COERCIBILITY(TRIM(s FROM 123)), COLLATION(TRIM(123 FROM s)), COERCIBILITY(TRIM(123 FROM s)), COLLATION(SOUNDEX(123)), COERCIBILITY(SOUNDEX(123)), COLLATION(SOUNDEX(s)), COERCIBILITY(SOUNDEX(s)) FROM numbers",
				Expected: []sql.Row{{"utf8mb4_0900_ai_ci", uint64(4), "utf8mb4_0900_ai_ci", uint64(4), "utf8mb4_0900_ai_ci", uint64(4), "utf8mb4_0900_ai_ci", uint64(4), "latin1_swedish_ci", uint64(2), "utf8mb4_0900_ai_ci", uint64(4), "latin1_swedish_ci", uint64(2)}},
			},
			{
				Query:    "SELECT COLLATION(MAKE_SET(1, 2, 3)), COERCIBILITY(MAKE_SET(1, 2, 3)), COLLATION(MAKE_SET(1, 2, NULL)), COERCIBILITY(MAKE_SET(1, 2, NULL)), COLLATION(MAKE_SET(1, NULL, NULL)), COERCIBILITY(MAKE_SET(1, NULL, NULL)), COLLATION(MAKE_SET(s, 2, 3)), COERCIBILITY(MAKE_SET(s, 2, 3)), COLLATION(EXPORT_SET(5, 1, 0)), COERCIBILITY(EXPORT_SET(5, 1, 0)), COLLATION(EXPORT_SET(5, 1, 0, 2)), COERCIBILITY(EXPORT_SET(5, 1, 0, 2)), COLLATION(EXPORT_SET(5, NULL, NULL)), COERCIBILITY(EXPORT_SET(5, NULL, NULL)) FROM numbers",
				Expected: []sql.Row{{"utf8mb4_0900_ai_ci", uint64(4), "utf8mb4_0900_ai_ci", uint64(4), "binary", uint64(6), "utf8mb4_0900_ai_ci", uint64(4), "utf8mb4_0900_ai_ci", uint64(4), "utf8mb4_0900_ai_ci", uint64(4), "binary", uint64(6)}},
			},
			{
				Query:    "SELECT COLLATION(CONCAT(1, _latin1'a')), COERCIBILITY(CONCAT(1, _latin1'a')), COLLATION(CONCAT(n, _latin1'a')), COERCIBILITY(CONCAT(n, _latin1'a')), COLLATION(CONCAT(b, 1)), COERCIBILITY(CONCAT(b, 1)) FROM numbers",
				Expected: []sql.Row{{"latin1_swedish_ci", uint64(4), "latin1_swedish_ci", uint64(4), "binary", uint64(2)}},
			},
			{
				Query:    "SELECT COLLATION(FIELD(1, 1, 2)), COERCIBILITY(FIELD(1, 1, 2)), COLLATION(FIELD(y, 2024)), COERCIBILITY(FIELD(y, 2024)), COLLATION(FIELD(y, '2024')), COERCIBILITY(FIELD(y, '2024')), COLLATION(FIELD(b, 'a')), COERCIBILITY(FIELD(b, 'a')), COLLATION(FIELD('a', 1)), COERCIBILITY(FIELD('a', 1)), COLLATION(FIELD(dt, dt)), COERCIBILITY(FIELD(dt, dt)), COLLATION(FIELD('a', 'a', 'b')), COERCIBILITY(FIELD('a', 'a', 'b')), COLLATION(FIELD('a', s)), COERCIBILITY(FIELD('a', s)), COLLATION(FIELD(s, 'a', 'b')), COERCIBILITY(FIELD(s, 'a', 'b')), COLLATION(FIELD('a' COLLATE utf8mb4_bin, 'a')), COERCIBILITY(FIELD('a' COLLATE utf8mb4_bin, 'a')), COLLATION(FIELD(NULL, NULL)), COERCIBILITY(FIELD(NULL, NULL)), COLLATION(FIELD(NULL, 'a')), COERCIBILITY(FIELD(NULL, 'a')), COLLATION(FIELD(1, NULL)), COERCIBILITY(FIELD(1, NULL)) FROM numbers",
				Expected: []sql.Row{{"binary", uint64(5), "binary", uint64(5), "binary", uint64(5), "binary", uint64(5), "binary", uint64(5), "binary", uint64(4), "binary", uint64(4), "binary", uint64(4), "binary", uint64(2), "binary", uint64(0), "binary", uint64(6), "binary", uint64(6), "binary", uint64(5)}},
			},
			{
				Query:    "SELECT COLLATION(LOCATE(1, 2)), COERCIBILITY(LOCATE(1, 2)), COLLATION(LOCATE(s, 'b')), COERCIBILITY(LOCATE(s, 'b')), COLLATION(LOCATE('a', s)), COERCIBILITY(LOCATE('a', s)), COLLATION(LOCATE(NULL, NULL)), COERCIBILITY(LOCATE(NULL, NULL)), COLLATION(INSTR(1, 2)), COERCIBILITY(INSTR(1, 2)), COLLATION(INSTR(s, 'a')), COERCIBILITY(INSTR(s, 'a')), COLLATION(INSTR(NULL, NULL)), COERCIBILITY(INSTR(NULL, NULL)) FROM numbers",
				Expected: []sql.Row{{"binary", uint64(4), "binary", uint64(4), "binary", uint64(2), "binary", uint64(6), "binary", uint64(4), "binary", uint64(2), "binary", uint64(6)}},
			},
			{
				Query:    "SET NAMES latin1",
				Expected: []sql.Row{{types.NewOkResult(0)}},
			},
			{
				Query:    "SELECT COLLATION(CONCAT(1, 2)), COERCIBILITY(CONCAT(1, 2))",
				Expected: []sql.Row{{"latin1_swedish_ci", uint64(4)}},
			},
		},
	},
}

var BrokenRegexScriptTests = []ScriptTest{
	{
		Name: "REGEXP operator",
		SetUpScript: []string{
			"CREATE TABLE IF NOT EXISTS `person` (`id` INTEGER AUTO_INCREMENT NOT NULL PRIMARY KEY, `name` VARCHAR(255) NOT NULL);",
			"INSERT INTO `person` (`name`) VALUES ('n1'), ('n2'), ('n3')",
		},
		Assertions: []ScriptTestAssertion{
			{
				Query:    "SELECT `t1`.`id`, `t1`.`name` FROM `person` AS `t1` WHERE (`t1`.`name` REGEXP 'N[1,3]') ORDER BY `t1`.`name`;",
				Expected: []sql.Row{{1, "n1"}, {3, "n3"}},
			},
		},
	},
}
