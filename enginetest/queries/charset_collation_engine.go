// Copyright 2022 Dolthub, Inc.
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
	"github.com/dolthub/vitess/go/mysql"

	"github.com/dolthub/go-mysql-server/sql"
	"github.com/dolthub/go-mysql-server/sql/types"
)

// CharsetCollationEngineTests are used to ensure that character sets and collations have the correct behavior over the
// engine. Return values should all have the `utf8mb4` encoding, as it's returning the internal encoding type.
var CharsetCollationEngineTests = []ScriptTest{
	{
		Name: "Uppercase and lowercase collations",
		Assertions: []ScriptTestAssertion{
			{
				Query:    "CREATE TABLE test1 (v1 VARCHAR(255) COLLATE utf16_unicode_ci, v2 VARCHAR(255) COLLATE UTF16_UNICODE_CI);",
				Expected: []sql.Row{{types.NewOkResult(0)}},
			},
			{
				Query:    "CREATE TABLE test2 (v1 VARCHAR(255) CHARACTER SET utf16, v2 VARCHAR(255) CHARACTER SET UTF16);",
				Expected: []sql.Row{{types.NewOkResult(0)}},
			},
		},
	},
	{
		Name: "Insert multiple character sets",
		SetUpScript: []string{
			"CREATE TABLE test (v1 VARCHAR(255) COLLATE utf16_unicode_ci);",
		},
		Assertions: []ScriptTestAssertion{
			{
				Query:    "INSERT INTO test VALUES ('hey');",
				Expected: []sql.Row{{types.NewOkResult(1)}},
			},
			{
				Query:    "INSERT INTO test VALUES (_utf16'\x00h\x00i');",
				Expected: []sql.Row{{types.NewOkResult(1)}},
			},
			{
				Query:    "INSERT INTO test VALUES (_utf8mb4'\x68\x65\x6c\x6c\x6f');",
				Expected: []sql.Row{{types.NewOkResult(1)}},
			},
			{
				Query:    "SELECT * FROM test ORDER BY 1;",
				Expected: []sql.Row{{"hello"}, {"hey"}, {"hi"}},
			},
		},
	},
	{
		Name: "Sorting differences",
		SetUpScript: []string{
			"CREATE TABLE test1 (v1 VARCHAR(255) COLLATE utf8mb4_0900_bin);",
			"CREATE TABLE test2 (v1 VARCHAR(255) COLLATE utf16_unicode_ci);",
		},
		Assertions: []ScriptTestAssertion{
			{
				Query:    "INSERT INTO test1 VALUES ('HEY2'), ('hey1');",
				Expected: []sql.Row{{types.NewOkResult(2)}},
			},
			{
				Query:    "INSERT INTO test2 VALUES ('HEY2'), ('hey1');",
				Expected: []sql.Row{{types.NewOkResult(2)}},
			},
			{
				Query:    "SELECT * FROM test1 ORDER BY 1;",
				Expected: []sql.Row{{"HEY2"}, {"hey1"}},
			},
			{
				Query:    "SELECT * FROM test2 ORDER BY 1;",
				Expected: []sql.Row{{"hey1"}, {"HEY2"}},
			},
		},
	},
	{
		Name: "Character set introducer with invalid collate",
		Assertions: []ScriptTestAssertion{
			{
				Query:       "SELECT _utf16'\x00a' COLLATE utf8mb4_0900_bin;",
				ExpectedErr: sql.ErrCollationInvalidForCharSet,
			},
			{
				Query:       "SELECT _utf16'\x00a' COLLATE binary;",
				ExpectedErr: sql.ErrCollationInvalidForCharSet,
			},
		},
	},
	{
		Name: "Properly block using not-yet-implemented character sets/collations",
		Assertions: []ScriptTestAssertion{
			{
				Query:       "CREATE TABLE test1 (pk BIGINT PRIMARY KEY, v1 VARCHAR(255) CHARACTER SET utf16le);",
				ExpectedErr: sql.ErrCharSetNotYetImplementedTemp,
			},
			{
				Query:       "CREATE TABLE test2 (pk BIGINT PRIMARY KEY, v1 VARCHAR(255) COLLATE utf16le_general_ci);",
				ExpectedErr: sql.ErrCharSetNotYetImplementedTemp,
			},
			{
				Query:    "CREATE TABLE test3 (pk BIGINT PRIMARY KEY, v1 VARCHAR(255) CHARACTER SET utf8mb4);",
				Expected: []sql.Row{{types.NewOkResult(0)}},
			},
			{
				Query:       "ALTER TABLE test3 MODIFY COLUMN v1 VARCHAR(255) COLLATE utf8mb4_sr_latn_0900_as_cs;",
				ExpectedErr: sql.ErrCollationNotYetImplementedTemp,
			},
			{
				// https://github.com/dolthub/dolt/issues/12680
				Query:       "SELECT CONVERT('abc' USING ujis);",
				ExpectedErr: sql.ErrCharSetNotYetImplementedTemp,
			},
			{
				Query:       "SELECT CONVERT('abc' USING sjis);",
				ExpectedErr: sql.ErrCharSetNotYetImplementedTemp,
			},
			{
				// https://github.com/dolthub/dolt/issues/12677
				Query:       "SELECT INET6_ATON(CONVERT('1::1' USING ucs2));",
				ExpectedErr: sql.ErrCharSetNotYetImplementedTemp,
			},
			{
				Query:       "SELECT CHAR(65 USING ujis);",
				ExpectedErr: sql.ErrCharSetNotYetImplementedTemp,
			},
			{
				Query:       "SELECT CHAR(65 USING ucs2) IS NULL;",
				ExpectedErr: sql.ErrCharSetNotYetImplementedTemp,
			},
			{
				Query:       "SELECT CHAR(NULL USING ujis);",
				ExpectedErr: sql.ErrCharSetNotYetImplementedTemp,
			},
			{
				// A NULL value needs no conversion.
				Query:    "SELECT CONVERT(NULL USING ujis);",
				Expected: []sql.Row{{nil}},
			},
			{
				// Implemented character sets still convert.
				Query:    "SELECT CONVERT('abc' USING latin1), CHAR(65 USING latin1);",
				Expected: []sql.Row{{"abc", "A"}},
			},
		},
	},
	{
		Name: "Order by behaves differently according to case-sensitivity",
		SetUpScript: []string{
			"CREATE TABLE test1 (pk BIGINT PRIMARY KEY, v1 VARCHAR(255) COLLATE utf16_unicode_ci, INDEX(v1));",
			"CREATE TABLE test2 (pk BIGINT PRIMARY KEY, v1 VARCHAR(255) COLLATE utf8mb4_0900_bin, INDEX(v1));",
			"INSERT INTO test1 VALUES (1, 'abc'), (2, 'ABC'), (3, 'aBc'), (4, 'AbC');",
			"INSERT INTO test2 VALUES (1, 'abc'), (2, 'ABC'), (3, 'aBc'), (4, 'AbC');",
		},
		Assertions: []ScriptTestAssertion{
			{
				Query: "SELECT v1, pk FROM test1 ORDER BY pk;",
				Expected: []sql.Row{
					{"abc", int64(1)}, {"ABC", int64(2)}, {"aBc", int64(3)}, {"AbC", int64(4)},
				},
			},
			{
				Query: "SELECT v1, pk FROM test1 ORDER BY v1, pk;",
				Expected: []sql.Row{
					{"abc", int64(1)}, {"ABC", int64(2)}, {"aBc", int64(3)}, {"AbC", int64(4)},
				},
			},
			{
				Query: "SELECT v1, pk FROM test2 ORDER BY pk;",
				Expected: []sql.Row{
					{"abc", int64(1)}, {"ABC", int64(2)}, {"aBc", int64(3)}, {"AbC", int64(4)},
				},
			},
			{
				Query: "SELECT v1, pk FROM test2 ORDER BY v1, pk;",
				Expected: []sql.Row{
					{"ABC", int64(2)}, {"AbC", int64(4)}, {"aBc", int64(3)}, {"abc", int64(1)},
				},
			},
		},
	},
	{
		Name: "Proper index access",
		SetUpScript: []string{
			"CREATE TABLE test1 (pk BIGINT PRIMARY KEY, v1 VARCHAR(255) COLLATE utf16_unicode_ci, INDEX(v1));",
			"CREATE TABLE test2 (pk BIGINT PRIMARY KEY, v1 VARCHAR(255) COLLATE utf8mb4_0900_bin, INDEX(v1));",
			"INSERT INTO test1 VALUES (1, 'abc'), (2, 'ABC'), (3, 'aBc'), (4, 'AbC');",
			"INSERT INTO test2 VALUES (1, 'abc'), (2, 'ABC'), (3, 'aBc'), (4, 'AbC');",
		},
		Assertions: []ScriptTestAssertion{
			{
				Query:    "SELECT v1, pk FROM test1 WHERE v1 > 'AbC' ORDER BY v1, pk;",
				Expected: []sql.Row(nil),
			},
			{
				Query: "SELECT v1, pk FROM test1 WHERE v1 >= 'AbC' ORDER BY v1, pk;",
				Expected: []sql.Row{
					{"abc", int64(1)}, {"ABC", int64(2)}, {"aBc", int64(3)}, {"AbC", int64(4)},
				},
			},
			{
				Query: "SELECT v1, pk FROM test1 WHERE v1 <= 'aBc' ORDER BY v1, pk;",
				Expected: []sql.Row{
					{"abc", int64(1)}, {"ABC", int64(2)}, {"aBc", int64(3)}, {"AbC", int64(4)},
				},
			},
			{
				Query: "SELECT v1, pk FROM test1 WHERE v1 = 'ABC' ORDER BY v1, pk;",
				Expected: []sql.Row{
					{"abc", int64(1)}, {"ABC", int64(2)}, {"aBc", int64(3)}, {"AbC", int64(4)},
				},
			},
			{
				Query: "SELECT v1, pk FROM test1 WHERE v1 BETWEEN 'ABC' AND 'AbC' ORDER BY v1, pk;",
				Expected: []sql.Row{
					{"abc", int64(1)}, {"ABC", int64(2)}, {"aBc", int64(3)}, {"AbC", int64(4)},
				},
			},
			{
				Query: "SELECT v1, pk FROM test1 WHERE v1 IN ('abc') ORDER BY v1, pk;",
				Expected: []sql.Row{
					{"abc", int64(1)}, {"ABC", int64(2)}, {"aBc", int64(3)}, {"AbC", int64(4)},
				},
			},
			{
				Query: "SELECT v1, pk FROM test2 WHERE v1 > 'AbC' ORDER BY v1, pk;",
				Expected: []sql.Row{
					{"aBc", int64(3)}, {"abc", int64(1)},
				},
			},
			{
				Query: "SELECT v1, pk FROM test2 WHERE v1 >= 'AbC' ORDER BY v1, pk;",
				Expected: []sql.Row{
					{"AbC", int64(4)}, {"aBc", int64(3)}, {"abc", int64(1)},
				},
			},
			{
				Query: "SELECT v1, pk FROM test2 WHERE v1 <= 'aBc' ORDER BY v1, pk;",
				Expected: []sql.Row{
					{"ABC", int64(2)}, {"AbC", int64(4)}, {"aBc", int64(3)},
				},
			},
			{
				Query: "SELECT v1, pk FROM test2 WHERE v1 = 'ABC' ORDER BY v1, pk;",
				Expected: []sql.Row{
					{"ABC", int64(2)},
				},
			},
			{
				Query: "SELECT v1, pk FROM test2 WHERE v1 BETWEEN 'ABC' AND 'AbC' ORDER BY v1, pk;",
				Expected: []sql.Row{
					{"ABC", int64(2)}, {"AbC", int64(4)},
				},
			},
			{
				Query: "SELECT v1, pk FROM test2 WHERE v1 IN ('abc') ORDER BY v1, pk;",
				Expected: []sql.Row{
					{"abc", int64(1)},
				},
			},
		},
	},
	{
		Name: "Table collation is respected",
		SetUpScript: []string{
			"CREATE TABLE test1 (pk BIGINT PRIMARY KEY, v1 VARCHAR(255)) COLLATE utf16_unicode_ci;",
			"CREATE TABLE test2 (pk BIGINT PRIMARY KEY, v1 VARCHAR(255)) COLLATE utf8mb4_unicode_ci;",
			"CREATE TABLE test3 LIKE test2;",
			"INSERT INTO test1 VALUES (1, 'abc'), (2, 'ABC'), (3, 'aBc'), (4, 'AbC');",
			"INSERT INTO test2 VALUES (1, 'abc'), (2, 'ABC'), (3, 'aBc'), (4, 'AbC');",
			"INSERT INTO test3 VALUES (1, 'abc'), (2, 'ABC'), (3, 'aBc'), (4, 'AbC');",
			"CREATE TABLE test4 AS SELECT * FROM test2;",
		},
		Assertions: []ScriptTestAssertion{
			{
				Query: "SELECT v1, pk FROM test1 WHERE v1 <= 'aBc' ORDER BY v1, pk;",
				Expected: []sql.Row{
					{"abc", int64(1)}, {"ABC", int64(2)}, {"aBc", int64(3)}, {"AbC", int64(4)},
				},
			},
			{
				Query: "SELECT v1, pk FROM test2 WHERE v1 <= 'aBc' ORDER BY v1, pk;",
				Expected: []sql.Row{
					{"abc", int64(1)}, {"ABC", int64(2)}, {"aBc", int64(3)}, {"AbC", int64(4)},
				},
			},
			{
				Query: "ALTER TABLE test2 MODIFY COLUMN v1 VARCHAR(100);",
				Expected: []sql.Row{
					{types.NewOkResult(0)},
				},
			},
			{
				Query: "SELECT v1, pk FROM test2 WHERE v1 <= 'aBc' ORDER BY v1, pk;",
				Expected: []sql.Row{
					{"abc", int64(1)}, {"ABC", int64(2)}, {"aBc", int64(3)}, {"AbC", int64(4)},
				},
			},
			{
				Query: "SELECT v1, pk FROM test3 WHERE v1 <= 'aBc' ORDER BY v1, pk;",
				Expected: []sql.Row{
					{"abc", int64(1)}, {"ABC", int64(2)}, {"aBc", int64(3)}, {"AbC", int64(4)},
				},
			},
			{
				Query: "SELECT v1, pk FROM test4 WHERE v1 <= 'aBc' ORDER BY v1, pk;",
				Expected: []sql.Row{
					{"abc", int64(1)}, {"ABC", int64(2)}, {"aBc", int64(3)}, {"AbC", int64(4)},
				},
			},
			{
				Query: "SHOW CREATE TABLE test1;",
				Expected: []sql.Row{
					{"test1", "CREATE TABLE `test1` (\n  `pk` bigint NOT NULL,\n  `v1` varchar(255),\n  PRIMARY KEY (`pk`)\n) ENGINE=InnoDB DEFAULT CHARSET=utf16 COLLATE=utf16_unicode_ci"},
				},
			},
			{
				Query: "SHOW CREATE TABLE test2;",
				Expected: []sql.Row{
					{"test2", "CREATE TABLE `test2` (\n  `pk` bigint NOT NULL,\n  `v1` varchar(100),\n  PRIMARY KEY (`pk`)\n) ENGINE=InnoDB DEFAULT CHARSET=utf8mb4 COLLATE=utf8mb4_unicode_ci"},
				},
			},
			{
				Query: "SHOW CREATE TABLE test3;",
				Expected: []sql.Row{
					{"test3", "CREATE TABLE `test3` (\n  `pk` bigint NOT NULL,\n  `v1` varchar(255),\n  PRIMARY KEY (`pk`)\n) ENGINE=InnoDB DEFAULT CHARSET=utf8mb4 COLLATE=utf8mb4_unicode_ci"},
				},
			},
			{
				Query: "SHOW CREATE TABLE test4;",
				Expected: []sql.Row{
					{"test4", "CREATE TABLE `test4` (\n  `pk` bigint NOT NULL,\n  `v1` varchar(255) COLLATE utf8mb4_unicode_ci\n) ENGINE=InnoDB DEFAULT CHARSET=utf8mb4 COLLATE=utf8mb4_0900_bin"},
				},
			},
			{
				Query: "ALTER TABLE test3 ADD COLUMN v2 VARCHAR(255);",
				Expected: []sql.Row{
					{types.NewOkResult(0)},
				},
			},
			{
				Query: "SHOW CREATE TABLE test3;",
				Expected: []sql.Row{
					{"test3", "CREATE TABLE `test3` (\n  `pk` bigint NOT NULL,\n  `v1` varchar(255),\n  `v2` varchar(255),\n  PRIMARY KEY (`pk`)\n) ENGINE=InnoDB DEFAULT CHARSET=utf8mb4 COLLATE=utf8mb4_unicode_ci"},
				},
			},
			{
				Query: "ALTER TABLE test2 CHANGE COLUMN v1 v1 VARCHAR(220);",
				Expected: []sql.Row{
					{types.NewOkResult(0)},
				},
			},
			{
				Query: "SHOW CREATE TABLE test2;",
				Expected: []sql.Row{
					{"test2", "CREATE TABLE `test2` (\n  `pk` bigint NOT NULL,\n  `v1` varchar(220),\n  PRIMARY KEY (`pk`)\n) ENGINE=InnoDB DEFAULT CHARSET=utf8mb4 COLLATE=utf8mb4_unicode_ci"},
				},
			},
			{
				Query:          "ALTER TABLE test2 CHARACTER SET latin1 COLLATE utf8mb4_bin;",
				ExpectedErrStr: "latin1 is not a valid character set for utf8mb4_bin",
			},
			{
				Query: "ALTER TABLE test2 COLLATE utf8mb4_bin;",
				Expected: []sql.Row{
					{types.NewOkResult(0)},
				},
			},
			{
				Query: "ALTER TABLE test2 ADD COLUMN v2 VARCHAR(255);",
				Expected: []sql.Row{
					{types.NewOkResult(0)},
				},
			},
			{
				Query: "REPLACE INTO test2 VALUES (1, 'abc', 'abc'), (2, 'ABC', 'ABC'), (3, 'aBc', 'aBc'), (4, 'AbC', 'AbC');",
				Expected: []sql.Row{
					{types.NewOkResult(8)},
				},
			},
			{
				Query: "SELECT v1, pk FROM test2 WHERE v1 <= 'aBc' ORDER BY v1, pk;",
				Expected: []sql.Row{
					{"abc", int64(1)}, {"ABC", int64(2)}, {"aBc", int64(3)}, {"AbC", int64(4)},
				},
			},
			{
				Query: "SELECT v2, pk FROM test2 WHERE v2 <= 'aBc' ORDER BY v2, pk;",
				Expected: []sql.Row{
					{"ABC", int64(2)}, {"AbC", int64(4)}, {"aBc", int64(3)},
				},
			},
			{
				Query: "SHOW CREATE TABLE test2;",
				Expected: []sql.Row{
					{"test2", "CREATE TABLE `test2` (\n  `pk` bigint NOT NULL,\n  `v1` varchar(220) COLLATE utf8mb4_unicode_ci,\n  `v2` varchar(255),\n  PRIMARY KEY (`pk`)\n) ENGINE=InnoDB DEFAULT CHARSET=utf8mb4 COLLATE=utf8mb4_bin"},
				},
			},
		},
	},
	{
		// https://github.com/dolthub/dolt/issues/12344
		Name: "SHOW FULL COLUMNS reports column collations",
		// PostgreSQL does not support SHOW FULL COLUMNS/FIELDS or MySQL character set declarations.
		Dialect: "mysql",
		SetUpScript: []string{
			`CREATE TABLE collation_metadata (
				id INT PRIMARY KEY,
				c CHAR(10) COLLATE utf8mb4_unicode_ci,
				v VARCHAR(10) COLLATE utf8mb4_unicode_ci,
				tt TINYTEXT COLLATE utf8mb4_unicode_ci,
				t TEXT COLLATE utf8mb4_unicode_ci,
				mt MEDIUMTEXT COLLATE utf8mb4_unicode_ci,
				lt LONGTEXT COLLATE utf8mb4_unicode_ci,
				e ENUM('a','b') COLLATE utf8mb4_unicode_ci,
				s SET('a','b') COLLATE utf8mb4_unicode_ci,
				eb ENUM('a','b') CHARACTER SET binary,
				sb SET('a','b') CHARACTER SET binary,
				inherited VARCHAR(10),
				latin VARCHAR(10) CHARACTER SET latin1 COLLATE latin1_swedish_ci,
				bin VARCHAR(10) COLLATE utf8mb4_bin,
				fixed BINARY(10), bytes VARBINARY(10),
				tb TINYBLOB, b BLOB, mb MEDIUMBLOB, lb LONGBLOB, j JSON
			) DEFAULT CHARSET=utf8mb4 COLLATE=utf8mb4_general_ci`,
			"CREATE VIEW collation_view AS SELECT e FROM collation_metadata",
		},
		Assertions: []ScriptTestAssertion{
			{
				Query: "SHOW FULL COLUMNS FROM collation_metadata",
				Expected: []sql.Row{
					{"id", "int", nil, "NO", "PRI", nil, "", "", ""},
					{"c", "char(10) COLLATE utf8mb4_unicode_ci", "utf8mb4_unicode_ci", "YES", "", nil, "", "", ""},
					{"v", "varchar(10) COLLATE utf8mb4_unicode_ci", "utf8mb4_unicode_ci", "YES", "", nil, "", "", ""},
					{"tt", "tinytext COLLATE utf8mb4_unicode_ci", "utf8mb4_unicode_ci", "YES", "", nil, "", "", ""},
					{"t", "text COLLATE utf8mb4_unicode_ci", "utf8mb4_unicode_ci", "YES", "", nil, "", "", ""},
					{"mt", "mediumtext COLLATE utf8mb4_unicode_ci", "utf8mb4_unicode_ci", "YES", "", nil, "", "", ""},
					{"lt", "longtext COLLATE utf8mb4_unicode_ci", "utf8mb4_unicode_ci", "YES", "", nil, "", "", ""},
					{"e", "enum('a','b') COLLATE utf8mb4_unicode_ci", "utf8mb4_unicode_ci", "YES", "", nil, "", "", ""},
					{"s", "set('a','b') COLLATE utf8mb4_unicode_ci", "utf8mb4_unicode_ci", "YES", "", nil, "", "", ""},
					{"eb", "enum('a','b') CHARACTER SET binary COLLATE binary", nil, "YES", "", nil, "", "", ""},
					{"sb", "set('a','b') CHARACTER SET binary COLLATE binary", nil, "YES", "", nil, "", "", ""},
					{"inherited", "varchar(10) COLLATE utf8mb4_general_ci", "utf8mb4_general_ci", "YES", "", nil, "", "", ""},
					{"latin", "varchar(10) CHARACTER SET latin1 COLLATE latin1_swedish_ci", "latin1_swedish_ci", "YES", "", nil, "", "", ""},
					{"bin", "varchar(10) COLLATE utf8mb4_bin", "utf8mb4_bin", "YES", "", nil, "", "", ""},
					{"fixed", "binary(10)", nil, "YES", "", nil, "", "", ""},
					{"bytes", "varbinary(10)", nil, "YES", "", nil, "", "", ""},
					{"tb", "tinyblob", nil, "YES", "", nil, "", "", ""},
					{"b", "blob", nil, "YES", "", nil, "", "", ""},
					{"mb", "mediumblob", nil, "YES", "", nil, "", "", ""},
					{"lb", "longblob", nil, "YES", "", nil, "", "", ""},
					{"j", "json", nil, "YES", "", nil, "", "", ""},
				},
			},
			{
				Query:    "SHOW FULL FIELDS FROM collation_view LIKE 'e'",
				Expected: []sql.Row{{"e", "enum('a','b') COLLATE utf8mb4_unicode_ci", "utf8mb4_unicode_ci", "YES", "", nil, "", "", ""}},
			},
			{
				Query:    "SHOW FULL COLUMNS FROM collation_metadata WHERE Collation = 'latin1_swedish_ci'",
				Expected: []sql.Row{{"latin", "varchar(10) CHARACTER SET latin1 COLLATE latin1_swedish_ci", "latin1_swedish_ci", "YES", "", nil, "", "", ""}},
			},
		},
	},
	{
		Name: "SET NAMES does not interfere with column charset",
		SetUpScript: []string{
			"SET NAMES utf8mb3;",
			"CREATE TABLE test(pk BIGINT PRIMARY KEY, v1 VARCHAR(100) COLLATE utf8mb4_0900_bin);",
			"INSERT INTO test VALUES (1, 'a'), (2, 'b');",
		},
		Assertions: []ScriptTestAssertion{
			{
				Query:    "SELECT * FROM test ORDER BY v1 COLLATE utf8mb4_bin ASC;",
				Expected: []sql.Row{{int64(1), "a"}, {int64(2), "b"}},
			},
			{
				Query:       "SELECT * FROM test ORDER BY v1 COLLATE utf8mb3_bin ASC;",
				ExpectedErr: sql.ErrCollationInvalidForCharSet,
			},
			{
				Query:    "SELECT 'a' COLLATE utf8mb3_bin;",
				Expected: []sql.Row{{"a"}},
			},
			{
				Query:       "SELECT 'a' COLLATE utf8mb4_bin;",
				ExpectedErr: sql.ErrCollationInvalidForCharSet,
			},
		},
	},
	{
		Name: "SET validates character set and collation variables",
		Assertions: []ScriptTestAssertion{
			{
				Query:       "SET character_set_client = 'am_i_wrong';",
				ExpectedErr: sql.ErrCharSetUnknown,
			},
			{
				Query:       "SET character_set_connection = 'to_believe';",
				ExpectedErr: sql.ErrCharSetUnknown,
			},
			{
				Query:       "SET character_set_results = 'in_crusty_cheese';",
				ExpectedErr: sql.ErrCharSetUnknown,
			},
			{
				Query:       "SET collation_connection = 'is_it_wrong';",
				ExpectedErr: sql.ErrCollationUnknown,
			},
			{
				Query:       "SET collation_database = 'to_believe';",
				ExpectedErr: sql.ErrCollationUnknown,
			},
			{
				Query:       "SET collation_server = 'in_deez';",
				ExpectedErr: sql.ErrCollationUnknown,
			},
			{
				Query:       "SET NAMES things;",
				ExpectedErr: sql.ErrCharSetUnknown,
			},
		},
	},
	{
		Name: "setting charset/collation sets the other",
		Assertions: []ScriptTestAssertion{
			{
				Query: "select @@session.character_set_connection, @@session.collation_connection;",
				Expected: []sql.Row{
					{"utf8mb4", "utf8mb4_0900_bin"},
				},
			},
			{
				Query:    "set @@session.character_set_connection = 'latin1';",
				Expected: []sql.Row{{types.NewOkResult(0)}},
			},
			{
				Query: "select @@session.character_set_connection, @@session.collation_connection;",
				Expected: []sql.Row{
					{"latin1", "latin1_swedish_ci"},
				},
			},
			{
				Query:    "set @@session.collation_connection = 'utf8mb4_0900_bin';",
				Expected: []sql.Row{{types.NewOkResult(0)}},
			},
			{
				Query: "select @@session.character_set_connection, @@session.collation_connection;",
				Expected: []sql.Row{
					{"utf8mb4", "utf8mb4_0900_bin"},
				},
			},

			{
				Query: "select @@global.character_set_connection, @@global.collation_connection;",
				Expected: []sql.Row{
					{"utf8mb4", "utf8mb4_0900_bin"},
				},
			},
			{
				Query:    "set @@global.character_set_connection = 'latin1';",
				Expected: []sql.Row{{types.NewOkResult(0)}},
			},
			{
				Query: "select @@global.character_set_connection, @@global.collation_connection;",
				Expected: []sql.Row{
					{"latin1", "latin1_swedish_ci"},
				},
			},
			{
				Query:    "set @@global.collation_connection = 'utf8mb4_0900_bin';",
				Expected: []sql.Row{{types.NewOkResult(0)}},
			},
			{
				Query: "select @@global.character_set_connection, @@global.collation_connection;",
				Expected: []sql.Row{
					{"utf8mb4", "utf8mb4_0900_bin"},
				},
			},

			{
				Query: "select @@session.character_set_server, @@session.collation_server;",
				Expected: []sql.Row{
					{"utf8mb4", "utf8mb4_0900_bin"},
				},
			},
			{
				Query:    "set @@session.character_set_server = 'latin1';",
				Expected: []sql.Row{{types.NewOkResult(0)}},
			},
			{
				Query: "select @@session.character_set_server, @@session.collation_server;",
				Expected: []sql.Row{
					{"latin1", "latin1_swedish_ci"},
				},
			},
			{
				Query:    "set @@session.collation_server = 'utf8mb4_0900_bin';",
				Expected: []sql.Row{{types.NewOkResult(0)}},
			},
			{
				Query: "select @@session.character_set_server, @@session.collation_server;",
				Expected: []sql.Row{
					{"utf8mb4", "utf8mb4_0900_bin"},
				},
			},

			{
				Query: "select @@global.character_set_server, @@global.collation_server;",
				Expected: []sql.Row{
					{"utf8mb4", "utf8mb4_0900_bin"},
				},
			},
			{
				Query:    "set @@global.character_set_server = 'latin1';",
				Expected: []sql.Row{{types.NewOkResult(0)}},
			},
			{
				Query: "select @@global.character_set_server, @@global.collation_server;",
				Expected: []sql.Row{
					{"latin1", "latin1_swedish_ci"},
				},
			},
			{
				Query:    "set @@global.collation_server = 'utf8mb4_0900_bin';",
				Expected: []sql.Row{{types.NewOkResult(0)}},
			},
			{
				Query: "select @@global.character_set_server, @@global.collation_server;",
				Expected: []sql.Row{
					{"utf8mb4", "utf8mb4_0900_bin"},
				},
			},
		},
	},
	{
		Name: "ENUM collation handling",
		SetUpScript: []string{
			"CREATE TABLE test1 (pk BIGINT PRIMARY KEY, v1 ENUM('abc','def','ghi') COLLATE utf16_unicode_ci);",
			"CREATE TABLE test2 (pk BIGINT PRIMARY KEY, v1 ENUM('abc','def','ghi') COLLATE utf8mb4_0900_bin);",
		},
		Assertions: []ScriptTestAssertion{
			{
				Query: "INSERT INTO test1 VALUES (1, 'ABC');",
				Expected: []sql.Row{
					{types.NewOkResult(1)},
				},
			},
			{
				Query:       "INSERT INTO test2 VALUES (1, 'ABC');",
				ExpectedErr: types.ErrDataTruncatedForColumnAtRow,
			},
			{
				Query: "INSERT INTO test1 VALUES (2, _utf16'\x00d\x00e\x00f' COLLATE utf16_unicode_ci);",
				Expected: []sql.Row{
					{types.NewOkResult(1)},
				},
			},
			{
				Query: "INSERT INTO test2 VALUES (2, _utf16'\x00d\x00e\x00f' COLLATE utf16_unicode_ci);",
				Expected: []sql.Row{
					{types.NewOkResult(1)},
				},
			},
			{
				Query: "SELECT * FROM test1 ORDER BY pk;",
				Expected: []sql.Row{
					{int64(1), "abc"}, {int64(2), "def"},
				},
			},
			{
				Query: "SELECT * FROM test2 ORDER BY pk;",
				Expected: []sql.Row{
					{int64(2), "def"},
				},
			},
			{
				Query:       "create table t (e enum('abc', 'ABC') collate utf8mb4_0900_ai_ci))",
				ExpectedErr: sql.ErrSyntaxError,
			},
		},
	},
	{
		Name: "SET collation handling",
		SetUpScript: []string{
			"CREATE TABLE test1 (pk BIGINT PRIMARY KEY, v1 SET('a','b','c') COLLATE utf16_unicode_ci);",
			"CREATE TABLE test2 (pk BIGINT PRIMARY KEY, v1 SET('a','b','c') COLLATE utf8mb4_0900_bin);",
		},
		Assertions: []ScriptTestAssertion{
			{
				Query: "INSERT INTO test1 VALUES (1, 'A');",
				Expected: []sql.Row{
					{types.NewOkResult(1)},
				},
			},
			{
				Query:       "INSERT INTO test2 VALUES (1, 'A');",
				ExpectedErr: types.ErrDataTruncatedForColumnAtRow,
			},
			{
				Query: "INSERT INTO test1 VALUES (2, _utf16'\x00b\x00,\x00c' COLLATE utf16_unicode_ci);",
				Expected: []sql.Row{
					{types.NewOkResult(1)},
				},
			},
			{
				Query: "INSERT INTO test2 VALUES (2, _utf16'\x00b\x00,\x00c' COLLATE utf16_unicode_ci);",
				Expected: []sql.Row{
					{types.NewOkResult(1)},
				},
			},
			{
				Query: "SELECT * FROM test1 ORDER BY pk;",
				Expected: []sql.Row{
					{int64(1), "a"}, {int64(2), "b,c"},
				},
			},
			{
				Query: "SELECT * FROM test2 ORDER BY pk;",
				Expected: []sql.Row{
					{int64(2), "b,c"},
				},
			},
		},
	},
	{
		Name: "LIKE respects table collations",
		SetUpScript: []string{
			"SET NAMES utf8mb4;",
			"CREATE TABLE test(v1 VARCHAR(100) COLLATE utf8mb4_0900_bin, v2 VARCHAR(100) COLLATE utf8mb4_0900_ai_ci);",
			"INSERT INTO test VALUES ('abc', 'abc'), ('ABC', 'ABC');",
		},
		Assertions: []ScriptTestAssertion{
			{
				Query: "SELECT COUNT(*) FROM test WHERE v1 LIKE 'ABC';",
				Expected: []sql.Row{
					{int64(1)},
				},
			},
			{
				Query: "SELECT COUNT(*) FROM test WHERE v2 LIKE 'ABC';",
				Expected: []sql.Row{
					{int64(2)},
				},
			},
			{
				Query: "SELECT COUNT(*) FROM test WHERE v1 LIKE 'A%';",
				Expected: []sql.Row{
					{int64(1)},
				},
			},
			{
				Query: "SELECT COUNT(*) FROM test WHERE v2 LIKE 'A%';",
				Expected: []sql.Row{
					{int64(2)},
				},
			},
			{
				Query: "SELECT COUNT(*) FROM test WHERE v1 LIKE '%C';",
				Expected: []sql.Row{
					{int64(1)},
				},
			},
			{
				Query: "SELECT COUNT(*) FROM test WHERE v2 LIKE '%C';",
				Expected: []sql.Row{
					{int64(2)},
				},
			},
			{
				Query:    "SET collation_connection = 'utf8mb4_0900_bin';",
				Expected: []sql.Row{{types.NewOkResult(0)}},
			},
			{
				Query: "SELECT COUNT(*) FROM test WHERE v1 LIKE 'ABC';",
				Expected: []sql.Row{
					{int64(1)},
				},
			},
			{
				Query: "SELECT COUNT(*) FROM test WHERE v2 LIKE 'ABC';",
				Expected: []sql.Row{
					{int64(2)},
				},
			},
			{
				Query: "SELECT COUNT(*) FROM test WHERE v1 LIKE 'ABC' COLLATE utf8mb4_0900_ai_ci;",
				Expected: []sql.Row{
					{int64(2)},
				},
			},
		},
	},
	{
		Name: "LIKE respects connection collation",
		SetUpScript: []string{
			"SET NAMES utf8mb4;",
		},
		Assertions: []ScriptTestAssertion{
			{
				Query: "SELECT 'abc' LIKE 'ABC';",
				Expected: []sql.Row{
					{true},
				},
			},
			{
				Query: "SELECT 'abc' COLLATE utf8mb4_0900_bin LIKE 'ABC';",
				Expected: []sql.Row{
					{false},
				},
			},
			{
				Query: "SELECT 'abc' LIKE 'ABC' COLLATE utf8mb4_0900_bin;",
				Expected: []sql.Row{
					{false},
				},
			},
			{
				Query: "SELECT 'abc' COLLATE utf8mb4_0900_ai_ci LIKE 'ABC';",
				Expected: []sql.Row{
					{true},
				},
			},
			{
				Query: "SELECT 'abc' LIKE 'ABC' COLLATE utf8mb4_0900_ai_ci;",
				Expected: []sql.Row{
					{true},
				},
			},
			{
				Query:    "SET collation_connection = 'utf8mb4_0900_bin';",
				Expected: []sql.Row{{types.NewOkResult(0)}},
			},
			{
				Query: "SELECT 'abc' LIKE 'ABC';",
				Expected: []sql.Row{
					{false},
				},
			},
			{
				Query: "SELECT 'abc' COLLATE utf8mb4_0900_ai_ci LIKE 'ABC';",
				Expected: []sql.Row{
					{true},
				},
			},
			{
				Query: "SELECT 'abc' LIKE 'ABC' COLLATE utf8mb4_0900_ai_ci;",
				Expected: []sql.Row{
					{true},
				},
			},
			{
				Query: "SELECT 'abc' COLLATE utf8mb4_0900_bin LIKE 'ABC';",
				Expected: []sql.Row{
					{false},
				},
			},
			{
				Query: "SELECT 'abc' LIKE 'ABC' COLLATE utf8mb4_0900_bin;",
				Expected: []sql.Row{
					{false},
				},
			},
			{
				Query: "SELECT _utf8mb4'abc' LIKE 'ABC';",
				Expected: []sql.Row{
					{false},
				},
			},
			{
				Query: "SELECT 'abc' LIKE _utf8mb4'ABC';",
				Expected: []sql.Row{
					{false},
				},
			},
		},
	},
	{
		Name: "STRCMP() function",
		Assertions: []ScriptTestAssertion{
			{
				// collation with the lowest coercibility is used
				Query: "SELECT STRCMP(_utf8mb4'A' COLLATE utf8mb4_0900_ai_ci, 'a')",
				Expected: []sql.Row{
					{int(0)},
				},
			},
			{
				// same coercibility, both unicode
				Query:       "SELECT STRCMP(_utf8mb4'A' COLLATE utf8mb4_0900_ai_ci, _utf8mb4'a' COLLATE utf8mb4_0900_as_cs)",
				ExpectedErr: sql.ErrCollationIllegalMix,
			},
			{
				// same coercibility, both not unicode
				Query:       "SELECT STRCMP(_latin1'A' COLLATE latin1_general_ci, _latin1'a' COLLATE latin1_german1_ci)",
				ExpectedErr: sql.ErrCollationIllegalMix,
			},
			{
				// same coercibility, one unicode and one not unicode
				Query:       "SELECT STRCMP(_utf8mb4'A' COLLATE utf8mb4_0900_ai_ci, _latin1'b' COLLATE latin1_general_cs)",
				ExpectedErr: sql.ErrCollationIllegalMix,
			},
		},
	},
	{
		Name: "LENGTH() function",
		Assertions: []ScriptTestAssertion{
			{
				Query: "SELECT LENGTH(_utf16'\x00a\x00b\x00c' COLLATE utf16_unicode_ci);",
				Expected: []sql.Row{
					{int32(6)},
				},
			},
			{
				Query: "SELECT LENGTH(_utf8mb4'abc' COLLATE utf8mb4_0900_bin);",
				Expected: []sql.Row{
					{int32(3)},
				},
			},
			{
				Query: "SELECT LENGTH(_utf8mb4'\x00a\x00b\x00c' COLLATE utf8mb4_0900_bin);",
				Expected: []sql.Row{
					{int32(6)},
				},
			},
		},
	},
	{
		Name: "CHAR_LENGTH() function",
		Assertions: []ScriptTestAssertion{
			{
				Query: "SELECT CHAR_LENGTH(_utf16'\x00a\x00b\x00c' COLLATE utf16_unicode_ci);",
				Expected: []sql.Row{
					{int32(3)},
				},
			},
			{
				Query: "SELECT CHAR_LENGTH(_utf8mb4'abc' COLLATE utf8mb4_0900_bin);",
				Expected: []sql.Row{
					{int32(3)},
				},
			},
			{
				Query: "SELECT CHAR_LENGTH(_utf8mb4'\x00a\x00b\x00c' COLLATE utf8mb4_0900_bin);",
				Expected: []sql.Row{
					{int32(6)},
				},
			},
			{
				// See https://github.com/dolthub/dolt/issues/11088
				Query: "SELECT CHAR_LENGTH(_utf8mb4'\xef\xbf\xbd' COLLATE utf8mb4_0900_bin);",
				Expected: []sql.Row{
					{int32(1)},
				},
			},
		},
	},
	{
		// See https://github.com/dolthub/go-mysql-server/issues/3837
		Name: "CONVERT() USING with malformed multi-byte strings",
		Assertions: []ScriptTestAssertion{
			{
				Query:                           "SELECT CONVERT(0x61FF62 USING utf8mb4);",
				Expected:                        []sql.Row{{nil}},
				ExpectedWarning:                 mysql.ERInvalidCharacterString,
				ExpectedWarningsCount:           1,
				ExpectedWarningMessageSubstring: "invalid string for character set",
			},
			{
				Query:                           "SELECT CHAR_LENGTH(CONVERT(0x61FF62 USING utf8mb4));",
				Expected:                        []sql.Row{{nil}},
				ExpectedWarning:                 mysql.ERInvalidCharacterString,
				ExpectedWarningsCount:           1,
				ExpectedWarningMessageSubstring: "invalid string for character set",
			},
			{
				Query:                           "SELECT HEX(LPAD(CONVERT(0x61FF62 USING utf8mb4), 5, 'x'));",
				Expected:                        []sql.Row{{nil}},
				ExpectedWarning:                 mysql.ERInvalidCharacterString,
				ExpectedWarningsCount:           1,
				ExpectedWarningMessageSubstring: "invalid string for character set",
			},
			{
				// Valid multi-byte sequences are still converted and padded.
				Query:    "SELECT HEX(CONVERT(0x61C3A962 USING utf8mb4));",
				Expected: []sql.Row{{"61C3A962"}},
			},
			{
				// A binary target accepts any byte sequence.
				Query:    "SELECT HEX(CONVERT(0x61FF62 USING binary));",
				Expected: []sql.Row{{"61FF62"}},
			},
			{
				Query:    "SELECT HEX(LPAD(CONVERT(0x61C3A962 USING utf8mb4), 5, 'x'));",
				Expected: []sql.Row{{"787861C3A962"}},
			},
		},
	},
	{
		Name: "UPPER() function",
		Assertions: []ScriptTestAssertion{
			{
				Query: "SELECT UPPER(_utf16'\x00a\x00B\x00c' COLLATE utf16_unicode_ci);",
				Expected: []sql.Row{
					{"ABC"},
				},
			},
			{
				Query: "SELECT UPPER(_utf8mb4'aBc' COLLATE utf8mb4_0900_bin);",
				Expected: []sql.Row{
					{"ABC"},
				},
			},
			{
				Query: "SELECT UPPER(_utf8mb4'\x00a\x00B\x00c' COLLATE utf8mb4_0900_bin);",
				Expected: []sql.Row{
					{"\x00A\x00B\x00C"},
				},
			},
		},
	},
	{
		Name: "LOWER() function",
		Assertions: []ScriptTestAssertion{
			{
				Query: "SELECT LOWER(_utf16'\x00A\x00b\x00C' COLLATE utf16_unicode_ci);",
				Expected: []sql.Row{
					{"abc"},
				},
			},
			{
				Query: "SELECT LOWER(_utf8mb4'AbC' COLLATE utf8mb4_0900_bin);",
				Expected: []sql.Row{
					{"abc"},
				},
			},
			{
				Query: "SELECT LOWER(_utf8mb4'\x00A\x00b\x00C' COLLATE utf8mb4_0900_bin);",
				Expected: []sql.Row{
					{"\x00a\x00b\x00c"},
				},
			},
		},
	},
	{
		Name: "RPAD() function",
		Assertions: []ScriptTestAssertion{
			{
				Query: "SELECT RPAD(_utf16'\x00a\x00b\x00c' COLLATE utf16_unicode_ci, 6, 'z');",
				Expected: []sql.Row{
					{"abczzz"},
				},
			},
			{
				Query: "SELECT RPAD(_utf16'\x00a\x00b\x00c' COLLATE utf16_unicode_ci, 6, _utf8mb4'z' COLLATE utf8mb4_0900_bin);",
				Expected: []sql.Row{
					{"abczzz"},
				},
			},
			{
				Query: "SELECT RPAD(_utf16'\x00a\x00b\x00c' COLLATE utf16_unicode_ci, 6, _utf16'\x00z' COLLATE utf16_unicode_ci);",
				Expected: []sql.Row{
					{"abczzz"},
				},
			},
			{
				Query: "SELECT RPAD(_utf8mb4'abc' COLLATE utf8mb4_0900_bin, 6, _utf8mb4'z' COLLATE utf8mb4_0900_bin);",
				Expected: []sql.Row{
					{"abczzz"},
				},
			},
			{
				Query: "SELECT RPAD(_utf8mb4'abc' COLLATE utf8mb4_0900_bin, 6, _utf16'\x00z' COLLATE utf16_unicode_ci);",
				Expected: []sql.Row{
					{"abczzz"},
				},
			},
			{
				Query: "SELECT RPAD(_utf8mb4'\x00a\x00b\x00c' COLLATE utf8mb4_0900_bin, 6, _utf16'\x00z' COLLATE utf16_unicode_ci);",
				Expected: []sql.Row{
					{"\x00a\x00b\x00c"},
				},
			},
			{
				Query: "SELECT RPAD(_utf8mb4'\x00a\x00b\x00c' COLLATE utf8mb4_0900_bin, 9, _utf16'\x00z' COLLATE utf16_unicode_ci);",
				Expected: []sql.Row{
					{"\x00a\x00b\x00czzz"},
				},
			},
		},
	},
	{
		Name: "LPAD() function",
		Assertions: []ScriptTestAssertion{
			{
				Query: "SELECT LPAD(_utf16'\x00a\x00b\x00c' COLLATE utf16_unicode_ci, 6, 'z');",
				Expected: []sql.Row{
					{"zzzabc"},
				},
			},
			{
				Query: "SELECT LPAD(_utf16'\x00a\x00b\x00c' COLLATE utf16_unicode_ci, 6, _utf8mb4'z' COLLATE utf8mb4_0900_bin);",
				Expected: []sql.Row{
					{"zzzabc"},
				},
			},
			{
				Query: "SELECT LPAD(_utf16'\x00a\x00b\x00c' COLLATE utf16_unicode_ci, 6, _utf16'\x00z' COLLATE utf16_unicode_ci);",
				Expected: []sql.Row{
					{"zzzabc"},
				},
			},
			{
				Query: "SELECT LPAD(_utf8mb4'abc' COLLATE utf8mb4_0900_bin, 6, _utf8mb4'z' COLLATE utf8mb4_0900_bin);",
				Expected: []sql.Row{
					{"zzzabc"},
				},
			},
			{
				Query: "SELECT LPAD(_utf8mb4'abc' COLLATE utf8mb4_0900_bin, 6, _utf16'\x00z' COLLATE utf16_unicode_ci);",
				Expected: []sql.Row{
					{"zzzabc"},
				},
			},
			{
				Query: "SELECT LPAD(_utf8mb4'\x00a\x00b\x00c' COLLATE utf8mb4_0900_bin, 6, _utf16'\x00z' COLLATE utf16_unicode_ci);",
				Expected: []sql.Row{
					{"\x00a\x00b\x00c"},
				},
			},
			{
				Query: "SELECT LPAD(_utf8mb4'\x00a\x00b\x00c' COLLATE utf8mb4_0900_bin, 9, _utf16'\x00z' COLLATE utf16_unicode_ci);",
				Expected: []sql.Row{
					{"zzz\x00a\x00b\x00c"},
				},
			},
		},
	},
	{
		Name: "HEX() function",
		Assertions: []ScriptTestAssertion{
			{
				Query: "SELECT HEX(_utf16'\x00a\x00b\x00c' COLLATE utf16_unicode_ci);",
				Expected: []sql.Row{
					{"006100620063"},
				},
			},
			{
				Query: "SELECT HEX(_utf8mb4'abc' COLLATE utf8mb4_0900_bin);",
				Expected: []sql.Row{
					{"616263"},
				},
			},
			{
				Query: "SELECT HEX(_utf8mb4'\x00a\x00b\x00c' COLLATE utf8mb4_0900_bin);",
				Expected: []sql.Row{
					{"006100620063"},
				},
			},
		},
	},
	{
		Name: "UNHEX() function",
		Assertions: []ScriptTestAssertion{
			{
				Query: "SELECT UNHEX(_utf16'\x006\x001\x006\x002\x006\x003' COLLATE utf16_unicode_ci);",
				Expected: []sql.Row{
					{[]byte("abc")},
				},
			},
			{
				Query: "SELECT UNHEX(_utf8mb4'616263' COLLATE utf8mb4_0900_bin);",
				Expected: []sql.Row{
					{[]byte("abc")},
				},
			},
		},
	},
	{
		Name: "SUBSTRING() function",
		Assertions: []ScriptTestAssertion{
			{
				Query: "SELECT SUBSTRING(_utf16'\x00a\x00b\x00c\x00d' COLLATE utf16_unicode_ci, 2, 2);",
				Expected: []sql.Row{
					{"bc"},
				},
			},
			{
				Query: "SELECT SUBSTRING(_utf8mb4'abcd' COLLATE utf8mb4_0900_bin, 2, 2);",
				Expected: []sql.Row{
					{"bc"},
				},
			},
			{
				Query: "SELECT SUBSTRING(_utf8mb4'\x00a\x00b\x00c\x00d' COLLATE utf8mb4_0900_bin, 2, 2);",
				Expected: []sql.Row{
					{"a\x00"},
				},
			},
		},
	},
	{
		Name: "TO_BASE64() function",
		Assertions: []ScriptTestAssertion{
			{
				Query: "SELECT TO_BASE64(_utf16'\x00a\x00b\x00c' COLLATE utf16_unicode_ci);",
				Expected: []sql.Row{
					{"AGEAYgBj"},
				},
			},
			{
				Query: "SELECT TO_BASE64(_utf8mb4'abc' COLLATE utf8mb4_0900_bin);",
				Expected: []sql.Row{
					{"YWJj"},
				},
			},
			{
				Query: "SELECT TO_BASE64(_utf8mb4'\x00a\x00b\x00c' COLLATE utf8mb4_0900_bin);",
				Expected: []sql.Row{
					{"AGEAYgBj"},
				},
			},
		},
	},
	{
		Name: "FROM_BASE64() function",
		Assertions: []ScriptTestAssertion{
			{
				Query: "SELECT FROM_BASE64(_utf16'\x00Y\x00W\x00J\x00j' COLLATE utf16_unicode_ci);",
				Expected: []sql.Row{
					{[]byte("abc")},
				},
			},
			{
				Query: "SELECT FROM_BASE64(_utf8mb4'YWJj' COLLATE utf8mb4_0900_bin);",
				Expected: []sql.Row{
					{[]byte("abc")},
				},
			},
		},
	},
	{
		Name: "TRIM() function",
		Assertions: []ScriptTestAssertion{
			{
				Query: "SELECT TRIM(_utf16'\x00 \x00a\x00b\x00c\x00 ' COLLATE utf16_unicode_ci);",
				Expected: []sql.Row{
					{"abc"},
				},
			},
			{
				Query: "SELECT TRIM(_utf8mb4' abc ' COLLATE utf8mb4_0900_bin);",
				Expected: []sql.Row{
					{"abc"},
				},
			},
			{
				Query: "SELECT TRIM(_utf8mb4'\x00 \x00a\x00b\x00c\x00 ' COLLATE utf8mb4_0900_bin);",
				Expected: []sql.Row{
					{"\x00 \x00a\x00b\x00c\x00"},
				},
			},
		},
	},
	{
		Name: "RTRIM() function",
		Assertions: []ScriptTestAssertion{
			{
				Query: "SELECT RTRIM(_utf16'\x00 \x00a\x00b\x00c\x00 ' COLLATE utf16_unicode_ci);",
				Expected: []sql.Row{
					{" abc"},
				},
			},
			{
				Query: "SELECT RTRIM(_utf8mb4' abc ' COLLATE utf8mb4_0900_bin);",
				Expected: []sql.Row{
					{" abc"},
				},
			},
			{
				Query: "SELECT RTRIM(_utf8mb4'\x00 \x00a\x00b\x00c\x00 ' COLLATE utf8mb4_0900_bin);",
				Expected: []sql.Row{
					{"\x00 \x00a\x00b\x00c\x00"},
				},
			},
		},
	},
	{
		Name: "LTRIM() function",
		Assertions: []ScriptTestAssertion{
			{
				Query: "SELECT LTRIM(_utf16'\x00 \x00a\x00b\x00c\x00 ' COLLATE utf16_unicode_ci);",
				Expected: []sql.Row{
					{"abc "},
				},
			},
			{
				Query: "SELECT LTRIM(_utf8mb4' abc ' COLLATE utf8mb4_0900_bin);",
				Expected: []sql.Row{
					{"abc "},
				},
			},
			{
				Query: "SELECT LTRIM(_utf8mb4'\x00 \x00a\x00b\x00c\x00 ' COLLATE utf8mb4_0900_bin);",
				Expected: []sql.Row{
					{"\x00 \x00a\x00b\x00c\x00 "},
				},
			},
		},
	},
	{
		Name: "BINARY() function",
		Assertions: []ScriptTestAssertion{
			{
				Query: "SELECT BINARY(_utf16'\x00a\x00b\x00c' COLLATE utf16_unicode_ci);",
				Expected: []sql.Row{
					{[]byte("\x00a\x00b\x00c")},
				},
			},
			{
				Query: "SELECT BINARY(_utf8mb4'abc' COLLATE utf8mb4_0900_bin);",
				Expected: []sql.Row{
					{[]byte("abc")},
				},
			},
			{
				Query: "SELECT BINARY(_utf8mb4'\x00a\x00b\x00c' COLLATE utf8mb4_0900_bin);",
				Expected: []sql.Row{
					{[]byte("\x00a\x00b\x00c")},
				},
			},
		},
	},
	{
		Name: "CAST(... AS BINARY) function",
		Assertions: []ScriptTestAssertion{
			{
				Query: "SELECT CAST(_utf16'\x00a\x00b\x00c' COLLATE utf16_unicode_ci AS BINARY);",
				Expected: []sql.Row{
					{[]byte("\x00a\x00b\x00c")},
				},
			},
			{
				Query: "SELECT CAST(_utf8mb4'abc' COLLATE utf8mb4_0900_bin AS BINARY);",
				Expected: []sql.Row{
					{[]byte("abc")},
				},
			},
			{
				Query: "SELECT CAST(_utf8mb4'\x00a\x00b\x00c' COLLATE utf8mb4_0900_bin AS BINARY);",
				Expected: []sql.Row{
					{[]byte("\x00a\x00b\x00c")},
				},
			},
		},
	},
	{
		// https://github.com/dolthub/dolt/issues/12624
		Name: "CAST(... AS CHAR(n)) and CAST(... AS BINARY(n)) truncate columns",
		// PostgreSQL rejects CHAR(0) and LENGTH() counts characters rather than bytes.
		Dialect: "mysql",
		SetUpScript: []string{
			"CREATE TABLE t (id INT PRIMARY KEY, s LONGTEXT, b LONGBLOB, v VARCHAR(10));",
			"INSERT INTO t VALUES (1, 'ñbcde', 'abcde', 'ñbcde');",
		},
		Assertions: []ScriptTestAssertion{
			{
				Query:    "SELECT CAST(s AS CHAR(2)), CAST(b AS BINARY(2)), CAST(v AS CHAR(2)), CAST(s AS CHAR(0)) FROM t;",
				Expected: []sql.Row{{"ñb", []byte("ab"), "ñb", ""}},
			},
			{
				Query:    "SELECT LENGTH(CAST(s AS CHAR(2))), LENGTH(CAST(v AS CHAR(2))) FROM t;",
				Expected: []sql.Row{{3, 3}},
			},
		},
	},
	{
		Name: "Issue #5482",
		Assertions: []ScriptTestAssertion{
			{
				Query: `SELECT T.TABLE_NAME AS label, 'connection.table' as type, T.TABLE_SCHEMA AS 'schema',
T.TABLE_SCHEMA AS 'database', T.TABLE_CATALOG AS 'catalog',
0 AS isView FROM INFORMATION_SCHEMA.TABLES AS T WHERE T.TABLE_CATALOG = 'def' AND
                                                      UPPER(T.TABLE_TYPE) = 'BASE TABLE' ORDER BY T.TABLE_NAME;`,
				Expected: []sql.Row(nil),
			},
		},
	},
	{
		// See https://github.com/dolthub/dolt/issues/11182
		Name: "LIKE with a space terminated prefix matches rows with a multibyte character after the prefix",
		SetUpScript: []string{
			"CREATE TABLE m (id INT PRIMARY KEY, txt LONGTEXT);",
			"INSERT INTO m VALUES (1, '## 中 body'), (2, 'plain'), (3, '## ascii body'), (4, '##nospaces'), (5, '## 中');",
		},
		Assertions: []ScriptTestAssertion{
			{
				Query:    "SELECT id FROM m WHERE txt LIKE '## %' ORDER BY id;",
				Expected: []sql.Row{{1}, {3}, {5}},
			},
			{
				Query:    "SELECT COUNT(*) FROM m WHERE txt LIKE '## %';",
				Expected: []sql.Row{{3}},
			},
			{
				Query:    "SELECT SUM(txt LIKE '## %') FROM m;",
				Expected: []sql.Row{{float64(3)}},
			},
			{
				Query:    "SELECT id FROM m WHERE txt LIKE '##%' ORDER BY id;",
				Expected: []sql.Row{{1}, {3}, {4}, {5}},
			},
		},
	},
	{
		// See https://github.com/dolthub/go-mysql-server/issues/3943
		Name: "LIKE patterns of only % wildcards",
		SetUpScript: []string{
			"CREATE TABLE percent_wildcard (id INT PRIMARY KEY, s VARCHAR(20));",
			"INSERT INTO percent_wildcard VALUES (1, 'abc'), (2, ''), (3, NULL);",
		},
		Assertions: []ScriptTestAssertion{
			{
				Query:    "SELECT id FROM percent_wildcard WHERE s LIKE '%' ORDER BY id;",
				Expected: []sql.Row{{1}, {2}},
			},
			{
				Query:    "SELECT id FROM percent_wildcard WHERE s LIKE '%%%' ORDER BY id;",
				Expected: []sql.Row{{1}, {2}},
			},
			{
				Query:    "SELECT id FROM percent_wildcard WHERE NOT (s LIKE '%') ORDER BY id;",
				Expected: []sql.Row{},
			},
			{
				Query:    "SELECT id FROM percent_wildcard WHERE (s LIKE '%') IS NULL ORDER BY id;",
				Expected: []sql.Row{{3}},
			},
			{
				Query:    "SELECT id, s LIKE '%', s IS NOT NULL FROM percent_wildcard ORDER BY id;",
				Expected: []sql.Row{{1, true, true}, {2, true, true}, {3, nil, false}},
			},
		},
	},
	{
		// See https://github.com/dolthub/dolt/issues/11182
		Name: "LIKE with a constant prefix keeps rows that sort after the prefix across collations, NOT LIKE, and joins",
		SetUpScript: []string{
			"CREATE TABLE z (id INT PRIMARY KEY, txt VARCHAR(100) COLLATE utf8mb4_0900_ai_ci);",
			"INSERT INTO z VALUES (1, '## z'), (2, '## y'), (3, '## za'), (4, '## x');",
			"CREATE TABLE n (id INT PRIMARY KEY, txt VARCHAR(100));",
			"INSERT INTO n VALUES (1, '## 中'), (2, 'plain'), (3, '## a');",
			"CREATE TABLE e (id INT PRIMARY KEY, txt LONGTEXT);",
			"INSERT INTO e VALUES (1, '## 😀 x'), (2, '## ascii');",
			"CREATE TABLE a (id INT PRIMARY KEY, txt VARCHAR(50));",
			"CREATE TABLE b (id INT PRIMARY KEY);",
			"INSERT INTO a VALUES (1, '## 中 x'), (2, '## y');",
			"INSERT INTO b VALUES (1), (2);",
		},
		Assertions: []ScriptTestAssertion{
			{
				Query: "SELECT id FROM z WHERE txt LIKE '## %' ORDER BY id;",
				// Under an accent insensitive collation, plain ASCII letters that sort
				// after the optimization upper bound must still match the prefix.
				Expected: []sql.Row{{1}, {2}, {3}, {4}},
			},
			{
				Query:    "SELECT SUM(txt LIKE '## %') FROM z;",
				Expected: []sql.Row{{float64(4)}},
			},
			{
				Query: "SELECT id FROM n WHERE txt NOT LIKE '## %' ORDER BY id;",
				// NOT LIKE must exclude every row that LIKE matches, so only 'plain' remains.
				Expected: []sql.Row{{2}},
			},
			{
				Query:    "SELECT id FROM e WHERE txt LIKE '## %' ORDER BY id;",
				Expected: []sql.Row{{1}, {2}},
			},
			{
				Query:    "SELECT a.id FROM a JOIN b ON a.id = b.id AND a.txt LIKE '## %' ORDER BY a.id;",
				Expected: []sql.Row{{1}, {2}},
			},
		},
	},
	{
		// See https://github.com/dolthub/dolt/issues/11182
		Name: "LIKE with a binary-collation prefix ending at a code-point boundary excludes non-matching rows",
		SetUpScript: []string{
			"CREATE TABLE bnd (id INT PRIMARY KEY, txt VARCHAR(50) COLLATE utf8mb4_0900_bin);",
			"INSERT INTO bnd VALUES (1, 'a\U0010FFFF'), (2, 'a\U0010FFFFx'), (3, 'b'), (4, 'a\uD7FF'), (5, 'a\uD7FFx'), (6, 'a\uE000'), (7, 'a\u07FF'), (8, 'a\u07FFx'), (9, 'a\u0800');",
		},
		Assertions: []ScriptTestAssertion{
			{
				Query: "SELECT id FROM bnd WHERE txt LIKE 'a\U0010FFFF%' ORDER BY id;",
				// The prefix ends at the maximum code point, so the range has no upper bound and
				// 'b' sorts after it and must be excluded by the retained LIKE.
				Expected: []sql.Row{{1}, {2}},
			},
			{
				Query: "SELECT id FROM bnd WHERE txt LIKE 'a\uD7FF%' ORDER BY id;",
				// The successor of U+D7FF skips the UTF-16 surrogate block to U+E000, so the
				// U+E000 row is just outside the range and must be excluded.
				Expected: []sql.Row{{4}, {5}},
			},
			{
				Query: "SELECT id FROM bnd WHERE txt LIKE 'a\u07FF%' ORDER BY id;",
				// The successor of U+07FF is U+0800, a longer UTF-8 sequence, so the U+0800 row is
				// just outside the range and must be excluded.
				Expected: []sql.Row{{7}, {8}},
			},
		},
	},
	{
		// See https://github.com/dolthub/dolt/issues/11182
		Name: "LIKE with a constant prefix on an indexed column uses an index range scan",
		SetUpScript: []string{
			"CREATE TABLE idx (id INT PRIMARY KEY, txt VARCHAR(50) COLLATE utf8mb4_0900_bin, KEY(txt));",
			"INSERT INTO idx VALUES (1, 'apple'), (2, 'apricot'), (3, 'banana'), (4, 'ap\u4E2D');",
		},
		Assertions: []ScriptTestAssertion{
			{
				Query:           "SELECT id FROM idx WHERE txt LIKE 'ap%' ORDER BY id;",
				Expected:        []sql.Row{{1}, {2}, {4}},
				ExpectedIndexes: []string{"txt"},
			},
			{
				Query:           "SELECT id FROM idx WHERE txt LIKE 'apple';",
				Expected:        []sql.Row{{1}},
				ExpectedIndexes: []string{"txt"},
			},
		},
	},
	{
		// See https://github.com/dolthub/dolt/issues/11182
		Name: "LIKE with a constant prefix drops the LIKE only for a binary collation",
		SetUpScript: []string{
			"CREATE TABLE cp (id INT PRIMARY KEY, txt VARCHAR(50) COLLATE utf8mb4_0900_bin, KEY(txt));",
			"CREATE TABLE pad (id INT PRIMARY KEY, txt VARCHAR(50) COLLATE utf8mb4_bin, KEY(txt));",
			"INSERT INTO cp VALUES (1, 'apple'), (2, 'banana');",
			"INSERT INTO pad VALUES (1, 'apple'), (2, 'banana');",
		},
		Assertions: []ScriptTestAssertion{
			{
				Query: "SELECT id FROM cp WHERE txt LIKE 'ap%';",
				// utf8mb4_0900_bin orders by code point, so the prefix becomes an exact range and
				// the LIKE is dropped, leaving no residual filter above the index access.
				ExpectedPlan: "Project\n" +
					" ├─ columns: [cp.id:0!null]\n" +
					" └─ IndexedTableAccess(cp)\n" +
					"     ├─ index: [cp.txt]\n" +
					"     ├─ static: [{[ap, aq)}]\n" +
					"     ├─ colSet: (1,2)\n" +
					"     ├─ tableId: 1\n" +
					"     └─ Table\n" +
					"         ├─ name: cp\n" +
					"         └─ columns: [id txt]\n",
			},
			{
				Query: "SELECT id FROM pad WHERE txt LIKE 'ap%';",
				// utf8mb4_bin is PAD SPACE, so the LIKE is kept as a residual filter above the
				// lower-bound index range.
				ExpectedPlan: "Project\n" +
					" ├─ columns: [pad.id:0!null]\n" +
					" └─ Filter\n" +
					"     ├─ pad.txt LIKE 'ap%'\n" +
					"     └─ IndexedTableAccess(pad)\n" +
					"         ├─ index: [pad.txt]\n" +
					"         ├─ static: [{[ap, ∞)}]\n" +
					"         ├─ colSet: (1,2)\n" +
					"         ├─ tableId: 1\n" +
					"         └─ Table\n" +
					"             ├─ name: pad\n" +
					"             └─ columns: [id txt]\n",
			},
		},
	},

	// https://github.com/dolthub/dolt/issues/11907
	{
		Name: "IN predicate with accent-insensitive collation",
		SetUpScript: []string{
			"CREATE TABLE t (id INT PRIMARY KEY, label VARCHAR(96) CHARACTER SET utf8mb4 COLLATE utf8mb4_unicode_ci NULL);",
			"INSERT INTO t VALUES (1, CONVERT(X'636166C3A9' USING utf8mb4)), (2, 'cafe'), (3, ' Cafe '), (4, 'other'), (5, 'CAFÉ'), (6, 'cafë');",
		},
		Assertions: []ScriptTestAssertion{
			{
				Query:    "SELECT id FROM t WHERE LOWER(TRIM(label)) = 'cafe' ORDER BY id;",
				Expected: []sql.Row{{1}, {2}, {3}, {5}, {6}},
			},
			{
				Query:    "SELECT id FROM t WHERE LOWER(TRIM(label)) IN ('cafe') ORDER BY id;",
				Expected: []sql.Row{{1}, {2}, {3}, {5}, {6}},
			},
			{
				Query:    "SELECT id FROM t WHERE label = 'cafe' ORDER BY id;",
				Expected: []sql.Row{{1}, {2}, {5}, {6}},
			},
			{
				Query:    "SELECT id FROM t WHERE label IN ('cafe') ORDER BY id;",
				Expected: []sql.Row{{1}, {2}, {5}, {6}},
			},
			{
				Query:    "SELECT id FROM t WHERE label IN ('cafe', 'other') ORDER BY id;",
				Expected: []sql.Row{{1}, {2}, {4}, {5}, {6}},
			},
			{
				Query:    "SELECT id FROM t WHERE label NOT IN ('cafe', 'other') ORDER BY id;",
				Expected: []sql.Row{{3}},
			},
			{
				Query:    "SELECT id FROM t WHERE (id, label) IN ((1, 'cafe'), (2, 'cafe'), (4, 'other')) ORDER BY id;",
				Expected: []sql.Row{{1}, {2}, {4}},
			},
			{
				Query:    "SELECT id FROM t WHERE label IN ('cafe' COLLATE utf8mb4_bin, 'other') ORDER BY id;",
				Expected: []sql.Row{{2}, {4}},
			},
			{
				Query:    "SELECT id, (label IN ('cafe')) FROM t ORDER BY id;",
				Expected: []sql.Row{{1, true}, {2, true}, {3, false}, {4, false}, {5, true}, {6, true}},
			},
		},
	},
	{
		Name: "CHECK constraint with IN predicate and collation",
		SetUpScript: []string{
			"CREATE TABLE c (id INT PRIMARY KEY, a VARCHAR(10) COLLATE utf8mb4_0900_ai_ci, b VARCHAR(10) COLLATE utf8mb4_0900_ai_ci, CHECK (a IN (b)));",
		},
		Assertions: []ScriptTestAssertion{
			{
				Query:    "INSERT INTO c VALUES (1, 'A', 'a');",
				Expected: []sql.Row{{types.OkResult{RowsAffected: 1}}},
			},
			{
				Query:    "SELECT * FROM c;",
				Expected: []sql.Row{{1, "A", "a"}},
			},
		},
	},
	{
		Name:    "CONVERT USING still converts between incompatible character sets",
		Dialect: "mysql",
		SetUpScript: []string{
			"CREATE TABLE test (pk BIGINT PRIMARY KEY, v1 VARCHAR(200)) COLLATE=utf8mb4_0900_ai_ci;",
			"INSERT INTO test VALUES (1, '63273াম'), (2, 'GHD30r'), (3, '8জ্রিয277'), (4, NULL);",
		},
		Assertions: []ScriptTestAssertion{
			{
				Query:    "SELECT pk, v1, CONVERT(CONVERT(v1 USING latin1) USING utf8mb4) AS round_trip FROM test WHERE v1 <> CONVERT(CONVERT(v1 USING latin1) USING utf8mb4);",
				Expected: []sql.Row{{int64(1), "63273াম", "63273??"}, {int64(3), "8জ্রিয277", "8?????277"}},
			},
		},
	},
	{
		Name:    "Check support for deprecated BINARY attribute after character set",
		Dialect: "mysql",
		SetUpScript: []string{
			"CREATE TABLE test (pk BIGINT PRIMARY KEY, v1 VARCHAR(255) COLLATE utf8mb4_0900_bin);",
		},
		Assertions: []ScriptTestAssertion{
			{
				Query:    "SHOW CREATE TABLE test;",
				Expected: []sql.Row{{"test", "CREATE TABLE `test` (\n  `pk` bigint NOT NULL,\n  `v1` varchar(255),\n  PRIMARY KEY (`pk`)\n) ENGINE=InnoDB DEFAULT CHARSET=utf8mb4 COLLATE=utf8mb4_0900_bin"}},
			},
			{
				Query:    "ALTER TABLE test CHANGE v1 v2 VARCHAR(255) CHARACTER SET utf8mb4 BINARY NOT NULL;",
				Expected: []sql.Row{{types.NewOkResult(0)}},
			},
			{
				Query:    "SHOW CREATE TABLE test;",
				Expected: []sql.Row{{"test", "CREATE TABLE `test` (\n  `pk` bigint NOT NULL,\n  `v2` varchar(255) COLLATE utf8mb4_bin NOT NULL,\n  PRIMARY KEY (`pk`)\n) ENGINE=InnoDB DEFAULT CHARSET=utf8mb4 COLLATE=utf8mb4_0900_bin"}},
			},
			{
				Query:    "CREATE TABLE test2 (pk BIGINT PRIMARY KEY, v1 VARCHAR(255) CHARACTER SET utf8mb4 BINARY);",
				Expected: []sql.Row{{types.NewOkResult(0)}},
			},
			{
				Query:    "SHOW CREATE TABLE test2;",
				Expected: []sql.Row{{"test2", "CREATE TABLE `test2` (\n  `pk` bigint NOT NULL,\n  `v1` varchar(255) COLLATE utf8mb4_bin,\n  PRIMARY KEY (`pk`)\n) ENGINE=InnoDB DEFAULT CHARSET=utf8mb4 COLLATE=utf8mb4_0900_bin"}},
			},
		},
	},
	{
		Name: "invalid utf8 encoding strings",
		SetUpScript: []string{
			"create table t (c char(10), v varchar(10), txt text, b blob, bi binary(10));",
		},
		Assertions: []ScriptTestAssertion{
			{
				Query:          "insert into t(c) values (X'9876543210');",
				ExpectedErrStr: "Incorrect string value: '\\x98vT2\\x10' for column 'c' at row 1",
			},
			{
				Query:          "insert into t(v) values (X'9876543210');",
				ExpectedErrStr: "Incorrect string value: '\\x98vT2\\x10' for column 'v' at row 1",
			},
			{
				Query:          "insert into t(txt) values (X'9876543210');",
				ExpectedErrStr: "Incorrect string value: '\\x98vT2\\x10' for column 'txt' at row 1",
			},
			{
				Query: "insert into t(b) values (X'9876543210');",
				Expected: []sql.Row{
					{types.OkResult{RowsAffected: 1}},
				},
			},
			{
				Query: "insert into t(bi) values (X'9876543210');",
				Expected: []sql.Row{
					{types.OkResult{RowsAffected: 1}},
				},
			},
		},
	},
	{
		Name:    "charset validation strict vs non-strict mode",
		Dialect: "mysql",
		SetUpScript: []string{
			"create table charset_test (c char(10), v varchar(10), txt text) character set utf8mb4;",
		},
		Assertions: []ScriptTestAssertion{
			{
				Query:    "set sql_mode = 'STRICT_TRANS_TABLES';",
				Expected: []sql.Row{{types.OkResult{RowsAffected: 0}}},
			},
			{
				Query:          "insert into charset_test(c) values (UNHEX('446F6C744C6162AE'));",
				ExpectedErrStr: "Incorrect string value: '\\xAE' for column 'c' at row 1",
			},
			{
				Query:          "insert into charset_test(v) values (UNHEX('446F6C744C6162AE'));",
				ExpectedErrStr: "Incorrect string value: '\\xAE' for column 'v' at row 1",
			},
			{
				Query:          "insert into charset_test(txt) values (UNHEX('446F6C744C6162AE'));",
				ExpectedErrStr: "Incorrect string value: '\\xAE' for column 'txt' at row 1",
			},
			{
				Query:    "set sql_mode = '';",
				Expected: []sql.Row{{types.OkResult{RowsAffected: 0}}},
			},
			{
				Query: "insert into charset_test(c) values (UNHEX('446F6C744C6162AE'));",
				Expected: []sql.Row{
					{types.OkResult{RowsAffected: 1}},
				},
			},
			{
				Query: "insert into charset_test(v) values (UNHEX('446F6C744C6162AE'));",
				Expected: []sql.Row{
					{types.OkResult{RowsAffected: 1}},
				},
			},
			{
				Query: "insert into charset_test(txt) values (UNHEX('446F6C744C6162AE'));",
				Expected: []sql.Row{
					{types.OkResult{RowsAffected: 1}},
				},
			},
			{
				Query: "select HEX(c), LENGTH(c) from charset_test where c is not null;",
				Expected: []sql.Row{
					{"446F6C744C6162", 7},
				},
			},
			{
				Query: "select HEX(v), LENGTH(v) from charset_test where v is not null;",
				Expected: []sql.Row{
					{"446F6C744C6162", 7},
				},
			},
			{
				Query: "select HEX(txt), LENGTH(txt) from charset_test where txt is not null;",
				Expected: []sql.Row{
					{"446F6C744C6162", 7},
				},
			},
		},
	},
	{
		Name:    "charset validation issue #8893 - customer scenario",
		Dialect: "mysql",
		SetUpScript: []string{
			"create table products (id int primary key, name text character set utf8mb4);",
		},
		Assertions: []ScriptTestAssertion{
			// Test charset validation with invalid UTF-8 data
			{
				Query:          "insert into products values (1, UNHEX('446F6C744C6162AE'));", // "DoltLab" + invalid byte 0xAE
				ExpectedErrStr: "Incorrect string value: '\\xAE' for column 'name' at row 1",
			},
			// Test non-strict mode truncation behavior
			{
				Query:    "set sql_mode = '';",
				Expected: []sql.Row{{types.OkResult{RowsAffected: 0}}},
			},
			{
				Query:    "insert into products values (1, UNHEX('446F6C744C6162AE'));", // Now succeeds with truncation
				Expected: []sql.Row{{types.OkResult{RowsAffected: 1}}},
			},
			// Verify data was truncated at invalid byte (MySQL behavior)
			{
				Query: "select id, name, HEX(name) from products;",
				Expected: []sql.Row{
					{1, "DoltLab", "446F6C744C6162"}, // Invalid byte 0xAE was truncated
				},
			},
			// Customer can now query and work with the data
			{
				Query: "select id, name from products where name like '%Lab%';",
				Expected: []sql.Row{
					{1, "DoltLab"},
				},
			},
		},
	},
	{
		Name:    "charset validation edge cases - formatInvalidByteForError testing",
		Dialect: "mysql",
		SetUpScript: []string{
			"create table charset_edge_test (c char(10), v varchar(20), t text);",
		},
		Assertions: []ScriptTestAssertion{
			// STRICT MODE TESTS
			{
				Query:    "set sql_mode = 'STRICT_TRANS_TABLES';",
				Expected: []sql.Row{{types.OkResult{RowsAffected: 0}}},
			},
			// Single invalid byte (0xAE)
			{
				Query:          "insert into charset_edge_test(c) values (UNHEX('AE'));",
				ExpectedErrStr: "Incorrect string value: '\\xAE' for column 'c' at row 1",
			},
			{
				Query:          "insert into charset_edge_test(v) values (UNHEX('AE'));",
				ExpectedErrStr: "Incorrect string value: '\\xAE' for column 'v' at row 1",
			},
			{
				Query:          "insert into charset_edge_test(t) values (UNHEX('AE'));",
				ExpectedErrStr: "Incorrect string value: '\\xAE' for column 't' at row 1",
			},
			// Multiple invalid bytes
			{
				Query:          "insert into charset_edge_test(c) values (UNHEX('AEAEAE'));",
				ExpectedErrStr: "Incorrect string value: '\\xAE\\xAE\\xAE' for column 'c' at row 1",
			},
			// Overlong sequences
			{
				Query:          "insert into charset_edge_test(c) values (UNHEX('C0C1'));",
				ExpectedErrStr: "Incorrect string value: '\\xC0\\xC1' for column 'c' at row 1",
			},
			// Invalid bytes 0xFE, 0xFF
			{
				Query:          "insert into charset_edge_test(c) values (UNHEX('FE'));",
				ExpectedErrStr: "Incorrect string value: '\\xFE' for column 'c' at row 1",
			},
			{
				Query:          "insert into charset_edge_test(c) values (UNHEX('FF'));",
				ExpectedErrStr: "Incorrect string value: '\\xFF' for column 'c' at row 1",
			},
			// Surrogate pairs
			{
				Query:          "insert into charset_edge_test(c) values (UNHEX('EDA080'));",
				ExpectedErrStr: "Incorrect string value: '\\xED\\xA0\\x80' for column 'c' at row 1",
			},
			{
				Query:          "insert into charset_edge_test(c) values (UNHEX('EDBFBF'));",
				ExpectedErrStr: "Incorrect string value: '\\xED\\xBF\\xBF' for column 'c' at row 1",
			},
			// More overlong sequences
			{
				Query:          "insert into charset_edge_test(c) values (UNHEX('C080'));",
				ExpectedErrStr: "Incorrect string value: '\\xC0\\x80' for column 'c' at row 1",
			},
			{
				Query:          "insert into charset_edge_test(c) values (UNHEX('E08080'));",
				ExpectedErrStr: "Incorrect string value: '\\xE0\\x80\\x80' for column 'c' at row 1",
			},
			{
				Query:          "insert into charset_edge_test(c) values (UNHEX('F0808080'));",
				ExpectedErrStr: "Incorrect string value: '\\xF0\\x80\\x80\\x80' for column 'c' at row 1",
			},
			// Out of range (beyond U+10FFFF)
			{
				Query:          "insert into charset_edge_test(c) values (UNHEX('F4908080'));",
				ExpectedErrStr: "Incorrect string value: '\\xF4\\x90\\x80\\x80' for column 'c' at row 1",
			},
			// Continuation bytes without start byte
			{
				Query:          "insert into charset_edge_test(c) values (UNHEX('80'));",
				ExpectedErrStr: "Incorrect string value: '\\x80' for column 'c' at row 1",
			},
			{
				Query:          "insert into charset_edge_test(c) values (UNHEX('BF'));",
				ExpectedErrStr: "Incorrect string value: '\\xBF' for column 'c' at row 1",
			},
			// Incomplete sequences
			{
				Query:          "insert into charset_edge_test(c) values (UNHEX('C2'));",
				ExpectedErrStr: "Incorrect string value: '\\xC2' for column 'c' at row 1",
			},
			{
				Query:          "insert into charset_edge_test(c) values (UNHEX('E0A0'));",
				ExpectedErrStr: "Incorrect string value: '\\xE0\\xA0' for column 'c' at row 1",
			},
			{
				Query:          "insert into charset_edge_test(c) values (UNHEX('F09080'));",
				ExpectedErrStr: "Incorrect string value: '\\xF0\\x90\\x80' for column 'c' at row 1",
			},
			// Long sequence (tests truncation with ...)
			{
				Query:          "insert into charset_edge_test(c) values (UNHEX('999897969594939291'));",
				ExpectedErrStr: "Incorrect string value: '\\x99\\x98\\x97\\x96\\x95\\x94...' for column 'c' at row 1",
			},
			// Valid UTF-8 with invalid bytes
			{
				Query:          "insert into charset_edge_test(c) values (UNHEX('446F6C744C6162AE'));",
				ExpectedErrStr: "Incorrect string value: '\\xAE' for column 'c' at row 1",
			},

			// NON-STRICT MODE TESTS (should truncate)
			{
				Query:    "set sql_mode = '';",
				Expected: []sql.Row{{types.OkResult{RowsAffected: 0}}},
			},
			{
				Query:    "insert into charset_edge_test(c) values (UNHEX('446F6C744C6162AE'));",
				Expected: []sql.Row{{types.OkResult{RowsAffected: 1}}},
			},
			{
				Query:    "insert into charset_edge_test(v) values (UNHEX('48656C6C6FC0'));",
				Expected: []sql.Row{{types.OkResult{RowsAffected: 1}}},
			},
			{
				Query:    "insert into charset_edge_test(t) values (UNHEX('54657374FF'));",
				Expected: []sql.Row{{types.OkResult{RowsAffected: 1}}},
			},
			// Verify truncated data
			{
				Query: "select HEX(c), LENGTH(c) from charset_edge_test where c is not null;",
				Expected: []sql.Row{
					{"446F6C744C6162", 7},
				},
			},
			{
				Query: "select HEX(v), LENGTH(v) from charset_edge_test where v is not null;",
				Expected: []sql.Row{
					{"48656C6C6F", 5},
				},
			},
			{
				Query: "select HEX(t), LENGTH(t) from charset_edge_test where t is not null;",
				Expected: []sql.Row{
					{"54657374", 4},
				},
			},
		},
	},
	{
		Name:    "charset validation ASCII range tests",
		Dialect: "mysql",
		SetUpScript: []string{
			"create table ascii_test (c char(10), v varchar(20), t text);",
		},
		Assertions: []ScriptTestAssertion{
			{
				Query:    "set sql_mode = 'STRICT_TRANS_TABLES';",
				Expected: []sql.Row{{types.OkResult{RowsAffected: 0}}},
			},
			// ASCII range 0x00-0x7F
			{
				Query:    "insert into ascii_test(c) values (UNHEX('00'));",
				Expected: []sql.Row{{types.OkResult{RowsAffected: 1}}},
			},
			{
				Query:    "insert into ascii_test(c) values (UNHEX('20'));",
				Expected: []sql.Row{{types.OkResult{RowsAffected: 1}}},
			},
			{
				Query:    "insert into ascii_test(c) values (UNHEX('41'));",
				Expected: []sql.Row{{types.OkResult{RowsAffected: 1}}},
			},
			{
				Query:    "insert into ascii_test(c) values (UNHEX('7F'));",
				Expected: []sql.Row{{types.OkResult{RowsAffected: 1}}},
			},
			{
				Query:    "insert into ascii_test(v) values (UNHEX('48656C6C6F'));", // "Hello"
				Expected: []sql.Row{{types.OkResult{RowsAffected: 1}}},
			},
			{
				Query:    "insert into ascii_test(t) values (UNHEX('00207F41'));",
				Expected: []sql.Row{{types.OkResult{RowsAffected: 1}}},
			},
			// Verify ASCII data
			{
				Query: "select HEX(c), LENGTH(c) from ascii_test where c is not null order by c;",
				Expected: []sql.Row{
					{"", 0},
					{"00", 1},
					{"41", 1},
					{"7F", 1},
				},
			},
			{
				Query: "select HEX(v), LENGTH(v) from ascii_test where v is not null;",
				Expected: []sql.Row{
					{"48656C6C6F", 5}, // "Hello"
				},
			},
			{
				Query: "select HEX(t), LENGTH(t) from ascii_test where t is not null;",
				Expected: []sql.Row{
					{"00207F41", 4}, // NULL + SPACE + DEL + A
				},
			},
			// Boundary cases
			{
				Query:    "insert into ascii_test(c) values (UNHEX('7E'));", // 0x7E is valid ASCII
				Expected: []sql.Row{{types.OkResult{RowsAffected: 1}}},
			},
			{
				Query:          "insert into ascii_test(c) values (UNHEX('81'));", // 0x81 is invalid
				ExpectedErrStr: "Incorrect string value: '\\x81' for column 'c' at row 1",
			},
			// Mixed ASCII and invalid (non-strict mode)
			{
				Query:    "set sql_mode = '';", // Non-strict mode
				Expected: []sql.Row{{types.OkResult{RowsAffected: 0}}},
			},
			{
				Query:    "insert into ascii_test(c) values (UNHEX('41424380'));", // ABC + 0x80 (invalid)
				Expected: []sql.Row{{types.OkResult{RowsAffected: 1}}},
			},
			// Verify truncation
			{
				Query: "select HEX(c), LENGTH(c) from ascii_test where HEX(c) = '414243';",
				Expected: []sql.Row{
					{"414243", 3}, // "ABC" - truncated at invalid byte
				},
			},
			// Valid UTF-8 sequences
			{
				Query:    "set sql_mode = 'STRICT_TRANS_TABLES';", // Back to strict mode
				Expected: []sql.Row{{types.OkResult{RowsAffected: 0}}},
			},
			{
				Query:    "insert into ascii_test(c) values (UNHEX('C3A9'));", // é (2-byte UTF-8)
				Expected: []sql.Row{{types.OkResult{RowsAffected: 1}}},
			},
			{
				Query:    "insert into ascii_test(c) values (UNHEX('E282AC'));", // € (3-byte UTF-8)
				Expected: []sql.Row{{types.OkResult{RowsAffected: 1}}},
			},
			{
				Query:    "insert into ascii_test(c) values (UNHEX('F09D849E'));", // 𝄞 (4-byte UTF-8)
				Expected: []sql.Row{{types.OkResult{RowsAffected: 1}}},
			},
			// Function boundary constants (asciiMin=32, asciiMax=127)
			{
				Query:    "insert into ascii_test(c) values (UNHEX('1F'));", // ASCII 31 (below asciiMin=32) - valid ASCII but non-printable
				Expected: []sql.Row{{types.OkResult{RowsAffected: 1}}},
			},
			// Note: UNHEX('80') test is covered in edge cases test above
		},
	},
	{
		Name:    "subquery with case insensitive collation",
		Dialect: "mysql",
		SetUpScript: []string{
			"create table tbl (t text) collate=utf8mb4_0900_ai_ci;",
			"insert into tbl values ('abcdef');",
		},
		Assertions: []ScriptTestAssertion{
			{
				Query: "select 'AbCdEf' in (select t from tbl);",
				Expected: []sql.Row{
					{true},
				},
			},
		},
	},
	{
		// See https://github.com/dolthub/dolt/issues/10924
		Name:    "INSERT IGNORE truncates invalid UTF-8 at first bad byte",
		Dialect: "mysql",
		SetUpScript: []string{
			"CREATE TABLE t (id INT PRIMARY KEY, name VARCHAR(255));",
		},
		Assertions: []ScriptTestAssertion{
			{
				// 0x85 is invalid UTF-8; the row is inserted with the value truncated to the valid prefix.
				Query:                 "INSERT IGNORE INTO t VALUES (1, UNHEX('5353442031544220322E3585204E564D65'));",
				Expected:              []sql.Row{{types.OkResult{RowsAffected: 1}}},
				ExpectedWarning:       mysql.ERTruncatedWrongValueForField,
				ExpectedWarningsCount: 1,
			},
			{
				Query:    "SELECT name, HEX(name) FROM t WHERE id = 1;",
				Expected: []sql.Row{{"SSD 1TB 2.5", "5353442031544220322E35"}},
			},
		},
	},
	{
		// See https://github.com/dolthub/dolt/issues/10924
		Name:    "LIKE with invalid UTF-8 pattern issues warning and returns no match",
		Dialect: "mysql",
		SetUpScript: []string{
			"CREATE TABLE t (id INT PRIMARY KEY, name VARCHAR(255));",
			"INSERT INTO t VALUES (1, 'hello');",
		},
		Assertions: []ScriptTestAssertion{
			{
				// 0x85 is invalid UTF-8 in the pattern literal; LIKE issues warning 1300 and returns no match.
				Query:                           "SELECT id FROM t WHERE name LIKE '%" + "\x85" + "%';",
				Expected:                        []sql.Row{},
				ExpectedWarning:                 mysql.ERInvalidCharacterString,
				ExpectedWarningsCount:           1,
				ExpectedWarningMessageSubstring: "invalid string for character set",
			},
		},
	},

	{
		// https://github.com/dolthub/dolt/issues/12502
		Name:    "DISTINCT with case-insensitive collation",
		Dialect: "mysql",
		SetUpScript: []string{
			"create table t (id int primary key, v varchar(20) collate utf8mb4_0900_ai_ci);",
			"insert into t values (1, 'a'), (2, 'A'), (3, 'b'), (4, 'B'), (5,'c'), (6,'C'), (7, 'd'), (8, 'D'), (9, 'e'), (10, 'E');",
		},
		Assertions: []ScriptTestAssertion{
			{
				Query: "select distinct v from t order by v;",
				Expected: []sql.Row{
					{"a"},
					{"b"},
					{"c"},
					{"d"},
					{"e"},
				},
			},
			{
				Query: "select count(distinct v) from t;",
				Expected: []sql.Row{
					{5},
				},
			},
			{
				Query: "select /*+ HASH_JOIN(t, tt) */ * from t where exists (select 1 from t tt where t.v = tt.v) order by id;",
				Expected: []sql.Row{
					{1, "a"},
					{2, "A"},
					{3, "b"},
					{4, "B"},
					{5, "c"},
					{6, "C"},
					{7, "d"},
					{8, "D"},
					{9, "e"},
					{10, "E"},
				},
			},
			{
				Query: "select /*+ HASH_JOIN(t, tt) */ count(*) from t where exists (select 1 from t tt where t.v = tt.v) order by id;",
				Expected: []sql.Row{
					{10},
				},
			},
			{
				Query: "select /*+ HASH_JOIN(t, tt) */ * from t t1 join t t2 on t1.v = t2.v order by t1.id, t1.v",
				Expected: []sql.Row{
					{1, "a", 1, "a"},
					{1, "a", 2, "A"},
					{2, "A", 1, "a"},
					{2, "A", 2, "A"},
					{3, "b", 3, "b"},
					{3, "b", 4, "B"},
					{4, "B", 3, "b"},
					{4, "B", 4, "B"},
					{5, "c", 5, "c"},
					{5, "c", 6, "C"},
					{6, "C", 5, "c"},
					{6, "C", 6, "C"},
					{7, "d", 7, "d"},
					{7, "d", 8, "D"},
					{8, "D", 7, "d"},
					{8, "D", 8, "D"},
					{9, "e", 9, "e"},
					{9, "e", 10, "E"},
					{10, "E", 9, "e"},
					{10, "E", 10, "E"},
				},
			},
			{
				Query: "select v from t union select v from t order by v;",
				Expected: []sql.Row{
					{"a"},
					{"b"},
					{"c"},
					{"d"},
					{"e"},
				},
			},
			{
				Query: "select v from t intersect select v from t order by v;",
				Expected: []sql.Row{
					{"a"},
					{"b"},
					{"c"},
					{"d"},
					{"e"},
				},
			},
			{
				Query:    "select v from t except select v from t order by v;",
				Expected: []sql.Row{},
			},
		},
	},
	{
		// https://github.com/dolthub/dolt/issues/12503
		Name:    "GROUP BY, DISTINCT, and COUNT(DISTINCT) with explicit utf8mb4 collations",
		Dialect: "mysql",
		SetUpScript: []string{
			"CREATE TABLE t (id INT, c0 TEXT COLLATE utf8mb4_0900_ai_ci);",
			"INSERT INTO t VALUES (1, 'a'), (2, 'A'), (3, 'a '), (4, 'é'), (5, 'e'), (6, NULL);",
			"CREATE TABLE tg (id INT, c0 TEXT COLLATE utf8mb4_general_ci);",
			"INSERT INTO tg VALUES (1, 'a'), (2, 'A'), (3, 'a '), (4, 'é'), (5, 'e'), (6, NULL);",
		},
		Assertions: []ScriptTestAssertion{
			{
				Query:    "SELECT COUNT(*) FROM (SELECT c0 FROM t GROUP BY c0) g;",
				Expected: []sql.Row{{int64(4)}},
			},
			{
				Query:    "SELECT COUNT(*) FROM (SELECT DISTINCT c0 FROM t) d;",
				Expected: []sql.Row{{int64(4)}},
			},
			{
				Query:    "SELECT COUNT(DISTINCT c0) FROM t;",
				Expected: []sql.Row{{int64(3)}},
			},
			{
				Query:    "SELECT COUNT(*) FROM (SELECT c0 FROM tg GROUP BY c0) g;",
				Expected: []sql.Row{{int64(3)}},
			},
			{
				Query:    "SELECT COUNT(*) FROM (SELECT DISTINCT c0 FROM tg) d;",
				Expected: []sql.Row{{int64(3)}},
			},
			{
				Query:    "SELECT COUNT(DISTINCT c0) FROM tg;",
				Expected: []sql.Row{{int64(2)}},
			},
			{
				Query:    "SELECT COUNT(*) FROM (SELECT DISTINCT id, c0 FROM (SELECT 1 AS id, c0 FROM t) s) d;",
				Expected: []sql.Row{{int64(4)}},
			},
			{
				Query:    "SELECT COUNT(*) FROM (SELECT c0 FROM tg UNION SELECT c0 FROM tg) u;",
				Expected: []sql.Row{{int64(3)}},
			},
			{
				Query:    "SELECT COUNT(*) FROM (SELECT DISTINCT c0 FROM tg ORDER BY c0) o;",
				Expected: []sql.Row{{int64(3)}},
			},
			{
				Query:    "SELECT COUNT(*) FROM (SELECT DISTINCT a, b FROM (SELECT CAST(0x610062 AS BINARY) AS a, CAST(0x63 AS BINARY) AS b UNION ALL SELECT CAST(0x61 AS BINARY), CAST(0x620063 AS BINARY)) s) d;",
				Expected: []sql.Row{{int64(2)}},
			},
			{
				Query:    "SELECT COUNT(*) FROM (SELECT DISTINCT a, b FROM (SELECT _utf8mb4'x' COLLATE utf8mb4_0900_bin AS a, CONCAT(CHAR(1 USING utf8mb4), 'y') COLLATE utf8mb4_0900_bin AS b UNION ALL SELECT _utf8mb4'xĀ' COLLATE utf8mb4_0900_bin, _utf8mb4'y' COLLATE utf8mb4_0900_bin) s) d;",
				Expected: []sql.Row{{int64(2)}},
			},
		},
	},
	{
		// https://github.com/dolthub/dolt/issues/12342
		Name:    "UCA collations ignore ignorable characters in comparisons, grouping, and indexes",
		Dialect: "mysql",
		SetUpScript: []string{
			"SET NAMES utf8mb4;",
			"CREATE TABLE t (id INT PRIMARY KEY, v VARCHAR(64) COLLATE utf8mb4_unicode_ci, KEY (v));",
			"INSERT INTO t VALUES (1, 'bob'), (2, CAST(0x62E2808B6F62 AS CHAR)), (3, CAST(0xE2808B424F42E2808B AS CHAR)), (4, 'alice');",
			"CREATE TABLE e (id INT PRIMARY KEY, v ENUM('bob', 'alice') COLLATE utf8mb4_unicode_ci);",
			"INSERT INTO e VALUES (1, CAST(0x62E2808B6F62 AS CHAR));",
			"CREATE TABLE u (v VARCHAR(64) COLLATE utf8mb4_unicode_ci PRIMARY KEY);",
			"INSERT INTO u VALUES ('bob');",
			"CREATE TABLE tc (id INT PRIMARY KEY, c_uca CHAR(10) COLLATE utf8mb4_unicode_ci, c_0900 CHAR(10) COLLATE utf8mb4_0900_ai_ci, v_uca VARCHAR(10) COLLATE utf8mb4_unicode_ci);",
			"INSERT INTO tc VALUES (1, CAST(0x6120E2808B AS CHAR), CAST(0x6120E2808B AS CHAR), CAST(0x6120E2808B AS CHAR)), (2, 'a', 'a', 'a'), (3, 'a ', 'a ', 'a ');",
			"CREATE TABLE t_cs (id INT PRIMARY KEY, c_mb3 VARCHAR(16) COLLATE utf8mb3_unicode_ci, c_u16 VARCHAR(16) COLLATE utf16_unicode_ci, c_u32 VARCHAR(16) COLLATE utf32_unicode_ci);",
			"INSERT INTO t_cs VALUES (1, CAST(0x62E2808B6F62 AS CHAR), CAST(0x62E2808B6F62 AS CHAR), CAST(0x62E2808B6F62 AS CHAR)), (2, 'bob', 'bob', 'bob');",
		},
		Assertions: []ScriptTestAssertion{
			{
				Query: `SELECT
	CAST(0x62E2808B6F62 AS CHAR) COLLATE utf8mb4_unicode_ci = 'bob' COLLATE utf8mb4_unicode_ci AS zero_width_equal,
	CAST(0xC3B6 AS CHAR) COLLATE utf8mb4_unicode_ci = 'o' COLLATE utf8mb4_unicode_ci AS accent_equal;`,
				Expected: []sql.Row{{true, true}},
			},
			{
				Query: `SELECT
	CAST(0xE2808B626F62 AS CHAR) COLLATE utf8mb4_unicode_ci = 'bob' COLLATE utf8mb4_unicode_ci,
	CAST(0x626F62E2808B AS CHAR) COLLATE utf8mb4_unicode_ci = 'bob' COLLATE utf8mb4_unicode_ci,
	CAST(0xEFBBBF6200E2808BE2808CE2808D6F62 AS CHAR) COLLATE utf8mb4_unicode_ci = 'bob' COLLATE utf8mb4_unicode_ci,
	CAST(0xE2808B AS CHAR) COLLATE utf8mb4_unicode_ci = '' COLLATE utf8mb4_unicode_ci,
	CAST(0x62E2808B6F62 AS CHAR) COLLATE utf8mb4_unicode_ci <=> 'bob' COLLATE utf8mb4_unicode_ci,
	STRCMP(CAST(0x62E2808B6F62 AS CHAR) COLLATE utf8mb4_unicode_ci, 'bob' COLLATE utf8mb4_unicode_ci),
	CAST(0x61E2808B62 AS CHAR) COLLATE utf8mb4_unicode_ci < 'ac' COLLATE utf8mb4_unicode_ci,
	CAST(0x61E2808B64 AS CHAR) COLLATE utf8mb4_unicode_ci > 'ac' COLLATE utf8mb4_unicode_ci;`,
				Expected: []sql.Row{{true, true, true, true, true, 0, true, true}},
			},
			{
				Query: `SELECT
	CAST(0x62096F62 AS CHAR) COLLATE utf8mb4_unicode_ci = 'bob' COLLATE utf8mb4_unicode_ci,
	CAST(0x62206F62 AS CHAR) COLLATE utf8mb4_unicode_ci = 'bob' COLLATE utf8mb4_unicode_ci,
	CAST(0x62C2A06F62 AS CHAR) COLLATE utf8mb4_unicode_ci = 'bob' COLLATE utf8mb4_unicode_ci;`,
				Expected: []sql.Row{{false, false, false}},
			},
			{
				Query: `SELECT
	t1.c_mb3 = t2.c_mb3,
	t1.c_u16 = t2.c_u16,
	t1.c_u32 = t2.c_u32,
	CAST(0x62E2808B6F62 AS CHAR) COLLATE utf8mb4_unicode_520_ci = 'bob' COLLATE utf8mb4_unicode_520_ci,
	CAST(0x62F3A084806F62 AS CHAR) COLLATE utf8mb4_unicode_520_ci = 'bob' COLLATE utf8mb4_unicode_520_ci,
	CAST(0x62E1A08E6F62 AS CHAR) COLLATE utf8mb4_unicode_ci = 'bob' COLLATE utf8mb4_unicode_ci,
	CAST(0x62E1A08E6F62 AS CHAR) COLLATE utf8mb4_unicode_520_ci = 'bob' COLLATE utf8mb4_unicode_520_ci
FROM t_cs t1 JOIN t_cs t2 ON t1.id = 1 AND t2.id = 2;`,
				Expected: []sql.Row{{true, true, true, true, true, true, false}},
			},
			{
				Query: `SELECT
	CAST(0x62E2808B6F62 AS CHAR) COLLATE utf8mb4_0900_ai_ci = 'bob' COLLATE utf8mb4_0900_ai_ci,
	CAST(0x62E2808B6F62 AS CHAR) COLLATE utf8mb4_0900_as_cs = 'bob' COLLATE utf8mb4_0900_as_cs,
	CAST(0x62E2808B6F62 AS CHAR) COLLATE utf8mb4_0900_as_ci = 'bob' COLLATE utf8mb4_0900_as_ci,
	CAST(0x62CC806F62 AS CHAR) COLLATE utf8mb4_0900_ai_ci = 'bob' COLLATE utf8mb4_0900_ai_ci,
	CAST(0x62CC806F62 AS CHAR) COLLATE utf8mb4_0900_as_cs = 'bob' COLLATE utf8mb4_0900_as_cs,
	CAST(0x62CC806F62 AS CHAR) COLLATE utf8mb4_0900_as_ci = 'bob' COLLATE utf8mb4_0900_as_ci,
	CAST(0x62C2AD6F62 AS CHAR) COLLATE utf8mb4_unicode_ci = 'bob' COLLATE utf8mb4_unicode_ci,
	CAST(0x62C2AD6F62 AS CHAR) COLLATE utf8mb4_unicode_520_ci = 'bob' COLLATE utf8mb4_unicode_520_ci,
	CAST(0x62C2AD6F62 AS CHAR) COLLATE utf8mb4_0900_ai_ci = 'bob' COLLATE utf8mb4_0900_ai_ci;`,
				Expected: []sql.Row{{true, true, true, true, false, false, false, false, true}},
			},
			{
				Query: `SELECT
	CAST(0x62E2808B6F62 AS CHAR) COLLATE utf8mb4_persian_ci = 'bob' COLLATE utf8mb4_persian_ci,
	CAST(0x62D98E6F62 AS CHAR) COLLATE utf8mb4_unicode_ci = 'bob' COLLATE utf8mb4_unicode_ci,
	CAST(0x62D98E6F62 AS CHAR) COLLATE utf8mb4_persian_ci = 'bob' COLLATE utf8mb4_persian_ci,
	CAST(0x62E2808B6F62 AS CHAR) COLLATE utf8mb4_sinhala_ci = 'bob' COLLATE utf8mb4_sinhala_ci,
	CAST(0x62E0B6826F62 AS CHAR) COLLATE utf8mb4_unicode_ci = 'bob' COLLATE utf8mb4_unicode_ci,
	CAST(0x62E0B6826F62 AS CHAR) COLLATE utf8mb4_sinhala_ci = 'bob' COLLATE utf8mb4_sinhala_ci,
	CAST(0x62E2808B6F62 AS CHAR) COLLATE utf8mb4_general_ci = 'bob' COLLATE utf8mb4_general_ci,
	CAST(0x62006F62 AS CHAR) COLLATE utf8mb4_general_ci = 'bob' COLLATE utf8mb4_general_ci,
	CAST(0x62E2808B6F62 AS CHAR) COLLATE utf8mb4_bin = 'bob' COLLATE utf8mb4_bin,
	CAST(0x62E2808B6F62 AS CHAR) COLLATE utf8mb4_0900_bin = 'bob' COLLATE utf8mb4_0900_bin;`,
				Expected: []sql.Row{{true, true, false, true, true, false, false, false, false, false}},
			},
			{
				Query: `SELECT
	CAST(0x62E2808B6F62 AS CHAR) COLLATE utf8mb4_unicode_ci LIKE 'bob' COLLATE utf8mb4_unicode_ci,
	CAST(0xE2808B AS CHAR) COLLATE utf8mb4_unicode_ci LIKE ' ' COLLATE utf8mb4_unicode_ci,
	CAST(0xE2808B AS CHAR) COLLATE utf8mb4_unicode_ci LIKE CAST(0xE2808C AS CHAR) COLLATE utf8mb4_unicode_ci,
	INSTR(CAST(0x62E2808B6F62 AS CHAR) COLLATE utf8mb4_unicode_ci, ' ' COLLATE utf8mb4_unicode_ci),
	SUBSTRING_INDEX(CAST(0x62E2808B6F62 AS CHAR) COLLATE utf8mb4_unicode_ci, ' ' COLLATE utf8mb4_unicode_ci, 1);`,
				Expected: []sql.Row{{false, false, true, 0, "b\u200bob"}},
			},
			{
				Query:    "SELECT id FROM t WHERE v = 'bob' ORDER BY id;",
				Expected: []sql.Row{{1}, {2}, {3}},
			},
			{
				Query:    "SELECT id FROM t WHERE v IN ('bob') ORDER BY id;",
				Expected: []sql.Row{{1}, {2}, {3}},
			},
			{
				Query:    "SELECT COUNT(*), CAST(SUM(id) AS SIGNED) FROM t GROUP BY v ORDER BY SUM(id);",
				Expected: []sql.Row{{1, 4}, {3, 6}},
			},
			{
				Query:    "SELECT COUNT(DISTINCT v) FROM t;",
				Expected: []sql.Row{{2}},
			},
			{
				Query:    "SELECT COUNT(*) FROM (SELECT DISTINCT 1 AS k, v FROM t) d;",
				Expected: []sql.Row{{2}},
			},
			{
				Query:    "SELECT /*+ HASH_JOIN(t1, t2) */ COUNT(*) FROM t t1 JOIN t t2 ON t1.v = t2.v;",
				Expected: []sql.Row{{10}},
			},
			{
				Query:    "SELECT id, v FROM e;",
				Expected: []sql.Row{{1, "bob"}},
			},
			{
				Query:    "SELECT v FROM u WHERE v = CAST(0x62E2808B6F62 AS CHAR) COLLATE utf8mb4_unicode_ci;",
				Expected: []sql.Row{{"bob"}},
			},
			{
				Query:    "SELECT t1.id, t2.id FROM tc t1 JOIN tc t2 ON t1.c_uca = t2.c_uca WHERE t1.id < t2.id ORDER BY t1.id, t2.id;",
				Expected: []sql.Row{{1, 2}, {1, 3}, {2, 3}},
			},
			{
				Query:    "SELECT /*+ HASH_JOIN(t1, t2) */ t1.id, t2.id FROM tc t1 JOIN tc t2 ON t1.c_uca = t2.c_uca WHERE t1.id < t2.id ORDER BY t1.id, t2.id;",
				Expected: []sql.Row{{1, 2}, {1, 3}, {2, 3}},
			},
			{
				Query:    "SELECT t1.id, t2.id FROM tc t1 JOIN tc t2 ON t1.c_0900 = t2.c_0900 WHERE t1.id < t2.id ORDER BY t1.id, t2.id;",
				Expected: []sql.Row{{2, 3}},
			},
			{
				Query:    "SELECT /*+ HASH_JOIN(t1, t2) */ t1.id, t2.id FROM tc t1 JOIN tc t2 ON t1.v_uca = t2.v_uca WHERE t1.id < t2.id ORDER BY t1.id, t2.id;",
				Expected: []sql.Row{{1, 2}, {1, 3}, {2, 3}},
			},
			{
				Query: `SELECT
	CAST(0x6120E2808B AS CHAR) COLLATE utf8mb4_unicode_ci = 'a' COLLATE utf8mb4_unicode_ci,
	CAST(0x6120E2808B AS CHAR) COLLATE utf8mb4_unicode_ci = 'a ' COLLATE utf8mb4_unicode_ci,
	CAST(0x6120E2808B AS CHAR) COLLATE utf8mb4_0900_ai_ci = 'a' COLLATE utf8mb4_0900_ai_ci,
	CAST(0x6120E2808B AS CHAR) COLLATE utf8mb4_0900_ai_ci = 'a ' COLLATE utf8mb4_0900_ai_ci;`,
				Expected: []sql.Row{{true, true, false, true}},
			},
		},
	},
	{
		// https://github.com/dolthub/go-mysql-server/issues/3829
		Name:    "String functions convert numeric and date/time arguments to connection collation",
		Dialect: "mysql",
		SetUpScript: []string{
			"SET NAMES utf8mb4 COLLATE utf8mb4_0900_ai_ci",
			"CREATE TABLE t (n INT, d DECIMAL(10, 2), y YEAR, dt DATE, b BIT(4), s VARCHAR(10) CHARACTER SET latin1 COLLATE latin1_swedish_ci)",
			"INSERT INTO t VALUES (1, 2.50, 2024, '2024-01-01', b'1010', 'a')",
		},
		Assertions: []ScriptTestAssertion{
			{
				Query:    "SELECT CONCAT(1, 2), COLLATION(CONCAT(1, 2)), COERCIBILITY(CONCAT(1, 2))",
				Expected: []sql.Row{{"12", "utf8mb4_0900_ai_ci", uint64(4)}},
			},
			{
				Query:    "SELECT CONCAT(n, d), COLLATION(CONCAT(n, d)), COERCIBILITY(CONCAT(n, d)), CONCAT(y, 1), COLLATION(CONCAT(y, 1)), COERCIBILITY(CONCAT(y, 1)), CONCAT(y, y), COLLATION(CONCAT(y, y)), COERCIBILITY(CONCAT(y, y)), COLLATION(CONCAT(y, NULL)), COERCIBILITY(CONCAT(y, NULL)), COLLATION(CONCAT(dt, 1)), COERCIBILITY(CONCAT(dt, 1)) FROM t",
				Expected: []sql.Row{{"12.50", "utf8mb4_0900_ai_ci", uint64(4), "20241", "utf8mb4_0900_ai_ci", uint64(4), "20242024", "utf8mb4_0900_ai_ci", uint64(4), "utf8mb4_0900_ai_ci", uint64(4), "utf8mb4_0900_ai_ci", uint64(4)}},
			},
			{
				Query:    "SELECT CONCAT_WS(0, 1, 2), COLLATION(CONCAT_WS(0, 1, 2)), COERCIBILITY(CONCAT_WS(0, 1, 2)), COLLATION(CONCAT_WS(1, NULL, 2)), COERCIBILITY(CONCAT_WS(1, NULL, 2)), COLLATION(CONCAT_WS(NULL, NULL)), COERCIBILITY(CONCAT_WS(NULL, NULL))",
				Expected: []sql.Row{{"102", "utf8mb4_0900_ai_ci", uint64(4), "utf8mb4_0900_ai_ci", uint64(4), "binary", uint64(6)}},
			},
			{
				Query:    "SELECT ELT(1, 2, 3), COLLATION(ELT(1, 2, 3)), COERCIBILITY(ELT(1, 2, 3)), COLLATION(ELT(1, 2, NULL)), COERCIBILITY(ELT(1, 2, NULL)), COLLATION(ELT(1, NULL, NULL)), COERCIBILITY(ELT(1, NULL, NULL)), COLLATION(ELT(s, 1, 2)), COERCIBILITY(ELT(s, 1, 2)) FROM t",
				Expected: []sql.Row{{"2", "utf8mb4_0900_ai_ci", uint64(4), "utf8mb4_0900_ai_ci", uint64(4), "binary", uint64(6), "utf8mb4_0900_ai_ci", uint64(4)}},
			},
			{
				Query:    "SELECT COLLATION(LPAD(1, 3, 0)), COERCIBILITY(LPAD(1, 3, 0)), COLLATION(RPAD(1, 3, 0)), COERCIBILITY(RPAD(1, 3, 0)), COLLATION(REPLACE(1, 1, 2)), COERCIBILITY(REPLACE(1, 1, 2)), COLLATION(INSERT(1, 1, 1, 2)), COERCIBILITY(INSERT(1, 1, 1, 2))",
				Expected: []sql.Row{{"utf8mb4_0900_ai_ci", uint64(4), "utf8mb4_0900_ai_ci", uint64(4), "utf8mb4_0900_ai_ci", uint64(4), "utf8mb4_0900_ai_ci", uint64(4)}},
			},
			{
				Query:    "SELECT COLLATION(CONCAT(1, _latin1'a')), COERCIBILITY(CONCAT(1, _latin1'a')), COLLATION(CONCAT(n, _latin1'a')), COERCIBILITY(CONCAT(n, _latin1'a')), COLLATION(CONCAT(b, 1)), COERCIBILITY(CONCAT(b, 1)) FROM t",
				Expected: []sql.Row{{"latin1_swedish_ci", uint64(4), "latin1_swedish_ci", uint64(4), "binary", uint64(2)}},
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
	{
		// https://github.com/dolthub/go-mysql-server/issues/3829
		Name:    "FIELD() coercibility with numeric, date/time, string, and NULL arguments",
		Dialect: "mysql",
		SetUpScript: []string{
			"SET NAMES utf8mb4 COLLATE utf8mb4_0900_ai_ci",
			"CREATE TABLE t (y YEAR, dt DATE, b BIT(4), s VARCHAR(10) CHARACTER SET latin1 COLLATE latin1_swedish_ci)",
			"INSERT INTO t VALUES (2024, '2024-01-01', b'1010', 'a')",
		},
		Assertions: []ScriptTestAssertion{
			{
				Query:    "SELECT COLLATION(FIELD(1, 1, 2)), COERCIBILITY(FIELD(1, 1, 2)), COLLATION(FIELD(y, 2024)), COERCIBILITY(FIELD(y, 2024)), COLLATION(FIELD(y, '2024')), COERCIBILITY(FIELD(y, '2024')), COLLATION(FIELD(b, 'a')), COERCIBILITY(FIELD(b, 'a')), COLLATION(FIELD('a', 1)), COERCIBILITY(FIELD('a', 1)), COLLATION(FIELD(1, NULL)), COERCIBILITY(FIELD(1, NULL)) FROM t",
				Expected: []sql.Row{{"binary", uint64(5), "binary", uint64(5), "binary", uint64(5), "binary", uint64(5), "binary", uint64(5), "binary", uint64(5)}},
			},
			{
				Query:    "SELECT COLLATION(FIELD(dt, dt)), COERCIBILITY(FIELD(dt, dt)), COLLATION(FIELD(dt, 'a')), COERCIBILITY(FIELD(dt, 'a')), COLLATION(FIELD('a', 'a', 'b')), COERCIBILITY(FIELD('a', 'a', 'b')), COLLATION(FIELD('a', s)), COERCIBILITY(FIELD('a', s)), COLLATION(FIELD(s, 'a', 'b')), COERCIBILITY(FIELD(s, 'a', 'b')), COLLATION(FIELD('a' COLLATE utf8mb4_bin, 'a')), COERCIBILITY(FIELD('a' COLLATE utf8mb4_bin, 'a')), COLLATION(FIELD(NULL, NULL)), COERCIBILITY(FIELD(NULL, NULL)), COLLATION(FIELD(NULL, 'a')), COERCIBILITY(FIELD(NULL, 'a')) FROM t",
				Expected: []sql.Row{{"binary", uint64(4), "binary", uint64(4), "binary", uint64(4), "binary", uint64(4), "binary", uint64(2), "binary", uint64(0), "binary", uint64(6), "binary", uint64(6)}},
			},
		},
	},
	{
		// https://github.com/dolthub/go-mysql-server/issues/3829
		Name:    "COLLATION(), COERCIBILITY(), and CHARSET() report expression metadata for NULL values",
		Dialect: "mysql",
		SetUpScript: []string{
			"SET NAMES utf8mb4 COLLATE utf8mb4_0900_ai_ci",
			"CREATE TABLE t (s VARCHAR(10) CHARACTER SET latin1 COLLATE latin1_swedish_ci)",
			"INSERT INTO t VALUES (NULL)",
		},
		Assertions: []ScriptTestAssertion{
			{
				Query:    "SELECT COLLATION(s), COERCIBILITY(s), CHARSET(s) FROM t",
				Expected: []sql.Row{{"latin1_swedish_ci", uint64(2), "latin1"}},
			},
			{
				Query:    "SELECT COLLATION(CONCAT(1, NULL)), COERCIBILITY(CONCAT(1, NULL)), CHARSET(CONCAT(1, NULL)), COLLATION(CONCAT(NULL, 1)), COERCIBILITY(CONCAT(NULL, 1)), CHARSET(CONCAT(NULL, 1)), COLLATION(CONCAT(NULL, NULL)), COERCIBILITY(CONCAT(NULL, NULL)), CHARSET(CONCAT(NULL, NULL))",
				Expected: []sql.Row{{"utf8mb4_0900_ai_ci", uint64(4), "utf8mb4", "utf8mb4_0900_ai_ci", uint64(4), "utf8mb4", "binary", uint64(6), "binary"}},
			},
		},
	},
	{
		// https://github.com/dolthub/go-mysql-server/issues/3826
		Name:    "Conflicting collations raise ER_CANT_AGGREGATE_2COLLATIONS (1267)",
		Dialect: "mysql",
		SetUpScript: []string{
			"SET NAMES utf8mb4",
			"CREATE TABLE bin_col (v VARCHAR(10) COLLATE utf8mb4_bin)",
			"CREATE TABLE bin0900_col (v VARCHAR(10) COLLATE utf8mb4_0900_bin)",
			"CREATE TABLE ci_col (v VARCHAR(10) COLLATE utf8mb4_0900_ai_ci)",
			"CREATE TABLE general_ci_col (v VARCHAR(10) COLLATE utf8mb4_general_ci)",
			"CREATE TABLE latin1_col (v VARCHAR(10) CHARACTER SET latin1 COLLATE latin1_swedish_ci)",
			"INSERT INTO bin_col VALUES ('a')",
			"INSERT INTO bin0900_col VALUES ('a')",
			"INSERT INTO ci_col VALUES ('a')",
			"INSERT INTO general_ci_col VALUES ('a')",
			"INSERT INTO latin1_col VALUES ('a')",
		},
		Assertions: []ScriptTestAssertion{
			{
				// two explicit collations for the same character set conflict
				Query:       "SELECT _utf8mb4 'a' COLLATE utf8mb4_bin = _utf8mb4 'b' COLLATE utf8mb4_general_ci",
				ExpectedErr: sql.ErrCollationIllegalMix,
			},
			{
				Query:       "SELECT _utf8mb4 'a' COLLATE utf8mb4_bin <=> _utf8mb4 'a' COLLATE utf8mb4_general_ci",
				ExpectedErr: sql.ErrCollationIllegalMix,
			},
			{
				Query:       "SELECT _utf8mb4 'a' COLLATE utf8mb4_bin < _utf8mb4 'b' COLLATE utf8mb4_general_ci",
				ExpectedErr: sql.ErrCollationIllegalMix,
			},
			{
				// two explicit collations for different character sets conflict
				Query:       "SELECT _latin1 'a' COLLATE latin1_bin = _utf8mb4 'b' COLLATE utf8mb4_bin",
				ExpectedErr: sql.ErrCollationIllegalMix,
			},
			{
				// a binary collation takes precedence over a non-binary collation of the same strength
				Query:    "SELECT bin_col.v = ci_col.v FROM bin_col, ci_col",
				Expected: []sql.Row{{true}},
			},
			{
				// two implicit non-binary collations of the same strength conflict
				Query:       "SELECT ci_col.v = general_ci_col.v FROM ci_col, general_ci_col",
				ExpectedErr: sql.ErrCollationIllegalMix,
			},
			{
				// two implicit binary collations of the same strength conflict
				Query:       "SELECT bin_col.v = bin0900_col.v FROM bin_col, bin0900_col",
				ExpectedErr: sql.ErrCollationIllegalMix,
			},
			{
				// a literal is coerced to the collation of the column
				Query:    "SELECT bin_col.v = 'a' FROM bin_col",
				Expected: []sql.Row{{true}},
			},
			{
				// an explicit collation takes precedence over a column collation
				Query:    "SELECT bin_col.v = 'a' COLLATE utf8mb4_0900_ai_ci FROM bin_col",
				Expected: []sql.Row{{true}},
			},
			{
				// a Unicode character set can be converted to from a non-Unicode character set
				Query:    "SELECT _utf8mb4 'a' COLLATE utf8mb4_bin = latin1_col.v FROM latin1_col",
				Expected: []sql.Row{{true}},
			},
			{
				Query:    "SELECT latin1_col.v = _utf8mb4 'a' COLLATE utf8mb4_bin FROM latin1_col",
				Expected: []sql.Row{{true}},
			},
			{
				// an introduced literal with COLLATE has explicit coercibility, like any other collated literal
				Query:    "SELECT COERCIBILITY(_utf8mb4 'a' COLLATE utf8mb4_bin), COERCIBILITY(_utf8mb4 'a')",
				Expected: []sql.Row{{uint64(0), uint64(4)}},
			},
			{
				// numeric comparisons do not use a collation
				Query:    "SELECT 1 = _utf8mb4 'a' COLLATE utf8mb4_bin",
				Expected: []sql.Row{{false}},
			},
			{
				Query:       "SELECT _utf8mb4 'a' COLLATE utf8mb4_bin LIKE 'A' COLLATE utf8mb4_general_ci",
				ExpectedErr: sql.ErrCollationIllegalMix,
			},
			{
				Query:       "SELECT _utf8mb4 'a' COLLATE utf8mb4_bin IN ('a' COLLATE utf8mb4_general_ci)",
				ExpectedErr: sql.ErrCollationIllegalMix,
			},
			{
				Query:       "SELECT STRCMP(_utf8mb4 'a' COLLATE utf8mb4_bin, _utf8mb4 'A' COLLATE utf8mb4_general_ci)",
				ExpectedErr: sql.ErrCollationIllegalMix,
			},
		},
	},
}
