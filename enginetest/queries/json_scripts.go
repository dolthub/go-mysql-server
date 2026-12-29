// Copyright 2021 Dolthub, Inc.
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

	"github.com/dolthub/vitess/go/vt/sqlparser"

	"github.com/dolthub/go-mysql-server/sql"
	"github.com/dolthub/go-mysql-server/sql/plan"
	"github.com/dolthub/go-mysql-server/sql/types"
)

var JsonScripts = []ScriptTest{
	{
		// https://github.com/dolthub/dolt/issues/10050
		Name: "TextStorage converts to JSON when using dolt wrapper",
		SetUpScript: []string{
			"CREATE TABLE pages (id INT PRIMARY KEY, text_col TEXT, text_json JSON)",
			"INSERT INTO pages VALUES (1, '{\"message\":\"hello\"}', NULL)",
		},
		Assertions: []ScriptTestAssertion{
			{
				Query: "UPDATE pages SET text_json = text_col",
				Expected: []sql.Row{
					{types.OkResult{RowsAffected: 1, Info: plan.UpdateInfo{Matched: 1, Updated: 1}}},
				},
			},
			{
				Query: "SELECT text_json FROM pages",
				Expected: []sql.Row{
					{types.MustJSON("{\"message\":\"hello\"}")},
				},
			},
		},
	},
	{
		Name: "json_type scripts",
		Assertions: []ScriptTestAssertion{
			{
				Query: "select JSON_TYPE(CAST(1 AS JSON))",
				Expected: []sql.Row{
					{"INTEGER"},
				},
			},
			{
				Query: `select JSON_TYPE("1")`,
				Expected: []sql.Row{
					{"INTEGER"},
				},
			},
			{
				Query: `select JSON_TYPE(CAST("1" AS JSON))`,
				Expected: []sql.Row{
					{"INTEGER"},
				},
			},
			{
				Query: `select JSON_TYPE("\"1\"")`,
				Expected: []sql.Row{
					{"STRING"},
				},
			},
			{
				Query: `select JSON_TYPE(CAST("\"1\"" AS JSON))`,
				Expected: []sql.Row{
					{"STRING"},
				},
			},
			{
				// Casting without quotes: `321.4` is parsed as a decimal, then wrapped in a JSON Document.
				Query: "select JSON_TYPE(CAST(321.4 AS JSON))",
				Expected: []sql.Row{
					{"DECIMAL"},
				},
			},
			{
				// Casting with quotes: The string value is parsed as JSON, resulting in a wrapped double.
				Query: `select JSON_TYPE("321.4")`,
				Expected: []sql.Row{
					{"DOUBLE"},
				},
			},
			{
				// Casting with quotes: The string value is parsed as JSON, resulting in a wrapped double.
				Query: `select JSON_TYPE(CAST("321.4" AS JSON))`,
				Expected: []sql.Row{
					{"DOUBLE"},
				},
			},
			{
				Query: `select JSON_TYPE("\"321.4\"")`,
				Expected: []sql.Row{
					{"STRING"},
				},
			},
			{
				Query: `select JSON_TYPE(CAST("\"321.4\"" AS JSON))`,
				Expected: []sql.Row{
					{"STRING"},
				},
			},
			{
				Query: "select JSON_TYPE(CAST(1e-1 AS JSON))",
				Expected: []sql.Row{
					{"DOUBLE"},
				},
			},
			{
				Query: `select JSON_TYPE("1e-1")`,
				Expected: []sql.Row{
					{"DOUBLE"},
				},
			},
			{
				Query: `select JSON_TYPE(CAST("1e-1" AS JSON))`,
				Expected: []sql.Row{
					{"DOUBLE"},
				},
			},
			{
				Query: "select JSON_TYPE(CAST(1.0e-1 AS JSON))",
				Expected: []sql.Row{
					{"DOUBLE"},
				},
			},
			{
				Query: `select JSON_TYPE("1.0e-1")`,
				Expected: []sql.Row{
					{"DOUBLE"},
				},
			},
			{
				Query: `select JSON_TYPE(CAST("1.0e-1" AS JSON))`,
				Expected: []sql.Row{
					{"DOUBLE"},
				},
			},
			{
				Query: `select JSON_TYPE("null")`,
				Expected: []sql.Row{
					{"NULL"},
				},
			},
			{
				Query: `select JSON_TYPE(CAST("null" AS JSON))`,
				Expected: []sql.Row{
					{"NULL"},
				},
			},
			{
				Query: `select JSON_TYPE(NULL)`,
				Expected: []sql.Row{
					{nil},
				},
			},
		},
	},
	{
		// https://github.com/dolthub/dolt/issues/12647
		Name:    "comparing a non-JSON value with a JSON value does not depend on operand order",
		Dialect: "mysql",
		SetUpScript: []string{
			"CREATE TABLE t (id INT PRIMARY KEY, n INT, j JSON)",
			`INSERT INTO t VALUES (1, 1, '{"a": 1}'), (2, 2, '{"a": 2}')`,
			"CREATE TABLE s (id INT PRIMARY KEY, v VARCHAR(10))",
			`INSERT INTO s VALUES (1, 'x')`,
			"CREATE TABLE sj (id INT PRIMARY KEY, j JSON)",
			`INSERT INTO sj VALUES (1, '{"a": "x"}')`,
		},
		Assertions: []ScriptTestAssertion{
			{
				Query:    "SELECT id, j->'$.a' = n, n = j->'$.a' FROM t ORDER BY id",
				Expected: []sql.Row{{1, true, true}, {2, true, true}},
			},
			{
				Query:    "SELECT id FROM t WHERE n IN (SELECT j->'$.a' FROM t) ORDER BY id",
				Expected: []sql.Row{{1}, {2}},
			},
			{
				Query:    "SELECT 1 = CAST('1' AS JSON), CAST('1' AS JSON) = 1",
				Expected: []sql.Row{{true, true}},
			},
			{
				Query:    "SELECT t1.id, t2.id FROM t t1 JOIN t t2 ON t1.n = t2.j->'$.a' ORDER BY t1.id",
				Expected: []sql.Row{{1, 1}, {2, 2}},
			},
			{
				Query:    "SELECT s.id FROM s JOIN sj ON s.v = sj.j->'$.a'",
				Expected: []sql.Row{{1}},
			},
			{
				Query:    "SELECT s.id FROM s JOIN sj ON sj.j->'$.a' = s.v",
				Expected: []sql.Row{{1}},
			},
		},
	},
	{
		// https://github.com/dolthub/dolt/issues/12649
		Name: "an array index other than 0 on JSON null matches nothing",
		Assertions: []ScriptTestAssertion{
			{
				Query: `SELECT JSON_EXTRACT('{"a": null}', '$.a[0]'), JSON_EXTRACT('{"a": null}', '$.a[1]'),
       JSON_EXTRACT('{"a": null}', '$.a[1]') IS NULL, JSON_EXTRACT('{"a": 5}', '$.a[1]')`,
				Expected: []sql.Row{{types.MustJSON("null"), nil, true, nil}},
			},
			{
				Query:    `SELECT JSON_CONTAINS_PATH('{"a": null}', 'one', '$.a[1]'), JSON_CONTAINS_PATH('{"a": null}', 'one', '$.a[0]')`,
				Expected: []sql.Row{{false, true}},
			},
		},
	},
	{
		Name: "json_object works on text values from tables",
		Assertions: []ScriptTestAssertion{
			{
				Query: `select JSON_OBJECT(t, t) FROM textt where i = 1;`,
				Expected: []sql.Row{
					{types.MustJSON("{\"first row\": \"first row\"}")},
				},
			},
		},
	},
	{
		Name: "types survive round-trip into tables",
		SetUpScript: []string{
			"CREATE TABLE xy (x bigint primary key, y JSON)",
			`INSERT INTO xy VALUES (0, CAST(CAST(1.2 AS DECIMAL) AS JSON));`,
			`INSERT INTO xy VALUES (1, CAST(CAST(1.2 AS DOUBLE) AS JSON));`,
		},
		Assertions: []ScriptTestAssertion{
			{
				Query: "select x, JSON_TYPE(y) from xy",
				Expected: []sql.Row{
					{0, "DECIMAL"},
					{1, "DOUBLE"},
				},
			},
		},
	},
	{
		Name: "unsigned tinyint is still unsigned after round-trip into table",
		SetUpScript: []string{
			"CREATE TABLE xy (x bigint primary key, y JSON, z tinyint unsigned)",
			`INSERT INTO xy VALUES (0, null, 0);`,
			`INSERT INTO xy select 1, CAST(z AS JSON), 1 from xy;`,
		},
		Assertions: []ScriptTestAssertion{
			{
				Query: "select JSON_TYPE(y) from xy where x = 1;",
				Expected: []sql.Row{
					{"UNSIGNED INTEGER"},
				},
			},
		},
	},
	{
		Name: "large integer values keep precision and ordering in document",
		SetUpScript: []string{
			// Float between two ints
			// Int between two floats

			"CREATE TABLE xy (x bigint primary key, y JSON)",
			`INSERT INTO xy VALUES (0, JSON_ARRAY(9223372036854775807, -9223372036854775807));`,
			`INSERT INTO xy VALUES (1, CAST(9223372036854775807 AS JSON));`,
			`INSERT INTO xy VALUES (2, CAST(-9223372036854775807 AS JSON));`,
			`INSERT INTO xy VALUES (3, JSON_OBJECT("a", 9223372036854775807, "b", -9223372036854775807));`,
		},
		Assertions: []ScriptTestAssertion{
			{
				// According to MySQL JSON type, NUMBER < OBJECT < ARRAY
				Query: "select x, CAST(y as CHAR) from xy order by y",
				Expected: []sql.Row{
					{2, "-9223372036854775807"},
					{1, "9223372036854775807"},
					{3, `{"a": 9223372036854775807, "b": -9223372036854775807}`},
					{0, `[9223372036854775807, -9223372036854775807]`},
				},
			},
		},
	},
	{
		// DATETIME casts and JSON_EXTRACT use MySQL-specific syntax and coercion rules.
		Dialect: "mysql",
		Name:    "JSON date conversion",
		SetUpScript: []string{
			"SET time_zone = '+00:00'",
			"CREATE TABLE json_dates (id INT PRIMARY KEY, doc JSON)",
			`INSERT INTO json_dates VALUES (1, '{"date":"2025-03-19 12:00:00.123456"}'), (2, '"2025-03-19 12:00:00.123456"')`,
			"CREATE TABLE invalid_json_dates (id INT PRIMARY KEY, doc JSON)",
			`INSERT INTO invalid_json_dates VALUES (1, 'true'), (2, 'false'), (3, '0'), (4, '["2025-03-19"]'), (5, '{"date":"2025-03-19"}'), (6, '"not a date"'), (7, '"2025-02-30"')`,
			"CREATE TABLE json_temporal_inputs (id INT PRIMARY KEY, doc JSON)",
			`INSERT INTO json_temporal_inputs VALUES (1, '"2025-03-19"'), (2, '"2025-03-19 12:00:00.123456"')`,
			"CREATE TABLE json_temporal_targets (id INT PRIMARY KEY, d DATE, dt DATETIME(6), ts TIMESTAMP(6))",
			"INSERT INTO json_temporal_targets SELECT id, doc, doc, doc FROM json_temporal_inputs",
		},
		Assertions: []ScriptTestAssertion{
			{
				Query:    `SELECT CAST(JSON_EXTRACT('{"date":"2025-03-19 12:00:00.123456"}', '$.date') AS DATETIME(6)), DAY(JSON_EXTRACT('{"date":"2025-03-19 12:00:00.123456"}', '$.date'))`,
				Expected: []sql.Row{{time.Date(2025, 3, 19, 12, 0, 0, 123456000, time.UTC), int32(19)}},
			},
			{
				Query:    `SELECT CAST(JSON_UNQUOTE(JSON_EXTRACT(doc, '$.date')) AS DATETIME(6)), DAY(JSON_UNQUOTE(JSON_EXTRACT(doc, '$.date'))) FROM json_dates WHERE id = 1`,
				Expected: []sql.Row{{time.Date(2025, 3, 19, 12, 0, 0, 123456000, time.UTC), int32(19)}},
			},
			{
				Query:    `SELECT CAST(JSON_EXTRACT(doc, '$.date') AS DATETIME(6)), DAY(JSON_EXTRACT(doc, '$.date')) FROM json_dates WHERE id = 1`,
				Expected: []sql.Row{{time.Date(2025, 3, 19, 12, 0, 0, 123456000, time.UTC), int32(19)}},
			},
			{
				Query:    `SELECT CAST(doc AS DATE), CAST(doc AS DATETIME(3)), DAY(doc) FROM json_dates WHERE id = 2`,
				Expected: []sql.Row{{time.Date(2025, 3, 19, 0, 0, 0, 0, time.UTC), time.Date(2025, 3, 19, 12, 0, 0, 123000000, time.UTC), int32(19)}},
			},
			{
				Query:    `SELECT CAST(NULL AS DATETIME), DAY(NULL), CAST(JSON_EXTRACT('{}', '$.date') AS DATETIME), DAY(JSON_EXTRACT('{}', '$.date'))`,
				Expected: []sql.Row{{nil, nil, nil, nil}},
			},
			{
				Query:    `SELECT CAST(CAST('null' AS JSON) AS DATETIME), DAY(CAST('null' AS JSON))`,
				Expected: []sql.Row{{nil, nil}}, ExpectedWarning: 1292, ExpectedWarningsCount: 2,
			},
			{
				Query:    `SELECT CAST(CAST('20250319' AS JSON) AS DATETIME), DAY(CAST('20250319' AS JSON))`,
				Expected: []sql.Row{{nil, nil}}, ExpectedWarning: 1292, ExpectedWarningsCount: 2,
			},
			{
				Query:    `SELECT CAST(CAST('"2025-03-19 12:00:00junk"' AS JSON) AS DATETIME), DAY(CAST('"2025-03-19 12:00:00junk"' AS JSON))`,
				Expected: []sql.Row{{nil, nil}}, ExpectedWarning: 1292, ExpectedWarningsCount: 2,
			},
			{
				Query: "SELECT id, CAST(doc AS DATETIME(6)), DAY(doc) FROM invalid_json_dates ORDER BY id",
				Expected: []sql.Row{
					{1, nil, nil},
					{2, nil, nil},
					{3, nil, nil},
					{4, nil, nil},
					{5, nil, nil},
					{6, nil, nil},
					{7, nil, nil},
				},
			},
			{
				Query: "SELECT id, d, dt, CAST(ts AS DATETIME(6)) FROM json_temporal_targets ORDER BY id",
				Expected: []sql.Row{
					{1, time.Date(2025, 3, 19, 0, 0, 0, 0, time.UTC), time.Date(2025, 3, 19, 0, 0, 0, 0, time.UTC), time.Date(2025, 3, 19, 0, 0, 0, 0, time.UTC)},
					{2, time.Date(2025, 3, 19, 0, 0, 0, 0, time.UTC), time.Date(2025, 3, 19, 12, 0, 0, 123456000, time.UTC), time.Date(2025, 3, 19, 12, 0, 0, 123456000, time.UTC)},
				},
			},
		},
	},
	{
		// JSON_EXTRACT and DATETIME casts exercise MySQL JSON coercion rules.
		Dialect: "mysql",
		Name:    "JSON datetime parsing",
		SetUpScript: []string{
			"SET time_zone = '+00:00'",
			"CREATE TABLE json_datetime_parsing (id INT PRIMARY KEY, doc JSON)",
			`INSERT INTO json_datetime_parsing VALUES (1, '"2025-03-19 12:00:00.1234999"'), (2, '"2025-03-19T12:00:00+01:00"'), (3, '"2025-03-19 12:00:00 junk"'), (4, '"2025-03-19T12:00:00Z"')`,
		},
		Assertions: []ScriptTestAssertion{
			{
				Query: `SELECT CAST(JSON_EXTRACT('{"date":"2025-03-19 12:00:00.1234567"}', '$.date') AS DATETIME(6)), CAST(JSON_EXTRACT('{"date":"2025-03-19 12:00:00.1234999"}', '$.date') AS DATETIME(3)), CAST('2025-03-19 12:00:00.1234567' AS DATETIME(6))`,
				Expected: []sql.Row{{
					time.Date(2025, 3, 19, 12, 0, 0, 123456000, time.UTC),
					time.Date(2025, 3, 19, 12, 0, 0, 123000000, time.UTC),
					time.Date(2025, 3, 19, 12, 0, 0, 123457000, time.UTC),
				}},
			},
			{
				Query: `SELECT CAST(CAST('"2025-03-19 12:00:00.4999999"' AS JSON) AS DATETIME), CAST('2025-03-19 12:00:00.4999999' AS DATETIME), CAST(CAST('"2025-03-19 12:00:00.1234999"' AS JSON) AS DATETIME(3)), CAST('2025-03-19 12:00:00.1234999' AS DATETIME(3))`,
				Expected: []sql.Row{{
					time.Date(2025, 3, 19, 12, 0, 0, 0, time.UTC),
					time.Date(2025, 3, 19, 12, 0, 1, 0, time.UTC),
					time.Date(2025, 3, 19, 12, 0, 0, 123000000, time.UTC),
					time.Date(2025, 3, 19, 12, 0, 0, 124000000, time.UTC),
				}},
			},
			{
				Query: `SELECT CAST(JSON_EXTRACT('{"date":"2025-03-19 23:59:59.9999999"}', '$.date') AS DATETIME(6)), CAST(JSON_EXTRACT('{"date":"2025-03-19 23:59:59.9999999"}', '$.date') AS DATETIME), CAST(JSON_EXTRACT('{"date":"2025-03-19 23:59:59.9999999"}', '$.date') AS DATE), CAST(JSON_EXTRACT('{"date":"2025-03-19 23:59:59.9999999"}', '$.date') AS DATETIME(3))`,
				Expected: []sql.Row{{
					time.Date(2025, 3, 19, 23, 59, 59, 999999000, time.UTC),
					time.Date(2025, 3, 20, 0, 0, 0, 0, time.UTC),
					time.Date(2025, 3, 19, 0, 0, 0, 0, time.UTC),
					time.Date(2025, 3, 20, 0, 0, 0, 0, time.UTC),
				}},
			},
			{
				Query: `SELECT CAST(JSON_EXTRACT('{"date":"2025-03-19T12:00:00.1234567+01:00"}', '$.date') AS DATETIME(6)), DAY(JSON_EXTRACT('{"date":"2025-03-19T12:00:00+01:00"}', '$.date')), CAST(CAST('"2025-03-19 12:00:00-01:00"' AS JSON) AS DATETIME(6))`,
				Expected: []sql.Row{{
					time.Date(2025, 3, 19, 12, 0, 0, 123456000, time.UTC), int32(19),
					time.Date(2025, 3, 19, 12, 0, 0, 0, time.UTC),
				}},
			},
			{
				Query:    `SELECT CAST(JSON_EXTRACT('{"date":"2025-03-19 12:00:00 junk"}', '$.date') AS DATETIME(6)), DAY(JSON_EXTRACT('{"date":"2025-03-19 12:00:00 junk"}', '$.date')), CAST(CAST('"2025-03-19 12:00:00 +01:00"' AS JSON) AS DATETIME(6)), CAST(CAST('"2025-03-19 12:00:00+01:00junk"' AS JSON) AS DATETIME(6))`,
				Expected: []sql.Row{{nil, nil, nil, nil}},
			},
			{
				Query:    `SELECT CAST(JSON_EXTRACT('{"date":"2025-03-19T12:00:00Z"}', '$.date') AS DATETIME(6)), DAY(JSON_EXTRACT('{"date":"2025-03-19T12:00:00Z"}', '$.date')), CAST('2025-03-19T12:00:00Z' AS DATETIME(6)), DATE_FORMAT(CAST('2025-03-19T12:00:00+01:00' AS DATETIME(6)), '%Y-%m-%d %H:%i:%s')`,
				Expected: []sql.Row{{nil, nil, time.Date(2025, 3, 19, 12, 0, 0, 0, time.UTC), "2025-03-19 11:00:00"}},
			},
			{
				Query: `SELECT CAST(CAST('"2025-03-19 12:00:00+14:00"' AS JSON) AS DATETIME(6)), CAST(CAST('"2025-03-19 12:00:00-14:00"' AS JSON) AS DATETIME(6))`,
				Expected: []sql.Row{{
					time.Date(2025, 3, 19, 12, 0, 0, 0, time.UTC),
					time.Date(2025, 3, 19, 12, 0, 0, 0, time.UTC),
				}},
			},
			{
				Query:    `SELECT CAST(CAST('"2025-03-19 12:00:00+14:01"' AS JSON) AS DATETIME(6)), CAST(CAST('"2025-03-19 12:00:00-00:00"' AS JSON) AS DATETIME(6)), CAST(CAST('"2025-03-19 12:00:00+0100"' AS JSON) AS DATETIME(6)), CAST(CAST('"2025-03-19 12:00:00+13:60"' AS JSON) AS DATETIME(6)), CAST(CAST('"2025-03-19 12:00+01:00"' AS JSON) AS DATETIME(6))`,
				Expected: []sql.Row{{nil, nil, nil, nil, nil}},
			},
			{
				Query: `SELECT CAST(CAST('"2025-03-19 12:00:00 "' AS JSON) AS DATETIME(6)), CAST(CAST('"2025-03-19 12:00:00+01:00 "' AS JSON) AS DATETIME(6))`,
				Expected: []sql.Row{{
					time.Date(2025, 3, 19, 12, 0, 0, 0, time.UTC),
					time.Date(2025, 3, 19, 12, 0, 0, 0, time.UTC),
				}},
			},
			{
				Query: "SELECT id, CAST(doc AS DATETIME(6)), CAST(doc AS DATETIME(3)), DAY(doc) FROM json_datetime_parsing ORDER BY id",
				Expected: []sql.Row{
					{1, time.Date(2025, 3, 19, 12, 0, 0, 123499000, time.UTC), time.Date(2025, 3, 19, 12, 0, 0, 123000000, time.UTC), int32(19)},
					{2, time.Date(2025, 3, 19, 12, 0, 0, 0, time.UTC), time.Date(2025, 3, 19, 12, 0, 0, 0, time.UTC), int32(19)},
					{3, nil, nil, nil},
					{4, nil, nil, nil},
				},
			},
		},
	},
	{
		Name:    "JSON update and merge functions leave their arguments unchanged",
		Dialect: "mysql",
		SetUpScript: []string{
			"CREATE TABLE json_args (pk int primary key, a json)",
			"INSERT INTO json_args VALUES (1, '[1, 2, 3]'), (2, '[1, 2, 3]')",
			"SET @j = JSON_ARRAY(1, 2, 3)",
		},
		Assertions: []ScriptTestAssertion{
			{
				Query:    "WITH c AS (SELECT JSON_ARRAY(1, 2, 3) a) SELECT JSON_SET('[]', '$', a, '$[0]', 42), a FROM c",
				Expected: []sql.Row{{types.MustJSON("[42, 2, 3]"), types.MustJSON("[1, 2, 3]")}},
			},
			{
				Query:    "WITH c AS (SELECT JSON_ARRAY(1, 2) a) SELECT JSON_SET('{}', '$.x', a, '$.y', a, '$.x[0]', 7, '$.y[1]', 8), a FROM c",
				Expected: []sql.Row{{types.MustJSON(`{"x": [7, 2], "y": [1, 8]}`), types.MustJSON("[1, 2]")}},
			},
			{
				Query:    "WITH c AS (SELECT JSON_ARRAY(1, 2, 3) a) SELECT JSON_REPLACE('[]', '$', a, '$[0]', 42), a FROM c",
				Expected: []sql.Row{{types.MustJSON("[42, 2, 3]"), types.MustJSON("[1, 2, 3]")}},
			},
			{
				Query:    "WITH c AS (SELECT JSON_ARRAY(1, 2, 3) a) SELECT JSON_INSERT('1', '$[1]', a, '$[1][2][1]', 7), a FROM c",
				Expected: []sql.Row{{types.MustJSON("[1, [1, 2, [3, 7]]]"), types.MustJSON("[1, 2, 3]")}},
			},
			{
				Query:    "WITH c AS (SELECT JSON_ARRAY(1, 2, 3) a) SELECT JSON_ARRAY_APPEND('[]', '$', a, '$[0][0]', 7), a FROM c",
				Expected: []sql.Row{{types.MustJSON("[[[1, 7], 2, 3]]"), types.MustJSON("[1, 2, 3]")}},
			},
			{
				Query:    "WITH c AS (SELECT JSON_ARRAY(JSON_ARRAY(1), 2) a) SELECT JSON_ARRAY_INSERT('[42]', '$[0]', a, '$[0][0][0]', 7), a FROM c",
				Expected: []sql.Row{{types.MustJSON("[[[7, 1], 2], 42]"), types.MustJSON("[[1], 2]")}},
			},
			{
				Query:    "WITH c AS (SELECT JSON_ARRAY(1, 2, 3) a) SELECT JSON_SET(a, '$[0]', 42), JSON_REMOVE(a, '$[1]'), a FROM c",
				Expected: []sql.Row{{types.MustJSON("[42, 2, 3]"), types.MustJSON("[1, 3]"), types.MustJSON("[1, 2, 3]")}},
			},
			{
				Query: "SELECT pk, JSON_SET('[]', '$', a, '$[0]', 42), JSON_ARRAY_APPEND(a, '$', pk) FROM json_args ORDER BY pk",
				Expected: []sql.Row{
					{1, types.MustJSON("[42, 2, 3]"), types.MustJSON("[1, 2, 3, 1]")},
					{2, types.MustJSON("[42, 2, 3]"), types.MustJSON("[1, 2, 3, 2]")},
				},
			},
			{
				Query: "SELECT pk, a FROM json_args ORDER BY pk",
				Expected: []sql.Row{
					{1, types.MustJSON("[1, 2, 3]")},
					{2, types.MustJSON("[1, 2, 3]")},
				},
			},
			{
				Query:    "SELECT JSON_SET('[]', '$', CAST(@j AS JSON), '$[0]', 42)",
				Expected: []sql.Row{{types.MustJSON("[42, 2, 3]")}},
			},
			{
				Query:    "SELECT CAST(@j AS JSON)",
				Expected: []sql.Row{{types.MustJSON("[1, 2, 3]")}},
			},
			{
				Query:    `WITH c AS (SELECT JSON_OBJECT('a', JSON_OBJECT('b', 1)) m) SELECT JSON_MERGE_PATCH('{}', m, '{"a": {"c": 2}}'), m FROM c`,
				Expected: []sql.Row{{types.MustJSON(`{"a": {"b": 1, "c": 2}}`), types.MustJSON(`{"a": {"b": 1}}`)}},
			},
			{
				Query:    `WITH c AS (SELECT JSON_OBJECT('a', JSON_OBJECT('b', 1)) m) SELECT JSON_MERGE_PATCH(m, '{"a": {"b": null}}'), m FROM c`,
				Expected: []sql.Row{{types.MustJSON(`{"a": {}}`), types.MustJSON(`{"a": {"b": 1}}`)}},
			},
			{
				Query:    `WITH c AS (SELECT JSON_OBJECT('a', JSON_OBJECT('b', 1)) m) SELECT JSON_MERGE_PRESERVE('{}', m, '{"a": {"c": 2}}'), m FROM c`,
				Expected: []sql.Row{{types.MustJSON(`{"a": {"b": 1, "c": 2}}`), types.MustJSON(`{"a": {"b": 1}}`)}},
			},
			{
				Query:    `WITH c AS (SELECT JSON_OBJECT('a', JSON_ARRAY(1)) m) SELECT JSON_MERGE_PRESERVE('{}', m, m, '{"a": [2]}'), m FROM c`,
				Expected: []sql.Row{{types.MustJSON(`{"a": [1, 1, 2]}`), types.MustJSON(`{"a": [1]}`)}},
			},
			{
				Query:    `WITH c AS (SELECT JSON_OBJECT('a', JSON_OBJECT('b', 1)) m) SELECT JSON_MERGE('{}', m, '{"a": {"c": 2}}'), m FROM c`,
				Expected: []sql.Row{{types.MustJSON(`{"a": {"b": 1, "c": 2}}`), types.MustJSON(`{"a": {"b": 1}}`)}},
			},
			{
				// The first document isn't copied, so the values in it keep their types.
				Query:    `SELECT CAST(JSON_SET(JSON_OBJECT('a', CAST(1.5 AS DECIMAL(2,1))), '$.b', 1) AS CHAR), CAST(JSON_MERGE_PATCH(JSON_OBJECT('a', CAST(1.5 AS DECIMAL(2,1))), '{"b": 1}') AS CHAR), CAST(JSON_MERGE_PRESERVE(JSON_OBJECT('a', CAST(1.5 AS DECIMAL(2,1))), '{"b": 1}') AS CHAR)`,
				Expected: []sql.Row{{`{"a": 1.5, "b": 1}`, `{"a": 1.5, "b": 1}`, `{"a": 1.5, "b": 1}`}},
			},
		},
	},
	{
		Name: "json_object preserves types",
		Assertions: []ScriptTestAssertion{
			{
				Query: `select JSON_TYPE(JSON_EXTRACT(JSON_OBJECT('a', CAST(12.34 AS DECIMAL(4, 2))), "$.a"));`,
				Expected: []sql.Row{
					{"DECIMAL"},
				},
			},
			{
				Query: `select JSON_TYPE(JSON_EXTRACT(JSON_OBJECT('a', CAST(12 AS UNSIGNED)), "$.a"));`,
				Expected: []sql.Row{
					{"UNSIGNED INTEGER"},
				},
			},
		},
	},
	{
		Name: "json_object preserves escaped characters in key and values",
		Assertions: []ScriptTestAssertion{
			{
				Query: `select cast(JSON_OBJECT('key"with"quotes\n','3"\\') as char);`,
				Expected: []sql.Row{
					{`{"key\"with\"quotes\n": "3\"\\"}`},
				},
			},
		},
	},
	{
		Name: "json conversion works with escaped characters",
		Assertions: []ScriptTestAssertion{
			{
				Query: `SELECT CAST(CAST(JSON_OBJECT('key"with"quotes', 1) as CHAR) as JSON);`,
				Expected: []sql.Row{
					{`{"key\"with\"quotes": 1}`},
				},
			},
		},
	},
	{
		Name: "json_object with escaped k:v pairs from table",
		SetUpScript: []string{
			`CREATE TABLE IF NOT EXISTS textt_7998 (t text);`,
			`INSERT INTO textt_7998 VALUES ('first row\n\\'), ('second row"');`,
		},
		Assertions: []ScriptTestAssertion{
			{
				Query: `SELECT JSON_OBJECT(t, t) FROM textt_7998;`,
				Expected: []sql.Row{
					{types.MustJSON(`{"first row\n\\": "first row\n\\"}`)},
					{types.MustJSON(`{"second row\"": "second row\""}`)},
				},
			},
		},
	},
	{
		Name: "json_value rejects an invalid coercion type",
		Assertions: []ScriptTestAssertion{
			{
				Query:          `select json_value('{"a": 1}', '$.a', 'bogus')`,
				ExpectedErrStr: "invalid type for json_value: bogus",
			},
			{
				Query:          `select json_value('{"a": 1}', '$.a', NULL)`,
				ExpectedErrStr: "invalid type for json_value: NULL",
			},
			{
				Query:          `select json_value(NULL, NULL, NULL)`,
				ExpectedErrStr: "invalid type for json_value: NULL",
			},
		},
	},
	{
		Name: "json_value preserves types",
		Assertions: []ScriptTestAssertion{
			{
				Query:       `select json_value(cast(12.34 as decimal), '$', 'json')`,
				ExpectedErr: sql.ErrInvalidJSONArgument,
			},
			{
				Query: `select json_type(json_value(cast(cast(12.34 as decimal) as json), '$', 'json'))`,
				Expected: []sql.Row{
					{"DECIMAL"},
				},
			},
			{
				Query: `select json_type(json_value(cast(cast(12 as unsigned) as json), '$', 'json'))`,
				Expected: []sql.Row{
					{"UNSIGNED INTEGER"},
				},
			},
		},
	},
	{
		Name: "json_value",
		SetUpScript: []string{
			"CREATE TABLE xy (x bigint primary key, y JSON)",
			`INSERT INTO xy VALUES (0, CAST('["a", "b"]' AS JSON)), (1, CAST('["a", "b", "c", "d"]' AS JSON));`,
			`INSERT INTO xy VALUES (2, CAST('{"a": [{"b": 1}, {"c": 2}]}' AS JSON)), (3, CAST('{"a": {"b": ["c","d"]}}' AS JSON)), (4,NULL);`,
		},
		Assertions: []ScriptTestAssertion{
			{
				Query: `select json_value(y, '$.a', 'json') from xy`,
				Expected: []sql.Row{
					{nil},
					{nil},
					{types.MustJSON("[{\"b\": 1}, {\"c\": 2}]")},
					{types.MustJSON("{\"b\": [\"c\",\"d\"]}")},
					{nil},
				},
			},
			{
				Query: `select json_value(y, '$.a[0].b', 'signed') from xy where x = 2`,
				Expected: []sql.Row{
					{int64(1)},
				},
			},
			{
				Query: `select json_value(y, '$.a[0].b') from xy where x = 2`,
				Expected: []sql.Row{
					{"1"},
				},
			},
			{
				Query: `select json_value(y, '$.a.b', 'signed') from xy where x = 2`,
				Expected: []sql.Row{
					{nil},
				},
			},
			{
				Query: `select json_value('{"a": []}', '$.a', 'json')`,
				Expected: []sql.Row{
					{types.MustJSON("[]")},
				},
			},
		},
	},
	{
		Dialect: "mysql",
		Name:    "left and right convert non-string arguments to text",
		SetUpScript: []string{
			"CREATE TABLE r (id INT PRIMARY KEY, t TINYINT, i INT, j JSON)",
			`INSERT INTO r VALUES (1, 127, 2147483647, '{"a": 1}'), (2, -5, -5, '[10, 20]')`,
		},
		Assertions: []ScriptTestAssertion{
			{
				Query:    `select left(105, 2), right(105, 2), left(1.5, 2), right(-123, 3)`,
				Expected: []sql.Row{{"10", "05", "1.", "123"}},
			},
			{
				Query:    `select id, left(t, 2), right(i, 2) from r order by id`,
				Expected: []sql.Row{{1, "12", "47"}, {2, "-5", "-5"}},
			},
			{
				Query:    `select id, left(j, 2), right(j, 2) from r order by id`,
				Expected: []sql.Row{{1, `{"`, "1}"}, {2, "[1", "0]"}},
			},
			{
				Query:    `select left(json_object('a', 1), 3), right(json_object('a', 1), 3)`,
				Expected: []sql.Row{{`{"a`, ` 1}`}},
			},
		},
	},
	{
		Name: "json_length",
		SetUpScript: []string{
			"CREATE TABLE xy (x bigint primary key, y JSON)",
			`INSERT INTO xy VALUES (0, CAST('["a", "b"]' AS JSON)), (1, CAST('["a", "b", "c", "d"]' AS JSON));`,
			`INSERT INTO xy VALUES (2, CAST('{"a": [{"b": 1}, {"c": 2}]}' AS JSON)), (3, CAST('{"a": {"b": ["c","d"]}}' AS JSON)), (4,NULL);`,
		},
		Assertions: []ScriptTestAssertion{
			{
				Query: `select json_length(y) from xy`,
				Expected: []sql.Row{
					{2},
					{4},
					{1},
					{1},
					{nil},
				},
			},
			{
				Query:          `select json_length(json_extract(x, "$.a")) from xy`,
				ExpectedErrStr: "invalid data type for JSON data in argument 1 to function json_extract; a JSON string or JSON type is required",
			},
			{
				Query: `select json_length(json_extract(y, "$.a")) from xy`,
				Expected: []sql.Row{
					{nil},
					{nil},
					{2},
					{1},
					{nil},
				},
			},
			{
				Query: `select json_length(json_extract(y, "$.a.b")) from xy where x = 3`,
				Expected: []sql.Row{
					{2},
				},
			},
			{
				Query: `select json_length(y, "$.a.b") from xy where x = 3`,
				Expected: []sql.Row{
					{2},
				},
			},
			{
				Query: `select json_length(y, "$.a[0].b") from xy where x = 2`,
				Expected: []sql.Row{
					{1},
				},
			},
			// See https://github.com/dolthub/dolt/issues/11224
			{
				Query: `select json_length(cast('[]' as json))`,
				Expected: []sql.Row{
					{0},
				},
			},
			{
				Query: `select json_length(cast('{}' as json))`,
				Expected: []sql.Row{
					{0},
				},
			},
			{
				Query: `select json_length(cast('null' as json))`,
				Expected: []sql.Row{
					{1},
				},
			},
			{
				Query: `select json_length(cast('{"a": []}' as json), "$.a")`,
				Expected: []sql.Row{
					{0},
				},
			},
		},
	},
	{
		// https://github.com/dolthub/go-mysql-server/issues/1855",
		Name: "JSON_ARRAY properly handles CHAR bind vars",
		SetUpScript: []string{
			"CREATE TABLE `users` (`id` bigint unsigned AUTO_INCREMENT,`name` longtext,`languages` JSON, PRIMARY KEY (`id`))",
			`INSERT INTO users (name, languages) VALUES ('Tom', CAST('["ZH", "EN"]' AS JSON));`,
		},
		Assertions: []ScriptTestAssertion{
			{
				Query: `SELECT * FROM users WHERE JSON_CONTAINS (languages, JSON_ARRAY(?)) ORDER BY users.id LIMIT 1`,
				// CHAR bind vars are converted to VAR_BINARY on the wire path
				Bindings: map[string]sqlparser.Expr{
					"v1": sqlparser.NewStrVal([]byte("ZH")),
				},
				Expected: []sql.Row{{uint64(1), "Tom", types.JSONDocument{Val: []interface{}{"ZH", "EN"}}}},
			},
		},
	},
	{
		Name: "JSON_ARRAYAGG on one column",
		SetUpScript: []string{
			"create table t (o_id int primary key)",
			"INSERT INTO t VALUES (1),(2)",
		},
		Assertions: []ScriptTestAssertion{
			{
				Query: "SELECT JSON_ARRAYAGG(o_id) FROM (SELECT * FROM t ORDER BY o_id) as sub",
				Expected: []sql.Row{
					{
						types.MustJSON(`[1,2]`),
					},
				},
			},
		},
	},
	{
		Name: "Simple JSON_ARRAYAGG on two columns",
		SetUpScript: []string{
			"create table t (o_id int primary key, attribute longtext)",
			"INSERT INTO t VALUES (1, 'color'), (2, 'fabric')",
		},
		Assertions: []ScriptTestAssertion{
			{
				Query: "SELECT JSON_ARRAYAGG(o_id), JSON_ARRAYAGG(`attribute`) FROM (SELECT * FROM t ORDER BY o_id) as sub;",
				Expected: []sql.Row{
					{
						types.MustJSON(`[1,2]`),
						types.MustJSON(`["color","fabric"]`),
					},
				},
			},
		},
	},
	{
		Name: "JSON_ARRAYAGG on column with string values w/ groupby",
		SetUpScript: []string{
			"create table t (o_id int primary key, c0 int, attribute longtext, value longtext)",
			"INSERT INTO t VALUES (1, 2, 'color', 'red'), (2, 2, 'fabric', 'silk')",
		},
		Assertions: []ScriptTestAssertion{
			{
				Query: "SELECT c0, JSON_ARRAYAGG(`attribute`) FROM (SELECT * FROM t ORDER BY o_id) as sub GROUP BY c0",
				Expected: []sql.Row{
					{
						2,
						types.MustJSON(`["color","fabric"]`),
					},
				},
			},
			{
				Query: "SELECT c0, JSON_ARRAYAGG(value) FROM (SELECT * FROM t ORDER BY o_id) as sub GROUP BY c0",
				Expected: []sql.Row{
					{
						2,
						types.MustJSON(`["red","silk"]`),
					},
				},
			},
		},
	},
	{
		Name: "JSON_ARRAYAGG on column with int values w/ groupby",
		SetUpScript: []string{
			"create table t2 (o_id int primary key, val int)",
			"INSERT INTO t2 VALUES (1,1), (2,1), (3,1)",
		},
		Assertions: []ScriptTestAssertion{
			{
				Query: "SELECT val, JSON_ARRAYAGG(o_id) FROM (SELECT * FROM t2 ORDER BY o_id) AS sub GROUP BY val",
				Expected: []sql.Row{
					{
						1,
						types.MustJSON(`[1,2,3]`),
					},
				},
			},
		},
	},
	{
		Name: "JSON_ARRAYAGG on unknown column throws error",
		SetUpScript: []string{
			"create table t2 (o_id int primary key, val int)",
			"INSERT INTO t2 VALUES (1,1), (2,2), (3,3)",
		},
		Assertions: []ScriptTestAssertion{
			{
				Query:       "SELECT o_id, JSON_ARRAYAGG(val2) FROM t2 GROUP BY o_id",
				ExpectedErr: sql.ErrColumnNotFound,
			},
		},
	},
	{
		Name: "JSON_ARRAYAGG on column with no rows returns NULL",
		SetUpScript: []string{
			"create table t2 (o_id int primary key)",
		},
		Assertions: []ScriptTestAssertion{
			{
				Query: "SELECT JSON_ARRAYAGG(o_id) FROM t2",
				Expected: []sql.Row{
					{
						types.MustJSON(`[]`),
					},
				},
			},
		},
	},
	{
		Name: "JSON_ARRAYAGG on row with 1 value, 1 null is fine",
		SetUpScript: []string{
			"create table x(pk int primary key, c1 int)",
			"INSERT INTO x VALUES (1,NULL)",
		},
		Assertions: []ScriptTestAssertion{
			{
				Query: "SELECT pk, JSON_ARRAYAGG(c1) FROM x GROUP BY pk",
				Expected: []sql.Row{
					{1, types.MustJSON(`[null]`)},
				},
			},
			{
				Query: "SELECT JSON_ARRAYAGG(c1) FROM x",
				Expected: []sql.Row{
					{types.MustJSON(`[null]`)},
				},
			},
		},
	},
	{
		Name: "JSON_ARRAYAGG and group by use the same field.",
		SetUpScript: []string{
			"create table x(pk int primary key, c1 int)",
			"INSERT INTO x VALUES (1, 1)",
			"INSERT INTO x VALUES (2, 1)",
			"INSERT INTO x VALUES (3, 3)",
			"INSERT INTO x VALUES (4, 3)",
			"INSERT INTO x VALUES (5, 5)",
		},
		Assertions: []ScriptTestAssertion{
			{
				Query: "SELECT JSON_ARRAYAGG(pk) FROM (SELECT * FROM x ORDER BY pk) as sub GROUP BY c1",
				Expected: []sql.Row{
					{types.MustJSON(`[1,2]`)},
					{types.MustJSON(`[3,4]`)},
					{types.MustJSON(`[5]`)},
				},
			},
		},
	},
	{
		Name: "JSON_ARRAGG with simple and nested json objects.",
		SetUpScript: []string{
			"create table j(pk int primary key, field JSON)",
			`INSERT INTO j VALUES(1, '{"key1": {"key": "value"}}')`,
			`INSERT INTO j VALUES(2, '{"key1": "value1", "key2": "value2"}')`,
			`INSERT INTO j VALUES(3, '{"key1": {"key": [2,3]}}')`,
			`INSERT INTO j VALUES(4, '["a", 1]')`,
		},
		Assertions: []ScriptTestAssertion{
			{
				Query: "SELECT pk, JSON_ARRAYAGG(field) FROM (SELECT * FROM j ORDER BY pk) as sub GROUP BY pk, field ORDER BY pk",
				Expected: []sql.Row{
					{1, types.MustJSON(`[{"key1": {"key": "value"}}]`)},
					{2, types.MustJSON(`[{"key1": "value1", "key2": "value2"}]`)},
					{3, types.MustJSON(`[{"key1":{"key":[2,3]}}]`)},
					{4, types.MustJSON(`[["a",1]]`)},
				},
			},
		},
	},
	{
		Name: "Simple JSON_OBJECTAGG with GROUP BY",
		SetUpScript: []string{
			"create table t2 (o_id int primary key, val int)",
			"INSERT INTO t2 VALUES (1,1), (2,1), (3,1)",
		},
		Assertions: []ScriptTestAssertion{
			{
				Query: "SELECT JSON_OBJECTAGG(val, o_id) FROM (SELECT * FROM t2 ORDER BY o_id) as sub GROUP BY val",
				Expected: []sql.Row{
					{types.MustJSON(`{"1": 3}`)},
				},
			},
		},
	},
	{
		Name: "More complex JSON_OBJECTAGG WITH GROUP BY",
		SetUpScript: []string{
			"create table t (o_id int primary key, c0 int, attribute longtext, value longtext)",
			"INSERT INTO t VALUES (1, 2, 'color', 'red'), (2, 2, 'fabric', 'silk')",
			"INSERT INTO t VALUES (3, 3, 'color', 'green'), (4, 3, 'shape', 'square')",
		},
		Assertions: []ScriptTestAssertion{
			{
				Query: "SELECT c0, JSON_OBJECTAGG(`attribute`, value) FROM (SELECT * FROM t ORDER BY o_id) as sub GROUP BY c0",
				Expected: []sql.Row{
					{2, types.MustJSON(`{"color": "red", "fabric": "silk"}`)},
					{3, types.MustJSON(`{"color": "green", "shape": "square"}`)},
				},
			},
			{
				Query: `SELECT c0, JSON_OBJECTAGG(c0, value) FROM (SELECT * FROM t ORDER BY o_id) as sub GROUP BY c0`,
				Expected: []sql.Row{
					{2, types.MustJSON(`{"2": "silk"}`)},
					{3, types.MustJSON(`{"3": "square"}`)},
				},
			},
		},
	},
	{
		Name: "3 column table that uses JSON_OBJECTAGG without groupby",
		SetUpScript: []string{
			"create table t (o_id int primary key, c0 int, attribute longtext, value longtext)",
			"INSERT INTO t VALUES (1, 2, 'color', 'red'), (2, 2, 'fabric', 'silk')",
			"INSERT INTO t VALUES (3, 3, 'color', 'green'), (4, 3, 'shape', 'square')",
		},
		Assertions: []ScriptTestAssertion{
			{
				Query: `select JSON_OBJECTAGG(c0, value) from (SELECT * FROM t ORDER BY o_id) as sub`,
				Expected: []sql.Row{
					{types.MustJSON(`{"2": "silk", "3": "square"}`)},
				},
			},
			{
				Query: "select JSON_OBJECTAGG(`attribute`, value) from (SELECT * FROM t ORDER BY o_id) as sub",
				Expected: []sql.Row{
					{types.MustJSON(`{"color": "green", "fabric": "silk", "shape": "square"}`)},
				},
			},
		},
	},
	{
		Name: "JSON_OBJECTAGG and null values",
		SetUpScript: []string{
			`create table test (pk int primary key, val longtext)`,
			`insert into test values (1, NULL)`,
		},
		Assertions: []ScriptTestAssertion{
			{
				Query: `SELECT JSON_OBJECTAGG(pk, val) from test`,
				Expected: []sql.Row{
					{types.MustJSON(`{"1": null}`)},
				},
			},
		},
	},
	{
		Name: "JSON_OBJECTAGG and nested json values",
		SetUpScript: []string{
			"create table j(pk int primary key, c0 int, val JSON)",
			`INSERT INTO j VALUES(1, 1, '{"key1": "value1", "key2": "value2"}')`,
			`INSERT INTO j VALUES(2, 1, '{"key1": {"key": [2,3]}}')`,
			`INSERT INTO j VALUES(3, 2, '["a", 1]')`,
		},
		Assertions: []ScriptTestAssertion{
			{
				Query: `SELECT JSON_OBJECTAGG(c0, val) from (SELECT * FROM j ORDER BY pk) as sub`,
				Expected: []sql.Row{
					{types.MustJSON(`{"1": {"key1": {"key": [2, 3]}}, "2": ["a", 1]}`)},
				},
			},
		},
	},
	{
		Name: "JSON_OBJECTAGG correctly returns null when no rows are present",
		SetUpScript: []string{
			`create table test (pk int primary key, val longtext)`,
		},
		Assertions: []ScriptTestAssertion{
			{
				Query: `SELECT JSON_OBJECTAGG(pk, val) from test`,
				Expected: []sql.Row{
					{nil},
				},
			},
		},
	},
	{
		Name: "JSON_OBJECTAGG handles errors appropriately",
		SetUpScript: []string{
			`create table test (pk int primary key, c0 int, val longtext)`,
			`insert into test values (1, 1, NULL)`,
			`insert into test values (2, NULL, 1)`, // NULL keys are not allowed in JSON_OBJECTAGG
		},
		Assertions: []ScriptTestAssertion{
			{
				Query:       `SELECT JSON_OBJECTAGG(c0, notval) from test`,
				ExpectedErr: sql.ErrColumnNotFound,
			},
			{
				Query:       `SELECT JSON_OBJECTAGG(notpk, val) from test`,
				ExpectedErr: sql.ErrColumnNotFound,
			},
			{
				Query:       `SELECT JSON_OBJECTAGG(c0, val) from nottest`,
				ExpectedErr: sql.ErrTableNotFound,
			},
			{
				Query:       `SELECT JSON_OBJECTAGG(c0, val, 'badarg') from test`,
				ExpectedErr: sql.ErrInvalidArgumentNumber,
			},
			{
				Query:       `SELECT JSON_OBJECTAGG(c0, val, badarg) from test`,
				ExpectedErr: sql.ErrColumnNotFound,
			},
			{
				Query:       `SELECT JSON_OBJECTAGG(c0) from test`,
				ExpectedErr: sql.ErrInvalidArgumentNumber,
			},
			{
				Query:       `SELECT JSON_OBJECTAGG(c0, val) from test`,
				ExpectedErr: sql.ErrJSONObjectAggNullKey,
			},
		},
	},
	{
		Name: "JSON -> and ->> operator support",
		SetUpScript: []string{
			"create table t (pk int primary key, col1 JSON, col2 JSON);",
			`insert into t values (1, JSON_OBJECT('key1', 1, 'key2', '"abc"'), JSON_ARRAY(3,10,5,17,"z"));`,
			`insert into t values (2, JSON_OBJECT('key1', 100, 'key2', 'ghi'), JSON_ARRAY(3,10,5,17,JSON_ARRAY(22,"y",66)));`,
			`CREATE TABLE t2 (i INT PRIMARY KEY, j JSON);`,
			`INSERT INTO t2 VALUES (0, '{"a": "123", "outer": {"inner": 456}}');`,
		},
		Assertions: []ScriptTestAssertion{
			{
				Query:    `select col1->'$.key1' from t;`,
				Expected: []sql.Row{{types.MustJSON("1")}, {types.MustJSON("100")}},
			},
			{
				Query: `select col1->'$.key2' from t;`,
				Expected: []sql.Row{
					{types.JSONDocument{Val: "\"abc\""}},
					{types.JSONDocument{Val: "ghi"}},
				},
			},
			{
				Query:    `select col1->>'$.key2' from t;`,
				Expected: []sql.Row{{"\"abc\""}, {"ghi"}},
			},
			{
				Query:    `select pk, col1 from t where col1->'$.key1' = 1;`,
				Expected: []sql.Row{{1, types.MustJSON(`{"key1":1, "key2":"\"abc\""}`)}},
			},
			{
				Query:    `select pk, col1 from t where col1->>'$.key2' = '"abc"';`,
				Expected: []sql.Row{{1, types.MustJSON(`{"key1":1, "key2":"\"abc\""}`)}},
			},
			{
				Query:    `select * from t where col1->>'$.key2' = 'def';`,
				Expected: []sql.Row{},
			},
			{
				Query:    `SELECT col2->"$[3]", col2->>"$[3]" FROM t;`,
				Expected: []sql.Row{{types.MustJSON("17"), "17"}, {types.MustJSON("17"), "17"}},
			},
			{
				Query:    `SELECT col2->"$[4]", col2->>"$[4]" FROM t where pk=1;`,
				Expected: []sql.Row{{types.MustJSON("\"z\""), "z"}},
			},
			{
				// TODO: JSON_Extract doesn't seem able to handle a JSON path expression that references a nested array
				//       This errors with "object is not Slice"
				Skip:     true,
				Query:    `SELECT col2->>"$[3]", col2->>"$[4][0]" FROM t;`,
				Expected: []sql.Row{{17, 44}, {17, "y"}},
			},
			{
				Query:    `SELECT k->"$.inner" from (SELECT j->"$.outer" AS k FROM t2) sq;`,
				Expected: []sql.Row{{types.MustJSON("456")}},
			},
		},
	},
	// from https://dev.mysql.com/doc/refman/8.0/en/json.html#json-converting-between-types:~:text=information%20and%20examples.-,Comparison%20and%20Ordering%20of%20JSON%20Values,-JSON%20values%20can
	{
		Name: "json is ordered correctly",
		SetUpScript: []string{
			"create table t (pk int primary key, col1 json);",
			"insert into t values (1, null);",
			"insert into t values (2, '{}');",
			"insert into t values (3, (select json_extract('{\"a\": null}', '$.a')));",
			"insert into t values (4, 0);",
		},
		Assertions: []ScriptTestAssertion{
			{
				Query: "select * from t order by col1 asc;",
				Expected: []sql.Row{
					{1, nil},
					{3, types.MustJSON("null")},
					{4, types.MustJSON("0")},
					{2, types.MustJSON("{}")},
				},
			},
			{
				Query: "select * from t order by col1 desc;",
				Expected: []sql.Row{
					{2, types.MustJSON("{}")},
					{4, types.MustJSON("0")},
					{3, types.MustJSON("null")},
					{1, nil},
				},
			},
		},
	},
	// https://github.com/dolthub/dolt/issues/7196
	{
		Name: "Test consistent JSON object comparisons",
		SetUpScript: []string{
			"SET @ROCK = JSON_OBJECT('a', 2e0, 'b', 1e0)",
			"SET @PAPER = JSON_OBJECT('b', 2e0, 'c', 1e0)",
			"SET @SCISSORS = JSON_OBJECT('c', 2e0, 'a', 1e0)",
		},
		Assertions: []ScriptTestAssertion{
			// JSON object ordering is implementation-defined; these expectations use Dolt's ordering.
			{
				Query:    "SELECT CAST(@ROCK AS JSON) < CAST(@PAPER AS JSON)",
				Expected: []sql.Row{{false}},
			},
			{
				Query:    "SELECT CAST(@PAPER AS JSON) < CAST(@ROCK AS JSON)",
				Expected: []sql.Row{{true}},
			},
			{
				Query:    "SELECT CAST(@PAPER AS JSON) < CAST(@SCISSORS AS JSON)",
				Expected: []sql.Row{{true}},
			},
			{
				Query:    "SELECT CAST(@SCISSORS AS JSON) < CAST(@PAPER AS JSON)",
				Expected: []sql.Row{{false}},
			},
			{
				Query:    "SELECT CAST(@SCISSORS AS JSON) < CAST(@ROCK AS JSON)",
				Expected: []sql.Row{{true}},
			},
			{
				Query:    "SELECT CAST(@ROCK AS JSON) < CAST(@SCISSORS AS JSON)",
				Expected: []sql.Row{{false}},
			},
		},
	},
	{
		// https://github.com/dolthub/dolt/issues/4499
		Name: "json is formatted correctly",
		SetUpScript: []string{
			"create table t (pk int primary key, col1 json);",

			// formatted json
			`insert into t values (1, '{"a": 1, "b": 2}');`,
			// unordered keys with correct spacing
			`insert into t values (2, '{"b": 2, "a": 1}');`,
			// ordered keys with no spacing
			`insert into t values (3, '{"a":1,"b":2}');`,
			// unordered keys with no spacing
			`insert into t values (4, '{"b":2,"a":1}');`,
			// unordered keys with extra spacing
			`insert into t values (5, '{ "b": 2 , "a" : 1 }');`,

			// ordered keys with arrays of primitives without spaces
			`insert into t values (6, '{"a":[1,2,3],"b":[4,5,6]}');`,
			// unordered keys with arrays of primitives without spaces
			`insert into t values (7, '{"b":[4,5,6],"a":[1,2,3]}');`,
			// ordered keys with arrays of primitives with extra spaces
			`insert into t values (8, '{ "a" : [ 1 , 2 , 3 ] , "b" : [ 4 , 5 , 6 ] }');`,
			// unordered keys with arrays of primitives with extra spaces
			`insert into t values (9, '{ "b" : [ 4 , 5 , 6 ] , "a" : [ 1 , 2 , 3 ] }');`,

			// ordered keys with arrays of objects without spaces
			`insert into t values (10, '{"a":[{"a":1},{"b":2}],"b":[{"c":3},{"d":4}]}');`,
			// ordered keys with arrays of objects with extra spaces
			`insert into t values (11, '{ "a" : [ { "a" : 1 } , { "b" : 2 } ] , "b" : [ { "c" : 3 } , { "d" : 4 } ] }');`,
			// unordered keys with arrays of objects without spaces
			`insert into t values (12, '{"b":[{"c":3},{"d":4}],"a":[{"a":1},{"b":2}]}');`,
			// unordered keys with arrays of objects with extra spaces
			`insert into t values (13, '{ "b" : [ { "c" : 3 } , { "d" : 4 } ] , "a" : [ { "a" : 1 } , { "b" : 2 } ] }');`,

			// formatted json with special characters
			`insert into t values (14, '[{"a":"<>&"}]');`,
		},
		Assertions: []ScriptTestAssertion{
			{
				Query: "select pk, cast(col1 as char) from t order by pk asc;",
				Expected: []sql.Row{
					{1, `{"a": 1, "b": 2}`},
					{2, `{"a": 1, "b": 2}`},
					{3, `{"a": 1, "b": 2}`},
					{4, `{"a": 1, "b": 2}`},
					{5, `{"a": 1, "b": 2}`},
					{6, `{"a": [1, 2, 3], "b": [4, 5, 6]}`},
					{7, `{"a": [1, 2, 3], "b": [4, 5, 6]}`},
					{8, `{"a": [1, 2, 3], "b": [4, 5, 6]}`},
					{9, `{"a": [1, 2, 3], "b": [4, 5, 6]}`},
					{10, `{"a": [{"a": 1}, {"b": 2}], "b": [{"c": 3}, {"d": 4}]}`},
					{11, `{"a": [{"a": 1}, {"b": 2}], "b": [{"c": 3}, {"d": 4}]}`},
					{12, `{"a": [{"a": 1}, {"b": 2}], "b": [{"c": 3}, {"d": 4}]}`},
					{13, `{"a": [{"a": 1}, {"b": 2}], "b": [{"c": 3}, {"d": 4}]}`},
					{14, `[{"a": "<>&"}]`},
				},
			},
		},
	},
	{
		Name: "json_extract wildcard misses return sql null and preserve matched values",
		SetUpScript: []string{
			`CREATE TABLE wildcard_docs (id INT PRIMARY KEY, j JSON)`,
			`INSERT INTO wildcard_docs VALUES (1, '[]'), (2, '[{}]'), (3, '[{}, {"email":"x"}]'), (4, '[{"email":null}]'), (5, '[{"email":[]}]'), (6, '[{"email":{}}]'), (7, '{"users":[]}'), (8, '{"users":[{}]}')`,
		},
		Assertions: []ScriptTestAssertion{
			{
				Query:    `SELECT JSON_EXTRACT('[]', '$[*].email')`,
				Expected: []sql.Row{{nil}},
			},
			{
				Query:    `SELECT JSON_EXTRACT('[{}]', '$[*].email') AS extracted, JSON_EXTRACT('[{}]', '$[*].email') IS NULL AS is_sql_null`,
				Expected: []sql.Row{{nil, true}},
			},
			{
				Query: `SELECT id, JSON_EXTRACT(j, '$[*].email'), JSON_EXTRACT(j, '$[*].email') IS NULL FROM wildcard_docs WHERE id <= 6 ORDER BY id`,
				Expected: []sql.Row{
					{1, nil, true},
					{2, nil, true},
					{3, types.MustJSON(`["x"]`), false},
					{4, types.MustJSON(`[null]`), false},
					{5, types.MustJSON(`[[]]`), false},
					{6, types.MustJSON(`[{}]`), false},
				},
			},
			{
				Query:    `SELECT id, JSON_EXTRACT(j, '$.users[*].email'), JSON_EXTRACT(j, '$.users[*].email') IS NULL FROM wildcard_docs WHERE id >= 7 ORDER BY id`,
				Expected: []sql.Row{{7, nil, true}, {8, nil, true}},
			},
			{
				Query:    `SELECT JSON_EXTRACT('[]', '$'), JSON_EXTRACT('{"email":null}', '$.email'), JSON_EXTRACT('{"email":[]}', '$.email'), JSON_EXTRACT('{"email":{}}', '$.email')`,
				Expected: []sql.Row{{types.MustJSON(`[]`), types.MustJSON(`null`), types.MustJSON(`[]`), types.MustJSON(`{}`)}},
			},
			{
				Query:    `SELECT JSON_EXTRACT('[]', '$[4]') IS NULL, JSON_EXTRACT('[{}]', '$[0].email') IS NULL`,
				Expected: []sql.Row{{true, true}},
			},
			{
				Query:    `SELECT JSON_EXTRACT('[{}]', '$[*].email', '$[*].name') IS NULL`,
				Expected: []sql.Row{{true}},
			},
			{
				Query:    `SELECT JSON_EXTRACT('[]', '$[*].email', '$')`,
				Expected: []sql.Row{{types.MustJSON(`[[]]`)}},
			},
			{
				Query:    `SELECT JSON_EXTRACT('[{"email":{}}]', '$[*].email.name') IS NULL`,
				Expected: []sql.Row{{true}},
			},
			{
				Query:    `SELECT JSON_CONTAINS_PATH('[]', 'one', '$[*].email'), JSON_CONTAINS_PATH('[{}]', 'one', '$[*].email'), JSON_CONTAINS_PATH('[{"email":null}]', 'one', '$[*].email')`,
				Expected: []sql.Row{{false, false, true}},
			},
			{
				Query:          `SELECT JSON_EXTRACT('[]', '$[*].email[')`,
				ExpectedErrStr: "failed to extract from expression ''[]''; Invalid JSON path expression. Missing ']'",
			},
		},
	},
	{
		// https://github.com/dolthub/dolt/issues/12107
		Name: "json_extract returns missing keys as sql null and handles json null literals correctly",
		SetUpScript: []string{
			"create table t (pk int primary key, col1 json);",
			"insert into t values (1, '{\"items\": {\"1\": 1, \"2\": 2}}');",
			"insert into t values (2, null);",
			"insert into t values (3, '{}');",
			"insert into t values (4, '{\"items\": null}');",
			"insert into t values (5, (select json_extract('{\"a\": null}', '$.a')));",
		},
		Assertions: []ScriptTestAssertion{
			{
				Query: "select pk, json_extract(col1, '$.items') from t order by pk;",
				Expected: []sql.Row{
					{1, types.MustJSON("{\"1\":1,\"2\":2}")},
					{2, nil},
					{3, nil},
					{4, types.MustJSON("null")},
					{5, nil},
				},
			},
			{
				Query: "select pk, json_extract(col1, '$') from t order by pk;",
				Expected: []sql.Row{
					{1, types.MustJSON("{\"items\": {\"1\": 1, \"2\": 2}}")},
					{2, nil},
					{3, types.MustJSON("{}")},
					{4, types.MustJSON("{\"items\": null}")},
					{5, types.MustJSON("null")},
				},
			},
			{
				Query: "select pk, json_extract(col1, '$.items') is null from t order by pk;",
				Expected: []sql.Row{
					{1, false},
					{2, true},
					{3, true},
					{4, false},
					{5, true},
				},
			},
			{
				Query: "select pk, json_extract(col1, '$.items') <> null from t order by pk;",
				Expected: []sql.Row{
					{1, nil},
					{2, nil},
					{3, nil},
					{4, nil},
					{5, nil},
				},
			},
			{
				Query: "select pk, json_extract(col1, '$.items.*') from t order by pk;",
				Expected: []sql.Row{
					{1, types.MustJSON("[1, 2]")},
					{2, nil},
					{3, nil},
					// The member wildcard matches only objects, so applying it to
					// the JSON null stored at items returns SQL NULL.
					{4, nil},
					{5, nil},
				},
			},
			{
				Query:    "select pk from t where json_extract(col1, '$.items') is null;",
				Expected: []sql.Row{{2}, {3}, {5}},
			},
			{
				Query:    "select pk from t where json_extract(col1, '$.items') <> null;",
				Expected: []sql.Row{},
			},
			{
				Query:    `select json_extract('{"a": 1}', '$.a', '$.nope');`,
				Expected: []sql.Row{{types.MustJSON("[1]")}},
			},
			{
				Query:    `select json_extract('{"a": 1}', '$.nope', '$.a');`,
				Expected: []sql.Row{{types.MustJSON("[1]")}},
			},
			{
				Query:    `select json_extract('{"a": null}', '$.a', '$.nope');`,
				Expected: []sql.Row{{types.MustJSON("[null]")}},
			},
			{
				Query:    `select json_extract('{"a": null}', '$.nope', '$.a');`,
				Expected: []sql.Row{{types.MustJSON("[null]")}},
			},
			{
				Query:    `select json_extract('{"a": 1}', '$.nope', '$.nope2');`,
				Expected: []sql.Row{{nil}},
			},
			{
				Query:    `select json_extract('{"a": 1}', '$.nope');`,
				Expected: []sql.Row{{nil}},
			},
			{
				Query:    `select json_extract('{"a": 1}', '$.nope', '$.nope');`,
				Expected: []sql.Row{{nil}},
			},
			{
				Query:    `select json_extract('{"a": 1}', '$.a', '$.a');`,
				Expected: []sql.Row{{types.MustJSON("[1, 1]")}},
			},
			{
				Query:    `select json_extract('{"a": []}', '$.nope', '$.a');`,
				Expected: []sql.Row{{types.MustJSON("[[]]")}},
			},
			{
				Query:    `select json_extract('{"a": {"b": 2}}', '$.nope', '$.a');`,
				Expected: []sql.Row{{types.MustJSON(`[{"b": 2}]`)}},
			},
			{
				Query:    `select json_extract('{"a": 1}', null, '$.a');`,
				Expected: []sql.Row{{nil}},
			},
			{
				Query:    `select json_extract('{"a": 1}', '$.a', null);`,
				Expected: []sql.Row{{nil}},
			},
			{
				Query:    `select json_extract('5', '$', '$.a');`,
				Expected: []sql.Row{{types.MustJSON("[5]")}},
			},
			{
				Query:    `select json_extract('null', '$', '$.a');`,
				Expected: []sql.Row{{types.MustJSON("[null]")}},
			},
			{
				Query:    `select json_extract('null', '$.a', '$');`,
				Expected: []sql.Row{{types.MustJSON("[null]")}},
			},
		},
	},
	{
		// See https://github.com/dolthub/dolt/issues/11224
		Name: "json_extract member access on a non-object yields SQL NULL",
		Assertions: []ScriptTestAssertion{
			{
				Query:    `select json_extract('{"a":[1,2]}', '$.a.b') is null`,
				Expected: []sql.Row{{true}},
			},
			{
				Query:    `select json_extract('{"a":[1,2]}', '$.a.*') is null`,
				Expected: []sql.Row{{true}},
			},
			{
				Query:    `select json_extract('{"a":5}', '$.a.b') is null`,
				Expected: []sql.Row{{true}},
			},
			{
				Query:    `select json_extract('{"a":5}', '$.a.*') is null`,
				Expected: []sql.Row{{true}},
			},
			{
				Query:    `select json_extract('{"a":null}', '$.a.b') is null`,
				Expected: []sql.Row{{true}},
			},
			{
				Query:    `select json_extract('{"a":[1,2]}', '$.a.b')`,
				Expected: []sql.Row{{nil}},
			},
			{
				Query:    `select json_extract('{"a":{"b":[1,2]}}', '$.a.b')`,
				Expected: []sql.Row{{types.MustJSON("[1, 2]")}},
			},
			{
				Query:    `select json_extract('{"a":[{"b":1}]}', '$.a[0].b')`,
				Expected: []sql.Row{{types.MustJSON("1")}},
			},
			// https://github.com/dolthub/dolt/issues/7905
			{Query: "SELECT JSON_EXTRACT('[{\"a\":1},{\"a\":2}]','$.a'),JSON_VALUE('[{\"a\":1},{\"a\":2}]','$.a'),JSON_EXTRACT('[{\"a\":[{\"b\":1},{\"b\":2}]},{\"a\":[{\"b\":3},{\"b\":4}]}]','$.a.b')", Expected: []sql.Row{{nil, nil, nil}}},
		},
	},
	{
		Name: "test json search",
		SetUpScript: []string{
			`create table t (i int primary key, j json);`,
			`insert into t values (0, '{"a": "abc"}'), (1, '{"b": "abc"}'), (2, '{"c": "abc"}');`,
			`insert into t values (3, '{"d": "def"}'), (4, '{"e": "def"}'), (5, '{"f": "def"}');`,
		},
		Assertions: []ScriptTestAssertion{
			{
				Query: "select i, json_search(j, 'all', 'abc') from t order by i",
				Expected: []sql.Row{
					{0, types.MustJSON(`"$.a"`)},
					{1, types.MustJSON(`"$.b"`)},
					{2, types.MustJSON(`"$.c"`)},
					{3, nil},
					{4, nil},
					{5, nil},
				},
			},
			{
				Query: "select i, json_search(j, 'all', 'def') from t order by i",
				Expected: []sql.Row{
					{0, nil},
					{1, nil},
					{2, nil},
					{3, types.MustJSON(`"$.d"`)},
					{4, types.MustJSON(`"$.e"`)},
					{5, types.MustJSON(`"$.f"`)},
				},
			},
			{
				Query: "select i, json_search(j, 'all', 'abc', '', '$.a', '$.b') from t order by i",
				Expected: []sql.Row{
					{0, types.MustJSON(`"$.a"`)},
					{1, types.MustJSON(`"$.b"`)},
					{2, nil},
					{3, nil},
					{4, nil},
					{5, nil},
				},
			},
		},
	},
	{
		Name: "json_contains_path returns true if the path exists",
		SetUpScript: []string{
			`create table t (pk int primary key, col1 json);`,
			`insert into t values (1, '{"a": 1}');`,
			`insert into t values (2, '{"a": 1, "b": 2, "c": {"d": 4}}');`,
			`insert into t values (3, '{"w": 1, "x": 2, "c": {"d": 4}}');`,
			`insert into t values (4, '{}');`,
			`insert into t values (5, null);`,
		},

		Assertions: []ScriptTestAssertion{
			{
				Query: "select pk, json_contains_path(col1, 'one', '$.a') from t order by pk;",
				Expected: []sql.Row{
					{1, true},
					{2, true},
					{3, false},
					{4, false},
					{5, nil},
				},
			},
			{
				Query: "select pk, json_contains_path(col1, 'one', '$.a', '$.x', '$.c.d') from t order by pk;",
				Expected: []sql.Row{
					{1, true},
					{2, true},
					{3, true},
					{4, false},
					{5, nil},
				},
			},
			{
				Query: "select pk, json_contains_path(col1, 'all', '$.a', '$.x') from t order by pk;",
				Expected: []sql.Row{
					{1, false},
					{2, false},
					{3, false},
					{4, false},
					{5, nil},
				},
			},
			{
				Query: "select pk, json_contains_path(col1, 'all', '$.c.d', '$.x') from t order by pk;",
				Expected: []sql.Row{
					{1, false},
					{2, false},
					{3, true},
					{4, false},
					{5, nil},
				},
			},
			{
				Query:          "select pk, json_contains_path(col1, 'other', '$.c.d', '$.x') from t order by pk;",
				ExpectedErrStr: "The oneOrAll argument to json_contains_path may take these values: 'one' or 'all'",
			},
		},
	},
	{
		Name: "json type value compared with number type value",
		Assertions: []ScriptTestAssertion{
			{
				Query:    "SELECT JSON_EXTRACT('0.4', '$')",
				Expected: []sql.Row{{types.MustJSON(`0.4`)}},
			},
			{
				Query:    "SELECT JSON_EXTRACT('0.4', '$') > 0;",
				Expected: []sql.Row{{true}},
			},
			{
				Query:    "SELECT JSON_EXTRACT('0.4', '$') <= 0;",
				Expected: []sql.Row{{false}},
			}, {
				Query:    "SELECT JSON_EXTRACT('0.4', '$') = 0;",
				Expected: []sql.Row{{false}},
			},
			{
				Query:    "SELECT JSON_EXTRACT('0.4', '$') = 0.4;",
				Expected: []sql.Row{{true}},
			},
		},
	},
	{
		Name: "json bools",
		SetUpScript: []string{
			"create table t (j json);",
			"insert into t values ('{\"x\": true}'), ('{\"x\": false}');",
		},
		Assertions: []ScriptTestAssertion{
			{
				Query: "select j->'$.x' = true from t;",
				Expected: []sql.Row{
					{true},
					{false},
				},
			},
		},
	},
	{
		Name: "json mutations don't modify objects that could be seen by other expressions",
		SetUpScript: []string{
			"create table t (pk int primary key, col1 json);",
			"insert into t values (1, '{}');",
		},
		Assertions: []ScriptTestAssertion{
			{
				Query: "select pk, json_insert(col1, '$.x', 1), json_insert(col1, '$.y', 2) from t order by pk;",
				Expected: []sql.Row{
					{1, types.MustJSON("{\"x\":1}"), types.MustJSON("{\"y\":2}")},
				},
			},
		},
	},
	{
		Name: "Comparisons with JSON values containing non-JSON types",
		SetUpScript: []string{
			"CREATE TABLE test (j json);",
			"insert into test VALUES ('{ \"key\": 1.0 }');",
		},
		Assertions: []ScriptTestAssertion{
			{
				Query:    "select * from test where JSON_OBJECT(\"key\", 0.0) < test.j;",
				Expected: []sql.Row{{types.MustJSON("{\"key\": 1.0}")}},
			},
			{
				Query:    `select * from test where JSON_OBJECT("key", 1.0) = test.j;`,
				Expected: []sql.Row{{types.MustJSON("{\"key\": 1.0}")}},
			},
			{
				Query:    `select * from test where JSON_OBJECT("key", 2.0) > test.j;`,
				Expected: []sql.Row{{types.MustJSON("{\"key\": 1.0}")}},
			},
		},
	},
	{
		Name: "Strings too large to parse as numbers don't parse into JSON",
		SetUpScript: []string{
			"CREATE TABLE test (j json);",
		},
		Assertions: []ScriptTestAssertion{
			{
				Query:          `select CAST('1e1000' AS JSON);`,
				ExpectedErrStr: "Invalid JSON text in argument 1 to function cast_as_json: \"Number too big to be stored in double.\"",
			},
			{
				Query:          `insert into test values ('{"key": -1e1000}');`,
				ExpectedErrStr: "Invalid JSON text: \"Number too big to be stored in double.\"",
			},
			{
				Query:          `select JSON_LENGTH('[1e1000]');`,
				ExpectedErrStr: "Invalid JSON text in argument 1 to function json_length: \"Number too big to be stored in double.\"",
			},
		},
	},
	{
		// https://github.com/dolthub/dolt/issues/12626
		Name: "json_value and json_contains with null or non-string path",
		SetUpScript: []string{
			"create table t (id int primary key, p json, jp varchar(10));",
			"insert into t values (1, '{\"a\":1}', null), (2, '{\"a\":2}', '$.a');",
		},
		Assertions: []ScriptTestAssertion{
			{
				Query:    `select json_value('{"a":1}', null);`,
				Expected: []sql.Row{{nil}},
			},
			{
				Query:    `select id, json_value(p, jp) from t order by id;`,
				Expected: []sql.Row{{1, nil}, {2, "2"}},
			},
			{
				Query:          `select json_value('{"a":1}', 1);`,
				ExpectedErrStr: "Invalid JSON path expression. Path must start with '$', but received: '1'",
			},
			{
				Query:          `select json_value('{"a":1}', 1+1);`,
				ExpectedErrStr: "Invalid JSON path expression. Path must start with '$', but received: '2'",
			},
			{
				Query:    `select json_contains('{"a":1}', '1', null);`,
				Expected: []sql.Row{{nil}},
			},
		},
	},
	{
		// https://github.com/dolthub/dolt/issues/12648
		Name: "JSON_ARRAY_INSERT with member path on non-object document",
		Assertions: []ScriptTestAssertion{
			{
				Query:    `SELECT JSON_ARRAY_INSERT('{"a": 1}', '$.b[0]', -1) AS object_doc`,
				Expected: []sql.Row{{types.MustJSON(`{"a": 1}`)}},
			},
			{
				Query:    `SELECT JSON_ARRAY_INSERT('[1]', '$.b[0]', -1) AS array_doc`,
				Expected: []sql.Row{{types.MustJSON(`[1]`)}},
			},
			{
				Query:    `SELECT JSON_ARRAY_INSERT('1', '$.b[0]', -1) AS scalar_doc`,
				Expected: []sql.Row{{types.MustJSON(`1`)}},
			},
		},
	},
	{
		Name: "MySQL JSON path extraction features",
		SetUpScript: []string{
			"CREATE TABLE jp (id INT PRIMARY KEY, doc JSON)",
			`INSERT INTO jp VALUES
				(1, '{"a": [10, 20, 30, 40], "b": {"c": 1, "d": 2}, "": "empty", "k\\"q": "quote", "k\\\\b": "slash"}'),
				(2, '{"a": 5, "b": null, "c": {"x": {"c": 9}}, "d": []}'),
				(3, '42'),
				(4, '[{"a": 1, "b": 2}, {"c": 3}, null]')`,
		},
		Assertions: []ScriptTestAssertion{
			{
				Query:    `SELECT id, JSON_EXTRACT(doc, '$.a[last]'), JSON_EXTRACT(doc, '$.a[last-1]') FROM jp WHERE id = 1`,
				Expected: []sql.Row{{1, types.MustJSON(`40`), types.MustJSON(`30`)}},
			},
			{
				Query:    `SELECT id, JSON_EXTRACT(doc, '$.a[1 to 2]'), JSON_EXTRACT(doc, '$.a[last-1 to last]') FROM jp WHERE id = 1`,
				Expected: []sql.Row{{1, types.MustJSON(`[20, 30]`), types.MustJSON(`[30, 40]`)}},
			},
			{
				Query:    `SELECT id, JSON_EXTRACT(doc, '$.b.*') FROM jp WHERE id = 1`,
				Expected: []sql.Row{{1, types.MustJSON(`[1, 2]`)}},
			},
			{
				Query:    `SELECT id, JSON_EXTRACT(doc, '$.""'), JSON_EXTRACT(doc, '$."k\\"q"'), JSON_EXTRACT(doc, '$."k\\\\b"') FROM jp WHERE id = 1`,
				Expected: []sql.Row{{1, types.MustJSON(`"empty"`), types.MustJSON(`"quote"`), types.MustJSON(`"slash"`)}},
			},
			{
				Query:    `SELECT id, JSON_EXTRACT(doc, '$**.c') FROM jp WHERE id = 2`,
				Expected: []sql.Row{{2, types.MustJSON(`[{"x": {"c": 9}}, 9]`)}},
			},
			{
				Query:    `SELECT id, JSON_EXTRACT(doc, '$.a[0]'), JSON_EXTRACT(doc, '$.a[1]'), JSON_EXTRACT(doc, '$.b[0]'), JSON_EXTRACT(doc, '$.d[0]') FROM jp WHERE id = 2`,
				Expected: []sql.Row{{2, types.MustJSON(`5`), nil, types.MustJSON(`null`), nil}},
			},
			{
				Query:    `SELECT id, JSON_EXTRACT(doc, '$[0]'), JSON_EXTRACT(doc, '$[last]'), JSON_EXTRACT(doc, '$[0 to 0]'), JSON_EXTRACT(doc, '$[*]') FROM jp WHERE id = 3`,
				Expected: []sql.Row{{3, types.MustJSON(`42`), types.MustJSON(`42`), types.MustJSON(`[42]`), nil}},
			},
			{
				Query:    `SELECT JSON_EXTRACT('[1, 2]', '$**[0]')`,
				Expected: []sql.Row{{types.MustJSON(`[1, 2]`)}},
			},
			{
				Query:          `SELECT JSON_EXTRACT(doc, '$.a[-1]') FROM jp WHERE id = 1`,
				ExpectedErrStr: "failed to extract from expression 'jp.doc'; Invalid JSON path expression. Expected non-negative integer at character 4 of $.a[-1]",
			},
			{
				Query:          `SELECT JSON_EXTRACT(doc, '$.a[2 to 1]') FROM jp WHERE id = 1`,
				ExpectedErrStr: "failed to extract from expression 'jp.doc'; Invalid JSON path expression. Range start cannot be greater than range end in $.a[2 to 1]",
			},
			{
				Query:    `SELECT id, JSON_EXTRACT(doc, '$[*].*') FROM jp WHERE id = 4`,
				Expected: []sql.Row{{4, types.MustJSON(`[1, 2, 3]`)}},
			},
			{
				Query:    `SELECT id, JSON_EXTRACT(doc, '$.*[*]') FROM jp WHERE id = 1`,
				Expected: []sql.Row{{1, types.MustJSON(`[10, 20, 30, 40]`)}},
			},
		},
	},
	{
		// Every expected result here was checked against MySQL 8.4.
		Name: "JSON write functions address the same key as JSON_EXTRACT for escaped paths",
		SetUpScript: []string{
			"CREATE TABLE esc (id INT PRIMARY KEY, doc JSON)",
			`INSERT INTO esc VALUES (1, '{"k\\\\b": "old"}')`,
		},
		Assertions: []ScriptTestAssertion{
			{
				Query:    `SELECT JSON_EXTRACT(JSON_SET('{}', '$."a\\\\b"', 1), '$."a\\\\b"')`,
				Expected: []sql.Row{{types.MustJSON(`1`)}},
			},
			{
				Query:    `SELECT JSON_SET(doc, '$."k\\\\b"', 'new') FROM esc`,
				Expected: []sql.Row{{types.MustJSON(`{"k\\b": "new"}`)}},
			},
			{
				Query:    `SELECT JSON_INSERT(doc, '$."k\\\\b"', 'new') FROM esc`,
				Expected: []sql.Row{{types.MustJSON(`{"k\\b": "old"}`)}},
			},
			{
				Query:    `SELECT JSON_REPLACE(doc, '$."k\\\\b"', 'new') FROM esc`,
				Expected: []sql.Row{{types.MustJSON(`{"k\\b": "new"}`)}},
			},
			{
				Query:    `SELECT JSON_REMOVE(doc, '$."k\\\\b"') FROM esc`,
				Expected: []sql.Row{{types.MustJSON(`{}`)}},
			},
			{
				Query:            `UPDATE esc SET doc = JSON_SET(doc, '$."k\\\\b"', 'new')`,
				SkipResultsCheck: true,
			},
			{
				Query:    `SELECT JSON_EXTRACT(doc, '$."k\\\\b"'), JSON_LENGTH(doc) FROM esc`,
				Expected: []sql.Row{{types.MustJSON(`"new"`), 1}},
			},
			{
				Query:    `SELECT JSON_ARRAY_APPEND('{"k\\\\b": [1]}', '$."k\\\\b"', 2)`,
				Expected: []sql.Row{{types.MustJSON(`{"k\\b": [1, 2]}`)}},
			},
			{
				Query:    `SELECT JSON_ARRAY_INSERT('{"k\\\\b": [1, 3]}', '$."k\\\\b"[1]', 2)`,
				Expected: []sql.Row{{types.MustJSON(`{"k\\b": [1, 2, 3]}`)}},
			},
			{
				Query:    `SELECT JSON_SET('{"k\\"q": "old"}', '$."k\\"q"', 'new')`,
				Expected: []sql.Row{{types.MustJSON(`{"k\"q": "new"}`)}},
			},
			{
				Query:    `SELECT JSON_SET('{"": "old"}', '$.""', 'new')`,
				Expected: []sql.Row{{types.MustJSON(`{"": "new"}`)}},
			},
			{
				Query:    `SELECT JSON_SET('{"a": "old"}', '$."\\u0061"', 'new')`,
				Expected: []sql.Row{{types.MustJSON(`{"a": "new"}`)}},
			},
		},
	},
	{
		// MySQL rejects these paths with ER_INVALID_JSON_PATH (3143).
		Name: "JSON_TABLE reports invalid JSON paths",
		Assertions: []ScriptTestAssertion{
			{
				Query:          `SELECT * FROM JSON_TABLE('{"my-rows": [1, 2]}', '$.my-rows[*]' COLUMNS (v INT PATH '$')) t`,
				ExpectedErrStr: "Invalid JSON path expression. Invalid member name at character 2 of $.my-rows[*]",
			},
			{
				Query:          `SELECT * FROM JSON_TABLE('{"my-key": 5}', '$' COLUMNS (v INT PATH '$.my-key')) t`,
				ExpectedErrStr: "Invalid JSON path expression. Invalid member name at character 2 of $.my-key",
			},
			{
				Query:          `SELECT * FROM JSON_TABLE('{"my-key": 5}', '$' COLUMNS (e INT EXISTS PATH '$.my-key')) t`,
				ExpectedErrStr: "Invalid JSON path expression. Invalid member name at character 2 of $.my-key",
			},
			{
				Query:          `SELECT * FROM JSON_TABLE('{"my-rows": [1, 2]}', '$' COLUMNS (NESTED PATH '$.my-rows[*]' COLUMNS (v INT PATH '$'))) t`,
				ExpectedErrStr: "Invalid JSON path expression. Invalid member name at character 2 of $.my-rows[*]",
			},
		},
	},
	{
		// MySQL accepts the euro sign in an unquoted member name.
		Name: "JSON path with a non-letter Unicode character in an unquoted member name",
		Assertions: []ScriptTestAssertion{
			{
				Query:    "SELECT JSON_EXTRACT('{\"a\u20ac\": 1}', '$.a\u20ac')",
				Expected: []sql.Row{{types.MustJSON(`1`)}},
			},
		},
	},
	{
		// MySQL accepts .* followed directly by ** ($.***.a).
		Name: "JSON path member wildcard followed immediately by ellipsis",
		Assertions: []ScriptTestAssertion{
			{
				Query:    `SELECT JSON_EXTRACT('{"b": {"x": {"a": 99}}}', '$.***.a')`,
				Expected: []sql.Row{{types.MustJSON(`[99]`)}},
			},
			{
				Query:    `SELECT JSON_EXTRACT('{"b": {"a": 99}}', '$.***.a')`,
				Expected: []sql.Row{{types.MustJSON(`[99]`)}},
			},
			{
				Query:    `SELECT JSON_EXTRACT('{"a": 99}', '$.***.a')`,
				Expected: []sql.Row{{nil}},
			},
		},
	},
	{
		// MySQL disables auto-wrapping for JSON_KEYS and rejects wildcards and ranges with error 3149.
		Name: "JSON_KEYS auto-wrap and wildcard handling",
		Assertions: []ScriptTestAssertion{
			{
				Query:    `SELECT JSON_KEYS('{"a": 1}', '$[0]')`,
				Expected: []sql.Row{{nil}},
			},
			{
				Query:    `SELECT JSON_KEYS('{"a": 1}', '$[last]')`,
				Expected: []sql.Row{{nil}},
			},
			{
				Query:    `SELECT JSON_KEYS('{"a": {"x": 1}}', '$.a[0]')`,
				Expected: []sql.Row{{nil}},
			},
			{
				Query:          `SELECT JSON_KEYS('{"a": {"x": 1}}', '$.*')`,
				ExpectedErrStr: "In this situation, path expressions may not contain the * and ** tokens or an array range.",
			},
			{
				Query:          `SELECT JSON_KEYS('[{"x": 1}]', '$[*]')`,
				ExpectedErrStr: "In this situation, path expressions may not contain the * and ** tokens or an array range.",
			},
			{
				Query:          `SELECT JSON_KEYS('{"a": {"x": 1}}', '$**.a')`,
				ExpectedErrStr: "In this situation, path expressions may not contain the * and ** tokens or an array range.",
			},
			{
				Query:          `SELECT JSON_KEYS('[{"x": 1}]', '$[0 to 0]')`,
				ExpectedErrStr: "In this situation, path expressions may not contain the * and ** tokens or an array range.",
			},
		},
	},
	{
		// MySQL rejects wildcards and array ranges in JSON_CONTAINS with error 3149.
		Name: "JSON_CONTAINS rejects wildcard and range paths",
		Assertions: []ScriptTestAssertion{
			{
				Query:          `SELECT JSON_CONTAINS('{"a": 1}', '1', '$.*')`,
				ExpectedErrStr: "In this situation, path expressions may not contain the * and ** tokens or an array range.",
			},
			{
				Query:          `SELECT JSON_CONTAINS('{"a": {"b": 1}}', '1', '$**.b')`,
				ExpectedErrStr: "In this situation, path expressions may not contain the * and ** tokens or an array range.",
			},
			{
				Query:          `SELECT JSON_CONTAINS('[1, 2]', '1', '$[0 to 1]')`,
				ExpectedErrStr: "In this situation, path expressions may not contain the * and ** tokens or an array range.",
			},
		},
	},
	{
		// Multi-path JSON_EXTRACT flattens results from multi-match paths while preserving single-match arrays.
		Name: "JSON_EXTRACT multi-path flattening with wildcards and ranges",
		Assertions: []ScriptTestAssertion{
			{
				Query:    `SELECT JSON_EXTRACT('{"a": [1, 2], "b": 3}', '$.a[*]', '$.b')`,
				Expected: []sql.Row{{types.MustJSON(`[1, 2, 3]`)}},
			},
			{
				Query:    `SELECT JSON_EXTRACT('{"a": [1, 2], "b": [3, 4]}', '$.a[0 to 1]', '$.b[0 to 1]')`,
				Expected: []sql.Row{{types.MustJSON(`[1, 2, 3, 4]`)}},
			},
			{
				Query:    `SELECT JSON_EXTRACT('{"a": [1]}', '$.a[*]', '$.missing')`,
				Expected: []sql.Row{{types.MustJSON(`[1]`)}},
			},
			{
				Query:    `SELECT JSON_EXTRACT('{"a": [1, 2]}', '$.a[*]', '$.a[0]')`,
				Expected: []sql.Row{{types.MustJSON(`[1, 2, 1]`)}},
			},
			{
				Query:    `SELECT JSON_EXTRACT('{"a": [1, 2], "b": 3}', '$.a', '$.b')`,
				Expected: []sql.Row{{types.MustJSON(`[[1, 2], 3]`)}},
			},
		},
	},
	{
		// MySQL unwraps a single wildcard match in JSON_VALUE and returns NULL on multiple matches.
		Name: "JSON_VALUE with wildcard paths",
		Assertions: []ScriptTestAssertion{
			{
				Query:    `SELECT JSON_VALUE('[1]', '$[*]')`,
				Expected: []sql.Row{{"1"}},
			},
			{
				Query:    `SELECT JSON_VALUE('[1, 2]', '$[*]')`,
				Expected: []sql.Row{{nil}},
			},
		},
	},
	{
		// MySQL returns the resolved concrete document path for JSON_SEARCH with **.
		Name: "JSON_SEARCH with ellipsis path",
		Assertions: []ScriptTestAssertion{
			{
				Query:    `SELECT JSON_SEARCH('{"a": {"x": "foo"}, "b": {"x": "bar"}}', 'all', 'foo', NULL, '$**.x')`,
				Expected: []sql.Row{{types.MustJSON(`"$.a.x"`)}},
			},
		},
	},
}
