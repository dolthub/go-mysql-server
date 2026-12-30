// Copyright 2020-2025 Dolthub, Inc.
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

	"github.com/dolthub/vitess/go/mysql"

	"github.com/dolthub/go-mysql-server/sql"
	"github.com/dolthub/go-mysql-server/sql/plan"
	"github.com/dolthub/go-mysql-server/sql/types"
)

var TimeQueryTests = []ScriptTest{
	{
		Name: "interval arithmetic preserves fractional seconds",
		SetUpScript: []string{
			"CREATE TABLE interval_times (id INT PRIMARY KEY, d DATETIME(6), ms DATETIME(3), ts TIMESTAMP(6))",
			"INSERT INTO interval_times VALUES (1, '2026-01-02 12:34:56.527248', '2026-01-02 12:34:56.527', '2026-01-02 12:34:56.527248'), (2, '2026-01-02 12:34:56.527249', NULL, NULL), (3, '2026-01-02 12:34:56.527250', NULL, NULL)",
		},
		Assertions: []ScriptTestAssertion{
			{
				Query:           "SELECT CAST('2026-01-02 12:34:56.527248' AS DATETIME(6)) + INTERVAL 1 MICROSECOND AS plus_one, CAST('2026-01-02 12:34:56.527248' AS DATETIME(6)) - INTERVAL 12 HOUR AS minus_hours",
				Expected:        []sql.Row{{time.Date(2026, 1, 2, 12, 34, 56, 527249000, time.UTC), time.Date(2026, 1, 2, 0, 34, 56, 527248000, time.UTC)}},
				ExpectedColumns: sql.Schema{{Name: "plus_one", Type: types.DatetimeMaxPrecision}, {Name: "minus_hours", Type: types.DatetimeMaxPrecision}},
			},
			{
				Query:           "SELECT d + INTERVAL 1 MICROSECOND AS d6, ms + INTERVAL 1 HOUR AS d3, ts - INTERVAL 12 HOUR AS t6 FROM interval_times WHERE id = 1",
				Expected:        []sql.Row{{time.Date(2026, 1, 2, 12, 34, 56, 527249000, time.UTC), time.Date(2026, 1, 2, 13, 34, 56, 527000000, time.UTC), time.Date(2026, 1, 2, 0, 34, 56, 527248000, time.UTC)}},
				ExpectedColumns: sql.Schema{{Name: "d6", Type: types.DatetimeMaxPrecision}, {Name: "d3", Type: types.MustCreateDatetimeType(types.Datetime.Type(), 3)}, {Name: "t6", Type: types.DatetimeMaxPrecision}},
			},
			{
				Query:    "SELECT id FROM interval_times WHERE d >= CAST('2026-01-02 12:34:56.527248' AS DATETIME(6)) + INTERVAL 1 MICROSECOND AND d < CAST('2026-01-02 12:34:56.527248' AS DATETIME(6)) + INTERVAL 2 MICROSECOND ORDER BY id",
				Expected: []sql.Row{{2}},
			},
			{
				Query:           "SELECT (INTERVAL 1 MICROSECOND + d) - INTERVAL 12 HOUR AS nested FROM interval_times WHERE id = 1",
				Expected:        []sql.Row{{time.Date(2026, 1, 2, 0, 34, 56, 527249000, time.UTC)}},
				ExpectedColumns: sql.Schema{{Name: "nested", Type: types.DatetimeMaxPrecision}},
			},
			{
				Query:           "SELECT CAST('2026-01-02 12:34:56' AS DATETIME) + INTERVAL 1000001 MICROSECOND AS introduced, CAST('2026-01-02 12:34:56' AS DATETIME) + INTERVAL 1 HOUR AS whole",
				Expected:        []sql.Row{{time.Date(2026, 1, 2, 12, 34, 57, 1000, time.UTC), time.Date(2026, 1, 2, 13, 34, 56, 0, time.UTC)}},
				ExpectedColumns: sql.Schema{{Name: "introduced", Type: types.DatetimeMaxPrecision}, {Name: "whole", Type: types.Datetime}},
			},
			{
				Query:    "SELECT ts + INTERVAL 1 MICROSECOND, ms + INTERVAL 1 HOUR FROM interval_times WHERE id = 2",
				Expected: []sql.Row{{nil, nil}},
			},
			{
				Query:    "CREATE TABLE interval_results AS SELECT d + INTERVAL 1 MICROSECOND AS d6, ms + INTERVAL 1 HOUR AS d3 FROM interval_times WHERE id = 1",
				Expected: []sql.Row{{types.NewOkResult(1)}},
			},
			{
				Query:    "SELECT column_name, datetime_precision FROM information_schema.columns WHERE table_name = 'interval_results' ORDER BY column_name",
				Expected: []sql.Row{{"d3", int64(3)}, {"d6", int64(6)}},
			},
			{
				Query:    "SELECT * FROM interval_results",
				Expected: []sql.Row{{time.Date(2026, 1, 2, 12, 34, 56, 527249000, time.UTC), time.Date(2026, 1, 2, 13, 34, 56, 527000000, time.UTC)}},
			},
		},
	},

	{
		// time zone tests the current time set as July 23, 2025 at 9:43:21am America/Phoenix (-7:00) (does not observe
		// daylight savings time so time zone does not change)
		Name:        "time zone tests",
		SetUpScript: []string{},
		Assertions: []ScriptTestAssertion{
			{
				Query:    "set time_zone='UTC'",
				Expected: []sql.Row{{types.NewOkResult(0)}},
			},
			{
				Query:    "select now()",
				Expected: []sql.Row{{time.Date(2025, time.July, 23, 16, 43, 21, 0, time.UTC)}},
			},
			{
				Query:    "set time_zone='-5:00'",
				Expected: []sql.Row{{types.NewOkResult(0)}},
			},
			{
				Query:    "select now()",
				Expected: []sql.Row{{time.Date(2025, time.July, 23, 11, 43, 21, 0, time.UTC)}},
			},
			{
				// doesn't observe daylight savings time
				Query:    "set time_zone='Pacific/Honolulu'",
				Expected: []sql.Row{{types.NewOkResult(0)}},
			},
			{
				Query:    "select now()",
				Expected: []sql.Row{{time.Date(2025, time.July, 23, 6, 43, 21, 0, time.UTC)}},
			},
			{
				Query:       "set time_zone='invalid time zone'",
				ExpectedErr: sql.ErrInvalidTimeZone,
			},
		},
	},
	{
		Name: "set time zone from table value",
		SetUpScript: []string{
			"create table timezones(pk int primary key, tz varchar(20))",
			"insert into timezones values (1, 'invalid time zone'), (2, '-5:00')",
		},
		Assertions: []ScriptTestAssertion{
			{
				Query:       "set time_zone=(select tz from timezones where pk = 1)",
				ExpectedErr: sql.ErrInvalidTimeZone,
			},
			{
				Query:    "set time_zone=(select tz from timezones where pk = 2)",
				Expected: []sql.Row{{types.NewOkResult(0)}},
			},
			{
				Query:    "select now()",
				Expected: []sql.Row{{time.Date(2025, time.July, 23, 11, 43, 21, 0, time.UTC)}},
			},
		},
	},
	{
		Name:        "set timezone to SYSTEM",
		SetUpScript: []string{},
		Assertions: []ScriptTestAssertion{
			{
				Query:    "select @@time_zone",
				Expected: []sql.Row{{"SYSTEM"}},
			},
			{
				Query:    "set @old_time_zone=@@time_zone",
				Expected: []sql.Row{{types.NewOkResult(0)}},
			},
			{
				Query:    "set @@time_zone=@old_time_zone",
				Expected: []sql.Row{{types.NewOkResult(0)}},
			},
		},
	},
	{
		// An event without STARTS defaults it to the creation or alteration time, which must be stored in UTC like
		// every other event time so the stored CREATE EVENT statement reloads at the same instant.
		Name: "event without STARTS in a non-UTC system time zone",
		SetUpScript: []string{
			"CREATE EVENT created ON SCHEDULE EVERY 1 HOUR DISABLE DO SELECT 1",
			"CREATE EVENT altered ON SCHEDULE EVERY 1 HOUR STARTS '2030-01-01 10:00:00' DISABLE DO SELECT 1",
			"ALTER EVENT altered ON SCHEDULE EVERY 2 HOUR",
		},
		Assertions: []ScriptTestAssertion{
			{
				Query:    "SELECT event_name, starts FROM information_schema.events ORDER BY 1",
				Expected: []sql.Row{{"altered", "2025-07-23 09:43:21"}, {"created", "2025-07-23 09:43:21"}},
			},
			{
				Query:    "SHOW CREATE EVENT created",
				Expected: []sql.Row{{"created", "ONLY_FULL_GROUP_BY,STRICT_TRANS_TABLES,NO_ZERO_IN_DATE,NO_ZERO_DATE,ERROR_FOR_DIVISION_BY_ZERO,NO_ENGINE_SUBSTITUTION", "SYSTEM", "CREATE DEFINER = `root`@`localhost` EVENT `created` ON SCHEDULE EVERY 1 HOUR STARTS '2025-07-23 09:43:21' ON COMPLETION NOT PRESERVE DISABLE DO SELECT 1", "utf8mb4", "utf8mb4_0900_bin", "utf8mb4_0900_bin"}},
			},
			{
				Query:    "SHOW CREATE EVENT altered",
				Expected: []sql.Row{{"altered", "ONLY_FULL_GROUP_BY,STRICT_TRANS_TABLES,NO_ZERO_IN_DATE,NO_ZERO_DATE,ERROR_FOR_DIVISION_BY_ZERO,NO_ENGINE_SUBSTITUTION", "SYSTEM", "CREATE DEFINER = `root`@`localhost` EVENT `altered` ON SCHEDULE EVERY 2 HOUR STARTS '2025-07-23 09:43:21' ON COMPLETION NOT PRESERVE DISABLE DO SELECT 1", "utf8mb4", "utf8mb4_0900_bin", "utf8mb4_0900_bin"}},
			},
		},
	},
	{
		// Typed temporal literals reach conversions that do not yet match MySQL. These cases already match MySQL
		// with literals evaluated as strings, and must keep matching when the literals become typed.
		Name: "DATE, TIME and TIMESTAMP literals match MySQL where string literals already do",
		SetUpScript: []string{
			"CREATE TABLE lit_t (id INT PRIMARY KEY, n INT, d DATE, dt DATETIME, s VARCHAR(30), KEY (s))",
			"INSERT INTO lit_t VALUES (1, -5, '2020-02-29', '2020-02-29 12:34:56', '2020-02-29'), (2, 7, '2020-03-01', '2020-03-01 00:00:00', '2020-03-01')",
			"CREATE TABLE lit_vc (id INT PRIMARY KEY, v VARCHAR(40))",
		},
		Assertions: []ScriptTestAssertion{
			{
				Query:    "SELECT CONCAT(DATE'2020-02-29', 'x'), CONCAT(TIME'12:34:56', 'x'), CONCAT(TIMESTAMP'2020-02-29 12:34:56', 'x'), LENGTH(DATE'2020-02-29')",
				Expected: []sql.Row{{"2020-02-29x", "12:34:56x", "2020-02-29 12:34:56x", 10}},
			},
			{
				Query:    "SELECT IF(1, DATE'2020-02-29', 'x'), COALESCE(NULL, DATE'2020-02-29'), JSON_OBJECT('a', DATE'2020-02-29')",
				Expected: []sql.Row{{"2020-02-29", time.Date(2020, 2, 29, 0, 0, 0, 0, time.UTC), types.MustJSON(`{"a": "2020-02-29"}`)}},
			},
			{
				Query:    "SELECT IF(TIME'12:34:56', 1, 0), NOT TIME'12:34:56'",
				Expected: []sql.Row{{1, false}},
			},
			{
				Query:    "SELECT id FROM lit_t WHERE n < DATE'2020-02-29' ORDER BY id",
				Expected: []sql.Row{{1}, {2}},
			},
			{
				Query:    "SELECT id FROM lit_t WHERE s = DATE'2020-02-29'",
				Expected: []sql.Row{{1}},
			},
			{
				Query:    "SELECT CONCAT(COALESCE(d, dt), 'z'), CONCAT(DATE_ADD(dt, INTERVAL 1 DAY), 'z') FROM lit_t WHERE id = 1",
				Expected: []sql.Row{{"2020-02-29 00:00:00z", "2020-03-01 12:34:56z"}},
			},
			{
				Query:    "INSERT INTO lit_vc VALUES (1, DATE'2020-02-29'), (2, TIME'12:34:56'), (3, TIMESTAMP'2020-02-29 12:34:56')",
				Expected: []sql.Row{{types.NewOkResult(3)}},
			},
			{
				Query:    "SELECT id, v FROM lit_vc ORDER BY id",
				Expected: []sql.Row{{1, "2020-02-29"}, {2, "12:34:56"}, {3, "2020-02-29 12:34:56"}},
			},
		},
	},
}

// TemporalScriptTests contains self-contained temporal script tests.
var TemporalScriptTests = []ScriptTest{
	{
		Dialect: "mysql",
		Name:    "greatest and least with temporal and string arguments",
		SetUpScript: []string{
			"CREATE TABLE t (id INT PRIMARY KEY, ts TIMESTAMP, dt DATETIME);",
			"INSERT INTO t VALUES (1, '2021-01-01 00:00:00', '2021-01-01 00:00:00');",
		},
		Assertions: []ScriptTestAssertion{
			{
				Query:    "UPDATE t SET ts = LEAST('2020-01-01 00:00:00', ts), dt = GREATEST(dt, '2022-01-01 00:00:00');",
				Expected: []sql.Row{{types.OkResult{RowsAffected: 1, Info: plan.UpdateInfo{Matched: 1, Updated: 1}}}},
			},
			{
				Query: "SELECT * FROM t;",
				Expected: []sql.Row{{
					1,
					time.Date(2020, time.January, 1, 0, 0, 0, 0, time.UTC),
					time.Date(2022, time.January, 1, 0, 0, 0, 0, time.UTC),
				}},
			},
			{
				Query:    "CREATE TABLE x AS SELECT LEAST('2020-01-01', ts) AS a, GREATEST(dt, '2020-01-01 00:00:00') AS b FROM t;",
				Expected: []sql.Row{{types.NewOkResult(1)}},
			},
			{
				// TODO: MySQL is able to infer required minimum required length for varchar, we just use LongText
				// Tracking Issue: https://github.com/dolthub/dolt/issues/12181
				Skip:  true,
				Query: "SHOW CREATE TABLE x;",
				Expected: []sql.Row{{"x", "CREATE TABLE `x` (\n" +
					"  `a` varchar(19),\n" +
					"  `b` varchar(19)\n" +
					") ENGINE=InnoDB DEFAULT CHARSET=utf8mb4 COLLATE=utf8mb4_0900_bin"}},
			},
		},
	},
	{
		// MySQL TIME(), DATETIME casts, and fractional formatting differ from PostgreSQL.
		Dialect: "mysql",
		Name:    "temporal function fractional precision",
		SetUpScript: []string{
			"CREATE TABLE temporal_precision (id INT PRIMARY KEY, d DATETIME(3), s VARCHAR(40), f DOUBLE, r FLOAT, i INT, n DECIMAL(10,4))",
			"INSERT INTO temporal_precision VALUES (1, '2026-01-02 12:34:56.123', '2026-01-02 12:34:56.1229', 123456.1234, 12.125, 123456, 123456.1200), (2, '2026-01-02 12:34:56.123', '2026-01-02 12:34:56.1234', 123456, 12, 0, 123456), (3, NULL, NULL, NULL, NULL, NULL, NULL)",
		},
		Assertions: []ScriptTestAssertion{
			{
				// https://github.com/dolthub/dolt/issues/11944
				Query: "SELECT CAST(TIME(f) AS CHAR), CAST(TIME(r) AS CHAR), CAST(TIME(i) AS CHAR), CAST(TIME(n) AS CHAR) FROM temporal_precision ORDER BY id",
				Expected: []sql.Row{
					{"12:34:56.123400", "00:00:12.125000", "12:34:56", "12:34:56.1200"},
					{"12:34:56.000000", "00:00:12.000000", "00:00:00", "12:34:56.0000"},
					{nil, nil, nil, nil},
				},
			},
			{
				Query:           "SELECT TIME(CAST('123456.1234' AS DOUBLE)) AS t",
				Expected:        []sql.Row{{types.Timespan(45296123400)}},
				ExpectedColumns: sql.Schema{{Name: "t", Type: types.TimeMaxPrecision}},
			},
			{
				Query: "SELECT LEAST(d, s), GREATEST(s, d), LEAST(s, d), GREATEST(d, s) FROM temporal_precision ORDER BY id",
				Expected: []sql.Row{
					{"2026-01-02 12:34:56.122900", "2026-01-02 12:34:56.123000", "2026-01-02 12:34:56.122900", "2026-01-02 12:34:56.123000"},
					{"2026-01-02 12:34:56.123000", "2026-01-02 12:34:56.123400", "2026-01-02 12:34:56.123000", "2026-01-02 12:34:56.123400"},
					{nil, nil, nil, nil},
				},
			},
			{
				Query:    "SELECT LEAST(CAST('2026-01-02 12:34:56.123' AS DATETIME(3)), '2026-01-02 12:34:56.1229'), GREATEST('2026-01-02 12:34:56.1234', CAST('2026-01-02 12:34:56.123' AS DATETIME(3)))",
				Expected: []sql.Row{{"2026-01-02 12:34:56.1229", "2026-01-02 12:34:56.1234"}},
			},
			{
				Query:    "SELECT LEAST(CAST('2026-01-02 12:34:56.123' AS DATETIME(3)), '2026-01-02 12:34:56.1230'), GREATEST(CAST('2026-01-02 12:34:56.123' AS DATETIME(3)), '2026-01-02 12:34:56.123000')",
				Expected: []sql.Row{{"2026-01-02 12:34:56.1230", "2026-01-02 12:34:56.123000"}},
			},
			{
				Query:    "SELECT GREATEST(CAST('2026-01-02' AS DATETIME), '20260103123456.1200'), LEAST(CAST('2026-01-02' AS DATETIME), '2026-01-03T12:34:56.1200')",
				Expected: []sql.Row{{"2026-01-03 12:34:56.1200", "2026-01-02 00:00:00.0000"}},
			},
			{
				Query:    "SELECT GREATEST(CAST('2026-01-02' AS DATETIME), CONCAT('2026-01-03 12:34:56.', '1200')), LEAST(CAST('2026-01-02' AS DATETIME), CAST('2026-01-03 12:34:56.1200' AS CHAR))",
				Expected: []sql.Row{{"2026-01-03 12:34:56.1200", "2026-01-02 00:00:00.0000"}},
			},
			{
				Query:    "SELECT GREATEST(CAST('2026-01-02' AS DATETIME), CONCAT_WS('.', '2026-01-03 12:34:56', '1200')), LEAST(CAST('2026-01-02' AS DATETIME), CONCAT('2026-01-03 ', CONCAT('12:34:56.', '1200')))",
				Expected: []sql.Row{{"2026-01-03 12:34:56.1200", "2026-01-02 00:00:00.0000"}},
			},
			{
				Query:    "SELECT LEAST('2026-01-02 12:34:56.123', '2026-01-02 12:34:56.1229'), GREATEST('2026-01-02 12:34:56.123', '2026-01-02 12:34:56.1230')",
				Expected: []sql.Row{{"2026-01-02 12:34:56.1229", "2026-01-02 12:34:56.1230"}},
			},
			{
				Query:    "SELECT LEAST(CAST('2026-01-02' AS DATETIME), '2026-01-03 12:34:56.1200', NULL)",
				Expected: []sql.Row{{nil}},
			},
			{
				Query:    "CREATE TABLE temporal_precision_results AS SELECT TIME(f) AS t, LEAST(d, s) AS least_value, GREATEST(d, s) AS greatest_value FROM temporal_precision WHERE id = 1",
				Expected: []sql.Row{{types.NewOkResult(1)}},
			},
			{
				Query:    "SELECT CAST(t AS CHAR), least_value, greatest_value FROM temporal_precision_results",
				Expected: []sql.Row{{"12:34:56.123400", "2026-01-02 12:34:56.122900", "2026-01-02 12:34:56.123000"}},
			},
			{
				Query:    "SELECT datetime_precision FROM information_schema.columns WHERE table_schema = DATABASE() AND table_name = 'temporal_precision_results' AND column_name = 't'",
				Expected: []sql.Row{{int64(6)}},
			},
		},
	},
	{
		Dialect: "mysql",
		Name:    "numeric temporal comparison precision",
		SetUpScript: []string{
			"CREATE TABLE numeric_temporal_precision (id INT PRIMARY KEY, d DECIMAL(20,4), f DOUBLE, i BIGINT)",
			"INSERT INTO numeric_temporal_precision VALUES (1, 20101213123456.1200, 20101213123456.125, 20101213123456), (2, 20101213.1230, 20101213.125, 20101213), (3, NULL, NULL, NULL)",
		},
		Assertions: []ScriptTestAssertion{
			{
				// https://github.com/dolthub/dolt/issues/11944
				Query:    "SELECT GREATEST(CAST('2001-02-03 12:34:56.1' AS DATETIME), 20101213.123)",
				Expected: []sql.Row{{"2010-12-13 12:03:00.000"}},
			},
			{
				Query:    "SELECT GREATEST(CAST('2001-02-03 12:34:56.1' AS DATETIME), '20101213.123')",
				Expected: []sql.Row{{"2010-12-13 12:03:00"}},
			},
			{
				Query:    "SELECT GREATEST(CAST('2001-02-03 12:34:56.1' AS DATETIME), '20101213123456.123')",
				Expected: []sql.Row{{"2010-12-13 12:34:56.123"}},
			},
			{
				Query:    "SELECT GREATEST(CAST('2001-02-03 12:34:56.1' AS DATETIME), 20101213123456.123)",
				Expected: []sql.Row{{"2010-12-13 12:34:56.123"}},
			},
			{
				Query:    "SELECT LEAST(20101213.123, CAST('2020-01-01' AS DATETIME)), LEAST(20101213123456.123, CAST('2020-01-01' AS DATETIME))",
				Expected: []sql.Row{{"2010-12-13 12:03:00.000", "2010-12-13 12:34:56.123"}},
			},
			{
				Query:    "SELECT GREATEST(CAST('2001-02-03' AS DATETIME), CAST(20101213123456.1200 AS DECIMAL(20,4))), GREATEST(CAST('2001-02-03' AS DATETIME), CAST(20101213123456.125 AS DOUBLE)), GREATEST(CAST('2001-02-03' AS DATETIME), 20101213123456)",
				Expected: []sql.Row{{"2010-12-13 12:34:56.1200", "2010-12-13 12:34:56.125000", "2010-12-13 12:34:56"}},
			},
			{
				Query:    "SELECT GREATEST(CAST('2010-12-13 12:34:56.123' AS DATETIME(3)), 20101213123456.1229), LEAST(20101213123456.1229, CAST('2010-12-13 12:34:56.123' AS DATETIME(3)))",
				Expected: []sql.Row{{"2010-12-13 12:34:56.1230", "2010-12-13 12:34:56.1229"}},
			},
			{
				Query: "SELECT GREATEST(CAST('2001-02-03' AS DATETIME), d), LEAST(d, CAST('2020-01-01' AS DATETIME)), GREATEST(CAST('2001-02-03' AS DATETIME), f), LEAST(f, CAST('2020-01-01' AS DATETIME)), GREATEST(CAST('2001-02-03' AS DATETIME), i), LEAST(i, CAST('2020-01-01' AS DATETIME)) FROM numeric_temporal_precision ORDER BY id",
				Expected: []sql.Row{
					{"2010-12-13 12:34:56.1200", "2010-12-13 12:34:56.1200", "2010-12-13 12:34:56.125000", "2010-12-13 12:34:56.125000", "2010-12-13 12:34:56", "2010-12-13 12:34:56"},
					{"2010-12-13 12:30:00.0000", "2010-12-13 12:30:00.0000", "2010-12-13 12:05:00.000000", "2010-12-13 12:05:00.000000", "2010-12-13 00:00:00", "2010-12-13 00:00:00"},
					{nil, nil, nil, nil, nil, nil},
				},
			},
			{
				Query:    "SELECT LEAST(CAST('2020-01-01' AS DATETIME), 20101213123456.123, NULL), GREATEST(NULL, 20101213.123, CAST('2001-02-03' AS DATETIME))",
				Expected: []sql.Row{{nil, nil}},
			},
		},
	},
	{
		Name:    "unix_timestamp function usage",
		Dialect: "mysql",
		SetUpScript: []string{
			// NOTE: session time zone needs to be set as UNIX_TIMESTAMP function depends on it and converts the final result
			"SET @@SESSION.time_zone = 'UTC';",
			"CREATE TABLE `datetime_table` (   `i` bigint NOT NULL,   `date_col` date,   `datetime_col` datetime,   `timestamp_col` timestamp,   `time_col` time(6),   PRIMARY KEY (`i`) )",
			`insert into datetime_table values
    (1, '2019-12-31T12:00:00Z', '2020-01-01T12:00:00Z', '2020-01-02T12:00:00Z', '03:10:0'),
    (2, '2020-01-03T12:00:00Z', '2020-01-04T12:00:00Z', '2020-01-05T12:00:00Z', '04:00:44'),
    (3, '2020-01-07T00:00:00Z', '2020-01-07T12:00:00Z', '2020-01-07T12:00:01Z', '15:00:00.005000')`,
			`create index datetime_table_d on datetime_table (date_col)`,
			`create index datetime_table_dt on datetime_table (datetime_col)`,
			`create index datetime_table_ts on datetime_table (timestamp_col)`,
		},
		Assertions: []ScriptTestAssertion{
			{
				Query:           "SELECT unix_timestamp(timestamp_col) div 60 * 60 as timestamp_col, avg(i) from datetime_table group by 1 order by unix_timestamp(timestamp_col) div 60 * 60",
				ExpectedColumns: sql.Schema{{Name: "timestamp_col", Type: types.Int64}, {Name: "avg(i)", Type: types.MustCreateColumnDecimalType(23, 4)}},
				Expected: []sql.Row{
					{int64(1577966400), "1.0000"},
					{int64(1578225600), "2.0000"},
					{int64(1578398400), "3.0000"}},
			},
		},
	},
	{
		Name:    "from_unixtime",
		Dialect: "mysql",
		Assertions: []ScriptTestAssertion{
			// null parameter
			{
				Query:    "select from_unixtime(null)",
				Expected: []sql.Row{{nil}},
			},
			{
				Query:    "select from_unixtime(1, null)",
				Expected: []sql.Row{{nil}},
			},
			// out of range
			{
				Query:    "select from_unixtime(-1)",
				Expected: []sql.Row{{nil}},
			},
			{
				Query:    "select from_unixtime(32536771200)",
				Expected: []sql.Row{{nil}},
			},
			// in +8:00
			{
				Query:    "set @@session.time_zone='+08:00'",
				Expected: []sql.Row{{types.NewOkResult(0)}},
			},
			{
				Query:    "select from_unixtime(1)",
				Expected: []sql.Row{{time.Unix(1, 0).Add(time.Hour * 8).In(time.UTC)}},
			},
			{
				Query:    "select from_unixtime(32536771199)",
				Expected: []sql.Row{{time.Unix(32536771199, 0).Add(time.Hour * 8).In(time.UTC)}},
			},
			{
				Query:    "SELECT FROM_UNIXTIME(1,'%Y %D %M %H:%i:%s %x')",
				Expected: []sql.Row{{"1970 1st January 08:00:01 1970"}},
			},
			// in utc
			{
				Query:    "set @@session.time_zone='UTC'",
				Expected: []sql.Row{{types.NewOkResult(0)}},
			},
			{
				// https://github.com/dolthub/dolt/issues/10534
				Query:    "SELECT CASE WHEN @@session.time_zone = 'SYSTEM' THEN @@system_time_zone ELSE @@session.time_zone END;",
				Expected: []sql.Row{{"UTC"}},
			},
			{
				Query:    "select from_unixtime(1)",
				Expected: []sql.Row{{time.Unix(1, 0).In(time.UTC)}},
			},
			{
				Query:    "select from_unixtime(32536771199)",
				Expected: []sql.Row{{time.Unix(32536771199, 0).In(time.UTC)}},
			},
			{
				Query:    "SELECT FROM_UNIXTIME(1,'%Y %D %M %H:%i:%s %x')",
				Expected: []sql.Row{{"1970 1st January 00:00:01 1970"}},
			},
		},
	},
	{
		Name:    "unix_timestamp with non UTC timezone",
		Dialect: "mysql",
		SetUpScript: []string{
			"SET @@SESSION.time_zone = 'UTC';",
			"CREATE TABLE `datetime_table` (   `i` bigint NOT NULL,   `datetime_col` datetime,   `timestamp_col` timestamp,   PRIMARY KEY (`i`) )",
			"insert into datetime_table(i,datetime_col,timestamp_col)values(1, '1970-01-02 00:00:00', '1970-01-02 00:00:00')",
			"SET @@SESSION.time_zone = 'Asia/Shanghai';", // +8:00
		},
		Assertions: []ScriptTestAssertion{
			{
				Query: "SELECT unix_timestamp(timestamp_col), unix_timestamp(datetime_col) from datetime_table",
				Expected: []sql.Row{
					{"86400", "57600"},
				},
			},
		},
	},
	{
		Name:    "failed conversion shows warning",
		Dialect: "mysql",
		Assertions: []ScriptTestAssertion{
			{
				Query:                           "SELECT CONVERT('10000-12-31 23:59:59', DATETIME)",
				ExpectedWarning:                 1292,
				ExpectedWarningsCount:           1,
				ExpectedWarningMessageSubstring: "Incorrect datetime value: '10000-12-31 23:59:59'",
				SkipResultsCheck:                true,
			},
			{
				Query:                           "SELECT CONVERT('this is not a datetime', DATETIME)",
				ExpectedWarning:                 1292,
				ExpectedWarningsCount:           1,
				ExpectedWarningMessageSubstring: "Incorrect datetime value: 'this is not a datetime'",
				SkipResultsCheck:                true,
			},
			{
				Query:                           "SELECT CAST('this is not a datetime' as DATETIME)",
				ExpectedWarning:                 1292,
				ExpectedWarningsCount:           1,
				ExpectedWarningMessageSubstring: "Incorrect datetime value: 'this is not a datetime'",
				SkipResultsCheck:                true,
			},
			{
				Query:                           "SELECT CONVERT('this is not a date', DATE)",
				ExpectedWarning:                 1292,
				ExpectedWarningsCount:           1,
				ExpectedWarningMessageSubstring: "Incorrect date value: 'this is not a date'",
				SkipResultsCheck:                true,
			},
			{
				Query:                           "SELECT CAST('this is not a date' as DATE)",
				ExpectedWarning:                 1292,
				ExpectedWarningsCount:           1,
				ExpectedWarningMessageSubstring: "Incorrect date value: 'this is not a date'",
				SkipResultsCheck:                true,
			},
		},
	},
	{
		Name:    "year type behavior",
		Dialect: "mysql",
		SetUpScript: []string{
			"create table t (pk int primary key, col1 year);",
		},
		Assertions: []ScriptTestAssertion{
			// 1901 - 2155 are interpreted as 1901 - 2155
			{
				Query:    "INSERT INTO t VALUES (1, '1901'), (2, 1901);",
				Expected: []sql.Row{{types.NewOkResult(2)}},
			},
			{
				Query:    "INSERT INTO t VALUES (3, '2000'), (4, 2000);",
				Expected: []sql.Row{{types.NewOkResult(2)}},
			},
			{
				Query:    "INSERT INTO t VALUES (5, '2155'), (6, 2155);",
				Expected: []sql.Row{{types.NewOkResult(2)}},
			},
			// 1 - 69 are interpreted as 2001 - 2069
			{
				Query:    "INSERT INTO t VALUES (7, '1'), (8, 1);",
				Expected: []sql.Row{{types.NewOkResult(2)}},
			},
			{
				Query:    "INSERT INTO t VALUES (9, '35'), (10, 35);",
				Expected: []sql.Row{{types.NewOkResult(2)}},
			},
			{
				Query:    "INSERT INTO t VALUES (11, '69'), (12, 69);",
				Expected: []sql.Row{{types.NewOkResult(2)}},
			},
			// 70 - 99 are interpreted as 1970 - 1999
			{
				Query:    "INSERT INTO t VALUES (13, '70'), (14, 70);",
				Expected: []sql.Row{{types.NewOkResult(2)}},
			},
			{
				Query:    "INSERT INTO t VALUES (15, '85'), (16, 85);",
				Expected: []sql.Row{{types.NewOkResult(2)}},
			},
			{
				Query:    "INSERT INTO t VALUES (17, '99'), (18, 99);",
				Expected: []sql.Row{{types.NewOkResult(2)}},
			},
			// '0', and '00' are interpreted as 2000
			{
				Query:    "INSERT INTO t VALUES (19, '0'), (20, '00');",
				Expected: []sql.Row{{types.NewOkResult(2)}},
			},
			// 0 is interpreted as 0000
			{
				Query:    "INSERT INTO t VALUES (21, 0)",
				Expected: []sql.Row{{types.NewOkResult(1)}},
			},
			// Assert that returned values are correct.
			{
				Query: "SELECT * from t order by pk;",
				Expected: []sql.Row{
					{1, int16(1901)},
					{2, int16(1901)},
					{3, int16(2000)},
					{4, int16(2000)},
					{5, int16(2155)},
					{6, int16(2155)},
					{7, int16(2001)},
					{8, int16(2001)},
					{9, int16(2035)},
					{10, int16(2035)},
					{11, int16(2069)},
					{12, int16(2069)},
					{13, int16(1970)},
					{14, int16(1970)},
					{15, int16(1985)},
					{16, int16(1985)},
					{17, int16(1999)},
					{18, int16(1999)},
					{19, int16(2000)},
					{20, int16(2000)},
					{21, int16(0)},
				},
			},
		},
	},
	{
		Name:    "timezone default settings",
		Dialect: "mysql",
		Assertions: []ScriptTestAssertion{
			{
				// TODO: Skipping this test while we figure out why this change causes the mysql java
				// connector integration test to fail.
				Skip: true,
				// To match MySQL's behavior, this comes from the operating system's timezone setting
				// TODO: the "global" shouldn't be necessary here, but GMS goes to session without it
				Query:    `select @@global.system_time_zone;`,
				Expected: []sql.Row{{sql.SystemTimezoneOffset()}},
			},
			{
				// The default time_zone setting for MySQL is SYSTEM, which means timezone comes from @@system_time_zone
				Query:    `select @@time_zone;`,
				Expected: []sql.Row{{"SYSTEM"}},
			},
		},
	},
	{
		Name:    "current time functions",
		Dialect: "mysql",
		Assertions: []ScriptTestAssertion{
			{
				// Smoke test that NOW() and UTC_TIMESTAMP() return non-null values with the SYSTEM time zone
				Query:    `select @@time_zone, NOW() IS NOT NULL, UTC_TIMESTAMP() IS NOT NULL;`,
				Expected: []sql.Row{{"SYSTEM", true, true}},
			},
			{
				// CURTIME() returns the same time as NOW() with the SYSTEM timezone
				// TODO: TIME(NOW()) would be simpler test logic, but doesn't work correctly here.
				Query:    `select @@time_zone, NOW() LIKE CONCAT('%', CURTIME(), '%');`,
				Expected: []sql.Row{{"SYSTEM", true}},
			},
			{
				// Set the timezone set to UTC as an offset
				Query:    `set @@time_zone='+00:00';`,
				Expected: []sql.Row{{types.NewOkResult(0)}},
			},
			{
				// When the session's time zone is set to UTC, NOW() and UTC_TIMESTAMP() should return the same value
				Query:    `select @@time_zone, NOW(6) = UTC_TIMESTAMP();`,
				Expected: []sql.Row{{"+00:00", true}},
			},
			{
				// CURTIME() returns the same time as NOW() with UTC's timezone offset
				Query:    `select @@time_zone, NOW() LIKE CONCAT('%', CURTIME(), '%');`,
				Expected: []sql.Row{{"+00:00", true}},
			},
			{
				Query:    `set @@time_zone='+02:00';`,
				Expected: []sql.Row{{types.NewOkResult(0)}},
			},
			{
				// When the session's time zone is set to +2:00, NOW() should report two hours ahead of UTC_TIMESTAMP()
				Query:    `select @@time_zone, TIMESTAMPDIFF(MINUTE, NOW(6), UTC_TIMESTAMP());`,
				Expected: []sql.Row{{"+02:00", -120}},
			},
			{
				// CURTIME() returns the same time as NOW() with a +2:00 timezone offset
				Query:    `select @@time_zone, NOW() LIKE CONCAT('%', CURTIME(), '%');`,
				Expected: []sql.Row{{"+02:00", true}},
			},
		},
	},
	{
		Name:    "text column that is not a valid date compared with a date",
		Dialect: "mysql",
		SetUpScript: []string{
			"create table t (id int primary key, v varchar(20), d date);",
			"insert into t values (1, '2026-01-02', '2026-01-02'), (2, 'n/a', '2026-01-02'), (3, '', '2026-01-02'), (4, null, '2026-01-02');",
			"insert into t values (5, curdate(), null);",
		},
		Assertions: []ScriptTestAssertion{
			{
				Query:                 "select id from t where v = date'2026-01-02';",
				Expected:              []sql.Row{{1}},
				ExpectedWarningsCount: 2,
				ExpectedWarning:       mysql.ERTruncatedWrongValue,
			},
			{
				Query:    "select id from t where v = curdate();",
				Expected: []sql.Row{{5}},
			},
			{
				Query:    "select id from t where v < date'2026-01-02' order by id;",
				Expected: []sql.Row{{2}, {3}},
			},
			{
				Query:    "select id from t where v <=> date'2026-01-02';",
				Expected: []sql.Row{{1}},
			},
			{
				Query:    "select id from t where v in (date'2026-01-02', date'2020-01-01');",
				Expected: []sql.Row{{1}},
			},
			{
				Query:    "select x in (date'2026-01-02', date'2020-01-01') from (select ' 2026-01-02 ' x) s;",
				Expected: []sql.Row{{true}},
			},
			{
				Query:    "select id from t where v between date'2020-01-01' and date'2026-01-02';",
				Expected: []sql.Row{{1}},
			},
			{
				Query:    "select id from t where v = d;",
				Expected: []sql.Row{{1}},
			},
			{
				Query:          "select id from t where d = 'n/a';",
				ExpectedErrStr: "Incorrect datetime(6) value: 'n/a'",
			},
			{
				Query:          "select 'n/a' = curdate();",
				ExpectedErrStr: "Incorrect datetime(6) value: 'n/a'",
			},
			{
				Query:          "delete from t where v < curdate();",
				ExpectedErrStr: "Truncated incorrect date value: 'n/a' (errno 1292) (sqlstate 22007)",
			},
			{
				Query:          "update t set d = null where v < curdate();",
				ExpectedErrStr: "Truncated incorrect date value: 'n/a' (errno 1292) (sqlstate 22007)",
			},
			{
				Query:    "select id, d is null from t order by id;",
				Expected: []sql.Row{{1, false}, {2, false}, {3, false}, {4, false}, {5, true}},
			},
		},
	},
	{
		// The assertions hold on any day.
		Name:    "curdate is a date",
		Dialect: "mysql",
		SetUpScript: []string{
			"create table t (id int primary key, ts timestamp, d date);",
			"insert into t values (1, '2026-08-20 18:00:00', '2026-08-20');",
			"create table today as select curdate() a, current_date() b, ifnull(ts, curdate()) c, ifnull(d, curdate()) dd from t;",
		},
		Assertions: []ScriptTestAssertion{
			{
				Query:    "select column_name, data_type from information_schema.columns where table_name = 'today' order by ordinal_position;",
				Expected: []sql.Row{{"a", "date"}, {"b", "date"}, {"c", "datetime"}, {"dd", "date"}},
			},
			{
				Query:    "select ifnull(ts, curdate()) > '2026-7-1', ifnull(d, curdate()) > '2026-7-1' from t;",
				Expected: []sql.Row{{true, true}},
			},
			{
				Query:    "select curdate() = date(now()), curdate() + 0 = date_format(now(), '%Y%m%d') + 0;",
				Expected: []sql.Row{{true, true}},
			},
		},
	},
	{
		// https://github.com/dolthub/dolt/issues/11512
		Name:    "HOUR preserves extended TIME column values",
		Dialect: "mysql",
		SetUpScript: []string{
			"CREATE TABLE hour_time_values (v TIME)",
			"INSERT INTO hour_time_values VALUES ('02:00:00'), ('13:04:05'), ('25:00:00'), (NULL)",
		},
		Query:    "SELECT HOUR(v) FROM hour_time_values WHERE HOUR(v) >= 13 ORDER BY HOUR(v) DESC",
		Expected: []sql.Row{{int32(25)}, {int32(13)}},
	},
	{
		Name:    "DATETIME values keep their fractional seconds as TIME",
		Dialect: "mysql",
		SetUpScript: []string{
			"CREATE TABLE datetime_as_time (pk INT PRIMARY KEY, dt DATETIME(6), t6 TIME(6), t3 TIME(3), t0 TIME)",
			"INSERT INTO datetime_as_time (pk, dt) VALUES (1, '2024-02-29 12:34:56.789012'), (2, '2024-02-29 23:59:59.999999')",
			"UPDATE datetime_as_time SET t6 = dt, t3 = dt, t0 = dt",
		},
		Assertions: []ScriptTestAssertion{
			{
				Query: "SELECT t6, t3, t0 FROM datetime_as_time ORDER BY pk",
				Expected: []sql.Row{
					{types.Timespan(45296_789012), types.Timespan(45296_789000), types.Timespan(45297_000000)},
					{types.Timespan(86399_999999), types.Timespan(86400_000000), types.Timespan(86400_000000)},
				},
			},
			{
				Query:    "SELECT CAST(dt AS TIME(6)) FROM datetime_as_time ORDER BY pk",
				Expected: []sql.Row{{types.Timespan(45296_789012)}, {types.Timespan(86399_999999)}},
			},
			{
				Query:    "SELECT HOUR(dt), TIME_FORMAT(dt, '%T.%f') FROM datetime_as_time ORDER BY pk",
				Expected: []sql.Row{{int32(12), "12:34:56.789012"}, {int32(23), "23:59:59.999999"}},
			},
		},
	},
	{
		Name:    "timestamp timezone conversion",
		Dialect: "mysql",
		SetUpScript: []string{
			"set time_zone='+00:00';",
			"create table timezonetest(pk int primary key, dt datetime, ts timestamp);",
			"insert into timezonetest values(1, '2020-02-14 12:00:00', '2020-02-14 12:00:00');",
		},
		Assertions: []ScriptTestAssertion{
			{
				// When reading back the datetime and timestamp values in the same time zone we entered them,
				// we should get the exact same results back.
				Query: `select * from timezonetest;`,
				Expected: []sql.Row{{1,
					time.Date(2020, time.February, 14, 12, 0, 0, 0, time.UTC),
					time.Date(2020, time.February, 14, 12, 0, 0, 0, time.UTC)}},
			},
			{
				Query:    `set @@time_zone='-08:00';`,
				Expected: []sql.Row{{types.NewOkResult(0)}},
			},
			{
				// TODO: Unskip after adding support for converting timestamp values to/from session time_zone
				Skip: true,
				// After changing the session's time zone, we should get back a different result for the timestamp
				// column, but the same result for the datetime column.
				Query: `select * from timezonetest;`,
				Expected: []sql.Row{{1,
					time.Date(2020, time.February, 14, 12, 0, 0, 0, time.UTC),
					time.Date(2020, time.February, 14, 4, 0, 0, 0, time.UTC)}},
			},
			{
				Query:    `set @@time_zone='+5:00';`,
				Expected: []sql.Row{{types.NewOkResult(0)}},
			},
			{
				// Test with explicit timezone in datetime literal
				Query:    `insert into timezonetest values(3, '2020-02-16 12:00:00 +0800 CST', '2020-02-16 12:00:00 +0800 CST');`,
				Expected: []sql.Row{{types.NewOkResult(1)}},
			},
			{
				// TODO: Unskip after adding support for converting timestamp values to/from session time_zone
				Skip:  true,
				Query: `select * from timezonetest;`,
				Expected: []sql.Row{
					{1, time.Date(2020, time.February, 14, 12, 0, 0, 0, time.UTC),
						time.Date(2020, time.February, 14, 17, 0, 0, 0, time.UTC)},
					{3, time.Date(2020, time.February, 16, 9, 0, 0, 0, time.UTC),
						time.Date(2020, time.February, 16, 9, 0, 0, 0, time.UTC)}},
			},
			{
				Query:    `set @@time_zone='+0:00';`,
				Expected: []sql.Row{{types.NewOkResult(0)}},
			},
			{
				// TODO: Unskip after adding support for converting timestamp values to/from session time_zone
				Skip:  true,
				Query: `select * from timezonetest;`,
				Expected: []sql.Row{
					{1, time.Date(2020, time.February, 14, 12, 0, 0, 0, time.UTC),
						time.Date(2020, time.February, 14, 12, 0, 0, 0, time.UTC)},
					{3, time.Date(2020, time.February, 16, 9, 0, 0, 0, time.UTC),
						time.Date(2020, time.February, 16, 4, 0, 0, 0, time.UTC)}},
			},
		},
	},
	{
		Dialect: "mysql",
		Name:    "UNIX_TIMESTAMP function usage with session different time zones",
		Assertions: []ScriptTestAssertion{
			{
				Query:    "SET time_zone = '+07:00';",
				Expected: []sql.Row{{types.NewOkResult(0)}},
			},
			{
				Query:    "SELECT UNIX_TIMESTAMP('2023-09-25 07:02:57');",
				Expected: []sql.Row{{1695600177}},
			},
			{
				Query:    "SELECT UNIX_TIMESTAMP(CONVERT_TZ('2023-09-25 07:02:57', '+00:00', @@session.time_zone));",
				Expected: []sql.Row{{"1695625377"}},
			},
			{
				Query:    "SET time_zone = '+00:00';",
				Expected: []sql.Row{{types.NewOkResult(0)}},
			},
			{
				Query:    "SELECT UNIX_TIMESTAMP('2023-09-25 07:02:57');",
				Expected: []sql.Row{{1695625377}},
			},
			{
				Query:    "SELECT UNIX_TIMESTAMP((SELECT '2023-01-01 12:34:56.789'));",
				Expected: []sql.Row{{"1672576496.789000"}},
			},
			{
				Query:    "SET time_zone = '-06:00';",
				Expected: []sql.Row{{types.NewOkResult(0)}},
			},
			{
				Query:    "SELECT UNIX_TIMESTAMP('2023-09-25 07:02:57');",
				Expected: []sql.Row{{1695646977}},
			},
		},
	},
	{
		Dialect: "mysql",
		Name:    "UNIX_TIMESTAMP function preserves trailing 0s",
		SetUpScript: []string{
			"SET time_zone = '+07:00';",
			"create table dt (dt0 datetime(0), dt1 datetime(1), dt2 datetime(2), dt3 datetime(3), dt4 datetime(4), dt5 datetime(5), dt6 datetime(6));",
			"insert into dt values ('2020-01-02 12:34:56.123456', '2020-01-02 12:34:56.123456', '2020-01-02 12:34:56.123456', '2020-01-02 12:34:56.123456', '2020-01-02 12:34:56.123456', '2020-01-02 12:34:56.123456', '2020-01-02 12:34:56.123456')",
			"create table t (d date, tt time(6));",
			"insert into t values ('2020-01-02 12:34:56.123456', '12:34:56.123456');",
		},
		Assertions: []ScriptTestAssertion{
			{
				Query: "select unix_timestamp('2001-02-03 12:34:56.10');",
				Expected: []sql.Row{
					{"981178496.10"},
				},
			},
			{
				Query: "select unix_timestamp('2001-02-03 12:34:56.000000');",
				Expected: []sql.Row{
					{"981178496.000000"},
				},
			},
			{
				Query: "select unix_timestamp('2001-02-03 12:34:56.1234567');",
				Expected: []sql.Row{
					{"981178496.123457"},
				},
			},
			{
				Query: "select unix_timestamp(dt0), unix_timestamp(dt1), unix_timestamp(dt2), unix_timestamp(dt3), unix_timestamp(dt4), unix_timestamp(dt5), unix_timestamp(dt6) from dt;",
				Expected: []sql.Row{
					{"1577943296", "1577943296.1", "1577943296.12", "1577943296.123", "1577943296.1235", "1577943296.12346", "1577943296.123456"},
				},
			},
			{
				Query: "select unix_timestamp(d), substring(cast(unix_timestamp(tt) as char(128)), -6) from t;",
				Expected: []sql.Row{
					{"1577898000", "123456"},
				},
			},
		},
	},
	{
		Name:        "unix_timestamp with binary string literals",
		Dialect:     "mysql",
		SetUpScript: []string{"set time_zone = 'UTC';"},
		Assertions: []ScriptTestAssertion{
			{
				Query:    "select unix_timestamp(x'32303030');",
				Expected: []sql.Row{{0}},
			},
			{
				Query:    "show warnings;",
				Expected: []sql.Row{{"Warning", mysql.ERTruncatedWrongValue, "Incorrect datetime value: 0x32303030"}},
			},
			{
				// TODO: server engine is not respecting timezone
				SkipResultCheckOnServerEngine: true,
				Query:                         "select unix_timestamp(x'323031382d30352d30322031323a33343a3536');",
				Expected:                      []sql.Row{{1525264496}},
			},
			{
				// TODO: server engine is not respecting timezone
				SkipResultCheckOnServerEngine: true,
				Query:                         "select unix_timestamp(0x323031382d30352d30322031323a33343a35362e313233);",
				Expected:                      []sql.Row{{"1525264496.123"}},
			},
		},
	},
	{
		Name:    "unix_timestamp script tests",
		Dialect: "mysql",
		SetUpScript: []string{
			"set time_zone = 'UTC';",
			"create table t1 (i int primary key, v varchar(100));",
			"insert into t1 values (0, '2000-01-01 12:34:56');",
			"insert into t1 values (1, '2000-01-01 12:34:56.1');",
			"insert into t1 values (2, '2000-01-01 12:34:56.12');",
			"insert into t1 values (3, '2000-01-01 12:34:56.123');",
			"insert into t1 values (4, '2000-01-01 12:34:56.1234');",
			"insert into t1 values (5, '2000-01-01 12:34:56.12345');",
			"insert into t1 values (6, '2000-01-01 12:34:56.123456');",
		},
		Assertions: []ScriptTestAssertion{
			{
				// TODO: server engine is not respecting timezone
				SkipResultCheckOnServerEngine: true,
				Query:                         "select i, unix_timestamp(v) from t1",
				Expected: []sql.Row{
					{0, "946730096.000000"},
					{1, "946730096.100000"},
					{2, "946730096.120000"},
					{3, "946730096.123000"},
					{4, "946730096.123400"},
					{5, "946730096.123450"},
					{6, "946730096.123456"},
				},
			},
		},
	},
	{
		// PostgreSQL has no DATETIME type or SHOW WARNINGS.
		Dialect:     "mysql",
		Name:        "delimited datetime strings with trailing delimiters and zero-padded time portions",
		SetUpScript: []string{},
		Assertions: []ScriptTestAssertion{
			{
				Query:    "select cast('2012-12-12 12:' as datetime);",
				Expected: []sql.Row{{time.Date(2012, time.December, 12, 12, 0, 0, 0, time.UTC)}},
			},
			{
				Query:    "show warnings;",
				Expected: []sql.Row{},
			},
			{
				Query:    "select cast('2012-12-12 12:12:' as datetime);",
				Expected: []sql.Row{{time.Date(2012, time.December, 12, 12, 12, 0, 0, time.UTC)}},
			},
			{
				Query:    "show warnings;",
				Expected: []sql.Row{},
			},
			{
				Query:    "select cast('2012-12-12 12:12:0012' as datetime);",
				Expected: []sql.Row{{time.Date(2012, time.December, 12, 12, 12, 12, 0, time.UTC)}},
			},
			{
				Query:    "show warnings;",
				Expected: []sql.Row{},
			},
		},
	},
	{
		// MySQL 8.0.19 and later read a UTC offset written straight after the seconds, and convert the instant it
		// names to the session time zone.
		Name:    "datetime strings with a utc offset",
		Dialect: "mysql",
		SetUpScript: []string{
			"set time_zone = '+00:00';",
			"create table t (pk int primary key, dt datetime(6), ts timestamp, d date);",
			"insert into t values (1, '2026-04-01 06:30:00+02:00', '2026-04-01T06:30:00+02:00', '2026-04-01');",
		},
		Assertions: []ScriptTestAssertion{
			{
				Query:    "select timestamp '2026-04-01 06:30:00+02:00';",
				Expected: []sql.Row{{time.Date(2026, 4, 1, 4, 30, 0, 0, time.UTC)}},
			},
			{
				Query:          "select timestamp '2026-04-01 06:30:00+05:00+02:00';",
				ExpectedErrStr: "Incorrect DATETIME value: '2026-04-01 06:30:00+05:00+02:00'",
			},
			{
				Query:    "select dt, ts from t;",
				Expected: []sql.Row{{time.Date(2026, 4, 1, 4, 30, 0, 0, time.UTC), time.Date(2026, 4, 1, 4, 30, 0, 0, time.UTC)}},
			},
			{
				Query:    "select count(*) from t where dt > '2026-04-01 06:30:00+03:00' and ts > '2026-04-01 06:30:00+03:00';",
				Expected: []sql.Row{{int64(1)}},
			},
			{
				// MySQL answers 0: it drops the offset where it does not fold the string into a DATETIME, as against a DATE.
				Query:    "select count(*) from t where d = '2026-04-01 02:00:00+02:00';",
				Expected: []sql.Row{{int64(1)}},
			},
			{
				Query: "select cast('2026-04-01 06:30:00+02:00' as datetime), cast('2026-04-01T06:30:00+02:00' as datetime), cast('2026-04-01 06:30:00-05:30' as datetime);",
				Expected: []sql.Row{{
					time.Date(2026, 4, 1, 4, 30, 0, 0, time.UTC), time.Date(2026, 4, 1, 4, 30, 0, 0, time.UTC),
					time.Date(2026, 4, 1, 12, 0, 0, 0, time.UTC),
				}},
			},
			{
				Query:    "select date('2026-04-02 01:00:00+02:00'), datediff('2026-04-02 01:00:00+02:00', '2026-04-01'), timestamp('2026-04-01 06:30:00+02:00');",
				Expected: []sql.Row{{time.Date(2026, 4, 1, 0, 0, 0, 0, time.UTC), int64(0), time.Date(2026, 4, 1, 4, 30, 0, 0, time.UTC)}},
			},
			{
				Query:                           "select cast('2026-04-01 06:30:00-00:00' as datetime);",
				Expected:                        []sql.Row{{nil}},
				ExpectedWarning:                 1292,
				ExpectedWarningsCount:           1,
				ExpectedWarningMessageSubstring: "Incorrect datetime value: '2026-04-01 06:30:00-00:00'",
			},
			{
				// a Z is not an offset
				Query:                           "select cast('2026-04-01 06:30:00Z' as datetime);",
				Expected:                        []sql.Row{{time.Date(2026, 4, 1, 6, 30, 0, 0, time.UTC)}},
				ExpectedWarning:                 1292,
				ExpectedWarningsCount:           1,
				ExpectedWarningMessageSubstring: "Truncated incorrect datetime value: '2026-04-01 06:30:00Z'",
			},
			{
				Query:    "set time_zone = '+05:00';",
				Expected: []sql.Row{{types.NewOkResult(0)}},
			},
			{
				Query: "select cast('2026-04-01 06:30:00+02:00' as datetime), cast('2026-04-01T06:30:00+02:00' as datetime), cast('2026-04-01 06:30:00+00:00' as datetime), unix_timestamp('2026-04-01 06:30:00+02:00');",
				Expected: []sql.Row{{
					time.Date(2026, 4, 1, 9, 30, 0, 0, time.UTC), time.Date(2026, 4, 1, 9, 30, 0, 0, time.UTC),
					time.Date(2026, 4, 1, 11, 30, 0, 0, time.UTC), int64(1775017800),
				}},
			},
		},
	},
	{
		// https://github.com/dolthub/dolt/issues/10088
		Name:    "datetime with zero date and non-zero times",
		Dialect: "mysql",
		SetUpScript: []string{
			"create table t (i int primary key, d datetime(6));",
		},
		Assertions: []ScriptTestAssertion{
			{
				Query: "insert into t values (0, '0000-00-00 12:34:56');",
				Expected: []sql.Row{
					{types.NewOkResult(1)},
				},
			},
			{
				Query: "insert into t values (1, '0000-00-00 00:00:00.123456');",
				Expected: []sql.Row{
					{types.NewOkResult(1)},
				},
			},
			{
				Query: "insert into t values (2, '0000-00-00 12:34:56.123456');",
				Expected: []sql.Row{
					{types.NewOkResult(1)},
				},
			},
			{
				Query: "select * from t;",
				Expected: []sql.Row{
					{0, time.Date(0, 0, 0, 12, 34, 56, 0, time.UTC)},
					{1, time.Date(0, 0, 0, 0, 0, 0, 123456000, time.UTC)},
					{2, time.Date(0, 0, 0, 12, 34, 56, 123456000, time.UTC)},
				},
			},
		},
	},

	// Time Tests
	{
		Dialect: "mysql",
		Name:    "time with precision",
		SetUpScript: []string{
			"create table tbl (t0 time(0), t1 time(1), t2 time(2), t3 time(3), t4 time(4), t5 time(5), t6 time(6));",
		},
		Assertions: []ScriptTestAssertion{
			{
				Query: "insert into tbl values(" +
					"'12:34:56.123456', " +
					"'12:34:56.123456', " +
					"'12:34:56.123456', " +
					"'12:34:56.123456', " +
					"'12:34:56.123456', " +
					"'12:34:56.123456', " +
					"'12:34:56.123456'" +
					")",
				Expected: []sql.Row{
					{types.NewOkResult(1)},
				},
			},
			{
				Query: "select * from tbl;",
				Expected: []sql.Row{
					{
						types.Timespan(45296_000000),
						types.Timespan(45296_100000),
						types.Timespan(45296_120000),
						types.Timespan(45296_123000),
						types.Timespan(45296_123500),
						types.Timespan(45296_123460),
						types.Timespan(45296_123456),
					},
				},
			},
		},
	},
	{
		Dialect: "mysql",
		Name:    "SEC_TO_TIME result precision for NULL and YEAR arguments",
		SetUpScript: []string{
			"CREATE TABLE sec_to_time_year (id INT PRIMARY KEY, y YEAR)",
			"INSERT INTO sec_to_time_year VALUES (1, 2000)",
		},
		Assertions: []ScriptTestAssertion{
			{
				Query:    "SELECT SEC_TO_TIME(NULL), SEC_TO_TIME(y) FROM sec_to_time_year",
				Expected: []sql.Row{{nil, types.Timespan(2000_000000)}},
			},
			{
				Query:    "CREATE TABLE sec_to_time_prec AS SELECT SEC_TO_TIME(NULL) AS n, SEC_TO_TIME(y) AS y FROM sec_to_time_year",
				Expected: []sql.Row{{types.NewOkResult(1)}},
			},
			{
				Query: "SHOW CREATE TABLE sec_to_time_prec",
				Expected: []sql.Row{{"sec_to_time_prec", "CREATE TABLE `sec_to_time_prec` (\n" +
					"  `n` time,\n" +
					"  `y` time\n" +
					") ENGINE=InnoDB DEFAULT CHARSET=utf8mb4 COLLATE=utf8mb4_0900_bin"}},
			},
		},
	},
	{
		// https://github.com/dolthub/dolt/issues/12792
		// Expected values were verified against MySQL 8.4.
		Dialect: "mysql",
		Name:    "PERIOD_ADD and PERIOD_DIFF",
		SetUpScript: []string{
			"CREATE TABLE period_orders (id INT PRIMARY KEY, d DATE)",
			"INSERT INTO period_orders VALUES (1, '2026-01-05'), (2, '2026-03-10'), (3, '2026-12-31'), (4, NULL)",
		},
		Assertions: []ScriptTestAssertion{
			{
				Query:    "SELECT id, PERIOD_DIFF(DATE_FORMAT(d, '%Y%m'), 202601), PERIOD_ADD(202601, id) FROM period_orders ORDER BY id",
				Expected: []sql.Row{{1, int64(0), int64(202602)}, {2, int64(2), int64(202603)}, {3, int64(11), int64(202604)}, {4, nil, int64(202605)}},
			},
			{
				Query:    "SELECT PERIOD_DIFF(DATE_FORMAT(d, '%Y%m'), 202601) AS m, COUNT(*) FROM period_orders GROUP BY m ORDER BY m",
				Expected: []sql.Row{{nil, 1}, {int64(0), 1}, {int64(2), 1}, {int64(11), 1}},
			},
			{
				Query:    "SELECT PERIOD_ADD(202601, 3) = 202604, PERIOD_DIFF(202612, 202601) + 1",
				Expected: []sql.Row{{true, int64(12)}},
			},
			{
				Query:    "SELECT PERIOD_ADD(202601, 3)",
				Expected: []sql.Row{{int64(202604)}},
			},
			{
				Query:    "SELECT PERIOD_ADD(202612, 1)",
				Expected: []sql.Row{{int64(202701)}},
			},
			{
				Query:    "SELECT PERIOD_ADD(202601, -1)",
				Expected: []sql.Row{{int64(202512)}},
			},
			{
				Query:    "SELECT PERIOD_ADD(2601, 3)",
				Expected: []sql.Row{{int64(202604)}},
			},
			{
				Query:    "SELECT PERIOD_ADD(6912, 1)",
				Expected: []sql.Row{{int64(207001)}},
			},
			{
				Query:    "SELECT PERIOD_ADD(7001, 1)",
				Expected: []sql.Row{{int64(197002)}},
			},
			{
				Query:    "SELECT PERIOD_ADD(101, -2)",
				Expected: []sql.Row{{int64(200011)}},
			},
			{
				Query:    "SELECT PERIOD_ADD(1, 1)",
				Expected: []sql.Row{{int64(200002)}},
			},
			{
				Query:    "SELECT PERIOD_ADD(12, 1)",
				Expected: []sql.Row{{int64(200101)}},
			},
			{
				Query:       "SELECT PERIOD_ADD(13, 1)",
				ExpectedErr: sql.ErrWrongArguments,
			},
			{
				Query:       "SELECT PERIOD_ADD(0, 5)",
				ExpectedErr: sql.ErrWrongArguments,
			},
			{
				Query:       "SELECT PERIOD_ADD(0, 0)",
				ExpectedErr: sql.ErrWrongArguments,
			},
			{
				Query:       "SELECT PERIOD_ADD(202613, 1)",
				ExpectedErr: sql.ErrWrongArguments,
			},
			{
				Query:       "SELECT PERIOD_ADD(202600, 1)",
				ExpectedErr: sql.ErrWrongArguments,
			},
			{
				Query:       "SELECT PERIOD_ADD(-202601, 1)",
				ExpectedErr: sql.ErrWrongArguments,
			},
			{
				Query:    "SELECT PERIOD_ADD(202601.6, 1)",
				Expected: []sql.Row{{int64(202603)}},
			},
			{
				Query:    "SELECT PERIOD_ADD(202601.4, 1)",
				Expected: []sql.Row{{int64(202602)}},
			},
			{
				Query:    "SELECT PERIOD_ADD(202601, 1.5)",
				Expected: []sql.Row{{int64(202603)}},
			},
			{
				Query:    "SELECT PERIOD_ADD(202601, 1.4)",
				Expected: []sql.Row{{int64(202602)}},
			},
			{
				Query:    "SELECT PERIOD_ADD('202601', '3')",
				Expected: []sql.Row{{int64(202604)}},
			},
			{
				Query:       "SELECT PERIOD_ADD('2026-01', 3)",
				ExpectedErr: sql.ErrWrongArguments,
			},
			{
				Query:       "SELECT PERIOD_ADD('abc', 3)",
				ExpectedErr: sql.ErrWrongArguments,
			},
			{
				Query:                 "SELECT PERIOD_ADD(202601, 'abc')",
				Expected:              []sql.Row{{int64(202601)}},
				ExpectedWarning:       1292,
				ExpectedWarningsCount: 1,
			},
			{
				Query:    "SELECT PERIOD_ADD(NULL, 3)",
				Expected: []sql.Row{{nil}},
			},
			{
				Query:    "SELECT PERIOD_ADD(202601, NULL)",
				Expected: []sql.Row{{nil}},
			},
			{
				Query:    "SELECT PERIOD_ADD(199901, 12000)",
				Expected: []sql.Row{{int64(299901)}},
			},
			{
				Query:    "SELECT PERIOD_ADD(202601, -2026*12)",
				Expected: []sql.Row{{int64(0)}},
			},
			{
				Query:    "SELECT PERIOD_ADD(202601, -2025*12-1)",
				Expected: []sql.Row{{int64(200012)}},
			},
			{
				Query:    "SELECT PERIOD_ADD(202601, -30000)",
				Expected: []sql.Row{{int64(6148914691236469777)}},
			},
			{
				Query:    "SELECT PERIOD_ADD(99999912, 1)",
				Expected: []sql.Row{{int64(100000001)}},
			},
			{
				Query:    "SELECT PERIOD_ADD(9999912, 1)",
				Expected: []sql.Row{{int64(10000001)}},
			},
			{
				Query:    "SELECT PERIOD_ADD(100001, 1)",
				Expected: []sql.Row{{int64(100002)}},
			},
			{
				Query:    "SELECT PERIOD_ADD(10001, 1)",
				Expected: []sql.Row{{int64(10002)}},
			},
			{
				Query:    "SELECT PERIOD_ADD(999912, 1)",
				Expected: []sql.Row{{int64(1000001)}},
			},
			{
				Query:    "SELECT PERIOD_ADD(1000001, 1)",
				Expected: []sql.Row{{int64(1000002)}},
			},
			{
				Query:    "SELECT PERIOD_ADD(202601, 9223372036854775807)",
				Expected: []sql.Row{{int64(3074457345618461144)}},
			},
			{
				Query:    "SELECT PERIOD_ADD(9223372036854775807, 1)",
				Expected: []sql.Row{{int64(-9223372036854775808)}},
			},
			{
				Query:       "SELECT PERIOD_ADD(18446744073709551615, 1)",
				ExpectedErr: sql.ErrWrongArguments,
			},
			{
				Query:    "SELECT PERIOD_ADD(202601, 18446744073709551615)",
				Expected: []sql.Row{{int64(202512)}},
			},
			{
				Query:    "SELECT PERIOD_ADD(202601, -9223372036854775808)",
				Expected: []sql.Row{{int64(3074457345618461145)}},
			},
			{
				Query:    "SELECT PERIOD_ADD(TRUE, 1)",
				Expected: []sql.Row{{int64(200002)}},
			},
			{
				Query:       "SELECT PERIOD_ADD(20260115, 1)",
				ExpectedErr: sql.ErrWrongArguments,
			},
			{
				Query:       "SELECT PERIOD_ADD(DATE '2026-01-15', 1)",
				ExpectedErr: sql.ErrWrongArguments,
			},
			{
				Query:       "SELECT PERIOD_ADD(1e10, 1)",
				ExpectedErr: sql.ErrWrongArguments,
			},
			{
				Query:       "SELECT PERIOD_ADD(4294967295, 1)",
				ExpectedErr: sql.ErrWrongArguments,
			},
			{
				Query:       "SELECT PERIOD_ADD(4294967296, 1)",
				ExpectedErr: sql.ErrWrongArguments,
			},
			{
				Query:    "SELECT PERIOD_ADD(429496729512, 1)",
				Expected: []sql.Row{{int64(429496729601)}},
			},
			{
				Query:    "SELECT PERIOD_ADD(202601, 4294967296)",
				Expected: []sql.Row{{int64(35791596705)}},
			},
			{
				Query:    "SELECT PERIOD_ADD(202601, 4294967295)",
				Expected: []sql.Row{{int64(35791596704)}},
			},
			{
				Query:    "SELECT PERIOD_ADD(202601, 2147483648)",
				Expected: []sql.Row{{int64(17895899609)}},
			},
			{
				Query:    "SELECT PERIOD_ADD(202601, -2147483649)",
				Expected: []sql.Row{{int64(6148914673341022680)}},
			},
			{
				Query:    "SELECT PERIOD_ADD(202601, 0)",
				Expected: []sql.Row{{int64(202601)}},
			},
			{
				Query:    "SELECT PERIOD_ADD(7012, 0)",
				Expected: []sql.Row{{int64(197012)}},
			},
			{
				Query:    "SELECT PERIOD_ADD(6912, 0)",
				Expected: []sql.Row{{int64(206912)}},
			},
			{
				Query:    "SELECT PERIOD_ADD(1212, 0)",
				Expected: []sql.Row{{int64(201212)}},
			},
			{
				Query:    "SELECT PERIOD_ADD(100012, 0)",
				Expected: []sql.Row{{int64(100012)}},
			},
			{
				Query:    "SELECT PERIOD_DIFF(202612, 202601)",
				Expected: []sql.Row{{int64(11)}},
			},
			{
				Query:    "SELECT PERIOD_DIFF(202601, 202612)",
				Expected: []sql.Row{{int64(-11)}},
			},
			{
				Query:    "SELECT PERIOD_DIFF(2612, 2601)",
				Expected: []sql.Row{{int64(11)}},
			},
			{
				Query:    "SELECT PERIOD_DIFF(2612, 202601)",
				Expected: []sql.Row{{int64(11)}},
			},
			{
				Query:    "SELECT PERIOD_DIFF(7001, 6912)",
				Expected: []sql.Row{{int64(-1199)}},
			},
			{
				Query:    "SELECT PERIOD_DIFF(6912, 7001)",
				Expected: []sql.Row{{int64(1199)}},
			},
			{
				Query:       "SELECT PERIOD_DIFF(0, 202601)",
				ExpectedErr: sql.ErrWrongArguments,
			},
			{
				Query:       "SELECT PERIOD_DIFF(202601, 0)",
				ExpectedErr: sql.ErrWrongArguments,
			},
			{
				Query:       "SELECT PERIOD_DIFF(0, 0)",
				ExpectedErr: sql.ErrWrongArguments,
			},
			{
				Query:       "SELECT PERIOD_DIFF(202613, 202601)",
				ExpectedErr: sql.ErrWrongArguments,
			},
			{
				Query:       "SELECT PERIOD_DIFF(202601, 202600)",
				ExpectedErr: sql.ErrWrongArguments,
			},
			{
				Query:       "SELECT PERIOD_DIFF(-202601, 202601)",
				ExpectedErr: sql.ErrWrongArguments,
			},
			{
				Query:    "SELECT PERIOD_DIFF(202601.6, 202601)",
				Expected: []sql.Row{{int64(1)}},
			},
			{
				Query:    "SELECT PERIOD_DIFF('202612', '202601')",
				Expected: []sql.Row{{int64(11)}},
			},
			{
				Query:       "SELECT PERIOD_DIFF('abc', 202601)",
				ExpectedErr: sql.ErrWrongArguments,
			},
			{
				Query:    "SELECT PERIOD_DIFF(NULL, 202601)",
				Expected: []sql.Row{{nil}},
			},
			{
				Query:    "SELECT PERIOD_DIFF(202601, NULL)",
				Expected: []sql.Row{{nil}},
			},
			{
				Query:    "SELECT PERIOD_DIFF(1, 1)",
				Expected: []sql.Row{{int64(0)}},
			},
			{
				Query:    "SELECT PERIOD_DIFF(99999912, 1)",
				Expected: []sql.Row{{int64(11975999)}},
			},
			{
				Query:    "SELECT PERIOD_DIFF(9223372036854775807, 1)",
				Expected: []sql.Row{{int64(1106804644422549102)}},
			},
			{
				Query:       "SELECT PERIOD_DIFF(18446744073709551615, 1)",
				ExpectedErr: sql.ErrWrongArguments,
			},
			{
				Query:       "SELECT PERIOD_DIFF(4294967296, 202601)",
				ExpectedErr: sql.ErrWrongArguments,
			},
			{
				Query:       "SELECT PERIOD_DIFF(DATE '2026-01-15', 202601)",
				ExpectedErr: sql.ErrWrongArguments,
			},
			{
				Query:       "SELECT PERIOD_DIFF(20260115, 202601)",
				ExpectedErr: sql.ErrWrongArguments,
			},
			{
				Query:    "SELECT PERIOD_DIFF(1.5, 1)",
				Expected: []sql.Row{{int64(1)}},
			},
			{
				Query:    "SELECT PERIOD_DIFF(TRUE, 1)",
				Expected: []sql.Row{{int64(0)}},
			},
			{
				Query:    "SELECT PERIOD_ADD(1.5, 1)",
				Expected: []sql.Row{{int64(200003)}},
			},
		},
	},
	{
		Name:    "DATE, TIME, and TIMESTAMP literals",
		Dialect: "mysql",
		Assertions: []ScriptTestAssertion{
			{
				Query:    "SELECT DATE'2020-02-29' + 0, DATE'2020-02-29' + 1, DATE'2020-02-29' * 1, CAST(DATE'2020-02-29' AS SIGNED), DATE'2020-02-29' + DATE'2020-02-01', DATE'0001-01-01' + 0, DATE'9999-12-31' + 0;",
				Expected: []sql.Row{{int64(20200229), int64(20200230), int64(20200229), int64(20200229), int64(40400430), int64(10101), int64(99991231)}},
			},
			{
				Query:    "SELECT DATE'2020-02-29' DIV 1, ABS(DATE'2020-02-29'), CONCAT('a', 0 + DATE'2020-02-29'), TIMESTAMP'2020-02-29 12:34:56' + 0;",
				Expected: []sql.Row{{int64(20200229), float64(20200229), "a20200229", int64(20200229123456)}},
			},
			{
				Query:    "SELECT TIMESTAMP'1000-01-01 00:00:00', TIMESTAMP'2050-01-01 00:00:00', DATE'20200229', TIME'1 12:34:56';",
				Expected: []sql.Row{{time.Date(1000, 1, 1, 0, 0, 0, 0, time.UTC), time.Date(2050, 1, 1, 0, 0, 0, 0, time.UTC), time.Date(2020, 2, 29, 0, 0, 0, 0, time.UTC), types.Timespan(131696_000000)}},
			},
			{
				Query:    "SELECT CAST(TIME'12:34:56.1234567' AS CHAR), CAST(TIME'12:34:56.9999999' AS CHAR), CAST(TIME'12:34:56.12345649' AS CHAR), CAST(TIME'12:34:56.12345644' AS CHAR), CAST(TIME'- 12:34:56' AS CHAR), CAST(TIMESTAMP'2020-02-29 12:34:56.1234567' AS CHAR), CAST(TIMESTAMP'2020-02-29 23:59:59.9999999' AS CHAR), CAST(TIME'838:59:59.000000' AS CHAR), CAST(TIME'-838:59:59.000000' AS CHAR), CAST(TIME'34 22:59:59' AS CHAR), CAST(TIME'0 12' AS CHAR), CAST('1 12:34:56' AS TIME), CAST('-1 12:34:56' AS TIME);",
				Expected: []sql.Row{{"12:34:56.123457", "12:34:57.000000", "12:34:56.123457", "12:34:56.123456", "-12:34:56", "2020-02-29 12:34:56.123457", "2020-03-01 00:00:00.000000", "838:59:59.000000", "-838:59:59.000000", "838:59:59", "12:00:00", types.Timespan(131696_000000), types.Timespan(-131696_000000)}},
			},
			{
				Query:    "SELECT CAST(TIME'12:34:56.7' AS TIME), CAST(TIME'12:34:56.4' AS TIME), CAST(TIME'-01:02:03.7' AS TIME), CAST(TIME'12:34:59.5' AS TIME);",
				Expected: []sql.Row{{types.Timespan(45297_000000), types.Timespan(45296_000000), types.Timespan(-3724_000000), types.Timespan(45300_000000)}},
			},
			{
				Query:    "SELECT CONCAT(DATE'2020-02-29', 'x'), CONCAT(TIME'12:34:56', 'x'), CONCAT(TIME'12:34:56.7', 'x'), LENGTH(DATE'2020-02-29'), LENGTH(TIME'12:34:56'), IF(1, DATE'2020-02-29', 'x'), COALESCE(NULL, DATE'2020-02-29', 'x'), SUBSTRING(DATE'2020-02-29', 1, 12), REPLACE(DATE'2020-02-29', '-', '/'), CONCAT_WS(',', DATE'2020-02-29', TIME'12:34:56'), HEX(DATE'2020-02-29'), MD5(DATE'2020-02-29') = MD5('2020-02-29');",
				Expected: []sql.Row{{"2020-02-29x", "12:34:56x", "12:34:56.7x", int32(10), int32(8), "2020-02-29", "2020-02-29", "2020-02-29", "2020/02/29", "2020-02-29,12:34:56", "323032302D30322D3239", true}},
			},
			{
				Query: "SELECT JSON_OBJECT('a', DATE'2020-02-29'), JSON_ARRAY(TIME'12:34:56'), FLOOR(TIME'12:34:56'), FLOOR(TIME'-01:02:03.5');",
				Expected: []sql.Row{{
					types.MustJSON(`{"a": "2020-02-29"}`),
					types.MustJSON(`["12:34:56.000000"]`),
					float64(123456),
					float64(-10204),
				}},
			},
			{
				Query:       "SELECT DATE'not-a-date';",
				ExpectedErr: sql.ErrIncorrectValue,
			},
			{
				Query:       "SELECT DATE'0000-00-00';",
				ExpectedErr: sql.ErrIncorrectValue,
			},
			{
				Query:       "SELECT DATE'2020-02-30';",
				ExpectedErr: sql.ErrIncorrectValue,
			},
			{
				Query:       "SELECT DATE'2020-02-29T';",
				ExpectedErr: sql.ErrIncorrectValue,
			},
			{
				Query:       "SELECT DATE'2020-02-29 00:00:00';",
				ExpectedErr: sql.ErrIncorrectValue,
			},
			{
				Query:       "SELECT DATE'2020-02-29 12:34:56';",
				ExpectedErr: sql.ErrIncorrectValue,
			},
			{
				Query:       "SELECT TIME'839:00:00';",
				ExpectedErr: sql.ErrIncorrectValue,
			},
			{
				Query:       "SELECT TIME'838:59:59.5';",
				ExpectedErr: sql.ErrIncorrectValue,
			},
			{
				Query:       "SELECT TIME'838:59:59.000001';",
				ExpectedErr: sql.ErrIncorrectValue,
			},
			{
				Query:       "SELECT TIME'35 00:00:00';",
				ExpectedErr: sql.ErrIncorrectValue,
			},
			{
				Query:       "SELECT TIME'2020-02-29 12:34:56';",
				ExpectedErr: sql.ErrIncorrectValue,
			},
			{
				Query:       "SELECT TIME'20200229123456';",
				ExpectedErr: sql.ErrIncorrectValue,
			},
			{
				Query:       "SELECT TIME'- 1 12:34:56';",
				ExpectedErr: sql.ErrIncorrectValue,
			},
			{
				Query:       "SELECT TIMESTAMP'not-a-ts';",
				ExpectedErr: sql.ErrIncorrectValue,
			},
			{
				Query:       "SELECT TIMESTAMP'0000-00-00 00:00:00';",
				ExpectedErr: sql.ErrIncorrectValue,
			},
			{
				Query:       "SELECT TIMESTAMP'2020-02-29';",
				ExpectedErr: sql.ErrIncorrectValue,
			},
			{
				Query:       "SELECT TIMESTAMP'2020-02-29 12:34:56 +02:00';",
				ExpectedErr: sql.ErrIncorrectValue,
			},
			{
				Query:       "SELECT TIMESTAMP'20200229123456+02:00';",
				ExpectedErr: sql.ErrIncorrectValue,
			},
			{
				Query:       "SELECT TIMESTAMP'2020-02-29 12:34+02:00';",
				ExpectedErr: sql.ErrIncorrectValue,
			},
		},
	},
	{
		Name:    "DATE, TIME, and TIMESTAMP literals with indexes, DDL, time_zone, and sql_mode",
		Dialect: "mysql",
		SetUpScript: []string{
			"CREATE TABLE idx_vc_lit (id INT PRIMARY KEY, s VARCHAR(30), KEY idx_s (s));",
			"INSERT INTO idx_vc_lit VALUES (1, '2020-02-29'), (2, '2020-02-29 00:00:00'), (3, '2020/02/29'), (4, '2020-03-01'), (5, '2020-02-28');",
			"CREATE TABLE time_round_ins (id INT PRIMARY KEY, t TIME);",
			"INSERT INTO time_round_ins VALUES (1, TIME'12:34:56.7'), (2, TIME'12:34:56.4'), (3, TIME'-01:02:03.7');",
			"CREATE TABLE lit_ddl (id INT PRIMARY KEY, d_def INT DEFAULT (DATE'2020-02-29' + 0), d_gen INT GENERATED ALWAYS AS (DATE'2020-02-29' + id) STORED, n INT CHECK (n < DATE'2020-02-29' + 0));",
			"INSERT INTO lit_ddl (id, n) VALUES (1, 5000);",
			"CREATE TABLE lit_varchar (id INT PRIMARY KEY, v VARCHAR(40));",
			"INSERT INTO lit_varchar VALUES (1, DATE'2020-02-29'), (2, TIME'12:34:56'), (3, TIME'12:34:56.78'), (4, TIMESTAMP'2020-02-29 12:34:56');",
			"CREATE TABLE lit_src (id INT PRIMARY KEY, d DATE, t TIME);",
			"INSERT INTO lit_src VALUES (10, '2020-02-29', '12:34:56');",
			"INSERT INTO lit_varchar SELECT 5, d FROM lit_src;",
			"INSERT INTO lit_varchar SELECT 6, t FROM lit_src;",
			"UPDATE lit_varchar SET v = DATE'2021-03-15' WHERE id = 4;",
		},
		Assertions: []ScriptTestAssertion{
			{
				Query:    "SELECT id FROM idx_vc_lit WHERE s = DATE'2020-02-29' ORDER BY id;",
				Expected: []sql.Row{{1}, {2}, {3}},
			},
			{
				Query:    "SELECT id FROM idx_vc_lit WHERE s >= DATE'2020-02-29' ORDER BY id;",
				Expected: []sql.Row{{1}, {2}, {3}, {4}},
			},
			{
				Query:    "SELECT id FROM idx_vc_lit WHERE s <= DATE'2020-02-29' ORDER BY id;",
				Expected: []sql.Row{{1}, {2}, {3}, {5}},
			},
			{
				Query: "SELECT id, t FROM time_round_ins ORDER BY id;",
				Expected: []sql.Row{
					{1, types.Timespan(45297_000000)},
					{2, types.Timespan(45296_000000)},
					{3, types.Timespan(-3724_000000)},
				},
			},
			{
				Query:    "SELECT id, d_def, d_gen, n FROM lit_ddl;",
				Expected: []sql.Row{{1, 20200229, 20200230, 5000}},
			},
			{
				Query: "SELECT id, v FROM lit_varchar ORDER BY id;",
				Expected: []sql.Row{
					{1, "2020-02-29"},
					{2, "12:34:56"},
					{3, "12:34:56.78"},
					{4, "2021-03-15"},
					{5, "2020-02-29"},
					{6, "12:34:56"},
				},
			},
			{
				Query:    "SELECT GROUP_CONCAT(DATE'2020-02-29'), GROUP_CONCAT(TIME'12:34:56') FROM lit_src;",
				Expected: []sql.Row{{"2020-02-29", "12:34:56"}},
			},
			{
				Query:       "INSERT INTO lit_ddl (id, n) VALUES (2, 20200229);",
				ExpectedErr: sql.ErrCheckConstraintViolated,
			},
			{
				Query:    "SET SESSION time_zone = '+05:00';",
				Expected: []sql.Row{{types.NewOkResult(0)}},
			},
			{
				Query:    "SELECT CAST(TIMESTAMP'2020-02-29 12:34:56+02:00' AS CHAR), CAST(TIMESTAMP'2020-02-29 12:34:56-03:00' AS CHAR), CAST(TIMESTAMP'2020-02-29 12:34:56' AS CHAR);",
				Expected: []sql.Row{{"2020-02-29 15:34:56", "2020-02-29 20:34:56", "2020-02-29 12:34:56"}},
			},
			{
				Query:    "SET SESSION time_zone = '+00:00';",
				Expected: []sql.Row{{types.NewOkResult(0)}},
			},
			{
				Query:    "SELECT CAST(TIMESTAMP'2020-02-29 12:34:56+02:00' AS CHAR), CAST(TIMESTAMP'2020-02-29 12:34:56.123+02:00' AS CHAR), CAST(TIMESTAMP'2020-02-29T12:34:56+02:00' AS CHAR);",
				Expected: []sql.Row{{"2020-02-29 10:34:56", "2020-02-29 10:34:56.123", "2020-02-29 10:34:56"}},
			},
			{
				Query:    "SET SESSION time_zone = DEFAULT;",
				Expected: []sql.Row{{types.NewOkResult(0)}},
			},
			{
				Query:    "SET SESSION sql_mode = '';",
				Expected: []sql.Row{{types.NewOkResult(0)}},
			},
			{
				Query:    "SELECT CAST(DATE'0000-00-00' AS CHAR), CAST(TIMESTAMP'0000-00-00 00:00:00' AS CHAR), DATE'2020-01-00', DATE'2020-00-01', DATE'2020-00-00', TIMESTAMP'2020-01-00 12:34:56';",
				Expected: []sql.Row{{"0000-00-00", "0000-00-00 00:00:00", "2020-01-00", "2020-00-01", "2020-00-00", "2020-01-00 12:34:56"}},
			},
			{
				Query:       "SELECT DATE'2020-02-30';",
				ExpectedErr: sql.ErrIncorrectValue,
			},
			{
				Query:    "SET SESSION sql_mode = 'NO_ZERO_IN_DATE';",
				Expected: []sql.Row{{types.NewOkResult(0)}},
			},
			{
				Query:       "SELECT DATE'2020-01-00';",
				ExpectedErr: sql.ErrIncorrectValue,
			},
			{
				Query:    "SET SESSION sql_mode = 'ALLOW_INVALID_DATES';",
				Expected: []sql.Row{{types.NewOkResult(0)}},
			},
			{
				Query:    "SELECT DATE'2020-02-30', DATE'2020-04-31', TIMESTAMP'2020-02-30 12:34:56', DATE'2020-01-00';",
				Expected: []sql.Row{{"2020-02-30", "2020-04-31", "2020-02-30 12:34:56", "2020-01-00"}},
			},
			{
				Query:       "SELECT DATE'2020-02-32';",
				ExpectedErr: sql.ErrIncorrectValue,
			},
			{
				Query:       "SELECT DATE'2020-13-01';",
				ExpectedErr: sql.ErrIncorrectValue,
			},
			{
				Query:    "SET SESSION sql_mode = DEFAULT;",
				Expected: []sql.Row{{types.NewOkResult(0)}},
			},
		},
	},
	{
		Name:    "DATE, TIME, and TIMESTAMP literals in user variables, defaults, generated columns, procedures, and ENUM/SET",
		Dialect: "mysql",
		SetUpScript: []string{
			"CREATE TABLE uv_varchar (id INT PRIMARY KEY, a VARCHAR(40), b VARCHAR(40));",
			"CREATE TABLE lit_def_gen (id INT PRIMARY KEY, d_def VARCHAR(30) DEFAULT (DATE'2020-02-29'), t_def VARCHAR(30) DEFAULT (TIME'12:34:56'), d_stored VARCHAR(30) GENERATED ALWAYS AS (DATE'2020-02-29') STORED, t_virt VARCHAR(30) GENERATED ALWAYS AS (TIME'12:34:56') VIRTUAL);",
			"INSERT INTO lit_def_gen (id) VALUES (1);",
			"INSERT INTO lit_def_gen (id, d_def, t_def) VALUES (2, DEFAULT, DEFAULT);",
			"CREATE TABLE lit_enum_set (id INT PRIMARY KEY, x ENUM('2020-02-29','b'), st SET('2020-02-29','b'), tx ENUM('12:34:56','b'));",
			"INSERT INTO lit_enum_set VALUES (1, DATE'2020-02-29', DATE'2020-02-29', TIME'12:34:56');",
			"CREATE PROCEDURE lit_proc(IN a VARCHAR(30), IN b VARCHAR(30)) SELECT a, CONCAT(a, 'x'), b;",
		},
		Assertions: []ScriptTestAssertion{
			{
				Query:    "SET @lit_d = DATE'2020-08-01', @lit_t = TIME'12:34:56', @lit_ts = TIMESTAMP'2020-08-01 12:34:56';",
				Expected: []sql.Row{{types.NewOkResult(0)}},
			},
			{
				Query:    "SELECT @lit_d, CONCAT(@lit_d, 'x'), LENGTH(@lit_d), @lit_t, @lit_ts;",
				Expected: []sql.Row{{"2020-08-01", "2020-08-01x", int32(10), "12:34:56", "2020-08-01 12:34:56"}},
			},
			{
				Query:    "SELECT JSON_OBJECT('x', @lit_d, 't', @lit_t), @lit_d + 0, @lit_t + 0;",
				Expected: []sql.Row{{types.MustJSON(`{"t": "12:34:56", "x": "2020-08-01"}`), float64(2020), float64(12)}},
			},
			{
				Query:    "INSERT INTO uv_varchar VALUES (30, @lit_d, CONCAT(@lit_d));",
				Expected: []sql.Row{{types.NewOkResult(1)}},
			},
			{
				Query:    "SELECT id, a, b FROM uv_varchar;",
				Expected: []sql.Row{{30, "2020-08-01", "2020-08-01"}},
			},
			{
				Query: "SELECT id, d_def, t_def, d_stored, t_virt FROM lit_def_gen ORDER BY id;",
				Expected: []sql.Row{
					{1, "2020-02-29", "12:34:56", "2020-02-29", "12:34:56"},
					{2, "2020-02-29", "12:34:56", "2020-02-29", "12:34:56"},
				},
			},
			{
				Query:    "CALL lit_proc(DATE'2020-02-29', TIME'12:34:56');",
				Expected: []sql.Row{{"2020-02-29", "2020-02-29x", "12:34:56"}},
			},
			{
				Query:    "SELECT id, x, st, tx FROM lit_enum_set;",
				Expected: []sql.Row{{1, "2020-02-29", "2020-02-29", "12:34:56"}},
			},
			{
				Query:    "SELECT CAST(x AS CHAR), CAST(st AS CHAR), CAST(tx AS CHAR) FROM lit_enum_set;",
				Expected: []sql.Row{{"2020-02-29", "2020-02-29", "12:34:56"}},
			},
		},
	},
	{
		Name:    "DATE, DATETIME, and TIME text conversions",
		Dialect: "mysql",
		SetUpScript: []string{
			"CREATE TABLE str_temporal (id INT PRIMARY KEY, n INT, d DATE, dt DATETIME, dt3 DATETIME(3), t TIME, t3 TIME(3), s VARCHAR(10));",
			"INSERT INTO str_temporal VALUES (1, -5, '2020-02-29', '2020-02-29 12:34:56', '2020-02-29 12:34:56.789', '12:34:56', '12:34:56.789', 'x'), (2, 7, '0001-01-01', '9999-12-31 23:59:59', '9999-12-31 23:59:59.001', '-01:02:03', '-01:02:03.456', 'y');",
		},
		Assertions: []ScriptTestAssertion{
			{
				Query: "SELECT id, CONCAT(s, d), CONCAT_WS(',', s, d), LENGTH(d), REPLACE(d, '-', '/'), LPAD(d, 12, '*'), RPAD(d, 12, '*') FROM str_temporal ORDER BY id;",
				Expected: []sql.Row{
					{1, "x2020-02-29", "x,2020-02-29", int32(10), "2020/02/29", "**2020-02-29", "2020-02-29**"},
					{2, "y0001-01-01", "y,0001-01-01", int32(10), "0001/01/01", "**0001-01-01", "0001-01-01**"},
				},
			},
			{
				Query: "SELECT id, CONCAT(s, dt3), CONCAT(s, t), CONCAT(s, t3), LENGTH(dt3), LENGTH(t), LENGTH(t3) FROM str_temporal ORDER BY id;",
				Expected: []sql.Row{
					{1, "x2020-02-29 12:34:56.789", "x12:34:56", "x12:34:56.789", int32(23), int32(8), int32(12)},
					{2, "y9999-12-31 23:59:59.001", "y-01:02:03", "y-01:02:03.456", int32(23), int32(9), int32(13)},
				},
			},
			{
				Query: "SELECT id, COALESCE(d, n), IFNULL(d, n), IF(id > 0, d, n), COALESCE(t, n), IFNULL(t, n), IF(id > 0, t, n) FROM str_temporal ORDER BY id;",
				Expected: []sql.Row{
					{1, "2020-02-29", "2020-02-29", "2020-02-29", "12:34:56", "12:34:56", "12:34:56"},
					{2, "0001-01-01", "0001-01-01", "0001-01-01", "-01:02:03", "-01:02:03", "-01:02:03"},
				},
			},
			{
				Query: "SELECT GROUP_CONCAT(d ORDER BY id), GROUP_CONCAT(t ORDER BY id), GROUP_CONCAT(dt3 ORDER BY id), GROUP_CONCAT(t3 ORDER BY id) FROM str_temporal;",
				Expected: []sql.Row{
					{"2020-02-29,0001-01-01", "12:34:56,-01:02:03", "2020-02-29 12:34:56.789,9999-12-31 23:59:59.001", "12:34:56.789,-01:02:03.456"},
				},
			},
			{
				Query: "SELECT id, CONCAT(DATE(dt), 'z'), CONCAT(DATE_ADD(d, INTERVAL 1 DAY), 'z'), CONCAT('a', CAST('2020-02-29' AS DATE)) FROM str_temporal ORDER BY id;",
				Expected: []sql.Row{
					{1, "2020-02-29z", "2020-03-01z", "a2020-02-29"},
					{2, "9999-12-31z", "0001-01-02z", "a2020-02-29"},
				},
			},
			{
				Query: "SELECT id, LEFT(d, 4), LEFT(d, 15), RIGHT(d, 4), SUBSTRING(d, 6), SUBSTRING_INDEX(d, '-', 2), REVERSE(d), REPEAT(d, 2), LOCATE('02', d), INSTR(d, '29'), TRIM(LEADING '20' FROM d) FROM str_temporal ORDER BY id;",
				Expected: []sql.Row{
					{1, "2020", "2020-02-29", "2-29", "02-29", "2020-02", "92-20-0202", "2020-02-292020-02-29", int64(2), int64(9), "-02-29"},
					{2, "0001", "0001-01-01", "1-01", "01-01", "0001-01", "10-10-1000", "0001-01-010001-01-01", int64(0), int64(0), "0001-01-01"},
				},
			},
			{
				Query: "SELECT id, CASE WHEN id = 1 THEN d ELSE 'x' END, CASE WHEN id = 1 THEN d ELSE 1 END, CASE WHEN id = 1 THEN t ELSE 'x' END, CASE WHEN id = 1 THEN t ELSE 1 END, ELT(1, d, 'x'), ELT(1, t, 'x') FROM str_temporal ORDER BY id;",
				Expected: []sql.Row{
					{1, "2020-02-29", "2020-02-29", "12:34:56", "12:34:56", "2020-02-29", "12:34:56"},
					{2, "x", "1", "x", "1", "0001-01-01", "-01:02:03"},
				},
			},
			{
				Query: "SELECT id, FIELD(d, '2020-02-29', '0001-01-01'), FIELD(d, '2020-02-29 00:00:00'), FIELD(d, 20200229, 10101), FIELD(t, '12:34:56', '-01:02:03'), FIELD(t, 123456, -10203), FIELD(t3, 123456.789, -10203.456), FIELD(d, '2020-02-29', 20200229) FROM str_temporal ORDER BY id;",
				Expected: []sql.Row{
					{1, int64(1), int64(0), int64(1), int64(1), int64(1), int64(1), int64(2)},
					{2, int64(2), int64(0), int64(2), int64(2), int64(2), int64(2), int64(0)},
				},
			},
			{
				Query:    "SELECT INSERT(d, 5, 3, '-XX'), HEX(d), HEX(t), QUOTE(d), QUOTE(t), d LIKE '2020-02-29', d LIKE '%00:00:00%', t LIKE '12:34:%', MD5(d) = MD5('2020-02-29'), SHA1(d) = SHA1('2020-02-29'), SHA2(d, 256) = SHA2('2020-02-29', 256), CRC32(d) = CRC32('2020-02-29'), TO_BASE64(d) = TO_BASE64('2020-02-29'), STRCMP(d, '2020-02-29') FROM str_temporal WHERE id = 1;",
				Expected: []sql.Row{{"2020-XX-29", "323032302D30322D3239", "31323A33343A3536", "'2020-02-29'", "'12:34:56'", true, false, true, true, true, true, true, true, int8(0)}},
			},
			{
				Query: "SELECT id, GREATEST(d, -5), LEAST(d, -5), GREATEST(d, 20200228), LEAST(d, 20200228), GREATEST(t, 0), LEAST(t, 0), GREATEST(d, 9), LEAST(d, 9) FROM str_temporal ORDER BY id;",
				Expected: []sql.Row{
					{1, "2020-02-29", "-5", "2020-02-29", "2020-02-28", "12:34:56", "0", "2020-02-29", "2020-02-29"},
					{2, "0001-01-01", "-5", "2020-02-28", "0001-01-01", "0", "-01:02:03", "0001-01-01", "0001-01-01"},
				},
			},
		},
	},
	{
		Name:    "DATE, DATETIME, and TIME JSON conversions",
		Dialect: "mysql",
		SetUpScript: []string{
			"CREATE TABLE json_temporal (id INT PRIMARY KEY, d DATE, dt DATETIME, dt3 DATETIME(3), t TIME, t3 TIME(3));",
			"INSERT INTO json_temporal VALUES (1, '2020-02-29', '2020-02-29 12:34:56', '2020-02-29 12:34:56.789', '12:34:56', '12:34:56.789'), (2, '0001-01-01', '9999-12-31 23:59:59', '9999-12-31 23:59:59.001', '-01:02:03', '-01:02:03.456');",
		},
		Assertions: []ScriptTestAssertion{
			{
				Query: "SELECT JSON_ARRAYAGG(d), JSON_ARRAYAGG(dt), JSON_ARRAYAGG(t), JSON_OBJECTAGG(d, t) FROM json_temporal;",
				Expected: []sql.Row{
					{
						types.MustJSON(`["2020-02-29", "0001-01-01"]`),
						types.MustJSON(`["2020-02-29 12:34:56.000000", "9999-12-31 23:59:59.000000"]`),
						types.MustJSON(`["12:34:56.000000", "-01:02:03.000000"]`),
						types.MustJSON(`{"0001-01-01": "-01:02:03.000000", "2020-02-29": "12:34:56.000000"}`),
					},
				},
			},
			{
				Query: "SELECT id, JSON_ARRAY(d), JSON_OBJECT('k', d), JSON_ARRAY(t), JSON_OBJECT('k', t), CAST(d AS JSON), CAST(t AS JSON) FROM json_temporal ORDER BY id;",
				Expected: []sql.Row{
					{
						1,
						types.MustJSON(`["2020-02-29"]`),
						types.MustJSON(`{"k": "2020-02-29"}`),
						types.MustJSON(`["12:34:56.000000"]`),
						types.MustJSON(`{"k": "12:34:56.000000"}`),
						types.MustJSON(`"2020-02-29"`),
						types.MustJSON(`"12:34:56.000000"`),
					},
					{
						2,
						types.MustJSON(`["0001-01-01"]`),
						types.MustJSON(`{"k": "0001-01-01"}`),
						types.MustJSON(`["-01:02:03.000000"]`),
						types.MustJSON(`{"k": "-01:02:03.000000"}`),
						types.MustJSON(`"0001-01-01"`),
						types.MustJSON(`"-01:02:03.000000"`),
					},
				},
			},
			{
				Query: "SELECT JSON_SET('{}', '$.d', d, '$.dt', dt, '$.dt3', dt3, '$.t', t, '$.t3', t3) FROM json_temporal WHERE id = 1;",
				Expected: []sql.Row{
					{types.MustJSON(`{"d": "2020-02-29", "dt": "2020-02-29 12:34:56.000000", "dt3": "2020-02-29 12:34:56.789000", "t": "12:34:56.000000", "t3": "12:34:56.789000"}`)},
				},
			},
		},
	},
	{
		Name:    "Temporal literals in numeric/JSON DML, precision preservation, TIME truthiness/casts, numeric comparisons, and stored procedures",
		Dialect: "mysql",
		SetUpScript: []string{
			"CREATE TABLE dml_src (id INT PRIMARY KEY, n INT, d DATE, dt DATETIME, dt3 DATETIME(3), t TIME, t3 TIME(3));",
			"INSERT INTO dml_src VALUES (1, -5, '2020-02-29', '2020-02-29 12:34:56', '2020-02-29 12:34:56.789', '12:34:56', '12:34:56.789'), (2, 7, '2021-03-15', '2021-03-15 01:02:03', '2021-03-15 01:02:03.456', '-01:02:03', '-01:02:03.456');",
			"CREATE TABLE dml_num (id INT PRIMARY KEY, n BIGINT, f DOUBLE, i INT, dc DECIMAL(20, 3));",
			"INSERT INTO dml_num VALUES (1, DATE'2020-02-29', DATE'2020-02-29', DATE'2020-02-29', DATE'2020-02-29');",
			"INSERT INTO dml_num VALUES (2, TIME'12:34:56', TIME'12:34:56', TIME'12:34:56', TIME'12:34:56');",
			"INSERT INTO dml_num VALUES (3, TIMESTAMP'2020-02-29 12:34:56', TIMESTAMP'2020-02-29 12:34:56', 0, TIMESTAMP'2020-02-29 12:34:56.789');",
			"INSERT INTO dml_num (id, n, f, dc) SELECT 4, d, d, d FROM dml_src WHERE id = 1;",
			"CREATE TABLE dml_json (id INT PRIMARY KEY, j JSON);",
			"CREATE PROCEDURE sp_local_date() BEGIN DECLARE c DATE; SET c = DATE'2020-02-29'; SELECT CONCAT(c, 'z'), c + 0; END;",
			"CREATE PROCEDURE sp_select_into_varchar() BEGIN DECLARE a VARCHAR(30); DECLARE b VARCHAR(30); SELECT d, t INTO a, b FROM dml_src WHERE id = 1; SELECT a, b; END;",
			"CREATE PROCEDURE sp_fetch_varchar() BEGIN DECLARE a VARCHAR(30); DECLARE b VARCHAR(30); DECLARE cur CURSOR FOR SELECT d, t FROM dml_src WHERE id = 1; OPEN cur; FETCH cur INTO a, b; CLOSE cur; SELECT a, b; END;",
		},
		Assertions: []ScriptTestAssertion{
			{
				Query: "SELECT id, n, f, i, dc FROM dml_num ORDER BY id;",
				Expected: []sql.Row{
					{1, int64(20200229), float64(20200229), int32(20200229), "20200229.000"},
					{2, int64(123456), float64(123456), int32(123456), "123456.000"},
					{3, int64(20200229123456), float64(20200229123456), int32(0), "20200229123456.789"},
					{4, int64(20200229000000), float64(20200229), nil, "20200229.000"},
				},
			},
			{
				Query:    "UPDATE dml_num SET n = DATE'2020-02-29', f = TIME'12:34:56', i = TIME'12:34:56', dc = TIME'12:34:56.789' WHERE id = 4;",
				Expected: []sql.Row{{types.OkResult{RowsAffected: 1, Info: plan.UpdateInfo{Matched: 1, Updated: 1}}}},
			},
			{
				Query:    "SELECT id, n, f, i, dc FROM dml_num WHERE id = 4;",
				Expected: []sql.Row{{4, int64(20200229), float64(123456), int32(123456), "123456.789"}},
			},
			{
				Query:          "INSERT INTO dml_json VALUES (1, DATE'2020-02-29');",
				ExpectedErrStr: `Invalid JSON text: "Invalid value."`,
			},
			{
				Query:          "INSERT INTO dml_json VALUES (2, TIME'12:34:56');",
				ExpectedErrStr: `Invalid JSON text: "Invalid value."`,
			},
			{
				Query:          "INSERT INTO dml_json VALUES (3, TIMESTAMP'2020-02-29 12:34:56');",
				ExpectedErrStr: `Invalid JSON text: "Invalid value."`,
			},
			{
				Query:    "SET SESSION time_zone = '+00:00';",
				Expected: []sql.Row{{types.NewOkResult(0)}},
			},
			{
				Query:    "SELECT CONCAT(DATE_ADD(dt, INTERVAL 1 DAY), 'z'), CONCAT(DATE_ADD(dt3, INTERVAL 1 DAY), 'z'), CONCAT(DATE_SUB(dt, INTERVAL 1 DAY), 'z'), CONCAT(TIMESTAMPADD(DAY, 1, dt), 'z'), CONCAT(TIMESTAMPADD(DAY, 1, dt3), 'z'), CONCAT(DATE_ADD(d, INTERVAL 1 HOUR), 'z'), CONCAT(DATE_ADD(d, INTERVAL 1 MICROSECOND), 'z') FROM dml_src WHERE id = 1;",
				Expected: []sql.Row{{"2020-03-01 12:34:56z", "2020-03-01 12:34:56.789z", "2020-02-28 12:34:56z", "2020-03-01 12:34:56z", "2020-03-01 12:34:56.789z", "2020-02-29 01:00:00z", "2020-02-29 00:00:00.000001z"}},
			},
			{
				Query:    "SELECT CONCAT(FROM_UNIXTIME(1582979696), 'z'), CONCAT(FROM_UNIXTIME(1582979696.5), 'z'), CONCAT(CONVERT_TZ(dt, '+00:00', '+01:00'), 'z'), CONCAT(CONVERT_TZ(dt3, '+00:00', '+01:00'), 'z'), LENGTH(CONCAT(UTC_TIMESTAMP(), 'z')), LENGTH(CONCAT(UTC_TIMESTAMP(3), 'z')), MD5(DATE_ADD(dt, INTERVAL 1 DAY)) = MD5('2020-03-01 12:34:56') FROM dml_src WHERE id = 1;",
				Expected: []sql.Row{{"2020-02-29 12:34:56z", "2020-02-29 12:34:56.5z", "2020-02-29 13:34:56z", "2020-02-29 13:34:56.789z", int32(20), int32(24), true}},
			},
			{
				Query:    "SELECT CONCAT(CASE WHEN 1 THEN dt ELSE d END, 'z'), CONCAT(CASE WHEN 1 THEN d ELSE dt END, 'z'), CONCAT(IF(1, d, dt), 'z'), CONCAT(IF(1, d, dt3), 'z'), CONCAT(COALESCE(d, dt), 'z'), CONCAT(COALESCE(d, dt3), 'z'), CONCAT(TIMESTAMP(d), 'z'), CONCAT(TIMESTAMP(dt3), 'z') FROM dml_src WHERE id = 1;",
				Expected: []sql.Row{{"2020-02-29 12:34:56z", "2020-02-29 00:00:00z", "2020-02-29 00:00:00z", "2020-02-29 00:00:00.000z", "2020-02-29 00:00:00z", "2020-02-29 00:00:00.000z", "2020-02-29 00:00:00z", "2020-02-29 12:34:56.789z"}},
			},
			{
				Query:    "SET SESSION time_zone = DEFAULT;",
				Expected: []sql.Row{{types.NewOkResult(0)}},
			},
			{
				Query:    "SELECT IF(TIME'12:34:56', 1, 0), IF(TIME'00:00:00', 1, 0), NOT TIME'12:34:56', NOT TIME'00:00:00', CAST(TIME'12:34:56' AS SIGNED), CAST(TIME'-01:02:03' AS SIGNED), CAST(TIME'12:34:56.789' AS SIGNED), CAST(TIME'12:34:56' AS DECIMAL(10,2)), CAST(TIME'12:34:56.78' AS DECIMAL(10,2)), TIME'12:34:56' DIV 1, ROUND(TIME'12:34:56'), ROUND(TIME'12:34:56.789');",
				Expected: []sql.Row{{int64(1), int64(0), false, true, int64(123456), int64(-10203), int64(123457), "123456.00", "123456.78", int64(123456), float64(123456), float64(123457)}},
			},
			{
				Query:    "SELECT 1 WHERE TIME'12:34:56';",
				Expected: []sql.Row{{1}},
			},
			{
				Query:    "SELECT 1 WHERE TIME'00:00:00';",
				Expected: []sql.Row{},
			},
			{
				Query:    "SELECT id FROM dml_src WHERE n < DATE'2020-02-29' ORDER BY id;",
				Expected: []sql.Row{{1}, {2}},
			},
			{
				Query:    "SELECT -5 < DATE'2020-02-29', 7 < DATE'2020-02-29', 20200229 = DATE'2020-02-29', 20200230 > DATE'2020-02-29', 7 IN (DATE'2020-02-29', 7), 20200229 IN (DATE'2020-02-29', 7);",
				Expected: []sql.Row{{true, true, true, true, true, true}},
			},
			{
				Query:    "SET SESSION sql_mode = '';",
				Expected: []sql.Row{{types.NewOkResult(0)}},
			},
			{
				Query:    "SELECT DATE'0000-00-00' + 0, CAST(DATE'0000-00-00' AS DECIMAL(10,0));",
				Expected: []sql.Row{{int64(0), "0"}},
			},
			{
				Query:    "SET SESSION sql_mode = DEFAULT;",
				Expected: []sql.Row{{types.NewOkResult(0)}},
			},
			{
				Query:    "CALL sp_local_date();",
				Expected: []sql.Row{{"2020-02-29z", int64(20200229)}},
			},
			{
				Query:    "CALL sp_select_into_varchar();",
				Expected: []sql.Row{{"2020-02-29", "12:34:56"}},
			},
			{
				Query:    "CALL sp_fetch_varchar();",
				Expected: []sql.Row{{"2020-02-29", "12:34:56"}},
			},
		},
	},
	{
		Name:    "TIME values in numeric contexts",
		Dialect: "mysql",
		SetUpScript: []string{
			"CREATE TABLE time_num (id INT PRIMARY KEY, t TIME, t3 TIME(3), t0 TIME);",
			"INSERT INTO time_num VALUES (1, '12:34:56', '12:34:56.789', '00:00:00'), (2, '-01:02:03', '-01:02:03.456', '00:00:00');",
		},
		Assertions: []ScriptTestAssertion{
			{
				Query: "SELECT id, t + 0, t * 1, -t, 0 - t, t * -1, t MOD 100, CAST(t AS SIGNED), ABS(t) FROM time_num ORDER BY id;",
				Expected: []sql.Row{
					{1, int64(123456), int64(123456), float64(-123456), int64(-123456), int64(-123456), "56", int64(123456), float64(123456)},
					{2, int64(-10203), int64(-10203), float64(10203), int64(10203), int64(10203), "-3", int64(-10203), float64(10203)},
				},
			},
			{
				Query:    "SELECT TIME('12:34:56') + 0, -TIME('12:34:56'), CAST(TIME('12:34:56') AS SIGNED);",
				Expected: []sql.Row{{int64(123456), float64(-123456), int64(123456)}},
			},
			{
				Query: "SELECT id, t3 + 0, -t3, t3 MOD 100, t3 DIV 100, CAST(t3 AS SIGNED), CAST(t3 AS DECIMAL(15,3)), ABS(t3), CEIL(t3), FLOOR(t3), ROUND(t3, 1), TRUNCATE(t3, 1), SIGN(t3) FROM time_num ORDER BY id;",
				Expected: []sql.Row{
					{1, "123456.789", float64(-123456.789), "56.789", int64(1234), int64(123457), "123456.789", float64(123456.789), float64(123457), float64(123456), float64(123456.8), float64(123456.7), int8(1)},
					{2, "-10203.456", float64(10203.456), "-3.456", int64(-102), int64(-10203), "-10203.456", float64(10203.456), float64(-10203), float64(-10204), float64(-10203.5), float64(-10203.4), int8(-1)},
				},
			},
			{
				Query: "SELECT id, CAST(t AS UNSIGNED), t & 255, t | 1, t ^ 1, ~t, t << 1, t >> 1 FROM time_num ORDER BY id;",
				Expected: []sql.Row{
					{1, uint64(123456), uint64(64), uint64(123457), uint64(123457), uint64(18446744073709428159), uint64(246912), uint64(61728)},
					{2, uint64(18446744073709541413), uint64(37), uint64(18446744073709541413), uint64(18446744073709541412), uint64(10202), uint64(18446744073709531210), uint64(9223372036854770706)},
				},
			},
			{
				Query: "SELECT SUM(t), AVG(t), BIT_OR(t), BIT_AND(t), BIT_XOR(t), SUM(t3), AVG(t3), STDDEV_POP(t) FROM time_num;",
				ExpectedColumns: sql.Schema{
					{Name: "SUM(t)", Type: types.MustCreateColumnDecimalType(29, 0)},
					{Name: "AVG(t)", Type: types.MustCreateColumnDecimalType(11, 4)},
					{Name: "BIT_OR(t)", Type: types.Uint64},
					{Name: "BIT_AND(t)", Type: types.Uint64},
					{Name: "BIT_XOR(t)", Type: types.Uint64},
					{Name: "SUM(t3)", Type: types.MustCreateColumnDecimalType(32, 3)},
					{Name: "AVG(t3)", Type: types.MustCreateColumnDecimalType(14, 7)},
					{Name: "STDDEV_POP(t)", Type: types.Float64},
				},
				Expected: []sql.Row{{"113253", "56626.5000", uint64(18446744073709550181), uint64(114688), uint64(18446744073709435493), "113253.333", "56626.6665000", float64(66829.5)}},
			},
			{
				Query: "SELECT id, SUM(t) OVER (), AVG(t) OVER (), BIT_OR(t) OVER () FROM time_num ORDER BY id;",
				ExpectedColumns: sql.Schema{
					{Name: "id", Type: types.Int32},
					{Name: "SUM(t) OVER ()", Type: types.MustCreateColumnDecimalType(29, 0)},
					{Name: "AVG(t) OVER ()", Type: types.MustCreateColumnDecimalType(11, 4)},
					{Name: "BIT_OR(t) OVER ()", Type: types.Uint64},
				},
				Expected: []sql.Row{
					{1, "113253", "56626.5000", uint64(18446744073709550181)},
					{2, "113253", "56626.5000", uint64(18446744073709550181)},
				},
			},
			{
				Query: "SELECT id, t IS TRUE, t0 IS TRUE, t0 IS FALSE, NOT t, NOT t0, IF(t, 'y', 'n'), IF(t0, 'y', 'n'), FORMAT(t, 2), CAST(t AS DECIMAL(10,2)), CAST(t AS DOUBLE), CAST(t3 AS DOUBLE) FROM time_num ORDER BY id;",
				Expected: []sql.Row{
					{1, true, false, true, false, true, "y", "n", "123,456.00", "123456.00", float64(123456), float64(123456.789)},
					{2, true, false, true, false, true, "y", "n", "-10,203.00", "-10203.00", float64(-10203), float64(-10203.456)},
				},
			},
		},
	},
	{
		Name:    "unary minus and MOD on DATE, DATETIME, and TIMESTAMP",
		Dialect: "mysql",
		SetUpScript: []string{
			"CREATE TABLE dd_arith (id INT PRIMARY KEY, d DATE, dt DATETIME, dt3 DATETIME(3), ts TIMESTAMP);",
			"INSERT INTO dd_arith VALUES (1, '2020-02-29', '2020-02-29 12:34:56', '2020-02-29 12:34:56.789', '2020-02-29 12:34:56'), (2, '0001-01-01', '9999-12-31 23:59:59', '9999-12-31 23:59:59.001', '1970-01-01 00:00:01');",
		},
		Assertions: []ScriptTestAssertion{
			{
				Query: "SELECT id, -d, d MOD 100, d % 100, -DATE(dt), -CAST('2020-02-29' AS DATE), d + 0.5, FORMAT(d, 2), d IS TRUE FROM dd_arith ORDER BY id;",
				Expected: []sql.Row{
					{1, float64(-20200229), "29", "29", float64(-20200229), float64(-20200229), "20200229.5", "20,200,229.00", true},
					{2, float64(-10101), "1", "1", float64(-99991231), float64(-20200229), "10101.5", "10,101.00", true},
				},
			},
			{
				Query:    "SELECT CAST('1970-01-01' AS DATE) IS TRUE, CAST('1970-01-01 00:00:00' AS DATETIME) IS TRUE, CAST('00:00:00' AS TIME) IS TRUE, CAST('00:00:00.001' AS TIME(3)) IS TRUE, CAST('-00:00:01' AS TIME) IS TRUE;",
				Expected: []sql.Row{{true, true, false, true, true}},
			},
			{
				Query: "SELECT id, -dt, dt MOD 100, dt % 100, -dt3, dt3 MOD 100, -ts, ts MOD 100 FROM dd_arith ORDER BY id;",
				Expected: []sql.Row{
					{1, float64(-20200229123456), "56", "56", float64(-20200229123456.789), "56.789", float64(-20200229123456), "56"},
					{2, float64(-99991231235959), "59", "59", float64(-99991231235959.001), "59.001", float64(-19700101000001), "1"},
				},
			},
			{
				Query: "SELECT id, 0 - d, d * -1, d + 0, 0 - dt, dt * -1, dt + 0 FROM dd_arith ORDER BY id;",
				Expected: []sql.Row{
					{1, int64(-20200229), int64(-20200229), int64(20200229), int64(-20200229123456), int64(-20200229123456), int64(20200229123456)},
					{2, int64(-10101), int64(-10101), int64(10101), int64(-99991231235959), int64(-99991231235959), int64(99991231235959)},
				},
			},
			{
				Query: "SELECT id, CEIL(d), FLOOR(d), ROUND(d), TRUNCATE(d, 0), SIGN(d), ROUND(dt3, 1), TRUNCATE(dt3, 1) FROM dd_arith ORDER BY id;",
				Expected: []sql.Row{
					{1, float64(20200229), float64(20200229), float64(20200229), float64(20200229), int8(1), float64(20200229123456.8), float64(20200229123456.7)},
					{2, float64(10101), float64(10101), float64(10101), float64(10101), int8(1), float64(99991231235959), float64(99991231235959)},
				},
			},
			{
				Query: "SELECT SUM(d), AVG(d), BIT_OR(d), BIT_AND(d), BIT_XOR(d), STDDEV_POP(d) FROM dd_arith;",
				ExpectedColumns: sql.Schema{
					{Name: "SUM(d)", Type: types.MustCreateColumnDecimalType(30, 0)},
					{Name: "AVG(d)", Type: types.MustCreateColumnDecimalType(12, 4)},
					{Name: "BIT_OR(d)", Type: types.Uint64},
					{Name: "BIT_AND(d)", Type: types.Uint64},
					{Name: "BIT_XOR(d)", Type: types.Uint64},
					{Name: "STDDEV_POP(d)", Type: types.Float64},
				},
				Expected: []sql.Row{
					{"20210330", "10105165.0000", uint64(20201333), uint64(8997), uint64(20192336), float64(10095064)},
				},
			},
		},
	},
}

var BrokenTemporalScriptTests = []ScriptTest{
	{
		Name: "TIMESTAMP type value should be converted from session TZ to UTC TZ to be stored",
		SetUpScript: []string{
			"CREATE TABLE timezone_test (ts TIMESTAMP, dt DATETIME)",
			"INSERT INTO timezone_test VALUES ('2023-02-14 08:47', '2023-02-14 08:47');",
		},
		Assertions: []ScriptTestAssertion{
			{
				Query:    "SET SESSION time_zone = '-05:00';",
				Expected: []sql.Row{{types.NewOkResult(0)}},
			},
			{
				Query:    "SELECT DATE_FORMAT(ts, '%H:%i:%s'), DATE_FORMAT(dt, '%H:%i:%s') from timezone_test;",
				Expected: []sql.Row{{"11:47:00", "08:47:00"}},
			},
			{
				Query:    "SELECT UNIX_TIMESTAMP(ts), UNIX_TIMESTAMP(dt) from timezone_test;",
				Expected: []sql.Row{{float64(1676393220), float64(1676382420)}},
			},
		},
	},
}
