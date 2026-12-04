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
				Query: "SELECT unix_timestamp(timestamp_col) div 60 * 60 as timestamp_col, avg(i) from datetime_table group by 1 order by unix_timestamp(timestamp_col) div 60 * 60",
				Expected: []sql.Row{
					{int64(1577966400), 1.0},
					{int64(1578225600), 2.0},
					{int64(1578398400), 3.0}},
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
				Expected: []sql.Row{{"1695625377.000000"}},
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
		Name:    "SEC_TO_TIME with TIME arguments",
		SetUpScript: []string{
			"CREATE TABLE sec_to_time_args (id INT PRIMARY KEY, t TIME, t3 TIME(3))",
			"INSERT INTO sec_to_time_args VALUES (1, '01:00:00', '00:00:01.5'), (2, '-00:01:00', '-838:59:59')",
		},
		Assertions: []ScriptTestAssertion{
			{
				// MySQL reads a TIME argument as the number hhmmss[.fraction], so 01:00:00 is 10000 seconds.
				Query:    "SELECT SEC_TO_TIME(t) AS s FROM sec_to_time_args WHERE id = 1",
				Expected: []sql.Row{{types.Timespan(10000_000000)}},
			},
			{
				Query:    "SELECT SEC_TO_TIME(t3) AS s FROM sec_to_time_args WHERE id = 1",
				Expected: []sql.Row{{types.Timespan(1_500000)}},
			},
			{
				Query:    "SELECT SEC_TO_TIME(t) AS s FROM sec_to_time_args WHERE id = 2",
				Expected: []sql.Row{{types.Timespan(-100_000000)}},
			},
			{
				// -838:59:59 is read as -8385959 seconds, which is outside the TIME range.
				Query:                           "SELECT SEC_TO_TIME(t3) AS s FROM sec_to_time_args WHERE id = 2",
				Expected:                        []sql.Row{{types.MinTimespan}},
				ExpectedWarning:                 mysql.ERTruncatedWrongValue,
				ExpectedWarningsCount:           1,
				ExpectedWarningMessageSubstring: "Truncated incorrect time value: '-8385959'",
			},
		},
	},
	{
		Dialect: "mysql",
		Name:    "SEC_TO_TIME clips values beyond the DECIMAL range",
		SetUpScript: []string{
			"CREATE TABLE sec_to_time_huge (id INT PRIMARY KEY, f DOUBLE)",
			"INSERT INTO sec_to_time_huge VALUES (1, 1e300), (2, -1e300)",
		},
		Assertions: []ScriptTestAssertion{
			{
				Query:                           "SELECT SEC_TO_TIME(1e66)",
				Expected:                        []sql.Row{{types.MaxTimespan}},
				ExpectedWarning:                 mysql.ERTruncatedWrongValue,
				ExpectedWarningsCount:           1,
				ExpectedWarningMessageSubstring: "Truncated incorrect time value",
			},
			{
				Query:                           "SELECT SEC_TO_TIME(-1e65)",
				Expected:                        []sql.Row{{types.MinTimespan}},
				ExpectedWarning:                 mysql.ERTruncatedWrongValue,
				ExpectedWarningsCount:           1,
				ExpectedWarningMessageSubstring: "Truncated incorrect time value",
			},
			{
				Query:                           "SELECT SEC_TO_TIME(f) FROM sec_to_time_huge ORDER BY id",
				Expected:                        []sql.Row{{types.MaxTimespan}, {types.MinTimespan}},
				ExpectedWarning:                 mysql.ERTruncatedWrongValue,
				ExpectedWarningMessageSubstring: "Truncated incorrect time value",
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
		Dialect: "mysql",
		Name:    "SEC_TO_TIME reads hex literals as numbers",
		Assertions: []ScriptTestAssertion{
			{
				Query:    "SELECT SEC_TO_TIME(x'31'), SEC_TO_TIME(0x31), SEC_TO_TIME(x'0E10')",
				Expected: []sql.Row{{types.Timespan(49_000000), types.Timespan(49_000000), types.Timespan(3600_000000)}},
			},
			{
				Query:    "CREATE TABLE sec_to_time_hex AS SELECT SEC_TO_TIME(x'31') AS h",
				Expected: []sql.Row{{types.NewOkResult(1)}},
			},
			{
				Query: "SHOW CREATE TABLE sec_to_time_hex",
				Expected: []sql.Row{{"sec_to_time_hex", "CREATE TABLE `sec_to_time_hex` (\n" +
					"  `h` time\n" +
					") ENGINE=InnoDB DEFAULT CHARSET=utf8mb4 COLLATE=utf8mb4_0900_bin"}},
			},
		},
	},
	{
		Dialect: "mysql",
		Name:    "SEC_TO_TIME warning for a non-numeric string",
		Assertions: []ScriptTestAssertion{
			{
				Query:                           "SELECT SEC_TO_TIME('abc')",
				Expected:                        []sql.Row{{types.Timespan(0)}},
				ExpectedWarning:                 mysql.ERTruncatedWrongValue,
				ExpectedWarningsCount:           1,
				ExpectedWarningMessageSubstring: "Truncated incorrect DECIMAL value: 'abc'",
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
