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
	"github.com/dolthub/go-mysql-server/sql/plan"
	"github.com/dolthub/go-mysql-server/sql/types"
)

var DateParseQueries = []QueryTest{
	{
		Query:    "SELECT STR_TO_DATE('Jan 3, 2000', '%b %e, %Y')",
		Expected: []sql.Row{{time.Date(2000, time.January, 3, 0, 0, 0, 0, time.UTC)}},
	},
	{
		Query:    "SELECT STR_TO_DATE('01,5,2013', '%d,%m,%Y')",
		Expected: []sql.Row{{time.Date(2013, time.May, 1, 0, 0, 0, 0, time.UTC)}},
	},
	{
		Query:    "SELECT STR_TO_DATE(FIRST_VALUE(NULL) OVER (), '%Y-%m-%d')",
		Expected: []sql.Row{{nil}},
	},
	{
		Query:    "SELECT STR_TO_DATE('May 1, 2013','%M %d,%Y')",
		Expected: []sql.Row{{time.Date(2013, time.May, 1, 0, 0, 0, 0, time.UTC)}},
	},
	{
		Query:    "SELECT STR_TO_DATE('a09:30:17','a%h:%i:%s')",
		Expected: []sql.Row{{types.Timespan(9*types.MicrosPerHour + 30*types.MicrosPerMin + 17*types.MicrosPerSec)}},
	},
	{
		Query:    "SELECT STR_TO_DATE('A09:30:17','A%h:%i:%s')",
		Expected: []sql.Row{{types.Timespan(9*types.MicrosPerHour + 30*types.MicrosPerMin + 17*types.MicrosPerSec)}},
	},
	{
		Query:    "SELECT STR_TO_DATE('a09:30:17','%h:%i:%s')",
		Expected: []sql.Row{{nil}},
	},
	{
		Query:    "SELECT STR_TO_DATE('A09:30:17','a%h:%i:%s')",
		Expected: []sql.Row{{nil}},
	},
	{
		Query:    "SELECT STR_TO_DATE('09:30:17a','%h:%i:%s')",
		Expected: []sql.Row{{types.Timespan(9*types.MicrosPerHour + 30*types.MicrosPerMin + 17*types.MicrosPerSec)}},
	},
	{
		Query:    "SELECT STR_TO_DATE('09:30:17 pm','%h:%i:%s %p')",
		Expected: []sql.Row{{types.Timespan(21*types.MicrosPerHour + 30*types.MicrosPerMin + 17*types.MicrosPerSec)}},
	},
	{
		Query:    "SELECT FIRST_VALUE(STR_TO_DATE('01:02 PM','%h:%i %p')) OVER ()",
		Expected: []sql.Row{{types.Timespan(13*types.MicrosPerHour + 2*types.MicrosPerMin)}},
	},
	{
		Query:                 "SELECT STR_TO_DATE('9','%m')",
		Expected:              []sql.Row{{nil}},
		ExpectedWarning:       1411,
		ExpectedWarningsCount: 1,
	},
	{
		Query:    "SELECT STR_TO_DATE('9','%s')",
		Expected: []sql.Row{{types.Timespan(9 * types.MicrosPerSec)}},
	},
	{
		Query:    "SELECT STR_TO_DATE('01/02/99 314', '%m/%e/%y %f')",
		Expected: []sql.Row{{time.Date(1999, time.January, 2, 0, 0, 0, 314000000, time.UTC)}},
	},
	{
		Query:    "SELECT STR_TO_DATE('01/02/99 0', '%m/%e/%y %f')",
		Expected: []sql.Row{{time.Date(1999, time.January, 2, 0, 0, 0, 0, time.UTC)}},
	},
	{
		Query:    "SELECT STR_TO_DATE('01/02/99 05:14:12 PM', '%m/%e/%y %r')",
		Expected: []sql.Row{{time.Date(1999, time.January, 2, 17, 14, 12, 0, time.UTC)}},
	},
	{
		Query:    "SELECT STR_TO_DATE('May 3, 10:23:00 2000', '%b %e, %H:%i:%s %Y')",
		Expected: []sql.Row{{time.Date(2000, time.May, 3, 10, 23, 0, 0, time.UTC)}},
	},
	{
		Query:    "SELECT STR_TO_DATE('May 3, 10:23:00 PM 2000', '%b %e, %h:%i:%s %p %Y')",
		Expected: []sql.Row{{time.Date(2000, time.May, 3, 22, 23, 0, 0, time.UTC)}},
	},
	{
		Query:    "SELECT STR_TO_DATE('May 3, 10:23:00 PM 2000', '%b %e, %H:%i:%s %p %Y')", // cannot use 24 hour time (%H) with AM/PM (%p)
		Expected: []sql.Row{{nil}},
	},
	{
		Query:                 "SELECT STR_TO_DATE('23:02:03.123 PM', '%H:%i:%s.%f %p')",
		Expected:              []sql.Row{{nil}},
		ExpectedWarning:       1411,
		ExpectedWarningsCount: 1,
	},
	{
		Query:                 "SELECT STR_TO_DATE('23 PM', '%k %p')",
		Expected:              []sql.Row{{nil}},
		ExpectedWarning:       1411,
		ExpectedWarningsCount: 1,
	},
	{
		Query:                 "SELECT STR_TO_DATE('23:02:03 PM', '%k:%i:%s %p')",
		Expected:              []sql.Row{{nil}},
		ExpectedWarning:       1411,
		ExpectedWarningsCount: 1,
	},
	{
		Query:                 "SELECT STR_TO_DATE('23:02:03 PM', '%T %p')",
		Expected:              []sql.Row{{nil}},
		ExpectedWarning:       1411,
		ExpectedWarningsCount: 1,
	},
	{
		Query:                 "SELECT STR_TO_DATE('01:02:03 AM', '%T %p')",
		Expected:              []sql.Row{{nil}},
		ExpectedWarning:       1411,
		ExpectedWarningsCount: 1,
	},
	{
		Query:                 "SELECT STR_TO_DATE('PM 23:02:03', '%p %T')",
		Expected:              []sql.Row{{nil}},
		ExpectedWarning:       1411,
		ExpectedWarningsCount: 1,
	},
	{
		// The PM marker used to be parsed and then dropped, so this came back as 01:02.
		Query:    "SELECT STR_TO_DATE('01:02 PM','%h:%i %p')",
		Expected: []sql.Row{{types.Timespan(13*types.MicrosPerHour + 2*types.MicrosPerMin)}},
	},
	{
		Query:    "SELECT STR_TO_DATE('12:02 PM','%h:%i %p')",
		Expected: []sql.Row{{types.Timespan(12*types.MicrosPerHour + 2*types.MicrosPerMin)}},
	},
	{
		Query:    "SELECT STR_TO_DATE('12:02 AM','%h:%i %p')",
		Expected: []sql.Row{{types.Timespan(2 * types.MicrosPerMin)}},
	},
	{
		Query:    "SELECT STR_TO_DATE('01:02 AM','%h:%i %p')",
		Expected: []sql.Row{{types.Timespan(1*types.MicrosPerHour + 2*types.MicrosPerMin)}},
	},
	{
		Query:    "SELECT STR_TO_DATE('12:14:12 AM','%r')",
		Expected: []sql.Row{{types.Timespan(14*types.MicrosPerMin + 12*types.MicrosPerSec)}},
	},
	{
		// %h is a 1..12 specifier, so an hour outside that range is not a time.
		Query:    "SELECT STR_TO_DATE('13:02 PM','%h:%i %p')",
		Expected: []sql.Row{{nil}},
	},
	{
		Query:    "SELECT STR_TO_DATE('abc','abc')",
		Expected: []sql.Row{{nil}},
	},
	{
		Query:    "SELECT STR_TO_DATE('invalid', 'notvalid')",
		Expected: []sql.Row{{nil}},
	},
	{
		Query:    "SELECT STR_TO_DATE('2013 32 Tuesday', '%X %V %W')",
		Expected: []sql.Row{{time.Date(2013, time.August, 13, 0, 0, 0, 0, time.UTC)}},
	},
	{
		Query:    "SELECT STR_TO_DATE('2013 32 Tuesday', '%x %v %W')",
		Expected: []sql.Row{{time.Date(2013, time.August, 6, 0, 0, 0, 0, time.UTC)}},
	},
	{
		Query:    "SELECT STR_TO_DATE('2013 0 Tuesday', '%Y %U %W')",
		Expected: []sql.Row{{time.Date(2013, time.January, 1, 0, 0, 0, 0, time.UTC)}},
	},
	{
		Query:    "SELECT STR_TO_DATE('2013 0 Tuesday', '%Y %u %W')",
		Expected: []sql.Row{{time.Date(2012, time.December, 25, 0, 0, 0, 0, time.UTC)}},
	},
	{
		Query:    "SELECT STR_TO_DATE('200442 Monday', '%X%V %W')",
		Expected: []sql.Row{{time.Date(2004, time.October, 18, 0, 0, 0, 0, time.UTC)}},
	},
	{
		Query:    "SELECT STR_TO_DATE('4 53 1998', '%w %u %Y')",
		Expected: []sql.Row{{time.Date(1998, time.December, 31, 0, 0, 0, 0, time.UTC)}},
	},
	{
		Query:    "SELECT STR_TO_DATE('2003-....01ABCD-02 10:11:12.0012', '%Y-%.%m%@-%d %H:%i:%S.%f')",
		Expected: []sql.Row{{time.Date(2003, time.January, 2, 10, 11, 12, 1200000, time.UTC)}},
	},
	{
		Query:    "SELECT TIMEDIFF(STR_TO_DATE('10:11:12', '%H:%i:%s'), '09:00:00')",
		Expected: []sql.Row{{types.Timespan(1*types.MicrosPerHour + 11*types.MicrosPerMin + 12*types.MicrosPerSec)}},
	},
	{
		Query:    "SELECT TIME_FORMAT(STR_TO_DATE('10:11:12', '%H:%i:%s'), '%H:%i:%s')",
		Expected: []sql.Row{{"10:11:12"}},
	},
	{
		Query:    "SELECT HOUR(STR_TO_DATE('10:11:12', '%H:%i:%s')), MINUTE(STR_TO_DATE('10:11:12', '%H:%i:%s')), SECOND(STR_TO_DATE('10:11:12', '%H:%i:%s'))",
		Expected: []sql.Row{{10, 11, 12}},
	},
	{
		Query:    "SELECT STR_TO_DATE(d, f) FROM (SELECT '10:11:12' d, '%H:%i:%s' f) t",
		Expected: []sql.Row{{nil}},
	},
	{
		Query:    "SELECT STR_TO_DATE('15th May 2001', '%D %b %Y')",
		Expected: []sql.Row{{time.Date(2001, time.May, 15, 0, 0, 0, 0, time.UTC)}},
	},
	{
		Query:                 "SELECT STR_TO_DATE('2003-01-32nd', '%Y-%m-%D')",
		Expected:              []sql.Row{{nil}},
		ExpectedWarning:       1411,
		ExpectedWarningsCount: 1,
	},
	{
		Query:    "SELECT STR_TO_DATE('0601999', '%j%Y')",
		Expected: []sql.Row{{time.Date(1999, time.March, 1, 0, 0, 0, 0, time.UTC)}},
	},
	{
		Query:    "SELECT STR_TO_DATE('2003 366', '%Y %j')",
		Expected: []sql.Row{{time.Date(2004, time.January, 1, 0, 0, 0, 0, time.UTC)}},
	},
	{
		Query:    "SELECT STR_TO_DATE('0000 366', '%Y %j')",
		Expected: []sql.Row{{time.Date(1, time.January, 1, 0, 0, 0, 0, time.UTC)}},
	},
	{
		Query:    "SELECT STR_TO_DATE('366', '%j')",
		Expected: []sql.Row{{time.Date(1, time.January, 1, 0, 0, 0, 0, time.UTC)}},
	},
	{
		Query:                 "SELECT STR_TO_DATE('2003 0', '%Y %j')",
		Expected:              []sql.Row{{nil}},
		ExpectedWarning:       1411,
		ExpectedWarningsCount: 1,
	},
	{
		Query:                 "SELECT STR_TO_DATE('7 2003-01-02', '%w %Y-%m-%d')",
		Expected:              []sql.Row{{nil}},
		ExpectedWarning:       1411,
		ExpectedWarningsCount: 1,
	},
	{
		Query:    "SELECT STR_TO_DATE('20031202', '%Y%c%e')",
		Expected: []sql.Row{{time.Date(2003, time.December, 2, 0, 0, 0, 0, time.UTC)}},
	},
	{
		Query:                 "SELECT STR_TO_DATE('2003-13-02', '%Y-%c-%d')",
		Expected:              []sql.Row{{nil}},
		ExpectedWarning:       1411,
		ExpectedWarningsCount: 1,
	},
	{
		Query:    "SELECT STR_TO_DATE('2003-01-02 1:02 PM', '%Y-%m-%d %l:%i %p')",
		Expected: []sql.Row{{time.Date(2003, time.January, 2, 13, 2, 0, 0, time.UTC)}},
	},
	{
		Query:    "SELECT STR_TO_DATE('2003-01-02 01:02 PM', '%Y-%m-%d %I:%i %p')",
		Expected: []sql.Row{{time.Date(2003, time.January, 2, 13, 2, 0, 0, time.UTC)}},
	},
	{
		Query:    "SELECT STR_TO_DATE('Thu, Aug 5, 2021', '%a, %b %e, %Y')",
		Expected: []sql.Row{{time.Date(2021, time.August, 5, 0, 0, 0, 0, time.UTC)}},
	},
	{
		Query:    "SELECT STR_TO_DATE('200442 Tue', '%X%V %a')",
		Expected: []sql.Row{{time.Date(2004, time.October, 19, 0, 0, 0, 0, time.UTC)}},
	},
	{
		Query:                 "SELECT STR_TO_DATE('2003-01-02 10:60:00', '%Y-%m-%d %H:%i:%s')",
		Expected:              []sql.Row{{nil}},
		ExpectedWarning:       1411,
		ExpectedWarningsCount: 1,
	},
	{
		Query:                 "SELECT STR_TO_DATE('2003-01-02 10:00:60', '%Y-%m-%d %H:%i:%s')",
		Expected:              []sql.Row{{nil}},
		ExpectedWarning:       1411,
		ExpectedWarningsCount: 1,
	},
	{
		Query:                 "SELECT STR_TO_DATE('2003-01-02 10:61:59', '%Y-%m-%d %T')",
		Expected:              []sql.Row{{nil}},
		ExpectedWarning:       1411,
		ExpectedWarningsCount: 1,
	},
	{
		Query:                 "SELECT STR_TO_DATE('2003-01-02 24:00:00', '%Y-%m-%d %H:%i:%s')",
		Expected:              []sql.Row{{nil}},
		ExpectedWarning:       1411,
		ExpectedWarningsCount: 1,
	},
	{
		Query:                 "SELECT STR_TO_DATE('25:00:00', '%H:%i:%s')",
		Expected:              []sql.Row{{nil}},
		ExpectedWarning:       1411,
		ExpectedWarningsCount: 1,
	},
	{
		Query:    "SELECT STR_TO_DATE('2003-01-02', '%Y-%m-%d %H:%i:%s')",
		Expected: []sql.Row{{time.Date(2003, time.January, 2, 0, 0, 0, 0, time.UTC)}},
	},
	{
		Query:    "SELECT STR_TO_DATE('2003-01-02 10:11', '%Y-%m-%d %T')",
		Expected: []sql.Row{{time.Date(2003, time.January, 2, 10, 11, 0, 0, time.UTC)}},
	},
	{
		Query:    "SELECT STR_TO_DATE('2003-01-02 10:11:12', '%Y-%m-%d %r')",
		Expected: []sql.Row{{time.Date(2003, time.January, 2, 10, 11, 12, 0, time.UTC)}},
	},
	{
		Query:    "SELECT STR_TO_DATE('20030102101112', '%Y%m%d%H%i%s')",
		Expected: []sql.Row{{time.Date(2003, time.January, 2, 10, 11, 12, 0, time.UTC)}},
	},
	{
		Query:    "SELECT STR_TO_DATE('1011', '%k%i')",
		Expected: []sql.Row{{types.Timespan(10*types.MicrosPerHour + 11*types.MicrosPerMin)}},
	},
	{
		Query:    "SELECT STR_TO_DATE('03-01-02', '%Y-%m-%d')",
		Expected: []sql.Row{{time.Date(2003, time.January, 2, 0, 0, 0, 0, time.UTC)}},
	},
	{
		Query:    "SELECT STR_TO_DATE('70-01-02', '%Y-%m-%d')",
		Expected: []sql.Row{{time.Date(1970, time.January, 2, 0, 0, 0, 0, time.UTC)}},
	},
	{
		Query:    "SELECT STR_TO_DATE('0003-01-02', '%Y-%m-%d')",
		Expected: []sql.Row{{time.Date(3, time.January, 2, 0, 0, 0, 0, time.UTC)}},
	},
	{
		Query:    "SELECT STR_TO_DATE('2003-01-02 10:11:12.5', '%Y-%m-%d %H:%i:%s.%f')",
		Expected: []sql.Row{{time.Date(2003, time.January, 2, 10, 11, 12, 500000000, time.UTC)}},
	},
	{
		Query:    "SELECT STR_TO_DATE('2003-01-02 10:11:12.12345', '%Y-%m-%d %H:%i:%s.%f')",
		Expected: []sql.Row{{time.Date(2003, time.January, 2, 10, 11, 12, 123450000, time.UTC)}},
	},
	{
		Query:    "SELECT STR_TO_DATE('2003-01-02 10:11:12.123456', '%Y-%m-%d %H:%i:%s.%f')",
		Expected: []sql.Row{{time.Date(2003, time.January, 2, 10, 11, 12, 123456000, time.UTC)}},
	},
	{
		Query:                 "SELECT STR_TO_DATE('2003-01-02 10:11:12.123456789', '%Y-%m-%d %H:%i:%s.%f')",
		Expected:              []sql.Row{{time.Date(2003, time.January, 2, 10, 11, 12, 123456000, time.UTC)}},
		ExpectedWarning:       1292,
		ExpectedWarningsCount: 1,
	},
	{
		Query:    "SELECT STR_TO_DATE('2003-01-02 10:11:12.999999', '%Y-%m-%d %H:%i:%s.%f')",
		Expected: []sql.Row{{time.Date(2003, time.January, 2, 10, 11, 12, 999999000, time.UTC)}},
	},
}

var DateParseScripts = []ScriptTest{
	{
		Name: "STR_TO_DATE result column types",
		SetUpScript: []string{
			`CREATE TABLE t_types AS SELECT
				STR_TO_DATE(NULL, '%Y-%m-%d') AS c_date,
				STR_TO_DATE(NULL, '%Y-%m-%d %H:%i:%s') AS c_dt,
				STR_TO_DATE(NULL, '%Y-%m-%d %H:%i:%s.%f') AS c_dt6,
				STR_TO_DATE(NULL, '%H:%i:%s') AS c_time,
				STR_TO_DATE(NULL, '%H:%i:%s.%f') AS c_time6,
				STR_TO_DATE(NULL, '%d %H') AS c_d_h,
				STR_TO_DATE(NULL, '%d %f') AS c_d_f,
				STR_TO_DATE(NULL, '%d') AS c_d,
				STR_TO_DATE(NULL, '%p') AS c_p,
				STR_TO_DATE(NULL, 'abc') AS c_nospec,
				STR_TO_DATE(NULL, CONCAT('%Y-', '%m-%d')) AS c_concat,
				STR_TO_DATE(NULL, NULL) AS c_nullfmt`,
			`CREATE TABLE t_col_fmt AS SELECT STR_TO_DATE('2003-01-02', f) AS c_col FROM (SELECT '%Y-%m-%d' AS f) s`,
		},
		Assertions: []ScriptTestAssertion{
			{
				Query: "DESCRIBE t_types",
				Expected: []sql.Row{
					{"c_date", "date", "YES", "", nil, ""},
					{"c_dt", "datetime", "YES", "", nil, ""},
					{"c_dt6", "datetime(6)", "YES", "", nil, ""},
					{"c_time", "time", "YES", "", nil, ""},
					{"c_time6", "time(6)", "YES", "", nil, ""},
					{"c_d_h", "time", "YES", "", nil, ""},
					{"c_d_f", "time(6)", "YES", "", nil, ""},
					{"c_d", "date", "YES", "", nil, ""},
					{"c_p", "date", "YES", "", nil, ""},
					{"c_nospec", "date", "YES", "", nil, ""},
					{"c_concat", "date", "YES", "", nil, ""},
					{"c_nullfmt", "datetime(6)", "YES", "", nil, ""},
				},
			},
			{
				Query: "DESCRIBE t_col_fmt",
				Expected: []sql.Row{
					{"c_col", "datetime(6)", "YES", "", nil, ""},
				},
			},
		},
	},
	{
		Name: "STR_TO_DATE zero dates with sql_mode",
		Assertions: []ScriptTestAssertion{
			{
				Query:                 "SELECT STR_TO_DATE('0000-00-00', '%Y-%m-%d')",
				Expected:              []sql.Row{{nil}},
				ExpectedWarning:       1411,
				ExpectedWarningsCount: 1,
			},
			{
				Query:                 "SELECT STR_TO_DATE('Jan 3', '%b %e')",
				Expected:              []sql.Row{{nil}},
				ExpectedWarning:       1411,
				ExpectedWarningsCount: 1,
			},
			{
				Query:    "SET @@sql_mode = ''",
				Expected: []sql.Row{{types.NewOkResult(0)}},
			},
			{
				Query:    "SELECT STR_TO_DATE('0000-00-00', '%Y-%m-%d')",
				Expected: []sql.Row{{types.ZeroTime}},
			},
			{
				Query:    "SELECT STR_TO_DATE('Jan 3', '%b %e')",
				Expected: []sql.Row{{time.Date(0, time.January, 3, 0, 0, 0, 0, time.UTC)}},
			},
			{
				Query:                 "SELECT STR_TO_DATE('200910', '%Y%m')",
				Expected:              []sql.Row{{nil}},
				ExpectedWarning:       1411,
				ExpectedWarningsCount: 1,
			},
			{
				Query:                 "SELECT STR_TO_DATE('2003-01-00', '%Y-%m-%d')",
				Expected:              []sql.Row{{nil}},
				ExpectedWarning:       1411,
				ExpectedWarningsCount: 1,
			},
			{
				Query:    "SELECT STR_TO_DATE('02 10', '%d %H')",
				Expected: []sql.Row{{types.Timespan(58 * types.MicrosPerHour)}},
			},
		},
	},
	{
		Name: "STR_TO_DATE warnings and strict DML",
		SetUpScript: []string{
			"CREATE TABLE z (id INT PRIMARY KEY, d DATETIME(6))",
			"CREATE TABLE z_idx (id INT PRIMARY KEY, d DATETIME(6), INDEX idx_d (d))",
			"INSERT INTO z_idx VALUES (1, '2020-01-01 00:00:00'), (2, '2021-01-01 00:00:00')",
		},
		Assertions: []ScriptTestAssertion{
			{
				Query:                           "SELECT STR_TO_DATE('2003-01-02 junk', '%Y-%m-%d')",
				Expected:                        []sql.Row{{time.Date(2003, time.January, 2, 0, 0, 0, 0, time.UTC)}},
				ExpectedWarning:                 1292,
				ExpectedWarningsCount:           1,
				ExpectedWarningMessageSubstring: "Truncated incorrect date value: '2003-01-02 junk'",
			},
			{
				Query:                           "SELECT STR_TO_DATE('2003-01-02 10:11:12.123456789', '%Y-%m-%d %H:%i:%s.%f')",
				Expected:                        []sql.Row{{time.Date(2003, time.January, 2, 10, 11, 12, 123456000, time.UTC)}},
				ExpectedWarning:                 1292,
				ExpectedWarningsCount:           1,
				ExpectedWarningMessageSubstring: "Truncated incorrect datetime value: '2003-01-02 10:11:12.123456789'",
			},
			{
				Query:                           "SELECT STR_TO_DATE('abc', 'abc')",
				Expected:                        []sql.Row{{nil}},
				ExpectedWarning:                 1411,
				ExpectedWarningsCount:           1,
				ExpectedWarningMessageSubstring: "Incorrect datetime value: 'abc' for function str_to_date",
			},
			{
				Query:          "INSERT INTO z VALUES (1, STR_TO_DATE('2003-02-31', '%Y-%m-%d'))",
				ExpectedErrStr: "Incorrect datetime value: '2003-02-31' for function str_to_date (errno 1411) (sqlstate HY000)",
			},
			{
				Query:          "INSERT INTO z VALUES (2, STR_TO_DATE('2003-01-02 25:99:99', '%Y-%m-%d %H:%i:%s'))",
				ExpectedErrStr: "Incorrect datetime value: '2003-01-02 25:99:99' for function str_to_date (errno 1411) (sqlstate HY000)",
			},
			{
				Query:    "INSERT INTO z VALUES (3, STR_TO_DATE('20030102101112', '%Y%m%d%H%i%s'))",
				Expected: []sql.Row{{types.NewOkResult(1)}},
			},
			{
				Query:    "INSERT INTO z VALUES (4, STR_TO_DATE('03-01-02', '%Y-%m-%d'))",
				Expected: []sql.Row{{types.NewOkResult(1)}},
			},
			{
				Query:          "INSERT INTO z VALUES (5, STR_TO_DATE('2003-01-02 10:11:12.123456789', '%Y-%m-%d %H:%i:%s.%f'))",
				ExpectedErrStr: "Truncated incorrect datetime value: '2003-01-02 10:11:12.123456789' (errno 1292) (sqlstate 22007)",
			},
			{
				Query:          "INSERT INTO z VALUES (6, STR_TO_DATE('200910', '%Y%m'))",
				ExpectedErrStr: "Incorrect datetime value: '200910' for function str_to_date (errno 1411) (sqlstate HY000)",
			},
			{
				Query:          "UPDATE z SET d = STR_TO_DATE('2003-02-31', '%Y-%m-%d') WHERE id = 3",
				ExpectedErrStr: "Incorrect datetime value: '2003-02-31' for function str_to_date (errno 1411) (sqlstate HY000)",
			},
			{
				Query:          "UPDATE z SET d = STR_TO_DATE('2003-01-02 10:11:12.123456789', '%Y-%m-%d %H:%i:%s.%f') WHERE id = 3",
				ExpectedErrStr: "Truncated incorrect datetime value: '2003-01-02 10:11:12.123456789' (errno 1292) (sqlstate 22007)",
			},
			{
				Query:          "UPDATE z SET id = 99 WHERE d = STR_TO_DATE('2003-02-31', '%Y-%m-%d')",
				ExpectedErrStr: "Incorrect datetime value: '2003-02-31' for function str_to_date (errno 1411) (sqlstate HY000)",
			},
			{
				Query:          "DELETE FROM z WHERE d = STR_TO_DATE('2003-02-31', '%Y-%m-%d')",
				ExpectedErrStr: "Incorrect datetime value: '2003-02-31' for function str_to_date (errno 1411) (sqlstate HY000)",
			},
			{
				Query:          "UPDATE z_idx SET id = 99 WHERE d = STR_TO_DATE(IF(RAND() >= 0, '2003-02-31', ''), '%Y-%m-%d')",
				ExpectedErrStr: "Incorrect datetime value: '2003-02-31' for function str_to_date (errno 1411) (sqlstate HY000)",
			},
			{
				Query:          "DELETE FROM z_idx WHERE d = STR_TO_DATE(IF(RAND() >= 0, '2003-02-31', ''), '%Y-%m-%d')",
				ExpectedErrStr: "Incorrect datetime value: '2003-02-31' for function str_to_date (errno 1411) (sqlstate HY000)",
			},
			{
				Query:                 "UPDATE IGNORE z_idx SET id = 99 WHERE d = STR_TO_DATE(IF(RAND() >= 0, '2003-02-31', ''), '%Y-%m-%d')",
				Expected:              []sql.Row{{types.OkResult{RowsAffected: 0, Info: plan.UpdateInfo{Matched: 0, Updated: 0}}}},
				ExpectedWarning:       1411,
				ExpectedWarningsCount: 2,
			},
			{
				Query:                 "INSERT IGNORE INTO z VALUES (7, STR_TO_DATE('2003-02-31', '%Y-%m-%d'))",
				Expected:              []sql.Row{{types.NewOkResult(1)}},
				ExpectedWarning:       1411,
				ExpectedWarningsCount: 1,
			},
			{
				Query:                 "INSERT IGNORE INTO z VALUES (8, STR_TO_DATE('2003-01-02 10:11:12.123456789', '%Y-%m-%d %H:%i:%s.%f'))",
				Expected:              []sql.Row{{types.NewOkResult(1)}},
				ExpectedWarning:       1292,
				ExpectedWarningsCount: 1,
			},
			{
				Query:                 "UPDATE IGNORE z SET d = STR_TO_DATE('2003-02-31', '%Y-%m-%d') WHERE id = 4",
				Expected:              []sql.Row{{types.OkResult{RowsAffected: 1, Info: plan.UpdateInfo{Matched: 1, Updated: 1}}}},
				ExpectedWarning:       1411,
				ExpectedWarningsCount: 1,
			},
			{
				Query:    "SET @@sql_mode = ''",
				Expected: []sql.Row{{types.NewOkResult(0)}},
			},
			{
				Query:                 "INSERT INTO z VALUES (9, STR_TO_DATE('2003-02-31', '%Y-%m-%d'))",
				Expected:              []sql.Row{{types.NewOkResult(1)}},
				ExpectedWarning:       1411,
				ExpectedWarningsCount: 1,
			},
			{
				Query:                 "INSERT INTO z VALUES (10, STR_TO_DATE('2003-01-02 10:11:12.123456789', '%Y-%m-%d %H:%i:%s.%f'))",
				Expected:              []sql.Row{{types.NewOkResult(1)}},
				ExpectedWarning:       1292,
				ExpectedWarningsCount: 1,
			},
		},
	},
	{
		Name: "STR_TO_DATE fractional seconds storage and CTAS",
		SetUpScript: []string{
			"CREATE TABLE frac_t (id INT PRIMARY KEY, x DATETIME(6))",
			`INSERT INTO frac_t VALUES
				(1, STR_TO_DATE('2003-01-02 10:11:12.5', '%Y-%m-%d %H:%i:%s.%f')),
				(2, STR_TO_DATE('2003-01-02 10:11:12.12345', '%Y-%m-%d %H:%i:%s.%f')),
				(3, STR_TO_DATE('2003-01-02 10:11:12.123456', '%Y-%m-%d %H:%i:%s.%f'))`,
			`CREATE TABLE frac_ctas AS SELECT
				STR_TO_DATE('2003-01-02 10:11:12.5', '%Y-%m-%d %H:%i:%s.%f') AS dt6,
				STR_TO_DATE('10:11:12.5', '%H:%i:%s.%f') AS t6`,
		},
		Assertions: []ScriptTestAssertion{
			{
				Query: "SELECT id, x FROM frac_t ORDER BY id",
				Expected: []sql.Row{
					{1, time.Date(2003, time.January, 2, 10, 11, 12, 500000000, time.UTC)},
					{2, time.Date(2003, time.January, 2, 10, 11, 12, 123450000, time.UTC)},
					{3, time.Date(2003, time.January, 2, 10, 11, 12, 123456000, time.UTC)},
				},
			},
			{
				Query: "DESCRIBE frac_ctas",
				Expected: []sql.Row{
					{"dt6", "datetime(6)", "YES", "", nil, ""},
					{"t6", "time(6)", "YES", "", nil, ""},
				},
			},
			{
				Query: "SELECT dt6, t6 FROM frac_ctas",
				Expected: []sql.Row{
					{
						time.Date(2003, time.January, 2, 10, 11, 12, 500000000, time.UTC),
						types.Timespan(10*types.MicrosPerHour + 11*types.MicrosPerMin + 12*types.MicrosPerSec + 500000),
					},
				},
			},
			{
				Query:          "INSERT INTO frac_t VALUES (4, STR_TO_DATE('2003-01-02 10:11:12.123456789', '%Y-%m-%d %H:%i:%s.%f'))",
				ExpectedErrStr: "Truncated incorrect datetime value: '2003-01-02 10:11:12.123456789' (errno 1292) (sqlstate 22007)",
			},
			{
				Query:                 "INSERT IGNORE INTO frac_t VALUES (4, STR_TO_DATE('2003-01-02 10:11:12.123456789', '%Y-%m-%d %H:%i:%s.%f'))",
				Expected:              []sql.Row{{types.NewOkResult(1)}},
				ExpectedWarning:       1292,
				ExpectedWarningsCount: 1,
			},
			{
				Query: "SELECT x FROM frac_t WHERE id = 4",
				Expected: []sql.Row{
					{time.Date(2003, time.January, 2, 10, 11, 12, 123456000, time.UTC)},
				},
			},
		},
	},
}
