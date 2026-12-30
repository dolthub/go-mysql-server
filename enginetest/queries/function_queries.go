// Copyright 2020-2022 Dolthub, Inc.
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
	"fmt"
	"time"

	"github.com/dolthub/vitess/go/mysql"
	"github.com/dolthub/vitess/go/sqltypes"

	"github.com/dolthub/go-mysql-server/sql"
	"github.com/dolthub/go-mysql-server/sql/expression/function"
	"github.com/dolthub/go-mysql-server/sql/types"
)

// FunctionQueryTests contains queries that primarily test SQL function calls
var FunctionQueryTests = []QueryTest{
	{
		Query:    `SELECT TIME_FORMAT('25:01:02', '%H'), TIME_FORMAT('25:01:02', '%k'), TIME_FORMAT('05:01:02', '%k')`,
		Expected: []sql.Row{{"25", "25", "5"}},
	},
	{
		Query:    `SELECT TIME_FORMAT('100:00:00', '%H %k %h %I %l'), TIME_FORMAT('838:59:59', '%T'), TIME_FORMAT('-01:30:00', '%H:%i')`,
		Expected: []sql.Row{{"100 100 04 04 4", "838:59:59", "-01:30"}},
	},
	{
		Query:    `SELECT TIME_FORMAT('-01:30:00', ''), TIME_FORMAT('01:30:00', '')`,
		Expected: []sql.Row{{nil, nil}},
	},
	{
		Query:    `SELECT FIRST_VALUE(TIME_TO_SEC('25:00:00')) OVER ()`,
		Expected: []sql.Row{{int64(90000)}},
	},
	// https://github.com/dolthub/dolt/issues/12609
	{
		Query:    `SELECT TIME_TO_SEC('-00:00:05'), TIME_TO_SEC(TIME'-838:59:59'), TIME_TO_SEC(-100), TIME_TO_SEC(-5.5), TIME_TO_SEC(-0.5)`,
		Expected: []sql.Row{{int64(-5), int64(-3020399), int64(-60), int64(-5), int64(0)}},
	},
	{
		Query: `SELECT SEC_TO_TIME(3661), SEC_TO_TIME(-1.5), SEC_TO_TIME('90000'), SEC_TO_TIME(NULL)`,
		Expected: []sql.Row{
			{types.Timespan(3661_000000), types.Timespan(-1_500000), types.Timespan(90000_000000), nil}},
	},
	{
		Query:    `SELECT i, SEC_TO_TIME(i * 3600) FROM mytable ORDER BY i`,
		Expected: []sql.Row{{int64(1), types.Timespan(3600_000000)}, {int64(2), types.Timespan(7200_000000)}, {int64(3), types.Timespan(10800_000000)}},
	},
	{
		Query:                 "SELECT SEC_TO_TIME('abc');",
		Expected:              []sql.Row{{types.Timespan(0)}},
		ExpectedWarning:       mysql.ERTruncatedWrongValue,
		ExpectedWarningsCount: 1,
		// MySQL's warning message differs slightly
		ExpectedWarningMessageSubstring: "Truncated incorrect decimal(65,30) value: 'abc'",
	},
	{
		Query:                           `SELECT SEC_TO_TIME(3020400)`,
		Expected:                        []sql.Row{{types.MaxTimespan}},
		ExpectedWarning:                 mysql.ERTruncatedWrongValue,
		ExpectedWarningsCount:           1,
		ExpectedWarningMessageSubstring: "Truncated incorrect time value: '3020400'",
	},
	{
		Query:    `SELECT MAKETIME(1, 2, 3), MAKETIME(-25, 0, 59.5), MAKETIME(1, 2, 59.9999999), MAKETIME(1, 60, 0), MAKETIME(1, 2, 60), MAKETIME(NULL, 2, 3)`,
		Expected: []sql.Row{{types.Timespan(3723_000000), types.Timespan(-90059_500000), types.Timespan(3780_000000), nil, nil, nil}},
	},
	{
		Query:                           `SELECT MAKETIME(-839, 0, 0)`,
		Expected:                        []sql.Row{{types.MinTimespan}},
		ExpectedWarning:                 mysql.ERTruncatedWrongValue,
		ExpectedWarningsCount:           1,
		ExpectedWarningMessageSubstring: "Truncated incorrect time value: '-839:00:00'",
	},
	{
		Query:                           `SELECT MAKETIME(1, 2, 18446744073709551616)`,
		Expected:                        []sql.Row{{nil}},
		ExpectedWarning:                 mysql.ERTruncatedWrongValue,
		ExpectedWarningsCount:           1,
		ExpectedWarningMessageSubstring: "Truncated incorrect DECIMAL value: '18446744073709551616'",
	},
	{
		Query:                           `SELECT MAKETIME(1, 2, 1e30)`,
		Expected:                        []sql.Row{{nil}},
		ExpectedWarning:                 mysql.ERTruncatedWrongValue,
		ExpectedWarningsCount:           1,
		ExpectedWarningMessageSubstring: "Truncated incorrect DECIMAL value: '1000000000000000000000000000000'",
	},
	{
		Query:    `SELECT MAKETIME(1, 2, -0.5)`,
		Expected: []sql.Row{{nil}},
	},
	{
		Query:    `SELECT MAKETIME(1, 2, -0.0000001)`,
		Expected: []sql.Row{{nil}},
	},
	// Truncate function https://github.com/dolthub/dolt/issues/9916
	{
		Query: "SELECT TRUNCATE(1.223,1)",
		Expected: []sql.Row{
			{"1.2"},
		},
	},
	{
		Query: "SELECT TRUNCATE(1.999,1)",
		Expected: []sql.Row{
			{"1.9"},
		},
	},
	{
		Query: "SELECT TRUNCATE(1.999,0)",
		Expected: []sql.Row{
			{"1"},
		},
	},
	{
		Query: "SELECT TRUNCATE(-1.999,1)",
		Expected: []sql.Row{
			{"-1.9"},
		},
	},
	{
		Query: "SELECT TRUNCATE(122,-2)",
		Expected: []sql.Row{
			{100},
		},
	},
	{
		Query: "SELECT TRUNCATE(122.00,3)",
		Expected: []sql.Row{
			{"122.00"},
		},
	},
	{
		Query: "SELECT TRUNCATE(122.2230000000000000000000000000054871,45)",
		Expected: []sql.Row{
			{"122.223000000000000000000000000005"},
		},
	},
	{
		Query: "SELECT TRUNCATE(10.28*100,0)",
		Expected: []sql.Row{
			{"1028"},
		},
	},
	{
		Query: "SELECT TRUNCATE(NULL,1)",
		Expected: []sql.Row{
			{nil},
		},
	},
	{
		Query: "SELECT TRUNCATE(1.223,NULL)",
		Expected: []sql.Row{
			{nil},
		},
	},
	{
		Query: "SELECT TRUNCATE(0.5,0)",
		Expected: []sql.Row{
			{"0"},
		},
	},
	{
		Query: "SELECT TRUNCATE(-0.5,0)",
		Expected: []sql.Row{
			{"0"},
		},
	},
	{
		Query: "SELECT TRUNCATE(1.223,100)",
		Expected: []sql.Row{
			{"1.223"},
		},
	},
	{
		Query: "SELECT TRUNCATE(1.223,-100)",
		Expected: []sql.Row{
			{"0"},
		},
	},
	{
		Query: "SELECT TRUNCATE('abc',1)",
		Expected: []sql.Row{
			{0.0},
		},
	},
	// https://github.com/dolthub/dolt/issues/12669
	{
		Query: "SELECT TRUNCATE(1.7976931348623157e308, 1.7976931348623157e308)",
		Expected: []sql.Row{
			{1.7976931348623157e308},
		},
	},
	{
		Query: "SELECT TRUNCATE(1e300, 1)",
		Expected: []sql.Row{
			{1e300},
		},
	},
	{
		Query: "SELECT TRUNCATE(-1.5e300, -300)",
		Expected: []sql.Row{
			{-1e300},
		},
	},
	{
		Query: "SELECT TRUNCATE('1e300', 2)",
		Expected: []sql.Row{
			{1e300},
		},
	},
	{
		Query: "SELECT TRUNCATE(1.223,'xyz')",
		Expected: []sql.Row{
			{"1"},
		},
	},
	{
		Query: "SELECT TRUNCATE(1.223,1.5)",
		Expected: []sql.Row{
			{"1.22"},
		},
	},
	{
		Query: "SELECT TRUNCATE(1.223,1.7)",
		Expected: []sql.Row{
			{"1.22"},
		},
	},
	{
		Query: "SELECT TRUNCATE(1.223,0.1)",
		Expected: []sql.Row{
			{"1"},
		},
	},
	{
		Query: "SELECT TRUNCATE(1.223,0.9)",
		Expected: []sql.Row{
			{"1.2"},
		},
	},
	{
		Query: "SELECT TRUNCATE(1.223,-0.5)",
		Expected: []sql.Row{
			{"0"},
		},
	},
	{
		Query: "SELECT TRUNCATE(1.223,-0.9)",
		Expected: []sql.Row{
			{"0"},
		},
	},
	{
		Dialect: "mysql",
		Query:   "SELECT TRUNCATE('123abc',1)",
		Expected: []sql.Row{
			{123.0},
		},
		ExpectedWarning:                 mysql.ERTruncatedWrongValue,
		ExpectedWarningsCount:           1,
		ExpectedWarningMessageSubstring: fmt.Sprintf(sql.ErrTruncatedIncorrect.Message, types.Float64.String(), "123abc"),
	},
	{
		Dialect: "mysql",
		Query:   "SELECT TRUNCATE('1.5abc',1)",
		Expected: []sql.Row{
			{1.5},
		},
		ExpectedWarning:                 mysql.ERTruncatedWrongValue,
		ExpectedWarningsCount:           1,
		ExpectedWarningMessageSubstring: fmt.Sprintf(sql.ErrTruncatedIncorrect.Message, types.Float64.String(), "1.5abc"),
	},
	{
		Dialect: "mysql",
		Query:   "SELECT TRUNCATE('999xyz',2)",
		Expected: []sql.Row{
			{999.0},
		},
		ExpectedWarning:                 mysql.ERTruncatedWrongValue,
		ExpectedWarningsCount:           1,
		ExpectedWarningMessageSubstring: fmt.Sprintf(sql.ErrTruncatedIncorrect.Message, types.Float64.String(), "999xyz"),
	},
	{
		Dialect: "mysql",
		Query:   "SELECT TRUNCATE(1.223,'1.5abc')",
		Expected: []sql.Row{
			{"1.2"},
		},
		ExpectedWarning:                 mysql.ERTruncatedWrongValue,
		ExpectedWarningsCount:           2, // Both input and precision conversions generate warnings
		ExpectedWarningMessageSubstring: fmt.Sprintf(sql.ErrTruncatedIncorrect.Message, types.Int32.String(), "1.5abc"),
	},
	{
		Dialect: "mysql",
		Query:   "SELECT TRUNCATE(1.223,'0.5')",
		Expected: []sql.Row{
			{"1"},
		},
		ExpectedWarning:                 mysql.ERTruncatedWrongValue,
		ExpectedWarningsCount:           2, // Both input and precision conversions generate warnings
		ExpectedWarningMessageSubstring: fmt.Sprintf(sql.ErrTruncatedIncorrect.Message, types.Int32.String(), "0.5"),
	},
	{
		Dialect: "mysql",
		Query:   "SELECT TRUNCATE(1.223,'2.7')",
		Expected: []sql.Row{
			{"1.22"},
		},
		ExpectedWarning:                 mysql.ERTruncatedWrongValue,
		ExpectedWarningsCount:           2, // Both input and precision conversions generate warnings
		ExpectedWarningMessageSubstring: fmt.Sprintf(sql.ErrTruncatedIncorrect.Message, types.Int32.String(), "2.7"),
	},
	{
		Dialect: "mysql",
		Query:   "SELECT TRUNCATE(1.223,'invalid_precision')",
		Expected: []sql.Row{
			{"1"},
		},
		ExpectedWarning:                 mysql.ERTruncatedWrongValue,
		ExpectedWarningsCount:           2, // Both input and precision conversions generate warnings
		ExpectedWarningMessageSubstring: fmt.Sprintf(sql.ErrTruncatedIncorrect.Message, types.Int32.String(), "invalid_precision"),
	},
	{
		Query:          "SELECT TRUNCATE()",
		ExpectedErr:    sql.ErrInvalidArgumentNumber,
		ExpectedErrStr: fmt.Sprintf(sql.ErrInvalidArgumentNumber.Message, function.TruncateFunctionName, 2, 0),
	},
	{
		Query:          "SELECT TRUNCATE(1)",
		ExpectedErr:    sql.ErrInvalidArgumentNumber,
		ExpectedErrStr: fmt.Sprintf(sql.ErrInvalidArgumentNumber.Message, function.TruncateFunctionName, 2, 1),
	},
	{
		Query:          "SELECT TRUNCATE(1,2,3)",
		ExpectedErr:    sql.ErrInvalidArgumentNumber,
		ExpectedErrStr: fmt.Sprintf(sql.ErrInvalidArgumentNumber.Message, function.TruncateFunctionName, 2, 3),
	},
	// String Functions
	{
		Query: `SELECT CONCAT("a", "b", "c")`,
		Expected: []sql.Row{
			{string("abc")},
		},
	},
	{
		Query: `SELECT INSERT("Quadratic", 3, 4, "What")`,
		Expected: []sql.Row{
			{string("QuWhattic")},
		},
	},
	{
		Query: `SELECT INSERT("hello", 2, 2, "xyz")`,
		Expected: []sql.Row{
			{string("hxyzlo")},
		},
	},
	{
		Query: `SELECT INSERT("hello", 1, 2, "xyz")`,
		Expected: []sql.Row{
			{string("xyzllo")},
		},
	},
	{
		Query: `SELECT INSERT("hello", 5, 1, "xyz")`,
		Expected: []sql.Row{
			{string("hellxyz")},
		},
	},
	{
		Query: `SELECT INSERT("hello", 1, 5, "world")`,
		Expected: []sql.Row{
			{string("world")},
		},
	},
	{
		Query: `SELECT INSERT("hello", 3, 10, "world")`,
		Expected: []sql.Row{
			{string("heworld")},
		},
	},
	{
		Query: `SELECT INSERT("hello", 2, 2, "")`,
		Expected: []sql.Row{
			{string("hlo")},
		},
	},
	{
		Query: `SELECT INSERT("hello", 3, 0, "xyz")`,
		Expected: []sql.Row{
			{string("hexyzllo")},
		},
	},
	{
		Query: `SELECT INSERT("hello", 0, 2, "xyz")`,
		Expected: []sql.Row{
			{string("hello")},
		},
	},
	{
		Query: `SELECT INSERT("hello", -1, 2, "xyz")`,
		Expected: []sql.Row{
			{string("hello")},
		},
	},
	{
		Query: `SELECT INSERT("hello", 1, -1, "xyz")`,
		Expected: []sql.Row{
			{string("xyz")},
		},
	},
	{
		Query: `SELECT INSERT("hello", 3, -1, "xyz")`,
		Expected: []sql.Row{
			{string("hexyz")},
		},
	},
	{
		Query: `SELECT INSERT("hello", 2, 100, "xyz")`,
		Expected: []sql.Row{
			{string("hxyz")},
		},
	},
	{
		Query: `SELECT INSERT("hello", 1, 50, "world")`,
		Expected: []sql.Row{
			{string("world")},
		},
	},
	{
		Query: `SELECT INSERT("hello", 10, 2, "xyz")`,
		Expected: []sql.Row{
			{string("hello")},
		},
	},
	{
		Query: `SELECT INSERT("", 1, 2, "xyz")`,
		Expected: []sql.Row{
			{string("")},
		},
	},
	{
		Query: `SELECT INSERT(NULL, 1, 2, "xyz")`,
		Expected: []sql.Row{
			{nil},
		},
	},
	{
		Query: `SELECT INSERT("hello", NULL, 2, "xyz")`,
		Expected: []sql.Row{
			{nil},
		},
	},
	{
		Query: `SELECT INSERT("hello", 1, NULL, "xyz")`,
		Expected: []sql.Row{
			{nil},
		},
	},
	{
		Query: `SELECT INSERT("hello", 1, 2, NULL)`,
		Expected: []sql.Row{
			{nil},
		},
	},
	{
		Query: `SELECT COALESCE(NULL, NULL, NULL, 'example', NULL, 1234567890)`,
		Expected: []sql.Row{
			{string("example")},
		},
	},
	{
		Query: `SELECT COALESCE(NULL, NULL, NULL, COALESCE(NULL, 1234567890))`,
		Expected: []sql.Row{
			{int32(1234567890)},
		},
	},
	{
		Query:    "SELECT COALESCE (NULL, NULL)",
		Expected: []sql.Row{{nil}},
		ExpectedColumns: []*sql.Column{
			{
				Name: "COALESCE (NULL, NULL)",
				Type: types.Null,
			},
		},
	},
	{
		Query: `SELECT COALESCE(CAST('{"a": "one \\n two"}' as json), '');`,
		Expected: []sql.Row{
			{"{\"a\": \"one \\n two\"}"},
		},
	},
	{
		Query: "SELECT concat(s, i) FROM mytable",
		Expected: []sql.Row{
			{string("first row1")},
			{string("second row2")},
			{string("third row3")},
		},
	},
	{
		Query: `SELECT INSERT(s, 1, 5, "new") FROM mytable ORDER BY i`,
		Expected: []sql.Row{
			{string("new row")},
			{string("newd row")},
			{string("new row")},
		},
	},
	{
		Query: `SELECT INSERT(s, i, 2, "XY") FROM mytable ORDER BY i`,
		Expected: []sql.Row{
			{string("XYrst row")},
			{string("sXYond row")},
			{string("thXYd row")},
		},
	},
	{
		Query: `SELECT INSERT(s, i + 1, i, UPPER(s)) FROM mytable ORDER BY i`,
		Expected: []sql.Row{
			{string("fFIRST ROWrst row")},
			{string("seSECOND ROWnd row")},
			{string("thiTHIRD ROWrow")},
		},
	},
	{
		Query: `SELECT EXPORT_SET(5, "Y", "N", ",", 4)`,
		Expected: []sql.Row{
			{string("Y,N,Y,N")},
		},
	},
	{
		Query: `SELECT EXPORT_SET(6, "1", "0", ",", 10)`,
		Expected: []sql.Row{
			{string("0,1,1,0,0,0,0,0,0,0")},
		},
	},
	{
		Query: `SELECT EXPORT_SET(0, "1", "0", ",", 4)`,
		Expected: []sql.Row{
			{string("0,0,0,0")},
		},
	},
	{
		Query: `SELECT EXPORT_SET(15, "1", "0", ",", 4)`,
		Expected: []sql.Row{
			{string("1,1,1,1")},
		},
	},
	{
		Query: `SELECT EXPORT_SET(1, "T", "F", ",", 3)`,
		Expected: []sql.Row{
			{string("T,F,F")},
		},
	},
	{
		Query: `SELECT EXPORT_SET(5, "1", "0", "|", 4)`,
		Expected: []sql.Row{
			{string("1|0|1|0")},
		},
	},
	{
		Query: `SELECT EXPORT_SET(5, "1", "0", "", 4)`,
		Expected: []sql.Row{
			{string("1010")},
		},
	},
	{
		Query: `SELECT EXPORT_SET(5, "ON", "OFF", ",", 4)`,
		Expected: []sql.Row{
			{string("ON,OFF,ON,OFF")},
		},
	},
	{
		Query: `SELECT EXPORT_SET(255, "1", "0", ",", 8)`,
		Expected: []sql.Row{
			{string("1,1,1,1,1,1,1,1")},
		},
	},
	{
		Query: `SELECT EXPORT_SET(1024, "1", "0", ",", 12)`,
		Expected: []sql.Row{
			{string("0,0,0,0,0,0,0,0,0,0,1,0")},
		},
	},
	{
		Query: `SELECT EXPORT_SET(5, "1", "0")`,
		Expected: []sql.Row{
			{string("1,0,1,0,0,0,0,0,0,0,0,0,0,0,0,0,0,0,0,0,0,0,0,0,0,0,0,0,0,0,0,0,0,0,0,0,0,0,0,0,0,0,0,0,0,0,0,0,0,0,0,0,0,0,0,0,0,0,0,0,0,0,0,0")},
		},
	},
	{
		Query: `SELECT EXPORT_SET(5, "1", "0", ",", 1)`,
		Expected: []sql.Row{
			{string("1")},
		},
	},
	{
		Query: `SELECT EXPORT_SET(-1, "1", "0", ",", 4)`,
		Expected: []sql.Row{
			{string("1,1,1,1")},
		},
	},
	{
		Query: `SELECT EXPORT_SET(NULL, "1", "0", ",", 4)`,
		Expected: []sql.Row{
			{nil},
		},
	},
	{
		Query: `SELECT EXPORT_SET(5, NULL, "0", ",", 4)`,
		Expected: []sql.Row{
			{nil},
		},
	},
	{
		Query: `SELECT EXPORT_SET(5, "1", NULL, ",", 4)`,
		Expected: []sql.Row{
			{nil},
		},
	},
	{
		Query: `SELECT EXPORT_SET(5, "1", "0", NULL, 4)`,
		Expected: []sql.Row{
			{nil},
		},
	},
	{
		Query: `SELECT EXPORT_SET(5, "1", "0", ",", NULL)`,
		Expected: []sql.Row{
			{nil},
		},
	},
	{
		Query: `SELECT EXPORT_SET("5", "1", "0", ",", 4)`,
		Expected: []sql.Row{
			{string("1,0,1,0")},
		},
	},
	{
		Query: `SELECT EXPORT_SET(5.7, "1", "0", ",", 4)`,
		Expected: []sql.Row{
			{string("0,1,1,0")},
		},
	},
	{
		Query: `SELECT EXPORT_SET(i, "1", "0", ",", 4) FROM mytable ORDER BY i`,
		Expected: []sql.Row{
			{string("1,0,0,0")},
			{string("0,1,0,0")},
			{string("1,1,0,0")},
		},
	},
	{
		Query: `SELECT MAKE_SET(1, "a", "b", "c")`,
		Expected: []sql.Row{
			{string("a")},
		},
	},
	{
		Query: `SELECT MAKE_SET(1 | 4, "hello", "nice", "world")`,
		Expected: []sql.Row{
			{string("hello,world")},
		},
	},
	{
		Query: `SELECT MAKE_SET(0, "a", "b", "c")`,
		Expected: []sql.Row{
			{string("")},
		},
	},
	{
		Query: `SELECT MAKE_SET(3, "a", "b", "c")`,
		Expected: []sql.Row{
			{string("a,b")},
		},
	},
	{
		Query: `SELECT MAKE_SET(5, "a", "b", "c")`,
		Expected: []sql.Row{
			{string("a,c")},
		},
	},
	{
		Query: `SELECT MAKE_SET(7, "a", "b", "c")`,
		Expected: []sql.Row{
			{string("a,b,c")},
		},
	},
	{
		Query: `SELECT MAKE_SET(1024, "a", "b", "c", "d", "e", "f", "g", "h", "i", "j", "k")`,
		Expected: []sql.Row{
			{string("k")},
		},
	},
	{
		Query: `SELECT MAKE_SET(1025, "a", "b", "c", "d", "e", "f", "g", "h", "i", "j", "k")`,
		Expected: []sql.Row{
			{string("a,k")},
		},
	},
	{
		Query: `SELECT MAKE_SET(7, "a", NULL, "c")`,
		Expected: []sql.Row{
			{string("a,c")},
		},
	},
	{
		Query: `SELECT MAKE_SET(7, NULL, "b", "c")`,
		Expected: []sql.Row{
			{string("b,c")},
		},
	},
	{
		Query: `SELECT MAKE_SET(NULL, "a", "b", "c")`,
		Expected: []sql.Row{
			{nil},
		},
	},
	{
		Query: `SELECT MAKE_SET("5", "a", "b", "c")`,
		Expected: []sql.Row{
			{string("a,c")},
		},
	},
	{
		Query: `SELECT MAKE_SET(5.7, "a", "b", "c")`,
		Expected: []sql.Row{
			{string("b,c")},
		},
	},
	{
		Query: `SELECT MAKE_SET(-1, "a", "b", "c")`,
		Expected: []sql.Row{
			{string("a,b,c")},
		},
	},
	{
		Query: `SELECT MAKE_SET(16, "a", "b", "c")`,
		Expected: []sql.Row{
			{string("")},
		},
	},
	{
		Query: `SELECT MAKE_SET(3, "", "test", "")`,
		Expected: []sql.Row{
			{string(",test")},
		},
	},
	{
		Query: `SELECT MAKE_SET(i, "first", "second", "third") FROM mytable ORDER BY i`,
		Expected: []sql.Row{
			{string("first")},
			{string("second")},
			{string("first,second")},
		},
	},
	{
		Query: "SELECT version()",
		Expected: []sql.Row{
			{"8.0.31"},
		},
	},
	{
		Query: `SELECT RAND(100)`,
		Expected: []sql.Row{
			{float64(0.8165026937796166)},
		},
	},
	{
		Query:    `SELECT RAND(i) from mytable order by i`,
		Expected: []sql.Row{{0.6046602879796196}, {0.16729663442585624}, {0.7199826688373036}},
	},
	{
		Query: `SELECT RAND(100) = RAND(100)`,
		Expected: []sql.Row{
			{true},
		},
	},
	{
		Query: `SELECT RAND(NULL) = RAND(0)`,
		Expected: []sql.Row{
			{true},
		},
	},
	{
		Query: `SELECT RAND('abc') = RAND(0)`,
		Expected: []sql.Row{
			{true},
		},
	},
	{
		Query: `SELECT RAND() = RAND()`,
		Expected: []sql.Row{
			{false},
		},
	},
	{
		// https://github.com/dolthub/dolt/issues/12124
		Query: "SELECT -5 MOD 5, 5 MOD 5",
		// TODO: This should be an integer type https://github.com/dolthub/dolt/issues/12126
		Expected: []sql.Row{{"0", "0"}},
	},
	{
		// https://github.com/dolthub/dolt/issues/12124
		Query:    "SELECT COUNT(DISTINCT m) FROM (SELECT -5 MOD 5 AS m UNION ALL SELECT 5 MOD 5) t;",
		Expected: []sql.Row{{1}},
	},
	{
		Query: "SELECT MOD(i, 2) from mytable order by i limit 1",
		Expected: []sql.Row{
			// TODO: This should be an integer type if the inputs of MOD are integers https://github.com/dolthub/dolt/issues/12126
			{"1"},
		},
	},
	{
		Query: "SELECT SIN(i) from mytable order by i limit 1",
		Expected: []sql.Row{
			{0.8414709848078965},
		},
	},
	{
		Query: "SELECT COS(i) from mytable order by i limit 1",
		Expected: []sql.Row{
			{0.5403023058681398},
		},
	},
	{
		Query: "SELECT TAN(i) from mytable order by i limit 1",
		Expected: []sql.Row{
			{1.557407724654902},
		},
	},
	{
		Query: "SELECT ASIN(i) from mytable order by i limit 1",
		Expected: []sql.Row{
			{1.5707963267948966},
		},
	},
	{
		Query: "SELECT ACOS(i) from mytable order by i limit 1",
		Expected: []sql.Row{
			{0.0},
		},
	},
	{
		Query: "SELECT ATAN(i) from mytable order by i limit 1",
		Expected: []sql.Row{
			{0.7853981633974483},
		},
	},
	{
		Query: "SELECT COT(i) from mytable order by i limit 1",
		Expected: []sql.Row{
			{0.6420926159343308},
		},
	},
	{
		Query: "SELECT DEGREES(i) from mytable order by i limit 1",
		Expected: []sql.Row{
			{57.29577951308232},
		},
	},
	{
		Query: "SELECT RADIANS(i) from mytable order by i limit 1",
		Expected: []sql.Row{
			{0.017453292519943295},
		},
	},
	{
		Query: "SELECT CRC32(i) from mytable order by i limit 1",
		Expected: []sql.Row{
			{uint64(0x83dcefb7)},
		},
	},
	{
		Query: "SELECT SIGN(i) from mytable order by i limit 1",
		Expected: []sql.Row{
			{1},
		},
	},
	{
		Query: "SELECT ASCII(s) from mytable order by i limit 1",
		Expected: []sql.Row{
			{uint64(0x66)},
		},
	},
	{
		Query: "SELECT HEX(s) from mytable order by i limit 1",
		Expected: []sql.Row{
			{"666972737420726F77"},
		},
	},
	{
		Query: "SELECT UNHEX(s) from mytable order by i limit 1",
		Expected: []sql.Row{
			{nil},
		},
	},
	{
		Query: "SELECT BIN(i) from mytable order by i limit 1",
		Expected: []sql.Row{
			{"1"},
		},
	},
	{
		Query: "SELECT BIT_LENGTH(i) from mytable order by i limit 1",
		Expected: []sql.Row{
			{8},
		},
	},
	{
		// https://github.com/dolthub/dolt/issues/9818
		Query:    "select bit_length(10)",
		Expected: []sql.Row{{16}},
	},
	{
		Query:    "select bit_length(now())",
		Expected: []sql.Row{{152}},
	},
	{
		Query:    "select bit_length(-10)",
		Expected: []sql.Row{{24}},
	},
	{
		Query:    "select bit_length(true)",
		Expected: []sql.Row{{8}},
	},
	{
		Query: "select date_format(datetime_col, '%D') from datetime_table order by 1",
		Expected: []sql.Row{
			{"1st"},
			{"4th"},
			{"7th"},
		},
	},
	{
		Dialect:                         "mysql",
		Query:                           "SELECT DATE_FORMAT('0000-00-00', '%x-%v')",
		Expected:                        []sql.Row{{nil}},
		ExpectedWarning:                 mysql.ERTruncatedWrongValue,
		ExpectedWarningsCount:           1,
		ExpectedWarningMessageSubstring: sql.ErrIncorrectValue.New("datetime", types.ZeroDateStr).Error(),
	},
	{
		Dialect:                         "mysql",
		Query:                           "SELECT DATE_FORMAT('0000-00-00', '%x')",
		Expected:                        []sql.Row{{nil}},
		ExpectedWarning:                 mysql.ERTruncatedWrongValue,
		ExpectedWarningsCount:           1,
		ExpectedWarningMessageSubstring: sql.ErrIncorrectValue.New("datetime", types.ZeroDateStr).Error(),
	},
	{
		Dialect:                         "mysql",
		Query:                           "SELECT DATE_FORMAT('0000-00-00', '%v')",
		Expected:                        []sql.Row{{nil}},
		ExpectedWarning:                 mysql.ERTruncatedWrongValue,
		ExpectedWarningsCount:           1,
		ExpectedWarningMessageSubstring: sql.ErrIncorrectValue.New("datetime", types.ZeroDateStr).Error(),
	},
	{
		Dialect:                         "mysql",
		Query:                           "SELECT DATE_FORMAT('0000-00-00', '%X-%V')",
		Expected:                        []sql.Row{{nil}},
		ExpectedWarning:                 mysql.ERTruncatedWrongValue,
		ExpectedWarningsCount:           1,
		ExpectedWarningMessageSubstring: sql.ErrIncorrectValue.New("datetime", types.ZeroDateStr).Error(),
	},
	{
		Dialect:                         "mysql",
		Query:                           "SELECT DATE_FORMAT('0000-00-00', '%Y-%m-%d')",
		Expected:                        []sql.Row{{nil}},
		ExpectedWarning:                 mysql.ERTruncatedWrongValue,
		ExpectedWarningsCount:           1,
		ExpectedWarningMessageSubstring: sql.ErrIncorrectValue.New("datetime", types.ZeroDateStr).Error(),
	},
	{
		Query:    "SELECT DATE_FORMAT('2000-02-03', '%y'), DATE_FORMAT('2005-02-03', '%y'), DATE_FORMAT('2009-02-03', '%y'), DATE_FORMAT('2010-02-03', '%y'), DATE_FORMAT('1999-02-03', '%y')",
		Expected: []sql.Row{{"00", "05", "09", "10", "99"}},
	},
	{
		Query: "select time_format(time_col, '%h%p') from datetime_table order by 1",
		Expected: []sql.Row{
			{"03AM"},
			{"03PM"},
			{"04AM"},
		},
	},
	{
		Query: "select from_unixtime(i) from mytable order by 1",
		Expected: []sql.Row{
			{UnixTimeInLocal(1, 0)},
			{UnixTimeInLocal(2, 0)},
			{UnixTimeInLocal(3, 0)},
		},
	},

	// FORMAT Function Tests
	{
		Query: `SELECT FORMAT(val, 2) FROM (
			values 
				row(4328904), 
				row(432053.4853), 
				row(5.93288775208e+08), 
				row("5784029.372"), 
				row(-4229842.122), 
				row(-0.009)
			) a (val)`,
		Expected: []sql.Row{
			{"4,328,904.00"},
			{"432,053.49"},
			{"593,288,775.21"},
			{"5,784,029.37"},
			{"-4,229,842.12"},
			{"-0.01"},
		},
	},
	{
		Query: "SELECT FORMAT(i, 3) FROM mytable;",
		Expected: []sql.Row{
			{"1.000"},
			{"2.000"},
			{"3.000"},
		},
	},
	{
		Query: `SELECT FORMAT(val, 2, 'da_DK') FROM (
			values 
				row(4328904), 
			    row(432053.4853), 
			    row(5.93288775208e+08), 
			    row("5784029.372"), 
			    row(-4229842.122), 
			    row(-0.009)
			) a (val)`,
		Expected: []sql.Row{
			{"4.328.904,00"},
			{"432.053,49"},
			{"593.288.775,21"},
			{"5.784.029,37"},
			{"-4.229.842,12"},
			{"-0,01"},
		},
	},
	{
		Query: "SELECT FORMAT(i, 3, 'da_DK') FROM mytable;",
		Expected: []sql.Row{
			{"1,000"},
			{"2,000"},
			{"3,000"},
		},
	},
	{
		Query: "SELECT FORMAT(123.456, NULL);",
		Expected: []sql.Row{
			{nil},
		},
	},
	{
		Query: "SELECT FORMAT(NULL, 2);",
		Expected: []sql.Row{
			{nil},
		},
	},
	{
		Query: "SELECT FORMAT(123456, 3, 1);",
		Expected: []sql.Row{
			{"123,456.000"},
		},
	},
	{
		Query: "SELECT FORMAT('notanumber', 2);",
		Expected: []sql.Row{
			{"0.00"},
		},
	},
	{
		Query:                 "SELECT FORMAT(123.456, 'notanumber');",
		ExpectedWarningsCount: 1,
		ExpectedWarning:       1292,
		Expected: []sql.Row{
			{"123"},
		},
	},
	{
		Query:                 "SELECT FORMAT(123.456, 2, 'badlocale');",
		ExpectedWarningsCount: 1,
		ExpectedWarning:       1649,
		Expected: []sql.Row{
			{"123.46"},
		},
	},
	{
		Query:                 "SELECT FORMAT(123.456, 2, 100);",
		ExpectedWarningsCount: 1,
		ExpectedWarning:       1649,
		Expected: []sql.Row{
			{"123.46"},
		},
	},
	{
		Query:                 "SELECT FORMAT(123.456, 2, NULL);",
		ExpectedWarningsCount: 1,
		ExpectedWarning:       1649,
		Expected: []sql.Row{
			{"123.46"},
		},
	},

	// Date/Time Function Tests
	{
		Query: "SELECT DATEDIFF(date_col, '2019-12-28') FROM datetime_table where date_col = date('2019-12-31T12:00:00');",
		Expected: []sql.Row{
			{3},
		},
	},
	{
		Query: `SELECT DATEDIFF(val, '2019/12/28') FROM
			(values row('2017-11-30 22:59:59'), row('2020/01/02'), row('2021-11-30'), row('2020-12-31T12:00:00')) a (val)`,
		Expected: []sql.Row{
			{-758},
			{5},
			{703},
			{369},
		},
	},
	{
		Query: "SELECT TIMESTAMPDIFF(SECOND,'2007-12-31 23:59:58', '2007-12-31 00:00:00');",
		Expected: []sql.Row{
			{-86398},
		},
	},
	{
		Query: `SELECT TIMESTAMPDIFF(MINUTE, val, '2019/12/28') FROM
			(values row('2017-11-30 22:59:59'), row('2020/01/02'), row('2019-12-27 23:15:55'), row('2019-12-31T12:00:00')) a (val);`,
		Expected: []sql.Row{
			{1090140},
			{-7200},
			{44},
			{-5040},
		},
	},
	{
		Query:    "SELECT TIMEDIFF(null, '2017-11-30 22:59:59');",
		Expected: []sql.Row{{nil}},
	},
	{
		Query:    "SELECT DATEDIFF('2019/12/28', null);",
		Expected: []sql.Row{{nil}},
	},
	{
		Query:    "SELECT TIMESTAMPDIFF(SECOND, null, '2007-12-31 00:00:00');",
		Expected: []sql.Row{{nil}},
	},
	{
		Dialect:                         "mysql",
		Query:                           "SELECT TIMESTAMPDIFF(SECOND, 1, 1)",
		Expected:                        []sql.Row{{nil}},
		ExpectedWarning:                 mysql.ERTruncatedWrongValue,
		ExpectedWarningsCount:           1,
		ExpectedWarningMessageSubstring: sql.ErrIncorrectValue.New("datetime", "1").Error(),
	},
	{
		Dialect:                         "mysql",
		Query:                           "SELECT TIMESTAMPDIFF(microsecond, \"2020-12-12\", 1)",
		Expected:                        []sql.Row{{nil}},
		ExpectedWarning:                 mysql.ERTruncatedWrongValue,
		ExpectedWarningsCount:           1,
		ExpectedWarningMessageSubstring: sql.ErrIncorrectValue.New("datetime", "1").Error(),
	},
	{
		Dialect:                         "mysql",
		Query:                           "SELECT TIMESTAMPDIFF(SECOND, 1, \"2020-12-12\")",
		Expected:                        []sql.Row{{nil}},
		ExpectedWarning:                 mysql.ERTruncatedWrongValue,
		ExpectedWarningsCount:           1,
		ExpectedWarningMessageSubstring: sql.ErrIncorrectValue.New("datetime", "1").Error(),
	},
	{
		Dialect:                         "mysql",
		Query:                           "SELECT TIMESTAMPDIFF(microsecond, \"2020-12-12\", \"hi\")",
		Expected:                        []sql.Row{{nil}},
		ExpectedWarning:                 mysql.ERTruncatedWrongValue,
		ExpectedWarningsCount:           1,
		ExpectedWarningMessageSubstring: sql.ErrIncorrectValue.New("datetime", "hi").Error(),
	},
	{
		Dialect:                         "mysql",
		Query:                           "SELECT TIMESTAMPDIFF(SECOND, 'hi', 1)",
		Expected:                        []sql.Row{{nil}},
		ExpectedWarning:                 mysql.ERTruncatedWrongValue,
		ExpectedWarningsCount:           1,
		ExpectedWarningMessageSubstring: sql.ErrIncorrectValue.New("datetime", "hi").Error(),
	},
	{
		Query:    "SELECT TIMESTAMPDIFF(DAY, 20201212, 20201215)",
		Expected: []sql.Row{{3}},
	},
	{
		// https://github.com/dolthub/dolt/issues/11944
		Query: "select cast(time(123456) as char);",
		Expected: []sql.Row{
			{"12:34:56"},
		},
	},
	{
		// https://github.com/dolthub/dolt/issues/11944
		Query: "select cast(time(time('12:34:56.123')) as char);",
		Expected: []sql.Row{
			{"12:34:56.123"},
		},
	},
	{
		// https://github.com/dolthub/dolt/issues/11944
		Query: "select cast(time(cast('2001-02-03 12:34:56.1234' as datetime(4))) as char);",
		Expected: []sql.Row{
			{"12:34:56.1234"},
		},
	},
	{
		// https://github.com/dolthub/dolt/issues/11944
		Query: "select cast(time('12:34:56') as char);",
		Expected: []sql.Row{
			{"12:34:56"},
		},
	},
	{
		// https://github.com/dolthub/dolt/issues/11944
		Query: "select cast(time('12:34:56.') as char);",
		Expected: []sql.Row{
			{"12:34:56"},
		},
	},
	{
		// https://github.com/dolthub/dolt/issues/11944
		Query: "select cast(time('12:34:56.1') as char);",
		Expected: []sql.Row{
			{"12:34:56.1"},
		},
	},
	{
		// https://github.com/dolthub/dolt/issues/11944
		Query: "select cast(time('12:34:56.12') as char);",
		Expected: []sql.Row{
			{"12:34:56.12"},
		},
	},
	{
		// https://github.com/dolthub/dolt/issues/11944
		Query: "select cast(time('12:34:56.123') as char);",
		Expected: []sql.Row{
			{"12:34:56.123"},
		},
	},
	{
		// https://github.com/dolthub/dolt/issues/11944
		Query: "select cast(time('12:34:56.1234') as char);",
		Expected: []sql.Row{
			{"12:34:56.1234"},
		},
	},
	{
		// https://github.com/dolthub/dolt/issues/11944
		Query: "select cast(time('12:34:56.12345') as char);",
		Expected: []sql.Row{
			{"12:34:56.12345"},
		},
	},
	{
		// https://github.com/dolthub/dolt/issues/11944
		Query: "select cast(time('12:34:56.123456') as char);",
		Expected: []sql.Row{
			{"12:34:56.123456"},
		},
	},
	{
		// https://github.com/dolthub/dolt/issues/11944
		Query: "select cast(time('12:34:56.123456') as char);",
		Expected: []sql.Row{
			{"12:34:56.123456"},
		},
	},
	{
		// https://github.com/dolthub/dolt/issues/11944
		Query: "select cast(time('12:34:56.123456') as char);",
		Expected: []sql.Row{
			{"12:34:56.123456"},
		},
	},
	{
		// https://github.com/dolthub/dolt/issues/11944
		Query: "select cast(time(cast('123456.123' as decimal(20, 6))) as char);",
		Expected: []sql.Row{
			{"12:34:56.123000"},
		},
	},

	// TIMESTAMPDIFF YEAR tests https://github.com/dolthub/dolt/issues/10393
	{
		Query:    "SELECT TIMESTAMPDIFF(YEAR, DATE '2011-07-05', DATE '2026-07-04')",
		Expected: []sql.Row{{14}},
	},
	{
		Query:    "SELECT TIMESTAMPDIFF(YEAR, DATE '2026-07-04', DATE '2011-07-05')",
		Expected: []sql.Row{{-14}},
	},
	{
		Query:    "SELECT TIMESTAMPDIFF(YEAR, DATE '2026-07-05', DATE '2026-07-04')",
		Expected: []sql.Row{{0}},
	},
	{
		Query:    "SELECT TIMESTAMPDIFF(YEAR, DATE '2026-07-04', DATE '2026-07-05')",
		Expected: []sql.Row{{0}},
	},
	{
		Query:    "SELECT TIMESTAMPDIFF(YEAR, DATE '2025-07-04', DATE '2026-07-03')",
		Expected: []sql.Row{{0}},
	},
	{
		Query:    "SELECT TIMESTAMPDIFF(YEAR, DATE '2026-07-03', DATE '2025-07-04')",
		Expected: []sql.Row{{0}},
	},
	{
		Query:    `select timestampdiff(year, "0050-01-01", "2020-01-01");`,
		Expected: []sql.Row{{1970}},
	},
	{
		Query:    "select timestampdiff(year, '0000-01-01', '9999-12-31 23:59:59.999999');",
		Expected: []sql.Row{{9999}},
	},
	// TIMESTAMPDIFF MONTH tests https://github.com/dolthub/dolt/issues/10393
	{
		Query:    `select timestampdiff(year, "2000-12-25", "2020-2-20");`,
		Expected: []sql.Row{{19}},
	},
	{
		Query:    "SELECT TIMESTAMPDIFF(month, DATE '2011-07-05', DATE '2026-07-04')",
		Expected: []sql.Row{{179}},
	},
	{
		Query:    "SELECT TIMESTAMPDIFF(month, DATE '2026-07-04', DATE '2011-07-05')",
		Expected: []sql.Row{{-179}},
	},
	{
		Query:    `select timestampdiff(month, "2000-12-25", "2020-2-20");`,
		Expected: []sql.Row{{229}},
	},
	{
		Query:    `select timestampdiff(month, "0050-01-01", "2020-01-01");`,
		Expected: []sql.Row{{23640}},
	},
	{
		Query:    "select timestampdiff(month, '0000-01-01', '9999-12-31 23:59:59.999999');",
		Expected: []sql.Row{{119999}},
	},
	// TIMESTAMPDIFF QUARTER tests https://github.com/dolthub/dolt/issues/10393
	{
		Query:    "SELECT TIMESTAMPDIFF(quarter, DATE '2011-07-05', DATE '2026-07-04')",
		Expected: []sql.Row{{59}},
	},
	{
		Query:    "SELECT TIMESTAMPDIFF(quarter, DATE '2026-07-04', DATE '2011-07-05')",
		Expected: []sql.Row{{-59}},
	},
	{
		Query:    `select timestampdiff(quarter, "0050-01-01", "2020-01-01");`,
		Expected: []sql.Row{{7880}},
	},
	{
		Query:    `select timestampdiff(quarter, "2000-12-25", "2020-2-20");`,
		Expected: []sql.Row{{76}},
	},
	{
		Query:    "select timestampdiff(quarter, '0000-01-01', '9999-12-31 23:59:59.999999');",
		Expected: []sql.Row{{39999}},
	},
	// TIMESTAMPDIFF tests for large timestamp differences // https://github.com/dolthub/dolt/issues/10397
	// 0000-03-01 is used here instead of 0000-01-01 because 0000 is a leap year in Go (ie 0000-02-29 is a valid date),
	// but not in MySQL. As a result, date differences between any day before 0000-02-29 and any after are off by one
	// day.
	{
		Query:    "select timestampdiff(microsecond, '0000-03-01', '9999-12-31 23:59:59.999999');",
		Expected: []sql.Row{{315564335999999999}},
	},
	{
		Query:    "select timestampdiff(second, '0000-03-01', '9999-12-31 23:59:59.999999');",
		Expected: []sql.Row{{315564335999}},
	},
	{
		Query:    "select timestampdiff(minute, '0000-03-01', '9999-12-31 23:59:59.999999');",
		Expected: []sql.Row{{5259405599}},
	},
	{
		Query:    "select timestampdiff(hour, '0000-03-01', '9999-12-31 23:59:59.999999');",
		Expected: []sql.Row{{87656759}},
	},
	{
		Query:    "select timestampdiff(day, '0000-03-01', '9999-12-31 23:59:59.999999');",
		Expected: []sql.Row{{3652364}},
	},
	{
		Query:    "select timestampdiff(week, '0000-03-01', '9999-12-31 23:59:59.999999');",
		Expected: []sql.Row{{521766}},
	},
	{
		Query:                 "select timestampdiff(DAY, 'invalid', '2020-01-01');",
		Expected:              []sql.Row{{nil}},
		ExpectedWarningsCount: 1,
		ExpectedWarning:       mysql.ERTruncatedWrongValue,
	},
	{
		Query:                 "select timestampdiff(DAY, '2020-01-01', 'invalid');",
		Expected:              []sql.Row{{nil}},
		ExpectedWarningsCount: 1,
		ExpectedWarning:       mysql.ERTruncatedWrongValue,
	},
	{
		Query:                 "select timestampdiff(DAY, 'invalid', 'also bad');",
		Expected:              []sql.Row{{nil}},
		ExpectedWarningsCount: 1,
		ExpectedWarning:       mysql.ERTruncatedWrongValue,
	},
	// TRIM Function Tests
	{
		Query:    `SELECT TRIM(mytable.s) AS s FROM mytable`,
		Expected: []sql.Row{{"first row"}, {"second row"}, {"third row"}},
	},
	{
		Query:    `SELECT TRIM("row" from mytable.s) AS s FROM mytable`,
		Expected: []sql.Row{{"first "}, {"second "}, {"third "}},
	},
	{
		Query:    `SELECT TRIM(mytable.s from "first row") AS s FROM mytable`,
		Expected: []sql.Row{{""}, {"first row"}, {"first row"}},
	},
	{
		Query:    `SELECT TRIM(mytable.s from mytable.s) AS s FROM mytable`,
		Expected: []sql.Row{{""}, {""}, {""}},
	},
	{
		Query:    `SELECT TRIM("   foo   ")`,
		Expected: []sql.Row{{"foo"}},
	},
	{
		Query:    `SELECT TRIM(" " FROM "   foo   ")`,
		Expected: []sql.Row{{"foo"}},
	},
	{
		Query:    `SELECT TRIM(LEADING " " FROM "   foo   ")`,
		Expected: []sql.Row{{"foo   "}},
	},
	{
		Query:    `SELECT TRIM(TRAILING " " FROM "   foo   ")`,
		Expected: []sql.Row{{"   foo"}},
	},
	{
		Query:    `SELECT TRIM(BOTH " " FROM "   foo   ")`,
		Expected: []sql.Row{{"foo"}},
	},
	{
		Query:    `SELECT TRIM(LEADING FROM "   foo   ")`,
		Expected: []sql.Row{{"foo   "}},
	},
	{
		Query:    `SELECT TRIM(TRAILING FROM "   foo   ")`,
		Expected: []sql.Row{{"   foo"}},
	},
	{
		Query:    `SELECT TRIM(BOTH FROM "   foo   ")`,
		Expected: []sql.Row{{"foo"}},
	},
	{
		Query:    `SELECT TRIM("" FROM " foo")`,
		Expected: []sql.Row{{" foo"}},
	},
	{
		Query:    `SELECT TRIM("bar" FROM "barfoobar")`,
		Expected: []sql.Row{{"foo"}},
	},
	{
		Query:    `SELECT TRIM(TRAILING "bar" FROM "barfoobar")`,
		Expected: []sql.Row{{"barfoo"}},
	},
	{
		Query:    `SELECT TRIM(TRAILING "foo" FROM "foo")`,
		Expected: []sql.Row{{""}},
	},
	{
		Query:    `SELECT TRIM(LEADING "ooo" FROM TRIM("oooo"))`,
		Expected: []sql.Row{{"o"}},
	},
	{
		Query:    `SELECT TRIM(BOTH "foo" FROM TRIM("barfoobar"))`,
		Expected: []sql.Row{{"barfoobar"}},
	},
	{
		Query:    `SELECT TRIM(LEADING "bar" FROM TRIM("foobar"))`,
		Expected: []sql.Row{{"foobar"}},
	},
	{
		Query:    `SELECT TRIM(TRAILING "oo" FROM TRIM("oof"))`,
		Expected: []sql.Row{{"oof"}},
	},
	{
		Query:    `SELECT TRIM(LEADING "test" FROM TRIM("  test  "))`,
		Expected: []sql.Row{{""}},
	},
	{
		Query:    `SELECT TRIM(LEADING CONCAT("a", "b") FROM TRIM("ababab"))`,
		Expected: []sql.Row{{""}},
	},
	{
		Query:    `SELECT TRIM(TRAILING CONCAT("a", "b") FROM CONCAT("test","ab"))`,
		Expected: []sql.Row{{"test"}},
	},
	{
		Query:    `SELECT TRIM(LEADING 1 FROM "11111112")`,
		Expected: []sql.Row{{"2"}},
	},
	{
		Query:    `SELECT TRIM(LEADING 1 FROM 11111112)`,
		Expected: []sql.Row{{"2"}},
	},
	{
		Query:    `SELECT TRIM(TIME('12:34:56.123456'))`,
		Expected: []sql.Row{{"12:34:56.123456"}},
	},
	{
		Query:    `SELECT LTRIM(TIME('12:34:56.123456'))`,
		Expected: []sql.Row{{"12:34:56.123456"}},
	},
	{
		Query:    `SELECT RTRIM(TIME('12:34:56.123456'))`,
		Expected: []sql.Row{{"12:34:56.123456"}},
	},
	{
		Query:    `SELECT TRIM(LEADING '12:34:56.' FROM TIME('12:34:56.123456'))`,
		Expected: []sql.Row{{"123456"}},
	},
	{
		Query:    `SELECT TRIM(TRAILING '.123456' FROM TIME('12:34:56.123456'))`,
		Expected: []sql.Row{{"12:34:56"}},
	},
	{
		Query:    `SELECT TRIM('0' FROM TIME('00:12:34.123'))`,
		Expected: []sql.Row{{":12:34.123"}},
	},

	// SUBSTRING_INDEX Function Tests
	{
		Query: `SELECT SUBSTRING_INDEX('a.b.c.d.e.f', '.', 2)`,
		Expected: []sql.Row{
			{"a.b"},
		},
	},
	{
		Query: `SELECT SUBSTRING_INDEX('a.b.c.d.e.f', '.', -2)`,
		Expected: []sql.Row{
			{"e.f"},
		},
	},
	{
		Query: `SELECT SUBSTRING_INDEX(SUBSTRING_INDEX('source{d}', '{d}', 1), 'r', -1)`,
		Expected: []sql.Row{
			{"ce"},
		},
	},
	{
		Query:    `SELECT SUBSTRING_INDEX(mytable.s, "d", 1) AS s FROM mytable INNER JOIN othertable ON (SUBSTRING_INDEX(mytable.s, "d", 1) = SUBSTRING_INDEX(othertable.s2, "d", 1)) GROUP BY 1 HAVING s = 'secon';`,
		Expected: []sql.Row{{"secon"}},
	},
	{
		Query:    `SELECT SUBSTRING_INDEX(mytable.s, "d", 1) AS s FROM mytable INNER JOIN othertable ON (SUBSTRING_INDEX(mytable.s, "d", 1) = SUBSTRING_INDEX(othertable.s2, "d", 1)) GROUP BY s HAVING s = 'secon';`,
		Expected: []sql.Row{},
	},
	{
		Query:    `SELECT SUBSTRING_INDEX(mytable.s, "d", 1) AS ss FROM mytable INNER JOIN othertable ON (SUBSTRING_INDEX(mytable.s, "d", 1) = SUBSTRING_INDEX(othertable.s2, "d", 1)) GROUP BY s HAVING s = 'secon';`,
		Expected: []sql.Row{},
	},
	{
		Query: `SELECT SUBSTRING_INDEX(mytable.s, "d", 1) AS ss FROM mytable INNER JOIN othertable ON (SUBSTRING_INDEX(mytable.s, "d", 1) = SUBSTRING_INDEX(othertable.s2, "d", 1)) GROUP BY ss HAVING ss = 'secon';`,
		Expected: []sql.Row{
			{"secon"},
		},
	},

	// INET Function Tests
	{
		Query:    `SELECT INET_ATON("10.0.5.10")`,
		Expected: []sql.Row{{uint64(167773450)}},
	},
	// https://github.com/dolthub/dolt/issues/12605
	{
		Query:    `SELECT INET_ATON(x'312e322e332e34'), INET_ATON(x'ff'), INET_ATON(x'312e322e332e34ff')`,
		Expected: []sql.Row{{uint64(16909060), nil, nil}},
	},
	{
		Query:    `SELECT INET_ATON(CAST(x'ff' AS BINARY(1))), INET_ATON(CONVERT(x'ff' USING binary))`,
		Expected: []sql.Row{{nil, nil}},
	},
	{
		Query:    `SELECT INET_NTOA(167773450)`,
		Expected: []sql.Row{{"10.0.5.10"}},
	},
	{
		Query:    `SELECT INET_ATON("10.0.5.11")`,
		Expected: []sql.Row{{uint64(167773451)}},
	},
	{
		Query:    `SELECT INET_NTOA(167773451)`,
		Expected: []sql.Row{{"10.0.5.11"}},
	},
	{
		Query:    `SELECT INET_NTOA(INET_ATON("12.34.56.78"))`,
		Expected: []sql.Row{{"12.34.56.78"}},
	},
	{
		// Above the signed 32-bit range; used to come back as 127.255.255.255
		Query:    `SELECT INET_NTOA(INET_ATON("192.0.2.1"))`,
		Expected: []sql.Row{{"192.0.2.1"}},
	},
	{
		Query:    `SELECT INET_NTOA(3221225985)`,
		Expected: []sql.Row{{"192.0.2.1"}},
	},
	{
		Query:    `SELECT INET_NTOA(4294967295)`,
		Expected: []sql.Row{{"255.255.255.255"}},
	},
	{
		Query:    `SELECT INET_NTOA(4294967296)`,
		Expected: []sql.Row{{nil}},
	},
	{
		Query:    `SELECT INET_ATON(INET_NTOA("12345678"))`,
		Expected: []sql.Row{{uint64(12345678)}},
	},
	{
		Query:    `SELECT INET_ATON("notanipaddress")`,
		Expected: []sql.Row{{nil}},
	},
	{
		Query:    `SELECT INET_NTOA("spaghetti")`,
		Expected: []sql.Row{{"0.0.0.0"}},
	},

	// INET6 Function Tests
	{
		Query:    `SELECT HEX(INET6_ATON("10.0.5.9"))`,
		Expected: []sql.Row{{"0A000509"}},
	},
	{
		Query:    `SELECT HEX(INET6_ATON("::10.0.5.9"))`,
		Expected: []sql.Row{{"0000000000000000000000000A000509"}},
	},
	{
		Query:    `SELECT HEX(INET6_ATON("1.2.3.4"))`,
		Expected: []sql.Row{{"01020304"}},
	},
	{
		Query:    `SELECT HEX(INET6_ATON("fdfe::5455:caff:fefa:9098"))`,
		Expected: []sql.Row{{"FDFE0000000000005455CAFFFEFA9098"}},
	},
	{
		Query:    `SELECT HEX(INET6_ATON("1111:2222:3333:4444:5555:6666:7777:8888"))`,
		Expected: []sql.Row{{"11112222333344445555666677778888"}},
	},
	{
		Query:    `SELECT INET6_ATON("notanipaddress")`,
		Expected: []sql.Row{{nil}},
	},
	{
		Query:                 `SELECT INET6_ATON(123)`,
		Expected:              []sql.Row{{nil}},
		ExpectedWarningsCount: 1,
		ExpectedWarning:       1411,
	},
	{
		Query:    `SELECT INET6_NTOA(UNHEX("1234ffff5678ffff1234ffff5678ffff"))`,
		Expected: []sql.Row{{"1234:ffff:5678:ffff:1234:ffff:5678:ffff"}},
	},
	{
		Query:    `SELECT INET6_NTOA(UNHEX("ffffffff"))`,
		Expected: []sql.Row{{"255.255.255.255"}},
	},
	{
		Query:    `SELECT INET6_NTOA(UNHEX("000000000000000000000000ffffffff"))`,
		Expected: []sql.Row{{"::255.255.255.255"}},
	},
	{
		Query:    `SELECT INET6_NTOA(UNHEX("00000000000000000000ffffffffffff"))`,
		Expected: []sql.Row{{"::ffff:255.255.255.255"}},
	},
	{
		Query:    `SELECT INET6_NTOA(UNHEX("0000000000000000000000000000ffff"))`,
		Expected: []sql.Row{{"::ffff"}},
	},
	{
		Query:    `SELECT INET6_NTOA(UNHEX("00000000000000000000000000000000"))`,
		Expected: []sql.Row{{"::"}},
	},
	{
		Query:    `SELECT INET6_NTOA("notanipaddress")`,
		Expected: []sql.Row{{nil}},
	},
	{
		Query:                 `SELECT INET6_NTOA(123)`,
		Expected:              []sql.Row{{nil}},
		ExpectedWarningsCount: 1,
		ExpectedWarning:       1411,
	},

	// IS_IPV4/IS_IPV6 Function Tests
	{
		Query:    `SELECT IS_IPV4("10.0.1.10")`,
		Expected: []sql.Row{{true}},
	},
	{
		Query:    `SELECT IS_IPV4("::10.0.1.10")`,
		Expected: []sql.Row{{false}},
	},
	{
		Query:    `SELECT IS_IPV4("notanipaddress")`,
		Expected: []sql.Row{{false}},
	},
	{
		Query:    `SELECT IS_IPV6("10.0.1.10")`,
		Expected: []sql.Row{{false}},
	},
	{
		Query:    `SELECT IS_IPV6("::10.0.1.10")`,
		Expected: []sql.Row{{true}},
	},
	{
		Query:    `SELECT IS_IPV6("notanipaddress")`,
		Expected: []sql.Row{{false}},
	},
	{
		Query:    `SELECT IS_IPV4_COMPAT(INET6_ATON("10.0.1.10"))`,
		Expected: []sql.Row{{false}},
	},
	{
		Query:    `SELECT IS_IPV4_COMPAT(INET6_ATON("::10.0.1.10"))`,
		Expected: []sql.Row{{true}},
	},
	{
		Query:    `SELECT IS_IPV4_COMPAT(INET6_ATON("::ffff:10.0.1.10"))`,
		Expected: []sql.Row{{false}},
	},
	{
		Query:    `SELECT IS_IPV4_COMPAT(INET6_ATON("notanipaddress"))`,
		Expected: []sql.Row{{nil}},
	},
	{
		Query:    `SELECT IS_IPV4_MAPPED(INET6_ATON("10.0.1.10"))`,
		Expected: []sql.Row{{false}},
	},
	{
		Query:    `SELECT IS_IPV4_MAPPED(INET6_ATON("::10.0.1.10"))`,
		Expected: []sql.Row{{false}},
	},
	{
		Query:    `SELECT IS_IPV4_MAPPED(INET6_ATON("::ffff:10.0.1.10"))`,
		Expected: []sql.Row{{true}},
	},
	{
		Query:    `SELECT IS_IPV4_COMPAT(INET6_ATON("notanipaddress"))`,
		Expected: []sql.Row{{nil}},
	},

	{
		Query:    "SELECT YEAR('2007-12-11');",
		Expected: []sql.Row{{int32(2007)}},
	},
	{
		Query:    "SELECT MONTH('2007-12-11');",
		Expected: []sql.Row{{int32(12)}},
	},
	{
		Query:    "SELECT DAY('2007-12-11');",
		Expected: []sql.Row{{int32(11)}},
	},
	{
		Query:    "SELECT HOUR('2007-12-11 20:21:22');",
		Expected: []sql.Row{{int32(20)}},
	},
	{
		// https://github.com/dolthub/dolt/issues/11512
		Query:    "SELECT HOUR('13:04:05');",
		Expected: []sql.Row{{int32(13)}},
	},
	{
		// https://github.com/dolthub/dolt/issues/11543
		Query:    "SELECT LENGTH(CURRENT_TIME(6));",
		Expected: []sql.Row{{int32(15)}},
	},
	{
		Query:    "SELECT MINUTE('2007-12-11 20:21:22');",
		Expected: []sql.Row{{int32(21)}},
	},
	{
		Query:    "SELECT HOUR('-10:11:12.5'), MINUTE('-10:11:12.5'), SECOND('-10:11:12.5'), MICROSECOND('-10:11:12.5');",
		Expected: []sql.Row{{int32(10), int32(11), int32(12), uint64(500000)}},
	},
	{
		Query:    "SELECT HOUR(TIMEDIFF('10:11:12', '12:13:15')), MINUTE(TIMEDIFF('10:11:12', '12:13:15')), SECOND(TIMEDIFF('10:11:12', '12:13:15'));",
		Expected: []sql.Row{{int32(2), int32(2), int32(3)}},
	},
	{
		Query:    "SELECT HOUR('20240229123456'), MINUTE('20240229123456'), SECOND('20240229123456'), TIME_TO_SEC('20240229123456');",
		Expected: []sql.Row{{int32(12), int32(34), int32(56), int64(45296)}},
	},
	{
		Query:    "SELECT MINUTE('2024-02-29'), SECOND(' 10:11:12 '), MINUTE('2024-02-29 12:34:56 abc'), TIME_TO_SEC('2024-02-29 12:34:56');",
		Expected: []sql.Row{{int32(20), int32(12), int32(34), int64(45296)}},
	},
	{
		Query:    "SELECT HOUR(' '), MINUTE(' '), SECOND(' '), MICROSECOND(' '), TIME_TO_SEC(' ');",
		Expected: []sql.Row{{nil, nil, nil, nil, nil}},
	},
	{
		Query:    "SELECT HOUR('abc'), MINUTE('abc'), SECOND('abc'), MICROSECOND('abc'), TIME_TO_SEC('abc');",
		Expected: []sql.Row{{nil, nil, nil, nil, nil}},
	},
	{
		Query:    "SELECT HOUR('1000:00:00'), MINUTE('1000:00:00'), SECOND('1000:00:00'), TIME_TO_SEC('1000:00:00'), TIME_FORMAT('1000:00:00', '%T');",
		Expected: []sql.Row{{int32(838), int32(59), int32(59), int64(3020399), "838:59:59"}},
	},
	{
		Query:    "SELECT SECOND('2007-12-11 20:21:22');",
		Expected: []sql.Row{{int32(22)}},
	},
	{
		Query:    "SELECT DAYOFYEAR('2007-12-11 20:21:22');",
		Expected: []sql.Row{{int32(345)}},
	},
	{
		Query:    "SELECT SECOND('2007-12-11T20:21:22Z');",
		Expected: []sql.Row{{int32(22)}},
	},
	{
		Query:    "SELECT DAYOFYEAR('2007-12-11');",
		Expected: []sql.Row{{int32(345)}},
	},
	{
		Query:    "SELECT DAYOFYEAR('20071211');",
		Expected: []sql.Row{{int32(345)}},
	},
	{
		Query:    "SELECT YEARWEEK('0000-01-01');",
		Expected: []sql.Row{{int32(1)}},
	},
	{
		Query:    "SELECT YEARWEEK('9999-12-31');",
		Expected: []sql.Row{{int32(999952)}},
	},
	{
		Query:    "SELECT YEARWEEK('2008-02-20', 1);",
		Expected: []sql.Row{{int32(200808)}},
	},
	{
		Query:    "SELECT YEARWEEK('1987-01-01');",
		Expected: []sql.Row{{int32(198652)}},
	},
	{
		Query: "SELECT " +
			"YEARWEEK('1987-01-01', 20), " +
			"YEARWEEK('1987-01-01', 1), " +
			"YEARWEEK('1987-01-01', 2), " +
			"YEARWEEK('1987-01-01', 3), " +
			"YEARWEEK('1987-01-01', 4), " +
			"YEARWEEK('1987-01-01', 5), " +
			"YEARWEEK('1987-01-01', 6), " +
			"YEARWEEK('1987-01-01', 7)",
		Expected: []sql.Row{
			{
				int32(198653),
				int32(198701),
				int32(198652),
				int32(198701),
				int32(198653),
				int32(198652),
				int32(198653),
				int32(198652),
			},
		},
	},

	// Additional String Function Tests
	{
		Query:    `SELECT CHAR_LENGTH('áé'), LENGTH('àè')`,
		Expected: []sql.Row{{int32(2), int32(4)}},
	},
	{
		Query:    `SELECT SUBSTR(SUBSTRING('0123456789ABCDEF', 1, 10), -4)`,
		Expected: []sql.Row{{"6789"}},
	},

	// Math Function Tests
	{
		Query: `SELECT FLOOR(15728640/1024/1030)`,
		Expected: []sql.Row{
			{14},
		},
	},
	{
		Query: `SELECT ROUND(15728640/1024/1030)`,
		Expected: []sql.Row{
			{"15"},
		},
	},
	{
		Query: `SELECT ROUND(15.00, 1)`,
		Expected: []sql.Row{
			{"15.0"},
		},
	},
	{
		Query: `SELECT ROUND(0.5e0), ROUND(2.5e0), ROUND(-0.25e0, 1), ROUND(2.25e0, 1)`,
		Expected: []sql.Row{
			{0.0, 2.0, -0.2, 2.2},
		},
	},
	{
		Query: `SELECT ROUND(0.5), ROUND(2.5), ROUND(-0.25, 1), ROUND(2.25, 1), ROUND(25, -1)`,
		Expected: []sql.Row{
			{"1", "3", "-0.3", "2.3", int8(30)},
		},
	},
	{
		Query: `SELECT ROUND(1e33, -33)`,
		Expected: []sql.Row{
			{1e33},
		},
	},
	{
		Query: `SELECT round(15, 1)`,
		Expected: []sql.Row{
			{int8(15)},
		},
	},
	{
		Query: `SELECT round(date('2001-02-03'))`,
		Expected: []sql.Row{
			{20010203.0},
		},
	},
	{
		Query:    "SELECT POW(2,3) FROM dual",
		Expected: []sql.Row{{float64(8)}},
	},

	// JSON Function Tests
	{
		Query: `SELECT JSON_MERGE_PRESERVE('{ "a": 1, "b": 2 }','{ "a": 3, "c": 4 }','{ "a": 5, "d": 6 }')`,
		Expected: []sql.Row{
			{types.MustJSON(`{"a": [1, 3, 5], "b": 2, "c": 4, "d": 6}`)},
		},
	},
	{
		Query: `SELECT JSON_MERGE_PRESERVE(val1, val2)
	              FROM (values
						 row('{ "a": 1, "b": 2 }','null'),
	                   row('{ "a": 1, "b": 2 }','"row one"'),
	                   row('{ "a": 3, "c": 4 }','4'),
	                   row('{ "a": 5, "d": 6 }','[true, true]'),
	                   row('{ "a": 5, "d": 6 }','{ "a": 3, "e": 2 }'))
	              test (val1, val2)`,
		Expected: []sql.Row{
			{types.MustJSON(`[{ "a": 1, "b": 2 }, null]`)},
			{types.MustJSON(`[{ "a": 1, "b": 2 }, "row one"]`)},
			{types.MustJSON(`[{ "a": 3, "c": 4 }, 4]`)},
			{types.MustJSON(`[{ "a": 5, "d": 6 }, true, true]`)},
			{types.MustJSON(`{ "a": [5, 3], "d": 6, "e": 2}`)},
		},
	},
	{
		Query: `SELECT JSON_ARRAY()`,
		Expected: []sql.Row{
			{types.MustJSON(`[]`)},
		},
	},
	{
		Query: `SELECT JSON_ARRAY('{"b": 2, "a": [1, 8], "c": null}', null, 4, '[true, false]', "do")`,
		Expected: []sql.Row{
			{types.MustJSON(`["{\"b\": 2, \"a\": [1, 8], \"c\": null}", null, 4, "[true, false]", "do"]`)},
		},
	},
	{
		Query: `SELECT JSON_ARRAY(1, 'say, "hi"', JSON_OBJECT("abc", 22))`,
		Expected: []sql.Row{
			{types.MustJSON(`[1, "say, \"hi\"", {"abc": 22}]`)},
		},
	},
	{
		Query: `SELECT JSON_ARRAY(JSON_OBJECT("a", JSON_ARRAY(1,2)), JSON_OBJECT("b", 22))`,
		Expected: []sql.Row{
			{types.MustJSON(`[{"a": [1, 2]}, {"b": 22}]`)},
		},
	},
	{
		Query: `SELECT JSON_ARRAY(pk, c1, c2, c3) FROM jsontable`,
		Expected: []sql.Row{
			{types.MustJSON(`[1, "row one", [1, 2], {"a": 2}]`)},
			{types.MustJSON(`[2, "row two", [3, 4], {"b": 2}]`)},
			{types.MustJSON(`[3, "row three", [5, 6], {"c": 2}]`)},
			{types.MustJSON(`[4, "row four", [7, 8], {"d": 2}]`)},
		},
	},
	{
		Query: `SELECT JSON_ARRAY(JSON_OBJECT("id", pk, "name", c1), c2, c3) FROM jsontable`,
		Expected: []sql.Row{
			{types.MustJSON(`[{"id": 1,"name": "row one"}, [1, 2], {"a": 2}]`)},
			{types.MustJSON(`[{"id": 2,"name": "row two"}, [3, 4], {"b": 2}]`)},
			{types.MustJSON(`[{"id": 3,"name": "row three"}, [5, 6], {"c": 2}]`)},
			{types.MustJSON(`[{"id": 4,"name": "row four"}, [7, 8], {"d": 2}]`)},
		},
	},
	{
		Query: `SELECT JSON_KEYS(c3) FROM jsontable`,
		Expected: []sql.Row{
			{types.MustJSON(`["a"]`)},
			{types.MustJSON(`["b"]`)},
			{types.MustJSON(`["c"]`)},
			{types.MustJSON(`["d"]`)},
		},
	},
	{
		Query: `SELECT JSON_OVERLAPS(c3, '{"a": 2, "d": 2}') FROM jsontable`,
		Expected: []sql.Row{
			{true},
			{false},
			{false},
			{true},
		},
	},
	{
		Query: `SELECT JSON_MERGE(c3, '{"a": 1}') FROM jsontable`,
		Expected: []sql.Row{
			{types.MustJSON(`{"a": [2, 1]}`)},
			{types.MustJSON(`{"a": 1, "b": 2}`)},
			{types.MustJSON(`{"a": 1, "c": 2}`)},
			{types.MustJSON(`{"a": 1, "d": 2}`)},
		},
	},
	{
		Query: `SELECT JSON_MERGE_PRESERVE(c3, '{"a": 1}') FROM jsontable`,
		Expected: []sql.Row{
			{types.MustJSON(`{"a": [2, 1]}`)},
			{types.MustJSON(`{"a": 1, "b": 2}`)},
			{types.MustJSON(`{"a": 1, "c": 2}`)},
			{types.MustJSON(`{"a": 1, "d": 2}`)},
		},
	},
	{
		Query: `SELECT JSON_MERGE_PATCH(c3, '{"a": 1}') FROM jsontable`,
		Expected: []sql.Row{
			{types.MustJSON(`{"a": 1}`)},
			{types.MustJSON(`{"a": 1, "b": 2}`)},
			{types.MustJSON(`{"a": 1, "c": 2}`)},
			{types.MustJSON(`{"a": 1, "d": 2}`)},
		},
	},
	{
		Query: `SELECT CONCAT(JSON_OBJECT('aa', JSON_OBJECT('bb', 123, 'y', 456), 'z', JSON_OBJECT('cc', 321, 'x', 654)), "")`,
		Expected: []sql.Row{
			{`{"z": {"x": 654, "cc": 321}, "aa": {"y": 456, "bb": 123}}`},
		},
	},
	{
		Query: `SELECT CONCAT(JSON_ARRAY(JSON_OBJECT('aa', 123, 'z', 456), JSON_OBJECT('BB', 321, 'Y', 654)), "")`,
		Expected: []sql.Row{
			{`[{"z": 456, "aa": 123}, {"Y": 654, "BB": 321}]`},
		},
	},

	// Conversion Function Tests
	{
		Query: "SELECT CAST(-3 AS UNSIGNED) FROM mytable",
		Expected: []sql.Row{
			{uint64(18446744073709551613)},
			{uint64(18446744073709551613)},
			{uint64(18446744073709551613)},
		},
	},
	{
		Query:    "SELECT CAST(-3 AS DOUBLE) FROM dual",
		Expected: []sql.Row{{-3.0}},
	},
	{
		Query:    `SELECT CONVERT("-3.9876", FLOAT) FROM dual`,
		Expected: []sql.Row{{float32(-3.9876)}},
	},
	{
		Query:    "SELECT CAST(10.56789 as CHAR(3));",
		Expected: []sql.Row{{"10."}},
	},
	{
		Query:    "SELECT CAST(10.56789 as CHAR(30));",
		Expected: []sql.Row{{"10.56789"}},
	},
	{
		// https://github.com/dolthub/dolt/issues/12624
		Query:    "SELECT CAST('abc' AS CHAR(2)), CONVERT('abc', CHAR(2)), CAST('abc' AS NCHAR(2));",
		Expected: []sql.Row{{"ab", "ab", "ab"}},
	},
	{
		Query:    "SELECT CAST('abc' AS CHAR(1)), CAST('abc' AS CHAR(0)), LENGTH(CAST('abc' AS CHAR(2)));",
		Expected: []sql.Row{{"a", "", 2}},
	},
	{
		Query:                           "SELECT CAST('abc' AS CHAR(2));",
		Expected:                        []sql.Row{{"ab"}},
		ExpectedWarning:                 mysql.ERTruncatedWrongValue,
		ExpectedWarningsCount:           1,
		ExpectedWarningMessageSubstring: "Truncated incorrect CHAR(2) value: 'abc'",
	},
	{
		Query:    "SELECT CAST('2020-02-29' AS CHAR(4)), CAST(DATE '2020-02-29' AS CHAR(4));",
		Expected: []sql.Row{{"2020", "2020"}},
	},
	{
		Query:    "SELECT CAST('ñbc' AS CHAR(2)), LENGTH(CAST('ñbc' AS CHAR(2)));",
		Expected: []sql.Row{{"ñb", 3}},
	},
	{
		Query:    "SELECT CAST('ab' AS CHAR(5)), CAST(NULL AS CHAR(2)), CAST(12345 AS CHAR(0));",
		Expected: []sql.Row{{"ab", nil, ""}},
	},
	{
		Query:    "SELECT CAST('abc' AS CHAR(2)) = 'ab', CONCAT(CAST('abc' AS CHAR(2)), 'x');",
		Expected: []sql.Row{{true, "abx"}},
	},
	{
		Query:    "SELECT CAST('abcdef' as BINARY(10));",
		Expected: []sql.Row{{[]byte("abcdef\x00\x00\x00\x00")}},
	},
	{
		Query:    "SELECT CAST('abc' AS BINARY(2)), CAST('abc' AS BINARY(0)), HEX(CAST('ñbc' AS BINARY(2)));",
		Expected: []sql.Row{{[]byte("ab"), []byte{}, "C3B1"}},
	},
	{
		Query:                           "SELECT CAST('abc' AS BINARY(2));",
		Expected:                        []sql.Row{{[]byte("ab")}},
		ExpectedWarning:                 mysql.ERTruncatedWrongValue,
		ExpectedWarningsCount:           1,
		ExpectedWarningMessageSubstring: "Truncated incorrect BINARY(2) value: 'abc'",
	},
	{
		Query:    `SELECT CONVERT(10.12345, DECIMAL(4,2))`,
		Expected: []sql.Row{{"10.12"}},
	},
	{
		Query:    `SELECT CONVERT(1234567893.1234567893, DECIMAL(20,10))`,
		Expected: []sql.Row{{"1234567893.1234567893"}},
	},
	{
		Query:    `SELECT CONVERT(10, DECIMAL(4,2))`,
		Expected: []sql.Row{{"10.00"}},
	},
	{
		Query:    "select cast(20200101 as date);",
		Expected: []sql.Row{{time.Date(2020, time.January, 1, 0, 0, 0, 0, time.UTC)}},
	},
	{
		Query:    "select cast(20200101123456 as datetime)",
		Expected: []sql.Row{{time.Date(2020, time.January, 1, 12, 34, 56, 0, time.UTC)}},
	},
	{
		// A two digit year below 70 lands in the 2000s, the rest in the 1900s
		Query:    "select cast(200101 as date), cast(690101 as date), cast(700101 as date)",
		Expected: []sql.Row{{time.Date(2020, time.January, 1, 0, 0, 0, 0, time.UTC), time.Date(2069, time.January, 1, 0, 0, 0, 0, time.UTC), time.Date(1970, time.January, 1, 0, 0, 0, 0, time.UTC)}},
	},
	{
		// The fractional part of a number becomes fractional seconds
		Query:    "select cast(20200101123456.123456 as datetime(6))",
		Expected: []sql.Row{{time.Date(2020, time.January, 1, 12, 34, 56, 123456000, time.UTC)}},
	},
	{
		Query:    "select cast(20010203123456.99999911111111111111 as datetime(6))",
		Expected: []sql.Row{{time.Date(2001, time.February, 3, 12, 34, 56, 999999000, time.UTC)}},
	},
	{
		Query:    "select cast(cast(20200101123456.123456 as decimal(20,1)) as datetime(6))",
		Expected: []sql.Row{{time.Date(2020, time.January, 1, 12, 34, 56, 100000000, time.UTC)}},
	},
	{
		Query:                 "select cast(1 as date)",
		ExpectedWarning:       mysql.ERTruncatedWrongValue,
		ExpectedWarningsCount: 1,
		Expected:              []sql.Row{{nil}},
	},
	{
		Query:                 "select cast(20200231 as date)",
		ExpectedWarning:       mysql.ERTruncatedWrongValue,
		ExpectedWarningsCount: 1,
		Expected:              []sql.Row{{nil}},
	},
	{
		Query: "select cast(cast('2001-02-03 12:34:56.123456' as date) as signed);",
		Expected: []sql.Row{
			{20010203},
		},
	},
	{
		Query: "select cast(cast('2001-02-03 12:34:56.123456' as date) as unsigned);",
		Expected: []sql.Row{
			{uint64(20010203)},
		},
	},
	{
		Query: "select cast(cast('2001-02-03 12:34:56.123456' as date) as float);",
		Expected: []sql.Row{
			{float32(20010203)},
		},
	},
	{
		Query: "select cast(cast('2001-02-03 12:34:56.123456' as date) as double);",
		Expected: []sql.Row{
			{float64(20010203)},
		},
	},
	{
		Query: "select cast(cast('2001-02-03 12:34:56.123456' as date) as decimal(65,30));",
		Expected: []sql.Row{
			{"20010203.000000000000000000000000000000"},
		},
	},

	{
		Query: "select cast(cast('2001-02-03 12:34:56.123456' as datetime(6)) as signed);",
		Expected: []sql.Row{
			{20010203123456},
		},
	},
	{
		Query: "select cast(cast('2001-02-03 12:34:56.999999' as datetime(6)) as signed);",
		Expected: []sql.Row{
			{20010203123457},
		},
	},
	{
		Query: "select cast(cast('2001-02-03 12:34:56.123456' as datetime(6)) as unsigned);",
		Expected: []sql.Row{
			{uint64(20010203123456)},
		},
	},
	{
		Query: "select cast(cast('2001-02-03 12:34:56.999999' as datetime(6)) as unsigned);",
		Expected: []sql.Row{
			{uint64(20010203123457)},
		},
	},
	{
		// TODO: MySQL loses more precision when casting to float32 type
		// Tracking issue: https://github.com/dolthub/dolt/issues/11801
		Skip:  true,
		Query: "select cast(cast('2001-02-03 12:34:56.123456' as datetime(6)) as float);",
		Expected: []sql.Row{
			{float32(20010200000000)},
		},
	},
	{
		Query: "select cast(cast('2001-02-03 12:34:56.123456' as datetime(6)) as double);",
		Expected: []sql.Row{
			{float64(20010203123456.125)},
		},
	},
	{
		Query: "select cast(cast('2001-02-03 12:34:56.123456' as datetime(6)) as decimal(65,30));",
		Expected: []sql.Row{
			{"20010203123456.123456000000000000000000000000"},
		},
	},

	{
		// A string with no delimiters takes a 4 digit year at 4, 8, or 14 or more digits, and 2 otherwise
		Query:    "select cast('20200101123456' as datetime), cast('200101123456' as datetime)",
		Expected: []sql.Row{{time.Date(2020, time.January, 1, 12, 34, 56, 0, time.UTC), time.Date(2020, time.January, 1, 12, 34, 56, 0, time.UTC)}},
	},
	{
		// https://github.com/dolthub/dolt/issues/10278
		Query: "select cast('00200101' as date), cast('200101' as date)",
		Expected: []sql.Row{
			{
				time.Date(20, time.January, 1, 0, 0, 0, 0, time.UTC),
				time.Date(2020, time.January, 1, 0, 0, 0, 0, time.UTC),
			},
		},
	},
	{
		Query: "select cast('002001010203' as date);",
		Expected: []sql.Row{
			{nil},
		},
		ExpectedWarningsCount: 1,
		ExpectedWarning:       mysql.ERTruncatedWrongValue,
	},
	{
		Query: "select cast('00200101.0203' as date);",
		Expected: []sql.Row{
			{time.Date(20, 01, 01, 0, 0, 0, 0, time.UTC)},
		},
	},
	{
		Query: "select cast('00200101-0203' as date);",
		Expected: []sql.Row{
			{nil},
		},
		ExpectedWarningsCount: 1,
		ExpectedWarning:       mysql.ERTruncatedWrongValue,
	},
	{
		Query: "select cast('00200101-02-03' as date);",
		Expected: []sql.Row{
			{nil},
		},
		ExpectedWarningsCount: 1,
		ExpectedWarning:       mysql.ERTruncatedWrongValue,
	},
	{
		Query: "select cast('00200101-02.03' as date);",
		Expected: []sql.Row{
			{nil},
		},
		ExpectedWarningsCount: 1,
		ExpectedWarning:       mysql.ERTruncatedWrongValue,
	},
	{
		Query: "select cast('00200101.02.03' as date);",
		Expected: []sql.Row{
			{time.Date(20, 01, 01, 0, 0, 0, 0, time.UTC)},
		},
	},
	{
		Query: "select cast('00200101.02-03' as date);",
		Expected: []sql.Row{
			{time.Date(20, 01, 01, 0, 0, 0, 0, time.UTC)},
		},
	},
	{
		Query: "select cast('20101' as datetime(6));",
		Expected: []sql.Row{
			{time.Date(2020, time.October, 1, 0, 0, 0, 0, time.UTC)},
		},
	},
	{
		Query: "select cast('201012' as datetime(6));",
		Expected: []sql.Row{
			{time.Date(2020, time.October, 12, 0, 0, 0, 0, time.UTC)},
		},
	},
	{
		Query: "select cast('2010121' as datetime(6));",
		Expected: []sql.Row{
			{time.Date(2020, time.October, 12, 1, 0, 0, 0, time.UTC)},
		},
	},
	{
		Query: "select cast('20101210' as datetime(6));",
		Expected: []sql.Row{
			{time.Date(2010, time.December, 10, 0, 0, 0, 0, time.UTC)},
		},
	},
	{
		Query: "select cast('201012101' as datetime(6));",
		Expected: []sql.Row{
			{time.Date(2020, time.October, 12, 10, 1, 0, 0, time.UTC)},
		},
	},
	{
		Query: "select cast('20101210101' as datetime(6));",
		Expected: []sql.Row{
			{time.Date(2020, time.October, 12, 10, 10, 1, 0, time.UTC)},
		},
	},
	{
		Query: "select cast('201012101010' as datetime(6));",
		Expected: []sql.Row{
			{time.Date(2020, time.October, 12, 10, 10, 10, 0, time.UTC)},
		},
	},
	{
		Query: "select cast('2010121010101' as datetime(6));",
		Expected: []sql.Row{
			{time.Date(2020, time.October, 12, 10, 10, 10, 0, time.UTC)},
		},
		ExpectedWarningsCount: 1,
		ExpectedWarning:       mysql.ERTruncatedWrongValue,
	},
	{
		Query: "select cast('20101210101010' as datetime(6));",
		Expected: []sql.Row{
			{time.Date(2010, time.December, 10, 10, 10, 10, 0, time.UTC)},
		},
	},
	{
		Query: "select cast('20101210101010123456' as datetime(6));",
		Expected: []sql.Row{
			{time.Date(2010, time.December, 10, 10, 10, 10, 0, time.UTC)},
		},
		ExpectedWarningsCount: 1,
		ExpectedWarning:       mysql.ERTruncatedWrongValue,
	},
	{
		Query: "select cast('20101.123456' as datetime(6));",
		Expected: []sql.Row{
			{time.Date(2020, time.October, 1, 12, 34, 56, 0, time.UTC)},
		},
	},
	{
		Query: "select cast('201012.123456' as datetime(6));",
		Expected: []sql.Row{
			{time.Date(2020, time.October, 12, 12, 34, 56, 0, time.UTC)},
		},
	},
	{
		Query: "select cast('2010121.123456' as datetime(6));",
		Expected: []sql.Row{
			{time.Date(2020, time.October, 12, 1, 12, 34, 0, time.UTC)},
		},
		// TODO: https://github.com/dolthub/dolt/issues/12095
		SkipWarnings:          true,
		ExpectedWarningsCount: 2,
		ExpectedWarning:       mysql.ERTruncatedWrongValue,
	},
	{
		Query: "select cast('20101210.123456' as datetime(6));",
		Expected: []sql.Row{
			{time.Date(2010, time.December, 10, 12, 34, 56, 0, time.UTC)},
		},
	},
	{
		Query: "select cast('201012101.123456' as datetime(6));",
		Expected: []sql.Row{
			{time.Date(2020, time.October, 12, 10, 1, 12, 0, time.UTC)},
		},
		// TODO: https://github.com/dolthub/dolt/issues/12095
		SkipWarnings:          true,
		ExpectedWarningsCount: 2,
		ExpectedWarning:       mysql.ERTruncatedWrongValue,
	},
	{
		Query: "select cast('20101210101.123456' as datetime(6));",
		Expected: []sql.Row{
			{time.Date(2020, time.October, 12, 10, 10, 1, 123456000, time.UTC)},
		},
	},
	{
		Query: "select cast('201012101010.123456' as datetime(6));",
		Expected: []sql.Row{
			{time.Date(2020, time.October, 12, 10, 10, 10, 123456000, time.UTC)},
		},
	},
	{
		Query: "select cast('2010121010101.123456' as datetime(6));",
		Expected: []sql.Row{
			{time.Date(2020, time.October, 12, 10, 10, 10, 0, time.UTC)},
		},
		ExpectedWarningsCount: 1,
		ExpectedWarning:       mysql.ERTruncatedWrongValue,
	},
	{
		Query: "select cast('20101210101010.123456' as datetime(6));",
		Expected: []sql.Row{
			{time.Date(2010, time.December, 10, 10, 10, 10, 123456000, time.UTC)},
		},
	},
	{
		Query: "select cast('201012101010101.123456' as datetime(6));",
		Expected: []sql.Row{
			{time.Date(2010, time.December, 10, 10, 10, 10, 0, time.UTC)},
		},
		ExpectedWarningsCount: 1,
		ExpectedWarning:       mysql.ERTruncatedWrongValue,
	},
	{
		Query: "select cast('20101210101010.123456' as datetime(6));",
		Expected: []sql.Row{
			{time.Date(2010, time.December, 10, 10, 10, 10, 123456000, time.UTC)},
		},
	},
	{
		Query: "select cast('201012101010101.123456' as datetime(6));",
		Expected: []sql.Row{
			{time.Date(2010, time.December, 10, 10, 10, 10, 0, time.UTC)},
		},
		ExpectedWarningsCount: 1,
		ExpectedWarning:       mysql.ERTruncatedWrongValue,
	},
	{
		Query: "select cast('20101210101010abc.123456' as datetime(6));",
		Expected: []sql.Row{
			{nil},
		},
		ExpectedWarningsCount: 1,
		ExpectedWarning:       mysql.ERTruncatedWrongValue,
	},
	{
		Query: "select cast('20101210101010.abc.123456' as datetime(6));",
		Expected: []sql.Row{
			{time.Date(2010, time.December, 10, 10, 10, 10, 0, time.UTC)},
		},
		ExpectedWarningsCount: 1,
		ExpectedWarning:       mysql.ERTruncatedWrongValue,
	},
	{
		Query: "select cast('20101210101010.123456900' as datetime(6));",
		Expected: []sql.Row{
			{time.Date(2010, time.December, 10, 10, 10, 10, 123457000, time.UTC)},
		},
	},
	{
		Query: "select cast('20101210.101010.123456' as datetime(6));",
		Expected: []sql.Row{
			{time.Date(2010, time.December, 10, 10, 10, 10, 123456000, time.UTC)},
		},
	},
	{
		Query: "select cast('2010.12.10.10.10.10.123456' as datetime(6));",
		Expected: []sql.Row{
			{time.Date(2010, time.December, 10, 10, 10, 10, 123456000, time.UTC)},
		},
	},
	{
		Query: "select cast('2010.1210101010.123456' as datetime(6));",
		Expected: []sql.Row{
			{time.Date(2010, time.December, 10, 10, 10, 10, 123456000, time.UTC)},
		},
	},
	{
		Query: "select cast('2010.1210.101010.123456' as datetime(6));",
		Expected: []sql.Row{
			{time.Date(2010, time.December, 10, 10, 10, 10, 123456000, time.UTC)},
		},
	},
	{
		Query: "select cast('2010.1.2.1.2.3.123456' as datetime(6));",
		Expected: []sql.Row{
			{time.Date(2010, time.January, 2, 1, 2, 3, 123456000, time.UTC)},
		},
	},
	{
		Query: "select cast('2001.0203.12' as datetime(6));",
		Expected: []sql.Row{
			{time.Date(2001, time.February, 3, 12, 0, 0, 0, time.UTC)},
		},
	},
	{
		Query: "select cast('2001.0203.12 ' as datetime(6));",
		Expected: []sql.Row{
			{nil},
		},
		ExpectedWarningsCount: 1,
		ExpectedWarning:       mysql.ERTruncatedWrongValue,
	},
	{
		Query: "select cast('2001.0203.12: ' as datetime(6));",
		Expected: []sql.Row{
			{nil},
		},
		ExpectedWarningsCount: 1,
		ExpectedWarning:       mysql.ERTruncatedWrongValue,
	},
	{
		Query: "select cast('2001.02031234' as datetime(6));",
		Expected: []sql.Row{
			{time.Date(2001, time.February, 3, 12, 34, 0, 0, time.UTC)},
		},
		ExpectedWarningsCount: 1,
		ExpectedWarning:       4096,
	},
	{
		Query: "select cast('2001.02031234 ' as datetime(6));",
		Expected: []sql.Row{
			{nil},
		},
		ExpectedWarningsCount: 1,
		ExpectedWarning:       mysql.ERTruncatedWrongValue,
	},
	{
		Query: "select cast('2001.02031234: ' as datetime(6));",
		Expected: []sql.Row{
			{nil},
		},
		ExpectedWarningsCount: 1,
		ExpectedWarning:       mysql.ERTruncatedWrongValue,
	},
	{
		Query: "select cast('2001.0203123456' as datetime(6));",
		Expected: []sql.Row{
			{time.Date(2001, time.February, 3, 12, 34, 56, 0, time.UTC)},
		},
		ExpectedWarningsCount: 1,
		ExpectedWarning:       4096,
	},
	{
		Query: "select cast('2001.0203123456 ' as datetime(6));",
		Expected: []sql.Row{
			{time.Date(2001, time.February, 3, 12, 34, 56, 0, time.UTC)},
		},
		ExpectedWarningsCount: 1,
		ExpectedWarning:       4096,
	},
	{
		Query: "select cast('2001.0203123456. ' as datetime(6));",
		Expected: []sql.Row{
			{time.Date(2001, time.February, 3, 12, 34, 56, 0, time.UTC)},
		},
		ExpectedWarningsCount: 1,
		ExpectedWarning:       4096,
	},
	{
		Query: "select cast('2001.0203 123456' as datetime(6));",
		Expected: []sql.Row{
			{time.Date(2001, time.February, 3, 12, 34, 56, 0, time.UTC)},
		},
		ExpectedWarningsCount: 1,
		ExpectedWarning:       4096,
	},
	{
		Query: "select cast('2001.02 03 123456' as datetime(6));",
		Expected: []sql.Row{
			{nil},
		},
		ExpectedWarningsCount: 1,
		ExpectedWarning:       mysql.ERTruncatedWrongValue,
	},

	{
		Query: "select cast('2001-02-03 ' as datetime(6));",
		Expected: []sql.Row{
			{time.Date(2001, time.February, 3, 0, 0, 0, 0, time.UTC)},
		},
		ExpectedWarningsCount: 1,
		ExpectedWarning:       4096,
	},
	{
		Query: "select cast('2001-02-03 12' as datetime(6));",
		Expected: []sql.Row{
			{time.Date(2001, time.February, 3, 12, 0, 0, 0, time.UTC)},
		},
	},
	{
		Query: "select cast('2001-02-03 12:' as datetime(6));",
		Expected: []sql.Row{
			{time.Date(2001, time.February, 3, 12, 0, 0, 0, time.UTC)},
		},
	},
	{
		Query: "select cast('2001-02-03 12 ' as datetime(6));",
		Expected: []sql.Row{
			{nil},
		},
		ExpectedWarningsCount: 1,
		ExpectedWarning:       mysql.ERTruncatedWrongValue,
	},
	{
		Query: "select cast('2001-02-03 12: ' as datetime(6));",
		Expected: []sql.Row{
			{nil},
		},
		ExpectedWarningsCount: 1,
		ExpectedWarning:       mysql.ERTruncatedWrongValue,
	},
	{
		Query: "select cast('2001-02-03 12:34' as datetime(6));",
		Expected: []sql.Row{
			{time.Date(2001, time.February, 3, 12, 34, 0, 0, time.UTC)},
		},
	},
	{
		Query: "select cast('2001-02-03 12:34:' as datetime(6));",
		Expected: []sql.Row{
			{time.Date(2001, time.February, 3, 12, 34, 0, 0, time.UTC)},
		},
	},
	{
		Query: "select cast('2001-02-03 12:34 ' as datetime(6));",
		Expected: []sql.Row{
			{nil},
		},
		ExpectedWarningsCount: 1,
		ExpectedWarning:       mysql.ERTruncatedWrongValue,
	},
	{
		Query: "select cast('2001-02-03 12:34: ' as datetime(6));",
		Expected: []sql.Row{
			{nil},
		},
		ExpectedWarningsCount: 1,
		ExpectedWarning:       mysql.ERTruncatedWrongValue,
	},
	{
		Query: "select cast('2001-02-03 12:34:56' as datetime(6));",
		Expected: []sql.Row{
			{time.Date(2001, time.February, 3, 12, 34, 56, 0, time.UTC)},
		},
	},
	{
		Query: "select cast('2001-02-03 12:34:56.' as datetime(6));",
		Expected: []sql.Row{
			{time.Date(2001, time.February, 3, 12, 34, 56, 0, time.UTC)},
		},
	},
	{
		Query: "select cast('2001-02-03 12:34:56-' as datetime(6));",
		Expected: []sql.Row{
			{nil},
		},
		ExpectedWarningsCount: 1,
		ExpectedWarning:       mysql.ERTruncatedWrongValue,
	},

	{
		Query: "select cast('2001-02-03 12:34:56 ' as datetime(6));",
		Expected: []sql.Row{
			{time.Date(2001, time.February, 3, 12, 34, 56, 0, time.UTC)},
		},
		ExpectedWarningsCount: 1,
		ExpectedWarning:       4096,
	},
	{
		Query: "select cast('2001-02-03 12:34:56. ' as datetime(6));",
		Expected: []sql.Row{
			{time.Date(2001, time.February, 3, 12, 34, 56, 0, time.UTC)},
		},
		ExpectedWarningsCount: 1,
		ExpectedWarning:       4096,
	},
	{
		Query: "SELECT CAST('   2020-01-01T12:34:56   ' AS DATETIME);",
		Expected: []sql.Row{
			{time.Date(2020, 1, 1, 12, 34, 56, 0, time.UTC)},
		},
		ExpectedWarningsCount: 1,
		ExpectedWarning:       4096,
	},
	{
		Query: "SELECT CAST('   2020-01-01t12:34:56   ' AS DATETIME);",
		Expected: []sql.Row{
			{time.Date(2020, 1, 1, 0, 0, 0, 0, time.UTC)},
		},
		ExpectedWarningsCount: 1,
		ExpectedWarning:       mysql.ERTruncatedWrongValue,
	},
	{
		Query: "SELECT CAST('   2020-01-01TTT12:34:56   ' AS DATETIME);",
		Expected: []sql.Row{
			{time.Date(2020, 1, 1, 0, 0, 0, 0, time.UTC)},
		},
		ExpectedWarningsCount: 1,
		ExpectedWarning:       mysql.ERTruncatedWrongValue,
	},
	{
		Query: "SELECT CAST('   2020-01-01 T 12:34:56   ' AS DATETIME);",
		Expected: []sql.Row{
			{time.Date(2020, 1, 1, 0, 0, 0, 0, time.UTC)},
		},
		ExpectedWarningsCount: 1,
		ExpectedWarning:       mysql.ERTruncatedWrongValue,
	},
	{
		Query: "select cast('2024-04-03 13:23:44.506434 +0300 EEST m=+4.349756251' as DATETIME);",
		Expected: []sql.Row{
			{time.Date(2024, 4, 3, 13, 23, 45, 0, time.UTC)},
		},
		// TODO: https://github.com/dolthub/dolt/issues/12095
		SkipWarnings:          true,
		ExpectedWarningsCount: 2,
		ExpectedWarning:       mysql.ERTruncatedWrongValue,
	},

	{
		Query: "SELECT CAST('2020.0101T123456' AS DATETIME);",
		Expected: []sql.Row{
			{time.Date(2020, 1, 1, 12, 34, 56, 0, time.UTC)},
		},
		ExpectedWarningsCount: 1,
		ExpectedWarning:       4096,
	},
	{
		Query: "select cast('20101-' as datetime(6));",
		Expected: []sql.Row{
			{nil},
		},
		ExpectedWarningsCount: 1,
		ExpectedWarning:       mysql.ERTruncatedWrongValue,
	},
	{
		Query: "select cast('20101-123456' as datetime(6));",
		Expected: []sql.Row{
			{nil},
		},
		ExpectedWarningsCount: 1,
		ExpectedWarning:       mysql.ERTruncatedWrongValue,
	},

	{
		Query: "select cast('12:12:12.123' as datetime(3));",
		Expected: []sql.Row{
			{nil},
		},
		ExpectedWarningsCount: 1,
		ExpectedWarning:       mysql.ERTruncatedWrongValue,
	},
	{
		Query: "select cast('2012-12-12.123' as datetime(3));",
		Expected: []sql.Row{
			{nil},
		},
		ExpectedWarningsCount: 1,
		ExpectedWarning:       mysql.ERTruncatedWrongValue,
	},
	{
		Query: "select cast('2012-12-12 12.123' as datetime(3));",
		Expected: []sql.Row{
			{nil},
		},
		ExpectedWarningsCount: 1,
		ExpectedWarning:       mysql.ERTruncatedWrongValue,
	},
	{
		Query: "select cast('2012-12-12 12:12.123' as datetime(3));",
		Expected: []sql.Row{
			{nil},
		},
		ExpectedWarningsCount: 1,
		ExpectedWarning:       mysql.ERTruncatedWrongValue,
	},
	{
		Query: "select cast('2012-12-12 .123' as datetime(3));",
		Expected: []sql.Row{
			{nil},
		},
		ExpectedWarningsCount: 1,
		ExpectedWarning:       mysql.ERTruncatedWrongValue,
	},
	{
		Query: "select cast('2012-12-12 123' as datetime(3));",
		Expected: []sql.Row{
			{nil},
		},
		ExpectedWarningsCount: 1,
		ExpectedWarning:       mysql.ERTruncatedWrongValue,
	},
	{
		Query: "select cast('2012-12-12 12:1212' as datetime(3));",
		Expected: []sql.Row{
			{nil},
		},
		ExpectedWarningsCount: 1,
		ExpectedWarning:       mysql.ERTruncatedWrongValue,
	},
	{
		Query: "select cast('2012-12-12 121212' as datetime);",
		Expected: []sql.Row{
			{nil},
		},
		ExpectedWarningsCount: 1,
		ExpectedWarning:       mysql.ERTruncatedWrongValue,
	},
	{
		Query: "select cast('20121212 121212' as datetime);",
		Expected: []sql.Row{
			{nil},
		},
		ExpectedWarningsCount: 1,
		ExpectedWarning:       mysql.ERTruncatedWrongValue,
	},
	{
		Query: "select cast('2012-12-12 1212' as datetime);",
		Expected: []sql.Row{
			{nil},
		},
		ExpectedWarningsCount: 1,
		ExpectedWarning:       mysql.ERTruncatedWrongValue,
	},
	{
		Query: "select cast('12:12:12' as datetime), cast('2012-12-12 012:12' as datetime), cast('2012-12-12 12.12.12' as datetime);",
		Expected: []sql.Row{
			{time.Date(2012, time.December, 12, 0, 0, 0, 0, time.UTC), time.Date(2012, time.December, 12, 12, 12, 0, 0, time.UTC), time.Date(2012, time.December, 12, 12, 12, 12, 0, time.UTC)},
		},
	},
	{
		// When the date portion is delimited by '.', MySQL parses a following run of digits as HHMMSS.
		//  MySQL also returns a 4095 warning for the deprecated '.' delimiter.
		//  https://github.com/dolthub/dolt/issues/11939
		Query: "select cast('2001.02.03.123456' as datetime);",
		Expected: []sql.Row{
			{time.Date(2001, time.February, 3, 12, 34, 56, 0, time.UTC)},
		},
		ExpectedWarningsCount: 1,
		ExpectedWarning:       4096,
	},
	{
		Query:    "select cast('20200101123456.75' as datetime(6))",
		Expected: []sql.Row{{time.Date(2020, time.January, 1, 12, 34, 56, 750000000, time.UTC)}},
	},
	{
		Query:    "select cast('20200101' as date) = cast(20200101 as date)",
		Expected: []sql.Row{{true}},
	},
	{
		Query: "select cast(cast('2001-02-03 12:34:56.123456' as datetime(6)) as char)",
		Expected: []sql.Row{
			{"2001-02-03 12:34:56.123456"},
		},
	},
	{
		Query: "select cast(cast('2001-02-03 12:34:56.123000' as datetime(6)) as char)",
		Expected: []sql.Row{
			{"2001-02-03 12:34:56.123000"},
		},
	},
	{
		Query: "select cast(cast('2001-02-03 12:34:56.000000' as datetime(6)) as char)",
		Expected: []sql.Row{
			{"2001-02-03 12:34:56.000000"},
		},
	},
	{
		Query: "select cast(cast('0000-01-01' as datetime(6)) as char)",
		Expected: []sql.Row{
			{"0000-01-01 00:00:00.000000"},
		},
	},
	{
		Query: "select cast(cast('0000-01-01' as datetime) as char)",
		Expected: []sql.Row{
			{"0000-01-01 00:00:00"},
		},
	},
	{
		Query: "select cast(cast(101 as date) as char)",
		Expected: []sql.Row{
			{"2000-01-01"},
		},
	},

	{
		Query: "select cast(false as time(6));",
		Expected: []sql.Row{
			{types.Timespan(0)},
		},
	},
	{
		Query: "select cast(true as time(6));",
		Expected: []sql.Row{
			{types.Timespan(1000000)},
		},
	},
	{
		Query: "select cast(0 as time(6));",
		Expected: []sql.Row{
			{types.Timespan(0)},
		},
	},
	{
		Query: "select cast(-0 as time(6));",
		Expected: []sql.Row{
			{types.Timespan(0)},
		},
	},
	{
		Query: "select cast(99999999999999999 as time(6));",
		Expected: []sql.Row{
			{nil},
		},
		ExpectedWarningsCount: 1,
		ExpectedWarning:       mysql.ERTruncatedWrongValue,
	},
	{
		Query: "select cast(-99999999999999999 as time(6));",
		Expected: []sql.Row{
			{nil},
		},
		ExpectedWarningsCount: 1,
		ExpectedWarning:       mysql.ERTruncatedWrongValue,
	},
	{
		Query: "select cast(8390000 as time);",
		Expected: []sql.Row{
			{nil},
		},
		ExpectedWarningsCount: 1,
		ExpectedWarning:       mysql.ERTruncatedWrongValue,
	},
	{
		Query: "select cast(8386000 as time);",
		Expected: []sql.Row{
			{nil},
		},
		ExpectedWarningsCount: 1,
		ExpectedWarning:       mysql.ERTruncatedWrongValue,
	},
	{
		Query: "select cast(8385960 as time);",
		Expected: []sql.Row{
			{nil},
		},
		ExpectedWarningsCount: 1,
		ExpectedWarning:       mysql.ERTruncatedWrongValue,
	},
	{
		Query: "select cast(129900 as time);",
		Expected: []sql.Row{
			{nil},
		},
		ExpectedWarningsCount: 1,
		ExpectedWarning:       mysql.ERTruncatedWrongValue,
	},
	{
		Query: "select cast(123499 as time);",
		Expected: []sql.Row{
			{nil},
		},
		ExpectedWarningsCount: 1,
		ExpectedWarning:       mysql.ERTruncatedWrongValue,
	},

	{
		Query: "select cast(1 as time(6));",
		Expected: []sql.Row{
			{types.Timespan(1_000000)},
		},
	},
	{
		Query: "select cast(12 as time(6));",
		Expected: []sql.Row{
			{types.Timespan(12_000000)},
		},
	},
	{
		Query: "select cast(123 as time(6));",
		Expected: []sql.Row{
			{types.Timespan(83_000000)},
		},
	},
	{
		Query: "select cast(1234 as time(6));",
		Expected: []sql.Row{
			{types.Timespan(754_000000)},
		},
	},
	{
		Query: "select cast(12345 as time(6));",
		Expected: []sql.Row{
			{types.Timespan(5025000000)},
		},
	},
	{
		Query: "select cast(123456 as time(6));",
		Expected: []sql.Row{
			{types.Timespan(45296_000000)},
		},
	},
	{
		Query: "select cast(1234567 as time(6));",
		Expected: []sql.Row{
			{nil},
		},
		ExpectedWarningsCount: 1,
		ExpectedWarning:       mysql.ERTruncatedWrongValue,
	},
	{
		Query: "select cast(-1 as time(6));",
		Expected: []sql.Row{
			{types.Timespan(-1_000000)},
		},
	},
	{
		Query: "select cast(-12 as time(6));",
		Expected: []sql.Row{
			{types.Timespan(-12_000000)},
		},
	},
	{
		Query: "select cast(-123 as time(6));",
		Expected: []sql.Row{
			{types.Timespan(-83_000000)},
		},
	},
	{
		Query: "select cast(-1234 as time(6));",
		Expected: []sql.Row{
			{types.Timespan(-754_000000)},
		},
	},
	{
		Query: "select cast(-12345 as time(6));",
		Expected: []sql.Row{
			{types.Timespan(-5025_000000)},
		},
	},
	{
		Query: "select cast(-123456 as time(6));",
		Expected: []sql.Row{
			{types.Timespan(-45296_000000)},
		},
	},
	{
		Query: "select cast(-1234567 as time(6));",
		Expected: []sql.Row{
			{nil},
		},
		ExpectedWarningsCount: 1,
		ExpectedWarning:       mysql.ERTruncatedWrongValue,
	},
	{
		Query: "select cast(123456.123456 as time(6));",
		Expected: []sql.Row{
			{types.Timespan(45296_123456)},
		},
	},
	{
		Query: "select cast(-123456.123456 as time(6));",
		Expected: []sql.Row{
			{types.Timespan(-45296_123456)},
		},
	},
	{
		Query: "select cast(123456.1234567 as time(0));",
		Expected: []sql.Row{
			{types.Timespan(45296_000000)},
		},
	},
	{
		Query: "select cast(123456.1234567 as time(1));",
		Expected: []sql.Row{
			{types.Timespan(45296_100000)},
		},
	},
	{
		Query: "select cast(123456.1234567 as time(2));",
		Expected: []sql.Row{
			{types.Timespan(45296_120000)},
		},
	},
	{
		Query: "select cast(123456.1234567 as time(3));",
		Expected: []sql.Row{
			{types.Timespan(45296_123000)},
		},
	},
	{
		Query: "select cast(123456.1234567 as time(4));",
		Expected: []sql.Row{
			{types.Timespan(45296_123500)},
		},
	},
	{
		Query: "select cast(123456.1234567 as time(5));",
		Expected: []sql.Row{
			{types.Timespan(45296_123460)},
		},
	},
	{
		Query: "select cast(123456.1234567 as time(6));",
		Expected: []sql.Row{
			{types.Timespan(45296_123457)},
		},
	},
	{
		Query: "select cast(8385959.999999 as time(0));",
		Expected: []sql.Row{
			{types.Timespan(3020399_000000)},
		},
	},
	{
		Query: "select cast(8385959.999999 as time(1));",
		Expected: []sql.Row{
			{types.Timespan(3020399_000000)},
		},
	},
	{
		Query: "select cast(8385959.999999 as time(2));",
		Expected: []sql.Row{
			{types.Timespan(3020399_000000)},
		},
	},
	{
		Query: "select cast(8385959.999999 as time(3));",
		Expected: []sql.Row{
			{types.Timespan(3020399_000000)},
		},
	},
	{
		Query: "select cast(8385959.999999 as time(4));",
		Expected: []sql.Row{
			{types.Timespan(3020399_000000)},
		},
	},
	{
		Query: "select cast(8385959.999999 as time(5));",
		Expected: []sql.Row{
			{types.Timespan(3020399_000000)},
		},
	},
	{
		// The server engine test harness round-trips this type as a string, and MySQL's rules are inconsistent
		// regarding what is a valid TIME depending on if the original type is a number or string.
		SkipServerEngine: true,
		Query:            "select cast(8385959.999999 as time(6));",
		Expected: []sql.Row{
			{types.Timespan(3020399_999999)},
		},
	},
	{
		Query: "select cast(8385959.9999999 as time(6));",
		Expected: []sql.Row{
			{types.Timespan(3020399_000000)},
		},
	},
	{
		Query: "select cast(8385959.99999999999999 as time(6));",
		Expected: []sql.Row{
			{types.Timespan(3020399_000000)},
		},
	},
	{
		Query: "select cast(010101000000 as time(6));",
		Expected: []sql.Row{
			{types.Timespan(0)},
		},
	},
	{
		Query: "select cast(010101123456.123456 as time(6));",
		Expected: []sql.Row{
			{types.Timespan(45296_123456)},
		},
	},
	{
		Query: "select cast(20010203123456.123456 as time(6));",
		Expected: []sql.Row{
			{types.Timespan(45296_123456)},
		},
	},

	{
		Query: "select cast('1' as time(6));",
		Expected: []sql.Row{
			{types.Timespan(1_000000)},
		},
	},
	{
		Query: "select cast('12' as time(6));",
		Expected: []sql.Row{
			{types.Timespan(12_000000)},
		},
	},
	{
		Query: "select cast('123' as time(6));",
		Expected: []sql.Row{
			{types.Timespan(83_000000)},
		},
	},
	{
		Query: "select cast('1234' as time(6));",
		Expected: []sql.Row{
			{types.Timespan(754_000000)},
		},
	},
	{
		Query: "select cast('12345' as time(6));",
		Expected: []sql.Row{
			{types.Timespan(5025_000000)},
		},
	},
	{
		Query: "select cast('123456' as time(6));",
		Expected: []sql.Row{
			{types.Timespan(45296_000000)},
		},
	},
	{
		Query: "select cast('1234567' as time(6));",
		Expected: []sql.Row{
			{nil},
		},
		ExpectedWarningsCount: 1,
		ExpectedWarning:       mysql.ERTruncatedWrongValue,
	},
	{
		Query: "select cast('-1' as time(6));",
		Expected: []sql.Row{
			{types.Timespan(-1_000000)},
		},
	},
	{
		Query: "select cast('-12' as time(6));",
		Expected: []sql.Row{
			{types.Timespan(-12_000000)},
		},
	},
	{
		Query: "select cast('-123' as time(6));",
		Expected: []sql.Row{
			{types.Timespan(-83_000000)},
		},
	},
	{
		Query: "select cast('-1234' as time(6));",
		Expected: []sql.Row{
			{types.Timespan(-754_000000)},
		},
	},
	{
		Query: "select cast('-12345' as time(6));",
		Expected: []sql.Row{
			{types.Timespan(-5025_000000)},
		},
	},
	{
		Query: "select cast('-123456' as time(6));",
		Expected: []sql.Row{
			{types.Timespan(-45296_000000)},
		},
	},
	{
		Query: "select cast('-1234567' as time(6));",
		Expected: []sql.Row{
			{nil},
		},
		ExpectedWarningsCount: 1,
		ExpectedWarning:       mysql.ERTruncatedWrongValue,
	},
	{
		Query: "select cast('1002030' as time(6));",
		Expected: []sql.Row{
			{types.Timespan(361230_000000)},
		},
	},
	{
		Query: "select cast(8500000 as time(6));",
		Expected: []sql.Row{
			{nil},
		},
		ExpectedWarningsCount: 1,
		ExpectedWarning:       mysql.ERTruncatedWrongValue,
	},
	{
		Query: "select cast('8500000' as time(6));",
		Expected: []sql.Row{
			{types.MaxTimespan},
		},
		ExpectedWarningsCount: 1,
		ExpectedWarning:       mysql.ERTruncatedWrongValue,
	},
	{
		Query: "select cast('850:00:00' as time(6));",
		Expected: []sql.Row{
			{types.MaxTimespan},
		},
		ExpectedWarningsCount: 1,
		ExpectedWarning:       mysql.ERTruncatedWrongValue,
	},
	{
		Query: "select cast('-850:00:00' as time(6));",
		Expected: []sql.Row{
			{types.MinTimespan},
		},
		ExpectedWarningsCount: 1,
		ExpectedWarning:       mysql.ERTruncatedWrongValue,
	},
	{
		// The server engine test harness round-trips this type as a string, and MySQL's rules are inconsistent
		// regarding what is a valid TIME depending on if the original type is a number or string.
		SkipServerEngine: true,
		Query:            "select cast(8385959.1 as time(6));",
		Expected: []sql.Row{
			{types.Timespan(3020399_100000)},
		},
	},
	{
		Query: "select cast('8385959.1' as time(6));",
		Expected: []sql.Row{
			{types.MaxTimespan},
		},
		ExpectedWarningsCount: 1,
		ExpectedWarning:       mysql.ERTruncatedWrongValue,
	},
	{
		Query: "select cast('838:59:59.1' as time(6));",
		Expected: []sql.Row{
			{types.MaxTimespan},
		},
		ExpectedWarningsCount: 1,
		ExpectedWarning:       mysql.ERTruncatedWrongValue,
	},
	{
		Query: "select cast('-838:59:59.1' as time(6));",
		Expected: []sql.Row{
			{types.MinTimespan},
		},
		ExpectedWarningsCount: 1,
		ExpectedWarning:       mysql.ERTruncatedWrongValue,
	},
	{
		Query: "select cast(595959.8999999991 as time(6));",
		Expected: []sql.Row{
			{types.Timespan(215999_900000)},
		},
	},
	{
		Query: "select cast('595959.8999999991' as time(6));",
		Expected: []sql.Row{
			{types.Timespan(215999_899999)},
		},
	},
	{
		Query: "select cast('59:59:59.8999999991' as time(6));",
		Expected: []sql.Row{
			{types.Timespan(215999_899999)},
		},
	},
	{
		Query: "select cast(595959.9999999991 as time(6));",
		Expected: []sql.Row{
			{types.Timespan(216000_000000)},
		},
	},
	{
		Query: "select cast('595959.9999999991' as time(6));",
		Expected: []sql.Row{
			{types.Timespan(215999_999999)},
		},
	},
	{
		Query: "select cast('59:59:59.9999999991' as time(6));",
		Expected: []sql.Row{
			{types.Timespan(215999_999999)},
		},
	},
	{
		Query: "select cast(595959.9999999999 as time(6));",
		Expected: []sql.Row{
			{types.Timespan(216000_000000)},
		},
	},
	{
		Query: "select cast('595959.9999999999' as time(6));",
		Expected: []sql.Row{
			{types.Timespan(216000_000000)},
		},
	},
	{
		Query: "select cast('59:59:59.9999999999' as time(6));",
		Expected: []sql.Row{
			{types.Timespan(216000_000000)},
		},
	},

	{
		Query: "select convert('0', TIME);",
		Expected: []sql.Row{
			{types.Timespan(0)},
		},
	},
	{
		Query: "select convert('1', TIME);",
		Expected: []sql.Row{
			{types.Timespan(1_000000)},
		},
	},
	{
		Query: "select convert('12', TIME);",
		Expected: []sql.Row{
			{types.Timespan(12_000000)},
		},
	},
	{
		Query: "select convert('12:', TIME);",
		Expected: []sql.Row{
			{types.Timespan(12_000000)},
		},
		ExpectedWarningsCount: 1,
		ExpectedWarning:       mysql.ERTruncatedWrongValue,
	},
	{
		Query: "select convert('12:34', TIME);",
		Expected: []sql.Row{
			{types.Timespan(45240_000000)},
		},
	},
	{
		Query: "select convert('12:34:', TIME);",
		Expected: []sql.Row{
			{types.Timespan(45240_000000)},
		},
		ExpectedWarningsCount: 1,
		ExpectedWarning:       mysql.ERTruncatedWrongValue,
	},
	{
		Query: "select convert('12:34:56', TIME);",
		Expected: []sql.Row{
			{types.Timespan(45296_000000)},
		},
	},
	{
		Query: "select convert('12:34:56.', TIME);",
		Expected: []sql.Row{
			{types.Timespan(45296_000000)},
		},
	},
	{
		Query: "select convert('12:34:56:', TIME);",
		Expected: []sql.Row{
			{types.Timespan(45296_000000)},
		},
		ExpectedWarningsCount: 1,
		ExpectedWarning:       mysql.ERTruncatedWrongValue,
	},
	{
		Query: "select convert('12:34:56.999999', TIME);",
		Expected: []sql.Row{
			{types.Timespan(45297_000000)},
		},
	},
	{
		Query: "select convert('12:34:56.123456', TIME(0));",
		Expected: []sql.Row{
			{types.Timespan(45296_000000)},
		},
	},
	{
		Query: "select convert('12:34:56.123456', TIME(1));",
		Expected: []sql.Row{
			{types.Timespan(45296_100000)},
		},
	},
	{
		Query: "select convert('12:34:56.123456', TIME(2));",
		Expected: []sql.Row{
			{types.Timespan(45296_120000)},
		},
	},
	{
		Query: "select convert('12:34:56.123456', TIME(3));",
		Expected: []sql.Row{
			{types.Timespan(45296_123000)},
		},
	},
	{
		Query: "select convert('12:34:56.123456', TIME(4));",
		Expected: []sql.Row{
			{types.Timespan(45296_123500)},
		},
	},
	{
		Query: "select convert('12:34:56.123456', TIME(5));",
		Expected: []sql.Row{
			{types.Timespan(45296_123460)},
		},
	},
	{
		Query: "select convert('12:34:56.123456', TIME(6));",
		Expected: []sql.Row{
			{types.Timespan(45296_123456)},
		},
	},
	{
		Query: "select cast(' ' as TIME);",
		Expected: []sql.Row{
			{nil},
		},
		ExpectedWarningsCount: 1,
		ExpectedWarning:       mysql.ERTruncatedWrongValue,
	},
	{
		Query: "select cast('-' as TIME);",
		Expected: []sql.Row{
			{nil},
		},
		ExpectedWarningsCount: 1,
		ExpectedWarning:       mysql.ERTruncatedWrongValue,
	},
	{
		Query: "select cast(' -' as TIME);",
		Expected: []sql.Row{
			{nil},
		},
		// TODO: should have second delimiter warning
		//  https://github.com/dolthub/dolt/issues/11750
		ExpectedWarningsCount: 1,
		ExpectedWarning:       mysql.ERTruncatedWrongValue,
	},
	{
		Query: "select cast('- ' as TIME);",
		Expected: []sql.Row{
			// TODO: this should be negative zero
			// https://github.com/dolthub/dolt/issues/12046
			{types.Timespan(0)},
		},
		ExpectedWarningsCount: 1,
		ExpectedWarning:       mysql.ERTruncatedWrongValue,
	},
	{
		Query: "select cast(' - ' as TIME);",
		Expected: []sql.Row{
			// TODO: this should be negative zero
			// https://github.com/dolthub/dolt/issues/12046
			{types.Timespan(0)},
		},
		ExpectedWarningsCount: 1,
		ExpectedWarning:       mysql.ERTruncatedWrongValue,
	},
	{
		Query: "select cast('a' as TIME);",
		Expected: []sql.Row{
			{nil},
		},
		ExpectedWarningsCount: 1,
		ExpectedWarning:       mysql.ERTruncatedWrongValue,
	},
	{
		Query: "select cast('-a' as TIME);",
		Expected: []sql.Row{
			{nil},
		},
		ExpectedWarningsCount: 1,
		ExpectedWarning:       mysql.ERTruncatedWrongValue,
	},
	{
		Query: "select cast(' - a' as TIME);",
		Expected: []sql.Row{
			// TODO: this should be negative zero
			// https://github.com/dolthub/dolt/issues/12046
			{types.Timespan(0)},
		},
		// TODO: https://github.com/dolthub/dolt/issues/12095
		SkipWarnings:          true,
		ExpectedWarningsCount: 2,
		ExpectedWarning:       mysql.ERTruncatedWrongValue,
	},
	{
		Query: "select cast(':' as TIME);",
		Expected: []sql.Row{
			{nil},
		},
		ExpectedWarningsCount: 1,
		ExpectedWarning:       mysql.ERTruncatedWrongValue,
	},
	{
		Query: "select cast(' - 12:34:56 ' as TIME);",
		Expected: []sql.Row{
			{types.Timespan(-45296_000000)},
		},
		ExpectedWarningsCount: 1,
		ExpectedWarning:       mysql.ERTruncatedWrongValue,
	},
	{
		Query: "select cast('12.123456' as TIME(6));",
		Expected: []sql.Row{
			{types.Timespan(12_123456)},
		},
	},
	{
		Query: "select cast('12:.123456' as TIME(6));",
		Expected: []sql.Row{
			{types.Timespan(12_000000)},
		},
		ExpectedWarningsCount: 1,
		ExpectedWarning:       mysql.ERTruncatedWrongValue,
	},
	{
		Query: "select cast('12:34.123456' as TIME(6));",
		Expected: []sql.Row{
			{types.Timespan(45240_123456)},
		},
	},
	{
		Query: "select cast('12:34:.123456' as TIME(6));",
		Expected: []sql.Row{
			{types.Timespan(45240_000000)},
		},
		ExpectedWarningsCount: 1,
		ExpectedWarning:       mysql.ERTruncatedWrongValue,
	},
	{
		Query: "select cast(':34.123456' as TIME(6));",
		Expected: []sql.Row{
			{types.Timespan(2040_123456)},
		},
	},
	{
		Query: "select cast(':34:.123456' as TIME(6));",
		Expected: []sql.Row{
			{types.Timespan(2040_000000)},
		},
		ExpectedWarningsCount: 1,
		ExpectedWarning:       mysql.ERTruncatedWrongValue,
	},
	{
		Query: "select cast(':34:56.123456' as TIME(6));",
		Expected: []sql.Row{
			{types.Timespan(2096_123456)},
		},
	},
	{
		Query: "select cast(':34:56:.123456' as TIME(6));",
		Expected: []sql.Row{
			{types.Timespan(2096_000000)},
		},
		ExpectedWarningsCount: 1,
		ExpectedWarning:       mysql.ERTruncatedWrongValue,
	},
	{
		// https://github.com/dolthub/dolt/issues/10000
		Query: "select cast('12:23 a' as time);",
		Expected: []sql.Row{
			{types.Timespan(44580_000000)},
		},
		ExpectedWarningsCount: 1,
		ExpectedWarning:       mysql.ERTruncatedWrongValue,
	},
	{
		// https://github.com/dolthub/dolt/issues/10000
		Query: "select cast('12:23:18 a' as time);",
		Expected: []sql.Row{
			{types.Timespan(44598_000000)},
		},
		ExpectedWarningsCount: 1,
		ExpectedWarning:       mysql.ERTruncatedWrongValue,
	},
	{
		// https://github.com/dolthub/dolt/issues/10000
		Query: "select cast('12:23:12abc' as time);",
		Expected: []sql.Row{
			{types.Timespan(44592_000000)},
		},
		ExpectedWarningsCount: 1,
		ExpectedWarning:       mysql.ERTruncatedWrongValue,
	},
	{
		// https://github.com/dolthub/dolt/issues/10000
		Query: "select cast('12:23:12 abc' as time);",
		Expected: []sql.Row{
			{nil},
		},
		ExpectedWarningsCount: 1,
		ExpectedWarning:       mysql.ERTruncatedWrongValue,
	},
	{
		// https://github.com/dolthub/dolt/issues/10000
		Query: "select cast('12:34:21:asdf' as time);",
		Expected: []sql.Row{
			{types.Timespan(45261_000000)},
		},
		// TODO: https://github.com/dolthub/dolt/issues/12095
		SkipWarnings:          true,
		ExpectedWarningsCount: 2,
		ExpectedWarning:       mysql.ERTruncatedWrongValue,
	},
	{
		// https://github.com/dolthub/dolt/issues/10000
		Query: "select cast('12:34:21 :asdf' as time);",
		Expected: []sql.Row{
			{nil},
		},
		ExpectedWarningsCount: 1,
		ExpectedWarning:       mysql.ERTruncatedWrongValue,
	},
	{
		Query: "select cast('1:2:3 abcdef' as time);",
		Expected: []sql.Row{
			{types.Timespan(0)},
		},
		// TODO: https://github.com/dolthub/dolt/issues/12095
		SkipWarnings:          true,
		ExpectedWarningsCount: 2,
		ExpectedWarning:       mysql.ERTruncatedWrongValue,
	},
	{
		Query: "select cast('1:2:3      f' as time);",
		Expected: []sql.Row{
			{types.Timespan(0)},
		},
		// TODO: https://github.com/dolthub/dolt/issues/12095
		SkipWarnings:          true,
		ExpectedWarningsCount: 2,
		ExpectedWarning:       mysql.ERTruncatedWrongValue,
	},
	{
		Query: "select cast('               1:2:3 ' as time);",
		Expected: []sql.Row{
			{types.Timespan(3723_000000)},
		},
		ExpectedWarningsCount: 1,
		ExpectedWarning:       mysql.ERTruncatedWrongValue,
	},
	{
		Query: "select cast('        -       1:2:3 ' as time);",
		Expected: []sql.Row{
			{types.Timespan(0)},
		},
		ExpectedWarningsCount: 1,
		ExpectedWarning:       4096,
	},
	{
		Query: "select cast('1:2:3. abcde' as time);",
		Expected: []sql.Row{
			{types.Timespan(0)},
		},
		// TODO: https://github.com/dolthub/dolt/issues/12095
		SkipWarnings:          true,
		ExpectedWarningsCount: 2,
		ExpectedWarning:       mysql.ERTruncatedWrongValue,
	},
	{
		Query: "select cast('1:2:3.0 abcd' as time);",
		Expected: []sql.Row{
			{types.Timespan(3723_000000)},
		},
		// TODO: https://github.com/dolthub/dolt/issues/12095
		SkipWarnings:          true,
		ExpectedWarningsCount: 2,
		ExpectedWarning:       mysql.ERTruncatedWrongValue,
	},
	{
		Query: "select cast('2001-02-03 10:20:30' as time);",
		Expected: []sql.Row{
			{types.Timespan(37230_000000)},
		},
	},
	{
		Query: "select cast('01-02-03 10:20:30' as time);",
		Expected: []sql.Row{
			{types.Timespan(37230_000000)},
		},
	},
	{
		Query: "select cast('01!02!03 10:20:30' as time);",
		Expected: []sql.Row{
			{types.Timespan(37230_000000)},
		},
	},
	{
		Query: "select cast('01a02-03 10:20:30' as time);",
		Expected: []sql.Row{
			{types.Timespan(1_000000)},
		},
		ExpectedWarningsCount: 1,
		ExpectedWarning:       mysql.ERTruncatedWrongValue,
	},
	{
		Query: "select cast(20010203102030.123456 as time(6));",
		Expected: []sql.Row{
			{types.Timespan(37230_123456)},
		},
	},
	{
		Query: "select cast('20010203102030.123456' as time(6));",
		Expected: []sql.Row{
			{types.Timespan(37230_123456)},
		},
	},

	// Additional JSON Function Tests
	{
		Query:    `SELECT JSON_UNQUOTE('"foo"')`,
		Expected: []sql.Row{{"foo"}},
	},
	{
		Query:    `SELECT JSON_UNQUOTE('[1, 2, 3]')`,
		Expected: []sql.Row{{"[1, 2, 3]"}},
	},
	{
		Query:    `SELECT JSON_UNQUOTE('"\\t\\u0032"')`,
		Expected: []sql.Row{{"\t2"}},
	},
	{
		Query:    `SELECT JSON_UNQUOTE('"\t\\u0032"')`,
		Expected: []sql.Row{{"\t2"}},
	},
	{
		Query:    `SELECT JSON_UNQUOTE(JSON_EXTRACT('{"xid":"hello"}', '$.xid')) = "hello"`,
		Expected: []sql.Row{{true}},
	},
	{
		Query:    `SELECT JSON_QUOTE('"foo"')`,
		Expected: []sql.Row{{`"\"foo\""`}},
	},
	{
		Query:    `SELECT JSON_QUOTE('[1, 2, 3]')`,
		Expected: []sql.Row{{`"[1, 2, 3]"`}},
	},
	{
		Query:    `SELECT JSON_QUOTE('"\t\u0032"')`,
		Expected: []sql.Row{{`"\"\tu0032\""`}},
	},
	{
		Query:    `SELECT JSON_QUOTE('"\t\\u0032"')`,
		Expected: []sql.Row{{`"\"\t\\u0032\""`}},
	},
	{
		Query:    `SELECT JSON_EXTRACT('{"xid":"hello"}', '$.xid') = "hello"`,
		Expected: []sql.Row{{true}},
	},
	{
		Query:    `SELECT JSON_EXTRACT('{"xid":"hello"}', '$.xid') = '"hello"'`,
		Expected: []sql.Row{{false}},
	},
	{
		Query:    `SELECT JSON_EXTRACT('{"xid":null}', '$.xid[0]')`,
		Expected: []sql.Row{{"null"}},
	},
	{
		Query:    `SELECT JSON_EXTRACT('{"xid":[null]}', '$.xid[0]')`,
		Expected: []sql.Row{{"null"}},
	},
	{
		Query:    `SELECT JSON_EXTRACT('{"xid":null}', '$.xid[0][0]')`,
		Expected: []sql.Row{{"null"}},
	},
	{
		Query:    `SELECT JSON_EXTRACT('{"xid":[null]}', '$.xid[0][0]')`,
		Expected: []sql.Row{{"null"}},
	},
	{
		Query:    `SELECT JSON_UNQUOTE(JSON_EXTRACT('{"xid":null}', '$.xid'))`,
		Expected: []sql.Row{{"null"}},
	},

	// Utility Function Tests
	{
		Query: `SELECT DATABASE()`,
		Expected: []sql.Row{
			{"mydb"},
		},
	},
	{
		Query: `SELECT USER()`,
		Expected: []sql.Row{
			{"root@localhost"},
		},
	},
	{
		Query: `SELECT CURRENT_USER()`,
		Expected: []sql.Row{
			{"root@localhost"},
		},
	},
	{
		Query: `SELECT CURRENT_USER`,
		Expected: []sql.Row{
			{"root@localhost"},
		},
		ExpectedColumns: sql.Schema{
			{
				Name: "CURRENT_USER",
				Type: types.LongText,
			},
		},
	},
	{
		Query:    "SELECT SLEEP(0.5)",
		Expected: []sql.Row{{int(0)}},
	},

	// Encoding Function Tests
	{
		Query:    "SELECT TO_BASE64('foo')",
		Expected: []sql.Row{{string("Zm9v")}},
	},
	{
		Query:    "SELECT FROM_BASE64('YmFy')",
		Expected: []sql.Row{{[]byte("bar")}},
	},
	// https://github.com/dolthub/dolt/issues/12606
	{
		Dialect:  "mysql",
		Query:    "SELECT FROM_BASE64('!!!!')",
		Expected: []sql.Row{{nil}},
	},
	{
		Dialect:  "mysql",
		Query:    "SELECT FROM_BASE64('YQ')",
		Expected: []sql.Row{{nil}},
	},
	{
		Dialect:  "mysql",
		Query:    "SELECT FROM_BASE64('YQ===')",
		Expected: []sql.Row{{nil}},
	},
	{
		Dialect:  "mysql",
		Query:    "SELECT FROM_BASE64('YQ==YQ==')",
		Expected: []sql.Row{{nil}},
	},
	{
		Dialect:  "mysql",
		Query:    "SELECT FROM_BASE64(' YQ==')",
		Expected: []sql.Row{{[]byte("a")}},
	},
	{
		Dialect:  "mysql",
		Query:    "SELECT FROM_BASE64(x'090a0b0c0d2059513d3d')",
		Expected: []sql.Row{{[]byte("a")}},
	},
	{
		Dialect:  "mysql",
		Query:    "SELECT FROM_BASE64('   ')",
		Expected: []sql.Row{{[]byte{}}},
	},
	{
		Dialect:  "mysql",
		Query:    "SELECT FROM_BASE64(x'ff')",
		Expected: []sql.Row{{nil}},
	},
	{
		Dialect:  "mysql",
		Query:    "SELECT FROM_BASE64(x'0059513d3d')",
		Expected: []sql.Row{{nil}},
	},
	{
		Dialect:  "mysql",
		Query:    "SELECT FROM_BASE64(1234)",
		Expected: []sql.Row{{[]byte{0xd7, 0x6d, 0xf8}}},
	},
	{
		Dialect:  "mysql",
		Query:    "SELECT FROM_BASE64(123)",
		Expected: []sql.Row{{nil}},
	},
	{
		Dialect:  "mysql",
		Query:    "SELECT FROM_BASE64(_latin7 x'a059513d3d')",
		Expected: []sql.Row{{[]byte("a")}},
	},
	{
		Dialect:  "mysql",
		Query:    "SELECT FROM_BASE64(_utf8mb4 0xc2a059513d3d)",
		Expected: []sql.Row{{nil}},
	},
	{
		Dialect:  "mysql",
		Query:    "SELECT FROM_BASE64(_utf16 0x00a000590051003d003d)",
		Expected: []sql.Row{{[]byte("a")}},
	},
	{
		Dialect:  "mysql",
		Query:    "SELECT FROM_BASE64(_utf32 0x000000a000000059000000510000003d0000003d)",
		Expected: []sql.Row{{[]byte("a")}},
	},

	// Comparison Function Tests
	{
		Query:    `SELECT GREATEST(1, 2, "3", 4)`,
		Expected: []sql.Row{{"4"}},
	},
	{
		Query:    `SELECT GREATEST(1, 2, "9", "foo999")`,
		Expected: []sql.Row{{"foo999"}},
	},
	{
		Query:    `SELECT GREATEST("aaa", "bbb", "ccc")`,
		Expected: []sql.Row{{"ccc"}},
	},
	{
		Query: `SELECT GREATEST(i, s) FROM mytable`,
		Expected: []sql.Row{
			{"first row"},
			{"second row"},
			{"third row"},
		},
	},
	{
		Query:    `SELECT GREATEST(1, 2, 3, 4)`,
		Expected: []sql.Row{{int64(4)}},
	},
	{
		Query:    `SELECT GREATEST(CAST("1920-02-03 07:41:11" AS DATETIME), CAST("1980-06-22 14:32:56" AS DATETIME))`,
		Expected: []sql.Row{{time.Date(1980, 6, 22, 14, 32, 56, 0, time.UTC)}},
	},
	{
		Query:    `SELECT GREATEST('2020-01-01 00:00:00', CAST('2021-01-01 00:00:00' AS DATETIME))`,
		Expected: []sql.Row{{"2021-01-01 00:00:00"}},
	},
	{
		Query:    `SELECT GREATEST(CAST('2021-01-01 00:00:00' AS DATETIME), '2020-01-01 00:00:00')`,
		Expected: []sql.Row{{"2021-01-01 00:00:00"}},
	},
	{
		Query:    `SELECT GREATEST('2020-01-01 00:00:00', CAST('2021-01-01 00:00:00' AS DATETIME), '2022-06-01')`,
		Expected: []sql.Row{{"2022-06-01 00:00:00"}},
	},
	{
		Query: "select greatest('invalid date', cast('2002-01-01' as date));",
		Expected: []sql.Row{
			{"2002-01-01"},
		},
	},
	{
		Query: "SELECT GREATEST(CAST('12:00:00.123456' AS TIME(6)),CAST('12:00:00.123455' AS TIME(6)));",
		Expected: []sql.Row{
			{types.Timespan(43200123456)},
		},
	},
	{
		// https://github.com/dolthub/dolt/issues/11944
		Query: "select greatest('invalid datetime', cast('2002-01-01' as datetime));",
		Expected: []sql.Row{
			{"2002-01-01 00:00:00.000000"},
		},
		ExpectedWarningsCount: 1,
		ExpectedWarning:       mysql.ERTruncatedWrongValue,
	},
	{
		// https://github.com/dolthub/dolt/issues/11944
		Query: "select greatest('2001-01-01 12:34:56.123456', cast('2002-01-01' as datetime(2)));",
		Expected: []sql.Row{
			{"2002-01-01 00:00:00.000000"},
		},
	},
	{
		Query: "select greatest('2010.01.01.12.34.56', cast('2002-01-01' as datetime(2)));",
		Expected: []sql.Row{
			{"2010-01-01 12:34:56.00"},
		},
		ExpectedWarningsCount: 1,
		ExpectedWarning:       4096,
	},
	{
		Query: "select greatest(20100102123456, cast('2002-01-01' as datetime(2)));",
		Expected: []sql.Row{
			{"2010-01-02 12:34:56.00"},
		},
	},
	{
		Query:    `SELECT LEAST(1, 2, 3, 4)`,
		Expected: []sql.Row{{int64(1)}},
	},
	{
		Query:    `SELECT LEAST(1, 2, "3", 4)`,
		Expected: []sql.Row{{"1"}},
	},
	{
		Query:    `SELECT LEAST(1, 2, "9", "foo999")`,
		Expected: []sql.Row{{"1"}},
	},
	{
		Query:    `SELECT LEAST("aaa", "bbb", "ccc")`,
		Expected: []sql.Row{{"aaa"}},
	},
	{
		Query: `SELECT LEAST(i, s) FROM mytable`,
		Expected: []sql.Row{
			{"1"},
			{"2"},
			{"3"},
		},
	},
	{
		Query:    `SELECT LEAST(CAST("1920-02-03 07:41:11" AS DATETIME), CAST("1980-06-22 14:32:56" AS DATETIME))`,
		Expected: []sql.Row{{time.Date(1920, 2, 3, 7, 41, 11, 0, time.UTC)}},
	},
	{
		Query:    `SELECT LEAST('2020-01-01 00:00:00', CAST('2021-01-01 00:00:00' AS DATETIME)) AS v`,
		Expected: []sql.Row{{"2020-01-01 00:00:00"}},
		ExpectedColumns: sql.Schema{
			{Name: "v", Type: types.MustCreateString(sqltypes.Text, 19, sql.Collation_Default)},
		},
	},
	{
		Query:    `SELECT LEAST(CAST('2021-01-01 00:00:00' AS DATETIME), '2020-01-01 00:00:00')`,
		Expected: []sql.Row{{"2020-01-01 00:00:00"}},
	},
	{
		Query:    `SELECT LEAST('2020-01-01', CAST('2021-01-01 00:00:00.123' AS DATETIME(3))) AS v`,
		Expected: []sql.Row{{"2020-01-01 00:00:00.000"}},
		ExpectedColumns: sql.Schema{
			{Name: "v", Type: types.MustCreateString(sqltypes.Text, 23, sql.Collation_Default)},
		},
	},
	{
		Query:                 `SELECT LEAST('abc', CAST('2021-01-01 00:00:00' AS DATETIME)), GREATEST(CAST('2021-01-01 00:00:00' AS DATETIME), 'abc')`,
		Expected:              []sql.Row{{"2021-01-01 00:00:00", "2021-01-01 00:00:00.000000"}},
		ExpectedWarning:       mysql.ERTruncatedWrongValue,
		ExpectedWarningsCount: 2,
	},
	{
		Query:    `SELECT LEAST('2020-01-01 00:00:00', CAST('2021-01-01 00:00:00' AS DATETIME), NULL)`,
		Expected: []sql.Row{{nil}},
	},
	{
		Query: `SELECT i, LEAST('2020-01-04 00:00:00', timestamp_col), GREATEST(timestamp_col, '2020-01-04 00:00:00') FROM datetime_table ORDER BY i`,
		Expected: []sql.Row{
			{1, "2020-01-02 12:00:00", "2020-01-04 00:00:00"},
			{2, "2020-01-04 00:00:00", "2020-01-05 12:00:00"},
			{3, "2020-01-04 00:00:00", "2020-01-07 12:00:01"},
		},
	},
	{
		Query: `SELECT i, LEAST(datetime_col, '2020-01-04 00:00:00'), GREATEST('2020-01-04 00:00:00', datetime_col) FROM datetime_table ORDER BY i`,
		Expected: []sql.Row{
			{1, "2020-01-01 12:00:00", "2020-01-04 00:00:00"},
			{2, "2020-01-04 00:00:00", "2020-01-04 12:00:00"},
			{3, "2020-01-04 00:00:00", "2020-01-07 12:00:00"},
		},
	},
	{
		Query: `SELECT i, LEAST('2020-01-04', date_col), GREATEST(date_col, '2020-01-04 10:00:00') FROM datetime_table ORDER BY i`,
		Expected: []sql.Row{
			{1, "2019-12-31", "2020-01-04"},
			{2, "2020-01-03", "2020-01-04"},
			{3, "2020-01-04", "2020-01-07"},
		},
	},
	{
		Query:    `SELECT LEAST(@@back_log,@@auto_increment_offset)`,
		Expected: []sql.Row{{-1}},
	},

	// Additional Math Function Tests
	{
		Query:    "select abs(-i) from mytable order by 1",
		Expected: []sql.Row{{1}, {2}, {3}},
	},
	// https://github.com/dolthub/dolt/issues/9735
	{
		Query:                 "select log('10asdf', '100f')",
		Expected:              []sql.Row{{float64(2)}},
		ExpectedWarningsCount: 2,
	},
	{
		Query:                 "select log('a10asdf', 'b100f')",
		Expected:              []sql.Row{{nil}},
		ExpectedWarningsCount: 2,
	},
	// https://github.com/dolthub/dolt/issues/10171
	{
		Query:                 "select abs('hi')",
		Expected:              []sql.Row{{float64(0)}},
		ExpectedWarningsCount: 1,
	},
	{
		Query:                 "select abs('12.3hi')",
		Expected:              []sql.Row{{12.3}},
		ExpectedWarningsCount: 1,
	},
	{
		Query:                 "select abs('-342.12hi')",
		Expected:              []sql.Row{{342.12}},
		ExpectedWarningsCount: 1,
	},
	// https://github.com/dolthub/dolt/issues/10270
	{
		Query:    "select abs(1 and true)",
		Expected: []sql.Row{{1}},
	},
	{
		Query:    "select abs(true)",
		Expected: []sql.Row{{1}},
	},
	{
		Query:    "select abs(2 and true)",
		Expected: []sql.Row{{1}},
	},
	{
		Query:    "select abs(false)",
		Expected: []sql.Row{{0}},
	},
	{
		Query:    "select abs(false or 2)",
		Expected: []sql.Row{{1}},
	},
	{
		Query:    "select abs(date('2020-12-15'))",
		Expected: []sql.Row{{float64(20201215.0)}},
	},
	{
		Query:    "select abs(time('12:23:43'))",
		Expected: []sql.Row{{float64(122343)}},
	},
	// Date Manipulation Function Tests
	{
		Query:    "SELECT TIMESTAMPADD(DAY, 1, '2018-05-02')",
		Expected: []sql.Row{{"2018-05-03"}},
	},
	{
		Query:                 "select timestampadd(day, 1, '0000-00-00')",
		Expected:              []sql.Row{{nil}},
		ExpectedWarning:       mysql.ERTruncatedWrongValue,
		ExpectedWarningsCount: 1,
	},
	{
		Query:                 "select timestampadd(day, 1, 0)",
		Expected:              []sql.Row{{nil}},
		ExpectedWarning:       mysql.ERTruncatedWrongValue,
		ExpectedWarningsCount: 1,
	},
	{
		Query:    "SELECT DATE_ADD('2018-05-02', INTERVAL 1 day)",
		Expected: []sql.Row{{"2018-05-03"}},
	},
	{
		Query:    "SELECT DATE_ADD(DATE('2018-05-02'), INTERVAL 1 day)",
		Expected: []sql.Row{{time.Date(2018, time.May, 3, 0, 0, 0, 0, time.UTC)}},
	},
	{
		Query:    "select date_add(time('12:13:14'), interval 1 minute);",
		Expected: []sql.Row{{types.Timespan(44054000000)}},
	},
	{
		Query:                 "select date_add(0, interval 1 day)",
		Expected:              []sql.Row{{nil}},
		ExpectedWarning:       mysql.ERTruncatedWrongValue,
		ExpectedWarningsCount: 1,
	},
	{
		Query:                 "select date_sub(0, interval 1 day)",
		Expected:              []sql.Row{{nil}},
		ExpectedWarning:       mysql.ERTruncatedWrongValue,
		ExpectedWarningsCount: 1,
	},
	{
		Query:    "SELECT DATE_SUB('2018-05-02', INTERVAL 1 DAY)",
		Expected: []sql.Row{{"2018-05-01"}},
	},
	{
		Query:    "SELECT DATE_SUB(DATE('2018-05-02'), INTERVAL 1 DAY)",
		Expected: []sql.Row{{time.Date(2018, time.May, 1, 0, 0, 0, 0, time.UTC)}},
	},
	{
		Query:    "select date_sub(time('12:13:14'), interval 1 minute);",
		Expected: []sql.Row{{types.Timespan(43934000000)}},
	},
	{
		Query:    "SELECT '2018-05-02' + INTERVAL 1 DAY",
		Expected: []sql.Row{{time.Date(2018, time.May, 3, 0, 0, 0, 0, time.UTC)}},
	},
	{
		Query:    "SELECT '2018-05-02' - INTERVAL 1 DAY",
		Expected: []sql.Row{{time.Date(2018, time.May, 1, 0, 0, 0, 0, time.UTC)}},
	},
	{
		Query:    "SELECT CONVERT('9999-12-31 23:59:59', DATETIME)",
		Expected: []sql.Row{{time.Date(9999, time.December, 31, 23, 59, 59, 0, time.UTC)}},
	},
	{
		Query:    "SELECT DATETIME('9999-12-31 23:59:59')",
		Expected: []sql.Row{{time.Date(9999, time.December, 31, 23, 59, 59, 0, time.UTC)}},
	},
	{
		Query:    "SELECT TIMESTAMP('2020-12-31 23:59:59')",
		Expected: []sql.Row{{time.Date(2020, time.December, 31, 23, 59, 59, 0, time.UTC)}},
	},
	{
		Query:    "SELECT CONVERT('10000-12-31 23:59:59', DATETIME)",
		Expected: []sql.Row{{nil}},
	},
	{
		Query:    "SELECT '9999-12-31 23:59:59' + INTERVAL 1 DAY",
		Expected: []sql.Row{{nil}},
	},
	{
		Query:    "SELECT DATE_ADD('9999-12-31 23:59:59', INTERVAL 1 DAY)",
		Expected: []sql.Row{{nil}},
	},
	{
		Query:                 "select 0 + interval 1 day",
		Expected:              []sql.Row{{nil}},
		ExpectedWarning:       mysql.ERTruncatedWrongValue,
		ExpectedWarningsCount: 1,
	},
	{
		Query:                 "select 0 - interval 1 day",
		Expected:              []sql.Row{{nil}},
		ExpectedWarning:       mysql.ERTruncatedWrongValue,
		ExpectedWarningsCount: 1,
	},
	{
		Query:                 "select datediff(0, '2020-10-10')",
		Expected:              []sql.Row{{nil}},
		ExpectedWarning:       mysql.ERTruncatedWrongValue,
		ExpectedWarningsCount: 1,
	},
	{
		Query:                 "select datediff('0000-00-00', '2020-10-10')",
		Expected:              []sql.Row{{nil}},
		ExpectedWarning:       mysql.ERTruncatedWrongValue,
		ExpectedWarningsCount: 1,
	},
	{
		Query:                 "select datediff('2020-10-10', 0)",
		Expected:              []sql.Row{{nil}},
		ExpectedWarning:       mysql.ERTruncatedWrongValue,
		ExpectedWarningsCount: 1,
	},
	{
		Query:                 "select datediff('2020-10-10', '0000-00-00')",
		Expected:              []sql.Row{{nil}},
		ExpectedWarning:       mysql.ERTruncatedWrongValue,
		ExpectedWarningsCount: 1,
	},
	{
		Query:    "SELECT EXTRACT(DAY FROM '9999-12-31 23:59:59')",
		Expected: []sql.Row{{31}},
	},

	// String Search Function Tests
	{
		Query:    "SELECT instr(s, 'row') as l FROM mytable ORDER BY i",
		Expected: []sql.Row{{int64(7)}, {int64(8)}, {int64(7)}},
	},
	{
		Query:    "SELECT instr(s, 'first') as l FROM mytable ORDER BY i",
		Expected: []sql.Row{{int64(1)}, {int64(0)}, {int64(0)}},
	},
	{
		Query:    "SELECT instr(s, 'o') as l FROM mytable ORDER BY i",
		Expected: []sql.Row{{int64(8)}, {int64(4)}, {int64(8)}},
	},
	{
		Query:    "SELECT instr(s, NULL) as l FROM mytable ORDER BY l",
		Expected: []sql.Row{{nil}, {nil}, {nil}},
	},
	{
		Query: `SELECT INSTR('xyza' COLLATE utf8mb4_0900_ai_ci, 'A'),
			INSTR('XYZA' COLLATE utf8mb4_0900_ai_ci, 'a'),
			INSTR('Hello World' COLLATE utf8mb4_0900_ai_ci, 'world'),
			INSTR('abc' COLLATE utf8mb4_0900_ai_ci, 'Z')`,
		Expected: []sql.Row{{4, 4, 7, 0}},
	},
	{
		Query: `SELECT INSTR('xyza' COLLATE utf8mb4_0900_as_cs, 'A'),
			INSTR('xyza' COLLATE utf8mb4_bin, 'A'),
			INSTR('xyza' COLLATE utf8mb4_0900_as_ci, 'A')`,
		Expected: []sql.Row{{0, 0, 4}},
	},
	{
		Query: `SELECT INSTR('a' COLLATE utf8mb4_0900_ai_ci, 'A' COLLATE utf8mb4_bin),
			INSTR('a' COLLATE utf8mb4_bin, 'A' COLLATE utf8mb4_0900_ai_ci)`,
		Expected: []sql.Row{{1, 0}},
	},
	{
		Query: `SELECT INSTR(BINARY 'éA', 'A'),
			INSTR('éA', BINARY 'A'),
			INSTR('xyza' COLLATE utf8mb4_0900_ai_ci, BINARY 'A'),
			INSTR(BINARY 'xyza', 'A')`,
		Expected: []sql.Row{{3, 2, 4, 0}},
	},
	{
		Query: `SELECT INSTR('你好a', 'a'),
			INSTR('áb', 'b'),
			INSTR('éÉ' COLLATE utf8mb4_0900_ai_ci, 'É'),
			INSTR('éÉ' COLLATE utf8mb4_bin, 'É')`,
		Expected: []sql.Row{{3, 3, 1, 2}},
	},
	{
		Query: `SELECT INSTR('é' COLLATE utf8mb4_0900_ai_ci, 'è'),
			INSTR('é' COLLATE utf8mb4_0900_as_ci, 'è'),
			INSTR('é', 'e'),
			INSTR('é', 'é')`,
		Expected: []sql.Row{{1, 0, 0, 0}},
	},
	{
		Query: `SELECT INSTR(_latin1 X'E9' COLLATE latin1_swedish_ci, 'e'),
			INSTR('é' COLLATE utf8mb4_general_ci, 'e')`,
		Expected: []sql.Row{{1, 0}},
	},
	{
		Query: `SELECT INSTR('', ''),
			INSTR('abc' COLLATE utf8mb4_0900_ai_ci, ''),
			INSTR('', 'a'),
			INSTR(NULL, 'a'),
			INSTR('a', NULL)`,
		Expected: []sql.Row{{1, 1, 0, nil, nil}},
	},
	{
		Query: `SELECT INSTR(12345, 34),
			INSTR('a1b', 1),
			INSTR('ababa', 'ba'),
			INSTR('a', 'ab')`,
		Expected: []sql.Row{{3, 2, 2, 0}},
	},
	{
		Query: `SELECT INSTR('a' COLLATE utf8mb4_unicode_ci, 'a '),
			INSTR('a ', ' '),
			INSTR(' a', 'a')`,
		Expected: []sql.Row{{0, 2, 2}},
	},
	{
		Query: `SELECT INSTR(X'FF8041', X'80'),
			INSTR(X'FF8041', 'A'),
			INSTR(X'004100', X'00'),
			INSTR('ab\0cd', '\0c')`,
		Expected: []sql.Row{{2, 3, 1, 3}},
	},
	{
		Query:    `select locate("o", s) from mytable order by i`,
		Expected: []sql.Row{{8}, {4}, {8}},
	},
	{
		Query:    `select locate("o", s, 5) from mytable order by i`,
		Expected: []sql.Row{{8}, {9}, {8}},
	},
	{
		Query:    `select locate(upper("roW"), upper(s), power(10, 0)) from mytable order by i`,
		Expected: []sql.Row{{7}, {8}, {7}},
	},
	{
		// https://github.com/dolthub/dolt/issues/11393
		Query:    "select locate('a', 'abc', -1);",
		Expected: []sql.Row{{0}},
	},
	{
		Query:    "select locate('a', 'abc', 0);",
		Expected: []sql.Row{{0}},
	},
	{
		Query:    "select locate('', '', 0);",
		Expected: []sql.Row{{0}},
	},
	{
		Query:    "select locate('', '', 1);",
		Expected: []sql.Row{{1}},
	},
	{
		Query:    "select locate('', '', 2);",
		Expected: []sql.Row{{0}},
	},
	{
		Query:    "select locate('a', '', 0);",
		Expected: []sql.Row{{0}},
	},
	{
		Query:    "select locate('a', '', 1);",
		Expected: []sql.Row{{0}},
	},
	{
		Query:    "select locate('a', '', 2);",
		Expected: []sql.Row{{0}},
	},
	{
		Query:    "select locate('', 'a', 0);",
		Expected: []sql.Row{{0}},
	},
	{
		Query:    "select locate('', 'a', 1);",
		Expected: []sql.Row{{1}},
	},
	{
		Query:    "select locate('', 'a', 2);",
		Expected: []sql.Row{{0}},
	},
	{
		Query:    "select locate('a', 'abc', 4);",
		Expected: []sql.Row{{0}},
	},
	{
		Query:    "select locate('abc', 'a', 4);",
		Expected: []sql.Row{{0}},
	},
	{
		Query: "select find_in_set('second row', s) from mytable;",
		Expected: []sql.Row{
			{0},
			{1},
			{0},
		},
	},
	{
		Query: "select find_in_set(s, 'first row,second row,third row') from mytable;",
		Expected: []sql.Row{
			{1},
			{2},
			{3},
		},
	},

	// Additional Math Function Tests
	{
		Query:    "select log2(i) from mytable order by i",
		Expected: []sql.Row{{0.0}, {1.0}, {1.5849625007211563}},
	},

	// UUID and Compression Function Tests
	{
		Query: `select uuid() = uuid()`,
		Expected: []sql.Row{
			{false},
		},
	},
	{
		Query:    `select instr(REPLACE(CONVERT(UUID() USING utf8mb4), '-', ''), '-')`,
		Expected: []sql.Row{{0}},
	},
	{
		Query: "select uncompress(compress('thisisastring'))",
		Expected: []sql.Row{
			{[]byte{0x74, 0x68, 0x69, 0x73, 0x69, 0x73, 0x61, 0x73, 0x74, 0x72, 0x69, 0x6e, 0x67}},
		},
	},
	{
		Query: "select length(compress(repeat('a', 1000)))",
		Expected: []sql.Row{
			{21},
		},
	},
	{
		Query: "select length(uncompress(compress(repeat('a', 1000))))",
		Expected: []sql.Row{
			{1000},
		},
	},
	{
		Query: "select uncompressed_length(compress(repeat('a', 1000)))",
		Expected: []sql.Row{
			{uint32(1000)},
		},
	},
	// date-related functions
	{
		Query:    "select day(0)",
		Expected: []sql.Row{{0}},
	},
	{
		Query:    "select day(false)",
		Expected: []sql.Row{{0}},
	},
	{
		Query:                 "select day(true)",
		Expected:              []sql.Row{{nil}},
		ExpectedWarning:       mysql.ERTruncatedWrongValue,
		ExpectedWarningsCount: 1,
	},
	{
		Query:    "select day('0000-00-00')",
		Expected: []sql.Row{{0}},
	},
	{
		Query:    "select day('0000-01-01')",
		Expected: []sql.Row{{1}},
	},
	{
		Query:                 "select dayname(0)",
		Expected:              []sql.Row{{nil}},
		ExpectedWarning:       mysql.ERTruncatedWrongValue,
		ExpectedWarningsCount: 1,
	},
	{
		Query:                 "select dayname(false)",
		Expected:              []sql.Row{{nil}},
		ExpectedWarning:       mysql.ERTruncatedWrongValue,
		ExpectedWarningsCount: 1,
	},
	{
		Query:                 "select dayname(true)",
		Expected:              []sql.Row{{nil}},
		ExpectedWarning:       mysql.ERTruncatedWrongValue,
		ExpectedWarningsCount: 1,
	},
	{
		Query:                 "select dayname('0000-00-00')",
		Expected:              []sql.Row{{nil}},
		ExpectedWarning:       mysql.ERTruncatedWrongValue,
		ExpectedWarningsCount: 1,
	},
	{
		Query: "select dayname('0000-01-01')",
		// This is Sunday in MySQL. It seems like Go's time library considers 0000-02-29 a valid date but MySQL does
		// not. This is why the days of the week are off. 0000 is not a real year anyway. This test is to make sure
		// 0000-01-01 is not interpreted as zero time
		Expected: []sql.Row{{"Saturday"}},
	},
	{
		Query:    "select dayname('2025-11-13')",
		Expected: []sql.Row{{"Thursday"}},
	},
	{
		Query:    "select dayofmonth(0)",
		Expected: []sql.Row{{0}},
	},
	{
		Query:    "select dayofmonth(false)",
		Expected: []sql.Row{{0}},
	},
	{
		Query:                 "select dayofmonth(true)",
		Expected:              []sql.Row{{nil}},
		ExpectedWarning:       mysql.ERTruncatedWrongValue,
		ExpectedWarningsCount: 1,
	},
	{
		Query:    "select dayofmonth('0000-00-00')",
		Expected: []sql.Row{{0}},
	},
	{
		Query:    "select dayofmonth('0000-01-01')",
		Expected: []sql.Row{{1}},
	},
	{
		Query:                 "select dayofweek(0)",
		Expected:              []sql.Row{{nil}},
		ExpectedWarning:       mysql.ERTruncatedWrongValue,
		ExpectedWarningsCount: 1,
	},
	{
		Query:                 "select dayofweek(false)",
		Expected:              []sql.Row{{nil}},
		ExpectedWarning:       mysql.ERTruncatedWrongValue,
		ExpectedWarningsCount: 1,
	},
	{
		Query:                 "select dayofweek(true)",
		Expected:              []sql.Row{{nil}},
		ExpectedWarning:       mysql.ERTruncatedWrongValue,
		ExpectedWarningsCount: 1,
	},
	{
		Query:                 "select dayofweek('0000-00-00')",
		Expected:              []sql.Row{{nil}},
		ExpectedWarning:       mysql.ERTruncatedWrongValue,
		ExpectedWarningsCount: 1,
	},
	{
		Query: "select dayofweek('0000-01-01')",
		// This is 1 (Sunday) in MySQL. It seems like Go's time library considers 0000-02-29 a valid date but MySQL does
		// not. This is why the days of the week are off. 0000 is not a real year anyway. This test is to make sure
		// 0000-01-01 is not interpreted as zero time
		Expected: []sql.Row{{7}},
	},
	{
		Query:    "select dayofweek('2025-11-13')",
		Expected: []sql.Row{{5}},
	},
	{
		Query:                 "select dayofyear(0)",
		Expected:              []sql.Row{{nil}},
		ExpectedWarning:       mysql.ERTruncatedWrongValue,
		ExpectedWarningsCount: 1,
	},
	{
		Query:                 "select dayofyear(false)",
		Expected:              []sql.Row{{nil}},
		ExpectedWarning:       mysql.ERTruncatedWrongValue,
		ExpectedWarningsCount: 1,
	},
	{
		Query:                 "select dayofyear(true)",
		Expected:              []sql.Row{{nil}},
		ExpectedWarning:       mysql.ERTruncatedWrongValue,
		ExpectedWarningsCount: 1,
	},
	{
		Query:                 "select dayofyear('0000-00-00')",
		Expected:              []sql.Row{{nil}},
		ExpectedWarning:       mysql.ERTruncatedWrongValue,
		ExpectedWarningsCount: 1,
	},
	{
		Query:    "select dayofyear('0000-01-01')",
		Expected: []sql.Row{{1}},
	},
	{
		Query:    "select month(0)",
		Expected: []sql.Row{{0}},
	},
	{
		Query:    "select month(false)",
		Expected: []sql.Row{{0}},
	},
	{
		Query:                 "select month(true)",
		Expected:              []sql.Row{{nil}},
		ExpectedWarning:       mysql.ERTruncatedWrongValue,
		ExpectedWarningsCount: 1,
	},
	{
		Query:    "select month('0000-00-00')",
		Expected: []sql.Row{{0}},
	},
	{
		Query:    "select month('0000-01-01')",
		Expected: []sql.Row{{1}},
	},
	{
		Query:    "select monthname(0)",
		Expected: []sql.Row{{nil}},
	},
	{
		Query:    "select monthname(false)",
		Expected: []sql.Row{{nil}},
	},
	{
		Query:                 "select monthname(true)",
		Expected:              []sql.Row{{nil}},
		ExpectedWarning:       mysql.ERTruncatedWrongValue,
		ExpectedWarningsCount: 1,
	},
	{
		Query:                 "select monthname('0000-00-00')",
		Expected:              []sql.Row{{nil}},
		ExpectedWarning:       mysql.ERTruncatedWrongValue,
		ExpectedWarningsCount: 1,
	},
	{
		Query:    "select monthname('0000-01-01')",
		Expected: []sql.Row{{"January"}},
	},
	{
		Query:                 "select week(0)",
		Expected:              []sql.Row{{nil}},
		ExpectedWarning:       mysql.ERTruncatedWrongValue,
		ExpectedWarningsCount: 1,
	},
	{
		Query:                 "select week(false)",
		Expected:              []sql.Row{{nil}},
		ExpectedWarning:       mysql.ERTruncatedWrongValue,
		ExpectedWarningsCount: 1,
	},
	{
		Query:                 "select week(true)",
		Expected:              []sql.Row{{nil}},
		ExpectedWarning:       mysql.ERTruncatedWrongValue,
		ExpectedWarningsCount: 1,
	},
	{
		Query:                 "select week('0000-00-00')",
		Expected:              []sql.Row{{nil}},
		ExpectedWarning:       mysql.ERTruncatedWrongValue,
		ExpectedWarningsCount: 1,
	},
	{
		Query:    "select week('0000-01-01')",
		Expected: []sql.Row{{1}},
	},
	{
		Query:    "select week('2023-01-01', 0), week('2023-01-01', 1), week('2023-01-01', 2), week('2023-01-01', 3)",
		Expected: []sql.Row{{1, 0, 1, 52}},
	},
	{
		Query:    "select week('2000-12-31', 4), week('2000-12-31', 5), week('2000-12-31', 6), week('2000-12-31', 7)",
		Expected: []sql.Row{{53, 52, 1, 52}},
	},
	{
		Query:    "select week('2024-12-30', 2), week('2024-12-30', 3), week('2000-01-01', 2), week('2000-01-01', 7)",
		Expected: []sql.Row{{52, 1, 52, 52}},
	},
	{
		Query:                 "select weekday(0)",
		Expected:              []sql.Row{{nil}},
		ExpectedWarning:       mysql.ERTruncatedWrongValue,
		ExpectedWarningsCount: 1,
	},
	{
		Query:                 "select weekday(false)",
		Expected:              []sql.Row{{nil}},
		ExpectedWarning:       mysql.ERTruncatedWrongValue,
		ExpectedWarningsCount: 1,
	},
	{
		Query:                 "select weekday(true)",
		Expected:              []sql.Row{{nil}},
		ExpectedWarning:       mysql.ERTruncatedWrongValue,
		ExpectedWarningsCount: 1,
	},
	{
		Query:                 "select weekday('0000-00-00')",
		Expected:              []sql.Row{{nil}},
		ExpectedWarning:       mysql.ERTruncatedWrongValue,
		ExpectedWarningsCount: 1,
	},
	{
		Query: "select weekday('0000-01-01')",
		// This is 6 (Sunday) in MySQL. It seems like Go's time library considers 0000-02-29 a valid date but MySQL does
		// not. This is why the days of the week are off. 0000 is not a real year anyway. This test is to make sure
		// 0000-01-01 is not interpreted as zero time
		Expected: []sql.Row{{5}},
	},
	{
		Query:    "select weekday('2025-11-13')",
		Expected: []sql.Row{{3}},
	},
	{
		Query:                 "select weekofyear(0)",
		Expected:              []sql.Row{{nil}},
		ExpectedWarning:       mysql.ERTruncatedWrongValue,
		ExpectedWarningsCount: 1,
	},
	{
		Query:                 "select weekofyear(false)",
		Expected:              []sql.Row{{nil}},
		ExpectedWarning:       mysql.ERTruncatedWrongValue,
		ExpectedWarningsCount: 1,
	},
	{
		Query:                 "select weekofyear(true)",
		Expected:              []sql.Row{{nil}},
		ExpectedWarning:       mysql.ERTruncatedWrongValue,
		ExpectedWarningsCount: 1,
	},
	{
		Query:                 "select weekofyear('0000-00-00')",
		Expected:              []sql.Row{{nil}},
		ExpectedWarning:       mysql.ERTruncatedWrongValue,
		ExpectedWarningsCount: 1,
	},
	{
		Query:    "select weekofyear('0000-01-01')",
		Expected: []sql.Row{{52}},
	},
	{
		Query:                 "select yearweek(0)",
		Expected:              []sql.Row{{nil}},
		ExpectedWarning:       mysql.ERTruncatedWrongValue,
		ExpectedWarningsCount: 1,
	},
	{
		Query:                 "select yearweek(false)",
		Expected:              []sql.Row{{nil}},
		ExpectedWarning:       mysql.ERTruncatedWrongValue,
		ExpectedWarningsCount: 1,
	},
	{
		Query:                 "select yearweek(true)",
		Expected:              []sql.Row{{nil}},
		ExpectedWarning:       mysql.ERTruncatedWrongValue,
		ExpectedWarningsCount: 1,
	},
	{
		Query:                 "select yearweek('0000-00-00')",
		Expected:              []sql.Row{{nil}},
		ExpectedWarning:       mysql.ERTruncatedWrongValue,
		ExpectedWarningsCount: 1,
	},
	{
		Query:    "select yearweek('0000-01-01')",
		Expected: []sql.Row{{1}},
	},
	{
		Query:    "select quarter(0)",
		Expected: []sql.Row{{0}},
	},
	{
		Query:    "select quarter(false)",
		Expected: []sql.Row{{0}},
	},
	{
		Query:                 "select quarter(true)",
		Expected:              []sql.Row{{nil}},
		ExpectedWarning:       mysql.ERTruncatedWrongValue,
		ExpectedWarningsCount: 1,
	},
	{
		Query:    "select quarter('0000-00-00')",
		Expected: []sql.Row{{0}},
	},
	{
		Query:    "select quarter('0000-01-01')",
		Expected: []sql.Row{{1}},
	},

	{
		Query:    "select date(NULL);",
		Expected: []sql.Row{{nil}},
	},
	{
		Query:                 "select date(false)",
		Expected:              []sql.Row{{nil}},
		ExpectedWarning:       mysql.ERTruncatedWrongValue,
		ExpectedWarningsCount: 1,
	},
	{
		Query:                 "select date(true)",
		Expected:              []sql.Row{{nil}},
		ExpectedWarning:       mysql.ERTruncatedWrongValue,
		ExpectedWarningsCount: 1,
	},
	{
		Query:                 "select date(0);",
		Expected:              []sql.Row{{nil}},
		ExpectedWarning:       mysql.ERTruncatedWrongValue,
		ExpectedWarningsCount: 1,
	},
	{
		Query: "select date(101);",
		Expected: []sql.Row{
			{time.Date(2000, 1, 1, 0, 0, 0, 0, time.UTC)},
		},
	},
	{
		Query: "select date(00000101);",
		Expected: []sql.Row{
			{time.Date(2000, 1, 1, 0, 0, 0, 0, time.UTC)},
		},
	},
	{
		Query: "select date(0.123456);",
		Expected: []sql.Row{
			{nil},
		},
		ExpectedWarning:       mysql.ERTruncatedWrongValue,
		ExpectedWarningsCount: 1,
	},
	{
		Query: "select date(20010000 + 0200 + 03);",
		Expected: []sql.Row{
			{time.Date(2001, 2, 3, 0, 0, 0, 0, time.UTC)},
		},
	},
	{
		Query: "select date(20010203);",
		Expected: []sql.Row{
			{time.Date(2001, 2, 3, 0, 0, 0, 0, time.UTC)},
		},
	},
	{
		Query: "select date(20010203123456);",
		Expected: []sql.Row{
			{time.Date(2001, 2, 3, 0, 0, 0, 0, time.UTC)},
		},
	},
	{
		Query: "select date(20010203123456.123456);",
		Expected: []sql.Row{
			{time.Date(2001, 2, 3, 0, 0, 0, 0, time.UTC)},
		},
	},
	{
		Query: "select date(1.0203e10);",
		Expected: []sql.Row{
			{time.Date(2001, 2, 3, 0, 0, 0, 0, time.UTC)},
		},
	},
	{
		Query: "select date(20010203000e-3);",
		Expected: []sql.Row{
			{time.Date(2001, 2, 3, 0, 0, 0, 0, time.UTC)},
		},
	},
	{
		Query: "select date(-1);",
		Expected: []sql.Row{
			{nil},
		},
		ExpectedWarningsCount: 1,
		ExpectedWarning:       mysql.ERTruncatedWrongValue,
	},
	{
		Query: "select date(-101);",
		Expected: []sql.Row{
			{nil},
		},
		ExpectedWarningsCount: 1,
		ExpectedWarning:       mysql.ERTruncatedWrongValue,
	},
	{
		Query: "select date(-20010203);",
		Expected: []sql.Row{
			{nil},
		},
		ExpectedWarningsCount: 1,
		ExpectedWarning:       mysql.ERTruncatedWrongValue,
	},
	{
		Query: "select date(-20010203.123456);",
		Expected: []sql.Row{
			{nil},
		},
		ExpectedWarningsCount: 1,
		ExpectedWarning:       mysql.ERTruncatedWrongValue,
	},
	{
		Query: "select date(cast(-20010203.123456 as decimal(10,6)));",
		Expected: []sql.Row{
			{nil},
		},
		ExpectedWarningsCount: 1,
		ExpectedWarning:       mysql.ERTruncatedWrongValue,
	},
	{
		Query: "select date('2001-02-03') + 20010203;",
		Expected: []sql.Row{
			{40020406},
		},
	},
	{
		Query: "select date('2001-02-03') - 123456;",
		Expected: []sql.Row{
			{19886747},
		},
	},
	{
		Query: "select date('2001-04-08') * 25;",
		Expected: []sql.Row{
			{500260200},
		},
	},
	{
		Query: "select date('2001-04-08') / 2;",
		Expected: []sql.Row{
			{"10005204.0000"},
		},
	},
	{
		Query: "select date('2001-04-08') % 2;",
		Expected: []sql.Row{
			{"0"},
		},
	},
	{
		Query: "select date('2001-04-08') & date('2020-01-02');",
		Expected: []sql.Row{
			{uint64(19927200)},
		},
	},
	{
		Query: "select date('2001-04-08') | date('2020-01-02');",
		Expected: []sql.Row{
			{uint64(20283310)},
		},
	},
	{
		Query: "select date('2001-04-08') > date('2020-01-02');",
		Expected: []sql.Row{
			{false},
		},
	},
	{
		Query: "select date('2001-04-08') < date('2020-01-02');",
		Expected: []sql.Row{
			{true},
		},
	},
	{
		Query: "select date('2001-04-08') = date('2020-01-02');",
		Expected: []sql.Row{
			{false},
		},
	},

	{
		Query: "select cast('2001-02-03 12:34:56.123456' as datetime(6)) + 20010203.654321;",
		Expected: []sql.Row{
			{"20010223133659.777777"},
		},
	},
	{
		Query: "select cast('2001-02-03' as datetime(6)) - 123456;",
		Expected: []sql.Row{
			{"20010202876544.000000"},
		},
	},
	{
		Query: "select cast('2001-04-08 12:34:56.123456' as datetime(6)) * 25;",
		Expected: []sql.Row{
			{"500260203086403.086400"},
		},
	},
	{
		Query: "select cast('2001-04-08 1:2:3.102030' as datetime(6)) / 2;",
		Expected: []sql.Row{
			{"10005204005101.5510150000"},
		},
	},
	{
		Query: "select cast('2001-04-08 12:34:56' as datetime(6)) % 2;",
		Expected: []sql.Row{
			{"0.000000"},
		},
	},
	{
		Query: "select cast('2001-04-08 12:34:56.123456' as datetime(6)) & cast('2001-01-02' as datetime(6));",
		Expected: []sql.Row{
			{uint64(20005974738944)},
		},
	},
	{
		Query: "select cast('2001-04-08 12:34:56.123456' as datetime(6)) | cast('2001-01-02' as datetime(6));",
		Expected: []sql.Row{
			{uint64(20014535384512)},
		},
	},
	{
		Query: "select cast('2001-04-08 12:34:56.123456' as datetime(6)) > cast('2001-01-02' as datetime(6));",
		Expected: []sql.Row{
			{true},
		},
	},
	{
		Query: "select cast('2001-04-08 12:34:56.123456' as datetime(6)) < cast('2001-01-02' as datetime(6));",
		Expected: []sql.Row{
			{false},
		},
	},
	{
		Query: "select cast('2001-04-08 12:34:56.123456' as datetime(6)) = cast('2001-01-02' as datetime(6));",
		Expected: []sql.Row{
			{false},
		},
	},

	{
		Query:                           "select date('');",
		Expected:                        []sql.Row{{nil}},
		ExpectedWarningsCount:           1,
		ExpectedWarning:                 mysql.ERTruncatedWrongValue,
		ExpectedWarningMessageSubstring: "Incorrect date value",
	},
	{
		Query:    "select date('bad time');",
		Expected: []sql.Row{{nil}},
	},
	{
		Query:                           "select date('0000-00-00');",
		Expected:                        []sql.Row{{nil}},
		ExpectedWarning:                 mysql.ERTruncatedWrongValue,
		ExpectedWarningsCount:           1,
		ExpectedWarningMessageSubstring: "Incorrect date value",
	},
	{
		Query:                           "select date('000000-0000-0000');",
		Expected:                        []sql.Row{{nil}},
		ExpectedWarning:                 mysql.ERTruncatedWrongValue,
		ExpectedWarningsCount:           1,
		ExpectedWarningMessageSubstring: "Incorrect date value",
	},
	{
		Query:                           "select date('0000-00-00 00:00:00.000000');",
		Expected:                        []sql.Row{{nil}},
		ExpectedWarning:                 mysql.ERTruncatedWrongValue,
		ExpectedWarningsCount:           1,
		ExpectedWarningMessageSubstring: "Incorrect date value",
	},
	{
		Query:                           "select date('2000');",
		Expected:                        []sql.Row{{nil}},
		ExpectedWarningsCount:           1,
		ExpectedWarning:                 mysql.ERTruncatedWrongValue,
		ExpectedWarningMessageSubstring: "Incorrect date value",
	},
	{
		Query:                           "select date('2000-');",
		Expected:                        []sql.Row{{nil}},
		ExpectedWarningsCount:           1,
		ExpectedWarning:                 mysql.ERTruncatedWrongValue,
		ExpectedWarningMessageSubstring: "Incorrect date value",
	},
	{
		Query:                           "select date('2000-01');",
		Expected:                        []sql.Row{{nil}},
		ExpectedWarningsCount:           1,
		ExpectedWarning:                 mysql.ERTruncatedWrongValue,
		ExpectedWarningMessageSubstring: "Incorrect date value",
	},
	{
		Query:                           "select date('2000-01-');",
		Expected:                        []sql.Row{{nil}},
		ExpectedWarningsCount:           1,
		ExpectedWarning:                 mysql.ERTruncatedWrongValue,
		ExpectedWarningMessageSubstring: "Incorrect date value",
	},

	// Zero for individual portions of date
	// The result here depends on NO_ZERO_IN_DATE sql_mode
	{
		// Zero year is always valid
		Query: "select date('0000-01-02');",
		Expected: []sql.Row{
			{time.Date(0000, 01, 02, 0, 0, 0, 0, time.UTC)},
		},
	},
	{
		Query: "select date('1234-00-02');",
		Expected: []sql.Row{
			{nil},
		},
		ExpectedWarningsCount:           1,
		ExpectedWarning:                 mysql.ERTruncatedWrongValue,
		ExpectedWarningMessageSubstring: "Incorrect date value",
	},
	{
		Query: "select date('1234-01-00');",
		Expected: []sql.Row{
			{nil},
		},
		ExpectedWarningsCount:           1,
		ExpectedWarning:                 mysql.ERTruncatedWrongValue,
		ExpectedWarningMessageSubstring: "Incorrect date value",
	},

	// weirdly formatted
	{
		// leading 0s
		Query: "select date('0002001-00012-00023');",
		Expected: []sql.Row{
			{time.Date(2001, 12, 23, 0, 0, 0, 0, time.UTC)},
		},
	},
	{
		// leading and trailing whitespace
		Query: "select date('\n\t   2001-12-23\n\t    ');",
		Expected: []sql.Row{
			{time.Date(2001, 12, 23, 0, 0, 0, 0, time.UTC)},
		},
		ExpectedWarningsCount: 1,
		ExpectedWarning:       4096,
	},
	{
		// whitespaces inside are invalid
		Query: "select date('2001 - 12 - 23');",
		Expected: []sql.Row{
			{nil},
		},
		ExpectedWarningsCount: 1,
		ExpectedWarning:       mysql.ERTruncatedWrongValue,
	},
	{
		// leading invalid characters
		Query: "select date('thisisinvalid2001-12-23');",
		Expected: []sql.Row{
			{nil},
		},
		ExpectedWarningsCount: 1,
		ExpectedWarning:       mysql.ERTruncatedWrongValue,
	},
	{
		// trailing invalid characters
		Query: "select date('2001-12-23abc');",
		Expected: []sql.Row{
			{time.Date(2001, 12, 23, 0, 0, 0, 0, time.UTC)},
		},
		ExpectedWarningsCount: 1,
		ExpectedWarning:       mysql.ERTruncatedWrongValue,
	},

	// boundaries
	{
		Query: "select date('0000-01-01')",
		Expected: []sql.Row{
			{time.Date(0000, 1, 1, 0, 0, 0, 0, time.UTC)},
		},
	},
	{
		Query: "select date('9999-12-31');",
		Expected: []sql.Row{
			{time.Date(9999, 12, 31, 0, 0, 0, 0, time.UTC)},
		},
	},
	{
		Query:                 "select date('9999-12-32')",
		Expected:              []sql.Row{{nil}},
		ExpectedWarningsCount: 1,
		ExpectedWarning:       mysql.ERTruncatedWrongValue,
	},
	{
		Query:                 "select date('9999-13-31')",
		Expected:              []sql.Row{{nil}},
		ExpectedWarningsCount: 1,
		ExpectedWarning:       mysql.ERTruncatedWrongValue,
	},
	{
		Query:                 "select date('99999-13-31')",
		Expected:              []sql.Row{{nil}},
		ExpectedWarningsCount: 1,
		ExpectedWarning:       mysql.ERTruncatedWrongValue,
	},

	// string conversions that produce some value
	{
		Query: "select date('1-2-3')",
		Expected: []sql.Row{
			{time.Date(1, 2, 3, 0, 0, 0, 0, time.UTC)},
		},
	},
	{
		Query: "select date('01-02-03')",
		Expected: []sql.Row{
			{time.Date(2001, 2, 3, 0, 0, 0, 0, time.UTC)},
		},
	},
	{
		Query: "select date('2001-02-03');",
		Expected: []sql.Row{
			{time.Date(2001, 2, 3, 0, 0, 0, 0, time.UTC)},
		},
	},
	{
		Query: "select date('2001-02-03 ');",
		Expected: []sql.Row{
			{time.Date(2001, 2, 3, 0, 0, 0, 0, time.UTC)},
		},
		ExpectedWarningsCount: 1,
		ExpectedWarning:       4096,
	},
	{
		Query: "select date('2001-02-03 12');",
		Expected: []sql.Row{
			{time.Date(2001, 2, 3, 0, 0, 0, 0, time.UTC)},
		},
	},
	{
		Query: "select date('2001-02-03 12:');",
		Expected: []sql.Row{
			{time.Date(2001, 2, 3, 0, 0, 0, 0, time.UTC)},
		},
	},
	{
		Query: "select date('2001-02-03 12:34');",
		Expected: []sql.Row{
			{time.Date(2001, 2, 3, 0, 0, 0, 0, time.UTC)},
		},
	},
	{
		Query: "select date('2001-02-03 12:34:');",
		Expected: []sql.Row{
			{time.Date(2001, 2, 3, 0, 0, 0, 0, time.UTC)},
		},
	},
	{
		Query: "select date('2001-02-03 12:34:56');",
		Expected: []sql.Row{
			{time.Date(2001, 2, 3, 0, 0, 0, 0, time.UTC)},
		},
	},
	{
		Query: "select date('2001-02-03 12:34:56.');",
		Expected: []sql.Row{
			{time.Date(2001, 2, 3, 0, 0, 0, 0, time.UTC)},
		},
	},
	{
		Query: "select date('2001-02-03 12:34:56.123');",
		Expected: []sql.Row{
			{time.Date(2001, 2, 3, 0, 0, 0, 0, time.UTC)},
		},
	},
	{
		Query: "select date('2001-02-03 12:34:56.123456');",
		Expected: []sql.Row{
			{time.Date(2001, 2, 3, 0, 0, 0, 0, time.UTC)},
		},
	},
	// rounding
	{
		Query: "select date('2001-02-03 23:59:59.9999999');",
		Expected: []sql.Row{
			{time.Date(2001, 2, 4, 0, 0, 0, 0, time.UTC)},
		},
	},
	{
		Query: "select date('2001-02-28 23:59:59.9999999');",
		Expected: []sql.Row{
			{time.Date(2001, 3, 1, 0, 0, 0, 0, time.UTC)},
		},
	},
	{
		Query: "select date('2001-12-31 23:59:59.9999999');",
		Expected: []sql.Row{
			{time.Date(2002, 1, 1, 0, 0, 0, 0, time.UTC)},
		},
	},

	{
		Query: "select date('20010203');",
		Expected: []sql.Row{
			{time.Date(2001, 2, 3, 0, 0, 0, 0, time.UTC)},
		},
	},
	{
		Query: "select date('20010203123456');",
		Expected: []sql.Row{
			{time.Date(2001, 2, 3, 0, 0, 0, 0, time.UTC)},
		},
	},
	{
		Query: "select date('20010203123456.123456');",
		Expected: []sql.Row{
			{time.Date(2001, 2, 3, 0, 0, 0, 0, time.UTC)},
		},
	},
	{
		Query: "select date('20010203asdf');",
		Expected: []sql.Row{
			{nil},
		},
		ExpectedWarningsCount: 1,
		ExpectedWarning:       mysql.ERTruncatedWrongValue,
	},
	{
		Query: "select date('20101');",
		Expected: []sql.Row{
			{time.Date(2020, 10, 1, 0, 0, 0, 0, time.UTC)},
		},
	},
	{
		// https://github.com/dolthub/dolt/issues/10278
		Query: "select date('10203');",
		Expected: []sql.Row{
			{nil},
		},
		ExpectedWarningsCount: 1,
		ExpectedWarning:       mysql.ERTruncatedWrongValue,
	},
	{
		Query: "select date('010203');",
		Expected: []sql.Row{
			{time.Date(2001, 2, 3, 0, 0, 0, 0, time.UTC)},
		},
	},
	{
		// https://github.com/dolthub/dolt/issues/10278
		Query: "select date('0010203');",
		Expected: []sql.Row{
			{time.Date(2000, 10, 20, 0, 0, 0, 0, time.UTC)},
		},
	},
	{
		// https://github.com/dolthub/dolt/issues/10278
		Query: "select date('00010203');",
		Expected: []sql.Row{
			{time.Date(0001, 2, 3, 0, 0, 0, 0, time.UTC)},
		},
	},

	{
		Query:       "select cast(123 as decimal(66, 0));",
		ExpectedErr: sql.ErrTooBigPrecision,
	},
	{
		Query:       "select cast(123 as decimal(0, 31));",
		ExpectedErr: sql.ErrTooBigScale,
	},
	{
		Query:       "select cast(123 as datetime(7));",
		ExpectedErr: sql.ErrTooBigPrecision,
	},
	{
		Query:       "select cast(123 as time(7));",
		ExpectedErr: sql.ErrTooBigPrecision,
	},

	{
		Query:    "select extract(day from 0)",
		Expected: []sql.Row{{0}},
	},
	{
		Query:    "select extract(day from false)",
		Expected: []sql.Row{{0}},
	},
	{
		Query:                 "select extract(day from true)",
		Expected:              []sql.Row{{nil}},
		ExpectedWarning:       mysql.ERTruncatedWrongValue,
		ExpectedWarningsCount: 1,
	},
	{
		Query: "select extract(week from 0)",
		// This is 613566757 in MySQL but that value seems related to this bug https://bugs.mysql.com/bug.php?id=71414&files=1
		Expected: []sql.Row{{1}},
	},
	{
		Query: "select extract(week from false)",
		// This is 613566757 in MySQL but that value seems related to this bug https://bugs.mysql.com/bug.php?id=71414&files=1
		Expected: []sql.Row{{1}},
	},
	{
		Query:                 "select extract(week from true)",
		Expected:              []sql.Row{{nil}},
		ExpectedWarning:       mysql.ERTruncatedWrongValue,
		ExpectedWarningsCount: 1,
	},
	{
		Query:    "select extract(month from 0)",
		Expected: []sql.Row{{0}},
	},
	{
		Query:    "select extract(month from false)",
		Expected: []sql.Row{{0}},
	},
	{
		Query:                 "select extract(month from true)",
		Expected:              []sql.Row{{nil}},
		ExpectedWarning:       mysql.ERTruncatedWrongValue,
		ExpectedWarningsCount: 1,
	},
	{
		Query:    "select extract(quarter from 0)",
		Expected: []sql.Row{{0}},
	},
	{
		Query:    "select extract(quarter from false)",
		Expected: []sql.Row{{0}},
	},
	{
		Query:                 "select extract(quarter from true)",
		Expected:              []sql.Row{{nil}},
		ExpectedWarning:       mysql.ERTruncatedWrongValue,
		ExpectedWarningsCount: 1,
	},
	{
		Query:    "select extract(year from 0)",
		Expected: []sql.Row{{0}},
	},
	{
		Query:    "select extract(year from false)",
		Expected: []sql.Row{{0}},
	},
	{
		Query:                 "select extract(year from true)",
		Expected:              []sql.Row{{nil}},
		ExpectedWarning:       mysql.ERTruncatedWrongValue,
		ExpectedWarningsCount: 1,
	},
	{
		Query:    "select extract(year_month from 0)",
		Expected: []sql.Row{{0}},
	},
	{
		Query:    "select extract(year_month from false)",
		Expected: []sql.Row{{0}},
	},
	{
		Query:                 "select extract(year_month from true)",
		Expected:              []sql.Row{{nil}},
		ExpectedWarning:       mysql.ERTruncatedWrongValue,
		ExpectedWarningsCount: 1,
	},
	{
		Query:    "select extract(day_microsecond from 0)",
		Expected: []sql.Row{{0}},
	},
	{
		Query:    "select extract(day_microsecond from false)",
		Expected: []sql.Row{{0}},
	},
	{
		// https://github.com/dolthub/dolt/issues/10087
		Skip:     true,
		Query:    "select extract(day_microsecond from true)",
		Expected: []sql.Row{{1000000}},
	},
	{
		Query:    "select extract(day_second from 0)",
		Expected: []sql.Row{{0}},
	},
	{
		Query:    "select extract(day_second from false)",
		Expected: []sql.Row{{0}},
	},
	{
		// https://github.com/dolthub/dolt/issues/10087
		Skip:     true,
		Query:    "select extract(day_second from true)",
		Expected: []sql.Row{{1}},
	},
	{
		Query:    "select extract(day_minute from 0)",
		Expected: []sql.Row{{0}},
	},
	{
		Query:    "select extract(day_minute from false)",
		Expected: []sql.Row{{0}},
	},
	{
		// https://github.com/dolthub/dolt/issues/10087
		Skip:     true,
		Query:    "select extract(day_minute from true)",
		Expected: []sql.Row{{0}},
	},
	{
		Query:    "select extract(day_hour from 0)",
		Expected: []sql.Row{{0}},
	},
	{
		Query:    "select extract(day_hour from false)",
		Expected: []sql.Row{{0}},
	},
	{
		// https://github.com/dolthub/dolt/issues/10087
		Skip:     true,
		Query:    "select extract(day_hour from true)",
		Expected: []sql.Row{{0}},
	},
	{
		Query:    "select extract(second_microsecond from 0)",
		Expected: []sql.Row{{0}},
	},
	{
		Query:    "select extract(second_microsecond from false)",
		Expected: []sql.Row{{0}},
	},
	{
		// https://github.com/dolthub/dolt/issues/10087
		Skip:     true,
		Query:    "select extract(second_microsecond from true)",
		Expected: []sql.Row{{1000000}},
	},
	{
		Query:    "select extract(minute_microsecond from 0)",
		Expected: []sql.Row{{0}},
	},
	{
		Query:    "select extract(minute_microsecond from false)",
		Expected: []sql.Row{{0}},
	},
	{
		// https://github.com/dolthub/dolt/issues/10087
		Skip:     true,
		Query:    "select extract(minute_microsecond from true)",
		Expected: []sql.Row{{1000000}},
	},
	{
		Query:    "select extract(minute_second from 0)",
		Expected: []sql.Row{{0}},
	},
	{
		Query:    "select extract(minute_second from false)",
		Expected: []sql.Row{{0}},
	},
	{
		// https://github.com/dolthub/dolt/issues/10087
		Skip:     true,
		Query:    "select extract(minute_second from true)",
		Expected: []sql.Row{{1}},
	},
	{
		Query:    "select extract(hour_microsecond from 0)",
		Expected: []sql.Row{{0}},
	},
	{
		Query:    "select extract(hour_microsecond from false)",
		Expected: []sql.Row{{0}},
	},
	{
		// https://github.com/dolthub/dolt/issues/10087
		Skip:     true,
		Query:    "select extract(hour_microsecond from true)",
		Expected: []sql.Row{{1000000}},
	},
	{
		Query:    "select extract(hour_second from 0)",
		Expected: []sql.Row{{0}},
	},
	{
		Query:    "select extract(hour_second from false)",
		Expected: []sql.Row{{0}},
	},
	{
		// https://github.com/dolthub/dolt/issues/10087
		Skip:     true,
		Query:    "select extract(hour_second from true)",
		Expected: []sql.Row{{1}},
	},
	{
		Query:    "select extract(hour_minute from 0)",
		Expected: []sql.Row{{0}},
	},
	{
		Query:    "select extract(hour_minute from false)",
		Expected: []sql.Row{{0}},
	},
	{
		// https://github.com/dolthub/dolt/issues/10087
		Skip:     true,
		Query:    "select extract(hour_minute from true)",
		Expected: []sql.Row{{0}},
	},
	{
		Query:    "select extract(microsecond from 0)",
		Expected: []sql.Row{{0}},
	},
	{
		Query:    "select extract(microsecond from false)",
		Expected: []sql.Row{{0}},
	},
	{
		// https://github.com/dolthub/dolt/issues/10087
		Skip:     true,
		Query:    "select extract(microsecond from true)",
		Expected: []sql.Row{{0}},
	},
	{
		Query:    "select extract(second from 0)",
		Expected: []sql.Row{{0}},
	},
	{
		Query:    "select extract(second from false)",
		Expected: []sql.Row{{0}},
	},
	{
		// https://github.com/dolthub/dolt/issues/10087
		Skip:     true,
		Query:    "select extract(second from true)",
		Expected: []sql.Row{{1}},
	},
	{
		Query:    "select extract(minute from 0)",
		Expected: []sql.Row{{0}},
	},
	{
		Query:    "select extract(minute from false)",
		Expected: []sql.Row{{0}},
	},
	{
		// https://github.com/dolthub/dolt/issues/10087
		Skip:     true,
		Query:    "select extract(minute from true)",
		Expected: []sql.Row{{0}},
	},
	{
		Query:    "select extract(hour from 0)",
		Expected: []sql.Row{{0}},
	},
	{
		Query:    "select extract(hour from false)",
		Expected: []sql.Row{{0}},
	},
	{
		// https://github.com/dolthub/dolt/issues/10087
		Skip:     true,
		Query:    "select extract(hour from true)",
		Expected: []sql.Row{{0}},
	},
	{
		Query:    `SELECT SOUNDEX('é')`,
		Expected: []sql.Row{{"é000"}},
	},
	{
		Query:    `SELECT FIRST_VALUE(SOUNDEX('é')) OVER () AS actual FROM (SELECT 1 AS z) q`,
		Expected: []sql.Row{{"é000"}},
	},
	// https://github.com/dolthub/dolt/issues/11595
	{
		Query:    "SELECT MAKEDATE(2021, 31)",
		Expected: []sql.Row{{time.Date(2021, time.January, 31, 0, 0, 0, 0, time.UTC)}},
	},
	{
		Query:    "SELECT MAKEDATE(2021, 32)",
		Expected: []sql.Row{{time.Date(2021, time.February, 1, 0, 0, 0, 0, time.UTC)}},
	},
	{
		Query:    "SELECT MAKEDATE(2021, 0)",
		Expected: []sql.Row{{nil}},
	},
	{
		Query:    "SELECT MAKEDATE(2020, 366)",
		Expected: []sql.Row{{time.Date(2020, time.December, 31, 0, 0, 0, 0, time.UTC)}},
	},
	{
		Query:    "SELECT MAKEDATE(03, 1)",
		Expected: []sql.Row{{time.Date(2003, time.January, 1, 0, 0, 0, 0, time.UTC)}},
	},
	{
		Query:    "SELECT DATE_SUB(MAKEDATE(YEAR('2024-05-10'), 1), INTERVAL 1 DAY)",
		Expected: []sql.Row{{time.Date(2023, time.December, 31, 0, 0, 0, 0, time.UTC)}},
	},
	{
		Query:    "SELECT DATE_SUB(MAKEDATE(YEAR(event.start_date), 1), INTERVAL 1 DAY) FROM (SELECT DATE('2024-05-10') AS start_date) event",
		Expected: []sql.Row{{time.Date(2023, time.December, 31, 0, 0, 0, 0, time.UTC)}},
	},
	// https://github.com/dolthub/dolt/issues/11380
	{
		Query:    `SELECT HEX(RPAD('é', 1, 'x'))`,
		Expected: []sql.Row{{"C3A9"}},
	},
	{
		Query:    `SELECT CHAR_LENGTH(RPAD('é', 7, 'ab'))`,
		Expected: []sql.Row{{int32(7)}},
	},
	{
		Query:    `SELECT RPAD('é', 7, 'ab')`,
		Expected: []sql.Row{{"éababab"}},
	},
	{
		Query:    `SELECT RPAD('é', 7, 'é')`,
		Expected: []sql.Row{{"ééééééé"}},
	},
	{
		Query:    `SELECT HEX(LPAD('é', 1, 'x'))`,
		Expected: []sql.Row{{"C3A9"}},
	},
	{
		Query:    `SELECT CHAR_LENGTH(LPAD('é', 7, 'ab'))`,
		Expected: []sql.Row{{int32(7)}},
	},
	{
		Query:    `SELECT LPAD('é', 7, 'ab')`,
		Expected: []sql.Row{{"abababé"}},
	},
	{
		Query:    `SELECT LPAD('é', 7, 'é')`,
		Expected: []sql.Row{{"ééééééé"}},
	},
	{
		Query:    `SELECT RPAD('é', -1, 'x')`,
		Expected: []sql.Row{{nil}},
	},
	{
		Query:    `SELECT LPAD('é', -1, 'x')`,
		Expected: []sql.Row{{nil}},
	},
	{
		Query:    `SELECT RPAD('é', 0, 'x')`,
		Expected: []sql.Row{{""}},
	},
	{
		Query:    `SELECT LPAD('é', 0, 'x')`,
		Expected: []sql.Row{{""}},
	},
	{
		Query:    `SELECT RPAD('hé', 6, '👍')`,
		Expected: []sql.Row{{"hé👍👍👍👍"}},
	},
	{
		Query:    `SELECT LPAD('hé', 6, '👍')`,
		Expected: []sql.Row{{"👍👍👍👍hé"}},
	},
	{
		Query:    `SELECT COLLATION(RPAD(_latin1'a', 3, _utf8mb4'b')), COERCIBILITY(RPAD(_latin1'a', 3, _utf8mb4'b'))`,
		Expected: []sql.Row{{"latin1_swedish_ci", uint64(4)}},
	},
	{
		Query:    `SELECT COLLATION(LPAD(_latin1'a', 3, _utf8mb4'b')), COERCIBILITY(LPAD(_latin1'a', 3, _utf8mb4'b'))`,
		Expected: []sql.Row{{"latin1_swedish_ci", uint64(4)}},
	},
	{
		Query:    `SELECT RPAD(LPAD(_latin1'a', 3, 'x'), 5, 'y')`,
		Expected: []sql.Row{{"xxayy"}},
	},
	{
		Query:    `SELECT COLLATION(RPAD(LPAD(_latin1'a', 3, 'x'), 5, 'y')), COERCIBILITY(RPAD(LPAD(_latin1'a', 3, 'x'), 5, 'y'))`,
		Expected: []sql.Row{{"latin1_swedish_ci", uint64(4)}},
	},
	{
		Query:    `SELECT LPAD('foo', 6, (SELECT 'ab'))`,
		Expected: []sql.Row{{"abafoo"}},
	},
	{
		Query:    `SELECT RPAD((SELECT 'hello'), 8, '!')`,
		Expected: []sql.Row{{"hello!!!"}},
	},
	{
		Query:    `SELECT COLLATION(LPAD(CONCAT(_latin1'a', _latin1'b'), 5, 'c')), COERCIBILITY(LPAD(CONCAT(_latin1'a', _latin1'b'), 5, 'c'))`,
		Expected: []sql.Row{{"latin1_swedish_ci", uint64(4)}},
	},
	{
		Query:    `SELECT LPAD(_latin1'a', 3, _utf8mb4'é')`,
		Expected: []sql.Row{{"ééa"}},
	},
	{
		Query:    `SELECT RPAD(_latin1'a', 3, _utf8mb4'é')`,
		Expected: []sql.Row{{"aéé"}},
	},
	{
		Query:       `SELECT LPAD(_latin1'a', 3, _utf8mb4'👍')`,
		ExpectedErr: sql.ErrCannotConvertString,
	},
	{
		Query:       `SELECT RPAD(_latin1'a', 3, _utf8mb4'👍')`,
		ExpectedErr: sql.ErrCannotConvertString,
	},
	// https://github.com/dolthub/dolt/issues/11917
	{
		Query:    "SELECT UNIX_TIMESTAMP(IFNULL(SIN(WEEKDAY(UUID())), (SELECT 1)));",
		Expected: []sql.Row{{int64(0)}},
	},
	{
		Query:    "SELECT UNIX_TIMESTAMP((SELECT 1));",
		Expected: []sql.Row{{int64(0)}},
	},
	{
		Query:    "SELECT UNIX_TIMESTAMP((SELECT NULL));",
		Expected: []sql.Row{{nil}},
	},
	{
		Query:    "SELECT UNIX_TIMESTAMP((SELECT 1 FROM (SELECT 1) t WHERE 1=0));",
		Expected: []sql.Row{{nil}},
	},
	{
		Query:    "SELECT UNIX_TIMESTAMP(NULLIF((SELECT 1), 1));",
		Expected: []sql.Row{{nil}},
	},
	{
		Query:    "SELECT UNIX_TIMESTAMP(COALESCE((SELECT NULL), (SELECT 1)));",
		Expected: []sql.Row{{int64(0)}},
	},
	{
		Query:       "SELECT UNIX_TIMESTAMP((SELECT 1 UNION ALL SELECT 2));",
		ExpectedErr: sql.ErrExpectedSingleRow,
	},
	// https://github.com/dolthub/go-mysql-server/issues/3988
	{
		Query:    "SELECT SIGN(0.3), SIGN(-0.3), SIGN(0.49), SIGN(-0.49), SIGN(0.0001), SIGN(-0.0001)",
		Expected: []sql.Row{{int8(1), int8(-1), int8(1), int8(-1), int8(1), int8(-1)}},
	},
	{
		Query:    "SELECT SIGN(0.3e0), SIGN(-0.3e0), SIGN(1e-5), SIGN(-1e-5)",
		Expected: []sql.Row{{int8(1), int8(-1), int8(1), int8(-1)}},
	},
	{
		Query:    "SELECT SIGN(' 0.3'), SIGN('  -0.3')",
		Expected: []sql.Row{{int8(1), int8(-1)}},
	},
	{
		Dialect:  "mysql",
		Query:    "SELECT SIGN('\\t+0.3'), SIGN('\\n-0.3'), SIGN('\\r+0.3'), SIGN(CONCAT(CHAR(11), '-0.3')), SIGN(CONCAT(CHAR(12), '+0.3'))",
		Expected: []sql.Row{{int8(1), int8(-1), int8(1), int8(-1), int8(1)}},
	},
	{
		Query:    "SELECT SIGN('+0.3'), SIGN('+.5'), SIGN('-.5'), SIGN('+1'), SIGN('-1'), SIGN('5 ')",
		Expected: []sql.Row{{int8(1), int8(1), int8(-1), int8(1), int8(-1), int8(1)}},
	},
	{
		Dialect:               "mysql",
		Query:                 "SELECT SIGN('0.3abc'), SIGN('-0.3xyz'), SIGN('+1z1Xaoebu')",
		Expected:              []sql.Row{{int8(1), int8(-1), int8(1)}},
		ExpectedWarning:       mysql.ERTruncatedWrongValue,
		ExpectedWarningsCount: 3,
	},
	{
		Query:    "SELECT SIGN(0), SIGN(0.0), SIGN(-0.0), SIGN(0e0), SIGN(CAST(0 AS DECIMAL)), SIGN('0'), SIGN(' 0'), SIGN('-0.0'), SIGN('+0'), SIGN('+0.0')",
		Expected: []sql.Row{{int8(0), int8(0), int8(0), int8(0), int8(0), int8(0), int8(0), int8(0), int8(0), int8(0)}},
	},
	{
		Dialect:  "mysql",
		Query:    "SELECT SIGN(''), SIGN('   ')",
		Expected: []sql.Row{{int8(0), int8(0)}},
	},
	{
		Dialect:               "mysql",
		Query:                 "SELECT SIGN('abc'), SIGN('- 0.3'), SIGN('+ 0.3'), SIGN(' - 5'), SIGN('+-1')",
		Expected:              []sql.Row{{int8(0), int8(0), int8(0), int8(0), int8(0)}},
		ExpectedWarning:       mysql.ERTruncatedWrongValue,
		ExpectedWarningsCount: 5,
	},
	{
		Query:    "SELECT SIGN(NULL)",
		Expected: []sql.Row{{nil}},
	},
	{
		Dialect:  "mysql",
		Query:    "SELECT SIGN(_binary'0.3'), SIGN(_binary'-0.3'), SIGN(_binary'0'), SIGN(TIME '01:00:00'), SIGN(TIME '-01:00:00'), SIGN(TIME '00:00:00')",
		Expected: []sql.Row{{int8(1), int8(-1), int8(0), int8(1), int8(-1), int8(0)}},
	},
	{
		Query:    "SELECT id, SIGN(f), SIGN(d) FROM (SELECT 1 AS id, 0.3e0 AS f, CAST(0.3 AS DECIMAL(10, 4)) AS d UNION ALL SELECT 2, -0.3e0, CAST(-0.3 AS DECIMAL(10, 4)) UNION ALL SELECT 3, 0.0001e0, CAST(0.0001 AS DECIMAL(10, 4)) UNION ALL SELECT 4, -0.0001e0, CAST(-0.0001 AS DECIMAL(10, 4))) t ORDER BY id",
		Expected: []sql.Row{{1, int8(1), int8(1)}, {2, int8(-1), int8(-1)}, {3, int8(1), int8(1)}, {4, int8(-1), int8(-1)}},
	},
	// https://github.com/dolthub/go-mysql-server/issues/4050
	{
		Query:    `SELECT INSERT('héllo', 2, 1, 'X')`,
		Expected: []sql.Row{{"hXllo"}},
	},
	{
		Query:    `SELECT INSERT('日本語テキスト', 3, 2, 'ab')`,
		Expected: []sql.Row{{"日本abキスト"}},
	},
	{
		Dialect:  "mysql",
		Query:    `SELECT INSERT(_binary 'héllo', 2, 1, 'X')`,
		Expected: []sql.Row{{string([]byte{'h', 'X', 0xa9, 'l', 'l', 'o'})}},
	},
	{
		Dialect:  "mysql",
		Query:    `SELECT INSERT(_binary 'héllo', 2, 2, 'X')`,
		Expected: []sql.Row{{"hXllo"}},
	},
	{
		Dialect:  "mysql",
		Query:    `SELECT COLLATION(INSERT(_latin1'a', 1, 1, _latin1'a')), COERCIBILITY(INSERT(_latin1'a', 1, 1, _latin1'a'))`,
		Expected: []sql.Row{{"latin1_swedish_ci", uint64(4)}},
	},
	{
		Dialect:  "mysql",
		Query:    `SELECT COLLATION(INSERT(_latin1'b', 1, 1, _binary'x')), COERCIBILITY(INSERT(_latin1'b', 1, 1, _binary'x'))`,
		Expected: []sql.Row{{"latin1_swedish_ci", uint64(4)}},
	},
	{
		Dialect:  "mysql",
		Query:    `SELECT COLLATION(INSERT(_binary'b', 1, 1, 'x')), COERCIBILITY(INSERT(_binary'b', 1, 1, 'x'))`,
		Expected: []sql.Row{{"binary", uint64(4)}},
	},
	{
		Query:    `SELECT INSERT('a🔥b', 2, 1, 'X')`,
		Expected: []sql.Row{{"aXb"}},
	},
	{
		Dialect:  "mysql",
		Query:    `SELECT CAST('9223372036854775807' AS JSON) < CAST('9223372036854775808.0' AS JSON), CAST('9223372036854775807' AS JSON) = CAST('9223372036854775808.0' AS JSON)`,
		Expected: []sql.Row{{true, false}},
	},
	{
		Dialect:  "mysql",
		Query:    `SELECT CAST('18446744073709551615' AS JSON) < CAST('18446744073709551616.0' AS JSON), CAST('18446744073709551615' AS JSON) = CAST('18446744073709551616.0' AS JSON)`,
		Expected: []sql.Row{{true, false}},
	},
}
