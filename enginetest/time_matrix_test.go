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

package enginetest_test

import (
	"fmt"
	"os"
	"strings"
	"testing"

	"github.com/stretchr/testify/require"

	"github.com/dolthub/go-mysql-server/enginetest"
	"github.com/dolthub/go-mysql-server/enginetest/setup"
	"github.com/dolthub/go-mysql-server/sql"
)

// timeMatrixRow holds pure MySQL 8.4 ground-truth wire results for a single input across all 8 TIME functions.
type timeMatrixRow struct {
	expr    string
	hour    string
	min     string
	sec     string
	micro   string
	toSec   string
	timeFmt string
	cast6   string
	cast0   string
}

type timeMatrixCmpRow struct {
	query    string
	expected string
}

// timeMatrixKnownDiff records a query whose current GMS output differs from MySQL 8.4.
// When fixing a bug, flip skip to false (or delete the entry); TestTimeMatrix will also fail loudly
// if a skipped query starts matching MySQL 8.4.
type timeMatrixKnownDiff struct {
	query string
	mysql string
	gms   string
	skip  bool
}

var timeMatrixFuncs = []struct {
	tmpl string
	get  func(timeMatrixRow) string
}{
	{"SELECT HOUR(%s)", func(r timeMatrixRow) string { return r.hour }},
	{"SELECT MINUTE(%s)", func(r timeMatrixRow) string { return r.min }},
	{"SELECT SECOND(%s)", func(r timeMatrixRow) string { return r.sec }},
	{"SELECT MICROSECOND(%s)", func(r timeMatrixRow) string { return r.micro }},
	{"SELECT TIME_TO_SEC(%s)", func(r timeMatrixRow) string { return r.toSec }},
	{"SELECT TIME_FORMAT(%s, '%%H:%%i:%%s.%%f')", func(r timeMatrixRow) string { return r.timeFmt }},
	{"SELECT CAST(%s AS TIME(6))", func(r timeMatrixRow) string { return r.cast6 }},
	{"SELECT CAST(%s AS TIME)", func(r timeMatrixRow) string { return r.cast0 }},
}

// TestTimeMatrix verifies TIME reading across 1,672 queries against MySQL 8.4 ground truth:
// 129 literal/expression inputs x 8 functions, 60 typed-column cells x 8 functions, and 160 TIME comparisons.
// All 97 remaining differences from MySQL 8.4 are isolated in timeMatrixKnownDiffs below with explicit skip flags.
func TestTimeMatrix(t *testing.T) {
	harness := enginetest.NewDefaultMemoryHarness()
	harness.Setup(setup.MydbData)
	engine, err := harness.NewEngine(t)
	require.NoError(t, err)
	defer engine.Close()

	ctx := enginetest.NewContext(harness)
	execMatrixStmt(t, engine, ctx, "SET SESSION time_zone = '+00:00'")
	execMatrixStmt(t, engine, ctx, `CREATE TABLE t_vals (
		id INT PRIMARY KEY,
		c_time0 TIME,
		c_time6 TIME(6),
		c_dt DATETIME(6),
		c_ts TIMESTAMP(6) NULL,
		c_date DATE,
		c_vc VARCHAR(64),
		c_txt TEXT,
		c_int BIGINT,
		c_dec DECIMAL(20,6),
		c_dbl DOUBLE
	)`)
	for _, r := range []string{
		"(1, '10:11:12', '10:11:12.500000', '2024-02-29 12:34:56.123456', '2024-02-29 12:34:56.123456', '2024-02-29', '10:11:12', '10:11:12', 101112, 101112.500000, 101112.5)",
		"(2, '-01:02:03', '-01:02:03.500000', '2024-02-29 00:00:00.000000', '2024-02-29 00:00:00.000000', '2007-12-11', '-01:02:03.5', '-01:02:03.5', -10203, -10203.500000, -10203.5)",
		"(3, '25:30:45', '838:59:59.000000', '2007-12-11 20:21:22.000000', '2007-12-11 20:21:22.000000', '1999-01-01', '20240229123456', '20240229123456', 20240229123456, -0.500000, -5.5)",
		"(4, '-838:59:59', '-838:59:59.000000', NULL, NULL, NULL, ' 10:11:12 ', '2024-02-29', 60, 5.500000, 0.5)",
		"(5, '00:00:00', '00:00:00.000000', NULL, NULL, NULL, '2024-02-29 12:34:56+05:00', 'abc', -5, 0.000000, 0.0)",
		"(6, NULL, NULL, NULL, NULL, NULL, NULL, NULL, NULL, NULL, NULL)",
	} {
		execMatrixStmt(t, engine, ctx, "INSERT INTO t_vals VALUES "+r)
	}

	knownDiffs := make(map[string]timeMatrixKnownDiff, len(timeMatrixKnownDiffs))
	seenDiffs := make(map[string]bool, len(timeMatrixKnownDiffs))
	for _, d := range timeMatrixKnownDiffs {
		_, dup := knownDiffs[d.query]
		require.False(t, dup, "duplicate entry in timeMatrixKnownDiffs: %s", d.query)
		knownDiffs[d.query] = d
	}

	isServerEngine := os.Getenv("SERVER_ENGINE_TEST") == "true"
	checkQuery := func(t *testing.T, q, mysqlExpected string) {
		t.Helper()
		got := evalMatrixScalar(t, engine, ctx, q)
		if diff, ok := knownDiffs[q]; ok {
			seenDiffs[q] = true
			require.Equal(t, mysqlExpected, diff.mysql, "stale mysql value in timeMatrixKnownDiffs for %s", q)
			if diff.skip {
				if isServerEngine {
					return
				}
				if got == mysqlExpected {
					t.Errorf("query %s now matches MySQL 8.4 (%q); set skip: false or remove from timeMatrixKnownDiffs", q, mysqlExpected)
					return
				}
				require.Equal(t, diff.gms, got, "known-diff query changed behavior: %s", q)
				return
			}
		}
		require.Equal(t, mysqlExpected, got, "query: %s", q)
	}

	t.Run("Literals", func(t *testing.T) {
		for _, row := range timeMatrixLiteralRows {
			for _, fn := range timeMatrixFuncs {
				q := fmt.Sprintf(fn.tmpl, row.expr)
				checkQuery(t, q, fn.get(row))
			}
		}
	})

	t.Run("Columns", func(t *testing.T) {
		for _, row := range timeMatrixColumnRows {
			parts := strings.SplitN(row.expr, "[", 2)
			col := parts[0]
			id := strings.TrimSuffix(strings.TrimPrefix(parts[1], "id="), "]")
			for _, fn := range timeMatrixFuncs {
				q := fmt.Sprintf(fn.tmpl+" FROM t_vals WHERE id = %s", col, id)
				checkQuery(t, q, fn.get(row))
			}
		}
	})

	t.Run("Comparisons", func(t *testing.T) {
		for _, row := range timeMatrixComparisonRows {
			checkQuery(t, row.query, row.expected)
		}
	})

	for _, d := range timeMatrixKnownDiffs {
		require.True(t, seenDiffs[d.query], "timeMatrixKnownDiffs entry did not match any matrix query: %s", d.query)
	}
}

func execMatrixStmt(t *testing.T, engine enginetest.QueryEngine, ctx *sql.Context, q string) {
	t.Helper()
	_, iter, _, err := engine.Query(ctx, q)
	require.NoError(t, err, "query: %s", q)
	_, err = sql.RowIterToRows(ctx, iter)
	require.NoError(t, err, "query: %s", q)
}

func evalMatrixScalar(t *testing.T, engine enginetest.QueryEngine, ctx *sql.Context, q string) string {
	t.Helper()
	sch, iter, _, err := engine.Query(ctx, q)
	require.NoError(t, err, "query: %s", q)
	rows, err := sql.RowIterToRows(ctx, iter)
	require.NoError(t, err, "query: %s", q)
	require.Len(t, rows, 1, "query: %s", q)
	if rows[0][0] == nil {
		return "NULL"
	}
	sqlVal, err := sch[0].Type.SQL(ctx, nil, rows[0][0])
	require.NoError(t, err, "query: %s", q)
	return sqlVal.ToString()
}

// timeMatrixKnownDiffs lists all 97 queries where GMS currently diverges from MySQL 8.4, grouped by root cause.
// Flip skip to false (or delete the entry) as bugs are fixed.
var timeMatrixKnownDiffs = []timeMatrixKnownDiff{
	// Day-prefix TIME strings (D HH:MM:SS not implemented in parseTime) (35 queries)
	{query: "SELECT HOUR('1 10:11:12')", mysql: "34", gms: "0", skip: true},
	{query: "SELECT HOUR('2 10:11')", mysql: "58", gms: "0", skip: true},
	{query: "SELECT HOUR('-1 10:11:12')", mysql: "34", gms: "0", skip: true},
	{query: "SELECT HOUR('34 22:59:59')", mysql: "838", gms: "0", skip: true},
	{query: "SELECT HOUR('35 00:00:00')", mysql: "838", gms: "0", skip: true},
	{query: "SELECT MINUTE('1 10:11:12')", mysql: "11", gms: "0", skip: true},
	{query: "SELECT MINUTE('2 10:11')", mysql: "11", gms: "0", skip: true},
	{query: "SELECT MINUTE('-1 10:11:12')", mysql: "11", gms: "0", skip: true},
	{query: "SELECT MINUTE('34 22:59:59')", mysql: "59", gms: "0", skip: true},
	{query: "SELECT MINUTE('35 00:00:00')", mysql: "59", gms: "0", skip: true},
	{query: "SELECT SECOND('1 10:11:12')", mysql: "12", gms: "1", skip: true},
	{query: "SELECT SECOND('2 10:11')", mysql: "0", gms: "2", skip: true},
	{query: "SELECT SECOND('-1 10:11:12')", mysql: "12", gms: "1", skip: true},
	{query: "SELECT SECOND('34 22:59:59')", mysql: "59", gms: "34", skip: true},
	{query: "SELECT SECOND('35 00:00:00')", mysql: "59", gms: "35", skip: true},
	{query: "SELECT TIME_TO_SEC('1 10:11:12')", mysql: "123072", gms: "1", skip: true},
	{query: "SELECT TIME_TO_SEC('2 10:11')", mysql: "209460", gms: "2", skip: true},
	{query: "SELECT TIME_TO_SEC('-1 10:11:12')", mysql: "-123072", gms: "-1", skip: true},
	{query: "SELECT TIME_TO_SEC('34 22:59:59')", mysql: "3020399", gms: "34", skip: true},
	{query: "SELECT TIME_TO_SEC('35 00:00:00')", mysql: "3020399", gms: "35", skip: true},
	{query: "SELECT TIME_FORMAT('1 10:11:12', '%H:%i:%s.%f')", mysql: "34:11:12.000000", gms: "00:00:01.000000", skip: true},
	{query: "SELECT TIME_FORMAT('2 10:11', '%H:%i:%s.%f')", mysql: "58:11:00.000000", gms: "00:00:02.000000", skip: true},
	{query: "SELECT TIME_FORMAT('-1 10:11:12', '%H:%i:%s.%f')", mysql: "-34:11:12.000000", gms: "-00:00:01.000000", skip: true},
	{query: "SELECT TIME_FORMAT('34 22:59:59', '%H:%i:%s.%f')", mysql: "838:59:59.000000", gms: "00:00:34.000000", skip: true},
	{query: "SELECT TIME_FORMAT('35 00:00:00', '%H:%i:%s.%f')", mysql: "838:59:59.000000", gms: "00:00:35.000000", skip: true},
	{query: "SELECT CAST('1 10:11:12' AS TIME(6))", mysql: "34:11:12.000000", gms: "00:00:01.000000", skip: true},
	{query: "SELECT CAST('2 10:11' AS TIME(6))", mysql: "58:11:00.000000", gms: "00:00:02.000000", skip: true},
	{query: "SELECT CAST('-1 10:11:12' AS TIME(6))", mysql: "-34:11:12.000000", gms: "-00:00:01.000000", skip: true},
	{query: "SELECT CAST('34 22:59:59' AS TIME(6))", mysql: "838:59:59.000000", gms: "00:00:34.000000", skip: true},
	{query: "SELECT CAST('35 00:00:00' AS TIME(6))", mysql: "838:59:59.000000", gms: "00:00:35.000000", skip: true},
	{query: "SELECT CAST('1 10:11:12' AS TIME)", mysql: "34:11:12", gms: "00:00:01", skip: true},
	{query: "SELECT CAST('2 10:11' AS TIME)", mysql: "58:11:00", gms: "00:00:02", skip: true},
	{query: "SELECT CAST('-1 10:11:12' AS TIME)", mysql: "-34:11:12", gms: "-00:00:01", skip: true},
	{query: "SELECT CAST('34 22:59:59' AS TIME)", mysql: "838:59:59", gms: "00:00:34", skip: true},
	{query: "SELECT CAST('35 00:00:00' AS TIME)", mysql: "838:59:59", gms: "00:00:35", skip: true},

	// UTC offsets in datetime strings (parseDatetime offset handling) (18 queries)
	{query: "SELECT HOUR('2024-02-29 12:34:56+05:00')", mysql: "7", gms: "12", skip: true},
	{query: "SELECT HOUR('2024-02-29 12:34:56-05:00')", mysql: "17", gms: "NULL", skip: true},
	{query: "SELECT MINUTE('2024-02-29 12:34:56-05:00')", mysql: "34", gms: "NULL", skip: true},
	{query: "SELECT SECOND('2024-02-29 12:34:56-05:00')", mysql: "56", gms: "NULL", skip: true},
	{query: "SELECT MICROSECOND('2024-02-29 12:34:56-05:00')", mysql: "0", gms: "NULL", skip: true},
	{query: "SELECT TIME_TO_SEC('2024-02-29 12:34:56+05:00')", mysql: "27296", gms: "45296", skip: true},
	{query: "SELECT TIME_TO_SEC('2024-02-29 12:34:56-05:00')", mysql: "63296", gms: "NULL", skip: true},
	{query: "SELECT TIME_FORMAT('2024-02-29 12:34:56+05:00', '%H:%i:%s.%f')", mysql: "07:34:56.000000", gms: "12:34:56.000000", skip: true},
	{query: "SELECT TIME_FORMAT('2024-02-29 12:34:56-05:00', '%H:%i:%s.%f')", mysql: "17:34:56.000000", gms: "NULL", skip: true},
	{query: "SELECT CAST('2024-02-29 12:34:56+05:00' AS TIME(6))", mysql: "07:34:56.000000", gms: "12:34:56.000000", skip: true},
	{query: "SELECT CAST('2024-02-29 12:34:56-05:00' AS TIME(6))", mysql: "17:34:56.000000", gms: "NULL", skip: true},
	{query: "SELECT CAST('2024-02-29 12:34:56+05:00' AS TIME)", mysql: "07:34:56", gms: "12:34:56", skip: true},
	{query: "SELECT CAST('2024-02-29 12:34:56-05:00' AS TIME)", mysql: "17:34:56", gms: "NULL", skip: true},
	{query: "SELECT HOUR(c_vc) FROM t_vals WHERE id = 5", mysql: "7", gms: "12", skip: true},
	{query: "SELECT TIME_TO_SEC(c_vc) FROM t_vals WHERE id = 5", mysql: "27296", gms: "45296", skip: true},
	{query: "SELECT TIME_FORMAT(c_vc, '%H:%i:%s.%f') FROM t_vals WHERE id = 5", mysql: "07:34:56.000000", gms: "12:34:56.000000", skip: true},
	{query: "SELECT CAST(c_vc AS TIME(6)) FROM t_vals WHERE id = 5", mysql: "07:34:56.000000", gms: "12:34:56.000000", skip: true},
	{query: "SELECT CAST(c_vc AS TIME) FROM t_vals WHERE id = 5", mysql: "07:34:56", gms: "12:34:56", skip: true},

	// CAST(TIME(m) AS TIME(n)) precision and rounding preservation (16 queries)
	{query: "SELECT CAST(SEC_TO_TIME(-3723) AS TIME(6))", mysql: "-01:02:03.000000", gms: "-01:02:03", skip: true},
	{query: "SELECT CAST(SEC_TO_TIME(90061) AS TIME(6))", mysql: "25:01:01.000000", gms: "25:01:01", skip: true},
	{query: "SELECT CAST(SEC_TO_TIME(-0.5) AS TIME(6))", mysql: "-00:00:00.500000", gms: "-00:00:00.5", skip: true},
	{query: "SELECT CAST(TIMEDIFF('10:11:12', '12:13:15') AS TIME)", mysql: "-02:02:03", gms: "-02:02:03.000000", skip: true},
	{query: "SELECT CAST(TIMEDIFF('12:13:15.5', '10:11:12.25') AS TIME)", mysql: "02:02:03", gms: "02:02:03.250000", skip: true},
	{query: "SELECT CAST(SEC_TO_TIME(-0.5) AS TIME)", mysql: "-00:00:01", gms: "-00:00:00.5", skip: true},
	{query: "SELECT CAST(c_time0 AS TIME(6)) FROM t_vals WHERE id = 1", mysql: "10:11:12.000000", gms: "10:11:12", skip: true},
	{query: "SELECT CAST(c_time0 AS TIME(6)) FROM t_vals WHERE id = 2", mysql: "-01:02:03.000000", gms: "-01:02:03", skip: true},
	{query: "SELECT CAST(c_time0 AS TIME(6)) FROM t_vals WHERE id = 3", mysql: "25:30:45.000000", gms: "25:30:45", skip: true},
	{query: "SELECT CAST(c_time0 AS TIME(6)) FROM t_vals WHERE id = 4", mysql: "-838:59:59.000000", gms: "-838:59:59", skip: true},
	{query: "SELECT CAST(c_time0 AS TIME(6)) FROM t_vals WHERE id = 5", mysql: "00:00:00.000000", gms: "00:00:00", skip: true},
	{query: "SELECT CAST(c_time6 AS TIME) FROM t_vals WHERE id = 1", mysql: "10:11:13", gms: "10:11:12.500000", skip: true},
	{query: "SELECT CAST(c_time6 AS TIME) FROM t_vals WHERE id = 2", mysql: "-01:02:04", gms: "-01:02:03.500000", skip: true},
	{query: "SELECT CAST(c_time6 AS TIME) FROM t_vals WHERE id = 3", mysql: "838:59:59", gms: "838:59:59.000000", skip: true},
	{query: "SELECT CAST(c_time6 AS TIME) FROM t_vals WHERE id = 4", mysql: "-838:59:59", gms: "-838:59:59.000000", skip: true},
	{query: "SELECT CAST(c_time6 AS TIME) FROM t_vals WHERE id = 5", mysql: "00:00:00", gms: "00:00:00.000000", skip: true},

	// ISO-8601 T/Z datetime strings (GMS parseDatetime accepts T/Z; MySQL STR_TO_TIME does not) (14 queries)
	{query: "SELECT HOUR('2024-02-29T12:34:56')", mysql: "0", gms: "12", skip: true},
	{query: "SELECT HOUR('2024-02-29T12:34:56Z')", mysql: "0", gms: "12", skip: true},
	{query: "SELECT MINUTE('2024-02-29T12:34:56')", mysql: "20", gms: "34", skip: true},
	{query: "SELECT MINUTE('2024-02-29T12:34:56Z')", mysql: "20", gms: "34", skip: true},
	{query: "SELECT SECOND('2024-02-29T12:34:56')", mysql: "24", gms: "56", skip: true},
	{query: "SELECT SECOND('2024-02-29T12:34:56Z')", mysql: "24", gms: "56", skip: true},
	{query: "SELECT TIME_TO_SEC('2024-02-29T12:34:56')", mysql: "1224", gms: "45296", skip: true},
	{query: "SELECT TIME_TO_SEC('2024-02-29T12:34:56Z')", mysql: "1224", gms: "45296", skip: true},
	{query: "SELECT TIME_FORMAT('2024-02-29T12:34:56', '%H:%i:%s.%f')", mysql: "00:20:24.000000", gms: "12:34:56.000000", skip: true},
	{query: "SELECT TIME_FORMAT('2024-02-29T12:34:56Z', '%H:%i:%s.%f')", mysql: "00:20:24.000000", gms: "12:34:56.000000", skip: true},
	{query: "SELECT CAST('2024-02-29T12:34:56' AS TIME(6))", mysql: "00:20:24.000000", gms: "12:34:56.000000", skip: true},
	{query: "SELECT CAST('2024-02-29T12:34:56Z' AS TIME(6))", mysql: "00:20:24.000000", gms: "12:34:56.000000", skip: true},
	{query: "SELECT CAST('2024-02-29T12:34:56' AS TIME)", mysql: "00:20:24", gms: "12:34:56", skip: true},
	{query: "SELECT CAST('2024-02-29T12:34:56Z' AS TIME)", mysql: "00:20:24", gms: "12:34:56", skip: true},

	// TIME comparisons (comparison.go uses precision-0 types.Time and falls through on truncation) (8 queries)
	{query: "SELECT c_time6 = '10:11:12.5' FROM t_vals WHERE id = 1", mysql: "1", gms: "0", skip: true},
	{query: "SELECT c_time6 = '2024-02-29 10:11:12.5' FROM t_vals WHERE id = 1", mysql: "1", gms: "0", skip: true},
	{query: "SELECT c_time6 = '-01:02:03.5' FROM t_vals WHERE id = 2", mysql: "1", gms: "0", skip: true},
	{query: "SELECT c_time6 < '10:11:12.5' FROM t_vals WHERE id = 1", mysql: "0", gms: "1", skip: true},
	{query: "SELECT c_time6 < ' 10:11:12' FROM t_vals WHERE id = 2", mysql: "1", gms: "0", skip: true},
	{query: "SELECT c_time6 < ' 10:11:12' FROM t_vals WHERE id = 4", mysql: "1", gms: "0", skip: true},
	{query: "SELECT c_time6 < ' 10:11:12' FROM t_vals WHERE id = 5", mysql: "1", gms: "0", skip: true},
	{query: "SELECT c_time6 < '2024-02-29 10:11:12.5' FROM t_vals WHERE id = 1", mysql: "0", gms: "1", skip: true},

	// Negative zero Timespan (Timespan is signed int64, cannot represent -00:00:00) (6 queries)
	{query: "SELECT TIME_FORMAT('-00:00:00', '%H:%i:%s.%f')", mysql: "-00:00:00.000000", gms: "00:00:00.000000", skip: true},
	{query: "SELECT TIME_FORMAT('- ', '%H:%i:%s.%f')", mysql: "-00:00:00.000000", gms: "00:00:00.000000", skip: true},
	{query: "SELECT CAST('-00:00:00' AS TIME(6))", mysql: "-00:00:00.000000", gms: "00:00:00.000000", skip: true},
	{query: "SELECT CAST('- ' AS TIME(6))", mysql: "-00:00:00.000000", gms: "00:00:00.000000", skip: true},
	{query: "SELECT CAST('-00:00:00' AS TIME)", mysql: "-00:00:00", gms: "00:00:00", skip: true},
	{query: "SELECT CAST('- ' AS TIME)", mysql: "-00:00:00", gms: "00:00:00", skip: true},
}

// timeMatrixLiteralRows holds MySQL 8.4 ground truth: expr, HOUR, MINUTE, SECOND, MICROSECOND, TIME_TO_SEC, TIME_FORMAT, CAST(TIME(6)), CAST(TIME).
var timeMatrixLiteralRows = []timeMatrixRow{
	{"'00:00:00'", "0", "0", "0", "0", "0", "00:00:00.000000", "00:00:00.000000", "00:00:00"},
	{"'10:11:12'", "10", "11", "12", "0", "36672", "10:11:12.000000", "10:11:12.000000", "10:11:12"},
	{"'10:11'", "10", "11", "0", "0", "36660", "10:11:00.000000", "10:11:00.000000", "10:11:00"},
	{"'10:11:12.5'", "10", "11", "12", "500000", "36672", "10:11:12.500000", "10:11:12.500000", "10:11:13"},
	{"'10:11:12.123456'", "10", "11", "12", "123456", "36672", "10:11:12.123456", "10:11:12.123456", "10:11:12"},
	{"'10:11:12.1234567'", "10", "11", "12", "123457", "36672", "10:11:12.123457", "10:11:12.123457", "10:11:12"},
	{"'1:2:3'", "1", "2", "3", "0", "3723", "01:02:03.000000", "01:02:03.000000", "01:02:03"},
	{"'1:2'", "1", "2", "0", "0", "3720", "01:02:00.000000", "01:02:00.000000", "01:02:00"},
	{"'25:30:45'", "25", "30", "45", "0", "91845", "25:30:45.000000", "25:30:45.000000", "25:30:45"},
	{"'838:59:59'", "838", "59", "59", "0", "3020399", "838:59:59.000000", "838:59:59.000000", "838:59:59"},
	{"'838:59:59.000000'", "838", "59", "59", "0", "3020399", "838:59:59.000000", "838:59:59.000000", "838:59:59"},
	{"'838:59:59.9'", "838", "59", "59", "0", "3020399", "838:59:59.000000", "838:59:59.000000", "838:59:59"},
	{"'-00:00:00'", "0", "0", "0", "0", "0", "-00:00:00.000000", "-00:00:00.000000", "-00:00:00"},
	{"'-00:00:01'", "0", "0", "1", "0", "-1", "-00:00:01.000000", "-00:00:01.000000", "-00:00:01"},
	{"'-00:00:00.5'", "0", "0", "0", "500000", "0", "-00:00:00.500000", "-00:00:00.500000", "-00:00:01"},
	{"'-01:02:03'", "1", "2", "3", "0", "-3723", "-01:02:03.000000", "-01:02:03.000000", "-01:02:03"},
	{"'-01:02:03.5'", "1", "2", "3", "500000", "-3723", "-01:02:03.500000", "-01:02:03.500000", "-01:02:04"},
	{"'-10:11'", "10", "11", "0", "0", "-36660", "-10:11:00.000000", "-10:11:00.000000", "-10:11:00"},
	{"'-25:30:45'", "25", "30", "45", "0", "-91845", "-25:30:45.000000", "-25:30:45.000000", "-25:30:45"},
	{"'-838:59:59'", "838", "59", "59", "0", "-3020399", "-838:59:59.000000", "-838:59:59.000000", "-838:59:59"},
	{"'-838:59:59.9'", "838", "59", "59", "0", "-3020399", "-838:59:59.000000", "-838:59:59.000000", "-838:59:59"},
	{"'-850:00:00'", "838", "59", "59", "0", "-3020399", "-838:59:59.000000", "-838:59:59.000000", "-838:59:59"},
	{"'850:00:00'", "838", "59", "59", "0", "3020399", "838:59:59.000000", "838:59:59.000000", "838:59:59"},
	{"'1000:00:00'", "838", "59", "59", "0", "3020399", "838:59:59.000000", "838:59:59.000000", "838:59:59"},
	{"'10:60:00'", "NULL", "NULL", "NULL", "NULL", "NULL", "NULL", "NULL", "NULL"},
	{"'10:00:60'", "NULL", "NULL", "NULL", "NULL", "NULL", "NULL", "NULL", "NULL"},
	{"'-10:60:00'", "NULL", "NULL", "NULL", "NULL", "NULL", "NULL", "NULL", "NULL"},
	{"'-10:00:60'", "NULL", "NULL", "NULL", "NULL", "NULL", "NULL", "NULL", "NULL"},
	{"'00:00:99'", "NULL", "NULL", "NULL", "NULL", "NULL", "NULL", "NULL", "NULL"},
	{"'1 10:11:12'", "34", "11", "12", "0", "123072", "34:11:12.000000", "34:11:12.000000", "34:11:12"},
	{"'2 10:11'", "58", "11", "0", "0", "209460", "58:11:00.000000", "58:11:00.000000", "58:11:00"},
	{"'-1 10:11:12'", "34", "11", "12", "0", "-123072", "-34:11:12.000000", "-34:11:12.000000", "-34:11:12"},
	{"'34 22:59:59'", "838", "59", "59", "0", "3020399", "838:59:59.000000", "838:59:59.000000", "838:59:59"},
	{"'35 00:00:00'", "838", "59", "59", "0", "3020399", "838:59:59.000000", "838:59:59.000000", "838:59:59"},
	{"'0'", "0", "0", "0", "0", "0", "00:00:00.000000", "00:00:00.000000", "00:00:00"},
	{"'5'", "0", "0", "5", "0", "5", "00:00:05.000000", "00:00:05.000000", "00:00:05"},
	{"'59'", "0", "0", "59", "0", "59", "00:00:59.000000", "00:00:59.000000", "00:00:59"},
	{"'60'", "NULL", "NULL", "NULL", "NULL", "NULL", "NULL", "NULL", "NULL"},
	{"'123'", "0", "1", "23", "0", "83", "00:01:23.000000", "00:01:23.000000", "00:01:23"},
	{"'1234'", "0", "12", "34", "0", "754", "00:12:34.000000", "00:12:34.000000", "00:12:34"},
	{"'12345'", "1", "23", "45", "0", "5025", "01:23:45.000000", "01:23:45.000000", "01:23:45"},
	{"'123456'", "12", "34", "56", "0", "45296", "12:34:56.000000", "12:34:56.000000", "12:34:56"},
	{"'1234567'", "NULL", "NULL", "NULL", "NULL", "NULL", "NULL", "NULL", "NULL"},
	{"'12345678'", "NULL", "NULL", "NULL", "NULL", "NULL", "NULL", "NULL", "NULL"},
	{"'20240229'", "838", "59", "59", "0", "3020399", "838:59:59.000000", "838:59:59.000000", "838:59:59"},
	{"'123456789'", "NULL", "NULL", "NULL", "NULL", "NULL", "NULL", "NULL", "NULL"},
	{"'2024022912'", "838", "59", "59", "0", "3020399", "838:59:59.000000", "838:59:59.000000", "838:59:59"},
	{"'20240229123'", "NULL", "NULL", "NULL", "NULL", "NULL", "NULL", "NULL", "NULL"},
	{"'240229123456'", "12", "34", "56", "0", "45296", "12:34:56.000000", "12:34:56.000000", "12:34:56"},
	{"'2024022912345'", "NULL", "NULL", "NULL", "NULL", "NULL", "NULL", "NULL", "NULL"},
	{"'20240229123456'", "12", "34", "56", "0", "45296", "12:34:56.000000", "12:34:56.000000", "12:34:56"},
	{"'20240229123456.5'", "12", "34", "56", "500000", "45296", "12:34:56.500000", "12:34:56.500000", "12:34:57"},
	{"'2024022912345678'", "12", "34", "56", "0", "45296", "12:34:56.000000", "12:34:56.000000", "12:34:56"},
	{"'-1'", "0", "0", "1", "0", "-1", "-00:00:01.000000", "-00:00:01.000000", "-00:00:01"},
	{"'-59'", "0", "0", "59", "0", "-59", "-00:00:59.000000", "-00:00:59.000000", "-00:00:59"},
	{"'-60'", "NULL", "NULL", "NULL", "NULL", "NULL", "NULL", "NULL", "NULL"},
	{"'-100'", "0", "1", "0", "0", "-60", "-00:01:00.000000", "-00:01:00.000000", "-00:01:00"},
	{"'-10203'", "1", "2", "3", "0", "-3723", "-01:02:03.000000", "-01:02:03.000000", "-01:02:03"},
	{"'-123456'", "12", "34", "56", "0", "-45296", "-12:34:56.000000", "-12:34:56.000000", "-12:34:56"},
	{"'-8385959'", "838", "59", "59", "0", "-3020399", "-838:59:59.000000", "-838:59:59.000000", "-838:59:59"},
	{"'-8390000'", "838", "59", "59", "0", "-3020399", "-838:59:59.000000", "-838:59:59.000000", "-838:59:59"},
	{"'-20240229123456'", "12", "34", "56", "0", "45296", "12:34:56.000000", "12:34:56.000000", "12:34:56"},
	{"'2024-02-29 12:34:56'", "12", "34", "56", "0", "45296", "12:34:56.000000", "12:34:56.000000", "12:34:56"},
	{"'2024-02-29 12:34:56.5'", "12", "34", "56", "500000", "45296", "12:34:56.500000", "12:34:56.500000", "12:34:57"},
	{"'2024-02-29 12:34:56.123456'", "12", "34", "56", "123456", "45296", "12:34:56.123456", "12:34:56.123456", "12:34:56"},
	{"'2024-02-29T12:34:56'", "0", "20", "24", "0", "1224", "00:20:24.000000", "00:20:24.000000", "00:20:24"},
	{"'2024-02-29T12:34:56Z'", "0", "20", "24", "0", "1224", "00:20:24.000000", "00:20:24.000000", "00:20:24"},
	{"'2024-02-29 12:34:56+05:00'", "7", "34", "56", "0", "27296", "07:34:56.000000", "07:34:56.000000", "07:34:56"},
	{"'2024-02-29 12:34:56-05:00'", "17", "34", "56", "0", "63296", "17:34:56.000000", "17:34:56.000000", "17:34:56"},
	{"'2024-02-29 12:34:56 abc'", "12", "34", "56", "0", "45296", "12:34:56.000000", "12:34:56.000000", "12:34:56"},
	{"'2024-02-29 00:00:00'", "0", "0", "0", "0", "0", "00:00:00.000000", "00:00:00.000000", "00:00:00"},
	{"'0000-00-00 00:00:00'", "0", "0", "0", "0", "0", "00:00:00.000000", "00:00:00.000000", "00:00:00"},
	{"'2024-02-29'", "0", "20", "24", "0", "1224", "00:20:24.000000", "00:20:24.000000", "00:20:24"},
	{"'2007-12-11'", "0", "20", "7", "0", "1207", "00:20:07.000000", "00:20:07.000000", "00:20:07"},
	{"'0000-00-00'", "0", "0", "0", "0", "0", "00:00:00.000000", "00:00:00.000000", "00:00:00"},
	{"'2024-02-30'", "0", "20", "24", "0", "1224", "00:20:24.000000", "00:20:24.000000", "00:20:24"},
	{"' 10:11:12'", "10", "11", "12", "0", "36672", "10:11:12.000000", "10:11:12.000000", "10:11:12"},
	{"'10:11:12 '", "10", "11", "12", "0", "36672", "10:11:12.000000", "10:11:12.000000", "10:11:12"},
	{"' 10:11:12 '", "10", "11", "12", "0", "36672", "10:11:12.000000", "10:11:12.000000", "10:11:12"},
	{"' 00:00:00'", "0", "0", "0", "0", "0", "00:00:00.000000", "00:00:00.000000", "00:00:00"},
	{"'00:00:00 abc'", "0", "0", "0", "0", "0", "00:00:00.000000", "00:00:00.000000", "00:00:00"},
	{"'10:11:12abc'", "10", "11", "12", "0", "36672", "10:11:12.000000", "10:11:12.000000", "10:11:12"},
	{"'10:11:12 abc'", "0", "0", "0", "0", "0", "00:00:00.000000", "00:00:00.000000", "00:00:00"},
	{"'- 10:11:12'", "10", "11", "12", "0", "-36672", "-10:11:12.000000", "-10:11:12.000000", "-10:11:12"},
	{"'- '", "0", "0", "0", "0", "0", "-00:00:00.000000", "-00:00:00.000000", "-00:00:00"},
	{"' '", "NULL", "NULL", "NULL", "NULL", "NULL", "NULL", "NULL", "NULL"},
	{"''", "NULL", "NULL", "NULL", "NULL", "NULL", "NULL", "NULL", "NULL"},
	{"'abc'", "NULL", "NULL", "NULL", "NULL", "NULL", "NULL", "NULL", "NULL"},
	{"'-'", "NULL", "NULL", "NULL", "NULL", "NULL", "NULL", "NULL", "NULL"},
	{"':'", "NULL", "NULL", "NULL", "NULL", "NULL", "NULL", "NULL", "NULL"},
	{"'::'", "NULL", "NULL", "NULL", "NULL", "NULL", "NULL", "NULL", "NULL"},
	{"'10:'", "0", "0", "10", "0", "10", "00:00:10.000000", "00:00:10.000000", "00:00:10"},
	{"':10'", "0", "10", "0", "0", "600", "00:10:00.000000", "00:10:00.000000", "00:10:00"},
	{"0", "0", "0", "0", "0", "0", "00:00:00.000000", "00:00:00.000000", "00:00:00"},
	{"1", "0", "0", "1", "0", "1", "00:00:01.000000", "00:00:01.000000", "00:00:01"},
	{"59", "0", "0", "59", "0", "59", "00:00:59.000000", "00:00:59.000000", "00:00:59"},
	{"60", "NULL", "NULL", "NULL", "NULL", "NULL", "NULL", "NULL", "NULL"},
	{"100", "0", "1", "0", "0", "60", "00:01:00.000000", "00:01:00.000000", "00:01:00"},
	{"10203", "1", "2", "3", "0", "3723", "01:02:03.000000", "01:02:03.000000", "01:02:03"},
	{"123456", "12", "34", "56", "0", "45296", "12:34:56.000000", "12:34:56.000000", "12:34:56"},
	{"8385959", "838", "59", "59", "0", "3020399", "838:59:59.000000", "838:59:59.000000", "838:59:59"},
	{"8390000", "NULL", "NULL", "NULL", "NULL", "NULL", "NULL", "NULL", "NULL"},
	{"20240229", "NULL", "NULL", "NULL", "NULL", "NULL", "NULL", "NULL", "NULL"},
	{"240229123456", "12", "34", "56", "0", "45296", "12:34:56.000000", "12:34:56.000000", "12:34:56"},
	{"20240229123456", "12", "34", "56", "0", "45296", "12:34:56.000000", "12:34:56.000000", "12:34:56"},
	{"-1", "0", "0", "1", "0", "-1", "-00:00:01.000000", "-00:00:01.000000", "-00:00:01"},
	{"-59", "0", "0", "59", "0", "-59", "-00:00:59.000000", "-00:00:59.000000", "-00:00:59"},
	{"-60", "NULL", "NULL", "NULL", "NULL", "NULL", "NULL", "NULL", "NULL"},
	{"-100", "0", "1", "0", "0", "-60", "-00:01:00.000000", "-00:01:00.000000", "-00:01:00"},
	{"-10203", "1", "2", "3", "0", "-3723", "-01:02:03.000000", "-01:02:03.000000", "-01:02:03"},
	{"-8385959", "838", "59", "59", "0", "-3020399", "-838:59:59.000000", "-838:59:59.000000", "-838:59:59"},
	{"-8390000", "NULL", "NULL", "NULL", "NULL", "NULL", "NULL", "NULL", "NULL"},
	{"0.5", "0", "0", "0", "500000", "0", "00:00:00.500000", "00:00:00.500000", "00:00:01"},
	{"-0.5", "0", "0", "0", "500000", "0", "-00:00:00.500000", "-00:00:00.500000", "-00:00:01"},
	{"5.5", "0", "0", "5", "500000", "5", "00:00:05.500000", "00:00:05.500000", "00:00:06"},
	{"-5.5", "0", "0", "5", "500000", "-5", "-00:00:05.500000", "-00:00:05.500000", "-00:00:06"},
	{"10203.5", "1", "2", "3", "500000", "3723", "01:02:03.500000", "01:02:03.500000", "01:02:04"},
	{"-10203.5", "1", "2", "3", "500000", "-3723", "-01:02:03.500000", "-01:02:03.500000", "-01:02:04"},
	{"123456.123456", "12", "34", "56", "123456", "45296", "12:34:56.123456", "12:34:56.123456", "12:34:56"},
	{"1e2", "0", "1", "0", "0", "60", "00:01:00.000000", "00:01:00.000000", "00:01:00"},
	{"20240229123456.5", "12", "34", "56", "500000", "45296", "12:34:56.500000", "12:34:56.500000", "12:34:57"},
	{"NULL", "NULL", "NULL", "NULL", "NULL", "NULL", "NULL", "NULL", "NULL"},
	{"x'000102'", "NULL", "NULL", "NULL", "NULL", "NULL", "NULL", "NULL", "NULL"},
	{"x'31303a31313a3132'", "10", "11", "12", "0", "36672", "10:11:12.000000", "10:11:12.000000", "10:11:12"},
	{"TIMEDIFF('10:11:12', '12:13:15')", "2", "2", "3", "0", "-7323", "-02:02:03.000000", "-02:02:03.000000", "-02:02:03"},
	{"TIMEDIFF('12:13:15.5', '10:11:12.25')", "2", "2", "3", "250000", "7323", "02:02:03.250000", "02:02:03.250000", "02:02:03"},
	{"SEC_TO_TIME(-3723)", "1", "2", "3", "0", "-3723", "-01:02:03.000000", "-01:02:03.000000", "-01:02:03"},
	{"SEC_TO_TIME(90061)", "25", "1", "1", "0", "90061", "25:01:01.000000", "25:01:01.000000", "25:01:01"},
	{"SEC_TO_TIME(-0.5)", "0", "0", "0", "500000", "0", "-00:00:00.500000", "-00:00:00.500000", "-00:00:01"},
}

// timeMatrixColumnRows holds MySQL 8.4 ground truth: expr, HOUR, MINUTE, SECOND, MICROSECOND, TIME_TO_SEC, TIME_FORMAT, CAST(TIME(6)), CAST(TIME).
var timeMatrixColumnRows = []timeMatrixRow{
	{"c_time0[id=1]", "10", "11", "12", "0", "36672", "10:11:12.000000", "10:11:12.000000", "10:11:12"},
	{"c_time0[id=2]", "1", "2", "3", "0", "-3723", "-01:02:03.000000", "-01:02:03.000000", "-01:02:03"},
	{"c_time0[id=3]", "25", "30", "45", "0", "91845", "25:30:45.000000", "25:30:45.000000", "25:30:45"},
	{"c_time0[id=4]", "838", "59", "59", "0", "-3020399", "-838:59:59.000000", "-838:59:59.000000", "-838:59:59"},
	{"c_time0[id=5]", "0", "0", "0", "0", "0", "00:00:00.000000", "00:00:00.000000", "00:00:00"},
	{"c_time0[id=6]", "NULL", "NULL", "NULL", "NULL", "NULL", "NULL", "NULL", "NULL"},
	{"c_time6[id=1]", "10", "11", "12", "500000", "36672", "10:11:12.500000", "10:11:12.500000", "10:11:13"},
	{"c_time6[id=2]", "1", "2", "3", "500000", "-3723", "-01:02:03.500000", "-01:02:03.500000", "-01:02:04"},
	{"c_time6[id=3]", "838", "59", "59", "0", "3020399", "838:59:59.000000", "838:59:59.000000", "838:59:59"},
	{"c_time6[id=4]", "838", "59", "59", "0", "-3020399", "-838:59:59.000000", "-838:59:59.000000", "-838:59:59"},
	{"c_time6[id=5]", "0", "0", "0", "0", "0", "00:00:00.000000", "00:00:00.000000", "00:00:00"},
	{"c_time6[id=6]", "NULL", "NULL", "NULL", "NULL", "NULL", "NULL", "NULL", "NULL"},
	{"c_dt[id=1]", "12", "34", "56", "123456", "45296", "12:34:56.123456", "12:34:56.123456", "12:34:56"},
	{"c_dt[id=2]", "0", "0", "0", "0", "0", "00:00:00.000000", "00:00:00.000000", "00:00:00"},
	{"c_dt[id=3]", "20", "21", "22", "0", "73282", "20:21:22.000000", "20:21:22.000000", "20:21:22"},
	{"c_dt[id=4]", "NULL", "NULL", "NULL", "NULL", "NULL", "NULL", "NULL", "NULL"},
	{"c_dt[id=5]", "NULL", "NULL", "NULL", "NULL", "NULL", "NULL", "NULL", "NULL"},
	{"c_dt[id=6]", "NULL", "NULL", "NULL", "NULL", "NULL", "NULL", "NULL", "NULL"},
	{"c_ts[id=1]", "12", "34", "56", "123456", "45296", "12:34:56.123456", "12:34:56.123456", "12:34:56"},
	{"c_ts[id=2]", "0", "0", "0", "0", "0", "00:00:00.000000", "00:00:00.000000", "00:00:00"},
	{"c_ts[id=3]", "20", "21", "22", "0", "73282", "20:21:22.000000", "20:21:22.000000", "20:21:22"},
	{"c_ts[id=4]", "NULL", "NULL", "NULL", "NULL", "NULL", "NULL", "NULL", "NULL"},
	{"c_ts[id=5]", "NULL", "NULL", "NULL", "NULL", "NULL", "NULL", "NULL", "NULL"},
	{"c_ts[id=6]", "NULL", "NULL", "NULL", "NULL", "NULL", "NULL", "NULL", "NULL"},
	{"c_date[id=1]", "0", "0", "0", "0", "0", "00:00:00.000000", "00:00:00.000000", "00:00:00"},
	{"c_date[id=2]", "0", "0", "0", "0", "0", "00:00:00.000000", "00:00:00.000000", "00:00:00"},
	{"c_date[id=3]", "0", "0", "0", "0", "0", "00:00:00.000000", "00:00:00.000000", "00:00:00"},
	{"c_date[id=4]", "NULL", "NULL", "NULL", "NULL", "NULL", "NULL", "NULL", "NULL"},
	{"c_date[id=5]", "NULL", "NULL", "NULL", "NULL", "NULL", "NULL", "NULL", "NULL"},
	{"c_date[id=6]", "NULL", "NULL", "NULL", "NULL", "NULL", "NULL", "NULL", "NULL"},
	{"c_vc[id=1]", "10", "11", "12", "0", "36672", "10:11:12.000000", "10:11:12.000000", "10:11:12"},
	{"c_vc[id=2]", "1", "2", "3", "500000", "-3723", "-01:02:03.500000", "-01:02:03.500000", "-01:02:04"},
	{"c_vc[id=3]", "12", "34", "56", "0", "45296", "12:34:56.000000", "12:34:56.000000", "12:34:56"},
	{"c_vc[id=4]", "10", "11", "12", "0", "36672", "10:11:12.000000", "10:11:12.000000", "10:11:12"},
	{"c_vc[id=5]", "7", "34", "56", "0", "27296", "07:34:56.000000", "07:34:56.000000", "07:34:56"},
	{"c_vc[id=6]", "NULL", "NULL", "NULL", "NULL", "NULL", "NULL", "NULL", "NULL"},
	{"c_txt[id=1]", "10", "11", "12", "0", "36672", "10:11:12.000000", "10:11:12.000000", "10:11:12"},
	{"c_txt[id=2]", "1", "2", "3", "500000", "-3723", "-01:02:03.500000", "-01:02:03.500000", "-01:02:04"},
	{"c_txt[id=3]", "12", "34", "56", "0", "45296", "12:34:56.000000", "12:34:56.000000", "12:34:56"},
	{"c_txt[id=4]", "0", "20", "24", "0", "1224", "00:20:24.000000", "00:20:24.000000", "00:20:24"},
	{"c_txt[id=5]", "NULL", "NULL", "NULL", "NULL", "NULL", "NULL", "NULL", "NULL"},
	{"c_txt[id=6]", "NULL", "NULL", "NULL", "NULL", "NULL", "NULL", "NULL", "NULL"},
	{"c_int[id=1]", "10", "11", "12", "0", "36672", "10:11:12.000000", "10:11:12.000000", "10:11:12"},
	{"c_int[id=2]", "1", "2", "3", "0", "-3723", "-01:02:03.000000", "-01:02:03.000000", "-01:02:03"},
	{"c_int[id=3]", "12", "34", "56", "0", "45296", "12:34:56.000000", "12:34:56.000000", "12:34:56"},
	{"c_int[id=4]", "NULL", "NULL", "NULL", "NULL", "NULL", "NULL", "NULL", "NULL"},
	{"c_int[id=5]", "0", "0", "5", "0", "-5", "-00:00:05.000000", "-00:00:05.000000", "-00:00:05"},
	{"c_int[id=6]", "NULL", "NULL", "NULL", "NULL", "NULL", "NULL", "NULL", "NULL"},
	{"c_dec[id=1]", "10", "11", "12", "500000", "36672", "10:11:12.500000", "10:11:12.500000", "10:11:13"},
	{"c_dec[id=2]", "1", "2", "3", "500000", "-3723", "-01:02:03.500000", "-01:02:03.500000", "-01:02:04"},
	{"c_dec[id=3]", "0", "0", "0", "500000", "0", "-00:00:00.500000", "-00:00:00.500000", "-00:00:01"},
	{"c_dec[id=4]", "0", "0", "5", "500000", "5", "00:00:05.500000", "00:00:05.500000", "00:00:06"},
	{"c_dec[id=5]", "0", "0", "0", "0", "0", "00:00:00.000000", "00:00:00.000000", "00:00:00"},
	{"c_dec[id=6]", "NULL", "NULL", "NULL", "NULL", "NULL", "NULL", "NULL", "NULL"},
	{"c_dbl[id=1]", "10", "11", "12", "500000", "36672", "10:11:12.500000", "10:11:12.500000", "10:11:13"},
	{"c_dbl[id=2]", "1", "2", "3", "500000", "-3723", "-01:02:03.500000", "-01:02:03.500000", "-01:02:04"},
	{"c_dbl[id=3]", "0", "0", "5", "500000", "-5", "-00:00:05.500000", "-00:00:05.500000", "-00:00:06"},
	{"c_dbl[id=4]", "0", "0", "0", "500000", "0", "00:00:00.500000", "00:00:00.500000", "00:00:01"},
	{"c_dbl[id=5]", "0", "0", "0", "0", "0", "00:00:00.000000", "00:00:00.000000", "00:00:00"},
	{"c_dbl[id=6]", "NULL", "NULL", "NULL", "NULL", "NULL", "NULL", "NULL", "NULL"},
}

// timeMatrixComparisonRows holds MySQL 8.4 ground truth for TIME column comparisons.
var timeMatrixComparisonRows = []timeMatrixCmpRow{
	{"SELECT c_time6 = '10:11:12' FROM t_vals WHERE id = 1", "0"},
	{"SELECT c_time6 = '10:11:12' FROM t_vals WHERE id = 2", "0"},
	{"SELECT c_time6 = '10:11:12' FROM t_vals WHERE id = 3", "0"},
	{"SELECT c_time6 = '10:11:12' FROM t_vals WHERE id = 4", "0"},
	{"SELECT c_time6 = '10:11:12' FROM t_vals WHERE id = 5", "0"},
	{"SELECT c_time6 = '10:11:12.5' FROM t_vals WHERE id = 1", "1"},
	{"SELECT c_time6 = '10:11:12.5' FROM t_vals WHERE id = 2", "0"},
	{"SELECT c_time6 = '10:11:12.5' FROM t_vals WHERE id = 3", "0"},
	{"SELECT c_time6 = '10:11:12.5' FROM t_vals WHERE id = 4", "0"},
	{"SELECT c_time6 = '10:11:12.5' FROM t_vals WHERE id = 5", "0"},
	{"SELECT c_time6 = ' 10:11:12' FROM t_vals WHERE id = 1", "0"},
	{"SELECT c_time6 = ' 10:11:12' FROM t_vals WHERE id = 2", "0"},
	{"SELECT c_time6 = ' 10:11:12' FROM t_vals WHERE id = 3", "0"},
	{"SELECT c_time6 = ' 10:11:12' FROM t_vals WHERE id = 4", "0"},
	{"SELECT c_time6 = ' 10:11:12' FROM t_vals WHERE id = 5", "0"},
	{"SELECT c_time6 = '10:11:12 ' FROM t_vals WHERE id = 1", "0"},
	{"SELECT c_time6 = '10:11:12 ' FROM t_vals WHERE id = 2", "0"},
	{"SELECT c_time6 = '10:11:12 ' FROM t_vals WHERE id = 3", "0"},
	{"SELECT c_time6 = '10:11:12 ' FROM t_vals WHERE id = 4", "0"},
	{"SELECT c_time6 = '10:11:12 ' FROM t_vals WHERE id = 5", "0"},
	{"SELECT c_time6 = '2024-02-29 10:11:12' FROM t_vals WHERE id = 1", "0"},
	{"SELECT c_time6 = '2024-02-29 10:11:12' FROM t_vals WHERE id = 2", "0"},
	{"SELECT c_time6 = '2024-02-29 10:11:12' FROM t_vals WHERE id = 3", "0"},
	{"SELECT c_time6 = '2024-02-29 10:11:12' FROM t_vals WHERE id = 4", "0"},
	{"SELECT c_time6 = '2024-02-29 10:11:12' FROM t_vals WHERE id = 5", "0"},
	{"SELECT c_time6 = '2024-02-29 10:11:12.5' FROM t_vals WHERE id = 1", "1"},
	{"SELECT c_time6 = '2024-02-29 10:11:12.5' FROM t_vals WHERE id = 2", "0"},
	{"SELECT c_time6 = '2024-02-29 10:11:12.5' FROM t_vals WHERE id = 3", "0"},
	{"SELECT c_time6 = '2024-02-29 10:11:12.5' FROM t_vals WHERE id = 4", "0"},
	{"SELECT c_time6 = '2024-02-29 10:11:12.5' FROM t_vals WHERE id = 5", "0"},
	{"SELECT c_time6 = '20240229101112' FROM t_vals WHERE id = 1", "0"},
	{"SELECT c_time6 = '20240229101112' FROM t_vals WHERE id = 2", "0"},
	{"SELECT c_time6 = '20240229101112' FROM t_vals WHERE id = 3", "0"},
	{"SELECT c_time6 = '20240229101112' FROM t_vals WHERE id = 4", "0"},
	{"SELECT c_time6 = '20240229101112' FROM t_vals WHERE id = 5", "0"},
	{"SELECT c_time6 = '850:00:00' FROM t_vals WHERE id = 1", "0"},
	{"SELECT c_time6 = '850:00:00' FROM t_vals WHERE id = 2", "0"},
	{"SELECT c_time6 = '850:00:00' FROM t_vals WHERE id = 3", "0"},
	{"SELECT c_time6 = '850:00:00' FROM t_vals WHERE id = 4", "0"},
	{"SELECT c_time6 = '850:00:00' FROM t_vals WHERE id = 5", "0"},
	{"SELECT c_time6 = '838:59:59' FROM t_vals WHERE id = 1", "0"},
	{"SELECT c_time6 = '838:59:59' FROM t_vals WHERE id = 2", "0"},
	{"SELECT c_time6 = '838:59:59' FROM t_vals WHERE id = 3", "1"},
	{"SELECT c_time6 = '838:59:59' FROM t_vals WHERE id = 4", "0"},
	{"SELECT c_time6 = '838:59:59' FROM t_vals WHERE id = 5", "0"},
	{"SELECT c_time6 = '-01:02:03.5' FROM t_vals WHERE id = 1", "0"},
	{"SELECT c_time6 = '-01:02:03.5' FROM t_vals WHERE id = 2", "1"},
	{"SELECT c_time6 = '-01:02:03.5' FROM t_vals WHERE id = 3", "0"},
	{"SELECT c_time6 = '-01:02:03.5' FROM t_vals WHERE id = 4", "0"},
	{"SELECT c_time6 = '-01:02:03.5' FROM t_vals WHERE id = 5", "0"},
	{"SELECT c_time6 = '-850:00:00' FROM t_vals WHERE id = 1", "0"},
	{"SELECT c_time6 = '-850:00:00' FROM t_vals WHERE id = 2", "0"},
	{"SELECT c_time6 = '-850:00:00' FROM t_vals WHERE id = 3", "0"},
	{"SELECT c_time6 = '-850:00:00' FROM t_vals WHERE id = 4", "0"},
	{"SELECT c_time6 = '-850:00:00' FROM t_vals WHERE id = 5", "0"},
	{"SELECT c_time6 = '2024-02-29' FROM t_vals WHERE id = 1", "0"},
	{"SELECT c_time6 = '2024-02-29' FROM t_vals WHERE id = 2", "0"},
	{"SELECT c_time6 = '2024-02-29' FROM t_vals WHERE id = 3", "0"},
	{"SELECT c_time6 = '2024-02-29' FROM t_vals WHERE id = 4", "0"},
	{"SELECT c_time6 = '2024-02-29' FROM t_vals WHERE id = 5", "0"},
	{"SELECT c_time6 = 'abc' FROM t_vals WHERE id = 1", "0"},
	{"SELECT c_time6 = 'abc' FROM t_vals WHERE id = 2", "0"},
	{"SELECT c_time6 = 'abc' FROM t_vals WHERE id = 3", "0"},
	{"SELECT c_time6 = 'abc' FROM t_vals WHERE id = 4", "0"},
	{"SELECT c_time6 = 'abc' FROM t_vals WHERE id = 5", "0"},
	{"SELECT c_time6 = '' FROM t_vals WHERE id = 1", "0"},
	{"SELECT c_time6 = '' FROM t_vals WHERE id = 2", "0"},
	{"SELECT c_time6 = '' FROM t_vals WHERE id = 3", "0"},
	{"SELECT c_time6 = '' FROM t_vals WHERE id = 4", "0"},
	{"SELECT c_time6 = '' FROM t_vals WHERE id = 5", "0"},
	{"SELECT c_time6 = 101112 FROM t_vals WHERE id = 1", "0"},
	{"SELECT c_time6 = 101112 FROM t_vals WHERE id = 2", "0"},
	{"SELECT c_time6 = 101112 FROM t_vals WHERE id = 3", "0"},
	{"SELECT c_time6 = 101112 FROM t_vals WHERE id = 4", "0"},
	{"SELECT c_time6 = 101112 FROM t_vals WHERE id = 5", "0"},
	{"SELECT c_time6 = -10203 FROM t_vals WHERE id = 1", "0"},
	{"SELECT c_time6 = -10203 FROM t_vals WHERE id = 2", "0"},
	{"SELECT c_time6 = -10203 FROM t_vals WHERE id = 3", "0"},
	{"SELECT c_time6 = -10203 FROM t_vals WHERE id = 4", "0"},
	{"SELECT c_time6 = -10203 FROM t_vals WHERE id = 5", "0"},
	{"SELECT c_time6 < '10:11:12' FROM t_vals WHERE id = 1", "0"},
	{"SELECT c_time6 < '10:11:12' FROM t_vals WHERE id = 2", "1"},
	{"SELECT c_time6 < '10:11:12' FROM t_vals WHERE id = 3", "0"},
	{"SELECT c_time6 < '10:11:12' FROM t_vals WHERE id = 4", "1"},
	{"SELECT c_time6 < '10:11:12' FROM t_vals WHERE id = 5", "1"},
	{"SELECT c_time6 < '10:11:12.5' FROM t_vals WHERE id = 1", "0"},
	{"SELECT c_time6 < '10:11:12.5' FROM t_vals WHERE id = 2", "1"},
	{"SELECT c_time6 < '10:11:12.5' FROM t_vals WHERE id = 3", "0"},
	{"SELECT c_time6 < '10:11:12.5' FROM t_vals WHERE id = 4", "1"},
	{"SELECT c_time6 < '10:11:12.5' FROM t_vals WHERE id = 5", "1"},
	{"SELECT c_time6 < ' 10:11:12' FROM t_vals WHERE id = 1", "0"},
	{"SELECT c_time6 < ' 10:11:12' FROM t_vals WHERE id = 2", "1"},
	{"SELECT c_time6 < ' 10:11:12' FROM t_vals WHERE id = 3", "0"},
	{"SELECT c_time6 < ' 10:11:12' FROM t_vals WHERE id = 4", "1"},
	{"SELECT c_time6 < ' 10:11:12' FROM t_vals WHERE id = 5", "1"},
	{"SELECT c_time6 < '10:11:12 ' FROM t_vals WHERE id = 1", "0"},
	{"SELECT c_time6 < '10:11:12 ' FROM t_vals WHERE id = 2", "1"},
	{"SELECT c_time6 < '10:11:12 ' FROM t_vals WHERE id = 3", "0"},
	{"SELECT c_time6 < '10:11:12 ' FROM t_vals WHERE id = 4", "1"},
	{"SELECT c_time6 < '10:11:12 ' FROM t_vals WHERE id = 5", "1"},
	{"SELECT c_time6 < '2024-02-29 10:11:12' FROM t_vals WHERE id = 1", "0"},
	{"SELECT c_time6 < '2024-02-29 10:11:12' FROM t_vals WHERE id = 2", "1"},
	{"SELECT c_time6 < '2024-02-29 10:11:12' FROM t_vals WHERE id = 3", "0"},
	{"SELECT c_time6 < '2024-02-29 10:11:12' FROM t_vals WHERE id = 4", "1"},
	{"SELECT c_time6 < '2024-02-29 10:11:12' FROM t_vals WHERE id = 5", "1"},
	{"SELECT c_time6 < '2024-02-29 10:11:12.5' FROM t_vals WHERE id = 1", "0"},
	{"SELECT c_time6 < '2024-02-29 10:11:12.5' FROM t_vals WHERE id = 2", "1"},
	{"SELECT c_time6 < '2024-02-29 10:11:12.5' FROM t_vals WHERE id = 3", "0"},
	{"SELECT c_time6 < '2024-02-29 10:11:12.5' FROM t_vals WHERE id = 4", "1"},
	{"SELECT c_time6 < '2024-02-29 10:11:12.5' FROM t_vals WHERE id = 5", "1"},
	{"SELECT c_time6 < '20240229101112' FROM t_vals WHERE id = 1", "0"},
	{"SELECT c_time6 < '20240229101112' FROM t_vals WHERE id = 2", "1"},
	{"SELECT c_time6 < '20240229101112' FROM t_vals WHERE id = 3", "0"},
	{"SELECT c_time6 < '20240229101112' FROM t_vals WHERE id = 4", "1"},
	{"SELECT c_time6 < '20240229101112' FROM t_vals WHERE id = 5", "1"},
	{"SELECT c_time6 < '850:00:00' FROM t_vals WHERE id = 1", "1"},
	{"SELECT c_time6 < '850:00:00' FROM t_vals WHERE id = 2", "1"},
	{"SELECT c_time6 < '850:00:00' FROM t_vals WHERE id = 3", "1"},
	{"SELECT c_time6 < '850:00:00' FROM t_vals WHERE id = 4", "1"},
	{"SELECT c_time6 < '850:00:00' FROM t_vals WHERE id = 5", "1"},
	{"SELECT c_time6 < '838:59:59' FROM t_vals WHERE id = 1", "1"},
	{"SELECT c_time6 < '838:59:59' FROM t_vals WHERE id = 2", "1"},
	{"SELECT c_time6 < '838:59:59' FROM t_vals WHERE id = 3", "0"},
	{"SELECT c_time6 < '838:59:59' FROM t_vals WHERE id = 4", "1"},
	{"SELECT c_time6 < '838:59:59' FROM t_vals WHERE id = 5", "1"},
	{"SELECT c_time6 < '-01:02:03.5' FROM t_vals WHERE id = 1", "0"},
	{"SELECT c_time6 < '-01:02:03.5' FROM t_vals WHERE id = 2", "0"},
	{"SELECT c_time6 < '-01:02:03.5' FROM t_vals WHERE id = 3", "0"},
	{"SELECT c_time6 < '-01:02:03.5' FROM t_vals WHERE id = 4", "1"},
	{"SELECT c_time6 < '-01:02:03.5' FROM t_vals WHERE id = 5", "0"},
	{"SELECT c_time6 < '-850:00:00' FROM t_vals WHERE id = 1", "0"},
	{"SELECT c_time6 < '-850:00:00' FROM t_vals WHERE id = 2", "1"},
	{"SELECT c_time6 < '-850:00:00' FROM t_vals WHERE id = 3", "0"},
	{"SELECT c_time6 < '-850:00:00' FROM t_vals WHERE id = 4", "1"},
	{"SELECT c_time6 < '-850:00:00' FROM t_vals WHERE id = 5", "0"},
	{"SELECT c_time6 < '2024-02-29' FROM t_vals WHERE id = 1", "1"},
	{"SELECT c_time6 < '2024-02-29' FROM t_vals WHERE id = 2", "1"},
	{"SELECT c_time6 < '2024-02-29' FROM t_vals WHERE id = 3", "0"},
	{"SELECT c_time6 < '2024-02-29' FROM t_vals WHERE id = 4", "1"},
	{"SELECT c_time6 < '2024-02-29' FROM t_vals WHERE id = 5", "1"},
	{"SELECT c_time6 < 'abc' FROM t_vals WHERE id = 1", "1"},
	{"SELECT c_time6 < 'abc' FROM t_vals WHERE id = 2", "1"},
	{"SELECT c_time6 < 'abc' FROM t_vals WHERE id = 3", "1"},
	{"SELECT c_time6 < 'abc' FROM t_vals WHERE id = 4", "1"},
	{"SELECT c_time6 < 'abc' FROM t_vals WHERE id = 5", "1"},
	{"SELECT c_time6 < '' FROM t_vals WHERE id = 1", "0"},
	{"SELECT c_time6 < '' FROM t_vals WHERE id = 2", "0"},
	{"SELECT c_time6 < '' FROM t_vals WHERE id = 3", "0"},
	{"SELECT c_time6 < '' FROM t_vals WHERE id = 4", "0"},
	{"SELECT c_time6 < '' FROM t_vals WHERE id = 5", "0"},
	{"SELECT c_time6 < 101112 FROM t_vals WHERE id = 1", "0"},
	{"SELECT c_time6 < 101112 FROM t_vals WHERE id = 2", "1"},
	{"SELECT c_time6 < 101112 FROM t_vals WHERE id = 3", "0"},
	{"SELECT c_time6 < 101112 FROM t_vals WHERE id = 4", "1"},
	{"SELECT c_time6 < 101112 FROM t_vals WHERE id = 5", "1"},
	{"SELECT c_time6 < -10203 FROM t_vals WHERE id = 1", "0"},
	{"SELECT c_time6 < -10203 FROM t_vals WHERE id = 2", "1"},
	{"SELECT c_time6 < -10203 FROM t_vals WHERE id = 3", "0"},
	{"SELECT c_time6 < -10203 FROM t_vals WHERE id = 4", "1"},
	{"SELECT c_time6 < -10203 FROM t_vals WHERE id = 5", "0"},
}
