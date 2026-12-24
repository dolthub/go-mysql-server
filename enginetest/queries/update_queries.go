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

	"github.com/dolthub/vitess/go/mysql"

	"github.com/dolthub/go-mysql-server/sql"
	"github.com/dolthub/go-mysql-server/sql/plan"
	"github.com/dolthub/go-mysql-server/sql/types"
)

var UpdateWriteQueryTests = []WriteQueryTest{
	{
		WriteQuery:          "UPDATE mytable SET s = 'updated';",
		ExpectedWriteResult: []sql.Row{{NewUpdateResult(3, 3)}},
		SelectQuery:         "SELECT * FROM mytable;",
		ExpectedSelect:      []sql.Row{{int64(1), "updated"}, {int64(2), "updated"}, {int64(3), "updated"}},
	},
	{
		WriteQuery:          "UPDATE mytable SET S = 'updated';",
		ExpectedWriteResult: []sql.Row{{NewUpdateResult(3, 3)}},
		SelectQuery:         "SELECT * FROM mytable;",
		ExpectedSelect:      []sql.Row{{int64(1), "updated"}, {int64(2), "updated"}, {int64(3), "updated"}},
	},
	{
		WriteQuery:          "UPDATE mytable SET s = 'updated' WHERE i > 9999;",
		ExpectedWriteResult: []sql.Row{{NewUpdateResult(0, 0)}},
		SelectQuery:         "SELECT * FROM mytable;",
		ExpectedSelect:      []sql.Row{{int64(1), "first row"}, {int64(2), "second row"}, {int64(3), "third row"}},
	},
	{
		WriteQuery:          "UPDATE mytable SET s = 'updated' WHERE i = 1;",
		ExpectedWriteResult: []sql.Row{{NewUpdateResult(1, 1)}},
		SelectQuery:         "SELECT * FROM mytable;",
		ExpectedSelect:      []sql.Row{{int64(1), "updated"}, {int64(2), "second row"}, {int64(3), "third row"}},
	},
	{
		WriteQuery:          "UPDATE mytable SET s = 'updated' WHERE i <> 9999;",
		ExpectedWriteResult: []sql.Row{{NewUpdateResult(3, 3)}},
		SelectQuery:         "SELECT * FROM mytable;",
		ExpectedSelect:      []sql.Row{{int64(1), "updated"}, {int64(2), "updated"}, {int64(3), "updated"}},
	},
	{
		Dialect:             "mysql", // The second assignment reads the updated f32 value.
		WriteQuery:          "UPDATE floattable SET f32 = f32 + f32, f64 = f32 * f64 WHERE i = 2;",
		ExpectedWriteResult: []sql.Row{{NewUpdateResult(1, 1)}},
		SelectQuery:         "SELECT * FROM floattable WHERE i = 2;",
		ExpectedSelect:      []sql.Row{{int64(2), float32(3.0), float64(4.5)}},
	},
	{
		WriteQuery:          "UPDATE floattable SET f32 = 5, f32 = 4 WHERE i = 1;",
		ExpectedWriteResult: []sql.Row{{NewUpdateResult(1, 1)}},
		SelectQuery:         "SELECT f32 FROM floattable WHERE i = 1;",
		ExpectedSelect:      []sql.Row{{float32(4.0)}},
	},
	{
		WriteQuery:          "UPDATE mytable SET s = 'first row' WHERE i = 1;",
		ExpectedWriteResult: []sql.Row{{NewUpdateResult(1, 0)}},
		SelectQuery:         "SELECT * FROM mytable;",
		ExpectedSelect:      []sql.Row{{int64(1), "first row"}, {int64(2), "second row"}, {int64(3), "third row"}},
	},
	{
		WriteQuery:          "UPDATE niltable SET b = NULL WHERE f IS NULL;",
		ExpectedWriteResult: []sql.Row{{NewUpdateResult(3, 2)}},
		SelectQuery:         "SELECT i,b FROM niltable WHERE f IS NULL;",
		ExpectedSelect:      []sql.Row{{int64(1), nil}, {int64(2), nil}, {int64(3), nil}},
	},
	{
		WriteQuery:          "UPDATE mytable SET s = 'updated' ORDER BY i ASC LIMIT 2;",
		ExpectedWriteResult: []sql.Row{{NewUpdateResult(2, 2)}},
		SelectQuery:         "SELECT * FROM mytable;",
		ExpectedSelect:      []sql.Row{{int64(1), "updated"}, {int64(2), "updated"}, {int64(3), "third row"}},
	},
	{
		WriteQuery:          "UPDATE mytable SET s = 'updated' ORDER BY i DESC LIMIT 2;",
		ExpectedWriteResult: []sql.Row{{NewUpdateResult(2, 2)}},
		SelectQuery:         "SELECT * FROM mytable;",
		ExpectedSelect:      []sql.Row{{int64(1), "first row"}, {int64(2), "updated"}, {int64(3), "updated"}},
	},
	{
		WriteQuery:          "UPDATE mytable SET s = 'updated' ORDER BY i LIMIT 1 OFFSET 1;",
		ExpectedWriteResult: []sql.Row{{NewUpdateResult(1, 1)}},
		SelectQuery:         "SELECT * FROM mytable;",
		ExpectedSelect:      []sql.Row{{int64(1), "first row"}, {int64(2), "updated"}, {int64(3), "third row"}},
	},
	{
		WriteQuery:          "UPDATE mytable SET s = 'updated';",
		ExpectedWriteResult: []sql.Row{{NewUpdateResult(3, 3)}},
		SelectQuery:         "SELECT * FROM mytable;",
		ExpectedSelect:      []sql.Row{{int64(1), "updated"}, {int64(2), "updated"}, {int64(3), "updated"}},
	},
	{
		WriteQuery:          "UPDATE mytable SET s = _binary 'updated' WHERE i = 3;",
		ExpectedWriteResult: []sql.Row{{NewUpdateResult(1, 1)}},
		SelectQuery:         "SELECT * FROM mytable;",
		ExpectedSelect:      []sql.Row{{int64(1), "first row"}, {int64(2), "second row"}, {int64(3), "updated"}},
	},
	{
		WriteQuery:          "UPDATE typestable SET ti = '2020-03-06 00:00:00';",
		ExpectedWriteResult: []sql.Row{{NewUpdateResult(1, 1)}},
		SelectQuery:         "SELECT * FROM typestable;",
		ExpectedSelect: []sql.Row{{
			int64(1),
			int8(2),
			int16(3),
			int32(4),
			int64(5),
			uint8(6),
			uint16(7),
			uint32(8),
			uint64(9),
			float32(10),
			float64(11),
			sql.MustConvert(types.Timestamp.Convert(sqlCtx, "2020-03-06 00:00:00")),
			sql.MustConvert(types.Date.Convert(sqlCtx, "2019-12-31")),
			"fourteen",
			0,
			nil,
			nil,
			"", ""}},
	},
	{
		WriteQuery:          "UPDATE typestable SET ti = '2020-03-06 00:00:00', da = '2020-03-06';",
		ExpectedWriteResult: []sql.Row{{NewUpdateResult(1, 1)}},
		SelectQuery:         "SELECT * FROM typestable;",
		ExpectedSelect: []sql.Row{{
			int64(1),
			int8(2),
			int16(3),
			int32(4),
			int64(5),
			uint8(6),
			uint16(7),
			uint32(8),
			uint64(9),
			float32(10),
			float64(11),
			sql.MustConvert(types.Timestamp.Convert(sqlCtx, "2020-03-06 00:00:00")),
			sql.MustConvert(types.Date.Convert(sqlCtx, "2020-03-06")),
			"fourteen",
			0,
			nil,
			nil,
			"", ""}},
	},
	{
		SkipServerEngine:    true, // datetime returned is non-zero over the wire
		WriteQuery:          "UPDATE typestable SET da = '0000-01-01', ti = '1970-01-01 00:00:01';",
		ExpectedWriteResult: []sql.Row{{NewUpdateResult(1, 1)}},
		SelectQuery:         "SELECT * FROM typestable;",
		ExpectedSelect: []sql.Row{{
			int64(1),
			int8(2),
			int16(3),
			int32(4),
			int64(5),
			uint8(6),
			uint16(7),
			uint32(8),
			uint64(9),
			float32(10),
			float64(11),
			time.Date(1970, 1, 1, 0, 0, 1, 0, time.UTC),
			time.Date(0, 1, 1, 0, 0, 0, 0, time.UTC),
			"fourteen",
			0,
			nil,
			nil,
			"", ""}},
	},
	{
		WriteQuery:          `UPDATE one_pk INNER JOIN two_pk on one_pk.pk = two_pk.pk1 SET two_pk.c1 = two_pk.c1 + 1`,
		ExpectedWriteResult: []sql.Row{{NewUpdateResult(4, 4)}},
		SelectQuery:         "SELECT * FROM two_pk;",
		ExpectedSelect: []sql.Row{
			sql.NewRow(0, 0, 1, 1, 2, 3, 4),
			sql.NewRow(0, 1, 11, 11, 12, 13, 14),
			sql.NewRow(1, 0, 21, 21, 22, 23, 24),
			sql.NewRow(1, 1, 31, 31, 32, 33, 34),
		},
	},
	{
		WriteQuery:          "UPDATE mytable INNER JOIN one_pk ON mytable.i = one_pk.c5 SET mytable.i = mytable.i * 10",
		ExpectedWriteResult: []sql.Row{{NewUpdateResult(0, 0)}},
		SelectQuery:         "SELECT * FROM mytable",
		ExpectedSelect: []sql.Row{
			sql.NewRow(int64(1), "first row"),
			sql.NewRow(int64(2), "second row"),
			sql.NewRow(int64(3), "third row"),
		},
	},
	{
		WriteQuery:          `UPDATE one_pk INNER JOIN two_pk on one_pk.pk = two_pk.pk1 SET two_pk.c1 = two_pk.c1 + 1 WHERE one_pk.c5 < 10`,
		ExpectedWriteResult: []sql.Row{{NewUpdateResult(2, 2)}},
		SelectQuery:         "SELECT * FROM two_pk;",
		ExpectedSelect: []sql.Row{
			sql.NewRow(0, 0, 1, 1, 2, 3, 4),
			sql.NewRow(0, 1, 11, 11, 12, 13, 14),
			sql.NewRow(1, 0, 20, 21, 22, 23, 24),
			sql.NewRow(1, 1, 30, 31, 32, 33, 34),
		},
	},
	{
		WriteQuery:          `UPDATE one_pk INNER JOIN two_pk on one_pk.pk = two_pk.pk1 INNER JOIN othertable on othertable.i2 = two_pk.pk2 SET one_pk.c1 = one_pk.c1 + 1`,
		ExpectedWriteResult: []sql.Row{{NewUpdateResult(2, 2)}},
		SelectQuery:         "SELECT * FROM one_pk;",
		ExpectedSelect: []sql.Row{
			sql.NewRow(0, 1, 1, 2, 3, 4),
			sql.NewRow(1, 11, 11, 12, 13, 14),
			sql.NewRow(2, 20, 21, 22, 23, 24),
			sql.NewRow(3, 30, 31, 32, 33, 34),
		},
	},
	{
		WriteQuery:          `UPDATE one_pk INNER JOIN (SELECT * FROM two_pk order by pk1, pk2) as t2 on one_pk.pk = t2.pk1 SET one_pk.c1 = t2.c1 + 1 where one_pk.pk < 1`,
		ExpectedWriteResult: []sql.Row{{NewUpdateResult(1, 1)}},
		SelectQuery:         "SELECT * FROM one_pk where pk < 1",
		ExpectedSelect: []sql.Row{
			sql.NewRow(0, 1, 1, 2, 3, 4),
		},
	},
	{
		WriteQuery:          `UPDATE one_pk INNER JOIN two_pk on one_pk.pk = two_pk.pk1 SET one_pk.c1 = one_pk.c1 + 1`,
		ExpectedWriteResult: []sql.Row{{NewUpdateResult(2, 2)}},
		SelectQuery:         "SELECT * FROM one_pk;",
		ExpectedSelect: []sql.Row{
			sql.NewRow(0, 1, 1, 2, 3, 4),
			sql.NewRow(1, 11, 11, 12, 13, 14),
			sql.NewRow(2, 20, 21, 22, 23, 24),
			sql.NewRow(3, 30, 31, 32, 33, 34),
		},
	},
	{
		WriteQuery:          `UPDATE one_pk INNER JOIN two_pk on one_pk.pk = two_pk.pk1 SET one_pk.c1 = one_pk.c1 + 1, one_pk.c2 = one_pk.c2 + 1 ORDER BY one_pk.pk`,
		ExpectedWriteResult: []sql.Row{{NewUpdateResult(2, 2)}},
		SelectQuery:         "SELECT * FROM one_pk;",
		ExpectedSelect: []sql.Row{
			sql.NewRow(0, 1, 2, 2, 3, 4),
			sql.NewRow(1, 11, 12, 12, 13, 14),
			sql.NewRow(2, 20, 21, 22, 23, 24),
			sql.NewRow(3, 30, 31, 32, 33, 34),
		},
	},
	{
		WriteQuery:          `UPDATE one_pk INNER JOIN two_pk on one_pk.pk = two_pk.pk1 SET one_pk.c1 = one_pk.c1 + 1, two_pk.c1 = two_pk.c2 + 1`,
		ExpectedWriteResult: []sql.Row{{NewUpdateResult(6, 6)}},
		SelectQuery:         "SELECT * FROM two_pk;",
		ExpectedSelect: []sql.Row{
			sql.NewRow(0, 0, 2, 1, 2, 3, 4),
			sql.NewRow(0, 1, 12, 11, 12, 13, 14),
			sql.NewRow(1, 0, 22, 21, 22, 23, 24),
			sql.NewRow(1, 1, 32, 31, 32, 33, 34),
		},
	},
	{
		WriteQuery:          `update mytable h join mytable on h.i = mytable.i and h.s <> mytable.s set h.i = mytable.i+1;`,
		ExpectedWriteResult: []sql.Row{{NewUpdateResult(0, 0)}},
		SelectQuery:         "select * from mytable",
		ExpectedSelect:      []sql.Row{{1, "first row"}, {2, "second row"}, {3, "third row"}},
	},
	{
		WriteQuery:          `UPDATE othertable CROSS JOIN tabletest set othertable.i2 = othertable.i2 * 10`, // cross join
		ExpectedWriteResult: []sql.Row{{NewUpdateResult(3, 3)}},
		SelectQuery:         "SELECT * FROM othertable order by i2",
		ExpectedSelect: []sql.Row{
			sql.NewRow("third", 10),
			sql.NewRow("second", 20),
			sql.NewRow("first", 30),
		},
	},
	{
		WriteQuery:          `UPDATE tabletest cross join tabletest as t2 set tabletest.i = tabletest.i * 10`, // cross join
		ExpectedWriteResult: []sql.Row{{NewUpdateResult(3, 3)}},
		SelectQuery:         "SELECT * FROM tabletest order by i",
		ExpectedSelect: []sql.Row{
			sql.NewRow(10, "first row"),
			sql.NewRow(20, "second row"),
			sql.NewRow(30, "third row"),
		},
	},
	{
		WriteQuery:          `UPDATE othertable cross join tabletest set tabletest.i = tabletest.i * 10`, // cross join
		ExpectedWriteResult: []sql.Row{{NewUpdateResult(3, 3)}},
		SelectQuery:         "SELECT * FROM tabletest order by i",
		ExpectedSelect: []sql.Row{
			sql.NewRow(10, "first row"),
			sql.NewRow(20, "second row"),
			sql.NewRow(30, "third row"),
		},
	},
	{
		WriteQuery:          `UPDATE one_pk INNER JOIN two_pk on one_pk.pk = two_pk.pk1 INNER JOIN two_pk a1 on one_pk.pk = two_pk.pk2 SET two_pk.c1 = two_pk.c1 + 1`, // cross join
		ExpectedWriteResult: []sql.Row{{NewUpdateResult(2, 2)}},
		SelectQuery:         "SELECT * FROM two_pk order by pk1 ASC, pk2 ASC;",
		ExpectedSelect: []sql.Row{
			sql.NewRow(0, 0, 1, 1, 2, 3, 4),
			sql.NewRow(0, 1, 10, 11, 12, 13, 14),
			sql.NewRow(1, 0, 20, 21, 22, 23, 24),
			sql.NewRow(1, 1, 31, 31, 32, 33, 34),
		},
	},
	{
		WriteQuery:          `UPDATE othertable INNER JOIN tabletest on othertable.i2=3 and tabletest.i=3 SET othertable.s2 = 'fourth'`, // cross join
		ExpectedWriteResult: []sql.Row{{NewUpdateResult(1, 1)}},
		SelectQuery:         "SELECT * FROM othertable order by i2",
		ExpectedSelect: []sql.Row{
			sql.NewRow("third", 1),
			sql.NewRow("second", 2),
			sql.NewRow("fourth", 3),
		},
	},
	{
		WriteQuery:          `UPDATE tabletest cross join tabletest as t2 set t2.i = t2.i * 10`, // cross join
		ExpectedWriteResult: []sql.Row{{NewUpdateResult(3, 3)}},
		SelectQuery:         "SELECT * FROM tabletest order by i",
		ExpectedSelect: []sql.Row{
			sql.NewRow(10, "first row"),
			sql.NewRow(20, "second row"),
			sql.NewRow(30, "third row"),
		},
	},
	{
		WriteQuery:          `UPDATE othertable LEFT JOIN tabletest on othertable.i2=3 and tabletest.i=3 SET othertable.s2 = 'fourth'`, // left join
		ExpectedWriteResult: []sql.Row{{NewUpdateResult(3, 3)}},
		SelectQuery:         "SELECT * FROM othertable order by i2",
		ExpectedSelect: []sql.Row{
			sql.NewRow("fourth", 1),
			sql.NewRow("fourth", 2),
			sql.NewRow("fourth", 3),
		},
	},
	{
		WriteQuery:          `UPDATE othertable LEFT JOIN tabletest on othertable.i2=3 and tabletest.i=3 SET tabletest.s = 'fourth row', tabletest.i = tabletest.i + 1`, // left join
		ExpectedWriteResult: []sql.Row{{NewUpdateResult(1, 1)}},
		SelectQuery:         "SELECT * FROM tabletest order by i",
		ExpectedSelect: []sql.Row{
			sql.NewRow(1, "first row"),
			sql.NewRow(2, "second row"),
			sql.NewRow(4, "fourth row"),
		},
	},
	{
		WriteQuery:          `UPDATE othertable LEFT JOIN tabletest t3 on othertable.i2=3 and t3.i=3 SET t3.s = 'fourth row', t3.i = t3.i + 1`, // left join
		ExpectedWriteResult: []sql.Row{{NewUpdateResult(1, 1)}},
		SelectQuery:         "SELECT * FROM tabletest order by i",
		ExpectedSelect: []sql.Row{
			sql.NewRow(1, "first row"),
			sql.NewRow(2, "second row"),
			sql.NewRow(4, "fourth row"),
		},
	},
	{
		WriteQuery:          `UPDATE othertable LEFT JOIN tabletest on othertable.i2=3 and tabletest.i=3 LEFT JOIN one_pk on othertable.i2 = one_pk.pk SET one_pk.c1 = one_pk.c1 + 1`, // left join
		ExpectedWriteResult: []sql.Row{{NewUpdateResult(3, 3)}},
		SelectQuery:         "SELECT * FROM one_pk order by pk",
		ExpectedSelect: []sql.Row{
			sql.NewRow(0, 0, 1, 2, 3, 4),
			sql.NewRow(1, 11, 11, 12, 13, 14),
			sql.NewRow(2, 21, 21, 22, 23, 24),
			sql.NewRow(3, 31, 31, 32, 33, 34),
		},
	},
	{
		WriteQuery:          `UPDATE othertable LEFT JOIN tabletest on othertable.i2=3 and tabletest.i=3 LEFT JOIN one_pk on othertable.i2 = one_pk.pk SET one_pk.c1 = one_pk.c1 + 1 where one_pk.pk > 4`, // left join
		ExpectedWriteResult: []sql.Row{{NewUpdateResult(0, 0)}},
		SelectQuery:         "SELECT * FROM one_pk order by pk",
		ExpectedSelect: []sql.Row{
			sql.NewRow(0, 0, 1, 2, 3, 4),
			sql.NewRow(1, 10, 11, 12, 13, 14),
			sql.NewRow(2, 20, 21, 22, 23, 24),
			sql.NewRow(3, 30, 31, 32, 33, 34),
		},
	},
	{
		WriteQuery:          `UPDATE othertable LEFT JOIN tabletest on othertable.i2=3 and tabletest.i=3 LEFT JOIN one_pk on othertable.i2 = 1 and one_pk.pk = 1 SET one_pk.c1 = one_pk.c1 + 1`, // left join
		ExpectedWriteResult: []sql.Row{{NewUpdateResult(1, 1)}},
		SelectQuery:         "SELECT * FROM one_pk order by pk",
		ExpectedSelect: []sql.Row{
			sql.NewRow(0, 0, 1, 2, 3, 4),
			sql.NewRow(1, 11, 11, 12, 13, 14),
			sql.NewRow(2, 20, 21, 22, 23, 24),
			sql.NewRow(3, 30, 31, 32, 33, 34),
		},
	},
	{
		WriteQuery:          `UPDATE othertable RIGHT JOIN tabletest on othertable.i2=3 and tabletest.i=3 SET othertable.s2 = 'fourth'`, // right join
		ExpectedWriteResult: []sql.Row{{NewUpdateResult(1, 1)}},
		SelectQuery:         "SELECT * FROM othertable order by i2",
		ExpectedSelect: []sql.Row{
			sql.NewRow("third", 1),
			sql.NewRow("second", 2),
			sql.NewRow("fourth", 3),
		},
	},
	{
		WriteQuery:          `UPDATE othertable RIGHT JOIN tabletest on othertable.i2=3 and tabletest.i=3 SET othertable.i2 = othertable.i2 + 1`, // right join
		ExpectedWriteResult: []sql.Row{{NewUpdateResult(1, 1)}},
		SelectQuery:         "SELECT * FROM othertable order by i2",
		ExpectedSelect: []sql.Row{
			sql.NewRow("third", 1),
			sql.NewRow("second", 2),
			sql.NewRow("first", 4),
		},
	},
	{
		WriteQuery:          `UPDATE othertable LEFT JOIN tabletest on othertable.i2=tabletest.i RIGHT JOIN one_pk on othertable.i2 = 1 and one_pk.pk = 1 SET tabletest.s = 'updated';`, // right join
		ExpectedWriteResult: []sql.Row{{NewUpdateResult(1, 1)}},
		SelectQuery:         "SELECT * FROM tabletest order by i",
		ExpectedSelect: []sql.Row{
			sql.NewRow(1, "updated"),
			sql.NewRow(2, "second row"),
			sql.NewRow(3, "third row"),
		},
	},
	{
		WriteQuery:          `UPDATE IGNORE one_pk INNER JOIN two_pk on one_pk.pk = two_pk.pk1 SET two_pk.c1 = two_pk.c1 + 1`,
		ExpectedWriteResult: []sql.Row{{NewUpdateResult(4, 4)}},
		SelectQuery:         "SELECT * FROM two_pk;",
		ExpectedSelect: []sql.Row{
			sql.NewRow(0, 0, 1, 1, 2, 3, 4),
			sql.NewRow(0, 1, 11, 11, 12, 13, 14),
			sql.NewRow(1, 0, 21, 21, 22, 23, 24),
			sql.NewRow(1, 1, 31, 31, 32, 33, 34),
		},
	},
	{
		WriteQuery:          `UPDATE IGNORE one_pk JOIN one_pk one_pk2 on one_pk.pk = one_pk2.pk SET one_pk.pk = 10`,
		ExpectedWriteResult: []sql.Row{{types.OkResult{RowsAffected: 1, Info: plan.UpdateInfo{Matched: 4, Updated: 1, Warnings: 0}}}},
		SelectQuery:         "SELECT * FROM one_pk;",
		ExpectedSelect: []sql.Row{
			sql.NewRow(1, 10, 11, 12, 13, 14),
			sql.NewRow(2, 20, 21, 22, 23, 24),
			sql.NewRow(3, 30, 31, 32, 33, 34),
			sql.NewRow(10, 0, 1, 2, 3, 4),
		},
	},
	{
		WriteQuery:          "with t (n) as (select (1) from dual) UPDATE mytable set s = concat('updated ', i) where i in (select n from t)",
		ExpectedWriteResult: []sql.Row{{NewUpdateResult(1, 1)}},
		SelectQuery:         "select * from mytable order by i",
		ExpectedSelect: []sql.Row{
			sql.NewRow(1, "updated 1"),
			sql.NewRow(2, "second row"),
			sql.NewRow(3, "third row"),
		},
	},
	{
		WriteQuery:          "with recursive t (n) as (select (1) from dual union all select n + 1 from t where n < 2) UPDATE mytable set s = concat('updated ', i) where i in (select n from t)",
		ExpectedWriteResult: []sql.Row{{NewUpdateResult(2, 2)}},
		SelectQuery:         "select * from mytable order by i",
		ExpectedSelect: []sql.Row{
			sql.NewRow(1, "updated 1"),
			sql.NewRow(2, "updated 2"),
			sql.NewRow(3, "third row"),
		},
	},
}

var UpdateScriptTests = []ScriptTest{
	{
		Name: "empty table update",
		SetUpScript: []string{
			"create table t (i int primary key)",
			"insert into t values (1), (2), (3)",
		},
		Assertions: []ScriptTestAssertion{
			{
				Query:    "update t set i = 0 where false",
				Expected: []sql.Row{{types.OkResult{RowsAffected: 0, InsertID: 0, Info: plan.UpdateInfo{Matched: 0}}}},
			},
			{
				Query: "select * from t",
				Expected: []sql.Row{
					{1},
					{2},
					{3},
				},
			},
		},
	},
	{
		// https://github.com/dolthub/dolt/issues/9334
		Name: "UPDATE with subquery in keyless tables",
		SetUpScript: []string{
			"create table t (i int)",
			"insert into t values (1)",
			"update t set i = 10 where i in (select 1)",
		},
		Assertions: []ScriptTestAssertion{
			{
				Query:    "select * from t",
				Expected: []sql.Row{{10}},
			},
		},
	},
	{
		Name: "UPDATE with subquery in keyless tables with duplicate rows",
		SetUpScript: []string{
			"create table edges (src varchar(10), dst varchar(10))",
			"insert into edges values ('a', 'b'), ('b', 'c')",
			"create table target (src varchar(10), dst varchar(10))",
			"insert into target values ('a', 'b'), ('b', 'c'), ('a', 'b'), ('b', 'c'), ('c', 'd')",
		},
		Assertions: []ScriptTestAssertion{
			{
				Query: "update target set dst = 'z' where src in (select src from edges)",
				Expected: []sql.Row{
					{types.OkResult{
						RowsAffected: 4,
						Info: plan.UpdateInfo{
							Matched: 4,
							Updated: 4,
						},
					}},
				},
			},
			{
				Query: "select * from target order by src, dst",
				Expected: []sql.Row{
					{"a", "z"},
					{"a", "z"},
					{"b", "z"},
					{"b", "z"},
					{"c", "d"},
				},
			},
			{
				Query: "update target set dst = 'y' where exists (select 1 from edges where edges.src = target.src)",
				Expected: []sql.Row{
					{types.OkResult{
						RowsAffected: 4,
						Info: plan.UpdateInfo{
							Matched: 4,
							Updated: 4,
						},
					}},
				},
			},
			{
				Query: "select * from target order by src, dst",
				Expected: []sql.Row{
					{"a", "y"},
					{"a", "y"},
					{"b", "y"},
					{"b", "y"},
					{"c", "d"},
				},
			},
		},
	},
	{
		// This is a script test here because every table in the harness setup data is in all lowercase
		Name:    "case insensitive update with insubqueries and update joins",
		Dialect: "mysql",
		SetUpScript: []string{
			"create table MiXeDcAsE (i int primary key, j int)",
			"insert into mixedcase values (1, 1);",
			"insert into mixedcase values (2, 2);",
		},
		Assertions: []ScriptTestAssertion{
			{
				Query: "update mixedcase set j = 999 where i in (select 1)",
				Expected: []sql.Row{
					{types.OkResult{
						RowsAffected: 1,
						Info: plan.UpdateInfo{
							Matched: 1,
							Updated: 1,
						},
					}},
				},
			},
			{
				Query: "select * from mixedcase;",
				Expected: []sql.Row{
					{1, 999},
					{2, 2},
				},
			},
			{
				Query: " with cte(x) as (select 2) update mixedcase set j = 999 where i in (select x from cte)",
				Expected: []sql.Row{
					{types.OkResult{
						RowsAffected: 1,
						Info: plan.UpdateInfo{
							Matched: 1,
							Updated: 1,
						},
					}},
				},
			},
			{
				Query: "select * from mixedcase;",
				Expected: []sql.Row{
					{1, 999},
					{2, 999},
				},
			},
		},
	},
	{
		// https://github.com/dolthub/doltgresql/issues/3092
		Name:    "UPDATE assignment customer CASE",
		Dialect: "mysql",
		SetUpScript: []string{
			"CREATE TABLE t_seq (a int, b int)",
			"INSERT INTO t_seq VALUES (1, 0)",
			"UPDATE t_seq SET a = 2, b = CASE WHEN a = 1 THEN 100 ELSE -1 END",
		},
		Assertions: []ScriptTestAssertion{
			{
				Query:    "SELECT a, b FROM t_seq",
				Expected: []sql.Row{{2, -1}},
			},
		},
	},
	{
		Name:    "UPDATE assignment reversed CASE",
		Dialect: "mysql",
		SetUpScript: []string{
			"CREATE TABLE t_seq (a int, b int)",
			"INSERT INTO t_seq VALUES (1, 0)",
			"UPDATE t_seq SET b = CASE WHEN a = 1 THEN 100 ELSE -1 END, a = 2",
		},
		Assertions: []ScriptTestAssertion{
			{
				Query:    "SELECT a, b FROM t_seq",
				Expected: []sql.Row{{2, 100}},
			},
		},
	},
	{
		Name:    "UPDATE assignment swap",
		Dialect: "mysql",
		SetUpScript: []string{
			"CREATE TABLE t_seq (a int, b int)",
			"INSERT INTO t_seq VALUES (1, 0)",
			"UPDATE t_seq SET a = b, b = a",
		},
		Assertions: []ScriptTestAssertion{
			{
				Query:    "SELECT a, b FROM t_seq",
				Expected: []sql.Row{{0, 0}},
			},
		},
	},
	{
		Name:    "UPDATE assignment reversed swap",
		Dialect: "mysql",
		SetUpScript: []string{
			"CREATE TABLE t_seq (a int, b int)",
			"INSERT INTO t_seq VALUES (1, 0)",
			"UPDATE t_seq SET b = a, a = b",
		},
		Assertions: []ScriptTestAssertion{
			{
				Query:    "SELECT a, b FROM t_seq",
				Expected: []sql.Row{{1, 1}},
			},
		},
	},
	{
		Name:    "UPDATE assignment arithmetic chain",
		Dialect: "mysql",
		SetUpScript: []string{
			"CREATE TABLE t_seq (a int, b int)",
			"INSERT INTO t_seq VALUES (1, 0)",
			"UPDATE t_seq SET a = a + 1, b = a + 10",
		},
		Assertions: []ScriptTestAssertion{
			{
				Query:    "SELECT a, b FROM t_seq",
				Expected: []sql.Row{{2, 12}},
			},
		},
	},
	{
		Name:    "UPDATE assignment NULL propagation",
		Dialect: "mysql",
		SetUpScript: []string{
			"CREATE TABLE t_seq (a int, b int)",
			"INSERT INTO t_seq VALUES (1, 0)",
			"UPDATE t_seq SET a = NULL, b = CASE WHEN a IS NULL THEN 100 ELSE -1 END",
		},
		Assertions: []ScriptTestAssertion{
			{
				Query:    "SELECT a, b FROM t_seq",
				Expected: []sql.Row{{nil, 100}},
			},
		},
	},
	{
		Name:    "UPDATE assignment multiple rows",
		Dialect: "mysql",
		SetUpScript: []string{
			"CREATE TABLE t_seq (a int, b int)",
			"INSERT INTO t_seq VALUES (1, 0)",
			"INSERT INTO t_seq VALUES (3, 9)",
			"UPDATE t_seq SET a = a + 1, b = a",
		},
		Assertions: []ScriptTestAssertion{
			{
				Query:    "SELECT a, b FROM t_seq ORDER BY a",
				Expected: []sql.Row{{2, 2}, {4, 4}},
			},
		},
	},
	{
		Name:    "UPDATE assignment scalar correlated subquery",
		Dialect: "mysql",
		SetUpScript: []string{
			"CREATE TABLE t_seq (a int, b int)",
			"INSERT INTO t_seq VALUES (1, 0)",
			"UPDATE t_seq SET a = 2, b = (SELECT a + 10)",
		},
		Assertions: []ScriptTestAssertion{
			{
				Query:    "SELECT a, b FROM t_seq",
				Expected: []sql.Row{{2, 12}},
			},
		},
	},
	{
		Name:    "UPDATE assignment WHERE subquery",
		Dialect: "mysql",
		SetUpScript: []string{
			"CREATE TABLE t_seq (a int, b int)",
			"INSERT INTO t_seq VALUES (1, 0)",
			"CREATE TABLE src (x int PRIMARY KEY)",
			"INSERT INTO src VALUES (1)",
			"UPDATE t_seq SET a = 2, b = a WHERE a IN (SELECT x FROM src)",
		},
		Assertions: []ScriptTestAssertion{
			{
				Query:    "SELECT a, b FROM t_seq",
				Expected: []sql.Row{{2, 2}},
			},
		},
	},
	{
		Name:    "UPDATE assignment assignment conversion",
		Dialect: "mysql",
		SetUpScript: []string{
			"CREATE TABLE t_seq (a int, b int)",
			"INSERT INTO t_seq VALUES (1, 0)",
			"UPDATE t_seq SET a = 1.6, b = a",
		},
		Assertions: []ScriptTestAssertion{
			{
				Query:    "SELECT a, b FROM t_seq",
				Expected: []sql.Row{{2, 2}},
			},
		},
	},
	{
		// An explicit decimal cast also preserves rounding when the server harness
		// replaces literals with string parameters. The second assignment must
		// observe the converted INT value, rather than the decimal source.
		Name:    "UPDATE assignment conversion with decimal cast",
		Dialect: "mysql",
		SetUpScript: []string{
			"CREATE TABLE t_seq (a int, b int)",
			"INSERT INTO t_seq VALUES (1, 0)",
			"UPDATE t_seq SET a = CAST('1.6' AS DECIMAL(2,1)), b = a",
		},
		Assertions: []ScriptTestAssertion{
			{Query: "SELECT a, b FROM t_seq", Expected: []sql.Row{{2, 2}}},
		},
	},
	{
		Name:    "UPDATE assignment generated stored column",
		Dialect: "mysql",
		SetUpScript: []string{
			"CREATE TABLE t_seq (a int, b int, c int GENERATED ALWAYS AS (a+b) STORED)",
			"INSERT INTO t_seq (a,b) VALUES (1,0)",
			"UPDATE t_seq SET a = 2, b = a",
		},
		Assertions: []ScriptTestAssertion{
			{
				Query:    "SELECT a,b,c FROM t_seq",
				Expected: []sql.Row{{2, 2, 4}},
			},
		},
	},
	{
		Name:    "UPDATE assignment repeated target",
		Dialect: "mysql",
		SetUpScript: []string{
			"CREATE TABLE t_seq (a int, b int)",
			"INSERT INTO t_seq VALUES (1, 0)",
			"UPDATE t_seq SET a = a + 1, a = a + 10, b = a",
		},
		Assertions: []ScriptTestAssertion{
			{
				Query:    "SELECT a, b FROM t_seq",
				Expected: []sql.Row{{12, 12}},
			},
		},
	},
	{
		Name:    "UPDATE assignment IGNORE conversion",
		Dialect: "mysql",
		SetUpScript: []string{
			"CREATE TABLE t_seq (a int, b int)",
			"INSERT INTO t_seq VALUES (1, 0)",
			"UPDATE IGNORE t_seq SET a = 'bad', b = a",
		},
		Assertions: []ScriptTestAssertion{
			{
				Query:    "SELECT a, b FROM t_seq",
				Expected: []sql.Row{{0, 0}},
			},
		},
	},
}

var SpatialUpdateTests = []WriteQueryTest{
	{
		WriteQuery:          "UPDATE point_table SET p = point(123.456,789);",
		ExpectedWriteResult: []sql.Row{{NewUpdateResult(1, 1)}},
		SelectQuery:         "SELECT * FROM point_table;",
		ExpectedSelect:      []sql.Row{{int64(5), types.Point{X: 123.456, Y: 789}}},
	},
	{
		WriteQuery:          "UPDATE line_table SET l = linestring(point(1.2,3.4),point(5.6,7.8));",
		ExpectedWriteResult: []sql.Row{{NewUpdateResult(2, 2)}},
		SelectQuery:         "SELECT * FROM line_table;",
		ExpectedSelect:      []sql.Row{{int64(0), types.LineString{Points: []types.Point{{X: 1.2, Y: 3.4}, {X: 5.6, Y: 7.8}}}}, {int64(1), types.LineString{Points: []types.Point{{X: 1.2, Y: 3.4}, {X: 5.6, Y: 7.8}}}}},
	},
	{
		WriteQuery:          "UPDATE polygon_table SET p = polygon(linestring(point(1,1),point(1,-1),point(-1,-1),point(-1,1),point(1,1)));",
		ExpectedWriteResult: []sql.Row{{NewUpdateResult(2, 2)}},
		SelectQuery:         "SELECT * FROM polygon_table;",
		ExpectedSelect: []sql.Row{
			{int64(0), types.Polygon{Lines: []types.LineString{{Points: []types.Point{{X: 1, Y: 1}, {X: 1, Y: -1}, {X: -1, Y: -1}, {X: -1, Y: 1}, {X: 1, Y: 1}}}}}},
			{int64(1), types.Polygon{Lines: []types.LineString{{Points: []types.Point{{X: 1, Y: 1}, {X: 1, Y: -1}, {X: -1, Y: -1}, {X: -1, Y: 1}, {X: 1, Y: 1}}}}}},
		},
	},
}

// These tests return the correct select query answer but the wrong write result.
var SkippedUpdateTests = []WriteQueryTest{
	{
		WriteQuery:          `UPDATE one_pk INNER JOIN two_pk on one_pk.pk = two_pk.pk1 SET one_pk.c1 = one_pk.c1 + 1, two_pk.c1 = two_pk.c2 + 1`,
		ExpectedWriteResult: []sql.Row{{NewUpdateResult(8, 6)}}, // TODO: Should be matched = 6
		SelectQuery:         "SELECT * FROM two_pk;",
		ExpectedSelect: []sql.Row{
			sql.NewRow(0, 0, 2, 1, 2, 3, 4),
			sql.NewRow(0, 1, 12, 11, 12, 13, 14),
			sql.NewRow(1, 0, 22, 21, 22, 23, 24),
			sql.NewRow(1, 1, 32, 31, 32, 33, 34),
		},
	},
	{
		WriteQuery:          `UPDATE othertable INNER JOIN tabletest on othertable.i2=3 and tabletest.i=3 SET othertable.s2 = 'fourth'`,
		ExpectedWriteResult: []sql.Row{{NewUpdateResult(1, 1)}},
		SelectQuery:         "SELECT * FROM othertable;",
		ExpectedSelect: []sql.Row{
			sql.NewRow("third", 1),
			sql.NewRow("second", 2),
			sql.NewRow("fourth", 3),
		},
	},
}

func NewUpdateResult(matched, updated int) types.OkResult {
	return types.OkResult{
		RowsAffected: uint64(updated),
		Info:         plan.UpdateInfo{matched, updated, 0},
	}
}

var GenericUpdateErrorTests = []GenericErrorQueryTest{
	{
		Name:  "invalid table",
		Query: "UPDATE doesnotexist SET i = 0;",
	},
	{
		Name:  "missing binding",
		Query: "UPDATE mytable SET i = ?;",
	},
	{
		Name:  "wrong number of columns",
		Query: `UPDATE mytable SET i = ("one", "two");`,
	},
	{
		Name:  "type mismatch: string -> int",
		Query: `UPDATE mytable SET i = "one"`,
	},
	{
		Name:  "type mismatch: string -> float",
		Query: `UPDATE floattable SET f64 = "one"`,
	},
	{
		Name:  "type mismatch: string -> uint",
		Query: `UPDATE typestable SET f64 = "one"`,
	},
	{
		Name:  "invalid column set",
		Query: "UPDATE mytable SET z = 0;",
	},
	{
		Name:  "invalid column set value",
		Query: "UPDATE mytable SET i = z;",
	},
	{
		Name:  "invalid column where",
		Query: "UPDATE mytable SET s = 'hi' WHERE z = 1;",
	},
	{
		Name:  "invalid column order by",
		Query: "UPDATE mytable SET s = 'hi' ORDER BY z;",
	},
	{
		Name:  "negative limit",
		Query: "UPDATE mytable SET s = 'hi' LIMIT -1;",
	},
	{
		Name:  "negative offset",
		Query: "UPDATE mytable SET s = 'hi' LIMIT 1 OFFSET -1;",
	},
	{
		Name:  "set null on non-nullable",
		Query: "UPDATE mytable SET s = NULL;",
	},
	{
		Name:  "targets join",
		Query: "UPDATE mytable one, mytable two SET s = NULL;",
	},
	{
		Name:  "targets subquery alias",
		Query: "UPDATE (SELECT * FROM mytable) mytable SET s = NULL;",
	},
}

var UpdateIgnoreTests = []WriteQueryTest{
	{
		WriteQuery:          "UPDATE IGNORE mytable SET i = 2 where i = 1",
		ExpectedWriteResult: []sql.Row{{NewUpdateResult(1, 0)}},
		SelectQuery:         "SELECT * FROM mytable order by i",
		ExpectedSelect: []sql.Row{
			sql.NewRow(1, "first row"),
			sql.NewRow(2, "second row"),
			sql.NewRow(3, "third row"),
		},
	},
	{
		WriteQuery:          "UPDATE IGNORE mytable SET i = i+1 where i = 1",
		ExpectedWriteResult: []sql.Row{{NewUpdateResult(1, 0)}},
		SelectQuery:         "SELECT * FROM mytable order by i",
		ExpectedSelect: []sql.Row{
			sql.NewRow(1, "first row"),
			sql.NewRow(2, "second row"),
			sql.NewRow(3, "third row"),
		},
	},
}

var UpdateIgnoreScripts = []ScriptTest{
	{
		Name: "UPDATE IGNORE with primary keys and indexes",
		SetUpScript: []string{
			"CREATE TABLE pkTable(pk int, val int, primary key(pk, val))",
			"CREATE TABLE idxTable(pk int primary key, val int UNIQUE)",
			"INSERT INTO pkTable VALUES (1, 1), (2, 2), (3, 3)",
			"INSERT INTO idxTable VALUES (1, 1), (2, 2), (3, 3)",
		},
		Assertions: []ScriptTestAssertion{
			{
				Query:                 "UPDATE IGNORE pkTable set pk = pk + 1, val = val + 1",
				Expected:              []sql.Row{{NewUpdateResult(3, 1)}},
				ExpectedWarningsCount: 2,
				ExpectedWarning:       mysql.ERDupEntry,
			},
			{
				Query:    "SELECT * FROM pkTable order by pk",
				Expected: []sql.Row{{1, 1}, {2, 2}, {4, 4}},
			},
			{
				Query:                 "UPDATE IGNORE idxTable set val = val + 1",
				Expected:              []sql.Row{{NewUpdateResult(3, 1)}},
				ExpectedWarningsCount: 2,
				ExpectedWarning:       mysql.ERDupEntry,
			},
			{
				Query:    "SELECT * FROM idxTable order by pk",
				Expected: []sql.Row{{1, 1}, {2, 2}, {3, 4}},
			},
			{
				Query:    "UPDATE IGNORE pkTable set val = val + 1 where pk = 2",
				Expected: []sql.Row{{NewUpdateResult(1, 1)}},
			},
			{
				Query:    "SELECT * FROM pkTable order by pk",
				Expected: []sql.Row{{1, 1}, {2, 3}, {4, 4}},
			},
			{
				Query:                 "UPDATE IGNORE pkTable SET pk = NULL",
				Expected:              []sql.Row{{NewUpdateResult(3, 3)}},
				ExpectedWarningsCount: 3,
				ExpectedWarning:       mysql.ERBadNullError,
			},
			{
				Query:    "SELECT * FROM pkTable order by pk",
				Expected: []sql.Row{{0, 1}, {0, 3}, {0, 4}},
			},
			{
				Query:    "UPDATE IGNORE pkTable SET val = NULL",
				Expected: []sql.Row{{NewUpdateResult(3, 1)}},
			},
			{
				Query:    "SELECT * FROM pkTable order by pk",
				Expected: []sql.Row{{0, 0}, {0, 3}, {0, 4}},
			},
			{
				Query:                 "UPDATE IGNORE idxTable set pk = pk + 1, val = val + 1", // two bad updates
				Expected:              []sql.Row{{NewUpdateResult(3, 1)}},
				ExpectedWarningsCount: 2,
				ExpectedWarning:       mysql.ERDupEntry,
			},
			{
				Query:    "SELECT * FROM idxTable order by pk",
				Expected: []sql.Row{{1, 1}, {2, 2}, {4, 5}},
			},
		},
	},
	{
		Name: "UPDATE IGNORE with type conversions",
		SetUpScript: []string{
			"CREATE TABLE t1 (pk int primary key, v1 int, v2 int)",
			"INSERT INTO t1 VALUES (1, 1, 1)",
		},
		Assertions: []ScriptTestAssertion{
			{
				Query:                 "UPDATE IGNORE t1 SET v1 = 'dsddads'",
				Expected:              []sql.Row{{NewUpdateResult(1, 1)}},
				ExpectedWarningsCount: 1,
				ExpectedWarning:       mysql.ERTruncatedWrongValueForField,
			},
			{
				Query:    "SELECT * FROM t1",
				Expected: []sql.Row{{1, 0, 1}},
			},
			{
				Query:                 "UPDATE IGNORE t1 SET pk = 'dasda', v2 = 'dsddads'",
				Expected:              []sql.Row{{NewUpdateResult(1, 1)}},
				ExpectedWarningsCount: 2,
				ExpectedWarning:       mysql.ERTruncatedWrongValueForField,
			},
			{
				Query:    "SELECT * FROM t1",
				Expected: []sql.Row{{0, 0, 0}},
			},
		},
	},
	{
		Name: "UPDATE IGNORE with foreign keys",
		SetUpScript: []string{
			"CREATE TABLE colors ( id INT NOT NULL, color VARCHAR(32) NOT NULL, PRIMARY KEY (id), INDEX color_index(color));",
			"CREATE TABLE objects (id INT NOT NULL, name VARCHAR(64) NOT NULL,color VARCHAR(32), PRIMARY KEY(id),FOREIGN KEY (color) REFERENCES colors(color));",
			"INSERT INTO colors (id,color) VALUES (1,'red'),(2,'green'),(3,'blue'),(4,'purple');",
			"INSERT INTO objects (id,name,color) VALUES (1,'truck','red'),(2,'ball','green'),(3,'shoe','blue');",
		},
		Assertions: []ScriptTestAssertion{
			{
				Query:                 "UPDATE IGNORE objects SET color = 'orange' where id = 2",
				Expected:              []sql.Row{{NewUpdateResult(1, 0)}},
				ExpectedWarningsCount: 1,
				ExpectedWarning:       mysql.ErNoReferencedRow2,
			},
			{
				Query:    "SELECT * FROM objects ORDER BY id",
				Expected: []sql.Row{{1, "truck", "red"}, {2, "ball", "green"}, {3, "shoe", "blue"}},
			},
		},
	},
	{
		Name: "UPDATE IGNORE with check constraints",
		SetUpScript: []string{
			"CREATE TABLE checksTable(pk int primary key)",
			"ALTER TABLE checksTable ADD CONSTRAINT mycx CHECK (pk < 5)",
			"INSERT INTO checksTable VALUES (1),(2),(3),(4)",
		},
		Assertions: []ScriptTestAssertion{
			{
				Query:                 "UPDATE IGNORE checksTable SET pk = pk + 1 where pk = 4",
				Expected:              []sql.Row{{NewUpdateResult(1, 0)}},
				ExpectedWarningsCount: 1,
				ExpectedWarning:       3819,
			},
			{
				Query:    "SELECT * from checksTable ORDER BY pk",
				Expected: []sql.Row{{1}, {2}, {3}, {4}},
			},
		},
	},
	{
		// https://github.com/dolthub/dolt/issues/12218
		Name:    "UPDATE IGNORE truncates VARCHAR by character count for string, datetime, integer and binary values",
		Dialect: "mysql",
		SetUpScript: []string{
			"CREATE TABLE v (b VARCHAR(4))",
			"INSERT INTO v VALUES ('abcd')",
		},
		Assertions: []ScriptTestAssertion{
			{
				Query:                 "UPDATE IGNORE v SET b = 'éééééé'",
				Expected:              []sql.Row{{NewUpdateResult(1, 1)}},
				ExpectedWarning:       mysql.ERWarnDataTruncated,
				ExpectedWarningsCount: 1,
			},
			{
				Query:    "SELECT b, CHAR_LENGTH(b) FROM v",
				Expected: []sql.Row{{"éééé", 4}},
			},
			{
				Query:                 "UPDATE IGNORE v SET b = CAST('2020-01-01' AS DATETIME)",
				Expected:              []sql.Row{{NewUpdateResult(1, 1)}},
				ExpectedWarning:       mysql.ERWarnDataTruncated,
				ExpectedWarningsCount: 1,
			},
			{
				Query:    "SELECT b FROM v",
				Expected: []sql.Row{{"2020"}},
			},
			{
				Query:                 "UPDATE IGNORE v SET b = 123456",
				Expected:              []sql.Row{{NewUpdateResult(1, 1)}},
				ExpectedWarning:       mysql.ERWarnDataTruncated,
				ExpectedWarningsCount: 1,
			},
			{
				Query:    "SELECT b FROM v",
				Expected: []sql.Row{{"1234"}},
			},
			{
				Query:                 "UPDATE IGNORE v SET b = X'616263646566'",
				Expected:              []sql.Row{{NewUpdateResult(1, 1)}},
				ExpectedWarning:       mysql.ERWarnDataTruncated,
				ExpectedWarningsCount: 1,
			},
			{
				Query:    "SELECT b FROM v",
				Expected: []sql.Row{{"abcd"}},
			},
		},
	},
	{
		// https://github.com/dolthub/dolt/issues/12218
		Name:    "UPDATE IGNORE reports each truncated column",
		Dialect: "mysql",
		SetUpScript: []string{
			"CREATE TABLE u (a VARCHAR(2), b VARCHAR(2))",
			"INSERT INTO u VALUES ('x', 'y')",
			"CREATE TABLE m (id INT PRIMARY KEY, b VARCHAR(2))",
			"INSERT INTO m VALUES (1, 'a'), (2, 'b'), (3, 'c')",
		},
		Assertions: []ScriptTestAssertion{
			{
				Query:                 "UPDATE IGNORE u SET a = 'aaa', b = 'bbb'",
				Expected:              []sql.Row{{NewUpdateResult(1, 1)}},
				ExpectedWarning:       mysql.ERWarnDataTruncated,
				ExpectedWarningsCount: 2,
			},
			{
				Query:    "SELECT a, b FROM u",
				Expected: []sql.Row{{"aa", "bb"}},
			},
			{
				Query:                           "UPDATE IGNORE m SET b = 'xyz' WHERE id = 2",
				Expected:                        []sql.Row{{NewUpdateResult(1, 1)}},
				ExpectedWarning:                 mysql.ERWarnDataTruncated,
				ExpectedWarningsCount:           1,
				ExpectedWarningMessageSubstring: "Data truncated for column 'b'",
			},
			{
				Query:                 "UPDATE IGNORE m SET b = 'xyz'",
				Expected:              []sql.Row{{NewUpdateResult(3, 2)}},
				ExpectedWarning:       mysql.ERWarnDataTruncated,
				ExpectedWarningsCount: 3,
			},
			{
				Query:    "SELECT id, b FROM m ORDER BY id",
				Expected: []sql.Row{{1, "xy"}, {2, "xy"}, {3, "xy"}},
			},
		},
	},
}

var UpdateErrorTests = []QueryErrorTest{
	{
		Query:       `UPDATE keyless INNER JOIN one_pk on keyless.c0 = one_pk.pk SET keyless.c0 = keyless.c0 + 1`,
		ExpectedErr: sql.ErrUnsupportedFeature,
	},
	{
		Query:       `UPDATE people set height_inches = null where height_inches < 100`,
		ExpectedErr: sql.ErrInsertIntoNonNullableProvidedNull,
	},
	{
		Query:       `UPDATE people SET height_inches = IF(SUM(height_inches) % 2 = 0, 42, height_inches)`,
		ExpectedErr: sql.ErrAggregationUnsupported,
	},
	{
		Query:       `UPDATE people SET height_inches = IF(SUM(*) % 2 = 0, 42, height_inches)`,
		ExpectedErr: sql.ErrSyntaxError,
	},
	{
		Query:       `UPDATE people SET height_inches = IF(ROW_NUMBER() OVER() % 2 = 0, 42, height_inches)`,
		ExpectedErr: sql.ErrWindowUnsupported,
	},
}

var UpdateErrorScripts = []ScriptTest{
	{
		Name: "try updating string that is too long",
		SetUpScript: []string{
			"create table bad (s varchar(9))",
			"insert into bad values ('good')",
		},
		Query:       "update bad set s = '1234567890'",
		ExpectedErr: sql.ErrDataTooLongForColumn,
	},
	{
		// https://github.com/dolthub/go-mysql-server/pull/4114
		// https://github.com/dolthub/dolt/issues/2173
		Name:    "data too long on update",
		Dialect: "mysql",
		SetUpScript: []string{
			"CREATE TABLE s (id INT PRIMARY KEY, v VARCHAR(2), c CHAR(2), b BINARY(2), vb VARBINARY(2), tt TINYTEXT, tb TINYBLOB)",
			"INSERT INTO s VALUES (1, 'ok', 'ok', 'ok', 'ok', 'ok', 'ok'), (2, 'ok', 'ok', 'ok', 'ok', 'ok', 'ok')",
		},
		Assertions: []ScriptTestAssertion{
			{
				Query:          "UPDATE s SET v = 'é日a' WHERE id = 1",
				ExpectedErr:    sql.ErrDataTooLongForColumn,
				ExpectedErrStr: "Data too long for column 'v' at row 1",
			},
			{
				Query:          "UPDATE s SET v = CASE WHEN id = 2 THEN 'long' ELSE 'ok' END ORDER BY id",
				ExpectedErr:    sql.ErrDataTooLongForColumn,
				ExpectedErrStr: "Data too long for column 'v' at row 2",
			},
			{
				Query:          "UPDATE s SET c = 'long' WHERE id = 1",
				ExpectedErr:    sql.ErrDataTooLongForColumn,
				ExpectedErrStr: "Data too long for column 'c' at row 1",
			},
			{
				Query:          "UPDATE s SET b = 'long' WHERE id = 1",
				ExpectedErr:    sql.ErrDataTooLongForColumn,
				ExpectedErrStr: "Data too long for column 'b' at row 1",
			},
			{
				Query:          "UPDATE s SET vb = 'long' WHERE id = 1",
				ExpectedErr:    sql.ErrDataTooLongForColumn,
				ExpectedErrStr: "Data too long for column 'vb' at row 1",
			},
			{
				Query:          "UPDATE s SET tt = REPEAT('a', 256) WHERE id = 1",
				ExpectedErr:    sql.ErrDataTooLongForColumn,
				ExpectedErrStr: "Data too long for column 'tt' at row 1",
			},
			{
				Query:          "UPDATE s SET tb = REPEAT('a', 256) WHERE id = 1",
				ExpectedErr:    sql.ErrDataTooLongForColumn,
				ExpectedErrStr: "Data too long for column 'tb' at row 1",
			},
		},
	},
	{
		// A derived table, CTE or view is not updatable, even when it selects every column of a base table and is aliased
		// with that table's name, or with the name of another table in the UPDATE.
		Name:    "UPDATE and DELETE cannot target a derived table, CTE or view",
		Dialect: "mysql",
		SetUpScript: []string{
			"CREATE DATABASE o",
			"CREATE TABLE w (id INT PRIMARY KEY, v VARCHAR(20))",
			"CREATE TABLE p (id INT PRIMARY KEY, secretish VARCHAR(20))",
			"CREATE TABLE p2 (id INT PRIMARY KEY, v VARCHAR(20))",
			"CREATE TABLE o.p (id INT PRIMARY KEY, secretish VARCHAR(20))",
			"INSERT INTO w VALUES (1, 'w0')",
			"INSERT INTO p VALUES (1, 'p0')",
			"INSERT INTO p2 VALUES (1, 'p2_0')",
			"INSERT INTO o.p VALUES (1, 'op0')",
			"CREATE VIEW vp AS SELECT * FROM p",
		},
		Assertions: []ScriptTestAssertion{
			{
				Query:          "UPDATE w a JOIN (SELECT * FROM p) AS p ON TRUE SET p.secretish = 'j'",
				ExpectedErr:    sql.ErrNonUpdatableTable,
				ExpectedErrStr: "The target table p of the UPDATE is not updatable",
			},
			{
				Query:       "UPDATE w a, (SELECT * FROM p) AS p SET p.secretish = 'c' WHERE p.id = 1",
				ExpectedErr: sql.ErrNonUpdatableTable,
			},
			{
				Query:       "WITH w2 AS (SELECT * FROM p) UPDATE w a JOIN w2 AS p ON TRUE SET p.secretish = 't'",
				ExpectedErr: sql.ErrNonUpdatableTable,
			},
			{
				Query:       "WITH p AS (SELECT * FROM p) UPDATE w a JOIN p ON TRUE SET p.secretish = 't'",
				ExpectedErr: sql.ErrNonUpdatableTable,
			},
			{
				Query:       "UPDATE w a JOIN LATERAL (SELECT * FROM p) AS p ON TRUE SET p.secretish = 'l'",
				ExpectedErr: sql.ErrNonUpdatableTable,
			},
			{
				Query:       "UPDATE w a JOIN (SELECT * FROM (SELECT * FROM p) AS p) AS p ON TRUE SET p.secretish = 'n'",
				ExpectedErr: sql.ErrNonUpdatableTable,
			},
			{
				Query:       "UPDATE w a JOIN (SELECT * FROM o.p) AS p ON TRUE SET p.secretish = 'o'",
				ExpectedErr: sql.ErrNonUpdatableTable,
			},
			{
				Query:       "UPDATE (SELECT * FROM w) AS w JOIN (SELECT * FROM p) AS p ON TRUE SET p.secretish = 'b'",
				ExpectedErr: sql.ErrNonUpdatableTable,
			},
			{
				Query:       "UPDATE (SELECT * FROM p) AS p SET p.secretish = 's'",
				ExpectedErr: sql.ErrNonUpdatableTable,
			},
			{
				// The derived table's alias shadows w, which must not be written in its place.
				Query:          "UPDATE w a JOIN (SELECT * FROM p) AS w ON TRUE SET w.secretish = 'V1'",
				ExpectedErr:    sql.ErrNonUpdatableTable,
				ExpectedErrStr: "The target table w of the UPDATE is not updatable",
			},
			{
				Query:       "UPDATE w a, (SELECT * FROM p) AS w SET w.secretish = 'V2' WHERE w.id = 1",
				ExpectedErr: sql.ErrNonUpdatableTable,
			},
			{
				Query:       "WITH c AS (SELECT * FROM p) UPDATE w a JOIN c AS w ON TRUE SET w.secretish = 'V3'",
				ExpectedErr: sql.ErrNonUpdatableTable,
			},
			{
				Query:       "UPDATE w a JOIN (SELECT * FROM p2) AS w ON TRUE SET w.v = 'V5'",
				ExpectedErr: sql.ErrNonUpdatableTable,
			},
			{
				Query:       "UPDATE w a JOIN (SELECT * FROM p2) AS w ON TRUE SET a.v = 'V6a', w.v = 'V6w'",
				ExpectedErr: sql.ErrNonUpdatableTable,
			},
			{
				Query:       "UPDATE w a JOIN vp AS p ON TRUE SET p.secretish = 'VW1'",
				ExpectedErr: sql.ErrNonUpdatableTable,
			},
			{
				Query:       "UPDATE w a JOIN (SELECT * FROM vp) AS p ON TRUE SET p.secretish = 'VW2'",
				ExpectedErr: sql.ErrNonUpdatableTable,
			},
			{
				Query:          "DELETE p FROM w a JOIN (SELECT * FROM p) AS p ON TRUE",
				ExpectedErr:    sql.ErrNonUpdatableTable,
				ExpectedErrStr: "The target table p of the DELETE is not updatable",
			},
			{
				Query:       "WITH c AS (SELECT * FROM p) DELETE c FROM w JOIN c ON TRUE",
				ExpectedErr: sql.ErrNonUpdatableTable,
			},
			{
				Query:       "DELETE w FROM w a JOIN (SELECT * FROM p) AS w ON TRUE",
				ExpectedErr: sql.ErrNonUpdatableTable,
			},
			{
				Query:    "SELECT * FROM w",
				Expected: []sql.Row{{1, "w0"}},
			},
			{
				Query:    "SELECT * FROM p",
				Expected: []sql.Row{{1, "p0"}},
			},
			{
				Query:    "SELECT * FROM p2",
				Expected: []sql.Row{{1, "p2_0"}},
			},
			{
				Query:    "SELECT * FROM o.p",
				Expected: []sql.Row{{1, "op0"}},
			},
		},
	},
}

var ZeroTime = time.Date(0000, 0, 0, 0, 0, 0, 0, time.UTC)
var Jan1Noon = time.Date(2000, time.January, 1, 12, 0, 0, 0, time.UTC)
var Dec15_1_30 = time.Date(2023, time.December, 15, 1, 30, 0, 0, time.UTC)
var Oct2Midnight = time.Date(2020, time.October, 2, 0, 0, 0, 0, time.UTC)
var OnUpdateExprScripts = []ScriptTest{
	{
		Name: "error cases",
		SetUpScript: []string{
			"create table t (i int, ts timestamp);",
		},
		Assertions: []ScriptTestAssertion{
			{
				Query:          "create table tt (i int, j int on update (5))",
				ExpectedErrStr: "syntax error at position 42 near 'update'",
			},
			{
				Query:       "create table tt (i int, j int on update current_timestamp)",
				ExpectedErr: sql.ErrInvalidOnUpdate,
			},
			{
				Query:       "create table tt (i int, d date on update current_timestamp)",
				ExpectedErr: sql.ErrInvalidOnUpdate,
			},
			{
				Query:       "create table tt (i int, ts timestamp on update now(1))",
				ExpectedErr: sql.ErrInvalidOnUpdate,
			},
			{
				Query:       "create table tt (i int, ts timestamp(6) on update now(3))",
				ExpectedErr: sql.ErrInvalidOnUpdate,
			},
			{
				Query:       "create table tt (i int, ts timestamp(3) on update now(6))",
				ExpectedErr: sql.ErrInvalidOnUpdate,
			},
			{
				Query:       "create table tt (i int, ts timestamp on update current_timestamp(1))",
				ExpectedErr: sql.ErrInvalidOnUpdate,
			},
			{
				Query:       "create table tt (i int, ts timestamp on update current_timestamp(100))",
				ExpectedErr: sql.ErrInvalidOnUpdate,
			},
			{
				Query:       "create table tt (i int, ts timestamp on update localtime(1))",
				ExpectedErr: sql.ErrInvalidOnUpdate,
			},
			{
				Query:       "create table tt (i int, ts timestamp on update localtimestamp(1))",
				ExpectedErr: sql.ErrInvalidOnUpdate,
			},
			{
				Query:          "alter table t modify column ts timestamp on update (5)",
				ExpectedErrStr: "syntax error at position 53 near 'update'",
			},
			{
				Query:       "alter table t modify column t int on update current_timestamp",
				ExpectedErr: sql.ErrInvalidOnUpdate,
			},
			{
				Query:       "alter table t modify column t date on update current_timestamp",
				ExpectedErr: sql.ErrInvalidOnUpdate,
			},
			{
				Query:          "select current_timestamp(i) from t",
				ExpectedErrStr: "syntax error at position 27 near 'i'",
			},
		},
	},
	{
		Name: "basic case",
		SetUpScript: []string{
			"create table t (i int, ts timestamp default null on update current_timestamp);",
			"insert into t(i) values (1), (2), (3);",
		},
		Assertions: []ScriptTestAssertion{
			{
				Query: "show create table t",
				Expected: []sql.Row{
					{"t", "CREATE TABLE `t` (\n" +
						"  `i` int,\n" +
						"  `ts` timestamp DEFAULT NULL ON UPDATE CURRENT_TIMESTAMP\n" +
						") ENGINE=InnoDB DEFAULT CHARSET=utf8mb4 COLLATE=utf8mb4_0900_bin"},
				},
			},
			{
				SkipResultCheckOnServerEngine: true,
				Query:                         "select * from t order by i;",
				Expected: []sql.Row{
					{1, nil},
					{2, nil},
					{3, nil},
				},
			},
			{
				Query: "update t set i = 10 where i = 1;",
				Expected: []sql.Row{
					{types.OkResult{RowsAffected: 1, Info: plan.UpdateInfo{Matched: 1, Updated: 1}}},
				},
			},
			{
				// This shouldn't update anything
				// https://github.com/dolthub/dolt/issues/10657
				Query: "update t set i = 2 where i = 2;",
				Expected: []sql.Row{
					{types.OkResult{RowsAffected: 0, Info: plan.UpdateInfo{Matched: 1, Updated: 0}}},
				},
			},
			{
				SkipResultCheckOnServerEngine: true,
				Query:                         "select * from t order by i;",
				Expected: []sql.Row{
					{2, nil},
					{3, nil},
					{10, Dec15_1_30},
				},
			},
			{
				Query: "update t set i = 100",
				Expected: []sql.Row{
					{types.OkResult{RowsAffected: 3, Info: plan.UpdateInfo{Matched: 3, Updated: 3}}},
				},
			},
			{
				Query: "select * from t order by i;",
				Expected: []sql.Row{
					{100, Dec15_1_30},
					{100, Dec15_1_30},
					{100, Dec15_1_30},
				},
			},
			{
				// updating timestamp itself blocks on update
				Query: "update t set ts = timestamp('2020-10-2')",
				Expected: []sql.Row{
					{types.OkResult{RowsAffected: 3, Info: plan.UpdateInfo{Matched: 3, Updated: 3}}},
				},
			},
			{
				Query: "select * from t;",
				Expected: []sql.Row{
					{100, Oct2Midnight},
					{100, Oct2Midnight},
					{100, Oct2Midnight},
				},
			},
		},
	},
	{
		Name: "precision 3",
		SetUpScript: []string{
			"create table t (i int, ts timestamp(3) default null on update current_timestamp(3));",
			"insert into t(i) values (1), (2), (3);",
		},
		Assertions: []ScriptTestAssertion{
			{
				Query: "show create table t",
				Expected: []sql.Row{
					{"t", "CREATE TABLE `t` (\n" +
						"  `i` int,\n" +
						"  `ts` timestamp(3) DEFAULT NULL ON UPDATE CURRENT_TIMESTAMP(3)\n" +
						") ENGINE=InnoDB DEFAULT CHARSET=utf8mb4 COLLATE=utf8mb4_0900_bin"},
				},
			},
			{
				SkipResultCheckOnServerEngine: true,
				Query:                         "select * from t order by i;",
				Expected: []sql.Row{
					{1, nil},
					{2, nil},
					{3, nil},
				},
			},
			{
				Query: "update t set i = 10 where i = 1;",
				Expected: []sql.Row{
					{types.OkResult{RowsAffected: 1, Info: plan.UpdateInfo{Matched: 1, Updated: 1}}},
				},
			},
			{
				SkipResultCheckOnServerEngine: true,
				Query:                         "select * from t order by i;",
				Expected: []sql.Row{
					{2, nil},
					{3, nil},
					{10, Dec15_1_30},
				},
			},
			{
				Query: "update t set i = 100",
				Expected: []sql.Row{
					{types.OkResult{RowsAffected: 3, Info: plan.UpdateInfo{Matched: 3, Updated: 3}}},
				},
			},
			{
				Query: "select * from t order by i;",
				Expected: []sql.Row{
					{100, Dec15_1_30},
					{100, Dec15_1_30},
					{100, Dec15_1_30},
				},
			},
			{
				// updating timestamp itself blocks on update
				Query: "update t set ts = timestamp('2020-10-2')",
				Expected: []sql.Row{
					{types.OkResult{RowsAffected: 3, Info: plan.UpdateInfo{Matched: 3, Updated: 3}}},
				},
			},
			{
				Query: "select * from t;",
				Expected: []sql.Row{
					{100, Oct2Midnight},
					{100, Oct2Midnight},
					{100, Oct2Midnight},
				},
			},
		},
	},
	{
		Name: "precision 6",
		SetUpScript: []string{
			"create table t (i int, ts timestamp(6) default null on update current_timestamp(6));",
			"insert into t(i) values (1), (2), (3);",
		},
		Assertions: []ScriptTestAssertion{
			{
				Query: "show create table t",
				Expected: []sql.Row{
					{"t", "CREATE TABLE `t` (\n" +
						"  `i` int,\n" +
						"  `ts` timestamp(6) DEFAULT NULL ON UPDATE CURRENT_TIMESTAMP(6)\n" +
						") ENGINE=InnoDB DEFAULT CHARSET=utf8mb4 COLLATE=utf8mb4_0900_bin"},
				},
			},
			{
				SkipResultCheckOnServerEngine: true,
				Query:                         "select * from t order by i;",
				Expected: []sql.Row{
					{1, nil},
					{2, nil},
					{3, nil},
				},
			},
			{
				Query: "update t set i = 10 where i = 1;",
				Expected: []sql.Row{
					{types.OkResult{RowsAffected: 1, Info: plan.UpdateInfo{Matched: 1, Updated: 1}}},
				},
			},
			{
				SkipResultCheckOnServerEngine: true,
				Query:                         "select * from t order by i;",
				Expected: []sql.Row{
					{2, nil},
					{3, nil},
					{10, Dec15_1_30},
				},
			},
			{
				Query: "update t set i = 100",
				Expected: []sql.Row{
					{types.OkResult{RowsAffected: 3, Info: plan.UpdateInfo{Matched: 3, Updated: 3}}},
				},
			},
			{
				Query: "select * from t order by i;",
				Expected: []sql.Row{
					{100, Dec15_1_30},
					{100, Dec15_1_30},
					{100, Dec15_1_30},
				},
			},
			{
				// updating timestamp itself blocks on update
				Query: "update t set ts = timestamp('2020-10-2')",
				Expected: []sql.Row{
					{types.OkResult{RowsAffected: 3, Info: plan.UpdateInfo{Matched: 3, Updated: 3}}},
				},
			},
			{
				Query: "select * from t;",
				Expected: []sql.Row{
					{100, Oct2Midnight},
					{100, Oct2Midnight},
					{100, Oct2Midnight},
				},
			},
		},
	},
	{
		Name: "default time is current time",
		SetUpScript: []string{
			"create table t (i int, ts timestamp default current_timestamp on update current_timestamp);",
			"insert into t(i) values (1), (2), (3);",
		},
		Assertions: []ScriptTestAssertion{
			{
				Query: "show create table t",
				Expected: []sql.Row{
					{"t", "CREATE TABLE `t` (\n" +
						"  `i` int,\n" +
						"  `ts` timestamp DEFAULT CURRENT_TIMESTAMP ON UPDATE CURRENT_TIMESTAMP\n" +
						") ENGINE=InnoDB DEFAULT CHARSET=utf8mb4 COLLATE=utf8mb4_0900_bin"},
				},
			},
			{
				Query: "select * from t order by i;",
				Expected: []sql.Row{
					{1, Jan1Noon},
					{2, Jan1Noon},
					{3, Jan1Noon},
				},
			},
			{
				Query: "update t set i = 10 where i = 1;",
				Expected: []sql.Row{
					{types.OkResult{RowsAffected: 1, Info: plan.UpdateInfo{Matched: 1, Updated: 1}}},
				},
			},
			{
				Query: "select * from t order by i;",
				Expected: []sql.Row{
					{2, Jan1Noon},
					{3, Jan1Noon},
					{10, Dec15_1_30},
				},
			},
			{
				Query: "update t set i = 100",
				Expected: []sql.Row{
					{types.OkResult{RowsAffected: 3, Info: plan.UpdateInfo{Matched: 3, Updated: 3}}},
				},
			},
			{
				Query: "select * from t order by i;",
				Expected: []sql.Row{
					{100, Dec15_1_30},
					{100, Dec15_1_30},
					{100, Dec15_1_30},
				},
			},
			{
				// updating timestamp itself blocks on update
				Query: "update t set ts = timestamp('2020-10-2')",
				Expected: []sql.Row{
					{types.OkResult{RowsAffected: 3, Info: plan.UpdateInfo{Matched: 3, Updated: 3}}},
				},
			},
			{
				Query: "select * from t;",
				Expected: []sql.Row{
					{100, Oct2Midnight},
					{100, Oct2Midnight},
					{100, Oct2Midnight},
				},
			},
		},
	},
	{
		Name: "alter table",
		SetUpScript: []string{
			"create table t (i int, ts timestamp);",
			"insert into t(i) values (1), (2), (3);",
		},
		Assertions: []ScriptTestAssertion{
			{
				Query: "show create table t",
				Expected: []sql.Row{
					{"t", "CREATE TABLE `t` (\n" +
						"  `i` int,\n" +
						"  `ts` timestamp\n" +
						") ENGINE=InnoDB DEFAULT CHARSET=utf8mb4 COLLATE=utf8mb4_0900_bin"},
				},
			},
			{
				Query: "alter table t modify column ts timestamp default 0 on update current_timestamp;",
				Expected: []sql.Row{
					{types.NewOkResult(0)},
				},
			},
			{
				Query: "show create table t",
				Expected: []sql.Row{
					{"t", "CREATE TABLE `t` (\n" +
						"  `i` int,\n" +
						"  `ts` timestamp DEFAULT 0 ON UPDATE CURRENT_TIMESTAMP\n" +
						") ENGINE=InnoDB DEFAULT CHARSET=utf8mb4 COLLATE=utf8mb4_0900_bin"},
				},
			},
			{
				Query: "select * from t order by i;",
				Expected: []sql.Row{
					{1, nil},
					{2, nil},
					{3, nil},
				},
			},
			{
				Query: "update t set i = 10 where i = 1;",
				Expected: []sql.Row{
					{types.OkResult{RowsAffected: 1, Info: plan.UpdateInfo{Matched: 1, Updated: 1}}},
				},
			},
			{
				Query: "select * from t order by i;",
				Expected: []sql.Row{
					{2, nil},
					{3, nil},
					{10, Dec15_1_30},
				},
			},
			{
				Query: "update t set i = 100",
				Expected: []sql.Row{
					{types.OkResult{RowsAffected: 3, Info: plan.UpdateInfo{Matched: 3, Updated: 3}}},
				},
			},
			{
				Query: "select * from t order by i;",
				Expected: []sql.Row{
					{100, Dec15_1_30},
					{100, Dec15_1_30},
					{100, Dec15_1_30},
				},
			},
			{
				Query: "update t set ts = timestamp('2020-10-2')",
				Expected: []sql.Row{
					{types.OkResult{RowsAffected: 3, Info: plan.UpdateInfo{Matched: 3, Updated: 3}}},
				},
			},
			{
				Query: "select * from t;",
				Expected: []sql.Row{
					{100, Oct2Midnight},
					{100, Oct2Midnight},
					{100, Oct2Midnight},
				},
			},
		},
	},
	{
		Name: "multiple columns case",
		SetUpScript: []string{
			"create table t (i int primary key, ts timestamp default null on update current_timestamp, dt datetime default null on update current_timestamp);",
			"insert into t(i) values (1), (2), (3);",
		},
		Assertions: []ScriptTestAssertion{
			{
				Query: "show create table t",
				Expected: []sql.Row{
					{"t", "CREATE TABLE `t` (\n" +
						"  `i` int NOT NULL,\n" +
						"  `ts` timestamp DEFAULT NULL ON UPDATE CURRENT_TIMESTAMP,\n" +
						"  `dt` datetime DEFAULT NULL ON UPDATE CURRENT_TIMESTAMP,\n" +
						"  PRIMARY KEY (`i`)\n" +
						") ENGINE=InnoDB DEFAULT CHARSET=utf8mb4 COLLATE=utf8mb4_0900_bin"},
				},
			},
			{
				SkipResultCheckOnServerEngine: true,
				Query:                         "select * from t order by i;",
				Expected: []sql.Row{
					{1, nil, nil},
					{2, nil, nil},
					{3, nil, nil},
				},
			},
			{
				Query: "update t set i = 10 where i = 1;",
				Expected: []sql.Row{
					{types.OkResult{RowsAffected: 1, Info: plan.UpdateInfo{Matched: 1, Updated: 1}}},
				},
			},
			{
				SkipResultCheckOnServerEngine: true,
				Query:                         "select * from t order by i;",
				Expected: []sql.Row{
					{2, nil, nil},
					{3, nil, nil},
					{10, Dec15_1_30, Dec15_1_30},
				},
			},
			{
				Query: "update t set ts = timestamp('2020-10-2') where i = 2",
				Expected: []sql.Row{
					{types.OkResult{RowsAffected: 1, Info: plan.UpdateInfo{Matched: 1, Updated: 1}}},
				},
			},
			{
				SkipResultCheckOnServerEngine: true,
				Query:                         "select * from t order by i;",
				Expected: []sql.Row{
					{2, Oct2Midnight, Dec15_1_30},
					{3, nil, nil},
					{10, Dec15_1_30, Dec15_1_30},
				},
			},
		},
	},
	{
		// https://github.com/dolthub/dolt/issues/11774
		Name: "on update synonyms case",
		SetUpScript: []string{
			`create table t (
				i int primary key,
				ts1 timestamp default null on update now(),
				ts2 timestamp(3) default null on update localtime(3),
				ts3 datetime(6) default null on update localtimestamp(6),
				ts4 timestamp(3) default null on update current_timestamp(3)
			);`,
		},
		Assertions: []ScriptTestAssertion{
			{
				Query: "describe t;",
				Expected: []sql.Row{
					{"i", "int", "NO", "PRI", nil, ""},
					{"ts1", "timestamp", "YES", "", nil, "on update CURRENT_TIMESTAMP"},
					{"ts2", "timestamp(3)", "YES", "", nil, "on update CURRENT_TIMESTAMP(3)"},
					{"ts3", "datetime(6)", "YES", "", nil, "on update CURRENT_TIMESTAMP(6)"},
					{"ts4", "timestamp(3)", "YES", "", nil, "on update CURRENT_TIMESTAMP(3)"},
				},
			},
			{
				Query: "show columns from t;",
				Expected: []sql.Row{
					{"i", "int", "NO", "PRI", nil, ""},
					{"ts1", "timestamp", "YES", "", nil, "on update CURRENT_TIMESTAMP"},
					{"ts2", "timestamp(3)", "YES", "", nil, "on update CURRENT_TIMESTAMP(3)"},
					{"ts3", "datetime(6)", "YES", "", nil, "on update CURRENT_TIMESTAMP(6)"},
					{"ts4", "timestamp(3)", "YES", "", nil, "on update CURRENT_TIMESTAMP(3)"},
				},
			},
			{
				Query: "show full columns from t;",
				Expected: []sql.Row{
					{"i", "int", nil, "NO", "PRI", nil, "", "", ""},
					{"ts1", "timestamp", nil, "YES", "", nil, "on update CURRENT_TIMESTAMP", "", ""},
					{"ts2", "timestamp(3)", nil, "YES", "", nil, "on update CURRENT_TIMESTAMP(3)", "", ""},
					{"ts3", "datetime(6)", nil, "YES", "", nil, "on update CURRENT_TIMESTAMP(6)", "", ""},
					{"ts4", "timestamp(3)", nil, "YES", "", nil, "on update CURRENT_TIMESTAMP(3)", "", ""},
				},
			},
			{
				Query: "select column_name, extra from information_schema.columns where table_name = 't' order by ordinal_position;",
				Expected: []sql.Row{
					{"i", ""},
					{"ts1", "on update CURRENT_TIMESTAMP"},
					{"ts2", "on update CURRENT_TIMESTAMP(3)"},
					{"ts3", "on update CURRENT_TIMESTAMP(6)"},
					{"ts4", "on update CURRENT_TIMESTAMP(3)"},
				},
			},
		},
	},
	{
		Name: "dynamic extra column modifications",
		SetUpScript: []string{
			"create table t (id int primary key, ts timestamp);",
		},
		Assertions: []ScriptTestAssertion{
			{
				Query: "describe t;",
				Expected: []sql.Row{
					{"id", "int", "NO", "PRI", nil, ""},
					{"ts", "timestamp", "YES", "", nil, ""},
				},
			},
			{
				Query: "alter table t modify column ts timestamp on update current_timestamp;",
			},
			{
				Query: "describe t;",
				Expected: []sql.Row{
					{"id", "int", "NO", "PRI", nil, ""},
					{"ts", "timestamp", "YES", "", nil, "on update CURRENT_TIMESTAMP"},
				},
			},
			{
				Query: "alter table t modify column ts timestamp(3) default current_timestamp(3) on update current_timestamp(3);",
			},
			{
				Query: "describe t;",
				Expected: []sql.Row{
					{"id", "int", "NO", "PRI", nil, ""},
					{"ts", "timestamp(3)", "YES", "", "CURRENT_TIMESTAMP(3)", "DEFAULT_GENERATED on update CURRENT_TIMESTAMP(3)"},
				},
			},
			{
				Query: "select extra from information_schema.columns where table_name = 't' and column_name = 'ts';",
				Expected: []sql.Row{
					{"DEFAULT_GENERATED on update CURRENT_TIMESTAMP(3)"},
				},
			},
			{
				Query: "alter table t modify column ts timestamp(3) default null on update current_timestamp(3);",
			},
			{
				Query: "describe t;",
				Expected: []sql.Row{
					{"id", "int", "NO", "PRI", nil, ""},
					{"ts", "timestamp(3)", "YES", "", nil, "on update CURRENT_TIMESTAMP(3)"},
				},
			},
			{
				Query: "alter table t modify column ts timestamp(3) default current_timestamp(3);",
			},
			{
				Query: "describe t;",
				Expected: []sql.Row{
					{"id", "int", "NO", "PRI", nil, ""},
					{"ts", "timestamp(3)", "YES", "", "CURRENT_TIMESTAMP(3)", "DEFAULT_GENERATED"},
				},
			},
			{
				Query: "alter table t modify column ts timestamp(3) default '2020-01-01 00:00:00';",
			},
			{
				Query: "describe t;",
				Expected: []sql.Row{
					{"id", "int", "NO", "PRI", nil, ""},
					{"ts", "timestamp(3)", "YES", "", "2020-01-01 00:00:00.000", ""},
				},
			},
			{
				Query: "alter table t modify column ts timestamp(3) default null;",
			},
			{
				Query: "describe t;",
				Expected: []sql.Row{
					{"id", "int", "NO", "PRI", nil, ""},
					{"ts", "timestamp(3)", "YES", "", nil, ""},
				},
			},
		},
	},
	{
		// before update triggers that update the timestamp column block the on update
		Name: "before update trigger",
		SetUpScript: []string{
			"create table t (i int primary key, ts timestamp default null on update current_timestamp, dt datetime default null on update current_timestamp);",
			"create trigger trig before update on t for each row set new.ts = timestamp('2020-10-2');",
			"insert into t(i) values (1), (2), (3);",
		},
		Assertions: []ScriptTestAssertion{
			{
				Query: "update t set i = 10 where i = 1;",
				Expected: []sql.Row{
					{types.OkResult{RowsAffected: 1, Info: plan.UpdateInfo{Matched: 1, Updated: 1}}},
				},
			},
			{
				SkipResultCheckOnServerEngine: true,
				Query:                         "select * from t order by i;",
				Expected: []sql.Row{
					{2, nil, nil},
					{3, nil, nil},
					{10, Oct2Midnight, Dec15_1_30},
				},
			},
		},
	},
	{
		// update triggers that update other tables do not block on update
		Name: "after update trigger",
		SetUpScript: []string{
			"create table a (i int primary key);",
			"create table b (i int, ts timestamp default null on update current_timestamp, dt datetime default null on update current_timestamp);",
			"create trigger trig after update on a for each row update b set i = i + 1;",
			"insert into a values (0);",
			"insert into b(i) values (0);",
		},
		Assertions: []ScriptTestAssertion{
			{
				SkipResultCheckOnServerEngine: true,
				Query:                         "select * from b order by i;",
				Expected: []sql.Row{
					{0, nil, nil},
				},
			},
			{
				Query: "update a set i = 10;",
				Expected: []sql.Row{
					{types.OkResult{RowsAffected: 1, Info: plan.UpdateInfo{Matched: 1, Updated: 1}}},
				},
			},
			{
				Query: "select * from b order by i;",
				Expected: []sql.Row{
					{1, Dec15_1_30, Dec15_1_30},
				},
			},
		},
	},
	{
		Name: "insert triggers",
		SetUpScript: []string{
			"create table t (i int primary key);",
			"create table a (i int, ts timestamp default null on update current_timestamp, dt datetime default null on update current_timestamp);",
			"create table b (i int, ts timestamp default null on update current_timestamp, dt datetime default null on update current_timestamp);",
			"create trigger trigA after insert on t for each row update a set i = i + 1;",
			"create trigger trigB before insert on t for each row update b set i = i + 1;",
			"insert into a(i) values (0);",
			"insert into b(i) values (0);",
		},
		Assertions: []ScriptTestAssertion{
			{
				Query: "insert into t values (1);",
				Expected: []sql.Row{
					{types.OkResult{RowsAffected: 1}},
				},
			},
			{
				Query: "select * from a order by i;",
				Expected: []sql.Row{
					{1, Dec15_1_30, Dec15_1_30},
				},
			},
			{
				Query: "select * from b order by i;",
				Expected: []sql.Row{
					{1, Dec15_1_30, Dec15_1_30},
				},
			},
		},
	},
	{
		// Foreign Key Cascade Update does NOT trigger on update on child table
		Name: "foreign key tests",
		SetUpScript: []string{
			"create table parent (i int primary key);",
			"create table child (i int primary key, ts timestamp default null on update current_timestamp, foreign key (i) references parent(i) on update cascade);",
			"insert into parent values (1);",
			"insert into child(i) values (1);",
		},
		Assertions: []ScriptTestAssertion{
			{
				Query: "update parent set i = 10;",
				Expected: []sql.Row{
					{types.OkResult{RowsAffected: 1, Info: plan.UpdateInfo{Matched: 1, Updated: 1}}},
				},
			},
			{
				SkipResultCheckOnServerEngine: true,
				Query:                         "select * from child;",
				Expected: []sql.Row{
					{10, nil},
				},
			},
		},
	},
	{
		Name: "stored procedure tests",
		SetUpScript: []string{
			"create table t (i int, ts timestamp default null on update current_timestamp);",
			"insert into t(i) values (0);",
			"create procedure p() update t set i = i + 1;",
		},
		Assertions: []ScriptTestAssertion{
			{
				// call depends on stored procedure stmt for whether to use 'query' or 'exec' from go sql driver.
				SkipResultCheckOnServerEngine: true,
				Query:                         "call p();",
				Expected: []sql.Row{
					{types.OkResult{RowsAffected: 1, Info: plan.UpdateInfo{Matched: 1, Updated: 1}}},
				},
			},
			{
				Query: "select * from t;",
				Expected: []sql.Row{
					{1, Dec15_1_30},
				},
			},
		},
	},
	{
		Name: "now() synonyms",
		SetUpScript: []string{
			"create table t (i int, ts timestamp);",
		},
		Assertions: []ScriptTestAssertion{
			{
				Query: "create table t1 (i int, ts timestamp on update now())",
				Expected: []sql.Row{
					{types.NewOkResult(0)},
				},
			},
			{
				Query: "show create table t1;",
				Expected: []sql.Row{
					{"t1", "CREATE TABLE `t1` (\n" +
						"  `i` int,\n" +
						"  `ts` timestamp ON UPDATE CURRENT_TIMESTAMP\n" +
						") ENGINE=InnoDB DEFAULT CHARSET=utf8mb4 COLLATE=utf8mb4_0900_bin"},
				},
			},
			{
				Query: "create table t2 (i int, ts timestamp on update now(0))",
				Expected: []sql.Row{
					{types.NewOkResult(0)},
				},
			},
			{
				Query: "show create table t2;",
				Expected: []sql.Row{
					{"t2", "CREATE TABLE `t2` (\n" +
						"  `i` int,\n" +
						"  `ts` timestamp ON UPDATE CURRENT_TIMESTAMP\n" +
						") ENGINE=InnoDB DEFAULT CHARSET=utf8mb4 COLLATE=utf8mb4_0900_bin"},
				},
			},
			{
				Query: "create table t3 (i int, ts timestamp on update localtime)",
				Expected: []sql.Row{
					{types.NewOkResult(0)},
				},
			},
			{
				Query: "show create table t3;",
				Expected: []sql.Row{
					{"t3", "CREATE TABLE `t3` (\n" +
						"  `i` int,\n" +
						"  `ts` timestamp ON UPDATE CURRENT_TIMESTAMP\n" +
						") ENGINE=InnoDB DEFAULT CHARSET=utf8mb4 COLLATE=utf8mb4_0900_bin"},
				},
			},
			{
				Query: "create table t4 (i int, ts timestamp on update localtime())",
				Expected: []sql.Row{
					{types.NewOkResult(0)},
				},
			},
			{
				Query: "show create table t4;",
				Expected: []sql.Row{
					{"t4", "CREATE TABLE `t4` (\n" +
						"  `i` int,\n" +
						"  `ts` timestamp ON UPDATE CURRENT_TIMESTAMP\n" +
						") ENGINE=InnoDB DEFAULT CHARSET=utf8mb4 COLLATE=utf8mb4_0900_bin"},
				},
			},
			{
				Query: "create table t5 (i int, ts timestamp on update localtime(0))",
				Expected: []sql.Row{
					{types.NewOkResult(0)},
				},
			},
			{
				Query: "show create table t5;",
				Expected: []sql.Row{
					{"t5", "CREATE TABLE `t5` (\n" +
						"  `i` int,\n" +
						"  `ts` timestamp ON UPDATE CURRENT_TIMESTAMP\n" +
						") ENGINE=InnoDB DEFAULT CHARSET=utf8mb4 COLLATE=utf8mb4_0900_bin"},
				},
			},
			{
				Query: "create table t6 (i int, ts timestamp on update localtimestamp)",
				Expected: []sql.Row{
					{types.NewOkResult(0)},
				},
			},
			{
				Query: "show create table t6;",
				Expected: []sql.Row{
					{"t6", "CREATE TABLE `t6` (\n" +
						"  `i` int,\n" +
						"  `ts` timestamp ON UPDATE CURRENT_TIMESTAMP\n" +
						") ENGINE=InnoDB DEFAULT CHARSET=utf8mb4 COLLATE=utf8mb4_0900_bin"},
				},
			},
			{
				Query: "create table t7 (i int, ts timestamp on update localtimestamp())",
				Expected: []sql.Row{
					{types.NewOkResult(0)},
				},
			},
			{
				Query: "show create table t7;",
				Expected: []sql.Row{
					{"t7", "CREATE TABLE `t7` (\n" +
						"  `i` int,\n" +
						"  `ts` timestamp ON UPDATE CURRENT_TIMESTAMP\n" +
						") ENGINE=InnoDB DEFAULT CHARSET=utf8mb4 COLLATE=utf8mb4_0900_bin"},
				},
			},
			{
				Query: "create table t8 (i int, ts timestamp on update localtimestamp(0))",
				Expected: []sql.Row{
					{types.NewOkResult(0)},
				},
			},
			{
				Query: "show create table t8;",
				Expected: []sql.Row{
					{"t8", "CREATE TABLE `t8` (\n" +
						"  `i` int,\n" +
						"  `ts` timestamp ON UPDATE CURRENT_TIMESTAMP\n" +
						") ENGINE=InnoDB DEFAULT CHARSET=utf8mb4 COLLATE=utf8mb4_0900_bin"},
				},
			},
			{
				Query: "alter table t modify column ts timestamp on update now()",
				Expected: []sql.Row{
					{types.NewOkResult(0)},
				},
			},
			{
				Query: "show create table t;",
				Expected: []sql.Row{
					{"t", "CREATE TABLE `t` (\n" +
						"  `i` int,\n" +
						"  `ts` timestamp ON UPDATE CURRENT_TIMESTAMP\n" +
						") ENGINE=InnoDB DEFAULT CHARSET=utf8mb4 COLLATE=utf8mb4_0900_bin"},
				},
			},
			{
				Query: "alter table t modify column ts timestamp on update now(0)",
				Expected: []sql.Row{
					{types.NewOkResult(0)},
				},
			},
			{
				Query: "show create table t;",
				Expected: []sql.Row{
					{"t", "CREATE TABLE `t` (\n" +
						"  `i` int,\n" +
						"  `ts` timestamp ON UPDATE CURRENT_TIMESTAMP\n" +
						") ENGINE=InnoDB DEFAULT CHARSET=utf8mb4 COLLATE=utf8mb4_0900_bin"},
				},
			},
			{
				Query: "alter table t modify column ts timestamp on update localtime",
				Expected: []sql.Row{
					{types.NewOkResult(0)},
				},
			},
			{
				Query: "show create table t;",
				Expected: []sql.Row{
					{"t", "CREATE TABLE `t` (\n" +
						"  `i` int,\n" +
						"  `ts` timestamp ON UPDATE CURRENT_TIMESTAMP\n" +
						") ENGINE=InnoDB DEFAULT CHARSET=utf8mb4 COLLATE=utf8mb4_0900_bin"},
				},
			},
			{
				Query: "alter table t modify column ts timestamp on update localtime()",
				Expected: []sql.Row{
					{types.NewOkResult(0)},
				},
			},
			{
				Query: "show create table t;",
				Expected: []sql.Row{
					{"t", "CREATE TABLE `t` (\n" +
						"  `i` int,\n" +
						"  `ts` timestamp ON UPDATE CURRENT_TIMESTAMP\n" +
						") ENGINE=InnoDB DEFAULT CHARSET=utf8mb4 COLLATE=utf8mb4_0900_bin"},
				},
			},
			{
				Query: "alter table t modify column ts timestamp on update localtime(0)",
				Expected: []sql.Row{
					{types.NewOkResult(0)},
				},
			},
			{
				Query: "show create table t;",
				Expected: []sql.Row{
					{"t", "CREATE TABLE `t` (\n" +
						"  `i` int,\n" +
						"  `ts` timestamp ON UPDATE CURRENT_TIMESTAMP\n" +
						") ENGINE=InnoDB DEFAULT CHARSET=utf8mb4 COLLATE=utf8mb4_0900_bin"},
				},
			},
			{
				Query: "alter table t modify column ts timestamp on update localtimestamp",
				Expected: []sql.Row{
					{types.NewOkResult(0)},
				},
			},
			{
				Query: "show create table t;",
				Expected: []sql.Row{
					{"t", "CREATE TABLE `t` (\n" +
						"  `i` int,\n" +
						"  `ts` timestamp ON UPDATE CURRENT_TIMESTAMP\n" +
						") ENGINE=InnoDB DEFAULT CHARSET=utf8mb4 COLLATE=utf8mb4_0900_bin"},
				},
			},
			{
				Query: "alter table t modify column ts timestamp on update localtimestamp()",
				Expected: []sql.Row{
					{types.NewOkResult(0)},
				},
			},
			{
				Query: "show create table t;",
				Expected: []sql.Row{
					{"t", "CREATE TABLE `t` (\n" +
						"  `i` int,\n" +
						"  `ts` timestamp ON UPDATE CURRENT_TIMESTAMP\n" +
						") ENGINE=InnoDB DEFAULT CHARSET=utf8mb4 COLLATE=utf8mb4_0900_bin"},
				},
			},
			{
				Query: "alter table t modify column ts timestamp on update localtimestamp(0)",
				Expected: []sql.Row{
					{types.NewOkResult(0)},
				},
			},
			{
				Query: "show create table t;",
				Expected: []sql.Row{
					{"t", "CREATE TABLE `t` (\n" +
						"  `i` int,\n" +
						"  `ts` timestamp ON UPDATE CURRENT_TIMESTAMP\n" +
						") ENGINE=InnoDB DEFAULT CHARSET=utf8mb4 COLLATE=utf8mb4_0900_bin"},
				},
			},
		},
	},
	{
		// https://github.com/dolthub/dolt/issues/10627
		Name: "ON UPDATE works with INSERT...ON DUPLICATE KEY UPDATE",
		SetUpScript: []string{
			"CREATE TABLE test (pk INT PRIMARY KEY, v1 int, dt datetime default null on update current_timestamp);",
			"INSERT INTO test (pk, v1) VALUES (1, 1), (2, 2), (3, 3);",
		},
		Assertions: []ScriptTestAssertion{
			{
				Query:    "insert into test(pk, v1) values (1, 2) on duplicate key update v1 = values(v1);",
				Expected: []sql.Row{{types.OkResult{RowsAffected: 2}}},
			},
			{
				// Do not update ON UPDATE column when other values stay the same
				// https://github.com/dolthub/dolt/issues/10657
				Query:    "insert into test(pk, v1) values (3, 3) on duplicate key update v1 = values(v1);",
				Expected: []sql.Row{{types.OkResult{RowsAffected: 0}}},
			},
			{
				Query: "select * from test",
				Expected: []sql.Row{
					{1, 2, Dec15_1_30},
					{2, 2, nil},
					{3, 3, nil},
				},
			},
		},
	},
	{
		// https://github.com/dolthub/dolt/issues/11346
		Name: "ON UPDATE works with CTE",
		SetUpScript: []string{
			"CREATE TABLE t2 (id VARCHAR(64) PRIMARY KEY, val INT, updated_at DATETIME NOT NULL DEFAULT CURRENT_TIMESTAMP ON UPDATE CURRENT_TIMESTAMP);",
			"INSERT INTO t2 (id,val) VALUES ('a',1);",
		},
		Assertions: []ScriptTestAssertion{
			{
				Query:    "select * from t2",
				Expected: []sql.Row{{"a", 1, Jan1Noon}},
			},
			{
				Query: "WITH r(id) AS (SELECT 'a') UPDATE t2 SET val=2 WHERE id IN (SELECT id FROM r);",
				Expected: []sql.Row{
					{types.OkResult{RowsAffected: 1, Info: plan.UpdateInfo{Matched: 1, Updated: 1}}},
				},
			},
			{
				Query:    "select * from t2",
				Expected: []sql.Row{{"a", 2, Dec15_1_30}},
			},
		},
	},
}
