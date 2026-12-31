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
	"math"
	"time"

	"github.com/dolthub/vitess/go/mysql"

	"github.com/dolthub/go-mysql-server/sql"
	"github.com/dolthub/go-mysql-server/sql/types"
)

var sqlCtx = sql.NewEmptyContext()

var InsertQueries = []WriteQueryTest{
	{
		WriteQuery:          "INSERT INTO keyless VALUES ();",
		ExpectedWriteResult: []sql.Row{{types.NewOkResult(1)}},
		SelectQuery:         "SELECT * FROM keyless WHERE c0 IS NULL;",
		ExpectedSelect:      []sql.Row{{nil, nil}},
		Dialect:             "mysql",
	},
	{
		WriteQuery:          "INSERT INTO keyless () VALUES ();",
		ExpectedWriteResult: []sql.Row{{types.NewOkResult(1)}},
		SelectQuery:         "SELECT * FROM keyless WHERE c0 IS NULL;",
		ExpectedSelect:      []sql.Row{{nil, nil}},
		Dialect:             "mysql",
	},
	{
		WriteQuery:          "INSERT INTO mytable (s, i) VALUES ('x', '10.0');",
		ExpectedWriteResult: []sql.Row{{types.NewOkResult(1)}},
		SelectQuery:         "SELECT i FROM mytable WHERE s = 'x';",
		ExpectedSelect:      []sql.Row{{int64(10)}},
		Dialect:             "mysql",
	},
	{
		WriteQuery:          "INSERT INTO mytable (s, i) VALUES ('x', '64.6');",
		ExpectedWriteResult: []sql.Row{{types.NewOkResult(1)}},
		SelectQuery:         "SELECT i FROM mytable WHERE s = 'x';",
		ExpectedSelect:      []sql.Row{{int64(65)}},
		Dialect:             "mysql",
	},
	{
		WriteQuery:          "INSERT INTO mytable (s, i) VALUES ('x', 999);",
		ExpectedWriteResult: []sql.Row{{types.NewOkResult(1)}},
		SelectQuery:         "SELECT i FROM mytable WHERE s = 'x';",
		ExpectedSelect:      []sql.Row{{int64(999)}},
	},
	{
		WriteQuery:          "INSERT INTO niltable (i, f) VALUES (10, 10.0), (12, 12.0);",
		ExpectedWriteResult: []sql.Row{{types.NewOkResult(2)}},
		SelectQuery:         "SELECT i,f FROM niltable WHERE f IN (10.0, 12.0) ORDER BY f;",
		ExpectedSelect:      []sql.Row{{int64(10), 10.0}, {int64(12), 12.0}},
	},
	{
		WriteQuery:          "INSERT INTO mytable SET s = 'x', i = 999;",
		ExpectedWriteResult: []sql.Row{{types.NewOkResult(1)}},
		SelectQuery:         "SELECT i FROM mytable WHERE s = 'x';",
		ExpectedSelect:      []sql.Row{{int64(999)}},
		Dialect:             "mysql",
	},
	{
		WriteQuery:          "INSERT INTO mytable VALUES (999, 'x');",
		ExpectedWriteResult: []sql.Row{{types.NewOkResult(1)}},
		SelectQuery:         "SELECT i FROM mytable WHERE s = 'x';",
		ExpectedSelect:      []sql.Row{{int64(999)}},
	},
	{
		WriteQuery:          "INSERT INTO mytable SET i = 999, s = 'x';",
		ExpectedWriteResult: []sql.Row{{types.NewOkResult(1)}},
		SelectQuery:         "SELECT i FROM mytable WHERE s = 'x';",
		ExpectedSelect:      []sql.Row{{int64(999)}},
		Dialect:             "mysql",
	},
	{
		WriteQuery:          "INSERT INTO mytable VALUES (999, _binary 'x');",
		ExpectedWriteResult: []sql.Row{{types.NewOkResult(1)}},
		SelectQuery:         "SELECT s FROM mytable WHERE i = 999;",
		ExpectedSelect:      []sql.Row{{"x"}},
		Dialect:             "mysql",
	},
	{
		WriteQuery:          "INSERT INTO mytable SET i = 999, s = _binary 'x';",
		ExpectedWriteResult: []sql.Row{{types.NewOkResult(1)}},
		SelectQuery:         "SELECT s FROM mytable WHERE i = 999;",
		ExpectedSelect:      []sql.Row{{"x"}},
		Dialect:             "mysql",
	},
	{
		WriteQuery: `INSERT INTO typestable VALUES (
			999, 
			127, 
			32767, 
			2147483647, 
			9223372036854775807, 
			255, 
			65535, 
			4294967295, 
			18446744073709551615,
			3.40282346638528859811704183484516925440e+38, 
			1.797693134862315708145274237317043567981e+308,
			'2037-04-05 12:51:36', 
			'2231-11-07',
			'random text', 
			true, 
			'{"key":"value"}', 
			'blobdata', 
			'v1', 
			'v2'
		);`,
		ExpectedWriteResult: []sql.Row{{types.NewOkResult(1)}},
		SelectQuery:         "SELECT * FROM typestable WHERE id = 999;",
		ExpectedSelect: []sql.Row{
			{
				int64(999),
				int8(math.MaxInt8),
				int16(math.MaxInt16),
				int32(math.MaxInt32),
				int64(math.MaxInt64),
				uint8(math.MaxUint8),
				uint16(math.MaxUint16),
				uint32(math.MaxUint32),
				uint64(math.MaxUint64),
				float32(math.MaxFloat32),
				float64(math.MaxFloat64),
				sql.MustConvert(types.Timestamp.Convert(sqlCtx, "2037-04-05 12:51:36")),
				sql.MustConvert(types.Date.Convert(sqlCtx, "2231-11-07")),
				"random text",
				sql.True,
				types.MustJSON(`{"key":"value"}`),
				[]byte("blobdata"),
				"v1",
				"v2",
			}},
	},
	{
		WriteQuery: `INSERT INTO typestable SET
			id = 999, i8 = 127, i16 = 32767, i32 = 2147483647, i64 = 9223372036854775807,
			u8 = 255, u16 = 65535, u32 = 4294967295, u64 = 18446744073709551615,
			f32 = 3.40282346638528859811704183484516925440e+38, f64 = 1.797693134862315708145274237317043567981e+308,
			ti = '2037-04-05 12:51:36', da = '2231-11-07',
			te = 'random text', bo = true, js = '{"key":"value"}', bl = 'blobdata', e1 = 'v1', s1 = 'v2'
			;`,
		ExpectedWriteResult: []sql.Row{{types.NewOkResult(1)}},
		SelectQuery:         "SELECT * FROM typestable WHERE id = 999;",
		ExpectedSelect: []sql.Row{{
			int64(999), int8(math.MaxInt8), int16(math.MaxInt16), int32(math.MaxInt32), int64(math.MaxInt64),
			uint8(math.MaxUint8), uint16(math.MaxUint16), uint32(math.MaxUint32), uint64(math.MaxUint64),
			float32(math.MaxFloat32), float64(math.MaxFloat64),
			sql.MustConvert(types.Timestamp.Convert(sqlCtx, "2037-04-05 12:51:36")), sql.MustConvert(types.Date.Convert(sqlCtx, "2231-11-07")),
			"random text", sql.True, types.MustJSON(`{"key":"value"}`), []byte("blobdata"), "v1", "v2",
		}},
	},
	{
		SkipServerEngine: true, // the datetime returned is not non-zero
		WriteQuery: `INSERT INTO typestable VALUES (
			999, 
			-128, 
			-32768, 
			-2147483648, 
			-9223372036854775808,
			0, 
			0, 
			0, 
			0,
			1.401298464324817070923729583289916131280e-45, 
			4.940656458412465441765687928682213723651e-324,
			'1970-01-01 00:00:01', 
			'0000-01-01',
			'', 
			false, 
			'""', 
			'', 
			'', 
			''
			);`,
		ExpectedWriteResult: []sql.Row{{types.NewOkResult(1)}},
		SelectQuery:         "SELECT * FROM typestable WHERE id = 999;",
		ExpectedSelect: []sql.Row{{
			int64(999),
			int8(-math.MaxInt8 - 1),
			int16(-math.MaxInt16 - 1),
			int32(-math.MaxInt32 - 1),
			int64(-math.MaxInt64 - 1),
			uint8(0),
			uint16(0),
			uint32(0),
			uint64(0),
			float32(math.SmallestNonzeroFloat32),
			float64(math.SmallestNonzeroFloat64),
			time.Date(1970, 1, 1, 0, 0, 1, 0, time.UTC),
			time.Date(0, 1, 1, 0, 0, 0, 0, time.UTC),
			"",
			sql.False,
			types.MustJSON(`""`),
			[]byte(""),
			"",
			"",
		}},
	},
	{
		SkipServerEngine: true, // the datetime returned is not non-zero
		WriteQuery: `INSERT INTO typestable SET
			id = 999, i8 = -128, i16 = -32768, i32 = -2147483648, i64 = -9223372036854775808,
			u8 = 0, u16 = 0, u32 = 0, u64 = 0,
			f32 = 1.401298464324817070923729583289916131280e-45, f64 = 4.940656458412465441765687928682213723651e-324,
			ti = '1970-01-01 00:00:01', da = '0000-01-01',
			te = '', bo = false, js = '""', bl = '', e1 = 'v1', s1 = 'v2'
			;`,
		ExpectedWriteResult: []sql.Row{{types.NewOkResult(1)}},
		SelectQuery:         "SELECT * FROM typestable WHERE id = 999;",
		ExpectedSelect: []sql.Row{{
			int64(999),
			int8(-math.MaxInt8 - 1),
			int16(-math.MaxInt16 - 1),
			int32(-math.MaxInt32 - 1),
			int64(-math.MaxInt64 - 1),
			uint8(0),
			uint16(0),
			uint32(0),
			uint64(0),
			float32(math.SmallestNonzeroFloat32),
			float64(math.SmallestNonzeroFloat64),
			time.Date(1970, 1, 1, 0, 0, 1, 0, time.UTC),
			time.Date(0, 1, 1, 0, 0, 0, 0, time.UTC),
			"", sql.False, types.MustJSON(`""`), []byte(""), "v1", "v2",
		}},
	},
	{
		SkipServerEngine: true, // the datetime returned is not non-zero
		WriteQuery: `INSERT INTO typestable SET
			id = 999, i8 = -128, i16 = -32768, i32 = -2147483648, i64 = -9223372036854775808,
			u8 = 0, u16 = 0, u32 = 0, u64 = 0,
			f32 = 1.401298464324817070923729583289916131280e-45, f64 = 4.940656458412465441765687928682213723651e-324,
			ti = '2037-04-05 12:51:36 -0000 UTC', da = '0000-01-01',
			te = '', bo = false, js = '""', bl = '', e1 = 'v1', s1 = 'v2'
			;`,
		ExpectedWriteResult: []sql.Row{{types.NewOkResult(1)}},
		SelectQuery:         "SELECT * FROM typestable WHERE id = 999;",
		ExpectedSelect: []sql.Row{{
			int64(999), int8(-math.MaxInt8 - 1), int16(-math.MaxInt16 - 1), int32(-math.MaxInt32 - 1), int64(-math.MaxInt64 - 1),
			uint8(0), uint16(0), uint32(0), uint64(0),
			float32(math.SmallestNonzeroFloat32), float64(math.SmallestNonzeroFloat64),
			time.Date(2037, 4, 5, 12, 51, 36, 0, time.UTC),
			time.Date(0, 1, 1, 0, 0, 0, 0, time.UTC),
			"", sql.False, types.MustJSON(`""`), []byte(""), "v1", "v2",
		}},
	},

	{
		WriteQuery:          `INSERT INTO mytable (i,s) VALUES (10, 'NULL')`,
		ExpectedWriteResult: []sql.Row{{types.NewOkResult(1)}},
		SelectQuery:         "SELECT * FROM mytable WHERE i = 10;",
		ExpectedSelect:      []sql.Row{{int64(10), "NULL"}},
	},
	{
		WriteQuery: `INSERT INTO typestable VALUES (999, null, null, null, null, null, null, null, null,
			null, null, null, null, null, null, null, null, null, null);`,
		ExpectedWriteResult: []sql.Row{{types.NewOkResult(1)}},
		SelectQuery:         "SELECT * FROM typestable WHERE id = 999;",
		ExpectedSelect:      []sql.Row{{int64(999), nil, nil, nil, nil, nil, nil, nil, nil, nil, nil, nil, nil, nil, nil, nil, nil, nil, nil}},
	},
	{
		WriteQuery:          `INSERT INTO typestable (id, ti, da) VALUES (999, '2021-09-1', '2021-9-01');`,
		ExpectedWriteResult: []sql.Row{{types.NewOkResult(1)}},
		SelectQuery:         "SELECT id, ti, da FROM typestable WHERE id = 999;",
		ExpectedSelect:      []sql.Row{{int64(999), sql.MustConvert(types.Timestamp.Convert(sqlCtx, "2021-09-01")), sql.MustConvert(types.Date.Convert(sqlCtx, "2021-09-01"))}},
	},
	{
		WriteQuery: `INSERT INTO typestable SET id=999, i8=null, i16=null, i32=null, i64=null, u8=null, u16=null, u32=null, u64=null,
			f32=null, f64=null, ti=null, da=null, te=null, bo=null, js=null, bl=null, e1=null, s1=null;`,
		ExpectedWriteResult: []sql.Row{{types.NewOkResult(1)}},
		SelectQuery:         "SELECT * FROM typestable WHERE id = 999;",
		ExpectedSelect:      []sql.Row{{int64(999), nil, nil, nil, nil, nil, nil, nil, nil, nil, nil, nil, nil, nil, nil, nil, nil, nil, nil}},
	},
	{
		WriteQuery:          "INSERT INTO mytable SELECT i+100,s FROM mytable",
		ExpectedWriteResult: []sql.Row{{types.NewOkResult(3)}},
		SelectQuery:         "SELECT * FROM mytable ORDER BY i",
		ExpectedSelect: []sql.Row{
			{int64(1), "first row"},
			{int64(2), "second row"},
			{int64(3), "third row"},
			{int64(101), "first row"},
			{int64(102), "second row"},
			{int64(103), "third row"},
		},
	},
	{
		WriteQuery:          "INSERT INTO emptytable SELECT * FROM mytable",
		ExpectedWriteResult: []sql.Row{{types.NewOkResult(3)}},
		SelectQuery:         "SELECT * FROM emptytable ORDER BY i",
		ExpectedSelect: []sql.Row{
			{int64(1), "first row"},
			{int64(2), "second row"},
			{int64(3), "third row"},
		},
	},
	{
		WriteQuery:          "INSERT INTO emptytable SELECT * FROM mytable where mytable.i > 2",
		ExpectedWriteResult: []sql.Row{{types.NewOkResult(1)}},
		SelectQuery:         "SELECT * FROM emptytable ORDER BY i",
		ExpectedSelect: []sql.Row{
			{int64(3), "third row"},
		},
	},
	{
		WriteQuery:          "INSERT INTO niltable (i,f) SELECT i+10, NULL FROM mytable where mytable.i > 2",
		ExpectedWriteResult: []sql.Row{{types.NewOkResult(1)}},
		SelectQuery:         "SELECT * FROM niltable where i > 10 ORDER BY i",
		ExpectedSelect: []sql.Row{
			{13, nil, nil, nil},
		},
	},
	{
		WriteQuery:          "INSERT INTO mytable (i,s) SELECT i+10, 'new' FROM mytable",
		ExpectedWriteResult: []sql.Row{{types.NewOkResult(3)}},
		SelectQuery:         "SELECT * FROM mytable ORDER BY i",
		ExpectedSelect: []sql.Row{
			{int64(1), "first row"},
			{int64(2), "second row"},
			{int64(3), "third row"},
			{int64(11), "new"},
			{int64(12), "new"},
			{int64(13), "new"},
		},
	},
	{
		WriteQuery:          "INSERT INTO mytable SELECT i2+100, s2 FROM othertable",
		ExpectedWriteResult: []sql.Row{{types.NewOkResult(3)}},
		SelectQuery:         "SELECT * FROM mytable ORDER BY i,s",
		ExpectedSelect: []sql.Row{
			{int64(1), "first row"},
			{int64(2), "second row"},
			{int64(3), "third row"},
			{int64(101), "third"},
			{int64(102), "second"},
			{int64(103), "first"},
		},
	},
	{
		WriteQuery:          "INSERT INTO emptytable (s,i) SELECT * FROM othertable",
		ExpectedWriteResult: []sql.Row{{types.NewOkResult(3)}},
		SelectQuery:         "SELECT * FROM emptytable ORDER BY i,s",
		ExpectedSelect: []sql.Row{
			{int64(1), "third"},
			{int64(2), "second"},
			{int64(3), "first"},
		},
	},
	{
		WriteQuery:          "INSERT INTO emptytable (s,i) SELECT concat(m.s, o.s2), m.i FROM othertable o JOIN mytable m ON m.i=o.i2",
		ExpectedWriteResult: []sql.Row{{types.NewOkResult(3)}},
		SelectQuery:         "SELECT * FROM emptytable ORDER BY i,s",
		ExpectedSelect: []sql.Row{
			{int64(1), "first rowthird"},
			{int64(2), "second rowsecond"},
			{int64(3), "third rowfirst"},
		},
	},
	{
		WriteQuery: `INSERT INTO emptytable (s,i) SELECT s,i from mytable where i = 1
			union select s,i from mytable where i = 3`,
		ExpectedWriteResult: []sql.Row{{types.NewOkResult(2)}},
		SelectQuery:         "SELECT * FROM emptytable ORDER BY i,s",
		ExpectedSelect: []sql.Row{
			{int64(1), "first row"},
			{int64(3), "third row"},
		},
	},
	{
		WriteQuery: `INSERT INTO emptytable (s,i) SELECT s,i from mytable where i = 1
			union select s,i from mytable where i = 3
			union select s,i from mytable where i > 2`,
		ExpectedWriteResult: []sql.Row{{types.NewOkResult(2)}},
		SelectQuery:         "SELECT * FROM emptytable ORDER BY i,s",
		ExpectedSelect: []sql.Row{
			{int64(1), "first row"},
			{int64(3), "third row"},
		},
	},
	{
		WriteQuery: `INSERT INTO emptytable (s,i)
			SELECT s,i from mytable where i = 1
			union all select s,i+1 from mytable where i < 2
			union all select s,i+2 from mytable where i in (1)`,
		ExpectedWriteResult: []sql.Row{{types.NewOkResult(3)}},
		SelectQuery:         "SELECT * FROM emptytable ORDER BY i,s",
		ExpectedSelect: []sql.Row{
			{int64(1), "first row"},
			{int64(2), "first row"},
			{int64(3), "first row"},
		},
	},
	{
		WriteQuery:          "INSERT INTO emptytable (s,i) SELECT distinct s,i from mytable",
		ExpectedWriteResult: []sql.Row{{types.NewOkResult(3)}},
		SelectQuery:         "SELECT * FROM emptytable ORDER BY i,s",
		ExpectedSelect: []sql.Row{
			{int64(1), "first row"},
			{int64(2), "second row"},
			{int64(3), "third row"},
		},
	},
	{
		WriteQuery:          "INSERT INTO mytable (i,s) SELECT (i + 10.0) / 10.0 + 10 + i, concat(s, ' new') FROM mytable",
		ExpectedWriteResult: []sql.Row{{types.NewOkResult(3)}},
		SelectQuery:         "SELECT * FROM mytable ORDER BY i, s",
		ExpectedSelect: []sql.Row{
			{int64(1), "first row"},
			{int64(2), "second row"},
			{int64(3), "third row"},
			{int64(12), "first row new"},
			{int64(13), "second row new"},
			{int64(14), "third row new"},
		},
	},
	{
		WriteQuery:          "INSERT INTO mytable (i,s) SELECT CHAR_LENGTH(s), concat('numrows: ', count(*)) from mytable group by 1",
		ExpectedWriteResult: []sql.Row{{types.NewOkResult(2)}},
		SelectQuery:         "SELECT * FROM mytable ORDER BY i, s",
		ExpectedSelect: []sql.Row{
			{1, "first row"},
			{2, "second row"},
			{3, "third row"},
			{9, "numrows: 2"},
			{10, "numrows: 1"},
		},
	},
	{
		WriteQuery:          "INSERT INTO mytable (i,s) SELECT CHAR_LENGTH(s) as len, concat('numrows: ', count(*)) from mytable group by 1 HAVING len > 9",
		ExpectedWriteResult: []sql.Row{{types.NewOkResult(1)}},
		SelectQuery:         "SELECT * FROM mytable ORDER BY i, s",
		ExpectedSelect: []sql.Row{
			{1, "first row"},
			{2, "second row"},
			{3, "third row"},
			{10, "numrows: 1"},
		},
	},
	{
		WriteQuery:          "INSERT INTO mytable (i,s) SELECT i * 2, concat(s,s) from mytable order by 1 desc limit 1",
		ExpectedWriteResult: []sql.Row{{types.NewOkResult(1)}},
		SelectQuery:         "SELECT * FROM mytable ORDER BY i, s",
		ExpectedSelect: []sql.Row{
			{1, "first row"},
			{2, "second row"},
			{3, "third row"},
			{6, "third rowthird row"},
		},
	},
	{
		WriteQuery:          "INSERT INTO mytable (i,s) SELECT i + 3, concat(s,s) from mytable order by 1 desc",
		ExpectedWriteResult: []sql.Row{{types.NewOkResult(3)}},
		SelectQuery:         "SELECT * FROM mytable ORDER BY i, s",
		ExpectedSelect: []sql.Row{
			{1, "first row"},
			{2, "second row"},
			{3, "third row"},
			{4, "first rowfirst row"},
			{5, "second rowsecond row"},
			{6, "third rowthird row"},
		},
	},
	{
		WriteQuery: `INSERT INTO mytable (i,s) SELECT sub.i + 10, ot.s2
				FROM othertable ot INNER JOIN
					(SELECT i, i2, s2 FROM mytable INNER JOIN othertable ON i = i2) sub
				ON sub.i = ot.i2 order by 1`,
		ExpectedWriteResult: []sql.Row{{types.NewOkResult(3)}},
		SelectQuery:         "SELECT * FROM mytable where i > 10 ORDER BY i, s",
		ExpectedSelect: []sql.Row{
			{11, "third"},
			{12, "second"},
			{13, "first"},
		},
	},
	{
		WriteQuery: `INSERT INTO mytable (i,s) SELECT sub.i + 10, ot.s2
				FROM (SELECT i, i2, s2 FROM mytable INNER JOIN othertable ON i = i2) sub
				INNER JOIN othertable ot ON sub.i = ot.i2 order by 1`,
		ExpectedWriteResult: []sql.Row{{types.NewOkResult(3)}},
		SelectQuery:         "SELECT * FROM mytable where i > 10 ORDER BY i, s",
		ExpectedSelect: []sql.Row{
			{11, "third"},
			{12, "second"},
			{13, "first"},
		},
	},
	{
		WriteQuery:          "INSERT INTO mytable (i,s) values (1, 'hello') ON DUPLICATE KEY UPDATE s='hello'",
		ExpectedWriteResult: []sql.Row{{types.NewOkResult(2)}},
		SelectQuery:         "SELECT * FROM mytable WHERE i = 1",
		ExpectedSelect:      []sql.Row{{int64(1), "hello"}},
	},
	{
		WriteQuery:          "INSERT INTO mytable (i,s) values (1, 'hello2') ON DUPLICATE KEY UPDATE s='hello3'",
		ExpectedWriteResult: []sql.Row{{types.NewOkResult(2)}},
		SelectQuery:         "SELECT * FROM mytable WHERE i = 1",
		ExpectedSelect:      []sql.Row{{int64(1), "hello3"}},
	},
	{
		WriteQuery:          "INSERT INTO mytable (i,s) values (1, 'hello') ON DUPLICATE KEY UPDATE i=10",
		ExpectedWriteResult: []sql.Row{{types.NewOkResult(2)}},
		SelectQuery:         "SELECT * FROM mytable WHERE i = 10",
		ExpectedSelect:      []sql.Row{{int64(10), "first row"}},
	},
	{
		WriteQuery:          "INSERT INTO mytable (i,s) values (1, 'hello2') ON DUPLICATE KEY UPDATE s='hello3'",
		ExpectedWriteResult: []sql.Row{{types.NewOkResult(2)}},
		SelectQuery:         "SELECT * FROM mytable WHERE i = 1",
		ExpectedSelect:      []sql.Row{{int64(1), "hello3"}},
	},
	{
		WriteQuery:          "INSERT INTO mytable (i,s) values (1, 'hello2'), (2, 'hello3'), (4, 'no conflict') ON DUPLICATE KEY UPDATE s='hello4'",
		ExpectedWriteResult: []sql.Row{{types.NewOkResult(5)}},
		SelectQuery:         "SELECT * FROM mytable ORDER BY 1",
		ExpectedSelect: []sql.Row{
			{1, "hello4"},
			{2, "hello4"},
			{3, "third row"},
			{4, "no conflict"},
		},
	},
	{
		WriteQuery:          "INSERT INTO mytable (i,s) values (10, 'hello') ON DUPLICATE KEY UPDATE s='hello'",
		ExpectedWriteResult: []sql.Row{{types.NewOkResult(1)}},
		SelectQuery:         "SELECT * FROM mytable ORDER BY 1",
		ExpectedSelect: []sql.Row{
			{1, "first row"},
			{2, "second row"},
			{3, "third row"},
			{10, "hello"},
		},
	},
	{
		WriteQuery:          "INSERT INTO mytable (i,s) values (1,'hi') ON DUPLICATE KEY UPDATE s=VALUES(s)",
		ExpectedWriteResult: []sql.Row{{types.NewOkResult(2)}},
		SelectQuery:         "SELECT * FROM mytable WHERE i = 1",
		ExpectedSelect:      []sql.Row{{int64(1), "hi"}},
		Dialect:             "mysql",
	},
	{
		WriteQuery:          "INSERT INTO mytable (i,s) values (1, 'hi') AS dt(new_i,new_s) ON DUPLICATE KEY UPDATE s=new_s",
		ExpectedWriteResult: []sql.Row{{types.NewOkResult(2)}},
		SelectQuery:         "SELECT * FROM mytable WHERE i = 1",
		ExpectedSelect:      []sql.Row{{int64(1), "hi"}},
		Skip:                true, // https://github.com/dolthub/dolt/issues/7638
	},
	{
		WriteQuery:          "INSERT INTO mytable (i,s) values (1, 'hi') AS dt ON DUPLICATE KEY UPDATE mytable.s=dt.s",
		ExpectedWriteResult: []sql.Row{{types.NewOkResult(2)}},
		SelectQuery:         "SELECT * FROM mytable WHERE i = 1",
		ExpectedSelect:      []sql.Row{{int64(1), "hir"}},
		Skip:                true, // https://github.com/dolthub/dolt/issues/7638
	},
	{
		WriteQuery:          "INSERT INTO mytable (s,i) values ('dup',1) ON DUPLICATE KEY UPDATE s=CONCAT(VALUES(s), 'licate')",
		ExpectedWriteResult: []sql.Row{{types.NewOkResult(2)}},
		SelectQuery:         "SELECT * FROM mytable WHERE i = 1",
		ExpectedSelect:      []sql.Row{{int64(1), "duplicate"}},
		Dialect:             "mysql",
	},
	{
		WriteQuery:          "INSERT INTO mytable (i,s) values (1,'mar'), (2,'par') ON DUPLICATE KEY UPDATE s=CONCAT(VALUES(s), 'tial')",
		ExpectedWriteResult: []sql.Row{{types.NewOkResult(4)}},
		SelectQuery:         "SELECT * FROM mytable WHERE i IN (1,2) ORDER BY i",
		ExpectedSelect:      []sql.Row{{int64(1), "martial"}, {int64(2), "partial"}},
		Dialect:             "mysql",
	},
	{
		WriteQuery:          "INSERT INTO mytable (i,s) values (1,'maybe') ON DUPLICATE KEY UPDATE i=VALUES(i)+8000, s=VALUES(s)",
		ExpectedWriteResult: []sql.Row{{types.NewOkResult(2)}},
		SelectQuery:         "SELECT * FROM mytable WHERE i = 8001",
		ExpectedSelect:      []sql.Row{{int64(8001), "maybe"}},
		Dialect:             "mysql",
	},
	{
		WriteQuery:          "INSERT INTO auto_increment_tbl (c0) values (44)",
		ExpectedWriteResult: []sql.Row{{types.OkResult{RowsAffected: 1, InsertID: 4}}},
		SelectQuery:         "SELECT * FROM auto_increment_tbl ORDER BY pk",
		ExpectedSelect: []sql.Row{
			{1, 11},
			{2, 22},
			{3, 33},
			{4, 44},
		},
	},
	{
		WriteQuery:          "INSERT INTO auto_increment_tbl (c0) values (44),(55)",
		ExpectedWriteResult: []sql.Row{{types.OkResult{RowsAffected: 2, InsertID: 4}}},
		SelectQuery:         "SELECT * FROM auto_increment_tbl ORDER BY pk",
		ExpectedSelect: []sql.Row{
			{1, 11},
			{2, 22},
			{3, 33},
			{4, 44},
			{5, 55},
		},
	},
	{
		WriteQuery:          "INSERT INTO auto_increment_tbl values (NULL, 44)",
		ExpectedWriteResult: []sql.Row{{types.OkResult{RowsAffected: 1, InsertID: 4}}},
		SelectQuery:         "SELECT * FROM auto_increment_tbl ORDER BY pk",
		ExpectedSelect: []sql.Row{
			{1, 11},
			{2, 22},
			{3, 33},
			{4, 44},
		},
		Dialect: "mysql",
	},
	{
		// When 0 is specified for the auto_increment column (and SQL_MODE does not include
		// NO_AUTO_VALUE_ON_ZERO), then an auto_increment value will be filled in.
		WriteQuery:          "INSERT INTO auto_increment_tbl values (0, 44)",
		ExpectedWriteResult: []sql.Row{{types.OkResult{RowsAffected: 1, InsertID: 4}}},
		SelectQuery:         "SELECT * FROM auto_increment_tbl ORDER BY pk",
		ExpectedSelect: []sql.Row{
			{1, 11},
			{2, 22},
			{3, 33},
			{4, 44},
		},
		Dialect: "mysql",
	},
	{
		WriteQuery:          "INSERT INTO auto_increment_tbl values (5, 44)",
		ExpectedWriteResult: []sql.Row{{types.OkResult{RowsAffected: 1, InsertID: 5}}},
		SelectQuery:         "SELECT * FROM auto_increment_tbl ORDER BY pk",
		ExpectedSelect: []sql.Row{
			{1, 11},
			{2, 22},
			{3, 33},
			{5, 44},
		},
	},
	{
		WriteQuery: "INSERT INTO auto_increment_tbl values " +
			"(NULL, 44), (NULL, 55), (9, 99), (NULL, 110), (NULL, 121)",
		ExpectedWriteResult: []sql.Row{{types.OkResult{RowsAffected: 5, InsertID: 4}}},
		SelectQuery:         "SELECT * FROM auto_increment_tbl ORDER BY pk",
		ExpectedSelect: []sql.Row{
			{1, 11},
			{2, 22},
			{3, 33},
			{4, 44},
			{5, 55},
			{9, 99},
			{10, 110},
			{11, 121},
		},
		Dialect: "mysql",
	},
	{
		WriteQuery:          `INSERT INTO auto_increment_tbl (c0) SELECT 44 FROM dual`,
		ExpectedWriteResult: []sql.Row{{types.OkResult{RowsAffected: 1, InsertID: 4}}},
		SelectQuery:         "SELECT * FROM auto_increment_tbl",
		ExpectedSelect: []sql.Row{
			{1, 11},
			{2, 22},
			{3, 33},
			{4, 44},
		},
		Dialect: "mysql",
	},
	{
		WriteQuery:          `INSERT INTO othertable VALUES ("fourth", 1) ON DUPLICATE KEY UPDATE s2="fourth"`,
		ExpectedWriteResult: []sql.Row{{types.NewOkResult(2)}},
		SelectQuery:         "SELECT * FROM othertable",
		ExpectedSelect: []sql.Row{
			sql.NewRow("first", int64(3)),
			sql.NewRow("second", int64(2)),
			sql.NewRow("fourth", int64(1)),
		},
	},
	{
		WriteQuery:          `INSERT INTO othertable(S2,I2) values ('fourth',0)`,
		ExpectedWriteResult: []sql.Row{{types.NewOkResult(1)}},
		SelectQuery:         `SELECT * FROM othertable where s2='fourth'`,
		ExpectedSelect: []sql.Row{
			{"fourth", 0},
		},
	},
	{
		WriteQuery:          `INSERT INTO auto_increment_tbl VALUES ('4', 44)`,
		ExpectedWriteResult: []sql.Row{{types.OkResult{RowsAffected: 1, InsertID: 4}}},
		SelectQuery:         `SELECT * from auto_increment_tbl where pk=4`,
		ExpectedSelect: []sql.Row{
			{4, 44},
		},
	},
	{
		WriteQuery:          `INSERT INTO keyless (c0, c1) SELECT * from keyless where c0=0 and c1=0`,
		ExpectedWriteResult: []sql.Row{{types.NewOkResult(1)}},
		SelectQuery:         `SELECT * from keyless where c0=0`,
		ExpectedSelect: []sql.Row{
			{0, 0},
			{0, 0},
		},
	},
	{
		WriteQuery:          `insert into keyless (c0, c1) select a.c0, a.c1 from (select 1, 1) as a(c0, c1) join keyless on a.c0 = keyless.c0`,
		ExpectedWriteResult: []sql.Row{{types.NewOkResult(2)}},
		SelectQuery:         `SELECT * from keyless where c0=1`,
		ExpectedSelect: []sql.Row{
			{1, 1},
			{1, 1},
			{1, 1},
			{1, 1},
		},
	},
	{
		WriteQuery:          "with t (i,f) as (select 4,'fourth row' from dual) insert into mytable select i,f from t",
		ExpectedWriteResult: []sql.Row{{types.OkResult{RowsAffected: 1}}},
		SelectQuery:         "select * from mytable order by i",
		ExpectedSelect: []sql.Row{
			sql.NewRow(1, "first row"),
			sql.NewRow(2, "second row"),
			sql.NewRow(3, "third row"),
			sql.NewRow(4, "fourth row"),
		},
	},
	{
		WriteQuery:          "with recursive t (i,f) as (select 4,4 from dual union all select i + 1, i + 1 from t where i < 5) insert into mytable select i,f from t",
		ExpectedWriteResult: []sql.Row{{types.OkResult{RowsAffected: 2}}},
		SelectQuery:         "select * from mytable order by i",
		ExpectedSelect: []sql.Row{
			sql.NewRow(1, "first row"),
			sql.NewRow(2, "second row"),
			sql.NewRow(3, "third row"),
			sql.NewRow(4, "4"),
			sql.NewRow(5, "5"),
		},
	},
}

var SpatialInsertQueries = []WriteQueryTest{
	{
		WriteQuery:          "INSERT INTO point_table VALUES (1, POINT(1,1));",
		ExpectedWriteResult: []sql.Row{{types.NewOkResult(1)}},
		SelectQuery:         "SELECT * FROM point_table;",
		ExpectedSelect:      []sql.Row{{5, types.Point{X: 1, Y: 2}}, {1, types.Point{X: 1, Y: 1}}},
	},
	{
		WriteQuery:          "INSERT INTO point_table VALUES (1, 0x000000000101000000000000000000F03F0000000000000040);",
		ExpectedWriteResult: []sql.Row{{types.NewOkResult(1)}},
		SelectQuery:         "SELECT * FROM point_table;",
		ExpectedSelect:      []sql.Row{{5, types.Point{X: 1, Y: 2}}, {1, types.Point{X: 1, Y: 2}}},
	},
	{
		WriteQuery:          "INSERT INTO line_table VALUES (2, LINESTRING(POINT(1,2),POINT(3,4)));",
		ExpectedWriteResult: []sql.Row{{types.NewOkResult(1)}},
		SelectQuery:         "SELECT * FROM line_table;",
		ExpectedSelect:      []sql.Row{{0, types.LineString{Points: []types.Point{{X: 1, Y: 2}, {X: 3, Y: 4}}}}, {1, types.LineString{Points: []types.Point{{X: 1, Y: 2}, {X: 3, Y: 4}, {X: 5, Y: 6}}}}, {2, types.LineString{Points: []types.Point{{X: 1, Y: 2}, {X: 3, Y: 4}}}}},
	},
	{
		WriteQuery:          "INSERT INTO line_table VALUES (2, 0x00000000010200000002000000000000000000F03F000000000000004000000000000008400000000000001040);",
		ExpectedWriteResult: []sql.Row{{types.NewOkResult(1)}},
		SelectQuery:         "SELECT * FROM line_table;",
		ExpectedSelect:      []sql.Row{{0, types.LineString{Points: []types.Point{{X: 1, Y: 2}, {X: 3, Y: 4}}}}, {1, types.LineString{Points: []types.Point{{X: 1, Y: 2}, {X: 3, Y: 4}, {X: 5, Y: 6}}}}, {2, types.LineString{Points: []types.Point{{X: 1, Y: 2}, {X: 3, Y: 4}}}}},
	},
	{
		WriteQuery:          "INSERT INTO polygon_table VALUES (2, POLYGON(LINESTRING(POINT(1,1),POINT(1,-1),POINT(-1,-1),POINT(-1,1),POINT(1,1))));",
		ExpectedWriteResult: []sql.Row{{types.NewOkResult(1)}},
		SelectQuery:         "SELECT * FROM polygon_table;",
		ExpectedSelect: []sql.Row{
			{0, types.Polygon{Lines: []types.LineString{{Points: []types.Point{{X: 0, Y: 0}, {X: 0, Y: 1}, {X: 1, Y: 1}, {X: 0, Y: 0}}}}}},
			{1, types.Polygon{Lines: []types.LineString{{Points: []types.Point{{X: 0, Y: 0}, {X: 0, Y: 1}, {X: 1, Y: 1}, {X: 0, Y: 0}}}, {Points: []types.Point{{X: 0, Y: 0}, {X: 0, Y: 1}, {X: 1, Y: 1}, {X: 0, Y: 0}}}}}},
			{2, types.Polygon{Lines: []types.LineString{{Points: []types.Point{{X: 1, Y: 1}, {X: 1, Y: -1}, {X: -1, Y: -1}, {X: -1, Y: 1}, {X: 1, Y: 1}}}}}},
		},
	},
	{
		WriteQuery:          "INSERT INTO polygon_table VALUES (2, 0x0000000001030000000100000005000000000000000000F03F000000000000F03F000000000000F03F000000000000F0BF000000000000F0BF000000000000F0BF000000000000F0BF000000000000F03F000000000000F03F000000000000F03F);",
		ExpectedWriteResult: []sql.Row{{types.NewOkResult(1)}},
		SelectQuery:         "SELECT * FROM polygon_table;",
		ExpectedSelect: []sql.Row{
			{0, types.Polygon{Lines: []types.LineString{{Points: []types.Point{{X: 0, Y: 0}, {X: 0, Y: 1}, {X: 1, Y: 1}, {X: 0, Y: 0}}}}}},
			{1, types.Polygon{Lines: []types.LineString{{Points: []types.Point{{X: 0, Y: 0}, {X: 0, Y: 1}, {X: 1, Y: 1}, {X: 0, Y: 0}}}, {Points: []types.Point{{X: 0, Y: 0}, {X: 0, Y: 1}, {X: 1, Y: 1}, {X: 0, Y: 0}}}}}},
			{2, types.Polygon{Lines: []types.LineString{{Points: []types.Point{{X: 1, Y: 1}, {X: 1, Y: -1}, {X: -1, Y: -1}, {X: -1, Y: 1}, {X: 1, Y: 1}}}}}}},
	},
	{
		WriteQuery:          "INSERT INTO geometry_table VALUES (100, POINT(123.456,7.89));",
		ExpectedWriteResult: []sql.Row{{types.NewOkResult(1)}},
		SelectQuery:         "SELECT * FROM geometry_table;",
		ExpectedSelect: []sql.Row{
			{1, types.Point{X: 1, Y: 2}},
			{2, types.Point{SRID: 4326, X: 1, Y: 2}},
			{3, types.LineString{Points: []types.Point{{X: 1, Y: 2}, {X: 3, Y: 4}}}},
			{4, types.LineString{SRID: 4326, Points: []types.Point{{SRID: 4326, X: 1, Y: 2}, {SRID: 4326, X: 3, Y: 4}}}},
			{5, types.Polygon{Lines: []types.LineString{{Points: []types.Point{{X: 0, Y: 0}, {X: 0, Y: 1}, {X: 1, Y: 1}, {X: 0, Y: 0}}}}}},
			{6, types.Polygon{SRID: 4326, Lines: []types.LineString{{SRID: 4326, Points: []types.Point{{SRID: 4326, X: 0, Y: 0}, {SRID: 4326, X: 0, Y: 1}, {SRID: 4326, X: 1, Y: 1}, {SRID: 4326, X: 0, Y: 0}}}}}},
			{7, types.MultiPoint{Points: []types.Point{{X: 1, Y: 2}, {X: 3, Y: 4}}}},
			{8, types.MultiPoint{SRID: 4326, Points: []types.Point{{SRID: 4326, X: 1, Y: 2}, {SRID: 4326, X: 3, Y: 4}}}},
			{9, types.MultiLineString{Lines: []types.LineString{{Points: []types.Point{{X: 1, Y: 2}, {X: 3, Y: 4}}}}}},
			{10, types.MultiLineString{SRID: 4326, Lines: []types.LineString{{SRID: 4326, Points: []types.Point{{SRID: 4326, X: 1, Y: 2}, {SRID: 4326, X: 3, Y: 4}}}}}},
			{11, types.MultiPolygon{Polygons: []types.Polygon{{Lines: []types.LineString{{Points: []types.Point{{X: 0, Y: 0}, {X: 1, Y: 2}, {X: 3, Y: 4}, {X: 0, Y: 0}}}}}}}},
			{12, types.MultiPolygon{SRID: 4326, Polygons: []types.Polygon{{SRID: 4326, Lines: []types.LineString{{SRID: 4326, Points: []types.Point{{SRID: 4326, X: 0, Y: 0}, {SRID: 4326, X: 1, Y: 2}, {SRID: 4326, X: 3, Y: 4}, {SRID: 4326, X: 0, Y: 0}}}}}}}},
			{13, types.GeomColl{Geoms: []types.GeometryValue{types.GeomColl{Geoms: []types.GeometryValue{}}}}},
			{14, types.GeomColl{SRID: 4326, Geoms: []types.GeometryValue{types.GeomColl{SRID: 4326, Geoms: []types.GeometryValue{}}}}},
			{100, types.Point{X: 123.456, Y: 7.89}},
		},
	},
	{
		WriteQuery:          "INSERT INTO geometry_table VALUES (100, 0x00000000010100000077BE9F1A2FDD5E408FC2F5285C8F1F40);",
		ExpectedWriteResult: []sql.Row{{types.NewOkResult(1)}},
		SelectQuery:         "SELECT * FROM geometry_table;",
		ExpectedSelect: []sql.Row{
			{1, types.Point{X: 1, Y: 2}},
			{2, types.Point{SRID: 4326, X: 1, Y: 2}},
			{3, types.LineString{Points: []types.Point{{X: 1, Y: 2}, {X: 3, Y: 4}}}},
			{4, types.LineString{SRID: 4326, Points: []types.Point{{SRID: 4326, X: 1, Y: 2}, {SRID: 4326, X: 3, Y: 4}}}},
			{5, types.Polygon{Lines: []types.LineString{{Points: []types.Point{{X: 0, Y: 0}, {X: 0, Y: 1}, {X: 1, Y: 1}, {X: 0, Y: 0}}}}}},
			{6, types.Polygon{SRID: 4326, Lines: []types.LineString{{SRID: 4326, Points: []types.Point{{SRID: 4326, X: 0, Y: 0}, {SRID: 4326, X: 0, Y: 1}, {SRID: 4326, X: 1, Y: 1}, {SRID: 4326, X: 0, Y: 0}}}}}},
			{7, types.MultiPoint{Points: []types.Point{{X: 1, Y: 2}, {X: 3, Y: 4}}}},
			{8, types.MultiPoint{SRID: 4326, Points: []types.Point{{SRID: 4326, X: 1, Y: 2}, {SRID: 4326, X: 3, Y: 4}}}},
			{9, types.MultiLineString{Lines: []types.LineString{{Points: []types.Point{{X: 1, Y: 2}, {X: 3, Y: 4}}}}}},
			{10, types.MultiLineString{SRID: 4326, Lines: []types.LineString{{SRID: 4326, Points: []types.Point{{SRID: 4326, X: 1, Y: 2}, {SRID: 4326, X: 3, Y: 4}}}}}},
			{11, types.MultiPolygon{Polygons: []types.Polygon{{Lines: []types.LineString{{Points: []types.Point{{X: 0, Y: 0}, {X: 1, Y: 2}, {X: 3, Y: 4}, {X: 0, Y: 0}}}}}}}},
			{12, types.MultiPolygon{SRID: 4326, Polygons: []types.Polygon{{SRID: 4326, Lines: []types.LineString{{SRID: 4326, Points: []types.Point{{SRID: 4326, X: 0, Y: 0}, {SRID: 4326, X: 1, Y: 2}, {SRID: 4326, X: 3, Y: 4}, {SRID: 4326, X: 0, Y: 0}}}}}}}},
			{13, types.GeomColl{Geoms: []types.GeometryValue{types.GeomColl{Geoms: []types.GeometryValue{}}}}},
			{14, types.GeomColl{SRID: 4326, Geoms: []types.GeometryValue{types.GeomColl{SRID: 4326, Geoms: []types.GeometryValue{}}}}},
			{100, types.Point{X: 123.456, Y: 7.89}},
		},
	},
	{
		WriteQuery:          "INSERT INTO geometry_table VALUES (100, LINESTRING(POINT(1,2),POINT(3,4)));",
		ExpectedWriteResult: []sql.Row{{types.NewOkResult(1)}},
		SelectQuery:         "SELECT * FROM geometry_table;",
		ExpectedSelect: []sql.Row{
			{1, types.Point{X: 1, Y: 2}},
			{2, types.Point{SRID: 4326, X: 1, Y: 2}},
			{3, types.LineString{Points: []types.Point{{X: 1, Y: 2}, {X: 3, Y: 4}}}},
			{4, types.LineString{SRID: 4326, Points: []types.Point{{SRID: 4326, X: 1, Y: 2}, {SRID: 4326, X: 3, Y: 4}}}},
			{5, types.Polygon{Lines: []types.LineString{{Points: []types.Point{{X: 0, Y: 0}, {X: 0, Y: 1}, {X: 1, Y: 1}, {X: 0, Y: 0}}}}}},
			{6, types.Polygon{SRID: 4326, Lines: []types.LineString{{SRID: 4326, Points: []types.Point{{SRID: 4326, X: 0, Y: 0}, {SRID: 4326, X: 0, Y: 1}, {SRID: 4326, X: 1, Y: 1}, {SRID: 4326, X: 0, Y: 0}}}}}},
			{7, types.MultiPoint{Points: []types.Point{{X: 1, Y: 2}, {X: 3, Y: 4}}}},
			{8, types.MultiPoint{SRID: 4326, Points: []types.Point{{SRID: 4326, X: 1, Y: 2}, {SRID: 4326, X: 3, Y: 4}}}},
			{9, types.MultiLineString{Lines: []types.LineString{{Points: []types.Point{{X: 1, Y: 2}, {X: 3, Y: 4}}}}}},
			{10, types.MultiLineString{SRID: 4326, Lines: []types.LineString{{SRID: 4326, Points: []types.Point{{SRID: 4326, X: 1, Y: 2}, {SRID: 4326, X: 3, Y: 4}}}}}},
			{11, types.MultiPolygon{Polygons: []types.Polygon{{Lines: []types.LineString{{Points: []types.Point{{X: 0, Y: 0}, {X: 1, Y: 2}, {X: 3, Y: 4}, {X: 0, Y: 0}}}}}}}},
			{12, types.MultiPolygon{SRID: 4326, Polygons: []types.Polygon{{SRID: 4326, Lines: []types.LineString{{SRID: 4326, Points: []types.Point{{SRID: 4326, X: 0, Y: 0}, {SRID: 4326, X: 1, Y: 2}, {SRID: 4326, X: 3, Y: 4}, {SRID: 4326, X: 0, Y: 0}}}}}}}},
			{13, types.GeomColl{Geoms: []types.GeometryValue{types.GeomColl{Geoms: []types.GeometryValue{}}}}},
			{14, types.GeomColl{SRID: 4326, Geoms: []types.GeometryValue{types.GeomColl{SRID: 4326, Geoms: []types.GeometryValue{}}}}},
			{100, types.LineString{Points: []types.Point{{X: 1, Y: 2}, {X: 3, Y: 4}}}},
		},
	},
	{
		WriteQuery:          "INSERT INTO geometry_table VALUES (100, 0x00000000010200000002000000000000000000F03F000000000000004000000000000008400000000000001040);",
		ExpectedWriteResult: []sql.Row{{types.NewOkResult(1)}},
		SelectQuery:         "SELECT * FROM geometry_table;",
		ExpectedSelect: []sql.Row{
			{1, types.Point{X: 1, Y: 2}},
			{2, types.Point{SRID: 4326, X: 1, Y: 2}},
			{3, types.LineString{Points: []types.Point{{X: 1, Y: 2}, {X: 3, Y: 4}}}},
			{4, types.LineString{SRID: 4326, Points: []types.Point{{SRID: 4326, X: 1, Y: 2}, {SRID: 4326, X: 3, Y: 4}}}},
			{5, types.Polygon{Lines: []types.LineString{{Points: []types.Point{{X: 0, Y: 0}, {X: 0, Y: 1}, {X: 1, Y: 1}, {X: 0, Y: 0}}}}}},
			{6, types.Polygon{SRID: 4326, Lines: []types.LineString{{SRID: 4326, Points: []types.Point{{SRID: 4326, X: 0, Y: 0}, {SRID: 4326, X: 0, Y: 1}, {SRID: 4326, X: 1, Y: 1}, {SRID: 4326, X: 0, Y: 0}}}}}},
			{7, types.MultiPoint{Points: []types.Point{{X: 1, Y: 2}, {X: 3, Y: 4}}}},
			{8, types.MultiPoint{SRID: 4326, Points: []types.Point{{SRID: 4326, X: 1, Y: 2}, {SRID: 4326, X: 3, Y: 4}}}},
			{9, types.MultiLineString{Lines: []types.LineString{{Points: []types.Point{{X: 1, Y: 2}, {X: 3, Y: 4}}}}}},
			{10, types.MultiLineString{SRID: 4326, Lines: []types.LineString{{SRID: 4326, Points: []types.Point{{SRID: 4326, X: 1, Y: 2}, {SRID: 4326, X: 3, Y: 4}}}}}},
			{11, types.MultiPolygon{Polygons: []types.Polygon{{Lines: []types.LineString{{Points: []types.Point{{X: 0, Y: 0}, {X: 1, Y: 2}, {X: 3, Y: 4}, {X: 0, Y: 0}}}}}}}},
			{12, types.MultiPolygon{SRID: 4326, Polygons: []types.Polygon{{SRID: 4326, Lines: []types.LineString{{SRID: 4326, Points: []types.Point{{SRID: 4326, X: 0, Y: 0}, {SRID: 4326, X: 1, Y: 2}, {SRID: 4326, X: 3, Y: 4}, {SRID: 4326, X: 0, Y: 0}}}}}}}},
			{13, types.GeomColl{Geoms: []types.GeometryValue{types.GeomColl{Geoms: []types.GeometryValue{}}}}},
			{14, types.GeomColl{SRID: 4326, Geoms: []types.GeometryValue{types.GeomColl{SRID: 4326, Geoms: []types.GeometryValue{}}}}},
			{100, types.LineString{Points: []types.Point{{X: 1, Y: 2}, {X: 3, Y: 4}}}},
		},
	},
	{
		WriteQuery:          "INSERT INTO geometry_table VALUES (100, POLYGON(LINESTRING(POINT(1,1),POINT(1,-1),POINT(-1,-1),POINT(-1,1),POINT(1,1))));",
		ExpectedWriteResult: []sql.Row{{types.NewOkResult(1)}},
		SelectQuery:         "SELECT * FROM geometry_table;",
		ExpectedSelect: []sql.Row{
			{1, types.Point{X: 1, Y: 2}},
			{2, types.Point{SRID: 4326, X: 1, Y: 2}},
			{3, types.LineString{Points: []types.Point{{X: 1, Y: 2}, {X: 3, Y: 4}}}},
			{4, types.LineString{SRID: 4326, Points: []types.Point{{SRID: 4326, X: 1, Y: 2}, {SRID: 4326, X: 3, Y: 4}}}},
			{5, types.Polygon{Lines: []types.LineString{{Points: []types.Point{{X: 0, Y: 0}, {X: 0, Y: 1}, {X: 1, Y: 1}, {X: 0, Y: 0}}}}}},
			{6, types.Polygon{SRID: 4326, Lines: []types.LineString{{SRID: 4326, Points: []types.Point{{SRID: 4326, X: 0, Y: 0}, {SRID: 4326, X: 0, Y: 1}, {SRID: 4326, X: 1, Y: 1}, {SRID: 4326, X: 0, Y: 0}}}}}},
			{7, types.MultiPoint{Points: []types.Point{{X: 1, Y: 2}, {X: 3, Y: 4}}}},
			{8, types.MultiPoint{SRID: 4326, Points: []types.Point{{SRID: 4326, X: 1, Y: 2}, {SRID: 4326, X: 3, Y: 4}}}},
			{9, types.MultiLineString{Lines: []types.LineString{{Points: []types.Point{{X: 1, Y: 2}, {X: 3, Y: 4}}}}}},
			{10, types.MultiLineString{SRID: 4326, Lines: []types.LineString{{SRID: 4326, Points: []types.Point{{SRID: 4326, X: 1, Y: 2}, {SRID: 4326, X: 3, Y: 4}}}}}},
			{11, types.MultiPolygon{Polygons: []types.Polygon{{Lines: []types.LineString{{Points: []types.Point{{X: 0, Y: 0}, {X: 1, Y: 2}, {X: 3, Y: 4}, {X: 0, Y: 0}}}}}}}},
			{12, types.MultiPolygon{SRID: 4326, Polygons: []types.Polygon{{SRID: 4326, Lines: []types.LineString{{SRID: 4326, Points: []types.Point{{SRID: 4326, X: 0, Y: 0}, {SRID: 4326, X: 1, Y: 2}, {SRID: 4326, X: 3, Y: 4}, {SRID: 4326, X: 0, Y: 0}}}}}}}},
			{13, types.GeomColl{Geoms: []types.GeometryValue{types.GeomColl{Geoms: []types.GeometryValue{}}}}},
			{14, types.GeomColl{SRID: 4326, Geoms: []types.GeometryValue{types.GeomColl{SRID: 4326, Geoms: []types.GeometryValue{}}}}},
			{100, types.Polygon{Lines: []types.LineString{{Points: []types.Point{{X: 1, Y: 1}, {X: 1, Y: -1}, {X: -1, Y: -1}, {X: -1, Y: 1}, {X: 1, Y: 1}}}}}},
		},
	},
	{
		WriteQuery:          "INSERT INTO geometry_table VALUES (100, 0x0000000001030000000100000005000000000000000000F03F000000000000F03F000000000000F03F000000000000F0BF000000000000F0BF000000000000F0BF000000000000F0BF000000000000F03F000000000000F03F000000000000F03F);",
		ExpectedWriteResult: []sql.Row{{types.NewOkResult(1)}},
		SelectQuery:         "SELECT * FROM geometry_table;",
		ExpectedSelect: []sql.Row{
			{1, types.Point{X: 1, Y: 2}},
			{2, types.Point{SRID: 4326, X: 1, Y: 2}},
			{3, types.LineString{Points: []types.Point{{X: 1, Y: 2}, {X: 3, Y: 4}}}},
			{4, types.LineString{SRID: 4326, Points: []types.Point{{SRID: 4326, X: 1, Y: 2}, {SRID: 4326, X: 3, Y: 4}}}},
			{5, types.Polygon{Lines: []types.LineString{{Points: []types.Point{{X: 0, Y: 0}, {X: 0, Y: 1}, {X: 1, Y: 1}, {X: 0, Y: 0}}}}}},
			{6, types.Polygon{SRID: 4326, Lines: []types.LineString{{SRID: 4326, Points: []types.Point{{SRID: 4326, X: 0, Y: 0}, {SRID: 4326, X: 0, Y: 1}, {SRID: 4326, X: 1, Y: 1}, {SRID: 4326, X: 0, Y: 0}}}}}},
			{7, types.MultiPoint{Points: []types.Point{{X: 1, Y: 2}, {X: 3, Y: 4}}}},
			{8, types.MultiPoint{SRID: 4326, Points: []types.Point{{SRID: 4326, X: 1, Y: 2}, {SRID: 4326, X: 3, Y: 4}}}},
			{9, types.MultiLineString{Lines: []types.LineString{{Points: []types.Point{{X: 1, Y: 2}, {X: 3, Y: 4}}}}}},
			{10, types.MultiLineString{SRID: 4326, Lines: []types.LineString{{SRID: 4326, Points: []types.Point{{SRID: 4326, X: 1, Y: 2}, {SRID: 4326, X: 3, Y: 4}}}}}},
			{11, types.MultiPolygon{Polygons: []types.Polygon{{Lines: []types.LineString{{Points: []types.Point{{X: 0, Y: 0}, {X: 1, Y: 2}, {X: 3, Y: 4}, {X: 0, Y: 0}}}}}}}},
			{12, types.MultiPolygon{SRID: 4326, Polygons: []types.Polygon{{SRID: 4326, Lines: []types.LineString{{SRID: 4326, Points: []types.Point{{SRID: 4326, X: 0, Y: 0}, {SRID: 4326, X: 1, Y: 2}, {SRID: 4326, X: 3, Y: 4}, {SRID: 4326, X: 0, Y: 0}}}}}}}},
			{13, types.GeomColl{Geoms: []types.GeometryValue{types.GeomColl{Geoms: []types.GeometryValue{}}}}},
			{14, types.GeomColl{SRID: 4326, Geoms: []types.GeometryValue{types.GeomColl{SRID: 4326, Geoms: []types.GeometryValue{}}}}},
			{100, types.Polygon{Lines: []types.LineString{{Points: []types.Point{{X: 1, Y: 1}, {X: 1, Y: -1}, {X: -1, Y: -1}, {X: -1, Y: 1}, {X: 1, Y: 1}}}}}},
		},
	},
}

var InsertScripts = []ScriptTest{
	{
		// https://github.com/dolthub/dolt/issues/2172
		Name:    "non-strict sql_mode truncates strings that are too long",
		Dialect: "mysql",
		SetUpScript: []string{
			"CREATE TABLE s (id INT PRIMARY KEY, v VARCHAR(5), c CHAR(3), b VARBINARY(4));",
		},
		Assertions: []ScriptTestAssertion{
			{
				Query:       "INSERT INTO s VALUES (1, 'abcdefgh', 'xyz', 'ab');",
				ExpectedErr: sql.ErrDataTooLongForColumn,
			},
			{
				// WordPress removes the strict modes from the default sql_mode for its sessions.
				Query:    "SET @@session.sql_mode = 'NO_ZERO_IN_DATE,ERROR_FOR_DIVISION_BY_ZERO,NO_ENGINE_SUBSTITUTION';",
				Expected: []sql.Row{{types.NewOkResult(0)}},
			},
			{
				Query:    "INSERT INTO s VALUES (1, 'abcdefgh', 'wxyz', 'abcdef');",
				Expected: []sql.Row{{types.NewOkResult(1)}},
			},
			{
				Query: "SHOW WARNINGS;",
				Expected: []sql.Row{
					{"Warning", 1265, "Data truncated for column 'v' at row 1"},
					{"Warning", 1265, "Data truncated for column 'c' at row 1"},
					{"Warning", 1265, "Data truncated for column 'b' at row 1"},
				},
			},
			{
				Query:    "INSERT INTO s VALUES (2, 'ok', 'ok', 'ok'), (3, 'toolongvalue', 'ok', 'ok');",
				Expected: []sql.Row{{types.NewOkResult(2)}},
			},
			{
				Query:    "SHOW WARNINGS;",
				Expected: []sql.Row{{"Warning", 1265, "Data truncated for column 'v' at row 2"}},
			},
			{
				Query:    "INSERT INTO s (id, v) SELECT 4, 'selected long';",
				Expected: []sql.Row{{types.NewOkResult(1)}},
			},
			{
				Query:    "SHOW WARNINGS;",
				Expected: []sql.Row{{"Warning", 1265, "Data truncated for column 'v' at row 1"}},
			},
			{
				Query: "SELECT * FROM s ORDER BY id;",
				Expected: []sql.Row{
					{1, "abcde", "wxy", []byte("abcd")},
					{2, "ok", "ok", []byte("ok")},
					{3, "toolo", "ok", []byte("ok")},
					{4, "selec", nil, nil},
				},
			},
			{
				Query:    "SET @@session.sql_mode = 'STRICT_TRANS_TABLES';",
				Expected: []sql.Row{{types.NewOkResult(0)}},
			},
			{
				Query:       "INSERT INTO s VALUES (9, 'abcdefgh', 'x', 'x');",
				ExpectedErr: sql.ErrDataTooLongForColumn,
			},
			{
				Query:    "SET @@session.sql_mode = 'STRICT_ALL_TABLES';",
				Expected: []sql.Row{{types.NewOkResult(0)}},
			},
			{
				Query:       "INSERT INTO s VALUES (9, 'abcdefgh', 'x', 'x');",
				ExpectedErr: sql.ErrDataTooLongForColumn,
			},
		},
	},
	{
		// https://github.com/dolthub/dolt/issues/2172
		Name:    "non-strict sql_mode stores implicit defaults for omitted columns with no default",
		Dialect: "mysql",
		SetUpScript: []string{
			"CREATE TABLE c (id INT PRIMARY KEY, name VARCHAR(10) NOT NULL, notes LONGTEXT NOT NULL, n INT NOT NULL);",
		},
		Assertions: []ScriptTestAssertion{
			{
				Query:       "INSERT INTO c (id, name) VALUES (1, 'a');",
				ExpectedErr: sql.ErrFieldNoDefaultValue,
			},
			{
				// WordPress removes the strict modes from the default sql_mode for its sessions.
				Query:    "SET @@session.sql_mode = 'NO_ZERO_IN_DATE,ERROR_FOR_DIVISION_BY_ZERO,NO_ENGINE_SUBSTITUTION';",
				Expected: []sql.Row{{types.NewOkResult(0)}},
			},
			{
				Query:    "INSERT INTO c (id, name) VALUES (1, 'a');",
				Expected: []sql.Row{{types.NewOkResult(1)}},
			},
			{
				Query: "SHOW WARNINGS;",
				Expected: []sql.Row{
					{"Warning", 1364, "Field 'notes' doesn't have a default value"},
					{"Warning", 1364, "Field 'n' doesn't have a default value"},
				},
			},
			{
				Query:    "INSERT INTO c (id, name) SELECT 2, 'b';",
				Expected: []sql.Row{{types.NewOkResult(1)}},
			},
			{
				Query:    "SELECT * FROM c ORDER BY id;",
				Expected: []sql.Row{{1, "a", "", 0}, {2, "b", "", 0}},
			},
			{
				Query:    "SET @@session.sql_mode = 'STRICT_TRANS_TABLES';",
				Expected: []sql.Row{{types.NewOkResult(0)}},
			},
			{
				Query:       "INSERT INTO c (id, name) VALUES (3, 'c');",
				ExpectedErr: sql.ErrFieldNoDefaultValue,
			},
			{
				Query:    "SET @@session.sql_mode = 'STRICT_ALL_TABLES';",
				Expected: []sql.Row{{types.NewOkResult(0)}},
			},
			{
				Query:       "INSERT INTO c (id, name) VALUES (3, 'c');",
				ExpectedErr: sql.ErrFieldNoDefaultValue,
			},
		},
	},
	{
		// https://github.com/dolthub/dolt/issues/11918
		Name:    "insert strings with dangling exponent into integer columns",
		Dialect: "mysql",
		SetUpScript: []string{
			"CREATE TABLE t (pk INT PRIMARY KEY, i INT, u INT UNSIGNED);",
		},
		Assertions: []ScriptTestAssertion{
			{
				Query:    "INSERT INTO t VALUES (1, '1E', '1E'), (2, '1.5E', '1.5E');",
				Expected: []sql.Row{{types.NewOkResult(2)}},
			},
			{
				Query:       "INSERT INTO t VALUES (3, '1eE', '1eE');",
				ExpectedErr: sql.ErrInvalidValue,
			},
			{
				Query:    "SELECT * FROM t ORDER BY pk;",
				Expected: []sql.Row{{1, 1, uint32(1)}, {2, 2, uint32(2)}},
			},
		},
	},
	{
		// https://github.com/dolthub/dolt/issues/11388
		Name:    "multi-row empty insert compatibility",
		Dialect: "mysql",
		SetUpScript: []string{
			"create table empty_defaults (a int default 1, b int default 2)",
			"create table empty_column_list (a int default 1, b int default 2)",
			"create table mixed_defaults (a int default 1, b int default 2)",
			"create table empty_named (a int default 1, b int default 2)",
			"create table empty_auto (id int auto_increment primary key, v int default 5)",
			"create table empty_nullable (a int, b int)",
			"create table empty_required (a int not null, b int default 2)",
		},
		Assertions: []ScriptTestAssertion{
			{
				Query:    "insert into empty_defaults values (), ()",
				Expected: []sql.Row{{types.NewOkResult(2)}},
			},
			{
				Query:    "select * from empty_defaults",
				Expected: []sql.Row{{1, 2}, {1, 2}},
			},
			{
				Query:    "insert into empty_column_list () values (), ()",
				Expected: []sql.Row{{types.NewOkResult(2)}},
			},
			{
				Query:    "select * from empty_column_list",
				Expected: []sql.Row{{1, 2}, {1, 2}},
			},
			{
				Query:       "insert into mixed_defaults values (), (3, 4)",
				ExpectedErr: sql.ErrInsertIntoMismatchValueCount,
			},
			{
				Query:       "insert into mixed_defaults values (3, 4), ()",
				ExpectedErr: sql.ErrInsertIntoMismatchValueCount,
			},
			{
				Query:    "select * from mixed_defaults",
				Expected: []sql.Row{},
			},
			{
				Query:    "insert into mixed_defaults values (default, default), (3, default)",
				Expected: []sql.Row{{types.NewOkResult(2)}},
			},
			{
				Query:    "select * from mixed_defaults",
				Expected: []sql.Row{{1, 2}, {3, 2}},
			},
			{
				Query:       "insert into empty_named (a) values (), ()",
				ExpectedErr: sql.ErrInsertIntoMismatchValueCount,
			},
			{
				Query:    "select * from empty_named",
				Expected: []sql.Row{},
			},
			{
				Query:    "insert into empty_auto values (), ()",
				Expected: []sql.Row{{types.OkResult{RowsAffected: 2, InsertID: 1}}},
			},
			{
				Query:    "select * from empty_auto order by id",
				Expected: []sql.Row{{1, 5}, {2, 5}},
			},
			{
				Query:    "insert into empty_nullable values (), ()",
				Expected: []sql.Row{{types.NewOkResult(2)}},
			},
			{
				Query:    "select * from empty_nullable",
				Expected: []sql.Row{{nil, nil}, {nil, nil}},
			},
			{
				Query:       "insert into empty_required values (), ()",
				ExpectedErr: sql.ErrFieldNoDefaultValue,
			},
			{
				Query:    "select * from empty_required",
				Expected: []sql.Row{},
			},
		},
	},
	{
		// https://github.com/dolthub/dolt/issues/11608
		Name: "explicit DEFAULT for a NOT NULL column without a default value",
		// The expected errors are MySQL's, and the trigger uses MySQL syntax.
		Dialect: "mysql",
		SetUpScript: []string{
			"create table t (pk int primary key, v int not null, n int, d int not null default 7)",
			"create table types (pk int primary key, vc varchar(10) not null, dt datetime not null, j json not null, b blob not null)",
			"create table tg (pk int primary key, v int not null)",
			"create trigger trg before insert on tg for each row set new.v = coalesce(new.v, 42)",
			"create table te (pk int primary key, e enum('p','q') not null)",
		},
		Assertions: []ScriptTestAssertion{
			{
				Query:       "insert into t values (1, default, 1, 1)",
				ExpectedErr: sql.ErrFieldNoDefaultValue,
			},
			{
				Query:       "insert into t (v, pk) values (default, 1)",
				ExpectedErr: sql.ErrFieldNoDefaultValue,
			},
			{
				Query:       "insert into t set pk = 1, v = default",
				ExpectedErr: sql.ErrFieldNoDefaultValue,
			},
			{
				Query:       "replace into t values (1, default, 1, 1)",
				ExpectedErr: sql.ErrFieldNoDefaultValue,
			},
			{
				Query:       "insert into t values (1, default(v), 1, 1)",
				ExpectedErr: sql.ErrFieldNoDefaultValue,
			},
			{
				Query:       "insert into t values (1, 1, 1, 1), (2, default, 2, 2)",
				ExpectedErr: sql.ErrFieldNoDefaultValue,
			},
			{
				Query:       "insert into t values (1, default, 1, 1), (2, null, 2, 2)",
				ExpectedErr: sql.ErrFieldNoDefaultValue,
			},
			{
				// MySQL checks the rows in order and reports the NULL in the first row, but all VALUES rows are
				// evaluated before the first is inserted, so the missing default value in the second row is reported.
				Skip:        true,
				Query:       "insert into t values (1, null, 1, 1), (2, default, 2, 2)",
				ExpectedErr: sql.ErrInsertIntoNonNullableProvidedNull,
			},
			{
				// guard
				Query:       "insert into t values (1, null, 1, 1)",
				ExpectedErr: sql.ErrInsertIntoNonNullableProvidedNull,
			},
			{
				// guard
				Query:       "insert into t (pk) values (1)",
				ExpectedErr: sql.ErrFieldNoDefaultValue,
			},
			{
				// guard
				Query:    "select * from t",
				Expected: []sql.Row{},
			},
			{
				// guard: nullable and defaulted columns
				Query:    "insert into t values (1, 1, default, default)",
				Expected: []sql.Row{{types.NewOkResult(1)}},
			},
			{
				// guard
				Query:    "insert ignore into t values (2, default, 2, 2)",
				Expected: []sql.Row{{types.NewOkResult(1)}},
			},
			{
				// guard
				Query:    "select * from t order by pk",
				Expected: []sql.Row{{1, 1, nil, 7}, {2, 0, 2, 2}},
			},
			{
				// guard
				Query:       "update t set v = default where pk = 1",
				ExpectedErr: sql.ErrFieldNoDefaultValue,
			},
			{
				Query:       "insert into types values (1, default, '2020-01-01', '{}', 'x')",
				ExpectedErr: sql.ErrFieldNoDefaultValue,
			},
			{
				Query:       "insert into types values (1, 'x', default, '{}', 'x')",
				ExpectedErr: sql.ErrFieldNoDefaultValue,
			},
			{
				Query:       "insert into types values (1, 'x', '2020-01-01', default, 'x')",
				ExpectedErr: sql.ErrFieldNoDefaultValue,
			},
			{
				Query:       "insert into types values (1, 'x', '2020-01-01', '{}', default)",
				ExpectedErr: sql.ErrFieldNoDefaultValue,
			},
			{
				// An explicit DEFAULT is checked before triggers run, unlike an omitted column.
				Query:       "insert into tg values (1, default)",
				ExpectedErr: sql.ErrFieldNoDefaultValue,
			},
			{
				// guard
				Query:    "insert into tg (pk) values (2)",
				Expected: []sql.Row{{types.NewOkResult(1)}},
			},
			{
				// guard
				Query:    "select * from tg",
				Expected: []sql.Row{{2, 42}},
			},
			{
				// MySQL inserts the first element of a NOT NULL enum here, which GMS does not do yet.
				Skip:     true,
				Query:    "insert into te values (1, default)",
				Expected: []sql.Row{{types.NewOkResult(1)}},
			},
			{
				// guard: a NOT NULL enum is not reported as missing a default value
				Query:       "insert into te values (1, default)",
				ExpectedErr: sql.ErrInsertIntoNonNullableProvidedNull,
			},
		},
	},
	{
		Name: "values and rows",
		SetUpScript: []string{
			"CREATE TABLE xy (x INT PRIMARY KEY, y INT)",
		},
		Assertions: []ScriptTestAssertion{
			{
				// Syntax error
				Query: "INSERT INTO xy (VALUES ROW(1, 1))",
				Expected: []sql.Row{
					{types.NewOkResult(1)},
				},
			},
		},
	},
	{
		// https://github.com/dolthub/dolt/issues/7322
		Name: "issue 7322: values expression is subquery",
		SetUpScript: []string{
			"create table xy (x int auto_increment primary key, y varchar(50) not null)",
			"create table uv (u int auto_increment primary key, v varchar(50) not null, x_id int, constraint u_x_fk foreign key (x_id) references xy (x))",
			"insert into xy values (1,'admin'), (2, 'standard')",
		},
		Assertions: []ScriptTestAssertion{
			{
				Query:    "INSERT INTO uv(v, x_id) VALUES ('test', (SELECT x FROM xy WHERE y = 'admin'));",
				Expected: []sql.Row{{types.OkResult{RowsAffected: 1, InsertID: 1}}},
			},
			{
				Query:       "INSERT INTO uv(v, x_id) VALUES ('test', (SELECT x FROM xy WHERE x > 0));",
				ExpectedErr: sql.ErrExpectedSingleRow,
			},
			{
				Query:    "select * from uv",
				Expected: []sql.Row{{1, "test", 1}},
			},
		},
	},
	{
		// https://github.com/dolthub/dolt/issues/6675
		Name: "issue 6675: on duplicate rearranged getfield indexes from select source",
		SetUpScript: []string{
			"create table xy (x int primary key, y datetime)",
			"insert into xy values (0,'2023-09-16')",
		},
		Assertions: []ScriptTestAssertion{
			{
				Query:    "INSERT INTO xy (y,x) select * from (select cast('2019-12-31T12:00:00Z' as date), 0) dt(a,b) ON DUPLICATE KEY UPDATE x=dt.b+1, y=dt.a",
				Expected: []sql.Row{{types.NewOkResult(2)}},
			},
			{
				Query:    "select * from xy",
				Expected: []sql.Row{{1, time.Date(2019, time.December, 31, 0, 0, 0, 0, time.UTC)}},
			},
		},
	},
	{
		// https://github.com/dolthub/dolt/issues/4857
		Name: "issue 4857: insert cte column alias with table alias qualify panic",
		SetUpScript: []string{
			"create table xy (x int primary key, y int)",
			"insert into xy values (0,0), (1,1), (2,2)",
		},
		Assertions: []ScriptTestAssertion{
			{
				Query: `With a as (
  With b as (
    Select sum(x) as x, y from xy where x < 2 group by y
  )
  Select * from b d
) insert into xy (x,y) select x+9,y+9 from a;`,
				Expected: []sql.Row{{types.OkResult{RowsAffected: 2, InsertID: 0}}},
			},
		},
	},
	{
		Name: "INSERT zero date DATETIME NOT NULL is valid",
		SetUpScript: []string{
			"CREATE TABLE t1 (dt datetime not null)",
		},
		Assertions: []ScriptTestAssertion{
			{
				Query:    "INSERT INTO t1 (dt) VALUES ('0001-01-01 00:00:00');",
				Expected: []sql.Row{{types.NewOkResult(1)}},
			},
		},
	},
	{
		Name:    "explicit DEFAULT",
		Dialect: "mysql",
		SetUpScript: []string{
			"CREATE TABLE t1(id int DEFAULT '2', dt datetime DEFAULT now());",
			"CREATE TABLE t2(id varchar(100) DEFAULT (uuid()));",
			"CREATE TABLE t3(a int DEFAULT '1', b int default (2 * a));",
			"CREATE TABLE t4(c0 varchar(10) null default 'c0', c1 varchar(10) null default 'c1');",
			// MySQL allows the current_timestamp() function to NOT be in parens when used as a default
			// https://dev.mysql.com/doc/refman/8.0/en/data-type-defaults.html
			"CREATE TABLE t5(c0 varchar(100) DEFAULT (repeat('_', 100)), c1 datetime DEFAULT current_timestamp());",
			// Regression test case for custom column ordering: https://github.com/dolthub/dolt/issues/4004
			"create table t6 (color enum('red', 'blue', 'green') default 'blue', createdAt timestamp default (current_timestamp()));",
		},
		Assertions: []ScriptTestAssertion{
			{
				Query:    "INSERT INTO T1 values (DEFAULT, DEFAULT)",
				Expected: []sql.Row{{types.OkResult{RowsAffected: 1}}},
			},
			{
				Query:    "INSERT INTO t1 (id, dt) values (DEFAULT, DEFAULT)",
				Expected: []sql.Row{{types.OkResult{RowsAffected: 1}}},
			},
			{
				Query:    "INSERT INTO t1 (dt, ID) values (DEFAULT, DEFAULT)",
				Expected: []sql.Row{{types.OkResult{RowsAffected: 1}}},
			},
			{
				Query:    "INSERT INTO t1 (ID) values (DEFAULT), (3)",
				Expected: []sql.Row{{types.OkResult{RowsAffected: 2}}},
			},
			{
				Query:    "INSERT INTO t1 (dt) values (DEFAULT), ('1981-02-16 00:00:00')",
				Expected: []sql.Row{{types.OkResult{RowsAffected: 2}}},
			},
			{
				Query:    "INSERT INTO t1 values (100, '2000-01-01 12:34:56'), (DEFAULT, DEFAULT)",
				Expected: []sql.Row{{types.OkResult{RowsAffected: 2}}},
			},
			{
				Query:    "INSERT INTO t1 (id, dt) values (100, '2022-01-01 01:01:01'), (DEFAULT, DEFAULT)",
				Expected: []sql.Row{{types.OkResult{RowsAffected: 2}}},
			},
			{
				Query:    "INSERT INTO t1 (id) values (10), (DEFAULT)",
				Expected: []sql.Row{{types.OkResult{RowsAffected: 2}}},
			},
			{
				Query:    "INSERT INTO t1 (DT) values ('2022-02-02 02:02:02'), (DEFAULT)",
				Expected: []sql.Row{{types.OkResult{RowsAffected: 2}}},
			},
			{
				Query:    "INSERT INTO t2 values ('10'), (DEFAULT)",
				Expected: []sql.Row{{types.OkResult{RowsAffected: 2}}},
			},
			{
				Query:    "INSERT INTO t2 (id) values (DEFAULT), ('11'), (DEFAULT)",
				Expected: []sql.Row{{types.OkResult{RowsAffected: 3}}},
			},
			{
				Query:    "select count(distinct id) from t2",
				Expected: []sql.Row{{5}},
			},
			{
				Query:    "INSERT INTO t3 (a) values (DEFAULT), ('2'), (DEFAULT)",
				Expected: []sql.Row{{types.OkResult{RowsAffected: 3}}},
			},
			{
				Query:    "SELECT b from t3 order by b asc",
				Expected: []sql.Row{{2}, {2}, {4}},
			},
			{
				Query:    "INSERT INTO T4 (c1, c0) values (DEFAULT, NULL)",
				Expected: []sql.Row{{types.OkResult{RowsAffected: 1}}},
			},
			{
				Query:    "select * from t4",
				Expected: []sql.Row{{nil, "c1"}},
			},
			{
				Query:    "INSERT INTO T5 values (DEFAULT, DEFAULT)",
				Expected: []sql.Row{{types.OkResult{RowsAffected: 1}}},
			},
			{
				Query:    "INSERT INTO T5 (c0, c1) values (DEFAULT, DEFAULT)",
				Expected: []sql.Row{{types.OkResult{RowsAffected: 1}}},
			},
			{
				Query:    "INSERT INTO T5 (c1) values (DEFAULT)",
				Expected: []sql.Row{{types.OkResult{RowsAffected: 1}}},
			},
			{
				// Custom column order should use the correct column defaults
				Query:    "insert into T6(createdAt, color) values (DEFAULT, DEFAULT);",
				Expected: []sql.Row{{types.OkResult{RowsAffected: 1}}},
			},
		},
	},
	{
		Name:    "Explicit default with column reference",
		Dialect: "mysql",
		SetUpScript: []string{
			"CREATE TABLE t1 (a int default 1, b int default (a+1));",
		},
		Assertions: []ScriptTestAssertion{
			{
				Query:    "INSERT INTO t1 (a,b) values (1, DEFAULT)",
				Expected: []sql.Row{{types.OkResult{RowsAffected: 1}}},
			},
			{
				Query:    "select * from t1 order by a",
				Expected: []sql.Row{{1, 2}},
			},
			{
				Query:    "INSERT INTO t1 values (2, DEFAULT)",
				Expected: []sql.Row{{types.OkResult{RowsAffected: 1}}},
			},
			{
				Query:    "select * from t1 where a = 2 order by a",
				Expected: []sql.Row{{2, 3}},
			},
			{
				Query:    "INSERT INTO t1 (b,a) values (DEFAULT, 3)",
				Expected: []sql.Row{{types.OkResult{RowsAffected: 1}}},
			},
			{
				Query:    "select * from t1 where a = 3 order by a",
				Expected: []sql.Row{{3, 4}},
			},
		},
	},
	{
		Name:    "Try INSERT IGNORE with primary key, non null, and single row violations",
		Dialect: "mysql",
		SetUpScript: []string{
			"CREATE TABLE y (pk int primary key, c1 int NOT NULL);",
			"INSERT IGNORE INTO y VALUES (1, 1), (1,2), (2, 2), (3, 3)",
		},
		Assertions: []ScriptTestAssertion{
			{
				Query: "SELECT * FROM y",
				Expected: []sql.Row{
					{1, 1}, {2, 2}, {3, 3},
				},
			},
			{
				Query: "INSERT IGNORE INTO y VALUES (1, 2), (4,4)",
				Expected: []sql.Row{
					{types.OkResult{RowsAffected: 1}},
				},
				ExpectedWarningsCount: 1,
				ExpectedWarning:       mysql.ERDupEntry,
			},
			{
				Query: "INSERT IGNORE INTO y VALUES (5, NULL)",
				Expected: []sql.Row{
					{types.OkResult{RowsAffected: 1}},
				},
				ExpectedWarningsCount: 1,
				ExpectedWarning:       mysql.ERBadNullError,
			},
			{
				Query: "INSERT IGNORE INTO y SELECT * FROM y WHERE pk=(SELECT pk+10 FROM y WHERE pk > 1);",
				Expected: []sql.Row{
					{types.OkResult{RowsAffected: 0}},
				},
				ExpectedWarningsCount: 5,
				ExpectedWarning:       mysql.ERSubqueryNo1Row,
			},
			{
				Query: "INSERT IGNORE INTO y SELECT 10, 0 FROM dual WHERE 1=(SELECT 1 FROM dual UNION SELECT 2 FROM dual);",
				Expected: []sql.Row{
					{types.OkResult{RowsAffected: 0}},
				},
				ExpectedWarningsCount: 1,
				ExpectedWarning:       mysql.ERSubqueryNo1Row,
			},
			{
				Query: "INSERT IGNORE INTO y SELECT 11, 0 FROM dual WHERE 1=(SELECT 1 FROM dual UNION SELECT 2 FROM dual) UNION SELECT 12, 0 FROM dual;",
				Expected: []sql.Row{
					{types.OkResult{RowsAffected: 1}},
				},
				ExpectedWarningsCount: 1,
				ExpectedWarning:       mysql.ERSubqueryNo1Row,
			},
			{
				Query: "INSERT IGNORE INTO y SELECT 13, 0 FROM dual UNION SELECT 14, 0 FROM dual WHERE 1=(SELECT 1 FROM dual UNION SELECT 2 FROM dual);",
				Expected: []sql.Row{
					{types.OkResult{RowsAffected: 1}},
				},
				ExpectedWarningsCount: 1,
				ExpectedWarning:       mysql.ERSubqueryNo1Row,
			},
			{
				Query: "INSERT IGNORE INTO y VALUES (3, 8)",
				Expected: []sql.Row{
					{types.OkResult{RowsAffected: 0}},
				},
				ExpectedWarningsCount: 1,
				ExpectedWarning:       mysql.ERDupEntry,
			},
		},
	},
	{
		Name: "INSERT Accumulator tests",
		SetUpScript: []string{
			"CREATE TABLE test(pk int primary key, val int)",
			"INSERT INTO test values (1,1)",
		},
		Assertions: []ScriptTestAssertion{
			{
				Query:       `INSERT INTO test VALUES (2,2),(2,3)`,
				ExpectedErr: sql.ErrPrimaryKeyViolation,
			},
			{
				Query:    `DELETE FROM test where pk = 1;`,
				Expected: []sql.Row{{types.OkResult{RowsAffected: 1}}},
			},
			{
				Query: `INSERT INTO test VALUES (1,1)`,
				Expected: []sql.Row{
					{types.OkResult{RowsAffected: 1}},
				},
			},
		},
	},
	{
		Name: "INSERT Case Sensitivity",
		SetUpScript: []string{
			"CREATE TABLE test (PK int PRIMARY KEY);",
		},
		Assertions: []ScriptTestAssertion{
			{
				Query:    "insert into test(pk) values (1)",
				Expected: []sql.Row{{types.NewOkResult(1)}},
			},
		},
	},
	{
		Name: "INSERT string with exact char length but extra byte length",
		SetUpScript: []string{
			"CREATE TABLE city (id int PRIMARY KEY, district char(20) NOT NULL DEFAULT '');",
		},
		Assertions: []ScriptTestAssertion{
			{
				Query:    "INSERT INTO city VALUES (1,'San Pedro de Macorís');",
				Expected: []sql.Row{{types.NewOkResult(1)}},
			},
		},
	},
	{
		Name: "Insert on duplicate key",
		SetUpScript: []string{
			`CREATE TABLE users (
				id varchar(42) PRIMARY KEY
			)`,
			`CREATE TABLE nodes (
			    id varchar(42) PRIMARY KEY,
			    owner varchar(42),
			    status varchar(12),
			    timestamp bigint NOT NULL,
			    FOREIGN KEY(owner) REFERENCES users(id)
			)`,
			"INSERT INTO users values ('milo'), ('dabe')",
			"INSERT INTO nodes values ('id1', 'milo', 'off', 1)",
		},
		Assertions: []ScriptTestAssertion{
			{
				Query: "insert into nodes(id,owner,status,timestamp) values('id1','dabe','off',2) on duplicate key update owner='milo',status='on'",
				Expected: []sql.Row{
					{types.OkResult{RowsAffected: 2}},
				},
			},
			{
				Query: "insert into nodes(id,owner,status,timestamp) values('id2','dabe','off',3) on duplicate key update owner='milo',status='on'",
				Expected: []sql.Row{
					{types.OkResult{RowsAffected: 1}},
				},
			},
			{
				Query: "select * from nodes",
				Expected: []sql.Row{
					{"id1", "milo", "on", 1},
					{"id2", "dabe", "off", 3},
				},
			},
		},
	},
	{
		Name: "table with defaults, insert with on duplicate key update",
		SetUpScript: []string{
			"create table t (a int primary key, b int default 100);",
			"insert into t values (1, 1), (2, 2)",
		},
		Assertions: []ScriptTestAssertion{
			{
				Query:    "insert into t values (1, 10) on duplicate key update b = 10",
				Expected: []sql.Row{{types.NewOkResult(2)}},
			},
		},
	},
	{
		Name: "Insert on duplicate key references table in subquery",
		SetUpScript: []string{
			`create table a (i int primary key)`,
			`insert into a values (1)`,
			`create table b (j int primary key)`,
			`insert into b values (1), (2), (3)`,
		},
		Assertions: []ScriptTestAssertion{
			{
				Query: `insert into a (select * from b) on duplicate key update a.i = b.j + 100`,
				Expected: []sql.Row{
					{types.OkResult{RowsAffected: 4}},
				},
			},
			{
				Query: "select * from a",
				Expected: []sql.Row{
					{101},
					{2},
					{3},
				},
			},
		},
	},
	{
		Name: "Insert on duplicate key references table in subquery with different schema lengths",
		SetUpScript: []string{
			"create table a (i int primary key, j int, k int)",
			"insert into a values (1, 2, 3)",
			"create table b (i int primary key)",
			"insert into b values (1)",
		},
		Assertions: []ScriptTestAssertion{
			{
				Query:          "insert into a select * from (select i from b) as bb on duplicate key update a.i = bb.i + 100;",
				ExpectedErrStr: "number of values does not match number of columns provided",
			},
			{
				Query: "insert into a (i) select * from (select i from b) as bb on duplicate key update a.i = bb.i + 100;",
				Expected: []sql.Row{
					{types.NewOkResult(2)},
				},
			},
			{
				Query: "select * from a",
				Expected: []sql.Row{
					{101, 2, 3},
				},
			},
		},
	},
	{
		Name: "Insert on duplicate key references table in aliased subquery",
		SetUpScript: []string{
			`create table a (i int primary key)`,
			`insert into a values (1)`,
			`create table b (j int primary key)`,
			`insert into b values (1), (2), (3)`,
		},
		Assertions: []ScriptTestAssertion{
			{
				Query:       `insert into a (select * from b as t) on duplicate key update a.i = b.j + 100`,
				ExpectedErr: sql.ErrTableNotFound,
			},
			{
				Query: `insert into a (select * from b as t) on duplicate key update a.i = t.j + 100`,
				Expected: []sql.Row{
					{types.OkResult{RowsAffected: 4}},
				},
			},
			{
				Query: "select * from a",
				Expected: []sql.Row{
					{101},
					{2},
					{3},
				},
			},
		},
	},
	{
		Name: "insert on duplicate key update errors",
		SetUpScript: []string{
			`create table a (i int primary key)`,
			`create table b (i int primary key)`,
		},
		Assertions: []ScriptTestAssertion{
			{
				Query:       `insert into a (select * from b) on duplicate key update i = i`,
				ExpectedErr: sql.ErrAmbiguousColumnName,
			},
			{
				Query:       `insert into a (select * from b) on duplicate key update b.i = a.i`,
				ExpectedErr: sql.ErrTableNotFound,
			},
		},
	},
	{
		Name: "Insert on duplicate key references table in subquery with join",
		SetUpScript: []string{
			`create table a (i int primary key, j int)`,
			`insert into a values (1,1)`,
			`create table b (x int primary key)`,
			`insert into b values (1), (2), (3)`,
			`create table c (y int primary key)`,
			`insert into c values (1), (2), (3)`,
		},
		Assertions: []ScriptTestAssertion{
			{
				Query: `insert into a (select * from b join c where b.x = c.y) on duplicate key update a.j = b.x + c.y + 100`,
				Expected: []sql.Row{
					{types.OkResult{RowsAffected: 4}},
				},
			},
			{
				Query: "select * from a",
				Expected: []sql.Row{
					{1, 102},
					{2, 2},
					{3, 3},
				},
			},
		},
	},
	{
		// refer to https://github.com/dolthub/dolt/issues/6437
		Name: "Insert on duplicate key references table in subquery with alias",
		SetUpScript: []string{
			`create table a (i int primary key)`,
			`insert into a values (1)`,
			`create table b (i int primary key)`,
			`insert into b values (1), (2), (3)`,
		},
		Assertions: []ScriptTestAssertion{
			{
				Query: `insert into a (select t.i from b as t, b where t.i = b.i) on duplicate key update i = b.i;`,
				Skip:  true,
				Expected: []sql.Row{
					{types.OkResult{RowsAffected: 2}},
				},
			},
			{
				Query: "select * from a",
				Skip:  true,
				Expected: []sql.Row{
					{1},
					{2},
					{3},
				},
			},
		},
	},
	{
		Name: "Insert on duplicate key references table in cte",
		SetUpScript: []string{
			`create table a (i int primary key)`,
			`insert into a values (1)`,
			`create table b (j int primary key)`,
			`insert into b values (1), (2), (3)`,
		},
		Assertions: []ScriptTestAssertion{
			{
				Query: `insert into a with cte as (select * from b) select * from cte on duplicate key update a.i = cte.j + 100`,
				Expected: []sql.Row{
					{types.OkResult{RowsAffected: 4}},
				},
			},
			{
				Query: "select * from a",
				Skip:  true,
				Expected: []sql.Row{
					{101},
					{2},
					{3},
				},
			},
		},
	},
	{
		Name: "insert on duplicate key with incorrect row alias",
		SetUpScript: []string{
			`create table a (i int primary key)`,
		},
		Assertions: []ScriptTestAssertion{
			{
				Query:       `insert into a values (1) as new(c, d) on duplicate key update i = c`,
				ExpectedErr: sql.ErrColumnCountMismatch,
			},
		},
	},
	// https://github.com/dolthub/dolt/issues/6500
	{
		Name:    "Test INSERT aliases in duplicate-key updates",
		Dialect: "mysql",
		SetUpScript: []string{
			"CREATE TABLE alias_insert(a INT PRIMARY KEY,b INT,c INT)",
			"INSERT INTO alias_insert VALUES(1,0,0)",
			"INSERT INTO alias_insert(a,b,c) VALUES(1,2,3),(4,5,6) AS new(m,n,p) ON DUPLICATE KEY UPDATE c=m+n",
		},
		Assertions: []ScriptTestAssertion{
			{Query: "SELECT * FROM alias_insert ORDER BY a", Expected: []sql.Row{{int32(1), int32(0), int32(3)}, {int32(4), int32(5), int32(6)}}},
		},
	},
	{
		Name: "Insert throws primary key violations",
		SetUpScript: []string{
			"CREATE TABLE t (pk int PRIMARY key);",
			"CREATE TABLE t2 (pk1 int, pk2 int, PRIMARY KEY (pk1, pk2));",
		},
		Assertions: []ScriptTestAssertion{
			{
				Query:    "INSERT INTO t VALUES (1), (2);",
				Expected: []sql.Row{{types.NewOkResult(2)}},
			},
			{
				Query:       "INSERT into t VALUES (1);",
				ExpectedErr: sql.ErrPrimaryKeyViolation,
			},
			{
				Query:    "SELECT * from t;",
				Expected: []sql.Row{{1}, {2}},
			},
			{
				Query:    "INSERT into t2 VALUES (1, 1), (2, 2);",
				Expected: []sql.Row{{types.NewOkResult(2)}},
			},
			{
				Query:       "INSERT into t2 VALUES (1, 1);",
				ExpectedErr: sql.ErrPrimaryKeyViolation,
			},
			{
				Query:    "SELECT * from t2;",
				Expected: []sql.Row{{1, 1}, {2, 2}},
			},
		},
	},
	{
		Name: "Insert throws unique key violations",
		SetUpScript: []string{
			"CREATE TABLE t (pk int PRIMARY key, col1 int UNIQUE);",
			"CREATE TABLE t2 (pk int PRIMARY key, col1 int, col2 int, CONSTRAINT col1_col2 UNIQUE KEY (col1, col2));",
			"INSERT into t VALUES (1, 1);",
			"INSERT into t2 VALUES (1, 1, 1);",
		},
		Assertions: []ScriptTestAssertion{
			{
				Query:       "INSERT INTO t VALUES (2, 2), (3, 1), (4, 4);",
				ExpectedErr: sql.ErrUniqueKeyViolation,
			},
			{
				Query:    "SELECT * from t;",
				Expected: []sql.Row{{1, 1}},
			},
			{
				Query:       "INSERT INTO t2 VALUES (2, 2, 2), (3, 1, 1), (4, 4, 4);",
				ExpectedErr: sql.ErrUniqueKeyViolation,
			},
			{
				Query:    "SELECT * from t2;",
				Expected: []sql.Row{{1, 1, 1}},
			},
			{
				Query:       "INSERT INTO t VALUES (5, 2), (6, 2);",
				ExpectedErr: sql.ErrUniqueKeyViolation,
			},
			{
				Query:    "SELECT * from t;",
				Expected: []sql.Row{{1, 1}},
			},
			{
				Query:       "INSERT INTO t2 VALUES (5, 2, 2), (6, 2, 2);",
				ExpectedErr: sql.ErrUniqueKeyViolation,
			},
			{
				Query:    "SELECT * from t2;",
				Expected: []sql.Row{{1, 1, 1}},
			},
			{
				Query:    "INSERT into t2 VALUES (5, NULL, 1), (6, NULL, 1), (7, 1, NULL), (8, 1, NULL), (9, NULL, NULL), (10, NULL, NULL)",
				Expected: []sql.Row{{types.NewOkResult(6)}},
			},
			{
				Query:    "SELECT * from t2;",
				Expected: []sql.Row{{1, 1, 1}, {5, nil, 1}, {6, nil, 1}, {7, 1, nil}, {8, 1, nil}, {9, nil, nil}, {10, nil, nil}},
			},
		},
	},
	{
		Name: "Insert throws unique key violations for keyless tables",
		SetUpScript: []string{
			"CREATE TABLE t (not_pk int NOT NULL, col1 int UNIQUE);",
			"CREATE TABLE t2 (not_pk int NOT NULL, col1 int, col2 int, CONSTRAINT col1_col2 UNIQUE KEY (col1, col2));",
			"INSERT into t VALUES (1, 1);",
			"INSERT into t2 VALUES (1, 1, 1);",
		},
		Assertions: []ScriptTestAssertion{
			{
				Query:       "INSERT INTO t VALUES (2, 2), (3, 1), (4, 4);",
				ExpectedErr: sql.ErrUniqueKeyViolation,
			},
			{
				Query:    "SELECT * from t;",
				Expected: []sql.Row{{1, 1}},
			},
			{
				Query:       "INSERT INTO t2 VALUES (2, 2, 2), (3, 1, 1), (4, 4, 4);",
				ExpectedErr: sql.ErrUniqueKeyViolation,
			},
			{
				Query:    "SELECT * from t2;",
				Expected: []sql.Row{{1, 1, 1}},
			},
			{
				Query:       "INSERT INTO t VALUES (5, 2), (6, 2);",
				ExpectedErr: sql.ErrUniqueKeyViolation,
			},
			{
				Query:    "SELECT * from t;",
				Expected: []sql.Row{{1, 1}},
			},
			{
				Query:       "INSERT INTO t2 VALUES (5, 2, 2), (6, 2, 2);",
				ExpectedErr: sql.ErrUniqueKeyViolation,
			},
			{
				Query:    "SELECT * from t2;",
				Expected: []sql.Row{{1, 1, 1}},
			},
			{
				Query:    "INSERT into t2 VALUES (5, NULL, 1), (6, NULL, 1), (7, 1, NULL), (8, 1, NULL), (9, NULL, NULL), (10, NULL, NULL)",
				Expected: []sql.Row{{types.NewOkResult(6)}},
			},
			{
				Query:    "SELECT * from t2;",
				Expected: []sql.Row{{1, 1, 1}, {5, nil, 1}, {6, nil, 1}, {7, 1, nil}, {8, 1, nil}, {9, nil, nil}, {10, nil, nil}},
			},
		},
	},
	{
		Name: "Insert into unique key that overlaps with primary key",
		SetUpScript: []string{
			"CREATE TABLE t (pk1 int, pk2 int, col int, PRIMARY KEY(pk1, pk2), UNIQUE KEY(col, pk2));",
			"INSERT into t (pk1, pk2, col) VALUES (1, 1, 1), (2, 1, 2);",
		},
		Assertions: []ScriptTestAssertion{
			{
				Query:       "INSERT INTO t (pk1, pk2, col) VALUES (3, 1, 1);",
				ExpectedErr: sql.ErrUniqueKeyViolation,
			},
			{
				Query:       "UPDATE t SET col = col + 1",
				ExpectedErr: sql.ErrUniqueKeyViolation,
			},
		},
	},
	{
		Name:    "INSERT INTO ... SELECT works properly with ENUM",
		Dialect: "mysql",
		SetUpScript: []string{
			"CREATE TABLE test (pk BIGINT PRIMARY KEY NOT NULL, v1 ENUM('a','b','c'));",
		},
		Assertions: []ScriptTestAssertion{
			{
				Query:    "INSERT INTO test (pk, v1) VALUES (1, 'a');",
				Expected: []sql.Row{{types.NewOkResult(1)}},
			},
			{
				Query:    "INSERT INTO test (pk, v1) SELECT 2 as pk, 'a' as v1;",
				Expected: []sql.Row{{types.NewOkResult(1)}},
			},
		},
	},
	{
		Name:    "INSERT INTO ... SELECT works properly with SET",
		Dialect: "mysql",
		SetUpScript: []string{
			"CREATE TABLE test (pk BIGINT PRIMARY KEY NOT NULL, v1 SET('a','b','c'));",
		},
		Assertions: []ScriptTestAssertion{
			{
				Query:    "INSERT INTO test (pk, v1) VALUES (1, 'a');",
				Expected: []sql.Row{{types.NewOkResult(1)}},
			},
			{
				Query:    "INSERT INTO test (pk, v1) SELECT 2 as pk, 'a' as v1;",
				Expected: []sql.Row{{types.NewOkResult(1)}},
			},
		},
	},
	{
		Name: "INSERT INTO ... SELECT with TEXT types",
		SetUpScript: []string{
			"create table t1 (i int primary key, t text);",
			"insert into t1 values (1, '2001-01-01'), (2, 'badtime'), (3, '');",
			"create table t2 (d datetime);",
		},
		Assertions: []ScriptTestAssertion{
			{
				Query: "insert into t2(d) select t from t1 where false;",
				Expected: []sql.Row{
					{types.NewOkResult(0)},
				},
			},
			{
				Query:       "insert into t2(d) select t from t1 where i = 3;",
				ExpectedErr: sql.ErrIncorrectValue,
			},
			{
				Query:       "insert into t2(d) select t from t1 where i = 2;",
				ExpectedErr: sql.ErrIncorrectValue,
			},
			{
				Query: "insert into t2(d) select t from t1 where i = 1;",
				Expected: []sql.Row{
					{types.NewOkResult(1)},
				},
			},
			{
				Query: "select * from t2;",
				Expected: []sql.Row{
					{time.Date(2001, time.January, 1, 0, 0, 0, 0, time.UTC)},
				},
			},
		},
	},
	{
		// https://github.com/dolthub/dolt/issues/5411
		Name:    "Defaults with escaped strings",
		Dialect: "mysql",
		SetUpScript: []string{
			`CREATE TABLE escpe (
                               id int NOT NULL AUTO_INCREMENT,
                               t1 varchar(15) DEFAULT 'foo''s baz',
                               t2 varchar(15) DEFAULT 'who\'s dat',
                               t3 varchar(15) DEFAULT "joe\'s bar",
                               t4 varchar(15) DEFAULT "quote""bazzar",
                               t5 varchar(15) DEFAULT 'back\\''slash',
                               t6 varchar(15) DEFAULT 'tab\ttab',
                               t7 varchar(15) DEFAULT 'new\nline',
                               PRIMARY KEY (id)
                     );`,
			"INSERT INTO escpe VALUES ();",
		},
		Assertions: []ScriptTestAssertion{
			{
				Query:    "SELECT t1 from escpe",
				Expected: []sql.Row{{"foo's baz"}},
			},
			{
				Query:    "SELECT t2 from escpe",
				Expected: []sql.Row{{"who's dat"}},
			},
			{
				Query:    "SELECT t3 from escpe",
				Expected: []sql.Row{{"joe's bar"}},
			},
			{
				Query:    "SELECT t4 from escpe",
				Expected: []sql.Row{{"quote\"bazzar"}},
			},
			{
				Query:    "SELECT t5 from escpe",
				Expected: []sql.Row{{"back\\'slash"}},
			},
			{
				Query:    "SELECT t6 from escpe",
				Expected: []sql.Row{{"tab\ttab"}},
			},
			{
				Query:    "SELECT t7 from escpe",
				Expected: []sql.Row{{"new\nline"}},
			},
		},
	},
	{
		// https://github.com/dolthub/dolt/issues/5411
		Name:    "check constrains with escaped strings",
		Dialect: "mysql",
		SetUpScript: []string{
			`CREATE TABLE quoted ( id int NOT NULL AUTO_INCREMENT,
                                   val varchar(15) NOT NULL CHECK (val IN ('joe''s',
                                                                           "jan's",
                                                                           'mia\\''s',
                                                                           'bob\'s',
                                                                           'tab\tvs\tcoke',
                                                                           'percent\%')),
                                   PRIMARY KEY (id));`,
			`INSERT INTO quoted VALUES (0,"joe's");`,
			`INSERT INTO quoted VALUES (0,"jan's");`,
			`INSERT INTO quoted VALUES (0,"mia\\'s");`,
			`INSERT INTO quoted VALUES (0,"bob's");`,
			`INSERT INTO quoted VALUES (0,"tab\tvs\tcoke");`,
		},
		Assertions: []ScriptTestAssertion{
			{
				Query: "SELECT val from quoted order by id",
				Expected: []sql.Row{
					{"joe's"},
					{"jan's"},
					{"mia\\'s"},
					{"bob's"},
					{"tab\tvs\tcoke"}},
			},
		},
	},
	{
		// https://github.com/dolthub/dolt/issues/5799
		Name: "check IN TUPLE constraint with duplicate key update",
		SetUpScript: []string{
			"create table alphabet (letter varchar(1), constraint `good_letters` check (letter in ('a','l','e','c')))",
		},
		Assertions: []ScriptTestAssertion{
			{
				// dolt table import with -u option generates a duplicate key update with values(col)
				Query: "insert into alphabet values ('a') on duplicate key update letter = values(letter)",
				Expected: []sql.Row{
					{types.NewOkResult(1)},
				},
			},
			{
				Query:       "insert into alphabet values ('z') on duplicate key update letter = values(letter)",
				ExpectedErr: sql.ErrCheckConstraintViolated,
			},
		},
	},
	{
		Name:    "INSERT IGNORE works with FK Violations",
		Dialect: "mysql",
		SetUpScript: []string{
			"CREATE TABLE t1 (id INT PRIMARY KEY, v int);",
			"CREATE TABLE t2 (id INT PRIMARY KEY, v2 int, CONSTRAINT mfk FOREIGN KEY (v2) REFERENCES t1(id));",
			"INSERT INTO t1 values (1,1)",
		},
		Assertions: []ScriptTestAssertion{
			{
				Query: "INSERT IGNORE INTO t2 VALUES (1,2);",
				Expected: []sql.Row{
					{types.OkResult{RowsAffected: 0}},
				},
				ExpectedWarningsCount: 1,
				ExpectedWarning:       mysql.ErNoReferencedRow2,
			},
		},
	},
	{
		Name: "insert duplicate key doesn't prevent other updates",
		SetUpScript: []string{
			"CREATE TABLE t1 (pk BIGINT PRIMARY KEY, v1 VARCHAR(3));",
			"INSERT INTO t1 VALUES (1, 'abc');",
		},
		Assertions: []ScriptTestAssertion{
			{
				Query:    "select * from t1 order by pk",
				Expected: []sql.Row{{1, "abc"}},
			},
			{
				Query:       "INSERT INTO t1 VALUES (1, 'abc');",
				ExpectedErr: sql.ErrPrimaryKeyViolation,
			},
			{
				Query:    "INSERT INTO t1 VALUES (2, 'def');",
				Expected: []sql.Row{{types.NewOkResult(1)}},
			},
			{
				Query:    "select * from t1 order by pk",
				Expected: []sql.Row{{1, "abc"}, {2, "def"}},
			},
		},
	},
	{
		Name: "insert duplicate key doesn't prevent other updates, autocommit off",
		SetUpScript: []string{
			"CREATE TABLE t1 (pk BIGINT PRIMARY KEY, v1 VARCHAR(3));",
			"INSERT INTO t1 VALUES (1, 'abc');",
			"SET autocommit = 0;",
		},
		Assertions: []ScriptTestAssertion{
			{
				Query:    "select * from t1 order by pk",
				Expected: []sql.Row{{1, "abc"}},
			},
			{
				Query:       "INSERT INTO t1 VALUES (1, 'abc');",
				ExpectedErr: sql.ErrPrimaryKeyViolation,
			},
			{
				Query:    "INSERT INTO t1 VALUES (2, 'def');",
				Expected: []sql.Row{{types.NewOkResult(1)}},
			},
			{
				Query:            "commit",
				SkipResultsCheck: true,
			},
			{
				Query:    "select * from t1 order by pk",
				Expected: []sql.Row{{1, "abc"}, {2, "def"}},
			},
		},
	},
	{
		Name:    "insert...returning... statements",
		Dialect: "mysql", // actually mariadb
		SetUpScript: []string{
			"CREATE TABLE animals (id int, name varchar(20))",
			"CREATE TABLE auto_pk (`pk` int NOT NULL AUTO_INCREMENT, `name` varchar(20), PRIMARY KEY (`pk`))",
		},
		Assertions: []ScriptTestAssertion{
			{
				Query:    "insert into animals (id) values (2) returning id",
				Expected: []sql.Row{{2}},
			},
			{
				Query:    "insert into animals(id,name) values (1, 'Dog'),(2,'Lion'),(3,'Tiger'),(4,'Leopard') returning id, id+id",
				Expected: []sql.Row{{1, 2}, {2, 4}, {3, 6}, {4, 8}},
			},
			{
				Query:    "insert into animals set id=1,name='Bear' returning id,name",
				Expected: []sql.Row{{1, "Bear"}},
			},
			{
				Query:    "insert into auto_pk (name) values ('Cat') returning pk,name",
				Expected: []sql.Row{{1, "Cat"}},
			},
			{
				Query:    "insert into auto_pk values (NULL, 'Dog'),(5, 'Fish'),(NULL, 'Horse') returning *",
				Expected: []sql.Row{{2, "Dog"}, {5, "Fish"}, {6, "Horse"}},
			},
			{
				Query:    "insert into auto_pk (name) select name from animals where id = 3 returning *",
				Expected: []sql.Row{{7, "Tiger"}},
			},
		},
	},
	{
		// https://github.com/dolthub/dolt/issues/9895
		Name:    "insert...returning works with after triggers",
		Dialect: "mysql", // actually mariadb
		SetUpScript: []string{
			"create table parent (id int not null auto_increment, primary key (id))",
			"create table child(parent_id int not null, version_id int not null auto_increment, primary key (version_id))",
			"insert into parent () values ()",
			"create trigger trg_child_after_insert after insert on child for each row update parent set id = (id + 1) where id = NEW.parent_id",
		},
		Assertions: []ScriptTestAssertion{
			{
				Query:    "insert into child (parent_id) values (1) returning version_id",
				Expected: []sql.Row{{1}},
			},
			{
				Query:    "select * from parent",
				Expected: []sql.Row{{2}},
			},
			{
				Query:    "insert into child (parent_id) values (2) returning version_id",
				Expected: []sql.Row{{2}},
			},
			{
				Query:    "select * from parent",
				Expected: []sql.Row{{3}},
			},
			{
				// https://github.com/dolthub/dolt/issues/9907
				Skip:  true,
				Query: "insert into child (parent_id) values ((select id from parent limit 1)) returning parent_id, version_id",
				// TODO: update to actual error
				ExpectedErr: nil,
			},
		},
	},
	{
		Name:    "insert...returning works with before triggers",
		Dialect: "mysql", // actually mariadb
		SetUpScript: []string{
			"create table parent (id int not null auto_increment, primary key (id))",
			"create table child(parent_id int not null, version_id int not null auto_increment, primary key (version_id))",
			"insert into parent () values ()",
			"create trigger trg_child_before_insert before insert on child for each row update parent set id = (id + 1) where id = NEW.parent_id",
		},
		Assertions: []ScriptTestAssertion{
			{
				Query:    "insert into child (parent_id) values (1) returning version_id",
				Expected: []sql.Row{{1}},
			},
			{
				Query:    "select * from parent",
				Expected: []sql.Row{{2}},
			},
			{
				Query:    "insert into child (parent_id) values (2) returning version_id",
				Expected: []sql.Row{{2}},
			},
			{
				Query:    "select * from parent",
				Expected: []sql.Row{{3}},
			},
			{
				//https://github.com/dolthub/dolt/issues/9907
				Skip:  true,
				Query: "insert into child (parent_id) values ((select id from parent limit 1)) returning version_id",
				// TODO: update to actual error
				ExpectedErr: nil,
			},
		},
	},
	{
		Name:    "inserting zero date",
		Dialect: "mysql",
		SetUpScript: []string{
			"create table t(d date)",
			"insert into t values ('0000-00-00')",
			"create table t2(d datetime)",
			"insert into t2 values ('0000-00-00')",
		},
		Assertions: []ScriptTestAssertion{
			{
				Query:    "select * from t",
				Expected: []sql.Row{{types.ZeroTime}},
			},
			{
				Query:    "select * from t2",
				Expected: []sql.Row{{types.ZeroTime}},
			},
		},
	},
	{
		Name:    "inserting DATETIMEs with warnings",
		Dialect: "mysql",
		SetUpScript: []string{
			"create table t (dt datetime(6))",
		},
		Assertions: []ScriptTestAssertion{
			{
				Query:       "insert into t values ('baddatetime');",
				ExpectedErr: sql.ErrIncorrectValue,
			},
			{
				Query:       "insert into t values ('2001-02-03abc');",
				ExpectedErr: sql.ErrInvalidValue,
			},
			{
				Query: "insert into t values ('2001-02-03 ');",
				Expected: []sql.Row{
					{types.OkResult{
						RowsAffected: 1,
					}}},
				ExpectedWarningsCount: 1,
				ExpectedWarning:       4096,
			},
			{
				Query: "insert ignore into t values ('   2002-03-04     ')",
				Expected: []sql.Row{
					{types.OkResult{
						RowsAffected: 1,
					}}},
				ExpectedWarningsCount: 1,
				ExpectedWarning:       4096,
			},
			{
				Query: "select cast(dt as char) from t order by dt",
				Expected: []sql.Row{
					{"2001-02-03 00:00:00.000000"},
					{"2002-03-04 00:00:00.000000"},
				},
			},
		},
	},
	{
		// https://github.com/dolthub/doltgresql/issues/4176
		// ON DUPLICATE KEY UPDATE is MySQL-only.
		Dialect: "mysql",
		Name:    "INSERT...ON DUPLICATE KEY UPDATE setting a NOT NULL column to NULL",
		SetUpScript: []string{
			"CREATE TABLE t (id INT PRIMARY KEY, v VARCHAR(10) NOT NULL, w INT NOT NULL, n INT);",
			"INSERT INTO t VALUES (1, 'a', 5, 5), (2, 'b', 6, 6);",
		},
		Assertions: []ScriptTestAssertion{
			{
				Query:       "INSERT INTO t VALUES (1, 'x', 0, 0) ON DUPLICATE KEY UPDATE v = NULL;",
				ExpectedErr: sql.ErrInsertIntoNonNullableProvidedNull,
			},
			{
				Query:       "INSERT INTO t VALUES (3, 'x', 0, 0), (1, 'x', 0, NULL) ON DUPLICATE KEY UPDATE w = VALUES(n);",
				ExpectedErr: sql.ErrInsertIntoNonNullableProvidedNull,
			},
			{
				Query:    "SELECT * FROM t ORDER BY id;",
				Expected: []sql.Row{{1, "a", 5, 5}, {2, "b", 6, 6}},
			},
			{
				Query:    "INSERT INTO t VALUES (2, 'x', 0, 0) ON DUPLICATE KEY UPDATE n = NULL;",
				Expected: []sql.Row{{types.NewOkResult(2)}},
			},
			{
				Query:                 "INSERT IGNORE INTO t VALUES (1, 'x', 0, 0) ON DUPLICATE KEY UPDATE v = NULL, w = NULL;",
				Expected:              []sql.Row{{types.NewOkResult(2)}},
				ExpectedWarningsCount: 2,
				ExpectedWarning:       mysql.ERBadNullError,
			},
			{
				Query:    "SELECT * FROM t ORDER BY id;",
				Expected: []sql.Row{{1, "", 0, 5}, {2, "b", 6, nil}},
			},
		},
	},
	{
		Dialect: "mysql",
		Name:    "non-strict INSERT...ON DUPLICATE KEY UPDATE setting an omitted NOT NULL column to NULL",
		SetUpScript: []string{
			"CREATE TABLE t (id INT PRIMARY KEY, v VARCHAR(10) NOT NULL);",
			"INSERT INTO t VALUES (1, 'a');",
			"SET @@session.sql_mode = '';",
		},
		Assertions: []ScriptTestAssertion{
			{
				Query:       "INSERT INTO t (id) VALUES (1) ON DUPLICATE KEY UPDATE v = NULL;",
				ExpectedErr: sql.ErrInsertIntoNonNullableProvidedNull,
			},
			{
				Query:    "SELECT * FROM t;",
				Expected: []sql.Row{{1, "a"}},
			},
		},
	},
	{
		Dialect: "mysql",
		Name:    "IGNORE does not allow NULL in a NOT NULL GEOMETRY column",
		SetUpScript: []string{
			"CREATE TABLE t (id INT PRIMARY KEY, g GEOMETRY NOT NULL);",
			"INSERT INTO t VALUES (1, POINT(1, 1));",
		},
		Assertions: []ScriptTestAssertion{
			{
				Query:       "INSERT IGNORE INTO t VALUES (1, POINT(2, 2)) ON DUPLICATE KEY UPDATE g = NULL;",
				ExpectedErr: sql.ErrNullNotIgnorable,
			},
			{
				Query:       "INSERT IGNORE INTO t VALUES (2, POINT(2, 2)), (3, NULL);",
				ExpectedErr: sql.ErrNullNotIgnorable,
			},
			{
				Query:       "UPDATE IGNORE t SET g = NULL;",
				ExpectedErr: sql.ErrNullNotIgnorable,
			},
			{
				Query:    "SELECT id, ST_AsText(g) FROM t;",
				Expected: []sql.Row{{1, "POINT(1 1)"}},
			},
		},
	},
	{
		// MySQL resolves explicit default in the order they appear
		// Tracking issue: https://github.com/dolthub/dolt/issues/13170
		Skip:    true,
		Dialect: "mysql",
		Name:    "default resolution order",
		SetUpScript: []string{
			"create table t (i int, j int default (i + 1));",
		},
		Assertions: []ScriptTestAssertion{
			{
				Query: "insert into t (j, i) values (default, 1)",
				Expected: []sql.Row{
					{types.NewOkResult(1)},
				},
			},
			{
				Query: "select * from t;",
				Expected: []sql.Row{
					{1, nil},
				},
			},
		},
	},
}

var InsertDuplicateKeyKeyless = []ScriptTest{
	{
		Name: "insert on duplicate key for keyless table",
		SetUpScript: []string{
			`create table t (i int unique, j varchar(128))`,
		},
		Assertions: []ScriptTestAssertion{
			{
				Query: `insert into t values (0, "first")`,
				Expected: []sql.Row{
					{types.NewOkResult(1)},
				},
			},
			{
				Query: `insert into t values (0, "second") on duplicate key update j = "third"`,
				Expected: []sql.Row{
					{types.NewOkResult(2)},
				},
			},
			{
				Query: `select i, j from t order by i`,
				Expected: []sql.Row{
					{0, "third"},
				},
			},
		},
	},
	{
		Name: "insert on duplicate key for keyless table multiple unique columns",
		SetUpScript: []string{
			`create table t (c1 int, c2 int, c3 int, unique key(c1,c2))`,
		},
		Assertions: []ScriptTestAssertion{
			{
				Query: `insert into t(c1, c2, c3) values (0, 0, 0) on duplicate key update c3 = 0`,
				Expected: []sql.Row{
					{types.NewOkResult(1)},
				},
			},
			{
				Query: `select c1, c2, c3 from t order by c1`,
				Expected: []sql.Row{
					{0, 0, 0},
				},
			},
			{
				Query: `insert into t(c1, c2, c3) values (0, 0, 1) on duplicate key update c3 = 0`,
				Expected: []sql.Row{
					{types.NewOkResult(0)},
				},
			},
			{
				Query: `select c1, c2, c3 from t order by c1`,
				Expected: []sql.Row{
					{0, 0, 0},
				},
			},
			{
				Query: `insert into t(c1, c2, c3) values (0, 0, 0) on duplicate key update c3 = 1`,
				Expected: []sql.Row{
					{types.NewOkResult(2)},
				},
			},
			{
				Query: `select c1, c2, c3 from t order by c1`,
				Expected: []sql.Row{
					{0, 0, 1},
				},
			},
		},
	},
	{
		Name: "insert on duplicate key for keyless tables with nulls",
		SetUpScript: []string{
			`create table t (c1 int, c2 int, c3 int, unique key(c1, c2))`,
		},
		Assertions: []ScriptTestAssertion{
			{
				Query: `insert into t(c1, c2, c3) values (0, null, 0) on duplicate key update c3 = 0`,
				Expected: []sql.Row{
					{types.NewOkResult(1)},
				},
			},
			{
				Query: `select c1, c2, c3 from t order by c1`,
				Expected: []sql.Row{
					{0, nil, 0},
				},
			},
			{
				Query: `insert into t(c1, c2, c3) values (0, null, 1) on duplicate key update c3 = 0`,
				Expected: []sql.Row{
					{types.NewOkResult(1)},
				},
			},
			{
				Query: `select c1, c2, c3 from t order by c1, c2, c3`,
				Expected: []sql.Row{
					{0, nil, 0},
					{0, nil, 1},
				},
			},
			{
				Query: `insert into t(c1, c2, c3) values (0, null, 0) on duplicate key update c3 = 1`,
				Expected: []sql.Row{
					{types.NewOkResult(1)},
				},
			},
			{
				Query: `select c1, c2, c3 from t order by c1, c2, c3`,
				Expected: []sql.Row{
					{0, nil, 0},
					{0, nil, 0},
					{0, nil, 1},
				},
			},
			{
				Query: `insert into t(c1, c2, c3) values (0, 0, 0) on duplicate key update c3 = null`,
				Expected: []sql.Row{
					{types.NewOkResult(1)},
				},
			},
			{
				Query: `select c1, c2, c3 from t order by c1, c2, c3`,
				Expected: []sql.Row{
					{0, nil, 0},
					{0, nil, 0},
					{0, nil, 1},
					{0, 0, 0},
				},
			},
			{
				Query: `insert into t(c1, c2, c3) values (0, 0, 0) on duplicate key update c3 = null`,
				Expected: []sql.Row{
					{types.NewOkResult(2)},
				},
			},
			{
				Query: `select c1, c2, c3 from t order by c1, c2, c3`,
				Expected: []sql.Row{
					{0, nil, 0},
					{0, nil, 0},
					{0, nil, 1},
					{0, 0, nil},
				},
			},
		},
	},
	{
		Name: "insert on duplicate key for keyless table mixed ordering",
		SetUpScript: []string{
			`create table t (c1 int, c2 int, c3 int, unique key(c2, c1))`,
		},
		Assertions: []ScriptTestAssertion{
			{
				Query: `insert into t(c1, c2, c3) values (0, 0, 0) on duplicate key update c3 = 0`,
				Expected: []sql.Row{
					{types.NewOkResult(1)},
				},
			},
			{
				Query: `select c1, c2, c3 from t order by c1`,
				Expected: []sql.Row{
					{0, 0, 0},
				},
			},
			{
				Query: `insert into t(c1, c2, c3) values (0, 0, 1) on duplicate key update c3 = 0`,
				Expected: []sql.Row{
					{types.NewOkResult(0)},
				},
			},
			{
				Query: `select c1, c2, c3 from t order by c1`,
				Expected: []sql.Row{
					{0, 0, 0},
				},
			},
			{
				Query: `insert into t(c1, c2, c3) values (0, 0, 0) on duplicate key update c3 = 1`,
				Expected: []sql.Row{
					{types.NewOkResult(2)},
				},
			},
			{
				Query: `select c1, c2, c3 from t order by c1`,
				Expected: []sql.Row{
					{0, 0, 1},
				},
			},
		},
	},
	{
		Name: "insert on duplicate key for keyless table multiple unique columns batched",
		SetUpScript: []string{
			`create table t (c1 int, c2 int, c3 int, unique key(c1,c2))`,
		},
		Assertions: []ScriptTestAssertion{
			{
				Query: `insert into t(c1, c2, c3) values (0, 0, 0), (0, 0, 0), (0, 0, 1), (0, 0, 1) on duplicate key update c3 = 1`,
				Expected: []sql.Row{
					{types.NewOkResult(3)},
				},
			},
			{
				Query: `select c1, c2, c3 from t order by c1, c2, c3`,
				Expected: []sql.Row{
					{0, 0, 1},
				},
			},
			{
				Query: `insert into t(c1, c2, c3) values (0, 0, 1), (0, 0, 2), (0, 0, 3), (0, 0, 4) on duplicate key update c3 = 100`,
				Expected: []sql.Row{
					{types.NewOkResult(2)},
				},
			},
			{
				Query: `select c1, c2, c3 from t order by c1, c2, c3`,
				Expected: []sql.Row{
					{0, 0, 100},
				},
			},
			{
				Query: `insert into t(c1, c2, c3) values (0, 0, 1), (0, 1, 1), (0, 2, 2), (0, 3, 3) on duplicate key update c3 = 200`,
				Expected: []sql.Row{
					{types.NewOkResult(5)},
				},
			},
			{
				Query: `select c1, c2, c3 from t order by c1, c2, c3`,
				Expected: []sql.Row{
					{0, 0, 200},
					{0, 1, 1},
					{0, 2, 2},
					{0, 3, 3},
				},
			},
		},
	},
	{
		// https://github.com/dolthub/dolt/issues/11389
		Name: "INSERT...ON DUPLICATE KEY UPDATE works with DEFAULT update value",
		// TODO: This test should work in Doltgres. Even though standard Postgres doesn't support
		//  ON DUPLICATE KEY UPDATE, it works in Doltgres. The problem is that Doltgres panics when DEFAULT is used
		//  inside an ON UPDATE KEY UPDATE clause
		//  https://github.com/dolthub/doltgresql/issues/3045
		Dialect: "mysql",
		SetUpScript: []string{
			"CREATE TABLE t(id INT PRIMARY KEY, a INT DEFAULT 1);",
			"INSERT INTO t VALUES (1, 5);",
		},
		Assertions: []ScriptTestAssertion{
			{
				Query:    "INSERT INTO t(id) VALUES (1) ON DUPLICATE KEY UPDATE a = DEFAULT;",
				Expected: []sql.Row{{types.NewOkResult(2)}},
			},
			{
				Query:    "SELECT * from t;",
				Expected: []sql.Row{{1, 1}},
			},
		},
	},
	{
		// REPLACE is MySQL-only.
		Dialect: "mysql",
		Name:    "replace conflicting secondary unique key",
		SetUpScript: []string{
			"CREATE TABLE r6 (a INT, b INT, c INT, UNIQUE(a), UNIQUE(b))",
			"INSERT INTO r6 VALUES (1,1,1)",
		},
		Assertions: []ScriptTestAssertion{
			{Query: "REPLACE INTO r6 VALUES (2,1,1)", Expected: []sql.Row{{types.NewOkResult(2)}}},
			{Query: "SELECT * FROM r6", Expected: []sql.Row{{2, 1, 1}}},
			{Query: "SELECT * FROM r6 FORCE INDEX(a) WHERE a = 2", Expected: []sql.Row{{2, 1, 1}}},
			{Query: "SELECT * FROM r6 FORCE INDEX(a) WHERE a = 1", Expected: []sql.Row{}},
			{Query: "SELECT * FROM r6 FORCE INDEX(b) WHERE b = 1", Expected: []sql.Row{{2, 1, 1}}},
			{Query: "REPLACE INTO r6 VALUES (2,1,1)", Expected: []sql.Row{{types.NewOkResult(2)}}},
			{Query: "SELECT * FROM r6", Expected: []sql.Row{{2, 1, 1}}},
		},
	},
	{
		// MySQL REPLACE can delete multiple conflicting rows.
		Dialect: "mysql",
		Name:    "replace conflicts with different rows",
		SetUpScript: []string{
			"CREATE TABLE t (a INT, b INT, c INT, UNIQUE(a), UNIQUE(b))",
			"INSERT INTO t VALUES (1,1,1),(2,2,2)",
		},
		Assertions: []ScriptTestAssertion{
			// TODO: The affected-row count for multiple conflicts is a separate MySQL compatibility issue
			{Query: "REPLACE INTO t VALUES (1,2,3)", SkipResultsCheck: true},
			{Query: "SELECT * FROM t", Expected: []sql.Row{{1, 2, 3}}},
			{Query: "SELECT * FROM t FORCE INDEX(a) WHERE a IN (1,2)", Expected: []sql.Row{{1, 2, 3}}},
			{Query: "SELECT * FROM t FORCE INDEX(b) WHERE b IN (1,2)", Expected: []sql.Row{{1, 2, 3}}},
		},
	},
	{
		// REPLACE and DELETE LIMIT are MySQL-only.
		Dialect: "mysql",
		Name:    "nullable unique keys and nonunique cardinality",
		SetUpScript: []string{
			"CREATE TABLE t (a INT, b INT, c INT, UNIQUE(a), UNIQUE(b), KEY c_idx(c))",
			"INSERT INTO t VALUES (NULL,1,1),(NULL,NULL,1)",
		},
		Assertions: []ScriptTestAssertion{
			{Query: "REPLACE INTO t VALUES (2,1,1),(NULL,NULL,1),(NULL,NULL,1)", Expected: []sql.Row{{types.NewOkResult(4)}}},
			{Query: "SELECT * FROM t ORDER BY a,b,c", Expected: []sql.Row{{nil, nil, 1}, {nil, nil, 1}, {nil, nil, 1}, {2, 1, 1}}},
			{Query: "SELECT * FROM t FORCE INDEX(c_idx) WHERE c = 1 ORDER BY a,b,c", Expected: []sql.Row{{nil, nil, 1}, {nil, nil, 1}, {nil, nil, 1}, {2, 1, 1}}},
			{Query: "DELETE FROM t WHERE a IS NULL LIMIT 1", Expected: []sql.Row{{types.NewOkResult(1)}}},
			{Query: "SELECT * FROM t FORCE INDEX(c_idx) WHERE c = 1 ORDER BY a,b,c", Expected: []sql.Row{{nil, nil, 1}, {nil, nil, 1}, {2, 1, 1}}},
		},
	},
	{
		// ON DUPLICATE KEY UPDATE is MySQL-only.
		Dialect: "mysql",
		Name:    "on duplicate key update does not publish rejected index entries",
		SetUpScript: []string{
			"CREATE TABLE t (a INT, b INT, c INT, UNIQUE(a), UNIQUE(b))",
			"INSERT INTO t VALUES (1,1,1)",
		},
		Assertions: []ScriptTestAssertion{
			{Query: "INSERT INTO t VALUES (2,1,2) ON DUPLICATE KEY UPDATE c = c + 1", SkipResultsCheck: true},
			{Query: "INSERT INTO t VALUES (2,2,3)", Expected: []sql.Row{{types.NewOkResult(1)}}},
			{Query: "SELECT * FROM t ORDER BY a", Expected: []sql.Row{{1, 1, 2}, {2, 2, 3}}},
			{Query: "SELECT * FROM t FORCE INDEX(a) WHERE a = 2", Expected: []sql.Row{{2, 2, 3}}},
			{Query: "SELECT * FROM t FORCE INDEX(b) WHERE b = 1", Expected: []sql.Row{{1, 1, 2}}},
		},
	},
	{
		Name: "update retains unique key checks",
		SetUpScript: []string{
			"CREATE TABLE t (a INT, b INT, c INT, UNIQUE(a), UNIQUE(b))",
			"INSERT INTO t VALUES (1,1,1),(2,2,2)",
		},
		Assertions: []ScriptTestAssertion{
			{Query: "UPDATE t SET a = 3, b = 1 WHERE a = 2", ExpectedErr: sql.ErrUniqueKeyViolation},
			{Query: "SELECT * FROM t ORDER BY a", Expected: []sql.Row{{1, 1, 1}, {2, 2, 2}}},
			{Query: "UPDATE t SET a = 3, b = 3 WHERE a = 2", SkipResultsCheck: true},
			{Query: "SELECT * FROM t ORDER BY a", Expected: []sql.Row{{1, 1, 1}, {3, 3, 2}}},
			{Dialect: "mysql", Query: "SELECT * FROM t FORCE INDEX(a) WHERE a = 3", Expected: []sql.Row{{3, 3, 2}}},
			{Dialect: "mysql", Query: "SELECT * FROM t FORCE INDEX(b) WHERE b = 3", Expected: []sql.Row{{3, 3, 2}}},
		},
	},
	{
		Name: "multirow duplicate rolls back every index",
		SetUpScript: []string{
			"CREATE TABLE t (a INT, b INT, c INT, UNIQUE(a), UNIQUE(b))",
			"INSERT INTO t VALUES (1,1,1)",
		},
		Assertions: []ScriptTestAssertion{
			{Query: "INSERT INTO t VALUES (2,2,2),(3,1,3)", ExpectedErr: sql.ErrUniqueKeyViolation},
			{Query: "SELECT * FROM t", Expected: []sql.Row{{1, 1, 1}}},
			{Query: "INSERT INTO t VALUES (2,2,2)", Expected: []sql.Row{{types.NewOkResult(1)}}},
			{Query: "SELECT * FROM t ORDER BY a", Expected: []sql.Row{{1, 1, 1}, {2, 2, 2}}},
			{Dialect: "mysql", Query: "SELECT * FROM t FORCE INDEX(a) WHERE a >= 1 ORDER BY a", Expected: []sql.Row{{1, 1, 1}, {2, 2, 2}}},
			{Dialect: "mysql", Query: "SELECT * FROM t FORCE INDEX(b) WHERE b >= 1 ORDER BY b", Expected: []sql.Row{{1, 1, 1}, {2, 2, 2}}},
		},
	},
	{
		// REPLACE and prefix-index syntax are MySQL-only.
		Dialect: "mysql",
		Name:    "replace composite and prefix unique keys",
		SetUpScript: []string{
			"CREATE TABLE t (a INT, b INT, c VARCHAR(10), UNIQUE ab(a,b), UNIQUE c_prefix(c(2)))",
			"INSERT INTO t VALUES (1,1,'aaaa')",
		},
		Assertions: []ScriptTestAssertion{
			{Query: "REPLACE INTO t VALUES (2,2,'aabb')", Expected: []sql.Row{{types.NewOkResult(2)}}},
			{Query: "SELECT * FROM t", Expected: []sql.Row{{2, 2, "aabb"}}},
			{Query: "SELECT * FROM t FORCE INDEX(ab) WHERE a = 2 AND b = 2", Expected: []sql.Row{{2, 2, "aabb"}}},
			{Query: "SELECT * FROM t FORCE INDEX(c_prefix) WHERE c LIKE 'aa%'", Expected: []sql.Row{{2, 2, "aabb"}}},
		},
	},
	{
		// PostgreSQL does not support REPLACE or indexes on virtual generated columns.
		Dialect: "mysql",
		Name:    "replace and ignore reuse virtual unique keys",
		SetUpScript: []string{
			"CREATE TABLE t (a INT, b INT, v INT AS (b + 100) VIRTUAL, UNIQUE(a), UNIQUE(v))",
			"INSERT INTO t (a,b) VALUES (1,1)",
		},
		Assertions: []ScriptTestAssertion{
			{Query: "REPLACE INTO t (a,b) VALUES (2,1)", Expected: []sql.Row{{types.NewOkResult(2)}}},
			{Query: "SELECT * FROM t", Expected: []sql.Row{{2, 1, 101}}},
			{Query: "SELECT * FROM t FORCE INDEX(a) WHERE a = 2", Expected: []sql.Row{{2, 1, 101}}},
			{Query: "SELECT * FROM t FORCE INDEX(v) WHERE v = 101", Expected: []sql.Row{{2, 1, 101}}},
			{Query: "INSERT IGNORE INTO t (a,b) VALUES (3,1),(3,3)", SkipResultsCheck: true},
			{Query: "SELECT * FROM t ORDER BY a", Expected: []sql.Row{{2, 1, 101}, {3, 3, 103}}},
			{Query: "UPDATE t SET b = 2 WHERE a = 3", SkipResultsCheck: true},
			{Query: "SELECT * FROM t FORCE INDEX(v) WHERE v >= 100 ORDER BY a", Expected: []sql.Row{{2, 1, 101}, {3, 2, 102}}},
		},
	},
}

var InsertErrorTests = []GenericErrorQueryTest{
	{
		Name:  "try to insert empty into col without default value",
		Query: "INSERT INTO mytable VALUES ();",
	},
	{
		Name:  "try to insert empty into col without default value",
		Query: "INSERT INTO mytable () VALUES ();",
	},
	{
		Name:  "too few values",
		Query: "INSERT INTO mytable (s, i) VALUES ('x');",
	},
	{
		Name:  "too many values one column",
		Query: "INSERT INTO mytable (s) VALUES ('x', 999);",
	},
	{
		Name:  "missing binding",
		Query: "INSERT INTO mytable (s) VALUES (?);",
	},
	{
		Name:  "too many values two columns",
		Query: "INSERT INTO mytable (i, s) VALUES (999, 'x', 'y');",
	},
	{
		Name:  "too few values no columns specified",
		Query: "INSERT INTO mytable VALUES (999);",
	},
	{
		Name:  "too many values no columns specified",
		Query: "INSERT INTO mytable VALUES (999, 'x', 'y');",
	},
	{
		Name:  "non-existent column values",
		Query: "INSERT INTO mytable (i, s, z) VALUES (999, 'x', 999);",
	},
	{
		Name:  "non-existent column set",
		Query: "INSERT INTO mytable SET i = 999, s = 'x', z = 999;",
	},
	{
		Name:  "duplicate column",
		Query: "INSERT INTO mytable (i, s, s) VALUES (999, 'x', 'x');",
	},
	{
		Name:  "duplicate column set",
		Query: "INSERT INTO mytable SET i = 999, s = 'y', s = 'y';",
	},
	{
		Name:  "null given to non-nullable",
		Query: "INSERT INTO mytable (i, s) VALUES (null, 'y');",
	},
	{
		Name:  "incompatible types",
		Query: "INSERT INTO mytable (i, s) select * FROM othertable",
	},
	{
		Name:  "column count mismatch in select",
		Query: "INSERT INTO mytable (i) select * FROM othertable",
	},
	{
		Name:  "column count mismatch in select",
		Query: "INSERT INTO mytable select s FROM othertable",
	},
	{
		Name:  "column count mismatch in join select",
		Query: "INSERT INTO mytable (s,i) SELECT * FROM othertable o JOIN mytable m ON m.i=o.i2",
	},
	{
		Name:  "duplicate key",
		Query: "INSERT INTO mytable (i,s) values (1, 'hello')",
	},
	{
		Name:  "duplicate keys",
		Query: "INSERT INTO mytable SELECT * from mytable",
	},
	{
		Name:  "bad column in on duplicate key update clause",
		Query: "INSERT INTO mytable values (10, 'b') ON DUPLICATE KEY UPDATE notExist = 1",
	},
}

var InsertErrorScripts = []ScriptTest{
	{
		Name: "try inserting string that is too long",
		SetUpScript: []string{
			"create table bad (s varchar(9))",
		},
		Query:       "insert into bad values ('1234567890')",
		ExpectedErr: sql.ErrDataTooLongForColumn,
	},
	{
		Name: "try inserting varbinary larger than max limit",
		SetUpScript: []string{
			"create table bad (vb varbinary(65535))",
		},
		Query:       "insert into bad values (repeat('0', 65536))",
		ExpectedErr: sql.ErrDataTooLongForColumn,
	},
	{
		Name: "try inserting incorrect datetime value",
		SetUpScript: []string{
			"create table t (d datetime)",
		},
		Query:       "insert into t values ('2020-01-01 a')",
		ExpectedErr: sql.ErrInvalidValue,
	},
	{
		Name: "try inserting incorrect date value",
		SetUpScript: []string{
			"create table t (d date)",
		},
		Query:       "insert into t values ('2020-01-01 a')",
		ExpectedErr: sql.ErrInvalidValue,
	},
	{
		// https://github.com/dolthub/go-mysql-server/pull/4114
		// https://github.com/dolthub/dolt/issues/2173
		Name:    "data too long on insert",
		Dialect: "mysql",
		SetUpScript: []string{
			"CREATE TABLE s (id INT PRIMARY KEY, v VARCHAR(2), c CHAR(2), b BINARY(2), vb VARBINARY(2), tt TINYTEXT, tb TINYBLOB)",
			"INSERT INTO s VALUES (1, 'ok', 'ok', 'ok', 'ok', 'ok', 'ok'), (2, 'ok', 'ok', 'ok', 'ok', 'ok', 'ok')",
		},
		Assertions: []ScriptTestAssertion{
			{
				Query:          "INSERT INTO s (id, v) VALUES (3, 'long')",
				ExpectedErr:    sql.ErrDataTooLongForColumn,
				ExpectedErrStr: "Data too long for column 'v' at row 1",
			},
			{
				Query:          "INSERT INTO s (id, v) VALUES (3, 'ok'), (4, 'long')",
				ExpectedErr:    sql.ErrDataTooLongForColumn,
				ExpectedErrStr: "Data too long for column 'v' at row 2",
			},
			{
				Query:          "INSERT INTO s (id, v) SELECT 3, 'long'",
				ExpectedErr:    sql.ErrDataTooLongForColumn,
				ExpectedErrStr: "Data too long for column 'v' at row 1",
			},
			{
				Query:          "INSERT INTO s (id, v) VALUES (1, 'ok') ON DUPLICATE KEY UPDATE v = 'long'",
				ExpectedErr:    sql.ErrDataTooLongForColumn,
				ExpectedErrStr: "Data too long for column 'v' at row 1",
			},
			{
				Query:          "INSERT INTO s (id, v) VALUES (1, 'ok'), (2, 'ok') ON DUPLICATE KEY UPDATE v = CASE WHEN id = 2 THEN 'long' ELSE 'ok' END",
				ExpectedErr:    sql.ErrDataTooLongForColumn,
				ExpectedErrStr: "Data too long for column 'v' at row 2",
			},
			{
				Query:          "INSERT INTO s (id, v) VALUES (3, 'é日a')",
				ExpectedErr:    sql.ErrDataTooLongForColumn,
				ExpectedErrStr: "Data too long for column 'v' at row 1",
			},
			{
				Query:          "INSERT INTO s (id, c) VALUES (3, 'long')",
				ExpectedErr:    sql.ErrDataTooLongForColumn,
				ExpectedErrStr: "Data too long for column 'c' at row 1",
			},
			{
				Query:          "INSERT INTO s (id, b) VALUES (3, 'long')",
				ExpectedErr:    sql.ErrDataTooLongForColumn,
				ExpectedErrStr: "Data too long for column 'b' at row 1",
			},
			{
				Query:          "INSERT INTO s (id, vb) VALUES (3, 'long')",
				ExpectedErr:    sql.ErrDataTooLongForColumn,
				ExpectedErrStr: "Data too long for column 'vb' at row 1",
			},
			{
				Query:          "INSERT INTO s (id, tt) VALUES (3, REPEAT('a', 256))",
				ExpectedErr:    sql.ErrDataTooLongForColumn,
				ExpectedErrStr: "Data too long for column 'tt' at row 1",
			},
			{
				Query:          "INSERT INTO s (id, tb) VALUES (3, REPEAT('a', 256))",
				ExpectedErr:    sql.ErrDataTooLongForColumn,
				ExpectedErrStr: "Data too long for column 'tb' at row 1",
			},
		},
	},
}

var InsertBrokenScripts = []ScriptTest{
	// TODO: Condense all of our casting logic into a single error.
	{
		Name:    "Test that INSERT IGNORE assigns the closest dataype correctly",
		Dialect: "mysql",
		SetUpScript: []string{
			"CREATE TABLE x (pk int primary key, c1 varchar(20) NOT NULL);",
			`INSERT IGNORE INTO x VALUES (1, "one"), (2, TRUE), (3, "three")`,
			"CREATE TABLE y (pk int primary key, c1 int NOT NULL);",
			`INSERT IGNORE INTO y VALUES (1, 1), (2, "two"), (3,3);`,
		},
		Assertions: []ScriptTestAssertion{
			{
				Query: "SELECT * FROM x",
				Expected: []sql.Row{
					{1, "one"}, {2, 1}, {3, "three"},
				},
			},
			{
				Query: "SELECT * FROM y",
				Expected: []sql.Row{
					{1, 1}, {2, 0}, {3, 3},
				},
			},
			{
				Query: `INSERT IGNORE INTO y VALUES (4, "four")`,
				Expected: []sql.Row{
					{types.OkResult{RowsAffected: 1}},
				},
				ExpectedWarningsCount: 1,
				ExpectedWarning:       mysql.ERTruncatedWrongValueForField,
			},
		},
	},
	{
		// https://github.com/dolthub/dolt/issues/8617
		Name: "INSERT INTO with ENUM NOT NULL",
		SetUpScript: []string{
			"CREATE TABLE test (pk BIGINT PRIMARY KEY NOT NULL, v1 ENUM('a','b','c') NOT NULL);",
		},
		Assertions: []ScriptTestAssertion{
			{
				Query:    "INSERT INTO test (pk) VALUES (1);",
				Expected: []sql.Row{{types.NewOkResult(1)}},
			},
			{
				Query:    "select * from t2;",
				Expected: []sql.Row{{1, "a"}},
			},
		},
	},
}
