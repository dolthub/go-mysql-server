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
	"time"

	"github.com/dolthub/vitess/go/sqltypes"

	"github.com/dolthub/go-mysql-server/sql"
	"github.com/dolthub/go-mysql-server/sql/types"
)

var CreateTableQueries = []WriteQueryTest{
	{
		WriteQuery:          `create table tableWithComment (pk int) COMMENT 'Table Comments Work!'`,
		ExpectedWriteResult: []sql.Row{{types.NewOkResult(0)}},
		SelectQuery:         "SHOW CREATE TABLE tableWithComment",
		ExpectedSelect:      []sql.Row{{"tableWithComment", "CREATE TABLE `tableWithComment` (\n  `pk` int\n) ENGINE=InnoDB DEFAULT CHARSET=utf8mb4 COLLATE=utf8mb4_0900_bin COMMENT='Table Comments Work!'"}},
	},
	{
		WriteQuery:          `create table tableWithComment (pk int) COMMENT='Table Comments=Still Work'`,
		ExpectedWriteResult: []sql.Row{{types.NewOkResult(0)}},
		SelectQuery:         "SHOW CREATE TABLE tableWithComment",
		ExpectedSelect:      []sql.Row{{"tableWithComment", "CREATE TABLE `tableWithComment` (\n  `pk` int\n) ENGINE=InnoDB DEFAULT CHARSET=utf8mb4 COLLATE=utf8mb4_0900_bin COMMENT='Table Comments=Still Work'"}},
	},
	{
		// See https://github.com/dolthub/dolt/issues/11163
		WriteQuery:          `create table tableWithComment (id int not null, r varchar(8) not null, primary key (r, id)) COMMENT='c'`,
		ExpectedWriteResult: []sql.Row{{types.NewOkResult(0)}},
		SelectQuery:         "SHOW CREATE TABLE tableWithComment",
		ExpectedSelect:      []sql.Row{{"tableWithComment", "CREATE TABLE `tableWithComment` (\n  `id` int NOT NULL,\n  `r` varchar(8) NOT NULL,\n  PRIMARY KEY (`r`,`id`)\n) ENGINE=InnoDB DEFAULT CHARSET=utf8mb4 COLLATE=utf8mb4_0900_bin COMMENT='c'"}},
	},
	{
		// See https://github.com/dolthub/dolt/issues/11163
		WriteQuery:          `create table tableWithComment (id int not null, v int, primary key (id), key k (v)) COMMENT='c'`,
		ExpectedWriteResult: []sql.Row{{types.NewOkResult(0)}},
		SelectQuery:         "SHOW CREATE TABLE tableWithComment",
		ExpectedSelect:      []sql.Row{{"tableWithComment", "CREATE TABLE `tableWithComment` (\n  `id` int NOT NULL,\n  `v` int,\n  PRIMARY KEY (`id`),\n  KEY `k` (`v`)\n) ENGINE=InnoDB DEFAULT CHARSET=utf8mb4 COLLATE=utf8mb4_0900_bin COMMENT='c'"}},
	},
	{
		// See https://github.com/dolthub/dolt/issues/11163
		WriteQuery:          `create table tableWithComment (id int not null, primary key (id)) DEFAULT CHARSET=utf8mb4 COLLATE=utf8mb4_bin COMMENT='c'`,
		ExpectedWriteResult: []sql.Row{{types.NewOkResult(0)}},
		SelectQuery:         "SHOW CREATE TABLE tableWithComment",
		ExpectedSelect:      []sql.Row{{"tableWithComment", "CREATE TABLE `tableWithComment` (\n  `id` int NOT NULL,\n  PRIMARY KEY (`id`)\n) ENGINE=InnoDB DEFAULT CHARSET=utf8mb4 COLLATE=utf8mb4_bin COMMENT='c'"}},
	},
	{
		WriteQuery:          `create table tableWithComment (pk int) COMMENT "~!@ #$ %^ &* ()"`,
		ExpectedWriteResult: []sql.Row{{types.NewOkResult(0)}},
		SelectQuery:         "SHOW CREATE TABLE tableWithComment",
		ExpectedSelect:      []sql.Row{{"tableWithComment", "CREATE TABLE `tableWithComment` (\n  `pk` int\n) ENGINE=InnoDB DEFAULT CHARSET=utf8mb4 COLLATE=utf8mb4_0900_bin COMMENT='~!@ #$ %^ &* ()'"}},
	},
	{
		WriteQuery:          `create table tableWithComment (pk int) COMMENT "'"`,
		ExpectedWriteResult: []sql.Row{{types.NewOkResult(0)}},
		SelectQuery:         "SHOW CREATE TABLE tableWithComment",
		ExpectedSelect:      []sql.Row{{"tableWithComment", "CREATE TABLE `tableWithComment` (\n  `pk` int\n) ENGINE=InnoDB DEFAULT CHARSET=utf8mb4 COLLATE=utf8mb4_0900_bin COMMENT=''''"}},
	},
	{
		WriteQuery:          `create table tableWithComment (pk int) COMMENT "\'"`,
		ExpectedWriteResult: []sql.Row{{types.NewOkResult(0)}},
		SelectQuery:         "SHOW CREATE TABLE tableWithComment",
		ExpectedSelect:      []sql.Row{{"tableWithComment", "CREATE TABLE `tableWithComment` (\n  `pk` int\n) ENGINE=InnoDB DEFAULT CHARSET=utf8mb4 COLLATE=utf8mb4_0900_bin COMMENT=''''"}},
	},
	{
		WriteQuery:          `create table tableWithComment (pk int) COMMENT "newline \n | return \r | backslash \\ | NUL \0 \x00 | ctrlz \Z \x1A"`,
		ExpectedWriteResult: []sql.Row{{types.NewOkResult(0)}},
		SelectQuery:         "SHOW CREATE TABLE tableWithComment",
		ExpectedSelect:      []sql.Row{{"tableWithComment", "CREATE TABLE `tableWithComment` (\n  `pk` int\n) ENGINE=InnoDB DEFAULT CHARSET=utf8mb4 COLLATE=utf8mb4_0900_bin COMMENT='newline \\n | return \\r | backslash \\\\ | NUL \\0 x00 | ctrlz \x1A x1A'"}},
	},
	{
		WriteQuery:          `create table tableWithComment (pk int) COMMENT "ctrlz \Z \x1A \\Z \\\Z"`,
		ExpectedWriteResult: []sql.Row{{types.NewOkResult(0)}},
		SelectQuery:         "SHOW CREATE TABLE tableWithComment",
		ExpectedSelect:      []sql.Row{{"tableWithComment", "CREATE TABLE `tableWithComment` (\n  `pk` int\n) ENGINE=InnoDB DEFAULT CHARSET=utf8mb4 COLLATE=utf8mb4_0900_bin COMMENT='ctrlz \x1A x1A \\\\Z \\\\\x1A'"}},
	},
	{
		WriteQuery:          `create table tableWithColumnComment (pk int COMMENT "'")`,
		ExpectedWriteResult: []sql.Row{{types.NewOkResult(0)}},
		SelectQuery:         "SHOW CREATE TABLE tableWithColumnComment",
		ExpectedSelect:      []sql.Row{{"tableWithColumnComment", "CREATE TABLE `tableWithColumnComment` (\n  `pk` int COMMENT ''''\n) ENGINE=InnoDB DEFAULT CHARSET=utf8mb4 COLLATE=utf8mb4_0900_bin"}},
	},
	{
		WriteQuery:          `create table tableWithColumnComment (pk int COMMENT "\'")`,
		ExpectedWriteResult: []sql.Row{{types.NewOkResult(0)}},
		SelectQuery:         "SHOW CREATE TABLE tableWithColumnComment",
		ExpectedSelect:      []sql.Row{{"tableWithColumnComment", "CREATE TABLE `tableWithColumnComment` (\n  `pk` int COMMENT ''''\n) ENGINE=InnoDB DEFAULT CHARSET=utf8mb4 COLLATE=utf8mb4_0900_bin"}},
	},
	{
		WriteQuery:          `create table tableWithColumnComment (pk int COMMENT "newline \n | return \r | backslash \\ | NUL \0 \x00 | ctrlz \Z \x1A")`,
		ExpectedWriteResult: []sql.Row{{types.NewOkResult(0)}},
		SelectQuery:         "SHOW CREATE TABLE tableWithColumnComment",
		ExpectedSelect:      []sql.Row{{"tableWithColumnComment", "CREATE TABLE `tableWithColumnComment` (\n  `pk` int COMMENT 'newline \\n | return \\r | backslash \\\\ | NUL \\0 x00 | ctrlz \x1A x1A'\n) ENGINE=InnoDB DEFAULT CHARSET=utf8mb4 COLLATE=utf8mb4_0900_bin"}},
	},
	{
		WriteQuery:          `create table floattypedefs (a float(10), b float(10, 2), c double(10, 2))`,
		ExpectedWriteResult: []sql.Row{{types.NewOkResult(0)}},
		SelectQuery:         "SHOW CREATE TABLE floattypedefs",
		ExpectedSelect:      []sql.Row{{"floattypedefs", "CREATE TABLE `floattypedefs` (\n  `a` float,\n  `b` float,\n  `c` double\n) ENGINE=InnoDB DEFAULT CHARSET=utf8mb4 COLLATE=utf8mb4_0900_bin"}},
	},
	{
		WriteQuery:          `CREATE TABLE t1 (a INTEGER, b TEXT, c DATE, d TIMESTAMP, e VARCHAR(20), f BLOB NOT NULL, b1 BOOL, b2 BOOLEAN NOT NULL, g DATETIME, h CHAR(40))`,
		ExpectedWriteResult: []sql.Row{{types.NewOkResult(0)}},
		SelectQuery:         "SHOW CREATE TABLE t1",
		ExpectedSelect:      []sql.Row{{"t1", "CREATE TABLE `t1` (\n  `a` int,\n  `b` text,\n  `c` date,\n  `d` timestamp,\n  `e` varchar(20),\n  `f` blob NOT NULL,\n  `b1` tinyint(1),\n  `b2` tinyint(1) NOT NULL,\n  `g` datetime,\n  `h` char(40)\n) ENGINE=InnoDB DEFAULT CHARSET=utf8mb4 COLLATE=utf8mb4_0900_bin"}},
	},
	{
		WriteQuery:          `CREATE TABLE t1 (a INTEGER NOT NULL PRIMARY KEY, b VARCHAR(10) NOT NULL)`,
		ExpectedWriteResult: []sql.Row{{types.NewOkResult(0)}},
		SelectQuery:         "SHOW CREATE TABLE t1",
		ExpectedSelect:      []sql.Row{{"t1", "CREATE TABLE `t1` (\n  `a` int NOT NULL,\n  `b` varchar(10) NOT NULL,\n  PRIMARY KEY (`a`)\n) ENGINE=InnoDB DEFAULT CHARSET=utf8mb4 COLLATE=utf8mb4_0900_bin"}},
	},
	{
		WriteQuery:          `CREATE TABLE t1 (a INTEGER, b TEXT NOT NULL COMMENT 'comment', c bool, primary key (a))`,
		ExpectedWriteResult: []sql.Row{{types.NewOkResult(0)}},
		SelectQuery:         "SHOW CREATE TABLE t1",
		ExpectedSelect:      []sql.Row{{"t1", "CREATE TABLE `t1` (\n  `a` int NOT NULL,\n  `b` text NOT NULL COMMENT 'comment',\n  `c` tinyint(1),\n  PRIMARY KEY (`a`)\n) ENGINE=InnoDB DEFAULT CHARSET=utf8mb4 COLLATE=utf8mb4_0900_bin"}},
	},
	{
		WriteQuery:          `CREATE TABLE t1 (a INTEGER, create_time timestamp(6) NOT NULL DEFAULT NOW(6), primary key (a))`,
		ExpectedWriteResult: []sql.Row{{types.NewOkResult(0)}},
		SelectQuery:         "SHOW CREATE TABLE t1",
		ExpectedSelect:      []sql.Row{{"t1", "CREATE TABLE `t1` (\n  `a` int NOT NULL,\n  `create_time` timestamp(6) NOT NULL DEFAULT CURRENT_TIMESTAMP(6),\n  PRIMARY KEY (`a`)\n) ENGINE=InnoDB DEFAULT CHARSET=utf8mb4 COLLATE=utf8mb4_0900_bin"}},
	},
	{
		WriteQuery:          `CREATE TABLE t1 LIKE mytable`,
		ExpectedWriteResult: []sql.Row{{types.NewOkResult(0)}},
		SelectQuery:         "SHOW CREATE TABLE t1",
		ExpectedSelect:      []sql.Row{{"t1", "CREATE TABLE `t1` (\n  `i` bigint NOT NULL,\n  `s` varchar(20) NOT NULL COMMENT 'column s',\n  PRIMARY KEY (`i`),\n  KEY `idx_si` (`s`,`i`),\n  KEY `mytable_i_s` (`i`,`s`),\n  UNIQUE KEY `mytable_s` (`s`)\n) ENGINE=InnoDB DEFAULT CHARSET=utf8mb4 COLLATE=utf8mb4_0900_bin"}},
	},
	{
		WriteQuery: `CREATE TABLE t1 (
			pk bigint primary key,
			v1 bigint default (2) comment 'hi there',
			index idx_v1 (v1) comment 'index here'
			)`,
		ExpectedWriteResult: []sql.Row{{types.NewOkResult(0)}},
		SelectQuery:         "SHOW CREATE TABLE t1",
		ExpectedSelect:      []sql.Row{{"t1", "CREATE TABLE `t1` (\n  `pk` bigint NOT NULL,\n  `v1` bigint DEFAULT (2) COMMENT 'hi there',\n  PRIMARY KEY (`pk`),\n  KEY `idx_v1` (`v1`) COMMENT 'index here'\n) ENGINE=InnoDB DEFAULT CHARSET=utf8mb4 COLLATE=utf8mb4_0900_bin"}},
	},
	{
		WriteQuery:          `CREATE TABLE t1 (pk bigint primary key, v1 bigint, index idx_v1 (v1) comment 'it''s \\ "here"')`,
		ExpectedWriteResult: []sql.Row{{types.NewOkResult(0)}},
		SelectQuery:         "SHOW CREATE TABLE t1",
		ExpectedSelect:      []sql.Row{{"t1", "CREATE TABLE `t1` (\n  `pk` bigint NOT NULL,\n  `v1` bigint,\n  PRIMARY KEY (`pk`),\n  KEY `idx_v1` (`v1`) COMMENT 'it''s \\\\ \\\"here\\\"'\n) ENGINE=InnoDB DEFAULT CHARSET=utf8mb4 COLLATE=utf8mb4_0900_bin"}},
	},
	{
		WriteQuery:          `create table t1 like foo.othertable`,
		ExpectedWriteResult: []sql.Row{{types.NewOkResult(0)}},
		SelectQuery:         "SHOW CREATE TABLE t1",
		ExpectedSelect:      []sql.Row{{"t1", "CREATE TABLE `t1` (\n  `text` varchar(20) NOT NULL,\n  `number` mediumint,\n  PRIMARY KEY (`text`)\n) ENGINE=InnoDB DEFAULT CHARSET=utf8mb4 COLLATE=utf8mb4_0900_bin"}},
	},
	{
		WriteQuery:          `CREATE TABLE t1 (a INTEGER NOT NULL PRIMARY KEY, b VARCHAR(10) UNIQUE)`,
		ExpectedWriteResult: []sql.Row{{types.NewOkResult(0)}},
		SelectQuery:         "SHOW CREATE TABLE t1",
		ExpectedSelect:      []sql.Row{{"t1", "CREATE TABLE `t1` (\n  `a` int NOT NULL,\n  `b` varchar(10),\n  PRIMARY KEY (`a`),\n  UNIQUE KEY `b` (`b`)\n) ENGINE=InnoDB DEFAULT CHARSET=utf8mb4 COLLATE=utf8mb4_0900_bin"}},
	},
	{
		WriteQuery:          `CREATE TABLE t1 (a INTEGER NOT NULL PRIMARY KEY, b VARCHAR(10) UNIQUE KEY)`,
		ExpectedWriteResult: []sql.Row{{types.NewOkResult(0)}},
		SelectQuery:         "SHOW CREATE TABLE t1",
		ExpectedSelect:      []sql.Row{{"t1", "CREATE TABLE `t1` (\n  `a` int NOT NULL,\n  `b` varchar(10),\n  PRIMARY KEY (`a`),\n  UNIQUE KEY `b` (`b`)\n) ENGINE=InnoDB DEFAULT CHARSET=utf8mb4 COLLATE=utf8mb4_0900_bin"}},
	},
	{
		WriteQuery:          `CREATE TABLE t1 SELECT * from mytable`,
		ExpectedWriteResult: []sql.Row{{types.NewOkResult(3)}},
		SelectQuery:         "SHOW CREATE TABLE t1",
		ExpectedSelect:      []sql.Row{{"t1", "CREATE TABLE `t1` (\n  `i` bigint NOT NULL,\n  `s` varchar(20) NOT NULL\n) ENGINE=InnoDB DEFAULT CHARSET=utf8mb4 COLLATE=utf8mb4_0900_bin"}},
	},
	{
		WriteQuery:          `CREATE TABLE mydb.t1 (a INTEGER NOT NULL PRIMARY KEY, b VARCHAR(10) NOT NULL)`,
		ExpectedWriteResult: []sql.Row{{types.NewOkResult(0)}},
		SelectQuery:         "SHOW CREATE TABLE mydb.t1",
		ExpectedSelect:      []sql.Row{{"t1", "CREATE TABLE `t1` (\n  `a` int NOT NULL,\n  `b` varchar(10) NOT NULL,\n  PRIMARY KEY (`a`)\n) ENGINE=InnoDB DEFAULT CHARSET=utf8mb4 COLLATE=utf8mb4_0900_bin"}},
	},
	{
		WriteQuery:          `CREATE TABLE t1 (i int primary key, j int auto_increment unique)`,
		ExpectedWriteResult: []sql.Row{{types.NewOkResult(0)}},
		SelectQuery:         "SHOW CREATE TABLE t1",
		ExpectedSelect:      []sql.Row{{"t1", "CREATE TABLE `t1` (\n  `i` int NOT NULL,\n  `j` int NOT NULL AUTO_INCREMENT,\n  PRIMARY KEY (`i`),\n  UNIQUE KEY `j` (`j`)\n) ENGINE=InnoDB DEFAULT CHARSET=utf8mb4 COLLATE=utf8mb4_0900_bin"}},
	},
	{
		WriteQuery:          `CREATE TABLE t1 (i int primary key, j int auto_increment, index (j))`,
		ExpectedWriteResult: []sql.Row{{types.NewOkResult(0)}},
		SelectQuery:         "SHOW CREATE TABLE t1",
		ExpectedSelect:      []sql.Row{{"t1", "CREATE TABLE `t1` (\n  `i` int NOT NULL,\n  `j` int NOT NULL AUTO_INCREMENT,\n  PRIMARY KEY (`i`),\n  KEY `j` (`j`)\n) ENGINE=InnoDB DEFAULT CHARSET=utf8mb4 COLLATE=utf8mb4_0900_bin"}},
	},
	{
		WriteQuery:          `CREATE TABLE t1 (i int primary key, j int auto_increment, k int, unique(j,k))`,
		ExpectedWriteResult: []sql.Row{{types.NewOkResult(0)}},
		SelectQuery:         "SHOW CREATE TABLE t1",
		ExpectedSelect:      []sql.Row{{"t1", "CREATE TABLE `t1` (\n  `i` int NOT NULL,\n  `j` int NOT NULL AUTO_INCREMENT,\n  `k` int,\n  PRIMARY KEY (`i`),\n  UNIQUE KEY `j` (`j`,`k`)\n) ENGINE=InnoDB DEFAULT CHARSET=utf8mb4 COLLATE=utf8mb4_0900_bin"}},
	},
	{
		WriteQuery:          `CREATE TABLE t1 (i int primary key, j int auto_increment, k int, index (j,k))`,
		ExpectedWriteResult: []sql.Row{{types.NewOkResult(0)}},
		SelectQuery:         "SHOW CREATE TABLE t1",
		ExpectedSelect:      []sql.Row{{"t1", "CREATE TABLE `t1` (\n  `i` int NOT NULL,\n  `j` int NOT NULL AUTO_INCREMENT,\n  `k` int,\n  PRIMARY KEY (`i`),\n  KEY `j` (`j`,`k`)\n) ENGINE=InnoDB DEFAULT CHARSET=utf8mb4 COLLATE=utf8mb4_0900_bin"}},
	},
	{
		WriteQuery: `CREATE TABLE t1 (
		  pk int NOT NULL,
		  col1 blob DEFAULT (_utf8mb4'abc'),
		  col2 json DEFAULT (json_object(_utf8mb4'a',1)),
		  col3 text DEFAULT (_utf8mb4'abc'),
		  PRIMARY KEY (pk)
		)`,
		ExpectedWriteResult: []sql.Row{{types.NewOkResult(0)}},
		SelectQuery:         "SHOW CREATE TABLE t1",
		ExpectedSelect:      []sql.Row{{"t1", "CREATE TABLE `t1` (\n  `pk` int NOT NULL,\n  `col1` blob DEFAULT ('abc'),\n  `col2` json DEFAULT (json_object('a',1)),\n  `col3` text DEFAULT ('abc'),\n  PRIMARY KEY (`pk`)\n) ENGINE=InnoDB DEFAULT CHARSET=utf8mb4 COLLATE=utf8mb4_0900_bin"}},
	},
	{
		WriteQuery: `CREATE TABLE td (
		  pk int PRIMARY KEY,
		  col2 int NOT NULL DEFAULT 2,
 		  col3 double NOT NULL DEFAULT (round(-(1.58),0)),
		  col4 varchar(10) DEFAULT 'new row',
          col5 float DEFAULT 33.33,
          col6 int DEFAULT NULL,
		  col7 timestamp DEFAULT NOW(),
		  col8 bigint DEFAULT (NOW())
		)`,
		ExpectedWriteResult: []sql.Row{{types.NewOkResult(0)}},
		SelectQuery:         "SHOW CREATE TABLE td",
		ExpectedSelect:      []sql.Row{{"td", "CREATE TABLE `td` (\n  `pk` int NOT NULL,\n  `col2` int NOT NULL DEFAULT '2',\n  `col3` double NOT NULL DEFAULT (round(-1.58,0)),\n  `col4` varchar(10) DEFAULT 'new row',\n  `col5` float DEFAULT '33.33',\n  `col6` int DEFAULT NULL,\n  `col7` timestamp DEFAULT CURRENT_TIMESTAMP,\n  `col8` bigint DEFAULT CURRENT_TIMESTAMP,\n  PRIMARY KEY (`pk`)\n) ENGINE=InnoDB DEFAULT CHARSET=utf8mb4 COLLATE=utf8mb4_0900_bin"}},
	},
	{
		WriteQuery:          `create table t1 (i int primary key, b1 blob, b2 blob, index(b1(123), b2(456)))`,
		ExpectedWriteResult: []sql.Row{{types.NewOkResult(0)}},
		SelectQuery:         `show create table t1`,
		ExpectedSelect:      []sql.Row{{"t1", "CREATE TABLE `t1` (\n  `i` int NOT NULL,\n  `b1` blob,\n  `b2` blob,\n  PRIMARY KEY (`i`),\n  KEY `b1` (`b1`(123),`b2`(456))\n) ENGINE=InnoDB DEFAULT CHARSET=utf8mb4 COLLATE=utf8mb4_0900_bin"}},
	},
	{
		WriteQuery:          `create table t1 (i int primary key, b1 blob, b2 blob, unique index(b1(123), b2(456)))`,
		ExpectedWriteResult: []sql.Row{{types.NewOkResult(0)}},
		SelectQuery:         `show create table t1`,
		ExpectedSelect:      []sql.Row{{"t1", "CREATE TABLE `t1` (\n  `i` int NOT NULL,\n  `b1` blob,\n  `b2` blob,\n  PRIMARY KEY (`i`),\n  UNIQUE KEY `b1` (`b1`(123),`b2`(456))\n) ENGINE=InnoDB DEFAULT CHARSET=utf8mb4 COLLATE=utf8mb4_0900_bin"}},
	},
	{
		WriteQuery:          `create table t1 (i int primary key, b1 blob, b2 blob, index(b1(10)), index(b2(20)), index(b1(123), b2(456)))`,
		ExpectedWriteResult: []sql.Row{{types.NewOkResult(0)}},
		SelectQuery:         `show create table t1`,
		ExpectedSelect:      []sql.Row{{"t1", "CREATE TABLE `t1` (\n  `i` int NOT NULL,\n  `b1` blob,\n  `b2` blob,\n  PRIMARY KEY (`i`),\n  KEY `b1` (`b1`(10)),\n  KEY `b1_2` (`b1`(123),`b2`(456)),\n  KEY `b2` (`b2`(20))\n) ENGINE=InnoDB DEFAULT CHARSET=utf8mb4 COLLATE=utf8mb4_0900_bin"}},
	},
	{
		WriteQuery:          `CREATE TABLE t1 as select * from mytable`,
		ExpectedWriteResult: []sql.Row{{types.NewOkResult(3)}},
		SelectQuery:         `select * from t1 order by i`,
		ExpectedSelect:      []sql.Row{{1, "first row"}, {2, "second row"}, {3, "third row"}},
	},
	{
		WriteQuery:          `CREATE TABLE t1 as select * from mytable`,
		ExpectedWriteResult: []sql.Row{{types.NewOkResult(3)}},
		SelectQuery:         `show create table t1`,
		ExpectedSelect:      []sql.Row{{"t1", "CREATE TABLE `t1` (\n  `i` bigint NOT NULL,\n  `s` varchar(20) NOT NULL\n) ENGINE=InnoDB DEFAULT CHARSET=utf8mb4 COLLATE=utf8mb4_0900_bin"}},
	},
	{
		WriteQuery:          `CREATE TABLE t1 as select s, i from mytable`,
		ExpectedWriteResult: []sql.Row{{types.NewOkResult(3)}},
		SelectQuery:         `select * from t1 order by i`,
		ExpectedSelect:      []sql.Row{{"first row", 1}, {"second row", 2}, {"third row", 3}},
	},
	{
		WriteQuery:          `CREATE TABLE t1 as select distinct s, i from mytable`,
		ExpectedWriteResult: []sql.Row{{types.NewOkResult(3)}},
		SelectQuery:         `select * from t1 order by i`,
		ExpectedSelect:      []sql.Row{{"first row", 1}, {"second row", 2}, {"third row", 3}},
	},
	{
		WriteQuery:          `CREATE TABLE t1 as select s, i from mytable order by s`,
		ExpectedWriteResult: []sql.Row{{types.NewOkResult(3)}},
		SelectQuery:         `select * from t1 order by i`,
		ExpectedSelect:      []sql.Row{{"first row", 1}, {"second row", 2}, {"third row", 3}},
	},
	{
		WriteQuery:            `CREATE TABLE t1 as select s, sum(i) from mytable group by s`,
		ExpectedWriteResult:   []sql.Row{{types.NewOkResult(3)}},
		SelectQuery:           `select * from t1 order by s`,
		ExpectedSelect:        []sql.Row{{"first row", "1"}, {"second row", "2"}, {"third row", "3"}},
		ExpectedSelectColumns: sql.Schema{{Name: "s", Type: types.MustCreateStringWithDefaults(sqltypes.VarChar, 20)}, {Name: "sum(i)", Type: types.MustCreateColumnDecimalType(41, 0)}},
	},
	{
		WriteQuery:            `CREATE TABLE t1 as select s, sum(i) from mytable group by s having sum(i) > 2`,
		ExpectedWriteResult:   []sql.Row{{types.NewOkResult(1)}},
		SelectQuery:           "select * from t1",
		ExpectedSelect:        []sql.Row{{"third row", "3"}},
		ExpectedSelectColumns: sql.Schema{{Name: "s", Type: types.MustCreateStringWithDefaults(sqltypes.VarChar, 20)}, {Name: "sum(i)", Type: types.MustCreateColumnDecimalType(41, 0)}},
	},
	{
		WriteQuery:          `CREATE TABLE t1 as select s, i from mytable order by s limit 1`,
		ExpectedWriteResult: []sql.Row{{types.NewOkResult(1)}},
		SelectQuery:         `select * from t1 order by i`,
		ExpectedSelect:      []sql.Row{{"first row", 1}},
	},
	{
		WriteQuery:          `CREATE TABLE t1 as select concat("new", s), i from mytable`,
		ExpectedWriteResult: []sql.Row{{types.NewOkResult(3)}},
		SelectQuery:         `select * from t1 order by i`,
		ExpectedSelect:      []sql.Row{{"newfirst row", 1}, {"newsecond row", 2}, {"newthird row", 3}},
	},
	{
		WriteQuery:          `CREATE TABLE t1 (pk varchar(10) primary key collate binary)`,
		ExpectedWriteResult: []sql.Row{{types.NewOkResult(0)}},
		SelectQuery:         `SHOW CREATE TABLE t1`,
		ExpectedSelect:      []sql.Row{{"t1", "CREATE TABLE `t1` (\n  `pk` varbinary(10) NOT NULL,\n  PRIMARY KEY (`pk`)\n) ENGINE=InnoDB DEFAULT CHARSET=utf8mb4 COLLATE=utf8mb4_0900_bin"}},
	},
	{
		WriteQuery:          `CREATE TABLE t1 (pk varchar(10) primary key charset binary)`,
		ExpectedWriteResult: []sql.Row{{types.NewOkResult(0)}},
		SelectQuery:         `SHOW CREATE TABLE t1`,
		ExpectedSelect:      []sql.Row{{"t1", "CREATE TABLE `t1` (\n  `pk` varbinary(10) NOT NULL,\n  PRIMARY KEY (`pk`)\n) ENGINE=InnoDB DEFAULT CHARSET=utf8mb4 COLLATE=utf8mb4_0900_bin"}},
	},
	{
		WriteQuery:          `CREATE TABLE t1 (pk varchar(10) primary key character set binary)`,
		ExpectedWriteResult: []sql.Row{{types.NewOkResult(0)}},
		SelectQuery:         `SHOW CREATE TABLE t1`,
		ExpectedSelect:      []sql.Row{{"t1", "CREATE TABLE `t1` (\n  `pk` varbinary(10) NOT NULL,\n  PRIMARY KEY (`pk`)\n) ENGINE=InnoDB DEFAULT CHARSET=utf8mb4 COLLATE=utf8mb4_0900_bin"}},
	},
	{
		WriteQuery:          `CREATE TABLE t1 (pk varchar(10) primary key charset binary collate binary)`,
		ExpectedWriteResult: []sql.Row{{types.NewOkResult(0)}},
		SelectQuery:         `SHOW CREATE TABLE t1`,
		ExpectedSelect:      []sql.Row{{"t1", "CREATE TABLE `t1` (\n  `pk` varbinary(10) NOT NULL,\n  PRIMARY KEY (`pk`)\n) ENGINE=InnoDB DEFAULT CHARSET=utf8mb4 COLLATE=utf8mb4_0900_bin"}},
	},
	{
		WriteQuery:          `CREATE TABLE t1 (pk varchar(10) primary key character set binary collate binary)`,
		ExpectedWriteResult: []sql.Row{{types.NewOkResult(0)}},
		SelectQuery:         `SHOW CREATE TABLE t1`,
		ExpectedSelect:      []sql.Row{{"t1", "CREATE TABLE `t1` (\n  `pk` varbinary(10) NOT NULL,\n  PRIMARY KEY (`pk`)\n) ENGINE=InnoDB DEFAULT CHARSET=utf8mb4 COLLATE=utf8mb4_0900_bin"}},
	},
	{
		WriteQuery:          `create table t1 (pk bit(2) default 2)`,
		ExpectedWriteResult: []sql.Row{{types.NewOkResult(0)}},
		SelectQuery:         `SHOW CREATE TABLE t1`,
		ExpectedSelect:      []sql.Row{{"t1", "CREATE TABLE `t1` (\n  `pk` bit(2) DEFAULT b'10'\n) ENGINE=InnoDB DEFAULT CHARSET=utf8mb4 COLLATE=utf8mb4_0900_bin"}},
	},
	{
		WriteQuery:          `CREATE TABLE embeddings (id INT, vector_col VECTOR(128) NOT NULL, small_vec VECTOR(1))`,
		ExpectedWriteResult: []sql.Row{{types.NewOkResult(0)}},
		SelectQuery:         `SHOW CREATE TABLE embeddings`,
		ExpectedSelect:      []sql.Row{{"embeddings", "CREATE TABLE `embeddings` (\n  `id` int,\n  `vector_col` VECTOR(128) NOT NULL,\n  `small_vec` VECTOR(1)\n) ENGINE=InnoDB DEFAULT CHARSET=utf8mb4 COLLATE=utf8mb4_0900_bin"}},
	},
	{
		// https://github.com/dolthub/dolt/issues/10345
		WriteQuery:          "create table t1 (id serial)",
		ExpectedWriteResult: []sql.Row{{types.NewOkResult(0)}},
		SelectQuery:         `SHOW CREATE TABLE t1`,
		ExpectedSelect:      []sql.Row{{"t1", "CREATE TABLE `t1` (\n  `id` bigint unsigned NOT NULL AUTO_INCREMENT,\n  UNIQUE KEY `id` (`id`)\n) ENGINE=InnoDB DEFAULT CHARSET=utf8mb4 COLLATE=utf8mb4_0900_bin"}},
	},
	{
		WriteQuery:          `CREATE TABLE t1 (pk int primary key) TARGET_ROW_SIZE=4096`,
		ExpectedWriteResult: []sql.Row{{types.NewOkResult(0)}},
		SelectQuery:         "SHOW CREATE TABLE t1",
		ExpectedSelect:      []sql.Row{{"t1", "CREATE TABLE `t1` (\n  `pk` int NOT NULL,\n  PRIMARY KEY (`pk`)\n) ENGINE=InnoDB DEFAULT CHARSET=utf8mb4 COLLATE=utf8mb4_0900_bin TARGET_ROW_SIZE=4096"}},
	},
	{
		WriteQuery:          `CREATE TABLE t1 (pk int primary key) TOAST_TUPLE_TARGET=1024`,
		ExpectedWriteResult: []sql.Row{{types.NewOkResult(0)}},
		SelectQuery:         "SHOW CREATE TABLE t1",
		ExpectedSelect:      []sql.Row{{"t1", "CREATE TABLE `t1` (\n  `pk` int NOT NULL,\n  PRIMARY KEY (`pk`)\n) ENGINE=InnoDB DEFAULT CHARSET=utf8mb4 COLLATE=utf8mb4_0900_bin TARGET_ROW_SIZE=1024"}},
	},
}

var CreateTableScriptTests = []ScriptTest{
	{
		// https://github.com/dolthub/dolt/issues/11551
		Name:    "user invisible columns are omitted from qualified and unqualified stars",
		Dialect: "mysql", // INVISIBLE column syntax is MySQL-specific
		SetUpScript: []string{
			"CREATE TABLE t(id INT PRIMARY KEY, hidden INT INVISIBLE, g INT NOT NULL, k INT NOT NULL, v INT NOT NULL)",
			"INSERT INTO t(id,hidden,g,k,v) VALUES (1,99,0,2,10), (2,98,0,1,20), (3,97,1,1,30)",
			"CREATE TABLE t2(id INT PRIMARY KEY, hidden INT DEFAULT 7 INVISIBLE, v INT NOT NULL)",
			"INSERT INTO t2 VALUES (1, 10)",
		},
		Assertions: []ScriptTestAssertion{
			{
				Query: "SELECT t.*, ROW_NUMBER() OVER (PARTITION BY g ORDER BY k,id) AS rn FROM t ORDER BY id",
				Expected: []sql.Row{
					{1, 0, 2, 10, 2},
					{2, 0, 1, 20, 1},
					{3, 1, 1, 30, 1},
				},
			},
			{
				Query:    "SELECT * FROM t ORDER BY id",
				Expected: []sql.Row{{1, 0, 2, 10}, {2, 0, 1, 20}, {3, 1, 1, 30}},
			},
			{
				Query:    "SELECT t.hidden, t.* FROM t ORDER BY id",
				Expected: []sql.Row{{99, 1, 0, 2, 10}, {98, 2, 0, 1, 20}, {97, 3, 1, 1, 30}},
			},
			{
				Query:    "SELECT hidden, t2.* FROM t2",
				Expected: []sql.Row{{7, 1, 10}},
			},
		},
	},
	{
		// https://github.com/dolthub/dolt/issues/11620
		Name: "CREATE TABLE AS (SELECT ...)",
		SetUpScript: []string{
			"CREATE TABLE people (id INT, name VARCHAR(100))",
			"INSERT INTO people VALUES (3, 'Charlie'), (1, 'Alice'), (4, 'David'), (2, 'Bob')",
		},
		Assertions: []ScriptTestAssertion{
			{
				Query:    "CREATE TABLE people_copy AS (SELECT * FROM people)",
				Expected: []sql.Row{{types.NewOkResult(4)}},
			},
			{
				Query: "SELECT * FROM people_copy",
				Expected: []sql.Row{
					{3, "Charlie"},
					{1, "Alice"},
					{4, "David"},
					{2, "Bob"},
				},
			},
			{
				Query:    "CREATE TABLE people_ordered_inside AS (SELECT * FROM people ORDER BY id ASC LIMIT 2)",
				Expected: []sql.Row{{types.NewOkResult(2)}},
			},
			{
				Query: "SELECT * FROM people_ordered_inside ORDER BY id",
				Expected: []sql.Row{
					{1, "Alice"},
					{2, "Bob"},
				},
			},
			{
				Query:    "CREATE TABLE people_ordered_outside AS (SELECT * FROM people) ORDER BY id DESC LIMIT 2",
				Expected: []sql.Row{{types.NewOkResult(2)}},
			},
			{
				Query: "SELECT * FROM people_ordered_outside ORDER BY id",
				Expected: []sql.Row{
					{3, "Charlie"},
					{4, "David"},
				},
			},
			{
				Query:    "CREATE TABLE people_explicit (id BIGINT, name VARCHAR(50), PRIMARY KEY (id)) AS (SELECT * FROM people)",
				Expected: []sql.Row{{types.NewOkResult(4)}},
			},
			{
				Query: "SELECT * FROM people_explicit ORDER BY id",
				Expected: []sql.Row{
					{1, "Alice"},
					{2, "Bob"},
					{3, "Charlie"},
					{4, "David"},
				},
			},
			{
				Query:    "CREATE TABLE people_cte AS (WITH cte AS (SELECT id * 10 AS new_id, name FROM people) SELECT new_id, name FROM cte WHERE new_id > 10)",
				Expected: []sql.Row{{types.NewOkResult(3)}},
			},
			{
				Query: "SELECT * FROM people_cte ORDER BY new_id",
				Expected: []sql.Row{
					{20, "Bob"},
					{30, "Charlie"},
					{40, "David"},
				},
			},
		},
	},
	{
		// https://github.com/dolthub/dolt/issues/11941
		Name:    "CREATE TABLE AS SELECT untyped NULL",
		Dialect: "mysql",
		SetUpScript: []string{
			"CREATE TABLE out_null AS SELECT NULL AS wf",
			"CREATE TABLE out_null_multi AS SELECT NULL AS a, 1 AS b",
			"CREATE TABLE out_null_expr AS SELECT COALESCE(NULL, NULL) AS c, CASE WHEN 1=1 THEN NULL ELSE NULL END AS cs",
			"CREATE TABLE out_null_union AS SELECT NULL AS u UNION ALL SELECT NULL",
			"CREATE TABLE out_explicit (b INT) AS SELECT 1 AS b, NULL AS a",
		},
		Assertions: []ScriptTestAssertion{
			{
				Query:    "SELECT wf FROM out_null",
				Expected: []sql.Row{{nil}},
			},
			{
				Query:    "SHOW CREATE TABLE out_null",
				Expected: []sql.Row{{"out_null", "CREATE TABLE `out_null` (\n  `wf` varbinary(0)\n) ENGINE=InnoDB DEFAULT CHARSET=utf8mb4 COLLATE=utf8mb4_0900_bin"}},
			},
			{
				Query:    "SELECT a, b FROM out_null_multi",
				Expected: []sql.Row{{nil, 1}},
			},
			{
				Query:    "SHOW CREATE TABLE out_null_multi",
				Expected: []sql.Row{{"out_null_multi", "CREATE TABLE `out_null_multi` (\n  `a` varbinary(0),\n  `b` tinyint NOT NULL\n) ENGINE=InnoDB DEFAULT CHARSET=utf8mb4 COLLATE=utf8mb4_0900_bin"}},
			},
			{
				Query:    "SELECT c, cs FROM out_null_expr",
				Expected: []sql.Row{{nil, nil}},
			},
			{
				Query:    "SHOW CREATE TABLE out_null_expr",
				Expected: []sql.Row{{"out_null_expr", "CREATE TABLE `out_null_expr` (\n  `c` varbinary(0),\n  `cs` varbinary(0)\n) ENGINE=InnoDB DEFAULT CHARSET=utf8mb4 COLLATE=utf8mb4_0900_bin"}},
			},
			{
				Query:    "SELECT u FROM out_null_union",
				Expected: []sql.Row{{nil}, {nil}},
			},
			{
				Query:    "SHOW CREATE TABLE out_null_union",
				Expected: []sql.Row{{"out_null_union", "CREATE TABLE `out_null_union` (\n  `u` varbinary(0)\n) ENGINE=InnoDB DEFAULT CHARSET=utf8mb4 COLLATE=utf8mb4_0900_bin"}},
			},
			{
				Query:    "SELECT b, a FROM out_explicit",
				Expected: []sql.Row{{1, nil}},
			},
			{
				Query:    "SHOW CREATE TABLE out_explicit",
				Expected: []sql.Row{{"out_explicit", "CREATE TABLE `out_explicit` (\n  `b` int,\n  `a` varbinary(0)\n) ENGINE=InnoDB DEFAULT CHARSET=utf8mb4 COLLATE=utf8mb4_0900_bin"}},
			},
		},
	},
	{
		// https://github.com/dolthub/dolt/issues/9316
		Name: "CREATE TABLE with constraints AS SELECT osticket repro",
		SetUpScript: []string{
			"CREATE TABLE ost_form_entry (id INT PRIMARY KEY, object_id INT, object_type VARCHAR(1))",
			"CREATE TABLE ost_form_entry_values (entry_id INT, field_id INT, value VARCHAR(100), value_id INT)",
			"CREATE TABLE ost_form_field (id INT PRIMARY KEY)",
			"INSERT INTO ost_form_entry VALUES (1, 100, 'U'), (2, 101, 'U'), (3, 102, 'X')",
			"INSERT INTO ost_form_entry_values VALUES (1, 1, 'user100@example.com', 1000), (2, 1, 'user101@example.com', 1001), (3, 2, 'other', 2000)",
			"INSERT INTO ost_form_field VALUES (1), (2)",
		},
		Assertions: []ScriptTestAssertion{
			{
				Query: `CREATE TABLE IF NOT EXISTS ost_user__cdata (
						PRIMARY KEY (user_id)
					) DEFAULT CHARSET=utf8 AS
					SELECT
						entry.object_id as user_id,
						MAX(IF(field.id='1',coalesce(ans.value_id, ans.value),NULL)) as email
						FROM ost_form_entry entry
						JOIN ost_form_entry_values ans
						ON ans.entry_id = entry.id
						JOIN ost_form_field field
						ON field.id=ans.field_id
						WHERE entry.object_type='U' GROUP BY entry.object_id`,
			},
			{
				Query: "SELECT * FROM ost_user__cdata ORDER BY user_id",
				Expected: []sql.Row{
					{100, "1000"},
					{101, "1001"},
				},
			},
			{
				Query: "SHOW KEYS FROM ost_user__cdata WHERE Key_name = 'PRIMARY'",
				Expected: []sql.Row{
					{"ost_user__cdata", 0, "PRIMARY", 1, "user_id", "A", 0, nil, nil, "", "BTREE", "", "", "YES", nil},
				},
			},
		},
	},
	{
		// https://github.com/dolthub/dolt/issues/9316
		Name: "CREATE TABLE with constraints AS SELECT",
		SetUpScript: []string{
			"CREATE TABLE t1 (a int not null, b varchar(10))",
			"INSERT INTO t1 VALUES (1, 'one'), (2, 'two'), (3, 'three')",
			"CREATE TABLE source (id int, name varchar(20))",
			"INSERT INTO source VALUES (1, 'alice'), (2, 'bob'), (3, 'charlie')",
			"CREATE TABLE override_src (a bigint, b int)",
			"INSERT INTO override_src VALUES (100, 200)",
			"CREATE TABLE base (a int, b varchar(10))",
			"INSERT INTO base VALUES (1, 'alpha'), (2, 'beta')",
			"CREATE TABLE multi_src (id int, email varchar(50), age int)",
			"INSERT INTO multi_src VALUES (1, 'a@test.com', 25), (2, 'b@test.com', 30)",
		},
		Assertions: []ScriptTestAssertion{
			{
				Query: "CREATE TABLE t2 (PRIMARY KEY(a)) SELECT * FROM t1",
			},
			{
				Query: "SELECT * FROM t2 ORDER BY a",
				Expected: []sql.Row{
					{1, "one"},
					{2, "two"},
					{3, "three"},
				},
			},
			{
				Query: "SHOW KEYS FROM t2 WHERE Key_name = 'PRIMARY'",
				Expected: []sql.Row{
					{"t2", 0, "PRIMARY", 1, "a", "A", 0, nil, nil, "", "BTREE", "", "", "YES", nil},
				},
			},
			{
				Query: "CREATE TABLE indexed (KEY(name)) SELECT * FROM source",
			},
			{
				Query: "SELECT * FROM indexed ORDER BY id",
				Expected: []sql.Row{
					{1, "alice"},
					{2, "bob"},
					{3, "charlie"},
				},
			},
			{
				Query: "SHOW KEYS FROM indexed WHERE Key_name = 'name'",
				Expected: []sql.Row{
					{"indexed", 1, "name", 1, "name", "A", 0, nil, nil, "YES", "BTREE", "", "", "YES", nil},
				},
			},
			{
				Query: "CREATE TABLE override (a TINYINT NOT NULL) SELECT a, b FROM override_src",
			},
			{
				Query: "SELECT * FROM override",
				Expected: []sql.Row{
					{int8(100), 200},
				},
			},
			{
				Query: "SHOW CREATE TABLE override",
				Expected: []sql.Row{
					{"override", "CREATE TABLE `override` (\n  `a` tinyint NOT NULL,\n  `b` int\n) ENGINE=InnoDB DEFAULT CHARSET=utf8mb4 COLLATE=utf8mb4_0900_bin"},
				},
			},
			{
				Query: "CREATE TABLE uniq (UNIQUE KEY(a)) SELECT * FROM base",
			},
			{
				Query: "SELECT * FROM uniq ORDER BY a",
				Expected: []sql.Row{
					{1, "alpha"},
					{2, "beta"},
				},
			},
			{
				Query: "SHOW KEYS FROM uniq WHERE Key_name = 'a'",
				Expected: []sql.Row{
					{"uniq", 0, "a", 1, "a", "A", 0, nil, nil, "YES", "BTREE", "", "", "YES", nil},
				},
			},
			{
				Query: "CREATE TABLE multi_idx (PRIMARY KEY(id), KEY(email), KEY(age)) SELECT * FROM multi_src",
			},
			{
				Query: "SELECT * FROM multi_idx ORDER BY id",
				Expected: []sql.Row{
					{1, "a@test.com", 25},
					{2, "b@test.com", 30},
				},
			},
			{
				Query: "SELECT COUNT(*) FROM information_schema.statistics WHERE table_name = 'multi_idx'",
				Expected: []sql.Row{
					{3},
				},
			},
		},
	},
	{
		// https://github.com/dolthub/dolt/issues/6682
		Name: "display width for numeric types",
		SetUpScript: []string{
			"CREATE TABLE numericDisplayWidthTest (pk int primary key, b boolean, ti tinyint, ti1 tinyint(1), ti2 tinyint(2), i1 int(1));",
		},
		Assertions: []ScriptTestAssertion{
			{
				Query: "SHOW CREATE TABLE numericDisplayWidthTest;",
				Expected: []sql.Row{{"numericDisplayWidthTest",
					"CREATE TABLE `numericDisplayWidthTest` (\n  `pk` int NOT NULL,\n  `b` tinyint(1),\n  `ti` tinyint,\n  `ti1` tinyint(1),\n  `ti2` tinyint,\n  `i1` int,\n  PRIMARY KEY (`pk`)\n) ENGINE=InnoDB DEFAULT CHARSET=utf8mb4 COLLATE=utf8mb4_0900_bin"}},
			},
			{
				// MySQL only honors display width when it is set to 1 and used with the TINYINT type;
				// all other uses parse correctly, but are dropped.
				Query: "SHOW FULL FIELDS FROM numericDisplayWidthTest;",
				Expected: []sql.Row{
					{"pk", "int", interface{}(nil), "NO", "PRI", nil, "", "", ""},
					{"b", "tinyint(1)", interface{}(nil), "YES", "", nil, "", "", ""},
					{"ti", "tinyint", interface{}(nil), "YES", "", nil, "", "", ""},
					{"ti1", "tinyint(1)", interface{}(nil), "YES", "", nil, "", "", ""},
					{"ti2", "tinyint", interface{}(nil), "YES", "", nil, "", "", ""},
					{"i1", "int", interface{}(nil), "YES", "", nil, "", "", ""},
				},
			},
			{
				Query:          "CREATE TABLE errorTest(pk int primary key, ti tinyint(-1));",
				ExpectedErrStr: "syntax error at position 56 near 'tinyint'",
			},
		},
	},
	{
		// https://github.com/dolthub/dolt/issues/12664
		Name: "zerofill integer columns",
		SetUpScript: []string{
			"create table z (pk int primary key, a tinyint(1) unsigned zerofill not null default 0, c int(11) unsigned zerofill, e bigint(20) zerofill, f int zerofill, g smallint(3) zerofill, h mediumint zerofill, w int(255) zerofill);",
			"insert into z values (1, 5, 42, 7, 3, 12345, 8, 9);",
		},
		Assertions: []ScriptTestAssertion{
			{
				// ZEROFILL makes a column unsigned, and keeps its display width, defaulting to the digits of the
				// type's largest value. TINYINT(1) ZEROFILL is not a boolean.
				Query: "show full columns from z;",
				Expected: []sql.Row{
					{"pk", "int", nil, "NO", "PRI", nil, "", "", ""},
					{"a", "tinyint(1) unsigned zerofill", nil, "NO", "", "0", "", "", ""},
					{"c", "int(11) unsigned zerofill", nil, "YES", "", nil, "", "", ""},
					{"e", "bigint(20) unsigned zerofill", nil, "YES", "", nil, "", "", ""},
					{"f", "int(10) unsigned zerofill", nil, "YES", "", nil, "", "", ""},
					{"g", "smallint(3) unsigned zerofill", nil, "YES", "", nil, "", "", ""},
					{"h", "mediumint(8) unsigned zerofill", nil, "YES", "", nil, "", "", ""},
					{"w", "int(255) unsigned zerofill", nil, "YES", "", nil, "", "", ""},
				},
			},
			{
				Query: "show create table z;",
				Expected: []sql.Row{{"z", "CREATE TABLE `z` (\n" +
					"  `pk` int NOT NULL,\n" +
					"  `a` tinyint(1) unsigned zerofill NOT NULL DEFAULT '0',\n" +
					"  `c` int(11) unsigned zerofill,\n" +
					"  `e` bigint(20) unsigned zerofill,\n" +
					"  `f` int(10) unsigned zerofill,\n" +
					"  `g` smallint(3) unsigned zerofill,\n" +
					"  `h` mediumint(8) unsigned zerofill,\n" +
					"  `w` int(255) unsigned zerofill,\n" +
					"  PRIMARY KEY (`pk`)\n" +
					") ENGINE=InnoDB DEFAULT CHARSET=utf8mb4 COLLATE=utf8mb4_0900_bin"}},
			},
			{
				Query: "select column_name, data_type, column_type from information_schema.columns where table_name = 'z' and column_name in ('a', 'c', 'e') order by ordinal_position;",
				Expected: []sql.Row{
					{"a", "tinyint", "tinyint(1) unsigned zerofill"},
					{"c", "int", "int(11) unsigned zerofill"},
					{"e", "bigint", "bigint(20) unsigned zerofill"},
				},
			},
			{
				// Values are only padded when they're sent to a client.
				Query:    "select a, c, e, g, c + 1 from z;",
				Expected: []sql.Row{{uint8(5), uint32(42), uint64(7), uint16(12345), uint64(43)}},
			},
			{
				Query:       "insert into z (pk, e) values (2, -1);",
				ExpectedErr: sql.ErrValueOutOfRangeForColumn,
			},
			{
				Query:       "create table z2 (pk int primary key, i int(256) zerofill);",
				ExpectedErr: sql.ErrTooBigDisplayWidth,
			},
			{
				// Only a column reference keeps ZEROFILL.
				Query:    "create table z3 as select c, coalesce(c) co, abs(c) ab from z;",
				Expected: []sql.Row{{types.NewOkResult(1)}},
			},
			{
				Query: "show create table z3;",
				Expected: []sql.Row{{"z3", "CREATE TABLE `z3` (\n" +
					"  `c` int(11) unsigned zerofill,\n" +
					"  `co` int unsigned,\n" +
					"  `ab` int unsigned\n" +
					") ENGINE=InnoDB DEFAULT CHARSET=utf8mb4 COLLATE=utf8mb4_0900_bin"}},
			},
			{
				Query:    "alter table z modify c int unsigned;",
				Expected: []sql.Row{{types.NewOkResult(0)}},
			},
			{
				Query:    "show columns from z like 'c';",
				Expected: []sql.Row{{"c", "int unsigned", "YES", "", nil, ""}},
			},
			{
				Query:    "alter table z modify c int(4) zerofill;",
				Expected: []sql.Row{{types.NewOkResult(0)}},
			},
			{
				Query:    "show columns from z like 'c';",
				Expected: []sql.Row{{"c", "int(4) unsigned zerofill", "YES", "", nil, ""}},
			},
			{
				Query:    "select c from z;",
				Expected: []sql.Row{{uint32(42)}},
			},
		},
	},
	{
		// https://github.com/dolthub/dolt/issues/12664
		Name: "zerofill and unsigned floating point and decimal columns",
		SetUpScript: []string{
			"create table fz (pk int primary key, f float zerofill, f2 float(30) zerofill, d double zerofill, r real zerofill, n decimal(8,2) zerofill, n2 decimal zerofill, n3 decimal(10,4) unsigned zerofill, fu float unsigned, du double unsigned, nu decimal(6,2) unsigned);",
			"insert into fz values (1, 1.5, 1.5, 1.5, 1.5, 1.5, 42, 3.25, 1.5, 1.5, 1.5);",
		},
		Assertions: []ScriptTestAssertion{
			{
				// ZEROFILL makes a column unsigned. MySQL doesn't show the default display width of FLOAT or DOUBLE.
				Query: "show full columns from fz;",
				Expected: []sql.Row{
					{"pk", "int", nil, "NO", "PRI", nil, "", "", ""},
					{"f", "float unsigned zerofill", nil, "YES", "", nil, "", "", ""},
					{"f2", "double unsigned zerofill", nil, "YES", "", nil, "", "", ""},
					{"d", "double unsigned zerofill", nil, "YES", "", nil, "", "", ""},
					{"r", "double unsigned zerofill", nil, "YES", "", nil, "", "", ""},
					{"n", "decimal(8,2) unsigned zerofill", nil, "YES", "", nil, "", "", ""},
					{"n2", "decimal(10,0) unsigned zerofill", nil, "YES", "", nil, "", "", ""},
					{"n3", "decimal(10,4) unsigned zerofill", nil, "YES", "", nil, "", "", ""},
					{"fu", "float unsigned", nil, "YES", "", nil, "", "", ""},
					{"du", "double unsigned", nil, "YES", "", nil, "", "", ""},
					{"nu", "decimal(6,2) unsigned", nil, "YES", "", nil, "", "", ""},
				},
			},
			{
				Query: "show create table fz;",
				Expected: []sql.Row{{"fz", "CREATE TABLE `fz` (\n" +
					"  `pk` int NOT NULL,\n" +
					"  `f` float unsigned zerofill,\n" +
					"  `f2` double unsigned zerofill,\n" +
					"  `d` double unsigned zerofill,\n" +
					"  `r` double unsigned zerofill,\n" +
					"  `n` decimal(8,2) unsigned zerofill,\n" +
					"  `n2` decimal(10,0) unsigned zerofill,\n" +
					"  `n3` decimal(10,4) unsigned zerofill,\n" +
					"  `fu` float unsigned,\n" +
					"  `du` double unsigned,\n" +
					"  `nu` decimal(6,2) unsigned,\n" +
					"  PRIMARY KEY (`pk`)\n" +
					") ENGINE=InnoDB DEFAULT CHARSET=utf8mb4 COLLATE=utf8mb4_0900_bin"}},
			},
			{
				Query: "select column_name, data_type, column_type, numeric_precision, numeric_scale from information_schema.columns where table_name = 'fz' and column_name in ('f', 'd', 'n', 'nu') order by ordinal_position;",
				Expected: []sql.Row{
					{"f", "float", "float unsigned zerofill", 12, nil},
					{"d", "double", "double unsigned zerofill", 22, nil},
					{"n", "decimal", "decimal(8,2) unsigned zerofill", 8, 2},
					{"nu", "decimal", "decimal(6,2) unsigned", 6, 2},
				},
			},
			{
				// Values are only padded when they're sent to a client, so over the wire the DECIMAL ZEROFILL values
				// are padded strings. TestServerZerofill checks them.
				Query:                         "select f, d, n, n3, fu, nu, n - 10 from fz;",
				Expected:                      []sql.Row{{float32(1.5), 1.5, "1.50", "3.2500", float32(1.5), "1.50", "-8.50"}},
				SkipResultCheckOnServerEngine: true,
			},
			{
				Query:       "insert into fz (pk, f) values (2, -1);",
				ExpectedErr: sql.ErrValueOutOfRangeForColumn,
			},
			{
				Query:       "insert into fz (pk, d) values (2, '-0.5');",
				ExpectedErr: sql.ErrValueOutOfRangeForColumn,
			},
			{
				Query:       "insert into fz (pk, n) values (2, -1);",
				ExpectedErr: sql.ErrValueOutOfRangeForColumn,
			},
			{
				Query:       "insert into fz (pk, fu) values (2, -1);",
				ExpectedErr: sql.ErrValueOutOfRangeForColumn,
			},
			{
				Query:       "insert into fz (pk, nu) values (2, -1.5);",
				ExpectedErr: sql.ErrValueOutOfRangeForColumn,
			},
			{
				// A negative value that rounds to zero is stored as zero, without a sign.
				Query:    "insert into fz (pk, n, nu, f, du) values (2, -0.001, -0.001, -0.0, -0.0);",
				Expected: []sql.Row{{types.NewOkResult(1)}},
			},
			{
				Query:    "insert ignore into fz (pk, f, nu) values (3, -2, -1.5);",
				Expected: []sql.Row{{types.NewOkResult(1)}},
			},
			{
				Query:                         "select pk, f, n, nu, du from fz where pk > 1 order by pk;",
				Expected:                      []sql.Row{{2, float32(0), "0.00", "0.00", float64(0)}, {3, float32(0), nil, "0.00", nil}},
				SkipResultCheckOnServerEngine: true,
			},
			{
				Query:       "create table fz2 (pk int primary key, n decimal(70) zerofill);",
				ExpectedErr: sql.ErrTooBigPrecision,
			},
			{
				Query:    "alter table fz modify n decimal(8,2);",
				Expected: []sql.Row{{types.NewOkResult(0)}},
			},
			{
				Query:    "show columns from fz like 'n';",
				Expected: []sql.Row{{"n", "decimal(8,2)", "YES", "", nil, ""}},
			},
			{
				Query:    "insert into fz (pk, n) values (4, -1);",
				Expected: []sql.Row{{types.NewOkResult(1)}},
			},
		},
	},
	{
		Name: "Validate that CREATE LIKE preserves checks",
		SetUpScript: []string{
			"CREATE TABLE t1 (pk int primary key, test_score int, height int CHECK (height < 10) , CONSTRAINT mycheck CHECK (test_score >= 50))",
			"CREATE TABLE t2 LIKE t1",
		},
		Assertions: []ScriptTestAssertion{
			{
				Query:       "INSERT INTO t2 VALUE (1, 40, 5)",
				ExpectedErr: sql.ErrCheckConstraintViolated,
			},
			{
				Query:       "INSERT INTO t2 VALUE (1, 60, 15)",
				ExpectedErr: sql.ErrCheckConstraintViolated,
			},
		},
	},
	{
		Name: "datetime precision",
		SetUpScript: []string{
			"CREATE TABLE t1 (pk int primary key, d datetime)",
			"CREATE TABLE t2 (pk int primary key, d datetime(3))",
			"CREATE TABLE t3 (pk int primary key, d datetime(6))",
		},
		Assertions: []ScriptTestAssertion{
			{
				Query: "show create table t1",
				Expected: []sql.Row{{"t1",
					"CREATE TABLE `t1` (\n" +
						"  `pk` int NOT NULL,\n" +
						"  `d` datetime,\n" +
						"  PRIMARY KEY (`pk`)\n" +
						") ENGINE=InnoDB DEFAULT CHARSET=utf8mb4 COLLATE=utf8mb4_0900_bin"}},
			},
			{
				Query:    "insert into t1 values (1, '2020-01-01 00:00:00.123456')",
				Expected: []sql.Row{{types.NewOkResult(1)}},
			},
			{
				Query:    "select * from t1 order by pk",
				Expected: []sql.Row{{1, MustParseTime(time.DateTime, "2020-01-01 00:00:00")}},
			},
			{
				Query: "show create table t2",
				Expected: []sql.Row{{"t2",
					"CREATE TABLE `t2` (\n" +
						"  `pk` int NOT NULL,\n" +
						"  `d` datetime(3),\n" +
						"  PRIMARY KEY (`pk`)\n" +
						") ENGINE=InnoDB DEFAULT CHARSET=utf8mb4 COLLATE=utf8mb4_0900_bin"}},
			},
			{
				Query:    "insert into t2 values (1, '2020-01-01 00:00:00.123456')",
				Expected: []sql.Row{{types.NewOkResult(1)}},
			},
			{
				Query:    "select * from t2 order by pk",
				Expected: []sql.Row{{1, MustParseTime(time.RFC3339Nano, "2020-01-01T00:00:00.123000000Z")}},
			},
			{
				Query: "show create table t3",
				Expected: []sql.Row{{"t3",
					"CREATE TABLE `t3` (\n" +
						"  `pk` int NOT NULL,\n" +
						"  `d` datetime(6),\n" +
						"  PRIMARY KEY (`pk`)\n" +
						") ENGINE=InnoDB DEFAULT CHARSET=utf8mb4 COLLATE=utf8mb4_0900_bin"}},
			},
			{
				Query:    "insert into t3 values (1, '2020-01-01 00:00:00.123456')",
				Expected: []sql.Row{{types.NewOkResult(1)}},
			},
			{
				Query:    "select * from t3 order by pk",
				Expected: []sql.Row{{1, MustParseTime(time.RFC3339Nano, "2020-01-01T00:00:00.123456000Z")}},
			},
			{
				Query:       "create table t4 (pk int primary key, d datetime(-1))",
				ExpectedErr: sql.ErrSyntaxError,
			},
			{
				Query:          "create table t4 (pk int primary key, d datetime(7))",
				ExpectedErrStr: "DATETIME supports precision from 0 to 6",
			},
			{
				Query:       "CREATE TABLE tt (pk int primary key, d datetime(3) default current_timestamp(6))",
				ExpectedErr: sql.ErrInvalidColumnDefaultValue,
			},
			{
				Query:       "CREATE TABLE tt (pk int primary key, d datetime(6) default current_timestamp(3))",
				ExpectedErr: sql.ErrInvalidColumnDefaultValue,
			},
			{
				Query:    "CREATE TABLE tt (pk int primary key, d datetime(6) default current_timestamp(6))",
				Expected: []sql.Row{{types.NewOkResult(0)}},
			},
		},
	},
	{
		Name: "timestamp precision",
		SetUpScript: []string{
			"CREATE TABLE t1 (pk int primary key, d timestamp)",
			"CREATE TABLE t2 (pk int primary key, d timestamp(3))",
			"CREATE TABLE t3 (pk int primary key, d timestamp(6))",
		},
		Assertions: []ScriptTestAssertion{
			{
				Query: "show create table t1",
				Expected: []sql.Row{{"t1",
					"CREATE TABLE `t1` (\n" +
						"  `pk` int NOT NULL,\n" +
						"  `d` timestamp,\n" +
						"  PRIMARY KEY (`pk`)\n" +
						") ENGINE=InnoDB DEFAULT CHARSET=utf8mb4 COLLATE=utf8mb4_0900_bin"}},
			},
			{
				Query:    "insert into t1 values (1, '2020-01-01 00:00:00.123456')",
				Expected: []sql.Row{{types.NewOkResult(1)}},
			},
			{
				SkipResultCheckOnServerEngine: true, // the nanosecond is returned over the wire
				Query:                         "select * from t1 order by pk",
				Expected:                      []sql.Row{{1, MustParseTime(time.DateTime, "2020-01-01 00:00:00")}},
			},
			{
				Query: "show create table t2",
				Expected: []sql.Row{{"t2",
					"CREATE TABLE `t2` (\n" +
						"  `pk` int NOT NULL,\n" +
						"  `d` timestamp(3),\n" +
						"  PRIMARY KEY (`pk`)\n" +
						") ENGINE=InnoDB DEFAULT CHARSET=utf8mb4 COLLATE=utf8mb4_0900_bin"}},
			},
			{
				Query:    "insert into t2 values (1, '2020-01-01 00:00:00.123456')",
				Expected: []sql.Row{{types.NewOkResult(1)}},
			},
			{
				SkipResultCheckOnServerEngine: true, // the nanosecond is returned over the wire
				Query:                         "select * from t2 order by pk",
				Expected:                      []sql.Row{{1, MustParseTime(time.RFC3339Nano, "2020-01-01T00:00:00.123000000Z")}},
			},
			{
				Query: "show create table t3",
				Expected: []sql.Row{{"t3",
					"CREATE TABLE `t3` (\n" +
						"  `pk` int NOT NULL,\n" +
						"  `d` timestamp(6),\n" +
						"  PRIMARY KEY (`pk`)\n" +
						") ENGINE=InnoDB DEFAULT CHARSET=utf8mb4 COLLATE=utf8mb4_0900_bin"}},
			},
			{
				Query:    "insert into t3 values (1, '2020-01-01 00:00:00.123456')",
				Expected: []sql.Row{{types.NewOkResult(1)}},
			},
			{
				SkipResultCheckOnServerEngine: true, // the nanosecond is returned over the wire
				Query:                         "select * from t3 order by pk",
				Expected:                      []sql.Row{{1, MustParseTime(time.RFC3339Nano, "2020-01-01T00:00:00.123456000Z")}},
			},
			{
				Query:       "create table t4 (pk int primary key, d TIMESTAMP(-1))",
				ExpectedErr: sql.ErrSyntaxError,
			},
			{
				Query:          "create table t4 (pk int primary key, d TIMESTAMP(7))",
				ExpectedErrStr: "TIMESTAMP supports precision from 0 to 6",
			},
		},
	},
	{
		Name: "Identifier lengths",
		SetUpScript: []string{
			"create table parent (a int primary key)",
		},
		Assertions: []ScriptTestAssertion{
			{
				// 64 characters
				Query:    "create table abcdefghijklmnopqrstuvwxyzabcdefghijklmnopqrstuvwxyzabcdefghijkl (a int primary key)",
				Expected: []sql.Row{{types.NewOkResult(0)}},
			},
			{
				// 65 characters
				Query:       "create table abcdefghijklmnopqrstuvwxyzabcdefghijklmnopqrstuvwxyzabcdefghijklm (a int primary key)",
				ExpectedErr: sql.ErrInvalidIdentifier,
			},
			{
				// 64 characters
				Query:    "create table a (abcdefghijklmnopqrstuvwxyzabcdefghijklmnopqrstuvwxyzabcdefghijkl int primary key)",
				Expected: []sql.Row{{types.NewOkResult(0)}},
			},
			{
				// 65 characters
				Query:       "create table a (abcdefghijklmnopqrstuvwxyzabcdefghijklmnopqrstuvwxyzabcdefghijklm int primary key)",
				ExpectedErr: sql.ErrInvalidIdentifier,
			},
			{
				// 64 characters
				Query:    "create table b (a int primary key, constraint abcdefghijklmnopqrstuvwxyzabcdefghijklmnopqrstuvwxyzabcdefghijkl check (a > 0))",
				Expected: []sql.Row{{types.NewOkResult(0)}},
			},
			{
				// 65 characters
				Query:       "create table b (a int primary key, constraint abcdefghijklmnopqrstuvwxyzabcdefghijklmnopqrstuvwxyzabcdefghijklm check (a > 0))",
				ExpectedErr: sql.ErrInvalidIdentifier,
			},
			{
				// 64 characters
				Query:    "create table c (a int primary key, b int, key abcdefghijklmnopqrstuvwxyzabcdefghijklmnopqrstuvwxyzabcdefghijkl (b))",
				Expected: []sql.Row{{types.NewOkResult(0)}},
			},
			{
				// 65 characters
				Query:       "create table c (a int primary key, b int, key abcdefghijklmnopqrstuvwxyzabcdefghijklmnopqrstuvwxyzabcdefghijklm (b))",
				ExpectedErr: sql.ErrInvalidIdentifier,
			},
			{
				// 64 characters
				Query:    "create table d (a int primary key, constraint abcdefghijklmnopqrstuvwxyzabcdefghijklmnopqrstuvwxyzabcdefghijkl foreign key (a) references parent(a))",
				Expected: []sql.Row{{types.NewOkResult(0)}},
			},
			{
				// 65 characters
				Query:       "create table d (a int primary key, constraint abcdefghijklmnopqrstuvwxyzabcdefghijklmnopqrstuvwxyzabcdefghijklm foreign key (a) references parent(a))",
				ExpectedErr: sql.ErrInvalidIdentifier,
			},
		},
	},
	{
		Name: "case insensitive column name uniqueness",
		Assertions: []ScriptTestAssertion{
			{
				Query:       "create table t1 (abc int, abc int)",
				ExpectedErr: sql.ErrDuplicateColumn,
			},
			{
				Query:       "create table t2 (ABC int, ABC int)",
				ExpectedErr: sql.ErrDuplicateColumn,
			},
			{
				Query:       "create table t3 (a int, A int)",
				ExpectedErr: sql.ErrDuplicateColumn,
			},
			{
				Query:       "create table t4 (abc int, def int, Abc int)",
				ExpectedErr: sql.ErrDuplicateColumn,
			},
		},
	},
	{
		Name: "valid character set and collation options",
		SetUpScript: []string{
			"create table parent (a int primary key)",
		},
		Assertions: []ScriptTestAssertion{
			{
				Query:       `CREATE TABLE t1 (pk varbinary(10) primary key collate utf8mb4_0900_bin)`,
				ExpectedErr: types.ErrBinaryCollation,
			},
			{
				Query:       `CREATE TABLE t1 (pk varbinary(10) primary key charset utf8mb4_0900_bin)`,
				ExpectedErr: types.ErrCharacterSetOnInvalidType,
			},
			{
				Query:       `CREATE TABLE t1 (pk varbinary(10) primary key character set utf8mb4)`,
				ExpectedErr: types.ErrCharacterSetOnInvalidType,
			},
			{
				Query:       `CREATE TABLE t1 (pk varbinary(10) primary key charset utf8mb4 collate utf8mb4_0900_bin)`,
				ExpectedErr: types.ErrCharacterSetOnInvalidType,
			},
			{
				Query:       `CREATE TABLE t1 (pk varbinary(10) primary key character set utf8mb4 collate utf8mb4_0900_bin)`,
				ExpectedErr: types.ErrCharacterSetOnInvalidType,
			},
			{
				Query:       `CREATE TABLE t1 (pk int primary key character set utf8mb4)`,
				ExpectedErr: types.ErrCharacterSetOnInvalidType,
			},
			{
				Query:          `create table t (i int, primary key(i)) charset=utf8mb4 collate=utf8mb3_esperanto_ci;`,
				ExpectedErrStr: "utf8mb4 is not a valid character set for utf8mb3_esperanto_ci",
			},
			{
				Query:    `create table t (i int, primary key(i)) charset=utf8mb4 collate=utf8mb4_esperanto_ci;`,
				Expected: []sql.Row{{types.NewOkResult(0)}},
			},
		},
	},
	{
		Name:        "table charset options",
		SetUpScript: []string{},
		Assertions: []ScriptTestAssertion{
			{
				Query:    `create table t1 (i int) charset latin1`,
				Expected: []sql.Row{{types.NewOkResult(0)}},
			},
			{
				Query: `show create table t1`,
				Expected: []sql.Row{
					{"t1", "CREATE TABLE `t1` (\n" +
						"  `i` int\n" +
						") ENGINE=InnoDB DEFAULT CHARSET=latin1 COLLATE=latin1_swedish_ci"},
				},
			},
			{
				Query:    `create table t2 (i int) character set latin1`,
				Expected: []sql.Row{{types.NewOkResult(0)}},
			},
			{
				Query: `show create table t2`,
				Expected: []sql.Row{
					{"t2", "CREATE TABLE `t2` (\n" +
						"  `i` int\n" +
						") ENGINE=InnoDB DEFAULT CHARSET=latin1 COLLATE=latin1_swedish_ci"},
				},
			},
			{
				Query:    `create table t3 (i int) charset binary`,
				Expected: []sql.Row{{types.NewOkResult(0)}},
			},
			{
				Query: `show create table t3`,
				Expected: []sql.Row{
					{"t3", "CREATE TABLE `t3` (\n" +
						"  `i` int\n" +
						") ENGINE=InnoDB DEFAULT CHARSET=binary COLLATE=binary"},
				},
			},
			{
				Query:    `create table t4 (i int) character set binary`,
				Expected: []sql.Row{{types.NewOkResult(0)}},
			},
			{
				Query: `show create table t4`,
				Expected: []sql.Row{
					{"t4", "CREATE TABLE `t4` (\n" +
						"  `i` int\n" +
						") ENGINE=InnoDB DEFAULT CHARSET=binary COLLATE=binary"},
				},
			},
		},
	},
	{
		Name: "if not exists option blocks",
		SetUpScript: []string{
			"create table t1 (i int, index (i));",
		},
		Assertions: []ScriptTestAssertion{
			{
				Query: "show create table t1",
				Expected: []sql.Row{
					{"t1", "CREATE TABLE `t1` (\n" +
						"  `i` int,\n" +
						"  KEY `i` (`i`)\n" +
						") ENGINE=InnoDB DEFAULT CHARSET=utf8mb4 COLLATE=utf8mb4_0900_bin",
					},
				},
			},

			{
				Query:    "create table if not exists t1 (i int, index (i));",
				Expected: []sql.Row{{types.NewOkResult(0)}},
			},
			{
				Query: "show create table t1",
				Expected: []sql.Row{
					{"t1", "CREATE TABLE `t1` (\n" +
						"  `i` int,\n" +
						"  KEY `i` (`i`)\n" +
						") ENGINE=InnoDB DEFAULT CHARSET=utf8mb4 COLLATE=utf8mb4_0900_bin",
					},
				},
			},

			{
				Query:    "create table if not exists t1 (i int, index notthesamename (i));",
				Expected: []sql.Row{{types.NewOkResult(0)}},
			},
			{
				Query: "show create table t1",
				Expected: []sql.Row{
					{"t1", "CREATE TABLE `t1` (\n" +
						"  `i` int,\n" +
						"  KEY `i` (`i`)\n" +
						") ENGINE=InnoDB DEFAULT CHARSET=utf8mb4 COLLATE=utf8mb4_0900_bin",
					},
				},
			},

			{
				Query:    "create table if not exists t1 (i int primary key, foreign key (i) references t1(i));",
				Expected: []sql.Row{{types.NewOkResult(0)}},
			},
			{
				Query: "show create table t1",
				Expected: []sql.Row{
					{"t1", "CREATE TABLE `t1` (\n" +
						"  `i` int,\n" +
						"  KEY `i` (`i`)\n" +
						") ENGINE=InnoDB DEFAULT CHARSET=utf8mb4 COLLATE=utf8mb4_0900_bin",
					},
				},
			},

			{
				Query:    "create table if not exists t1 (i int, check (i > 10));",
				Expected: []sql.Row{{types.NewOkResult(0)}},
			},
			{
				Query: "show create table t1",
				Expected: []sql.Row{
					{"t1", "CREATE TABLE `t1` (\n" +
						"  `i` int,\n" +
						"  KEY `i` (`i`)\n" +
						") ENGINE=InnoDB DEFAULT CHARSET=utf8mb4 COLLATE=utf8mb4_0900_bin",
					},
				},
			},
		},
	},
	{
		Name: "create table with select preserves default",
		SetUpScript: []string{
			"create table a (i int primary key, j int default 100);",
			"create table b (x int primary key, y int default 200);",
			"create table c (p int primary key, q int default 300, u int as (q));",
		},
		Assertions: []ScriptTestAssertion{
			{
				Query: "create table t1 select * from a;",
				Expected: []sql.Row{
					{types.NewOkResult(0)},
				},
			},
			{
				Query: "show create table t1;",
				Expected: []sql.Row{
					{"t1", "CREATE TABLE `t1` (\n" +
						"  `i` int NOT NULL,\n" +
						"  `j` int DEFAULT '100'\n" +
						") ENGINE=InnoDB DEFAULT CHARSET=utf8mb4 COLLATE=utf8mb4_0900_bin"},
				},
			},

			{
				Query: "create table t2 select j from a;",
				Expected: []sql.Row{
					{types.NewOkResult(0)},
				},
			},
			{
				Query: "show create table t2;",
				Expected: []sql.Row{
					{"t2", "CREATE TABLE `t2` (\n" +
						"  `j` int DEFAULT '100'\n" +
						") ENGINE=InnoDB DEFAULT CHARSET=utf8mb4 COLLATE=utf8mb4_0900_bin"},
				},
			},

			{
				Query: "create table t3 select j as i from a;",
				Expected: []sql.Row{
					{types.NewOkResult(0)},
				},
			},
			{
				Query: "show create table t3;",
				Expected: []sql.Row{
					{"t3", "CREATE TABLE `t3` (\n" +
						"  `i` int DEFAULT '100'\n" +
						") ENGINE=InnoDB DEFAULT CHARSET=utf8mb4 COLLATE=utf8mb4_0900_bin"},
				},
			},

			{
				Query: "create table t4 select j + 1 from a;",
				Expected: []sql.Row{
					{types.NewOkResult(0)},
				},
			},
			{
				Query: "show create table t4;",
				Expected: []sql.Row{
					{"t4", "CREATE TABLE `t4` (\n" +
						"  `j + 1` bigint\n" +
						") ENGINE=InnoDB DEFAULT CHARSET=utf8mb4 COLLATE=utf8mb4_0900_bin"},
				},
			},

			{
				Query: "create table t5 select a.j from a;",
				Expected: []sql.Row{
					{types.NewOkResult(0)},
				},
			},
			{
				Query: "show create table t5;",
				Expected: []sql.Row{
					{"t5", "CREATE TABLE `t5` (\n" +
						"  `j` int DEFAULT '100'\n" +
						") ENGINE=InnoDB DEFAULT CHARSET=utf8mb4 COLLATE=utf8mb4_0900_bin"},
				},
			},

			{
				Query: "create table t6 select sqa.j from (select i, j from a) sqa;",
				Expected: []sql.Row{
					{types.NewOkResult(0)},
				},
			},
			{
				Query: "show create table t6;",
				Expected: []sql.Row{
					{"t6", "CREATE TABLE `t6` (\n" +
						"  `j` int DEFAULT '100'\n" +
						") ENGINE=InnoDB DEFAULT CHARSET=utf8mb4 COLLATE=utf8mb4_0900_bin"},
				},
			},

			{
				Query: "create table t7 select (select j from a) sq from dual;",
				Expected: []sql.Row{
					{types.NewOkResult(1)}, // ???
				},
			},
			{
				Query: "show create table t7;",
				Expected: []sql.Row{
					{"t7", "CREATE TABLE `t7` (\n" +
						"  `sq` int\n" +
						") ENGINE=InnoDB DEFAULT CHARSET=utf8mb4 COLLATE=utf8mb4_0900_bin"},
				},
			},

			{
				Query: "create table t8 select * from (select * from a) a join (select * from b) b;",
				Expected: []sql.Row{
					{types.NewOkResult(0)},
				},
			},
			{
				Query: "show create table t8;",
				Expected: []sql.Row{
					{"t8", "CREATE TABLE `t8` (\n" +
						"  `i` int NOT NULL,\n" +
						"  `j` int DEFAULT '100',\n" +
						"  `x` int NOT NULL,\n" +
						"  `y` int DEFAULT '200'\n" +
						") ENGINE=InnoDB DEFAULT CHARSET=utf8mb4 COLLATE=utf8mb4_0900_bin"},
				},
			},

			{
				Query: `create table t9 select * from json_table('[{"c1": 1}]', '$[*]' columns (c1 int path '$.c1' default '100' on empty)) as jt;`,
				Expected: []sql.Row{
					{types.NewOkResult(1)},
				},
			},
			{
				Query: "show create table t9;",
				Expected: []sql.Row{
					{"t9", "CREATE TABLE `t9` (\n" +
						"  `c1` int NOT NULL\n" +
						") ENGINE=InnoDB DEFAULT CHARSET=utf8mb4 COLLATE=utf8mb4_0900_bin"},
				},
			},

			{
				Skip:  true, // syntax unsupported
				Query: `create table t10 (select j from a) union (select y from b);`,
				Expected: []sql.Row{
					{types.NewOkResult(0)},
				},
			},
			{
				Skip:  true, // syntax unsupported
				Query: "show create table t10;",
				Expected: []sql.Row{
					{"t9", "CREATE TABLE `t9` (\n" +
						"  `c1` int NOT NULL\n" +
						") ENGINE=InnoDB DEFAULT CHARSET=utf8mb4 COLLATE=utf8mb4_0900_bin"},
				},
			},

			{
				Query: "create table t11 select sum(j) over() as jj from a;",
				Expected: []sql.Row{
					{types.NewOkResult(0)},
				},
			},
			{
				Query: "show create table t11;",
				Expected: []sql.Row{
					{"t11", "CREATE TABLE `t11` (\n" +
						"  `jj` decimal(32,0)\n" +
						") ENGINE=InnoDB DEFAULT CHARSET=utf8mb4 COLLATE=utf8mb4_0900_bin"},
				},
			},

			{
				Query: "create table t12 select j from a group by j;",
				Expected: []sql.Row{
					{types.NewOkResult(0)},
				},
			},
			{
				Query: "show create table t12;",
				Expected: []sql.Row{
					{"t12", "CREATE TABLE `t12` (\n" +
						"  `j` int DEFAULT '100'\n" +
						") ENGINE=InnoDB DEFAULT CHARSET=utf8mb4 COLLATE=utf8mb4_0900_bin"},
				},
			},

			{
				Query: "create table t13 select * from c;",
				Expected: []sql.Row{
					{types.NewOkResult(0)},
				},
			},
			{
				Query: "show create table t13;",
				Expected: []sql.Row{
					{"t13", "CREATE TABLE `t13` (\n" +
						"  `p` int NOT NULL,\n" +
						"  `q` int DEFAULT '300',\n" +
						"  `u` int\n" +
						") ENGINE=InnoDB DEFAULT CHARSET=utf8mb4 COLLATE=utf8mb4_0900_bin"},
				},
			},
		},
	},
	{
		Name: "CREATE TABLE with index AS SELECT preserves defaults",
		// PostgreSQL does not support inline INDEX declarations in CREATE TABLE AS SELECT.
		Dialect: "mysql",
		SetUpScript: []string{
			"CREATE TABLE source_entries (id VARCHAR(512) DEFAULT NULL, label VARCHAR(20) DEFAULT 'abc')",
			"INSERT INTO source_entries VALUES ('row', 'value')",
			"CREATE TABLE mat_entries (INDEX mat_entries_id (id(255))) AS SELECT * FROM source_entries",
		},
		Assertions: []ScriptTestAssertion{
			{
				Query:    "SELECT * FROM mat_entries",
				Expected: []sql.Row{{"row", "value"}},
			},
			{
				Query: "INSERT INTO mat_entries VALUES (DEFAULT, DEFAULT)",
			},
			{
				Query:    "SELECT * FROM mat_entries ORDER BY id",
				Expected: []sql.Row{{nil, "abc"}, {"row", "value"}},
			},
			{
				Query:    "SELECT * FROM source_entries",
				Expected: []sql.Row{{"row", "value"}},
			},
		},
	},
	{
		Name: "create table columns from aggregate functions",
		SetUpScript: []string{
			"create table t1 (i int)",
			"insert into t1 values (1)",
			"create table t2 select sum(i), max(i), min(i), avg(i) from t1",
		},
		Assertions: []ScriptTestAssertion{
			{
				Query: "show create table t2;",
				Expected: []sql.Row{
					{"t2", "CREATE TABLE `t2` (\n" +
						"  `sum(i)` decimal(32,0),\n" +
						"  `max(i)` int,\n" +
						"  `min(i)` int,\n" +
						"  `avg(i)` decimal(14,4)\n" +
						") ENGINE=InnoDB DEFAULT CHARSET=utf8mb4 COLLATE=utf8mb4_0900_bin"},
				},
			},
		},
	},
	{
		// https://github.com/dolthub/dolt/issues/12385
		Name: "CREATE TABLE AS SELECT with nullable MIN and MAX",
		SetUpScript: []string{
			"CREATE TABLE source_answers (id INT PRIMARY KEY, grp INT NOT NULL, title VARCHAR(100), answer VARCHAR(100))",
			"INSERT INTO source_answers VALUES (1, 1, 'Business email address', 'a@test.com'), (2, 1, 'Other field', 'foo'), (3, 2, 'Other field', 'bar')",
		},
		Assertions: []ScriptTestAssertion{
			{
				Query: `CREATE TABLE grouped_answers AS
					SELECT grp,
						MIN(CASE WHEN title = 'Business email address' THEN answer END) AS min_answer,
						MAX(CASE WHEN title = 'Business email address' THEN answer END) AS max_answer
					FROM source_answers GROUP BY grp`,
				Expected: []sql.Row{{types.NewOkResult(2)}},
			},
			{
				Query:    "SELECT * FROM grouped_answers ORDER BY grp",
				Expected: []sql.Row{{1, "a@test.com", "a@test.com"}, {2, nil, nil}},
			},
			{
				Query:    "CREATE TABLE empty_answers AS SELECT MIN(id) AS min_id, MAX(id) AS max_id FROM source_answers WHERE id < 0",
				Expected: []sql.Row{{types.NewOkResult(1)}},
			},
			{
				Query:    "SELECT * FROM empty_answers",
				Expected: []sql.Row{{nil, nil}},
			},
		},
	},
	{
		// https://github.com/dolthub/dolt/issues/12516
		Name: "CREATE TABLE AS SELECT with outer join",
		SetUpScript: []string{
			"CREATE TABLE parent (id VARCHAR(10) NOT NULL PRIMARY KEY)",
			"CREATE TABLE mapping (prior_id VARCHAR(10) NOT NULL, next_id VARCHAR(10) NOT NULL, val INT NOT NULL)",
			"CREATE TABLE mapping2 (id VARCHAR(10) NOT NULL, tag VARCHAR(10) NOT NULL)",
			"CREATE TABLE mapping_using (id VARCHAR(10) NOT NULL, next_id VARCHAR(10) NOT NULL)",
			"INSERT INTO parent VALUES ('A'), ('B')",
			"INSERT INTO mapping VALUES ('A', 'X', 5)",
			"INSERT INTO mapping2 VALUES ('X', 'T1')",
			"INSERT INTO mapping_using VALUES ('A', 'X')",
		},
		Assertions: []ScriptTestAssertion{
			{
				Query: `CREATE TABLE ctas_left AS
					SELECT p.id, m.next_id
					FROM parent p
					LEFT JOIN mapping m ON p.id = m.prior_id`,
				Expected: []sql.Row{{types.NewOkResult(2)}},
			},
			{
				Query:    "SELECT * FROM ctas_left ORDER BY id",
				Expected: []sql.Row{{"A", "X"}, {"B", nil}},
			},
			{
				Query:    "SHOW CREATE TABLE ctas_left",
				Expected: []sql.Row{{"ctas_left", "CREATE TABLE `ctas_left` (\n  `id` varchar(10) NOT NULL,\n  `next_id` varchar(10)\n) ENGINE=InnoDB DEFAULT CHARSET=utf8mb4 COLLATE=utf8mb4_0900_bin"}},
			},
			{
				Query: `CREATE TABLE ctas_right AS
					SELECT p.id, m.next_id
					FROM mapping m
					RIGHT JOIN parent p ON p.id = m.prior_id`,
				Expected: []sql.Row{{types.NewOkResult(2)}},
			},
			{
				Query:    "SELECT * FROM ctas_right ORDER BY id",
				Expected: []sql.Row{{"A", "X"}, {"B", nil}},
			},
			{
				Query:    "SHOW CREATE TABLE ctas_right",
				Expected: []sql.Row{{"ctas_right", "CREATE TABLE `ctas_right` (\n  `id` varchar(10) NOT NULL,\n  `next_id` varchar(10)\n) ENGINE=InnoDB DEFAULT CHARSET=utf8mb4 COLLATE=utf8mb4_0900_bin"}},
			},
			{
				Query: `CREATE TABLE ctas_full AS
					SELECT p.id, m.next_id
					FROM parent p
					FULL OUTER JOIN mapping m ON p.id = m.prior_id`,
				Expected: []sql.Row{{types.NewOkResult(2)}},
			},
			{
				Query:    "SELECT * FROM ctas_full ORDER BY id",
				Expected: []sql.Row{{"A", "X"}, {"B", nil}},
			},
			{
				Query:    "SHOW CREATE TABLE ctas_full",
				Expected: []sql.Row{{"ctas_full", "CREATE TABLE `ctas_full` (\n  `id` varchar(10),\n  `next_id` varchar(10)\n) ENGINE=InnoDB DEFAULT CHARSET=utf8mb4 COLLATE=utf8mb4_0900_bin"}},
			},
			{
				Query: `CREATE TABLE ctas_chained AS
					SELECT p.id, m.next_id, m2.tag
					FROM parent p
					LEFT JOIN mapping m ON p.id = m.prior_id
					LEFT JOIN mapping2 m2 ON m.next_id = m2.id`,
				Expected: []sql.Row{{types.NewOkResult(2)}},
			},
			{
				Query:    "SELECT * FROM ctas_chained ORDER BY id",
				Expected: []sql.Row{{"A", "X", "T1"}, {"B", nil, nil}},
			},
			{
				Query: `CREATE TABLE ctas_nested AS
					SELECT p.id, m.next_id, m2.tag
					FROM parent p
					LEFT JOIN (mapping m INNER JOIN mapping2 m2 ON m.next_id = m2.id) ON p.id = m.prior_id`,
				Expected: []sql.Row{{types.NewOkResult(2)}},
			},
			{
				Query:    "SELECT * FROM ctas_nested ORDER BY id",
				Expected: []sql.Row{{"A", "X", "T1"}, {"B", nil, nil}},
			},
			{
				Query: `CREATE TABLE ctas_exprs AS
					SELECT p.id, COALESCE(m.next_id, 'none') AS c_id, 'lit' AS lit_col, m.val + 1 AS val_plus_one
					FROM parent p
					LEFT JOIN mapping m ON p.id = m.prior_id`,
				Expected: []sql.Row{{types.NewOkResult(2)}},
			},
			{
				Query:    "SELECT * FROM ctas_exprs ORDER BY id",
				Expected: []sql.Row{{"A", "X", "lit", int64(6)}, {"B", "none", "lit", nil}},
			},
			{
				Query:    "SHOW CREATE TABLE ctas_exprs",
				Expected: []sql.Row{{"ctas_exprs", "CREATE TABLE `ctas_exprs` (\n  `id` varchar(10) NOT NULL,\n  `c_id` longtext NOT NULL,\n  `lit_col` longtext NOT NULL,\n  `val_plus_one` bigint\n) ENGINE=InnoDB DEFAULT CHARSET=utf8mb4 COLLATE=utf8mb4_0900_bin"}},
			},
			{
				Query: `CREATE TABLE ctas_derived AS
					SELECT p.id, d.next_id
					FROM parent p
					LEFT JOIN (SELECT prior_id, next_id FROM mapping) d ON p.id = d.prior_id`,
				Expected: []sql.Row{{types.NewOkResult(2)}},
			},
			{
				Query:    "SELECT * FROM ctas_derived ORDER BY id",
				Expected: []sql.Row{{"A", "X"}, {"B", nil}},
			},
			{
				Query: `CREATE TABLE ctas_explicit (id VARCHAR(10) NOT NULL, next_id VARCHAR(10) NULL) AS
					SELECT p.id, m.next_id
					FROM parent p
					LEFT JOIN mapping m ON p.id = m.prior_id`,
				Expected: []sql.Row{{types.NewOkResult(2)}},
			},
			{
				Query:    "SELECT * FROM ctas_explicit ORDER BY id",
				Expected: []sql.Row{{"A", "X"}, {"B", nil}},
			},
			{
				Query: `CREATE TABLE ctas_left_using AS
					SELECT id, next_id
					FROM parent
					LEFT JOIN mapping_using USING (id)`,
				Expected: []sql.Row{{types.NewOkResult(2)}},
			},
			{
				Query:    "SELECT * FROM ctas_left_using ORDER BY id",
				Expected: []sql.Row{{"A", "X"}, {"B", nil}},
			},
			{
				Query:    "SHOW CREATE TABLE ctas_left_using",
				Expected: []sql.Row{{"ctas_left_using", "CREATE TABLE `ctas_left_using` (\n  `id` varchar(10) NOT NULL,\n  `next_id` varchar(10)\n) ENGINE=InnoDB DEFAULT CHARSET=utf8mb4 COLLATE=utf8mb4_0900_bin"}},
			},
			{
				Query: `CREATE TABLE ctas_nat_right AS
					SELECT id, next_id
					FROM mapping_using
					NATURAL RIGHT JOIN parent`,
				Expected: []sql.Row{{types.NewOkResult(2)}},
			},
			{
				Query:    "SELECT * FROM ctas_nat_right ORDER BY id",
				Expected: []sql.Row{{"A", "X"}, {"B", nil}},
			},
			{
				Query: `CREATE TABLE ctas_lateral AS
					SELECT p.id, l.next_id
					FROM parent p
					LEFT JOIN LATERAL (SELECT m.next_id FROM mapping m WHERE m.prior_id = p.id) l ON TRUE`,
				Expected: []sql.Row{{types.NewOkResult(2)}},
			},
			{
				Query:    "SELECT * FROM ctas_lateral ORDER BY id",
				Expected: []sql.Row{{"A", "X"}, {"B", nil}},
			},
			{
				Query:    "SHOW CREATE TABLE ctas_lateral",
				Expected: []sql.Row{{"ctas_lateral", "CREATE TABLE `ctas_lateral` (\n  `id` varchar(10) NOT NULL,\n  `next_id` varchar(10)\n) ENGINE=InnoDB DEFAULT CHARSET=utf8mb4 COLLATE=utf8mb4_0900_bin"}},
			},
		},
	},
}

var CreateTableInSubroutineTests = []ScriptTest{
	//TODO: Match MySQL behavior (https://github.com/dolthub/dolt/issues/8053)
	{
		// Skipped because Dolt doesn't support this, although MySQL does.
		Name: "procedure contains CREATE TABLE AS",
		Assertions: []ScriptTestAssertion{
			{
				Query: "CREATE PROCEDURE foo() CREATE TABLE bar AS SELECT 1;",
				Skip:  true,
			},
			{
				Query: "CALL foo();",
				Skip:  true,
			},
			{
				Query:    "SELECT * from bar;",
				Expected: []sql.Row{{1}},
				Skip:     true,
			},
		},
	},
	{
		Name: "event contains CREATE TABLE AS",
		//TODO: Verify that event executes correctly. (https://github.com/dolthub/dolt/issues/8053)
		Assertions: []ScriptTestAssertion{
			{
				Query: "CREATE EVENT foo ON SCHEDULE EVERY 1 YEAR DO CREATE TABLE bar AS SELECT 1;",
			},
		},
	},
	{
		Name: "trigger contains CREATE TABLE AS",
		SetUpScript: []string{
			"CREATE TABLE t (pk INT PRIMARY KEY);",
		},
		Assertions: []ScriptTestAssertion{
			{
				// As in MySQL, a trigger can't contain a statement that commits implicitly.
				Query:       "CREATE TRIGGER foo AFTER UPDATE ON t FOR EACH ROW BEGIN CREATE TABLE bar AS SELECT 1; END;",
				ExpectedErr: sql.ErrCommitNotAllowedInSubStatement,
			},
		},
	},
}

var BrokenCreateTableQueries = []WriteQueryTest{
	{
		WriteQuery:          `create table t1 (b blob, primary key(b(1)))`,
		ExpectedWriteResult: []sql.Row{{types.NewOkResult(0)}},
		SelectQuery:         `show create table t1`,
		ExpectedSelect:      []sql.Row{{"t1", "CREATE TABLE `t1` (\n  `b` blob NOT NULL,\n  PRIMARY KEY (`b`(1))\n) ENGINE=InnoDB DEFAULT CHARSET=utf8mb4 COLLATE=utf8mb4_0900_bin"}},
	},
	{
		WriteQuery:          `create table t1 (b1 blob, b2 blob, primary key(b1(123), b2(456)))`,
		ExpectedWriteResult: []sql.Row{{types.NewOkResult(0)}},
		SelectQuery:         `show create table t1`,
		ExpectedSelect:      []sql.Row{{"t1", "CREATE TABLE `t1` (\n  `b1` blob NOT NULL,\n  `b2` blob NOT NULL,\n  PRIMARY KEY (`b1`(123),`b2`(456))\n) ENGINE=InnoDB DEFAULT CHARSET=utf8mb4 COLLATE=utf8mb4_0900_bin"}},
	},
	{
		WriteQuery:          `create table t1 (i int, b1 blob, b2 blob, primary key(b1(123), b2(456), i))`,
		ExpectedWriteResult: []sql.Row{{types.NewOkResult(0)}},
		SelectQuery:         `show create table t1`,
		ExpectedSelect:      []sql.Row{{"t1", "CREATE TABLE `t1` (\n  `i` int NOT NULL,\n  `b1` blob NOT NULL,\n  `b2` blob NOT NULL,\n  PRIMARY KEY (`b1`(123),`b2`(456),`i`)\n) ENGINE=InnoDB DEFAULT CHARSET=utf8mb4 COLLATE=utf8mb4_0900_bin"}},
	},
}

// CreateTableScripts contains self-contained table definitions script tests.
var CreateTableScripts = []ScriptTest{
	{
		// https://github.com/dolthub/dolt/issues/9872
		Name:        "TEXT(m) syntax support",
		SetUpScript: []string{},
		Dialect:     "mysql",
		Assertions: []ScriptTestAssertion{
			{
				Query: "CREATE TABLE task_instance_note (ti_id VARCHAR(36) NOT NULL, user_id VARCHAR(128), content TEXT(1000), created_at TIMESTAMP(6) NOT NULL, updated_at TIMESTAMP(6) NOT NULL, CONSTRAINT task_instance_note_pkey PRIMARY KEY (ti_id))",
				Expected: []sql.Row{
					{types.NewOkResult(0)},
				},
			},
			{
				Query: "DESCRIBE task_instance_note",
				Expected: []sql.Row{
					{"ti_id", "varchar(36)", "NO", "PRI", nil, ""},
					{"user_id", "varchar(128)", "YES", "", nil, ""},
					{"content", "text", "YES", "", nil, ""},
					{"created_at", "timestamp(6)", "NO", "", nil, ""},
					{"updated_at", "timestamp(6)", "NO", "", nil, ""},
				},
			},
			{
				Query: "CREATE TABLE tiny (t TEXT(255))",
				Expected: []sql.Row{
					{types.NewOkResult(0)},
				},
			},
			{
				Query: "DESCRIBE tiny",
				Expected: []sql.Row{
					{"t", "tinytext", "YES", "", nil, ""},
				},
			},
			{
				Query: "CREATE TABLE smallt (s TEXT(65535))",
				Expected: []sql.Row{
					{types.NewOkResult(0)},
				},
			},
			{
				Query: "DESCRIBE smallt",
				Expected: []sql.Row{
					{"s", "text", "YES", "", nil, ""},
				},
			},
			{
				Query: "CREATE TABLE mediumt (m TEXT(16777215))",
				Expected: []sql.Row{
					{types.NewOkResult(0)},
				},
			},
			{
				Query: "DESCRIBE mediumt",
				Expected: []sql.Row{
					{"m", "mediumtext", "YES", "", nil, ""},
				},
			},
			{
				Query: "CREATE TABLE longt (l TEXT(4294967295))",
				Expected: []sql.Row{
					{types.NewOkResult(0)},
				},
			},
			{
				Query: "DESCRIBE longt",
				Expected: []sql.Row{
					{"l", "longtext", "YES", "", nil, ""},
				},
			},
			{
				Query: "CREATE TABLE d (t TEXT)",
				Expected: []sql.Row{
					{types.NewOkResult(0)},
				},
			},
			{
				Query: "DESCRIBE d",
				Expected: []sql.Row{
					{"t", "text", "YES", "", nil, ""},
				},
			},
		},
	},
	{
		Name: "create table casing",
		SetUpScript: []string{
			"create table t (lower varchar(20) primary key, UPPER varchar(20), MiXeD varchar(20), un_der varchar(20), `da-sh` varchar(20));",
			"insert into t values ('a','b','c','d','e')",
		},
		Assertions: []ScriptTestAssertion{
			{
				Query: `select * from t`,
				ExpectedColumns: sql.Schema{
					{
						Name: "lower",
						Type: types.MustCreateStringWithDefaults(sqltypes.VarChar, 20),
					},
					{
						Name: "UPPER",
						Type: types.MustCreateStringWithDefaults(sqltypes.VarChar, 20),
					},
					{
						Name: "MiXeD",
						Type: types.MustCreateStringWithDefaults(sqltypes.VarChar, 20),
					},
					{
						Name: "un_der",
						Type: types.MustCreateStringWithDefaults(sqltypes.VarChar, 20),
					},
					{
						Name: "da-sh",
						Type: types.MustCreateStringWithDefaults(sqltypes.VarChar, 20),
					},
				},
				Expected: []sql.Row{{"a", "b", "c", "d", "e"}},
			},
		},
	},
	{
		Name: "CREATE TABLE SELECT Queries",
		SetUpScript: []string{
			`CREATE TABLE t1 (pk int PRIMARY KEY, v1 varchar(10))`,
			`INSERT INTO t1 VALUES (1,"1"), (2,"2"), (3,"3")`,
			`CREATE TABLE t2 AS SELECT * FROM t1`,
			// `CREATE TABLE t3(v0 int) AS SELECT pk FROM t1`, // parser problems
			`CREATE TABLE t3 AS SELECT pk FROM t1`,
			`CREATE TABLE t4 AS SELECT pk, v1 FROM t1`,
			`CREATE TABLE t5 SELECT * FROM t1 ORDER BY pk LIMIT 1`,
		},
		Assertions: []ScriptTestAssertion{
			{
				Query:    `SELECT * FROM t2`,
				Expected: []sql.Row{{1, "1"}, {2, "2"}, {3, "3"}},
			},
			{
				Query:    `SELECT * FROM t3`,
				Expected: []sql.Row{{1}, {2}, {3}},
			},
			{
				Query:    `SELECT * FROM t4`,
				Expected: []sql.Row{{1, "1"}, {2, "2"}, {3, "3"}},
			},
			{
				Query:    `SELECT * FROM t5`,
				Expected: []sql.Row{{1, "1"}},
			},
			{
				Query: `CREATE TABLE test SELECT * FROM t1`,
				Expected: []sql.Row{{types.OkResult{
					RowsAffected: 3,
					InsertID:     0,
					Info:         nil,
				}}},
			},
		},
	},
	{
		Name: "Show create table with various keys and constraints",
		SetUpScript: []string{
			"create table t1(a int primary key, b varchar(10) not null default 'abc')",
			"alter table t1 add constraint ck1 check (b like '%abc%')",
			"create index t1b on t1(b)",
			"create table t2(c int primary key, d varchar(10))",
			"alter table t2 add constraint t2du unique (d)",
			"alter table t2 add constraint fk1 foreign key (d) references t1 (b)",
			"create table t3 (a int, b varchar(100), c datetime(6), primary key (b,a))",
			"create table t4 (a int default (floor(1)), b int default (coalesce(a, 10)))",
		},
		Assertions: []ScriptTestAssertion{
			{
				Query: "show create table t1",
				Expected: []sql.Row{
					{"t1", "CREATE TABLE `t1` (\n" +
						"  `a` int NOT NULL,\n" +
						"  `b` varchar(10) NOT NULL DEFAULT 'abc',\n" +
						"  PRIMARY KEY (`a`),\n" +
						"  KEY `t1b` (`b`),\n" +
						"  CONSTRAINT `ck1` CHECK (`b` LIKE '%abc%')\n" +
						") ENGINE=InnoDB DEFAULT CHARSET=utf8mb4 COLLATE=utf8mb4_0900_bin"},
				},
			},
			{
				Query: "show create table t2",
				Expected: []sql.Row{
					{"t2", "CREATE TABLE `t2` (\n" +
						"  `c` int NOT NULL,\n" +
						"  `d` varchar(10),\n" +
						"  PRIMARY KEY (`c`),\n" +
						"  UNIQUE KEY `t2du` (`d`),\n" +
						"  CONSTRAINT `fk1` FOREIGN KEY (`d`) REFERENCES `t1` (`b`)\n" +
						") ENGINE=InnoDB DEFAULT CHARSET=utf8mb4 COLLATE=utf8mb4_0900_bin"},
				},
			},
			{
				Query: "show create table t3",
				Expected: []sql.Row{
					{"t3", "CREATE TABLE `t3` (\n" +
						"  `a` int NOT NULL,\n" +
						"  `b` varchar(100) NOT NULL,\n" +
						"  `c` datetime(6),\n" +
						"  PRIMARY KEY (`b`,`a`)\n" +
						") ENGINE=InnoDB DEFAULT CHARSET=utf8mb4 COLLATE=utf8mb4_0900_bin"},
				},
			},
			{
				Query: "show create table t4",
				Expected: []sql.Row{
					{"t4", "CREATE TABLE `t4` (\n" +
						"  `a` int DEFAULT (floor(1)),\n" +
						"  `b` int DEFAULT (coalesce(`a`,10))\n" +
						") ENGINE=InnoDB DEFAULT CHARSET=utf8mb4 COLLATE=utf8mb4_0900_bin"},
				},
			},
		},
	},
	{
		Name:    "describe and show columns with various keys and constraints",
		Dialect: "mysql",
		SetUpScript: []string{
			"create table t1 (i int not null, unique key (i));",
			"create table t2 (i int not null, j int not null, unique key (j), unique key(i));",
			"create table t3 (i int not null, j int, unique key (i, j));",
			"create table t4 (i int not null, j int primary key, unique key (i));",
			"create table t5 (i int not null, j int not null, unique key (j, i), unique key (i));",
			"create table t6 (i int not null, j int not null, unique key (i), unique key (j, i));",
			"create table t7 (pk int primary key, i int, j int not null, unique key (i), unique key (j, i));",
			"create table t8 (pk int primary key, i int, j int, k int, unique key (i, j, k), unique key (i), unique key (j), unique key(k));",
		},
		Assertions: []ScriptTestAssertion{
			{
				Query: "show create table t1;",
				Expected: []sql.Row{
					{"t1", "CREATE TABLE `t1` (\n" +
						"  `i` int NOT NULL,\n" +
						"  UNIQUE KEY `i` (`i`)\n" +
						") ENGINE=InnoDB DEFAULT CHARSET=utf8mb4 COLLATE=utf8mb4_0900_bin"},
				},
			},
			{
				Query: "describe t1;",
				Expected: []sql.Row{
					{"i", "int", "NO", "PRI", nil, ""},
				},
			},
			{
				Query: "show columns from t1;",
				Expected: []sql.Row{
					{"i", "int", "NO", "PRI", nil, ""},
				},
			},
			{
				Skip:  true, // supposed to be the first index defined, not in order of columns
				Query: "describe t2;",
				Expected: []sql.Row{
					{"i", "int", "NO", "UNI", nil, ""},
					{"j", "int", "NO", "PRI", nil, ""},
				},
			},
			{
				Query: "describe t3;",
				Expected: []sql.Row{
					{"i", "int", "NO", "MUL", nil, ""},
					{"j", "int", "YES", "", nil, ""},
				},
			},
			{
				Query: "describe t4;",
				Expected: []sql.Row{
					{"i", "int", "NO", "UNI", nil, ""},
					{"j", "int", "NO", "PRI", nil, ""},
				},
			},
			{
				// MySQL reads indexes in the order that they were created, while we sort by idx name
				// https://github.com/dolthub/dolt/issues/2289
				Skip:  true,
				Query: "describe t5;",
				Expected: []sql.Row{
					{"i", "int", "NO", "PRI", nil, ""},
					{"j", "int", "NO", "PRI", nil, ""},
				},
			},
			{
				Query: "describe t6;",
				Expected: []sql.Row{
					{"i", "int", "NO", "PRI", nil, ""},
					{"j", "int", "NO", "MUL", nil, ""},
				},
			},
			{
				Query: "describe t7;",
				Expected: []sql.Row{
					{"pk", "int", "NO", "PRI", nil, ""},
					{"i", "int", "YES", "UNI", nil, ""},
					{"j", "int", "NO", "MUL", nil, ""},
				},
			},
			{
				Skip:  true, // for some reason MUL takes priority over UNI for i
				Query: "describe t8;",
				Expected: []sql.Row{
					{"pk", "int", "NO", "PRI", nil, ""},
					{"i", "int", "YES", "MUL", nil, ""},
					{"j", "int", "YES", "UNI", nil, ""},
					{"k", "int", "YES", "UNI", nil, ""},
				},
			},
		},
	},
	{
		Name:    "Describe with expressions and views work correctly",
		Dialect: "mysql",
		SetUpScript: []string{
			"CREATE TABLE t(pk int primary key, val int DEFAULT (pk * 2))",
		},
		Assertions: []ScriptTestAssertion{
			{
				Query: "DESCRIBE t",
				Expected: []sql.Row{
					{"pk", "int", "NO", "PRI", nil, ""},
					{"val", "int", "YES", "", "(`pk` * 2)", "DEFAULT_GENERATED"},
				},
			},
		},
	},
}
