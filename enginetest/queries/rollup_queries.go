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
	"github.com/dolthub/go-mysql-server/sql"
)

// RollupScriptTests cover GROUP BY ... WITH ROLLUP. Expected results were checked against MySQL 8.4.
var RollupScriptTests = []ScriptTest{
	{
		Name: "group by with rollup",
		SetUpScript: []string{
			"create table r (id int primary key, a int, b int, c varchar(5));",
			"insert into r values (1,1,1,'x'),(2,1,2,'y'),(3,2,3,'x'),(4,null,4,'z'),(5,2,5,null);",
		},
		Assertions: []ScriptTestAssertion{
			{
				// The NULL group comes first and the super-aggregate row, also NULL, comes last.
				Query:    "select a, sum(b) from r group by a with rollup;",
				Expected: []sql.Row{{nil, float64(4)}, {1, float64(3)}, {2, float64(8)}, {nil, float64(15)}},
			},
			{
				Query: "select a, c, count(*) from r group by a, c with rollup;",
				Expected: []sql.Row{
					{nil, "z", 1},
					{nil, nil, 1},
					{1, "x", 1},
					{1, "y", 1},
					{1, nil, 2},
					{2, nil, 1},
					{2, "x", 1},
					{2, nil, 2},
					{nil, nil, 5},
				},
			},
			{
				// Super-aggregate rows are computed from the input rows, so aggregates that can't be combined from
				// sub-totals are right too.
				Query: "select coalesce(cast(a as char), concat('c:', c)) as k, count(distinct c) n, group_concat(distinct c order by c) g from r group by k with rollup;",
				Expected: []sql.Row{
					{"1", 2, "x,y"},
					{"2", 1, "x"},
					{"c:z", 1, "z"},
					{nil, 3, "x,y,z"},
				},
			},
			{
				Query:    "select a, sum(b) s from r group by a with rollup having s > 4;",
				Expected: []sql.Row{{2, float64(8)}, {nil, float64(15)}},
			},
			{
				Query:    "select a, sum(b) s from r group by 1 with rollup order by s desc;",
				Expected: []sql.Row{{nil, float64(15)}, {2, float64(8)}, {nil, float64(4)}, {1, float64(3)}},
			},
			{
				// A filter on a grouping column must not be pushed below the rollup.
				Query:    "select * from (select a, sum(b) s from r group by a with rollup) t where a is null;",
				Expected: []sql.Row{{nil, float64(4)}, {nil, float64(15)}},
			},
			{
				Query:    "select * from (select a, sum(b) s from r group by a with rollup) t where s > 5;",
				Expected: []sql.Row{{2, float64(8)}, {nil, float64(15)}},
			},
			{
				Query:    "select a, count(*) from r where id > 100 group by a with rollup;",
				Expected: []sql.Row{},
			},
			{
				Query:    "select count(*) from r group by a with rollup;",
				Expected: []sql.Row{{1}, {2}, {2}, {5}},
			},
			{
				Query:    "select a, sum(b) from r group by a with rollup limit 2;",
				Expected: []sql.Row{{nil, float64(4)}, {1, float64(3)}},
			},
			{
				Query:       "select a + 1, count(*) from r group by a + 1 with rollup;",
				ExpectedErr: sql.ErrUnsupportedFeature,
			},
		},
	},
}
