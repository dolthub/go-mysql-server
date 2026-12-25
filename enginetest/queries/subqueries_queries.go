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
	"github.com/dolthub/go-mysql-server/sql/plan"
	"github.com/dolthub/go-mysql-server/sql/types"
)

// SubqueriesScriptTests contains self-contained subqueries script tests.
var SubqueriesScriptTests = []ScriptTest{
	{
		// Aliases keep their column id when their child is replaced, which must not let IN and NOT IN subqueries that
		// project an alias be unnested into joins that cannot reference the alias.
		Name: "IN and NOT IN subqueries projecting an alias",
		SetUpScript: []string{
			"CREATE TABLE in_alias_a (pk INT PRIMARY KEY, v INT);",
			"CREATE TABLE in_alias_b (pk INT PRIMARY KEY, v INT);",
			"INSERT INTO in_alias_a VALUES (0, 0), (1, 1), (2, 2), (3, 3), (4, NULL);",
			"INSERT INTO in_alias_b VALUES (0, 0), (1, 1), (2, 1), (3, NULL);",
		},
		Assertions: []ScriptTestAssertion{
			{
				Query:    "SELECT pk FROM in_alias_a WHERE pk IN (SELECT v + 1 AS x FROM in_alias_b) ORDER BY pk;",
				Expected: []sql.Row{{1}, {2}},
			},
			{
				Query:    "SELECT pk FROM in_alias_a WHERE pk NOT IN (SELECT v + 1 AS x FROM in_alias_b WHERE v IS NOT NULL) ORDER BY pk;",
				Expected: []sql.Row{{0}, {3}, {4}},
			},
			{
				Query:    "SELECT pk FROM in_alias_a WHERE pk IN (SELECT (SELECT MAX(v) FROM in_alias_b b2) AS x FROM in_alias_b) ORDER BY pk;",
				Expected: []sql.Row{{1}},
			},
			{
				Query:    "SELECT pk FROM in_alias_a WHERE pk NOT IN (SELECT (SELECT MAX(v) FROM in_alias_b b2) AS x FROM in_alias_b) ORDER BY pk;",
				Expected: []sql.Row{{0}, {2}, {3}, {4}},
			},
			{
				Query:    "SELECT pk FROM in_alias_a WHERE pk IN (SELECT (SELECT b2.v FROM in_alias_b b2 WHERE b2.pk = in_alias_b.pk) AS x FROM in_alias_b) ORDER BY pk;",
				Expected: []sql.Row{{0}, {1}},
			},
			{
				Query:    "SELECT pk FROM in_alias_a WHERE pk IN (SELECT MAX(v) AS x FROM in_alias_b) ORDER BY pk;",
				Expected: []sql.Row{{1}},
			},
			{
				Query:    "SELECT pk FROM in_alias_a WHERE pk IN (SELECT SUM(v) AS x FROM in_alias_b GROUP BY pk) ORDER BY pk;",
				Expected: []sql.Row{{0}, {1}},
			},
			{
				Query:    "SELECT pk FROM in_alias_a WHERE (pk, v) IN (SELECT v + 1 AS u, v + 1 AS w FROM in_alias_b) ORDER BY pk;",
				Expected: []sql.Row{{1}, {2}},
			},
			{
				// ORMs alias columns to their own names
				Query:    "SELECT pk FROM in_alias_a WHERE pk IN (SELECT in_alias_b.pk AS pk FROM in_alias_b) ORDER BY pk;",
				Expected: []sql.Row{{0}, {1}, {2}, {3}},
			},
			{
				Query:    "SELECT pk FROM in_alias_a WHERE pk NOT IN (SELECT in_alias_b.pk AS pk FROM in_alias_b) ORDER BY pk;",
				Expected: []sql.Row{{4}},
			},
			{
				Query:    "SELECT pk FROM in_alias_a WHERE pk IN (SELECT b1.v + b2.v AS x FROM in_alias_b b1 JOIN in_alias_b b2 ON b1.pk = b2.pk) ORDER BY pk;",
				Expected: []sql.Row{{0}, {2}},
			},
			{
				// the subquery returns a NULL, so NOT IN matches no row
				Query:    "SELECT pk FROM in_alias_a WHERE pk NOT IN (SELECT b1.v + b2.v AS x FROM in_alias_b b1 JOIN in_alias_b b2 ON b1.pk = b2.pk) ORDER BY pk;",
				Expected: []sql.Row{},
			},
			{
				Query:    "SELECT pk FROM in_alias_a WHERE pk IN (SELECT 1 AS x FROM in_alias_b) ORDER BY pk;",
				Expected: []sql.Row{{1}},
			},
			{
				// The subquery cross joins in_alias_b with one row of in_alias_a, which must not make the join planner treat
				// the subquery as returning at most one row and leave out the Distinct that keeps outer rows from repeating.
				Query:    "SELECT pk FROM in_alias_a WHERE pk IN (SELECT b.v AS x FROM in_alias_b b, in_alias_a a2 WHERE a2.pk = 3) ORDER BY pk;",
				Expected: []sql.Row{{0}, {1}},
			},
			{
				Query:    "SELECT pk FROM in_alias_a WHERE pk IN (SELECT b.v AS v FROM in_alias_b b, in_alias_a a2 WHERE a2.pk = 3) ORDER BY pk;",
				Expected: []sql.Row{{0}, {1}},
			},
			{
				Query:    "SELECT pk FROM in_alias_a WHERE pk IN (SELECT b.v FROM in_alias_b b, in_alias_a a2 WHERE a2.pk = 3) ORDER BY pk;",
				Expected: []sql.Row{{0}, {1}},
			},
			{
				Query:    "SELECT pk FROM in_alias_a WHERE pk IN (SELECT 1 + 0 * b.v AS x FROM in_alias_b b, in_alias_a a2 WHERE a2.pk = 3) ORDER BY pk;",
				Expected: []sql.Row{{1}},
			},
			{
				Query:    "SELECT pk FROM in_alias_a WHERE pk IN (SELECT a2.v + 0 AS x FROM in_alias_a a2, in_alias_b b WHERE a2.pk = 1) ORDER BY pk;",
				Expected: []sql.Row{{1}},
			},
			{
				Query:    "SELECT pk FROM in_alias_a WHERE pk IN (SELECT a2.v FROM in_alias_a a2, in_alias_b b WHERE a2.pk = 1) ORDER BY pk;",
				Expected: []sql.Row{{1}},
			},
			{
				Query:    "SELECT pk FROM in_alias_a WHERE pk IN (SELECT a2.v FROM in_alias_a a2, in_alias_b b WHERE a2.pk = 1 AND b.v > a2.v - 1) ORDER BY pk;",
				Expected: []sql.Row{{1}},
			},
		},
	},
	{
		Name: "GROUP BY alias in a subquery with an outer column of the same name",
		SetUpScript: []string{
			"CREATE TABLE group_alias_outer (c INT PRIMARY KEY);",
			"INSERT INTO group_alias_outer VALUES (7), (8);",
			"CREATE TABLE group_alias_inner (v INT PRIMARY KEY);",
			"INSERT INTO group_alias_inner VALUES (1), (2), (3);",
			"CREATE TABLE group_alias_local (c INT PRIMARY KEY, v INT);",
			"INSERT INTO group_alias_local VALUES (1, 10), (2, 10), (3, 20);",
		},
		Assertions: []ScriptTestAssertion{
			{
				Query:    "SELECT s.c, (SELECT COUNT(*) FROM (SELECT v + 0 AS c FROM group_alias_inner GROUP BY c) q) AS k FROM group_alias_outer s ORDER BY s.c;",
				Expected: []sql.Row{{7, int64(3)}, {8, int64(3)}},
			},
			{
				Query:    "SELECT s.c FROM group_alias_outer s WHERE EXISTS (SELECT v + 0 AS c FROM group_alias_inner GROUP BY c HAVING COUNT(*) = 1) ORDER BY s.c;",
				Expected: []sql.Row{{7}, {8}},
			},
			{
				// A column in the subquery's FROM clause still wins over its select alias.
				Query:    "SELECT s.c, (SELECT COUNT(*) FROM (SELECT v AS c FROM group_alias_local GROUP BY c) q) AS k FROM group_alias_outer s ORDER BY s.c;",
				Expected: []sql.Row{{7, int64(3)}, {8, int64(3)}},
			},
			{
				// With no local column or alias of that name, GROUP BY can still use the outer column.
				Query:    "SELECT s.c, (SELECT COUNT(*) FROM (SELECT 1 AS z FROM group_alias_inner GROUP BY c) q) AS k FROM group_alias_outer s ORDER BY s.c;",
				Expected: []sql.Row{{7, int64(1)}, {8, int64(1)}},
			},
			{
				Query:    "SELECT s.c, (SELECT COUNT(*) FROM (SELECT v + 0 AS c FROM group_alias_inner GROUP BY s.c) q) AS k FROM group_alias_outer s ORDER BY s.c;",
				Expected: []sql.Row{{7, int64(1)}, {8, int64(1)}},
			},
			{
				Query:    "SELECT s.c FROM group_alias_outer s WHERE EXISTS (SELECT v + 0 AS c FROM group_alias_inner GROUP BY v HAVING c = 3) ORDER BY s.c;",
				Expected: []sql.Row{{7}, {8}},
			},
			{
				Query:    "SELECT s.c, (SELECT COUNT(*) FROM (SELECT v + 0 AS c FROM group_alias_inner GROUP BY c WITH ROLLUP) q) AS k FROM group_alias_outer s ORDER BY s.c;",
				Expected: []sql.Row{{7, int64(4)}, {8, int64(4)}},
			},
		},
	},
	{
		// The rows of a table without a key can repeat, so a join with one must not be treated as having a key, which
		// would leave out the Distinct that keeps outer rows from repeating.
		Name: "IN subqueries joining a table without a key",
		SetUpScript: []string{
			"CREATE TABLE in_keyless_a (pk INT PRIMARY KEY, v INT);",
			"CREATE TABLE in_keyless_b (x INT, y INT);",
			"CREATE TABLE in_keyless_c (x INT);",
			// in_keyless_a needs enough rows for the planner to look up its rows from the subquery's
			"INSERT INTO in_keyless_a VALUES (0, 0), (1, 1), (2, 1), (3, 1), (4, 1), (5, 1), (6, 1), (7, 1), (8, 1), (9, 1), (10, 1), (11, 1);",
			"INSERT INTO in_keyless_b VALUES (1, 1), (1, 1), (2, 1), (NULL, NULL);",
			"INSERT INTO in_keyless_c VALUES (1), (1), (2), (NULL);",
		},
		Assertions: []ScriptTestAssertion{
			{
				Query:    "SELECT pk FROM in_keyless_a WHERE pk IN (SELECT b1.x FROM in_keyless_b b1 LEFT JOIN in_keyless_b b2 ON b1.x = b2.x) ORDER BY pk;",
				Expected: []sql.Row{{1}, {2}},
			},
			{
				Query:    "SELECT pk FROM in_keyless_a WHERE pk IN (SELECT b1.x AS x FROM in_keyless_b b1 LEFT JOIN in_keyless_b b2 ON b1.y = b2.y) ORDER BY pk;",
				Expected: []sql.Row{{1}, {2}},
			},
			{
				Query:    "SELECT pk FROM in_keyless_a WHERE pk IN (SELECT a2.v FROM in_keyless_a a2 LEFT JOIN in_keyless_b b ON a2.v = b.x WHERE a2.pk = 1) ORDER BY pk;",
				Expected: []sql.Row{{1}},
			},
			{
				Query:    "SELECT pk FROM in_keyless_a WHERE pk IN (SELECT a2.v AS x FROM in_keyless_a a2 LEFT JOIN in_keyless_b b ON a2.v = b.x WHERE a2.pk = 1) ORDER BY pk;",
				Expected: []sql.Row{{1}},
			},
			{
				Query:    "SELECT pk FROM in_keyless_a WHERE pk IN (SELECT a2.v FROM in_keyless_a a2 JOIN in_keyless_c c ON a2.v = c.x WHERE a2.pk = 1) ORDER BY pk;",
				Expected: []sql.Row{{1}},
			},
			{
				Query:    "SELECT pk FROM in_keyless_a WHERE pk IN (SELECT a2.pk + 1 AS x FROM in_keyless_a a2 JOIN in_keyless_c c ON a2.pk = c.x WHERE a2.pk = 1) ORDER BY pk;",
				Expected: []sql.Row{{2}},
			},
			{
				Query:    "SELECT pk FROM in_keyless_a WHERE pk IN (SELECT c.x FROM in_keyless_a a2 CROSS JOIN in_keyless_c c WHERE a2.pk = 2 AND c.x = 1) ORDER BY pk;",
				Expected: []sql.Row{{1}},
			},
			{
				Query:    "SELECT pk FROM in_keyless_a WHERE pk IN (SELECT c.x + 1 AS x FROM in_keyless_a a2 CROSS JOIN in_keyless_c c WHERE a2.pk = 2 AND c.x = 1) ORDER BY pk;",
				Expected: []sql.Row{{2}},
			},
		},
	},
	{
		// Inlining an outer alias into a subquery copies the alias's column id, so the outer query and the subquery can
		// both have a column with that id. References resolve to the column closest to their scope.
		Name: "subqueries that reference an outer alias",
		SetUpScript: []string{
			"CREATE TABLE outer_alias_a (pk INT PRIMARY KEY, v INT);",
			"CREATE TABLE outer_alias_b (pk INT PRIMARY KEY, v INT);",
			"INSERT INTO outer_alias_a VALUES (0, 10), (1, 11), (2, 12);",
			"INSERT INTO outer_alias_b VALUES (0, 0), (1, 1);",
		},
		Assertions: []ScriptTestAssertion{
			{
				Query:    "SELECT pk + 1 AS z, (SELECT z FROM outer_alias_b ORDER BY z LIMIT 1) FROM outer_alias_a ORDER BY 1;",
				Expected: []sql.Row{{1, 1}, {2, 2}, {3, 3}},
			},
			{
				Query:    "SELECT pk + 1 AS z, (SELECT DISTINCT z FROM outer_alias_b) AS q FROM outer_alias_a ORDER BY 1;",
				Expected: []sql.Row{{1, 1}, {2, 2}, {3, 3}},
			},
			{
				Query:    "SELECT pk + 1 AS z, (SELECT z2 FROM (SELECT z AS z2 FROM outer_alias_b) s LIMIT 1) AS q FROM outer_alias_a ORDER BY 1;",
				Expected: []sql.Row{{1, 1}, {2, 2}, {3, 3}},
			},
			{
				Query:    "SELECT pk + 1 AS z, (SELECT z FROM outer_alias_b UNION SELECT z FROM outer_alias_b) AS q FROM outer_alias_a ORDER BY 1;",
				Expected: []sql.Row{{1, 1}, {2, 2}, {3, 3}},
			},
			{
				Query:    "SELECT pk + 1 AS z, v AS w, (SELECT w + z FROM outer_alias_b WHERE outer_alias_b.pk = 0) AS q FROM outer_alias_a ORDER BY 1;",
				Expected: []sql.Row{{1, 10, 11}, {2, 11, 13}, {3, 12, 15}},
			},
			{
				Query:    "SELECT COUNT(*) AS c, (SELECT c FROM outer_alias_b LIMIT 1) FROM outer_alias_a;",
				Expected: []sql.Row{{3, 3}},
			},
			{
				// TODO: inlining only replaces references in the subquery's projections, so the TopN still references
				//  the outer alias, which is not in the subquery's scope
				Skip:     true,
				Query:    "SELECT pk + 1 AS z, (SELECT z FROM outer_alias_b ORDER BY z LIMIT 1) AS q FROM outer_alias_a ORDER BY 1;",
				Expected: []sql.Row{{1, 1}, {2, 2}, {3, 3}},
			},
		},
	},
	{
		// Expressions without an alias, such as COUNT(*), get an unreferencable alias, which must stay unreferencable
		// after rules such as replaceCountStar rewrite its child.
		Name: "unaliased expressions rewritten by analyzer rules",
		SetUpScript: []string{
			"CREATE TABLE unaliased_a (pk INT PRIMARY KEY, v INT);",
			"CREATE TABLE unaliased_b (pk INT PRIMARY KEY, v INT);",
			"INSERT INTO unaliased_a VALUES (0, 0), (1, 1), (2, 1);",
			"INSERT INTO unaliased_b VALUES (0, 0), (1, 1);",
		},
		Assertions: []ScriptTestAssertion{
			{
				Query:    "SELECT COUNT(*), (SELECT COUNT(*) FROM unaliased_b) FROM unaliased_a;",
				Expected: []sql.Row{{3, 2}},
			},
			{
				Query:    "SELECT COUNT(*), (SELECT COUNT(*) FROM unaliased_b WHERE unaliased_b.pk < 1) FROM unaliased_a;",
				Expected: []sql.Row{{3, 1}},
			},
			{
				Query:    "SELECT pk, (SELECT COUNT(*) FROM unaliased_b WHERE unaliased_b.v = unaliased_a.v) FROM unaliased_a ORDER BY pk;",
				Expected: []sql.Row{{0, 1}, {1, 1}, {2, 1}},
			},
			{
				Query:    "SELECT COUNT(*) FROM unaliased_a HAVING COUNT(*) > (SELECT COUNT(*) FROM unaliased_b);",
				Expected: []sql.Row{{3}},
			},
			{
				Query:    "SELECT v, COUNT(*) FROM unaliased_a GROUP BY v HAVING COUNT(*) = (SELECT COUNT(*) FROM unaliased_b) ORDER BY v;",
				Expected: []sql.Row{{1, 2}},
			},
			{
				Query:    "WITH RECURSIVE cte (n, d) AS (SELECT 0, 0 UNION ALL SELECT n + 1, d + 2 FROM cte WHERE n < 3) SELECT n, d, (SELECT COUNT(*) FROM unaliased_b WHERE unaliased_b.pk < cte.n) FROM cte ORDER BY n;",
				Expected: []sql.Row{{0, 0, 0}, {1, 2, 1}, {2, 4, 2}, {3, 6, 2}},
			},
		},
	},
	{
		// https://github.com/dolthub/doltgresql/issues/4170
		Name: "lateral derived table projecting outer columns with EXISTS and NOT EXISTS",
		SetUpScript: []string{
			"CREATE TABLE empty_t (id INT PRIMARY KEY);",
			"CREATE TABLE full_t (id INT PRIMARY KEY);",
			"INSERT INTO full_t VALUES (1);",
			"CREATE TABLE o (id INT PRIMARY KEY, v VARCHAR(10));",
			"INSERT INTO o VALUES (1, 'one'), (2, 'two');",
		},
		Assertions: []ScriptTestAssertion{
			{
				Query: `SELECT q0.val0, q2.val_filtered, q2.val_filtered - 0
FROM ((SELECT 0 AS val0) AS q0
  LEFT JOIN (SELECT 5 AS val) AS q1 ON TRUE)
  LEFT JOIN LATERAL (
    SELECT q1.val AS val_filtered WHERE NOT EXISTS (SELECT 1 FROM empty_t)
  ) AS q2 ON TRUE;`,
				Expected: []sql.Row{{0, 5, 5}},
			},
			{
				Query:    "SELECT o.id, q.a, q.b FROM o LEFT JOIN LATERAL (SELECT o.v AS a, o.id + 10 AS b WHERE NOT EXISTS (SELECT 1 FROM empty_t)) AS q ON TRUE ORDER BY o.id;",
				Expected: []sql.Row{{1, "one", 11}, {2, "two", 12}},
			},
			{
				Query:    "SELECT o.id, q.a, q.b FROM o LEFT JOIN LATERAL (SELECT o.v AS a, o.id + 10 AS b WHERE NOT EXISTS (SELECT 1 FROM full_t)) AS q ON TRUE ORDER BY o.id;",
				Expected: []sql.Row{{1, nil, nil}, {2, nil, nil}},
			},
			{
				Query:    "SELECT o.id, q.a FROM o LEFT JOIN LATERAL (SELECT o.v AS a WHERE NOT EXISTS (SELECT 1 FROM full_t WHERE full_t.id = o.id)) AS q ON TRUE ORDER BY o.id;",
				Expected: []sql.Row{{1, nil}, {2, "two"}},
			},
			{
				Query:    "SELECT o.id, q.a FROM o LEFT JOIN LATERAL (SELECT o.v AS a WHERE EXISTS (SELECT 1 FROM full_t WHERE full_t.id = o.id)) AS q ON TRUE ORDER BY o.id;",
				Expected: []sql.Row{{1, "one"}, {2, nil}},
			},
			{
				Query:    "SELECT q.a, q.b FROM (SELECT v AS a, id + 10 AS b FROM o WHERE id = 1) AS q WHERE EXISTS (SELECT 1 FROM full_t WHERE full_t.id = q.b - 10);",
				Expected: []sql.Row{{"one", 11}},
			},
			{
				Query:    "SELECT o.id, q.a FROM o LEFT JOIN LATERAL (SELECT o.v AS a WHERE EXISTS (SELECT 1 FROM full_t)) AS q ON TRUE ORDER BY o.id;",
				Expected: []sql.Row{{1, "one"}, {2, "two"}},
			},
		},
	},
	{
		// https://github.com/dolthub/dolt/issues/11552
		Name: "lateral derived table with a filter on the outer row",
		SetUpScript: []string{
			"CREATE TABLE t (id INT PRIMARY KEY);",
			"INSERT INTO t VALUES (1), (2);",
		},
		Assertions: []ScriptTestAssertion{
			{
				Query:    "SELECT o.id, q.tag FROM t AS o LEFT JOIN LATERAL (SELECT o.id + 1 AS tag WHERE o.id = 1) AS q ON TRUE ORDER BY o.id;",
				Expected: []sql.Row{{1, 2}, {2, nil}},
			},
			{
				Query:    "SELECT o.id, q.tag FROM t AS o JOIN LATERAL (SELECT o.id + 1 AS tag WHERE o.id = 1) AS q ON TRUE ORDER BY o.id;",
				Expected: []sql.Row{{1, 2}},
			},
			{
				Query:    "SELECT o.id, q.tag FROM t AS o LEFT JOIN LATERAL (SELECT i.id * 10 AS tag FROM t AS i WHERE i.id = o.id AND o.id = 2) AS q ON TRUE ORDER BY o.id;",
				Expected: []sql.Row{{1, nil}, {2, 20}},
			},
		},
	},
	{
		// https://github.com/dolthub/dolt/issues/10113
		Name: "DELETE with NOT EXISTS subquery",
		SetUpScript: []string{
			`CREATE TABLE IF NOT EXISTS student (
				id BIGINT AUTO_INCREMENT,
				name VARCHAR(50) NOT NULL,
				PRIMARY KEY (id)
			);`,
			`CREATE TABLE IF NOT EXISTS student_hobby (
				id BIGINT AUTO_INCREMENT,
				student_id BIGINT NOT NULL,
				hobby VARCHAR(50) NOT NULL,
				PRIMARY KEY (id)
			);`,
			"INSERT INTO student (id, name) VALUES (1, 'test1');",
			"INSERT INTO student (id, name) VALUES (2, 'test2');",
			"INSERT INTO student_hobby (id, student_id, hobby) VALUES (1, 1, 'test1');",
			"INSERT INTO student_hobby (id, student_id, hobby) VALUES (2, 2, 'test2');",
			"INSERT INTO student_hobby (id, student_id, hobby) VALUES (3, 100, 'test3');",
			"INSERT INTO student_hobby (id, student_id, hobby) VALUES (4, 100, 'test3');",
		},
		Assertions: []ScriptTestAssertion{
			{
				Query: "delete from student_hobby where not exists (select 1 from student where student.id = student_hobby.student_id);",
			},
			{
				Query:    "SELECT * FROM student_hobby ORDER BY id;",
				Expected: []sql.Row{{1, 1, "test1"}, {2, 2, "test2"}},
			},
		},
	},
	{
		// https://github.com/dolthub/dolt/issues/9935
		Dialect: "mysql",
		Name:    "Incorrect use of negation in AntiJoinIncludingNulls",
		SetUpScript: []string{
			"CREATE TABLE t0(c0 INT);",
			"INSERT INTO t0(c0) VALUES(1);",
		},
		Assertions: []ScriptTestAssertion{
			{
				Query:    "SELECT * FROM t0 WHERE (! (1 || (EXISTS (SELECT 1))));",
				Expected: []sql.Row{},
			},
			{
				Query:    "SELECT * FROM t0 WHERE (! (0 || (EXISTS (SELECT 1))));",
				Expected: []sql.Row{},
			},
			{
				Query:    "SELECT * FROM t0 WHERE (! ((EXISTS (SELECT 1)) || 0));",
				Expected: []sql.Row{},
			},
			{
				Query:    "SELECT * FROM t0 WHERE (! ((EXISTS (SELECT 1)) || 1));",
				Expected: []sql.Row{},
			},
			{
				Query:    "SELECT * FROM t0 WHERE (! (1 && (EXISTS (SELECT 1))));",
				Expected: []sql.Row{},
			},
			{
				Query:    "SELECT * FROM t0 WHERE (! (0 && (EXISTS (SELECT 1))));",
				Expected: []sql.Row{{1}},
			},
			{
				Query:    "SELECT * FROM t0 WHERE (! (0 || (EXISTS (SELECT 1 FROM t0 WHERE c0 = 2))));",
				Expected: []sql.Row{{1}},
			},
			{
				Query:    "SELECT * FROM t0 WHERE (! (1 || (EXISTS (SELECT 1 FROM t0 WHERE c0 = 1))));",
				Expected: []sql.Row{},
			},
			{
				Query:    "SELECT * FROM t0 WHERE (! (0 || (EXISTS (SELECT 1 FROM t0 WHERE c0 = 1))));",
				Expected: []sql.Row{},
			},
		},
	},
	{
		Name: "Nested Subquery projections (NTC)",
		SetUpScript: []string{
			`CREATE TABLE dcim_site (id char(32) NOT NULL,created date,last_updated datetime,_custom_field_data json NOT NULL,name varchar(100) NOT NULL,_name varchar(100) NOT NULL,slug varchar(100) NOT NULL,facility varchar(50) NOT NULL,asn bigint,time_zone varchar(63) NOT NULL,description varchar(200) NOT NULL,physical_address varchar(200) NOT NULL,shipping_address varchar(200) NOT NULL,latitude decimal(8,6),longitude decimal(9,6),contact_name varchar(50) NOT NULL,contact_phone varchar(20) NOT NULL,contact_email varchar(254) NOT NULL,comments longtext NOT NULL,region_id char(32),status_id char(32),tenant_id char(32),PRIMARY KEY (id),KEY dcim_site_region_id_45210932 (region_id),KEY dcim_site_status_id_e6a50f56 (status_id),KEY dcim_site_tenant_id_15e7df63 (tenant_id),UNIQUE KEY name (name),UNIQUE KEY slug (slug)) ENGINE=InnoDB DEFAULT CHARSET=utf8mb4 COLLATE=utf8mb4_0900_bin;`,
			`CREATE TABLE dcim_rackgroup (id char(32) NOT NULL,created date,last_updated datetime,_custom_field_data json NOT NULL,name varchar(100) NOT NULL,slug varchar(100) NOT NULL,description varchar(200) NOT NULL,lft int unsigned NOT NULL,rght int unsigned NOT NULL,tree_id int unsigned NOT NULL,level int unsigned NOT NULL,parent_id char(32),site_id char(32) NOT NULL,PRIMARY KEY (id),KEY dcim_rackgroup_parent_id_cc315105 (parent_id),KEY dcim_rackgroup_site_id_13520e89 (site_id),KEY dcim_rackgroup_slug_3f4582a7 (slug),KEY dcim_rackgroup_tree_id_9c2ad6f4 (tree_id),UNIQUE KEY site_idname (site_id,name),UNIQUE KEY site_idslug (site_id,slug),CONSTRAINT dcim_rackgroup_parent_id_cc315105_fk_dcim_rackgroup_id FOREIGN KEY (parent_id) REFERENCES dcim_rackgroup (id),CONSTRAINT dcim_rackgroup_site_id_13520e89_fk_dcim_site_id FOREIGN KEY (site_id) REFERENCES dcim_site (id)) ENGINE=InnoDB DEFAULT CHARSET=utf8mb4 COLLATE=utf8mb4_0900_bin;`,
			`CREATE TABLE dcim_rack (id char(32) NOT NULL,created date,last_updated datetime,_custom_field_data json NOT NULL,name varchar(100) NOT NULL,_name varchar(100) NOT NULL,facility_id varchar(50),serial varchar(50) NOT NULL,asset_tag varchar(50),type varchar(50) NOT NULL,width smallint unsigned NOT NULL,u_height smallint unsigned NOT NULL,desc_units tinyint NOT NULL,outer_width smallint unsigned,outer_depth smallint unsigned,outer_unit varchar(50) NOT NULL,comments longtext NOT NULL,group_id char(32),role_id char(32),site_id char(32) NOT NULL,status_id char(32),tenant_id char(32),PRIMARY KEY (id),UNIQUE KEY asset_tag (asset_tag),KEY dcim_rack_group_id_44e90ea9 (group_id),KEY dcim_rack_role_id_62d6919e (role_id),KEY dcim_rack_site_id_403c7b3a (site_id),KEY dcim_rack_status_id_ee3dee3e (status_id),KEY dcim_rack_tenant_id_7cdf3725 (tenant_id),UNIQUE KEY group_idfacility_id (group_id,facility_id),UNIQUE KEY group_idname (group_id,name),CONSTRAINT dcim_rack_group_id_44e90ea9_fk_dcim_rackgroup_id FOREIGN KEY (group_id) REFERENCES dcim_rackgroup (id),CONSTRAINT dcim_rack_site_id_403c7b3a_fk_dcim_site_id FOREIGN KEY (site_id) REFERENCES dcim_site (id)) ENGINE=InnoDB DEFAULT CHARSET=utf8mb4 COLLATE=utf8mb4_0900_bin;`,
			`INSERT INTO dcim_site (id, created, last_updated, _custom_field_data, status_id, name, _name, slug, region_id, tenant_id, facility, asn, time_zone, description, physical_address, shipping_address, latitude, longitude, contact_name, contact_phone, contact_email, comments) VALUES ('f0471f313b694d388c8ec39d9590e396', '2021-05-20', '2021-05-20 18:51:46.416695', '{}', NULL, 'Site 1', 'Site 00000001', 'site-1', NULL, NULL, '', NULL, '', '', '', '', NULL, NULL, '', '', '', '')`,
			`INSERT INTO dcim_site (id, created, last_updated, _custom_field_data, status_id, name, _name, slug, region_id, tenant_id, facility, asn, time_zone, description, physical_address, shipping_address, latitude, longitude, contact_name, contact_phone, contact_email, comments) VALUES ('442bab8b517149ab87207e8fb5ba1569', '2021-05-20', '2021-05-20 18:51:47.333720', '{}', NULL, 'Site 2', 'Site 00000002', 'site-2', NULL, NULL, '', NULL, '', '', '', '', NULL, NULL, '', '', '', '')`,
			`INSERT INTO dcim_rackgroup (id, created, last_updated, _custom_field_data, name, slug, site_id, parent_id, description, lft, rght, tree_id, level) VALUES ('5c107f979f434bf7a7820622f18a5211', '2021-05-20', '2021-05-20 18:51:48.150116', '{}', 'Parent Rack Group 1', 'parent-rack-group-1', 'f0471f313b694d388c8ec39d9590e396', NULL, '', 1, 2, 1, 0)`,
			`INSERT INTO dcim_rackgroup (id, created, last_updated, _custom_field_data, name, slug, site_id, parent_id, description, lft, rght, tree_id, level) VALUES ('6707c20336a2406da6a9d394477f7e8c', '2021-05-20', '2021-05-20 18:51:48.969713', '{}', 'Parent Rack Group 2', 'parent-rack-group-2', '442bab8b517149ab87207e8fb5ba1569', NULL, '', 1, 2, 2, 0)`,
			`INSERT INTO dcim_rackgroup (id, created, last_updated, _custom_field_data, name, slug, site_id, parent_id, description, lft, rght, tree_id, level) VALUES ('6bc0d9b1affe46918b09911359241db6', '2021-05-20', '2021-05-20 18:51:50.566160', '{}', 'Rack Group 1', 'rack-group-1', 'f0471f313b694d388c8ec39d9590e396', '5c107f979f434bf7a7820622f18a5211', '', 2, 3, 1, 1)`,
			`INSERT INTO dcim_rackgroup (id, created, last_updated, _custom_field_data, name, slug, site_id, parent_id, description, lft, rght, tree_id, level) VALUES ('a773cac9dc9842228cdfd8c97a67136e', '2021-05-20', '2021-05-20 18:51:52.126952', '{}', 'Rack Group 2', 'rack-group-2', 'f0471f313b694d388c8ec39d9590e396', '5c107f979f434bf7a7820622f18a5211', '', 4, 5, 1, 1)`,
			`INSERT INTO dcim_rackgroup (id, created, last_updated, _custom_field_data, name, slug, site_id, parent_id, description, lft, rght, tree_id, level) VALUES ('a35a843eb181404bb9da2126c6580977', '2021-05-20', '2021-05-20 18:51:53.706000', '{}', 'Rack Group 3', 'rack-group-3', 'f0471f313b694d388c8ec39d9590e396', '5c107f979f434bf7a7820622f18a5211', '', 6, 7, 1, 1)`,
			`INSERT INTO dcim_rackgroup (id, created, last_updated, _custom_field_data, name, slug, site_id, parent_id, description, lft, rght, tree_id, level) VALUES ('f09a02c95b064533b823e25374f5962a', '2021-05-20', '2021-05-20 18:52:03.037056', '{}', 'Test Rack Group 4', 'test-rack-group-4', '442bab8b517149ab87207e8fb5ba1569', '6707c20336a2406da6a9d394477f7e8c', '', 2, 3, 2, 1)`,
			`INSERT INTO dcim_rackgroup (id, created, last_updated, _custom_field_data, name, slug, site_id, parent_id, description, lft, rght, tree_id, level) VALUES ('ecff5b528c5140d4a58f1b24a1c80ebc', '2021-05-20', '2021-05-20 18:52:05.390373', '{}', 'Test Rack Group 5', 'test-rack-group-5', '442bab8b517149ab87207e8fb5ba1569', '6707c20336a2406da6a9d394477f7e8c', '', 4, 5, 2, 1)`,
			`INSERT INTO dcim_rackgroup (id, created, last_updated, _custom_field_data, name, slug, site_id, parent_id, description, lft, rght, tree_id, level) VALUES ('d31b3772910e4418bdd5725d905e2699', '2021-05-20', '2021-05-20 18:52:07.758547', '{}', 'Test Rack Group 6', 'test-rack-group-6', '442bab8b517149ab87207e8fb5ba1569', '6707c20336a2406da6a9d394477f7e8c', '', 6, 7, 2, 1)`,
			`INSERT INTO dcim_rack (id,created,last_updated,_custom_field_data,name,_name,facility_id,serial,asset_tag,type,width,u_height,desc_units,outer_width,outer_depth,outer_unit,comments,group_id,role_id,site_id,status_id,tenant_id) VALUES ('abc123',  '2021-05-20', '2021-05-20 18:51:48.150116', '{}', "name", "name", "facility", "serial", "assettag", "type", 1, 1, 1, 1, 1, "outer units", "comment", "6bc0d9b1affe46918b09911359241db6", "role", "f0471f313b694d388c8ec39d9590e396", "status", "tenant")`,
		},
		Assertions: []ScriptTestAssertion{
			{
				Query: `SELECT 
                             ((
                               SELECT COUNT(*)
                               FROM dcim_rack
                               WHERE group_id 
                               IN (
                                 SELECT m2.id
                                 FROM dcim_rackgroup m2
                                 WHERE m2.tree_id = dcim_rackgroup.tree_id
                                   AND m2.lft BETWEEN dcim_rackgroup.lft
                                   AND dcim_rackgroup.rght
                               )
                             )) AS rack_count,
                             dcim_rackgroup.id,
                             dcim_rackgroup._custom_field_data,
                             dcim_rackgroup.name,
                             dcim_rackgroup.slug,
                             dcim_rackgroup.site_id,
                             dcim_rackgroup.parent_id,
                             dcim_rackgroup.description,
                             dcim_rackgroup.lft,
                             dcim_rackgroup.rght,
                             dcim_rackgroup.tree_id,
                             dcim_rackgroup.level 
                           FROM dcim_rackgroup
							order by 2 limit 1`,
				Expected: []sql.Row{{1, "5c107f979f434bf7a7820622f18a5211", types.JSONDocument{Val: map[string]interface{}{}}, "Parent Rack Group 1", "parent-rack-group-1", "f0471f313b694d388c8ec39d9590e396", nil, "", uint64(1), uint64(2), uint64(1), uint64(0)}},
			},
		},
	},
	{
		Name: "Slightly more complex example for the Exists Clause",
		SetUpScript: []string{
			"create table store(store_id int, item_id int, primary key (store_id, item_id))",
			"create table items(item_id int primary key, price int)",
			"insert into store values (0, 1), (0,2),(0,3),(1,2),(1,4),(2,1)",
			"insert into items values (1, 10), (2, 20), (3, 30),(4,40)",
		},
		Assertions: []ScriptTestAssertion{
			{
				Query:    "SELECT * from store WHERE EXISTS (SELECT price from items where price > 10 and store.item_id = items.item_id)",
				Expected: []sql.Row{{0, 2}, {0, 3}, {1, 2}, {1, 4}},
			},
		},
	},
	// https://github.com/dolthub/dolt/issues/4233
	{
		Name:        "Test CTE definition ordering",
		SetUpScript: []string{},
		Assertions: []ScriptTestAssertion{
			{Query: "WITH c AS (SELECT * FROM b), b AS (SELECT * FROM a), a AS (SELECT 1 AS n) SELECT * FROM c", ExpectedErr: sql.ErrTableNotFound},
			{Query: "WITH a AS (SELECT 1 AS n), b AS (SELECT * FROM a), c AS (SELECT * FROM b) SELECT * FROM c", Expected: []sql.Row{{1}}},
		},
	},
	{
		// https://github.com/dolthub/dolt/issues/9951
		Name: "Do not prune tables that are part of a semi-join",
		SetUpScript: []string{
			"create table t0(id int primary key, name longtext, description longtext, comment longtext, created_at timestamp(6), archived bool)",
			"insert into t0 values (1, 'first', 'abc', 'def', '2025-10-14 10:00:00', b'0')",
		},
		Assertions: []ScriptTestAssertion{
			{
				Query:    "select * from (select id, name, description, archived from t0 as test0 where (id in (select id from t0))) as dummy_alias order by dummy_alias.name asc;",
				Expected: []sql.Row{{1, "first", "abc", 0}},
			},
		},
	},
	{
		// https://github.com/dolthub/dolt/issues/11489
		Name: "EXISTS over an ungrouped aggregate in filters and write queries",
		SetUpScript: []string{
			"CREATE TABLE t (id INT PRIMARY KEY, k INT, f INT DEFAULT 0)",
			"INSERT INTO t (id, k) VALUES (1, 10), (2, 99)",
			"CREATE TABLE u (k INT PRIMARY KEY)",
			"INSERT INTO u VALUES (10)",
			"CREATE TABLE e (y INT)",
		},
		Assertions: []ScriptTestAssertion{
			{
				Query:    "SELECT id FROM t WHERE EXISTS(SELECT COUNT(*) FROM u WHERE u.k = t.k) ORDER BY id",
				Expected: []sql.Row{{1}, {2}},
			},
			{
				Query:    "SELECT id FROM t WHERE NOT EXISTS(SELECT COUNT(*) FROM u WHERE u.k = t.k) ORDER BY id",
				Expected: []sql.Row{},
			},
			{
				Query:    "SELECT id FROM t WHERE EXISTS (SELECT SUM(u.k) FROM u WHERE u.k = t.k) ORDER BY id",
				Expected: []sql.Row{{1}, {2}},
			},
			{
				Query:    "SELECT id FROM t WHERE NOT EXISTS (SELECT SUM(u.k) FROM u WHERE u.k = t.k) ORDER BY id",
				Expected: []sql.Row{},
			},
			{
				Query:    "SELECT id FROM t WHERE EXISTS (SELECT SUM(u.k) FROM u WHERE u.k = t.k GROUP BY u.k) ORDER BY id",
				Expected: []sql.Row{{1}},
			},
			{
				Query:    "SELECT id FROM t WHERE EXISTS (SELECT SUM(u.k) FROM u WHERE u.k = 999) ORDER BY id",
				Expected: []sql.Row{{1}, {2}},
			},
			{
				Query:    "SELECT id FROM t WHERE NOT EXISTS (SELECT SUM(u.k) FROM u WHERE u.k = 999) ORDER BY id",
				Expected: []sql.Row{},
			},
			{
				Query:    "SELECT id FROM t WHERE EXISTS (SELECT SUM(e.y) FROM e) ORDER BY id",
				Expected: []sql.Row{{1}, {2}},
			},
			{
				Query:    "SELECT id FROM t WHERE EXISTS(SELECT COUNT(*) FROM u WHERE u.k = t.k HAVING COUNT(*) > 0) ORDER BY id",
				Expected: []sql.Row{{1}},
			},
			{
				Query:    "SELECT id FROM t WHERE EXISTS(SELECT COUNT(*) FROM u WHERE u.k = t.k LIMIT 0) ORDER BY id",
				Expected: []sql.Row{},
			},
			{
				Query:    "SELECT id FROM t WHERE EXISTS(SELECT COUNT(*) FROM u WHERE u.k = t.k LIMIT 1 OFFSET 1) ORDER BY id",
				Expected: []sql.Row{},
			},
			{
				Query: "DELETE FROM t WHERE NOT EXISTS(SELECT COUNT(*) FROM u WHERE u.k = t.k)",
			},
			{
				Query:    "SELECT id FROM t ORDER BY id",
				Expected: []sql.Row{{1}, {2}},
			},
			{
				Query: "DELETE FROM t WHERE NOT EXISTS(SELECT COUNT(*) FROM u WHERE u.k = 99)",
			},
			{
				Query:    "SELECT id FROM t ORDER BY id",
				Expected: []sql.Row{{1}, {2}},
			},
			{
				Query: "UPDATE t SET f = 9 WHERE NOT EXISTS(SELECT COUNT(*) FROM u WHERE u.k = t.k)",
			},
			{
				Query:    "SELECT id, f FROM t ORDER BY id",
				Expected: []sql.Row{{1, 0}, {2, 0}},
			},
			{
				Query: "CREATE TABLE r (id INT, k INT)",
			},
			{
				Query: "INSERT INTO r SELECT id, k FROM t WHERE NOT EXISTS(SELECT COUNT(*) FROM u WHERE u.k = t.k)",
			},
			{
				Query:    "SELECT id FROM r ORDER BY id",
				Expected: []sql.Row{},
			},
			{
				Query: "CREATE TABLE c AS SELECT id, k FROM t WHERE NOT EXISTS(SELECT COUNT(*) FROM u WHERE u.k = t.k)",
			},
			{
				Query:    "SELECT id FROM c ORDER BY id",
				Expected: []sql.Row{},
			},
		},
	},
	{
		// https://github.com/dolthub/dolt/issues/11771
		Name: "EXISTS and NOT EXISTS with join and correlated ON clause",
		SetUpScript: []string{
			"CREATE TABLE a (id INT PRIMARY KEY)",
			"CREATE TABLE b (a_id INT, c_id INT)",
			"CREATE TABLE c (id INT PRIMARY KEY)",
			"INSERT INTO a VALUES (1), (2)",
			"INSERT INTO c VALUES (9)",
			"INSERT INTO b VALUES (1, 9)",
		},
		Assertions: []ScriptTestAssertion{
			{
				Query:    "SELECT b.a_id, b.c_id FROM b JOIN c ON c.id = b.c_id",
				Expected: []sql.Row{{1, 9}},
			},
			{
				Query:    "SELECT a.id FROM a WHERE EXISTS (SELECT 1 FROM b JOIN c ON c.id = b.c_id WHERE b.a_id = a.id)",
				Expected: []sql.Row{{1}},
			},
			{
				Query:    "SELECT a.id FROM a WHERE EXISTS (SELECT 1 FROM b JOIN c ON c.id = b.c_id AND b.a_id = a.id)",
				Expected: []sql.Row{{1}},
			},
			{
				Query:    "SELECT a.id FROM a WHERE NOT EXISTS (SELECT 1 FROM b JOIN c ON c.id = b.c_id WHERE b.a_id = a.id)",
				Expected: []sql.Row{{2}},
			},
			{
				Query:    "SELECT a.id FROM a WHERE NOT EXISTS (SELECT 1 FROM b JOIN c ON c.id = b.c_id AND b.a_id = a.id)",
				Expected: []sql.Row{{2}},
			},
			{
				Query:    "SELECT a.id FROM a WHERE EXISTS (SELECT 1 FROM b LEFT JOIN c ON c.id = b.c_id AND b.a_id = a.id) ORDER BY a.id",
				Expected: []sql.Row{{1}, {2}},
			},
			{
				Query:    "SELECT a.id FROM a WHERE EXISTS (SELECT 1 FROM b WHERE b.a_id = a.id)",
				Expected: []sql.Row{{1}},
			},
			{
				Query:    "SELECT a.id FROM a WHERE EXISTS (SELECT 1 FROM b JOIN c ON b.a_id = a.id) ORDER BY a.id",
				Expected: []sql.Row{{1}},
			},
			{
				Query:    "SELECT a.id FROM a WHERE NOT EXISTS (SELECT 1 FROM b JOIN c ON b.a_id = a.id) ORDER BY a.id",
				Expected: []sql.Row{{2}},
			},
			{
				Query:    "SELECT a.id FROM a WHERE EXISTS (SELECT 1 FROM b JOIN c ON c.id = b.c_id AND (b.a_id = a.id OR a.id = 99)) ORDER BY a.id",
				Expected: []sql.Row{{1}},
			},
			{
				Query:    "SELECT a.id FROM a WHERE NOT EXISTS (SELECT 1 FROM b JOIN c ON c.id = b.c_id AND (b.a_id = a.id OR a.id = 99)) ORDER BY a.id",
				Expected: []sql.Row{{2}},
			},
			{
				Query:    "SELECT a.id FROM a WHERE EXISTS (SELECT 1 FROM b JOIN c ON c.id = b.c_id AND b.a_id = a.id - 0) ORDER BY a.id",
				Expected: []sql.Row{{1}},
			},
			{
				Query:    "SELECT a.id FROM a WHERE EXISTS (SELECT 1 FROM b JOIN c ON c.id = b.c_id AND b.a_id = a.id WHERE a.id > 0) ORDER BY a.id",
				Expected: []sql.Row{{1}},
			},
			{
				Query:    "SELECT a.id FROM a WHERE EXISTS (SELECT 1 FROM b JOIN c ON c.id = b.c_id AND b.a_id = a.id WHERE b.c_id = 9) ORDER BY a.id",
				Expected: []sql.Row{{1}},
			},
			{
				Query:    "SELECT a.id FROM a WHERE EXISTS (SELECT 1 FROM b JOIN c ON c.id = b.c_id AND b.a_id = a.id WHERE b.c_id = 999) ORDER BY a.id",
				Expected: []sql.Row{},
			},
			{
				Query:    "SELECT a.id FROM a WHERE EXISTS (SELECT 1 FROM b AS a JOIN c ON c.id = a.c_id AND a.a_id = mydb.a.id) ORDER BY a.id",
				Expected: []sql.Row{{1}},
			},
		},
	},
	{
		Name: "EXISTS with nested inner join on null-supplying side of outer join",
		SetUpScript: []string{
			"CREATE TABLE outer_rows (id INT PRIMARY KEY)",
			"CREATE TABLE left_rows (owner_id INT)",
			"CREATE TABLE middle (id INT)",
			"CREATE TABLE right_rows (middle_id INT)",
			"INSERT INTO outer_rows VALUES (1)",
			"INSERT INTO left_rows VALUES (1)",
			"INSERT INTO middle VALUES (7)",
		},
		Assertions: []ScriptTestAssertion{
			{
				Query: "SELECT o.id FROM outer_rows o WHERE EXISTS (" +
					"SELECT 1 FROM left_rows l LEFT JOIN (middle m JOIN right_rows r ON r.middle_id = m.id AND m.id = o.id) ON l.owner_id = o.id" +
					") ORDER BY o.id",
				Expected: []sql.Row{{1}},
			},
		},
	},
	{
		// https://github.com/dolthub/dolt/issues/11489
		Name:    "EXISTS over an ungrouped aggregate evaluates input errors",
		Dialect: "mysql",
		SetUpScript: []string{
			"CREATE TABLE u (k INT PRIMARY KEY)",
			"INSERT INTO u VALUES (10)",
		},
		Assertions: []ScriptTestAssertion{
			{
				Query:          "SELECT 1 WHERE EXISTS(SELECT SUM(REGEXP_LIKE(u.k, '[')) FROM u)",
				ExpectedErrStr: "the given regular expression is invalid",
			},
		},
	},
	{
		Name: "NOT EXISTS with nullable filter",
		SetUpScript: []string{
			"CREATE TABLE t0(c0 INT , c1 INT);",
			"INSERT INTO t0(c0, c1) VALUES (1, -2);",
			"create table t1(c0 int, primary key(c0))",
			"insert into t1 values (1)",
			"create table t2(c0 varchar(500), primary key(c0))",
			"insert into t2 values ('9')",
			"create table t3(c0 boolean, primary key(c0))",
			"insert into t3 values(false)",
		},
		Assertions: []ScriptTestAssertion{
			{
				// https://github.com/dolthub/dolt/issues/10070
				Query:    `SELECT * FROM t0 WHERE NOT EXISTS (SELECT 1 FROM (SELECT 1) alias0 WHERE (CASE -1 WHEN t0.c1 THEN false END));`,
				Expected: []sql.Row{{1, -2}},
			},
			{
				// https://github.com/dolthub/dolt/issues/10092
				Query:    "select * from t1 where not exists (select 1 from (select 1) as subquery where weekday(t1.c0))",
				Expected: []sql.Row{{1}},
			},
			{
				// https://github.com/dolthub/dolt/issues/10102
				Query:    "SELECT * FROM t2 WHERE NOT EXISTS (SELECT 1 FROM (SELECT 1) AS sub0 WHERE ASIN(t2.c0));",
				Expected: []sql.Row{{"9"}},
				// Postgres does not allow varchar types as inputs for ASIN
				Dialect: "mysql",
			},
			{
				// https://github.com/dolthub/dolt/issues/10157
				Query:    "SELECT * FROM t3 WHERE NOT EXISTS (SELECT 1 FROM (SELECT 1) AS sub0 WHERE LOG2(t3.c0));",
				Expected: []sql.Row{{0}},
			},
		},
	},
	{
		// https://github.com/dolthub/dolt/issues/10234
		Name: "NOT EXISTS with nullable column in OR filter",
		SetUpScript: []string{
			"create table t0(c0 boolean)",
			"create table t1(c0 boolean)",
			"insert into t0 values (null)",
			"insert into t1 values (true)",
		},
		Assertions: []ScriptTestAssertion{
			{
				Query:    "SELECT * FROM t1 WHERE NOT EXISTS (SELECT 1 FROM t0 WHERE (t0.c0)OR(t1.c0))",
				Expected: []sql.Row{},
			},
		},
	},
	{
		// https://github.com/dolthub/dolt/issues/10258
		Name: "WHERE NOT EXISTS from empty view",
		SetUpScript: []string{
			"CREATE TABLE t1(c0 boolean, c1 boolean);",
			"insert into t1(c0) values (true), (false)",
			"create view v0(c0) as select true having false",
		},
		Assertions: []ScriptTestAssertion{
			{
				Query:    "SELECT * from t1 where not exists (select 1 from v0 where (case t1.c1 when false then v0.c0 else t1.c0 end)) order by c0",
				Expected: []sql.Row{{0, nil}, {1, nil}},
			},
		},
	},
	{
		Name:    "Scalar subquery referencing a preceding SELECT alias",
		Dialect: "mysql",
		SetUpScript: []string{
			"CREATE TABLE outer_rows (x INT)",
			"CREATE TABLE inner_rows (y INT)",
			"INSERT INTO outer_rows VALUES (1), (2), (3)",
			"INSERT INTO inner_rows VALUES (10), (20), (30)",
		},
		Query:    "SELECT x * 10 AS threshold, (SELECT MAX(y) FROM inner_rows WHERE y <= threshold) FROM outer_rows ORDER BY 1",
		Expected: []sql.Row{{10, 10}, {20, 20}, {30, 30}},
	},
	{
		Name: "Subqueries inside NOT EXISTS clause with correlated column filter",
		SetUpScript: []string{
			"CREATE TABLE issues (id INT PRIMARY KEY, title TEXT, status TEXT);",
			"CREATE TABLE dependencies (issue_id INT, depends_on_id INT, type TEXT);",
			`INSERT INTO issues (id, title, status) VALUES
					(1, 'Login API',        'open'),
					(2, 'Auth Library',    'in_progress'),
					(3, 'User Profile',    'open'),
					(4, 'Profile UI',      'open'),
					(5, 'Settings Page',   'open'),
					(6, 'Marketing Page',  'open'),
					(7, 'Old Feature',     'closed');`,
			`INSERT INTO dependencies (issue_id, depends_on_id, type) VALUES
					(3, 1, 'blocks'),
					(3, 2, 'blocks'),
					(4, 3, 'parent-child'),
					(5, 4, 'parent-child');`,
		},
		Assertions: []ScriptTestAssertion{
			{
				// https://github.com/dolthub/dolt/issues/10472
				Query: `WITH RECURSIVE
					  blocked_directly AS (
						SELECT DISTINCT d.issue_id
						FROM dependencies d
						JOIN issues blocker ON d.depends_on_id = blocker.id
						WHERE d.type = 'blocks'
						  AND blocker.status IN ('open', 'in_progress', 'blocked', 'deferred', 'hooked')
					  ),
					  blocked_transitively AS (
						SELECT issue_id, 0 as depth
						FROM blocked_directly
						UNION ALL
						SELECT d.issue_id, bt.depth + 1
						FROM blocked_transitively bt
						JOIN dependencies d ON d.depends_on_id = bt.issue_id
						WHERE d.type = 'parent-child'
						  AND bt.depth < 50
					  )
					SELECT i.*
					FROM issues i
					WHERE i.status = 'open'
					  AND NOT EXISTS (
						SELECT 1 FROM blocked_transitively WHERE issue_id = i.id
					  );`,
				Expected: []sql.Row{{1, "Login API", "open"}, {6, "Marketing Page", "open"}},
			},
			{
				Query: `WITH blocked_directly AS (
						SELECT DISTINCT d.issue_id
						FROM dependencies d
						JOIN issues blocker ON d.depends_on_id = blocker.id
						WHERE d.type = 'blocks'
						  AND blocker.status IN ('open', 'in_progress', 'blocked', 'deferred', 'hooked')
					  )
					SELECT i.id
					FROM issues i
					WHERE i.status = 'open'
					  AND NOT EXISTS (
						SELECT 1 FROM blocked_directly WHERE issue_id = i.id
					  );`,
				Expected: []sql.Row{{1}, {4}, {5}, {6}},
			},
			{
				Query: `SELECT i.id
						FROM issues i
						WHERE i.status = 'open'
						  AND NOT EXISTS (
							SELECT 1 FROM (
					  SELECT DISTINCT d.issue_id
						FROM dependencies d
						JOIN issues blocker ON d.depends_on_id = blocker.id
						WHERE d.type = 'blocks' AND blocker.status IN ('open', 'in_progress', 'blocked', 'deferred', 'hooked')
					) as blocked WHERE blocked.issue_id = i.id);`,
				Expected: []sql.Row{{1}, {4}, {5}, {6}},
			},
		},
	},
	{
		// https://github.com/dolthub/dolt/issues/10600
		Name: "self-referential NOT IN subquery",
		SetUpScript: []string{
			"CREATE TABLE bug_repro (id VARCHAR(32) PRIMARY KEY, status VARCHAR(16), name VARCHAR(32));",
			"INSERT INTO bug_repro VALUES ('a', 'open', 'x'), ('b', 'open', 'y'), ('c', 'open', 'z');",
		},
		Assertions: []ScriptTestAssertion{
			{
				Query: "SELECT * FROM bug_repro WHERE id NOT IN (SELECT id FROM bug_repro WHERE status='open' LIMIT 1);",
				Expected: []sql.Row{
					{"b", "open", "y"},
					{"c", "open", "z"},
				},
			},
			{
				Query:    "UPDATE bug_repro SET status='closed' WHERE id NOT IN (SELECT id FROM bug_repro WHERE status='open' LIMIT 1);",
				Expected: []sql.Row{{NewUpdateResult(2, 2)}},
			},
			{
				Query:    "INSERT INTO bug_repro VALUES ('d', 'open', 'zz')",
				Expected: []sql.Row{{types.NewOkResult(1)}},
			},
			{
				Query:    "DELETE FROM bug_repro WHERE status='open' AND id NOT IN (SELECT id FROM bug_repro WHERE status='open' LIMIT 1);",
				Expected: []sql.Row{{types.NewOkResult(1)}},
			},
			{
				Query: "select * from bug_repro",
				Expected: []sql.Row{
					{"a", "open", "x"},
					{"b", "closed", "y"},
					{"c", "closed", "z"},
				},
			},
			{
				Query:    "UPDATE bug_repro SET status='delete this' WHERE id NOT IN (SELECT id FROM bug_repro WHERE status='keep this');",
				Expected: []sql.Row{{NewUpdateResult(3, 3)}},
			},
			{
				Query: "select * from bug_repro",
				Expected: []sql.Row{
					{"a", "delete this", "x"},
					{"b", "delete this", "y"},
					{"c", "delete this", "z"},
				},
			},
		},
	},
	{
		Name: "NOT IN subquery over an indexed nullable column is NULL aware",
		SetUpScript: []string{
			"CREATE TABLE nullable_left (id int PRIMARY KEY, k int, INDEX nullable_left_k_idx (k));",
			"CREATE TABLE nullable_right (id int PRIMARY KEY, k int, INDEX nullable_right_k_idx (k));",
			"INSERT INTO nullable_left VALUES (1,1),(2,2),(3,3),(4,NULL),(5,5);",
			"INSERT INTO nullable_right VALUES (1,1),(2,2);",
			"CREATE TABLE null_key (id int PRIMARY KEY, k int, INDEX null_key_k_idx (k));",
			"INSERT INTO null_key VALUES (1,1),(2,2),(3,NULL);",
		},
		Assertions: []ScriptTestAssertion{
			{
				// NOT IN a list that contains NULL is UNKNOWN for every row, so
				// no row qualifies. The index joins must not answer this by
				// skipping the NULL key.
				Query:    "SELECT k FROM nullable_left WHERE k NOT IN (SELECT k FROM null_key) ORDER BY k;",
				Expected: []sql.Row{},
			},
			{
				Query:    "SELECT /*+ MERGE_JOIN(nullable_left,null_key) */ k FROM nullable_left WHERE k NOT IN (SELECT k FROM null_key) ORDER BY k;",
				Expected: []sql.Row{},
			},
			{
				Query:    "SELECT /*+ LOOKUP_JOIN(nullable_left,null_key) */ k FROM nullable_left WHERE k NOT IN (SELECT k FROM null_key) ORDER BY k;",
				Expected: []sql.Row{},
			},
			{
				// a NULL on the left is UNKNOWN as well, and is never returned
				Query:    "SELECT k FROM nullable_left WHERE k NOT IN (SELECT k FROM nullable_right) ORDER BY k;",
				Expected: []sql.Row{{3}, {5}},
			},
			{
				Query:    "SELECT /*+ MERGE_JOIN(nullable_left,nullable_right) */ k FROM nullable_left WHERE k NOT IN (SELECT k FROM nullable_right) ORDER BY k;",
				Expected: []sql.Row{{3}, {5}},
			},
			{
				Query:    "SELECT /*+ LOOKUP_JOIN(nullable_left,nullable_right) */ k FROM nullable_left WHERE k NOT IN (SELECT k FROM nullable_right) ORDER BY k;",
				Expected: []sql.Row{{3}, {5}},
			},
			{
				// NOT EXISTS is two valued, so a NULL key is returned.
				// DoltgreSQL's existing merge comparator panics on NULL in this control.
				Dialect:  "mysql",
				Query:    "SELECT k FROM nullable_left WHERE NOT EXISTS (SELECT 1 FROM null_key WHERE null_key.k = nullable_left.k) ORDER BY k IS NOT NULL, k;",
				Expected: []sql.Row{{nil}, {3}, {5}},
			},
		},
	},
	{
		Name: "NOT IN subquery over indexed non-nullable columns",
		SetUpScript: []string{
			"CREATE TABLE nonnull_left (id int PRIMARY KEY, k int NOT NULL, INDEX nonnull_left_k_idx (k));",
			"CREATE TABLE nonnull_right (id int PRIMARY KEY, k int NOT NULL, INDEX nonnull_right_k_idx (k));",
			"INSERT INTO nonnull_left VALUES (1,1),(2,2),(3,3),(4,5);",
			"INSERT INTO nonnull_right VALUES (1,1),(2,2);",
			"CREATE TABLE null_key (id int PRIMARY KEY, k int, INDEX null_key_k_idx (k));",
			"INSERT INTO null_key VALUES (1,1),(2,2),(3,NULL);",
		},
		Assertions: []ScriptTestAssertion{
			{
				Query:    "SELECT k FROM nonnull_left WHERE k NOT IN (SELECT k FROM nonnull_right) ORDER BY k;",
				Expected: []sql.Row{{3}, {5}},
			},
			{
				Query:     "SELECT /*+ MERGE_JOIN(nonnull_left,nonnull_right) */ k FROM nonnull_left WHERE k NOT IN (SELECT k FROM nonnull_right) ORDER BY k;",
				Expected:  []sql.Row{{3}, {5}},
				JoinTypes: []plan.JoinType{plan.JoinTypeLeftOuterMerge},
			},
			{
				Query:     "SELECT /*+ LOOKUP_JOIN(nonnull_left,nonnull_right) */ k FROM nonnull_left WHERE k NOT IN (SELECT k FROM nonnull_right) ORDER BY k;",
				Expected:  []sql.Row{{3}, {5}},
				JoinTypes: []plan.JoinType{plan.JoinTypeLeftOuterLookup},
			},
			{
				// A non-nullable left key must still observe NULLs on the right.
				Query:    "SELECT k FROM nonnull_left WHERE k NOT IN (SELECT k FROM null_key) ORDER BY k;",
				Expected: []sql.Row{},
			},
			{
				Query:    "SELECT /*+ MERGE_JOIN(nonnull_left,null_key) */ k FROM nonnull_left WHERE k NOT IN (SELECT k FROM null_key) ORDER BY k;",
				Expected: []sql.Row{},
			},
			{
				Query:    "SELECT /*+ LOOKUP_JOIN(nonnull_left,null_key) */ k FROM nonnull_left WHERE k NOT IN (SELECT k FROM null_key) ORDER BY k;",
				Expected: []sql.Row{},
			},
			{
				Query:    "SELECT k FROM nonnull_left WHERE NOT EXISTS (SELECT 1 FROM nonnull_right WHERE nonnull_right.k = nonnull_left.k) ORDER BY k;",
				Expected: []sql.Row{{3}, {5}},
			},
		},
	},
	{
		// https://github.com/dolthub/dolt/issues/11913
		Name: "NOT IN union subquery keeps NOT when a sibling NOT IN is unnested",
		SetUpScript: []string{
			"CREATE TABLE items (id VARCHAR(64) PRIMARY KEY, state VARCHAR(32));",
			"CREATE TABLE tags (item_id VARCHAR(64), tag VARCHAR(255));",
			"CREATE TABLE links (item_id VARCHAR(64), other_id VARCHAR(64), kind VARCHAR(32));",
			"INSERT INTO items VALUES ('a','live'),('b','live'),('root','live'),('leaf','busy');",
			"INSERT INTO tags VALUES ('a','x');",
			"INSERT INTO links VALUES ('leaf','root','holds');",
		},
		Assertions: []ScriptTestAssertion{
			{
				Query: `SELECT id FROM items
WHERE id NOT IN (SELECT DISTINCT l.item_id FROM links l INNER JOIN items i ON l.other_id = i.id WHERE i.state IN ('live','busy')
UNION SELECT DISTINCT l.other_id FROM links l INNER JOIN items i ON l.item_id = i.id WHERE i.state IN ('live','busy'))
AND id NOT IN (SELECT item_id FROM tags WHERE tag = 'x')`,
				Expected: []sql.Row{{"b"}},
			},
			{
				Query:    "SELECT id FROM items WHERE id NOT IN (SELECT item_id FROM tags WHERE tag = 'x') AND id NOT IN (SELECT item_id FROM links UNION SELECT other_id FROM links) ORDER BY id",
				Expected: []sql.Row{{"b"}},
			},
			{
				Query:    "SELECT id FROM items WHERE id IN (SELECT item_id FROM links UNION SELECT other_id FROM links) AND id NOT IN (SELECT item_id FROM tags WHERE tag = 'x') ORDER BY id",
				Expected: []sql.Row{{"leaf"}, {"root"}},
			},
		},
	},
	{
		// https://github.com/dolthub/dolt/issues/11548
		Name: "correlated subquery over a derived table with a window or limit",
		SetUpScript: []string{
			"CREATE TABLE t (id INT PRIMARY KEY, k INT);",
			"INSERT INTO t VALUES (1, 10), (2, 20);",
		},
		Assertions: []ScriptTestAssertion{
			{
				Query:    "SELECT o.id FROM t AS o WHERE NOT EXISTS (SELECT 1 FROM (SELECT id, ROW_NUMBER() OVER (ORDER BY k, id) AS rn FROM t) AS w WHERE w.id = o.id AND w.rn <= 1) ORDER BY o.id;",
				Expected: []sql.Row{{2}},
			},
			{
				Query:    "SELECT o.id FROM t AS o WHERE EXISTS (SELECT 1 FROM (SELECT id, ROW_NUMBER() OVER (ORDER BY k, id) AS rn FROM t) AS w WHERE w.id = o.id AND w.rn <= 1) ORDER BY o.id;",
				Expected: []sql.Row{{1}},
			},
			{
				Query:    "SELECT o.id FROM t AS o WHERE EXISTS (SELECT 1 FROM (SELECT id FROM t ORDER BY id LIMIT 1) AS w WHERE w.id = o.id) ORDER BY o.id;",
				Expected: []sql.Row{{1}},
			},
			{
				Query:    "SELECT o.id FROM t AS o WHERE EXISTS (SELECT 1 FROM (SELECT id FROM t ORDER BY id LIMIT 1 OFFSET 1) AS w WHERE w.id = o.id) ORDER BY o.id;",
				Expected: []sql.Row{{2}},
			},
		},
	},
	{
		// https://github.com/dolthub/dolt/issues/12366
		Name: "select all from a CTE that selects all from a table",
		SetUpScript: []string{
			"CREATE TABLE mytable (customer_id INT AUTO_INCREMENT PRIMARY KEY, first_name VARCHAR(100) NOT NULL);",
			"INSERT INTO mytable (first_name) VALUES ('tim'), ('tom'), ('tim');",
		},
		Assertions: []ScriptTestAssertion{
			{
				Query:    "SELECT * FROM (WITH source AS (SELECT * FROM mytable) SELECT * FROM source) AS model_limit_subq LIMIT 500;",
				Expected: []sql.Row{{1, "tim"}, {2, "tom"}, {3, "tim"}},
			},
			{
				Query:    "SELECT * FROM (WITH source AS (SELECT * FROM mytable t) SELECT * FROM source) AS model_limit_subq LIMIT 500;",
				Expected: []sql.Row{{1, "tim"}, {2, "tom"}, {3, "tim"}},
			},
			{
				Query:    "SELECT * FROM (WITH source AS (SELECT * FROM mytable) SELECT * FROM source) AS model_limit_subq LIMIT 1;",
				Expected: []sql.Row{{1, "tim"}},
			},
			{
				Query:    "SELECT * FROM (WITH source AS (SELECT * FROM mytable) SELECT * FROM source) AS model_limit_subq LIMIT 1 OFFSET 1;",
				Expected: []sql.Row{{2, "tom"}},
			},
			{
				Query:    "SELECT DISTINCT * FROM (WITH source AS (SELECT * FROM mytable) SELECT * FROM source) AS model_limit_subq;",
				Expected: []sql.Row{{1, "tim"}, {2, "tom"}, {3, "tim"}},
			},
		},
	},
	{
		// https://github.com/dolthub/dolt/issues/11504
		Name: "ORDER BY with DISTINCT on scalar subqueries and derived tables",
		SetUpScript: []string{
			"CREATE TABLE t (id INT PRIMARY KEY, a INT);",
			"INSERT INTO t VALUES (1, 1), (2, 2), (3, 4), (4, 3), (5, 1), (6, 7), (7, 2), (8, 0);",
			"CREATE TABLE w (id INT PRIMARY KEY, g INT NOT NULL, k INT NOT NULL);",
			"INSERT INTO w VALUES (1, 0, 0), (2, 0, 1), (3, 0, 2);",
		},
		Assertions: []ScriptTestAssertion{
			{
				Dialect:  "mysql",
				Query:    "SELECT DISTINCT (SELECT MAX(k) FROM w WHERE w.g = t.a) FROM t ORDER BY 1;",
				Expected: []sql.Row{{nil}, {2}},
			},
			{
				Dialect:  "mysql",
				Query:    "SELECT DISTINCT (SELECT MAX(k) FROM w WHERE w.g = t.a) AS mk FROM t ORDER BY 1;",
				Expected: []sql.Row{{nil}, {2}},
			},
			{
				Query:    "SELECT d.id AS x FROM (SELECT id FROM t) d ORDER BY 1 LIMIT 3;",
				Expected: []sql.Row{{1}, {2}, {3}},
			},
			{
				Query:    "SELECT DISTINCT d.id AS x FROM (SELECT id FROM t) d ORDER BY d.id LIMIT 3;",
				Expected: []sql.Row{{1}, {2}, {3}},
			},
		},
	},
}

// SQLLogicSubqueryTests is a list of all the logic tests that are run against the sql engine.
var SQLLogicSubqueryTests = []ScriptTest{
	{
		Name: "exists, in, all, any subquery",
		SetUpScript: []string{
			"CREATE TABLE c (c_id INT PRIMARY KEY, bill TEXT);",
			"CREATE TABLE o (o_id INT PRIMARY KEY, c_id INT, ship TEXT);",
			"INSERT INTO c VALUES (1, 'CA'), (2, 'TX'), (3, 'MA'), (4, 'TX'), (5, NULL), (6, 'FL');",
			"INSERT INTO o VALUES (10, 1, 'CA'), (20, 1, 'CA'), (30, 1, 'CA'), (40, 2, 'CA'), (50, 2, 'TX'), (60, 2, NULL), (70, 4, 'WY'), (80, 4, NULL), (90, 6, 'WA');",
		},
		Assertions: []ScriptTestAssertion{
			{
				Query: "SELECT * FROM c WHERE EXISTS(SELECT * FROM o WHERE o.c_id=c.c_id);",
				Expected: []sql.Row{
					{1, "CA"},
					{2, "TX"},
					{4, "TX"},
					{6, "FL"},
				},
			},
			{
				Query: "SELECT * FROM c WHERE NOT EXISTS(SELECT * FROM o WHERE o.c_id=c.c_id);",
				Expected: []sql.Row{
					{3, "MA"},
					{5, nil},
				},
			},
			{
				Query: "SELECT * FROM c WHERE EXISTS(SELECT * FROM o WHERE o.c_id=c.c_id) OR NOT EXISTS(SELECT * FROM o WHERE o.c_id=c.c_id);",
				Expected: []sql.Row{
					{1, "CA"},
					{2, "TX"},
					{3, "MA"},
					{4, "TX"},
					{5, nil},
					{6, "FL"},
				},
			},
			{
				Query: "SELECT * FROM c WHERE EXISTS(SELECT * FROM o WHERE o.c_id=c.c_id AND c.bill='TX');",
				Expected: []sql.Row{
					{2, "TX"},
					{4, "TX"},
				},
			},
			{
				Query: "SELECT * FROM c WHERE 'WY' IN (SELECT ship FROM o WHERE o.c_id=c.c_id);",
				Expected: []sql.Row{
					{4, "TX"},
				},
			},
			{
				Query: "SELECT * FROM c WHERE 'WY' IN (SELECT ship FROM o WHERE o.c_id=c.c_id) OR 'WA' IN (SELECT ship FROM o WHERE o.c_id=c.c_id);",
				Expected: []sql.Row{
					{4, "TX"},
					{6, "FL"},
				},
			},
			{
				Query: "SELECT * FROM c WHERE 'CA' IN (SELECT ship FROM o WHERE o.c_id=c.c_id) AND 'TX' NOT IN (SELECT ship FROM o WHERE o.c_id=c.c_id);",
				Expected: []sql.Row{
					{1, "CA"},
				},
			},
			{
				Query: "SELECT * FROM c WHERE bill IN (SELECT ship FROM o WHERE o.c_id=c.c_id);",
				Expected: []sql.Row{
					{1, "CA"},
					{2, "TX"},
				},
			},
			{
				Skip:  true,
				Query: "SELECT * FROM c WHERE bill = ALL(SELECT ship FROM o WHERE o.c_id=c.c_id);",
				Expected: []sql.Row{
					{1, "CA"},
					{3, "MA"},
					{5, nil},
				},
			},
			{
				Query: "SELECT * FROM c WHERE bill NOT IN (SELECT ship FROM o WHERE o.c_id=c.c_id);",
				Expected: []sql.Row{
					{3, "MA"},
					{5, nil},
					{6, "FL"},
				},
			},
			{
				Query: "SELECT * FROM c WHERE bill NOT IN (SELECT ship FROM o WHERE o.c_id=c.c_id AND ship IS NOT NULL);",
				Expected: []sql.Row{
					{3, "MA"},
					{4, "TX"},
					{5, nil},
					{6, "FL"},
				},
			},
			{
				Query: "SELECT * FROM c WHERE bill NOT IN (SELECT ship FROM o WHERE o.c_id=c.c_id AND ship IS NULL);",
				Expected: []sql.Row{
					{1, "CA"},
					{3, "MA"},
					{5, nil},
					{6, "FL"},
				},
			},
			{
				Skip:  true,
				Query: "SELECT * FROM c WHERE bill < ANY(SELECT ship FROM o WHERE o.c_id=c.c_id);",
				Expected: []sql.Row{
					{4, "TX"},
					{6, "FL"},
				},
			},
			{
				Skip:  true,
				Query: "SELECT * FROM c WHERE bill < SOME(SELECT ship FROM o WHERE o.c_id=c.c_id);",
				Expected: []sql.Row{
					{4, "TX"},
					{6, "FL"},
				},
			},
			{
				Skip:  true,
				Query: "SELECT * FROM c WHERE (bill < ANY(SELECT ship FROM o WHERE o.c_id=c.c_id)) IS NULL;",
				Expected: []sql.Row{
					{2, "TX"},
				},
			},
			{
				Skip:  true,
				Query: "SELECT * FROM c WHERE (bill < ANY(SELECT ship FROM o WHERE o.c_id=c.c_id)) IS NOT NULL;",
				Expected: []sql.Row{
					{1, "CA"},
					{3, "MA"},
					{4, "TX"},
					{5, nil},
					{6, "FL"},
				},
			},
			{
				Skip:  true,
				Query: "SELECT * FROM c WHERE bill > ANY(SELECT ship FROM o WHERE o.c_id=c.c_id);",
				Expected: []sql.Row{
					{2, "TX"},
				},
			},
			{
				Skip:  true,
				Query: "SELECT * FROM c WHERE (bill > ANY(SELECT ship FROM o WHERE o.c_id=c.c_id)) IS NULL;",
				Expected: []sql.Row{
					{4, "TX"},
				},
			},
			{
				Skip:  true,
				Query: "SELECT * FROM c WHERE (bill > ANY(SELECT ship FROM o WHERE o.c_id=c.c_id)) IS NOT NULL;",
				Expected: []sql.Row{
					{1, "CA"},
					{3, "MA"},
					{4, "TX"},
					{5, nil},
					{6, "FL"},
				},
			},
			{
				Skip:  true,
				Query: "SELECT * FROM c WHERE bill = ANY(SELECT ship FROM o);",
				Expected: []sql.Row{
					{1, "CA"},
					{3, "MA"},
					{4, "TX"},
					{5, nil},
					{6, "FL"},
				},
			},
			{
				Skip:  true,
				Query: "SELECT * FROM c WHERE bill = ANY(SELECT ship FROM o) OR bill IS NULL;",
				Expected: []sql.Row{
					{1, "CA"},
					{3, "MA"},
					{4, "TX"},
					{5, nil},
				},
			},
			{
				Query: "SELECT * FROM c WHERE (NULL IN (SELECT ship FROM o WHERE o.c_id=c.c_id)) IS NOT NULL;",
				Expected: []sql.Row{
					{3, "MA"},
					{5, nil},
				},
			},
			{
				Query: "SELECT * FROM c WHERE (NULL NOT IN (SELECT ship FROM o WHERE o.c_id=c.c_id)) IS NOT NULL;",
				Expected: []sql.Row{
					{3, "MA"},
					{5, nil},
				},
			},
			{
				Query: "SELECT * FROM c WHERE (replace(bill, 'TX', 'WY') IN (SELECT ship FROM o WHERE o.c_id=c.c_id)) IS NULL;",
				Expected: []sql.Row{
					{2, "TX"},
				},
			},
			{
				Skip:  true,
				Query: "SELECT * FROM c WHERE bill = ALL(SELECT ship FROM o WHERE o.c_id=c.c_id) OR EXISTS(SELECT * FROM o WHERE o.c_id=c.c_id AND ship='WY');",
				Expected: []sql.Row{
					{1, "CA"},
					{3, "MA"},
					{4, "TX"},
					{5, nil},
				},
			},
			{
				Skip:  true,
				Query: "SELECT * FROM c WHERE bill = ALL(SELECT ship FROM o WHERE o.c_id=c.c_id) AND EXISTS(SELECT * FROM o WHERE o.c_id=c.c_id);",
				Expected: []sql.Row{
					{1, "CA"},
				},
			},
			{
				Query: "SELECT * FROM c WHERE (SELECT count(*) FROM o WHERE o.c_id=c.c_id) > 1;",
				Expected: []sql.Row{
					{1, "CA"},
					{2, "TX"},
					{4, "TX"},
				},
			},
			{
				Query: "SELECT * FROM c WHERE (SELECT count(ship) FROM o WHERE o.c_id=c.c_id) > 1;",
				Expected: []sql.Row{
					{1, "CA"},
					{2, "TX"},
				},
			},
			{
				Query: "SELECT c.c_id, o.o_id, o.ship FROM c INNER JOIN o ON o.ship = (SELECT min(o.ship) FROM o WHERE o.c_id=c.c_id) ORDER BY c.c_id, o.o_id, o.ship;",
				Expected: []sql.Row{
					{1, 10, "CA"},
					{1, 20, "CA"},
					{1, 30, "CA"},
					{1, 40, "CA"},
					{2, 10, "CA"},
					{2, 20, "CA"},
					{2, 30, "CA"},
					{2, 40, "CA"},
					{4, 70, "WY"},
					{6, 90, "WA"},
				},
			},
			{
				Query: "SELECT c.c_id, o.o_id, o.ship FROM c INNER JOIN o ON c.c_id=o.c_id AND o.ship = (SELECT min(o.ship) FROM o WHERE o.c_id=c.c_id) ORDER BY c.c_id, o.o_id, o.ship;",
				Expected: []sql.Row{
					{1, 10, "CA"},
					{1, 20, "CA"},
					{1, 30, "CA"},
					{2, 40, "CA"},
					{4, 70, "WY"},
					{6, 90, "WA"},
				},
			},
			{
				Query: "SELECT c.c_id, o.ship, count(*) FROM c INNER JOIN o ON c.c_id=o.c_id WHERE (SELECT count(*) FROM o AS o2 WHERE o2.ship = o.ship AND o2.c_id = o.c_id) > (SELECT count(*) FROM o AS o2 WHERE o2.ship = o.ship AND o2.c_id <> o.c_id) GROUP BY c.c_id, o.ship;",
				Expected: []sql.Row{
					{1, "CA", 3},
					{2, "TX", 1},
					{4, "WY", 1},
					{6, "WA", 1},
				},
			},
			{
				Query: "SELECT * FROM c WHERE (SELECT count(*) FROM o WHERE o.c_id=c.c_id) > 1 AND (SELECT max(ship) FROM o WHERE o.c_id=c.c_id) = 'CA';",
				Expected: []sql.Row{
					{1, "CA"},
				},
			},
			{
				Query: "SELECT * FROM c WHERE (SELECT count(*) FROM o WHERE o.c_id=c.c_id) > 1 OR EXISTS(SELECT ship FROM o WHERE o.c_id=c.c_id AND ship IS NULL);",
				Expected: []sql.Row{
					{1, "CA"},
					{2, "TX"},
					{4, "TX"},
				},
			},
			{
				Query: "SELECT c_id, bill FROM c AS c2 WHERE EXISTS(SELECT * FROM c WHERE bill=(SELECT max(ship) FROM o WHERE c_id=c2.c_id AND c_id=c.c_id));",
				Expected: []sql.Row{
					{1, "CA"},
					{2, "TX"},
				},
			},
			{
				Query: "SELECT c_id, bill FROM c AS c2 WHERE EXISTS(SELECT * FROM c WHERE bill=(SELECT min(ship) FROM o WHERE c_id=c2.c_id AND c_id=c.c_id));",
				Expected: []sql.Row{
					{1, "CA"},
				},
			},
			{
				Skip:  true,
				Query: "SELECT c_id, bill FROM c AS c2 WHERE EXISTS(SELECT * FROM c WHERE bill=(SELECT coalesce(min(ship), bill) FROM o WHERE c_id=c2.c_id AND c_id=c.c_id));",
				Expected: []sql.Row{
					{1, "CA"},
					{2, "TX"},
					{3, "MA"},
					{4, "TX"},
					{5, nil},
					{6, "FL"},
				},
			},
			{
				Query: "SELECT c_id, bill FROM c AS c2 WHERE EXISTS(SELECT * FROM (SELECT c_id, coalesce(ship, bill) AS state FROM o WHERE c_id=c2.c_id) AS o WHERE state=bill);",
				Expected: []sql.Row{
					{1, "CA"},
					{2, "TX"},
					{4, "TX"},
				},
			},
			{
				Query: "SELECT c_id, bill FROM c AS c2 WHERE EXISTS(SELECT * FROM (SELECT c_id, coalesce(ship, bill) AS state FROM o) AS o WHERE c_id = c2.c_id AND state = bill);",
				Expected: []sql.Row{
					{1, "CA"},
					{2, "TX"},
					{4, "TX"},
				},
			},
			{
				Query: "SELECT c_id, bill FROM c AS c2 WHERE EXISTS(SELECT * FROM (SELECT c_id, ship AS state FROM o) AS o WHERE c_id = c2.c_id AND coalesce(state, bill) = bill);",
				Expected: []sql.Row{
					{1, "CA"},
					{2, "TX"},
					{4, "TX"},
				},
			},
			{
				Query: "SELECT c_id, bill FROM c AS c2 WHERE EXISTS(SELECT c_id, ship FROM o WHERE c_id = c2.c_id AND coalesce(ship, bill) = bill);",
				Expected: []sql.Row{
					{1, "CA"},
					{2, "TX"},
					{4, "TX"},
				},
			},
			{
				Query: "SELECT c_id, bill FROM c AS c2 WHERE EXISTS(SELECT * FROM (SELECT c_id, ship AS state FROM o) AS o WHERE c_id = c2.c_id AND coalesce(state, bill) = bill);",
				Expected: []sql.Row{
					{1, "CA"},
					{2, "TX"},
					{4, "TX"},
				},
			},
			{
				Query: "SELECT * FROM c WHERE (SELECT ship FROM o WHERE o.c_id=c.c_id ORDER BY ship LIMIT 1) IS NOT NULL",
				Expected: []sql.Row{
					{1, "CA"},
					{6, "FL"},
				},
			},
			{
				Query: "SELECT * FROM c WHERE (SELECT ship FROM o WHERE o.c_id=c.c_id AND ship IS NOT NULL ORDER BY ship LIMIT 1)='CA' OR (SELECT ship FROM o WHERE o.c_id=c.c_id AND ship IS NOT NULL ORDER BY ship LIMIT 1)='WY' ORDER BY c_id",
				Expected: []sql.Row{
					{1, "CA"},
					{2, "TX"},
					{4, "TX"},
				},
			},
			{
				Query:    "SELECT * FROM c WHERE (SELECT o_id FROM o WHERE o.c_id=c.c_id AND ship='WY')=4;",
				Expected: []sql.Row{},
			},
			{
				Query: "SELECT * FROM c WHERE c_id=(SELECT c_id FROM o WHERE ship='CA' AND c_id<>1 AND bill='TX');",
				Expected: []sql.Row{
					{2, "TX"},
				},
			},
			{
				Query: "SELECT * FROM c WHERE c_id=(SELECT c_id FROM o WHERE ship='WA' AND bill='FL')",
				Expected: []sql.Row{
					{6, "FL"},
				},
			},
			{
				Query: "SELECT * FROM c WHERE (SELECT ship  FROM o WHERE o.c_id=c.c_id AND ship IS NOT NULL AND (SELECT count(*) FROM o WHERE o.c_id=c.c_id)<=1)='WA';",
				Expected: []sql.Row{
					{6, "FL"},
				},
			},
			{
				Query: "SELECT c_id, EXISTS(SELECT * FROM o WHERE o.c_id=c.c_id) FROM c ORDER BY c_id;",
				Expected: []sql.Row{
					{1, true},
					{2, true},
					{3, false},
					{4, true},
					{5, false},
					{6, true},
				},
			},
			{
				Query: "SELECT c_id, NOT EXISTS(SELECT * FROM o WHERE o.c_id=c.c_id) FROM c ORDER BY c_id;",
				Expected: []sql.Row{
					{1, false},
					{2, false},
					{3, true},
					{4, false},
					{5, true},
					{6, false},
				},
			},
			{
				Query: "SELECT c_id, EXISTS(SELECT * FROM o WHERE o.c_id=c.c_id) OR NOT EXISTS(SELECT * FROM o WHERE o.c_id=c.c_id) FROM c ORDER BY c_id;",
				Expected: []sql.Row{
					{1, true},
					{2, true},
					{3, true},
					{4, true},
					{5, true},
					{6, true},
				},
			},
			{
				Query: "SELECT c_id, EXISTS(SELECT * FROM o WHERE o.c_id=c.c_id AND c.bill='TX') FROM c ORDER BY c_id;",
				Expected: []sql.Row{
					{1, false},
					{2, true},
					{3, false},
					{4, true},
					{5, false},
					{6, false},
				},
			},
			{
				Query: "SELECT c_id, 'WY' IN (SELECT ship FROM o WHERE o.c_id=c.c_id) FROM c ORDER BY c_id;",
				Expected: []sql.Row{
					{1, false},
					{2, nil},
					{3, false},
					{4, true},
					{5, false},
					{6, false},
				},
			},
			{
				Query: "SELECT c_id, 'WY' IN (SELECT ship FROM o WHERE o.c_id=c.c_id) OR 'WA' IN (SELECT ship FROM o WHERE o.c_id=c.c_id) FROM c ORDER BY c_id;",
				Expected: []sql.Row{
					{1, false},
					{2, nil},
					{3, false},
					{4, true},
					{5, false},
					{6, true},
				},
			},
			{
				Query: "SELECT c_id, 'CA' IN (SELECT ship FROM o WHERE o.c_id=c.c_id) AND 'TX' NOT IN (SELECT ship FROM o WHERE o.c_id=c.c_id) FROM c ORDER BY c_id;",
				Expected: []sql.Row{
					{1, true},
					{2, false},
					{3, false},
					{4, nil},
					{5, false},
					{6, false},
				},
			},
			{
				Query: "SELECT c_id, bill IN (SELECT ship FROM o WHERE o.c_id=c.c_id) FROM c ORDER BY c_id;",
				Expected: []sql.Row{
					{1, true},
					{2, true},
					{3, false},
					{4, nil},
					{5, false},
					{6, false},
				},
			},
			{
				Skip:  true,
				Query: "SELECT c_id, bill = ALL(SELECT ship FROM o WHERE o.c_id=c.c_id) FROM c ORDER BY c_id;",
				Expected: []sql.Row{
					{1, 1},
					{2, 0},
					{3, 1},
					{4, 0},
					{5, true},
					{6, 0},
				},
			},
			{
				Query: "SELECT c_id, bill NOT IN (SELECT ship FROM o WHERE o.c_id=c.c_id) FROM c ORDER BY c_id;",
				Expected: []sql.Row{
					{1, false},
					{2, false},
					{3, true},
					{4, nil},
					{5, true},
					{6, true},
				},
			},
			{
				Query: "SELECT c_id, bill NOT IN (SELECT ship FROM o WHERE o.c_id=c.c_id AND ship IS NOT NULL) FROM c ORDER BY c_id;",
				Expected: []sql.Row{
					{1, false},
					{2, false},
					{3, true},
					{4, true},
					{5, true},
					{6, true},
				},
			},
			{
				Query: "SELECT c_id, bill NOT IN (SELECT ship FROM o WHERE o.c_id=c.c_id AND ship IS NULL) FROM c ORDER BY c_id;",
				Expected: []sql.Row{
					{1, true},
					{2, nil},
					{3, true},
					{4, nil},
					{5, true},
					{6, true},
				},
			},
			{
				Skip:  true,
				Query: "SELECT c_id, bill < ANY(SELECT ship FROM o WHERE o.c_id=c.c_id) FROM c ORDER BY c_id;",
				Expected: []sql.Row{
					{1, false},
					{2, nil},
					{3, false},
					{4, true},
					{5, false},
					{6, true},
				},
			},
			{
				Skip:  true,
				Query: "SELECT c_id, (bill < ANY(SELECT ship FROM o WHERE o.c_id=c.c_id)) IS NULL FROM c ORDER BY c_id;",
				Expected: []sql.Row{
					{1, false},
					{2, true},
					{3, false},
					{4, false},
					{5, false},
					{6, false},
				},
			},
			{
				Skip:  true,
				Query: "SELECT c_id, (bill < ANY(SELECT ship FROM o WHERE o.c_id=c.c_id)) IS NOT NULL FROM c ORDER BY c_id;",
				Expected: []sql.Row{
					{1, true},
					{2, false},
					{3, true},
					{4, true},
					{5, true},
					{6, true},
				},
			},
			{
				Skip:  true,
				Query: "SELECT c_id, bill > ANY(SELECT ship FROM o WHERE o.c_id=c.c_id) FROM c ORDER BY c_id;",
				Expected: []sql.Row{
					{1, false},
					{2, true},
					{3, false},
					{4, nil},
					{5, false},
					{6, false},
				},
			},
			{
				Skip:  true,
				Query: "SELECT c_id, (bill > ANY(SELECT ship FROM o WHERE o.c_id=c.c_id)) IS NULL FROM c ORDER BY c_id;",
				Expected: []sql.Row{
					{1, false},
					{2, false},
					{3, false},
					{4, true},
					{5, false},
					{6, false},
				},
			},
			{
				Skip:  true,
				Query: "SELECT c_id, (bill > ANY(SELECT ship FROM o WHERE o.c_id=c.c_id)) IS NOT NULL FROM c ORDER BY c_id;",
				Expected: []sql.Row{
					{1, true},
					{2, true},
					{3, true},
					{4, false},
					{5, true},
					{6, true},
				},
			},
			{
				Skip:  true,
				Query: "SELECT c_id, bill = ANY(SELECT ship FROM o WHERE ship IS NOT NULL) FROM c;",
				Expected: []sql.Row{
					{1, true},
					{2, true},
					{3, false},
					{4, true},
					{5, nil},
					{6, false},
				},
			},
			{
				Skip:  true,
				Query: "SELECT c_id, bill = ANY(SELECT ship FROM o WHERE ship IS NOT NULL) OR bill IS NULL FROM c;",
				Expected: []sql.Row{
					{1, true},
					{2, true},
					{3, false},
					{4, true},
					{5, true},
					{6, false},
				},
			},
			{
				Query: "SELECT c_id, (NULL IN (SELECT ship FROM o WHERE o.c_id=c.c_id)) IS NOT NULL FROM c ORDER BY c_id;",
				Expected: []sql.Row{
					{1, false},
					{2, false},
					{3, true},
					{4, false},
					{5, true},
					{6, false},
				},
			},
			{
				Query: "SELECT c_id, (NULL NOT IN (SELECT ship FROM o WHERE o.c_id=c.c_id)) IS NOT NULL FROM c ORDER BY c_id;",
				Expected: []sql.Row{
					{1, false},
					{2, false},
					{3, true},
					{4, false},
					{5, true},
					{6, false},
				},
			},
			{
				Query: "SELECT c_id, (replace(bill, 'TX', 'WY') IN (SELECT ship FROM o WHERE o.c_id=c.c_id)) IS NULL FROM c ORDER BY c_id;",
				Expected: []sql.Row{
					{1, false},
					{2, true},
					{3, false},
					{4, false},
					{5, false},
					{6, false},
				},
			},
			{
				Skip:  true,
				Query: "SELECT c_id, bill = ALL(SELECT ship FROM o WHERE o.c_id=c.c_id) OR EXISTS(SELECT * FROM o WHERE o.c_id=c.c_id AND ship='WY') FROM c ORDER BY c_id;",
				Expected: []sql.Row{
					{1, true},
					{2, false},
					{3, true},
					{4, true},
					{5, true},
					{6, false},
				},
			},
			{
				Skip:  true,
				Query: "SELECT c_id, bill = ALL(SELECT ship FROM o WHERE o.c_id=c.c_id) AND EXISTS(SELECT * FROM o WHERE o.c_id=c.c_id) FROM c ORDER BY c_id;",
				Expected: []sql.Row{
					{1, true},
					{2, false},
					{3, false},
					{4, false},
					{5, false},
					{6, false},
				},
			},
			{
				Query: "SELECT * FROM c WHERE (SELECT min(ship) FROM o WHERE o.c_id=c.c_id) IN (SELECT ship FROM o WHERE o.c_id=c.c_id);",
				Expected: []sql.Row{
					{1, "CA"},
					{2, "TX"},
					{4, "TX"},
					{6, "FL"},
				},
			},
			{
				Query: "SELECT c_id, (SELECT min(ship) FROM o WHERE o.c_id=c.c_id) IN (SELECT ship FROM o WHERE o.c_id=c.c_id) FROM c ORDER BY c_id;",
				Expected: []sql.Row{
					{1, true},
					{2, true},
					{3, false},
					{4, true},
					{5, false},
					{6, true},
				},
			},
			{
				Query: "SELECT max((SELECT count(*) FROM o WHERE o.c_id=c.c_id)) FROM c;",
				Expected: []sql.Row{
					{3},
				},
			},
			{
				Query: "SELECT c_id, (SELECT count(*) FROM o WHERE o.c_id=c.c_id) FROM c ORDER BY c_id;",
				Expected: []sql.Row{
					{1, 3},
					{2, 3},
					{3, 0},
					{4, 2},
					{5, 0},
					{6, 1},
				},
			},
			{
				Query: "SELECT s.st, (SELECT count(*) FROM c WHERE c.bill=s.st) + (SELECT count(*) FROM o WHERE o.ship=s.st) FROM (SELECT c.bill AS st FROM c UNION SELECT o.ship AS st FROM o) s ORDER BY s.st;",
				Expected: []sql.Row{
					{nil, 0},
					{"CA", 5},
					{"FL", 1},
					{"MA", 1},
					{"TX", 3},
					{"WA", 1},
					{"WY", 1},
				},
			},
			{
				Query: "SELECT c.c_id, o.ship, count(*) AS cust, (SELECT count(*) FROM o AS o2 WHERE o2.ship = o.ship AND o2.c_id <> c.c_id) AS other  FROM c INNER JOIN o ON c.c_id=o.c_id GROUP BY c.c_id, o.ship;",
				Expected: []sql.Row{
					{1, "CA", 3, 1},
					{2, "CA", 1, 3},
					{2, "TX", 1, 0},
					{2, nil, 1, 0},
					{4, "WY", 1, 0},
					{4, nil, 1, 0},
					{6, "WA", 1, 0},
				},
			},
			{
				Query: "SELECT c.c_id, o.o_id, (SELECT max(CASE WHEN c2.bill > o2.ship THEN c2.bill ELSE o2.ship END) FROM c AS c2, o AS o2 WHERE c2.c_id=o2.c_id AND c2.c_id=c.c_id)  FROM c LEFT JOIN o ON c.c_id=o.c_id ORDER BY c.c_id, o.o_id;",
				Expected: []sql.Row{
					{1, 10, "CA"},
					{1, 20, "CA"},
					{1, 30, "CA"},
					{2, 40, "TX"},
					{2, 50, "TX"},
					{2, 60, "TX"},
					{3, nil, nil},
					{4, 70, "WY"},
					{4, 80, "WY"},
					{5, nil, nil},
					{6, 90, "WA"},
				},
			},
			{
				Query: "SELECT c.c_id, (SELECT ship FROM o WHERE o.c_id=c.c_id ORDER BY ship LIMIT 1) IS NOT NULL  FROM c ORDER BY c.c_id;",
				Expected: []sql.Row{
					{1, true},
					{2, false},
					{3, false},
					{4, false},
					{5, false},
					{6, true},
				},
			},
			{
				Query: "SELECT c.c_id, (SELECT ship FROM o WHERE o.c_id=c.c_id AND ship IS NOT NULL ORDER BY ship LIMIT 1)='CA' OR (SELECT ship FROM o WHERE o.c_id=c.c_id AND ship IS NOT NULL ORDER BY ship LIMIT 1)='WY' FROM c ORDER BY c_id;",
				Expected: []sql.Row{
					{1, true},
					{2, true},
					{3, nil},
					{4, true},
					{5, nil},
					{6, false},
				},
			},
			{
				Query: "SELECT * FROM (SELECT c_id AS c_c_id, bill FROM c) sq1, LATERAL (SELECT row_number() OVER () AS rownum FROM o WHERE c_id = c_c_id) sq2 ORDER BY c_c_id, bill, rownum;",
				Expected: []sql.Row{
					{1, "CA", 1},
					{1, "CA", 2},
					{1, "CA", 3},
					{2, "TX", 1},
					{2, "TX", 2},
					{2, "TX", 3},
					{4, "TX", 1},
					{4, "TX", 2},
					{6, "FL", 1},
				},
			},
			{
				Query: "SELECT *  FROM (SELECT bill FROM c) sq1, LATERAL (SELECT row_number() OVER (PARTITION BY bill) AS rownum FROM o WHERE ship = bill) sq2 ORDER BY bill, rownum;",
				Expected: []sql.Row{
					{"CA", 1},
					{"CA", 2},
					{"CA", 3},
					{"CA", 4},
					{"TX", 1},
					{"TX", 1},
				},
			},
			{
				Skip:  true,
				Query: "SELECT (SELECT count(*) FROM o WHERE o.c_id=c.c_id) AS order_cnt, count(*) AS cust_cnt  FROM c GROUP BY (SELECT count(*) FROM o WHERE o.c_id=c.c_id) ORDER BY (SELECT count(*) FROM o WHERE o.c_id=c.c_id) DESC;",
				Expected: []sql.Row{
					{3, 2},
					{2, 1},
					{1, 1},
					{0, 2},
				},
			},
			{
				Query: "SELECT c_cnt, o_cnt, c_cnt + o_cnt AS total  FROM (VALUES ROW((SELECT count(*) FROM c), (SELECT count(*) FROM o))) AS v(c_cnt, o_cnt)  WHERE c_cnt > 0 AND o_cnt > 0;",
				Expected: []sql.Row{
					{6, 9, 15},
				},
			},
			{
				Query: "SELECT c.c_id, o.o_id  FROM c INNER JOIN o ON c.c_id=o.c_id AND EXISTS(SELECT * FROM o WHERE o.c_id=c.c_id AND ship IS NULL);",
				Expected: []sql.Row{
					{2, 40},
					{2, 50},
					{2, 60},
					{4, 70},
					{4, 80},
				},
			},
		},
	},
	{
		// Skipping because we don't convert Time objects to strings in enginetests
		Skip: true,
		Name: "multiple nested subquery",
		SetUpScript: []string{
			"CREATE TABLE `groups`(id SERIAL PRIMARY KEY, data JSON);",
			"INSERT INTO `groups`(data) VALUES('{\"name\": \"Group 1\", \"members\": [{\"name\": \"admin\", \"type\": \"USER\"}, {\"name\": \"user\", \"type\": \"USER\"}]}');",
			"INSERT INTO `groups`(data) VALUES('{\"name\": \"Group 2\", \"members\": [{\"name\": \"admin2\", \"type\": \"USER\"}]}');",
			"CREATE TABLE t32786 (id VARCHAR(36) PRIMARY KEY, parent_id VARCHAR(36), parent_path text);",
			"INSERT INTO t32786 VALUES ('3AAA2577-DBC3-47E7-9E85-9CC7E19CF48A', null, null);",
			"INSERT INTO t32786 VALUES ('5AE7EAFD-8277-4F41-83DE-0FD4B4482169', '3AAA2577-DBC3-47E7-9E85-9CC7E19CF48A', null);",
			"CREATE TABLE users (id INT8 NOT NULL, name VARCHAR(50), PRIMARY KEY (id));",
			"INSERT INTO users(id, name) VALUES (1, 'user1');",
			"INSERT INTO users(id, name) VALUES (2, 'user2');",
			"INSERT INTO users(id, name) VALUES (3, 'user3');",
			"CREATE TABLE stuff(id INT8 NOT NULL, date DATE, user_id INT8, PRIMARY KEY (id), FOREIGN KEY (user_id) REFERENCES users (id));",
			"INSERT INTO stuff(id, date, user_id) VALUES (1, '2007-10-15', 1);",
			"INSERT INTO stuff(id, date, user_id) VALUES (2, '2007-12-15', 1);",
			"INSERT INTO stuff(id, date, user_id) VALUES (3, '2007-11-15', 1);",
			"INSERT INTO stuff(id, date, user_id) VALUES (4, '2008-01-15', 2);",
			"INSERT INTO stuff(id, date, user_id) VALUES (5, '2007-06-15', 3);",
			"INSERT INTO stuff(id, date, user_id) VALUES (6, '2007-03-15', 3);",
		},
		Assertions: []ScriptTestAssertion{
			{
				Skip:  true,
				Query: "SELECT users.id AS users_id, users.name AS users_name, stuff_1.id AS stuff_1_id, stuff_1.date AS stuff_1_date, stuff_1.user_id AS stuff_1_user_id FROM users LEFT JOIN stuff AS stuff_1 ON users.id = stuff_1.user_id AND stuff_1.id = (SELECT stuff_2.id FROM stuff AS stuff_2 WHERE stuff_2.user_id = users.id ORDER BY stuff_2.date DESC LIMIT 1) ORDER BY users.name;",
				Expected: []sql.Row{
					{1, "user1", 2, "2007 - 12 - 15", 1},
					{2, "user2", 4, "2008 - 01 - 15", 2},
					{3, "user3", 5, "2007 - 06 - 15", 3},
				},
			},
		},
	},
	{
		Name: "multiple nested subquery again",
		SetUpScript: []string{
			"CREATE TABLE IF NOT EXISTS t_48638 (`key` INT NOT NULL, `value` INTEGER NOT NULL, PRIMARY KEY (`key`, `value`));",
			"INSERT INTO t_48638 values (1, 4);",
			"INSERT INTO t_48638 values (4, 3);",
			"INSERT INTO t_48638 values (3, 2);",
			"INSERT INTO t_48638 values (4, 1);",
			"INSERT INTO t_48638 values (1, 2);",
			"INSERT INTO t_48638 values (6, 5);",
			"INSERT INTO t_48638 values (7, 8);",
		},
		Assertions: []ScriptTestAssertion{
			{
				Query: "SELECT *  FROM t_48638  WHERE `key` IN (WITH v AS (SELECT level1.`value` AS `value`, level1.`key`AS level1, level2.`key` AS level2, level3.`key` AS level3 FROM t_48638 AS level2 RIGHT JOIN (SELECT * FROM t_48638 WHERE `value` = 4) AS level1 ON level1.`value` = level2.`key`      LEFT JOIN (SELECT * FROM t_48638) AS level3 ON level3.`key` = level2.`value`  )  SELECT v.level1 FROM v WHERE v.level1 IS NOT NULL  UNION ALL SELECT v.level2 FROM v WHERE v.level2 IS NOT NULL  UNION ALL SELECT v.level3 FROM v WHERE v.level3 IS NOT NULL);",
				Expected: []sql.Row{
					{1, 2},
					{1, 4},
					{3, 2},
					{4, 1},
					{4, 3},
				},
			},
		},
	},
	{
		Name: "multiple nested views",
		SetUpScript: []string{
			"CREATE TABLE IF NOT EXISTS t_48638 (`key` INT NOT NULL, `value` INTEGER NOT NULL, PRIMARY KEY (`key`, `value`));",
			"INSERT INTO t_48638 values (1, 4);",
			"INSERT INTO t_48638 values (4, 3);",
			"INSERT INTO t_48638 values (3, 2);",
			"INSERT INTO t_48638 values (4, 1);",
			"INSERT INTO t_48638 values (1, 2);",
			"INSERT INTO t_48638 values (6, 5);",
			"INSERT INTO t_48638 values (7, 8);",
			"CREATE VIEW v AS (SELECT level1.`value` AS `value`, level1.`key`AS level1, level2.`key` AS level2, level3.`key` AS level3 FROM t_48638 AS level2 RIGHT JOIN (SELECT * FROM t_48638 WHERE `value` = 4) AS level1 ON level1.`value` = level2.`key`      LEFT JOIN (SELECT * FROM t_48638) AS level3 ON level3.`key` = level2.`value`  );",
		},
		Assertions: []ScriptTestAssertion{
			{
				Query: "SELECT *  FROM t_48638  WHERE `key` IN (SELECT v.level1 FROM v WHERE v.level1 IS NOT NULL  UNION ALL SELECT v.level2 FROM v WHERE v.level2 IS NOT NULL  UNION ALL SELECT v.level3 FROM v WHERE v.level3 IS NOT NULL);",
				Expected: []sql.Row{
					{1, 2},
					{1, 4},
					{3, 2},
					{4, 1},
					{4, 3},
				},
			},
		},
	},
}

var BrokenSubqueryScriptTests = []ScriptTest{
	{
		Name: "non-existent procedure in trigger body",
		SetUpScript: []string{
			"CREATE TABLE XA(YW VARCHAR(24) NOT NULL, XB VARCHAR(100), XC VARCHAR(2500),\n  XD VARCHAR(2500), XE VARCHAR(100), XF VARCHAR(100), XG VARCHAR(100),\n  XI VARCHAR(100), XJ VARCHAR(100), XK VARCHAR(100), XL VARCHAR(100),\n  XM VARCHAR(1000), XN TEXT, XO TEXT, PRIMARY KEY (YW));",
			"CREATE TABLE XP(YW VARCHAR(24) NOT NULL, XQ VARCHAR(100) NOT NULL,\n  XR VARCHAR(1000), PRIMARY KEY (YW));",
			"CREATE TABLE XS(YW VARCHAR(24) NOT NULL, XT VARCHAR(24) NOT NULL,\n  XU VARCHAR(24), XV VARCHAR(100) NOT NULL, XW DOUBLE NOT NULL,\n  XX DOUBLE NOT NULL, XY VARCHAR(100), XC VARCHAR(100), XZ VARCHAR(100) NOT NULL,\n  YA DOUBLE, YB VARCHAR(24) NOT NULL, YC VARCHAR(1000), XO VARCHAR(1000),\n  YD DOUBLE NOT NULL, YE DOUBLE NOT NULL, PRIMARY KEY (YW));",
			"CREATE TABLE YF(YW VARCHAR(24) NOT NULL, XB VARCHAR(100) NOT NULL, YG VARCHAR(100),\n  YH VARCHAR(100), XO TEXT, PRIMARY KEY (YW));",
			"CREATE TABLE yp(YW VARCHAR(24) NOT NULL, XJ VARCHAR(100) NOT NULL, XL VARCHAR(100),\n  XT VARCHAR(24) NOT NULL, YI INT NOT NULL, XO VARCHAR(1000), PRIMARY KEY (YW),\n  FOREIGN KEY (XT) REFERENCES XP (YW));",
			"INSERT INTO XS VALUES ('', '', NULL, 'AAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAC', 0, 0,\n  NULL, NULL, '', NULL, '', NULL, NULL, 0, 0);",
			"INSERT INTO YF VALUES ('', '', NULL, NULL, NULL);",
			"INSERT INTO XA VALUES ('', '', '', '', '', 'AAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAC',\n  '', '', '', '', '', '', '', '');",
		},
		Assertions: []ScriptTestAssertion{
			{
				Query:    "SELECT DISTINCT YM.YW AS YW,\n  (SELECT YW FROM YF WHERE YF.XB = YM.XB) AS YF_YW,\n  (\n    SELECT YW\n    FROM yp\n    WHERE\n      yp.XJ = YM.XJ AND\n      (yp.XL = YM.XL OR (yp.XL IS NULL AND YM.XL IS NULL)) AND\n      yp.XT = nd.XT\n    ) AS YJ,\n  XE AS XE,\n  XI AS YO,\n  XK AS XK,\n  XM AS XM,\n  CASE\n    WHEN YM.XO <> 'Z'\n  THEN YM.XO\n  ELSE NULL\n  END AS XO\n  FROM (\n    SELECT YW, XB, XC, XE, XF, XI, XJ, XK,\n      CASE WHEN XL = 'Z' OR XL = 'Z' THEN NULL ELSE XL END AS XL,\n      XM, XO\n    FROM XA\n  ) YM\n  INNER JOIN XS nd\n    ON nd.XV = XF\n  WHERE\n    XB IN (SELECT XB FROM YF) AND\n    (XF IS NOT NULL AND XF <> 'Z')\n  UNION\n  SELECT DISTINCT YL.YW AS YW,\n    (\n      SELECT YW\n      FROM YF\n      WHERE YF.XB = YL.XB\n    ) AS YF_YW,\n    (\n      SELECT YW FROM yp\n      WHERE\n        yp.XJ = YL.XJ AND\n        (yp.XL = YL.XL OR (yp.XL IS NULL AND YL.XL IS NULL)) AND\n        yp.XT = YN.XT\n    ) AS YJ,\n    XE AS XE,\n    XI AS YO,\n    XK AS XK,\n    XM AS XM,\n    CASE WHEN YL.XO <> 'Z' THEN YL.XO ELSE NULL END AS XO\n  FROM (\n    SELECT YW, XB, XC, XE, XF, XI, XJ, XK,\n      CASE WHEN XL = 'Z' OR XL = 'Z' THEN NULL ELSE XL END AS XL,\n      XM, XO\n      FROM XA\n  ) YL\n  INNER JOIN XS YN\n    ON YN.XC = YL.XC\n  WHERE\n    XB IN (SELECT XB FROM YF) AND \n    (XF IS NULL OR XF = 'Z');",
				Expected: []sql.Row{{"", "", "", "", "", "", "", ""}},
			},
		},
	},
}
