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

package enginetest

import (
	"fmt"
	"strings"
	"testing"

	"github.com/stretchr/testify/require"

	"github.com/dolthub/go-mysql-server/enginetest/queries"
	"github.com/dolthub/go-mysql-server/memory"
	"github.com/dolthub/go-mysql-server/sql"
	"github.com/dolthub/go-mysql-server/sql/expression"
	"github.com/dolthub/go-mysql-server/sql/mysql_db"
	"github.com/dolthub/go-mysql-server/sql/types"
)

func TestRandomSample(t *testing.T) {
	scripts := []queries.ScriptTest{
		{
			// https://github.com/dolthub/dolt/issues/11900
			Name: "unseeded order by rand uses random sample plan",
			Assertions: []queries.ScriptTestAssertion{
				{
					Query:    "SELECT COUNT(DISTINCT id), COUNT(*) FROM (SELECT id, val FROM tbl ORDER BY RAND() LIMIT 10) s",
					Expected: []sql.Row{{int64(10), int64(10)}},
					ExpectedPlan: "Project\n" +
						" ├─ columns: [count(distinct s.id):1!null->COUNT(DISTINCT id):0, count(1):0!null->COUNT(*):0]\n" +
						" └─ GroupBy\n" +
						"     ├─ select: COUNT(1 (bigint)), COUNT(DISTINCT s.id)\n" +
						"     ├─ group: \n" +
						"     └─ SubqueryAlias\n" +
						"         ├─ name: s\n" +
						"         ├─ outerVisibility: false\n" +
						"         ├─ isLateral: false\n" +
						"         ├─ cacheable: false\n" +
						"         ├─ colSet: (4,5)\n" +
						"         ├─ tableId: 2\n" +
						"         └─ Limit(10)\n" +
						"             └─ Project\n" +
						"                 ├─ columns: [tbl.id:0!null, tbl.val:1]\n" +
						"                 └─ RandomSample(tbl, PRIMARY, 10)\n" +
						"",
				},
				{
					Query:    "SELECT COUNT(*) FROM (SELECT id, val FROM tbl ORDER BY RAND() LIMIT 1) s",
					Expected: []sql.Row{{int64(1)}},
				},
			},
		},
		{
			// https://github.com/dolthub/dolt/issues/11900
			Name: "aliased order by rand uses random sample plan",
			Assertions: []queries.ScriptTestAssertion{
				{
					Query:    "SELECT COUNT(DISTINCT id), COUNT(*) FROM (SELECT t.id, t.val FROM tbl AS t ORDER BY RAND() LIMIT 10) s",
					Expected: []sql.Row{{int64(10), int64(10)}},
					ExpectedPlan: "Project\n" +
						" ├─ columns: [count(distinct s.id):1!null->COUNT(DISTINCT id):0, count(1):0!null->COUNT(*):0]\n" +
						" └─ GroupBy\n" +
						"     ├─ select: COUNT(1 (bigint)), COUNT(DISTINCT s.id)\n" +
						"     ├─ group: \n" +
						"     └─ SubqueryAlias\n" +
						"         ├─ name: s\n" +
						"         ├─ outerVisibility: false\n" +
						"         ├─ isLateral: false\n" +
						"         ├─ cacheable: false\n" +
						"         ├─ colSet: (4,5)\n" +
						"         ├─ tableId: 2\n" +
						"         └─ Limit(10)\n" +
						"             └─ Project\n" +
						"                 ├─ columns: [t.id:0!null, t.val:1]\n" +
						"                 └─ TableAlias(t)\n" +
						"                     └─ RandomSample(tbl, PRIMARY, 10)\n" +
						"",
				},
				{
					Query:    "SELECT COUNT(*) FROM (SELECT t.id, t.val FROM tbl AS t ORDER BY RAND() LIMIT 10) s WHERE val = CONCAT('val-', id)",
					Expected: []sql.Row{{int64(10)}},
				},
			},
		},
		{
			// https://github.com/dolthub/dolt/issues/11900
			Name: "limit exceeding table cardinality returns all available rows",
			Assertions: []queries.ScriptTestAssertion{
				{
					Query:    "SELECT COUNT(DISTINCT id), COUNT(*) FROM (SELECT id FROM t3 ORDER BY RAND() LIMIT 10) s",
					Expected: []sql.Row{{int64(3), int64(3)}},
					ExpectedPlan: "Project\n" +
						" ├─ columns: [count(distinct s.id):1!null->COUNT(DISTINCT id):0, count(1):0!null->COUNT(*):0]\n" +
						" └─ GroupBy\n" +
						"     ├─ select: COUNT(1 (bigint)), COUNT(DISTINCT s.id)\n" +
						"     ├─ group: \n" +
						"     └─ SubqueryAlias\n" +
						"         ├─ name: s\n" +
						"         ├─ outerVisibility: false\n" +
						"         ├─ isLateral: false\n" +
						"         ├─ cacheable: false\n" +
						"         ├─ colSet: (4)\n" +
						"         ├─ tableId: 2\n" +
						"         └─ Limit(10)\n" +
						"             └─ Project\n" +
						"                 ├─ columns: [t3.id:0!null]\n" +
						"                 └─ RandomSample(t3, PRIMARY, 10)\n" +
						"",
				},
				{
					Query:    "SELECT COUNT(DISTINCT id) FROM (SELECT id FROM t3 ORDER BY RAND() LIMIT 10 OFFSET 2) s",
					Expected: []sql.Row{{int64(1)}},
				},
				{
					Query:    "SELECT COUNT(*) FROM (SELECT id FROM t3 ORDER BY RAND() LIMIT 0) s",
					Expected: []sql.Row{{int64(0)}},
				},
				{
					Query:    "SELECT COUNT(*) FROM (SELECT id FROM t0 ORDER BY RAND() LIMIT 10) s",
					Expected: []sql.Row{{int64(0)}},
				},
			},
		},
		{
			// https://github.com/dolthub/dolt/issues/11900
			Name: "ineligible order by rand queries keep topn plan",
			Assertions: []queries.ScriptTestAssertion{
				{
					Query:    "SELECT COUNT(DISTINCT id) FROM (SELECT id, val FROM tbl ORDER BY RAND() LIMIT 25) s",
					Expected: []sql.Row{{int64(25)}},
					ExpectedPlan: "Project\n" +
						" ├─ columns: [count(distinct s.id):0!null->COUNT(DISTINCT id):0]\n" +
						" └─ GroupBy\n" +
						"     ├─ select: COUNT(DISTINCT s.id)\n" +
						"     ├─ group: \n" +
						"     └─ SubqueryAlias\n" +
						"         ├─ name: s\n" +
						"         ├─ outerVisibility: false\n" +
						"         ├─ isLateral: false\n" +
						"         ├─ cacheable: false\n" +
						"         ├─ colSet: (4,5)\n" +
						"         ├─ tableId: 2\n" +
						"         └─ Limit(25)\n" +
						"             └─ Project\n" +
						"                 ├─ columns: [tbl.id:0!null, tbl.val:1]\n" +
						"                 └─ TopN(Limit: [25 (bigint)]; rand() ASC nullsFirst)\n" +
						"                     └─ Table\n" +
						"                         ├─ name: tbl\n" +
						"                         ├─ columns: [id val]\n" +
						"                         ├─ colSet: (1,2)\n" +
						"                         └─ tableId: 1\n" +
						"",
				},
				{
					Query:    "SELECT COUNT(DISTINCT id) FROM (SELECT id, val FROM tbl ORDER BY RAND(42) LIMIT 5) s",
					Expected: []sql.Row{{int64(5)}},
					ExpectedPlan: "Project\n" +
						" ├─ columns: [count(distinct s.id):0!null->COUNT(DISTINCT id):0]\n" +
						" └─ GroupBy\n" +
						"     ├─ select: COUNT(DISTINCT s.id)\n" +
						"     ├─ group: \n" +
						"     └─ SubqueryAlias\n" +
						"         ├─ name: s\n" +
						"         ├─ outerVisibility: false\n" +
						"         ├─ isLateral: false\n" +
						"         ├─ cacheable: false\n" +
						"         ├─ colSet: (4,5)\n" +
						"         ├─ tableId: 2\n" +
						"         └─ Limit(5)\n" +
						"             └─ Project\n" +
						"                 ├─ columns: [tbl.id:0!null, tbl.val:1]\n" +
						"                 └─ TopN(Limit: [5 (bigint)]; rand(42) ASC nullsFirst)\n" +
						"                     └─ Table\n" +
						"                         ├─ name: tbl\n" +
						"                         ├─ columns: [id val]\n" +
						"                         ├─ colSet: (1,2)\n" +
						"                         └─ tableId: 1\n" +
						"",
				},
				{
					Query:    "SELECT COUNT(DISTINCT id) FROM (SELECT id, val FROM tbl WHERE id > 5 ORDER BY RAND() LIMIT 5) s",
					Expected: []sql.Row{{int64(5)}},
					ExpectedPlan: "Project\n" +
						" ├─ columns: [count(distinct s.id):0!null->COUNT(DISTINCT id):0]\n" +
						" └─ GroupBy\n" +
						"     ├─ select: COUNT(DISTINCT s.id)\n" +
						"     ├─ group: \n" +
						"     └─ SubqueryAlias\n" +
						"         ├─ name: s\n" +
						"         ├─ outerVisibility: false\n" +
						"         ├─ isLateral: false\n" +
						"         ├─ cacheable: false\n" +
						"         ├─ colSet: (4,5)\n" +
						"         ├─ tableId: 2\n" +
						"         └─ Limit(5)\n" +
						"             └─ Project\n" +
						"                 ├─ columns: [tbl.id:0!null, tbl.val:1]\n" +
						"                 └─ TopN(Limit: [5 (bigint)]; rand() ASC nullsFirst)\n" +
						"                     └─ IndexedTableAccess(tbl)\n" +
						"                         ├─ index: [tbl.id]\n" +
						"                         ├─ static: [{(5, ∞)}]\n" +
						"                         ├─ colSet: (1,2)\n" +
						"                         ├─ tableId: 1\n" +
						"                         └─ Table\n" +
						"                             ├─ name: tbl\n" +
						"                             └─ columns: [id val]\n" +
						"",
				},
			},
		},
		{
			// https://github.com/dolthub/dolt/issues/11900
			Name: "small sort_buffer_size keeps topn plan",
			SetUpScript: []string{
				"SET @@sort_buffer_size = 32768",
			},
			Assertions: []queries.ScriptTestAssertion{
				{
					Query:    "SELECT COUNT(DISTINCT id) FROM (SELECT id, val FROM t2000 ORDER BY RAND() LIMIT 1500) s",
					Expected: []sql.Row{{int64(1500)}},
					ExpectedPlan: "Project\n" +
						" ├─ columns: [count(distinct s.id):0!null->COUNT(DISTINCT id):0]\n" +
						" └─ GroupBy\n" +
						"     ├─ select: COUNT(DISTINCT s.id)\n" +
						"     ├─ group: \n" +
						"     └─ SubqueryAlias\n" +
						"         ├─ name: s\n" +
						"         ├─ outerVisibility: false\n" +
						"         ├─ isLateral: false\n" +
						"         ├─ cacheable: false\n" +
						"         ├─ colSet: (4,5)\n" +
						"         ├─ tableId: 2\n" +
						"         └─ Limit(1500)\n" +
						"             └─ Project\n" +
						"                 ├─ columns: [t2000.id:0!null, t2000.val:1]\n" +
						"                 └─ TopN(Limit: [1500 (bigint)]; rand() ASC nullsFirst)\n" +
						"                     └─ Table\n" +
						"                         ├─ name: t2000\n" +
						"                         ├─ columns: [id val]\n" +
						"                         ├─ colSet: (1,2)\n" +
						"                         └─ tableId: 1\n" +
						"",
				},
			},
		},
	}

	for _, script := range scripts {
		t.Run(script.Name, func(t *testing.T) {
			harness := NewMemoryHarness("default", 1, nil)
			e, err := harness.NewEngine(t)
			require.NoError(t, err)

			ctx := harness.NewContext()
			rawDB, err := e.EngineAnalyzer().Catalog.Database(ctx, "mydb")
			require.NoError(t, err)
			if privDB, ok := rawDB.(mysql_db.PrivilegedDatabase); ok {
				rawDB = privDB.Unwrap()
			}
			db := rawDB.(*memory.HistoryDatabase).Database
			db.AddTable("tbl", newOrdinalSampleTable(t, ctx, db, "tbl", 100, 20))
			db.AddTable("t3", newOrdinalSampleTable(t, ctx, db, "t3", 3, 20))
			db.AddTable("t0", newOrdinalSampleTable(t, ctx, db, "t0", 0, 20))
			db.AddTable("t2000", newOrdinalSampleTable(t, ctx, db, "t2000", 2000, 2000))

			TestScriptWithEngine(t, e, harness, script)
		})
	}
}

// newOrdinalSampleTable creates an in-memory table named |name| with |count|
// rows and a primary [sql.OrdinalIndex] capped at |maxLimit|.
func newOrdinalSampleTable(
	t *testing.T,
	ctx *sql.Context,
	db *memory.Database,
	name string,
	count uint64,
	maxLimit int64,
) *ordinalSampleTable {
	t.Helper()
	sch := sql.NewPrimaryKeySchema(sql.Schema{
		{Name: "id", Type: types.Int64, Nullable: false, Source: name, PrimaryKey: true},
		{Name: "val", Type: types.Text, Nullable: true, Source: name},
	})
	base := memory.NewTable(ctx, db, name, sch, nil)
	rows := make([]sql.Row, count)
	for i := range count {
		r := sql.NewRow(int64(i), fmt.Sprintf("val-%d", i))
		rows[i] = r
		require.NoError(t, base.Insert(ctx, r))
	}
	idx := &ordinalSampleIndex{
		Index: &memory.Index{
			DB:        db.Name(),
			TableName: name,
			Name:      "PRIMARY",
			Exprs:     []sql.Expression{expression.NewGetField(0, types.Int64, "id", false)},
		},
		count:    count,
		maxLimit: maxLimit,
	}
	return &ordinalSampleTable{
		Table: base,
		idx:   idx,
		rows:  rows,
	}
}

// ordinalSampleIndex implements [sql.OrdinalIndex] for testing.
type ordinalSampleIndex struct {
	// Index is the embedded memory index metadata.
	*memory.Index
	// count is the total number of rows in the index.
	count uint64
	// maxLimit is the threshold returned by MaxSampleLimit.
	maxLimit int64
}

var _ sql.OrdinalIndex = (*ordinalSampleIndex)(nil)

// Count implements [sql.OrdinalIndex].
func (m *ordinalSampleIndex) Count(*sql.Context) (uint64, error) {
	return m.count, nil
}

// MaxSampleLimit implements [sql.OrdinalIndex].
func (m *ordinalSampleIndex) MaxSampleLimit(*sql.Context, uint64) int64 {
	return m.maxLimit
}

// ordinalSampleTable wraps [*memory.Table] with an ordinal index.
type ordinalSampleTable struct {
	// Table is the embedded in-memory table backing full scans.
	*memory.Table
	// idx is the primary ordinal-addressable index exposed by GetIndexes.
	idx sql.Index
	// rows stores the table rows by 0-based ordinal position.
	rows []sql.Row
	// projections tracks the projected column names after WithProjections.
	projections []string
}

var _ sql.IndexAddressableTable = (*ordinalSampleTable)(nil)

// IgnoreSessionData implements [memory.MemTable] so the wrapper is preserved.
func (m *ordinalSampleTable) IgnoreSessionData() bool {
	return true
}

// WithProjections implements [sql.ProjectedTable] while preserving the wrapper.
func (m *ordinalSampleTable) WithProjections(ctx *sql.Context, colNames []string) (sql.Table, error) {
	t, err := m.Table.WithProjections(ctx, colNames)
	if err != nil {
		return nil, err
	}
	return &ordinalSampleTable{
		Table:       t.(*memory.Table),
		idx:         m.idx,
		rows:        m.rows,
		projections: colNames,
	}, nil
}

// GetIndexes implements [sql.IndexAddressableTable].
func (m *ordinalSampleTable) GetIndexes(*sql.Context) ([]sql.Index, error) {
	return []sql.Index{m.idx}, nil
}

// IndexedAccess implements [sql.IndexAddressableTable].
func (m *ordinalSampleTable) IndexedAccess(*sql.Context, sql.IndexLookup) sql.IndexedTable {
	return &ordinalSampleIndexedTable{m}
}

// ordinalSampleIndexedTable serves ordinal lookups for ordinalSampleTable.
type ordinalSampleIndexedTable struct {
	// ordinalSampleTable is the underlying table providing rows and projections.
	*ordinalSampleTable
}

var _ sql.IndexedTable = (*ordinalSampleIndexedTable)(nil)

// LookupPartitions implements [sql.IndexedTable].
func (m *ordinalSampleIndexedTable) LookupPartitions(_ *sql.Context, lookup sql.IndexLookup) (sql.PartitionIter, error) {
	rows := make([]sql.Row, 0, len(lookup.Ordinals))
	for _, ord := range lookup.Ordinals {
		fullRow := m.rows[ord]
		if len(m.projections) == 0 {
			rows = append(rows, fullRow)
			continue
		}
		projRow := make(sql.Row, len(m.projections))
		for i, col := range m.projections {
			if strings.EqualFold(col, "id") {
				projRow[i] = fullRow[0]
			} else {
				projRow[i] = fullRow[1]
			}
		}
		rows = append(rows, projRow)
	}
	return sql.PartitionsToPartitionIter(&ordinalSamplePartition{rows: rows}), nil
}

// PartitionRows implements [sql.IndexedTable].
func (m *ordinalSampleIndexedTable) PartitionRows(_ *sql.Context, part sql.Partition) (sql.RowIter, error) {
	return sql.RowsToRowIter(part.(*ordinalSamplePartition).rows...), nil
}

// ordinalSamplePartition holds sampled rows for ordinalSampleIndexedTable.
type ordinalSamplePartition struct {
	// rows holds the rows returned by this partition.
	rows []sql.Row
}

// Key implements [sql.Partition].
func (m *ordinalSamplePartition) Key() []byte {
	return nil
}
