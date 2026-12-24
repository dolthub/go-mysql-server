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
	"testing"

	"github.com/stretchr/testify/require"

	"github.com/dolthub/go-mysql-server/enginetest"
	"github.com/dolthub/go-mysql-server/enginetest/queries"
	"github.com/dolthub/go-mysql-server/enginetest/setup"
	"github.com/dolthub/go-mysql-server/sql"
	"github.com/dolthub/go-mysql-server/sql/types"
)

// TestSetReturningFunctionQueries runs end-to-end queries with a set-returning function (an expression that
// returns a RowIter rather than a scalar, like Postgres's unnest or generate_series). The in-memory backend
// doesn't define any set-returning functions natively, so we register a custom one with the engine's catalog.
func TestSetReturningFunctionQueries(t *testing.T) {
	harness := enginetest.NewDefaultMemoryHarness()
	harness.Setup(setup.MydbData)
	engine, err := harness.NewEngine(t)
	require.NoError(t, err)
	defer engine.Close()

	engine.EngineAnalyzer().Catalog.RegisterFunction(enginetest.NewContext(harness), sql.Function1{
		Name: "srf_seq",
		Fn: func(ctx *sql.Context, e sql.Expression) sql.Expression {
			return &srfSeqExpr{child: e}
		},
	})

	script := queries.ScriptTest{
		Name: "set-returning function expansion",
		SetUpScript: []string{
			"CREATE TABLE srf_t (id int primary key, n int);",
			"INSERT INTO srf_t VALUES (7, 3), (8, 1);",
		},
		Assertions: []queries.ScriptTestAssertion{
			{
				Query:    "SELECT srf_seq(3);",
				Expected: []sql.Row{{1}, {2}, {3}},
			},
			{
				Query:    "SELECT id, srf_seq(n) FROM srf_t WHERE id = 7;",
				Expected: []sql.Row{{7, 1}, {7, 2}, {7, 3}},
			},
			{
				// The projection materialized below the sort expands the set-returning function; the final
				// projection must reference the expanded column rather than re-evaluate it, which would
				// multiply the rows again and clobber the sort order.
				Query:    "SELECT id AS source_id, srf_seq(n) AS elem FROM srf_t WHERE id = 7 ORDER BY elem DESC;",
				Expected: []sql.Row{{7, 3}, {7, 2}, {7, 1}},
			},
			{
				// run a second time in the same session
				Query:    "SELECT id AS source_id, srf_seq(n) AS elem FROM srf_t WHERE id = 7 ORDER BY elem DESC;",
				Expected: []sql.Row{{7, 3}, {7, 2}, {7, 1}},
			},
			{
				Query:    "SELECT id AS source_id, srf_seq(n) AS elem FROM srf_t ORDER BY elem DESC, source_id;",
				Expected: []sql.Row{{7, 3}, {7, 2}, {7, 1}, {8, 1}},
			},
			{
				// no ORDER BY: the aliased set-returning function is still materialized below the final projection
				Query:    "SELECT id AS source_id, srf_seq(n) AS elem FROM srf_t WHERE id = 7;",
				Expected: []sql.Row{{7, 1}, {7, 2}, {7, 3}},
			},
			{
				// A table-dependent SRF lets pushFilters associate the outer predicate with srf_t.
				// Through the full analyzer pipeline, the predicate must still consume expanded values
				// instead of substituting the SRF and evaluating it as a scalar below the projection.
				Query:    "SELECT elem FROM (SELECT srf_seq(n) AS elem FROM srf_t) AS expanded WHERE elem = 2;",
				Expected: []sql.Row{{2}},
			},
			{
				// Preserve both predicates while still using the independent scalar predicate for an index lookup.
				Query:           "SELECT id, elem FROM (SELECT id, srf_seq(n) AS elem FROM srf_t) AS expanded WHERE id = 7 AND elem = 1;",
				Expected:        []sql.Row{{7, 1}},
				ExpectedIndexes: []string{"primary"},
			},
			{
				// A scalar-only filter on the derived table must still preserve SRF expansion.
				Query:           "SELECT id, elem FROM (SELECT id, srf_seq(n) AS elem FROM srf_t) AS expanded WHERE id = 8;",
				Expected:        []sql.Row{{8, 1}},
				ExpectedIndexes: []string{"primary"},
			},
			{
				// The SRF may be nested inside an arithmetic expression defining the derived column.
				Query:    "SELECT elem FROM (SELECT srf_seq(n) + 10 AS elem FROM srf_t) AS expanded WHERE elem = 12;",
				Expected: []sql.Row{{12}},
			},
			{
				Query:    "SELECT elem FROM (SELECT srf_seq(n) AS elem FROM srf_t) AS expanded WHERE elem > 1 ORDER BY elem;",
				Expected: []sql.Row{{2}, {3}},
			},
			{
				Query:    "WITH expanded AS (SELECT srf_seq(n) AS elem FROM srf_t) SELECT elem FROM expanded WHERE elem = 2;",
				Expected: []sql.Row{{2}},
			},
			{
				Query:    "SELECT elem FROM (SELECT srf_seq(n) AS elem FROM srf_t) AS expanded WHERE elem = 2 OR elem = 3 ORDER BY elem;",
				Expected: []sql.Row{{2}, {3}},
			},
			{
				// Scalar projections must still support filters through a derived table.
				Query:    "SELECT elem FROM (SELECT 2 AS elem) AS expanded WHERE elem = 2;",
				Expected: []sql.Row{{2}},
			},
			{
				Query:    "SELECT elem FROM (SELECT srf_seq(3) AS elem) AS expanded WHERE elem = 2;",
				Expected: []sql.Row{{2}},
			},
			{
				Query:    "SELECT elem FROM (SELECT srf_seq(3) + 10 AS elem) AS expanded WHERE elem = 12;",
				Expected: []sql.Row{{12}},
			},
			{
				// Correlated predicates must retain access to each outer row after scalar filter pushdown.
				Query:    "SELECT t.id, (SELECT value FROM (SELECT n AS value FROM srf_t) AS projected WHERE value = t.n) FROM srf_t AS t ORDER BY t.id;",
				Expected: []sql.Row{{7, 3}, {8, 1}},
			},
			{
				// Correlation must also survive when the predicate consumes expanded SRF values.
				Query:    "SELECT t.id, (SELECT elem FROM (SELECT srf_seq(3) AS elem) AS expanded WHERE elem = t.n) FROM srf_t AS t ORDER BY t.id;",
				Expected: []sql.Row{{7, 3}, {8, 1}},
			},
			{
				Query:    "SELECT srf_seq((SELECT n FROM srf_t WHERE id = 7));",
				Expected: []sql.Row{{1}, {2}, {3}},
			},
			{
				Query:    "SELECT srf_seq(srf_seq(3));",
				Expected: []sql.Row{{1}, {1}, {2}, {1}, {2}, {3}},
			},
			{
				Query:    "SELECT srf_seq(srf_seq(srf_seq(2)));",
				Expected: []sql.Row{{1}, {1}, {1}, {2}},
			},
			{
				Query:    "SELECT srf_seq(srf_seq(3)), srf_seq(2);",
				Expected: []sql.Row{{1, 1}, {1, 2}, {2, 2}, {1, nil}, {2, nil}, {3, nil}},
			},
			{
				Query:    "SELECT srf_seq(srf_seq(2) + 1) * 10;",
				Expected: []sql.Row{{10}, {20}, {10}, {20}, {30}},
			},
			{
				Query:    "SELECT id, srf_seq(srf_seq(n)) FROM srf_t ORDER BY id;",
				Expected: []sql.Row{{7, 1}, {7, 1}, {7, 2}, {7, 1}, {7, 2}, {7, 3}, {8, 1}},
			},
			{
				Query:           "SELECT t.id, (SELECT sum(g) FROM (SELECT srf_seq(srf_seq(t.n)) AS g) s) FROM srf_t AS t ORDER BY t.id;",
				ExpectedColumns: sql.Schema{{Name: "id", Type: types.Int32}, {Name: "(SELECT sum(g) FROM (SELECT srf_seq(srf_seq(t.n)) AS g) s)", Type: types.MustCreateColumnDecimalType(41, 0)}},
				Expected:        []sql.Row{{7, "10"}, {8, "1"}},
			},
		},
	}

	enginetest.TestScriptWithEngine(t, engine, harness, script)
}

// srfSeqExpr is a set-returning function that yields the integers 1 through n. It must be expanded into rows
// via EvalRowIter; evaluating it as a scalar is an error.
type srfSeqExpr struct {
	child sql.Expression
}

var _ sql.Expression = (*srfSeqExpr)(nil)
var _ sql.RowIterExpression = (*srfSeqExpr)(nil)

func (s *srfSeqExpr) Resolved() bool {
	return s.child.Resolved()
}

func (s *srfSeqExpr) String() string {
	return fmt.Sprintf("srf_seq(%s)", s.child.String())
}

func (s *srfSeqExpr) Type(*sql.Context) sql.Type {
	return types.Int64
}

func (s *srfSeqExpr) IsNullable(*sql.Context) bool {
	return false
}

func (s *srfSeqExpr) Eval(*sql.Context, sql.Row) (interface{}, error) {
	return nil, fmt.Errorf("srf_seq must be evaluated as a RowIter")
}

func (s *srfSeqExpr) Children() []sql.Expression {
	return []sql.Expression{s.child}
}

func (s *srfSeqExpr) WithChildren(_ *sql.Context, children ...sql.Expression) (sql.Expression, error) {
	if len(children) != 1 {
		return nil, sql.ErrInvalidChildrenNumber.New(s, len(children), 1)
	}
	return &srfSeqExpr{child: children[0]}, nil
}

func (s *srfSeqExpr) EvalRowIter(ctx *sql.Context, r sql.Row) (sql.RowIter, error) {
	v, err := s.child.Eval(ctx, r)
	if err != nil {
		return nil, err
	}
	if v == nil {
		return sql.RowsToRowIter(), nil
	}
	n, _, err := types.Int64.Convert(ctx, v)
	if err != nil {
		return nil, err
	}
	var rows []sql.Row
	for i := int64(1); i <= n.(int64); i++ {
		rows = append(rows, sql.Row{i})
	}
	return sql.RowsToRowIter(rows...), nil
}

func (s *srfSeqExpr) ReturnsRowIter() bool {
	return true
}
