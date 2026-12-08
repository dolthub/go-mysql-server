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

package enginetest

import (
	"context"
	"fmt"
	"strconv"
	"strings"
	"testing"
	"time"

	"github.com/cockroachdb/apd/v3"
	"github.com/dolthub/vitess/go/sqltypes"
	querypb "github.com/dolthub/vitess/go/vt/proto/query"
	"github.com/dolthub/vitess/go/vt/sqlparser"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
	"gopkg.in/src-d/go-errors.v1"

	sqle "github.com/dolthub/go-mysql-server"
	"github.com/dolthub/go-mysql-server/enginetest/queries"
	"github.com/dolthub/go-mysql-server/enginetest/setup"
	"github.com/dolthub/go-mysql-server/memory"
	"github.com/dolthub/go-mysql-server/sql"
	"github.com/dolthub/go-mysql-server/sql/expression"
	"github.com/dolthub/go-mysql-server/sql/plan"
	"github.com/dolthub/go-mysql-server/sql/planbuilder"
	"github.com/dolthub/go-mysql-server/sql/transform"
	"github.com/dolthub/go-mysql-server/sql/types"
	"github.com/dolthub/go-mysql-server/testutils"
)

// RunQueryWithContext runs the query given and asserts that it doesn't result in an error.
// If |ctx| is nil, this function creates new context using `NewContext()` method on given harness.
func RunQueryWithContext(t *testing.T, e QueryEngine, harness Harness, ctx *sql.Context, query string) {
	if ctx == nil {
		ctx = NewContext(harness)
	}
	ctx = ctx.WithQuery(query)
	_, iter, _, err := e.Query(ctx, query)
	require.NoError(t, err, "error running query %s: %v", query, err)
	_, err = sql.RowIterToRows(ctx, iter)
	require.NoError(t, err)
	validateEngine(t, ctx, harness, e)
}

// TestScript runs |script| using |harness| and verifies its assertions.
//
// Optional |checks| inspect the plan after each configured analyzer rule
// succeeds, catching invalid plans before later rules transform them.
// Omitting |checks| avoids the cost of inspecting intermediate plans.
func TestScript(
	t *testing.T,
	harness Harness,
	script queries.ScriptTest,
	checks ...func(*sql.Context, sql.Node) error,
) {
	e := MustNewEngine(t, harness)
	defer e.Close()
	addRuleChecks(e, checks...)
	TestScriptWithEngine(t, e, harness, script)
}

// ServerBackedEngine is implemented by QueryEngine types that run queries
// through a real server (i.e. over the wire protocol). Plan-inspection checks
// like evalIndexTest and evalJoinTypeTest are skipped for these engines.
type ServerBackedEngine interface {
	IsServerBacked() bool
}

func IsServerEngine(e QueryEngine) bool {
	if _, ok := e.(*ServerQueryEngine); ok {
		return true
	}
	if sb, ok := e.(ServerBackedEngine); ok {
		return sb.IsServerBacked()
	}
	return false
}

// CreateNewConnectionForServerEngine creates a new connection in the server engine.
// If there was an existing one, it gets closed before the new gets created.
// This function should be called when needing to use new session for the server.
func CreateNewConnectionForServerEngine(ctx *sql.Context, e QueryEngine) error {
	if sre, ok := e.(*ServerQueryEngine); ok {
		return sre.NewConnection(ctx)
	}
	return nil
}

// TestScriptWithEngine runs the test script given with the engine provided.
func TestScriptWithEngine(t *testing.T, e QueryEngine, harness Harness, script queries.ScriptTest) {
	ctx := NewContext(harness)
	err := CreateNewConnectionForServerEngine(ctx, e)
	require.NoError(t, err, nil)

	t.Run(script.Name, func(t *testing.T) {
		if skipScript(harness, script, false) {
			t.Skip()
		}

		for _, statement := range script.SetUpScript {
			if sh, ok := harness.(SkippingHarness); ok {
				if sh.SkipQueryTest(statement) {
					t.Skip()
				}
			}

			ctx = ctx.WithQuery(statement)
			RunQueryWithContext(t, e, harness, ctx, statement)
		}

		assertions := script.Assertions
		if len(assertions) == 0 {
			assertions = []queries.ScriptTestAssertion{
				{
					Query:           script.Query,
					Expected:        script.Expected,
					ExpectedErr:     script.ExpectedErr,
					ExpectedIndexes: script.ExpectedIndexes,
				},
			}
		}

		for _, assertion := range assertions {
			t.Run(assertion.Query, func(t *testing.T) {
				if assertion.NewSession {
					th, ok := harness.(TransactionHarness)
					require.True(t, ok, "ScriptTestAssertion requested a NewSession, "+
						"but harness doesn't implement TransactionHarness")
					ctx = th.NewSession()
				}

				if skipAssertion(harness, assertion) {
					t.Skip()
				}

				if assertion.ExpectedErr != nil || assertion.ExpectedErrStr != "" {
					if assertion.ExpectedErrStr == "" {
						AssertErr(t, e, harness, assertion.Query, assertion.Bindings, assertion.ExpectedErr)
					} else {
						AssertErrWithCtx(t, e, harness, ctx, assertion.Query, assertion.Bindings, assertion.ExpectedErr, assertion.ExpectedErrStr)
					}
				} else if !assertion.SkipWarnings && assertion.ExpectedWarning != 0 {
					if IsServerEngine(e) && assertion.SkipResultCheckOnServerEngine {
						t.Skip()
					}
					AssertWarningAndTestQuery(t, e, nil, harness,
						assertion.Query,
						assertion.Expected,
						nil,
						assertion.ExpectedWarning,
						assertion.ExpectedWarningsCount,
						assertion.ExpectedWarningMessageSubstring,
						assertion.SkipResultsCheck,
					)
				} else if assertion.SkipResultsCheck {
					RunQueryWithContext(t, e, harness, nil, assertion.Query)
				} else if assertion.CheckIndexedAccess {
					TestQueryWithIndexCheck(t, ctx, e, harness, assertion.Query, assertion.Expected, assertion.ExpectedColumns, assertion.Bindings)
				} else {
					var expected = assertion.Expected
					if IsServerEngine(e) && assertion.SkipResultCheckOnServerEngine {
						// TODO: remove this check in the future
						expected = nil
					}
					TestQueryWithContext(t, ctx, e, harness, assertion.Query, expected, assertion.ExpectedColumns, assertion.Bindings, nil)
				}

				// Plan inspection is not supported for server engines. These checks are still registered as
				// (skipped) subtests so that the set of test names does not depend on the engine.
				if assertion.ExpectedIndexes != nil {
					evalIndexTest(t, harness, e, assertion.Query, assertion.ExpectedIndexes, assertion.Skip || IsServerEngine(e))
				}
				if assertion.JoinTypes != nil {
					evalJoinTypeTest(t, harness, e, assertion.Query, assertion.JoinTypes, assertion.Skip || IsServerEngine(e))
				}

				if assertion.ExpectedPlan != "" {
					options := sql.DescribeOptions{
						Debug: true,
					}
					if IsServerEngine(e) {
						skipSubtest(t, options.String(), "plan inspection is not supported for server engines")
					} else {
						TestQueryPlanWithName(t, options.String(), harness, e, assertion.Query, assertion.ExpectedPlan, options)
					}
				}
			})
		}
	})
}

func skipScript(harness Harness, script queries.ScriptTest, prepared bool) bool {
	if sh, ok := harness.(SkippingHarness); ok && sh.SkipQueryTest(script.Name) {
		return true
	}

	return script.Skip || !supportedDialect(harness, script.Dialect) || (prepared && script.SkipPrepared)
}

// skipSubtest registers a subtest named |name| which is immediately skipped with |args| as the reason. Use this instead
// of `continue` or an early return when a test case will not run, so that it still shows up in test output under the
// same name it would have if it had run.
func skipSubtest(t *testing.T, name string, args ...any) {
	t.Run(name, func(t *testing.T) {
		t.Skip(args...)
	})
}

func skipAssertion(harness Harness, assertion queries.ScriptTestAssertion) bool {
	if sh, ok := harness.(SkippingHarness); ok && sh.SkipQueryTest(assertion.Query) {
		return true
	}

	return assertion.Skip || !supportedDialect(harness, assertion.Dialect)
}

// TestScriptPrepared runs |script| with bind variables and verifies assertions.
// It returns whether the subtest for |script| completed without failure.
//
// Optional |checks| behave as documented by [TestScript].
func TestScriptPrepared(
	t *testing.T,
	harness Harness,
	script queries.ScriptTest,
	checks ...func(*sql.Context, sql.Node) error,
) bool {
	return t.Run(script.Name, func(t *testing.T) {
		e := MustNewEngine(t, harness)
		defer e.Close()
		addRuleChecks(e, checks...)
		TestScriptWithEnginePrepared(t, e, harness, script)
	})
}

// TestScriptWithEnginePrepared runs the test script with bindvars substituted for literals
// using the engine provided.
func TestScriptWithEnginePrepared(t *testing.T, e QueryEngine, harness Harness, script queries.ScriptTest) {
	if skipScript(harness, script, true) {
		t.Skip()
	}

	ctx := NewContext(harness)
	err := CreateNewConnectionForServerEngine(ctx, e)
	require.NoError(t, err, nil)

	for _, statement := range script.SetUpScript {
		if sh, ok := harness.(SkippingHarness); ok {
			if sh.SkipQueryTest(statement) {
				t.Skip()
			}
		}
		ctx = NewContext(harness).WithQuery(statement)
		RunQueryWithContext(t, e, harness, ctx, statement)
		validateEngine(t, ctx, harness, e)
	}

	assertions := script.Assertions
	if len(assertions) == 0 {
		assertions = []queries.ScriptTestAssertion{
			{
				Query:           script.Query,
				Expected:        script.Expected,
				ExpectedErr:     script.ExpectedErr,
				ExpectedIndexes: script.ExpectedIndexes,
			},
		}
	}

	for _, assertion := range assertions {
		t.Run(assertion.Query, func(t *testing.T) {
			if skipAssertion(harness, assertion) {
				t.Skip()
			}

			if assertion.NewSession {
				th, ok := harness.(TransactionHarness)
				require.True(t, ok, "ScriptTestAssertion requested a NewSession, "+
					"but harness doesn't implement TransactionHarness")
				ctx = th.NewSession()
			}
			if assertion.ExpectedErr != nil || assertion.ExpectedErrStr != "" {
				if assertion.ExpectedErrStr == "" {
					AssertErrPreparedWithCtx(t, e, harness, ctx, assertion.Query, assertion.ExpectedErr)
				} else {
					AssertErrPreparedWithCtx(t, e, harness, ctx, assertion.Query, assertion.ExpectedErr, assertion.ExpectedErrStr)
				}
			} else if assertion.ExpectedWarning != 0 {
				AssertWarningAndTestQuery(t, e, nil, harness, assertion.Query,
					assertion.Expected, nil, assertion.ExpectedWarning, assertion.ExpectedWarningsCount,
					assertion.ExpectedWarningMessageSubstring, assertion.SkipResultsCheck)
			} else if assertion.SkipResultsCheck {
				ctx = NewContext(harness).WithQuery(assertion.Query)
				_, _, err := runQueryPreparedWithCtx(t, ctx, e, assertion.Query, assertion.Bindings, false)
				require.NoError(t, err)
			} else {
				ctx = NewContext(harness).WithQuery(assertion.Query)
				TestPreparedQueryWithContext(t, ctx, e, harness, assertion.Query, assertion.Expected, nil, assertion.Bindings, assertion.CheckIndexedAccess)
			}
			if assertion.ExpectedIndexes != nil {
				evalIndexTest(t, harness, e, assertion.Query, assertion.ExpectedIndexes, assertion.Skip)
			}
		})
	}
}

// TestTransactionScript runs the test script given, making any assertions given
func TestTransactionScript(t *testing.T, harness Harness, script queries.TransactionTest) bool {
	// todo(max): these use dolt_commit, need harness reset to reset back to original commit
	return t.Run(script.Name, func(t *testing.T) {
		harness.Setup(setup.MydbData)
		e := MustNewEngine(t, harness)
		defer e.Close()
		TestTransactionScriptWithEngine(t, e, harness, script, false)
	})
}

// TestTransactionScriptPrepared runs the test script given using prepared statements.
func TestTransactionScriptPrepared(t *testing.T, harness Harness, script queries.TransactionTest) bool {
	return t.Run(script.Name, func(t *testing.T) {
		harness.Setup(setup.MydbData)
		e := MustNewEngine(t, harness)
		defer e.Close()
		TestTransactionScriptWithEngine(t, e, harness, script, true)
	})
}

// TestTransactionScriptWithEngine runs the transaction test script given with the engine provided. If |prepared| is true
// then the queries will be prepared and then executed, otherwise they will be executed directly.
func TestTransactionScriptWithEngine(t *testing.T, e QueryEngine, harness Harness, script queries.TransactionTest, prepared bool) {
	setupSession := NewSession(harness)
	for _, statement := range script.SetUpScript {
		if sh, ok := harness.(SkippingHarness); ok {
			if sh.SkipQueryTest(statement) {
				t.Skip()
			}
		}
		RunQueryWithContext(t, e, harness, setupSession, statement)
	}

	clientSessions := make(map[string]*sql.Context)
	assertions := script.Assertions

	// blocked holds, for each client waiting on a query started by an ExpectedBlocking assertion, that query.
	blocked := make(map[string]*blockedQuery)
	defer func() {
		for client, query := range blocked {
			delete(blocked, client)
			query.finish(t, e, harness)
		}
	}()

	for _, assertion := range assertions {
		client := getClient(assertion.Query)

		clientSession, ok := clientSessions[client]
		if !ok {
			clientSession = NewSession(harness)
			clientSessions[client] = clientSession
		}

		// A client runs one query at a time, so the one it is waiting on has to complete before its next one starts.
		if query, ok := blocked[client]; ok {
			delete(blocked, client)
			query.finish(t, e, harness)
		}

		t.Run(assertion.Query, func(t *testing.T) {
			if sh, ok := harness.(SkippingHarness); ok && sh.SkipQueryTest(assertion.Query) {
				t.Skip()
			}

			if assertion.Skip {
				t.Skip()
			}

			if assertion.ExpectedBlocking {
				blocked[client] = startBlockedQuery(t, e, clientSession, assertion)
				return
			}

			if assertion.ExpectedErr != nil {
				if prepared {
					AssertErrPreparedWithCtx(t, e, harness, clientSession, assertion.Query, assertion.ExpectedErr)
				} else {
					AssertErrWithCtx(t, e, harness, clientSession, assertion.Query, assertion.Bindings, assertion.ExpectedErr)
				}
			} else if assertion.ExpectedErrStr != "" {
				if prepared {
					AssertErrPreparedWithCtx(t, e, harness, clientSession, assertion.Query, nil, assertion.ExpectedErrStr)
				} else {
					AssertErrWithCtx(t, e, harness, clientSession, assertion.Query, assertion.Bindings, nil, assertion.ExpectedErrStr)
				}
			} else if assertion.ExpectedWarning != 0 {
				if prepared {
					// TODO: Looks like we don't have a prepared version of this yet
					AssertWarningAndTestQuery(t, e, nil, harness, assertion.Query, assertion.Expected,
						nil, assertion.ExpectedWarning, assertion.ExpectedWarningsCount,
						assertion.ExpectedWarningMessageSubstring, false)
				} else {
					AssertWarningAndTestQuery(t, e, nil, harness, assertion.Query, assertion.Expected,
						nil, assertion.ExpectedWarning, assertion.ExpectedWarningsCount,
						assertion.ExpectedWarningMessageSubstring, false)
				}
			} else if assertion.SkipResultsCheck {
				if prepared {
					runQueryPreparedWithCtx(t, clientSession, e, assertion.Query, assertion.Bindings, false)
				} else {
					RunQueryWithContext(t, e, harness, clientSession, assertion.Query)
				}
			} else {
				if prepared {
					TestPreparedQueryWithContext(t, clientSession, e, harness, assertion.Query, assertion.Expected, nil, nil, false)
				} else {
					TestQueryWithContext(t, clientSession, e, harness, assertion.Query, assertion.Expected, nil, nil, nil)
				}
			}
		})

		// The query just run may have let a blocked one go ahead. Giving that one a moment to complete keeps what the
		// rest of the script sees from depending on how the two are scheduled.
		if !assertion.ExpectedBlocking {
			for blockedClient, query := range blocked {
				if query.completed(blockedQueryWait) {
					delete(blocked, blockedClient)
					query.finish(t, e, harness)
				}
			}
		}
	}
}

// blockedQueryWait is how long a query that is expected to block is given to complete before it counts as blocked.
const blockedQueryWait = 200 * time.Millisecond

// blockedQueryTimeout is how long a blocked query is given to complete once the script reaches the point where it
// should have been unblocked.
const blockedQueryTimeout = 30 * time.Second

// blockedQuery is a query started by an ExpectedBlocking assertion, which runs while the script carries on.
type blockedQuery struct {
	assertion queries.ScriptTestAssertion
	ctx       *sql.Context
	done      chan blockedQueryResult
}

// blockedQueryResult is the outcome of a blockedQuery.
type blockedQueryResult struct {
	sch  sql.Schema
	rows []sql.Row
	err  error
}

// startBlockedQuery starts the query of |assertion| and asserts that it doesn't complete right away.
func startBlockedQuery(t *testing.T, e QueryEngine, ctx *sql.Context, assertion queries.ScriptTestAssertion) *blockedQuery {
	query := &blockedQuery{
		assertion: assertion,
		ctx:       ctx.WithQuery(assertion.Query),
		done:      make(chan blockedQueryResult, 1),
	}

	go func() {
		var res blockedQueryResult
		var iter sql.RowIter
		res.sch, iter, _, res.err = e.QueryWithBindings(query.ctx, assertion.Query, nil, assertion.Bindings, nil)
		if res.err == nil {
			res.rows, res.err = sql.RowIterToRows(query.ctx, iter)
		}

		query.done <- res
	}()

	select {
	case res := <-query.done:
		query.done <- res
		require.Fail(t, "query completed without blocking", "rows: %v, error: %v", res.rows, res.err)
	case <-time.After(blockedQueryWait):
	}

	return query
}

// completed returns whether the query has completed, waiting up to |wait| for it to.
func (q *blockedQuery) completed(wait time.Duration) bool {
	select {
	case res := <-q.done:
		q.done <- res
		return true
	case <-time.After(wait):
		return false
	}
}

// finish waits for the query to complete and checks its result against the expectations of its assertion.
func (q *blockedQuery) finish(t *testing.T, e QueryEngine, harness Harness) {
	assertion := q.assertion
	t.Run(assertion.Query+" (unblocked)", func(t *testing.T) {
		var res blockedQueryResult
		select {
		case res = <-q.done:
		case <-time.After(blockedQueryTimeout):
			require.FailNow(t, "blocked query did not complete")
		}

		if assertion.ExpectedErr != nil || assertion.ExpectedErrStr != "" {
			require.Error(t, res.err)
			if assertion.ExpectedErr != nil {
				err := sql.UnwrapError(res.err)
				if reh, ok := harness.(ResultEvaluationHarness); ok {
					reh.EvaluateExpectedErrorKind(t, assertion.ExpectedErr, err)
				} else {
					require.True(t, assertion.ExpectedErr.Is(err), "Expected error of type %s but got %s", assertion.ExpectedErr, err)
				}
			}

			if assertion.ExpectedErrStr != "" {
				if reh, ok := harness.(ResultEvaluationHarness); ok {
					reh.EvaluateExpectedError(t, assertion.ExpectedErrStr, res.err)
				} else {
					require.Equal(t, assertion.ExpectedErrStr, res.err.Error())
				}
			}

			return
		}

		require.NoError(t, res.err)
		if assertion.Expected != nil && !assertion.SkipResultsCheck {
			checkResults(t, q.ctx, harness, assertion.Expected, assertion.ExpectedColumns, res.sch, res.rows, assertion.Query, e, queries.WrapBehavior_Unwrap)
		}
	})
}

// TestQuery runs a query on the engine given and asserts that results are as expected.
func TestQuery(t *testing.T, harness Harness, e QueryEngine, tt queries.QueryTest) {
	t.Run(tt.Query, func(t *testing.T) {
		if sh, ok := harness.(SkippingHarness); tt.Skip || (IsServerEngine(e) && tt.SkipServerEngine) ||
			(ok && sh.SkipQueryTest(tt.Query)) {
			t.Skipf("Skipping query %s", tt.Query)
		}

		ctx := NewContext(harness)

		if tt.ExpectedErr != nil {
			AssertErr(t, e, harness, tt.Query, tt.Bindings, tt.ExpectedErr)
		} else if tt.ExpectedErrStr != "" {
			AssertErrWithCtx(t, e, harness, ctx, tt.Query, tt.Bindings, nil, tt.ExpectedErrStr)
		} else if !tt.SkipWarnings && tt.ExpectedWarning != 0 {
			AssertWarningAndTestQuery(t, e, ctx, harness,
				tt.Query,
				tt.Expected,
				tt.ExpectedColumns,
				tt.ExpectedWarning,
				tt.ExpectedWarningsCount,
				tt.ExpectedWarningMessageSubstring,
				false,
			)
		} else {
			testQueryWithContext(t, ctx, e, harness, tt.Query, tt.Expected, tt.ExpectedColumns, tt.Bindings, nil, tt.WrapBehavior)
		}
		if tt.UsesValueRowIter && harness.SupportsValueRow() {
			var underlyingEngine QueryEngine
			if sqe, ok := e.(*ServerQueryEngine); ok {
				underlyingEngine = sqe.engine
			} else {
				underlyingEngine = e
			}
			_, iter := runQuery(t, ctx, underlyingEngine, tt.Query, tt.Bindings, nil)
			valueRowIter, ok := iter.(sql.ValueRowIter)
			isValueRowIter := ok && valueRowIter.IsValueRowIter(ctx)
			valueRowWriter, ok := iter.(sql.ValueRowWriter)
			isValueRowWriter := ok && valueRowWriter.IsValueRowWriter(ctx)
			require.True(t, isValueRowIter || isValueRowWriter)
		}
	})
}

func TestQueryWithContext(
	t *testing.T,
	ctx *sql.Context,
	e QueryEngine,
	harness Harness,
	q string,
	expected []sql.Row,
	expectedCols []*sql.Column,
	bindings map[string]sqlparser.Expr,
	qFlags *sql.QueryFlags,
) {
	testQueryWithContext(t, ctx, e, harness, q, expected, expectedCols, bindings, qFlags, queries.WrapBehavior_Unwrap)
}

func testQueryWithContext(
	t *testing.T,
	ctx *sql.Context,
	e QueryEngine,
	harness Harness,
	q string,
	expected []sql.Row,
	expectedCols []*sql.Column,
	bindings map[string]sqlparser.Expr,
	qFlags *sql.QueryFlags,
	wrapBehavior queries.WrapBehavior,
) {
	require := require.New(t)
	sch, iter := runQuery(t, ctx, e, q, bindings, qFlags)
	rows, err := sql.RowIterToRows(ctx, iter)
	require.NoError(err, "Unexpected error for query %s: %s", q, err)

	if expected != nil {
		checkResults(t, ctx, harness, expected, expectedCols, sch, rows, q, e, wrapBehavior)
	}

	require.Equal(
		0, ctx.Memory.NumCaches())
	validateEngine(t, ctx, harness, e)
}

func runQuery(t *testing.T, ctx *sql.Context, e QueryEngine, q string, bindings map[string]sqlparser.Expr,
	qFlags *sql.QueryFlags,
) (sql.Schema, sql.RowIter) {
	ctx = ctx.WithQuery(q)
	if len(bindings) > 0 {
		_, err := e.PrepareQuery(ctx, q)
		require.NoError(t, err)
	}

	sch, iter, _, err := e.QueryWithBindings(ctx, q, nil, bindings, qFlags)
	require.NoError(t, err, "Unexpected error for query %s: %s", q, err)
	return sch, iter
}

func GetFilterIndex(ctx *sql.Context, n sql.Node) sql.IndexLookup {
	var lookup sql.IndexLookup
	transform.InspectUp(ctx, n, func(ctx *sql.Context, n sql.Node) bool {
		switch n := n.(type) {
		case *plan.IndexedTableAccess:
			lookup = plan.GetIndexLookup(n)
			return true
		default:
			return false
		}
	})
	return lookup
}

func TestQueryWithIndexCheck(t *testing.T, ctx *sql.Context, e QueryEngine, harness Harness, q string, expected []sql.Row, expectedCols []*sql.Column, bindings map[string]sqlparser.Expr) {
	ctx = ctx.WithQuery(q)
	require := require.New(t)
	if len(bindings) > 0 {
		_, err := e.PrepareQuery(ctx, q)
		require.NoError(err)
	}

	if !IsServerEngine(e) {
		node, err := e.AnalyzeQuery(ctx, q)
		require.NoError(err, "Unexpected error for query %s: %s", q, err)
		require.True(CheckIndexedAccess(ctx, node), "expected plan to have index, but found: %s", sql.DebugString(ctx, node))
	}

	sch, iter, _, err := e.QueryWithBindings(ctx, q, nil, bindings, nil)
	require.NoError(err, "Unexpected error for query %s: %s", q, err)

	rows, err := sql.RowIterToRows(ctx, iter)
	require.NoError(err, "Unexpected error for query %s: %s", q, err)

	if expected != nil {
		CheckResults(ctx, t, harness, expected, expectedCols, sch, rows, q, e)
	}

	require.Equal(
		0, ctx.Memory.NumCaches())
	validateEngine(t, ctx, harness, e)
}

func CheckIndexedAccess(ctx *sql.Context, n sql.Node) bool {
	var hasIndex bool
	transform.InspectWithOpaque(ctx, n, func(ctx *sql.Context, n sql.Node) bool {
		if n == nil {
			return false
		}
		if _, ok := n.(*plan.IndexedTableAccess); ok {
			hasIndex = true
		}
		return true
	})
	return hasIndex
}

// TestPreparedQuery runs a prepared query on the engine given and asserts that results are as expected.
func TestPreparedQuery(t *testing.T, harness Harness, q string, expected []sql.Row, expectedCols []*sql.Column) {
	t.Run(q, func(t *testing.T) {
		if sh, ok := harness.(SkippingHarness); ok {
			if sh.SkipQueryTest(q) {
				t.Skipf("Skipping query %s", q)
			}
		}
		e := MustNewEngine(t, harness)
		defer e.Close()
		ctx := NewContext(harness)
		TestPreparedQueryWithContext(t, ctx, e, harness, q, expected, expectedCols, nil, false)
	})
}

func TestPreparedQueryWithEngine(t *testing.T, harness Harness, e QueryEngine, tt queries.QueryTest) {
	t.Run(tt.Query, func(t *testing.T) {
		if tt.Skip || tt.SkipPrepared {
			t.Skipf("Skipping query %s", tt.Query)
		}
		if sh, ok := harness.(SkippingHarness); ok {
			if sh.SkipQueryTest(tt.Query) {
				t.Skipf("Skipping query %s", tt.Query)
			}
		}
		ctx := NewContext(harness)

		if tt.ExpectedErr != nil {
			AssertErr(t, e, harness, tt.Query, tt.Bindings, tt.ExpectedErr)
		} else if tt.ExpectedErrStr != "" {
			AssertErrWithCtx(t, e, harness, ctx, tt.Query, tt.Bindings, nil, tt.ExpectedErrStr)
		} else if !tt.SkipWarnings && tt.ExpectedWarning != 0 {
			AssertWarningAndTestPreparedQuery(t, e, ctx, harness, tt.Query, tt.Expected, tt.ExpectedColumns,
				tt.ExpectedWarning, tt.ExpectedWarningsCount, tt.ExpectedWarningMessageSubstring, false)
		} else {
			TestPreparedQueryWithContext(t, ctx, e, harness, tt.Query, tt.Expected, tt.ExpectedColumns, tt.Bindings, false)
		}
	})
}

func TestPreparedQueryWithContext(t *testing.T, ctx *sql.Context, e QueryEngine, h Harness, q string, expected []sql.Row, expectedCols []*sql.Column, bindVars map[string]sqlparser.Expr, checkIndexedAccess bool) {
	require := require.New(t)
	rows, sch, err := runQueryPreparedWithCtx(t, ctx, e, q, bindVars, false)
	if err != nil {
		print(q)
	}
	require.NoError(err, "Unexpected error for query %s", q)

	if expected != nil {
		// TODO fix expected cols for prepared?
		CheckResults(ctx, t, h, expected, expectedCols, sch, rows, q, e)
	}

	require.Equal(0, ctx.Memory.NumCaches())
	validateEngine(t, ctx, h, e)
}

func CheckResults(ctx *sql.Context, t *testing.T, h Harness, expected []sql.Row, expectedCols []*sql.Column, sch sql.Schema, rows []sql.Row, q string, e QueryEngine) {
	checkResults(t, ctx, h, expected, expectedCols, sch, rows, q, e, queries.WrapBehavior_Unwrap)
}

func checkResults(t *testing.T, ctx *sql.Context, h Harness, expected []sql.Row, expectedCols []*sql.Column, sch sql.Schema, rows []sql.Row, q string, e QueryEngine, wrapBehavior queries.WrapBehavior) {
	if reh, ok := h.(ResultEvaluationHarness); ok {
		reh.EvaluateQueryResults(t, expected, expectedCols, sch, rows, q, wrapBehavior)
	} else {
		checkResultsDefault(t, ctx, expected, expectedCols, sch, rows, q, e, wrapBehavior)
	}
}

func injectBindVarsAndPrepare(
	t *testing.T,
	ctx *sql.Context,
	e QueryEngine,
	q string,
) (string, map[string]sqlparser.Expr, error) {
	sqlMode := sql.LoadSqlMode(ctx)
	parsed, err := sqlparser.ParseWithOptions(ctx, q, sqlMode.ParserOptions())
	if err != nil {
		// cannot prepare empty statement, can query
		if err.Error() == "empty statement" {
			return q, nil, nil
		}
		return q, nil, sql.ErrSyntaxError.New(err)
	}

	switch p := parsed.(type) {
	case *sqlparser.DDL:
		// View definitions persist beyond this statement and cannot retain bind variables.
		if p.ViewSpec != nil {
			return q, nil, nil
		}
	case *sqlparser.Load, *sqlparser.Prepare, *sqlparser.Execute:
		// LOAD DATA, PREPARE, and EXECUTE queries cannot be used as prepared statements
		return q, nil, nil
	case *sqlparser.Set:
		// SET system variable query cannot be used as PREPARED STATEMENT
		for _, setVar := range p.Exprs {
			if setVar.Scope != sqlparser.SetScope_User {
				return q, nil, nil
			}
		}
	}

	b := planbuilder.New(ctx, e.EngineAnalyzer().Catalog, e.EngineEventScheduler())
	b.SetParserOptions(sql.LoadSqlMode(ctx).ParserOptions())
	resPlan, err := e.PrepareQuery(ctx, q)
	if err != nil {
		return q, nil, err
	}

	_, isInsert := resPlan.(*plan.InsertInto)
	bindVars := make(map[string]sqlparser.Expr)
	var bindCnt int
	var foundBindVar bool
	var skipTypeConv bool
	err = sqlparser.Walk(func(n sqlparser.SQLNode) (kontinue bool, err error) {
		switch sqlVal := n.(type) {
		case *sqlparser.UnaryExpr:
			// Character set introducers require a literal, not a bind variable.
			// Preserve the entire expression, including any COLLATE clause.
			if strings.HasPrefix(strings.TrimSpace(sqlVal.Operator), "_") {
				return false, nil
			}
		case *sqlparser.SQLVal:
			if n == nil {
				return false, nil
			}
			if sqlVal.Type == sqlparser.HexNum || sqlVal.Type == sqlparser.HexVal {
				return false, nil
			}
			if _, ok := b.ConvertVal(sqlVal).(*expression.Literal); !ok {
				// If not Literal, then |val| is nil
				skipTypeConv = true
				return false, nil
			}

			val := *sqlVal
			bindVars[fmt.Sprintf("v%d", bindCnt+1)] = &val

			sqlVal.Type = sqlparser.ValArg
			sqlVal.Val = []byte(fmt.Sprintf(":v%d", bindCnt+1))
			bindCnt++
		case *sqlparser.Insert:
			isInsert = true
		default:
		}
		return true, nil
	}, parsed)
	if err != nil {
		return "", nil, err
	}
	if skipTypeConv {
		return q, nil, nil
	}

	buf := sqlparser.NewTrackedBuffer(nil)
	parsed.Format(buf)
	ctx.Session.PrepareQuery(buf.String(), buf.String(), parsed)

	_, isDatabaser := resPlan.(sql.Databaser)

	// *ast.MultiAlterDDL parses arbitrary nodes in a *plan.Block
	if bl, ok := resPlan.(*plan.Block); ok {
		for _, n := range bl.Children() {
			if _, ok := n.(*plan.InsertInto); ok {
				isInsert = true
			} else if _, ok := n.(sql.Databaser); ok {
				isDatabaser = true
			}

		}
	}
	if isDatabaser && !isInsert {
		return q, nil, nil
	}

	if foundBindVar {
		t.Skip()
	}

	return buf.String(), bindVars, nil
}

func runQueryPreparedWithCtx(t *testing.T, ctx *sql.Context, e QueryEngine, q string, bindVars map[string]sqlparser.Expr, checkIndexedAccess bool) ([]sql.Row, sql.Schema, error) {
	// If bindvars were not provided, try to inject some
	if bindVars == nil || len(bindVars) == 0 {
		var err error
		q, bindVars, err = injectBindVarsAndPrepare(t, ctx, e, q)
		if err != nil {
			return nil, nil, err
		}
	}

	if checkIndexedAccess {
		n, err := e.AnalyzeQuery(ctx, q)
		require.NoError(t, err)
		require.True(t, CheckIndexedAccess(ctx, n), "expected plan to have index, but found: %s", sql.DebugString(ctx, n))
	}

	sch, iter, _, err := e.QueryWithBindings(ctx, q, nil, bindVars, nil)
	if err != nil {
		return nil, nil, err
	}

	rows, err := sql.RowIterToRows(ctx, iter)
	return rows, sch, err
}

// toSQL converts the given expected value into appropriate type of given column.
// |isZeroTime| is true if the query is any `SHOW` statement, except for `SHOW EVENTS`.
// This is set earlier in `checkResult()` method.
func toSQL(ctx *sql.Context, c *sql.Column, expected any, isZeroTime bool) (any, error) {
	_, isTime := expected.(time.Time)
	_, isStr := expected.(string)
	// cases where we don't want the result value to be converted
	if expected == nil || types.IsDecimal(c.Type) || types.IsEnum(c.Type) || types.IsSet(c.Type) ||
		c.Type.Type() == sqltypes.Year || (isTime && isZeroTime) || (isStr && types.IsTextOnly(c.Type)) {
		return expected, nil
	} else {
		val, _, err := c.Type.Convert(ctx, expected)
		return val, err
	}
}

// checkResultsDefault is the default implementation for checking the results of a test query assertion for harnesses that
// don't implement ResultEvaluationHarness. All numerical values are widened to their widest type before comparison.
// Based on the value of |unwrapValues|, this either normalized wrapped values by unwrapping them, or replaces them
// with their hash so the test caller can assert that the values are wrapped and have a certain hash.
func checkResultsDefault(t *testing.T, ctx *sql.Context, expected []sql.Row, expectedCols []*sql.Column, sch sql.Schema, rows []sql.Row, q string, e QueryEngine, wrapBehavior queries.WrapBehavior) {
	widenedRows := WidenRows(t, sch, rows)
	widenedExpected := WidenRows(t, sch, expected)

	upperQuery := strings.ToUpper(q)
	orderBy := strings.Contains(upperQuery, "ORDER BY ")

	isServerEngine := IsServerEngine(e)
	isNilOrEmptySchema := sch == nil || len(sch) == 0
	// We replace all times for SHOW statements with the Unix epoch except for SHOW EVENTS
	setZeroTime := strings.HasPrefix(upperQuery, "SHOW ") && !strings.Contains(upperQuery, "EVENTS")

	for _, widenedRow := range widenedRows {
		for i, val := range widenedRow {
			switch v := val.(type) {
			case time.Time:
				if setZeroTime {
					widenedRow[i] = time.Unix(0, 0).UTC()
				}
			case uint64:
				// index value of enum, in uint16, and bit value of set, in uint64, are cast/widened to uint64.
				if !isServerEngine && !isNilOrEmptySchema {
					// index value for enum and bit value for set types returned
					// from enginetests need conversion to its string type value.
					if types.IsEnum(sch[i].Type) {
						el, exists := sch[i].Type.(sql.EnumType).At(int(v))
						if !exists {
							t.Errorf("Enum type element does not exist at index: %v", v)
						}
						widenedRow[i] = el
					} else if types.IsSet(sch[i].Type) {
						el, err := sch[i].Type.(sql.SetType).BitsToString(v)
						require.NoError(t, err)
						widenedRow[i] = el
					}
				}
			case sql.AnyWrapper:
				switch wrapBehavior {
				case queries.WrapBehavior_Unwrap:
					var err error
					widenedRow[i], err = sql.UnwrapAny(context.Background(), v)
					require.NoError(t, err)
				case queries.WrapBehavior_Hash:
					widenedRow[i] = v.Hash()
				}
			}
		}
	}

	// if the sch is nil or empty, over the wire result is no row whereas single empty row is expected.
	// This happens for SET and SELECT INTO statements.
	if isServerEngine && isNilOrEmptySchema && len(widenedRows) == 0 && len(widenedExpected) == 1 && len(widenedExpected[0]) == 0 {
		widenedExpected = widenedRows
	}

	// The expected results that need  conversion before checking against actual results.
	for i, row := range widenedExpected {
		for j, field := range row {
			// Special case for custom values
			if cvv, isCustom := field.(testutils.CustomValueValidator); isCustom {
				if i >= len(widenedRows) {
					continue
				}
				actual := widenedRows[i][j] // shouldn't panic, but fine if it does
				ok, err := cvv.Validate(actual)
				if err != nil {
					t.Error(err.Error())
				}
				if !ok {
					t.Errorf("Custom value validation, got %v", actual)
				}
				widenedExpected[i][j] = actual // ensure it passes equality check later
			}

			if !isServerEngine || isNilOrEmptySchema {
				continue
			}

			// The result received from go sql driver does not have 'Info'
			// data returned, so we set it to 'nil' for server engine tests only.
			if okRes, ok := widenedExpected[i][j].(types.OkResult); ok {
				okResult := types.OkResult{
					RowsAffected: okRes.RowsAffected,
					InsertID:     okRes.InsertID,
					Info:         nil,
				}
				widenedExpected[i][j] = okResult
			} else {
				// this attempts to do what `rowToSQL()` method in `handler.go` on expected row
				// because over the wire values gets converted to SQL values depending on the column types.
				convertedExpected, err := toSQL(ctx, sch[j], widenedExpected[i][j], setZeroTime)
				require.NoError(t, err)
				widenedExpected[i][j] = convertedExpected
			}
		}
	}

	// .Equal gives better error messages than .ElementsMatch, so use it when possible
	if orderBy || len(expected) <= 1 {
		require.Equal(t, widenedExpected, widenedRows, "Unexpected result for query %s", q)
	} else {
		require.ElementsMatch(t, widenedExpected, widenedRows, "Unexpected result for query %s", q)
	}

	// If the expected schema was given, test it as well
	if expectedCols != nil && !isServerEngine {
		assert.Equal(t, simplifyResultSchema(expectedCols), simplifyResultSchema(sch))
	}
}

type resultSchemaCol struct {
	Name string
	Type querypb.Type
}

func simplifyResultSchema(s sql.Schema) []resultSchemaCol {
	fields := make([]resultSchemaCol, len(s))
	for i, c := range s {
		fields[i] = resultSchemaCol{
			Name: c.Name,
			Type: c.Type.Type(),
		}
	}
	return fields
}

// WidenRows returns a slice of rows with all values widened to their widest type, and wrapper types unwrapped.
// For a variety of reasons, the widths of various primitive types can vary when passed through different SQL queries
// (and different database implementations). We may eventually decide that this undefined behavior is a problem, but
// for now it's mostly just an issue when comparing results in tests. To get around this, we widen every type to its
// widest value in actual and expected results.
func WidenRows(t *testing.T, sch sql.Schema, rows []sql.Row) []sql.Row {
	widened := make([]sql.Row, len(rows))
	for i, row := range rows {
		widened[i] = WidenRow(t, sch, row)
	}
	return widened
}

// WidenRow returns a row with all values widened to their widest type, and wrapper types unwrapped.
func WidenRow(t *testing.T, sch sql.Schema, row sql.Row) sql.Row {
	widened := make(sql.Row, len(row))
	for i, v := range row {
		if i < len(sch) && types.IsJSON(sch[i].Type) {
			widened[i] = widenJSONValues(t.Context(), v)
			continue
		}

		widened[i] = widenValue(t, v)
	}
	return widened
}

// widenValue normalizes the input by widening it to its widest type and unwrapping any wrappers.
func widenValue(t *testing.T, v interface{}) (vw interface{}) {
	switch x := v.(type) {
	case int:
		vw = int64(x)
	case int8:
		vw = int64(x)
	case int16:
		vw = int64(x)
	case int32:
		vw = int64(x)
	case uint:
		vw = uint64(x)
	case uint8:
		vw = uint64(x)
	case uint16:
		vw = uint64(x)
	case uint32:
		vw = uint64(x)
	case float32:
		// casting it to float64 causes approximation, which doesn't work for server engine results.
		vw, _ = strconv.ParseFloat(fmt.Sprintf("%v", v), 64)
	case *apd.Decimal:
		// The exact expected decimal type value cannot be defined in enginetests,
		// so convert the result to string format, which is the value we get on sql shell.
		vw = x.Text('f')
	default:
		vw = v
	}
	return vw
}

func widenJSONValues(ctx context.Context, val interface{}) sql.JSONWrapper {
	if val == nil {
		return nil
	}

	js, ok := val.(sql.JSONWrapper)
	if !ok {
		str, ok := val.(string)
		if !ok {
			panic(fmt.Sprintf("%v is not json", val))
		}
		js = types.MustJSON(str)
	}

	doc, err := js.ToInterface(ctx)
	if err != nil {
		panic(err)
	}

	if _, ok := js.(sql.Statistic); ok {
		// avoid comparing time values in statistics
		delete(doc.(map[string]interface{})["statistic"].(map[string]interface{}), "created_at")
	}

	doc = widenJSON(doc)
	return types.JSONDocument{Val: doc}
}

func widenJSON(val interface{}) interface{} {
	switch x := val.(type) {
	case int:
		return float64(x)
	case int8:
		return float64(x)
	case int16:
		return float64(x)
	case int32:
		return float64(x)
	case int64:
		return float64(x)
	case uint:
		return float64(x)
	case uint8:
		return float64(x)
	case uint16:
		return float64(x)
	case uint32:
		return float64(x)
	case uint64:
		return float64(x)
	case float32:
		return float64(x)
	case []interface{}:
		return widenJSONArray(x)
	case map[string]interface{}:
		return widenJSONObject(x)
	default:
		return x
	}
}

func widenJSONObject(narrow map[string]interface{}) (wide map[string]interface{}) {
	wide = make(map[string]interface{}, len(narrow))
	for k, v := range narrow {
		wide[k] = widenJSON(v)
	}
	return
}

func widenJSONArray(narrow []interface{}) (wide []interface{}) {
	wide = make([]interface{}, len(narrow))
	for i, v := range narrow {
		wide[i] = widenJSON(v)
	}
	return
}

// AssertErr asserts that the given query returns an error during its execution, optionally specifying a type of error.
func AssertErr(t *testing.T, e QueryEngine, harness Harness, query string, bindings map[string]sqlparser.Expr, expectedErrKind *errors.Kind, errStrs ...string) {
	AssertErrWithCtx(t, e, harness, NewContext(harness), query, bindings, expectedErrKind, errStrs...)
}

// AssertErrWithBindings asserts that the given query returns an error during its execution, optionally specifying a
// type of error.
func AssertErrWithBindings(t *testing.T, e QueryEngine, h Harness, query string, bindings map[string]sqlparser.Expr, expectedErrKind *errors.Kind, errStr ...string) {
	ctx := NewContext(h)
	_, iter, _, err := e.QueryWithBindings(ctx, query, nil, bindings, nil)
	if err == nil {
		_, err = sql.RowIterToRows(ctx, iter)
	}
	require.Error(t, err)
	if expectedErrKind != nil {
		if !IsServerEngine(e) {
			require.True(t, expectedErrKind.Is(err), "Expected error of type %s but got %s", expectedErrKind, err)
		}
	}

	// errStr is a single optional argument, so it must be length 0 or 1
	if len(errStr) >= 1 {
		require.Equal(t, 1, len(errStr), "Expected 1 error string, but got %d", len(errStr))
		if reh, ok := h.(ResultEvaluationHarness); ok {
			reh.EvaluateExpectedError(t, errStr[0], err)
		} else {
			require.Equal(t, errStr[0], err.Error())
		}
	}
	validateEngine(t, ctx, h, e)
}

// AssertErrWithCtx is the same as AssertErr, but uses the context given instead of creating one from a harness
func AssertErrWithCtx(t *testing.T, e QueryEngine, harness Harness, ctx *sql.Context, query string, bindings map[string]sqlparser.Expr, expectedErrKind *errors.Kind, errStr ...string) {
	ctx = ctx.WithQuery(query)
	_, iter, _, err := e.QueryWithBindings(ctx, query, nil, bindings, nil)
	if err == nil {
		_, err = sql.RowIterToRows(ctx, iter)
	}
	require.Error(t, err)
	if expectedErrKind != nil {
		err = sql.UnwrapError(err)
		if reh, ok := harness.(ResultEvaluationHarness); ok {
			reh.EvaluateExpectedErrorKind(t, expectedErrKind, err)
		} else if !IsServerEngine(e) {
			require.True(t, expectedErrKind.Is(err), "Expected error of type %s but got %s", expectedErrKind, err)
		} else {
			t.Skipf("Unimplemented error kind check for harness %T", harness)
		}
	}

	// errStr is a single optional argument, so it must be length 0 or 1
	if len(errStr) >= 1 {
		require.Equal(t, 1, len(errStr), "Expected 1 error string, but got %d", len(errStr))
		if reh, ok := harness.(ResultEvaluationHarness); ok {
			reh.EvaluateExpectedError(t, errStr[0], err)
		} else {
			require.Equal(t, errStr[0], err.Error())
		}
	}
	validateEngine(t, ctx, harness, e)
}

// AssertErrPrepared asserts that the given query returns an error during its execution, optionally specifying a type of error.
func AssertErrPrepared(t *testing.T, e QueryEngine, harness Harness, query string, expectedErrKind *errors.Kind, errStrs ...string) {
	AssertErrPreparedWithCtx(t, e, harness, NewContext(harness), query, expectedErrKind, errStrs...)
}

// AssertErrPreparedWithCtx is the same as AssertErr, but uses the context given instead of creating one from a harness
func AssertErrPreparedWithCtx(t *testing.T, e QueryEngine, harness Harness, ctx *sql.Context, query string, expectedErrKind *errors.Kind, errStrs ...string) {
	ctx = ctx.WithQuery(query)
	_, _, err := runQueryPreparedWithCtx(t, ctx, e, query, nil, false)
	require.Error(t, err)
	if expectedErrKind != nil {
		err = sql.UnwrapError(err)
		if !IsServerEngine(e) {
			require.True(t, expectedErrKind.Is(err), "Expected error of type %s but got %s", expectedErrKind, err)
		} else {
			t.Skipf("Unimplemented error kind check for harness %T", harness)
		}
	}
	// If there are multiple error strings then we only match against the first
	if len(errStrs) >= 1 {
		require.Equal(t, errStrs[0], err.Error())
	}
	validateEngine(t, ctx, harness, e)
}

// AssertWarningAndTestQuery tests the query and asserts an expected warning code. If |ctx| is provided, it will be
// used. Otherwise the harness will be used to create a fresh context.
func AssertWarningAndTestQuery(
	t *testing.T,
	e QueryEngine,
	ctx *sql.Context,
	harness Harness,
	query string,
	expected []sql.Row,
	expectedCols []*sql.Column,
	expectedCode int,
	expectedWarningsCount int,
	expectedWarningMessageSubstring string,
	skipResultsCheck bool,
) {
	require := require.New(t)
	if ctx == nil {
		ctx = NewContext(harness)
	}
	ctx.ClearWarnings()
	ctx = ctx.WithQuery(query)

	sch, iter, _, err := e.Query(ctx, query)
	require.NoError(err, "Unexpected error for query %s", query)

	rows, err := sql.RowIterToRows(ctx, iter)
	require.NoError(err, "Unexpected error for query %s", query)

	if !IsServerEngine(e) {
		// check warnings depend on context, which ServerEngine does not depend on
		if expectedWarningsCount > 0 {
			assert.Equal(t, expectedWarningsCount, len(ctx.Warnings()))
			// Verify that if warnings are expected, we also configured a specific value check.
			if expectedCode == 0 && len(expectedWarningMessageSubstring) == 0 {
				require.Fail("Invalid test setup. Warning expected, but no value validation was configured.")
			}
		} else {
			if expectedCode != 0 || len(expectedWarningMessageSubstring) != 0 {
				require.Fail("Invalid test setup. No warnings expected, but value validation was configured")
			}
			assert.Zero(t, len(ctx.Warnings()), "Unexpected warnings")
		}

		if expectedCode > 0 {
			// Not ideal. We are only supporting all warning codes being identical in a given test.
			for _, warning := range ctx.Warnings() {
				assert.Equal(t, expectedCode, warning.Code, "Unexpected warning code")
			}
		}
		if len(expectedWarningMessageSubstring) > 0 {
			var warningMsg string
			for _, warning := range ctx.Warnings() {
				warningMsg += warning.Message
			}
			assert.Contains(t, warningMsg, expectedWarningMessageSubstring, "Unexpected warning message")
		}
	}

	if !skipResultsCheck {
		CheckResults(ctx, t, harness, expected, expectedCols, sch, rows, query, e)
	}
	validateEngine(t, ctx, harness, e)
}

// AssertWarningAndTestPreparedQuery is similar to AssertWarningAndTestQuery but works with prepared statements
func AssertWarningAndTestPreparedQuery(
	t *testing.T,
	e QueryEngine,
	ctx *sql.Context,
	harness Harness,
	query string,
	expected []sql.Row,
	expectedCols []*sql.Column,
	expectedCode int,
	expectedWarningsCount int,
	expectedWarningMessageSubstring string,
	skipResultsCheck bool,
) {
	req := require.New(t)
	if ctx == nil {
		ctx = NewContext(harness)
	}
	ctx.ClearWarnings()
	ctx = ctx.WithQuery(query)

	sch, iter, _, err := e.QueryWithBindings(ctx, query, nil, nil, nil)
	req.NoError(err, "Unexpected error for query %s", query)

	rows, err := sql.RowIterToRows(ctx, iter)
	req.NoError(err, "Unexpected error for query %s", query)

	if !IsServerEngine(e) {
		// check warnings depend on context, which ServerEngine does not depend on
		if expectedWarningsCount > 0 {
			assert.Equal(t, expectedWarningsCount, len(ctx.Warnings()))
			// Verify that if warnings are expected, we also configured a specific value check.
			if expectedCode == 0 && len(expectedWarningMessageSubstring) == 0 {
				req.Fail("Invalid test setup. Warning expected, but no value validation was configured.")
			}
		} else {
			if expectedCode != 0 || len(expectedWarningMessageSubstring) != 0 {
				req.Fail("Invalid test setup. No warnings expected, but value validation was configured")
			}
			assert.Zero(t, len(ctx.Warnings()), "Unexpected warnings")
		}

		if expectedCode > 0 {
			// Not ideal. We are only supporting all warning codes being identical in a given test.
			for _, warning := range ctx.Warnings() {
				assert.Equal(t, expectedCode, warning.Code, "Unexpected warning code")
			}
		}
		if len(expectedWarningMessageSubstring) > 0 {
			// Not ideal. All messages must have the same substring for a given test.
			for _, warning := range ctx.Warnings() {
				assert.Contains(t, warning.Message, expectedWarningMessageSubstring, "Unexpected warning message")
			}
		}
	}

	if !skipResultsCheck {
		CheckResults(ctx, t, harness, expected, expectedCols, sch, rows, query, e)
	}
	validateEngine(t, ctx, harness, e)
}

func assertSchemasEqualWithDefaults(t *testing.T, expected, actual sql.Schema) bool {
	if len(expected) != len(actual) {
		return assert.Equal(t, expected, actual)
	}

	ec, ac := make(sql.Schema, len(expected)), make(sql.Schema, len(actual))
	for i := range expected {
		ecc := *expected[i]
		acc := *actual[i]

		ecc.Default = nil
		acc.Default = nil

		ac[i] = &acc
		ec[i] = &ecc

		// For the default, compare just the string representations. This makes it possible for integrators who don't reify
		// default value expressions at schema load time (best practice) to run these tests. We also trim off any parens
		// for the same reason.
		eds, ads := "NULL", "NULL"
		if expected[i].Default != nil {
			eds = strings.Trim(expected[i].Default.String(), "()")
		}
		if actual[i].Default != nil {
			ads = strings.Trim(actual[i].Default.String(), "()")
		}

		assert.Equal(t, eds, ads, "column default values differ")
	}

	return assert.Equal(t, ec, ac)
}

func ExtractQueryNode(node sql.Node) sql.Node {
	switch node := node.(type) {
	case *plan.Releaser:
		return ExtractQueryNode(node.Child)
	default:
		return node
	}
}

// RunWriteQueryTest runs the specified |tt| WriteQueryTest using the specified harness.
func RunWriteQueryTest(t *testing.T, harness Harness, tt queries.WriteQueryTest) {
	t.Run(tt.WriteQuery, func(t *testing.T) {
		if tt.Skip {
			t.Skip()
			return
		}
		e := MustNewEngine(t, harness)
		defer e.Close()
		RunWriteQueryTestWithEngine(t, harness, e, tt)
	})
}

// RunWriteQueryTestWithEngine runs the specified |tt| WriteQueryTest, using the specified harness and engine. Callers
// are still responsible for closing the engine.
func RunWriteQueryTestWithEngine(t *testing.T, harness Harness, e QueryEngine, tt queries.WriteQueryTest) {
	if sh, ok := harness.(SkippingHarness); ok {
		if sh.SkipQueryTest(tt.WriteQuery) {
			t.Logf("Skipping query %s", tt.WriteQuery)
			t.Skip()
		}
		if sh.SkipQueryTest(tt.SelectQuery) {
			t.Logf("Skipping query %s", tt.SelectQuery)
			t.Skip()
		}
	}

	if !supportedDialect(harness, tt.Dialect) {
		t.Skip()
	}

	ctx := NewContext(harness)
	testQueryWithContext(t, ctx, e, harness, tt.WriteQuery, tt.ExpectedWriteResult, nil, nil, nil, tt.WrapBehavior)
	expectedSelect := tt.ExpectedSelect
	if IsServerEngine(e) && tt.SkipServerEngine {
		expectedSelect = nil
	}
	testQueryWithContext(t, ctx, e, harness, tt.SelectQuery, expectedSelect, nil, nil, nil, tt.WrapBehavior)
}

func supportedDialect(harness Harness, dialect string) bool {
	if dialect == "" {
		return true
	}

	harnessDialect := "mysql"
	if hd, ok := harness.(DialectHarness); ok {
		harnessDialect = hd.Dialect()
	}
	return harnessDialect == dialect
}

func runWriteQueryTestPrepared(t *testing.T, harness Harness, tt queries.WriteQueryTest) {
	t.Run(tt.WriteQuery, func(t *testing.T) {
		if tt.Skip {
			t.Skip()
		}
		if sh, ok := harness.(SkippingHarness); ok {
			if sh.SkipQueryTest(tt.WriteQuery) {
				t.Skipf("Skipping query %s", tt.WriteQuery)
			}
			if sh.SkipQueryTest(tt.SelectQuery) {
				t.Skipf("Skipping query %s", tt.SelectQuery)
			}
		}
		e := MustNewEngine(t, harness)
		defer e.Close()
		ctx := NewContext(harness)
		TestPreparedQueryWithContext(t, ctx, e, harness, tt.WriteQuery, tt.ExpectedWriteResult, nil, tt.Bindings, false)
		TestPreparedQueryWithContext(t, ctx, e, harness, tt.SelectQuery, tt.ExpectedSelect, nil, tt.Bindings, false)
	})
}

func runGenericErrorTest(t *testing.T, h Harness, tt queries.GenericErrorQueryTest) {
	t.Run(tt.Name, func(t *testing.T) {
		if sh, ok := h.(SkippingHarness); ok {
			if sh.SkipQueryTest(tt.Query) {
				t.Skipf("skipping query %s", tt.Query)
			}
		}
		e := MustNewEngine(t, h)
		defer e.Close()
		AssertErr(t, e, h, tt.Query, nil, nil)
	})
}

func runQueryErrorTest(t *testing.T, h Harness, tt queries.QueryErrorTest, setup ...string) {
	t.Run(tt.Query, func(t *testing.T) {
		if sh, ok := h.(SkippingHarness); ok {
			if sh.SkipQueryTest(tt.Query) {
				t.Skipf("skipping query %s", tt.Query)
			}
		}
		e := MustNewEngine(t, h)
		defer e.Close()
		for _, q := range setup {
			RunQueryWithContext(t, e, h, nil, q)
		}
		tfp, ok := e.EngineAnalyzer().Catalog.DbProvider.(sql.TableFunctionProvider)
		if !ok {
			t.Skip("database provider does not implement sql.TableFunctionProvider")
		}
		newPro, err := tfp.WithTableFunctions(memory.NormalDistTable{})
		require.NoError(t, err)
		e.EngineAnalyzer().Catalog.DbProvider = newPro.(sql.DatabaseProvider)
		if tt.ExpectedErrStr == "" {
			AssertErr(t, e, h, tt.Query, nil, tt.ExpectedErr)
		} else {
			AssertErr(t, e, h, tt.Query, nil, tt.ExpectedErr, tt.ExpectedErrStr)
		}

	})
}

func validateEngine(t *testing.T, ctx *sql.Context, harness Harness, e QueryEngine) {
	if harness == nil {
		assert.NotNil(t, harness)
	}
	require.NotNil(t, harness)
	if vh, ok := harness.(ValidatingHarness); ok {
		if sqlEng, ok := e.(*sqle.Engine); ok {
			assert.NoError(t, vh.ValidateEngine(ctx, sqlEng))
		}
	}
}
