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

package sqle

import (
	"context"
	"testing"
	"time"

	"github.com/stretchr/testify/require"

	"github.com/dolthub/go-mysql-server/eventscheduler"
	"github.com/dolthub/go-mysql-server/memory"
	"github.com/dolthub/go-mysql-server/sql"
	"github.com/dolthub/go-mysql-server/sql/analyzer"
	"github.com/dolthub/go-mysql-server/sql/variables"
)

// newEventSchedulerEngine returns an engine over a single database "mydb" with the event scheduler running, and a
// function that runs a query against it as root.
func newEventSchedulerEngine(t *testing.T) func(query string) []sql.Row {
	vars := variables.NewEngineVariables()
	provider := memory.NewDBProvider(memory.NewDatabase("mydb"))
	e := New(analyzer.NewDefault(provider), &Config{EngineVariables: vars})
	newCtx := func() (*sql.Context, error) {
		client := sql.Client{User: "root", Address: "localhost"}
		session := memory.NewSession(sql.NewBaseSessionWithClientServerWithVariables("localhost", client, 1, vars), provider)
		ctx := sql.NewContextWithVariables(context.Background(), vars, sql.WithSession(session))
		ctx.SetCurrentDatabase("mydb")
		return ctx, nil
	}
	require.NoError(t, e.InitializeEventScheduler(newCtx, eventscheduler.SchedulerOn, 1))
	t.Cleanup(func() { e.EventScheduler.Close() })

	return func(query string) []sql.Row {
		t.Helper()
		ctx, err := newCtx()
		require.NoError(t, err)
		_, iter, _, err := e.Query(ctx, query)
		require.NoError(t, err)
		rows, err := sql.RowIterToRows(ctx, iter)
		require.NoError(t, err)
		return rows
	}
}

// TestEventSchedulerRunsEveryEventOnCreation checks that a recurring event without STARTS runs as soon as it is
// created, as it does in MySQL.
func TestEventSchedulerRunsEveryEventOnCreation(t *testing.T) {
	query := newEventSchedulerEngine(t)
	query("CREATE TABLE t (i INT)")
	query("CREATE EVENT e1 ON SCHEDULE EVERY 1 HOUR DO INSERT INTO t VALUES (1)")

	require.Eventually(t, func() bool {
		return query("SELECT COUNT(*) FROM t")[0][0] == int64(1)
	}, 5*time.Second, 50*time.Millisecond, "the EVERY event did not run when it was created")
}

// TestEventSchedulerKeepsFutureAtEvent checks that a one-time event scheduled in the future is kept until it runs,
// rather than being treated as ended and dropped.
func TestEventSchedulerKeepsFutureAtEvent(t *testing.T) {
	query := newEventSchedulerEngine(t)
	query("CREATE TABLE t (i INT)")
	query("CREATE EVENT e1 ON SCHEDULE AT NOW() + INTERVAL 1 HOUR DO INSERT INTO t VALUES (1)")

	// Give the scheduler a few of its one second polls to act on the event.
	time.Sleep(3 * time.Second)
	require.Equal(t, []sql.Row{{"e1", "ENABLED"}},
		query("SELECT event_name, status FROM information_schema.events"),
		"the future AT event was dropped")
	require.Equal(t, []sql.Row{{int64(0)}}, query("SELECT COUNT(*) FROM t"))
}
