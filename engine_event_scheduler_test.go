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

	"github.com/dolthub/vitess/go/mysql"
	"github.com/stretchr/testify/require"

	"github.com/dolthub/go-mysql-server/eventscheduler"
	"github.com/dolthub/go-mysql-server/memory"
	"github.com/dolthub/go-mysql-server/sql"
	"github.com/dolthub/go-mysql-server/sql/analyzer"
	"github.com/dolthub/go-mysql-server/sql/variables"
)

// newEventSchedulerTestEngine returns an engine over a memory database "mydb" whose event scheduler starts with
// |status| and polls every second, and a function returning a new context for it.
func newEventSchedulerTestEngine(t *testing.T, status eventscheduler.SchedulerStatus) (*Engine, func() *sql.Context) {
	pro := memory.NewDBProvider(memory.NewDatabase("mydb"))
	vars := variables.NewEngineVariables()
	e := New(analyzer.NewDefault(pro), &Config{EngineVariables: vars})
	newCtx := func() *sql.Context {
		sess := memory.NewSession(sql.NewBaseSessionWithVariables(vars), pro)
		ctx := e.NewContext(context.Background(), sql.WithSession(sess))
		ctx.SetCurrentDatabase("mydb")
		return ctx
	}
	require.NoError(t, e.InitializeEventScheduler(func() (*sql.Context, error) { return newCtx(), nil }, status, 1))
	t.Cleanup(func() { require.NoError(t, e.Close()) })
	return e, newCtx
}

func eventRowCount(t *testing.T, e *Engine, newCtx func() *sql.Context) int64 {
	return queryEngineVariables(t, e, newCtx(), "SELECT COUNT(*) FROM mydb.t")[0][0].(int64)
}

func requireEventSchedulerErrorCode(t *testing.T, e *Engine, ctx *sql.Context, query string, code int) {
	t.Helper()
	_, iter, _, err := e.Query(ctx, query)
	if err == nil {
		_, err = sql.RowIterToRows(ctx, iter)
	}
	require.Error(t, err)
	require.Equal(t, code, sql.CastSQLError(err).Number(), err.Error())
}

func TestEventSchedulerVariableControlsScheduler(t *testing.T) {
	e, newCtx := newEventSchedulerTestEngine(t, eventscheduler.SchedulerOn)
	require.Equal(t, "ON", queryEngineVariables(t, e, newCtx(), "SELECT @@global.event_scheduler")[0][0])
	queryEngineVariables(t, e, newCtx(), "CREATE TABLE t (i int)")
	queryEngineVariables(t, e, newCtx(), "CREATE EVENT ev ON SCHEDULE EVERY 1 SECOND DO INSERT INTO t VALUES (1)")
	require.Eventually(t, func() bool { return eventRowCount(t, e, newCtx) >= 2 }, 10*time.Second, 50*time.Millisecond)

	queryEngineVariables(t, e, newCtx(), "SET GLOBAL event_scheduler = OFF")
	require.Equal(t, "OFF", queryEngineVariables(t, e, newCtx(), "SELECT @@global.event_scheduler")[0][0])
	require.Equal(t, eventscheduler.SchedulerOff, e.EventScheduler.Status())
	// An event body that started before OFF may still be finishing.
	time.Sleep(200 * time.Millisecond)
	stopped := eventRowCount(t, e, newCtx)
	time.Sleep(2500 * time.Millisecond)
	require.Equal(t, stopped, eventRowCount(t, e, newCtx))

	// 1 means ON, as in MySQL.
	queryEngineVariables(t, e, newCtx(), "SET GLOBAL event_scheduler = 1")
	require.Equal(t, "ON", queryEngineVariables(t, e, newCtx(), "SELECT @@global.event_scheduler")[0][0])
	require.Eventually(t, func() bool { return eventRowCount(t, e, newCtx) >= stopped+2 }, 10*time.Second, 50*time.Millisecond)

	requireEventSchedulerErrorCode(t, e, newCtx(), "SET GLOBAL event_scheduler = DISABLED", mysql.ERWrongValueForVar)
	require.Equal(t, "ON", queryEngineVariables(t, e, newCtx(), "SELECT @@global.event_scheduler")[0][0])
}

func TestEventSchedulerVariableStartsSchedulerThatStartedOff(t *testing.T) {
	e, newCtx := newEventSchedulerTestEngine(t, eventscheduler.SchedulerOff)
	require.Equal(t, "OFF", queryEngineVariables(t, e, newCtx(), "SELECT @@global.event_scheduler")[0][0])
	queryEngineVariables(t, e, newCtx(), "CREATE TABLE t (i int)")
	queryEngineVariables(t, e, newCtx(), "CREATE EVENT ev ON SCHEDULE EVERY 1 SECOND DO INSERT INTO t VALUES (1)")
	time.Sleep(1500 * time.Millisecond)
	require.Equal(t, int64(0), eventRowCount(t, e, newCtx))

	queryEngineVariables(t, e, newCtx(), "SET GLOBAL event_scheduler = ON")
	require.Eventually(t, func() bool { return eventRowCount(t, e, newCtx) >= 2 }, 10*time.Second, 50*time.Millisecond)
}

func TestEventSchedulerVariableWhenDisabled(t *testing.T) {
	e, newCtx := newEventSchedulerTestEngine(t, eventscheduler.SchedulerDisabled)
	require.Equal(t, "DISABLED", queryEngineVariables(t, e, newCtx(), "SELECT @@global.event_scheduler")[0][0])
	requireEventSchedulerErrorCode(t, e, newCtx(), "SET GLOBAL event_scheduler = ON", mysql.EROptionPreventsStatement)
	requireEventSchedulerErrorCode(t, e, newCtx(), "SET GLOBAL event_scheduler = OFF", mysql.EROptionPreventsStatement)
	requireEventSchedulerErrorCode(t, e, newCtx(), "SET GLOBAL event_scheduler = DISABLED", mysql.ERWrongValueForVar)
	require.Equal(t, "DISABLED", queryEngineVariables(t, e, newCtx(), "SELECT @@global.event_scheduler")[0][0])
	require.Equal(t, eventscheduler.SchedulerDisabled, e.EventScheduler.Status())
}

// TestEventSchedulerVariableWithoutScheduler checks that an engine without an event scheduler accepts any value,
// including DISABLED, which integrators assign at startup before creating the scheduler.
func TestEventSchedulerVariableWithoutScheduler(t *testing.T) {
	e := New(analyzer.NewDefault(memory.NewDBProvider()), &Config{EngineVariables: variables.NewEngineVariables()})
	ctx := e.NewContext(context.Background())
	for _, val := range []string{"DISABLED", "OFF", "ON"} {
		queryEngineVariables(t, e, ctx, "SET GLOBAL event_scheduler = "+val)
		require.Equal(t, val, queryEngineVariables(t, e, ctx, "SELECT @@global.event_scheduler")[0][0])
	}
}
