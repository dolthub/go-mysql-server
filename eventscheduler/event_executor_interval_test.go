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

package eventscheduler

import (
	"context"
	"sync"
	"testing"
	"time"

	"github.com/stretchr/testify/require"

	"github.com/dolthub/go-mysql-server/memory"
	"github.com/dolthub/go-mysql-server/sql"
)

// TestEventExecutorRunsRecurringEventOncePerInterval verifies that a recurring event runs once per interval: never
// twice for the same scheduled time, however the executor's wake-up latency varies between runs.
func TestEventExecutorRunsRecurringEventOncePerInterval(t *testing.T) {
	db := &quiescableEventDatabase{
		Database: memory.NewDatabase("db"),
		loaded:   make(chan struct{}, 1),
	}
	newCtx := func() (*sql.Context, error) {
		return sql.NewContext(context.Background(), sql.WithSession(sql.NewBaseSession())), nil
	}
	var mu sync.Mutex
	var runs []time.Time
	runQuery := func(*sql.Context, string, string, string, string) error {
		mu.Lock()
		defer mu.Unlock()
		runs = append(runs, time.Now())
		return nil
	}
	bThreads := sql.NewBackgroundThreads()
	defer bThreads.Shutdown()
	ee := newEventExecutor(bThreads, newCtx, runQuery, 30)
	ee.catalog = singleDatabaseCatalog{db: db}

	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()
	go ee.start(ctx)

	now := time.Now()
	event := sql.EventDefinition{
		Name:         "event1",
		EventBody:    "SELECT 1",
		Status:       sql.EventStatus_Enable.String(),
		Definer:      "`root`@`localhost`",
		CreatedAt:    now,
		LastAltered:  now,
		Starts:       now.Add(-time.Hour),
		ExecuteEvery: "1 SECOND",
	}
	db.setEvents(0, event)
	sqlCtx, err := newCtx()
	require.NoError(t, err)
	ee.addEvent(sqlCtx, db, event)
	ee.notify()

	const window = 6 * time.Second
	time.Sleep(window)
	cancel()

	mu.Lock()
	defer mu.Unlock()
	require.NotEmpty(t, runs)
	require.LessOrEqual(t, len(runs), int(window/time.Second)+2, "runs: %v", runs)
	for i := 1; i < len(runs); i++ {
		require.Greater(t, runs[i].Sub(runs[i-1]), 500*time.Millisecond, "runs %d and %d of %v", i-1, i, runs)
	}
}

// TestUpdateEventAfterExecutionSchedulesFromThisExecution verifies that the next run of a recurring event is a full
// interval after the run that just happened, even when that run came less than an interval after the previous one.
func TestUpdateEventAfterExecutionSchedulesFromThisExecution(t *testing.T) {
	db := &quiescableEventDatabase{Database: memory.NewDatabase("db"), loaded: make(chan struct{}, 1)}
	ctx := sql.NewContext(context.Background(), sql.WithSession(sql.NewBaseSession()))
	now := time.Now()
	ev := &enabledEvent{edb: db, event: sql.EventDefinition{
		Name:         "event1",
		Status:       sql.EventStatus_Enable.String(),
		Definer:      "`root`@`localhost`",
		Starts:       now.Add(-time.Hour),
		LastExecuted: now.Add(-999 * time.Millisecond), // the previous run woke 1ms later than this one
		ExecuteEvery: "1 SECOND",
	}}
	db.setEvents(0, ev.event)
	ended, err := ev.updateEventAfterExecution(ctx, db, now)
	require.NoError(t, err)
	require.False(t, ended)
	require.False(t, ev.nextExecutionAt.Before(now.Add(time.Second)), "next run %v is %v after this run", ev.nextExecutionAt, ev.nextExecutionAt.Sub(now))
}
