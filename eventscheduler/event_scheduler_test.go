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
	"sync/atomic"
	"testing"
	"time"

	"github.com/stretchr/testify/require"

	"github.com/dolthub/go-mysql-server/memory"
	"github.com/dolthub/go-mysql-server/sql"
)

// newTestEventScheduler returns an EventScheduler with status OFF over |db|, polling every second, whose event runs
// increment |runs|.
func newTestEventScheduler(t *testing.T, db *quiescableEventDatabase, runs *atomic.Int32) *EventScheduler {
	bThreads := sql.NewBackgroundThreads()
	t.Cleanup(func() { bThreads.Shutdown() })
	newCtx := func() (*sql.Context, error) {
		return sql.NewContext(context.Background(), sql.WithSession(sql.NewBaseSession())), nil
	}
	runQuery := func(*sql.Context, string, string, string, string) error {
		runs.Add(1)
		return nil
	}
	ee := newEventExecutor(bThreads, newCtx, runQuery, 1)
	ee.catalog = singleDatabaseCatalog{db: db}
	es := &EventScheduler{status: SchedulerOff, executor: ee, ctxGetterFunc: newCtx}
	t.Cleanup(es.Close)
	return es
}

func (es *EventScheduler) executorStarted() bool {
	es.mu.Lock()
	defer es.mu.Unlock()
	return es.cancel != nil
}

func recurringEvent(name string, starts time.Time, every string) sql.EventDefinition {
	return sql.EventDefinition{
		Name:         name,
		EventBody:    "SELECT 1",
		Status:       sql.EventStatus_Enable.String(),
		Definer:      "`root`@`localhost`",
		CreatedAt:    starts,
		LastAltered:  starts,
		Starts:       starts,
		ExecuteEvery: every,
	}
}

func TestEventSchedulerSetStatus(t *testing.T) {
	db := &quiescableEventDatabase{Database: memory.NewDatabase("db"), loaded: make(chan struct{}, 1)}
	var runs atomic.Int32
	es := newTestEventScheduler(t, db, &runs)

	// An event stored while the scheduler is OFF runs once it is turned ON.
	db.setEvents(1, recurringEvent("every_second", time.Now().Add(-time.Hour), "1 SECOND"))
	time.Sleep(1200 * time.Millisecond)
	require.Zero(t, runs.Load())
	require.NoError(t, es.SetStatus(SchedulerOn))
	require.Eventually(t, func() bool { return runs.Load() >= 2 }, 5*time.Second, 10*time.Millisecond)

	// No event run starts once OFF returns.
	require.NoError(t, es.SetStatus(SchedulerOff))
	stopped := runs.Load()
	time.Sleep(2500 * time.Millisecond)
	require.Equal(t, stopped, runs.Load())

	// Setting the current status does nothing; DISABLED can't be set at runtime.
	require.NoError(t, es.SetStatus(SchedulerOff))
	require.True(t, sql.ErrInvalidSystemVariableValue.Is(es.SetStatus(SchedulerDisabled)))
	require.Equal(t, SchedulerOff, es.Status())

	require.NoError(t, es.SetStatus(SchedulerOn))
	require.Eventually(t, func() bool { return runs.Load() >= stopped+2 }, 5*time.Second, 10*time.Millisecond)
}

// TestEventSchedulerToggleDoesNotRunEventsEarly checks that turning the scheduler back on schedules events as a
// fresh load does, without running events whose next execution isn't due.
func TestEventSchedulerToggleDoesNotRunEventsEarly(t *testing.T) {
	db := &quiescableEventDatabase{Database: memory.NewDatabase("db"), loaded: make(chan struct{}, 1)}
	var runs atomic.Int32
	es := newTestEventScheduler(t, db, &runs)
	db.setEvents(1, recurringEvent("hourly", time.Now().Add(-time.Minute), "1 HOUR"))
	for i := 0; i < 3; i++ {
		require.NoError(t, es.SetStatus(SchedulerOn))
		require.Eventually(t, es.executorStarted, 5*time.Second, 10*time.Millisecond)
		time.Sleep(200 * time.Millisecond)
		require.NoError(t, es.SetStatus(SchedulerOff))
	}
	require.Zero(t, runs.Load())
}

func TestEventSchedulerToggleAndClose(t *testing.T) {
	db := &quiescableEventDatabase{Database: memory.NewDatabase("db"), loaded: make(chan struct{}, 1)}
	var runs atomic.Int32
	es := newTestEventScheduler(t, db, &runs)
	db.setEvents(1, recurringEvent("every_second", time.Now().Add(-time.Hour), "1 SECOND"))

	for i := 0; i < 100; i++ {
		require.NoError(t, es.SetStatus(SchedulerOn))
		require.NoError(t, es.SetStatus(SchedulerOff))
	}
	require.NoError(t, es.SetStatus(SchedulerOn))
	require.Eventually(t, es.executorStarted, 5*time.Second, 10*time.Millisecond)

	closed := make(chan struct{})
	go func() {
		es.Close()
		close(closed)
	}()
	select {
	case <-closed:
	case <-time.After(5 * time.Second):
		t.Fatal("Close did not return")
	}
	require.False(t, es.executorStarted())

	// A closed scheduler ignores status changes.
	require.NoError(t, es.SetStatus(SchedulerOn))
	require.Equal(t, SchedulerOff, es.Status())
	afterClose := runs.Load()
	time.Sleep(1500 * time.Millisecond)
	require.Equal(t, afterClose, runs.Load())
	require.False(t, es.executorStarted())
}

func TestEventSchedulerDisabledRejectsStatusChanges(t *testing.T) {
	db := &quiescableEventDatabase{Database: memory.NewDatabase("db"), loaded: make(chan struct{}, 1)}
	var runs atomic.Int32
	es := newTestEventScheduler(t, db, &runs)
	es.status = SchedulerDisabled
	require.True(t, sql.ErrEventSchedulerDisabled.Is(es.SetStatus(SchedulerOn)))
	require.True(t, sql.ErrEventSchedulerDisabled.Is(es.SetStatus(SchedulerOff)))
	require.True(t, sql.ErrInvalidSystemVariableValue.Is(es.SetStatus(SchedulerDisabled)))
	require.Equal(t, ErrEventSchedulerDisabled, es.TurnOnEventScheduler(nil))
	require.Equal(t, SchedulerDisabled, es.Status())
	es.Close()
	require.Equal(t, SchedulerDisabled, es.Status())
}
