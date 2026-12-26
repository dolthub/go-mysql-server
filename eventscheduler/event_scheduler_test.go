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
	"errors"
	"sync/atomic"
	"testing"
	"time"

	"github.com/stretchr/testify/require"

	"github.com/dolthub/go-mysql-server/memory"
	"github.com/dolthub/go-mysql-server/sql"
	"github.com/dolthub/go-mysql-server/sql/analyzer"
)

// hookedEventDatabase is a quiescableEventDatabase that calls |onGetEvents|, if set, before loading its events.
type hookedEventDatabase struct {
	*quiescableEventDatabase
	onGetEvents atomic.Pointer[func() error]
}

func (db *hookedEventDatabase) GetEvents(ctx *sql.Context) ([]sql.EventDefinition, interface{}, error) {
	if hook := db.onGetEvents.Load(); hook != nil {
		if err := (*hook)(); err != nil {
			return nil, nil, err
		}
	}
	return db.quiescableEventDatabase.GetEvents(ctx)
}

func newHookedEventDatabase() *hookedEventDatabase {
	return &hookedEventDatabase{
		quiescableEventDatabase: &quiescableEventDatabase{Database: memory.NewDatabase("db"), loaded: make(chan struct{}, 1)},
	}
}

// newTestEventScheduler returns an EventScheduler with status OFF over |db|, polling every second, whose event runs
// increment |runs|.
func newTestEventScheduler(t *testing.T, db sql.Database, runs *atomic.Int32) *EventScheduler {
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
	ee.setRunning(false)
	es := &EventScheduler{status: SchedulerOff, executor: ee, ctxGetterFunc: newCtx}
	t.Cleanup(es.Close)
	return es
}

func (es *EventScheduler) executorStarted() bool {
	es.mu.Lock()
	defer es.mu.Unlock()
	return es.cancel != nil
}

func (es *EventScheduler) reconcileRunning() bool {
	es.mu.Lock()
	defer es.mu.Unlock()
	return es.reconciling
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

// TestEventSchedulerRunsEventCreatedWhileStarting checks that an event created after the scheduler is turned ON, but
// before its executor has started, runs when it is created and stays scheduled.
func TestEventSchedulerRunsEventCreatedWhileStarting(t *testing.T) {
	db := newHookedEventDatabase()
	var runs atomic.Int32
	es := newTestEventScheduler(t, db, &runs)

	loading, finishLoad := make(chan struct{}), make(chan struct{})
	hook := func() error {
		close(loading)
		<-finishLoad
		db.onGetEvents.Store(nil)
		return nil
	}
	db.onGetEvents.Store(&hook)
	require.NoError(t, es.SetStatus(SchedulerOn))
	<-loading

	// The events are created while the executor is starting, in a transaction that hasn't committed.
	now := time.Now()
	once := recurringEvent("once", now, "")
	once.HasExecuteAt, once.ExecuteAt = true, now
	recurring := recurringEvent("every_second", now, "1 SECOND")
	ctx := sql.NewContext(context.Background(), sql.WithSession(sql.NewBaseSession()))
	es.AddEvent(ctx, db, once)
	es.AddEvent(ctx, db, recurring)
	started := es.executorStarted()
	// The previous executor can consume the wake for these events while it exits.
	<-es.executor.wake
	close(finishLoad)
	require.False(t, started)
	require.Eventually(t, func() bool { return runs.Load() == 2 }, 5*time.Second, 10*time.Millisecond)

	// The transaction commits after the starting scheduler has loaded events.
	require.Eventually(t, es.executorStarted, 5*time.Second, 10*time.Millisecond)
	recurring.LastExecuted = now
	db.setEvents(1, recurring)
	require.Eventually(t, func() bool { return runs.Load() >= 4 }, 5*time.Second, 10*time.Millisecond)
}

// TestEventSchedulerRetriesFailedLoad checks that events run after a load fails while the scheduler is turned back on,
// even though the stored events are unchanged since they were last loaded.
func TestEventSchedulerRetriesFailedLoad(t *testing.T) {
	for _, test := range []struct {
		name string
		// failOnce makes the next load fail, and returns whether it has.
		failOnce func(es *EventScheduler, db *hookedEventDatabase) func() bool
	}{
		{
			name: "GetEvents",
			failOnce: func(_ *EventScheduler, db *hookedEventDatabase) func() bool {
				hook := func() error {
					db.onGetEvents.Store(nil)
					return errors.New("transient error")
				}
				db.onGetEvents.Store(&hook)
				return func() bool { return db.onGetEvents.Load() == nil }
			},
		},
		{
			name: "context",
			failOnce: func(es *EventScheduler, _ *hookedEventDatabase) func() bool {
				var failed atomic.Bool
				newCtx := es.ctxGetterFunc
				es.ctxGetterFunc = func() (*sql.Context, error) {
					if failed.CompareAndSwap(false, true) {
						return nil, errors.New("transient error")
					}
					return newCtx()
				}
				return failed.Load
			},
		},
	} {
		t.Run(test.name, func(t *testing.T) {
			db := newHookedEventDatabase()
			var runs atomic.Int32
			es := newTestEventScheduler(t, db, &runs)
			db.setEvents(1, recurringEvent("every_second", time.Now().Add(-time.Hour), "1 SECOND"))
			require.NoError(t, es.SetStatus(SchedulerOn))
			require.Eventually(t, func() bool { return runs.Load() >= 1 }, 5*time.Second, 10*time.Millisecond)
			require.NoError(t, es.SetStatus(SchedulerOff))
			es.wg.Wait()
			stopped := runs.Load()

			failed := test.failOnce(es, db)
			require.NoError(t, es.SetStatus(SchedulerOn))
			require.Eventually(t, failed, 5*time.Second, 10*time.Millisecond)
			require.Eventually(t, func() bool { return runs.Load() >= stopped+2 }, 5*time.Second, 10*time.Millisecond)
		})
	}
}

// TestEventSchedulerRestartsAfterLoadPanics checks that a panic while the scheduler is starting doesn't prevent it from
// being turned off and back on.
func TestEventSchedulerRestartsAfterLoadPanics(t *testing.T) {
	db := newHookedEventDatabase()
	var runs atomic.Int32
	es := newTestEventScheduler(t, db, &runs)
	db.setEvents(1, recurringEvent("every_second", time.Now().Add(-time.Hour), "1 SECOND"))

	hook := func() error {
		db.onGetEvents.Store(nil)
		panic("boom")
	}
	db.onGetEvents.Store(&hook)
	require.NoError(t, es.SetStatus(SchedulerOn))
	require.Eventually(t, func() bool { return !es.reconcileRunning() }, 5*time.Second, 10*time.Millisecond)
	require.False(t, es.executorStarted())

	require.NoError(t, es.SetStatus(SchedulerOff))
	require.NoError(t, es.SetStatus(SchedulerOn))
	require.Eventually(t, func() bool { return runs.Load() >= 1 }, 5*time.Second, 10*time.Millisecond)
}

// TestEventSchedulerSuspend checks that a suspended scheduler runs no events whatever its status, without changing its
// status, and that resuming it runs events again if its status is ON.
func TestEventSchedulerSuspend(t *testing.T) {
	db := &quiescableEventDatabase{Database: memory.NewDatabase("db"), loaded: make(chan struct{}, 1)}
	var runs atomic.Int32
	es := newTestEventScheduler(t, db, &runs)
	db.setEvents(1, recurringEvent("every_second", time.Now().Add(-time.Hour), "1 SECOND"))
	require.NoError(t, es.SetStatus(SchedulerOn))
	require.Eventually(t, func() bool { return runs.Load() >= 2 }, 5*time.Second, 10*time.Millisecond)

	// No event run starts once SetSuspended returns.
	es.SetSuspended(true)
	require.Equal(t, SchedulerOn, es.Status())
	require.False(t, es.executorStarted())
	stopped := runs.Load()

	// While suspended, status changes are recorded but start nothing, and a new event that is due immediately doesn't
	// run.
	require.NoError(t, es.SetStatus(SchedulerOff))
	require.NoError(t, es.SetStatus(SchedulerOn))
	require.Equal(t, SchedulerOn, es.Status())
	now := time.Now()
	once := recurringEvent("once", now, "")
	once.HasExecuteAt, once.ExecuteAt = true, now
	es.AddEvent(sql.NewContext(context.Background(), sql.WithSession(sql.NewBaseSession())), db, once)
	time.Sleep(2500 * time.Millisecond)
	require.Equal(t, stopped, runs.Load())
	require.False(t, es.executorStarted())

	es.SetSuspended(false)
	require.Eventually(t, func() bool { return runs.Load() >= stopped+2 }, 5*time.Second, 10*time.Millisecond)

	// Resuming a scheduler whose status is OFF starts nothing; turning it ON then does.
	es.SetSuspended(true)
	require.NoError(t, es.SetStatus(SchedulerOff))
	es.SetSuspended(false)
	stopped = runs.Load()
	time.Sleep(1500 * time.Millisecond)
	require.Equal(t, stopped, runs.Load())
	require.False(t, es.executorStarted())
	require.NoError(t, es.SetStatus(SchedulerOn))
	require.Eventually(t, func() bool { return runs.Load() >= stopped+2 }, 5*time.Second, 10*time.Millisecond)
}

// TestInitEventSchedulerSuspended checks that a scheduler created suspended doesn't load events until it is resumed.
func TestInitEventSchedulerSuspended(t *testing.T) {
	db := newHookedEventDatabase()
	db.setEvents(1, recurringEvent("every_second", time.Now().Add(-time.Hour), "1 SECOND"))
	var loads atomic.Int32
	hook := func() error {
		loads.Add(1)
		return nil
	}
	db.onGetEvents.Store(&hook)

	bThreads := sql.NewBackgroundThreads()
	t.Cleanup(func() { bThreads.Shutdown() })
	newCtx := func() (*sql.Context, error) {
		return sql.NewContext(context.Background(), sql.WithSession(sql.NewBaseSession())), nil
	}
	var runs atomic.Int32
	runQuery := func(*sql.Context, string, string, string, string) error {
		runs.Add(1)
		return nil
	}
	es, err := InitEventScheduler(analyzer.NewDefault(memory.NewDBProvider(db)), bThreads, newCtx, SchedulerOn, runQuery, 1, WithSuspended())
	require.NoError(t, err)
	t.Cleanup(es.Close)

	time.Sleep(1500 * time.Millisecond)
	require.Zero(t, loads.Load())
	require.Zero(t, runs.Load())
	require.False(t, es.executorStarted())
	require.Equal(t, SchedulerOn, es.Status())

	es.SetSuspended(false)
	require.Eventually(t, func() bool { return runs.Load() >= 2 }, 5*time.Second, 10*time.Millisecond)
	require.NotZero(t, loads.Load())
}
