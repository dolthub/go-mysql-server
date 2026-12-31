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

// quiescableEventDatabase is an EventDatabase whose stored events and reload token are set directly by the test, the
// way an integrator's stored events change when a transaction commits.
type quiescableEventDatabase struct {
	*memory.Database
	mu     sync.Mutex
	events []sql.EventDefinition
	token  int
	// loaded receives a value each time the events are loaded.
	loaded chan struct{}
	// checked, if set, receives a value each time the executor checks whether the events need to be reloaded.
	checked chan struct{}
}

var _ sql.QuiescableEventDatabase = (*quiescableEventDatabase)(nil)

func (db *quiescableEventDatabase) setEvents(token int, events ...sql.EventDefinition) {
	db.mu.Lock()
	defer db.mu.Unlock()
	db.events = events
	db.token = token
}

func (db *quiescableEventDatabase) GetEvents(*sql.Context) ([]sql.EventDefinition, interface{}, error) {
	db.mu.Lock()
	defer db.mu.Unlock()
	select {
	case db.loaded <- struct{}{}:
	default:
	}
	return append([]sql.EventDefinition(nil), db.events...), db.token, nil
}

func (db *quiescableEventDatabase) NeedsToReloadEvents(_ *sql.Context, token interface{}) (bool, error) {
	db.mu.Lock()
	defer db.mu.Unlock()
	loadedToken, _ := token.(int)
	needsToReload := loadedToken != db.token
	// Signal while holding the lock, so the test can't change the stored events until this check has returned.
	select {
	case db.checked <- struct{}{}:
	default:
	}
	return needsToReload, nil
}

func (db *quiescableEventDatabase) UpdateEvent(_ *sql.Context, originalName string, ed sql.EventDefinition) (bool, error) {
	db.mu.Lock()
	defer db.mu.Unlock()
	for i := range db.events {
		if db.events[i].Name == originalName {
			db.events[i] = ed
		}
	}
	return ed.Status == sql.EventStatus_Enable.String(), nil
}

func (db *quiescableEventDatabase) UpdateLastExecuted(*sql.Context, string, time.Time) error {
	return nil
}

func (db *quiescableEventDatabase) QuiescableEvents() bool {
	return true
}

// singleDatabaseCatalog is a catalog of a single database, which is all the event executor needs from it.
type singleDatabaseCatalog struct {
	sql.Catalog
	db sql.Database
}

func (c singleDatabaseCatalog) AllDatabases(*sql.Context) []sql.Database {
	return []sql.Database{c.db}
}

// TestEventExecutorLoadsEventEnabledBeforeCommit verifies that a quiesced event executor runs an event that is enabled
// through the EventScheduler, even when the executor reloads events before the transaction enabling it commits.
func TestEventExecutorLoadsEventEnabledBeforeCommit(t *testing.T) {
	db := &quiescableEventDatabase{
		Database: memory.NewDatabase("db"),
		loaded:   make(chan struct{}, 1),
	}
	newCtx := func() (*sql.Context, error) {
		return sql.NewContext(context.Background(), sql.WithSession(sql.NewBaseSession())), nil
	}
	executed := make(chan struct{}, 1)
	runQuery := func(*sql.Context, string, string, string, string) error {
		select {
		case executed <- struct{}{}:
		default:
		}
		return nil
	}
	bThreads := sql.NewBackgroundThreads()
	defer bThreads.Shutdown()
	ee := newEventExecutor(bThreads, newCtx, runQuery, 1)
	ee.catalog = singleDatabaseCatalog{db: db}

	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()
	go ee.start(ctx)

	now := time.Now()
	event := sql.EventDefinition{
		Name:         "event1",
		EventBody:    "SELECT 1",
		Status:       sql.EventStatus_Disable.String(),
		Definer:      "`root`@`localhost`",
		CreatedAt:    now,
		LastAltered:  now,
		Starts:       now.Add(-time.Hour),
		ExecuteEvery: "1 SECOND",
	}
	enabled := event
	enabled.Status = sql.EventStatus_Enable.String()

	// Enable the event through the executor as EventScheduler.UpdateEvent does, while the stored event is still
	// disabled because the transaction enabling it hasn't committed.
	db.setEvents(1, event)
	sqlCtx, err := newCtx()
	require.NoError(t, err)
	ee.updateEvent(sqlCtx, db, event.Name, enabled)
	ee.notify()

	select {
	case <-db.loaded:
	case <-time.After(5 * time.Second):
		t.Fatal("the event executor did not reload events after it was notified")
	}

	// The transaction commits, which changes the stored event without notifying the executor.
	db.setEvents(2, enabled)

	select {
	case <-executed:
	case <-time.After(5 * time.Second):
		t.Fatal("the enabled event was never executed")
	}
}

// TestEventExecutorLoadsEventEnabledAfterNextPoll verifies that a quiesced event executor runs an event that is enabled
// through the EventScheduler when the transaction enabling it commits after the executor's next poll. A top-level
// ALTER EVENT commits when its statement ends, but one run from a stored procedure commits with the CALL's transaction,
// which with autocommit off is whenever the client commits. The executor reloads events when it is woken and polls once
// more, and both times it sees the event as it was before the transaction.
func TestEventExecutorLoadsEventEnabledAfterNextPoll(t *testing.T) {
	db := &quiescableEventDatabase{
		Database: memory.NewDatabase("db"),
		loaded:   make(chan struct{}, 1),
		checked:  make(chan struct{}, 1),
	}
	newCtx := func() (*sql.Context, error) {
		return sql.NewContext(context.Background(), sql.WithSession(sql.NewBaseSession())), nil
	}
	executed := make(chan struct{}, 1)
	runQuery := func(*sql.Context, string, string, string, string) error {
		select {
		case executed <- struct{}{}:
		default:
		}
		return nil
	}
	bThreads := sql.NewBackgroundThreads()
	defer bThreads.Shutdown()
	ee := newEventExecutor(bThreads, newCtx, runQuery, 1)
	ee.catalog = singleDatabaseCatalog{db: db}

	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()
	go ee.start(ctx)

	now := time.Now()
	event := sql.EventDefinition{
		Name:         "event1",
		EventBody:    "SELECT 1",
		Status:       sql.EventStatus_Disable.String(),
		Definer:      "`root`@`localhost`",
		CreatedAt:    now,
		LastAltered:  now,
		Starts:       now.Add(-time.Hour),
		ExecuteEvery: "1 SECOND",
	}
	enabled := event
	enabled.Status = sql.EventStatus_Enable.String()

	// Enable the event through the executor as EventScheduler.UpdateEvent does, while the stored event is still
	// disabled because the transaction enabling it hasn't committed.
	db.setEvents(1, event)
	sqlCtx, err := newCtx()
	require.NoError(t, err)
	ee.updateEvent(sqlCtx, db, event.Name, enabled)
	ee.notify()

	select {
	case <-db.loaded:
	case <-time.After(5 * time.Second):
		t.Fatal("the event executor did not reload events after it was notified")
	}

	// Discard the check that led to the reload, then wait for the executor's next poll, which still runs before the
	// transaction commits.
	select {
	case <-db.checked:
	default:
	}
	select {
	case <-db.checked:
	case <-time.After(5 * time.Second):
		t.Fatal("the event executor did not poll again after reloading events")
	}

	// The transaction commits, which changes the stored event without notifying the executor.
	db.setEvents(2, enabled)

	select {
	case <-executed:
	case <-time.After(5 * time.Second):
		t.Fatal("the enabled event was never executed")
	}
}

// TestEventExecutorRunsEventsWhenDue verifies that the event executor runs an event when it is due, even when the
// event recurs more often than the executor polls for event changes.
func TestEventExecutorRunsEventsWhenDue(t *testing.T) {
	db := &quiescableEventDatabase{
		Database: memory.NewDatabase("db"),
		loaded:   make(chan struct{}, 1),
	}
	newCtx := func() (*sql.Context, error) {
		return sql.NewContext(context.Background(), sql.WithSession(sql.NewBaseSession())), nil
	}
	executed := make(chan struct{}, 10)
	runQuery := func(*sql.Context, string, string, string, string) error {
		select {
		case executed <- struct{}{}:
		default:
		}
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

	// The event is due every second, so it runs twice well before the executor's next 30 second poll.
	deadline := time.After(5 * time.Second)
	for i := 0; i < 2; i++ {
		select {
		case <-executed:
		case <-deadline:
			t.Fatalf("the event ran %d times, expected it to run twice", i)
		}
	}
}

// TestEventSchedulerRunsEveryEventOnCreation verifies that the event executor runs the moment it is created.
func TestEventSchedulerRunsEveryEventOnCreation(t *testing.T) {
	db := &quiescableEventDatabase{
		Database: memory.NewDatabase("db"),
		loaded:   make(chan struct{}, 1),
	}
	newCtx := func() (*sql.Context, error) {
		return sql.NewContext(context.Background(), sql.WithSession(sql.NewBaseSession())), nil
	}
	executed := make(chan struct{}, 10)
	runQuery := func(*sql.Context, string, string, string, string) error {
		select {
		case executed <- struct{}{}:
		default:
		}
		return nil
	}
	bThreads := sql.NewBackgroundThreads()
	defer bThreads.Shutdown()
	ee := newEventExecutor(bThreads, newCtx, runQuery, 30)
	ee.catalog = singleDatabaseCatalog{db: db}

	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()
	go ee.start(ctx)

	now := time.Now().Truncate(time.Second)
	event := sql.EventDefinition{
		Name:         "event1",
		EventBody:    "SELECT 1",
		Status:       sql.EventStatus_Enable.String(),
		Definer:      "`root`@`localhost`",
		CreatedAt:    now,
		LastAltered:  now,
		Starts:       now,
		ExecuteEvery: "1 HOUR",
	}
	db.setEvents(0, event)
	sqlCtx, err := newCtx()
	require.NoError(t, err)
	ee.addEvent(sqlCtx, db, event)
	ee.notify()

	select {
	case <-executed:
	case <-time.After(5 * time.Second):
		t.Fatal("the enabled event was never executed")
	}
}

// TestEventSchedulerKeepsFutureAtEvent verifies that the event executor runs the moment it is created.
func TestEventSchedulerKeepsFutureAtEvent(t *testing.T) {
	db := &quiescableEventDatabase{
		Database: memory.NewDatabase("db"),
		loaded:   make(chan struct{}, 1),
	}
	newCtx := func() (*sql.Context, error) {
		return sql.NewContext(context.Background(), sql.WithSession(sql.NewBaseSession())), nil
	}
	executed := make(chan struct{}, 10)
	runQuery := func(*sql.Context, string, string, string, string) error {
		select {
		case executed <- struct{}{}:
		default:
		}
		return nil
	}
	bThreads := sql.NewBackgroundThreads()
	defer bThreads.Shutdown()
	ee := newEventExecutor(bThreads, newCtx, runQuery, 30)
	ee.catalog = singleDatabaseCatalog{db: db}

	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()
	go ee.start(ctx)

	now := time.Now().Truncate(time.Second)
	event := sql.EventDefinition{
		Name:         "event1",
		EventBody:    "SELECT 1",
		Status:       sql.EventStatus_Enable.String(),
		Definer:      "`root`@`localhost`",
		CreatedAt:    now,
		LastAltered:  now,
		HasExecuteAt: true,
		ExecuteAt:    now.Add(time.Hour),
	}
	db.setEvents(0, event)
	sqlCtx, err := newCtx()
	require.NoError(t, err)
	ee.addEvent(sqlCtx, db, event)
	ee.notify()

	time.Sleep(3 * time.Second)
	require.Equal(t, ee.list.len(), 1)
	runningEvent := ee.list.peek()
	if runningEvent.event.Status != sql.EventStatus_Enable.String() {
		t.Fatalf("the event was not enabled, got %s", event.Status)
	}
}

// TestEventExecutorRunUsesCopyOfEvent verifies that an event's run doesn't read the event while the executor updates
// it after starting the run, as it does when a one-time ON COMPLETION PRESERVE event ends.
func TestEventExecutorRunUsesCopyOfEvent(t *testing.T) {
	db := &quiescableEventDatabase{
		Database: memory.NewDatabase("db"),
		loaded:   make(chan struct{}, 1),
	}
	// The run gets its context after a delay, so the executor updates the event while the run is starting.
	newCtx := func() (*sql.Context, error) {
		time.Sleep(50 * time.Millisecond)
		return sql.NewContext(context.Background(), sql.WithSession(sql.NewBaseSession())), nil
	}
	statements := make(chan string, 1)
	runQuery := func(_ *sql.Context, _ string, stmt string, _ string, _ string) error {
		statements <- stmt
		return nil
	}
	bThreads := sql.NewBackgroundThreads()
	defer bThreads.Shutdown()
	ee := newEventExecutor(bThreads, newCtx, runQuery, 30)

	now := time.Now()
	event := sql.EventDefinition{
		Name:                 "event1",
		EventBody:            "SELECT 1",
		Status:               sql.EventStatus_Enable.String(),
		Definer:              "`root`@`localhost`",
		CreatedAt:            now,
		LastAltered:          now,
		HasExecuteAt:         true,
		ExecuteAt:            now,
		OnCompletionPreserve: true,
	}
	db.setEvents(0, event)
	ctx := sql.NewContext(context.Background(), sql.WithSession(sql.NewBaseSession()))
	enabled, created, err := newEnabledEvent(ctx, db, event, now.Add(-time.Second))
	require.NoError(t, err)
	require.True(t, created)

	require.NoError(t, ee.executeEventAndUpdateList(ctx, enabled, now))
	require.Equal(t, sql.EventStatus_Disable.String(), enabled.event.Status)
	select {
	case stmt := <-statements:
		require.Contains(t, stmt, "DO SELECT 1")
	case <-time.After(5 * time.Second):
		t.Fatal("the event didn't run")
	}
}
