// Copyright 2023 Dolthub, Inc.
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
	"fmt"
	"sync"

	"github.com/sirupsen/logrus"

	"github.com/dolthub/go-mysql-server/errguard"
	"github.com/dolthub/go-mysql-server/sql"
	"github.com/dolthub/go-mysql-server/sql/analyzer"
	"github.com/dolthub/go-mysql-server/sql/mysql_db"
)

// ErrEventSchedulerDisabled is returned when user tries to set `event_scheduler` global system variable to ON or OFF
// when the server started with either `--event-scheduler=DISABLED` or `--skip-grant-tables` configuration.
var ErrEventSchedulerDisabled = sql.ErrEventSchedulerDisabled.New()

// SchedulerStatus can be one of 'ON', 'OFF' or 'DISABLED'
// If --event-scheduler configuration variable is set to 'DISABLED'
// at the start of the server, it cannot be updated during runtime.
// If not defined, it defaults to 'ON', and it can be updated to 'OFF'
// during runtime.
// If --skip-grant-tables configuration flag is used, it defaults
// to 'DISABLED'.
type SchedulerStatus string

const (
	SchedulerOn       SchedulerStatus = "ON"
	SchedulerOff      SchedulerStatus = "OFF"
	SchedulerDisabled SchedulerStatus = "DISABLED"
)

// eventSchedulerSuperUserName is the name of the locked superuser that the event scheduler
// creates and uses to ensure it has access to read events from all databases.
const eventSchedulerSuperUserName = "event_scheduler"

var _ sql.EventScheduler = (*EventScheduler)(nil)

// EventScheduler is responsible for SQL events execution.
//
// The scheduler's status follows the `event_scheduler` system variable at runtime (see SetStatus). Events run only while
// the status is ON and the integrator hasn't suspended the scheduler (see SetSuspended). Turning it OFF stops
// the executor before SetStatus returns, so no new event run starts afterwards; event bodies already running finish in
// the background. Turning it ON starts a goroutine that waits for any previous executor to exit, reloads all events and
// starts a new executor, so SetStatus never blocks on event execution. Events created in the meantime that are due
// immediately run right away. If loading events fails, the new executor retries until it succeeds.
type EventScheduler struct {
	executor      *eventExecutor
	ctxGetterFunc func() (*sql.Context, error)
	// wg tracks the executor goroutine.
	wg sync.WaitGroup
	// reconcileWg tracks the goroutine that starts the executor after SetStatus(ON).
	reconcileWg sync.WaitGroup

	// mu guards the fields below.
	mu     sync.Mutex
	status SchedulerStatus
	// cancel stops the executor goroutine; it is nil when no executor is running or one has already been told to stop.
	cancel context.CancelFunc
	// reconciling is true while the reconcile goroutine is running.
	reconciling bool
	// closed is set by Close; a closed scheduler ignores status changes.
	closed bool
	// suspended is set by the integrator with SetSuspended. It stops events from running whatever the status is.
	suspended bool
}

// Option configures an EventScheduler created by InitEventScheduler.
type Option func(*EventScheduler)

// WithSuspended creates the EventScheduler suspended, as SetSuspended(true) does, so that it doesn't load or run any
// events until it is resumed.
func WithSuspended() Option {
	return func(es *EventScheduler) {
		es.suspended = true
	}
}

// InitEventScheduler is called at the start of the server. This function returns EventScheduler object
// creating eventExecutor with empty events list. The enabled events will be loaded into the eventExecutor
// if the EventScheduler status is 'ON'. The runQueryFunc is used to run an event definition during
// event execution. If the |period| parameter is 1 or greater, then that value will be used as the period
// (in seconds) at which the event scheduler will wake up and see if events need to be executed.
func InitEventScheduler(
	a *analyzer.Analyzer,
	bgt *sql.BackgroundThreads,
	getSqlCtxFunc func() (*sql.Context, error),
	status SchedulerStatus,
	runQueryFunc func(ctx *sql.Context, dbName, query, username, address string) error,
	period int,
	opts ...Option,
) (*EventScheduler, error) {
	var es = &EventScheduler{
		status:        status,
		executor:      newEventExecutor(bgt, getSqlCtxFunc, runQueryFunc, period),
		ctxGetterFunc: getSqlCtxFunc,
	}
	for _, opt := range opts {
		opt(es)
	}
	es.executor.catalog = a.Catalog
	es.executor.setRunning(es.shouldRunLocked())

	// Ensure the event_scheduler superuser exists so that the event scheduler can read
	// events from all databases.
	initializeEventSchedulerSuperUser(a.Catalog.MySQLDb)

	// If events should run, then load enabled
	// events and start executing events on schedule.
	if es.shouldRunLocked() {
		if err := es.loadEvents(); err != nil {
			return nil, err
		}
		es.mu.Lock()
		es.startExecutorLocked()
		es.mu.Unlock()
	}

	return es, nil
}

func beginTx(ctx *sql.Context) error {
	if ts, ok := ctx.Session.(sql.TransactionSession); ok {
		tr, err := ts.StartTransaction(ctx, sql.ReadWrite)
		if err != nil {
			return err
		}
		ts.SetTransaction(tr)
	}
	return nil
}

func commitTx(ctx *sql.Context) error {
	if ts, ok := ctx.Session.(sql.TransactionSession); ok {
		defer ts.SetTransaction(nil)
		return ts.CommitTransaction(ctx, ts.GetTransaction())
	}
	return nil
}

func rollbackTx(ctx *sql.Context) error {
	if ts, ok := ctx.Session.(sql.TransactionSession); ok {
		defer ts.SetTransaction(nil)
		return ts.Rollback(ctx, ts.GetTransaction())
	}
	return nil
}

// initializeEventSchedulerSuperUser ensures the event_scheduler superuser exists (as a locked
// account that cannot be directly used to log in) so that the event scheduler can read events
// from all databases.
func initializeEventSchedulerSuperUser(mySQLDb *mysql_db.MySQLDb) {
	// TODO: Creating a superuser for the event_scheduler causes the mysqldb to be marked as
	//       enabled, which enables privileges checking for all resources. We want privileges
	//       enabled only when running in a sql-server context, but currently creating any
	//       engine starts up the event system, so we reset the mysqldb enabled status after
	//       we create the event scheduler super user. To clean this up, we can look into
	//       moving the event system initialization, or possibly just switch to enabling the
	//       privilege system as part of server startup.
	wasEnabled := mySQLDb.Enabled()
	defer mySQLDb.SetEnabled(wasEnabled)

	ed := mySQLDb.Editor()
	defer ed.Close()
	mySQLDb.AddLockedSuperUser(ed, eventSchedulerSuperUserName, "localhost", "")
}

// Close closes the EventScheduler. It waits for the executor to stop; event bodies that are already running are not
// waited for. A closed EventScheduler ignores later status changes.
func (es *EventScheduler) Close() {
	if es == nil {
		return
	}
	es.mu.Lock()
	es.closed = true
	if es.status != SchedulerDisabled {
		es.status = SchedulerOff
	}
	es.stopExecutorLocked()
	es.mu.Unlock()
	es.reconcileWg.Wait()
	es.wg.Wait()
}

// Status returns the current status of the EventScheduler.
func (es *EventScheduler) Status() SchedulerStatus {
	if es == nil {
		return SchedulerOff
	}
	es.mu.Lock()
	defer es.mu.Unlock()
	return es.status
}

// isRunning returns whether events may run: the status is ON and the EventScheduler isn't suspended or closed.
func (es *EventScheduler) isRunning() bool {
	es.mu.Lock()
	defer es.mu.Unlock()
	return es.shouldRunLocked()
}

// shouldRunLocked returns whether events may run: the status is ON and the EventScheduler isn't suspended or closed.
// es.mu must be held, unless the EventScheduler is still being created.
func (es *EventScheduler) shouldRunLocked() bool {
	return !es.closed && !es.suspended && es.status == SchedulerOn
}

// SetStatus changes the EventScheduler's status at runtime, as `SET GLOBAL event_scheduler` does. It does not block on
// event execution:
//   - OFF stops the executor before returning, so no new event run starts afterwards. Event bodies already running
//     finish in the background.
//   - ON returns immediately; the executor is started in the background once any previous executor has exited, after
//     reloading all events.
//
// DISABLED can only be set at startup: setting it returns ErrInvalidSystemVariableValue, and setting ON or OFF on a
// DISABLED scheduler returns ErrEventSchedulerDisabled. Setting the current status, or any status after Close, does
// nothing.
func (es *EventScheduler) SetStatus(status SchedulerStatus) error {
	if es == nil {
		return nil
	}
	es.mu.Lock()
	defer es.mu.Unlock()
	if es.closed {
		return nil
	}
	if status == SchedulerDisabled {
		return sql.ErrInvalidSystemVariableValue.New("event_scheduler", status)
	}
	if es.status == SchedulerDisabled {
		return sql.ErrEventSchedulerDisabled.New()
	}
	switch status {
	case SchedulerOn, SchedulerOff:
	default:
		return sql.ErrInvalidSystemVariableValue.New("event_scheduler", status)
	}
	if es.status == status {
		return nil
	}
	es.status = status
	es.updateLifecycleLocked()
	return nil
}

// SetSuspended suspends or resumes the EventScheduler without changing its status, for an integrator that must keep
// events from running for a while, such as while the server is a read-only replica. It does not block on event
// execution:
//   - Suspending stops the executor before returning, so no new event run starts afterwards, as setting the status to
//     OFF does. While suspended, no events are loaded, and setting the status only records it.
//   - Resuming an EventScheduler whose status is ON reloads all events and starts the executor in the background, as
//     setting the status to ON does.
//
// Suspending or resuming a closed EventScheduler does nothing.
func (es *EventScheduler) SetSuspended(suspended bool) {
	if es == nil {
		return
	}
	es.mu.Lock()
	defer es.mu.Unlock()
	if es.closed || es.suspended == suspended {
		return
	}
	es.suspended = suspended
	es.updateLifecycleLocked()
}

// updateLifecycleLocked starts or stops the executor after the status or suspension changed, so that it runs only while events
// should run. es.mu must be held.
func (es *EventScheduler) updateLifecycleLocked() {
	if !es.shouldRunLocked() {
		es.stopExecutorLocked()
		return
	}
	// Runs may start before the executor does, so that an event created in between isn't skipped.
	es.executor.setRunning(true)
	if !es.reconciling {
		es.reconciling = true
		es.reconcileWg.Go(es.reconcile)
	}
}

// reconcile starts the executor if events should run, after waiting for any previous executor to exit. Only one
// reconcile goroutine runs at a time.
func (es *EventScheduler) reconcile() {
	// A recovered panic here leaves the scheduler's status as ON without an executor, so stored events don't run until
	// it is turned off and back on again.
	defer errguard.RecoverAndLog("event scheduler start")
	panicked := true
	defer func() {
		if panicked {
			es.mu.Lock()
			defer es.mu.Unlock()
			es.reconciling = false
		}
	}()
	es.startExecutorWhileOn()
	panicked = false
}

// startExecutorWhileOn does the work of reconcile. When it returns, it has set reconciling to false.
func (es *EventScheduler) startExecutorWhileOn() {
	for {
		// Only reconcile starts an executor after initialization, so none can start while it waits here.
		es.wg.Wait()
		if !es.stillOn() {
			return
		}
		if err := es.loadEvents(); err != nil {
			logrus.Errorf("unable to load events when starting the event scheduler, will retry: %s", err)
		}
		es.mu.Lock()
		if !es.shouldRunLocked() {
			es.mu.Unlock()
			es.executor.clear()
			continue
		}
		es.startExecutorLocked()
		es.reconciling = false
		es.mu.Unlock()
		// An event change made since the status was set to ON may have been missed by the load, because its transaction
		// hadn't committed, and its wake may have been consumed by the previous executor.
		es.executor.notify()
		return
	}
}

// stillOn returns whether reconcile should keep going. If not, it marks reconcile as finished in the same critical
// section, so a concurrent SetStatus(ON) starts a new reconcile.
func (es *EventScheduler) stillOn() bool {
	es.mu.Lock()
	defer es.mu.Unlock()
	if !es.shouldRunLocked() {
		es.reconciling = false
		return false
	}
	return true
}

// TurnOnEventScheduler sets the EventScheduler's status to ON.
//
// Deprecated: use SetStatus.
func (es *EventScheduler) TurnOnEventScheduler(*analyzer.Analyzer) error {
	if es.Status() == SchedulerDisabled {
		return ErrEventSchedulerDisabled
	}
	return es.SetStatus(SchedulerOn)
}

// TurnOffEventScheduler sets the EventScheduler's status to OFF.
//
// Deprecated: use SetStatus.
func (es *EventScheduler) TurnOffEventScheduler() error {
	if es.Status() == SchedulerDisabled {
		return ErrEventSchedulerDisabled
	}
	return es.SetStatus(SchedulerOff)
}

// loadEvents evaluates all events in all databases and loads the enabled events with a valid schedule into the
// eventExecutor. If it can't load them, the executor retries once it is started. A failure to load from a database is
// only logged, so that it doesn't prevent the server from starting.
func (es *EventScheduler) loadEvents() error {
	es.executor.reloadPending = true
	ctx, err := es.ctxGetterFunc()
	if err != nil {
		return err
	}
	ctx.Session.SetClient(sql.Client{
		User:         eventSchedulerSuperUserName,
		Address:      "localhost",
		Capabilities: 0,
	})
	defer sql.SessionEnd(ctx.Session)
	sql.SessionCommandBegin(ctx.Session)
	defer sql.SessionCommandEnd(ctx.Session)
	err = beginTx(ctx)
	if err != nil {
		return err
	}
	// TODO: a database whose events fail to load stops events from loading for every database.
	if err = es.executor.loadAllEvents(ctx); err != nil {
		ctx.GetLogger().Errorf("unable to load events, will retry: %s", err)
		return rollbackTx(ctx)
	}
	return commitTx(ctx)
}

// startExecutorLocked starts the executor goroutine. es.mu must be held, and no executor goroutine may be running.
func (es *EventScheduler) startExecutorLocked() {
	bgCtx, cancel := context.WithCancel(context.Background())
	es.cancel = cancel
	// A recovered panic here leaves the scheduler's status as ON, but no further
	// events execute until it is turned off and back on again.
	es.wg.Go(func() {
		defer errguard.RecoverAndLog("event scheduler executor")
		es.executor.start(bgCtx)
	})
}

// stopExecutorLocked stops the executor, if one is running, without waiting for its goroutine to exit. No new event
// run starts once this returns. es.mu must be held.
func (es *EventScheduler) stopExecutorLocked() {
	es.executor.setRunning(false)
	if es.cancel == nil {
		return
	}
	es.cancel()
	es.cancel = nil
}

// AddEvent implements sql.EventScheduler interface.
// This function is called when there is an event created at runtime.
func (es *EventScheduler) AddEvent(ctx *sql.Context, edb sql.EventDatabase, details sql.EventDefinition) {
	if es == nil {
		return
	}
	if !es.isRunning() {
		return
	}
	es.executor.addEvent(ctx, edb, details)
	es.executor.notify()
}

// UpdateEvent implements sql.EventScheduler interface.
// This function is called when there is an event altered at runtime.
func (es *EventScheduler) UpdateEvent(ctx *sql.Context, edb sql.EventDatabase, orgEventName string, details sql.EventDefinition) {
	if es == nil {
		return
	}
	if !es.isRunning() {
		return
	}
	es.executor.updateEvent(ctx, edb, orgEventName, details)
	es.executor.notify()
}

// RemoveEvent implements sql.EventScheduler interface.
// This function is called when there is an event dropped at runtime. This function
// removes the given event if it exists in the enabled events list of the EventScheduler.
func (es *EventScheduler) RemoveEvent(dbName, eventName string) {
	if es == nil {
		return
	}
	if !es.isRunning() {
		return
	}
	es.executor.removeEvent(fmt.Sprintf("%s.%s", dbName, eventName))
	es.executor.notify()
}

// RemoveSchemaEvents implements sql.EventScheduler interface.
// This function is called when there is a database dropped at runtime. This function
// removes all events of given database that exist in the enabled events list of the EventScheduler.
func (es *EventScheduler) RemoveSchemaEvents(dbName string) {
	if es == nil {
		return
	}
	if !es.isRunning() {
		return
	}
	es.executor.removeSchemaEvents(dbName)
	es.executor.notify()
}

// NotifyDatabaseAdded wakes the event executor so that it can discover any events in a newly
// added database. Integrators should call this when a new database that may contain events is
// registered (e.g. via clone, restore, or undrop) to ensure the event executor picks up those
// events, especially when the executor is quiesced.
func (es *EventScheduler) NotifyDatabaseAdded() {
	if es == nil {
		return
	}
	if !es.isRunning() {
		return
	}
	es.executor.notify()
}
