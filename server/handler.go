// Copyright 2020-2024 Dolthub, Inc.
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

package server

import (
	"context"
	"encoding/base64"
	"fmt"
	"io"
	"net"
	"regexp"
	"runtime/trace"
	"sync"
	"time"

	"github.com/dolthub/vitess/go/mysql"
	"github.com/dolthub/vitess/go/sqltypes"
	querypb "github.com/dolthub/vitess/go/vt/proto/query"
	"github.com/dolthub/vitess/go/vt/sqlparser"
	"github.com/sirupsen/logrus"
	"go.opentelemetry.io/otel/attribute"
	otel "go.opentelemetry.io/otel/trace"
	"gopkg.in/src-d/go-errors.v1"

	sqle "github.com/dolthub/go-mysql-server"
	"github.com/dolthub/go-mysql-server/errguard"
	"github.com/dolthub/go-mysql-server/sql"
	"github.com/dolthub/go-mysql-server/sql/analyzer"
	"github.com/dolthub/go-mysql-server/sql/iters"
	"github.com/dolthub/go-mysql-server/sql/plan"
	"github.com/dolthub/go-mysql-server/sql/rowexec"
	"github.com/dolthub/go-mysql-server/sql/types"
)

// ErrRowTimeout will be returned if the wait for the row is longer than the connection timeout
var ErrRowTimeout = errors.NewKind("row read wait bigger than connection timeout")

// ErrConnectionWasClosed will be returned if we try to use a previously closed connection
var ErrConnectionWasClosed = errors.NewKind("connection was closed")

// set this to true to get verbose error logging on every query (print a stack trace for most errors)
var verboseErrorLogging = false

const (
	rowsBatch           = 128
	maxBatchBytes       = 256 * 1024
	minTypeSQLFreeBytes = 64
	resChanSize         = 4
)

type resultBatch struct {
	res *sqltypes.Result
	buf *sql.ByteBuffer
}

type bufRecycleMode uint8

const (
	// bufRecycleImmediate recycles each batch's ByteBuffer immediately after
	// callback returns (safe for ComQuery/ComMultiQuery/etc. where Vitess
	// writes rows synchronously before returning from callback).
	bufRecycleImmediate bufRecycleMode = iota
	// bufRecycleDelayedOne delays recycling by one batch and does not recycle
	// the last delivered batch. Vitess server-side cursors (ComStmtExecute with
	// a cursor flag) retain only the single most recently delivered batch in
	// c.cs.pending and replace it before the next callback call returns, so
	// delaying by one batch is safe for cursors while still reusing buffers on
	// non-cursor prepared statements.
	bufRecycleDelayedOne
)

type batchBufRecycler struct {
	freeBufs chan *sql.ByteBuffer
	prevBuf  *sql.ByteBuffer
	mode     bufRecycleMode
}

func newBatchBufRecycler(mode bufRecycleMode) *batchBufRecycler {
	return &batchBufRecycler{
		freeBufs: make(chan *sql.ByteBuffer, resChanSize+3),
		mode:     mode,
	}
}

func (r *batchBufRecycler) get() *sql.ByteBuffer {
	select {
	case b := <-r.freeBufs:
		return b
	default:
		return sql.ByteBufPool.Get().(*sql.ByteBuffer)
	}
}

func (r *batchBufRecycler) releaseAfterCallback(b *sql.ByteBuffer) {
	if r.mode == bufRecycleDelayedOne {
		b, r.prevBuf = r.prevBuf, b
	}

	if b == nil {
		return
	}

	b.Reset()
	select {
	case r.freeBufs <- b:
	default:
		sql.PutByteBuffer(b)
	}
}

func (r *batchBufRecycler) drain() {
	for {
		select {
		case b := <-r.freeBufs:
			sql.PutByteBuffer(b)
		default:
			return
		}
	}
}

type bufferedSQLType interface {
	SQLWithBuffer(ctx *sql.Context, buf *sql.ByteBuffer, v interface{}) (sqltypes.Value, error)
}

type bufferedValueType interface {
	SQLValueWithBuffer(ctx *sql.Context, v sql.Value, buf *sql.ByteBuffer) (sqltypes.Value, error)
}

type rowColConverter struct {
	typ     sql.Type
	bufType bufferedSQLType
}

type valueColConverter struct {
	valType sql.ValueType
	bufType bufferedValueType
}

func buildRowColConverters(sch sql.Schema) []rowColConverter {
	convs := make([]rowColConverter, len(sch))
	for i, col := range sch {
		bt, _ := col.Type.(bufferedSQLType)
		convs[i] = rowColConverter{
			typ:     col.Type,
			bufType: bt,
		}
	}
	return convs
}

func buildValueColConverters(sch sql.Schema) []valueColConverter {
	convs := make([]valueColConverter, len(sch))
	for i, col := range sch {
		vt, _ := col.Type.(sql.ValueType)
		var bt bufferedValueType
		if vt != nil {
			bt, _ = vt.(bufferedValueType)
		}
		convs[i] = valueColConverter{
			valType: vt,
			bufType: bt,
		}
	}
	return convs
}

type MultiStmtMode int

const (
	MultiStmtModeOff MultiStmtMode = 0
	MultiStmtModeOn  MultiStmtMode = 1
)

// Handler is a connection handler for a SQLe engine, implementing the Vitess mysql.Handler interface.
type Handler struct {
	sel               ServerEventListener
	queryCounter      Counter
	queryErrorCounter Counter
	queryHistogram    Histogram
	e                 *sqle.Engine
	sm                *SessionManager
	readTimeout       time.Duration
	maxLoggedQueryLen int
	disableMultiStmts bool
	encodeLoggedQuery bool
}

var _ mysql.Handler = (*Handler)(nil)
var _ mysql.ExtendedHandler = (*Handler)(nil)
var _ mysql.BinlogReplicaHandler = (*Handler)(nil)

func (h *Handler) statusVariables() sql.StatusVariableRegistry {
	return h.e.Variables().Status
}

// NewConnection registers a newly accepted client connection.
func (h *Handler) NewConnection(c *mysql.Conn) {
	if h.sel != nil {
		h.sel.ClientConnected()
	}

	h.sm.AddConn(c)
	status := h.statusVariables()
	updateMaxUsedConnectionsStatusVariable(status)
	status.IncrementGlobal("Connections", 1)

	c.DisableClientMultiStatements = h.disableMultiStmts
}

func (h *Handler) ConnectionAborted(_ *mysql.Conn, _ string) error {
	h.statusVariables().IncrementGlobal("Aborted_connects", 1)
	return nil
}

// ConnectionAuthenticated registers the authenticated SQL session and logs the new connection.
func (h *Handler) ConnectionAuthenticated(c *mysql.Conn) error {
	if err := h.sm.ConnReady(context.Background(), c); err != nil {
		logrus.Errorf("unable to register new authenticated connection: %s", err.Error())
		return sql.CastSQLError(err)
	}

	user := c.User
	if account, ok := c.UserData.(sql.MysqlConnectionUser); ok {
		user = account.User
	}

	var clientAddress string
	addr := c.RemoteAddr()
	if tcpAddr, ok := addr.(*net.TCPAddr); ok {
		clientAddress = tcpAddr.IP.String()
	} else {
		clientAddress = addr.String()
	}

	logrus.WithFields(logrus.Fields{
		sql.ConnectionIdLogField:       c.ConnectionID,
		"DisableClientMultiStatements": c.DisableClientMultiStatements,
		"user":                         user,
		"clientAddress":                clientAddress,
	}).Info("NewConnection")
	return nil
}

func (h *Handler) ComInitDB(c *mysql.Conn, schemaName string) error {
	// SetDB itself handles session and processlist operation lifecycle callbacks.
	err := h.sm.SetDB(context.Background(), c, schemaName)
	if err != nil {
		logrus.WithField("database", schemaName).Errorf("unable to process ComInitDB: %s", err.Error())
		err = sql.CastSQLError(err)
	}
	return err
}

// ComPrepare parses, partially analyzes, and caches a prepared statement's plan
// with the given [c.ConnectionID].
func (h *Handler) ComPrepare(ctx context.Context, c *mysql.Conn, query string, prepare *mysql.PrepareData) ([]*querypb.Field, error) {
	logrus.WithField("query", query).
		WithField("paramsCount", prepare.ParamsCount).
		WithField("statementId", prepare.StatementID).Debugf("preparing query")

	sqlCtx, err := h.sm.NewContextWithQuery(ctx, c, query)
	if err != nil {
		return nil, err
	}
	sqlCtx, err = sqlCtx.ProcessList.BeginOperation(sqlCtx)
	if err != nil {
		return nil, err
	}
	defer sqlCtx.ProcessList.EndOperation(sqlCtx)
	err = sql.SessionCommandBegin(sqlCtx.Session)
	if err != nil {
		return nil, err
	}
	defer sql.SessionCommandEnd(sqlCtx.Session)

	var analyzed sql.Node
	if analyzer.PreparedStmtDisabled {
		analyzed, err = h.e.AnalyzeQuery(sqlCtx, query)
	} else {
		analyzed, err = h.e.PrepareQuery(sqlCtx, query)
	}
	if err != nil {
		logrus.WithField("query", query).Errorf("unable to prepare query: %s", err.Error())
		err := sql.CastSQLError(err)
		return nil, err
	}

	// A nil result signals to the handler that the query is not a SELECT statement.
	if nodeReturnsOkResultSchema(analyzed) || types.IsOkResultSchema(analyzed.Schema(sqlCtx)) {
		return nil, nil
	}

	return schemaToFields(sqlCtx, analyzed.Schema(sqlCtx)), nil
}

// These nodes will eventually return an OK result, but their intermediate forms here return a different schema
// than they will at execution time.
func nodeReturnsOkResultSchema(node sql.Node) bool {
	switch node.(type) {
	case *plan.InsertInto:
		insertNode, _ := node.(*plan.InsertInto)
		return insertNode.Returning == nil
	case *plan.Update, *plan.UpdateJoin, *plan.DeleteFrom:
		return true
	}
	return false
}

func (h *Handler) ComPrepareParsed(ctx context.Context, c *mysql.Conn, query string, parsed sqlparser.Statement, prepare *mysql.PrepareData) (mysql.ParsedQuery, []*querypb.Field, error) {
	logrus.WithField("query", query).
		WithField("paramsCount", prepare.ParamsCount).
		WithField("statementId", prepare.StatementID).Debugf("preparing query")

	sqlCtx, err := h.sm.NewContextWithQuery(ctx, c, query)
	if err != nil {
		return nil, nil, err
	}
	sqlCtx, err = sqlCtx.ProcessList.BeginOperation(sqlCtx)
	if err != nil {
		return nil, nil, err
	}
	defer sqlCtx.ProcessList.EndOperation(sqlCtx)
	err = sql.SessionCommandBegin(sqlCtx.Session)
	if err != nil {
		return nil, nil, err
	}
	defer sql.SessionCommandEnd(sqlCtx.Session)

	analyzed, err := h.e.PrepareParsedQuery(sqlCtx, query, query, parsed)
	if err != nil {
		logrus.WithField("query", query).Errorf("unable to prepare query: %s", err.Error())
		err := sql.CastSQLError(err)
		return nil, nil, err
	}

	var fields []*querypb.Field
	// The return result fields should only be directly translated if it doesn't correspond to an OK result.
	// See comment in ComPrepare
	if !(nodeReturnsOkResultSchema(analyzed) || types.IsOkResultSchema(analyzed.Schema(sqlCtx))) {
		fields = nil
	} else {
		fields = schemaToFields(sqlCtx, analyzed.Schema(sqlCtx))
	}

	return analyzed, fields, nil
}

func (h *Handler) ComBind(ctx context.Context, c *mysql.Conn, query string, parsedQuery mysql.ParsedQuery, prepare *mysql.PrepareData) (mysql.BoundQuery, []*querypb.Field, error) {
	sqlCtx, err := h.sm.NewContextWithQuery(ctx, c, query)
	if err != nil {
		return nil, nil, err
	}
	sqlCtx, err = sqlCtx.ProcessList.BeginOperation(sqlCtx)
	if err != nil {
		return nil, nil, err
	}
	defer sqlCtx.ProcessList.EndOperation(sqlCtx)
	err = sql.SessionCommandBegin(sqlCtx.Session)
	if err != nil {
		return nil, nil, err
	}
	defer sql.SessionCommandEnd(sqlCtx.Session)

	stmt, ok := parsedQuery.(sqlparser.Statement)
	if !ok {
		return nil, nil, fmt.Errorf("parsedQuery must be a sqlparser.Statement, but got %T", parsedQuery)
	}

	bindingExprs, err := bindingsToExprs(prepare.BindVars)
	if err != nil {
		return nil, nil, err
	}

	queryPlan, err := h.e.BoundQueryPlan(sqlCtx, query, stmt, bindingExprs)
	if err != nil {
		return nil, nil, err
	}

	return queryPlan, schemaToFields(sqlCtx, queryPlan.Schema(sqlCtx)), nil
}

func (h *Handler) ComExecuteBound(ctx context.Context, conn *mysql.Conn, query string, boundQuery mysql.BoundQuery, callback mysql.ResultSpoolFn) error {
	plan, ok := boundQuery.(sql.Node)
	if !ok {
		return fmt.Errorf("boundQuery must be a sql.Node, but got %T", boundQuery)
	}

	return h.errorWrappedComExec(ctx, conn, query, plan, callback)
}

func (h *Handler) ComStmtExecute(ctx context.Context, c *mysql.Conn, prepare *mysql.PrepareData, callback func(*sqltypes.Result) error) error {
	// ComStmtExecute may be driving a server-side cursor whose callback retains
	// the most recently delivered batch until the next callback returns, so use
	// delayed-by-one recycling.
	_, err := h.errorWrappedDoQuery(ctx, c, prepare.PrepareStmt, nil, MultiStmtModeOff, prepare.BindVars, func(res *sqltypes.Result, more bool) error {
		return callback(res)
	}, &sql.QueryFlags{}, bufRecycleDelayedOne)
	return err
}

// ComResetConnection implements the mysql.Handler interface.
//
// This command resets the connection's session, clearing out any cached prepared statements, locks, user and
// session variables. The currently selected database is preserved.
//
// The COM_RESET command can be sent manually through the mysql client by issuing the "resetconnection" (or "\x")
// client command.
func (h *Handler) ComResetConnection(c *mysql.Conn) error {
	logrus.WithField("connectionId", c.ConnectionID).Debug("COM_RESET_CONNECTION command received")

	// Grab the currently selected database name
	db := h.sm.GetCurrentDB(c)

	// Dispose of the connection's current session
	h.maybeReleaseAllLocks(c)
	h.e.CloseSession(c.ConnectionID)

	ctx := context.Background()

	// Create a new session and set the current database
	err := h.sm.NewSession(ctx, c)
	if err != nil {
		return err
	}

	return h.sm.SetDB(ctx, c, db)
}

func (h *Handler) ParserOptionsForConnection(c *mysql.Conn) (sqlparser.ParserOptions, error) {
	ctx, err := h.sm.NewContextWithQuery(context.Background(), c, "")
	if err != nil {
		return sqlparser.ParserOptions{}, err
	}
	return sql.LoadSqlMode(ctx).ParserOptions(), nil
}

// ConnectionClosed reports that a connection has been closed.
func (h *Handler) ConnectionClosed(c *mysql.Conn) {
	defer func() {
		if h.sel != nil {
			h.sel.ClientDisconnected()
		}
	}()

	defer h.sm.RemoveConn(c)
	defer h.e.CloseSession(c.ConnectionID)

	h.maybeReleaseAllLocks(c)

	logrus.WithField(sql.ConnectionIdLogField, c.ConnectionID).Infof("ConnectionClosed")
}

// maybeReleaseAllLocks makes a best effort attempt to release all locks on the given connection. If the attempt fails,
// an error is logged but not returned.
func (h *Handler) maybeReleaseAllLocks(c *mysql.Conn) {
	if ctx, err := h.sm.NewContextWithQuery(context.Background(), c, ""); err != nil {
		logrus.Errorf("unable to release all locks on session close: %s", err)
		logrus.Errorf("unable to unlock tables on session close: %s", err)
	} else {
		_, err = h.e.LS.ReleaseAll(ctx)
		if err != nil {
			logrus.Errorf("unable to release all locks on session close: %s", err)
		}
		if err = h.e.Analyzer.Catalog.UnlockTables(ctx, c.ConnectionID); err != nil {
			logrus.Errorf("unable to unlock tables on session close: %s", err)
		}
	}
}

func (h *Handler) ComMultiQuery(
	ctx context.Context,
	c *mysql.Conn,
	query string,
	callback mysql.ResultSpoolFn,
) (string, error) {
	return h.errorWrappedDoQuery(ctx, c, query, nil, MultiStmtModeOn, nil, callback, &sql.QueryFlags{}, bufRecycleImmediate)
}

// ComQuery executes a SQL query on the SQLe engine.
func (h *Handler) ComQuery(
	ctx context.Context,
	c *mysql.Conn,
	query string,
	callback mysql.ResultSpoolFn,
) error {
	_, err := h.errorWrappedDoQuery(ctx, c, query, nil, MultiStmtModeOff, nil, callback, &sql.QueryFlags{}, bufRecycleImmediate)
	return err
}

// ComParsedQuery executes a pre-parsed SQL query on the SQLe engine.
func (h *Handler) ComParsedQuery(
	ctx context.Context,
	c *mysql.Conn,
	query string,
	parsed sqlparser.Statement,
	callback mysql.ResultSpoolFn,
) error {
	_, err := h.errorWrappedDoQuery(ctx, c, query, parsed, MultiStmtModeOff, nil, callback, &sql.QueryFlags{}, bufRecycleImmediate)
	return err
}

// ComRegisterReplica implements the mysql.BinlogReplicaHandler interface.
func (h *Handler) ComRegisterReplica(c *mysql.Conn, replicaHost string, replicaPort uint16, replicaUser string, replicaPassword string) error {
	// Like MySQL, this ignores |replicaUser| and |replicaPassword| and checks the connection's own user.
	logrus.StandardLogger().
		WithField("connectionId", c.ConnectionID).
		WithField("replicaHost", replicaHost).
		WithField("replicaPort", replicaPort).
		Debug("Handling COM_REGISTER_REPLICA")

	if !h.e.Analyzer.Catalog.HasBinlogPrimaryController() {
		return nil
	}

	newCtx, err := h.sm.NewContextWithQuery(context.Background(), c, "")
	if err != nil {
		return err
	}
	if err = h.checkReplicationPrivilege(newCtx); err != nil {
		return err
	}
	primaryController := h.e.Analyzer.Catalog.GetBinlogPrimaryController()
	return primaryController.RegisterReplica(newCtx, c, replicaHost, replicaPort)
}

// ComBinlogDumpGTID implements the mysql.BinlogReplicaHandler interface.
func (h *Handler) ComBinlogDumpGTID(c *mysql.Conn, logFile string, logPos uint64, gtidSet mysql.GTIDSet) error {
	if !h.e.Analyzer.Catalog.HasBinlogPrimaryController() {
		return nil
	}

	logrus.StandardLogger().
		WithField("connectionId", c.ConnectionID).
		Debug("Handling COM_BINLOG_DUMP_GTID")

	// TODO: is logfile and logpos ever actually needed for COM_BINLOG_DUMP_GTID?
	newCtx, err := h.sm.NewContextWithQuery(context.Background(), c, "")
	if err != nil {
		return err
	}
	if err = h.checkReplicationPrivilege(newCtx); err != nil {
		return err
	}
	primaryController := h.e.Analyzer.Catalog.GetBinlogPrimaryController()
	return primaryController.BinlogDumpGtid(newCtx, c, gtidSet)
}

// checkReplicationPrivilege returns an error unless the connection's user has REPLICATION SLAVE, which MySQL requires to
// register as a replica or read the binary log.
func (h *Handler) checkReplicationPrivilege(ctx *sql.Context) error {
	op := sql.NewPrivilegedOperation(sql.PrivilegeCheckSubject{}, sql.PrivilegeType_ReplicationSlave)
	if h.e.Analyzer.Catalog.MySQLDb.UserHasPrivileges(ctx, op) {
		return nil
	}
	return sql.ErrSpecificAccessDenied.New("REPLICATION SLAVE")
}

var queryLoggingRegex = regexp.MustCompile(`[\r\n\t ]+`)

func (h *Handler) doQuery(
	ctx context.Context,
	c *mysql.Conn,
	query string,
	parsed sqlparser.Statement,
	analyzedPlan sql.Node,
	mode MultiStmtMode,
	queryExec QueryExecutor,
	bindings map[string]*querypb.BindVariable,
	callback func(*sqltypes.Result, bool) error,
	qFlags *sql.QueryFlags,
	recycleMode bufRecycleMode,
) (remainder string, err error) {
	// Wrap the incoming context so the disconnect watcher can abort the query if
	// the client connection goes away while we're executing it. cancelQuery
	// cancels everything derived from this context, including the sqlCtx built
	// next and the errgroups spun up by the resultFor* helpers.
	ctx, cancelQuery := context.WithCancelCause(ctx)
	defer cancelQuery(nil)

	// The root span for the query covers everything until doQuery returns.
	ctx, span := h.sm.tracer.Start(ctx, "query")
	defer span.End()

	var sqlCtx *sql.Context
	var watch *connState
	sqlCtx, watch, err = h.sm.newContextAndWatch(ctx, c, query)
	if err != nil {
		return "", err
	}

	// Notify the disconnect watcher that a query is in flight. If it runs long
	// enough, the background sweeper starts an outstanding-read watch on the
	// socket and cancels this query (via cancelQuery) if the client goes away.
	// Fast queries finish before the start delay and never engage the watch at
	// all. QueryEnded must run before doQuery returns (and thus before the
	// command loop issues its next read on the connection); pairing it with
	// QueryStarted here keeps the slot from leaking on any early return below.
	watch.QueryStarted(cancelQuery)
	defer watch.QueryEnded()
	// The process is not marked done, and its context is not canceled, until doQuery returns, after all rows have
	// been spooled over the wire.
	sqlCtx, err = sqlCtx.ProcessList.BeginQuery(sqlCtx, query)
	if err != nil {
		return remainder, err
	}
	defer sqlCtx.ProcessList.EndQuery(sqlCtx)
	err = sql.SessionCommandBegin(sqlCtx.Session)
	if err != nil {
		return "", err
	}
	defer sql.SessionCommandEnd(sqlCtx.Session)

	start := time.Now()

	var prequery string
	if parsed == nil {
		_, _, isPrepared := sqlCtx.Session.GetPreparedQuery(query)
		if mode == MultiStmtModeOn && !isPrepared {
			parsed, prequery, remainder, err = h.e.Parser.Parse(sqlCtx, query, true)
			if prequery != "" {
				query = prequery
			}
		}
	}

	more := remainder != ""

	var queryStr string
	if h.encodeLoggedQuery {
		queryStr = base64.StdEncoding.EncodeToString([]byte(query))
	} else if logrus.IsLevelEnabled(logrus.DebugLevel) {
		// this is expensive, so skip this unless we're logging at DEBUG level
		queryStr = string(queryLoggingRegex.ReplaceAll([]byte(query), []byte(" ")))
		if h.maxLoggedQueryLen > 0 && len(queryStr) > h.maxLoggedQueryLen {
			queryStr = queryStr[:h.maxLoggedQueryLen] + "..."
		}
	}

	if queryStr != "" {
		sqlCtx.SetLogger(sqlCtx.GetLogger().WithField("query", queryStr))
	}
	sqlCtx.GetLogger().WithField(sql.QueryTimeLogKey, time.Now()).Debugf("Starting query")

	finish := h.observeQuery(sqlCtx, query)
	defer func() {
		finish(err)
	}()

	sqlCtx.GetLogger().WithField(sql.QueryTimeLogKey, time.Now()).Tracef("beginning execution")

	var schema sql.Schema
	var rowIter sql.RowIter
	qFlags.Set(sql.QFlagDeferProjections)
	schema, rowIter, qFlags, err = queryExec(sqlCtx, query, parsed, analyzedPlan, bindings, qFlags)
	if err != nil {
		sqlCtx.GetLogger().WithField(sql.QueryTimeLogKey, time.Now()).WithError(err).Warn("error running query")
		if verboseErrorLogging {
			fmt.Printf("Err: %+v", err)
		}
		return remainder, err
	}

	// create result before goroutines to avoid |ctx| racing
	resultFields := schemaToFields(sqlCtx, schema)
	var r *sqltypes.Result
	var finalBuf *sql.ByteBuffer
	var processedAtLeastOneBatch bool

	if c.StatusFlags&uint16(mysql.ServerCursorExists) != 0 {
		recycleMode = bufRecycleDelayedOne
	}

	defer func() {
		if recycleMode == bufRecycleImmediate && finalBuf != nil {
			sql.PutByteBuffer(finalBuf)
		}
	}()

	// zero/single return schema use spooling shortcut
	if types.IsOkResultSchema(schema) {
		r, err = resultForOkIter(sqlCtx, rowIter)
	} else if schema == nil {
		r, err = resultForEmptyIter(sqlCtx, rowIter, resultFields)
	} else if analyzer.FlagIsSet(qFlags, sql.QFlagMax1Row) {
		if recycleMode == bufRecycleImmediate {
			finalBuf = sql.ByteBufPool.Get().(*sql.ByteBuffer)
		} else {
			finalBuf = sql.NewByteBuffer(4096)
		}
		r, err = resultForMax1RowIter(sqlCtx, schema, rowIter, resultFields, finalBuf)
	} else if vr, ok := rowIter.(sql.ValueRowIter); ok && vr.IsValueRowIter(sqlCtx) {
		r, finalBuf, processedAtLeastOneBatch, err = h.resultForValueRowIter(sqlCtx, schema, vr, resultFields, callback, more, recycleMode)
	} else if vr, ok := rowIter.(sql.ValueRowWriter); ok && vr.IsValueRowWriter(sqlCtx) {
		iter := sql.ProjectValueRowWriter(vr)
		r, finalBuf, processedAtLeastOneBatch, err = h.resultForValueRowIter(sqlCtx, schema, iter, resultFields, callback, more, recycleMode)
	} else {
		r, finalBuf, processedAtLeastOneBatch, err = h.resultForDefaultIter(sqlCtx, schema, rowIter, callback, resultFields, more, recycleMode)
	}
	if err != nil {
		return remainder, err
	}

	if err = setConnStatusFlags(sqlCtx, c); err != nil {
		return remainder, err
	}

	switch len(r.Rows) {
	case 0:
		if len(r.Info) > 0 {
			sqlCtx.GetLogger().Tracef("returning result %s", r.Info)
		} else {
			sqlCtx.GetLogger().Tracef("returning empty result")
		}
	case 1:
		sqlCtx.GetLogger().Tracef("returning result %v", r)
	}

	sqlCtx.GetLogger().WithField(sql.QueryTimeLogKey, time.Now()).Debugf("Query finished in %d ms", time.Since(start).Milliseconds())

	// processedAtLeastOneBatch means we already called callback() at least
	// once, so no need to call it if RowsAffected == 0.
	if r != nil && (r.RowsAffected == 0 && processedAtLeastOneBatch) {
		return remainder, nil
	}

	return remainder, callback(r, more)
}

// resultForOkIter reads a maximum of one result row from a result iterator.
func resultForOkIter(ctx *sql.Context, iter sql.RowIter) (result *sqltypes.Result, err error) {
	defer trace.StartRegion(ctx, "Handler.resultForOkIter").End()
	defer closeIterKeepingFirstError(ctx, iter, &result, &err)

	row, err := iter.Next(ctx)
	if err != nil {
		return nil, err
	}
	if err = requireExhausted(ctx, iter, "result schema iterator returned more than one row"); err != nil {
		return nil, err
	}
	return resultFromOkResult(row[0].(types.OkResult)), nil
}

// resultForEmptyIter ensures that an expected empty iterator returns no rows.
func resultForEmptyIter(ctx *sql.Context, iter sql.RowIter, resultFields []*querypb.Field) (result *sqltypes.Result, err error) {
	defer trace.StartRegion(ctx, "Handler.resultForEmptyIter").End()
	defer closeIterKeepingFirstError(ctx, iter, &result, &err)

	if err = requireExhausted(ctx, iter, "result schema iterator returned more than zero rows"); err != nil {
		return nil, err
	}
	return &sqltypes.Result{Fields: resultFields}, nil
}

// requireExhausted returns |extraRowMsg| as an error if |iter| has another row, and the iterator's own error if it
// fails.
func requireExhausted(ctx *sql.Context, iter sql.RowIter, extraRowMsg string) error {
	_, err := iter.Next(ctx)
	switch err {
	case io.EOF:
		return nil
	case nil:
		return fmt.Errorf("%s", extraRowMsg)
	default:
		return err
	}
}

// closeIterKeepingFirstError closes |iter| on every path, since closing ends an autocommit statement's transaction.
func closeIterKeepingFirstError(ctx *sql.Context, iter sql.RowIter, result **sqltypes.Result, err *error) {
	if closeErr := iter.Close(ctx); closeErr != nil && *err == nil {
		*result = nil
		*err = closeErr
	}
}

// GetDeferredProjections looks for a top-level deferred projection, retrieves its projections, and removes it from the
// iterator tree.
func GetDeferredProjections(iter sql.RowIter) (sql.RowIter, []sql.Expression) {
	switch i := iter.(type) {
	case *rowexec.ExprCloserIter:
		if newChild, projs := GetDeferredProjections(i.GetIter()); projs != nil {
			return i.WithChildIter(newChild), projs
		}
	case *plan.TrackedRowIter:
		if newChild, projs := GetDeferredProjections(i.GetIter()); projs != nil {
			return i.WithChildIter(newChild), projs
		}
	case *rowexec.TransactionCommittingIter:
		if newChild, projs := GetDeferredProjections(i.GetIter()); projs != nil {
			return i.WithChildIter(newChild), projs
		}
	case *iters.LimitIter:
		if newChild, projs := GetDeferredProjections(i.ChildIter); projs != nil {
			i.ChildIter = newChild
			return i, projs
		}
	case *rowexec.ProjectIter:
		if i.CanDefer() {
			return i.GetChildIter(), i.GetProjections()
		}
	}
	return iter, nil
}

// resultForMax1RowIter ensures that an empty iterator returns at most one row
func resultForMax1RowIter(ctx *sql.Context, schema sql.Schema, iter sql.RowIter, resultFields []*querypb.Field, buf *sql.ByteBuffer) (*sqltypes.Result, error) {
	defer trace.StartRegion(ctx, "Handler.resultForMax1RowIter").End()

	defer iter.Close(ctx)

	row, err := iter.Next(ctx)
	if err == io.EOF {
		return &sqltypes.Result{Fields: resultFields}, nil
	} else if err != nil {
		return nil, err
	}

	if _, err = iter.Next(ctx); err != io.EOF {
		return nil, fmt.Errorf("result max1Row iterator returned more than one row")
	}

	outputRow, err := RowToSQL(ctx, schema, row, nil, buf)
	if err != nil {
		return nil, err
	}

	ctx.GetLogger().Tracef("spooling result row %s", outputRow)

	return &sqltypes.Result{Fields: resultFields, Rows: [][]sqltypes.Value{outputRow}, RowsAffected: 1}, nil
}

// resultForDefaultIter reads batches of rows from the iterator
// and writes results into the callback function.
func (h *Handler) resultForDefaultIter(
	ctx *sql.Context,
	schema sql.Schema,
	iter sql.RowIter,
	callback func(*sqltypes.Result, bool) error,
	resultFields []*querypb.Field,
	more bool,
	recycleMode bufRecycleMode,
) (*sqltypes.Result, *sql.ByteBuffer, bool, error) {
	defer trace.StartRegion(ctx, "Handler.resultForDefaultIter").End()

	eg, ctx := ctx.NewErrgroup()

	// Default waitTime is one minute if there is no timeout configured, in which case
	// it will loop to iterate again unless the socket died by the OS timeout or other problems.
	// If there is a timeout, it will be enforced to ensure that Vitess has a chance to
	// call Handler.CloseConnection()
	waitTime := 1 * time.Minute
	if h.readTimeout > 0 {
		waitTime = h.readTimeout
	}
	timer := time.NewTimer(waitTime)
	defer timer.Stop()

	recycler := newBatchBufRecycler(recycleMode)
	converters := buildRowColConverters(schema)
	iter, projs := GetDeferredProjections(iter)

	wg := sync.WaitGroup{}
	wg.Add(3)

	// Read rows off the row iterator and send them to the row channel.
	var rowChan = make(chan sql.Row, 512)
	errguard.Go(eg, func() error {
		defer wg.Done()
		defer close(rowChan)
		for {
			select {
			case <-ctx.Done():
				return context.Cause(ctx)
			default:
				row, iErr := iter.Next(ctx)
				if iErr == io.EOF {
					return nil
				}
				if iErr != nil {
					return iErr
				}
				select {
				case rowChan <- row:
				case <-ctx.Done():
					return nil
				}
			}
		}
	})

	// Drain rows from rowChan, convert to wire format, and send to resChan
	resChan := make(chan resultBatch, resChanSize)
	var res *sqltypes.Result
	var batchBuf *sql.ByteBuffer
	errguard.Go(eg, func() error {
		defer wg.Done()
		defer close(resChan)

		var batchBytes int
		for {
			if res == nil {
				res = &sqltypes.Result{
					Fields: resultFields,
					Rows:   make([][]sqltypes.Value, 0, rowsBatch),
				}
				batchBuf = recycler.get()
				batchBytes = 0
			}

			select {
			case <-ctx.Done():
				return context.Cause(ctx)

			case <-timer.C:
				if h.readTimeout != 0 {
					// Cancel and return so Vitess can call the CloseConnection callback
					ctx.GetLogger().Warn("connection timeout")
					return ErrRowTimeout.New()
				}

			case row, ok := <-rowChan:
				if !ok {
					return nil
				}

				if types.IsOkResult(row) {
					if res.RowsAffected > 0 {
						panic("Got OkResult mixed with RowResult")
					}
					res = resultFromOkResult(row[0].(types.OkResult))
					continue
				}

				outRow, rowBytes, sqlErr := rowToSQLWithConverters(ctx, converters, row, projs, batchBuf)
				if sqlErr != nil {
					return sqlErr
				}

				batchBytes += rowBytes
				ctx.GetLogger().Tracef("spooling result row %s", outRow)
				res.Rows = append(res.Rows, outRow)
				res.RowsAffected++

				if res.RowsAffected == rowsBatch || batchBytes >= maxBatchBytes {
					select {
					case <-ctx.Done():
						return context.Cause(ctx)
					case resChan <- resultBatch{res: res, buf: batchBuf}:
						res = nil
						batchBuf = nil
					}
				}
			}

			timer.Reset(waitTime)
		}
	})

	// Drain result batches from resChan and call callback (send to client and recycle buffer)
	var processedAtLeastOneBatch bool
	errguard.Go(eg, func() (err error) {
		defer wg.Done()
		for {
			select {
			case <-ctx.Done():
				return context.Cause(ctx)
			case batch, ok := <-resChan:
				if !ok {
					return nil
				}
				processedAtLeastOneBatch = true
				err = callback(batch.res, more)
				if err != nil {
					return err
				}
				recycler.releaseAfterCallback(batch.buf)
			}
		}
	})

	// Wait until all rows have been sent over the wire before closing the iterator.
	errguard.Go(eg, func() error {
		wg.Wait()
		return iter.Close(ctx)
	})

	err := eg.Wait()
	recycler.drain()
	if err != nil {
		if batchBuf != nil {
			sql.PutByteBuffer(batchBuf)
		}
		ctx.GetLogger().WithError(err).Warn("error running query")
		if verboseErrorLogging {
			fmt.Printf("Err: %+v", err)
		}
		return nil, nil, false, err
	}

	return res, batchBuf, processedAtLeastOneBatch, nil
}

func (h *Handler) resultForValueRowIter(
	ctx *sql.Context,
	schema sql.Schema,
	iter sql.ValueRowIter,
	resultFields []*querypb.Field,
	callback func(*sqltypes.Result, bool) error,
	more bool,
	recycleMode bufRecycleMode,
) (*sqltypes.Result, *sql.ByteBuffer, bool, error) {
	defer trace.StartRegion(ctx, "Handler.resultForValueRowIter").End()

	eg, ctx := ctx.NewErrgroup()

	// Default waitTime is one minute if there is no timeout configured, in which case
	// it will loop to iterate again unless the socket died by the OS timeout or other problems.
	// If there is a timeout, it will be enforced to ensure that Vitess has a chance to
	// call Handler.CloseConnection()
	waitTime := 1 * time.Minute
	if h.readTimeout > 0 {
		waitTime = h.readTimeout
	}
	timer := time.NewTimer(waitTime)
	defer timer.Stop()

	recycler := newBatchBufRecycler(recycleMode)
	converters := buildValueColConverters(schema)

	wg := sync.WaitGroup{}
	wg.Add(3)

	// Drain rows from iter and send to rowsChan
	var rowChan = make(chan sql.ValueRow, 512)
	errguard.Go(eg, func() error {
		defer wg.Done()
		defer close(rowChan)
		for {
			select {
			case <-ctx.Done():
				return context.Cause(ctx)
			default:
				row, iErr := iter.NextValueRow(ctx)
				if iErr == io.EOF {
					return nil
				}
				if iErr != nil {
					return iErr
				}
				select {
				case rowChan <- row:
				case <-ctx.Done():
					return nil
				}
			}
		}
	})

	// Drain rows from rowChan, convert to wire format, and send to resChan
	resChan := make(chan resultBatch, resChanSize)
	var res *sqltypes.Result
	var batchBuf *sql.ByteBuffer
	errguard.Go(eg, func() error {
		defer close(resChan)
		defer wg.Done()

		var batchBytes int
		for {
			if res == nil {
				res = &sqltypes.Result{
					Fields: resultFields,
					Rows:   make([][]sqltypes.Value, rowsBatch),
				}
				batchBuf = recycler.get()
				batchBytes = 0
			}

			select {
			case <-ctx.Done():
				return context.Cause(ctx)

			case <-timer.C:
				if h.readTimeout != 0 {
					// Cancel and return so Vitess can call the CloseConnection callback
					ctx.GetLogger().Warn("connection timeout")
					return ErrRowTimeout.New()
				}

			case row, ok := <-rowChan:
				if !ok {
					return nil
				}

				outRow, rowBytes, sqlErr := rowValueToSQLValuesWithConverters(ctx, converters, row, batchBuf)
				if sqlErr != nil {
					return sqlErr
				}

				batchBytes += rowBytes
				ctx.GetLogger().Tracef("spooling result row %s", outRow)
				res.Rows[res.RowsAffected] = outRow
				res.RowsAffected++

				if res.RowsAffected == rowsBatch || batchBytes >= maxBatchBytes {
					res.Rows = res.Rows[:res.RowsAffected]
					select {
					case <-ctx.Done():
						return context.Cause(ctx)
					case resChan <- resultBatch{res: res, buf: batchBuf}:
						res = nil
						batchBuf = nil
					}
				}
			}

			timer.Reset(waitTime)
		}
	})

	// Drain result batches from resChan and call callback (send to client and recycle buffer)
	var processedAtLeastOneBatch bool
	errguard.Go(eg, func() (err error) {
		defer wg.Done()
		for {
			select {
			case <-ctx.Done():
				return context.Cause(ctx)
			case batch, ok := <-resChan:
				if !ok {
					return nil
				}
				processedAtLeastOneBatch = true
				err = callback(batch.res, more)
				if err != nil {
					return err
				}
				recycler.releaseAfterCallback(batch.buf)
			}
		}
	})

	// Wait until all rows have been sent over the wire before closing the iterator.
	errguard.Go(eg, func() error {
		wg.Wait()
		return iter.Close(ctx)
	})

	err := eg.Wait()
	recycler.drain()
	if err != nil {
		if batchBuf != nil {
			sql.PutByteBuffer(batchBuf)
		}
		ctx.GetLogger().WithError(err).Warn("error running query")
		if verboseErrorLogging {
			fmt.Printf("Err: %+v", err)
		}
		return nil, nil, false, err
	}

	res.Rows = res.Rows[:res.RowsAffected]
	return res, batchBuf, processedAtLeastOneBatch, err
}

// See https://dev.mysql.com/doc/internals/en/status-flags.html
func setConnStatusFlags(ctx *sql.Context, c *mysql.Conn) error {
	ok, err := isSessionAutocommit(ctx)
	if err != nil {
		return err
	}
	if ok {
		c.StatusFlags |= uint16(mysql.ServerStatusAutocommit)
	} else {
		c.StatusFlags &= ^uint16(mysql.ServerStatusAutocommit)
	}

	if t := ctx.GetTransaction(); t != nil {
		c.StatusFlags |= uint16(mysql.ServerInTransaction)
	} else {
		c.StatusFlags &= ^uint16(mysql.ServerInTransaction)
	}

	return nil
}

func isSessionAutocommit(ctx *sql.Context) (bool, error) {
	autoCommitSessionVar, err := ctx.GetSessionVariable(ctx, sql.AutoCommitSessionVar)
	if err != nil {
		return false, err
	}
	return sql.ConvertToBool(ctx, autoCommitSessionVar)
}

// Call doQuery and cast known errors to SQLError
func (h *Handler) errorWrappedDoQuery(
	ctx context.Context,
	c *mysql.Conn,
	query string,
	parsed sqlparser.Statement,
	mode MultiStmtMode,
	bindings map[string]*querypb.BindVariable,
	callback func(*sqltypes.Result, bool) error,
	qFlags *sql.QueryFlags,
	recycleMode bufRecycleMode,
) (string, error) {
	start := time.Now()
	if h.sel != nil {
		h.sel.QueryStarted()
	}

	remainder, err := h.doQuery(ctx, c, query, parsed, nil, mode, h.executeQuery, bindings, callback, qFlags, recycleMode)
	if err != nil {
		err = sql.CastSQLError(err)
	}

	if h.sel != nil {
		h.sel.QueryCompleted(err == nil, time.Since(start))
	}

	return remainder, err
}

// Call doQuery and cast known errors to SQLError
func (h *Handler) errorWrappedComExec(
	ctx context.Context,
	c *mysql.Conn,
	query string,
	analyzedPlan sql.Node,
	callback func(*sqltypes.Result, bool) error,
) error {
	start := time.Now()
	if h.sel != nil {
		h.sel.QueryStarted()
	}

	_, err := h.doQuery(ctx, c, query, nil, analyzedPlan, MultiStmtModeOff, h.executeBoundPlan, nil, callback, nil, bufRecycleImmediate)

	if err != nil {
		err = sql.CastSQLError(err)
	}

	if h.sel != nil {
		h.sel.QueryCompleted(err == nil, time.Since(start))
	}

	return err
}

func resultFromOkResult(result types.OkResult) *sqltypes.Result {
	infoStr := ""
	if result.Info != nil {
		infoStr = result.Info.String()
	}
	return &sqltypes.Result{
		RowsAffected: result.RowsAffected,
		InsertID:     result.InsertID,
		Info:         infoStr,
	}
}

// WarningCount is called at the end of each query to obtain
// the value to be returned to the client in the EOF packet.
// Note that this will be called either in the context of the
// ComQuery callback if the result does not contain any fields,
// or after the last ComQuery call completes.
func (h *Handler) WarningCount(c *mysql.Conn) uint16 {
	if sess := h.sm.session(c); sess != nil {
		return sess.WarningCount()
	}

	return 0
}

// getMaxUsedConnections returns the maximum number of connections that have been established at the same time for
// this sql-server, as tracked by the Max_used_connections status variable. If any error is encountered, it will be
// logged and 0 will be returned.
func getMaxUsedConnections(registry sql.StatusVariableRegistry) uint64 {
	_, maxUsedConnectionsValue, ok := registry.GetGlobal("Max_used_connections")
	if !ok {
		logrus.Errorf("unable to find Max_used_connections status variable")
		return 0
	}
	maxUsedConnections, ok := maxUsedConnectionsValue.(uint64)
	if !ok {
		logrus.Errorf("unexpected type for Max_used_connections status variable: %T", maxUsedConnectionsValue)
		return 0
	}
	return maxUsedConnections
}

// getThreadsConnected returns the current number of connected threads, as tracked by the Threads_connected status
// variable. If any error is encountered, it will be logged and 0 will be returned.
func getThreadsConnected(registry sql.StatusVariableRegistry) uint64 {
	_, threadsConnectedValue, ok := registry.GetGlobal("Threads_connected")
	if !ok {
		logrus.Errorf("unable to find Threads_connected status variable")
		return 0
	}
	threadsConnected, ok := threadsConnectedValue.(uint64)
	if !ok {
		logrus.Errorf("unexpected type for Threads_connected status variable: %T", threadsConnectedValue)
		return 0
	}
	return threadsConnected
}

// updateMaxUsedConnectionsStatusVariable updates the Max_used_connections status
// variables if the current number of connected threads is greater than the current
// value of Max_used_connections.
func updateMaxUsedConnectionsStatusVariable(registry sql.StatusVariableRegistry) {
	go func() {
		defer errguard.RecoverAndLog("Max_used_connections status variable update")
		maxUsedConnections := getMaxUsedConnections(registry)
		threadsConnected := getThreadsConnected(registry)
		if threadsConnected > maxUsedConnections {
			registry.SetGlobal("Max_used_connections", threadsConnected)
			// TODO: When Max_used_connections is updated, we should also update
			//       Max_used_connections_time with the current time, but our status
			//       variables support currently only supports Uint values.
		}
	}()
}

func toSqlHelper(ctx *sql.Context, typ sql.Type, buf *sql.ByteBuffer, val interface{}) (sqltypes.Value, error) {
	if buf == nil {
		return typ.SQL(ctx, nil, val)
	}

	if bt, ok := typ.(bufferedSQLType); ok {
		return bt.SQLWithBuffer(ctx, buf, val)
	}

	buf.EnsureFree(minTypeSQLFreeBytes)
	ret, err := typ.SQL(ctx, buf.Get(), val)
	if err == nil {
		buf.Commit(ret.Raw())
	}

	return ret, err
}

func RowToSQL(ctx *sql.Context, sch sql.Schema, row sql.Row, projs []sql.Expression, buf *sql.ByteBuffer) ([]sqltypes.Value, error) {
	// need to make sure the schema is not null as some plan schema is defined as null (e.g. IfElseBlock)
	if len(sch) == 0 {
		return []sqltypes.Value{}, nil
	}

	outVals := make([]sqltypes.Value, len(sch))
	var err error
	if len(projs) == 0 {
		for i, col := range sch {
			if row[i] == nil {
				outVals[i] = sqltypes.NULL
				continue
			}
			outVals[i], err = toSqlHelper(ctx, col.Type, buf, row[i])
			if err != nil {
				return nil, err
			}
		}
		return outVals, nil
	}

	for i, col := range sch {
		field, err := projs[i].Eval(ctx, row)
		if err != nil {
			return nil, err
		}
		if field == nil {
			outVals[i] = sqltypes.NULL
			continue
		}
		outVals[i], err = toSqlHelper(ctx, col.Type, buf, field)
		if err != nil {
			return nil, err
		}
	}
	return outVals, nil
}

func rowToSQLWithConverters(ctx *sql.Context, convs []rowColConverter, row sql.Row, projs []sql.Expression, buf *sql.ByteBuffer) ([]sqltypes.Value, int, error) {
	if len(convs) == 0 {
		return []sqltypes.Value{}, 0, nil
	}

	outVals := make([]sqltypes.Value, len(convs))
	var rowBytes int
	var err error
	if len(projs) == 0 {
		for i, conv := range convs {
			val := row[i]
			if val == nil {
				outVals[i] = sqltypes.NULL
				continue
			}

			if buf == nil {
				outVals[i], err = conv.typ.SQL(ctx, nil, val)
			} else if conv.bufType != nil {
				outVals[i], err = conv.bufType.SQLWithBuffer(ctx, buf, val)
			} else {
				buf.EnsureFree(minTypeSQLFreeBytes)
				outVals[i], err = conv.typ.SQL(ctx, buf.Get(), val)
				if err == nil {
					buf.Commit(outVals[i].Raw())
				}
			}
			if err != nil {
				return nil, 0, err
			}

			rowBytes += outVals[i].Len()
		}
		return outVals, rowBytes, nil
	}

	for i, conv := range convs {
		field, err := projs[i].Eval(ctx, row)
		if err != nil {
			return nil, 0, err
		}
		if field == nil {
			outVals[i] = sqltypes.NULL
			continue
		}

		if buf == nil {
			outVals[i], err = conv.typ.SQL(ctx, nil, field)
		} else if conv.bufType != nil {
			outVals[i], err = conv.bufType.SQLWithBuffer(ctx, buf, field)
		} else {
			buf.EnsureFree(minTypeSQLFreeBytes)
			outVals[i], err = conv.typ.SQL(ctx, buf.Get(), field)
			if err == nil {
				buf.Commit(outVals[i].Raw())
			}
		}
		if err != nil {
			return nil, 0, err
		}

		rowBytes += outVals[i].Len()
	}
	return outVals, rowBytes, nil
}

func rowValueToSQLValuesWithConverters(ctx *sql.Context, convs []valueColConverter, row sql.ValueRow, buf *sql.ByteBuffer) ([]sqltypes.Value, int, error) {
	if len(convs) == 0 {
		return []sqltypes.Value{}, 0, nil
	}

	var err error
	var rowBytes int
	outVals := make([]sqltypes.Value, len(convs))
	for i, conv := range convs {
		if conv.valType == nil {
			if row[i].IsNull() {
				outVals[i] = sqltypes.NULL
				continue
			}

			var unwrappedVal []byte
			if row[i].Val == nil && row[i].WrappedVal != nil && buf != nil {
				if bu, ok := row[i].WrappedVal.(sql.BufferedBytesUnwrapper); ok {
					unwrappedVal, err = bu.UnwrapBytesInto(ctx, buf)
				} else {
					unwrappedVal, err = row[i].Unwrap(ctx)
				}
			} else {
				unwrappedVal, err = row[i].Unwrap(ctx)
			}
			if err != nil {
				return nil, 0, err
			}

			outVals[i] = sqltypes.MakeTrusted(row[i].Typ, unwrappedVal)
			rowBytes += len(unwrappedVal)
			continue
		}

		if buf == nil {
			outVals[i], err = conv.valType.SQLValue(ctx, row[i], nil)
			if err != nil {
				return nil, 0, err
			}
			rowBytes += outVals[i].Len()
			continue
		}

		if conv.bufType != nil {
			outVals[i], err = conv.bufType.SQLValueWithBuffer(ctx, row[i], buf)
			if err != nil {
				return nil, 0, err
			}
			rowBytes += outVals[i].Len()
			continue
		}

		buf.EnsureFree(minTypeSQLFreeBytes)
		outVals[i], err = conv.valType.SQLValue(ctx, row[i], buf.Get())
		if err != nil {
			return nil, 0, err
		}

		raw := outVals[i].Raw()
		buf.Commit(raw)
		rowBytes += len(raw)
	}

	return outVals, rowBytes, nil
}

func RowValueToSQLValues(ctx *sql.Context, sch sql.Schema, row sql.ValueRow, buf *sql.ByteBuffer) ([]sqltypes.Value, error) {
	if len(sch) == 0 {
		return []sqltypes.Value{}, nil
	}

	var err error
	outVals := make([]sqltypes.Value, len(sch))
	for i, col := range sch {
		// TODO: remove this check once all Types implement this
		valType, ok := col.Type.(sql.ValueType)
		if !ok {
			if row[i].IsNull() {
				outVals[i] = sqltypes.NULL
				continue
			}

			var unwrappedVal []byte
			if row[i].Val == nil && row[i].WrappedVal != nil && buf != nil {
				if bu, ok := row[i].WrappedVal.(sql.BufferedBytesUnwrapper); ok {
					unwrappedVal, err = bu.UnwrapBytesInto(ctx, buf)
				} else {
					unwrappedVal, err = row[i].Unwrap(ctx)
				}
			} else {
				unwrappedVal, err = row[i].Unwrap(ctx)
			}
			if err != nil {
				return nil, err
			}

			outVals[i] = sqltypes.MakeTrusted(row[i].Typ, unwrappedVal)
			continue
		}

		if buf == nil {
			outVals[i], err = valType.SQLValue(ctx, row[i], nil)
			if err != nil {
				return nil, err
			}
			continue
		}

		if bt, ok := valType.(bufferedValueType); ok {
			outVals[i], err = bt.SQLValueWithBuffer(ctx, row[i], buf)
			if err != nil {
				return nil, err
			}
			continue
		}

		buf.EnsureFree(minTypeSQLFreeBytes)
		outVals[i], err = valType.SQLValue(ctx, row[i], buf.Get())
		if err != nil {
			return nil, err
		}

		buf.Commit(outVals[i].Raw())
	}

	return outVals, nil
}

func schemaToFields(ctx *sql.Context, s sql.Schema) []*querypb.Field {
	charSetResults := ctx.GetCharacterSetResults()
	fields := make([]*querypb.Field, len(s))
	for i, c := range s {
		charset := uint32(sql.Collation_Default.CharacterSet())
		if collatedType, ok := c.Type.(sql.TypeWithCollation); ok {
			charset = uint32(collatedType.Collation().CharacterSet())
		}

		// Binary types always use a binary collation, but non-binary types must
		// respect character_set_results if it is set. BIT is not a string type,
		// but MySQL advertises it with the binary charset so that clients render
		// its values as binary data rather than text.
		if types.IsBinaryType(c.Type) || types.IsBit(c.Type) {
			charset = uint32(sql.Collation_binary)
		} else if charSetResults != sql.CharacterSet_Unspecified {
			charset = uint32(charSetResults)
		}

		var flags querypb.MySqlFlag
		if !c.Nullable {
			flags = flags | querypb.MySqlFlag_NOT_NULL_FLAG
		}
		if c.AutoIncrement {
			flags = flags | querypb.MySqlFlag_AUTO_INCREMENT_FLAG
		}
		if c.PrimaryKey {
			flags = flags | querypb.MySqlFlag_PRI_KEY_FLAG
		}
		if types.IsUnsigned(c.Type) {
			flags = flags | querypb.MySqlFlag_UNSIGNED_FLAG
		}

		fields[i] = &querypb.Field{
			Name:         c.Name,
			OrgName:      c.Name,
			Table:        c.Source,
			OrgTable:     c.Source,
			Database:     c.DatabaseSource,
			Type:         c.Type.Type(),
			Charset:      charset,
			ColumnLength: c.Type.MaxTextResponseByteLength(ctx),
			Flags:        uint32(flags),
		}

		if types.IsFloat(c.Type) {
			fields[i].Decimals = notFixedDecimals
		}

		switch typ := c.Type.(type) {
		case sql.DecimalType:
			fields[i].Decimals = uint32(typ.Scale())
		case sql.DatetimeType:
			fields[i].Decimals = uint32(typ.Precision())
		case types.TimeType:
			fields[i].Decimals = uint32(typ.Precision())
		}
	}

	return fields
}

// notFixedDecimals is the column decimals MySQL reports for floating-point values that have no fixed scale (NOT_FIXED_DEC).
// Clients such as PHP's mysqlnd round binary-protocol FLOAT values to this many places, so reporting 0 truncates them.
const notFixedDecimals = 31

func (h *Handler) observeQuery(ctx *sql.Context, query string) func(err error) {
	span, ctx := ctx.Span("query", otel.WithAttributes(attribute.String("query", query)))

	t := time.Now()
	return func(err error) {
		defer span.End()

		if err != nil {
			if h.queryErrorCounter != nil {
				h.queryErrorCounter.With("query", query, "error", err.Error()).Add(1)
			}
			return
		}

		if h.queryCounter != nil {
			h.queryCounter.With("query", query).Add(1)
		}

		if h.queryHistogram != nil {
			h.queryHistogram.With("query", query, "duration", "seconds").Observe(time.Since(t).Seconds())
		}
	}
}

// QueryExecutor is a function that executes a query and returns the result as a schema and iterator. Either of
// |parsed| or |analyzed| can be nil depending on the use case
type QueryExecutor func(
	ctx *sql.Context,
	query string,
	parsed sqlparser.Statement,
	analyzed sql.Node,
	bindings map[string]*querypb.BindVariable,
	qFlags *sql.QueryFlags,
) (sql.Schema, sql.RowIter, *sql.QueryFlags, error)

// executeQuery is a QueryExecutor that calls QueryWithBindings on the given engine using the given query and parsed
// statement, which may be nil.
func (h *Handler) executeQuery(ctx *sql.Context, query string, parsed sqlparser.Statement, _ sql.Node, bindings map[string]*querypb.BindVariable, qFlags *sql.QueryFlags) (sql.Schema, sql.RowIter, *sql.QueryFlags, error) {
	bindingExprs, err := bindingsToExprs(bindings)
	if err != nil {
		return nil, nil, nil, err
	}
	return h.e.QueryWithBindings(ctx, query, parsed, bindingExprs, qFlags)
}

// executeQuery is a QueryExecutor that calls QueryWithBindings on the given engine using the given query and parsed
// statement, which may be nil.
func (h *Handler) executeBoundPlan(
	ctx *sql.Context,
	query string,
	_ sqlparser.Statement,
	plan sql.Node,
	_ map[string]*querypb.BindVariable,
	qFlags *sql.QueryFlags,
) (sql.Schema, sql.RowIter, *sql.QueryFlags, error) {
	return h.e.PrepQueryPlanForExecution(ctx, query, plan, qFlags)
}

func bindingsToExprs(bindings map[string]*querypb.BindVariable) (map[string]sqlparser.Expr, error) {
	res := make(map[string]sqlparser.Expr, len(bindings))
	for name, bv := range bindings {
		val, err := sqltypes.BindVariableToValue(bv)
		if err != nil {
			return nil, err
		}
		expr, err := sqlparser.ExprFromValue(val)
		if err != nil {
			return nil, err
		}
		res[name] = expr
	}
	return res, nil
}
