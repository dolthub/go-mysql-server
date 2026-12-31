// Copyright 2020-2021 Dolthub, Inc.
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
	"fmt"
	"os"
	"strconv"
	"strings"
	"sync"
	"sync/atomic"

	"github.com/dolthub/vitess/go/sqltypes"
	querypb "github.com/dolthub/vitess/go/vt/proto/query"
	"github.com/dolthub/vitess/go/vt/sqlparser"
	"github.com/pkg/errors"

	"github.com/dolthub/go-mysql-server/eventscheduler"
	"github.com/dolthub/go-mysql-server/sql"
	"github.com/dolthub/go-mysql-server/sql/analyzer"
	"github.com/dolthub/go-mysql-server/sql/expression"
	"github.com/dolthub/go-mysql-server/sql/expression/function"
	"github.com/dolthub/go-mysql-server/sql/plan"
	"github.com/dolthub/go-mysql-server/sql/planbuilder"
	"github.com/dolthub/go-mysql-server/sql/procedures"
	"github.com/dolthub/go-mysql-server/sql/rowexec"
	"github.com/dolthub/go-mysql-server/sql/transform"
	"github.com/dolthub/go-mysql-server/sql/types"
	"github.com/dolthub/go-mysql-server/sql/variables"
	_ "github.com/dolthub/go-mysql-server/sql/variables"
)

const experimentalFlag = "GMS_EXPERIMENTAL"

var ExperimentalGMS bool

func init() {
	ExperimentalGMS = os.Getenv(experimentalFlag) != ""
}

// Config for the Engine.
type Config struct {
	// EngineVariables supplies independent variable state for this engine.
	// A nil value creates a fresh bundle for this engine.
	EngineVariables *sql.EngineVariables
	// VersionPostfix to display with the `VERSION()` UDF.
	VersionPostfix string
	// TemporaryUsers adds any users that should be included when the engine is created. By default, authentication is
	// disabled, and including any users here will enable authentication. All users in this list will have full access.
	// This field is only temporary, and will be removed as development on users and authentication continues.
	TemporaryUsers []TemporaryUser
	// IsReadOnly sets the engine to disallow modification queries.
	IsReadOnly     bool
	IsServerLocked bool
	// IncludeRootAccount adds the root account (with no password) to the list of accounts, and also enables
	// authentication.
	IncludeRootAccount bool
}

// TemporaryUser is a user that will be added to the engine. This is for temporary use while the remaining features
// are implemented. Replaces the old "auth.New..." functions for adding a user.
type TemporaryUser struct {
	Username string
	Password string
}

// Engine is a SQL engine.
type Engine struct {
	variables         *sql.EngineVariables
	Parser            sql.Parser
	ProcessList       sql.ProcessList
	Analyzer          *analyzer.Analyzer
	LS                *sql.LockSubsystem
	MemoryManager     *sql.MemoryManager
	BackgroundThreads *sql.BackgroundThreads
	mu                *sync.Mutex
	EventScheduler    *eventscheduler.EventScheduler
	ReadOnly          atomic.Bool
	IsServerLocked    bool
	Version           sql.AnalyzerVersion
}

var _ sql.StatementRunner = (*Engine)(nil)

type ColumnWithRawDefault struct {
	SqlColumn *sql.Column
	Default   string
}

// New creates a new Engine with custom configuration. To create an Engine with
// the default settings use `NewDefault`. Should call Engine.Close() to finalize
// dependency lifecycles.
func New(a *analyzer.Analyzer, cfg *Config) *Engine {
	if cfg == nil {
		cfg = &Config{}
	}

	if cfg.IncludeRootAccount {
		a.Catalog.MySQLDb.AddRootAccount()
	}

	ls := sql.NewLockSubsystem()

	engineVars := cfg.EngineVariables
	if engineVars == nil {
		engineVars = variables.NewEngineVariables()
	}

	emptyCtx := sql.NewContextWithVariables(context.Background(), engineVars)

	if _, ok := a.Catalog.Function(emptyCtx, "", "version"); !ok {
		a.Catalog.RegisterFunction(emptyCtx, sql.FunctionN{
			Name: "version",
			Fn:   function.NewVersion(cfg.VersionPostfix),
		})
	}

	a.Catalog.RegisterFunction(emptyCtx, function.GetLockingFuncs(emptyCtx, ls)...)

	processList := NewProcessListWithVariables(engineVars)
	ret := &Engine{
		variables:         engineVars,
		Analyzer:          a,
		MemoryManager:     sql.NewMemoryManager(sql.ProcessMemory),
		ProcessList:       processList,
		LS:                ls,
		BackgroundThreads: sql.NewBackgroundThreads(),
		IsServerLocked:    cfg.IsServerLocked,
		mu:                &sync.Mutex{},
		EventScheduler:    nil,
		Parser:            sql.GetParser(a.Overrides),
	}
	ret.ReadOnly.Store(cfg.IsReadOnly)
	a.Runner = ret
	a.ExecBuilder.Runner = ret
	return ret
}

// Variables returns the variable registries used by this engine.
func (e *Engine) Variables() *sql.EngineVariables { return e.variables }

// NewContext creates a context and session from this engine's variable state.
func (e *Engine) NewContext(ctx context.Context, opts ...sql.ContextOption) *sql.Context {
	return sql.NewContextWithVariables(ctx, e.variables, opts...)
}

// checkVariableOwnership rejects conflicting context and session ownership
// before an entrypoint can read SQL mode, increment counters, or start a transaction.
func (e *Engine) checkVariableOwnership(ctx *sql.Context) error {
	if ctx == nil || ctx.Session == nil {
		return fmt.Errorf("engine variable ownership: context and session are required")
	}
	sessionVars := ctx.Session.EngineVariables()
	if sessionVars != nil && ctx.EngineVariables() != sessionVars {
		return fmt.Errorf("engine variable ownership: context and session belong to different engines")
	}
	if ctx.EngineVariables() != e.variables || sessionVars != e.variables {
		return fmt.Errorf("engine variable ownership: context or session belongs to another engine")
	}
	return nil
}

// NewDefault creates a new default Engine.
func NewDefault(pro sql.DatabaseProvider) *Engine {
	return New(analyzer.NewDefault(pro), nil)
}

func (e *Engine) newBinder(ctx *sql.Context) *planbuilder.Builder {
	binder := planbuilder.New(ctx, e.Analyzer.Catalog, e.EventScheduler)
	binder.SetSubqueryEvaluator(e.Analyzer.EvalSubquery)
	return binder
}

// AnalyzeQuery analyzes a query and returns its sql.Node
func (e *Engine) AnalyzeQuery(
	ctx *sql.Context,
	query string,
) (sql.Node, error) {
	if err := e.checkVariableOwnership(ctx); err != nil {
		return nil, err
	}
	binder := e.newBinder(ctx)
	parsed, _, _, qFlags, err := binder.Parse(query, nil, false)
	if err != nil {
		return nil, err
	}
	return e.Analyzer.Analyze(ctx, parsed, nil, qFlags)
}

// PrepareQuery returns a partially analyzed query
func (e *Engine) PrepareQuery(
	ctx *sql.Context,
	query string,
) (sql.Node, error) {
	if err := e.checkVariableOwnership(ctx); err != nil {
		return nil, err
	}
	query = sql.RemoveSpaceAndDelimiter(query, ';')
	stmt, _, err := e.Parser.ParseOneWithOptions(ctx, query, sql.LoadSqlMode(ctx).ParserOptions())
	if err != nil {
		return nil, err
	}

	return e.PrepareParsedQuery(ctx, query, query, stmt)
}

// PrepareParsedQuery returns a partially analyzed query for the parsed statement provided
func (e *Engine) PrepareParsedQuery(
	ctx *sql.Context,
	statementKey, query string,
	stmt sqlparser.Statement,
) (sql.Node, error) {
	if err := e.checkVariableOwnership(ctx); err != nil {
		return nil, err
	}
	autocommit, err := plan.IsSessionAutocommit(ctx)
	if err != nil {
		return nil, err
	}
	if !autocommit && ctx.GetTransaction() == nil {
		// Preparing a statement doesn't start a transaction in MySQL. With autocommit off, one left open here would fix
		// the snapshot and access mode of the statements that follow.
		defer ctx.SetTransaction(nil)
	}
	// Make sure there is an active transaction if one hasn't been started yet
	e.beginTransaction(ctx)

	binder := e.newBinder(ctx)
	node, _, err := binder.BindOnly(stmt, query, nil)
	if err != nil {
		return nil, err
	}

	ctx.Session.PrepareQuery(statementKey, query, stmt)

	return node, nil
}

// Query executes a query.
func (e *Engine) Query(ctx *sql.Context, query string) (sql.Schema, sql.RowIter, *sql.QueryFlags, error) {
	return e.QueryWithBindings(ctx, query, nil, nil, nil)
}

func clearWarnings(ctx *sql.Context, node sql.Node) {
	if ctx == nil || ctx.Session == nil {
		return
	}

	switch n := node.(type) {
	case *plan.Offset, *plan.Limit:
		// `show warning limit x offset y` is valid, so we need to recurse
		clearWarnings(ctx, n.Children()[0])
	case *plan.Set:
		// We want to maintain warnings when setting the warnings_lock variable.
		// Set statements also can't produce warnings, so we don't care about clearing them.
	case plan.ShowWarnings:
		// ShowWarnings should not clear the warnings, but should still reset the warning count.
		ctx.ClearWarningCount()
	default:
		ctx.ClearWarnings()
	}
}

func bindingsToExprs(ctx *sql.Context, bindings map[string]*querypb.BindVariable) (map[string]sql.Expression, error) {
	res := make(map[string]sql.Expression, len(bindings))
	for k, v := range bindings {
		v, err := sqltypes.NewValue(v.Type, v.Value)
		if err != nil {
			return nil, err
		}
		switch {
		case v.Type() == sqltypes.Year:
			v, _, err := types.Year.Convert(ctx, string(v.ToBytes()))
			if err != nil {
				return nil, err
			}
			res[k] = expression.NewLiteral(v, types.Year)
		case sqltypes.IsSigned(v.Type()):
			v, err := strconv.ParseInt(string(v.ToBytes()), 0, 64)
			if err != nil {
				return nil, err
			}
			t := types.Int64
			c, _, err := t.Convert(ctx, v)
			if err != nil {
				return nil, err
			}
			res[k] = expression.NewLiteral(c, t)
		case sqltypes.IsUnsigned(v.Type()):
			v, err := strconv.ParseUint(string(v.ToBytes()), 0, 64)
			if err != nil {
				return nil, err
			}
			t := types.Uint64
			c, _, err := t.Convert(ctx, v)
			if err != nil {
				return nil, err
			}
			res[k] = expression.NewLiteral(c, t)
		case sqltypes.IsFloat(v.Type()):
			v, err := strconv.ParseFloat(string(v.ToBytes()), 64)
			if err != nil {
				return nil, err
			}
			t := types.Float64
			c, _, err := t.Convert(ctx, v)
			if err != nil {
				return nil, err
			}
			res[k] = expression.NewLiteral(c, t)
		case v.Type() == sqltypes.Decimal:
			v, _, err := types.InternalDecimalType.Convert(ctx, string(v.ToBytes()))
			if err != nil {
				return nil, err
			}
			res[k] = expression.NewLiteral(v, types.InternalDecimalType)
		case v.Type() == sqltypes.Bit:
			t := types.MustCreateBitType(types.BitTypeMaxBits)
			v, _, err := t.Convert(ctx, v.ToBytes())
			if err != nil {
				return nil, err
			}
			res[k] = expression.NewLiteral(v, t)
		case v.Type() == sqltypes.Null:
			res[k] = expression.NewLiteral(nil, types.Null)
		case v.Type() == sqltypes.Blob || v.Type() == sqltypes.VarBinary || v.Type() == sqltypes.Binary:
			t, err := types.CreateBinary(v.Type(), int64(len(v.ToBytes())))
			if err != nil {
				return nil, err
			}
			v, _, err := t.Convert(ctx, v.ToBytes())
			if err != nil {
				return nil, err
			}
			res[k] = expression.NewLiteral(v, t)
		case v.Type() == sqltypes.Text || v.Type() == sqltypes.VarChar || v.Type() == sqltypes.Char:
			t, err := types.CreateStringWithDefaults(v.Type(), int64(len(v.ToBytes())))
			if err != nil {
				return nil, err
			}
			v, _, err := t.Convert(ctx, v.ToBytes())
			if err != nil {
				return nil, err
			}
			res[k] = expression.NewLiteral(v, t)
		case v.Type() == sqltypes.Date || v.Type() == sqltypes.Datetime || v.Type() == sqltypes.Timestamp:
			precision := 6
			if v.Type() == sqltypes.Date {
				precision = 0
			}
			t, err := types.CreateDatetimeType(v.Type(), precision)
			if err != nil {
				return nil, err
			}
			v, _, err := t.Convert(ctx, string(v.ToBytes()))
			if err != nil {
				return nil, err
			}
			res[k] = expression.NewLiteral(v, t)
		case v.Type() == sqltypes.Time:
			t := types.Time
			v, _, err := t.Convert(ctx, string(v.ToBytes()))
			if err != nil {
				return nil, err
			}
			res[k] = expression.NewLiteral(v, t)
		default:
			return nil, sql.ErrUnsupportedFeature.New(v.Type().String())
		}
	}
	return res, nil
}

// QueryWithBindings executes the query given with the bindings provided.
// If parsed is non-nil, it will be used instead of parsing the query from text.
func (e *Engine) QueryWithBindings(ctx *sql.Context, query string, parsed sqlparser.Statement, bindings map[string]sqlparser.Expr, qFlags *sql.QueryFlags) (sch sql.Schema, iter sql.RowIter, retFlags *sql.QueryFlags, err error) {
	if err = e.checkVariableOwnership(ctx); err != nil {
		return nil, nil, nil, err
	}
	defer clearAutocommitOnError(ctx, &err)

	sql.IncrementStatusVariable(ctx, "Questions", 1)

	query = sql.RemoveSpaceAndDelimiter(query, ';')

	parsed, binder, err := e.preparedStatement(ctx, query, parsed, bindings)
	if err != nil {
		return nil, nil, nil, err
	}

	// Give the integrator a chance to reject the session before proceeding
	// TODO: this check doesn't belong here
	err = ctx.Session.ValidateSession(ctx)
	if err != nil {
		return nil, nil, nil, err
	}

	startsTransaction := ctx.GetTransaction() == nil
	err = e.beginTransaction(ctx)
	if err != nil {
		return nil, nil, nil, err
	}

	// planbuilding can produce warnings, so we need to preserve them
	numPrevWarnings := len(ctx.Session.Warnings())
	bound, qFlags, err := e.bindQuery(ctx, query, parsed, bindings, binder, qFlags)
	if err != nil {
		return nil, nil, nil, err
	}
	newWarnings := ctx.Session.Warnings()[numPrevWarnings:]
	clearWarnings(ctx, bound)
	// restore new warnings (backwards because they are in reverse order)
	for i := len(newWarnings) - 1; i >= 0; i-- {
		ctx.Session.Warn(newWarnings[i])
	}

	analyzed, err := e.analyzeNode(ctx, query, bound, qFlags)
	if err != nil {
		return nil, nil, nil, err
	}

	if plan.NodeRepresentsSelect(ctx, analyzed) {
		sql.IncrementStatusVariable(ctx, "Com_select", 1)
	}

	if bindCtx := binder.BindCtx(); bindCtx != nil {
		if unused := bindCtx.UnusedBindings(); len(unused) > 0 {
			return nil, nil, nil, fmt.Errorf("invalid arguments. expected: %d, found: %d", len(bindCtx.Bindings)-len(unused), len(bindCtx.Bindings))
		}
	}

	err = e.readOnlyCheck(analyzed)
	if err != nil {
		return nil, nil, nil, err
	}
	updateTransactionScope(ctx, bound, qFlags, startsTransaction)

	iter, err = e.Analyzer.ExecBuilder.Build(ctx, analyzed, nil)
	if err != nil {
		return nil, nil, nil, err
	}

	iter, sch, err = rowexec.FinalizeIters(ctx, analyzed, qFlags, iter, e.Analyzer.Overrides.CountMatchedRowsOnUpdate)
	if err != nil {
		return nil, nil, nil, err
	}

	if sch == nil {
		sch = analyzed.Schema(ctx)
	}

	return sch, iter, qFlags, nil
}

// PrepQueryPlanForExecution prepares a query plan for execution and returns the result schema with a row iterator to
// begin spooling results
func (e *Engine) PrepQueryPlanForExecution(ctx *sql.Context, _ string, plan sql.Node, qFlags *sql.QueryFlags) (sch sql.Schema, iter sql.RowIter, retFlags *sql.QueryFlags, err error) {
	if err = e.checkVariableOwnership(ctx); err != nil {
		return nil, nil, nil, err
	}
	defer clearAutocommitOnError(ctx, &err)

	// Give the integrator a chance to reject the session before proceeding
	// TODO: this check doesn't belong here
	err = ctx.Session.ValidateSession(ctx)
	if err != nil {
		return nil, nil, nil, err
	}

	err = e.beginTransaction(ctx)
	if err != nil {
		return nil, nil, nil, err
	}

	err = e.readOnlyCheck(plan)
	if err != nil {
		return nil, nil, nil, err
	}

	iter, err = e.Analyzer.ExecBuilder.Build(ctx, plan, nil)
	if err != nil {
		return nil, nil, nil, err
	}

	iter, sch, err = rowexec.FinalizeIters(ctx, plan, qFlags, iter, e.Analyzer.Overrides.CountMatchedRowsOnUpdate)
	if err != nil {
		return nil, nil, nil, err
	}

	if sch == nil {
		sch = plan.Schema(ctx)
	}

	return sch, iter, qFlags, nil
}

// BoundQueryPlan returns query plan for the given statement with the given bindings applied
func (e *Engine) BoundQueryPlan(ctx *sql.Context, query string, parsed sqlparser.Statement, bindings map[string]sqlparser.Expr) (node sql.Node, err error) {
	if err = e.checkVariableOwnership(ctx); err != nil {
		return nil, err
	}
	defer clearAutocommitOnError(ctx, &err)

	if parsed == nil {
		return nil, errors.New("parsed statement must not be nil")
	}

	query = sql.RemoveSpaceAndDelimiter(query, ';')

	binder := e.newBinder(ctx)
	binder.SetBindings(bindings)

	// Begin a transaction if necessary (no-op if one is in flight)
	err = e.beginTransaction(ctx)
	if err != nil {
		return nil, err
	}

	bound, qFlags, err := e.bindQuery(ctx, query, parsed, bindings, binder, nil)
	if err != nil {
		return nil, err
	}

	analyzed, err := e.analyzeNode(ctx, query, bound, qFlags)
	if err != nil {
		return nil, err
	}

	if bindCtx := binder.BindCtx(); bindCtx != nil {
		if unused := bindCtx.UnusedBindings(); len(unused) > 0 {
			return nil, fmt.Errorf("invalid arguments. expected: %d, found: %d", len(bindCtx.Bindings)-len(unused), len(bindCtx.Bindings))
		}
	}

	return analyzed, nil
}

func (e *Engine) preparedStatement(ctx *sql.Context, query string, parsed sqlparser.Statement, bindings map[string]sqlparser.Expr) (sqlparser.Statement, *planbuilder.Builder, error) {
	preparedAst, _, preparedDataFound := ctx.Session.GetPreparedQuery(query)

	// This means that we have bindings but no prepared statement cached, which occurs in tests and in the
	// dolthub/driver package. We prepare the statement from the query string in this case
	if !preparedDataFound && len(bindings) > 0 {
		// TODO: pull this out into its own method for this specific use case
		parsed = nil
		_, err := e.PrepareQuery(ctx, query)
		if err != nil {
			return nil, nil, err
		}

		preparedAst, _, preparedDataFound = ctx.Session.GetPreparedQuery(query)
	}

	binder := e.newBinder(ctx)
	if preparedDataFound {
		parsed = preparedAst
		binder.SetBindings(bindings)
	}

	return parsed, binder, nil
}

func (e *Engine) analyzeNode(ctx *sql.Context, query string, bound sql.Node, qFlags *sql.QueryFlags) (sql.Node, error) {
	switch n := bound.(type) {
	case *plan.PrepareQuery:
		sqlMode := sql.LoadSqlMode(ctx)
		prepare := n.PrepStmt
		preparedQuery := prepare.Expr
		if strings.HasPrefix(prepare.Expr, "@") {
			val, err := expression.NewUserVar(strings.TrimPrefix(prepare.Expr, "@")).Eval(ctx, nil)
			if err != nil {
				return nil, err
			}

			strVal, _, err := types.LongText.Convert(ctx, val)
			if err != nil {
				return nil, err
			}

			if strVal == nil {
				preparedQuery = "NULL"
			} else {
				preparedQuery = strVal.(string)
			}
		}

		cacheStmt, parsedQuery, _, err := e.Parser.ParseWithOptions(ctx, preparedQuery, ';', false, sqlMode.ParserOptions())
		if err != nil {
			return nil, err
		}

		ctx.Session.PrepareQuery(n.Name, parsedQuery, cacheStmt)
		return bound, nil
	case *plan.DeallocateQuery:
		if _, _, ok := ctx.Session.GetPreparedQuery(n.Name); !ok {
			return nil, sql.ErrUnknownPreparedStatement.New(n.Name)
		}
		ctx.Session.UnprepareQuery(n.Name)
		return bound, nil
	default:
		return e.Analyzer.Analyze(ctx, bound, nil, qFlags)
	}
}

// bindQuery binds any bind variables to the plan node or query given and returns it.
// |parsed| is the parsed AST without bindings applied, if the statement was previously parsed / prepared.
// If it wasn't (|parsed| is nil), then the query is parsed.
func (e *Engine) bindQuery(ctx *sql.Context, query string, parsed sqlparser.Statement, bindings map[string]sqlparser.Expr, binder *planbuilder.Builder, qFlags *sql.QueryFlags) (sql.Node, *sql.QueryFlags, error) {
	var bound sql.Node
	var err error
	if parsed == nil {
		bound, _, _, qFlags, err = binder.Parse(query, qFlags, false)
		if err != nil {
			return nil, nil, err
		}
	} else {
		bound, qFlags, err = binder.BindOnly(parsed, query, qFlags)
		if err != nil {
			return nil, nil, err
		}
	}

	// ExecuteQuery nodes have their own special var binding step
	eq, ok := bound.(*plan.ExecuteQuery)
	if ok {
		return e.bindExecuteQueryNode(ctx, query, eq, bindings, binder)
	}

	return bound, qFlags, nil
}

// bindExecuteQueryNode binds a prepared statement referenced by EXECUTE, preserving the original prepared SQL text
// and query flags.
func (e *Engine) bindExecuteQueryNode(ctx *sql.Context, query string, eq *plan.ExecuteQuery, bindings map[string]sqlparser.Expr, binder *planbuilder.Builder) (sql.Node, *sql.QueryFlags, error) {
	prep, prepQuery, ok := ctx.Session.GetPreparedQuery(eq.Name)
	if !ok {
		return nil, nil, sql.ErrUnknownPreparedStatement.New(eq.Name)
	}

	// A procedure called from a trigger is checked when it's called, but the statements it prepares aren't known then.
	if ctx.IsSubStatement() {
		if err := procedures.SubStatementError(ctx, e.Analyzer.Catalog, prep); err != nil {
			return nil, nil, err
		}
	}

	// todo validate expected and actual args -- not just count, by name
	// if prep.ArgCount() < 1 {
	//	return nil, nil, fmt.Errorf("invalid bind variable count: expected %d, found %d", prep.ArgCount(), len(bindings))
	// }

	// TODO: overwrite the current binding if bindings are not empty???
	tempBindings := make(map[string]sql.Expression)
	for i, binding := range eq.BindVars {
		if userVar, ok := binding.(*expression.UserVar); ok {
			t, val, err := ctx.GetUserVariable(ctx, userVar.Name)
			if err != nil {
				return nil, nil, err
			}

			if t == nil {
				t = types.Null
			}

			if val != nil {
				val, _, err = t.Promote().Convert(ctx, val)
				if err != nil {
					return nil, nil, err
				}
			}

			tempBindings[fmt.Sprintf("v%d", i+1)] = expression.NewLiteral(val, t)
		} else {
			tempBindings[fmt.Sprintf("v%d", i)] = binding
		}
	}

	if len(tempBindings) == 0 {
		binder.SetBindings(bindings)
	} else {
		binder.SetBindingsWithExpr(tempBindings)
	}

	if prepQuery == "" {
		prepQuery = query
	}

	bound, qFlags, err := binder.BindOnly(prep, prepQuery, nil)
	if err != nil {
		return nil, nil, err
	}

	return bound, qFlags, nil
}

// clearAutocommitOnError clears an implicitly created autocommit transaction when `err` holds an error.
func clearAutocommitOnError(ctx *sql.Context, err *error) {
	if *err == nil {
		return
	}
	if clearErr := clearAutocommitTransaction(ctx); clearErr != nil {
		*err = errors.Wrap(*err, "unable to clear autocommit transaction: "+clearErr.Error())
	}
}

// clearAutocommitTransaction unsets the transaction from the current session if it is an implicitly
// created autocommit transaction. This enables the next request to have an autocommit transaction
// correctly started.
func clearAutocommitTransaction(ctx *sql.Context) error {
	// The GetIgnoreAutoCommit property essentially says the current transaction is an explicit,
	// user-created transaction and we should not process autocommit. So, if it's set, then we
	// don't need to do anything here to clear implicit transaction state.
	//
	// TODO: This logic would probably read more clearly if we could just ask the session/ctx if the
	//       current transaction is automatically created or explicitly created by the caller.
	if ctx.GetIgnoreAutoCommit() {
		return nil
	}

	// A query run from an interpreted function is part of the statement running the function, which owns the
	// transaction. AddTransactionCommittingIter doesn't commit for such a query, so it doesn't end the transaction
	// here either.
	if ctx.IsInterpreted() {
		return nil
	}

	autocommit, err := plan.IsSessionAutocommit(ctx)
	if err != nil {
		return err
	}

	if autocommit {
		ctx.SetTransaction(nil)
	}

	return nil
}

// CloseSession deletes session specific prepared statement data
func (e *Engine) CloseSession(connID uint32) {
	e.mu.Lock()
	defer e.mu.Unlock()
}

// updateTransactionScope determines how |bound|, which has passed analysis, affects the lifetime of its transaction and
// of the access mode set by SET TRANSACTION. |startedTransaction| is whether the transaction began with this statement.
func updateTransactionScope(ctx *sql.Context, bound sql.Node, qFlags *sql.QueryFlags, startedTransaction bool) {
	if ctx.IsInterpreted() || ctx.GetIgnoreAutoCommit() {
		return
	}
	if analyzer.UsesTransaction(ctx, bound, qFlags) {
		ctx.Session.ConsumeNextTransactionCharacteristic()
		return
	}
	// In MySQL a SET that reads no tables doesn't start a transaction. Ending the one started here lets a new
	// @@transaction_read_only apply to the statement that follows when autocommit is off.
	if _, isSet := bound.(*plan.Set); isSet && startedTransaction {
		qFlags.Set(sql.QFlagEndTransaction)
	}
}

func (e *Engine) beginTransaction(ctx *sql.Context) error {
	if ctx.GetTransaction() != nil {
		return nil
	}

	ctx.GetLogger().Tracef("beginning new transaction")
	ts, ok := ctx.Session.(sql.TransactionSession)
	if ok {
		characteristic, err := ctx.Session.NextTransactionCharacteristic(ctx)
		if err != nil {
			return err
		}
		tx, err := ts.StartTransaction(ctx, characteristic)
		if err != nil {
			return err
		}

		ctx.SetTransaction(tx)
	}

	return nil
}

func (e *Engine) Close() error {
	if e.EventScheduler != nil {
		e.EventScheduler.Close()
	}
	for _, p := range e.ProcessList.Processes() {
		e.ProcessList.Kill(p.Connection)
	}
	return e.BackgroundThreads.Shutdown()
}

func (e *Engine) WithBackgroundThreads(b *sql.BackgroundThreads) *Engine {
	e.BackgroundThreads = b
	return e
}

func (e *Engine) IsReadOnly() bool {
	return e.ReadOnly.Load()
}

// readOnlyCheck checks to see if the query is valid with the modification setting of the engine.
func (e *Engine) readOnlyCheck(node sql.Node) error {
	// Note: We only compute plan.IsReadOnly if the server is in one of
	// these two modes, since otherwise it is simply wasted work.
	if e.IsReadOnly() && !plan.IsReadOnly(node) {
		return sql.ErrReadOnly.New()
	}
	if e.IsServerLocked && !plan.IsReadOnly(node) {
		return sql.ErrDatabaseWriteLocked.New()
	}
	return nil
}

func (e *Engine) EngineAnalyzer() *analyzer.Analyzer {
	return e.Analyzer
}

func (e *Engine) EngineEventScheduler() sql.EventScheduler {
	return e.EventScheduler
}

// InitializeEventScheduler initializes the EventScheduler for the engine with the given sql.Context
// getter function, |ctxGetterFunc, the EventScheduler |status|, and the |period| for the event scheduler
// to check for events to execute. If |period| is less than 1, then it is ignored and the default period
// (30s currently) is used. |opts| configure the EventScheduler, for example to start it suspended. This function also
// initializes the EventScheduler of the analyzer of this engine.
func (e *Engine) InitializeEventScheduler(ctxGetterFunc func() (*sql.Context, error), status eventscheduler.SchedulerStatus, period int, opts ...eventscheduler.Option) error {
	getter := ctxGetterFunc
	ctxGetterFunc = func() (*sql.Context, error) {
		ctx, err := getter()
		if err != nil {
			return nil, err
		}
		if err := e.checkVariableOwnership(ctx); err != nil {
			return nil, err
		}
		return ctx, nil
	}
	var err error
	e.EventScheduler, err = eventscheduler.InitEventScheduler(e.Analyzer, e.BackgroundThreads, ctxGetterFunc, status, e.executeEvent, period, opts...)
	if err != nil {
		return err
	}
	switch status {
	case eventscheduler.SchedulerOn, eventscheduler.SchedulerOff, eventscheduler.SchedulerDisabled:
		e.bindEventSchedulerVariable(status)
	}
	return nil
}

// bindEventSchedulerVariable replaces this engine's `event_scheduler` system variable with one whose value is the
// EventScheduler's |status| and whose changes set the EventScheduler's status. Like a persisted value, |status| is also
// the definition's default.
func (e *Engine) bindEventSchedulerVariable(status eventscheduler.SchedulerStatus) {
	es := e.EventScheduler
	e.variables.System.AddSystemVariables([]sql.SystemVariable{
		variables.NewEventSchedulerSystemVariable(string(status), func(_ *sql.Context, _ sql.SystemVariableScope, v sql.SystemVarValue) error {
			s, ok := v.Val.(string)
			if !ok {
				return sql.ErrInvalidSystemVariableValue.New("event_scheduler", v.Val)
			}
			return es.SetStatus(eventscheduler.SchedulerStatus(strings.ToUpper(s)))
		}),
	})
}

// executeEvent executes an event with this Engine. The event is executed against the |dbName| database, and by the
// account identified by |username| and |address|. The entire CREATE EVENT statement is passed in as the |createEventStatement|
// parameter, but only the body of the event is executed. (The CREATE EVENT statement is passed in to support event
// bodies that contain multiple statements in a BEGIN/END block.) If any problems are encounterd, the error return
// value will be populated.
func (e *Engine) executeEvent(ctx *sql.Context, dbName, createEventStatement, username, address string) (err error) {
	defer clearAutocommitOnError(ctx, &err)

	// the event must be executed against the correct database and with the definer's identity
	ctx.SetCurrentDatabase(dbName)
	ctx.Session.SetClient(sql.Client{User: username, Address: address})

	// Analyze the CREATE EVENT statement
	planTree, err := e.AnalyzeQuery(ctx, createEventStatement)
	if err != nil {
		return err
	}

	// and pull out the event body/definition
	createEventNode, err := findCreateEventNode(ctx, planTree)
	if err != nil {
		return err
	}
	definitionNode := createEventNode.DefinitionNode

	// Build an iterator to execute the event body
	iter, err := e.Analyzer.ExecBuilder.Build(ctx, definitionNode, nil)
	if err != nil {
		return err
	}

	iter, _, err = rowexec.FinalizeIters(ctx, definitionNode, nil, iter, e.Analyzer.Overrides.CountMatchedRowsOnUpdate)
	if err != nil {
		return err
	}

	// Drain the iterate to execute the event body/definition
	// NOTE: No row data is returned for an event; we just need to execute the statements
	_, err = sql.RowIterToRows(ctx, iter)
	return err
}

// findCreateEventNode searches |planTree| for the first plan.CreateEvent node and
// returns it. If no matching node was found, the returned CreateEvent node will be
// nil and an error will be populated.
func findCreateEventNode(ctx *sql.Context, planTree sql.Node) (*plan.CreateEvent, error) {
	// Search through the node to find the first CREATE EVENT node, and then grab its body
	var targetNode sql.Node
	transform.InspectWithOpaque(ctx, planTree, func(ctx *sql.Context, node sql.Node) bool {
		if cen, ok := node.(*plan.CreateEvent); ok {
			targetNode = cen
			return false
		}
		return true
	})

	if targetNode == nil {
		return nil, fmt.Errorf("unable to find create event node in plan tree: %v", planTree)
	}

	createEventNode, ok := targetNode.(*plan.CreateEvent)
	if !ok {
		return nil, fmt.Errorf("unable to find create event node in plan tree: %v", planTree)
	}

	return createEventNode, nil
}
