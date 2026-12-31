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

package sql

import (
	"context"
	"fmt"
	"strings"
	"sync"
	"sync/atomic"

	"github.com/dolthub/vitess/go/mysql"
	"github.com/dolthub/vitess/go/vt/sqlparser"
	"github.com/sirupsen/logrus"
)

type preparedQuery struct {
	stmt  sqlparser.Statement
	query string
}

// nextTransaction is the access mode set for a single transaction by SET TRANSACTION.
type nextTransaction struct {
	characteristic TransactionCharacteristic
	isSet          bool
	// started is whether a transaction has started with this access mode.
	started bool
}

// BaseSession is the basic session implementation. Integrators should typically embed this type into their custom
// session implementations to get base functionality.
type BaseSession struct {
	tx               Transaction
	nextTx           nextTransaction
	privilegeSet     PrivilegeSet
	userVars         SessionUserVariables
	logger           *logrus.Entry
	locks            map[string]bool
	storedProcParams map[string]*StoredProcParam
	systemVars       map[string]SystemVarValue
	sessionDefaults  map[string]interface{}
	statusVars       map[string]StatusVarValue
	engineVariables  *EngineVariables
	localSysVars     map[string]SystemVarValue
	preparedQueries  map[string]preparedQuery
	cachedQueries    map[string]sqlparser.Statement // TODO: limit size
	lastQueryInfo    *LastQueryInfo
	idxReg           *IndexRegistry
	viewReg          *ViewRegistry
	transactionDb    string
	queriedDb        string
	currentDB        string
	addr             string
	client           Client
	// locksMu guards locks, which lock functions can update from any goroutine evaluating a statement.
	locksMu sync.Mutex
	// warningMu guards warnings, warningCount and warningLock, which the row iterator and deferred projections
	// can update concurrently while a result is spooled.
	warningMu        sync.Mutex
	warnings         []*Warning
	privSetCounter   uint64
	id               uint32
	warningCount     uint16
	charset          CharacterSetID
	warningLock      bool
	ignoreAutocommit bool
	inCall           bool
}

func (s *BaseSession) GetLogger() *logrus.Entry {

	if s.logger == nil {
		s.logger = s.newLogger()
	}
	return s.logger
}

func (s *BaseSession) newLogger() *logrus.Entry {
	log := logrus.StandardLogger()
	return logrus.NewEntry(log)
}

func (s *BaseSession) SetLogger(logger *logrus.Entry) {
	s.logger = logger
}

func (s *BaseSession) SetIgnoreAutoCommit(ignore bool) {
	s.ignoreAutocommit = ignore
}

func (s *BaseSession) GetIgnoreAutoCommit() bool {
	return s.ignoreAutocommit
}

var _ Session = (*BaseSession)(nil)

// EngineVariables returns the bundle used when this session was constructed,
// or nil for a session created without one, such as by NewBaseSession.
func (s *BaseSession) EngineVariables() *EngineVariables { return s.engineVariables }

// lookupSystemVariable returns the definition and global value of a system
// variable. A session without engine variables has no system variables.
func (s *BaseSession) lookupSystemVariable(name string) (SystemVariable, interface{}, bool) {
	if s.engineVariables == nil {
		return nil, nil, false
	}
	return s.engineVariables.System.GetGlobal(name)
}

func (s *BaseSession) SetTransactionDatabase(dbName string) {
	s.transactionDb = dbName
}

func (s *BaseSession) GetTransactionDatabase() string {
	return s.transactionDb
}

// Address returns the server address.
func (s *BaseSession) Address() string { return s.addr }

// Client returns session's client information.
func (s *BaseSession) Client() Client { return s.client }

// SetClient implements the Session interface.
func (s *BaseSession) SetClient(c Client) {
	s.client = c
}

// GetAllSessionVariables implements the Session interface.
func (s *BaseSession) GetAllSessionVariables() map[string]interface{} {
	m := make(map[string]interface{})

	addVar := func(k string, v SystemVarValue) {
		if sysType, ok := v.Var.GetType().(SetType); ok {
			if sv, ok := v.Val.(uint64); ok {
				if svStr, err := sysType.BitsToString(sv); err == nil {
					m[k] = svStr
				}
				return
			}
		}
		m[k] = v.Val
	}
	for k, v := range s.systemVars {
		addVar(k, v)
	}
	if s.engineVariables != nil {
		registry := s.engineVariables.System
		for name := range registry.GetAllGlobalVariables() {
			if _, snapshotted := s.systemVars[name]; snapshotted {
				continue
			}
			definition, value, ok := registry.GetGlobal(name)
			if ok && definition != nil && definition.IsGlobalOnly() {
				m[name] = value
			}
		}
	}
	// Values set with transaction-local scope override the session values
	for k, v := range s.localSysVars {
		addVar(k, v)
	}
	return m
}

// SetSessionVariable implements the Session interface.
func (s *BaseSession) SetSessionVariable(ctx *Context, sysVarName string, value interface{}) error {
	sysVarName = strings.ToLower(sysVarName)
	sysVar, ok := s.systemVars[sysVarName]

	// Since we initialized the system variables in this session at session start time, any variables that were added since that time
	// will need to be added dynamically here.
	// TODO: fix this with proper session lifecycle management
	sv := sysVar.Var
	if !ok {
		sv, _, ok = s.lookupSystemVariable(sysVarName)
		if !ok {
			return ErrUnknownSystemVariable.New(sysVarName)
		}
	}

	// Global-only variables are not snapshotted into the session, so check
	// read-only status here for both paths, matching MySQL's error precedence.
	if sv.IsReadOnly() {
		return ErrSystemVariableReadOnly.New(sysVarName)
	}
	return s.setSessVar(ctx, sv, value, false)
}

// InitSessionVariable implements the Session interface and is used to initialize variables (Including read-only variables)
func (s *BaseSession) InitSessionVariable(ctx *Context, sysVarName string, value interface{}) error {
	sysVar, _, ok := s.lookupSystemVariable(sysVarName)
	if !ok {
		return ErrUnknownSystemVariable.New(sysVarName)
	}
	if sysVar.IsGlobalOnly() {
		return ErrSystemVariableGlobalOnly.New(sysVarName)
	}

	sysVarName = strings.ToLower(sysVarName)
	val, ok := s.systemVars[sysVarName]
	defaultValue, hasDefault := s.sessionDefaults[sysVarName]
	if !hasDefault {
		defaultValue = sysVar.GetDefault()
	}
	if ok && val.Val != defaultValue {
		return ErrSystemVariableReinitialized.New(sysVarName)
	}

	return s.setSessVar(ctx, sysVar, value, true)
}

// InitSessionVariableDefault implements the Session interface and is used to initialize variables (Including read-only variables)
func (s *BaseSession) InitSessionVariableDefault(ctx *Context, sysVarName string, value interface{}) error {
	sysVar, _, ok := s.lookupSystemVariable(sysVarName)
	if !ok {
		return ErrUnknownSystemVariable.New(sysVarName)
	}
	if sysVar.IsGlobalOnly() {
		return ErrSystemVariableGlobalOnly.New(sysVarName)
	}

	svv, err := sysVar.InitValue(ctx, value, false)
	if err != nil {
		return err
	}

	sysVarName = strings.ToLower(sysVarName)
	s.systemVars[sysVarName] = svv
	s.sessionDefaults[sysVarName] = value
	if sysVarName == characterSetResultsSysVarName {
		s.charset = CharacterSet_Unspecified
	}
	return nil
}

func (s *BaseSession) setSessVar(ctx *Context, sysVar SystemVariable, val interface{}, init bool) error {
	var svv SystemVarValue
	var err error
	if init {
		svv, err = sysVar.InitValue(ctx, val, false)
		if err != nil {
			return err
		}
	} else {
		svv, err = sysVar.SetValue(ctx, val, false)
		if err != nil {
			return err
		}
	}
	sysVarName := strings.ToLower(sysVar.GetName())
	if _, ok := s.sessionDefaults[sysVarName]; !ok {
		s.sessionDefaults[sysVarName] = sysVar.GetDefault()
	}
	s.systemVars[sysVarName] = svv
	if sysVarName == characterSetResultsSysVarName {
		s.charset = CharacterSet_Unspecified
	}
	return nil
}

// SetUserVariable implements the Session interface.
func (s *BaseSession) SetUserVariable(ctx *Context, varName string, value interface{}, typ Type) error {
	return s.userVars.SetUserVariable(ctx, varName, value, typ)
}

// GetSessionVariable implements the Session interface
func (s *BaseSession) GetSessionVariable(ctx *Context, sysVarName string) (interface{}, error) {
	sysVarName = strings.ToLower(sysVarName)
	// If the variable has been set with transaction-local scope, the transaction-local value is returned.
	sysVar, ok := s.localSysVars[sysVarName]
	if !ok {
		sysVar, ok = s.systemVars[sysVarName]
	}
	if !ok {
		definition, value, exists := s.lookupSystemVariable(sysVarName)
		if exists && definition != nil && definition.IsGlobalOnly() {
			return value, nil
		}
		return nil, ErrUnknownSystemVariable.New(sysVarName)
	}
	// TODO: this is duplicated from within variables.systemVariableRegistry, suggesting the need for an interface
	if sysType, ok := sysVar.Var.GetType().(SetType); ok {
		if sv, ok := sysVar.Val.(uint64); ok {
			return sysType.BitsToString(sv)
		}
	}
	return sysVar.Val, nil
}

// SetTransactionLocalVariable implements the Session interface.
func (s *BaseSession) SetTransactionLocalVariable(ctx *Context, sysVarName string, value interface{}) error {
	sysVarName = strings.ToLower(sysVarName)
	sysVar, ok := s.systemVars[sysVarName]
	var sv SystemVariable
	if ok {
		sv = sysVar.Var
	} else {
		// See the comment in SetSessionVariable: variables added after session start must be looked up dynamically
		sv, _, ok = s.lookupSystemVariable(sysVarName)
		if !ok {
			return ErrUnknownSystemVariable.New(sysVarName)
		}
	}
	if sv.IsReadOnly() {
		return ErrSystemVariableReadOnly.New(sysVarName)
	}
	if sv.GetLocalScope() == nil {
		return ErrSystemVariableCannotBeSetLocal.New(sysVarName)
	}
	svv, err := sv.SetValue(ctx, value, false)
	if err != nil {
		return err
	}
	if s.localSysVars == nil {
		s.localSysVars = make(map[string]SystemVarValue)
	}
	s.localSysVars[sysVarName] = svv
	return nil
}

// ClearTransactionLocalVariables implements the Session interface.
func (s *BaseSession) ClearTransactionLocalVariables(ctx *Context) error {
	s.localSysVars = nil
	return nil
}

// GetSessionVariableDefault implements the Session interface.
func (s *BaseSession) GetSessionVariableDefault(ctx *Context, sysVarName string) (interface{}, error) {
	sysVarName = strings.ToLower(sysVarName)
	sysVar, ok := s.systemVars[sysVarName]
	if !ok {
		definition, _, exists := s.lookupSystemVariable(sysVarName)
		if exists && definition != nil && definition.IsGlobalOnly() {
			return nil, ErrSystemVariableGlobalOnly.New(sysVarName)
		}
		return nil, ErrUnknownSystemVariable.New(sysVarName)
	}
	// TODO: this is duplicated from within variables.systemVariableRegistry, suggesting the need for an interface
	defaultValue, ok := s.sessionDefaults[sysVarName]
	if !ok {
		defaultValue = sysVar.Var.GetDefault()
	}
	if sysType, ok := sysVar.Var.GetType().(SetType); ok {
		if sv, ok := defaultValue.(uint64); ok {
			return sysType.BitsToString(sv)
		}
	}
	return defaultValue, nil
}

// GetUserVariable implements the Session interface.
func (s *BaseSession) GetUserVariable(ctx *Context, varName string) (Type, interface{}, error) {
	return s.userVars.GetUserVariable(ctx, varName)
}

// GetStatusVariable implements the Session interface.
func (s *BaseSession) GetStatusVariable(_ *Context, statVarName string) (interface{}, error) {
	statVar, ok := s.statusVars[statVarName]
	if !ok {
		return nil, ErrUnknownSystemVariable.New(statVarName)
	}
	return statVar.Value(), nil
}

// SetStatusVariable implements the Session interface.
func (s *BaseSession) SetStatusVariable(_ *Context, statVarName string, val interface{}) error {
	statVar, ok := s.statusVars[statVarName]
	if !ok {
		return ErrUnknownSystemVariable.New(statVarName)
	}
	statVar.Set(val)
	s.statusVars[statVarName] = statVar
	return nil
}

// GetAllStatusVariables implements the Session interface.
func (s *BaseSession) GetAllStatusVariables(_ *Context) map[string]StatusVarValue {
	m := make(map[string]StatusVarValue)
	for k, v := range s.statusVars {
		m[k] = v
	}
	return m
}

// IncrementStatusVariable implements the Session interface.
func (s *BaseSession) IncrementStatusVariable(ctx *Context, statVarName string, val int) {
	if _, ok := s.statusVars[statVarName]; !ok {
		return
	}
	if val < 0 {
		s.statusVars[statVarName].Increment(-(uint64(-val)))
	} else {
		s.statusVars[statVarName].Increment((uint64(val)))
	}
	return
}

// NewStoredProcParam creates a new Stored Procedure Parameter in the Session, overriding any with the same name
func (s *BaseSession) NewStoredProcParam(name string, param *StoredProcParam) *StoredProcParam {
	name = strings.ToLower(name)
	s.storedProcParams[name] = param
	return param
}

// GetStoredProcParam retrieves the named stored procedure parameter from the Session, returning nil if not found.
func (s *BaseSession) GetStoredProcParam(name string) *StoredProcParam {
	name = strings.ToLower(name)
	if param, ok := s.storedProcParams[name]; ok {
		return param
	}
	return nil
}

// SetStoredProcParam sets the named Stored Procedure Parameter from the Session to val and marks it as HasSet.
// If the Parameter has not been initialized, this will throw an error.
func (s *BaseSession) SetStoredProcParam(name string, val any) error {
	param := s.GetStoredProcParam(name)
	if param == nil {
		return fmt.Errorf("variable `%s` could not be found", name)
	}
	param.SetValue(val)
	return nil
}

// IsInCall implements the Session interface.
func (s *BaseSession) IsInCall() bool {
	return s.inCall
}

// SetInCall implements the Session interface.
func (s *BaseSession) SetInCall(inCall bool) {
	s.inCall = inCall
}

// GetCharacterSet returns the character set for this session (defined by the system variable `character_set_connection`).
func (s *BaseSession) GetCharacterSet() CharacterSetID {
	sysVar, _ := s.systemVars[characterSetConnectionSysVarName]
	if sysVar.Val == nil {
		return CharacterSet_Unspecified
	}
	charSet, err := ParseCharacterSet(sysVar.Val.(string))
	if err != nil {
		panic(err) // shouldn't happen
	}
	return charSet
}

// GetCharacterSetResults returns the result character set for this session (defined by the system variable `character_set_results`).
func (s *BaseSession) GetCharacterSetResults() CharacterSetID {
	if s.charset == CharacterSet_Unspecified {
		sysVar, _ := s.systemVars[characterSetResultsSysVarName]
		if sysVar.Val == nil {
			return CharacterSet_Unspecified
		}
		var err error
		s.charset, err = ParseCharacterSet(sysVar.Val.(string))
		if err != nil {
			panic(err) // shouldn't happen
		}
	}
	return s.charset
}

// GetCollation returns the collation for this session (defined by the system variable `collation_connection`).
func (s *BaseSession) GetCollation() CollationID {
	sysVar, ok := s.systemVars[collationConnectionSysVarName]

	// In tests, the collation may not be set because the sys vars haven't been initialized
	if !ok {
		return Collation_Default
	}
	if sysVar.Val == nil {
		return Collation_Unspecified
	}
	valStr := sysVar.Val.(string)
	collation, err := ParseCollation("", valStr, false)
	if err != nil {
		panic(err) // shouldn't happen
	}
	return collation
}

// ValidateSession provides integrators a chance to do any custom validation of this session before any query is executed in it.
func (s *BaseSession) ValidateSession(ctx *Context) error {
	return nil
}

// GetCurrentDatabase gets the current database for this session
func (s *BaseSession) GetCurrentDatabase() string {
	return s.currentDB
}

// SetCurrentDatabase sets the current database for this session
func (s *BaseSession) SetCurrentDatabase(dbName string) {
	s.currentDB = dbName
	logger := s.logger
	if logger == nil {
		logger = s.newLogger()
	}
	s.logger = logger.WithField(ConnectionDbLogField, dbName)
}

func (s *BaseSession) UseDatabase(ctx *Context, db Database) error {
	// Nothing to do for default implementation
	// Integrators should override this method on custom session implementations as necessary
	return nil
}

// ID implements the Session interface.
func (s *BaseSession) ID() uint32 { return s.id }

// SetConnectionId sets the [id] for this session
func (s *BaseSession) SetConnectionId(id uint32) {
	s.id = id
	return
}

// Warn stores the warning in the session.
func (s *BaseSession) Warn(warn *Warning) {
	s.warningMu.Lock()
	defer s.warningMu.Unlock()
	s.warnings = append(s.warnings, warn)
	s.warningCount = uint16(len(s.warnings))
}

// Warnings returns a copy of session warnings (from the most recent - the last one)
// The function implements sql.Session interface
func (s *BaseSession) Warnings() []*Warning {
	s.warningMu.Lock()
	defer s.warningMu.Unlock()
	n := len(s.warnings)
	warns := make([]*Warning, n)
	for i := 0; i < n; i++ {
		warns[i] = s.warnings[n-i-1]
	}
	return warns
}

// LockWarnings locks the session warnings so that they can't be cleared
func (s *BaseSession) LockWarnings() {
	s.warningMu.Lock()
	defer s.warningMu.Unlock()
	s.warningLock = true
}

// UnlockWarnings locks the session warnings so that they can be cleared
func (s *BaseSession) UnlockWarnings() {
	s.warningMu.Lock()
	defer s.warningMu.Unlock()
	s.warningLock = false
}

// ClearWarningCount cleans up session warnings
func (s *BaseSession) ClearWarningCount() {
	s.warningMu.Lock()
	defer s.warningMu.Unlock()
	s.warningCount = 0
}

// ClearWarnings cleans up session warnings
func (s *BaseSession) ClearWarnings() {
	s.warningMu.Lock()
	defer s.warningMu.Unlock()
	if s.warningLock {
		return
	}
	if s.warnings != nil {
		s.warnings = s.warnings[:0]
	}
	s.warningCount = 0
}

// WarningCount returns a number of session warnings
func (s *BaseSession) WarningCount() uint16 {
	s.warningMu.Lock()
	defer s.warningMu.Unlock()
	return s.warningCount
}

// AddLock adds a lock to the set of locks owned by this user which will need to be released if this session terminates
func (s *BaseSession) AddLock(lockName string) error {
	s.locksMu.Lock()
	defer s.locksMu.Unlock()
	s.locks[lockName] = true
	return nil
}

// DelLock removes a lock from the set of locks owned by this user
func (s *BaseSession) DelLock(lockName string) error {
	s.locksMu.Lock()
	defer s.locksMu.Unlock()
	delete(s.locks, lockName)
	return nil
}

// IterLocks iterates through all locks owned by this user
func (s *BaseSession) IterLocks(cb func(name string) error) error {
	// Call |cb| without holding locksMu, so that it can add or delete locks.
	s.locksMu.Lock()
	names := make([]string, 0, len(s.locks))
	for name := range s.locks {
		names = append(names, name)
	}
	s.locksMu.Unlock()

	for _, name := range names {
		if err := cb(name); err != nil {
			return err
		}
	}
	return nil
}

// GetQueriedDatabase implements the Session interface.
func (s *BaseSession) GetQueriedDatabase() string {
	return s.queriedDb
}

// SetQueriedDatabase implements the Session interface.
func (s *BaseSession) SetQueriedDatabase(dbName string) {
	s.queriedDb = dbName
}

func (s *BaseSession) GetIndexRegistry() *IndexRegistry {
	return s.idxReg
}

func (s *BaseSession) GetViewRegistry() *ViewRegistry {
	return s.viewReg
}

func (s *BaseSession) SetIndexRegistry(reg *IndexRegistry) {
	s.idxReg = reg
}

func (s *BaseSession) SetViewRegistry(reg *ViewRegistry) {
	s.viewReg = reg
}

func (s *BaseSession) GetLastQueryInfo() *LastQueryInfo {
	return s.lastQueryInfo
}

// SetNextTransactionCharacteristic implements the Session interface.
func (s *BaseSession) SetNextTransactionCharacteristic(tCharacteristic TransactionCharacteristic) {
	s.nextTx = nextTransaction{characteristic: tCharacteristic, isSet: tCharacteristic != SessionDefault}
}

// NextTransactionCharacteristic implements the Session interface.
func (s *BaseSession) NextTransactionCharacteristic(ctx *Context) (TransactionCharacteristic, error) {
	if s.nextTx.isSet {
		s.nextTx.started = true
		return s.nextTx.characteristic, nil
	}
	readOnly, err := IsSessionTransactionReadOnly(ctx, s)
	if err != nil {
		return ReadWrite, err
	}
	if readOnly {
		return ReadOnly, nil
	}
	return ReadWrite, nil
}

// ConsumeNextTransactionCharacteristic implements the Session interface.
func (s *BaseSession) ConsumeNextTransactionCharacteristic() {
	if s.nextTx.started {
		s.nextTx = nextTransaction{}
	}
}

func (s *BaseSession) GetTransaction() Transaction {
	return s.tx
}

func (s *BaseSession) SetTransaction(tx Transaction) {
	s.tx = tx
}

func (s *BaseSession) GetPrivilegeSet() (PrivilegeSet, uint64) {
	return s.privilegeSet, s.privSetCounter
}

func (s *BaseSession) SetPrivilegeSet(newPs PrivilegeSet, counter uint64) {
	s.privSetCounter = counter
	s.privilegeSet = newPs
}

func (s *BaseSession) PrepareQuery(name, query string, stmt sqlparser.Statement) {
	s.preparedQueries[name] = preparedQuery{stmt: stmt, query: query}
}

func (s *BaseSession) UnprepareQuery(name string) {
	delete(s.preparedQueries, name)
}

func (s *BaseSession) GetPreparedQuery(name string) (sqlparser.Statement, string, bool) {
	pq, ok := s.preparedQueries[name]
	return pq.stmt, pq.query, ok
}

func (s *BaseSession) CacheQuery(query string, stmt sqlparser.Statement) {
	s.cachedQueries[query] = stmt
}

func (s *BaseSession) GetCachedQuery(query string) (sqlparser.Statement, bool) {
	stmt, ok := s.cachedQueries[query]
	return stmt, ok
}

// BaseSessionFromConnectionWithVariables constructs a connection session from
// the supplied engine bundle before any session initialization takes place.
func BaseSessionFromConnectionWithVariables(ctx context.Context, c *mysql.Conn, addr string, vars *EngineVariables) (*BaseSession, error) {
	if err := ValidateEngineVariables(vars); err != nil {
		return nil, err
	}
	host := ""
	user := ""
	mysqlConnectionUser, ok := c.UserData.(MysqlConnectionUser)
	if ok {
		host = mysqlConnectionUser.Host
		user = mysqlConnectionUser.User
	}
	client := Client{Address: host, User: user, Capabilities: c.Capabilities}
	return NewBaseSessionWithClientServerWithVariables(addr, client, c.ConnectionID, vars), nil
}

// NewBaseSessionWithClientServer creates a session with the given client data
// that, like NewBaseSession, is not attached to an engine and has no system or
// status variables. Use NewBaseSessionWithClientServerWithVariables for a
// session that runs queries.
func NewBaseSessionWithClientServer(server string, client Client, id uint32) *BaseSession {
	return newBaseSession(server, client, id, nil)
}

// NewBaseSessionWithClientServerWithVariables binds a complete bundle and
// snapshots its session-scoped system variables.
// A nil or incomplete bundle causes a panic.
func NewBaseSessionWithClientServerWithVariables(server string, client Client, id uint32, vars *EngineVariables) *BaseSession {
	requireEngineVariables(vars)
	return newBaseSession(server, client, id, vars)
}

func newBaseSession(server string, client Client, id uint32, vars *EngineVariables) *BaseSession {
	// TODO: if system variable "activate_all_roles_on_login" if set, activate all roles
	var systemVars map[string]SystemVarValue
	var registry SystemVariableRegistry
	var statusRegistry StatusVariableRegistry
	if vars != nil {
		registry = vars.System
		statusRegistry = vars.Status
	}
	if registry != nil {
		systemVars = registry.NewSessionMap()
	} else {
		systemVars = make(map[string]SystemVarValue)
	}
	var statusVars map[string]StatusVarValue
	if statusRegistry != nil {
		statusVars = statusRegistry.NewSessionMap()
	} else {
		statusVars = make(map[string]StatusVarValue)
	}
	return &BaseSession{
		engineVariables:  vars,
		sessionDefaults:  sessionVariableDefaults(systemVars),
		addr:             server,
		client:           client,
		id:               id,
		systemVars:       systemVars,
		statusVars:       statusVars,
		userVars:         NewUserVars(),
		inCall:           false,
		storedProcParams: make(map[string]*StoredProcParam),
		preparedQueries:  make(map[string]preparedQuery),
		cachedQueries:    make(map[string]sqlparser.Statement),
		idxReg:           NewIndexRegistry(),
		viewReg:          NewViewRegistry(),
		locks:            make(map[string]bool),
		lastQueryInfo:    defaultLastQueryInfo(),
		privSetCounter:   0,
	}
}

// NewBaseSession creates a session that is not attached to an engine. Its
// EngineVariables() is nil, so it has no system or status variables: getting
// or setting one returns ErrUnknownSystemVariable, and Context.SystemVariables()
// and Context.StatusVariables() panic on a context that uses this session and
// has no WithEngineVariables override. It is meant for evaluating expressions
// and for tests that never touch variables. Sessions that run queries must be
// created with NewBaseSessionWithVariables.
func NewBaseSession() *BaseSession {
	return NewBaseSessionWithClientServer("", Client{}, atomic.AddUint32(&autoSessionIDs, 1))
}

// NewBaseSessionWithVariables binds a complete engine bundle and snapshots
// its session-scoped system variables.
// A nil or incomplete bundle causes a panic.
func NewBaseSessionWithVariables(vars *EngineVariables) *BaseSession {
	requireEngineVariables(vars)
	return newBaseSession("", Client{}, atomic.AddUint32(&autoSessionIDs, 1), vars)
}

func sessionVariableDefaults(values map[string]SystemVarValue) map[string]interface{} {
	defaults := make(map[string]interface{}, len(values))
	for name, value := range values {
		defaults[name] = value.Var.GetDefault()
	}
	return defaults
}
