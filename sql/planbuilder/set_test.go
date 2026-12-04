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

package planbuilder

import (
	"context"
	"testing"

	ast "github.com/dolthub/vitess/go/vt/sqlparser"
	"github.com/stretchr/testify/require"

	"github.com/dolthub/go-mysql-server/sql"
	"github.com/dolthub/go-mysql-server/sql/mysql_db"
	"github.com/dolthub/go-mysql-server/sql/plan"
)

type testMySQLCatalog struct {
	sql.Catalog
	mysqlDb *mysql_db.MySQLDb
}

func (c testMySQLCatalog) Database(_ *sql.Context, db string) (sql.Database, error) {
	if db == "mysql" {
		return c.mysqlDb, nil
	}
	return nil, sql.ErrDatabaseNotFound.New(db)
}

func TestCheckSetScopePrivilege(t *testing.T) {
	mysqlDb := mysql_db.CreateEmptyMySQLDb()
	mysqlDb.SetEnabled(true)

	ed := mysqlDb.Editor()
	ed.PutUser(&mysql_db.User{
		User:         "unpriv",
		Host:         "localhost",
		PrivilegeSet: mysql_db.NewPrivilegeSet(),
	})

	sysVarPrivs := mysql_db.NewPrivilegeSet()
	sysVarPrivs.AddGlobalDynamic(false, plan.DynamicPrivilege_SystemVariablesAdmin)
	ed.PutUser(&mysql_db.User{
		User:         "sysvar",
		Host:         "localhost",
		PrivilegeSet: sysVarPrivs,
	})

	superPrivs := mysql_db.NewPrivilegeSet()
	superPrivs.AddGlobalStatic(sql.PrivilegeType_Super)
	ed.PutUser(&mysql_db.User{
		User:         "super",
		Host:         "localhost",
		PrivilegeSet: superPrivs,
	})
	ed.Close()

	handler := defaultAuthorizationHandler{cat: testMySQLCatalog{mysqlDb: mysqlDb}}
	newCtx := func(user string) (*sql.Context, sql.AuthorizationQueryState) {
		sess := sql.NewBaseSessionWithClientServer("127.0.0.1", sql.Client{User: user, Address: "localhost"}, 1)
		ctx := sql.NewContext(context.Background(), sql.WithSession(sess))
		return ctx, handler.NewQueryState(ctx)
	}

	globalScopes := []ast.SetScope{
		ast.SetScope_Global,
		ast.SetScope_Persist,
		ast.SetScope_PersistOnly,
	}
	localScopes := []ast.SetScope{
		ast.SetScope_None,
		ast.SetScope_Session,
		ast.SetScope_User,
		SetScope_TransactionLocal,
	}

	t.Run("unprivileged user rejected for global scopes", func(t *testing.T) {
		ctx, state := newCtx("unpriv")
		for _, scope := range globalScopes {
			err := checkSetScopePrivilege(ctx, handler, state, scope)
			require.Error(t, err)
			require.True(t, sql.ErrSpecificAccessDenied.Is(err))
			require.Equal(t, "Access denied; you need (at least one of) the SUPER or SYSTEM_VARIABLES_ADMIN privilege(s) for this operation", err.Error())
		}
		for _, scope := range localScopes {
			require.NoError(t, checkSetScopePrivilege(ctx, handler, state, scope))
		}
	})

	t.Run("SYSTEM_VARIABLES_ADMIN user allowed for global scopes without SUPER", func(t *testing.T) {
		ctx, state := newCtx("sysvar")
		for _, scope := range globalScopes {
			require.NoError(t, checkSetScopePrivilege(ctx, handler, state, scope))
		}
		// SYSTEM_VARIABLES_ADMIN must not imply SUPER.
		err := handler.HandleAuth(ctx, state, ast.AuthInformation{
			AuthType:   ast.AuthType_SUPER,
			TargetType: ast.AuthTargetType_Global,
		})
		require.Error(t, err)
		require.True(t, sql.ErrPrivilegeCheckFailed.Is(err))
	})

	t.Run("SUPER user allowed for global scopes", func(t *testing.T) {
		ctx, state := newCtx("super")
		for _, scope := range globalScopes {
			require.NoError(t, checkSetScopePrivilege(ctx, handler, state, scope))
		}
	})
}

func TestSystemVariablesAdminIsValidDynamic(t *testing.T) {
	priv := plan.Privilege{
		Type:    plan.PrivilegeType_Dynamic,
		Dynamic: plan.DynamicPrivilege_SystemVariablesAdmin,
	}
	require.True(t, priv.IsValidDynamic())
}
