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
)

func TestAlterUserAuth(t *testing.T) {
	mysqlDb := mysql_db.CreateEmptyMySQLDb()
	mysqlDb.SetEnabled(true)

	ed := mysqlDb.Editor()
	ed.PutUser(&mysql_db.User{
		User:         "user1",
		Host:         "%",
		PrivilegeSet: mysql_db.NewPrivilegeSet(),
	})
	ed.PutUser(&mysql_db.User{
		User:         "user1",
		Host:         "10.9.9.%",
		PrivilegeSet: mysql_db.NewPrivilegeSet(),
	})
	ed.PutUser(&mysql_db.User{
		User:         "user1",
		Host:         "localhost",
		PrivilegeSet: mysql_db.NewPrivilegeSet(),
	})
	ed.PutUser(&mysql_db.User{
		User:         "user2",
		Host:         "%",
		PrivilegeSet: mysql_db.NewPrivilegeSet(),
	})
	ed.PutUser(&mysql_db.User{
		User:         "subnetuser",
		Host:         "10.9.9.%",
		PrivilegeSet: mysql_db.NewPrivilegeSet(),
	})

	createUserPrivs := mysql_db.NewPrivilegeSet()
	createUserPrivs.AddGlobalStatic(sql.PrivilegeType_CreateUser)
	ed.PutUser(&mysql_db.User{
		User:         "creator",
		Host:         "localhost",
		PrivilegeSet: createUserPrivs,
	})

	updateMysqlPrivs := mysql_db.NewPrivilegeSet()
	updateMysqlPrivs.AddDatabase("mysql", sql.PrivilegeType_Update)
	ed.PutUser(&mysql_db.User{
		User:         "updater",
		Host:         "localhost",
		PrivilegeSet: updateMysqlPrivs,
	})
	ed.Close()

	cat := &sql.MapCatalog{
		Databases: map[string]sql.Database{
			"mysql": mysqlDb,
		},
	}
	handler := defaultAuthorizationHandler{cat: cat}

	tests := []struct {
		name           string
		client         sql.Client
		query          string
		expectDenied   bool
		expectedErrStr string
	}{
		{
			name:   "wildcard host account can alter itself with explicit percent",
			client: sql.Client{User: "user1", Address: "192.168.1.10"},
			query:  "ALTER USER 'user1'@'%' IDENTIFIED BY 'newpass'",
		},
		{
			name:   "wildcard host account can alter itself with omitted host",
			client: sql.Client{User: "user1", Address: "192.168.1.10"},
			query:  "ALTER USER 'user1' IDENTIFIED BY 'newpass'",
		},
		{
			name:   "subnet host account can alter itself",
			client: sql.Client{User: "subnetuser", Address: "10.9.9.5"},
			query:  "ALTER USER 'subnetuser'@'10.9.9.%' IDENTIFIED BY 'newpass'",
		},
		{
			name:           "wildcard host account cannot alter same user on another host",
			client:         sql.Client{User: "user1", Address: "192.168.1.10"},
			query:          "ALTER USER 'user1'@'10.9.9.%' IDENTIFIED BY 'newpass'",
			expectDenied:   true,
			expectedErrStr: "command denied to user 'user1'@'%'",
		},
		{
			name:           "wildcard host account cannot alter same user on localhost",
			client:         sql.Client{User: "user1", Address: "192.168.1.10"},
			query:          "ALTER USER 'user1'@'localhost' IDENTIFIED BY 'newpass'",
			expectDenied:   true,
			expectedErrStr: "command denied to user 'user1'@'%'",
		},
		{
			name:           "wildcard host account cannot alter same user on client ip",
			client:         sql.Client{User: "user1", Address: "192.168.1.10"},
			query:          "ALTER USER 'user1'@'192.168.1.10' IDENTIFIED BY 'newpass'",
			expectDenied:   true,
			expectedErrStr: "command denied to user 'user1'@'%'",
		},
		{
			name:           "wildcard host account cannot alter another username",
			client:         sql.Client{User: "user1", Address: "192.168.1.10"},
			query:          "ALTER USER 'user2'@'%' IDENTIFIED BY 'newpass'",
			expectDenied:   true,
			expectedErrStr: "command denied to user 'user1'@'%'",
		},
		{
			name:   "localhost account can alter itself",
			client: sql.Client{User: "user1", Address: "127.0.0.1"},
			query:  "ALTER USER 'user1'@'localhost' IDENTIFIED BY 'newpass'",
		},
		{
			name:           "localhost account cannot alter same user with wildcard host",
			client:         sql.Client{User: "user1", Address: "127.0.0.1"},
			query:          "ALTER USER 'user1'@'%' IDENTIFIED BY 'newpass'",
			expectDenied:   true,
			expectedErrStr: "command denied to user 'user1'@'localhost'",
		},
		{
			name:           "localhost account cannot alter same user with omitted host",
			client:         sql.Client{User: "user1", Address: "127.0.0.1"},
			query:          "ALTER USER 'user1' IDENTIFIED BY 'newpass'",
			expectDenied:   true,
			expectedErrStr: "command denied to user 'user1'@'localhost'",
		},
		{
			name:           "localhost account cannot alter same user with empty host",
			client:         sql.Client{User: "user1", Address: "127.0.0.1"},
			query:          "ALTER USER 'user1'@'' IDENTIFIED BY 'newpass'",
			expectDenied:   true,
			expectedErrStr: "command denied to user 'user1'@'localhost'",
		},
		{
			name:           "localhost account cannot alter same user with 127.0.0.1 host",
			client:         sql.Client{User: "user1", Address: "127.0.0.1"},
			query:          "ALTER USER 'user1'@'127.0.0.1' IDENTIFIED BY 'newpass'",
			expectDenied:   true,
			expectedErrStr: "command denied to user 'user1'@'localhost'",
		},
		{
			name:           "localhost account cannot alter same user on subnet host",
			client:         sql.Client{User: "user1", Address: "127.0.0.1"},
			query:          "ALTER USER 'user1'@'10.9.9.%' IDENTIFIED BY 'newpass'",
			expectDenied:   true,
			expectedErrStr: "command denied to user 'user1'@'localhost'",
		},
		{
			name:   "account with CREATE USER privilege can alter any account",
			client: sql.Client{User: "creator", Address: "localhost"},
			query:  "ALTER USER 'user1'@'10.9.9.%' IDENTIFIED BY 'newpass'",
		},
		{
			name:   "account with UPDATE on mysql can alter any account",
			client: sql.Client{User: "updater", Address: "localhost"},
			query:  "ALTER USER 'user1'@'10.9.9.%' IDENTIFIED BY 'newpass'",
		},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			stmt, err := ast.Parse(tt.query)
			require.NoError(t, err)
			ddl, ok := stmt.(*ast.DDL)
			require.True(t, ok)

			sess := sql.NewBaseSessionWithClientServer("", tt.client, 1)
			ctx := sql.NewContext(context.Background(), sql.WithSession(sess))

			err = handler.HandleAuth(ctx, nil, ddl.Auth)
			if tt.expectDenied {
				require.Error(t, err)
				require.True(t, sql.ErrPrivilegeCheckFailed.Is(err), "expected ErrPrivilegeCheckFailed, got: %v", err)
				require.Equal(t, tt.expectedErrStr, err.Error())
			} else {
				require.NoError(t, err)
			}
		})
	}

	t.Run("missing host in TargetNames returns error", func(t *testing.T) {
		sess := sql.NewBaseSessionWithClientServer("", sql.Client{User: "user1", Address: "192.168.1.10"}, 1)
		ctx := sql.NewContext(context.Background(), sql.WithSession(sess))
		err := handler.HandleAuth(ctx, nil, ast.AuthInformation{
			AuthType:    ast.AuthType_ALTER_USER,
			TargetType:  ast.AuthTargetType_Ignore,
			TargetNames: []string{"user1"},
		})
		require.EqualError(t, err, "ALTER_USER expected 2 TargetNames")
	})
}
