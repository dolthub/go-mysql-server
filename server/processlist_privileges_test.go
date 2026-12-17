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

package server_test

import (
	"context"
	"fmt"
	"net"
	"sort"
	"testing"
	"time"

	vsql "github.com/dolthub/vitess/go/mysql"
	"github.com/stretchr/testify/require"

	sqle "github.com/dolthub/go-mysql-server"
	"github.com/dolthub/go-mysql-server/memory"
	"github.com/dolthub/go-mysql-server/server"
	gsql "github.com/dolthub/go-mysql-server/sql"
	"github.com/dolthub/go-mysql-server/sql/mysql_db"
)

// TestProcessListPrivileges checks MySQL's rules for seeing and killing other users' threads: without PROCESS a user
// lists only their own threads, and without SUPER or CONNECTION_ADMIN a user may KILL only their own threads.
func TestProcessListPrivileges(t *testing.T) {
	engine, host, port := startAuthTestServer(t)
	connect := func(user string) *vsql.Conn {
		conn, err := vsql.Connect(context.Background(), &vsql.ConnParams{
			Host:  host,
			Port:  port,
			Uname: user,
			Pass:  "pw",
		})
		require.NoError(t, err)
		t.Cleanup(conn.Close)
		return conn
	}

	root, err := vsql.Connect(context.Background(), &vsql.ConnParams{Host: host, Port: port, Uname: "root"})
	require.NoError(t, err)
	t.Cleanup(root.Close)
	for _, q := range []string{
		"CREATE USER a IDENTIFIED BY 'pw'",
		"CREATE USER b IDENTIFIED BY 'pw'",
		"CREATE USER p IDENTIFIED BY 'pw'",
		"CREATE USER ca IDENTIFIED BY 'pw'",
		"CREATE USER s IDENTIFIED BY 'pw'",
		"GRANT PROCESS ON *.* TO p",
		"GRANT CONNECTION_ADMIN ON *.* TO ca",
		"GRANT SUPER ON *.* TO s",
	} {
		_, err := root.ExecuteFetch(q, 1, false)
		require.NoError(t, err, q)
	}

	// b runs a long query that the others try to see and kill.
	startSleep := func(conn *vsql.Conn) <-chan error {
		done := make(chan error, 1)
		go func() {
			_, err := conn.ExecuteFetch("SELECT SLEEP(30), 'secret'", 1, false)
			done <- err
		}()
		require.Eventually(t, func() bool {
			for _, p := range engine.ProcessList.Processes() {
				if p.Connection == conn.ConnectionID && p.Command == gsql.ProcessCommandQuery {
					return true
				}
			}
			return false
		}, 10*time.Second, 10*time.Millisecond)
		return done
	}
	requireKilled := func(done <-chan error) {
		select {
		case err := <-done:
			require.Error(t, err)
		case <-time.After(10 * time.Second):
			t.Fatal("query did not stop after KILL")
		}
	}

	a, a2 := connect("a"), connect("a")
	b := connect("b")
	bDone := startSleep(b)

	listUsers := func(conn *vsql.Conn, query string) []string {
		res, err := conn.ExecuteFetch(query, 100, false)
		require.NoError(t, err, query)
		var users []string
		for _, row := range res.Rows {
			users = append(users, row[0].ToString())
		}
		sort.Strings(users)
		return users
	}
	require.Equal(t, []string{"a", "a"}, listUsers(a, "SELECT user FROM information_schema.processlist"))
	require.Equal(t, []string{"a", "a", "b", "p", "root"}, listUsers(connect("p"), "SELECT user FROM information_schema.processlist"))
	for _, query := range []string{"SHOW PROCESSLIST", "SHOW FULL PROCESSLIST"} {
		res, err := a.ExecuteFetch(query, 100, false)
		require.NoError(t, err, query)
		require.Len(t, res.Rows, 2, query)
		for _, row := range res.Rows {
			require.Equal(t, "a", row[1].ToString(), query)
		}
	}
	// SUPER implies every privilege in GMS, PROCESS included.
	require.Len(t, listUsers(connect("s"), "SELECT user FROM information_schema.processlist"), 6)

	requireSQLError := func(err error, code int) {
		t.Helper()
		var sqlErr *vsql.SQLError
		require.ErrorAs(t, err, &sqlErr)
		require.Equal(t, code, sqlErr.Number(), sqlErr.Error())
	}

	// a can't kill b's thread, with or without PROCESS, and b keeps running.
	for _, user := range []string{"a", "p"} {
		conn := connect(user)
		for _, kill := range []string{"KILL QUERY %d", "KILL %d", "KILL CONNECTION %d"} {
			_, err = conn.ExecuteFetch(fmt.Sprintf(kill, b.ConnectionID), 1, false)
			requireSQLError(err, vsql.ERKillDenied)
		}
	}
	select {
	case err := <-bDone:
		t.Fatalf("b's query stopped after a denied KILL: %v", err)
	default:
	}

	// Unknown thread ids are an error rather than a silent success.
	_, err = a.ExecuteFetch("KILL QUERY 99999", 1, false)
	requireSQLError(err, vsql.ERNoSuchThread)
	_, err = root.ExecuteFetch("KILL 99999", 1, false)
	requireSQLError(err, vsql.ERNoSuchThread)

	// a can kill its own other thread without any privilege.
	a2Done := startSleep(a2)
	_, err = a.ExecuteFetch(fmt.Sprintf("KILL QUERY %d", a2.ConnectionID), 1, false)
	require.NoError(t, err)
	requireKilled(a2Done)

	// CONNECTION_ADMIN and SUPER may kill anyone.
	_, err = connect("ca").ExecuteFetch(fmt.Sprintf("KILL QUERY %d", b.ConnectionID), 1, false)
	require.NoError(t, err)
	requireKilled(bDone)
	bDone = startSleep(b)
	_, err = connect("s").ExecuteFetch(fmt.Sprintf("KILL %d", b.ConnectionID), 1, false)
	require.NoError(t, err)
	requireKilled(bDone)

	res, err := root.ExecuteFetch("SHOW GRANTS FOR ca", 10, false)
	require.NoError(t, err)
	require.Equal(t, "GRANT CONNECTION_ADMIN ON *.* TO `ca`@`%`", res.Rows[len(res.Rows)-1][0].ToString())
	_, err = root.ExecuteFetch("REVOKE CONNECTION_ADMIN ON *.* FROM ca", 1, false)
	require.NoError(t, err)
}

// startAuthTestServer boots a go-mysql-server over TCP with privileges enabled. root has no password.
func startAuthTestServer(t *testing.T) (engine *sqle.Engine, host string, port int) {
	t.Helper()
	listener, err := net.Listen("tcp", "127.0.0.1:0")
	require.NoError(t, err)
	pro := memory.NewDBProvider(memory.NewDatabase("mydb"))
	engine = sqle.NewDefault(pro)
	engine.Analyzer.Catalog.MySQLDb.AddRootAccount()
	engine.Analyzer.Catalog.MySQLDb.SetPersister(&mysql_db.NoopPersister{})

	sessionBuilder := func(ctx context.Context, c *vsql.Conn, addr string) (gsql.Session, error) {
		user, _ := c.UserData.(gsql.MysqlConnectionUser)
		client := gsql.Client{Address: user.Host, User: user.User, Capabilities: c.Capabilities}
		return memory.NewSession(gsql.NewBaseSessionWithClientServerWithVariables(addr, client, c.ConnectionID, engine.Variables()), pro), nil
	}
	s, err := server.NewServer(server.Config{Listener: listener}, engine, gsql.ContextFactoryWithVariables(engine.Variables()), sessionBuilder, nil)
	require.NoError(t, err)
	go func() {
		_ = s.Start()
	}()
	t.Cleanup(func() { s.Close() })
	return engine, "127.0.0.1", listener.Addr().(*net.TCPAddr).Port
}
