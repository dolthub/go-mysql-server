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
	"testing"
	"time"

	vsql "github.com/dolthub/vitess/go/mysql"
	"github.com/stretchr/testify/require"

	"github.com/dolthub/go-mysql-server/server"
)

// TestGetLockKillQuery checks that KILL QUERY stops a GET_LOCK that is waiting for a lock held by another session.
func TestGetLockKillQuery(t *testing.T) {
	engine, host, port := startWatcherTestServer(t, server.Config{})
	connect := func() *vsql.Conn {
		conn, err := vsql.Connect(context.Background(), &vsql.ConnParams{Host: host, Port: port, Uname: "root", DbName: "mydb"})
		require.NoError(t, err)
		t.Cleanup(conn.Close)
		return conn
	}
	holder, waiter, admin := connect(), connect(), connect()
	res, err := holder.ExecuteFetch("SELECT GET_LOCK('l', 0)", 1, false)
	require.NoError(t, err)
	require.Equal(t, "1", res.Rows[0][0].ToString())

	for _, timeout := range []int{-1, 3600} {
		done := make(chan error, 1)
		go func() {
			_, err := waiter.ExecuteFetch(fmt.Sprintf("SELECT GET_LOCK('l', %d)", timeout), 1, false)
			done <- err
		}()
		require.Eventually(t, func() bool {
			return runningQueries(engine) == 1
		}, 10*time.Second, 10*time.Millisecond)
		_, err = admin.ExecuteFetch(fmt.Sprintf("KILL QUERY %d", waiter.ConnectionID), 1, false)
		require.NoError(t, err)
		select {
		case err := <-done:
			require.Error(t, err)
		case <-time.After(10 * time.Second):
			t.Fatalf("GET_LOCK with timeout %d kept waiting after KILL QUERY", timeout)
		}
		require.Eventually(t, func() bool {
			return runningQueries(engine) == 0
		}, 10*time.Second, 10*time.Millisecond)
	}

	// The waiter's connection still works, and the lock is still the holder's.
	res, err = waiter.ExecuteFetch("SELECT IS_USED_LOCK('l') = CONNECTION_ID()", 1, false)
	require.NoError(t, err)
	require.Equal(t, "0", res.Rows[0][0].ToString())
}
