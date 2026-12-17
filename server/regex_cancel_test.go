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

//go:build cgo && !gms_pure_go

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

// catastrophicRegexQuery backtracks for hours without regexp_time_limit, so it only stops early when cancelled.
const catastrophicRegexQuery = "SELECT REGEXP_LIKE(REPEAT('a', 40), '^(a+)+$x')"

// TestRegexCancellation verifies that KILL QUERY and a client disconnect stop a regex match that is running without a
// time limit, rather than leaving it running until it finishes.
func TestRegexCancellation(t *testing.T) {
	tests := []struct {
		name   string
		cancel func(t *testing.T, admin, conn *vsql.Conn)
	}{
		{
			name: "KILL QUERY",
			cancel: func(t *testing.T, admin, conn *vsql.Conn) {
				_, err := admin.ExecuteFetch(fmt.Sprintf("KILL QUERY %d", conn.ConnectionID), 1, false)
				require.NoError(t, err)
			},
		},
		{
			name: "KILL CONNECTION",
			cancel: func(t *testing.T, admin, conn *vsql.Conn) {
				_, err := admin.ExecuteFetch(fmt.Sprintf("KILL %d", conn.ConnectionID), 1, false)
				require.NoError(t, err)
			},
		},
		{
			name: "client disconnect",
			cancel: func(t *testing.T, admin, conn *vsql.Conn) {
				require.NoError(t, conn.Conn.Close())
			},
		},
	}
	for _, test := range tests {
		t.Run(test.name, func(t *testing.T) {
			engine, host, port := startWatcherTestServer(t, server.Config{})
			connect := func() *vsql.Conn {
				conn, err := vsql.Connect(context.Background(), &vsql.ConnParams{
					Host:   host,
					Port:   port,
					Uname:  "root",
					DbName: "mydb",
				})
				require.NoError(t, err)
				t.Cleanup(conn.Close)
				return conn
			}
			admin := connect()
			_, err := admin.ExecuteFetch("SET GLOBAL regexp_time_limit = 0", 1, false)
			require.NoError(t, err)

			conn := connect()
			queryDone := make(chan error, 1)
			go func() {
				_, err := conn.ExecuteFetch(catastrophicRegexQuery, 1, false)
				queryDone <- err
			}()
			require.Eventually(t, func() bool {
				return runningQueries(engine) > 0
			}, 10*time.Second, 10*time.Millisecond, "query never started running on server")
			// Give the query time to get into the match.
			time.Sleep(200 * time.Millisecond)
			require.Equal(t, 1, runningQueries(engine), "query finished before it was cancelled")

			test.cancel(t, admin, conn)

			require.Eventually(t, func() bool {
				return runningQueries(engine) == 0
			}, 10*time.Second, 20*time.Millisecond, "regex kept running after it was cancelled")
			select {
			case err := <-queryDone:
				require.Error(t, err)
			case <-time.After(10 * time.Second):
				t.Fatal("client query did not return after it was cancelled")
			}
		})
	}
}
