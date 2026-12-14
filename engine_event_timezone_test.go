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

package sqle

import (
	"context"
	"testing"
	"time"

	"github.com/stretchr/testify/require"

	"github.com/dolthub/go-mysql-server/memory"
	"github.com/dolthub/go-mysql-server/sql"
	"github.com/dolthub/go-mysql-server/sql/analyzer"
	"github.com/dolthub/go-mysql-server/sql/variables"
)

// TestEventDefaultStartsInNonUTCTimezone checks that an event without STARTS, created or altered on a server whose
// time zone isn't UTC, stores its default STARTS in UTC like every other event time, so the stored CREATE EVENT
// statement reloads at the same instant.
func TestEventDefaultStartsInNonUTCTimezone(t *testing.T) {
	now := time.Date(2026, 12, 14, 14, 21, 52, 0, time.FixedZone("UTC+1", 3600))
	db := memory.NewDatabase("mydb")
	pro := memory.NewDBProvider(db)
	vars := variables.NewEngineVariables()
	e := New(analyzer.NewDefault(pro), &Config{EngineVariables: vars})
	newCtx := func() *sql.Context {
		ctx := e.NewContext(context.Background(), sql.WithSession(memory.NewSession(sql.NewBaseSessionWithVariables(vars), pro)))
		ctx.SetCurrentDatabase("mydb")
		return ctx
	}

	require.NoError(t, sql.RunWithNowFunc(func() time.Time { return now }, func() error {
		queryEngineVariables(t, e, newCtx(), "CREATE EVENT created ON SCHEDULE EVERY 1 HOUR DISABLE DO SELECT 1")
		queryEngineVariables(t, e, newCtx(), "CREATE EVENT altered ON SCHEDULE EVERY 1 HOUR STARTS '2030-01-01 10:00:00' DISABLE DO SELECT 1")
		queryEngineVariables(t, e, newCtx(), "ALTER EVENT altered ON SCHEDULE EVERY 2 HOUR")
		require.Equal(t, []sql.Row{
			{"altered", "2026-12-14 14:21:52"},
			{"created", "2026-12-14 14:21:52"},
		}, queryEngineVariables(t, e, newCtx(), "SELECT event_name, starts FROM information_schema.events ORDER BY 1"))
		return nil
	}))

	events, _, err := db.GetEvents(newCtx())
	require.NoError(t, err)
	require.Len(t, events, 2)
	for _, ev := range events {
		require.True(t, ev.Starts.Equal(now), "%s starts at %v", ev.Name, ev.Starts)
		require.Contains(t, ev.CreateEventStatement(), "STARTS '2026-12-14 13:21:52'", ev.Name)
	}
}
