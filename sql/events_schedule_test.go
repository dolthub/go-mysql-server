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

package sql

import (
	"testing"
	"time"

	"github.com/stretchr/testify/require"
)

func TestNextExecutionTimeKeepsFixedSchedule(t *testing.T) {
	start := time.Date(2026, 12, 1, 0, 0, 0, 0, time.UTC)
	hour := time.Hour
	for _, tc := range []struct {
		name            string
		now, last, want time.Duration
		ends, expired   bool
	}{
		{"future start", -hour, -hour, 0, false, false},
		{"missed runs", 5*hour + 30*time.Minute, 3 * hour, 6 * hour, false, false},
		{"late execution", 6*hour + time.Second, 6*hour + time.Second, 7 * hour, false, false},
		{"exact boundary is not repeated", 6 * hour, 6 * hour, 7 * hour, false, false},
		{"fractional wake-up", 6*hour + time.Millisecond, 6 * hour, 7 * hour, false, false},
		{"next boundary equals ends", 5*hour + 30*time.Minute, 3 * hour, 6 * hour, true, false},
		{"next boundary exceeds ends", 6 * hour, 3 * hour, 0, true, true},
	} {
		t.Run(tc.name, func(t *testing.T) {
			event := EventDefinition{Starts: start, LastExecuted: start.Add(tc.last), ExecuteEvery: "1 HOUR",
				HasEnds: tc.ends, Ends: start.Add(6 * hour)}
			next, ended, overflow, err := event.NextExecutionTime(start.Add(tc.now))
			require.NoError(t, err)
			require.False(t, overflow)
			require.Equal(t, tc.expired, ended)
			if !ended {
				require.Equal(t, start.Add(tc.want), next)
			}
		})
	}
}

// A gap larger than a time.Duration still lands on the original second of the minute.
func TestNextExecutionTimeAfterLongGap(t *testing.T) {
	event := EventDefinition{
		Starts:       time.Date(1700, 1, 1, 0, 0, 30, 0, time.UTC),
		ExecuteEvery: "1 MINUTE",
	}
	now := time.Date(2026, 12, 1, 5, 0, 20, 0, time.UTC)
	next, ended, overflow, err := event.NextExecutionTime(now)
	require.NoError(t, err)
	require.False(t, ended)
	require.False(t, overflow)
	require.Equal(t, now.Add(10*time.Second), next)
}
