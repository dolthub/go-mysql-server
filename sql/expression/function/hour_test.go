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

package function

import (
	"testing"
	"time"

	"github.com/stretchr/testify/require"

	"github.com/dolthub/go-mysql-server/sql"
	"github.com/dolthub/go-mysql-server/sql/expression"
	"github.com/dolthub/go-mysql-server/sql/types"
	"github.com/dolthub/go-mysql-server/testutils"
)

func TestTime_Hour(t *testing.T) {
	ctx := sql.NewEmptyContext()
	f := NewHour(ctx, expression.NewGetField(0, types.LongText, "foo", false))
	nowTime := time.Now().UTC()

	testCases := []struct {
		name     string
		row      sql.Row
		expected any
		err      bool
		warn     bool
	}{
		{"null date", sql.NewRow(nil), nil, false, false},
		{"invalid type", sql.NewRow([]byte{0, 1, 2}), nil, false, true},
		{"date as string", sql.NewRow(stringDate), 14, false, false},
		{"date as time", sql.NewRow(nowTime), nowTime.Hour(), false, false},
		{"time as string", sql.NewRow("13:04:05"), 13, false, false},
		{"negative time as string", sql.NewRow("-25:02:03"), 25, false, false},
		{"extended time value", sql.NewRow(types.Timespan(25 * time.Hour / time.Microsecond)), 25, false, false},
		{"negative time value", sql.NewRow(types.Timespan(-(25*time.Hour + 2*time.Minute + 3*time.Second) / time.Microsecond)), 25, false, false},
		{"overflow time string", sql.NewRow("1000:00:00"), 838, false, true},
		{"date as digits", sql.NewRow("20240229123456"), 12, false, false},
		{"time with surrounding spaces", sql.NewRow(" 10:11:12 "), 10, false, true},
		{"truncated zero", sql.NewRow(" 00:00:00"), 0, false, true},
		{"date without time", sql.NewRow("2024-02-29"), 0, false, true},
		{"empty string", sql.NewRow(""), nil, false, true},
		{"space only", sql.NewRow(" "), nil, false, true},
		{"string wrapper", sql.NewRow(testutils.NewMockStringWrapper("13:04:05")), 13, false, false},
	}

	for _, tt := range testCases {
		t.Run(tt.name, func(t *testing.T) {
			require := require.New(t)
			ctx := sql.NewEmptyContext()
			val, err := f.Eval(ctx, tt.row)
			if tt.err {
				require.Error(err)
			} else {
				require.NoError(err)
				require.Equal(tt.expected, val)
				if tt.warn {
					require.NotEmpty(ctx.Session.Warnings())
				} else {
					require.Empty(ctx.Session.Warnings())
				}
			}
		})
	}
}
