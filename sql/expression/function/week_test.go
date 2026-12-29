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
	"fmt"
	"testing"

	"github.com/stretchr/testify/require"

	"github.com/dolthub/go-mysql-server/sql"
	"github.com/dolthub/go-mysql-server/sql/expression"
	"github.com/dolthub/go-mysql-server/sql/types"
)

func TestCalcDaynr(t *testing.T) {
	require.EqualValues(t, calcDaynr(0, 0, 0), 0)
	require.EqualValues(t, calcDaynr(9999, 12, 31), 3652424)
	require.EqualValues(t, calcDaynr(1970, 1, 1), 719528)
	require.EqualValues(t, calcDaynr(2006, 12, 16), 733026)
	require.EqualValues(t, calcDaynr(10, 1, 2), 3654)
	require.EqualValues(t, calcDaynr(2008, 2, 20), 733457)
}

func TestCalcWeek(t *testing.T) {
	_, w := calcWeek(2008, 2, 20, weekMode(0))

	_, w = calcWeek(2008, 2, 20, weekMode(1))
	require.EqualValues(t, w, 8)

	_, w = calcWeek(2008, 12, 31, weekMode(1))
	require.EqualValues(t, w, 53)
}

func TestWeek(t *testing.T) {
	// Expected values are the results of WEEK(date, mode) in MySQL for modes 0 to 7.
	testCases := []struct {
		date     string
		expected [8]int32
	}{
		{"1901-01-01", [8]int32{0, 1, 52, 1, 1, 0, 1, 53}},
		{"1998-12-31", [8]int32{52, 53, 52, 53, 52, 52, 52, 52}},
		{"2000-01-01", [8]int32{0, 0, 52, 52, 0, 0, 52, 52}},
		{"2000-01-06", [8]int32{1, 1, 1, 1, 1, 1, 1, 1}},
		{"2000-12-31", [8]int32{53, 52, 53, 52, 53, 52, 1, 52}},
		{"2001-01-01", [8]int32{0, 1, 53, 1, 1, 1, 1, 1}},
		{"2015-01-01", [8]int32{0, 1, 52, 1, 0, 0, 53, 52}},
		{"2023-01-01", [8]int32{1, 0, 1, 52, 1, 0, 1, 52}},
		{"2023-06-05", [8]int32{23, 23, 23, 23, 23, 23, 23, 23}},
		{"2024-12-30", [8]int32{52, 53, 52, 1, 53, 53, 1, 53}},
	}

	ctx := sql.NewEmptyContext()
	for _, tt := range testCases {
		for mode, expected := range tt.expected {
			t.Run(fmt.Sprintf("%s mode %d", tt.date, mode), func(t *testing.T) {
				f, err := NewWeek(ctx, expression.NewLiteral(tt.date, types.LongText), expression.NewLiteral(int64(mode), types.Int64))
				require.NoError(t, err)
				actual, err := f.Eval(ctx, nil)
				require.NoError(t, err)
				require.Equal(t, expected, actual)
			})
		}
	}
}
