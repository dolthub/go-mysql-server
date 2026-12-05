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

	"github.com/stretchr/testify/require"

	"github.com/dolthub/go-mysql-server/sql"
	"github.com/dolthub/go-mysql-server/sql/expression"
	"github.com/dolthub/go-mysql-server/sql/types"
)

type periodTest struct {
	name   string
	a      any
	b      any
	exp    any
	expErr bool
}

func TestPeriodAdd(t *testing.T) {
	testPeriodFunc(t, NewPeriodAdd, []periodTest{
		{"add months", 202601, 3, int64(202604), false},
		{"docs example", 200801, 2, int64(200803), false},
		{"add zero", 202601, 0, int64(202601), false},
		{"year rollover", 201312, 1, int64(201401), false},
		{"negative months", 202601, -1, int64(202512), false},
		{"multi-year", 202601, 25, int64(202802), false},
		{"YYMM input", 2601, 3, int64(202604), false},
		{"two-digit year 69 is 2069", 6912, 1, int64(207001), false},
		{"two-digit year 70 is 1970", 7001, 0, int64(197001), false},
		{"two-digit year 99 is 1999", 9912, 1, int64(200001), false},
		{"zero period", 0, 5, int64(0), false},
		{"string args coerced", "202601", "3", int64(202604), false},
		{"null period", nil, 3, nil, false},
		{"null months", 202601, nil, nil, false},
		{"month 0 invalid", 202600, 1, nil, true},
		{"month 13 invalid", 202613, 1, nil, true},
		{"negative period invalid", -202601, 1, nil, true},
		{"result before year 0", 1, -24001, nil, true},
	})
}

func TestPeriodDiff(t *testing.T) {
	testPeriodFunc(t, NewPeriodDiff, []periodTest{
		{"issue example", 202612, 202601, int64(11), false},
		{"docs example", 200802, 200703, int64(11), false},
		{"negative diff", 202601, 202612, int64(-11), false},
		{"same period", 202601, 202601, int64(0), false},
		{"YYMM vs YYYYMM", 2601, 202601, int64(0), false},
		{"two-digit years 70 and 69", 7001, 6912, int64(-1199), false},
		{"string args coerced", "202612", "202601", int64(11), false},
		{"null first", nil, 202601, nil, false},
		{"null second", 202601, nil, nil, false},
		{"zero period invalid", 0, 202601, nil, true},
		{"month 13 invalid", 202601, 202613, nil, true},
		{"month 0 invalid", 202600, 202601, nil, true},
	})
}

func testPeriodFunc(t *testing.T, fn func(*sql.Context, sql.Expression, sql.Expression) sql.Expression, tests []periodTest) {
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			ctx := sql.NewEmptyContext()
			f := fn(ctx,
				expression.NewLiteral(tt.a, types.ApproximateTypeFromValue(tt.a)),
				expression.NewLiteral(tt.b, types.ApproximateTypeFromValue(tt.b)),
			)
			res, err := f.Eval(ctx, nil)
			if tt.expErr {
				require.True(t, sql.ErrWrongArguments.Is(err), "expected ErrWrongArguments, got %v", err)
				return
			}
			require.NoError(t, err)
			require.Equal(t, tt.exp, res)
		})
	}
}
