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

func TestPeriodAddAndDiff(t *testing.T) {
	tests := []struct {
		name    string
		newFunc func(*sql.Context, sql.Expression, sql.Expression) sql.Expression
		left    any
		right   any
		exp     any
		wantErr bool
	}{
		{"add months", NewPeriodAdd, 202601, 3, int64(202604), false},
		{"add across year", NewPeriodAdd, 202612, 1, int64(202701), false},
		{"add negative months", NewPeriodAdd, 101, -2, int64(200011), false},
		{"add two-digit year 69", NewPeriodAdd, 6912, 1, int64(207001), false},
		{"add two-digit year 70", NewPeriodAdd, 7001, 1, int64(197002), false},
		{"add to year 0 result", NewPeriodAdd, 202601, -2026 * 12, int64(0), false},
		{"add string args", NewPeriodAdd, "202601", "3", int64(202604), false},
		{"add null period", NewPeriodAdd, nil, 3, nil, false},
		{"add null months", NewPeriodAdd, 202601, nil, nil, false},
		{"add zero period", NewPeriodAdd, 0, 5, nil, true},
		{"add month 13", NewPeriodAdd, 202613, 1, nil, true},
		{"add month 0", NewPeriodAdd, 202600, 1, nil, true},
		{"add negative period", NewPeriodAdd, -202601, 1, nil, true},
		{"add unsigned months wraps", NewPeriodAdd, 202601, uint64(18446744073709551615), int64(202512), false},
		{"diff months", NewPeriodDiff, 202612, 202601, int64(11), false},
		{"diff negative", NewPeriodDiff, 202601, 202612, int64(-11), false},
		{"diff mixed formats", NewPeriodDiff, 2612, 202601, int64(11), false},
		{"diff century boundary", NewPeriodDiff, 7001, 6912, int64(-1199), false},
		{"diff null", NewPeriodDiff, nil, 202601, nil, false},
		{"diff zero period", NewPeriodDiff, 202601, 0, nil, true},
		{"diff month 13", NewPeriodDiff, 202613, 202601, nil, true},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			ctx := sql.NewEmptyContext()
			f := tt.newFunc(ctx, literalOf(tt.left), literalOf(tt.right))
			v, err := f.Eval(ctx, nil)
			if tt.wantErr {
				require.True(t, sql.ErrWrongArguments.Is(err), "unexpected error: %v", err)
				return
			}
			require.NoError(t, err)
			require.Equal(t, tt.exp, v)
		})
	}
}

func literalOf(v any) sql.Expression {
	switch v.(type) {
	case nil:
		return expression.NewLiteral(nil, types.Null)
	case string:
		return expression.NewLiteral(v, types.LongText)
	case uint64:
		return expression.NewLiteral(v, types.Uint64)
	default:
		return expression.NewLiteral(v, types.Int64)
	}
}
