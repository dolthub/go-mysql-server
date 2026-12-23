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

package plan_test

import (
	"testing"

	"github.com/stretchr/testify/require"

	"github.com/dolthub/go-mysql-server/sql"
	"github.com/dolthub/go-mysql-server/sql/plan"
)

func TestCallPreservesRowCount(t *testing.T) {
	ctx := sql.NewEmptyContext()
	ctx.GetLastQueryInfo().RowCount.Store(3)
	iter := plan.AddTrackedRowIter(ctx, &plan.Call{}, sql.RowsToRowIter())
	require.NoError(t, iter.Close(ctx))
	require.Equal(t, int64(3), ctx.GetLastQueryInfo().RowCount.Load())
}

func TestSetRowCount(t *testing.T) {
	ctx := sql.NewEmptyContext()
	ctx.GetLastQueryInfo().RowCount.Store(3)
	iter := plan.AddTrackedRowIter(ctx, plan.NewSet(nil), sql.RowsToRowIter())
	require.NoError(t, iter.Close(ctx))
	require.Equal(t, int64(0), ctx.GetLastQueryInfo().RowCount.Load())
}
