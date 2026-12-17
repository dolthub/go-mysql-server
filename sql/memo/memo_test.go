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

package memo

import (
	"math"
	"slices"
	"testing"

	"github.com/stretchr/testify/require"

	"github.com/dolthub/go-mysql-server/sql"
	"github.com/dolthub/go-mysql-server/sql/plan"
)

func newEmptyTableGroup(ctx *sql.Context, m *Memo) *ExprGroup {
	return m.memoizeSourceRel(ctx, &EmptyTable{
		sourceBase: &sourceBase{relBase: &relBase{}},
		Table:      plan.NewEmptyTableWithSchema(nil).(*plan.EmptyTable),
	})
}

// TestGroupIdsAreDistinct creates more groups than fit in 16 bits and checks
// that ExprGroup.children, which dedupes by id, yields every child.
func TestGroupIdsAreDistinct(t *testing.T) {
	ctx := sql.NewEmptyContext()
	m := NewMemo(ctx, nil, nil, nil, nil)
	leaf := newEmptyTableGroup(ctx, m)

	const n = math.MaxUint16 + 10
	ids := make(map[GroupId]struct{}, n)
	var parent *ExprGroup
	for i := 0; i < n; i++ {
		child := m.MemoizeProject(ctx, nil, leaf, nil)
		ids[child.Id] = struct{}{}
		parent = m.MemoizeProject(ctx, parent, child, nil)
	}
	require.Len(t, ids, n)
	require.Len(t, slices.Collect(parent.children), n)
}

// TestGroupIdOverflow checks that the memo refuses to create a group once
// every id is used, rather than wrapping and reusing one.
func TestGroupIdOverflow(t *testing.T) {
	ctx := sql.NewEmptyContext()
	m := NewMemo(ctx, nil, nil, nil, nil)
	leaf := newEmptyTableGroup(ctx, m)

	m.cnt = math.MaxUint32 - 1
	last := m.MemoizeProject(ctx, nil, leaf, nil)
	require.Equal(t, GroupId(math.MaxUint32), last.Id)
	require.PanicsWithValue(t, MemoErr{Err: ErrTooManyGroups}, func() {
		m.MemoizeProject(ctx, nil, leaf, nil)
	})
}
