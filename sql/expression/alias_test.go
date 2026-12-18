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

package expression

import (
	"testing"

	"github.com/stretchr/testify/require"

	"github.com/dolthub/go-mysql-server/sql"
	"github.com/dolthub/go-mysql-server/sql/types"
)

// TestAliasWithChildren checks that replacing an alias's child keeps its column id and referencability, since exec
// index assignment falls back to matching by name when the id is lost, which is ambiguous for duplicate alias names.
func TestAliasWithChildren(t *testing.T) {
	ctx := sql.NewEmptyContext()
	alias := NewAlias(ctx, "a", NewLiteral(int64(1), types.Int64)).WithId(7).(*Alias)

	newExpr, err := alias.WithChildren(ctx, NewLiteral(int64(2), types.Int64))
	require.NoError(t, err)
	newAlias := newExpr.(*Alias)
	require.Equal(t, "a", newAlias.Name())
	require.Equal(t, sql.ColumnId(7), newAlias.Id())
	require.Equal(t, NewLiteral(int64(2), types.Int64), newAlias.Child)
	// the original alias is unchanged
	require.Equal(t, NewLiteral(int64(1), types.Int64), alias.Child)

	unref := alias.AsUnreferencable()
	newExpr, err = unref.WithChildren(ctx, NewLiteral(int64(3), types.Int64))
	require.NoError(t, err)
	require.True(t, newExpr.(*Alias).Unreferencable())
	require.Equal(t, sql.ColumnId(7), newExpr.(*Alias).Id())
}
