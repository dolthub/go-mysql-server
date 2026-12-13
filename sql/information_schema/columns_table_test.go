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

package information_schema

import (
	"testing"

	"github.com/stretchr/testify/require"

	"github.com/dolthub/go-mysql-server/memory"
	"github.com/dolthub/go-mysql-server/sql"
	"github.com/dolthub/go-mysql-server/sql/expression"
	"github.com/dolthub/go-mysql-server/sql/plan"
	"github.com/dolthub/go-mysql-server/sql/types"
)

type funcSchemaFormatter struct {
	sql.MySqlSchemaFormatter
	formatColumnDefault func(ctx *sql.Context, def *sql.ColumnDefaultValue) (string, bool)
}

// FormatColumnDefault implements [sql.SchemaFormatter].
func (f funcSchemaFormatter) FormatColumnDefault(ctx *sql.Context, def *sql.ColumnDefaultValue) (string, bool) {
	if f.formatColumnDefault != nil {
		return f.formatColumnDefault(ctx, def)
	}
	return f.MySqlSchemaFormatter.FormatColumnDefault(ctx, def)
}

type overrideCatalog struct {
	sql.MapCatalog
	dbs       []sql.Database
	overrides sql.EngineOverrides
}

// AllDatabases implements [sql.Catalog].
func (c overrideCatalog) AllDatabases(*sql.Context) []sql.Database {
	return c.dbs
}

// Overrides implements [sql.Catalog].
func (c overrideCatalog) Overrides() sql.EngineOverrides {
	return c.overrides
}

func TestColumnsRowIter(t *testing.T) {
	t.Parallel()

	// https://github.com/dolthub/go-mysql-server/pull/4245
	colDefault, err := sql.NewColumnDefaultValue(expression.NewLiteral("abc", types.Text), types.Text, true, false, true)
	require.NoError(t, err)
	colGenerated, err := sql.NewColumnDefaultValue(expression.NewLiteral(int64(42), types.Int64), types.Int64, false, true, true)
	require.NoError(t, err)

	allCols := sql.Schema{
		{Name: "c_def", Type: types.Text, Default: colDefault, Nullable: true, Source: "t", DatabaseSource: "testdb"},
		{Name: "c_gen", Type: types.Int64, Generated: colGenerated, Virtual: true, Nullable: true, Source: "t", DatabaseSource: "testdb"},
	}

	db := memory.NewDatabase("testdb")
	tbl := memory.NewLocalTable(sql.NewEmptyContext(), db.BaseDatabase, "t", sql.NewPrimaryKeySchema(allCols), db.GetForeignKeyCollection())
	db.AddTable("t", tbl)

	customFormatter := &funcSchemaFormatter{
		formatColumnDefault: func(ctx *sql.Context, def *sql.ColumnDefaultValue) (string, bool) {
			if def == nil {
				return "", false
			}
			formatted, ok := sql.DefaultMySQLSchemaFormatter.FormatColumnDefault(ctx, def)
			if !ok {
				return "", false
			}
			return "override:" + formatted, true
		},
	}

	tests := []struct {
		name      string
		formatter sql.SchemaFormatter
		wantDef   interface{}
		wantGen   interface{}
	}{
		{
			name:      "default schema formatter",
			formatter: nil,
			wantDef:   "abc",
			wantGen:   "42",
		},
		{
			name:      "override schema formatter",
			formatter: customFormatter,
			wantDef:   "override:abc",
			wantGen:   "override:42",
		},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			t.Parallel()

			ctx := sql.NewEmptyContext()
			cat := overrideCatalog{
				dbs:       []sql.Database{db},
				overrides: sql.EngineOverrides{SchemaFormatter: tt.formatter},
			}

			iter, err := columnsRowIter(ctx, cat, allCols)
			require.NoError(t, err)
			rows, err := sql.RowIterToRows(ctx, iter)
			require.NoError(t, err)
			require.Len(t, rows, 2)

			require.Equal(t, "c_def", rows[0][3])
			require.Equal(t, tt.wantDef, rows[0][5])
			require.Equal(t, "", rows[0][20])

			require.Equal(t, "c_gen", rows[1][3])
			require.Nil(t, rows[1][5])
			require.Equal(t, tt.wantGen, rows[1][20])
		})
	}
}

func TestColumnsRowIterSubqueryGeneratedColumn(t *testing.T) {
	t.Parallel()

	sq := plan.NewSubquery(nil, "select 1 from t as sq")
	genParen, err := sql.NewColumnDefaultValue(sq, types.Int64, false, true, true)
	require.NoError(t, err)
	genUnparen, err := sql.NewColumnDefaultValue(sq, types.Int64, false, false, true)
	require.NoError(t, err)

	allCols := sql.Schema{
		{Name: "c_paren", Type: types.Int64, Generated: genParen, Virtual: true, Nullable: true, Source: "t", DatabaseSource: "testdb"},
		{Name: "c_unparen", Type: types.Int64, Generated: genUnparen, Virtual: true, Nullable: true, Source: "t", DatabaseSource: "testdb"},
	}

	db := memory.NewDatabase("testdb")
	tbl := memory.NewLocalTable(sql.NewEmptyContext(), db.BaseDatabase, "t", sql.NewPrimaryKeySchema(allCols), db.GetForeignKeyCollection())
	db.AddTable("t", tbl)

	ctx := sql.NewEmptyContext()
	cat := overrideCatalog{dbs: []sql.Database{db}}
	iter, err := columnsRowIter(ctx, cat, allCols)
	require.NoError(t, err)
	rows, err := sql.RowIterToRows(ctx, iter)
	require.NoError(t, err)
	require.Len(t, rows, 2)

	for i, name := range []string{"c_paren", "c_unparen"} {
		require.Equal(t, name, rows[i][3])
		require.Nil(t, rows[i][5])
		require.Equal(t, "(select 1 from t as sq)", rows[i][20])
	}
}
