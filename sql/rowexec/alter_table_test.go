// Copyright 2022 Dolthub, Inc.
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

package rowexec

import (
	"testing"

	"github.com/dolthub/vitess/go/sqltypes"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"github.com/dolthub/go-mysql-server/sql"
	"github.com/dolthub/go-mysql-server/sql/expression"
	"github.com/dolthub/go-mysql-server/sql/plan"
	"github.com/dolthub/go-mysql-server/sql/types"
)

func TestAddColumnToSchema(t *testing.T) {
	myTable := sql.Schema{
		{Name: "i", Type: types.Int64, Source: "mytable", PrimaryKey: true},
		{Name: "s", Type: types.MustCreateStringWithDefaults(sqltypes.VarChar, 20), Source: "mytable", Comment: "column s"},
	}

	type testCase struct {
		name        string
		schema      sql.Schema
		newColumn   *sql.Column
		order       *sql.ColumnOrder
		newSchema   sql.Schema
		projections []sql.Expression
	}

	varchar20 := types.MustCreateStringWithDefaults(sqltypes.VarChar, 20)
	testCases := []testCase{
		{
			name:      "add at end",
			schema:    myTable,
			newColumn: &sql.Column{Name: "i2", Type: types.Int64, Source: "mytable"},
			newSchema: sql.Schema{
				{Name: "i", Type: types.Int64, Source: "mytable", PrimaryKey: true},
				{Name: "s", Type: varchar20, Source: "mytable", Comment: "column s"},
				{Name: "i2", Type: types.Int64, Source: "mytable"},
			},
			projections: []sql.Expression{
				expression.NewGetField(0, types.Int64, "i", false),
				expression.NewGetField(1, varchar20, "s", false),
				plan.ColDefaultExpression{&sql.Column{Name: "i2", Type: types.Int64, Source: "mytable"}},
			},
		},
		{
			name:      "add at end, with 'after'",
			schema:    myTable,
			newColumn: &sql.Column{Name: "i2", Type: types.Int64, Source: "mytable"},
			order:     &sql.ColumnOrder{AfterColumn: "s"},
			newSchema: sql.Schema{
				{Name: "i", Type: types.Int64, Source: "mytable", PrimaryKey: true},
				{Name: "s", Type: varchar20, Source: "mytable", Comment: "column s"},
				{Name: "i2", Type: types.Int64, Source: "mytable"},
			},
			projections: []sql.Expression{
				expression.NewGetField(0, types.Int64, "i", false),
				expression.NewGetField(1, varchar20, "s", false),
				plan.ColDefaultExpression{&sql.Column{Name: "i2", Type: types.Int64, Source: "mytable"}},
			},
		},
		{
			name:      "add at beginning",
			schema:    myTable,
			newColumn: &sql.Column{Name: "i2", Type: types.Int64, Source: "mytable"},
			order:     &sql.ColumnOrder{First: true},
			newSchema: sql.Schema{
				{Name: "i2", Type: types.Int64, Source: "mytable"},
				{Name: "i", Type: types.Int64, Source: "mytable", PrimaryKey: true},
				{Name: "s", Type: varchar20, Source: "mytable", Comment: "column s"},
			},
			projections: []sql.Expression{
				plan.ColDefaultExpression{&sql.Column{Name: "i2", Type: types.Int64, Source: "mytable"}},
				expression.NewGetField(0, types.Int64, "i", false),
				expression.NewGetField(1, varchar20, "s", false),
			},
		},
		{
			name:   "add at beginning with default",
			schema: myTable,
			newColumn: &sql.Column{
				Name:    "i2",
				Type:    types.Int64,
				Source:  "mytable",
				Default: mustDefault(expression.NewGetField(1, types.Int64, "i", false), types.Int64, false, true, true),
			},
			order: &sql.ColumnOrder{First: true},
			newSchema: sql.Schema{
				{Name: "i2", Type: types.Int64, Source: "mytable", Default: mustDefault(expression.NewGetField(1, types.Int64, "i", false), types.Int64, false, true, true)},
				{Name: "i", Type: types.Int64, Source: "mytable", PrimaryKey: true},
				{Name: "s", Type: varchar20, Source: "mytable", Comment: "column s"},
			},
			projections: []sql.Expression{
				plan.ColDefaultExpression{&sql.Column{
					Name:    "i2",
					Type:    types.Int64,
					Source:  "mytable",
					Default: mustDefault(expression.NewGetField(1, types.Int64, "i", false), types.Int64, false, true, true),
				}},
				expression.NewGetField(0, types.Int64, "i", false),
				expression.NewGetField(1, varchar20, "s", false),
			},
		},
		{
			name:      "add in middle",
			schema:    myTable,
			newColumn: &sql.Column{Name: "i2", Type: types.Int64, Source: "mytable"},
			order:     &sql.ColumnOrder{AfterColumn: "i"},
			newSchema: sql.Schema{
				{Name: "i", Type: types.Int64, Source: "mytable", PrimaryKey: true},
				{Name: "i2", Type: types.Int64, Source: "mytable"},
				{Name: "s", Type: varchar20, Source: "mytable", Comment: "column s"},
			},
			projections: []sql.Expression{
				expression.NewGetField(0, types.Int64, "i", false),
				plan.ColDefaultExpression{&sql.Column{Name: "i2", Type: types.Int64, Source: "mytable"}},
				expression.NewGetField(1, varchar20, "s", false),
			},
		},
		{
			name:   "add in middle with default",
			schema: myTable,
			newColumn: &sql.Column{
				Name:    "i2",
				Type:    types.Int64,
				Source:  "mytable",
				Default: mustDefault(expression.NewGetField(2, types.Int64, "s", false), types.Int64, false, true, true),
			},
			order: &sql.ColumnOrder{AfterColumn: "i"},
			newSchema: sql.Schema{
				{Name: "i", Type: types.Int64, Source: "mytable", PrimaryKey: true},
				{Name: "i2", Type: types.Int64, Source: "mytable", Default: mustDefault(expression.NewGetField(2, types.Int64, "s", false), types.Int64, false, true, true)},
				{Name: "s", Type: varchar20, Source: "mytable", Comment: "column s"},
			},
			projections: []sql.Expression{
				expression.NewGetField(0, types.Int64, "i", false),
				plan.ColDefaultExpression{&sql.Column{
					Name:    "i2",
					Type:    types.Int64,
					Source:  "mytable",
					Default: mustDefault(expression.NewGetField(2, types.Int64, "s", false), types.Int64, false, true, true),
				}},
				expression.NewGetField(1, varchar20, "s", false),
			},
		},
	}

	for _, tc := range testCases {
		t.Run(tc.name, func(t *testing.T) {
			schema, projections, err := addColumnToSchema(sql.NewEmptyContext(), tc.schema, tc.newColumn, tc.order)
			if err != nil {
				return
			}
			require.NoError(t, err)
			assert.Equal(t, tc.newSchema, schema)
			assert.Equal(t, tc.projections, projections)
		})
	}
}

// TestResolveGeneratedColumnsForIndexRewrite verifies persisted virtual expressions are bound before a table rewrite,
// without failing on unresolved integrator-specific functions in unrelated column defaults.
func TestResolveGeneratedColumnsForIndexRewrite(t *testing.T) {
	ctx := sql.NewEmptyContext()
	varchar20 := types.MustCreateStringWithDefaults(sqltypes.VarChar, 20)
	generated := sql.NewUnresolvedColumnDefaultValue("lower(fruit)")
	customDefault := sql.NewUnresolvedColumnDefaultValue("(active_branch())")
	schema := sql.Schema{
		{Name: "fruit", Type: varchar20, Source: "fruits"},
		{Name: "branch", Type: varchar20, Source: "fruits", Default: customDefault},
		{
			Name:         "lower_fruit",
			Type:         varchar20,
			Source:       "fruits",
			Virtual:      true,
			HiddenSystem: true,
			Generated:    generated,
		},
	}

	resolved, err := resolveGeneratedColumns(ctx, sql.EngineOverrides{}, "mydb", "fruits", schema)
	require.NoError(t, err)
	require.False(t, schema[2].Generated.Resolved())
	require.True(t, resolved[2].Generated.Resolved())
	require.Equal(t, "(lower(fruit))", resolved[2].Generated.String())
	require.Equal(t, "(active_branch())", resolved[1].Default.String())

	projections := virtualTableProjections(ctx, resolved, "fruits")
	row, err := ProjectRow(ctx, projections, sql.Row{"Apple", "main"})
	require.NoError(t, err)
	require.Equal(t, sql.Row{"Apple", "main", "apple"}, row)
}

// TestRestoreSurvivingColumnExpressions verifies that surviving columns keep their original
// persisted Default/Generated/OnUpdate expressions after an ad-hoc resolution for row projections
// for both add-column and drop-column rewrites.
func TestRestoreSurvivingColumnExpressions(t *testing.T) {
	varchar20 := types.MustCreateStringWithDefaults(sqltypes.VarChar, 20)
	origDefault := sql.NewUnresolvedColumnDefaultValue("'filled'")
	origGenerated := sql.NewUnresolvedColumnDefaultValue("((lower(name)))")
	origSchema := sql.Schema{
		{Name: "name", Type: varchar20, Source: "items", Default: origDefault},
		{Name: "lower_name", Type: varchar20, Source: "items", Virtual: true, HiddenSystem: true, Generated: origGenerated},
	}

	resolvedDefault := mustDefault(expression.NewLiteral("filled", varchar20), varchar20, false, true, true)
	resolvedGenerated := mustDefault(expression.NewGetFieldWithTable(0, 0, varchar20, "db", "items", "name", true), varchar20, false, true, true)
	addedCol := &sql.Column{Name: "added", Type: varchar20, Source: "items", Default: resolvedDefault}
	addedSchema := sql.Schema{
		{Name: "name", Type: varchar20, Source: "items", Default: resolvedDefault},
		addedCol,
		{Name: "lower_name", Type: varchar20, Source: "items", Virtual: true, HiddenSystem: true, Generated: resolvedGenerated},
	}

	restoredAdd := restoreSurvivingColumnExpressions(addedSchema, origSchema, addedCol, -1)
	require.Equal(t, "'filled'", restoredAdd[0].Default.String())
	require.Same(t, addedCol, restoredAdd[1])
	require.Equal(t, "((lower(name)))", restoredAdd[2].Generated.String())

	droppedOrig := sql.Schema{
		{Name: "name", Type: varchar20, Source: "items", Default: origDefault},
		{Name: "to_drop", Type: varchar20, Source: "items"},
		{Name: "lower_name", Type: varchar20, Source: "items", Virtual: true, HiddenSystem: true, Generated: origGenerated},
	}
	droppedNew := sql.Schema{
		{Name: "name", Type: varchar20, Source: "items", Default: resolvedDefault},
		{Name: "lower_name", Type: varchar20, Source: "items", Virtual: true, HiddenSystem: true, Generated: resolvedGenerated},
	}

	restoredDrop := restoreSurvivingColumnExpressions(droppedNew, droppedOrig, nil, 1)
	require.Equal(t, "'filled'", restoredDrop[0].Default.String())
	require.Equal(t, "((lower(name)))", restoredDrop[1].Generated.String())
}

func TestModifyColumnInSchema(t *testing.T) {
	varchar20 := types.MustCreateStringWithDefaults(sqltypes.VarChar, 20)

	myTable := sql.Schema{
		{Name: "i", Type: types.Int64, Source: "mytable", PrimaryKey: true},
		{Name: "f", Type: types.Float64, Source: "mytable"},
		{Name: "s", Type: varchar20, Source: "mytable", Comment: "column s"},
	}

	type testCase struct {
		name        string
		schema      sql.Schema
		colName     string
		newColumn   *sql.Column
		order       *sql.ColumnOrder
		newSchema   sql.Schema
		projections []sql.Expression
	}

	testCases := []testCase{
		{
			name:      "modify last in place",
			schema:    myTable,
			colName:   "s",
			newColumn: &sql.Column{Name: "s2", Type: types.Int64, Source: "mytable"},
			newSchema: sql.Schema{
				{Name: "i", Type: types.Int64, Source: "mytable", PrimaryKey: true},
				{Name: "f", Type: types.Float64, Source: "mytable"},
				{Name: "s2", Type: types.Int64, Source: "mytable"},
			},
			projections: []sql.Expression{
				expression.NewGetField(0, types.Int64, "i", false),
				expression.NewGetField(1, types.Float64, "f", false),
				expression.NewGetField(2, varchar20, "s", false),
			},
		},
		{
			name:      "modify first in place",
			schema:    myTable,
			colName:   "i",
			newColumn: &sql.Column{Name: "i2", Type: types.Int64, Source: "mytable", Comment: "my comment", PrimaryKey: true},
			newSchema: sql.Schema{
				{Name: "i2", Type: types.Int64, Source: "mytable", Comment: "my comment", PrimaryKey: true},
				{Name: "f", Type: types.Float64, Source: "mytable"},
				{Name: "s", Type: varchar20, Source: "mytable", Comment: "column s"},
			},
			projections: []sql.Expression{
				expression.NewGetField(0, types.Int64, "i", false),
				expression.NewGetField(1, types.Float64, "f", false),
				expression.NewGetField(2, varchar20, "s", false),
			},
		},
		{
			name:      "modify first, move to middle",
			schema:    myTable,
			colName:   "i",
			order:     &sql.ColumnOrder{AfterColumn: "F"},
			newColumn: &sql.Column{Name: "i2", Type: types.Int64, Source: "mytable", Comment: "my comment", PrimaryKey: true},
			newSchema: sql.Schema{
				{Name: "f", Type: types.Float64, Source: "mytable"},
				{Name: "i2", Type: types.Int64, Source: "mytable", Comment: "my comment", PrimaryKey: true},
				{Name: "s", Type: varchar20, Source: "mytable", Comment: "column s"},
			},
			projections: []sql.Expression{
				expression.NewGetField(1, types.Float64, "f", false),
				expression.NewGetField(0, types.Int64, "i", false),
				expression.NewGetField(2, varchar20, "s", false),
			},
		},
		{
			name:      "modify first, move to end",
			schema:    myTable,
			colName:   "i",
			order:     &sql.ColumnOrder{AfterColumn: "s"},
			newColumn: &sql.Column{Name: "i2", Type: types.Int64, Source: "mytable", Comment: "my comment", PrimaryKey: true},
			newSchema: sql.Schema{
				{Name: "f", Type: types.Float64, Source: "mytable"},
				{Name: "s", Type: varchar20, Source: "mytable", Comment: "column s"},
				{Name: "i2", Type: types.Int64, Source: "mytable", Comment: "my comment", PrimaryKey: true},
			},
			projections: []sql.Expression{
				expression.NewGetField(1, types.Float64, "f", false),
				expression.NewGetField(2, varchar20, "s", false),
				expression.NewGetField(0, types.Int64, "i", false),
			},
		},
		{
			name:      "modify last, move first",
			schema:    myTable,
			colName:   "s",
			order:     &sql.ColumnOrder{First: true},
			newColumn: &sql.Column{Name: "s2", Type: types.Int64, Source: "mytable", Comment: "my comment"},
			newSchema: sql.Schema{
				{Name: "s2", Type: types.Int64, Source: "mytable", Comment: "my comment"},
				{Name: "i", Type: types.Int64, Source: "mytable", PrimaryKey: true},
				{Name: "f", Type: types.Float64, Source: "mytable"},
			},
			projections: []sql.Expression{
				expression.NewGetField(2, varchar20, "s", false),
				expression.NewGetField(0, types.Int64, "i", false),
				expression.NewGetField(1, types.Float64, "f", false),
			},
		},
		{
			name:      "modify middle, move first",
			schema:    myTable,
			colName:   "f",
			order:     &sql.ColumnOrder{First: true},
			newColumn: &sql.Column{Name: "f2", Type: types.Int64, Source: "mytable", Comment: "my comment"},
			newSchema: sql.Schema{
				{Name: "f2", Type: types.Int64, Source: "mytable", Comment: "my comment"},
				{Name: "i", Type: types.Int64, Source: "mytable", PrimaryKey: true},
				{Name: "s", Type: varchar20, Source: "mytable", Comment: "column s"},
			},
			projections: []sql.Expression{
				expression.NewGetField(1, types.Float64, "f", false),
				expression.NewGetField(0, types.Int64, "i", false),
				expression.NewGetField(2, varchar20, "s", false),
			},
		},
		{
			name:      "modify middle, move to middle",
			schema:    myTable,
			colName:   "f",
			order:     &sql.ColumnOrder{AfterColumn: "I"},
			newColumn: &sql.Column{Name: "f2", Type: types.Int64, Source: "mytable", Comment: "my comment"},
			newSchema: sql.Schema{
				{Name: "i", Type: types.Int64, Source: "mytable", PrimaryKey: true},
				{Name: "f2", Type: types.Int64, Source: "mytable", Comment: "my comment"},
				{Name: "s", Type: varchar20, Source: "mytable", Comment: "column s"},
			},
			projections: []sql.Expression{
				expression.NewGetField(0, types.Int64, "i", false),
				expression.NewGetField(1, types.Float64, "f", false),
				expression.NewGetField(2, varchar20, "s", false),
			},
		},
		{
			name:      "modify last, move to middle",
			schema:    myTable,
			colName:   "s",
			order:     &sql.ColumnOrder{AfterColumn: "I"},
			newColumn: &sql.Column{Name: "s2", Type: types.Int64, Source: "mytable", Comment: "my comment"},
			newSchema: sql.Schema{
				{Name: "i", Type: types.Int64, Source: "mytable", PrimaryKey: true},
				{Name: "s2", Type: types.Int64, Source: "mytable", Comment: "my comment"},
				{Name: "f", Type: types.Float64, Source: "mytable"},
			},
			projections: []sql.Expression{
				expression.NewGetField(0, types.Int64, "i", false),
				expression.NewGetField(2, varchar20, "s", false),
				expression.NewGetField(1, types.Float64, "f", false),
			},
		},
		{
			name: "modify middle, move first with defaults",
			schema: sql.Schema{
				{Name: "one", Type: types.Int64, Source: "mytable", PrimaryKey: true},
				{Name: "two", Type: types.Int64, Source: "mytable"},
				{Name: "three", Type: types.Int64, Source: "mytable", Default: mustDefault(
					expression.NewGetFieldWithTable(1, 1, types.Int64, "", "mytable", "two", false),
					types.Int64, false, true, false),
				},
			},
			colName: "two",
			order:   &sql.ColumnOrder{First: true},
			newColumn: &sql.Column{Name: "two", Type: types.Int64, Source: "mytable", Default: mustDefault(
				expression.NewGetFieldWithTable(0, 1, types.Int64, "", "mytable", "one", false),
				types.Int64, false, true, false),
			},
			newSchema: sql.Schema{
				{Name: "two", Type: types.Int64, Source: "mytable", Default: mustDefault(
					expression.NewGetFieldWithTable(1, 1, types.Int64, "", "mytable", "one", false),
					types.Int64, false, true, false),
				},
				{Name: "one", Type: types.Int64, Source: "mytable", PrimaryKey: true},
				{Name: "three", Type: types.Int64, Source: "mytable", Default: mustDefault(
					expression.NewGetFieldWithTable(0, 1, types.Int64, "", "mytable", "two", false),
					types.Int64, false, true, false),
				},
			},
			projections: []sql.Expression{
				expression.NewGetFieldWithTable(1, 0, types.Int64, "", "", "two", false),
				expression.NewGetFieldWithTable(0, 0, types.Int64, "", "", "one", false),
				expression.NewGetFieldWithTable(2, 0, types.Int64, "", "", "three", false),
			},
		},
	}

	for _, tc := range testCases {
		t.Run(tc.name, func(t *testing.T) {
			schema, projections, err := modifyColumnInSchema(sql.NewEmptyContext(), tc.schema, tc.colName, tc.newColumn, tc.order)
			if err != nil {
				return
			}
			require.NoError(t, err)
			assert.Equal(t, tc.newSchema, schema)
			assert.Equal(t, tc.projections, projections)
		})
	}
}

// mustDefault enforces that no error occurred when constructing the column default value.
func mustDefault(expr sql.Expression, outType sql.Type, representsLiteral bool, parenthesized bool, mayReturnNil bool) *sql.ColumnDefaultValue {
	colDef, err := sql.NewColumnDefaultValue(expr, outType, representsLiteral, parenthesized, mayReturnNil)
	if err != nil {
		panic(err)
	}
	return colDef
}
