// Copyright 2021 Dolthub, Inc.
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

package aggregation

import (
	"testing"

	"github.com/stretchr/testify/require"

	"github.com/dolthub/go-mysql-server/sql"
	"github.com/dolthub/go-mysql-server/sql/expression"
	"github.com/dolthub/go-mysql-server/sql/types"
)

func TestJsonArrayAgg_SimpleIntField(t *testing.T) {
	assert := require.New(t)
	ctx := sql.NewEmptyContext()

	j := NewJsonArray(expression.NewGetField(0, types.Int32, "field", true))
	b, _ := j.NewBuffer(ctx)

	b.Update(ctx, sql.NewRow(float64(7)))
	b.Update(ctx, sql.NewRow(float64(2)))

	v, err := b.Eval(ctx)
	assert.NoError(err)
	assert.Equal(types.MustJSON(`[7, 2]`), v)
}

func TestJsonArrayAgg_Strings(t *testing.T) {
	assert := require.New(t)
	ctx := sql.NewEmptyContext()

	j := NewJsonArray(expression.NewGetField(0, types.Int32, "field", true))
	b, _ := j.NewBuffer(ctx)

	b.Update(ctx, sql.NewRow("hi"))
	b.Update(ctx, sql.NewRow("hello"))

	v, err := b.Eval(ctx)
	assert.NoError(err)
	assert.Equal(types.MustJSON(`["hi","hello"]`), v)
}

func TestJsonArrayAgg_Empty(t *testing.T) {
	assert := require.New(t)
	ctx := sql.NewEmptyContext()

	j := NewJsonArray(expression.NewGetField(0, types.Int32, "field", true))
	b, _ := j.NewBuffer(ctx)

	v, err := b.Eval(ctx)
	assert.NoError(err)
	assert.Equal(types.JSONDocument{Val: []interface{}(nil)}, v)
}

func TestJsonArrayAgg_JSON(t *testing.T) {
	assert := require.New(t)
	ctx := sql.NewEmptyContext()

	j := NewJsonArray(expression.NewGetField(0, types.JSON, "field", true))
	b, _ := j.NewBuffer(ctx)
	b.Update(ctx, sql.NewRow(types.MustJSON(`{"key1": "value1", "key2": "value2"}`)))

	v, err := b.Eval(ctx)
	assert.NoError(err)
	assert.Equal(types.MustJSON(`[{"key1": "value1", "key2": "value2"}]`), v)
}

func TestJSONObjectAgg_WindowMethods(t *testing.T) {
	ctx := sql.NewEmptyContext()
	key := expression.NewGetField(0, types.Text, "k", false)
	val := expression.NewGetField(1, types.Int64, "v", true)
	part := expression.NewGetField(2, types.Int64, "g", false)
	order := expression.NewGetField(3, types.Int64, "id", false)

	base := NewJSONObjectAgg(ctx, key, val).(*JSONObjectAgg).WithId(42).(*JSONObjectAgg)

	// Without window: Children has 2 elements and WithChildren preserves id.
	require.True(t, base.Resolved())
	require.Len(t, base.Children(), 2)
	rebuilt, err := base.WithChildren(ctx, key, val)
	require.NoError(t, err)
	require.Equal(t, sql.ColumnId(42), rebuilt.(*JSONObjectAgg).Id())
	require.Nil(t, rebuilt.(*JSONObjectAgg).Window())
	_, err = base.WithChildren(ctx, key)
	require.Error(t, err)
	require.True(t, sql.ErrInvalidChildrenNumber.Is(err))

	// Unresolved window expression makes Resolved() return false.
	unresolvedWin := sql.NewWindowDefinition(
		[]sql.Expression{expression.NewUnresolvedColumn("g")},
		nil,
		nil,
		"",
		"",
	)
	require.False(t, base.WithWindow(ctx, unresolvedWin).Resolved())

	// Resolved window with PARTITION BY and ORDER BY includes window expressions in Children and updates them in WithChildren.
	win := sql.NewWindowDefinition(
		[]sql.Expression{part},
		sql.SortConditions{{Expr: order, Order: sql.Ascending}},
		nil,
		"",
		"",
	)
	windowed := base.WithWindow(ctx, win).(*JSONObjectAgg)
	require.True(t, windowed.Resolved())
	require.Equal(t, []sql.Expression{key, val, order, part}, windowed.Children())

	newKey := expression.NewGetField(10, types.Text, "k", false)
	newVal := expression.NewGetField(11, types.Int64, "v", true)
	newOrder := expression.NewGetField(12, types.Int64, "id", false)
	newPart := expression.NewGetField(13, types.Int64, "g", false)

	updatedExpr, err := windowed.WithChildren(ctx, newKey, newVal, newOrder, newPart)
	require.NoError(t, err)
	updated := updatedExpr.(*JSONObjectAgg)
	require.Equal(t, sql.ColumnId(42), updated.Id())
	require.Equal(t, []sql.Expression{newKey, newVal, newOrder, newPart}, updated.Children())
	require.NotNil(t, updated.Window())
	require.Equal(t, []sql.Expression{newPart}, updated.Window().PartitionBy)
	require.Equal(t, newOrder, updated.Window().OrderBy[0].Expr)

	_, err = windowed.WithChildren(ctx, newKey, newVal)
	require.Error(t, err)
	require.True(t, sql.ErrInvalidChildrenNumber.Is(err))

	// Empty OVER () preserves window and selects PartitionFramer.
	emptyWin := sql.NewWindowDefinition(nil, nil, nil, "", "")
	emptyWindowed := base.WithWindow(ctx, emptyWin).(*JSONObjectAgg)
	emptyUpdated, err := emptyWindowed.WithChildren(ctx, newKey, newVal)
	require.NoError(t, err)
	require.NotNil(t, emptyUpdated.(*JSONObjectAgg).Window())
	require.Equal(t, sql.ColumnId(42), emptyUpdated.(*JSONObjectAgg).Id())

	wf, err := emptyWindowed.NewWindowFunction(ctx)
	require.NoError(t, err)
	require.IsType(t, &PartitionFramer{}, wf.DefaultFramer())

	// OVER (ORDER BY ...) selects PeerGroupFramer with unboundedStart.
	wfOrdered, err := windowed.NewWindowFunction(ctx)
	require.NoError(t, err)
	peerFramer, ok := wfOrdered.DefaultFramer().(*PeerGroupFramer)
	require.True(t, ok)
	require.True(t, peerFramer.unboundedStart)
}
