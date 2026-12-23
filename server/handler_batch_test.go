// Copyright 2026-2024 Dolthub, Inc.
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

package server

import (
	"context"
	"fmt"
	"io"
	"strings"
	"testing"
	"time"

	"github.com/dolthub/vitess/go/sqltypes"
	"github.com/dolthub/vitess/go/vt/proto/query"
	"github.com/stretchr/testify/require"

	"github.com/dolthub/go-mysql-server/sql"
	"github.com/dolthub/go-mysql-server/sql/types"
	"github.com/dolthub/go-mysql-server/sql/values"
)

const wideRowWidth = 4096

// wideRowText is the text column of wide row |n| in these tests.
func wideRowText(n int) string {
	return fmt.Sprintf("row-%d-%s", n, strings.Repeat(string(rune('A'+n%26)), wideRowWidth))
}

// checkWideRow fails the test unless |row| is wide row |n|, without printing the whole row.
func checkWideRow(t *testing.T, n int, row []sqltypes.Value) {
	t.Helper()
	require.Len(t, row, 2)
	require.Equal(t, fmt.Sprint(n), row[0].ToString())
	if got := row[1].ToString(); got != wideRowText(n) {
		t.Fatalf("row %d: got text %.40q..., want %.40q...", n, got, wideRowText(n))
	}
}

// TestHandlerWideRowsBatchBuffers checks that wide rows are sent in batches of at most about maxBatchBytes, that each
// batch's values are intact although batch buffers are reused, and that the buffers don't grow with the result.
func TestHandlerWideRowsBatchBuffers(t *testing.T) {
	e, pro := setupMemDB(require.New(t))
	handler := &Handler{
		e: e,
		sm: newTestSessionManager(e,
			sql.NewContext,
			testSessionBuilder(e, pro),
			sql.NoopTracer,
			pro.Database,
			sql.NewMemoryManager(nil),
			"foo",
		),
		readTimeout: 5 * time.Second,
	}
	conn := newConn(1)
	handler.NewConnection(conn)

	// The test table holds 0 through 1009, so the result is about 4MB.
	const numRows = 1010
	query := fmt.Sprintf("select c1, concat('row-', c1, '-', repeat(substr('ABCDEFGHIJKLMNOPQRSTUVWXYZ', 1 + c1 %% 26, 1), %d)) from test.test order by c1", wideRowWidth)
	var seen, batches, maxRows, maxCap int
	err := handler.ComQuery(context.Background(), conn, query, func(r *sqltypes.Result, _ bool) error {
		batches++
		maxRows = max(maxRows, len(r.Rows))
		for _, row := range r.Rows {
			checkWideRow(t, seen, row)
			seen++
			// A value written into a batch buffer can extend to the end of that buffer.
			for _, v := range row {
				maxCap = max(maxCap, cap(v.Raw()))
			}
		}
		return nil
	})
	require.NoError(t, err)
	require.Equal(t, numRows, seen)
	require.Less(t, maxRows, rowsBatch)
	require.LessOrEqual(t, maxRows, maxBatchBytes/wideRowWidth+1)
	require.Greater(t, batches, numRows*wideRowWidth/maxBatchBytes)
	// One buffer for the whole query would reach the size of the result.
	require.Less(t, maxCap, 4*maxBatchBytes)
}

// wideValueRowIter returns |rows| wide rows as sql.ValueRow.
type wideValueRowIter struct {
	n, rows int
}

var _ sql.ValueRowIter = (*wideValueRowIter)(nil)

func (i *wideValueRowIter) Next(*sql.Context) (sql.Row, error) {
	return nil, fmt.Errorf("wideValueRowIter returns only value rows")
}

func (i *wideValueRowIter) NextValueRow(*sql.Context) (sql.ValueRow, error) {
	if i.n == i.rows {
		return nil, io.EOF
	}
	i.n++
	return sql.ValueRow{
		{Val: values.WriteInt64(make([]byte, 8), int64(i.n)), Typ: query.Type_INT64},
		{Val: []byte(wideRowText(i.n)), Typ: query.Type_TEXT},
	}, nil
}

func (i *wideValueRowIter) IsValueRowIter(*sql.Context) bool {
	return true
}

func (i *wideValueRowIter) Close(*sql.Context) error {
	return nil
}

// TestHandlerWideValueRowsBatchBuffers is TestHandlerWideRowsBatchBuffers for the value row path, whose integer values
// are written into the batch buffers.
func TestHandlerWideValueRowsBatchBuffers(t *testing.T) {
	ctx := sql.NewEmptyContext()
	schema := sql.Schema{{Name: "id", Type: types.Int64}, {Name: "txt", Type: types.LongText}}
	const numRows = 1000
	h := &Handler{}
	seen := 0
	var batches int
	check := func(r *sqltypes.Result) {
		require.Len(t, r.Rows, int(r.RowsAffected))
		for _, row := range r.Rows {
			seen++
			checkWideRow(t, seen, row)
		}
	}
	r, buf, processed, err := h.resultForValueRowIter(ctx, schema, &wideValueRowIter{rows: numRows}, schemaToFields(ctx, schema), func(r *sqltypes.Result, _ bool) error {
		batches++
		require.LessOrEqual(t, len(r.Rows), maxBatchBytes/wideRowWidth+1)
		check(r)
		return nil
	}, false)
	require.NoError(t, err)
	require.True(t, processed)
	check(r)
	sql.PutByteBuffer(buf)
	require.Equal(t, numRows, seen)
	require.GreaterOrEqual(t, batches, numRows*wideRowWidth/maxBatchBytes)
}
