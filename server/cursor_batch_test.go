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

package server_test

import (
	"context"
	"encoding/binary"
	"fmt"
	"io"
	"strings"
	"testing"
	"time"

	vsql "github.com/dolthub/vitess/go/mysql"
	"github.com/stretchr/testify/require"
)

// TestServerSideCursorWideRows reads a result that spans many batches through a server-side cursor. The handler reuses
// a batch's buffer once the callback for that batch returns, while the cursor holds the batch until the client fetches
// it, so the rows must still be intact when they're fetched.
func TestServerSideCursorWideRows(t *testing.T) {
	_, host, port := startAuthTestServer(t)
	conn, err := vsql.Connect(context.Background(), &vsql.ConnParams{Host: host, Port: port, Uname: "root"})
	require.NoError(t, err)
	t.Cleanup(conn.Close)

	const numRows, width, fetchSize = 400, 4096, 50
	rowText := func(n int) string {
		return fmt.Sprintf("row-%d-%s", n, strings.Repeat(string(rune('A'+n%26)), width))
	}
	query := fmt.Sprintf("with recursive t(n) as (select 1 union all select n + 1 from t where n < %d) "+
		"select concat('row-', n, '-', repeat(substr('ABCDEFGHIJKLMNOPQRSTUVWXYZ', 1 + n %% 26, 1), %d)) from t", numRows, width)

	// The Vitess client can't prepare statements or open cursors, so this speaks the protocol on its connection.
	raw := conn.Conn
	writePacket := func(payload []byte) {
		t.Helper()
		packet := []byte{byte(len(payload)), byte(len(payload) >> 8), byte(len(payload) >> 16), 0}
		_, err := raw.Write(append(packet, payload...))
		require.NoError(t, err)
	}
	readPacket := func() []byte {
		t.Helper()
		require.NoError(t, raw.SetReadDeadline(time.Now().Add(10*time.Second)))
		var header [4]byte
		_, err := io.ReadFull(raw, header[:])
		require.NoError(t, err)
		payload := make([]byte, int(header[0])|int(header[1])<<8|int(header[2])<<16)
		_, err = io.ReadFull(raw, payload)
		require.NoError(t, err)
		require.NotEmpty(t, payload)
		require.NotEqual(t, byte(0xff), payload[0], "error packet: %q", payload)
		return payload
	}
	// readResponse returns the packets before the EOF or OK packet that ends a response.
	readResponse := func() [][]byte {
		t.Helper()
		var packets [][]byte
		for {
			p := readPacket()
			if p[0] == 0xfe {
				return packets
			}
			packets = append(packets, p)
		}
	}
	// rowValue decodes a binary protocol row of one string column.
	rowValue := func(p []byte) string {
		t.Helper()
		// A header byte, a one-byte null bitmap, then a length-encoded string.
		require.Equal(t, byte(0), p[0])
		require.Equal(t, byte(0), p[1])
		switch p[2] {
		case 0xfc:
			n := int(binary.LittleEndian.Uint16(p[3:5]))
			return string(p[5 : 5+n])
		case 0xfd:
			n := int(p[3]) | int(p[4])<<8 | int(p[5])<<16
			return string(p[6 : 6+n])
		default:
			require.Less(t, p[2], byte(0xfb))
			return string(p[3 : 3+int(p[2])])
		}
	}

	writePacket(append([]byte{vsql.ComPrepare}, query...))
	prepared := readPacket()
	require.Equal(t, byte(0), prepared[0])
	stmtID := binary.LittleEndian.Uint32(prepared[1:5])
	require.Equal(t, uint16(1), binary.LittleEndian.Uint16(prepared[5:7]))
	require.Equal(t, uint16(0), binary.LittleEndian.Uint16(prepared[7:9]))
	readPacket() // the column definition
	if conn.Capabilities&vsql.CapabilityClientDeprecateEOF == 0 {
		readPacket()
	}

	execute := []byte{vsql.ComStmtExecute, 0, 0, 0, 0, vsql.ReadOnly, 1, 0, 0, 0}
	binary.LittleEndian.PutUint32(execute[1:5], stmtID)
	writePacket(execute)
	// The column count and definition; the rows come from fetches.
	require.Len(t, readResponse(), 2)

	var fetched int
	for fetched < numRows {
		fetch := []byte{vsql.ComStmtFetch, 0, 0, 0, 0, 0, 0, 0, 0}
		binary.LittleEndian.PutUint32(fetch[1:5], stmtID)
		binary.LittleEndian.PutUint32(fetch[5:9], fetchSize)
		writePacket(fetch)
		rows := readResponse()
		require.NotEmpty(t, rows)
		for _, p := range rows {
			fetched++
			if got := rowValue(p); got != rowText(fetched) {
				t.Fatalf("row %d: got %.40q..., want %.40q...", fetched, got, rowText(fetched))
			}
		}
	}
	require.Equal(t, numRows, fetched)

	closeStmt := []byte{vsql.ComStmtClose, 0, 0, 0, 0}
	binary.LittleEndian.PutUint32(closeStmt[1:5], stmtID)
	writePacket(closeStmt)
	res, err := conn.ExecuteFetch("select 1", 1, false)
	require.NoError(t, err)
	require.Equal(t, "1", res.Rows[0][0].ToString())
}
