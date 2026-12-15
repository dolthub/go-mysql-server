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

package sql

import (
	"bytes"
	"testing"
	"unicode/utf8"

	"github.com/stretchr/testify/require"
)

func TestWeightScanner(t *testing.T) {
	// https://github.com/dolthub/dolt/issues/12342
	t.Parallel()

	t.Run("malformed utf-8", func(t *testing.T) {
		t.Parallel()
		sorter := Collation_utf8mb4_unicode_ci.Sorter()
		ws := NewWeightScanner(Collation_utf8mb4_unicode_ci, "b\xff\u200bob")
		var got []int32
		for {
			w, ok := ws.Next()
			if !ok {
				break
			}
			got = append(got, w)
		}
		require.Equal(t, []int32{sorter('b'), sorter(utf8.RuneError), sorter('o'), sorter('b')}, got)

		var buf bytes.Buffer
		require.NoError(t, Collation_utf8mb4_unicode_ci.WriteWeightString(&buf, "b\xff\u200bob"))
		var wantBuf bytes.Buffer
		require.NoError(t, Collation_utf8mb4_unicode_ci.WriteWeightString(&wantBuf, "b\ufffdob"))
		require.Equal(t, wantBuf.Bytes(), buf.Bytes())
	})

	t.Run("binary collation", func(t *testing.T) {
		t.Parallel()
		binScanner := NewWeightScanner(Collation_binary, "\x00\xff")
		w, ok := binScanner.Next()
		require.True(t, ok)
		require.Equal(t, int32(0), w)

		w, ok = binScanner.Next()
		require.True(t, ok)
		require.Equal(t, int32(0xff), w)

		_, ok = binScanner.Next()
		require.False(t, ok)
		require.Equal(t, []byte("\x00\xff"), Collation_binary.appendWeightString(nil, "\x00\xff"))
	})
}
