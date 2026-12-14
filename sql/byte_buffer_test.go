// Copyright 2024 Dolthub, Inc.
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
	"testing"

	"github.com/stretchr/testify/require"
)

func TestGrowByteBuffer(t *testing.T) {
	b := NewByteBuffer(10)

	// grow less than boundary
	src1 := []byte{1, 1, 1}
	obj1 := append(b.Get(), src1...)
	b.Grow(len(src1))

	require.Equal(t, 10, len(b.buf))
	require.Equal(t, 3, b.i)
	require.Equal(t, 10, cap(obj1))

	// grow to boundary
	src2 := []byte{0, 0, 0, 0, 0, 0, 0}
	obj2 := append(b.Get(), src2...)
	b.Grow(len(src2))

	require.Equal(t, 20, len(b.buf))
	require.Equal(t, 10, b.i)
	require.Equal(t, 7, cap(obj2))

	src3 := []byte{2, 2, 2, 2, 2}
	obj3 := append(b.Get(), src3...)
	b.Grow(len(src3))

	require.Equal(t, 20, len(b.buf))
	require.Equal(t, 15, b.i)
	require.Equal(t, 10, cap(obj3))

	// grow exceeds boundary

	src4 := []byte{3, 3, 3, 3, 3, 3, 3, 3}
	obj4 := append(b.Get(), src4...)
	b.Grow(len(src4))

	require.Equal(t, 40, len(b.buf))
	require.Equal(t, 15, b.i)
	require.Equal(t, 16, cap(obj4))

	// objects are all valid after doubling
	require.Equal(t, src1, obj1)
	require.Equal(t, src2, obj2)
	require.Equal(t, src3, obj3)
	require.Equal(t, src4, obj4)

	// reset
	b.Reset()
	require.Equal(t, 40, len(b.buf))
	require.Equal(t, 0, b.i)
}

func TestByteBufferCommitAndReserve(t *testing.T) {
	b := NewByteBuffer(16)

	// Commit advances cursor when slice points into b.buf.
	dst := b.Get()
	s1 := append(dst, "hello"...)
	b.Commit(s1)
	require.Equal(t, 5, b.i)

	// Commit ignores slices allocated outside b.buf (e.g. zero-copy strings/blobs).
	external := []byte("0123456789abcdef0123456789abcdef")
	b.Commit(external)
	require.Equal(t, 5, b.i)
	require.Equal(t, 16, len(b.buf))

	// Commit handles 1-byte offset (e.g. float "-0" trimming leading '-').
	dst2 := b.Get()
	raw := append(dst2, "-0"...)
	b.Commit(raw[1:])
	require.Equal(t, 7, b.i)

	// Reserve allocates a fresh backing slice when remaining capacity is insufficient,
	// preserving previously written slices in the old backing array.
	r1 := b.Reserve(20)
	require.Equal(t, 20, len(r1))
	require.Equal(t, 20, cap(r1))
	copy(r1, "abcdefghijklmnopqrst")
	require.Equal(t, []byte("hello"), s1)
	require.Equal(t, []byte("0"), raw[1:])

	// Oversized Reserve returns a standalone slice without growing b.buf.
	capBefore := len(b.buf)
	big := b.Reserve(maxBatchByteBuffCap + 1024)
	require.Equal(t, maxBatchByteBuffCap+1024, len(big))
	require.Equal(t, capBefore, len(b.buf))

	// PutByteBuffer resets small buffers and does not panic on nil or large buffers.
	PutByteBuffer(nil)
	PutByteBuffer(b)
	require.Equal(t, 0, b.i)

	large := NewByteBuffer(maxPooledByteBuffCap + 1)
	large.Reserve(10)
	PutByteBuffer(large)
	require.Equal(t, 0, large.i)
}
