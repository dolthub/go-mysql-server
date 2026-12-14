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
	"sync"
)

const (
	defaultByteBuffCap   = 4096
	maxPooledByteBuffCap = 64 * 1024
	maxBatchByteBuffCap  = 1024 * 1024
)

var ByteBufPool = sync.Pool{
	New: func() any {
		return NewByteBuffer(defaultByteBuffCap)
	},
}

// PutByteBuffer resets |b| and returns it to ByteBufPool if its backing buffer
// is small enough to pool without pinning excess memory.
func PutByteBuffer(b *ByteBuffer) {
	if b == nil {
		return
	}

	b.Reset()
	if cap(b.buf) <= maxPooledByteBuffCap {
		ByteBufPool.Put(b)
	}
}

type ByteBuffer struct {
	buf []byte
	i   int
}

func NewByteBuffer(initCap int) *ByteBuffer {
	buf := make([]byte, initCap)
	return &ByteBuffer{buf: buf}
}

// EnsureFree ensures at least |minFree| bytes are available at the tail of |b.buf|.
// When growing, it allocates a fresh backing slice without copying previously written
// bytes (existing slices keep referencing the old backing array) and resets |b.i| to 0.
func (b *ByteBuffer) EnsureFree(minFree int) {
	if len(b.buf)-b.i >= minFree {
		return
	}

	newCap := len(b.buf) * 2
	if newCap < minFree {
		newCap = minFree
	}

	if newCap > maxBatchByteBuffCap && minFree <= maxBatchByteBuffCap {
		newCap = maxBatchByteBuffCap
	}

	b.buf = make([]byte, newCap)
	b.i = 0
}

// Reserve returns a slice of length and capacity |n|. When |n| fits within
// |maxBatchByteBuffCap|, the slice is carved out of |b.buf| so it can be reused
// across batches after Reset. Oversized requests receive a standalone slice so
// |b.buf| does not stay permanently inflated.
func (b *ByteBuffer) Reserve(n int) []byte {
	if n == 0 {
		return []byte{}
	}

	if n > maxBatchByteBuffCap {
		return make([]byte, n)
	}

	b.EnsureFree(n)
	start := b.i
	b.i += n
	return b.buf[start:b.i:b.i]
}

// Commit advances |b.i| only if |written| points into the current writable tail
// of |b.buf| (as handed out by Get). Slices that were zero-copy or allocated
// outside |b.buf| leave |b| untouched.
func (b *ByteBuffer) Commit(written []byte) {
	n := len(written)
	if n == 0 || b.i >= len(b.buf) {
		return
	}

	rem := len(b.buf) - b.i
	if n <= rem && &written[0] == &b.buf[b.i] {
		b.i += n
		return
	}

	// Float formatters can slice off a leading '-' for "-0", shifting the
	// returned slice start by one byte within |b.buf|.
	if n+1 <= rem && &written[0] == &b.buf[b.i+1] {
		b.i += n + 1
	}
}

// Grow records the latest used byte position. Callers
// are responsible for accurately reporting which bytes
// they expect to be protected.
func (b *ByteBuffer) Grow(n int) {
	newI := b.i
	if b.i+n <= len(b.buf) {
		// Increment |b.i| if no alloc
		newI += n
	}
	if b.i+n >= len(b.buf) {
		// No more space, double.
		// An external allocation doubled the cap using the size of
		// the override object, which if used could lead to overall
		// shrinking behavior.
		b.Double()
	}
	b.i = newI
}

// Double expands the backing array by 2x. We do this
// here because the runtime only doubles based on slice
// length.
func (b *ByteBuffer) Double() {
	buf := make([]byte, len(b.buf)*2)
	copy(buf, b.buf)
	b.buf = buf
}

// Get returns a zero length slice beginning at a safe
// write position.
func (b *ByteBuffer) Get() []byte {
	return b.buf[b.i:b.i]
}

func (b *ByteBuffer) Reset() {
	b.i = 0
}
