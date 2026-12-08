package store

import (
	"math/bits"
	"sync"

	"github.com/apache/arrow-go/v18/arrow/memory"
)

const (
	arrowMinShift = 6  // 64 B
	arrowMaxShift = 23 // 8 MiB
	arrowBuckets  = arrowMaxShift - arrowMinShift + 1
)

// pooledArrowAllocator caches power-of-2 Arrow buffers (64 B..8 MiB) in
// sync.Pool buckets while delegating raw backing allocation to
// memory.DefaultAllocator so 64-byte alignment is preserved.
type pooledArrowAllocator struct {
	pools [arrowBuckets]sync.Pool
}

var arrowAlloc memory.Allocator = &pooledArrowAllocator{}

func arrowBucketIndex(size int) (idx, bucketSize int, ok bool) {
	if size <= 0 || size > 1<<arrowMaxShift {
		return 0, 0, false
	}
	if size <= 1<<arrowMinShift {
		return 0, 1 << arrowMinShift, true
	}
	shift := bits.Len(uint(size - 1))
	return shift - arrowMinShift, 1 << shift, true
}

func (a *pooledArrowAllocator) Allocate(size int) []byte {
	idx, bucketSize, ok := arrowBucketIndex(size)
	if !ok {
		return memory.DefaultAllocator.Allocate(size)
	}
	if v := a.pools[idx].Get(); v != nil {
		bp := v.(*[]byte)
		b := (*bp)[:size:bucketSize]
		clear(b)
		return b
	}
	raw := memory.DefaultAllocator.Allocate(bucketSize)
	return raw[:size:bucketSize]
}

func (a *pooledArrowAllocator) Reallocate(size int, b []byte) []byte {
	if cap(b) >= size {
		oldLen := len(b)
		nb := b[:size]
		if size > oldLen {
			clear(nb[oldLen:])
		}
		return nb
	}
	nb := a.Allocate(size)
	copy(nb, b)
	a.Free(b)
	return nb
}

func (a *pooledArrowAllocator) Free(b []byte) {
	c := cap(b)
	if c < 1<<arrowMinShift || c > 1<<arrowMaxShift || (c&(c-1)) != 0 {
		return
	}
	idx := bits.TrailingZeros(uint(c)) - arrowMinShift
	full := b[:c:c]
	a.pools[idx].Put(&full)
}
