package spsc

import (
	"fmt"
	"math"
	"math/rand/v2"
	"slices"
	"testing"
)

func TestV5ExtraSliceLength(t *testing.T) {
	q := New[int](128)
	for i := 1; i <= 100; i++ {
		if !q.Enqueue(i) {
			t.Fatalf("prefill stopped at %d", i)
		}
	}
	dst := make([]int, 0, 32)
	n := q.DequeueBatch(dst)
	if n != 0 || q.head.Load() != 0 || q.tail.Load() != 100 {
		t.Fatal("empty dst consumed messages")
	}
	t.Logf("len=%d cap=%d removed=%d left=%d", len(dst), cap(dst), n, q.tail.Load()-q.head.Load())
	dst = dst[:cap(dst)]
	n = q.DequeueBatch(dst)
	if n != 32 || dst[0] != 1 || dst[31] != 32 || q.head.Load() != 32 {
		t.Fatal("reslice failed")
	}
	t.Logf("len=%d cap=%d removed=%d left=%d", len(dst), cap(dst), n, q.tail.Load()-q.head.Load())
}

// Check 100,000 deterministic mixtures of scalar and batch operations.
// Begin just before uint64 rollover and use a simple slice as the reference.
func TestV5ExtraAgainstFIFO(t *testing.T) {
	r := rand.New(rand.NewPCG(14521, 857932))
	for _, c := range []int{1, 2, 4, 8, 16, 32, 64, 128, 256, 512} {
		const start uint64 = math.MaxUint64 - 17
		q := New[int](c)
		q.head.Store(start)
		q.tail.Store(start)
		q.cachedHead, q.cachedTail = start, start
		q.consumerHead, q.producerTail = start, start
		ref := make([]int, 0, c)
		buf := make([]int, 2*c+1)
		next := 1
		for i := range 10000 {
			n := r.IntN(len(buf) + 1)
			switch r.IntN(4) {
			case 0:
				can := len(ref) < c
				if q.Enqueue(next) != can {
					t.Fatalf("capacity=%d step=%d: scalar enqueue", c, i)
				}
				if can {
					ref = append(ref, next)
					next++
				}
			case 1:
				v, ok := q.Dequeue()
				if ok != (len(ref) > 0) || (ok && v != ref[0]) || (!ok && v != 0) {
					t.Fatalf("capacity=%d step=%d: scalar dequeue", c, i)
				}
				if ok {
					ref = ref[1:]
				}
			case 2:
				for j := range n {
					buf[j] = next + j
				}
				want := min(n, c-len(ref))
				if m := q.EnqueueBatch(buf[:n]); m != want {
					t.Fatalf("enqueue c=%d i=%d want=%d got=%d", c, i, want, m)
				}
				ref = append(ref, buf[:want]...)
				next += want
			case 3:
				for j := range n {
					buf[j] = -1
				}
				want := min(n, len(ref))
				if m := q.DequeueBatch(buf[:n]); m != want || !slices.Equal(buf[:want], ref[:want]) {
					t.Fatalf("dequeue c=%d i=%d want=%d got=%d", c, i, want, m)
				}
				for _, v := range buf[want:n] {
					if v != -1 {
						t.Fatalf("capacity=%d step=%d: changed suffix", c, i)
					}
				}
				ref = ref[want:]
			}
			if q.tail.Load()-q.head.Load() != uint64(len(ref)) || q.head.Load() != q.consumerHead || q.tail.Load() != q.producerTail {
				t.Fatalf("capacity=%d step=%d: invalid counters", c, i)
			}
		}
	}
}

func TestV5ExtraUnequalTransfers(t *testing.T) {
	for _, pair := range [][2]int{{127, 129}, {129, 127}, {17, 33}, {513, 7}, {1, 128}, {128, 1}} {
		t.Run(fmt.Sprintf("send=%d/recv=%d", pair[0], pair[1]), func(t *testing.T) {
			v5Transfer(t, 256, pair[0], pair[1], 100003)
		})
	}
}

// Of the three matched widths, only 128 divides 4,096. The others can
// split a single transfer over the end of the array and the beginning.
// The final two cases give the producer and consumer different batch sizes.
// As in V5, one op is one checked uint64 message.
func BenchmarkV5Widths(b *testing.B) {
	for _, pair := range [][2]int{{127, 127}, {128, 128}, {129, 129}, {128, 32}, {32, 128}} {
		b.Run(fmt.Sprintf("send=%d/recv=%d", pair[0], pair[1]), func(b *testing.B) {
			v5Transfer(b, 4096, pair[0], pair[1], b.N)
		})
	}
}
