package buffer

import (
	"sync"
	"testing"
)

func TestRingBufferFIFOAndBackpressureDrop(t *testing.T) {
	rb := New[int](3)
	if !rb.Push(1) || !rb.Push(2) || !rb.Push(3) {
		t.Fatal("expected first 3 pushes to succeed")
	}
	if rb.Push(4) {
		t.Fatal("expected 4th push to be dropped when full")
	}
	dropped, hwm, cur := rb.Stats()
	if dropped != 1 || hwm != 3 || cur != 3 {
		t.Fatalf("unexpected stats: dropped=%d hwm=%d cur=%d", dropped, hwm, cur)
	}
	batch := rb.PopBatch(2)
	if len(batch) != 2 || batch[0] != 1 || batch[1] != 2 {
		t.Fatalf("unexpected FIFO batch: %v", batch)
	}
	if !rb.Push(5) {
		t.Fatal("expected push after draining to succeed")
	}
	rest := rb.PopBatch(10)
	if len(rest) != 2 || rest[0] != 3 || rest[1] != 5 {
		t.Fatalf("unexpected wrap-around batch: %v", rest)
	}
}

func TestRingBufferConcurrentStress(t *testing.T) {
	rb := New[int](256)
	var wg sync.WaitGroup
	for p := 0; p < 8; p++ {
		wg.Add(1)
		go func() {
			defer wg.Done()
			for i := 0; i < 500; i++ {
				rb.Push(i)
			}
		}()
	}
	for c := 0; c < 4; c++ {
		wg.Add(1)
		go func() {
			defer wg.Done()
			for i := 0; i < 200; i++ {
				rb.PopBatch(16)
			}
		}()
	}
	wg.Wait()
}

func BenchmarkRingPushPop(b *testing.B) {
	rb := New[int](1024)
	b.ReportAllocs()
	b.ResetTimer()
	for i := 0; i < b.N; i++ {
		rb.Push(i)
		if i&63 == 63 {
			rb.PopBatch(64)
		}
	}
}
