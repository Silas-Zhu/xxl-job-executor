package queue

import (
	"sync"
	"testing"
)

func TestClearAndReuse(t *testing.T) {
	q := NewQueue()
	q.Capacity = 1
	if q.Put(1) != nil || q.Put(2) == nil {
		t.Fatal("capacity not enforced")
	}
	q.Clear()
	if q.HasNext() || q.Put(3) != nil {
		t.Fatal("clear did not release the queue")
	}
	if ok, v := q.Poll(); !ok || v != 3 {
		t.Fatalf("unexpected item %v", v)
	}
}

func TestConcurrentCapacity(t *testing.T) {
	q := NewQueue()
	q.Capacity = 8
	var wg sync.WaitGroup
	for i := range 64 {
		wg.Go(func() { _ = q.Put(i) })
	}
	wg.Wait()
	if q.Count != q.Capacity {
		t.Fatalf("size = %d", q.Count)
	}
	for range 64 {
		wg.Go(func() { q.Poll() })
	}
	wg.Wait()
	if q.Count != 0 || q.HasNext() {
		t.Fatal("not drained")
	}
}

func TestZeroValue(t *testing.T) {
	var q Queue
	q.Clear()
	if ok, _ := q.Poll(); ok {
		t.Fatal("zero-value queue is not empty")
	}
	if err := q.Put(nil); err == nil {
		t.Fatal("accepted nil")
	}
	if err := q.Put("first"); err != nil {
		t.Fatal(err)
	}
	if ok, item := q.Poll(); !ok || item != "first" {
		t.Fatalf("unexpected item %v", item)
	}
}
