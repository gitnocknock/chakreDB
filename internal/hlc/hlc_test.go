package hlc

import (
	"sync"
	"testing"
	"time"
)

func TestMonotonic(t *testing.T) {
	var wall int64 = 1000
	c := NewClockWithSource(func() int64 { return wall }, time.Second)
	prev := c.Now()
	for i := 0; i < 100000; i++ {
		ts := c.Now()
		if ts <= prev {
			t.Fatalf("not monotonic: %s <= %s", ts, prev)
		}
		prev = ts
	}
	// Logical counter overflowed into the wall component.
	if prev.Wall() <= wall {
		t.Fatalf("expected wall to advance past %d via logical overflow, got %s", wall, prev)
	}
}

func TestUpdateCausality(t *testing.T) {
	var a, b int64 = 1000, 500 // b's clock lags by 500ms
	ca := NewClockWithSource(func() int64 { return a }, time.Second)
	cb := NewClockWithSource(func() int64 { return b }, time.Second)
	send := ca.Now()
	recv, err := cb.Update(send)
	if err != nil {
		t.Fatal(err)
	}
	if recv <= send {
		t.Fatalf("receive %s must be after send %s", recv, send)
	}
	if after := cb.Now(); after <= recv {
		t.Fatalf("subsequent event %s must be after receive %s", after, recv)
	}
}

func TestMaxOffset(t *testing.T) {
	c := NewClockWithSource(func() int64 { return 1000 }, 100*time.Millisecond)
	if _, err := c.Update(New(5000, 0)); err == nil {
		t.Fatal("expected offset error")
	}
}

func TestConcurrentUnique(t *testing.T) {
	c := NewClock(0)
	var mu sync.Mutex
	seen := map[Timestamp]bool{}
	var wg sync.WaitGroup
	for g := 0; g < 8; g++ {
		wg.Add(1)
		go func() {
			defer wg.Done()
			for i := 0; i < 2000; i++ {
				ts := c.Now()
				mu.Lock()
				if seen[ts] {
					t.Errorf("duplicate timestamp %s", ts)
				}
				seen[ts] = true
				mu.Unlock()
			}
		}()
	}
	wg.Wait()
}
