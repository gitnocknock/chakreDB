// Package hlc implements Hybrid Logical Clocks (Kulkarni et al.).
//
// A timestamp packs a 48-bit physical component (Unix milliseconds) and a
// 16-bit logical counter into a single uint64, so timestamps compare with
// plain integer comparison and respect causality across nodes whose wall
// clocks drift by a bounded amount.
package hlc

import (
	"errors"
	"fmt"
	"sync"
	"sync/atomic"
	"time"
)

const (
	logicalBits = 16
	logicalMask = 1<<logicalBits - 1
)

// Timestamp is a packed hybrid logical timestamp.
type Timestamp uint64

// New builds a timestamp from its components.
func New(wallMillis int64, logical uint16) Timestamp {
	return Timestamp(uint64(wallMillis)<<logicalBits | uint64(logical))
}

func (t Timestamp) Wall() int64     { return int64(t >> logicalBits) }
func (t Timestamp) Logical() uint16 { return uint16(t & logicalMask) }
func (t Timestamp) Time() time.Time { return time.UnixMilli(t.Wall()) }
func (t Timestamp) IsZero() bool    { return t == 0 }
func (t Timestamp) String() string  { return fmt.Sprintf("%d.%d", t.Wall(), t.Logical()) }
func (t Timestamp) next() Timestamp {
	if t.Logical() == logicalMask {
		return New(t.Wall()+1, 0)
	}
	return t + 1
}

// ErrClockOffset is returned by Update when a remote timestamp is further in
// the future than the configured maximum offset.
var ErrClockOffset = errors.New("hlc: remote clock offset exceeds maximum")

// Clock is a thread-safe hybrid logical clock.
type Clock struct {
	mu        sync.Mutex
	last      Timestamp
	physical  func() int64
	maxOffset time.Duration
	skew      atomic.Int64 // injected skew in ms, used by chaos tests
}

// NewClock returns a clock backed by the system wall clock.
func NewClock(maxOffset time.Duration) *Clock {
	return NewClockWithSource(func() int64 { return time.Now().UnixMilli() }, maxOffset)
}

// NewClockWithSource returns a clock backed by a custom millisecond source.
func NewClockWithSource(src func() int64, maxOffset time.Duration) *Clock {
	return &Clock{physical: src, maxOffset: maxOffset}
}

// SetSkew shifts this clock's physical source, simulating clock drift.
func (c *Clock) SetSkew(d time.Duration) { c.skew.Store(d.Milliseconds()) }

func (c *Clock) pt() int64 { return c.physical() + c.skew.Load() }

// Now returns a timestamp greater than every timestamp previously returned
// or observed by this clock.
func (c *Clock) Now() Timestamp {
	c.mu.Lock()
	defer c.mu.Unlock()
	if pt := c.pt(); pt > c.last.Wall() {
		c.last = New(pt, 0)
	} else {
		c.last = c.last.next()
	}
	return c.last
}

// Last returns the most recent timestamp without advancing the clock.
func (c *Clock) Last() Timestamp {
	c.mu.Lock()
	defer c.mu.Unlock()
	return c.last
}

// Update merges a timestamp received from a remote node so that subsequent
// local events are ordered after it.
func (c *Clock) Update(remote Timestamp) (Timestamp, error) {
	if remote == 0 {
		return c.Now(), nil
	}
	c.mu.Lock()
	defer c.mu.Unlock()
	pt := c.pt()
	if c.maxOffset > 0 && remote.Wall()-pt > c.maxOffset.Milliseconds() {
		return c.last, fmt.Errorf("%w: remote=%s local=%d", ErrClockOffset, remote, pt)
	}
	l := c.last
	wall := max(l.Wall(), remote.Wall(), pt)
	var ts Timestamp
	switch {
	case wall == l.Wall() && wall == remote.Wall():
		ts = max(l, remote).next()
	case wall == l.Wall():
		ts = l.next()
	case wall == remote.Wall():
		ts = remote.next()
	default:
		ts = New(wall, 0)
	}
	c.last = ts
	return ts, nil
}
