package cache

import (
	"fmt"
	"testing"
)

// order walks the list from MRU to LRU. Tests assert on this rather than on
// internal indices, so the storage layout can change without rewriting them.
func (c *Cache) order() []string {
	var keys []string
	for i := c.at(sentinel).next; i != sentinel; i = c.at(i).next {
		keys = append(keys, c.at(i).key)
	}
	return keys
}

func TestEvictsLeastRecentlyUsed(t *testing.T) {
	c := New(30) // three 10-byte values fit exactly

	c.Set("a", "0123456789")
	c.Set("b", "0123456789")
	c.Set("c", "0123456789")

	if got := c.order(); fmt.Sprint(got) != "[c b a]" {
		t.Fatalf("after three sets, order = %v, want [c b a]", got)
	}

	// Touching a makes it the most recent, so b becomes the eviction victim
	// even though a was inserted first.
	if _, ok := c.Get("a"); !ok {
		t.Fatal("Get(a) missed")
	}
	c.Set("d", "0123456789")

	if c.Exists("b") {
		t.Error("b survived; the LRU order ignored the Get on a")
	}
	if !c.Exists("a") {
		t.Error("a was evicted despite being touched")
	}
	if got, want := c.Usage(), int64(30); got != want {
		t.Errorf("usage = %d, want %d", got, want)
	}
	if got := c.order(); fmt.Sprint(got) != "[d a c]" {
		t.Errorf("order = %v, want [d a c]", got)
	}
}

func TestOverwriteAdjustsUsage(t *testing.T) {
	c := New(0) // unbounded, so nothing is evicted underneath the assertions

	c.Set("k", "12345")
	c.Set("k", "1")

	if got, want := c.Usage(), int64(1); got != want {
		t.Errorf("usage after shrinking overwrite = %d, want %d", got, want)
	}
	if got, want := c.Len(), 1; got != want {
		t.Errorf("len = %d, want %d", got, want)
	}
	if len(c.free) != 0 {
		t.Errorf("overwrite leaked a slot: free = %v", c.free)
	}

	c.Set("k", "1234567890")
	if got, want := c.Usage(), int64(10); got != want {
		t.Errorf("usage after growing overwrite = %d, want %d", got, want)
	}
}

func TestDeleteReleasesSlotAndUsage(t *testing.T) {
	c := New(0)
	c.Set("a", "12345")
	c.Set("b", "12345")

	if !c.Delete("a") {
		t.Fatal("Delete(a) reported the key absent")
	}
	if c.Delete("a") {
		t.Error("second Delete(a) reported the key present")
	}
	if got, want := c.Usage(), int64(5); got != want {
		t.Errorf("usage = %d, want %d", got, want)
	}
	if len(c.free) != 1 {
		t.Errorf("free = %v, want one reusable slot", c.free)
	}
	if got := c.order(); fmt.Sprint(got) != "[b]" {
		t.Errorf("order = %v, want [b]", got)
	}
}

// Once the cache is at its budget every insert evicts first, so the freelist
// always has a slot and the storage stops growing for good.
func TestSteadyStateReusesSlots(t *testing.T) {
	c := New(100)

	// Fill to the budget, then one more. Eviction runs after allocation — the
	// new value's size has to be applied before the cache knows how much to
	// drop — so crossing the budget costs exactly one extra slot, once.
	for i := range 11 {
		c.Set(fmt.Sprintf("warm%d", i), "0123456789")
	}
	high := c.high

	for i := range 10_000 {
		c.Set(fmt.Sprintf("key%d", i), "0123456789")
	}

	if c.high != high {
		t.Errorf("allocated %d new slots in steady state; the freelist is not being used", c.high-high)
	}
	if c.Usage() > 100 {
		t.Errorf("usage = %d, over the 100-byte budget", c.Usage())
	}
}

// A value bigger than the whole budget evicts everything else and then stays,
// leaving the cache over budget rather than failing the write.
func TestOversizedValueIsKept(t *testing.T) {
	c := New(10)
	c.Set("small", "12345")
	c.Set("big", "this value is considerably larger than ten bytes")

	if c.Exists("small") {
		t.Error("small survived an insert that blew the budget")
	}
	got, ok := c.Get("big")
	if !ok {
		t.Fatal("the oversized value was not stored")
	}
	if got != "this value is considerably larger than ten bytes" {
		t.Errorf("big = %q", got)
	}
}

// The list is walked by index across chunk boundaries, so it has to survive
// more entries than one chunk holds.
func TestCrossesChunkBoundary(t *testing.T) {
	c := New(0)

	const n = chunkSize + 100
	for i := range n {
		c.Set(fmt.Sprintf("key%d", i), fmt.Sprintf("value%d", i))
	}

	if got := c.Len(); got != n {
		t.Fatalf("len = %d, want %d", got, n)
	}
	if got := len(c.order()); got != n {
		t.Fatalf("walked %d entries, want %d — the list broke across chunks", got, n)
	}
	for i := range n {
		want := fmt.Sprintf("value%d", i)
		if got, ok := c.Get(fmt.Sprintf("key%d", i)); !ok || got != want {
			t.Fatalf("key%d = %q (present %v), want %q", i, got, ok, want)
		}
	}
	if len(c.chunks) < 2 {
		t.Errorf("only %d chunk(s) allocated; the test did not cross a boundary", len(c.chunks))
	}
}
