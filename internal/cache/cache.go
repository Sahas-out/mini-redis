// Package cache holds the key/value data itself.
//
// Nothing in here is safe for concurrent use, and that is the design: exactly
// one goroutine — the store — ever touches a Cache, so it needs no locks. If a
// mutex ever appears in this package, something upstream has gone wrong.
//
// The cache is bounded by a byte budget and evicts least-recently-used entries
// to stay inside it. The LRU list is built from int32 slice indices rather than
// pointers, which is the whole reason this file looks the way it does: a
// container/list-based cache costs two heap allocations and roughly eight
// pointer words per entry for the garbage collector to trace, and the mark
// phase scales with exactly that. Here it is no allocations and three.
//
// It is not pointer-free — key and value are still string headers. Getting to
// zero would mean packing them into a byte arena and storing offsets, which is
// a different and considerably harder data structure.
package cache

const (
	// Entries live in fixed-size chunks rather than one growing slice. Growth
	// then never copies — which matters because the single store goroutine is
	// the whole server's critical path, and a multi-megabyte memmove on it
	// stalls every connected client — and entry addresses never move, so a
	// *entry stays valid across other calls. With an appended slice, holding
	// one across an insert is a use-after-realloc bug.
	chunkBits = 12
	chunkSize = 1 << chunkBits // 4096 entries, ~160 KiB per chunk
	chunkMask = chunkSize - 1

	// Slot 0 is a permanent sentinel, never a real entry. The list is circular
	// through it: at(sentinel).next is the MRU and at(sentinel).prev the LRU,
	// and an empty list has both pointing back at the sentinel. That invariant
	// removes every nil check from unlink and linkFront.
	sentinel int32 = 0
)

// entry is exactly 40 bytes with no padding.
//
// prev and next are LRU-order neighbours, and carry no relationship whatsoever
// to array order. That decoupling is what lets a new entry take any free slot
// and be linked at the head afterwards, so growing the storage never requires
// re-linking anything.
type entry struct {
	key   string // 16B
	value string // 16B
	prev  int32  // 4B
	next  int32  // 4B
}

// Cache is an unsynchronized, memory-bounded LRU key/value map.
type Cache struct {
	index  map[string]int32
	chunks [][]entry
	free   []int32 // slots returned by Delete and eviction, reused before growing
	high   int32   // high-water mark: the next never-used slot

	// usage counts value bytes only, deliberately. Keys are not accounted, so a
	// workload of many distinct keys with empty values grows without ever
	// registering usage. Counting len(key) too is a one-token change if that
	// ever stops being acceptable.
	usage int64

	// limit is the byte budget. Zero disables eviction entirely.
	limit int64
}

func New(limit int64) *Cache {
	c := &Cache{
		index:  make(map[string]int32),
		chunks: [][]entry{make([]entry, chunkSize)},
		high:   1, // slot 0 is the sentinel
		limit:  limit,
	}
	s := c.at(sentinel)
	s.prev, s.next = sentinel, sentinel
	return c
}

// at resolves a slot index to the entry itself. Power-of-two chunks make this a
// shift and a mask rather than a division.
func (c *Cache) at(i int32) *entry { return &c.chunks[i>>chunkBits][i&chunkMask] }

// Get returns the value for key and whether it was present. A hit counts as a
// use, so Get mutates the LRU order — which is precisely why the store
// serializes every command instead of taking a read lock for reads.
func (c *Cache) Get(key string) (string, bool) {
	i, ok := c.index[key]
	if !ok {
		return "", false
	}
	c.unlink(i)
	c.linkFront(i)
	return c.at(i).value, true
}

// Set stores value under key, overwriting any previous value, then evicts down
// to the budget.
func (c *Cache) Set(key, value string) {
	if i, ok := c.index[key]; ok {
		e := c.at(i)
		c.usage += int64(len(value)) - int64(len(e.value))
		e.value = value
		c.unlink(i)
		c.linkFront(i)
		c.evict()
		return
	}

	i := c.alloc()
	e := c.at(i)
	e.key, e.value = key, value
	c.linkFront(i)
	c.index[key] = i
	c.usage += int64(len(value))
	c.evict()
}

// Delete removes key and reports whether it existed.
func (c *Cache) Delete(key string) bool {
	i, ok := c.index[key]
	if !ok {
		return false
	}
	c.remove(i)
	return true
}

// Exists reports whether key is present. Unlike Get it does not count as a use:
// asking whether something is there is a question about the cache, not a read
// of the value.
func (c *Cache) Exists(key string) bool {
	_, ok := c.index[key]
	return ok
}

// Len returns the number of keys held.
func (c *Cache) Len() int { return len(c.index) }

// Usage returns the accounted value bytes currently held.
func (c *Cache) Usage() int64 { return c.usage }

// alloc returns a slot, preferring one freed earlier so that a cache in steady
// state — where every insert has already evicted something — stops growing its
// storage entirely.
func (c *Cache) alloc() int32 {
	if n := len(c.free); n > 0 {
		i := c.free[n-1]
		c.free = c.free[:n-1]
		return i
	}
	if c.high&chunkMask == 0 {
		c.chunks = append(c.chunks, make([]entry, chunkSize))
	}
	i := c.high
	c.high++
	return i
}

// remove unlinks an entry, drops it from the index, and returns its slot.
func (c *Cache) remove(i int32) {
	e := c.at(i)
	c.usage -= int64(len(e.value))
	delete(c.index, e.key)
	c.unlink(i)

	// Clearing the strings matters: the slot stays live in the chunk forever, so
	// leaving them set would pin their backing arrays until the slot happened to
	// be reused.
	e.key, e.value = "", ""
	c.free = append(c.free, i)
}

// evict drops least-recently-used entries until the cache fits its budget.
//
// It stops with one entry left rather than emptying the cache, which is what
// happens when a single value is larger than the whole budget: everything else
// goes, that entry stays and the cache sits over budget until the next Set. The
// alternative is an out-of-memory error path threaded back through the store,
// which is not worth it for a case that self-corrects.
//
// A newly inserted entry is linked at the front before this runs, so it is the
// last thing the loop would ever consider.
func (c *Cache) evict() {
	for c.limit > 0 && c.usage > c.limit && len(c.index) > 1 {
		c.remove(c.at(sentinel).prev)
	}
}

func (c *Cache) unlink(i int32) {
	e := c.at(i)
	c.at(e.prev).next = e.next
	c.at(e.next).prev = e.prev
}

func (c *Cache) linkFront(i int32) {
	e, s := c.at(i), c.at(sentinel)
	e.prev, e.next = sentinel, s.next
	c.at(s.next).prev = i
	s.next = i
}
