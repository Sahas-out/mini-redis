// Package cache holds the key/value data itself.
//
// Nothing in here is safe for concurrent use, and that is the design: exactly
// one goroutine — the store — ever touches a Cache, so it needs no locks. If a
// mutex ever appears in this package, something upstream has gone wrong.
//
// This is the deliberately simple version: a plain map, no eviction, no
// expiry. The LRU list and TTL machinery described in docs/pseudocode.md
// replace the internals later without changing this API.
package cache

// Cache is an unsynchronized in-memory key/value map.
type Cache struct {
	items map[string]string
}

func New() *Cache {
	return &Cache{items: make(map[string]string)}
}

// Get returns the value for key and whether it was present.
func (c *Cache) Get(key string) (string, bool) {
	v, ok := c.items[key]
	return v, ok
}

// Set stores value under key, overwriting any previous value.
func (c *Cache) Set(key, value string) {
	c.items[key] = value
}

// Delete removes key and reports whether it existed.
func (c *Cache) Delete(key string) bool {
	if _, ok := c.items[key]; !ok {
		return false
	}
	delete(c.items, key)
	return true
}

// Exists reports whether key is present.
func (c *Cache) Exists(key string) bool {
	_, ok := c.items[key]
	return ok
}

// Len returns the number of keys held.
func (c *Cache) Len() int { return len(c.items) }
