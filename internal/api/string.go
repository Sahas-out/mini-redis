package api

import (
	"github.com/Sahas-out/mini-redis/internal/cache"
	"github.com/Sahas-out/mini-redis/internal/resp"
)

func ping(_ *cache.Cache, args []string) resp.Result {
	if len(args) == 1 {
		return resp.Bulk(args[0])
	}
	return resp.Simple("PONG")
}

func echo(_ *cache.Cache, args []string) resp.Result {
	return resp.Bulk(args[0])
}

func get(c *cache.Cache, args []string) resp.Result {
	if !checkKind(c, args[0], kindString) {
		return errWrongType
	}
	if v, ok := c.Get(args[0]); ok {
		return resp.Bulk(v)
	}
	return resp.Nil()
}

func set(c *cache.Cache, args []string) resp.Result {
	// EX/PX and the other options arrive with the TTL iteration.
	if !checkKind(c, args[0], kindString) {
		return errWrongType
	}
	c.Set(args[0], args[1])
	return resp.Simple("OK")
}

// del removes whole keys of any shape, which for an aggregate means its
// elements as well as its metadata — otherwise the elements would linger as
// unreachable entries until eviction happened to reap them.
func del(c *cache.Cache, args []string) resp.Result {
	n := 0
	for _, name := range args {
		if dropKey(c, name) {
			n++
		}
	}
	return resp.Int(int64(n))
}

func dropKey(c *cache.Cache, name string) bool {
	switch kindOf(c, name) {
	case kindString:
		return c.Delete(name)

	case kindHash:
		for _, field := range hashFields(c, name) {
			c.Delete(hashField(name, field))
		}
		return c.Delete(hashMeta(name))

	case kindList:
		start, end := listBounds(c, name)
		for i := start; i < end; i++ {
			c.Delete(listElem(name, i))
		}
		return c.Delete(listMeta(name))
	}
	return false
}

func exists(c *cache.Cache, args []string) resp.Result {
	n := 0
	for _, name := range args {
		if kindOf(c, name) != kindNone {
			n++
		}
	}
	return resp.Int(int64(n))
}

// dbsize reports raw cache entries, so an aggregate counts as its metadata plus
// one per element. Reporting logical keys would mean maintaining a second
// count; this is the honest number the cache actually holds.
func dbsize(c *cache.Cache, _ []string) resp.Result {
	return resp.Int(int64(c.Len()))
}
