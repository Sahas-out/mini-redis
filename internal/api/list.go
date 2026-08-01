package api

import (
	"strconv"
	"strings"

	"github.com/Sahas-out/mini-redis/internal/cache"
	"github.com/Sahas-out/mini-redis/internal/resp"
)

// A list is the half-open index range [start, end). Both ends move outward:
// LPUSH decrements start, RPUSH increments end, and the pops undo them. Nothing
// is ever renumbered, so a push or pop is O(1) however long the list is and
// however many times it has been pushed — the indices simply drift away from
// zero, which int64 has room for.
func listBounds(c *cache.Cache, name string) (start, end int64) {
	meta, ok := c.Get(listMeta(name))
	if !ok {
		return 0, 0
	}
	s, e, found := strings.Cut(meta, sep)
	if !found {
		return 0, 0
	}
	start, err1 := strconv.ParseInt(s, 10, 64)
	end, err2 := strconv.ParseInt(e, 10, 64)
	if err1 != nil || err2 != nil {
		return 0, 0
	}
	return start, end
}

// putListBounds writes the bounds back, deleting the list outright once it is
// empty so that EXISTS and DEL agree with LLEN.
func putListBounds(c *cache.Cache, name string, start, end int64) {
	if start >= end {
		c.Delete(listMeta(name))
		return
	}
	c.Set(listMeta(name), strconv.FormatInt(start, 10)+sep+strconv.FormatInt(end, 10))
}

func lpush(c *cache.Cache, args []string) resp.Result { return push(c, args, true) }
func rpush(c *cache.Cache, args []string) resp.Result { return push(c, args, false) }

// push appends values one at a time, so LPUSH k a b c leaves c at the head —
// the same left-to-right semantics Redis has.
func push(c *cache.Cache, args []string, left bool) resp.Result {
	name, values := args[0], args[1:]
	if !checkKind(c, name, kindList) {
		return errWrongType
	}

	start, end := listBounds(c, name)
	for _, v := range values {
		if left {
			start--
			c.Set(listElem(name, start), v)
		} else {
			c.Set(listElem(name, end), v)
			end++
		}
	}

	putListBounds(c, name, start, end)
	return resp.Int(end - start)
}

func lpop(c *cache.Cache, args []string) resp.Result { return pop(c, args, true) }
func rpop(c *cache.Cache, args []string) resp.Result { return pop(c, args, false) }

func pop(c *cache.Cache, args []string, left bool) resp.Result {
	name := args[0]
	if !checkKind(c, name, kindList) {
		return errWrongType
	}

	start, end := listBounds(c, name)
	if start >= end {
		return resp.Nil()
	}

	i := start
	if left {
		start++
	} else {
		end--
		i = end
	}

	// The element is consumed whether or not it survived eviction: leaving the
	// bounds untouched on a miss would make LPOP loop forever on a hole.
	v, ok := c.Get(listElem(name, i))
	c.Delete(listElem(name, i))
	putListBounds(c, name, start, end)

	if !ok {
		return resp.Nil()
	}
	return resp.Bulk(v)
}

func llen(c *cache.Cache, args []string) resp.Result {
	if !checkKind(c, args[0], kindList) {
		return errWrongType
	}
	start, end := listBounds(c, args[0])
	return resp.Int(end - start)
}

// lrange takes the usual Redis offsets: inclusive on both ends, negative
// counting back from the tail, and out-of-range clamped rather than refused.
func lrange(c *cache.Cache, args []string) resp.Result {
	name := args[0]
	from, err1 := strconv.ParseInt(args[1], 10, 64)
	to, err2 := strconv.ParseInt(args[2], 10, 64)
	if err1 != nil || err2 != nil {
		return errNotInt
	}
	if !checkKind(c, name, kindList) {
		return errWrongType
	}

	start, end := listBounds(c, name)
	n := end - start
	if from < 0 {
		from += n
	}
	if to < 0 {
		to += n
	}
	from = max(from, 0)
	to = min(to, n-1)
	if from > to {
		return resp.Array()
	}

	out := make([]resp.Result, 0, to-from+1)
	for i := from; i <= to; i++ {
		// An evicted element keeps its slot in the reply: unlike HGETALL, the
		// positions here are the answer, so dropping one would silently shift
		// everything after it.
		if v, ok := c.Get(listElem(name, start+i)); ok {
			out = append(out, resp.Bulk(v))
		} else {
			out = append(out, resp.Nil())
		}
	}
	return resp.Array(out...)
}
