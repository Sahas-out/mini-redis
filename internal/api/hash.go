package api

import (
	"slices"
	"strings"

	"github.com/Sahas-out/mini-redis/internal/cache"
	"github.com/Sahas-out/mini-redis/internal/resp"
)

// hashFields reads the field list, which is the hash's definition of itself:
// membership is decided here and not by probing for the field key, so a field
// whose value was evicted is still a field. Nil for a hash that does not exist.
func hashFields(c *cache.Cache, name string) []string {
	meta, ok := c.Get(hashMeta(name))
	if !ok || meta == "" {
		return nil
	}
	return strings.Split(meta, sep)
}

// putHashFields writes the field list back, deleting the hash outright when the
// last field goes — an empty hash must not be visible to EXISTS.
func putHashFields(c *cache.Cache, name string, fields []string) {
	if len(fields) == 0 {
		c.Delete(hashMeta(name))
		return
	}
	c.Set(hashMeta(name), strings.Join(fields, sep))
}

// hset takes one or more field/value pairs and returns how many fields were
// new, matching Redis.
func hset(c *cache.Cache, args []string) resp.Result {
	name, pairs := args[0], args[1:]
	if len(pairs)%2 != 0 {
		return arityErr("HSET")
	}
	if !checkKind(c, name, kindHash) {
		return errWrongType
	}

	fields := hashFields(c, name)
	added := 0
	for i := 0; i < len(pairs); i += 2 {
		field, value := pairs[i], pairs[i+1]
		if !slices.Contains(fields, field) {
			fields = append(fields, field)
			added++
		}
		c.Set(hashField(name, field), value)
	}

	putHashFields(c, name, fields)
	return resp.Int(int64(added))
}

func hget(c *cache.Cache, args []string) resp.Result {
	name, field := args[0], args[1]
	if !checkKind(c, name, kindHash) {
		return errWrongType
	}
	if v, ok := c.Get(hashField(name, field)); ok {
		return resp.Bulk(v)
	}
	return resp.Nil()
}

// hgetall returns a flat field, value, field, value array.
//
// Fields whose value has been evicted are skipped rather than reported with a
// nil value: the flat encoding gives a client no way to tell a nil value from a
// missing pair, so emitting one would corrupt its field/value alignment.
func hgetall(c *cache.Cache, args []string) resp.Result {
	name := args[0]
	if !checkKind(c, name, kindHash) {
		return errWrongType
	}

	fields := hashFields(c, name)
	out := make([]resp.Result, 0, 2*len(fields))
	for _, field := range fields {
		if v, ok := c.Get(hashField(name, field)); ok {
			out = append(out, resp.Bulk(field), resp.Bulk(v))
		}
	}
	return resp.Array(out...)
}

func hdel(c *cache.Cache, args []string) resp.Result {
	name, targets := args[0], args[1:]
	if !checkKind(c, name, kindHash) {
		return errWrongType
	}

	fields := hashFields(c, name)
	removed := 0
	for _, field := range targets {
		i := slices.Index(fields, field)
		if i < 0 {
			continue
		}
		fields = slices.Delete(fields, i, i+1)
		c.Delete(hashField(name, field))
		removed++
	}

	if removed > 0 {
		putHashFields(c, name, fields)
	}
	return resp.Int(int64(removed))
}
