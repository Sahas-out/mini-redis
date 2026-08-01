// Package api implements the command set: it is the layer between the wire
// protocol and the cache. The store goroutine hands it a parsed Command and
// gets back a Result; it never touches sockets, and the server never touches
// the cache except through here.
//
// It moved out of the store deliberately. With hashes and lists the dispatch is
// a few hundred lines, and burying that inside the scheduler loop hides the one
// thing the store file is actually about.
//
// Nothing here is safe for concurrent use — the single store goroutine is the
// only caller, same contract as the cache itself.
//
// # Aggregates on a flat cache
//
// Hashes and lists are composed from ordinary cache entries (see keys.go), so
// they inherit the cache's eviction: a field or element can be evicted while
// its metadata survives. Every read tolerates that — a missing element reads
// back as nil, and the metadata stays the source of truth so a hash's field
// list self-heals on the next write. It does mean an aggregate is not atomic
// with respect to eviction the way a real Redis object is.
//
// DBSIZE consequently counts internal keys too: a 3-field hash reports as 4.
package api

import (
	"github.com/Sahas-out/mini-redis/internal/cache"
	"github.com/Sahas-out/mini-redis/internal/resp"
)

// handler is one command's arity contract and implementation. Keeping arity in
// the table means every command gets the same error message for free, instead
// of each case in a switch remembering to produce it.
type handler struct {
	min, max int // max < 0 means variadic
	fn       func(*cache.Cache, []string) resp.Result
}

var commands = map[string]handler{
	"PING":   {0, 1, ping},
	"ECHO":   {1, 1, echo},
	"GET":    {1, 1, get},
	"SET":    {2, 2, set},
	"DEL":    {1, -1, del},
	"EXISTS": {1, -1, exists},
	"DBSIZE": {0, 0, dbsize},

	"HSET":    {3, -1, hset},
	"HGET":    {2, 2, hget},
	"HGETALL": {1, 1, hgetall},
	"HDEL":    {2, -1, hdel},

	"LPUSH":  {2, -1, lpush},
	"RPUSH":  {2, -1, rpush},
	"LPOP":   {1, 1, lpop},
	"RPOP":   {1, 1, rpop},
	"LLEN":   {1, 1, llen},
	"LRANGE": {3, 3, lrange},
}

// Execute runs one command against c.
func Execute(c *cache.Cache, cmd resp.Command) resp.Result {
	// A command the receiver could not parse. It occupies a slot in the batch
	// purely so that its error keeps its place in the reply stream.
	if cmd.Err != "" {
		return resp.Error("ERR %s", cmd.Err)
	}

	h, ok := commands[cmd.Name]
	if !ok {
		return resp.Error("ERR unknown command '%s'", cmd.Name)
	}
	if len(cmd.Args) < h.min || (h.max >= 0 && len(cmd.Args) > h.max) {
		return arityErr(cmd.Name)
	}
	return h.fn(c, cmd.Args)
}

func arityErr(name string) resp.Result {
	return resp.Error("ERR wrong number of arguments for '%s' command", name)
}

var errNotInt = resp.Error("ERR value is not an integer or out of range")
