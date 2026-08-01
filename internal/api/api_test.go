package api

import (
	"strconv"
	"strings"
	"testing"

	"github.com/Sahas-out/mini-redis/internal/cache"
	"github.com/Sahas-out/mini-redis/internal/resp"
)

// run executes one command written the way a client would type it.
func run(c *cache.Cache, line string) resp.Result {
	parts := strings.Fields(line)
	return Execute(c, resp.Command{Name: strings.ToUpper(parts[0]), Args: parts[1:]})
}

// flat renders a reply as a single comparable string, so tests can assert on
// one literal instead of walking the Result tree.
func flat(r resp.Result) string {
	switch r.Kind {
	case resp.KindSimple, resp.KindError:
		return r.Str
	case resp.KindBulk:
		return r.Str
	case resp.KindNil:
		return "<nil>"
	case resp.KindInt:
		return "#" + strconv.FormatInt(r.Int, 10)
	case resp.KindArray:
		out := make([]string, len(r.Elems))
		for i, el := range r.Elems {
			out[i] = flat(el)
		}
		return "[" + strings.Join(out, " ") + "]"
	}
	return "?"
}

func check(t *testing.T, c *cache.Cache, line, want string) {
	t.Helper()
	if got := flat(run(c, line)); got != want {
		t.Errorf("%s -> %q, want %q", line, got, want)
	}
}

func TestHash(t *testing.T) {
	c := cache.New(0)

	check(t, c, "HSET h a 1 b 2", "#2")
	check(t, c, "HSET h a 9", "#0") // existing field is an update, not an add
	check(t, c, "HGET h a", "9")
	check(t, c, "HGET h missing", "<nil>")
	check(t, c, "HGET nosuch a", "<nil>")
	check(t, c, "HGETALL h", "[a 9 b 2]")

	check(t, c, "HDEL h a nosuch", "#1")
	check(t, c, "HGETALL h", "[b 2]")
	check(t, c, "EXISTS h", "#1")

	// Removing the last field removes the hash itself.
	check(t, c, "HDEL h b", "#1")
	check(t, c, "EXISTS h", "#0")
	check(t, c, "HGETALL h", "[]")

	check(t, c, "HSET h odd", "ERR wrong number of arguments for 'HSET' command")
}

func TestList(t *testing.T) {
	c := cache.New(0)

	// Pushed left to right, so c ends up at the head.
	check(t, c, "RPUSH l a b c", "#3")
	check(t, c, "LPUSH l x y", "#5")
	check(t, c, "LRANGE l 0 -1", "[y x a b c]")
	check(t, c, "LLEN l", "#5")

	check(t, c, "LRANGE l 1 3", "[x a b]")
	check(t, c, "LRANGE l -2 -1", "[b c]")
	check(t, c, "LRANGE l 10 20", "[]") // out of range clamps to empty
	check(t, c, "LRANGE l 0 100", "[y x a b c]")

	check(t, c, "LPOP l", "y")
	check(t, c, "RPOP l", "c")
	check(t, c, "LRANGE l 0 -1", "[x a b]")

	check(t, c, "LPOP l", "x")
	check(t, c, "LPOP l", "a")
	check(t, c, "LPOP l", "b")
	check(t, c, "LPOP l", "<nil>")
	check(t, c, "EXISTS l", "#0") // draining a list removes it
	check(t, c, "LLEN l", "#0")

	check(t, c, "LRANGE l a b", "ERR value is not an integer or out of range")
}

// The three shapes share one keyspace, so a name that holds one must refuse the
// other two rather than quietly operating on a parallel namespace.
func TestWrongType(t *testing.T) {
	c := cache.New(0)

	c.Set("s", "v")
	run(c, "HSET h f 1")
	run(c, "RPUSH l a")

	const want = "WRONGTYPE Operation against a key holding the wrong kind of value"
	for _, line := range []string{
		"HGET s f", "LPUSH s a", "GET h", "SET h v", "LLEN h", "GET l", "HGETALL l",
	} {
		check(t, c, line, want)
	}
}

// DEL has to take the elements with it, or they linger as entries no command
// can reach.
func TestDelRemovesWholeAggregate(t *testing.T) {
	c := cache.New(0)

	run(c, "HSET h a 1 b 2")
	run(c, "RPUSH l x y z")
	before := c.Len()

	check(t, c, "DEL h l nosuch", "#2")
	if c.Len() != 0 {
		t.Errorf("%d of %d entries survived DEL; elements were orphaned", c.Len(), before)
	}
	check(t, c, "EXISTS h l", "#0")
}

// Elements and metadata are separate cache entries, so eviction can take a
// field while the hash survives. Reads must degrade rather than break.
func TestEvictedElementsDegradeGracefully(t *testing.T) {
	c := cache.New(0)
	run(c, "HSET h a 1 b 2")
	run(c, "RPUSH l x y")

	// Simulate eviction by deleting the underlying entries directly.
	c.Delete(hashField("h", "a"))
	c.Delete(listElem("l", 0))

	check(t, c, "HGET h a", "<nil>")
	check(t, c, "HGETALL h", "[b 2]")         // the hole is dropped, pairs stay aligned
	check(t, c, "LRANGE l 0 -1", "[<nil> y]") // the hole keeps its position
	check(t, c, "LLEN l", "#2")

	// The field list is still the source of truth, so rewriting the field is an
	// update rather than a duplicate add.
	check(t, c, "HSET h a 1", "#0")
	check(t, c, "HGETALL h", "[a 1 b 2]")
}
