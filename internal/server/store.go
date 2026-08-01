package server

import (
	"context"
	"log/slog"

	"github.com/Sahas-out/mini-redis/internal/cache"
	"github.com/Sahas-out/mini-redis/internal/resp"
)

// registryBuffer lets a connection register or unregister without waiting for
// the store to finish the pass it is in the middle of. The store still drains
// these channels every pass; the buffer only smooths the timing.
const registryBuffer = 128

// Store is the single serialization point. Exactly one goroutine runs Run, and
// only that goroutine ever touches the cache — which is why the cache holds no
// locks and every command is atomic for free.
type Store struct {
	data *cache.Cache

	register   chan *Conn
	unregister chan *Conn

	// wakeup parks and unparks the store. It is never used to *find* work — the
	// round-robin scan does that — only to avoid spinning when there is none.
	wakeup chan struct{}

	// stopped is closed when Run returns, so a connection tearing down can tell
	// the difference between "the store is busy" and "the store is gone" rather
	// than blocking forever on a channel nobody will read.
	stopped chan struct{}

	// results is scratch reused across batches. Safe because deliver copies out
	// of it before the next command executes.
	results []resp.Result
}

// NewStore builds a store whose cache is bounded by limit value-bytes. A limit
// of zero disables eviction.
func NewStore(limit int64) *Store {
	return &Store{
		data:       cache.New(limit),
		register:   make(chan *Conn, registryBuffer),
		unregister: make(chan *Conn, registryBuffer),
		wakeup:     make(chan struct{}, 1),
		stopped:    make(chan struct{}),
		results:    make([]resp.Result, 0, maxBatch),
	}
}

// Register tells the store to start scanning c. Unregister tells it to stop.
// Both give up if the store has already exited, so a connection tearing down
// during shutdown cannot deadlock against it.
func (s *Store) Register(c *Conn) {
	select {
	case s.register <- c:
	case <-s.stopped:
	}
}

func (s *Store) Unregister(c *Conn) {
	select {
	case s.unregister <- c:
	case <-s.stopped:
	}
}

// Run is the store loop. It owns conns outright — no other goroutine may read
// or write that slice — which is why the registry arrives over channels rather
// than behind a mutex.
func (s *Store) Run(ctx context.Context) {
	defer close(s.stopped)

	var conns []*Conn
	cursor := 0 // round-robin position, deliberately persists across passes
	work := make([]resp.Command, 0, maxInbox)

	for {
		select {
		case <-ctx.Done():
			return
		default:
		}

		// ---- 1. absorb registry changes ----
		conns = s.drainRegistry(conns)

		// ---- 2. one round-robin pass over every connection ----
		served := 0
		for i := range conns {
			c := conns[(cursor+i)%len(conns)]

			// Non-blocking receive: has this connection been armed?
			select {
			case <-c.inNotify:
			default:
				continue // not ready — on to the next one
			}

			// Consuming the token BEFORE the swap is the most important
			// ordering in this file. If a receiver appends between these two
			// steps, the swap takes its command anyway (a swap always takes
			// everything) and its later signal simply leaves a token behind,
			// costing one empty visit next pass. Disarming after the swap
			// inverts that: the receiver would see the connection still armed,
			// skip its notify, and leave commands stranded in an inbox nobody
			// will look at until the client happens to send again.
			c.inMu.Lock()
			work, c.inbox = c.inbox, work[:0] // O(1) swap
			c.inMu.Unlock()
			signal(c.inSpace) // the receiver may resume reading

			// Executed contiguously, in arrival order. Pipelining clients match
			// replies to requests by position, so interleaving another
			// connection's commands inside this batch would corrupt both.
			s.deliver(c, len(work), s.execute(work))
			served++
		}
		if len(conns) > 0 {
			cursor = (cursor + 1) % len(conns)
		}

		// ---- 3. park, but only if the entire pass found nothing ----
		//
		// A pure scan would burn a whole core on an idle server. Blocking on N
		// channels is not something Go can do cheaply, and sleeping between
		// passes would reintroduce exactly the latency the batching policy
		// avoids. So: one shared doorbell, rung by any receiver that arms a
		// connection. Because it is buffered, a receiver that arms between the
		// end of a pass and this select leaves a token, and the select returns
		// immediately instead of hanging.
		if served == 0 {
			select {
			case <-s.wakeup:
			case c := <-s.register:
				conns = append(conns, c)
			case c := <-s.unregister:
				conns = removeConn(conns, c)
			case <-ctx.Done():
				return
			}
		}
	}
}

func (s *Store) drainRegistry(conns []*Conn) []*Conn {
	for {
		select {
		case c := <-s.register:
			conns = append(conns, c)
		case c := <-s.unregister:
			conns = removeConn(conns, c)
		default:
			return conns
		}
	}
}

func removeConn(conns []*Conn, target *Conn) []*Conn {
	for i, c := range conns {
		if c == target {
			// Order does not matter to a round-robin scan, so swap with the
			// last element rather than shifting the tail.
			conns[i] = conns[len(conns)-1]
			conns[len(conns)-1] = nil
			return conns[:len(conns)-1]
		}
	}
	return conns
}

// execute runs a batch and returns the replies, one per command, in order.
//
// The returned slice is scratch owned by the store and is valid only until the
// next call — deliver copies it into the connection's outbox immediately.
func (s *Store) execute(cmds []resp.Command) []resp.Result {
	s.results = s.results[:0]
	for _, cmd := range cmds {
		s.results = append(s.results, s.executeOne(cmd))
	}
	return s.results
}

func (s *Store) executeOne(cmd resp.Command) resp.Result {
	// A command the receiver could not parse. It occupies a slot in the batch
	// purely so that its error keeps its place in the reply stream.
	if cmd.Err != "" {
		return resp.Error("ERR %s", cmd.Err)
	}

	switch cmd.Name {
	case "PING":
		switch len(cmd.Args) {
		case 0:
			return resp.Simple("PONG")
		case 1:
			return resp.Bulk(cmd.Args[0])
		}

	case "ECHO":
		if len(cmd.Args) == 1 {
			return resp.Bulk(cmd.Args[0])
		}

	case "GET":
		if len(cmd.Args) == 1 {
			if v, ok := s.data.Get(cmd.Args[0]); ok {
				return resp.Bulk(v)
			}
			return resp.Nil()
		}

	case "SET":
		// Only the two-argument form for now. EX/PX and the other options
		// arrive with the TTL iteration.
		if len(cmd.Args) == 2 {
			s.data.Set(cmd.Args[0], cmd.Args[1])
			return resp.Simple("OK")
		}

	case "DEL":
		if len(cmd.Args) >= 1 {
			n := 0
			for _, key := range cmd.Args {
				if s.data.Delete(key) {
					n++
				}
			}
			return resp.Int(int64(n))
		}

	case "EXISTS":
		if len(cmd.Args) >= 1 {
			n := 0
			for _, key := range cmd.Args {
				if s.data.Exists(key) {
					n++
				}
			}
			return resp.Int(int64(n))
		}

	case "DBSIZE":
		if len(cmd.Args) == 0 {
			return resp.Int(int64(s.data.Len()))
		}

	default:
		return resp.Error("ERR unknown command '%s'", cmd.Name)
	}

	// Every known command that fell through did so on arity.
	return resp.Error("ERR wrong number of arguments for '%s' command", cmd.Name)
}

// deliver hands a batch of replies to a connection's sender.
//
// It never blocks and never drops. Blocking would let one client on bad wifi
// stall every other client — the exact failure this architecture exists to
// prevent — and dropping is not available either, because RESP is
// request/response: a discarded reply is a client hung forever waiting for it.
//
// So the outbox bound is necessarily advisory. The append always succeeds; what
// crossing the limit does is set overLimit, and the *receiver* reacts by
// refusing to pull new commands. That is self-correcting: no new commands means
// no new results, so the outbox stops growing at roughly the number of requests
// already in flight. Backpressure is applied at the intake, the only place it
// can be applied without either blocking or lying.
func (s *Store) deliver(c *Conn, executed int, results []resp.Result) {
	c.outMu.Lock()
	c.outbox = append(c.outbox, results...)
	queued := len(c.outbox)
	if queued > maxOutbox {
		// Written under outMu so it is ordered against the sender's swap; see
		// the comment in flush.
		c.overLimit.Store(true)
	}
	c.outMu.Unlock()

	// These two lines are ordered with respect to each other and to the append
	// above, and all three orderings matter. A command stops being in flight
	// only once its reply is queued, so the decrement follows the append; and
	// the sender re-checks pending each time it is woken, so the decrement
	// must precede the doorbell. Signal first and the sender can wake, see a
	// stale non-zero count, park again, and never be woken — a connection that
	// hangs instead of closing.
	c.pending.Add(-int64(executed))

	if queued > hardOutboxLimit {
		// Not merely slow: this client has pipelined tens of thousands of
		// commands and stopped reading its socket. Disconnect it.
		slog.Warn("output buffer limit exceeded", "id", c.id, "queued", queued)
		c.requestTeardown()
	}

	signal(c.outNotify)
}
