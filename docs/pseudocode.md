# mini-redis — Module Pseudocode

Companion to `architecture.md`. That doc says *what* the system does; this one says
*how each module is shaped*, with the reasoning spelled out. Pseudocode is
Go-flavoured but deliberately not compilable — it omits error paths that would
obscure the structure.

---

## Shared types

```go
type Conn struct {
    id     int
    socket net.Conn

    // ---- inbound: receiver -> store ----
    inMu     sync.Mutex
    inbox    []Command      // guarded by inMu, soft cap maxInbox
    inNotify chan struct{}  // cap 1 — "this conn has work"
    inSpace  chan struct{}  // cap 1 — "inbox has room again"

    // ---- outbound: store -> sender ----
    outMu     sync.Mutex
    outbox    []Result      // guarded by outMu, soft cap maxOutbox
    outNotify chan struct{} // cap 1 — "this conn has replies to write"
    outSpace  chan struct{} // cap 1 — "outbox drained below low-water"
    overLimit atomic.Bool   // receiver must stop pulling new work

    done   chan struct{}    // closed exactly once, by the server
    cancel context.CancelFunc
}
```

**Why every channel is `cap 1` and every send is non-blocking.** A buffered cap-1
channel written with `select { case ch <- struct{}{}: default: }` is a *coalescing
doorbell*: it collapses any number of notifications into a single pending token, and
the sender never blocks. This is the same thing an `atomic.Bool` + compare-and-swap
"armed flag" would do, but it composes with `select`, so the reader can wait on it
alongside `done` and `ctx.Done()`. That composability is why we use channels rather
than atomics.

```go
func signal(ch chan struct{}) {
    select {
    case ch <- struct{}{}:
    default: // token already pending; nothing to add
    }
}
```

**Why two separate mutexes per connection.** `inMu` is contended between one receiver
and the store; `outMu` between the store and one sender. They protect unrelated data
and are never held at the same time. One mutex would serialize an inbound swap
against an unrelated outbound swap for no reason. It also makes lock-ordering
deadlock structurally impossible: no code path ever holds both.

---

## Server

Owns the listener and the connection lifecycle. Deliberately owns nothing else.

```go
func (s *Server) Run(ctx) {
    listener := net.Listen("tcp", s.addr)

    go func() { <-ctx.Done(); listener.Close() }()  // unblocks Accept

    for {
        socket, err := listener.Accept()
        if err != nil {
            if ctx.Err() != nil { break }   // shutting down: expected
            continue                        // transient: keep serving
        }

        c := newConn(socket)
        s.store.register <- c               // store learns about it

        s.wg.Add(2)
        go func() { defer s.wg.Done(); c.receiveLoop(ctx) }()
        go func() { defer s.wg.Done(); c.sendLoop(ctx) }()

        go s.reap(c)                        // waits for both, then closes socket
    }

    s.wg.Wait()                             // drain in-flight connections
}

func (s *Server) reap(c *Conn) {
    <-c.done                 // teardown requested (EOF, protocol error, or limit)
    c.cancel()               // tell both goroutines to stop
    c.waitBothExited()
    s.store.unregister <- c  // store stops scanning it
    c.socket.Close()         // ONLY place a socket is ever closed
}
```

### Why teardown is centralised here

This is the part of the design most likely to produce a heisenbug, so the rule is
blunt: **exactly one component may close a socket, and only after every goroutine
touching it has exited.**

The failure modes this prevents are all real and all annoying to debug:

- If the receiver closed the socket on EOF, the sender could be mid-`Write` on a
  closed file descriptor. On Linux that fd number may already have been *reused* by a
  newly accepted connection — so you'd write client A's replies into client B's
  socket. This is not theoretical; it's the classic fd-reuse bug.
- If the store pushed results to a connection whose sender had already returned and
  whose channel had been closed, that's a panic on send-to-closed-channel, which
  takes down the whole process.
- If teardown ran before `unregister`, the store would keep scanning a dead
  connection forever.

`done` is a *request* to tear down (any component may close it, once, via
`sync.Once`); `cancel` is the *broadcast*; the socket close happens strictly after
both goroutines have returned. Requesting, broadcasting, and destroying are three
separate steps on purpose.

---

## Receiver (one goroutine per connection)

```go
func (c *Conn) receiveLoop(ctx) {
    reader := bufio.NewReader(c.socket)
    batch  := make([]Command, 0, maxBatch)

    for {
        // --- gate 1: don't generate work we cannot queue ---
        if c.overLimit.Load() {
            select {
            case <-c.outSpace:   // sender drained; resume
            case <-c.done:    return
            case <-ctx.Done(): return
            }
            continue
        }

        // --- BLOCKING read for the first command of the batch ---
        cmd, err := parseCommand(reader)
        if err == io.EOF        { c.requestTeardown(); return }
        if isProtocolError(err) { c.replyError(err); c.requestTeardown(); return }
        batch = append(batch, cmd)

        // --- OPPORTUNISTIC: take whatever else already arrived, without waiting ---
        for len(batch) < maxBatch && reader.Buffered() > 0 {
            cmd, err = parseCommand(reader)
            if err != nil { break }
            batch = append(batch, cmd)
        }

        c.submit(batch)
        batch = batch[:0]
    }
}

func (c *Conn) submit(batch []Command) {
    for {
        c.inMu.Lock()
        if len(c.inbox)+len(batch) <= maxInbox {
            c.inbox = append(c.inbox, batch...)
            c.inMu.Unlock()
            break
        }
        c.inMu.Unlock()

        // inbox full: stop reading the socket entirely (see below)
        select {
        case <-c.inSpace:
        case <-c.done:    return
        case <-ctx.Done(): return
        }
    }

    signal(c.inNotify)      // arm this connection
    signal(store.wakeup)    // wake the store if it is parked
}
```

### Why the first read blocks and the rest do not

This is the whole batching policy in three lines, so it's worth being precise about
what it buys.

The first `parseCommand` blocks — the goroutine parks, the Go runtime hands the
thread to someone else, and the netpoller wakes us when bytes arrive. Zero CPU spent
waiting, and **zero added latency**: a lone `GET` on an idle server is submitted the
instant it is parsed.

The follow-up loop only consumes what is *already sitting in the buffer*. So batch
size is not a number we chose — it is a measurement of how far behind we are:

| Situation | `reader.Buffered()` | Batch size |
|---|---|---|
| Idle server, one client typing | 0 | 1 — minimum latency |
| Client pipelining hard | large | up to `maxBatch` |
| Store busy with previous batches | grows while we wait | grows to match |

Batching becomes *free* precisely when it becomes *valuable*, and disappears when it
would only cost latency. A fixed batch timer would have inverted this: it charges
every idle-server request the full timeout to buy throughput there is no load to
amortize.

**One honest caveat.** `reader.Buffered() > 0` guarantees *some* bytes are buffered,
not a *complete* command. If a client's `SET` is split across TCP segments, the
follow-up `parseCommand` will block briefly waiting for the remainder. This is
bounded (the client already committed to sending it) and harmless, so we accept it
rather than writing an incremental parser that can return "need more bytes". Worth
knowing when you're staring at a latency spike.

### Why a full inbox stops us reading the socket

The naive alternative — grow the inbox without limit — turns a client that outruns
the store into unbounded memory growth, i.e. an OOM triggered by a single fast
client.

Blocking in `submit` instead means we stop calling `Read`. The kernel receive buffer
fills, the advertised TCP window closes, and the sending client's own writes start
blocking. The client is throttled at the source, end to end, **with no rate-limiting
code anywhere in this project.** We are not implementing flow control; we are
declining to defeat the flow control TCP already gives us.

And because the inbox is per-connection, this throttles only the offending client. A
single shared inbox would have blocked every receiver — one chatty client stalling
everyone.

---

## Store (exactly one goroutine, globally)

```go
func (s *Store) Run(ctx) {
    conns  := []*Conn{}                       // owned solely by this goroutine
    cursor := 0                               // round-robin position, persists
    work   := make([]Command, 0, maxInbox)
    ticker := time.NewTicker(sweepInterval)

    for {
        // ---- 1. absorb registry changes (no lock: single owner) ----
        for {
            select {
            case c := <-s.register:   conns = append(conns, c)
            case c := <-s.unregister: conns = remove(conns, c)
            default:                  goto scan
            }
        }
    scan:
        // ---- 2. one round-robin pass over every connection ----
        served := 0
        for i := 0; i < len(conns); i++ {
            c := conns[(cursor+i)%len(conns)]

            select {
            case <-c.inNotify:   // armed: has work
            default:
                continue          // not ready — next connection
            }

            c.inMu.Lock()
            work, c.inbox = c.inbox, work[:0]   // O(1) swap
            c.inMu.Unlock()
            signal(c.inSpace)                   // receiver may resume reading

            results := s.execute(work)          // contiguous, order preserved
            s.deliver(c, results)               // never blocks
            served++
        }
        if len(conns) > 0 { cursor = (cursor + 1) % len(conns) }

        // ---- 3. periodic work, same goroutine, no locks ----
        select {
        case <-ticker.C: s.data.SweepExpired()
        default:
        }

        // ---- 4. park ONLY if the entire pass found nothing ----
        if served == 0 {
            select {
            case <-s.wakeup:
            case <-ticker.C:   s.data.SweepExpired()
            case <-ctx.Done(): return
            }
        }
    }
}

func (s *Store) deliver(c *Conn, results []Result) {
    c.outMu.Lock()
    c.outbox = append(c.outbox, results...)     // append ALWAYS succeeds
    over := len(c.outbox) > maxOutbox
    hard := len(c.outbox) > hardOutboxLimit
    c.outMu.Unlock()

    if over { c.overLimit.Store(true) }         // receiver will stop pulling work
    if hard { c.requestTeardown() }             // pathological client: disconnect
    signal(c.outNotify)
}
```

### Why the scan, and why the `wakeup` channel exists

Finding work by scanning is the design choice here: connection *i* is always visited
between *i−1* and *i+1*, so fairness is positional and obvious by inspection rather
than emergent from queue ordering. Rotating `cursor` by one each pass keeps
connection 0 from being permanently first.

But a pure scan **burns 100% of a core when the server is idle** — nothing to do,
loop, nothing to do, loop. The obvious fixes are both bad: you cannot block on N
channels (Go needs `reflect.Select` for that, which is slow and capped), and sleeping
between passes reintroduces exactly the latency the batching policy was designed to
avoid.

Hence one shared `wakeup`, cap 1, pinged by any receiver that arms a connection. It
is **never used to locate work** — the scan does that. It exists only to park the
store when a full pass found nothing, and it must be *buffered* for the same reason
the doorbells are: a receiver that arms between the end of a pass and the store's
block leaves a token behind, so the block returns immediately instead of hanging.

Spurious wakeups (a stale token from a connection already served) cost one empty
pass. Harmless, and not worth engineering away.

### Why the token is consumed *before* the swap

The ordering here is the single most important detail in this file.

The store receives from `c.inNotify` **first**, then locks and swaps. Consider the
race where a receiver appends while the store is between those two steps:

1. Store consumes the token; channel now empty.
2. Receiver locks, appends command X, unlocks.
3. Store locks, swaps — and takes X along with everything else.
4. Receiver signals `inNotify`; the channel is empty, so the token lands.
5. Next pass: store sees a token, swaps an empty inbox, does nothing.

The cost is one wasted visit. The dangerous direction — **commands sitting in an
inbox with no token pending**, which would hang that client until it happened to send
again — is structurally impossible, because a swap always takes *everything*. There
is no state where the inbox is non-empty and unarmed.

Had we disarmed *after* the swap instead, that guarantee inverts and the hang becomes
reachable: store swaps → receiver appends and sees the flag still armed, so skips the
notify → store disarms → commands stranded. It presents as "the client randomly
freezes under load", which is about as unpleasant a bug as this project can produce.
Consume the doorbell before the swap.

### Why `deliver` appends unconditionally

The store must never block on a sender — that would let one client on bad wifi stall
every other client, which is the exact failure this whole architecture exists to
prevent. And it cannot *drop* results either: RESP is request/response, so a dropped
reply is a client hung forever waiting for it.

So the outbox bound is necessarily **advisory**. `deliver` always appends, then sets
`overLimit`, and the *receiver* reacts by refusing to pull new commands. This is
self-correcting: no new commands means no new results, so the outbox stops growing at
roughly the number of already-in-flight requests. Backpressure is applied at the only
place it can be applied without either blocking or lying — the intake.

`hardOutboxLimit` above that catches the pathological case: a client that pipelines
thousands of commands and then stops reading its socket entirely. It gets
disconnected. Redis has exactly this, under the name `client-output-buffer-limit`,
with the same soft/hard split.

### Why periodic work lives inside this loop

TTL sweeping mutates the same map and LRU list as command execution. Running it here
means it is *already* serialized against every command, so it needs no lock, no
coordination, and cannot interleave with a half-finished operation. The single-owner
discipline pays for itself the moment a second kind of mutation shows up — which is
also why the connection registry is drained here rather than guarded by a mutex.

---

## Sender (one goroutine per connection)

```go
func (c *Conn) sendLoop(ctx) {
    w   := bufio.NewWriter(c.socket)
    out := make([]Result, 0, maxOutbox)

    for {
        select {
        case <-c.outNotify:
        case <-c.done:     return
        case <-ctx.Done(): return
        }

        for {
            c.outMu.Lock()
            out, c.outbox = c.outbox, out[:0]   // O(1) swap, same as inbound
            c.outMu.Unlock()

            if len(out) == 0 { break }

            for _, r := range out {
                serializeRESP(w, r)             // encoding happens HERE
            }
            if err := w.Flush(); err != nil {   // ONE syscall for the whole batch
                c.requestTeardown()
                return
            }

            if c.overLimit.Load() {
                c.overLimit.Store(false)
                signal(c.outSpace)              // receiver may resume
            }
        }
    }
}
```

### Why the flush placement is the point

Serializing N replies into a `bufio.Writer` and flushing **once** turns N `write`
syscalls into one. At a few hundred nanoseconds of kernel-boundary overhead per
syscall, a batch of 20 turns ~20 crossings into 1.

This is the actual payoff of the entire batching design, and it is larger than the
read-side win. On the read side, batching mostly saves lock acquisitions; on the
write side it saves syscalls. If you only kept one half of the batching design, keep
this one.

The inner `for` loop re-swaps after flushing because the store may have appended more
results while we were blocked in `write`. Looping until the outbox is empty means we
return to the `select` only when there is genuinely nothing to send — otherwise we'd
consume one doorbell token per batch and could leave results sitting behind a token
that was already spent.

### Why serialization is here and not in the store

The store goroutine is the system's serialization point and therefore its throughput
ceiling. Every microsecond it spends formatting `$5\r\nhello\r\n` is a microsecond no
other client's command can be executed.

Parsing (receiver) and serializing (sender) both scale across cores because there are
2N of those goroutines. So the store's interface is strictly **typed `Command` in,
typed `Result` out — never bytes.** This is easy to give away accidentally the first
time a command feels awkward to represent as a struct; don't.

---

## DataStore (touched only by the store goroutine)

```go
type entry struct {
    key       string
    value     string
    expiresAt time.Time   // zero value == never expires
}

type DataStore struct {
    items   map[string]*list.Element  // key -> element holding *entry
    ll      *list.List                // front = most recently used
    maxKeys int
}
```

```go
func (d *DataStore) Get(key string) (string, bool) {
    el, ok := d.items[key]
    if !ok { return "", false }

    e := el.Value.(*entry)
    if e.expired(now) {           // lazy expiry
        d.removeElement(el)
        return "", false
    }

    d.ll.MoveToFront(el)          // records the access
    return e.value, true
}

func (d *DataStore) Set(key, value string, ttl time.Duration) {
    if el, ok := d.items[key]; ok {
        e := el.Value.(*entry)
        e.value, e.expiresAt = value, deadline(ttl)
        d.ll.MoveToFront(el)
        return
    }

    el := d.ll.PushFront(&entry{key, value, deadline(ttl)})
    d.items[key] = el

    for d.ll.Len() > d.maxKeys {          // LRU eviction
        d.removeElement(d.ll.Back())
    }
}

// The single choke-point. EVERY removal path goes through here.
func (d *DataStore) removeElement(el *list.Element) {
    d.ll.Remove(el)
    delete(d.items, el.Value.(*entry).key)
}

func (d *DataStore) SweepExpired() {       // active expiry
    for el := d.ll.Back(); el != nil; {
        prev := el.Prev()
        if el.Value.(*entry).expired(now) { d.removeElement(el) }
        el = prev
    }
}
```

### Why one `removeElement`

Every entry exists in **two** structures — the map and the list — and there are four
independent paths that delete one: `DEL`, lazy expiry, active sweep, LRU eviction.
Four paths × two structures is eight places to forget one line. Forgetting the map
delete leaks memory silently; forgetting the list remove corrupts LRU ordering and
eventually panics on a stale element.

Routing all four through a single two-line function makes the invariant
"`len(items) == ll.Len()`, always" impossible to violate. If you add a fifth removal
path later, it goes through here too.

### Why exact LRU here and sampled LRU in Redis

`MoveToFront` on every read is two pointer writes — trivially cheap, and it gives us
*exactly* correct LRU semantics, which makes the eviction tests deterministic and
easy to write.

Redis does not do this. It keeps a 24-bit clock in each object header and, on
eviction, samples `maxmemory-samples` (default 5) random keys and evicts the oldest
of those. Approximate, not exact. The reason is memory: two list pointers per entry
is 16 bytes of pure overhead on every key, which at Redis's scale is enormous, and
the pointer churn wrecks cache locality.

At our scale, correctness and testability win. It's a genuine trade, not an oversight
— worth being able to explain in both directions.

### Why the sweep walks from the back

The list is ordered by recency, and keys that haven't been touched recently are the
ones most likely to have expired. Walking from the back finds the dead entries first.

This is still O(n) per sweep, which is fine at our target size and would not be at
Redis's. Redis instead samples 20 random keys from its expires dict, repeats while
more than 25% of the sample turns out to be expired, and caps the whole thing on a
CPU-time budget — an adaptive scheme that costs nothing when few keys are expiring
and escalates when many are. If this project ever grew, that's the upgrade path.

---

## Invariants worth restating

1. **Only the store goroutine touches `DataStore`.** No locks live inside it, and
   adding one is a sign something is wrong.
2. **A non-empty inbox always has a pending doorbell token.** Guaranteed by
   consume-token-then-swap, plus swap-takes-everything.
3. **`len(items) == ll.Len()`.** Guaranteed by the single `removeElement`.
4. **Replies leave a connection in the order its commands arrived.** Pipelining
   clients match replies to requests by position. The store must execute one
   connection's batch contiguously and never interleave within it.
5. **Sockets are closed by exactly one component, after all users have exited.**
6. **No lock is ever held across I/O or across command execution** — only across a
   pointer swap.
