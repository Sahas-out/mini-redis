# mini-redis — Architecture

An in-memory key-value cache server in Go, speaking a subset of the Redis RESP
protocol. The governing idea, borrowed from Redis: **network I/O is concurrent,
data-structure access is serialized.** Many goroutines read sockets and parse
bytes; exactly one goroutine ever touches the store.

## Topology

```
                 ┌── conn A: receiver ──▶ inbox A ──┐
listener ────────┼── conn B: receiver ──▶ inbox B ──┼─◀ round-robin scan ─ STORE
(accept loop)    └── conn C: receiver ──▶ inbox C ──┘                        │
                 ┌── conn A: sender   ◀── outbox A ◀─────────────────────────┤
                 ├── conn B: sender   ◀── outbox B ◀─────────────────────────┤
                 └── conn C: sender   ◀── outbox C ◀─────────────────────────┘
```

Per connection: 2 goroutines (receiver, sender) + 2 bounded queues (inbox, outbox)
+ a cap-1 doorbell channel on each queue. Globally: 1 accept loop, 1 store
goroutine, 1 shared `wakeup` channel.
State-machine view of each routine: `design.excalidraw.png`.
Module-by-module pseudocode with fuller rationale: `pseudocode.md`.

## Modules

### Server
Owns the listener and the connection lifecycle. Accepts sockets, allocates the
per-conn struct, starts the receiver/sender pair, and — importantly — is the **only**
thing that closes a socket, and only after both goroutines have exited (per-conn
`context` cancel + `sync.WaitGroup`). Centralising ownership here is what keeps
teardown from racing.

### Receiver (one per connection)
Blocking-reads the socket, parses RESP into typed `Command` values, appends them to
that connection's inbox, and notifies the store. Parsing lives here deliberately —
see *Keep bytes off the store*.

### Store (exactly one, globally)
The single serialization point. Scans connections round-robin, takes one connection's
batch at a time via an O(1) swap, hands each command to the API package, and pushes the
typed `Result` values back to that connection's outbox. Never blocks on a sender. Later
also drives the TTL sweep from the same loop.

### Sender (one per connection)
Blocks until its outbox is non-empty, drains the **whole** outbox, serializes every
result into one `bufio.Writer`, and flushes **once** — N replies, one syscall. Then
sleeps again.

### API (the command set)
Parsed `Command` in, typed `Result` out. A table maps each verb to its arity contract
and its implementation, so every command gets the same arity error without restating
it. It lives in its own package rather than inside the store because with hashes and
lists the dispatch is a few hundred lines, and burying that in the scheduler loop
hides what the store file is actually about.

**Hashes and lists are composed from ordinary cache entries**, not given their own
storage — the cache stays a flat string map. A hash is a metadata key holding its
field names plus one key per field; a list is a metadata key holding `start` and `end`
plus one key per element. Prefixed namespaces (`\x00h:`, `\x00H:`, `\x00l:`, `\x00L:`)
keep the three from colliding with each other or with plain keys, and a `WRONGTYPE`
guard enforces that a name holds only one shape at a time.

List indices are a half-open range that drifts outward — `LPUSH` decrements `start`,
`RPUSH` increments `end` — so nothing is ever renumbered and every push and pop is
O(1) regardless of length.

The cost of layering on the cache, stated plainly: **eviction is not aware of
aggregates.** A field or element can be evicted while its metadata survives, so reads
have to degrade rather than break. `HGETALL` drops holes (the flat field/value
encoding gives a client no way to distinguish a nil value from a missing pair, so
emitting one would misalign everything after it); `LRANGE` keeps them as nils
(positions *are* the answer there). The field list stays the source of truth for
membership, so a hash self-heals on the next write. `DBSIZE` likewise reports raw
entries, so a 3-field hash counts as 4.

### DataStore
`map[string]int32` into a chunked `[][]entry`, with the exact LRU list built from
`prev`/`next` **slice indices** rather than pointers (front = MRU). Touched only by
the store goroutine, so it needs no locks of its own.

Index-based because the GC's mark phase scales with the number of pointers it has to
trace, and a cache is the one structure guaranteed to hold millions of live objects.
`container/list` costs two heap allocations and roughly eight pointer words per
entry; this costs none and three. It is not pointer-free — `entry` still holds two
string headers — and getting to zero would mean packing keys and values into a byte
arena and storing offsets.

Storage is chunked rather than one growing slice for two reasons: growth never
copies, which matters because the store goroutine is the whole server's critical
path and a multi-megabyte memmove on it stalls every client; and entry addresses
never move, so an `*entry` stays valid across other calls.

Bounded by a `-maxmemory` byte budget, counting value bytes only. Eviction takes from
the list tail until the cache fits, stopping with one entry left — so a single value
larger than the entire budget is kept rather than rejected, and the cache sits over
budget until the next `Set` corrects it.

## Design decisions

### 1. The store waits on "someone has work", not "everyone reported in"

The original sketch had the store block until *every* receiver signalled done. An
idle connection never signals, so a single silent `redis-cli` prompt would deadlock
the server. Replaced by a round-robin scan plus a single shared `wakeup` channel: the
store parks only when a full pass over all connections found nothing to do.

### 2. Per-connection inboxes, not one shared queue

The decisive argument is **backpressure isolation**. A shared inbox, when full,
blocks every receiver — one chatty client throttles all of them. Per-conn inboxes
mean a full queue pauses reads on that socket only, which makes the inbound side
symmetric with the outbound policy. Secondary benefit: receivers never contend on a
shared cacheline.

The cost accepted: the store chases N structures instead of one contiguous slice.
At this scale, unmeasurable.

### 3. Round-robin scan + per-connection doorbells (the scheduler)

Each connection owns a cap-1 buffered `inNotify chan struct{}`. The receiver arms it
with a non-blocking send; the store finds work by walking the connection list in
fixed order and doing a non-blocking receive on each:

```go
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
    signal(c.inSpace)

    process(work)                       // lock-free
    served++
}
cursor = (cursor + 1) % len(conns)

if served == 0 { <-s.wakeup }           // park only when the pass found nothing
```

Properties:

- **Fairness is positional and obvious.** Connection *i* is always visited between
  *i−1* and *i+1*; rotating `cursor` stops connection 0 being permanently first. No
  emergent queue-ordering argument needed to see that it's fair.
- **Swap, never drain.** The lock is held for a pointer swap, never across the work,
  so receivers keep pushing while the store computes. It also answers "how many jobs
  does the store pull?" — whatever was there at swap time. Self-bounding, no constant
  to pick.
- **A cap-1 buffered channel *is* the armed flag.** Non-blocking send coalesces N
  notifications into one pending token — the same thing an `atomic.Bool` + CAS would
  do, but it composes with `select`, so waiters can watch it alongside `done` and
  `ctx.Done()`.
- **`wakeup` exists only to park the store**, never to locate work — the scan does
  that. It must be *buffered* (cap 1): a receiver arming between the end of a pass
  and the store's block leaves a token, so the block returns immediately instead of
  hanging. Cost of a pure scan without it: 100% of a core burned while idle.
- **Consume the token *before* the swap.** Then the worst race is a spurious visit
  (token pending, inbox empty, store does nothing). The dangerous state — commands in
  an inbox with no token, hanging that client until it sends again — is structurally
  impossible, because a swap always takes everything. Disarming *after* the swap
  inverts this and makes the hang reachable.

Cost accepted: the scan is O(N) per pass even when one connection is active, and the
store needs a connection registry to iterate. The registry is fed by `register` /
`unregister` channels drained at the top of each pass, keeping it single-owner and
lock-free.

### 4. Opportunistic batching — no timer

The receiver submits whatever is already buffered, immediately. Under load, bytes
pile up in the socket buffer *while the store is busy with the previous batch*, so
batch size grows in proportion to load automatically. A fixed batch timeout would
make every low-load request pay the timeout for a throughput win there is no load to
amortize. `maxBatch` survives only as a fairness cap, never as a trigger.

### 5. Backpressure in both directions, same mechanism

- **Inbox full** → receiver stops reading → kernel receive buffer fills → TCP window
  closes → the client is throttled end-to-end, with no code from us. Leaning on TCP
  flow control deliberately rather than writing a rate limiter.
- **Outbox full** → the store *never blocks*; it marks the conn over-limit and its
  receiver stops accepting requests. Past a hard limit, disconnect.

The rule: *a slow client getting slow service is the client's problem; a slow client
degrading other clients or consuming unbounded memory is the server's problem.*
Blocking the store on a sender would reintroduce head-of-line blocking — one client
on bad wifi stalling everyone — which is the exact failure this architecture exists
to prevent.

### 6. Keep bytes off the store

The store goroutine is the throughput ceiling, so it consumes typed `Command` and
emits typed `Result` — never bytes. Parsing happens in receivers, serialization in
senders, both of which scale across cores.

### 7. Why single-threaded at all

The obvious alternative is an `RWMutex`-guarded map accessed by every connection
goroutine. It fails specifically because of LRU: every `GET` moves a node to the
list front, so every read is a write, `RLock` is never usable, and the RWMutex
degenerates into a plain Mutex under exactly the read-heavy load it was supposed to
help. Serializing instead sidesteps that and makes every command atomic and the TTL
sweep lock-free for free.

### 8. Per-connection reply ordering is a correctness requirement

Pipelining clients match replies to requests *by position*. The store must process a
connection's batch contiguously and never interleave within it.

## How real Redis does it

| | mini-redis | Redis |
|---|---|---|
| I/O model | 2 goroutines per connection, blocking reads | Single-threaded `epoll`/`kqueue` event loop (`ae`); since 6.0 an optional `io-threads` pool for read/parse and write/serialize |
| Command execution | 1 store goroutine | 1 main thread — *even with `io-threads` on* |
| Batching | Opportunistic: take what's buffered | Same idea — reads up to 16KB into a query buffer and executes every complete command found in it |
| Scheduling | Round-robin scan of per-conn doorbells, parked on a shared `wakeup` | Readiness from `epoll`; with `io-threads`, the main thread fans work out to the pool and **spin-waits for all of them** before executing |
| LRU | Exact, index-based intrusive list | *Approximated* — samples `maxmemory-samples` (default 5) keys and evicts the oldest, using a 24-bit clock in the object header. A true LRU list costs too much memory and pointer churn at scale. LFU also available |
| TTL | Full sweep on a ticker | `activeExpireCycle`: samples 20 random keys from the expires dict, repeats while >25% turn out to be expired, bounded by a CPU-time budget |
| Output limits | Bounded outbox, pause then disconnect | `client-output-buffer-limit`, with soft/hard thresholds — but **unlimited for normal clients by default**, since request/response is self-limiting; the limits exist for pub/sub and replicas, which push unsolicited data |
| Aggregates | Hashes and lists composed from flat cache keys; eviction can take an element out from under one | Native object types (`robj`) with their own encodings — listpack for small, quicklist/hashtable for large — evicted as whole objects |
| Persistence | None | RDB snapshots + AOF |

Measured against real Redis on SET and GET: `benchmarks.md`. The short version is that
round-trip latency is identical, we win on throughput and tail latency by spending
several cores where Redis spends one, and `redis --io-threads 4` beats us on both
axes without pipelining. Numbers live there rather than here, so they can be
regenerated without touching this document.

Worth noting:

- **Our design is closest to Redis 6's threaded I/O**, arrived at independently:
  concurrent I/O + parse/serialize, strictly serialized execution. The difference is
  that Redis fans out to a *fixed pool* and rejoins on a barrier each cycle, while we
  attach I/O goroutines to connections and scan them round-robin — which is why the
  barrier that would have deadlocked us is safe for them (their threads always have
  assigned work; our clients can be idle).
- **Goroutine-per-connection is not as expensive as it looks.** Go's runtime netpoller
  is epoll underneath — a blocking goroutine read is multiplexed onto epoll by the
  runtime. We get epoll's scalability with blocking-style code; the real cost is
  goroutine stacks (~2–8KB) and scheduler work, not threads or syscalls.
- **We inherit Redis's central weakness.** One slow command blocks every client,
  because there is one execution thread. Redis mitigates this with lazy freeing
  (`UNLINK`, background free threads); we simply avoid adding slow commands.

## Non-goals

No persistence, no replication, no clustering, no pub/sub, no transactions, no
authentication. Single node, single store, in-memory only.
