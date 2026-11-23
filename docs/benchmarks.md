# mini-redis — Benchmarks

Every design decision in `architecture.md` was argued from first principles. This is
the check on that reasoning: mini-redis against real Redis 8.10.0, on SET and GET,
using `redis-benchmark` as the load generator for both.

The goal was calibration, not a win. **Throughput alone would have been a misleading
scoreboard** — mini-redis runs two goroutines per connection and will happily use
every core, while Redis executes commands on exactly one thread. So every run also
records the CPU seconds the server process burned, and the tables report *average
cores busy* and *requests per CPU-second* next to the headline rate.

## Summary

1. **Round-trip latency is identical.** At one client with no pipelining, mini-redis
   and Redis both do ~18,100 ops/sec — a ~55µs round trip, dominated by the kernel
   network stack rather than by either server.
2. **We buy throughput with cores.** At 50 clients we serve 1.67x Redis's rate, but
   burn ~6 cores against its 0.93 to do it. Per CPU-second, **Redis is ~4x more
   efficient**.
3. **Pipelining erases that gap.** At `-P 16` our per-request CPU cost matches Redis's
   almost exactly (251,889 vs 252,525 requests per CPU-second on SET). This is the
   single most useful result here: it says the 4x deficit above is *per-syscall
   overhead*, not per-command overhead, and that the opportunistic batching design
   does what it was claimed to do.
4. **Tail latency under many connections is our clearest win.** At 200 clients,
   p99 is 1.4ms against Redis's 4.1ms — and pipelined, 3.6ms against 18.6ms. A
   single-threaded server that is CPU-saturated queues; we spread across cores.
5. **`redis --io-threads 4` beats us at both.** 200,000 ops/sec on 3.5 cores, so it is
   both faster *and* more CPU-efficient than mini-redis in the unpipelined case. The
   architecture doc claims our design independently landed near Redis 6's threaded I/O
   model; the shape is similar, the execution is not as good.
6. **We use more memory**: ~30% more RSS than Redis holding the same 100k keys.

## Environment

```
date:        2026-08-01T20:20:13+05:30
kernel:      Linux 7.0.0-28-generic
cpu:         AMD Ryzen 7 7735HS with Radeon Graphics
cores:       16
governor:    powersave
memory:      12.7 GiB
go:          go1.26.5
redis:       v=8.10.0
benchmark:   8.10.0
mini-redis:  4bf1c5b
```

**The `powersave` governor matters.** All absolute numbers are conservative, and not
uniformly so — a single-threaded server is clock-bound and suffers most from a low
governor, which flatters mini-redis. The *ratios* below should be read with that in
mind; the CPU-efficiency columns are the more robust comparison.

## Method

Three server profiles, each on its own port, restarted fresh for every single run:

| profile | configuration |
|---|---|
| `mini-redis` | `-maxmemory 0` |
| `redis` | `--save '' --appendonly no --maxmemory 0 --io-threads 1` |
| `redis-io4` | as above, `--io-threads 4` |

Persistence is disabled on Redis because mini-redis has none — leaving RDB snapshots
on would benchmark a feature we do not implement. Eviction is disabled on both sides
so this measures command cost rather than LRU cost.

Matrix: clients {1, 50, 200} x pipeline {1, 16} at 3-byte payloads, plus a 512-byte
payload point at 50 clients. `n=50,000` at one client, `n=100,000` unpipelined,
`n=1,000,000` pipelined — scaled so no run is short enough to be startup noise.
Keyspace `-r 100000`; GET runs are populated first so they measure hits, not misses.
One warm-up run is discarded, then **3 timed reps, median reported** (median rather
than mean so one descheduled run cannot skew the result).

CPU is `utime+stime` from `/proc/<pid>/stat`, sampled *after* the populate step so the
populate does not land in the measurement. Memory is `VmRSS`.

Reproduce with `bench/run.sh`; raw per-rep data is in `bench/results/raw.csv`.

### A note on trusting these numbers

`cores` for the single-threaded `redis` profile comes out at 0.90–0.99 in every single
row. That is not an input to the harness — it is measured — and one execution thread
is exactly what it should show. That the number lands there independently is the main
reason to believe the CPU accounting.

## Results

### Round-trip latency — 1 client, no pipelining

The pure latency case. Nothing here is bound by throughput.

| profile | cmd | ops/sec | p50 ms | p99 ms | cores |
|---|---|---|---|---|---|
| mini-redis | SET | 18,149 | 0.039 | 0.103 | 0.67 |
| redis | SET | 18,149 | 0.047 | 0.071 | 0.62 |
| redis-io4 | SET | 14,257 | 0.055 | 0.127 | 0.79 |
| mini-redis | GET | 18,149 | 0.039 | 0.079 | 0.71 |
| redis | GET | 18,142 | 0.039 | 0.063 | 0.60 |
| redis-io4 | GET | 14,261 | 0.055 | 0.111 | 0.79 |

Indistinguishable, to three significant figures. At one client the cost is a loopback
round trip and two context switches; neither server's data structures are the
bottleneck. Redis has the slightly tighter p99 (0.063 vs 0.079 on GET) — the Go
scheduler and GC add a little jitter that a C event loop does not have.

`--io-threads 4` is *worse* here: handing a request to an I/O thread and back costs
more than it saves when there is no concurrency to exploit. Redis's own documentation
says not to enable it below high load, and this is that effect, measured.

### Throughput — 50 and 200 clients, no pipelining

| profile | cmd | clients | ops/sec | p50 ms | p99 ms | cores | req/CPU-sec |
|---|---|---|---|---|---|---|---|
| mini-redis | SET | 50 | 133,156 | 0.175 | 0.455 | 5.98 | 22,272 |
| redis | SET | 50 | 79,936 | 0.527 | 1.039 | 0.93 | **86,207** |
| redis-io4 | SET | 50 | **199,601** | 0.191 | 0.391 | 3.53 | 56,497 |
| mini-redis | GET | 50 | 133,156 | 0.191 | 0.479 | 6.43 | 20,704 |
| redis | GET | 50 | 79,936 | 0.527 | 1.015 | 0.90 | **88,496** |
| redis-io4 | GET | 50 | **200,000** | 0.183 | 0.335 | 3.50 | 57,143 |
| mini-redis | SET | 200 | 132,802 | 0.647 | **1.447** | 5.51 | 24,096 |
| redis | SET | 200 | 79,808 | 2.111 | 4.103 | 0.90 | 88,496 |
| redis-io4 | SET | 200 | 199,203 | 0.551 | 0.991 | 3.21 | 62,112 |
| mini-redis | GET | 200 | 132,802 | 0.647 | **1.311** | 5.54 | 23,981 |
| redis | GET | 200 | 79,745 | 2.111 | 4.127 | 0.90 | 88,496 |
| redis-io4 | GET | 200 | 199,203 | 0.527 | 1.103 | 3.15 | 63,291 |

This is the least flattering table and the most informative one.

We are **1.67x Redis's throughput and roughly a quarter as CPU-efficient.** Redis
serves 80k ops/sec on a single saturated core; we serve 133k by spending six. Nothing
about the cache explains that — it is the cost of a goroutine-per-direction design
under one syscall per request: two goroutine wakeups, a scheduler handoff, and a
channel signal for every single command.

Going from 50 to 200 clients costs us essentially nothing (133,156 → 132,802), which
is the round-robin scan behaving as designed — it is O(N) per pass, but a pass only
costs anything for connections that are actually armed.

**Tail latency is where the architecture pays off.** At 200 clients our p99 is 1.4ms
against Redis's 4.1ms. Redis is at 0.90 cores — saturated — so its queue grows and
every client waits behind one thread. This is the failure mode `architecture.md`
decision 5 exists to avoid, and it shows up exactly as predicted.

### Pipelining — `-P 16`

| profile | cmd | clients | ops/sec | p50 ms | p99 ms | cores | req/CPU-sec |
|---|---|---|---|---|---|---|---|
| mini-redis | SET | 50 | **1,331,558** | 0.399 | 1.039 | 5.29 | 251,889 |
| redis | SET | 50 | 249,314 | 3.287 | 4.607 | 0.99 | 252,525 |
| redis-io4 | SET | 50 | 285,307 | 2.599 | 2.959 | 1.28 | 222,717 |
| mini-redis | GET | 50 | **1,331,558** | 0.367 | 0.911 | 5.03 | 264,550 |
| redis | GET | 50 | 266,099 | 3.031 | 4.463 | 0.98 | 272,480 |
| redis-io4 | GET | 50 | 307,125 | 2.383 | 2.727 | 1.26 | 243,309 |
| mini-redis | SET | 200 | 1,328,021 | 2.087 | **3.551** | 4.95 | 268,097 |
| redis | SET | 200 | 249,314 | 10.079 | 18.623 | 0.97 | 255,754 |
| redis-io4 | SET | 200 | 285,144 | 10.607 | 12.151 | 1.35 | 211,416 |
| mini-redis | GET | 200 | 1,329,787 | 1.823 | **2.951** | 5.17 | 257,069 |
| redis | GET | 200 | 265,887 | 8.711 | 16.959 | 0.97 | 274,725 |
| redis-io4 | GET | 200 | 307,031 | 9.743 | 10.495 | 1.34 | 228,311 |

The 5.3x throughput gap is almost entirely a core-count gap: Redis is pinned at 0.99
cores and cannot go further, we use 5.29. Read the last column instead — **251,889
against 252,525 requests per CPU-second on SET, and 264,550 against 272,480 on GET.**
Per unit of CPU, the two servers now cost the same thing.

That single fact explains the previous table. Our 4x efficiency deficit at `-P 1` is
per-syscall cost, not per-command cost, and batching amortizes it away: one `read`
picks up 16 commands, the store executes the whole batch under one handover, and the
sender serializes every reply into one `bufio.Writer` and flushes once. The claim in
`architecture.md` decision 4 — that batch size grows with load automatically, with no
timer — is the thing being measured here, and it holds.

It also says where to look if the unpipelined case ever needs to improve: the cost is
in the wakeup-per-request path, not in the cache, the parser, or the store.

### Payload size — 512 bytes, 50 clients, no pipelining

| profile | cmd | ops/sec | cores | req/CPU-sec | RSS |
|---|---|---|---|---|---|
| mini-redis | SET | 133,156 | 6.67 | 19,960 | 72.2 MB |
| redis | SET | 79,936 | 0.95 | 84,034 | 56.4 MB |
| redis-io4 | SET | 199,601 | 3.49 | 57,143 | 57.3 MB |
| mini-redis | GET | 133,156 | 6.47 | 20,576 | 80.7 MB |
| redis | GET | 79,936 | 0.96 | 83,333 | 56.4 MB |
| redis-io4 | GET | 133,156 | 2.37 | 56,180 | 59.2 MB |

Throughput is unchanged from the 3-byte case for both mini-redis and Redis: at 133k
ops/sec, 512-byte values are only ~68 MB/s, nowhere near a loopback limit. Per-request
overhead dominates at both payload sizes, which is consistent with everything above.

The memory column is the honest one. Holding 100k keys x 512 bytes — about 51 MB of
actual value bytes — mini-redis sits at 72 MB and Redis at 56 MB. Our overhead is
~21 MB against Redis's ~5 MB. The index-based LRU removed the two allocations and
~8 pointer words per entry that `container/list` would have cost, and at 3-byte
payloads we start *smaller* than Redis (13.1 MB vs 16.6 MB at one client). But Go's
GC keeps roughly a heap's worth of headroom before collecting, and jemalloc-backed
Redis simply does not carry that. **The design bought what it claimed to buy at the
data-structure level, and the runtime gave a chunk of it back.**

## What this changed

Nothing yet, deliberately — measuring and tuning in the same pass makes it impossible
to say which change did what. The results do rank the candidates, though:

- The unpipelined per-request wakeup path is the only place with a 4x gap. Anything
  else is noise by comparison.
- `redis-io4` beating us on both axes at `-P 1` is the strongest signal that the gap
  is structural rather than inherent to being in Go.
- The cache itself never showed up as a bottleneck in any configuration.

## Limits of this experiment

- **`powersave` governor**, which depresses everything and penalizes single-threaded
  Redis most. Ratios involving mini-redis's throughput are therefore optimistic.
- Only **SET and GET**. DEL was dropped: `redis-benchmark` has no built-in `del` test,
  so it would need a custom command and an oversized keyspace to avoid degenerating
  into a measurement of misses as the run consumed its own keys.
- **Loopback only.** No real network, so no NIC, no interrupt steering, no packet
  loss — all of which change the balance between the two designs.
- Redis ran with **persistence off**, which is not how anyone deploys it. That is the
  right call for comparing against a server that has no persistence, but it means
  these numbers are not a statement about production Redis.
- Both servers ran **unbounded**, so the LRU eviction path is not measured at all.
- `redis-benchmark` prints `WARNING: Could not fetch server CONFIG` against mini-redis
  because we do not implement `CONFIG`. It is a one-time call at startup and does not
  affect the measurement.
- The benchmark client itself used 4 threads and ~4 cores on the same 16-core machine
  as the server under test. There was no stray load during the recorded run, but
  client and server were not isolated from each other.
