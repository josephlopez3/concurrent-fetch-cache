# Concurrent Fetch-on-Miss Cache

A multithreaded, in-memory cache written in C. On a cache miss, the cache fetches the value from a simulated backing store while coordinating concurrent clients so that only one request fetches a given key. Other requests for that key wait for—and reuse—the same result.

This repository began as a course project with instructor-provided infrastructure. My work was the synchronization and request-handling implementation in `cache.c`. See [Attribution and project boundaries](#attribution-and-project-boundaries) for the exact division of work.

## What I implemented

In the student-designated sections of `cache.c`, I implemented:

- The shared synchronization state: a mutex, fetch-throttle condition variable, per-key in-flight records, an active-fetch counter, and shutdown state.
- Cache initialization, orderly shutdown, and synchronization-resource cleanup.
- The `GET` path for hits, misses, backing-store failures, and fetched-value insertion.
- Per-key request coalescing so simultaneous misses for the same key trigger one backing fetch rather than a stampede.
- A maximum-concurrent-fetch throttle without holding the cache mutex during blocking backing-store I/O.
- The `PUT` path, including coordination with an in-flight fetch for the same key, updates, eviction, allocation failure, and oversized-value rejection.
- Wake-up and result propagation for waiting clients after fetch success, failure, rejection, or shutdown.

## Architecture and concurrency model

One mutex protects the cache index, eviction-policy list, allocator state, statistics, shutdown flag, active-fetch count, and in-flight-key list. Blocking backing-store calls run **without** that mutex held, allowing unrelated cache operations to continue.

Each missing key receives an in-flight record with its own condition variable. The first requester becomes the fetcher. Later requesters for the same key wait on that record and then observe the fetcher's success or failure. A separate condition variable limits the number of backing fetches that may execute concurrently.

Handlers are admitted in trace order before beginning their cache operation. This prevents an unlucky mutex schedule from starving an earlier request behind a burst of later hits. Admission remains brief: once a miss starts its backing fetch, it releases the mutex, advances the admission turn, and allows later hits or unrelated misses to proceed concurrently.

The implementation uses condition-variable predicates in loops because wake-ups do not by themselves guarantee that the awaited state is true. Shutdown broadcasts to both throttle waiters and per-key waiters so no client remains blocked.

```mermaid
flowchart LR
    C[Concurrent clients] --> H[GET/PUT handlers]
    H -->|hit| I[Hash index]
    H -->|miss: first requester| F[In-flight key record]
    H -->|same key| W[Wait on per-key condition]
    F --> T[Fetch throttle]
    T -->|mutex released| B[Simulated backing store]
    B -->|mutex reacquired| A[Allocate and index value]
    A --> I
    A --> N[Broadcast result]
    N --> W
    I <--> P[Memory pool and eviction list]
```

## Important design tradeoffs

- **Coarse-grained state lock:** A single mutex makes the invariants around the allocator, index, eviction list, and in-flight requests easier to reason about. Scalability is preserved where it matters most by releasing the lock around slow backing I/O.
- **Per-key coalescing:** An in-flight record prevents duplicate work for the same key while still permitting different keys to be fetched concurrently.
- **Reference-counted in-flight records:** Waiters hold references so a completed record is not destroyed while another thread can still inspect its outcome.
- **Bounded fetch concurrency:** The throttle protects the backing service from unbounded parallelism, at the cost of making excess miss handlers wait.
- **Ordered admission:** Requests begin in trace order for deterministic semantics, but slow backing work remains concurrent because the cache lock is released before I/O.

## Build and run

Requirements:

- A POSIX-compatible environment such as Linux or WSL
- GCC with pthread support
- GNU Make
- Python 3 for the supplied test suite

```sh
make
./cachelab 1024 test_tr/stampede.trace 4 -f 2 -a first -e clock --barrier-start --jitter
```

The program prints an event trace followed by cache statistics. Run `./cachelab` without arguments to see the full command-line usage.

## Verification

The provided checker exercises cache hits and misses, parallel hits, same-key stampede prevention, fetch throttling, backing-store failures, eviction during fetch, shutdown, and stress workloads.

```sh
make test
make test-stress
```

Additional race and memory checks are available when Valgrind is installed:

```sh
make test-helgrind
make test-valgrind
```

## Attribution and project boundaries

This project was completed from instructor-provided course scaffolding, published with the instructor's permission.

**Instructor-provided:**

- `main.c`: command-line handling, worker-thread orchestration, and reporting
- `trace.c` and `test_tr/`: trace parsing and supplied workloads
- `backing.c`: simulated backing store and concurrency instrumentation
- `pool.c`: memory-pool allocator used by this project
- `index.c`: hash index and eviction-policy list helpers
- `cachelab.h`: shared types and interfaces, with a hook for student-defined synchronization state
- `Makefile` and `tests/check_p3.py`: build rules and the supplied verification suite
- The thread-safe output, eviction-selection, and allocation/insertion helpers at the beginning of `cache.c`

**My implementation:**

- The student-designated portions of `cache.c`, beginning with the synchronization and in-flight state and continuing through cache lifecycle, `GET`, and `PUT` handling

I do not claim authorship of the provided scaffolding or tests. They are included so the implementation can be built, exercised, and reviewed in context. A file-by-file boundary is also recorded in [`ATTRIBUTION.md`](ATTRIBUTION.md).

## Limitations and possible improvements

- The in-flight lookup is a linked list, so lookup time grows linearly with the number of distinct keys being fetched. A hash table would scale better.
- A single mutex protects all shared cache state. Lock sharding could improve CPU-side parallelism, but would make allocator and eviction invariants substantially more complex.
- The backing store is simulated; a production implementation would need cancellation, timeouts, and richer error propagation.
