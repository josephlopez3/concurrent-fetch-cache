# Attribution and ownership boundary

This repository contains both instructor-provided course infrastructure and my implementation. The starter distribution deliberately marked the synchronization state, cache lifecycle, `GET` handler, and `PUT` handler in `cache.c` as student work.

| Path | Origin | Role |
| --- | --- | --- |
| `cache.c` (thread-safe output and eviction/allocation helpers) | Instructor-provided | Event formatting and cache helper operations |
| `cache.c` (synchronization state, lifecycle, `handle_get`, and `handle_put`) | My implementation | Concurrency control, miss coalescing, throttling, shutdown, and request behavior |
| `main.c` | Instructor-provided | Program setup, client threads, and reporting |
| `trace.c` | Instructor-provided | Workload parser |
| `backing.c` | Instructor-provided | Simulated backing store and concurrency checks |
| `pool.c` | Instructor-provided for P3 | Memory-pool allocator used by the cache |
| `index.c` | Instructor-provided | Hash index and eviction-policy list helpers |
| `cachelab.h` | Instructor-provided | Types, constants, and interfaces; reserves student synchronization state |
| `Makefile` | Instructor-provided | Build and test targets |
| `tests/check_p3.py` | Instructor-provided | Automated behavioral checker |
| `test_tr/` | Instructor-provided | Test workloads |

The infrastructure and tests are retained to make the student implementation buildable and independently reviewable. Their inclusion is not a claim of authorship.
