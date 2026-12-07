#include "cachelab.h"
#include <stdio.h>
#include <stdlib.h>
#include <string.h>
#include <stdarg.h>

static pthread_mutex_t output_lock = PTHREAD_MUTEX_INITIALIZER;

/* Instructor-provided starter code begins here. */

/* Thread-safe event output. */

void output_event(event_context_t *ev, const char *fmt, ...) {
    (void)ev;
    pthread_mutex_lock(&output_lock);
    va_list ap;
    va_start(ap, fmt);
    vprintf(fmt, ap);
    va_end(ap);
    putchar('\n');
    fflush(stdout);
    pthread_mutex_unlock(&output_lock);
}


/* Caller holds the cache lock. */

cache_entry_t *evict_fifo_select(cache_t *cache) {
    return cache->policy_head;
}

cache_entry_t *evict_clock_select(cache_t *cache) {
    if (!cache->clock_hand)
        return NULL;

    for (;;) {
        cache_entry_t *candidate = cache->clock_hand;
        cache_entry_t *succ = policy_successor(cache, candidate);

        if (candidate->reference_bit == 1) {
            candidate->reference_bit = 0;
            cache->clock_hand = succ;
            continue;
        }

        cache->clock_hand = succ;
        return candidate;
    }
}

static void evict_one(cache_t *cache, cache_entry_t *victim, event_context_t *ev) {
    output_event(ev, "EVICT req=%zu client=%d key=%s addr=%zu size=%zu",
                 ev->req_seq, ev->client_id, victim->key,
                 pool_offset(&cache->pool, victim->payload),
                 victim->requested_size);

    index_remove(cache, victim);
    policy_remove(cache, victim);
    cache->occupancy -= victim->requested_size;
    cache->evictions++;
    pool_free(&cache->pool, victim->payload, ev);
}

/* Requires cache lock and size <= pool.size - HEADER_SIZE. */
static int allocate_and_insert(cache_t *cache, request_t *req, size_t size,
                               event_context_t *ev) {
    void *payload = pool_try_alloc(&cache->pool, size);
    while (!payload) {
        cache_entry_t *victim = (cache->eviction_policy == EVICT_FIFO)
                                    ? evict_fifo_select(cache)
                                    : evict_clock_select(cache);
        if (!victim)
            break;
        evict_one(cache, victim, ev);
        payload = pool_try_alloc(&cache->pool, size);
    }

    if (!payload)
        return -1;

    cache_entry_t *entry = &req->entry_storage;
    memcpy(entry->key, req->key, KEY_MAX);
    entry->key[KEY_MAX] = '\0';
    entry->requested_size = size;
    entry->payload = payload;
    entry->reference_bit = 1;
    entry->active = 0;

    index_insert(cache, entry);
    policy_append(cache, entry);
    cache->occupancy += size;

    output_event(ev, "ALLOC req=%zu client=%d key=%s addr=%zu size=%zu",
                 ev->req_seq, ev->client_id, req->key,
                 pool_offset(&cache->pool, payload), size);
    return 0;
}

/* Student implementation begins here.
 *
 * I implemented the synchronization state and helpers below, along with the
 * cache lifecycle and GET/PUT request handlers. The event, eviction, and
 * allocation helpers above were part of the instructor-provided scaffold.
 */

/* One mutex protects shared state; backing I/O runs unlocked.
 * CVs wait for fetch capacity or key completion.
 * References preserve completed results until all waiters finish. */
typedef enum {
    FETCH_PENDING, FETCH_SUCCESS, FETCH_FAILED, FETCH_REJECTED, FETCH_ABORTED
} fetch_outcome_t;

typedef struct in_flight {
    char key[KEY_BUF];
    pthread_cond_t done;
    fetch_outcome_t outcome;
    size_t refs;
    struct in_flight *next;
} in_flight_t;

struct cache_sync {
    pthread_mutex_t lock;
    pthread_cond_t throttle;
    pthread_cond_t request_turn;
    in_flight_t *pending;
    size_t active_fetches;
    size_t next_request;
    int shutdown;
};

/* All record helpers require sync->lock. */
static int admit_request(cache_sync_t *sync, size_t sequence) {
    while (!sync->shutdown && sequence != sync->next_request)
        pthread_cond_wait(&sync->request_turn, &sync->lock);
    if (sync->shutdown)
        return -1;
    sync->next_request++;
    pthread_cond_broadcast(&sync->request_turn);
    return 0;
}

static in_flight_t *find_flight(cache_sync_t *sync, const char *key) {
    for (in_flight_t *r = sync->pending; r; r = r->next)
        if (strcmp(r->key, key) == 0)
            return r;
    return NULL;
}

static void release_flight(in_flight_t *r) {
    if (--r->refs == 0) {
        pthread_cond_destroy(&r->done);
        free(r);
    }
}

static void finish_flight(cache_sync_t *sync, in_flight_t *r,
                          fetch_outcome_t outcome) {
    in_flight_t **link = &sync->pending;
    while (*link != r)
        link = &(*link)->next;
    *link = r->next;
    r->outcome = outcome;
    pthread_cond_broadcast(&r->done);
    release_flight(r); /* Drop owner reference. */
}

static void key_event(event_context_t *ev, request_t *req, const char *name) {
    output_event(ev, "%s req=%zu client=%d key=%s",
                 name, ev->req_seq, ev->client_id, req->key);
}

static void reject(cache_t *cache, request_t *req, event_context_t *ev,
                   size_t size) {
    cache->rejects++;
    output_event(ev, "REJECT req=%zu client=%d key=%s size=%zu",
                 ev->req_seq, ev->client_id, req->key, size);
}

int cache_init(cache_t *cache, size_t pool_size, size_t max_fetches,
               alloc_policy_t alloc_pol, eviction_policy_t evict_pol) {
    memset(cache, 0, sizeof(*cache));
    if (pool_init(&cache->pool, pool_size, alloc_pol) != 0)
        return -1;
    cache->hash_buckets = calloc(BUCKET_COUNT, sizeof(*cache->hash_buckets));
    if (!cache->hash_buckets)
        goto fail_pool;
    cache_sync_t *sync = calloc(1, sizeof(*sync));
    if (!sync)
        goto fail_buckets;
    if (pthread_mutex_init(&sync->lock, NULL) != 0)
        goto fail_sync;
    if (pthread_cond_init(&sync->throttle, NULL) != 0)
        goto fail_mutex;
    if (pthread_cond_init(&sync->request_turn, NULL) != 0)
        goto fail_throttle;
    cache->bucket_count = BUCKET_COUNT;
    cache->allocation_policy = alloc_pol;
    cache->eviction_policy = evict_pol;
    cache->max_fetches = max_fetches ? max_fetches : 1;
    cache->sync = sync;
    return 0;

fail_throttle:
    pthread_cond_destroy(&sync->throttle);
fail_mutex:
    pthread_mutex_destroy(&sync->lock);
fail_sync:
    free(sync);
fail_buckets:
    free(cache->hash_buckets);
    cache->hash_buckets = NULL;
fail_pool:
    pool_destroy(&cache->pool);
    return -1;
}

void cache_shutdown(cache_t *cache, event_context_t *ev) {
    cache_sync_t *sync = cache->sync;
    pthread_mutex_lock(&sync->lock);
    if (ev->client_id >= 0 && admit_request(sync, ev->req_seq) != 0) {
        pthread_mutex_unlock(&sync->lock);
        return;
    }
    sync->shutdown = 1;
    output_event(ev, "SHUTDOWN req=%zu client=%d", ev->req_seq, ev->client_id);
    pthread_cond_broadcast(&sync->throttle);
    pthread_cond_broadcast(&sync->request_turn);
    for (in_flight_t *r = sync->pending; r; r = r->next)
        pthread_cond_broadcast(&r->done);
    pthread_mutex_unlock(&sync->lock);
}

void cache_destroy(cache_t *cache) {
    /* All workers must be joined first. */
    cache_sync_t *sync = cache->sync;
    if (sync) {
        in_flight_t *r = sync->pending;
        while (r) {
            in_flight_t *next = r->next;
            pthread_cond_destroy(&r->done);
            free(r);
            r = next;
        }
        pthread_cond_destroy(&sync->request_turn);
        pthread_cond_destroy(&sync->throttle);
        pthread_mutex_destroy(&sync->lock);
        free(sync);
        cache->sync = NULL;
    }
    pool_destroy(&cache->pool);
    free(cache->hash_buckets);
    cache->hash_buckets = NULL;
}

void handle_get(cache_t *cache, request_t *req, event_context_t *ev) {
    cache_sync_t *sync = cache->sync;
    pthread_mutex_lock(&sync->lock);
    if (admit_request(sync, req->sequence) != 0) {
        key_event(ev, req, "ABORT");
        goto out;
    }
    cache_entry_t *entry = index_find(cache, req->key);
    if (entry) {
        entry->reference_bit = 1;
        cache->hits++;
        key_event(ev, req, "HIT");
        goto out;
    }
    in_flight_t *r = find_flight(sync, req->key);
    if (r) {
        r->refs++;
        key_event(ev, req, "COALESCED_WAIT");
        while (r->outcome == FETCH_PENDING && !sync->shutdown)
            pthread_cond_wait(&r->done, &sync->lock);
        if (sync->shutdown) {
            key_event(ev, req, "ABORT");
        } else if (r->outcome == FETCH_SUCCESS) {
            cache->coalesced_hits++;
            entry = index_find(cache, req->key);
            if (entry)
                entry->reference_bit = 1;
            key_event(ev, req, "COALESCED_HIT");
        } else {
            key_event(ev, req, "COALESCED_FAIL");
        }
        release_flight(r);
        goto out;
    }

    cache->misses++;
    key_event(ev, req, "MISS");
    r = calloc(1, sizeof(*r));
    if (!r) {
        key_event(ev, req, "ABORT");
        goto out;
    }
    if (pthread_cond_init(&r->done, NULL) != 0) {
        free(r);
        key_event(ev, req, "ABORT");
        goto out;
    }
    memcpy(r->key, req->key, KEY_BUF);
    r->outcome = FETCH_PENDING;
    r->refs = 1;
    r->next = sync->pending;
    sync->pending = r;
    while (sync->active_fetches >= cache->max_fetches && !sync->shutdown)
        pthread_cond_wait(&sync->throttle, &sync->lock);
    if (sync->shutdown) {
        key_event(ev, req, "ABORT");
        finish_flight(sync, r, FETCH_ABORTED);
        goto out;
    }
    sync->active_fetches++;
    cache->fetches++;
    if (sync->active_fetches > cache->peak_fetches)
        cache->peak_fetches = sync->active_fetches;
    output_event(ev, "FETCH_START req=%zu client=%d key=%s active=%zu/%zu",
                 ev->req_seq, ev->client_id, req->key,
                 sync->active_fetches, cache->max_fetches);
    pthread_mutex_unlock(&sync->lock);
    size_t fetched_size = 0;
    int rc = backing_fetch(req->key, &fetched_size);
    pthread_mutex_lock(&sync->lock);
    sync->active_fetches--;
    pthread_cond_signal(&sync->throttle);

    fetch_outcome_t outcome;
    if (sync->shutdown) {
        outcome = FETCH_ABORTED;
        key_event(ev, req, "ABORT");
    } else if (rc != 0) {
        outcome = FETCH_FAILED;
        cache->fetch_fails++;
        key_event(ev, req, "FETCH_FAIL");
    } else {
        output_event(ev, "FETCH_DONE req=%zu client=%d key=%s size=%zu",
                     ev->req_seq, ev->client_id, req->key, fetched_size);
        if (fetched_size == 0 || fetched_size > cache->pool.size - HEADER_SIZE) {
            outcome = FETCH_REJECTED;
            reject(cache, req, ev, fetched_size);
        } else if (allocate_and_insert(cache, req, fetched_size, ev) != 0) {
            outcome = FETCH_REJECTED;
            reject(cache, req, ev, fetched_size);
        } else {
            outcome = FETCH_SUCCESS;
        }
    }
    finish_flight(sync, r, outcome);
out:
    pthread_mutex_unlock(&sync->lock);
}

void handle_put(cache_t *cache, request_t *req, event_context_t *ev) {
    cache_sync_t *sync = cache->sync;
    pthread_mutex_lock(&sync->lock);
    if (admit_request(sync, req->sequence) != 0) {
        key_event(ev, req, "ABORT");
        goto out;
    }
    for (;;) {
        if (sync->shutdown) {
            key_event(ev, req, "ABORT");
            goto out;
        }
        in_flight_t *r = find_flight(sync, req->key);
        if (!r)
            break;
        r->refs++;
        while (r->outcome == FETCH_PENDING && !sync->shutdown)
            pthread_cond_wait(&r->done, &sync->lock);
        release_flight(r);
        /* Recheck for a new fetch after waking. */
    }
    output_event(ev, "PUT req=%zu client=%d key=%s size=%zu",
                 ev->req_seq, ev->client_id, req->key, req->size);
    if (req->size > cache->pool.size - HEADER_SIZE) {
        reject(cache, req, ev, req->size);
        goto out;
    }
    cache_entry_t *entry = index_find(cache, req->key);
    if (entry) {
        output_event(ev, "UPDATE req=%zu client=%d key=%s old_size=%zu new_size=%zu",
                     ev->req_seq, ev->client_id, req->key,
                     entry->requested_size, req->size);
        cache->occupancy -= entry->requested_size;
        index_remove(cache, entry);
        policy_remove(cache, entry);
        pool_free(&cache->pool, entry->payload, ev);
    }
    if (allocate_and_insert(cache, req, req->size, ev) != 0)
        reject(cache, req, ev, req->size);
out:
    pthread_mutex_unlock(&sync->lock);
}
