#include "dict.h"

#include <stdint.h>
#include <stdlib.h>
#include <string.h>

#include "util.h"

typedef struct entry {
    struct entry *next;
    void *val;
    uint64_t hash;
    size_t klen;
    char key[]; /* NUL-terminated copy, length klen */
} entry;

struct dict {
    entry **buckets;
    size_t nbuckets; /* always a power of two */
    size_t used;
};

#define INITIAL_BUCKETS 16

static uint64_t hash_bytes(const char *p, size_t n) { /* FNV-1a, 64 bit */
    uint64_t h = 1469598103934665603ULL;
    for (size_t i = 0; i < n; i++) {
        h ^= (unsigned char)p[i];
        h *= 1099511628211ULL;
    }
    return h;
}

dict *dict_new(void) {
    dict *d = xmalloc(sizeof *d);
    d->nbuckets = INITIAL_BUCKETS;
    d->buckets = xcalloc(d->nbuckets, sizeof *d->buckets);
    d->used = 0;
    return d;
}

void dict_free(dict *d, dict_fn on_value, void *ctx) {
    for (size_t i = 0; i < d->nbuckets; i++) {
        entry *e = d->buckets[i];
        while (e) {
            entry *next = e->next;
            if (on_value) on_value(ctx, e->key, e->klen, e->val);
            free(e);
            e = next;
        }
    }
    free(d->buckets);
    free(d);
}

static void grow(dict *d) {
    size_t nb = d->nbuckets * 2;
    entry **nbk = xcalloc(nb, sizeof *nbk);
    for (size_t i = 0; i < d->nbuckets; i++) {
        entry *e = d->buckets[i];
        while (e) {
            entry *next = e->next;
            size_t idx = (size_t)(e->hash & (nb - 1));
            e->next = nbk[idx];
            nbk[idx] = e;
            e = next;
        }
    }
    free(d->buckets);
    d->buckets = nbk;
    d->nbuckets = nb;
}

static entry *find(dict *d, const char *key, size_t klen, uint64_t h) {
    for (entry *e = d->buckets[h & (d->nbuckets - 1)]; e; e = e->next)
        if (e->hash == h && e->klen == klen && memcmp(e->key, key, klen) == 0) return e;
    return NULL;
}

void *dict_get(dict *d, const char *key, size_t klen) {
    entry *e = find(d, key, klen, hash_bytes(key, klen));
    return e ? e->val : NULL;
}

void *dict_set(dict *d, const char *key, size_t klen, void *val) {
    uint64_t h = hash_bytes(key, klen);
    entry *e = find(d, key, klen, h);
    if (e) {
        void *old = e->val;
        e->val = val;
        return old;
    }
    if (d->used >= d->nbuckets) grow(d);
    e = xmalloc(sizeof *e + klen + 1);
    e->hash = h;
    e->klen = klen;
    e->val = val;
    memcpy(e->key, key, klen);
    e->key[klen] = '\0';
    size_t idx = (size_t)(h & (d->nbuckets - 1));
    e->next = d->buckets[idx];
    d->buckets[idx] = e;
    d->used++;
    return NULL;
}

void *dict_del(dict *d, const char *key, size_t klen) {
    uint64_t h = hash_bytes(key, klen);
    entry **link = &d->buckets[h & (d->nbuckets - 1)];
    while (*link) {
        entry *e = *link;
        if (e->hash == h && e->klen == klen && memcmp(e->key, key, klen) == 0) {
            void *val = e->val;
            *link = e->next;
            free(e); /* key may alias e->key; it is not touched after this */
            d->used--;
            return val;
        }
        link = &e->next;
    }
    return NULL;
}

size_t dict_size(const dict *d) { return d->used; }

size_t dict_scan(dict *d, size_t cursor, dict_fn fn, void *ctx) {
    if (cursor >= d->nbuckets) cursor = 0;
    entry *e = d->buckets[cursor];
    while (e) {
        entry *next = e->next; /* saved first: fn may free e */
        fn(ctx, e->key, e->klen, e->val);
        e = next;
    }
    cursor++;
    return cursor >= d->nbuckets ? 0 : cursor;
}
