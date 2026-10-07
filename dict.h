#ifndef QUARTZ_DICT_H
#define QUARTZ_DICT_H

#include <stddef.h>

/* A chained hash table mapping binary-safe keys to caller-owned values.
 * Values must be non-NULL; NULL is the "absent" marker in every call. */
typedef struct dict dict;

typedef void (*dict_fn)(void *ctx, const char *key, size_t klen, void *val);

dict  *dict_new(void);
void   dict_free(dict *d, dict_fn on_value, void *ctx);
void  *dict_get(dict *d, const char *key, size_t klen);
/* Inserts or replaces. Returns the previous value (or NULL if the key is new). */
void  *dict_set(dict *d, const char *key, size_t klen, void *val);
/* Removes the key and returns its value (or NULL if absent). */
void  *dict_del(dict *d, const char *key, size_t klen);
size_t dict_size(const dict *d);

/* Visits one bucket and returns the cursor for the next call; returns 0 once the
 * whole table has been covered. fn may delete the entry it is handed. */
size_t dict_scan(dict *d, size_t cursor, dict_fn fn, void *ctx);

#endif
