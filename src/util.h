#ifndef QUARTZ_UTIL_H
#define QUARTZ_UTIL_H

#include <stddef.h>

/* Allocation wrappers that abort on out-of-memory. */
void *xmalloc(size_t n);
void *xcalloc(size_t n, size_t sz);
void *xrealloc(void *p, size_t n);

/* Redis-style glob matching: * ? [abc] [a-z] [^x] and backslash escapes. */
int glob_match(const char *pat, size_t plen, const char *s, size_t slen);

#endif
