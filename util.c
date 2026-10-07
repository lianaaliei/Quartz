#include "util.h"

#include <stdio.h>
#include <stdlib.h>

static void oom(void) {
    fputs("quartz: out of memory\n", stderr);
    abort();
}

void *xmalloc(size_t n) {
    void *p = malloc(n ? n : 1);
    if (!p) oom();
    return p;
}

void *xcalloc(size_t n, size_t sz) {
    void *p = calloc(n ? n : 1, sz ? sz : 1);
    if (!p) oom();
    return p;
}

void *xrealloc(void *p, size_t n) {
    p = realloc(p, n ? n : 1);
    if (!p) oom();
    return p;
}

int glob_match(const char *p, size_t pl, const char *s, size_t sl) {
    while (pl) {
        switch (*p) {
        case '*':
            while (pl > 1 && p[1] == '*') { p++; pl--; }
            if (pl == 1) return 1; /* trailing '*' matches the rest */
            for (;;) {
                if (glob_match(p + 1, pl - 1, s, sl)) return 1;
                if (!sl) return 0;
                s++; sl--;
            }
        case '?':
            if (!sl) return 0;
            s++; sl--;
            break;
        case '[': {
            if (!sl) return 0;
            int negate = 0, matched = 0;
            p++; pl--;
            if (pl && *p == '^') { negate = 1; p++; pl--; }
            while (pl && *p != ']') {
                if (*p == '\\' && pl >= 2) {
                    p++; pl--;
                    if (*p == *s) matched = 1;
                } else if (pl >= 3 && p[1] == '-' && p[2] != ']') {
                    char lo = p[0], hi = p[2];
                    if (lo > hi) { char t = lo; lo = hi; hi = t; }
                    if (*s >= lo && *s <= hi) matched = 1;
                    p += 2; pl -= 2;
                } else if (*p == *s) {
                    matched = 1;
                }
                p++; pl--;
            }
            if (negate) matched = !matched;
            if (!matched) return 0;
            s++; sl--;
            break;
        }
        case '\\':
            if (pl >= 2) { p++; pl--; }
            /* fall through */
        default:
            if (!sl || *p != *s) return 0;
            s++; sl--;
            break;
        }
        if (pl) { p++; pl--; }
    }
    return sl == 0;
}
