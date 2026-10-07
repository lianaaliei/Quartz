/*
 * Quartz - a small Redis-compatible in-memory data store.
 *
 * Single-threaded epoll event loop, RESP2 + inline protocol, strings and lists,
 * key expiry (lazy + active), and snapshot persistence.
 */
#ifndef _GNU_SOURCE
#define _GNU_SOURCE
#endif
#include <arpa/inet.h>
#include <ctype.h>
#include <errno.h>
#include <limits.h>
#include <netinet/in.h>
#include <netinet/tcp.h>
#include <signal.h>
#include <stdarg.h>
#include <stdint.h>
#include <stdio.h>
#include <stdlib.h>
#include <string.h>
#include <strings.h>
#include <sys/epoll.h>
#include <sys/socket.h>
#include <time.h>
#include <unistd.h>

#include "dict.h"
#include "util.h"

#define VERSION "1.0.0"
#define MAX_ARGS 1024
#define MAX_BULK (64 * 1024 * 1024)
#define MAX_COMMAND (512 * 1024 * 1024)
#define MAX_INLINE (64 * 1024)
#define MAX_CLIENTS 10000
#define MAX_OUT (256 * 1024 * 1024)
#define READ_CHUNK (64 * 1024)
#define SHRINK_ABOVE (1024 * 1024)

#define E_WRONGTYPE "WRONGTYPE Operation against a key holding the wrong kind of value"
#define E_NOTINT "ERR value is not an integer or out of range"
#define E_SYNTAX "ERR syntax error"

/* ───────────────────────────── Data model ───────────────────────────── */

typedef struct { char *p; size_t n; } arg_t;

enum { T_STR = 1, T_LIST = 2 };

typedef struct lnode {
    struct lnode *prev, *next;
    size_t len;
    char data[];
} lnode;

typedef struct {
    int type;
    long long expire; /* absolute unix time in ms, 0 = never */
    union {
        struct { char *p; size_t n; } s;
        struct { lnode *head, *tail; size_t len; } l;
    } v;
} obj;

static obj *obj_str(const char *p, size_t n) {
    obj *o = xmalloc(sizeof *o);
    o->type = T_STR;
    o->expire = 0;
    o->v.s.p = xmalloc(n);
    memcpy(o->v.s.p, p, n);
    o->v.s.n = n;
    return o;
}

static obj *obj_list(void) {
    obj *o = xcalloc(1, sizeof *o);
    o->type = T_LIST;
    return o;
}

static void obj_free(obj *o) {
    if (o->type == T_STR) {
        free(o->v.s.p);
    } else {
        for (lnode *n = o->v.l.head; n;) {
            lnode *next = n->next;
            free(n);
            n = next;
        }
    }
    free(o);
}

static lnode *lnode_new(const char *p, size_t n) {
    lnode *x = xmalloc(sizeof *x + n);
    x->len = n;
    memcpy(x->data, p, n);
    x->prev = x->next = NULL;
    return x;
}

static void list_push(obj *o, int left, const char *p, size_t n) {
    lnode *x = lnode_new(p, n);
    if (!o->v.l.head) {
        o->v.l.head = o->v.l.tail = x;
    } else if (left) {
        x->next = o->v.l.head;
        o->v.l.head->prev = x;
        o->v.l.head = x;
    } else {
        x->prev = o->v.l.tail;
        o->v.l.tail->next = x;
        o->v.l.tail = x;
    }
    o->v.l.len++;
}

static lnode *list_pop(obj *o, int left) {
    lnode *x = left ? o->v.l.head : o->v.l.tail;
    if (!x) return NULL;
    if (left) {
        o->v.l.head = x->next;
        if (o->v.l.head) o->v.l.head->prev = NULL; else o->v.l.tail = NULL;
    } else {
        o->v.l.tail = x->prev;
        if (o->v.l.tail) o->v.l.tail->next = NULL; else o->v.l.head = NULL;
    }
    o->v.l.len--;
    return x;
}

/* ───────────────────────────── Server state ─────────────────────────── */

typedef struct conn {
    int fd;
    char *in;  size_t in_len, in_cap;
    char *out; size_t out_len, out_pos, out_cap;
    int closing;
    int want_write;
    struct conn *prev, *next; /* all live connections, so shutdown can close them */
} conn;

typedef struct {
    const char *name;
    int arity; /* >0 exact, <0 minimum (counting the command name) */
    void (*fn)(void);
} cmd_t;

static struct {
    int ep, lfd;
    dict *db, *cmds;
    long long now;
    long long start_ms;
    unsigned long long total_conns, total_cmds, expired;
    int clients;
    conn *conns;
    size_t sweep_cursor;
    const char *dumpfile;
} S;

static volatile sig_atomic_t g_stop;
static conn *cur;
static arg_t argv_[MAX_ARGS];
static int argc_;

static long long now_ms(void) {
    struct timespec ts;
    clock_gettime(CLOCK_REALTIME, &ts);
    return (long long)ts.tv_sec * 1000 + ts.tv_nsec / 1000000;
}

/* ───────────────────────────── Replies ──────────────────────────────── */

static void out_add(const void *p, size_t n) {
    conn *c = cur;
    if (c->out_len + n > c->out_cap) {
        size_t cap = c->out_cap ? c->out_cap : 1024;
        while (cap < c->out_len + n) cap *= 2;
        c->out = xrealloc(c->out, cap);
        c->out_cap = cap;
    }
    memcpy(c->out + c->out_len, p, n);
    c->out_len += n;
}

static void r_simple(const char *s) { out_add("+", 1); out_add(s, strlen(s)); out_add("\r\n", 2); }
static void r_err(const char *s) { out_add("-", 1); out_add(s, strlen(s)); out_add("\r\n", 2); }
static void r_nil(void) { out_add("$-1\r\n", 5); }

static void r_errf(const char *fmt, ...) {
    char buf[300];
    va_list ap;
    va_start(ap, fmt);
    vsnprintf(buf, sizeof buf, fmt, ap);
    va_end(ap);
    for (char *q = buf; *q; q++) if (*q == '\r' || *q == '\n') *q = ' ';
    r_err(buf);
}

static void r_int(long long v) {
    char b[32];
    int n = snprintf(b, sizeof b, ":%lld\r\n", v);
    out_add(b, (size_t)n);
}

static void r_arr(long long n) {
    char b[32];
    int k = snprintf(b, sizeof b, "*%lld\r\n", n);
    out_add(b, (size_t)k);
}

static void r_bulk(const char *p, size_t n) {
    char b[32];
    int k = snprintf(b, sizeof b, "$%zu\r\n", n);
    out_add(b, (size_t)k);
    out_add(p, n);
    out_add("\r\n", 2);
}

/* ───────────────────────────── Helpers ──────────────────────────────── */

static int arg_eq(arg_t a, const char *s) {
    return strlen(s) == a.n && strncasecmp(a.p, s, a.n) == 0;
}

/* Strict signed 64-bit parse: no spaces, no '+', no leading zeros. */
static int parse_ll(arg_t a, long long *out) {
    if (a.n == 0 || a.n > 20) return 0;
    size_t i = 0;
    int neg = 0;
    if (a.p[0] == '-') { neg = 1; i = 1; }
    if (i >= a.n) return 0;
    if (a.p[i] == '0' && a.n - i > 1) return 0;
    unsigned long long v = 0;
    for (; i < a.n; i++) {
        if (a.p[i] < '0' || a.p[i] > '9') return 0;
        unsigned d = (unsigned)(a.p[i] - '0');
        if (v > (ULLONG_MAX - d) / 10) return 0;
        v = v * 10 + d;
    }
    if (neg) {
        if (v > (unsigned long long)LLONG_MAX + 1) return 0;
        *out = (long long)(0 - v);
    } else {
        if (v > (unsigned long long)LLONG_MAX) return 0;
        *out = (long long)v;
    }
    return 1;
}

static obj *lookup(arg_t k) {
    obj *o = dict_get(S.db, k.p, k.n);
    if (o && o->expire && o->expire <= S.now) {
        dict_del(S.db, k.p, k.n);
        obj_free(o);
        S.expired++;
        return NULL;
    }
    return o;
}

static void db_put(arg_t k, obj *o) {
    obj *old = dict_set(S.db, k.p, k.n, o);
    if (old) obj_free(old);
}

static void db_remove(arg_t k, obj *o) {
    dict_del(S.db, k.p, k.n);
    obj_free(o);
}

static int deadline(long long delta_ms, long long *out) {
    if (delta_ms > LLONG_MAX - S.now) return 0;
    *out = S.now + delta_ms;
    return 1;
}

/* ───────────────────────────── Commands ─────────────────────────────── */

static void cmd_ping(void) {
    if (argc_ == 1) r_simple("PONG"); else r_bulk(argv_[1].p, argv_[1].n);
}
static void cmd_echo(void) { r_bulk(argv_[1].p, argv_[1].n); }
static void cmd_quit(void) { r_simple("OK"); cur->closing = 1; }
static void cmd_command(void) { r_arr(0); }

static void cmd_set(void) {
    long long ttl = 0;
    int nx = 0, xx = 0;
    for (int i = 3; i < argc_; i++) {
        if (arg_eq(argv_[i], "EX") || arg_eq(argv_[i], "PX")) {
            long long v, ms;
            if (ttl || i + 1 >= argc_) { r_err(E_SYNTAX); return; }
            if (!parse_ll(argv_[i + 1], &v)) { r_err(E_NOTINT); return; }
            int sec = arg_eq(argv_[i], "EX");
            if (v <= 0 || (sec && __builtin_mul_overflow(v, 1000LL, &ms))) {
                r_err("ERR invalid expire time in 'set' command");
                return;
            }
            ttl = sec ? ms : v;
            i++;
        } else if (arg_eq(argv_[i], "NX")) {
            nx = 1;
        } else if (arg_eq(argv_[i], "XX")) {
            xx = 1;
        } else {
            r_err(E_SYNTAX);
            return;
        }
    }
    if (nx && xx) { r_err(E_SYNTAX); return; }
    long long expire = 0;
    if (ttl && !deadline(ttl, &expire)) { r_err("ERR invalid expire time in 'set' command"); return; }
    obj *ex = lookup(argv_[1]);
    if ((nx && ex) || (xx && !ex)) { r_nil(); return; }
    obj *o = obj_str(argv_[2].p, argv_[2].n);
    o->expire = expire;
    db_put(argv_[1], o);
    r_simple("OK");
}

static void cmd_get(void) {
    obj *o = lookup(argv_[1]);
    if (!o) { r_nil(); return; }
    if (o->type != T_STR) { r_err(E_WRONGTYPE); return; }
    r_bulk(o->v.s.p, o->v.s.n);
}

static void cmd_mget(void) {
    r_arr(argc_ - 1);
    for (int i = 1; i < argc_; i++) {
        obj *o = lookup(argv_[i]);
        if (o && o->type == T_STR) r_bulk(o->v.s.p, o->v.s.n); else r_nil();
    }
}

static void cmd_mset(void) {
    if ((argc_ - 1) % 2) { r_err("ERR wrong number of arguments for 'mset' command"); return; }
    for (int i = 1; i < argc_; i += 2) db_put(argv_[i], obj_str(argv_[i + 1].p, argv_[i + 1].n));
    r_simple("OK");
}
