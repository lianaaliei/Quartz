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

static void cmd_del(void) {
    long long n = 0;
    for (int i = 1; i < argc_; i++) {
        obj *o = lookup(argv_[i]);
        if (o) { db_remove(argv_[i], o); n++; }
    }
    r_int(n);
}

static void cmd_exists(void) {
    long long n = 0;
    for (int i = 1; i < argc_; i++) if (lookup(argv_[i])) n++;
    r_int(n);
}

static void incr_by(long long delta) {
    obj *o = lookup(argv_[1]);
    long long cur_v = 0;
    if (o) {
        if (o->type != T_STR) { r_err(E_WRONGTYPE); return; }
        arg_t a = { o->v.s.p, o->v.s.n };
        if (!parse_ll(a, &cur_v)) { r_err(E_NOTINT); return; }
    }
    long long res;
    if (__builtin_add_overflow(cur_v, delta, &res)) { r_err("ERR increment or decrement would overflow"); return; }
    char buf[32];
    int n = snprintf(buf, sizeof buf, "%lld", res);
    if (o) {
        free(o->v.s.p);
        o->v.s.p = xmalloc((size_t)n);
        memcpy(o->v.s.p, buf, (size_t)n);
        o->v.s.n = (size_t)n; /* TTL is preserved, like Redis */
    } else {
        db_put(argv_[1], obj_str(buf, (size_t)n));
    }
    r_int(res);
}

static void cmd_incr(void) { incr_by(1); }
static void cmd_decr(void) { incr_by(-1); }
static void cmd_incrby(void) {
    long long d;
    if (!parse_ll(argv_[2], &d)) { r_err(E_NOTINT); return; }
    incr_by(d);
}
static void cmd_decrby(void) {
    long long d;
    if (!parse_ll(argv_[2], &d) || d == LLONG_MIN) { r_err(E_NOTINT); return; }
    incr_by(-d);
}

static void cmd_append(void) {
    obj *o = lookup(argv_[1]);
    if (!o) {
        db_put(argv_[1], obj_str(argv_[2].p, argv_[2].n));
        r_int((long long)argv_[2].n);
        return;
    }
    if (o->type != T_STR) { r_err(E_WRONGTYPE); return; }
    if (o->v.s.n + argv_[2].n > MAX_BULK * 8) { r_err("ERR string exceeds maximum allowed size"); return; }
    o->v.s.p = xrealloc(o->v.s.p, o->v.s.n + argv_[2].n);
    memcpy(o->v.s.p + o->v.s.n, argv_[2].p, argv_[2].n);
    o->v.s.n += argv_[2].n;
    r_int((long long)o->v.s.n);
}

static void cmd_strlen(void) {
    obj *o = lookup(argv_[1]);
    if (!o) { r_int(0); return; }
    if (o->type != T_STR) { r_err(E_WRONGTYPE); return; }
    r_int((long long)o->v.s.n);
}

static void expire_by(long long unit_ms) {
    long long v, ms;
    if (!parse_ll(argv_[2], &v)) { r_err(E_NOTINT); return; }
    if (__builtin_mul_overflow(v, unit_ms, &ms)) { r_err("ERR invalid expire time"); return; }
    obj *o = lookup(argv_[1]);
    if (!o) { r_int(0); return; }
    if (ms <= 0) { db_remove(argv_[1], o); r_int(1); return; }
    long long when;
    if (!deadline(ms, &when)) { r_err("ERR invalid expire time"); return; }
    o->expire = when;
    r_int(1);
}
static void cmd_expire(void) { expire_by(1000); }
static void cmd_pexpire(void) { expire_by(1); }

static void ttl_of(int in_seconds) {
    obj *o = lookup(argv_[1]);
    if (!o) { r_int(-2); return; }
    if (!o->expire) { r_int(-1); return; }
    long long left = o->expire - S.now;
    if (left < 0) left = 0;
    r_int(in_seconds ? (left + 500) / 1000 : left);
}
static void cmd_ttl(void) { ttl_of(1); }
static void cmd_pttl(void) { ttl_of(0); }

static void cmd_persist(void) {
    obj *o = lookup(argv_[1]);
    if (o && o->expire) { o->expire = 0; r_int(1); } else r_int(0);
}

typedef struct { arg_t pat; arg_t *items; size_t n, cap; } keys_ctx;

static void keys_cb(void *ctx, const char *k, size_t kl, void *v) {
    keys_ctx *c = ctx;
    obj *o = v;
    if (o->expire && o->expire <= S.now) return;
    if (!glob_match(c->pat.p, c->pat.n, k, kl)) return;
    if (c->n == c->cap) {
        c->cap = c->cap ? c->cap * 2 : 64;
        c->items = xrealloc(c->items, c->cap * sizeof *c->items);
    }
    c->items[c->n].p = (char *)k;
    c->items[c->n].n = kl;
    c->n++;
}

static void cmd_keys(void) {
    keys_ctx c = { argv_[1], NULL, 0, 0 };
    size_t cursor = 0;
    do { cursor = dict_scan(S.db, cursor, keys_cb, &c); } while (cursor != 0);
    r_arr((long long)c.n);
    for (size_t i = 0; i < c.n; i++) r_bulk(c.items[i].p, c.items[i].n);
    free(c.items);
}

static void cmd_type(void) {
    obj *o = lookup(argv_[1]);
    r_simple(!o ? "none" : o->type == T_STR ? "string" : "list");
}

static void cmd_dbsize(void) { r_int((long long)dict_size(S.db)); }

static void free_obj_cb(void *ctx, const char *k, size_t kl, void *v) {
    (void)ctx; (void)k; (void)kl;
    obj_free(v);
}

static void cmd_flushall(void) {
    dict_free(S.db, free_obj_cb, NULL);
    S.db = dict_new();
    S.sweep_cursor = 0;
    r_simple("OK");
}

/* Lists */

static obj *list_for_write(arg_t key, int *err) {
    obj *o = lookup(key);
    *err = 0;
    if (o && o->type != T_LIST) { *err = 1; return NULL; }
    if (!o) { o = obj_list(); db_put(key, o); }
    return o;
}

static void push_generic(int left) {
    int err;
    obj *o = list_for_write(argv_[1], &err);
    if (err) { r_err(E_WRONGTYPE); return; }
    for (int i = 2; i < argc_; i++) list_push(o, left, argv_[i].p, argv_[i].n);
    r_int((long long)o->v.l.len);
}
static void cmd_lpush(void) { push_generic(1); }
static void cmd_rpush(void) { push_generic(0); }

static void pop_generic(int left) {
    obj *o = lookup(argv_[1]);
    if (!o) { r_nil(); return; }
    if (o->type != T_LIST) { r_err(E_WRONGTYPE); return; }
    lnode *x = list_pop(o, left);
    r_bulk(x->data, x->len);
    free(x);
    if (o->v.l.len == 0) db_remove(argv_[1], o); /* empty lists do not exist */
}
static void cmd_lpop(void) { pop_generic(1); }
static void cmd_rpop(void) { pop_generic(0); }

static void cmd_llen(void) {
    obj *o = lookup(argv_[1]);
    if (!o) { r_int(0); return; }
    if (o->type != T_LIST) { r_err(E_WRONGTYPE); return; }
    r_int((long long)o->v.l.len);
}

static void cmd_lrange(void) {
    long long start, stop;
    if (!parse_ll(argv_[2], &start) || !parse_ll(argv_[3], &stop)) { r_err(E_NOTINT); return; }
    obj *o = lookup(argv_[1]);
    if (!o) { r_arr(0); return; }
    if (o->type != T_LIST) { r_err(E_WRONGTYPE); return; }
    long long len = (long long)o->v.l.len;
    if (start < 0) start += len;
    if (stop < 0) stop += len;
    if (start < 0) start = 0;
    if (stop >= len) stop = len - 1;
    if (start > stop || start >= len) { r_arr(0); return; }
    r_arr(stop - start + 1);
    lnode *x = o->v.l.head;
    for (long long i = 0; i < start; i++) x = x->next;
    for (long long i = start; i <= stop; i++, x = x->next) r_bulk(x->data, x->len);
}

/* Persistence: magic, then {type,expire,key,value}* and a 0xFF terminator. */

#define DUMP_MAGIC "QUARTZ1\n"

typedef struct { FILE *f; int err; } wctx;

static void w_bytes(wctx *w, const void *p, size_t n) {
    if (!w->err && n && fwrite(p, 1, n, w->f) != n) w->err = 1;
}
static void w_u32(wctx *w, uint32_t v) { w_bytes(w, &v, sizeof v); }
static void w_blob(wctx *w, const char *p, size_t n) { w_u32(w, (uint32_t)n); w_bytes(w, p, n); }

static void save_cb(void *ctx, const char *k, size_t kl, void *v) {
    wctx *w = ctx;
    obj *o = v;
    if (o->expire && o->expire <= S.now) return;
    uint8_t t = (uint8_t)o->type;
    w_bytes(w, &t, 1);
    w_bytes(w, &o->expire, sizeof o->expire);
    w_blob(w, k, kl);
    if (o->type == T_STR) {
        w_blob(w, o->v.s.p, o->v.s.n);
    } else {
        w_u32(w, (uint32_t)o->v.l.len);
        for (lnode *x = o->v.l.head; x; x = x->next) w_blob(w, x->data, x->len);
    }
}

static int db_save(const char *path) {
    char tmp[PATH_MAX];
    if (snprintf(tmp, sizeof tmp, "%s.tmp", path) >= (int)sizeof tmp) return -1;
    FILE *f = fopen(tmp, "wb");
    if (!f) return -1;
    wctx w = { f, 0 };
    S.now = now_ms();
    w_bytes(&w, DUMP_MAGIC, strlen(DUMP_MAGIC));
    size_t cursor = 0;
    do { cursor = dict_scan(S.db, cursor, save_cb, &w); } while (cursor != 0);
    uint8_t end = 0xFF;
    w_bytes(&w, &end, 1);
    if (fflush(f) != 0) w.err = 1;
    if (!w.err && fsync(fileno(f)) != 0) w.err = 1;
    if (fclose(f) != 0) w.err = 1;
    if (w.err || rename(tmp, path) != 0) { unlink(tmp); return -1; }
    return 0;
}

static int r_exact(FILE *f, void *p, size_t n) { return n == 0 || fread(p, 1, n, f) == n; }

static char *r_blob(FILE *f, size_t *n) {
    uint32_t len;
    if (!r_exact(f, &len, sizeof len) || len > MAX_BULK) return NULL;
    char *p = xmalloc(len);
    if (!r_exact(f, p, len)) { free(p); return NULL; }
    *n = len;
    return p;
}

/* Returns the number of keys loaded, 0 if there is no file, -1 if corrupt. */
static long db_load(const char *path) {
    FILE *f = fopen(path, "rb");
    if (!f) return 0;
    char magic[sizeof DUMP_MAGIC - 1];
    long loaded = 0;
    if (!r_exact(f, magic, sizeof magic) || memcmp(magic, DUMP_MAGIC, sizeof magic) != 0) { fclose(f); return -1; }
    S.now = now_ms();
    for (;;) {
        uint8_t t;
        if (!r_exact(f, &t, 1)) goto corrupt;
        if (t == 0xFF) break;
        long long expire;
        size_t kl, vl;
        if ((t != T_STR && t != T_LIST) || !r_exact(f, &expire, sizeof expire)) goto corrupt;
        char *key = r_blob(f, &kl);
        if (!key) goto corrupt;
        obj *o = NULL;
        if (t == T_STR) {
            char *val = r_blob(f, &vl);
            if (!val) { free(key); goto corrupt; }
            o = obj_str(val, vl);
            free(val);
        } else {
            uint32_t cnt;
            o = obj_list();
            if (!r_exact(f, &cnt, sizeof cnt)) { obj_free(o); free(key); goto corrupt; }
            for (uint32_t i = 0; i < cnt; i++) {
                char *val = r_blob(f, &vl);
                if (!val) { obj_free(o); free(key); goto corrupt; }
                list_push(o, 0, val, vl);
                free(val);
            }
        }
        o->expire = expire;
        if (expire && expire <= S.now) {
            obj_free(o);
        } else {
            obj *old = dict_set(S.db, key, kl, o);
            if (old) obj_free(old);
            loaded++;
        }
        free(key);
    }
    fclose(f);
    return loaded;
corrupt:
    fclose(f);
    return -1;
}

static void cmd_save(void) {
    if (!S.dumpfile) { r_err("ERR no dump file configured (start with -f <file>)"); return; }
    if (db_save(S.dumpfile) == 0) r_simple("OK"); else r_err("ERR failed to write the dump file");
}

static void cmd_info(void) {
    char buf[512];
    int n = snprintf(buf, sizeof buf,
        "# Server\r\nquartz_version:" VERSION "\r\nuptime_in_seconds:%lld\r\n"
        "# Clients\r\nconnected_clients:%d\r\n"
        "# Stats\r\ntotal_connections_received:%llu\r\ntotal_commands_processed:%llu\r\n"
        "expired_keys:%llu\r\n# Keyspace\r\nkeys:%zu\r\n",
        (S.now - S.start_ms) / 1000, S.clients, S.total_conns, S.total_cmds, S.expired,
        dict_size(S.db));
    r_bulk(buf, (size_t)n);
}

static const cmd_t table[] = {
    {"ping", -1, cmd_ping},     {"echo", 2, cmd_echo},       {"quit", 1, cmd_quit},
    {"command", -1, cmd_command},
    {"set", -3, cmd_set},       {"get", 2, cmd_get},         {"mget", -2, cmd_mget},
    {"mset", -3, cmd_mset},     {"del", -2, cmd_del},        {"exists", -2, cmd_exists},
    {"incr", 2, cmd_incr},      {"decr", 2, cmd_decr},       {"incrby", 3, cmd_incrby},
    {"decrby", 3, cmd_decrby},  {"append", 3, cmd_append},   {"strlen", 2, cmd_strlen},
    {"expire", 3, cmd_expire},  {"pexpire", 3, cmd_pexpire}, {"ttl", 2, cmd_ttl},
    {"pttl", 2, cmd_pttl},      {"persist", 2, cmd_persist}, {"keys", 2, cmd_keys},
    {"type", 2, cmd_type},      {"dbsize", 1, cmd_dbsize},   {"flushall", 1, cmd_flushall},
    {"lpush", -3, cmd_lpush},   {"rpush", -3, cmd_rpush},    {"lpop", 2, cmd_lpop},
    {"rpop", 2, cmd_rpop},      {"llen", 2, cmd_llen},       {"lrange", 4, cmd_lrange},
    {"save", 1, cmd_save},      {"info", -1, cmd_info},
};

static void exec_command(void) {
    char name[32];
    arg_t a = argv_[0];
    const cmd_t *cmd = NULL;
    if (a.n < sizeof name) {
        for (size_t i = 0; i < a.n; i++) name[i] = (char)tolower((unsigned char)a.p[i]);
        cmd = dict_get(S.cmds, name, a.n);
    }
    if (!cmd) {
        r_errf("ERR unknown command '%.*s'", (int)(a.n < 64 ? a.n : 64), a.p);
        return;
    }
    if ((cmd->arity > 0 && argc_ != cmd->arity) || (cmd->arity < 0 && argc_ < -cmd->arity)) {
        r_errf("ERR wrong number of arguments for '%s' command", cmd->name);
        return;
    }
    S.total_cmds++;
    cmd->fn();
}

/* ───────────────────────────── Protocol parser ──────────────────────── */

/* Parses a decimal in [buf, end). Returns -1 on garbage. */
static long long parse_len(const char *buf, const char *end) {
    arg_t a = { (char *)buf, (size_t)(end - buf) };
    long long v;
    return parse_ll(a, &v) ? v : -1;
}

/* Returns 1 = command parsed, 0 = need more bytes, -1 = protocol error. */
static int parse_command(char *buf, size_t avail, int *argc, size_t *used, const char **err) {
    if (avail == 0) return 0;

    if (buf[0] == '*') {
        char *eol = memchr(buf, '\n', avail);
        if (!eol) {
            if (avail > 64) { *err = "Protocol error: too big mbulk count string"; return -1; }
            return 0;
        }
        if (eol == buf || eol[-1] != '\r') { *err = "Protocol error: expected CRLF"; return -1; }
        long long n = parse_len(buf + 1, eol - 1);
        if (n < 0 || n > MAX_ARGS) { *err = "Protocol error: invalid multibulk length"; return -1; }
        size_t pos = (size_t)(eol - buf) + 1;
        for (long long i = 0; i < n; i++) {
            if (pos >= avail) return 0;
            if (buf[pos] != '$') { *err = "Protocol error: expected '$'"; return -1; }
            char *e2 = memchr(buf + pos, '\n', avail - pos);
            if (!e2) {
                if (avail - pos > 64) { *err = "Protocol error: too big bulk count string"; return -1; }
                return 0;
            }
            if (e2[-1] != '\r') { *err = "Protocol error: expected CRLF"; return -1; }
            long long len = parse_len(buf + pos + 1, e2 - 1);
            if (len < 0 || len > MAX_BULK) { *err = "Protocol error: invalid bulk length"; return -1; }
            pos = (size_t)(e2 - buf) + 1;
            if (pos + (size_t)len + 2 > MAX_COMMAND) { *err = "Protocol error: command too large"; return -1; }
            if (avail - pos < (size_t)len + 2) return 0;
            if (buf[pos + (size_t)len] != '\r' || buf[pos + (size_t)len + 1] != '\n') {
                *err = "Protocol error: bulk string not terminated";
                return -1;
            }
            argv_[i].p = buf + pos;
            argv_[i].n = (size_t)len;
            pos += (size_t)len + 2;
        }
        *argc = (int)n;
        *used = pos;
        return 1;
    }

    /* Inline command (telnet / nc friendly): whitespace separated, "quoted" args. */
    char *eol = memchr(buf, '\n', avail);
    if (!eol) {
        if (avail > MAX_INLINE) { *err = "Protocol error: too big inline request"; return -1; }
        return 0;
    }
    char *end = eol;
    if (end > buf && end[-1] == '\r') end--;
    char *p = buf;
    int n = 0;
    while (p < end) {
        while (p < end && isspace((unsigned char)*p)) p++;
        if (p >= end) break;
        if (n >= MAX_ARGS) { *err = "Protocol error: too many arguments"; return -1; }
        if (*p == '"') {
            char *w = ++p, *start = p;
            while (p < end && *p != '"') {
                if (*p == '\\' && p + 1 < end) {
                    p++;
                    *w++ = *p == 'n' ? '\n' : *p == 't' ? '\t' : *p == 'r' ? '\r' : *p;
                    p++;
                } else {
                    *w++ = *p++;
                }
            }
            if (p >= end) { *err = "Protocol error: unbalanced quotes in request"; return -1; }
            p++;
            argv_[n].p = start;
            argv_[n].n = (size_t)(w - start);
        } else {
            char *start = p;
            while (p < end && !isspace((unsigned char)*p)) p++;
            argv_[n].p = start;
            argv_[n].n = (size_t)(p - start);
        }
        n++;
    }
    *argc = n;
    *used = (size_t)(eol - buf) + 1;
    return 1;
}

/* ───────────────────────────── Connections ──────────────────────────── */

static void conn_close(conn *c) {
    if (c->prev) c->prev->next = c->next; else S.conns = c->next;
    if (c->next) c->next->prev = c->prev;
    epoll_ctl(S.ep, EPOLL_CTL_DEL, c->fd, NULL);
    close(c->fd);
    free(c->in);
    free(c->out);
    free(c);
    S.clients--;
}

static void conn_set_events(conn *c, int want_write) {
    struct epoll_event ev = { .events = EPOLLIN | (want_write ? EPOLLOUT : 0), .data.ptr = c };
    epoll_ctl(S.ep, EPOLL_CTL_MOD, c->fd, &ev);
    c->want_write = want_write;
}

/* Returns -1 if the connection should be closed. */
static int conn_flush(conn *c) {
    while (c->out_pos < c->out_len) {
        ssize_t n = write(c->fd, c->out + c->out_pos, c->out_len - c->out_pos);
        if (n < 0) {
            if (errno == EINTR) continue;
            if (errno == EAGAIN || errno == EWOULDBLOCK) break;
            return -1;
        }
        c->out_pos += (size_t)n;
    }
    if (c->out_pos == c->out_len) {
        c->out_pos = c->out_len = 0;
        if (c->out_cap > SHRINK_ABOVE) { free(c->out); c->out = NULL; c->out_cap = 0; }
        if (c->want_write) conn_set_events(c, 0);
        return c->closing ? -1 : 0;
    }
    if (!c->want_write) conn_set_events(c, 1);
    return 0;
}

static void process_input(conn *c) {
    S.now = now_ms();
    cur = c;
    size_t off = 0;
    while (!c->closing && off < c->in_len) {
        int argc = 0;
        size_t used = 0;
        const char *err = NULL;
        int r = parse_command(c->in + off, c->in_len - off, &argc, &used, &err);
        if (r == 0) break;
        if (r < 0) {
            r_errf("ERR %s", err);
            c->closing = 1;
            break;
        }
        off += used;
        if (argc > 0) {
            argc_ = argc;
            exec_command();
        }
        if (c->out_len - c->out_pos > MAX_OUT) c->closing = 1;
    }
    if (c->closing) {
        c->in_len = 0;
    } else if (off > 0) {
        memmove(c->in, c->in + off, c->in_len - off);
        c->in_len -= off;
    }
    if (c->in_len == 0 && c->in_cap > SHRINK_ABOVE) { free(c->in); c->in = NULL; c->in_cap = 0; }
    cur = NULL;
}

static int conn_read(conn *c) {
    if (c->in_cap - c->in_len < READ_CHUNK) {
        size_t cap = c->in_cap ? c->in_cap : 4096;
        while (cap - c->in_len < READ_CHUNK) cap *= 2;
        c->in = xrealloc(c->in, cap);
        c->in_cap = cap;
    }
    ssize_t n = read(c->fd, c->in + c->in_len, c->in_cap - c->in_len);
    if (n == 0) return -1;
    if (n < 0) return (errno == EAGAIN || errno == EINTR || errno == EWOULDBLOCK) ? 0 : -1;
    c->in_len += (size_t)n;
    process_input(c);
    return conn_flush(c);
}

static void accept_clients(void) {
    for (;;) {
        int fd = accept4(S.lfd, NULL, NULL, SOCK_NONBLOCK | SOCK_CLOEXEC);
        if (fd < 0) return; /* EAGAIN (drained) or a transient error */
        if (S.clients >= MAX_CLIENTS) {
            static const char msg[] = "-ERR max number of clients reached\r\n";
            ssize_t ignored = write(fd, msg, sizeof msg - 1);
            (void)ignored;
            close(fd);
            continue;
        }
        int one = 1;
        setsockopt(fd, IPPROTO_TCP, TCP_NODELAY, &one, sizeof one);
        conn *c = xcalloc(1, sizeof *c);
        c->fd = fd;
        struct epoll_event ev = { .events = EPOLLIN, .data.ptr = c };
        if (epoll_ctl(S.ep, EPOLL_CTL_ADD, fd, &ev) < 0) { close(fd); free(c); continue; }
        c->next = S.conns;
        if (S.conns) S.conns->prev = c;
        S.conns = c;
        S.clients++;
        S.total_conns++;
    }
}

/* Active expiry: examine a few buckets per tick so dead keys do not pile up. */
static void expire_cb(void *ctx, const char *k, size_t kl, void *v) {
    (void)ctx;
    obj *o = v;
    if (o->expire && o->expire <= S.now) {
        dict_del(S.db, k, kl);
        obj_free(o);
        S.expired++;
    }
}

static void cron(void) {
    S.now = now_ms();
    for (int i = 0; i < 64; i++) S.sweep_cursor = dict_scan(S.db, S.sweep_cursor, expire_cb, NULL);
}

static void on_signal(int sig) { (void)sig; g_stop = 1; }

static void usage(const char *prog) {
    fprintf(stderr, "usage: %s [-b address] [-p port] [-f dumpfile]\n"
                    "  -b  bind address   (default 127.0.0.1)\n"
                    "  -p  port           (default 7379, 0 = pick a free port)\n"
                    "  -f  snapshot file  (loaded at start, saved on SAVE and on shutdown)\n", prog);
}

int main(int argc, char **argv) {
    const char *bind_addr = "127.0.0.1";
    int port = 7379;
    for (int i = 1; i < argc; i++) {
        if (!strcmp(argv[i], "-b") && i + 1 < argc) bind_addr = argv[++i];
        else if (!strcmp(argv[i], "-p") && i + 1 < argc) port = atoi(argv[++i]);
        else if (!strcmp(argv[i], "-f") && i + 1 < argc) S.dumpfile = argv[++i];
        else { usage(argv[0]); return 64; }
    }

    setvbuf(stdout, NULL, _IOLBF, 0);
    S.db = dict_new();
    S.cmds = dict_new();
    for (size_t i = 0; i < sizeof table / sizeof table[0]; i++)
        dict_set(S.cmds, table[i].name, strlen(table[i].name), (void *)&table[i]);
    S.start_ms = S.now = now_ms();

    if (S.dumpfile) {
        long n = db_load(S.dumpfile);
        if (n < 0) { fprintf(stderr, "quartz: %s is corrupt, refusing to start\n", S.dumpfile); return 1; }
        if (n > 0) printf("quartz: loaded %ld keys from %s\n", n, S.dumpfile);
    }

    struct sigaction sa = { .sa_handler = on_signal };
    sigaction(SIGINT, &sa, NULL);
    sigaction(SIGTERM, &sa, NULL);
    signal(SIGPIPE, SIG_IGN);

    S.lfd = socket(AF_INET, SOCK_STREAM | SOCK_NONBLOCK | SOCK_CLOEXEC, 0);
    int one = 1;
    setsockopt(S.lfd, SOL_SOCKET, SO_REUSEADDR, &one, sizeof one);
    struct sockaddr_in addr = { .sin_family = AF_INET, .sin_port = htons((uint16_t)port) };
    if (inet_pton(AF_INET, bind_addr, &addr.sin_addr) != 1) { fprintf(stderr, "quartz: bad address %s\n", bind_addr); return 1; }
    if (bind(S.lfd, (struct sockaddr *)&addr, sizeof addr) < 0 || listen(S.lfd, 511) < 0) {
        perror("quartz: bind/listen");
        return 1;
    }
    socklen_t alen = sizeof addr;
    getsockname(S.lfd, (struct sockaddr *)&addr, &alen);

    S.ep = epoll_create1(EPOLL_CLOEXEC);
    struct epoll_event lev = { .events = EPOLLIN, .data.ptr = NULL };
    epoll_ctl(S.ep, EPOLL_CTL_ADD, S.lfd, &lev);

    printf("quartz %s listening on %s:%d\n", VERSION, bind_addr, ntohs(addr.sin_port));

    struct epoll_event evs[128];
    long long last_cron = 0;
    while (!g_stop) {
        int n = epoll_wait(S.ep, evs, 128, 100);
        for (int i = 0; i < n; i++) {
            conn *c = evs[i].data.ptr;
            uint32_t e = evs[i].events;
            if (!c) { accept_clients(); continue; }
            if (e & EPOLLIN) {
                if (conn_read(c) < 0) { conn_close(c); continue; }
            } else if (e & (EPOLLERR | EPOLLHUP)) {
                conn_close(c);
                continue;
            }
            if (e & EPOLLOUT) {
                if (conn_flush(c) < 0) { conn_close(c); continue; }
            }
        }
        long long t = now_ms();
        if (t - last_cron >= 100) { cron(); last_cron = t; }
    }

    printf("quartz: shutting down\n");
    while (S.conns) conn_close(S.conns);
    if (S.dumpfile) {
        if (db_save(S.dumpfile) == 0) printf("quartz: saved %zu keys to %s\n", dict_size(S.db), S.dumpfile);
        else fprintf(stderr, "quartz: FAILED to save %s\n", S.dumpfile);
    }
    return 0;
}
