#define _GNU_SOURCE
#include <stdio.h>
#include <stdlib.h>
#include <stdint.h>
#include <string.h>
#include <math.h>
#include <time.h>
#include <unistd.h>
#include <pthread.h>
#include <sys/stat.h>
#include <zstd.h>
#include "format.h"

#define CHUNK_ROWS       1048576u  /* 1M rows per streaming chunk (~80 MB raw bodies) */
#define NUM_RARE_SHARDS  64u       /* Bounded-RAM posting spill shards for 1B scale */
#define RARE_SPILL_LIMIT 4194304u  /* 4M postings (~48 MB) buffer before flush */
#define MAX_THREADS      16

static int g_nthreads = 4;

/* ---- Utilities ---- */
static void die(const char *msg) {
    fprintf(stderr, "csearch_load error: %s\n", msg);
    exit(1);
}

static void *xmalloc(size_t n) {
    void *p = malloc(n ? n : 1);
    if (!p) die("out of memory");
    return p;
}

static void *xcalloc(size_t nm, size_t sz) {
    void *p = calloc(nm ? nm : 1, sz ? sz : 1);
    if (!p) die("out of memory");
    return p;
}

static void *xrealloc(void *ptr, size_t n) {
    void *p = realloc(ptr, n ? n : 1);
    if (!p) die("out of memory");
    return p;
}

static void read_exact(FILE *f, void *buf, size_t n) {
    if (n == 0) return;
    if (fread(buf, 1, n, f) != n) die("unexpected EOF on stdin/run");
}

static void write_exact(FILE *f, const void *buf, size_t n) {
    if (n == 0) return;
    if (fwrite(buf, 1, n, f) != n) die("write failed");
}

static double now_sec(void) {
    struct timespec ts;
    clock_gettime(CLOCK_MONOTONIC, &ts);
    return (double)ts.tv_sec + (double)ts.tv_nsec * 1e-9;
}

typedef struct {
    uint8_t *data;
    size_t len, cap;
} ByteBuf;

static void bb_reserve(ByteBuf *b, size_t extra) {
    if (b->len + extra <= b->cap) return;
    size_t nc = b->cap ? b->cap * 2 : 4096;
    while (nc < b->len + extra) nc *= 2;
    b->data = xrealloc(b->data, nc);
    b->cap = nc;
}

static void bb_append(ByteBuf *b, const void *src, size_t n) {
    if (!n) return;
    bb_reserve(b, n);
    memcpy(b->data + b->len, src, n);
    b->len += n;
}

static inline void bb_put_uvarint(ByteBuf *b, uint64_t v) {
    bb_reserve(b, 10);
    while (v >= 0x80) {
        b->data[b->len++] = (uint8_t)((v & 0x7F) | 0x80);
        v >>= 7;
    }
    b->data[b->len++] = (uint8_t)v;
}

/* ---- Generic String Intern Table (64-bit blob offsets for 1B+ scale!) ---- */
typedef struct {
    uint64_t off;
    uint64_t hash;
    uint64_t extra1; /* doc_freq (64-bit for 1B scale!) or token_tpl_id */
    uint32_t len;
    uint32_t extra2; /* seen_doc or var_count */
} StrEntry;

typedef struct {
    ByteBuf blob;
    StrEntry *entries;
    uint32_t count, cap;
    uint32_t *slots;
    uint32_t slot_mask;
} StrTable;

static void st_init(StrTable *t, uint32_t init_slots) {
    memset(t, 0, sizeof(*t));
    t->slots = xmalloc(init_slots * sizeof(uint32_t));
    memset(t->slots, 0xFF, init_slots * sizeof(uint32_t));
    t->slot_mask = init_slots - 1;
}

static void st_rehash(StrTable *t) {
    size_t nn = ((size_t)t->slot_mask + 1u) * 2u;
    uint32_t *ns = xmalloc(nn * sizeof(uint32_t));
    memset(ns, 0xFF, nn * sizeof(uint32_t));
    uint32_t mask = (uint32_t)(nn - 1u);
    for (uint32_t i = 0; i < t->count; i++) {
        uint32_t idx = (uint32_t)t->entries[i].hash & mask;
        while (ns[idx] != 0xFFFFFFFFu) idx = (idx + 1) & mask;
        ns[idx] = i;
    }
    free(t->slots);
    t->slots = ns;
    t->slot_mask = mask;
}

static uint32_t st_lookup(const StrTable *t, const char *s, uint32_t len) {
    uint64_t h = fnv1a_64(s, len);
    uint32_t idx = (uint32_t)h & t->slot_mask;
    while (t->slots[idx] != 0xFFFFFFFFu) {
        uint32_t id = t->slots[idx];
        const StrEntry *e = &t->entries[id];
        if (e->hash == h && e->len == len &&
            (len == 0 || memcmp(t->blob.data + e->off, s, len) == 0)) return id;
        idx = (idx + 1) & t->slot_mask;
    }
    return 0xFFFFFFFFu;
}

static uint32_t st_intern(StrTable *t, const char *s, uint32_t len, int *is_new) {
    uint64_t h = fnv1a_64(s, len);
    if ((uint64_t)(t->count + 1) * 10 >= (uint64_t)(t->slot_mask + 1) * 7) st_rehash(t);
    uint32_t idx = (uint32_t)h & t->slot_mask;
    while (t->slots[idx] != 0xFFFFFFFFu) {
        uint32_t id = t->slots[idx];
        StrEntry *e = &t->entries[id];
        if (e->hash == h && e->len == len &&
            (len == 0 || memcmp(t->blob.data + e->off, s, len) == 0)) {
            if (is_new) *is_new = 0;
            return id;
        }
        idx = (idx + 1) & t->slot_mask;
    }
    if (t->count == t->cap) {
        t->cap = t->cap ? t->cap * 2 : 1024;
        t->entries = xrealloc(t->entries, (size_t)t->cap * sizeof(StrEntry));
    }
    uint32_t id = t->count++;
    uint64_t off = (uint64_t)t->blob.len;
    bb_append(&t->blob, s, len);
    uint8_t nul = 0;
    bb_append(&t->blob, &nul, 1);
    t->entries[id] = (StrEntry){ off, h, 0, len, 0xFFFFFFFFu };
    t->slots[idx] = id;
    if (is_new) *is_new = 1;
    return id;
}

/* ---- Compact 16-Byte Binary TraceId Intern Table (2.5x less RAM at 1B!) ---- */
typedef struct {
    uint64_t hi, lo;
} TraceKey;

typedef struct {
    TraceKey *keys;
    uint32_t count, cap;
    uint32_t *slots;
    uint32_t slot_mask;
} TraceTable;

static void tt_init(TraceTable *t, uint32_t init_slots) {
    memset(t, 0, sizeof(*t));
    t->slots = xmalloc(init_slots * sizeof(uint32_t));
    memset(t->slots, 0xFF, init_slots * sizeof(uint32_t));
    t->slot_mask = init_slots - 1;
}

static inline uint64_t tk_hash(TraceKey k) {
    uint64_t h = k.hi ^ (k.lo * 0x9E3779B97F4A7C15ULL);
    h ^= h >> 30;
    h *= 0xBF58476D1CE4E5B9ULL;
    h ^= h >> 27;
    return h;
}

static inline int hex_nibble(char c) {
    if (c >= '0' && c <= '9') return c - '0';
    if (c >= 'a' && c <= 'f') return c - 'a' + 10;
    if (c >= 'A' && c <= 'F') return c - 'A' + 10;
    return -1;
}

static TraceKey parse_trace_key(const char *s, uint32_t len) {
    if (len == 32) {
        uint64_t hi = 0, lo = 0;
        int ok = 1;
        for (int i = 0; i < 16; i++) {
            int n = hex_nibble(s[i]);
            if (n < 0) { ok = 0; break; }
            hi = (hi << 4) | (uint64_t)n;
        }
        if (ok) {
            for (int i = 16; i < 32; i++) {
                int n = hex_nibble(s[i]);
                if (n < 0) { ok = 0; break; }
                lo = (lo << 4) | (uint64_t)n;
            }
            if (ok) return (TraceKey){ hi, lo };
        }
    }
    /* Fallback 128-bit hash for non-standard TraceIds */
    uint64_t h1 = fnv1a_64(s, len);
    uint64_t h2 = fnv1a_64(s, len) ^ ((uint64_t)len * 0x517CC1B727220A95ULL);
    return (TraceKey){ h1, h2 };
}

static void tt_rehash(TraceTable *t) {
    size_t nn = ((size_t)t->slot_mask + 1u) * 2u;
    uint32_t *ns = xmalloc(nn * sizeof(uint32_t));
    memset(ns, 0xFF, nn * sizeof(uint32_t));
    uint32_t mask = (uint32_t)(nn - 1u);
    for (uint32_t i = 0; i < t->count; i++) {
        uint32_t idx = (uint32_t)tk_hash(t->keys[i]) & mask;
        while (ns[idx] != 0xFFFFFFFFu) idx = (idx + 1) & mask;
        ns[idx] = i;
    }
    free(t->slots);
    t->slots = ns;
    t->slot_mask = mask;
}

static uint32_t tt_intern(TraceTable *t, const char *s, uint32_t len) {
    TraceKey k = parse_trace_key(s, len);
    if ((uint64_t)(t->count + 1) * 10 >= (uint64_t)(t->slot_mask + 1) * 7) tt_rehash(t);
    uint32_t idx = (uint32_t)tk_hash(k) & t->slot_mask;
    while (t->slots[idx] != 0xFFFFFFFFu) {
        uint32_t id = t->slots[idx];
        if (t->keys[id].hi == k.hi && t->keys[id].lo == k.lo) return id;
        idx = (idx + 1) & t->slot_mask;
    }
    if (t->count == t->cap) {
        t->cap = t->cap ? t->cap * 2 : 65536;
        t->keys = xrealloc(t->keys, (size_t)t->cap * sizeof(TraceKey));
    }
    uint32_t id = t->count++;
    t->keys[id] = k;
    t->slots[idx] = id;
    return id;
}

/* ---- Sequence Intern Table (uint32_t arrays for Token-Templates) ---- */
typedef struct {
    uint32_t off;
    uint32_t len;
    uint64_t hash;
    uint64_t doc_count;
    uint32_t first_block;
    uint32_t last_block;
    uint16_t var_count;
} SeqEntry;

typedef struct {
    uint32_t *pool;
    size_t pool_len, pool_cap;
    SeqEntry *entries;
    uint32_t count, cap;
    uint32_t *slots;
    uint32_t slot_mask;
} SeqTable;

static void sq_init(SeqTable *t, uint32_t init_slots) {
    memset(t, 0, sizeof(*t));
    t->slots = xmalloc(init_slots * sizeof(uint32_t));
    memset(t->slots, 0xFF, init_slots * sizeof(uint32_t));
    t->slot_mask = init_slots - 1;
}

static void sq_rehash(SeqTable *t) {
    uint32_t nn = (t->slot_mask + 1) * 2;
    uint32_t *ns = xmalloc(nn * sizeof(uint32_t));
    memset(ns, 0xFF, nn * sizeof(uint32_t));
    uint32_t mask = nn - 1;
    for (uint32_t i = 0; i < t->count; i++) {
        uint32_t idx = (uint32_t)t->entries[i].hash & mask;
        while (ns[idx] != 0xFFFFFFFFu) idx = (idx + 1) & mask;
        ns[idx] = i;
    }
    free(t->slots);
    t->slots = ns;
    t->slot_mask = mask;
}

static uint32_t sq_lookup(const SeqTable *t, const uint32_t *seq, uint32_t len) {
    uint64_t h = fnv1a_64(seq, (size_t)len * sizeof(uint32_t));
    uint32_t idx = (uint32_t)h & t->slot_mask;
    while (t->slots[idx] != 0xFFFFFFFFu) {
        uint32_t id = t->slots[idx];
        const SeqEntry *e = &t->entries[id];
        if (e->hash == h && e->len == len &&
            (len == 0 || memcmp(t->pool + e->off, seq, (size_t)len * sizeof(uint32_t)) == 0)) return id;
        idx = (idx + 1) & t->slot_mask;
    }
    return 0xFFFFFFFFu;
}

static uint32_t sq_intern(SeqTable *t, const uint32_t *seq, uint32_t len, int *is_new) {
    uint64_t h = fnv1a_64(seq, (size_t)len * sizeof(uint32_t));
    if ((uint64_t)(t->count + 1) * 10 >= (uint64_t)(t->slot_mask + 1) * 7) sq_rehash(t);
    uint32_t idx = (uint32_t)h & t->slot_mask;
    while (t->slots[idx] != 0xFFFFFFFFu) {
        uint32_t id = t->slots[idx];
        SeqEntry *e = &t->entries[id];
        if (e->hash == h && e->len == len &&
            (len == 0 || memcmp(t->pool + e->off, seq, (size_t)len * sizeof(uint32_t)) == 0)) {
            if (is_new) *is_new = 0;
            return id;
        }
        idx = (idx + 1) & t->slot_mask;
    }
    if (t->count == t->cap) {
        t->cap = t->cap ? t->cap * 2 : 1024;
        t->entries = xrealloc(t->entries, t->cap * sizeof(SeqEntry));
    }
    if (t->pool_len + len > t->pool_cap) {
        size_t nc = t->pool_cap ? t->pool_cap * 2 : 16384;
        while (nc < t->pool_len + len) nc *= 2;
        t->pool = xrealloc(t->pool, nc * sizeof(uint32_t));
        t->pool_cap = nc;
    }
    uint32_t id = t->count++;
    uint32_t off = (uint32_t)t->pool_len;
    if (len) memcpy(t->pool + off, seq, (size_t)len * sizeof(uint32_t));
    t->pool_len += len;
    uint16_t vc = 0;
    for (uint32_t i = 0; i < len; i++) if (seq[i] == VAR_TOK_ID) vc++;
    t->entries[id] = (SeqEntry){ off, len, h, 0, 0xFFFFFFFFu, 0, vc };
    t->slots[idx] = id;
    if (is_new) *is_new = 1;
    return id;
}

/* ---- Chunk Row Representation (freed after every chunk!) ---- */
typedef struct {
    int64_t  ts;
    uint32_t trace_idx;
    uint64_t body_off;
    uint32_t body_len;
    uint16_t scope_id;
    uint8_t  svc_id;
    uint8_t  sev_id;
    uint8_t  sev_num;
} ChunkRow;

static ChunkRow *g_chunk_rows = NULL;
static int cmp_chunk_desc(const void *a, const void *b) {
    uint32_t ia = *(const uint32_t *)a, ib = *(const uint32_t *)b;
    int64_t ta = g_chunk_rows[ia].ts, tb = g_chunk_rows[ib].ts;
    if (ta > tb) return -1;
    if (ta < tb) return 1;
    return (ia < ib) ? -1 : (ia > ib);
}

typedef struct {
    uint32_t byte_start, byte_end, lower_off, lower_len;
} TokSpan;

static uint32_t tokenize_body(const uint8_t *s, uint32_t len,
                              TokSpan **spans_out, uint32_t *spans_cap,
                              char **lbuf_out, size_t *lbuf_cap) {
    uint32_t n = 0;
    size_t lpos = 0, i = 0;
    while (i < len) {
        size_t adv = 1;
        char c = sb_alnum_step(s, len, i, &adv);
        if (!c) { i += adv; continue; }
        if (n == *spans_cap) {
            *spans_cap = *spans_cap ? (*spans_cap) * 2 : 256;
            *spans_out = xrealloc(*spans_out, (*spans_cap) * sizeof(TokSpan));
        }
        uint32_t bs = (uint32_t)i, lo = (uint32_t)lpos;
        while (i < len) {
            c = sb_alnum_step(s, len, i, &adv);
            if (!c) break;
            if (lpos + 2 >= *lbuf_cap) {
                *lbuf_cap = *lbuf_cap ? (*lbuf_cap) * 2 : 4096;
                *lbuf_out = xrealloc(*lbuf_out, *lbuf_cap);
            }
            (*lbuf_out)[lpos++] = c;
            i += adv;
        }
        (*spans_out)[n++] = (TokSpan){ bs, (uint32_t)i, lo, (uint32_t)(lpos - lo) };
    }
    return n;
}

static int is_pure_alpha(const char *s, uint32_t len) {
    if (len == 0) return 0;
    for (uint32_t i = 0; i < len; i++) if (s[i] < 'a' || s[i] > 'z') return 0;
    return 1;
}

/* ---- Frozen Slot-Promotion Model (learned on Chunk 0) ---- */
typedef struct {
    uint32_t vals[5];
    uint8_t  nvals;
} SlotTrack;

typedef struct {
    uint64_t key;       /* ((uint64_t)prev_core << 32) | next_core */
    uint32_t val_id;    /* promo_val_st id */
    uint32_t count;
    uint8_t  nvals;
} CtxTrackEntry;

typedef struct {
    CtxTrackEntry *slots;
    uint32_t mask;
    uint32_t count;
} CtxPromoMap;

static inline uint64_t ctx_hash64(uint64_t k) {
    k ^= k >> 30;
    k *= 0xBF58476D1CE4E5B9ULL;
    k ^= k >> 27;
    return k;
}

static void ctx_init(CtxPromoMap *cm, uint32_t init_cap) {
    cm->slots = xcalloc(init_cap, sizeof(CtxTrackEntry));
    for (uint32_t i = 0; i < init_cap; i++) cm->slots[i].key = UINT64_MAX;
    cm->mask = init_cap - 1;
    cm->count = 0;
}

static void ctx_rehash(CtxPromoMap *cm) {
    uint32_t nn = (cm->mask + 1) * 2;
    CtxTrackEntry *ns = xcalloc(nn, sizeof(CtxTrackEntry));
    for (uint32_t i = 0; i < nn; i++) ns[i].key = UINT64_MAX;
    uint32_t nm = nn - 1;
    for (uint32_t i = 0; i <= cm->mask; i++) {
        if (cm->slots[i].key == UINT64_MAX) continue;
        uint32_t idx = (uint32_t)ctx_hash64(cm->slots[i].key) & nm;
        while (ns[idx].key != UINT64_MAX) idx = (idx + 1) & nm;
        ns[idx] = cm->slots[i];
    }
    free(cm->slots);
    cm->slots = ns;
    cm->mask = nm;
}

static void ctx_observe(CtxPromoMap *cm, uint32_t prev_a, uint32_t next_a, uint32_t raw_tid) {
    uint64_t key = ((uint64_t)prev_a << 32) | (uint64_t)next_a;
    if ((uint64_t)(cm->count + 1) * 10 >= (uint64_t)(cm->mask + 1) * 7) ctx_rehash(cm);
    uint32_t idx = (uint32_t)ctx_hash64(key) & cm->mask;
    while (cm->slots[idx].key != UINT64_MAX) {
        if (cm->slots[idx].key == key) {
            cm->slots[idx].count++;
            if (cm->slots[idx].nvals == 1 && cm->slots[idx].val_id != raw_tid) {
                cm->slots[idx].nvals = 2;
            }
            return;
        }
        idx = (idx + 1) & cm->mask;
    }
    cm->slots[idx] = (CtxTrackEntry){ key, raw_tid, 1, 1 };
    cm->count++;
}

static inline uint32_t ctx_lookup(const CtxPromoMap *cm, uint32_t prev_a, uint32_t next_a) {
    if (!cm->slots) return 0xFFFFFFFFu;
    uint64_t key = ((uint64_t)prev_a << 32) | (uint64_t)next_a;
    uint32_t idx = (uint32_t)ctx_hash64(key) & cm->mask;
    while (cm->slots[idx].key != UINT64_MAX) {
        if (cm->slots[idx].key == key) return cm->slots[idx].val_id;
        idx = (idx + 1) & cm->mask;
    }
    return 0xFFFFFFFFu;
}

typedef struct {
    StrTable core_alpha_st;  /* frozen pure-alpha core tokens */
    StrTable promo_val_st;   /* frozen constant-slot literal values */
    SeqTable draft_sq;       /* frozen draft pure-alpha templates from sample */
    uint32_t **draft_promo;  /* draft_promo[did][k] = promo_val_st id, or 0xFFFFFFFFu if var */
    CtxPromoMap ctx_promo;   /* generic (prev_core_alpha, next_core_alpha) -> promo_val_st id */
} TemplateModel;

/* ---- Encoded Record written to Sorted Run Files (ZSTD-compressed stream) ---- */
typedef struct {
    int64_t  ts;
    uint32_t trace_idx;
    uint32_t text_tpl_id;
    uint16_t scope_id;
    uint8_t  svc_id;
    uint8_t  sev_id;
    uint8_t  sev_num;
    uint8_t  _pad;
    uint32_t vars_len;
    uint16_t num_rare_toks;
    uint16_t _pad2;
} RunRecHdr;

/* Parallel per-chunk tokenization & template-building worker! */
typedef struct {
    const ChunkRow *rows;
    const uint8_t  *bodies;
    const uint32_t *order;
    uint32_t start, end;
    const TemplateModel *model;
    /* Thread-local outputs for slice [start, end): */
    ByteBuf out_txt;     /* concatenated text-template strings */
    uint32_t *txt_off;   /* offsets per row in slice */
    uint32_t *txt_len;
    ByteBuf out_vars;    /* concatenated vars_blob per row */
    uint32_t *var_off;
    uint32_t *var_len;
    ByteBuf out_toks;    /* packed per-row: u16 ntok, then for each: u8 is_var, u16 len, bytes (if !is_var or is_var) */
    uint64_t *tok_off;
    uint64_t total_tokens;
} EncodeTask;

static void *encode_worker(void *arg) {
    EncodeTask *t = (EncodeTask *)arg;
    uint32_t n = t->end - t->start;
    t->txt_off = xmalloc(n * sizeof(uint32_t));
    t->txt_len = xmalloc(n * sizeof(uint32_t));
    t->var_off = xmalloc(n * sizeof(uint32_t));
    t->var_len = xmalloc(n * sizeof(uint32_t));
    t->tok_off = xmalloc(n * sizeof(uint64_t));

    TokSpan *spans = NULL; uint32_t spans_cap = 0;
    char *lbuf = NULL; size_t lbuf_cap = 0;
    uint32_t *dseq = NULL; uint32_t dseq_cap = 0;
    uint64_t tok_sum = 0;

    for (uint32_t idx = 0; idx < n; idx++) {
        const ChunkRow *r = &t->rows[t->order[t->start + idx]];
        const uint8_t *bbytes = t->bodies + r->body_off;
        uint32_t nt = tokenize_body(bbytes, r->body_len, &spans, &spans_cap, &lbuf, &lbuf_cap);
        tok_sum += nt;
        if (nt > dseq_cap) { dseq_cap = nt + 64; dseq = xrealloc(dseq, dseq_cap * sizeof(uint32_t)); }
        for (uint32_t k = 0; k < nt; k++) {
            uint32_t aid = st_lookup(&t->model->core_alpha_st, lbuf + spans[k].lower_off, spans[k].lower_len);
            dseq[k] = (aid != 0xFFFFFFFFu) ? aid : VAR_TOK_ID;
        }
        uint32_t did = sq_lookup(&t->model->draft_sq, dseq, nt);
        const uint32_t *promo = (did != 0xFFFFFFFFu) ? t->model->draft_promo[did] : NULL;

        t->txt_off[idx] = (uint32_t)t->out_txt.len;
        t->var_off[idx] = (uint32_t)t->out_vars.len;
        t->tok_off[idx] = (uint64_t)t->out_toks.len;

        uint16_t nt16 = (uint16_t)(nt > 65535 ? 65535 : nt);
        bb_append(&t->out_toks, &nt16, 2);

        uint32_t prev_end = 0;
        for (uint32_t k = 0; k < nt16; k++) {
            for (uint32_t p = prev_end; p < spans[k].byte_start; p++) {
                uint8_t ch = bbytes[p];
                bb_append(&t->out_txt, &ch, 1);
                if (ch == 0x01) bb_append(&t->out_txt, &ch, 1);
            }
            int kept = (dseq[k] != VAR_TOK_ID);
            if (!kept && promo && promo[k] != 0xFFFFFFFFu) {
                const StrEntry *pe = &t->model->promo_val_st.entries[promo[k]];
                if (pe->len == spans[k].lower_len &&
                    memcmp(t->model->promo_val_st.blob.data + pe->off, lbuf + spans[k].lower_off, pe->len) == 0) {
                    kept = 1;
                }
            }
            if (!kept && k > 0 && k + 1 < nt16 &&
                dseq[k - 1] != VAR_TOK_ID && dseq[k + 1] != VAR_TOK_ID) {
                uint32_t cpid = ctx_lookup(&t->model->ctx_promo, dseq[k - 1], dseq[k + 1]);
                if (cpid != 0xFFFFFFFFu) {
                    const StrEntry *pe = &t->model->promo_val_st.entries[cpid];
                    if (pe->len == spans[k].lower_len &&
                        memcmp(t->model->promo_val_st.blob.data + pe->off, lbuf + spans[k].lower_off, pe->len) == 0) {
                        kept = 1;
                    }
                }
            }
            uint8_t flag = kept ? 0 : 1;
            uint16_t llen = (uint16_t)(spans[k].lower_len > 65535 ? 65535 : spans[k].lower_len);
            bb_append(&t->out_toks, &flag, 1);
            bb_append(&t->out_toks, &llen, 2);
            bb_append(&t->out_toks, lbuf + spans[k].lower_off, llen);

            if (kept) {
                for (uint32_t p = spans[k].byte_start; p < spans[k].byte_end; p++) {
                    uint8_t ch = bbytes[p];
                    bb_append(&t->out_txt, &ch, 1);
                    if (ch == 0x01) bb_append(&t->out_txt, &ch, 1);
                }
            } else {
                uint8_t marker[2] = { 0x01, 0x02 };
                bb_append(&t->out_txt, marker, 2);
                uint32_t vlen = spans[k].byte_end - spans[k].byte_start;
                bb_put_uvarint(&t->out_vars, vlen);
                bb_append(&t->out_vars, bbytes + spans[k].byte_start, vlen);
            }
            prev_end = spans[k].byte_end;
        }
        for (uint32_t p = prev_end; p < r->body_len; p++) {
            uint8_t ch = bbytes[p];
            bb_append(&t->out_txt, &ch, 1);
            if (ch == 0x01) bb_append(&t->out_txt, &ch, 1);
        }
        t->txt_len[idx] = (uint32_t)t->out_txt.len - t->txt_off[idx];
        t->var_len[idx] = (uint32_t)t->out_vars.len - t->var_off[idx];
    }
    free(spans); free(lbuf); free(dseq);
    t->total_tokens = tok_sum;
    return NULL;
}

/* ---- Streaming ZSTD Run Writer & Reader ---- */
typedef struct {
    FILE *f;
    ZSTD_CStream *cstream;
    uint8_t *out_buf;
    size_t out_cap;
} ZstdWriter;

static void zw_open(ZstdWriter *w, const char *path, int level) {
    w->f = fopen(path, "wb");
    if (!w->f) die("cannot open temp run file for write");
    w->cstream = ZSTD_createCStream();
    ZSTD_CCtx_setParameter(w->cstream, ZSTD_c_compressionLevel, level);
    w->out_cap = ZSTD_CStreamOutSize();
    w->out_buf = xmalloc(w->out_cap);
}

static void zw_write(ZstdWriter *w, const void *data, size_t len) {
    ZSTD_inBuffer in = { data, len, 0 };
    while (in.pos < in.size) {
        ZSTD_outBuffer out = { w->out_buf, w->out_cap, 0 };
        size_t r = ZSTD_compressStream2(w->cstream, &out, &in, ZSTD_e_continue);
        if (ZSTD_isError(r)) die(ZSTD_getErrorName(r));
        if (out.pos) write_exact(w->f, w->out_buf, out.pos);
    }
}

static void zw_close(ZstdWriter *w) {
    ZSTD_inBuffer in = { NULL, 0, 0 };
    size_t rem = 1;
    while (rem) {
        ZSTD_outBuffer out = { w->out_buf, w->out_cap, 0 };
        rem = ZSTD_compressStream2(w->cstream, &out, &in, ZSTD_e_end);
        if (ZSTD_isError(rem)) die(ZSTD_getErrorName(rem));
        if (out.pos) write_exact(w->f, w->out_buf, out.pos);
    }
    ZSTD_freeCStream(w->cstream);
    free(w->out_buf);
    fclose(w->f);
}

typedef struct {
    char path[1024];
    int64_t max_ts, min_ts;
    uint32_t num_rows;
    uint32_t rows_read;
    int opened;
    FILE *f;
    ZSTD_DStream *dstream;
    uint8_t *in_buf, *out_buf;
    size_t in_cap, out_cap;
    ZSTD_inBuffer zin;
    size_t out_pos, out_len;
    /* Current peeked record: */
    RunRecHdr hdr;
    ByteBuf vars;
    uint32_t *rare_ids;
    uint32_t rare_cap;
} RunReader;

static void rr_open(RunReader *r) {
    if (r->opened) return;
    r->f = fopen(r->path, "rb");
    if (!r->f) die("cannot open temp run file for read");
    r->dstream = ZSTD_createDStream();
    r->in_cap = ZSTD_DStreamInSize();
    r->out_cap = ZSTD_DStreamOutSize();
    r->in_buf = xmalloc(r->in_cap);
    r->out_buf = xmalloc(r->out_cap);
    r->zin = (ZSTD_inBuffer){ r->in_buf, 0, 0 };
    r->out_pos = r->out_len = 0;
    r->opened = 1;
}

static void rr_close(RunReader *r) {
    if (!r->opened) return;
    fclose(r->f);
    ZSTD_freeDStream(r->dstream);
    free(r->in_buf); free(r->out_buf);
    free(r->vars.data); free(r->rare_ids);
    r->vars.data = NULL; r->rare_ids = NULL;
    r->opened = 0;
    unlink(r->path);
}

static void rr_read(RunReader *r, void *dst, size_t n) {
    uint8_t *d = (uint8_t *)dst;
    while (n > 0) {
        if (r->out_pos < r->out_len) {
            size_t avail = r->out_len - r->out_pos;
            size_t cp = n < avail ? n : avail;
            memcpy(d, r->out_buf + r->out_pos, cp);
            r->out_pos += cp;
            d += cp;
            n -= cp;
            continue;
        }
        if (r->zin.pos == r->zin.size) {
            r->zin.size = fread(r->in_buf, 1, r->in_cap, r->f);
            r->zin.pos = 0;
            if (r->zin.size == 0) die("unexpected EOF in ZSTD run");
        }
        ZSTD_outBuffer zout = { r->out_buf, r->out_cap, 0 };
        size_t res = ZSTD_decompressStream(r->dstream, &zout, &r->zin);
        if (ZSTD_isError(res)) die(ZSTD_getErrorName(res));
        r->out_pos = 0;
        r->out_len = zout.pos;
    }
}

static int rr_next(RunReader *r) {
    if (r->rows_read >= r->num_rows) return 0;
    rr_read(r, &r->hdr, sizeof(RunRecHdr));
    r->vars.len = 0;
    if (r->hdr.vars_len > 0) {
        bb_reserve(&r->vars, r->hdr.vars_len);
        rr_read(r, r->vars.data, r->hdr.vars_len);
        r->vars.len = r->hdr.vars_len;
    }
    if (r->hdr.num_rare_toks > r->rare_cap) {
        r->rare_cap = r->hdr.num_rare_toks + 32;
        r->rare_ids = xrealloc(r->rare_ids, r->rare_cap * sizeof(uint32_t));
    }
    if (r->hdr.num_rare_toks > 0) {
        rr_read(r, r->rare_ids, (size_t)r->hdr.num_rare_toks * sizeof(uint32_t));
    }
    r->rows_read++;
    return 1;
}

/* ---- Cube Hash Map ---- */
typedef struct {
    uint32_t token_tpl_id;
    uint16_t scope_id;
    uint8_t  svc_id;
    uint8_t  sev_id;
    uint32_t minute_off;
    uint8_t  sev_num;
    uint64_t count;
    uint64_t hash;
} CubeMapEntry;

typedef struct {
    CubeMapEntry *entries;
    uint32_t count, cap;
    uint32_t *slots;
    uint32_t slot_mask;
} CubeMap;

static void cm_init(CubeMap *m, uint32_t init_slots) {
    memset(m, 0, sizeof(*m));
    m->slots = xmalloc(init_slots * sizeof(uint32_t));
    memset(m->slots, 0xFF, init_slots * sizeof(uint32_t));
    m->slot_mask = init_slots - 1;
}

static void cm_rehash(CubeMap *m) {
    uint32_t nn = (m->slot_mask + 1) * 2;
    uint32_t *ns = xmalloc(nn * sizeof(uint32_t));
    memset(ns, 0xFF, nn * sizeof(uint32_t));
    uint32_t mask = nn - 1;
    for (uint32_t i = 0; i < m->count; i++) {
        uint32_t idx = (uint32_t)m->entries[i].hash & mask;
        while (ns[idx] != 0xFFFFFFFFu) idx = (idx + 1) & mask;
        ns[idx] = i;
    }
    free(m->slots);
    m->slots = ns;
    m->slot_mask = mask;
}

static uint32_t cm_inc(CubeMap *m, uint32_t tpl, uint8_t svc, uint8_t sev,
                       uint8_t sev_num, uint16_t scope, uint32_t min_off) {
    struct { uint32_t a, b; uint16_t c; uint8_t d, e, f, p0, p1, p2; } key = { tpl, min_off, scope, svc, sev, sev_num, 0, 0, 0 };
    uint64_t h = fnv1a_64(&key, sizeof(key));
    if ((uint64_t)(m->count + 1) * 10 >= (uint64_t)(m->slot_mask + 1) * 7) cm_rehash(m);
    uint32_t idx = (uint32_t)h & m->slot_mask;
    while (m->slots[idx] != 0xFFFFFFFFu) {
        uint32_t cid = m->slots[idx];
        CubeMapEntry *e = &m->entries[cid];
        if (e->hash == h && e->token_tpl_id == tpl && e->minute_off == min_off &&
            e->scope_id == scope && e->svc_id == svc && e->sev_id == sev && e->sev_num == sev_num) {
            e->count++;
            return cid;
        }
        idx = (idx + 1) & m->slot_mask;
    }
    if (m->count == m->cap) {
        m->cap = m->cap ? m->cap * 2 : 4096;
        m->entries = xrealloc(m->entries, m->cap * sizeof(CubeMapEntry));
    }
    uint32_t id = m->count++;
    m->entries[id] = (CubeMapEntry){ tpl, scope, svc, sev, min_off, sev_num, 1, h };
    m->slots[idx] = id;
    return id;
}

/* ---- Sharded Rare Posting Spiller (Zero per-token mallocs, bounded RAM at 1B!) ---- */
typedef struct {
    uint32_t rtid;
    uint32_t doc_id;
    uint32_t cube_id;
} RarePost;

static int cmp_rare_post(const void *a, const void *b) {
    const RarePost *x = (const RarePost *)a, *y = (const RarePost *)b;
    if (x->rtid != y->rtid) return x->rtid < y->rtid ? -1 : 1;
    return x->doc_id < y->doc_id ? -1 : (x->doc_id > y->doc_id);
}

/* ---- Trace Bitset Map keyed by (svc_id, token_tpl_id) ---- */
typedef struct {
    uint32_t token_tpl_id;
    uint8_t  svc_id;
    uint64_t hash;
    uint64_t *bits;
} TplTraceMapEntry;

typedef struct {
    TplTraceMapEntry *entries;
    uint32_t count, cap;
    uint32_t *slots;
    uint32_t slot_mask;
    uint32_t bitset_words;
} TplTraceMap;

static void tm_init(TplTraceMap *m, uint32_t init_slots, uint32_t words) {
    memset(m, 0, sizeof(*m));
    m->slots = xmalloc(init_slots * sizeof(uint32_t));
    memset(m->slots, 0xFF, init_slots * sizeof(uint32_t));
    m->slot_mask = init_slots - 1;
    m->bitset_words = words;
}

static void tm_rehash(TplTraceMap *m) {
    uint32_t nn = (m->slot_mask + 1) * 2;
    uint32_t *ns = xmalloc(nn * sizeof(uint32_t));
    memset(ns, 0xFF, nn * sizeof(uint32_t));
    uint32_t mask = nn - 1;
    for (uint32_t i = 0; i < m->count; i++) {
        uint32_t idx = (uint32_t)m->entries[i].hash & mask;
        while (ns[idx] != 0xFFFFFFFFu) idx = (idx + 1) & mask;
        ns[idx] = i;
    }
    free(m->slots);
    m->slots = ns;
    m->slot_mask = mask;
}

static void tm_set(TplTraceMap *m, uint8_t svc, uint32_t tpl, uint32_t trace_idx) {
    uint64_t key = ((uint64_t)tpl << 8) | svc;
    uint64_t h = fnv1a_64(&key, sizeof(key));
    if ((uint64_t)(m->count + 1) * 10 >= (uint64_t)(m->slot_mask + 1) * 7) tm_rehash(m);
    uint32_t idx = (uint32_t)h & m->slot_mask;
    while (m->slots[idx] != 0xFFFFFFFFu) {
        TplTraceMapEntry *e = &m->entries[m->slots[idx]];
        if (e->token_tpl_id == tpl && e->svc_id == svc) {
            e->bits[trace_idx >> 6] |= (1ULL << (trace_idx & 63));
            return;
        }
        idx = (idx + 1) & m->slot_mask;
    }
    if (m->count == m->cap) {
        m->cap = m->cap ? m->cap * 2 : 256;
        m->entries = xrealloc(m->entries, m->cap * sizeof(TplTraceMapEntry));
    }
    uint32_t id = m->count++;
    uint64_t *bits = xcalloc(m->bitset_words, sizeof(uint64_t));
    bits[trace_idx >> 6] |= (1ULL << (trace_idx & 63));
    m->entries[id] = (TplTraceMapEntry){ tpl, svc, h, bits };
    m->slots[idx] = id;
}

/* ---- Parallel ZSTD Block Compression ---- */
typedef struct {
    ByteBuf raw;
    uint8_t *comp;
    uint32_t comp_len;
    uint32_t blk_id;
} CompJob;

static void *compress_block_worker(void *arg) {
    CompJob *j = (CompJob *)arg;
    size_t bound = ZSTD_compressBound(j->raw.len);
    j->comp = xmalloc(bound);
    size_t csz = ZSTD_compress(j->comp, bound, j->raw.data, j->raw.len, 3);
    if (ZSTD_isError(csz)) die(ZSTD_getErrorName(csz));
    j->comp_len = (uint32_t)csz;
    return NULL;
}

/* ---- Sorting Comparators ---- */
static StrTable *g_sort_st = NULL;
static int cmp_str_id(const void *a, const void *b) {
    uint32_t ia = *(const uint32_t *)a, ib = *(const uint32_t *)b;
    const StrEntry *ea = &g_sort_st->entries[ia], *eb = &g_sort_st->entries[ib];
    uint32_t ml = ea->len < eb->len ? ea->len : eb->len;
    int r = ml ? memcmp(g_sort_st->blob.data + ea->off, g_sort_st->blob.data + eb->off, ml) : 0;
    if (r != 0) return r;
    return (ea->len < eb->len) ? -1 : (ea->len > eb->len);
}

typedef struct { CubeRow row; uint32_t old_id; } CubeSortItem;
/* Sort rare tokens by (bucket, lexicographic string) BEFORE Phase 2 so postings in rare.bin
 * are laid out in STRICT LEXICOGRAPHIC ORDER -> every prefix query (Q18/Q20/Q25) is 1 SINGLE S3 GET! */
static int cmp_rare_bkt_lex(const void *a, const void *b) {
    uint32_t ia = *(const uint32_t *)a, ib = *(const uint32_t *)b;
    const StrEntry *ea = &g_sort_st->entries[ia], *eb = &g_sort_st->entries[ib];
    int ba = classify_rare_bucket((const char *)(g_sort_st->blob.data + ea->off), ea->len);
    int bb = classify_rare_bucket((const char *)(g_sort_st->blob.data + eb->off), eb->len);
    if (ba != bb) return ba < bb ? -1 : 1;
    uint32_t ml = ea->len < eb->len ? ea->len : eb->len;
    int r = ml ? memcmp(g_sort_st->blob.data + ea->off, g_sort_st->blob.data + eb->off, ml) : 0;
    if (r != 0) return r;
    return (ea->len < eb->len) ? -1 : (ea->len > eb->len);
}

static int cmp_cube_item(const void *a, const void *b) {
    const CubeRow *ca = &((const CubeSortItem *)a)->row;
    const CubeRow *cb = &((const CubeSortItem *)b)->row;
    if (ca->token_tpl_id != cb->token_tpl_id) return ca->token_tpl_id < cb->token_tpl_id ? -1 : 1;
    if (ca->minute_off != cb->minute_off) return ca->minute_off < cb->minute_off ? -1 : 1;
    if (ca->svc_id != cb->svc_id) return ca->svc_id < cb->svc_id ? -1 : 1;
    if (ca->sev_id != cb->sev_id) return ca->sev_id < cb->sev_id ? -1 : 1;
    return ca->scope_id < cb->scope_id ? -1 : (ca->scope_id > cb->scope_id);
}

static int cmp_tpl_trace_entry(const void *a, const void *b) {
    const TplTraceMapEntry *ta = (const TplTraceMapEntry *)a, *tb = (const TplTraceMapEntry *)b;
    if (ta->token_tpl_id != tb->token_tpl_id) return ta->token_tpl_id < tb->token_tpl_id ? -1 : 1;
    return (ta->svc_id < tb->svc_id) ? -1 : (ta->svc_id > tb->svc_id);
}

static int cmp_run_max_ts_desc(const void *a, const void *b) {
    const RunReader *ra = (const RunReader *)a, *rb = (const RunReader *)b;
    if (ra->max_ts > rb->max_ts) return -1;
    if (ra->max_ts < rb->max_ts) return 1;
    return 0;
}

static void write_zstd_buf(FILE *f, const void *src, size_t src_len, uint32_t *comp_len_out, int level) {
    size_t bound = ZSTD_compressBound(src_len);
    void *dst = xmalloc(bound);
    size_t csz = ZSTD_compress(dst, bound, src, src_len, level);
    if (ZSTD_isError(csz)) die(ZSTD_getErrorName(csz));
    write_exact(f, dst, csz);
    free(dst);
    *comp_len_out = (uint32_t)csz;
}

/* ---- Read up to CHUNK_ROWS from stdin into chunk buffers ---- */
typedef struct {
    int eof;
    uint32_t *col_offs[5]; uint32_t col_offs_cap[5];
    uint8_t  *col_data[5]; uint32_t col_data_cap[5];
    int64_t  *ts_batch;
    uint8_t  *sevn_batch;
    uint32_t batch_cap;
    /* Leftover batch if adding it would exceed CHUNK_ROWS */
    int has_pending;
    uint32_t pend_n, pend_dlen[5];
} StreamIn;

static uint32_t read_chunk(StreamIn *in, ChunkRow *rows, ByteBuf *bodies,
                           StrTable *svc_st, StrTable *sev_st, StrTable *scope_st, TraceTable *trace_tt) {
    uint32_t cn = 0;
    bodies->len = 0;
    while (!in->eof) {
        uint32_t bn = 0;
        uint32_t dlen[5];
        if (in->has_pending) {
            bn = in->pend_n;
            memcpy(dlen, in->pend_dlen, sizeof(dlen));
            in->has_pending = 0;
        } else {
            if (fread(&bn, sizeof(uint32_t), 1, stdin) != 1 || bn == 0) {
                in->eof = 1;
                break;
            }
            read_exact(stdin, dlen, sizeof(dlen));
            if (bn > in->batch_cap) {
                in->batch_cap = bn;
                in->ts_batch = xrealloc(in->ts_batch, bn * sizeof(int64_t));
                in->sevn_batch = xrealloc(in->sevn_batch, bn * sizeof(uint8_t));
            }
            read_exact(stdin, in->ts_batch, bn * sizeof(int64_t));
            read_exact(stdin, in->sevn_batch, bn * sizeof(uint8_t));
            for (int c = 0; c < 5; c++) {
                if (bn + 1 > in->col_offs_cap[c]) {
                    in->col_offs_cap[c] = bn + 1;
                    in->col_offs[c] = xrealloc(in->col_offs[c], (bn + 1) * sizeof(uint32_t));
                }
                read_exact(stdin, in->col_offs[c], (bn + 1) * sizeof(uint32_t));
                if (dlen[c] > in->col_data_cap[c]) {
                    in->col_data_cap[c] = dlen[c] ? dlen[c] : 1;
                    in->col_data[c] = xrealloc(in->col_data[c], in->col_data_cap[c]);
                }
                read_exact(stdin, in->col_data[c], dlen[c]);
            }
        }
        if (cn > 0 && cn + bn > CHUNK_ROWS) {
            in->has_pending = 1;
            in->pend_n = bn;
            memcpy(in->pend_dlen, dlen, sizeof(dlen));
            break;
        }
        bb_reserve(bodies, dlen[4]);
        for (uint32_t i = 0; i < bn; i++) {
            uint32_t t0o = in->col_offs[0][i], tl = in->col_offs[0][i + 1] - t0o;
            uint32_t tidx = tl > 0 ? tt_intern(trace_tt, (const char *)(in->col_data[0] + t0o), tl) : EMPTY_TRACE_IDX;
            uint32_t s0 = in->col_offs[1][i], sl = in->col_offs[1][i + 1] - s0;
            uint32_t svcid = st_intern(svc_st, (const char *)(in->col_data[1] + s0), sl, NULL);
            uint32_t v0 = in->col_offs[2][i], vl = in->col_offs[2][i + 1] - v0;
            uint32_t sevid = st_intern(sev_st, (const char *)(in->col_data[2] + v0), vl, NULL);
            uint32_t sc0 = in->col_offs[3][i], scl = in->col_offs[3][i + 1] - sc0;
            uint32_t scid = st_intern(scope_st, (const char *)(in->col_data[3] + sc0), scl, NULL);
            uint32_t b0 = in->col_offs[4][i], bl = in->col_offs[4][i + 1] - b0;
            uint64_t boff = bodies->len;
            bb_append(bodies, in->col_data[4] + b0, bl);
            rows[cn++] = (ChunkRow){
                in->ts_batch[i], tidx, boff, bl,
                (uint16_t)scid, (uint8_t)svcid, (uint8_t)sevid, in->sevn_batch[i]
            };
        }
    }
    return cn;
}

/* Learn frozen TemplateModel (core_alpha + constant <=4 slots) from Chunk 0 */
static void learn_model(TemplateModel *m, const ChunkRow *rows, const ByteBuf *bodies, uint32_t cn) {
    StrTable sample_tok;
    st_init(&sample_tok, 65536);
    TokSpan *spans = NULL; uint32_t spans_cap = 0;
    char *lbuf = NULL; size_t lbuf_cap = 0;

    for (uint32_t d = 0; d < cn; d++) {
        uint32_t nt = tokenize_body(bodies->data + rows[d].body_off, rows[d].body_len,
                                    &spans, &spans_cap, &lbuf, &lbuf_cap);
        for (uint32_t k = 0; k < nt; k++) {
            uint32_t tid = st_intern(&sample_tok, lbuf + spans[k].lower_off, spans[k].lower_len, NULL);
            if (sample_tok.entries[tid].extra2 != d) {
                sample_tok.entries[tid].extra2 = d;
                sample_tok.entries[tid].extra1++;
            }
        }
    }
    uint32_t thresh = cn / 10000u;
    if (thresh < 100u) thresh = 100u;

    st_init(&m->core_alpha_st, 2048);
    uint32_t *old_to_alpha = xmalloc(sample_tok.count * sizeof(uint32_t));
    memset(old_to_alpha, 0xFF, sample_tok.count * sizeof(uint32_t));
    for (uint32_t i = 0; i < sample_tok.count; i++) {
        StrEntry *e = &sample_tok.entries[i];
        const char *s = (const char *)(sample_tok.blob.data + e->off);
        if (e->extra1 >= thresh && is_pure_alpha(s, e->len)) {
            old_to_alpha[i] = st_intern(&m->core_alpha_st, s, e->len, NULL);
        }
    }

    sq_init(&m->draft_sq, 2048);
    CtxPromoMap ctx_raw;
    ctx_init(&ctx_raw, 4096);
    SlotTrack **slots = NULL;
    uint32_t slots_cap = 0;
    uint32_t *dseq = NULL; uint32_t dseq_cap = 0;
    uint32_t *raw_tids = NULL;

    for (uint32_t d = 0; d < cn; d++) {
        uint32_t nt = tokenize_body(bodies->data + rows[d].body_off, rows[d].body_len,
                                    &spans, &spans_cap, &lbuf, &lbuf_cap);
        if (nt > dseq_cap) {
            dseq_cap = nt + 64;
            dseq = xrealloc(dseq, dseq_cap * sizeof(uint32_t));
            raw_tids = xrealloc(raw_tids, dseq_cap * sizeof(uint32_t));
        }
        for (uint32_t k = 0; k < nt; k++) {
            uint32_t tid = st_lookup(&sample_tok, lbuf + spans[k].lower_off, spans[k].lower_len);
            raw_tids[k] = tid;
            dseq[k] = old_to_alpha[tid]; /* VAR_TOK_ID (0xFFFFFFFF) if not core_alpha */
        }
        int is_new = 0;
        uint32_t did = sq_intern(&m->draft_sq, dseq, nt, &is_new);
        m->draft_sq.entries[did].doc_count++;
        if (is_new) {
            if (m->draft_sq.count > slots_cap) {
                uint32_t nc = slots_cap ? slots_cap * 2 : 1024;
                while (nc < m->draft_sq.count) nc *= 2;
                slots = xrealloc(slots, nc * sizeof(SlotTrack *));
                slots_cap = nc;
            }
            slots[did] = nt ? xcalloc(nt, sizeof(SlotTrack)) : NULL;
        }
        SlotTrack *sa = slots[did];
        for (uint32_t k = 0; k < nt; k++) {
            if (dseq[k] == VAR_TOK_ID) {
                if (sa[k].nvals <= 2) {
                    uint32_t tid = raw_tids[k];
                    int f = 0;
                    for (uint8_t j = 0; j < sa[k].nvals; j++) if (sa[k].vals[j] == tid) { f = 1; break; }
                    if (!f) sa[k].vals[sa[k].nvals++] = tid;
                }
                if (k > 0 && k + 1 < nt && dseq[k - 1] != VAR_TOK_ID && dseq[k + 1] != VAR_TOK_ID) {
                    ctx_observe(&ctx_raw, dseq[k - 1], dseq[k + 1], raw_tids[k]);
                }
            }
        }
    }

    st_init(&m->promo_val_st, 2048);
    m->draft_promo = xcalloc(m->draft_sq.count ? m->draft_sq.count : 1, sizeof(uint32_t *));
    for (uint32_t did = 0; did < m->draft_sq.count; did++) {
        uint32_t nt = m->draft_sq.entries[did].len;
        if (nt) {
            m->draft_promo[did] = xmalloc(nt * sizeof(uint32_t));
            memset(m->draft_promo[did], 0xFF, nt * sizeof(uint32_t));
            const uint32_t *seq = m->draft_sq.pool + m->draft_sq.entries[did].off;
            for (uint32_t k = 0; k < nt; k++) {
                if (seq[k] == VAR_TOK_ID && slots[did][k].nvals == 1 && m->draft_sq.entries[did].doc_count >= 10) {
                    StrEntry *se = &sample_tok.entries[slots[did][k].vals[0]];
                    m->draft_promo[did][k] = st_intern(&m->promo_val_st,
                        (const char *)(sample_tok.blob.data + se->off), se->len, NULL);
                }
            }
            free(slots[did]);
        }
    }
    /* Freeze generic (prev_core_alpha, next_core_alpha) constant contexts (nvals==1 && count>=20) */
    ctx_init(&m->ctx_promo, 1024);
    for (uint32_t i = 0; i <= ctx_raw.mask; i++) {
        const CtxTrackEntry *ce = &ctx_raw.slots[i];
        if (ce->key != UINT64_MAX && ce->nvals == 1 && ce->count >= 20) {
            StrEntry *se = &sample_tok.entries[ce->val_id];
            uint32_t pvid = st_intern(&m->promo_val_st,
                (const char *)(sample_tok.blob.data + se->off), se->len, NULL);
            ctx_observe(&m->ctx_promo, (uint32_t)(ce->key >> 32), (uint32_t)(ce->key & 0xFFFFFFFFu), pvid);
        }
    }
    free(ctx_raw.slots);
    free(slots); free(old_to_alpha); free(dseq); free(raw_tids);
    free(spans); free(lbuf);
    free(sample_tok.blob.data); free(sample_tok.entries); free(sample_tok.slots);
}

/* ---- Active Run Max-Heap (ordered by hdr.ts DESC) ---- */
typedef struct {
    int *items; /* indices into runs[] */
    int len;
} RunHeap;

static void rh_push(RunHeap *h, int rid, const RunReader *runs) {
    int i = h->len++;
    h->items[i] = rid;
    while (i > 0) {
        int p = (i - 1) >> 1;
        if (runs[h->items[p]].hdr.ts >= runs[h->items[i]].hdr.ts) break;
        int tmp = h->items[p]; h->items[p] = h->items[i]; h->items[i] = tmp;
        i = p;
    }
}

static int rh_pop(RunHeap *h, const RunReader *runs) {
    int top = h->items[0];
    int last = h->items[--h->len];
    if (h->len > 0) {
        int i = 0;
        h->items[0] = last;
        for (;;) {
            int l = (i << 1) + 1, r = l + 1, best = i;
            if (l < h->len && runs[h->items[l]].hdr.ts > runs[h->items[best]].hdr.ts) best = l;
            if (r < h->len && runs[h->items[r]].hdr.ts > runs[h->items[best]].hdr.ts) best = r;
            if (best == i) break;
            int tmp = h->items[i]; h->items[i] = h->items[best]; h->items[best] = tmp;
            i = best;
        }
    }
    return top;
}

int main(int argc, char **argv) {
    if (argc < 2) die("usage: csearch_load <out_dir>");
    const char *out_dir = argv[1];
    mkdir(out_dir, 0755);

    long ncpu = sysconf(_SC_NPROCESSORS_ONLN);
    g_nthreads = (ncpu > 1) ? (int)(ncpu > MAX_THREADS ? MAX_THREADS : ncpu) : 1;
    double t0 = now_sec();

    /* Global dictionaries (small even at 1B!) */
    StrTable svc_st, sev_st, scope_st, core_st, text_tpl_st, rare_st;
    st_init(&svc_st, 128);
    st_init(&sev_st, 64);
    st_init(&scope_st, 256);
    st_init(&core_st, 4096);
    st_init(&text_tpl_st, 4096);
    st_init(&rare_st, 131072);
    TraceTable trace_tt;
    tt_init(&trace_tt, 131072);
    SeqTable final_sq;
    sq_init(&final_sq, 4096);

    TemplateModel model = {0};
    int model_ready = 0;

    StreamIn sin = {0};
    ChunkRow *chunk_rows = xmalloc(CHUNK_ROWS * sizeof(ChunkRow));
    uint32_t *chunk_order = xmalloc(CHUNK_ROWS * sizeof(uint32_t));
    ByteBuf chunk_bodies = {0};

    RunReader *runs = NULL;
    int num_runs = 0, runs_cap = 0;
    uint64_t total_docs = 0, total_tokens_sum = 0;
    int64_t global_min_ts = INT64_MAX, global_max_ts = INT64_MIN;

    uint32_t *seq_tmp = NULL; uint32_t seq_cap = 0;
    uint32_t *rare_dedup = NULL; uint32_t rare_dedup_cap = 0;

    /* ---- PHASE 1: Streaming Chunked Ingest + Parallel Encode + Sorted Runs ---- */
    for (;;) {
        uint32_t cn = read_chunk(&sin, chunk_rows, &chunk_bodies, &svc_st, &sev_st, &scope_st, &trace_tt);
        if (cn == 0) break;

        if (!model_ready) {
            learn_model(&model, chunk_rows, &chunk_bodies, cn);
            model_ready = 1;
            fprintf(stderr, "[load] learned template model from %u sample rows (%.2fs): core_alpha=%u draft_tpls=%u ctx_promo=%u (%d threads)\n",
                    cn, now_sec() - t0, model.core_alpha_st.count, model.draft_sq.count, model.ctx_promo.count, g_nthreads);
        }

        /* Sort chunk strictly by Timestamp DESC */
        for (uint32_t i = 0; i < cn; i++) chunk_order[i] = i;
        g_chunk_rows = chunk_rows;
        qsort(chunk_order, cn, sizeof(uint32_t), cmp_chunk_desc);

        int64_t c_max_ts = chunk_rows[chunk_order[0]].ts;
        int64_t c_min_ts = chunk_rows[chunk_order[cn - 1]].ts;
        if (c_max_ts > global_max_ts) global_max_ts = c_max_ts;
        if (c_min_ts < global_min_ts) global_min_ts = c_min_ts;

        /* Parallel tokenization & text/var encoding across g_nthreads! */
        int nt_used = (cn < 65536) ? 1 : g_nthreads;
        EncodeTask tasks[MAX_THREADS];
        pthread_t ths[MAX_THREADS];
        memset(tasks, 0, sizeof(tasks));
        uint32_t slice = (cn + (uint32_t)nt_used - 1) / (uint32_t)nt_used;
        for (int th = 0; th < nt_used; th++) {
            uint32_t s = (uint32_t)th * slice;
            uint32_t e = s + slice;
            if (s > cn) s = cn;
            if (e > cn) e = cn;
            tasks[th] = (EncodeTask){
                .rows = chunk_rows, .bodies = chunk_bodies.data, .order = chunk_order,
                .start = s, .end = e, .model = &model
            };
            if (nt_used > 1) pthread_create(&ths[th], NULL, encode_worker, &tasks[th]);
            else encode_worker(&tasks[th]);
        }
        if (nt_used > 1) {
            for (int th = 0; th < nt_used; th++) pthread_join(ths[th], NULL);
        }

        /* Open ZSTD temp run file and intern templates/tokens linearly */
        if (num_runs == runs_cap) {
            runs_cap = runs_cap ? runs_cap * 2 : 16;
            runs = xrealloc(runs, (size_t)runs_cap * sizeof(RunReader));
        }
        RunReader *rr = &runs[num_runs];
        memset(rr, 0, sizeof(*rr));
        snprintf(rr->path, sizeof(rr->path), "%s/run_%05d.tmp", out_dir, num_runs);
        rr->max_ts = c_max_ts;
        rr->min_ts = c_min_ts;
        rr->num_rows = cn;
        num_runs++;

        ZstdWriter zw;
        zw_open(&zw, rr->path, 1);

        for (int th = 0; th < nt_used; th++) {
            EncodeTask *tk = &tasks[th];
            total_tokens_sum += tk->total_tokens;
            uint32_t sn = tk->end - tk->start;
            for (uint32_t i = 0; i < sn; i++) {
                uint32_t global_row_idx = (uint32_t)(total_docs++);
                const ChunkRow *r = &chunk_rows[chunk_order[tk->start + i]];

                /* Decode thread-local token stream for this row */
                const uint8_t *tp = tk->out_toks.data + tk->tok_off[i];
                uint16_t nt16 = 0;
                memcpy(&nt16, tp, 2); tp += 2;
                if (nt16 > seq_cap) { seq_cap = nt16 + 64; seq_tmp = xrealloc(seq_tmp, seq_cap * sizeof(uint32_t)); }
                if (nt16 > rare_dedup_cap) { rare_dedup_cap = nt16 + 64; rare_dedup = xrealloc(rare_dedup, rare_dedup_cap * sizeof(uint32_t)); }

                uint16_t nrare = 0;
                for (uint16_t k = 0; k < nt16; k++) {
                    uint8_t is_var = *tp++;
                    uint16_t llen = 0;
                    memcpy(&llen, tp, 2); tp += 2;
                    const char *tok_str = (const char *)tp;
                    tp += llen;
                    if (!is_var) {
                        uint32_t cid = st_intern(&core_st, tok_str, llen, NULL);
                        seq_tmp[k] = cid;
                        if (core_st.entries[cid].extra2 != global_row_idx) {
                            core_st.entries[cid].extra2 = global_row_idx;
                            core_st.entries[cid].extra1++; /* exact global DF */
                        }
                    } else {
                        seq_tmp[k] = VAR_TOK_ID;
                        uint32_t rtid = st_intern(&rare_st, tok_str, llen, NULL);
                        if (rare_st.entries[rtid].extra2 != global_row_idx) {
                            rare_st.entries[rtid].extra2 = global_row_idx;
                            rare_dedup[nrare++] = rtid;
                        }
                    }
                }
                uint32_t ftpl = sq_intern(&final_sq, seq_tmp, nt16, NULL);
                int tt_new = 0;
                uint32_t ttpl = st_intern(&text_tpl_st,
                                          (const char *)(tk->out_txt.data + tk->txt_off[i]),
                                          tk->txt_len[i], &tt_new);
                if (tt_new) {
                    text_tpl_st.entries[ttpl].extra1 = ftpl;
                    text_tpl_st.entries[ttpl].extra2 = final_sq.entries[ftpl].var_count;
                }

                RunRecHdr rh = {
                    .ts = r->ts, .trace_idx = r->trace_idx, .text_tpl_id = ttpl,
                    .scope_id = r->scope_id, .svc_id = r->svc_id, .sev_id = r->sev_id,
                    .sev_num = r->sev_num, ._pad = 0,
                    .vars_len = tk->var_len[i], .num_rare_toks = nrare, ._pad2 = 0
                };
                zw_write(&zw, &rh, sizeof(rh));
                if (rh.vars_len) zw_write(&zw, tk->out_vars.data + tk->var_off[i], rh.vars_len);
                if (nrare) zw_write(&zw, rare_dedup, (size_t)nrare * sizeof(uint32_t));
            }
            free(tk->out_txt.data); free(tk->txt_off); free(tk->txt_len);
            free(tk->out_vars.data); free(tk->var_off); free(tk->var_len);
            free(tk->out_toks.data); free(tk->tok_off);
        }
        zw_close(&zw);
        fprintf(stderr, "[load] chunk %d: %llu rows total (%.2fs) tpls=%u rare=%u traces=%u\n",
                num_runs, (unsigned long long)total_docs, now_sec() - t0,
                final_sq.count, rare_st.count, trace_tt.count);
    }

    /* Free Phase 1 chunk buffers & hash tables immediately to minimize 1B peak RSS! */
    free(chunk_rows); free(chunk_order); free(chunk_bodies.data);
    free(sin.ts_batch); free(sin.sevn_batch);
    for (int c = 0; c < 5; c++) { free(sin.col_offs[c]); free(sin.col_data[c]); }
    free(seq_tmp); free(rare_dedup);
    free(trace_tt.keys); trace_tt.keys = NULL;
    free(trace_tt.slots); trace_tt.slots = NULL;
    free(rare_st.slots); rare_st.slots = NULL;
    if (total_docs == 0) die("no rows ingested");

    /* Sort core_st lexicographically and remap final_sq.pool[] BEFORE writing meta.bin */
    uint32_t num_core_vocab = core_st.count;
    uint32_t *core_order = xmalloc((num_core_vocab ? num_core_vocab : 1) * sizeof(uint32_t));
    for (uint32_t i = 0; i < num_core_vocab; i++) core_order[i] = i;
    g_sort_st = &core_st;
    if (num_core_vocab > 1) qsort(core_order, num_core_vocab, sizeof(uint32_t), cmp_str_id);
    uint32_t *core_old_to_new = xmalloc((num_core_vocab ? num_core_vocab : 1) * sizeof(uint32_t));
    for (uint32_t i = 0; i < num_core_vocab; i++) core_old_to_new[core_order[i]] = i;
    for (size_t i = 0; i < final_sq.pool_len; i++) {
        if (final_sq.pool[i] != VAR_TOK_ID) final_sq.pool[i] = core_old_to_new[final_sq.pool[i]];
    }
    free(core_old_to_new);

    /* Assign lexicographic bucket-ordered IDs to all rare tokens BEFORE Phase 2!
     * That way contiguous range shards write rare.bin postings in strict sorted order! */
    uint32_t num_rare = rare_st.count;
    uint32_t *rare_lex_order = xmalloc((num_rare ? num_rare : 1) * sizeof(uint32_t));
    for (uint32_t i = 0; i < num_rare; i++) rare_lex_order[i] = i;
    g_sort_st = &rare_st;
    if (num_rare > 1) qsort(rare_lex_order, num_rare, sizeof(uint32_t), cmp_rare_bkt_lex);
    uint32_t *rare_old_to_lex = xmalloc((num_rare ? num_rare : 1) * sizeof(uint32_t));
    for (uint32_t i = 0; i < num_rare; i++) rare_old_to_lex[rare_lex_order[i]] = i;

    /* ---- PHASE 2: Lazy Frontier K-Way Merge (Timestamp DESC) -> Parallel blocks.bin ---- */
    if (num_runs > 1) qsort(runs, (size_t)num_runs, sizeof(RunReader), cmp_run_max_ts_desc);

    int64_t base_minute = global_min_ts / NS_PER_MIN;
    int64_t max_minute  = global_max_ts / NS_PER_MIN;
    uint32_t num_minutes = (uint32_t)(max_minute - base_minute + 1);
    MinuteStat *min_stats = xmalloc(num_minutes * sizeof(MinuteStat));
    for (uint32_t m = 0; m < num_minutes; m++) min_stats[m] = (MinuteStat){ INT64_MAX, INT64_MIN, 0xFFFFFFFFu, 0 };

    CubeMap cube_map;
    cm_init(&cube_map, 8192);

    uint32_t num_traces = trace_tt.count;
    uint32_t bitset_words = (num_traces + 63u) / 64u;
    uint64_t **svc_trace_bits = xcalloc(svc_st.count, sizeof(uint64_t *));
    if (bitset_words > 0) {
        for (uint32_t s = 0; s < svc_st.count; s++) svc_trace_bits[s] = xcalloc(bitset_words, sizeof(uint64_t));
    }
    TplTraceMap tpl_trace_map;
    tm_init(&tpl_trace_map, 256, bitset_words);

    /* Open 64 rare posting shard files for bounded-RAM spill */
    FILE *shard_files[NUM_RARE_SHARDS];
    char shard_paths[NUM_RARE_SHARDS][1024];
    uint64_t shard_counts[NUM_RARE_SHARDS];
    RarePost *shard_bufs[NUM_RARE_SHARDS];
    uint32_t shard_blen[NUM_RARE_SHARDS];
    uint32_t shard_bcap = RARE_SPILL_LIMIT / NUM_RARE_SHARDS;
    for (uint32_t s = 0; s < NUM_RARE_SHARDS; s++) {
        snprintf(shard_paths[s], sizeof(shard_paths[s]), "%s/rshard_%02u.tmp", out_dir, s);
        shard_files[s] = NULL; /* open lazily on first spill! */
        shard_counts[s] = 0;
        shard_bufs[s] = xmalloc(shard_bcap * sizeof(RarePost));
        shard_blen[s] = 0;
    }

    uint32_t num_blocks = (uint32_t)((total_docs + BLOCK_ROWS - 1) / BLOCK_ROWS);
    BlockMeta *block_meta = xcalloc(num_blocks, sizeof(BlockMeta));

    char path_buf[1024];
    snprintf(path_buf, sizeof(path_buf), "%s/blocks.bin", out_dir);
    FILE *f_blocks = fopen(path_buf, "wb");
    if (!f_blocks) die("cannot open blocks.bin");
    uint64_t blocks_off = 0;

    /* Block staging buffers + parallel ZSTD job batch */
    uint8_t  *b_svc   = xmalloc(BLOCK_ROWS);
    uint8_t  *b_sev   = xmalloc(BLOCK_ROWS);
    uint8_t  *b_sevn  = xmalloc(BLOCK_ROWS);
    uint16_t *b_scope = xmalloc(BLOCK_ROWS * sizeof(uint16_t));
    uint32_t *b_ttpl  = xmalloc(BLOCK_ROWS * sizeof(uint32_t));
    uint32_t *b_tidx  = xmalloc(BLOCK_ROWS * sizeof(uint32_t));
    uint32_t *b_voff  = xmalloc((BLOCK_ROWS + 1) * sizeof(uint32_t));
    ByteBuf b_vars = {0}, b_ts = {0};

    CompJob jobs[MAX_THREADS];
    memset(jobs, 0, sizeof(jobs));
    int njobs = 0;

    RunHeap heap = { xmalloc((size_t)num_runs * sizeof(int)), 0 };
    int next_unopened = 0;
    /* Open first run (highest max_ts) */
    rr_open(&runs[0]);
    if (rr_next(&runs[0])) rh_push(&heap, 0, runs);
    next_unopened = 1;

    uint32_t doc_id = 0;
    for (uint32_t blk = 0; blk < num_blocks; blk++) {
        uint32_t bn = (uint32_t)((total_docs - doc_id >= BLOCK_ROWS) ? BLOCK_ROWS : (total_docs - doc_id));
        BlockMeta *bm = &block_meta[blk];
        bm->num_rows = bn;
        bm->svc_mask = 0;
        bm->max_sev_num = 0;
        memset(bm->tpl_bloom, 0, sizeof(bm->tpl_bloom));

        b_vars.len = 0;
        b_ts.len = 0;
        int64_t prev_ts = 0;

        for (uint32_t bi = 0; bi < bn; bi++) {
            /* Lazily activate any unopened runs whose max_ts >= current heap top! */
            while (next_unopened < num_runs &&
                   (heap.len == 0 || runs[next_unopened].max_ts >= runs[heap.items[0]].hdr.ts)) {
                rr_open(&runs[next_unopened]);
                if (rr_next(&runs[next_unopened])) rh_push(&heap, next_unopened, runs);
                else rr_close(&runs[next_unopened]);
                next_unopened++;
            }
            if (heap.len == 0) die("heap empty before total_docs reached");
            int rid = rh_pop(&heap, runs);
            RunReader *rr = &runs[rid];
            RunRecHdr h = rr->hdr;

            if (bi == 0) {
                bm->max_ts = h.ts;
                prev_ts = h.ts;
                bb_append(&b_ts, &prev_ts, sizeof(int64_t));
            } else {
                uint64_t delta = (uint64_t)(prev_ts - h.ts);
                bb_put_uvarint(&b_ts, delta);
                prev_ts = h.ts;
            }
            if (bi == bn - 1) bm->min_ts = h.ts;

            uint32_t ftpl = (uint32_t)text_tpl_st.entries[h.text_tpl_id].extra1;
            final_sq.entries[ftpl].doc_count++;
            if (final_sq.entries[ftpl].first_block == 0xFFFFFFFFu) final_sq.entries[ftpl].first_block = blk;
            final_sq.entries[ftpl].last_block = blk;

            uint32_t min_off = (uint32_t)(h.ts / NS_PER_MIN - base_minute);
            MinuteStat *ms = &min_stats[min_off];
            if (h.ts < ms->min_ts) ms->min_ts = h.ts;
            if (h.ts > ms->max_ts) ms->max_ts = h.ts;
            if (blk < ms->first_block) ms->first_block = blk;
            if (blk > ms->last_block) ms->last_block = blk;

            uint32_t cid = cm_inc(&cube_map, ftpl, h.svc_id, h.sev_id, h.sev_num, h.scope_id, min_off);

            if (h.trace_idx != EMPTY_TRACE_IDX) {
                svc_trace_bits[h.svc_id][h.trace_idx >> 6] |= (1ULL << (h.trace_idx & 63));
                tm_set(&tpl_trace_map, h.svc_id, ftpl, h.trace_idx);
            }

            for (uint16_t rk = 0; rk < h.num_rare_toks; rk++) {
                uint32_t lex_id = rare_old_to_lex[rr->rare_ids[rk]];
                uint32_t sh = (uint32_t)(((uint64_t)lex_id * NUM_RARE_SHARDS) / (num_rare ? num_rare : 1));
                if (sh >= NUM_RARE_SHARDS) sh = NUM_RARE_SHARDS - 1;
                if (shard_blen[sh] == shard_bcap) {
                    if (!shard_files[sh]) {
                        shard_files[sh] = fopen(shard_paths[sh], "wb");
                        if (!shard_files[sh]) die("cannot open shard file");
                    }
                    write_exact(shard_files[sh], shard_bufs[sh], (size_t)shard_blen[sh] * sizeof(RarePost));
                    shard_blen[sh] = 0;
                }
                shard_bufs[sh][shard_blen[sh]++] = (RarePost){ lex_id, doc_id, cid };
                shard_counts[sh]++;
            }

            b_svc[bi]   = h.svc_id;
            b_sev[bi]   = h.sev_id;
            b_sevn[bi]  = h.sev_num;
            b_scope[bi] = h.scope_id;
            b_ttpl[bi]  = h.text_tpl_id;
            b_tidx[bi]  = h.trace_idx;
            b_voff[bi]  = (uint32_t)b_vars.len;
            if (h.vars_len) bb_append(&b_vars, rr->vars.data, h.vars_len);

            if (h.svc_id < 64) bm->svc_mask |= (1ULL << h.svc_id);
            if (h.sev_num > bm->max_sev_num) bm->max_sev_num = h.sev_num;
            tpl_bloom_set(bm->tpl_bloom, ftpl);

            doc_id++;
            if (rr_next(rr)) rh_push(&heap, rid, runs);
            else rr_close(rr);
        }
        b_voff[bn] = (uint32_t)b_vars.len;

        /* Stage uncompressed block into parallel ZSTD batch */
        CompJob *job = &jobs[njobs++];
        job->raw.len = 0;
        job->blk_id = blk;
        uint32_t ts_len_u32 = (uint32_t)b_ts.len;
        bb_append(&job->raw, &ts_len_u32, 4);
        bb_append(&job->raw, b_ts.data, b_ts.len);
        bb_append(&job->raw, b_svc, bn);
        bb_append(&job->raw, b_sev, bn);
        bb_append(&job->raw, b_sevn, bn);
        bb_append(&job->raw, b_scope, bn * sizeof(uint16_t));
        bb_append(&job->raw, b_ttpl, bn * sizeof(uint32_t));
        bb_append(&job->raw, b_tidx, bn * sizeof(uint32_t));
        bb_append(&job->raw, b_voff, (bn + 1) * sizeof(uint32_t));
        bb_append(&job->raw, b_vars.data, b_vars.len);
        bm->uncomp_len = (uint32_t)job->raw.len;

        if (njobs == g_nthreads || blk + 1 == num_blocks) {
            pthread_t cths[MAX_THREADS];
            if (njobs > 1) {
                for (int j = 0; j < njobs; j++) pthread_create(&cths[j], NULL, compress_block_worker, &jobs[j]);
                for (int j = 0; j < njobs; j++) pthread_join(cths[j], NULL);
            } else {
                compress_block_worker(&jobs[0]);
            }
            for (int j = 0; j < njobs; j++) {
                BlockMeta *jbm = &block_meta[jobs[j].blk_id];
                jbm->file_off = blocks_off;
                jbm->comp_len = jobs[j].comp_len;
                write_exact(f_blocks, jobs[j].comp, jobs[j].comp_len);
                blocks_off += jobs[j].comp_len;
                free(jobs[j].comp);
                jobs[j].comp = NULL;
            }
            njobs = 0;
        }
    }
    for (int j = 0; j < MAX_THREADS; j++) free(jobs[j].raw.data);
    fclose(f_blocks);
    free(heap.items); free(runs);
    free(b_svc); free(b_sev); free(b_sevn); free(b_scope); free(b_ttpl); free(b_tidx); free(b_voff);
    free(b_vars.data); free(b_ts.data);
    fprintf(stderr, "[load] wrote blocks.bin (%.2fs): %u blocks, %.2f MB (parallel %dT)\n",
            now_sec() - t0, num_blocks, (double)blocks_off / (1024.0 * 1024.0), g_nthreads);

    /* Build sorted Cube rows + remap table */
    CubeSortItem *csort = xmalloc((cube_map.count ? cube_map.count : 1) * sizeof(CubeSortItem));
    for (uint32_t i = 0; i < cube_map.count; i++) {
        CubeMapEntry *e = &cube_map.entries[i];
        csort[i].row = (CubeRow){
            e->token_tpl_id, e->scope_id, e->svc_id, e->sev_id,
            e->minute_off, e->sev_num, {0,0,0}, e->count
        };
        csort[i].old_id = i;
    }
    if (cube_map.count > 1) qsort(csort, cube_map.count, sizeof(CubeSortItem), cmp_cube_item);
    CubeRow *cube_rows = xmalloc((cube_map.count ? cube_map.count : 1) * sizeof(CubeRow));
    uint32_t *cube_old_to_new = xmalloc((cube_map.count ? cube_map.count : 1) * sizeof(uint32_t));
    for (uint32_t i = 0; i < cube_map.count; i++) {
        cube_rows[i] = csort[i].row;
        cube_old_to_new[csort[i].old_id] = i;
    }
    free(csort);

    /* ---- PHASE 3: Write rare.bin from 64 bounded-RAM shards ---- */
    snprintf(path_buf, sizeof(path_buf), "%s/rare.bin", out_dir);
    FILE *f_rare = fopen(path_buf, "wb");
    if (!f_rare) die("cannot open rare.bin");

    RareHeader rh = {0};
    rh.magic = CSEARCH_MAGIC;
    rh.version = CSEARCH_VERSION;
    write_exact(f_rare, &rh, sizeof(rh));
    uint64_t rare_pos = sizeof(rh);

    /* Per-rare-token posting metadata filled as we drain each shard! */
    uint64_t *rt_post_off  = xcalloc(rare_st.count ? rare_st.count : 1, sizeof(uint64_t));
    uint32_t *rt_comp_len  = xcalloc(rare_st.count ? rare_st.count : 1, sizeof(uint32_t));
    uint32_t *rt_num_docs  = xcalloc(rare_st.count ? rare_st.count : 1, sizeof(uint32_t));

    ByteBuf p_tmp = {0};
    for (uint32_t s = 0; s < NUM_RARE_SHARDS; s++) {
        uint64_t sc = shard_counts[s];
        RarePost *all = NULL;
        if (shard_files[s]) {
            if (shard_blen[s] > 0) {
                write_exact(shard_files[s], shard_bufs[s], (size_t)shard_blen[s] * sizeof(RarePost));
            }
            fclose(shard_files[s]);
            free(shard_bufs[s]);
            all = xmalloc((size_t)sc * sizeof(RarePost));
            FILE *rf = fopen(shard_paths[s], "rb");
            if (!rf) die("cannot reopen shard file");
            read_exact(rf, all, (size_t)sc * sizeof(RarePost));
            fclose(rf);
            unlink(shard_paths[s]);
        } else {
            all = shard_bufs[s];
        }
        if (sc > 1) qsort(all, (size_t)sc, sizeof(RarePost), cmp_rare_post);

        uint64_t i = 0;
        while (i < sc) {
            uint32_t rtid = all[i].rtid;
            uint64_t j = i + 1;
            while (j < sc && all[j].rtid == rtid) j++;
            p_tmp.len = 0;
            uint32_t prev = 0;
            for (uint64_t k = i; k < j; k++) {
                bb_put_uvarint(&p_tmp, all[k].doc_id - prev);
                bb_put_uvarint(&p_tmp, cube_old_to_new[all[k].cube_id]);
                prev = all[k].doc_id;
            }
            rt_post_off[rtid] = rare_pos;
            rt_num_docs[rtid] = (uint32_t)(j - i);
            if (p_tmp.len > 64) {
                uint32_t csz = 0;
                write_zstd_buf(f_rare, p_tmp.data, p_tmp.len, &csz, 3);
                rt_comp_len[rtid] = csz | 0x80000000u;
                rare_pos += csz;
            } else {
                write_exact(f_rare, p_tmp.data, p_tmp.len);
                rt_comp_len[rtid] = (uint32_t)p_tmp.len;
                rare_pos += p_tmp.len;
            }
            i = j;
        }
        free(all);
    }
    free(p_tmp.data);
    free(cube_old_to_new);

    /* Write 4-bucket paged metadata into rare.bin + build 8 KB alpha_rare_bloom for meta.bin! */
    uint32_t b_cnt[NUM_RARE_BUCKETS] = {0}, b_start[NUM_RARE_BUCKETS] = {0};
    uint64_t alpha_bloom[RARE_BLOOM_WORDS];
    memset(alpha_bloom, 0, sizeof(alpha_bloom));

    for (uint32_t lex = 0; lex < num_rare; lex++) {
        uint32_t rtid = rare_lex_order[lex];
        const char *rs = (const char *)(rare_st.blob.data + rare_st.entries[rtid].off);
        uint32_t rl = rare_st.entries[rtid].len;
        int bkt = classify_rare_bucket(rs, rl);
        b_cnt[bkt]++;
        if (bkt == RARE_BUCKET_ALPHA) alpha_bloom_set(alpha_bloom, rs, rl);
    }
    uint32_t acc = 0;
    for (int b = 0; b < NUM_RARE_BUCKETS; b++) { b_start[b] = acc; acc += b_cnt[b]; }

    uint32_t total_pages = 0;
    for (int b = 0; b < NUM_RARE_BUCKETS; b++) {
        rh.bucket_count[b] = b_cnt[b];
        rh.bucket_first_page[b] = total_pages;
        uint32_t np = (b_cnt[b] + RARE_PAGE_TOKS - 1) / RARE_PAGE_TOKS;
        rh.bucket_num_pages[b] = np;
        total_pages += np;
    }
    rh.total_pages = total_pages;
    RarePageDir *pdir = xcalloc(total_pages ? total_pages : 1, sizeof(RarePageDir));

    uint32_t pid = 0;
    for (int b = 0; b < NUM_RARE_BUCKETS; b++) {
        uint32_t rem = b_cnt[b];
        uint32_t off_in_b = 0;
        while (rem > 0) {
            uint32_t pcnt = rem > RARE_PAGE_TOKS ? RARE_PAGE_TOKS : rem;
            RareTokEntry *ents = xcalloc(pcnt, sizeof(RareTokEntry));
            ByteBuf strs = {0};
            for (uint32_t i = 0; i < pcnt; i++) {
                uint32_t lex = b_start[b] + off_in_b + i;
                uint32_t rtid = rare_lex_order[lex];
                StrEntry *se = &rare_st.entries[rtid];
                if (i == 0) {
                    size_t kl = se->len < 24 ? se->len : 24;
                    memcpy(pdir[pid].first_key, rare_st.blob.data + se->off, kl);
                    pdir[pid].first_key_len = (uint16_t)kl;
                }
                ents[i] = (RareTokEntry){
                    (uint32_t)strs.len, (uint16_t)se->len, 0,
                    rt_post_off[lex], rt_comp_len[lex], rt_num_docs[lex]
                };
                bb_append(&strs, rare_st.blob.data + se->off, se->len);
            }
            ByteBuf mb = {0};
            bb_append(&mb, ents, (size_t)pcnt * sizeof(RareTokEntry));
            bb_append(&mb, strs.data, strs.len);
            pdir[pid].count = pcnt;
            pdir[pid].file_off = rare_pos;
            pdir[pid].uncomp_len = (uint32_t)mb.len;
            write_zstd_buf(f_rare, mb.data, mb.len, &pdir[pid].comp_len, 3);
            rare_pos += pdir[pid].comp_len;
            free(mb.data); free(ents); free(strs.data);
            pid++;
            off_in_b += pcnt;
            rem -= pcnt;
        }
    }
    rh.page_dir_off = rare_pos;
    write_exact(f_rare, pdir, (size_t)total_pages * sizeof(RarePageDir));
    rare_pos += (uint64_t)total_pages * sizeof(RarePageDir);
    free(pdir);
    free(rt_post_off); free(rt_comp_len); free(rt_num_docs);
    fseek(f_rare, 0, SEEK_SET);
    write_exact(f_rare, &rh, sizeof(rh));
    fclose(f_rare);
    fprintf(stderr, "[load] wrote rare.bin (%.2fs): %.2f MB (digit=%u hex=%u alpha=%u mixed=%u, pages=%u)\n",
            now_sec() - t0, (double)rare_pos / (1024.0 * 1024.0),
            b_cnt[0], b_cnt[1], b_cnt[2], b_cnt[3], total_pages);

    /* ---- PHASE 3b: Build & Write trgm.bin (Trigram Index over RARE_BUCKET_MIXED) ---- */
    snprintf(path_buf, sizeof(path_buf), "%s/trgm.bin", out_dir);
    FILE *f_trgm = fopen(path_buf, "wb");
    if (!f_trgm) die("cannot open trgm.bin");

    uint32_t num_mixed = b_cnt[RARE_BUCKET_MIXED];
    uint32_t mixed_base = b_start[RARE_BUCKET_MIXED];
    uint32_t *tg_cnt = xcalloc(NUM_TRIGRAMS, sizeof(uint32_t));
    uint32_t *tg_last = xmalloc(NUM_TRIGRAMS * sizeof(uint32_t));
    memset(tg_last, 0xFF, NUM_TRIGRAMS * sizeof(uint32_t));

    for (uint32_t mi = 0; mi < num_mixed; mi++) {
        uint32_t rtid = rare_lex_order[mixed_base + mi];
        const StrEntry *se = &rare_st.entries[rtid];
        if (se->len < 3) continue;
        const char *rs = (const char *)(rare_st.blob.data + se->off);
        for (uint32_t p = 0; p + 3 <= se->len; p++) {
            int code = trgm_code(rs + p);
            if (code >= 0 && tg_last[code] != mi) {
                tg_last[code] = mi;
                tg_cnt[code]++;
            }
        }
    }
    uint64_t *tg_off = xmalloc((NUM_TRIGRAMS + 1) * sizeof(uint64_t));
    tg_off[0] = 0;
    for (uint32_t tg = 0; tg < NUM_TRIGRAMS; tg++) tg_off[tg + 1] = tg_off[tg] + tg_cnt[tg];
    uint64_t total_tg_pairs = tg_off[NUM_TRIGRAMS];

    uint32_t *tg_docs = xmalloc((total_tg_pairs ? total_tg_pairs : 1) * sizeof(uint32_t));
    uint64_t *tg_cur = xmalloc(NUM_TRIGRAMS * sizeof(uint64_t));
    memcpy(tg_cur, tg_off, NUM_TRIGRAMS * sizeof(uint64_t));
    memset(tg_last, 0xFF, NUM_TRIGRAMS * sizeof(uint32_t));

    for (uint32_t mi = 0; mi < num_mixed; mi++) {
        uint32_t rtid = rare_lex_order[mixed_base + mi];
        const StrEntry *se = &rare_st.entries[rtid];
        if (se->len < 3) continue;
        const char *rs = (const char *)(rare_st.blob.data + se->off);
        for (uint32_t p = 0; p + 3 <= se->len; p++) {
            int code = trgm_code(rs + p);
            if (code >= 0 && tg_last[code] != mi) {
                tg_last[code] = mi;
                tg_docs[tg_cur[code]++] = mi;
            }
        }
    }
    free(tg_cur); free(tg_last);
    free(rare_lex_order); free(rare_old_to_lex);

    TrgmHeader trgm_hdr = { CSEARCH_MAGIC, CSEARCH_VERSION, num_mixed, 0, 0 };
    write_exact(f_trgm, &trgm_hdr, sizeof(trgm_hdr));
    uint64_t trgm_pos = sizeof(trgm_hdr);
    uint32_t *tg_clen = xcalloc(NUM_TRIGRAMS, sizeof(uint32_t));
    ByteBuf tg_tmp = {0};
    ZSTD_CCtx *tg_cctx = ZSTD_createCCtx();
    uint8_t *tg_zbuf = NULL; size_t tg_zcap = 0;

    for (uint32_t tg = 0; tg < NUM_TRIGRAMS; tg++) {
        uint32_t cnt = tg_cnt[tg];
        if (cnt == 0) continue;
        const uint32_t *arr = tg_docs + tg_off[tg];
        tg_tmp.len = 0;
        uint32_t prev = 0;
        for (uint32_t i = 0; i < cnt; i++) {
            bb_put_uvarint(&tg_tmp, arr[i] - prev);
            prev = arr[i];
        }
        if (tg_tmp.len > 64) {
            size_t bnd = ZSTD_compressBound(tg_tmp.len);
            if (bnd > tg_zcap) { tg_zcap = bnd; tg_zbuf = xrealloc(tg_zbuf, tg_zcap); }
            size_t csz = ZSTD_compressCCtx(tg_cctx, tg_zbuf, bnd, tg_tmp.data, tg_tmp.len, 3);
            if (ZSTD_isError(csz)) die(ZSTD_getErrorName(csz));
            write_exact(f_trgm, tg_zbuf, csz);
            tg_clen[tg] = (uint32_t)csz | 0x80000000u;
            trgm_pos += csz;
        } else {
            write_exact(f_trgm, tg_tmp.data, tg_tmp.len);
            tg_clen[tg] = (uint32_t)tg_tmp.len;
            trgm_pos += tg_tmp.len;
        }
    }
    ZSTD_freeCCtx(tg_cctx);
    free(tg_zbuf); free(tg_tmp.data); free(tg_docs); free(tg_off);

    /* Write ZSTD-compressed dir: [tg_clen[NUM_TRIGRAMS], tg_cnt[NUM_TRIGRAMS]] */
    uint32_t *tg_dir_raw = xmalloc(2 * NUM_TRIGRAMS * sizeof(uint32_t));
    memcpy(tg_dir_raw, tg_clen, NUM_TRIGRAMS * sizeof(uint32_t));
    memcpy(tg_dir_raw + NUM_TRIGRAMS, tg_cnt, NUM_TRIGRAMS * sizeof(uint32_t));
    trgm_hdr.dir_off = trgm_pos;
    write_zstd_buf(f_trgm, tg_dir_raw, 2 * NUM_TRIGRAMS * sizeof(uint32_t), &trgm_hdr.dir_comp_len, 3);
    trgm_pos += trgm_hdr.dir_comp_len;
    free(tg_dir_raw); free(tg_clen); free(tg_cnt);

    fseek(f_trgm, 0, SEEK_SET);
    write_exact(f_trgm, &trgm_hdr, sizeof(trgm_hdr));
    fclose(f_trgm);
    fprintf(stderr, "[load] wrote trgm.bin (%.2fs): %.2f MB (mixed=%u, pairs=%llu, dir=%.1f KB)\n",
            now_sec() - t0, (double)trgm_pos / (1024.0 * 1024.0),
            num_mixed, (unsigned long long)total_tg_pairs, (double)trgm_hdr.dir_comp_len / 1024.0);

    /* ---- PHASE 4: Write traces.bin ---- */
    snprintf(path_buf, sizeof(path_buf), "%s/traces.bin", out_dir);
    FILE *f_traces = fopen(path_buf, "wb");
    if (!f_traces) die("cannot open traces.bin");
    if (tpl_trace_map.count > 1) {
        qsort(tpl_trace_map.entries, tpl_trace_map.count, sizeof(TplTraceMapEntry), cmp_tpl_trace_entry);
    }
    TraceHeader th = {
        CSEARCH_MAGIC, CSEARCH_VERSION, num_traces,
        svc_st.count, tpl_trace_map.count, bitset_words
    };
    SvcTraceEntry *svc_te = xcalloc(svc_st.count ? svc_st.count : 1, sizeof(SvcTraceEntry));
    TplTraceEntry *tpl_te = xcalloc(tpl_trace_map.count ? tpl_trace_map.count : 1, sizeof(TplTraceEntry));
    uint64_t tr_pos = sizeof(th) + (uint64_t)svc_st.count * sizeof(SvcTraceEntry)
                    + (uint64_t)tpl_trace_map.count * sizeof(TplTraceEntry);
    write_exact(f_traces, &th, sizeof(th));
    write_exact(f_traces, svc_te, (size_t)svc_st.count * sizeof(SvcTraceEntry));
    write_exact(f_traces, tpl_te, (size_t)tpl_trace_map.count * sizeof(TplTraceEntry));

    size_t bbytes_sz = (size_t)bitset_words * sizeof(uint64_t);
    for (uint32_t s = 0; s < svc_st.count; s++) {
        svc_te[s].file_off = tr_pos;
        if (bbytes_sz > 0) {
            write_zstd_buf(f_traces, svc_trace_bits[s], bbytes_sz, &svc_te[s].comp_len, 3);
            tr_pos += svc_te[s].comp_len;
        }
    }
    for (uint32_t i = 0; i < tpl_trace_map.count; i++) {
        tpl_te[i].token_tpl_id = tpl_trace_map.entries[i].token_tpl_id;
        tpl_te[i].svc_id = tpl_trace_map.entries[i].svc_id;
        tpl_te[i].file_off = tr_pos;
        if (bbytes_sz > 0) {
            write_zstd_buf(f_traces, tpl_trace_map.entries[i].bits, bbytes_sz, &tpl_te[i].comp_len, 3);
            tr_pos += tpl_te[i].comp_len;
        }
    }
    fseek(f_traces, sizeof(th), SEEK_SET);
    write_exact(f_traces, svc_te, (size_t)svc_st.count * sizeof(SvcTraceEntry));
    write_exact(f_traces, tpl_te, (size_t)tpl_trace_map.count * sizeof(TplTraceEntry));
    fclose(f_traces);
    fprintf(stderr, "[load] wrote traces.bin (%.2fs): %.2f MB (traces=%u tpl_traces=%u)\n",
            now_sec() - t0, (double)tr_pos / (1024.0 * 1024.0), num_traces, tpl_trace_map.count);

    /* ---- PHASE 5: Write cube.bin (separate uncached data file!) + meta.bin (pure metadata!) ---- */
    snprintf(path_buf, sizeof(path_buf), "%s/cube.bin", out_dir);
    FILE *f_cube = fopen(path_buf, "wb");
    if (!f_cube) die("cannot open cube.bin");
    uint32_t cube_uncomp = (uint32_t)((size_t)cube_map.count * sizeof(CubeRow));
    uint32_t cube_comp = 0;
    write_exact(f_cube, &cube_uncomp, 4);
    write_zstd_buf(f_cube, cube_rows, cube_uncomp, &cube_comp, 3);
    fclose(f_cube);
    fprintf(stderr, "[load] wrote cube.bin (%.2fs): %.1f KB compressed (%u rows)\n",
            now_sec() - t0, (double)(cube_comp + 4) / 1024.0, cube_map.count);

    ByteBuf dict_strs = {0};
    uint32_t *svc_offs = xmalloc((svc_st.count + 1) * sizeof(uint32_t));
    for (uint32_t i = 0; i < svc_st.count; i++) {
        svc_offs[i] = (uint32_t)dict_strs.len;
        bb_append(&dict_strs, svc_st.blob.data + svc_st.entries[i].off, svc_st.entries[i].len + 1);
    }
    svc_offs[svc_st.count] = (uint32_t)dict_strs.len;

    uint32_t *sev_offs = xmalloc((sev_st.count + 1) * sizeof(uint32_t));
    for (uint32_t i = 0; i < sev_st.count; i++) {
        sev_offs[i] = (uint32_t)dict_strs.len;
        bb_append(&dict_strs, sev_st.blob.data + sev_st.entries[i].off, sev_st.entries[i].len + 1);
    }
    sev_offs[sev_st.count] = (uint32_t)dict_strs.len;

    uint32_t *scope_offs = xmalloc((scope_st.count + 1) * sizeof(uint32_t));
    for (uint32_t i = 0; i < scope_st.count; i++) {
        scope_offs[i] = (uint32_t)dict_strs.len;
        bb_append(&dict_strs, scope_st.blob.data + scope_st.entries[i].off, scope_st.entries[i].len + 1);
    }
    scope_offs[scope_st.count] = (uint32_t)dict_strs.len;

    CoreVocabEntry *cv = xcalloc(num_core_vocab ? num_core_vocab : 1, sizeof(CoreVocabEntry));
    ByteBuf cv_strs = {0};
    for (uint32_t i = 0; i < num_core_vocab; i++) {
        StrEntry *se = &core_st.entries[core_order[i]];
        cv[i].str_off = (uint32_t)cv_strs.len;
        cv[i].str_len = (uint16_t)se->len;
        cv[i].doc_freq = se->extra1;
        bb_append(&cv_strs, core_st.blob.data + se->off, se->len + 1);
    }

    TokenTplEntry *tt_entries = xcalloc(final_sq.count ? final_sq.count : 1, sizeof(TokenTplEntry));
    for (uint32_t i = 0; i < final_sq.count; i++) {
        tt_entries[i] = (TokenTplEntry){
            final_sq.entries[i].off, (uint16_t)final_sq.entries[i].len,
            final_sq.entries[i].var_count, final_sq.entries[i].first_block,
            final_sq.entries[i].last_block, final_sq.entries[i].doc_count
        };
    }

    TextTplEntry *xt_entries = xcalloc(text_tpl_st.count ? text_tpl_st.count : 1, sizeof(TextTplEntry));
    ByteBuf xt_blob = {0};
    for (uint32_t i = 0; i < text_tpl_st.count; i++) {
        StrEntry *se = &text_tpl_st.entries[i];
        xt_entries[i] = (TextTplEntry){ (uint32_t)xt_blob.len, se->len, (uint32_t)se->extra1, (uint16_t)se->extra2, 0 };
        bb_append(&xt_blob, text_tpl_st.blob.data + se->off, se->len);
    }

    MetaHeader mh = {
        .magic = CSEARCH_MAGIC, .version = CSEARCH_VERSION,
        .total_docs = total_docs, .min_ts_ns = global_min_ts, .max_ts_ns = global_max_ts,
        .base_minute = base_minute, .num_minutes = num_minutes,
        .num_services = svc_st.count, .num_severities = sev_st.count, .num_scopes = scope_st.count,
        .num_core_vocab = num_core_vocab, .num_token_tpls = final_sq.count, .num_text_tpls = text_tpl_st.count,
        .num_cube_rows = cube_map.count, .num_blocks = num_blocks,
        .num_traces = num_traces, .num_tpl_traces = tpl_trace_map.count,
        .total_tpl_tokens = (uint32_t)final_sq.pool_len,
        .core_str_bytes = (uint32_t)cv_strs.len, .text_tpl_bytes = (uint32_t)xt_blob.len,
        .dict_str_bytes = (uint32_t)dict_strs.len, ._pad = 0,
        .avg_doc_len = (double)total_tokens_sum / (double)total_docs,
        .rare_hdr = rh,
        .trgm_hdr = trgm_hdr
    };
    memcpy(mh.alpha_rare_bloom, alpha_bloom, sizeof(alpha_bloom));

    ByteBuf meta_raw = {0};
    bb_append(&meta_raw, &mh, sizeof(mh));
    bb_append(&meta_raw, svc_offs, (svc_st.count + 1) * sizeof(uint32_t));
    bb_append(&meta_raw, sev_offs, (sev_st.count + 1) * sizeof(uint32_t));
    bb_append(&meta_raw, scope_offs, (scope_st.count + 1) * sizeof(uint32_t));
    bb_append(&meta_raw, dict_strs.data, dict_strs.len);
    bb_append(&meta_raw, cv, (size_t)num_core_vocab * sizeof(CoreVocabEntry));
    bb_append(&meta_raw, cv_strs.data, cv_strs.len);
    bb_append(&meta_raw, tt_entries, (size_t)final_sq.count * sizeof(TokenTplEntry));
    bb_append(&meta_raw, final_sq.pool, final_sq.pool_len * sizeof(uint32_t));
    bb_append(&meta_raw, xt_entries, (size_t)text_tpl_st.count * sizeof(TextTplEntry));
    bb_append(&meta_raw, xt_blob.data, xt_blob.len);
    bb_append(&meta_raw, min_stats, (size_t)num_minutes * sizeof(MinuteStat));
    bb_append(&meta_raw, block_meta, (size_t)num_blocks * sizeof(BlockMeta));

    snprintf(path_buf, sizeof(path_buf), "%s/meta.bin", out_dir);
    FILE *f_meta = fopen(path_buf, "wb");
    if (!f_meta) die("cannot open meta.bin");
    uint32_t uncomp_meta = (uint32_t)meta_raw.len, comp_meta = 0;
    write_exact(f_meta, &uncomp_meta, 4);
    write_zstd_buf(f_meta, meta_raw.data, meta_raw.len, &comp_meta, 3);
    fclose(f_meta);

    fprintf(stderr, "[load] wrote meta.bin (%.2fs): %.1f KB compressed (%.1f KB raw) -- DONE in %.2fs!\n",
            now_sec() - t0, (double)(comp_meta + 4) / 1024.0, (double)uncomp_meta / 1024.0, now_sec() - t0);
    return 0;
}
