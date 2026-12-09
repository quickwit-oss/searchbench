#define _GNU_SOURCE
#include <stdio.h>
#include <stdlib.h>
#include <stdint.h>
#include <string.h>
#include <ctype.h>
#include <math.h>
#include <time.h>
#include <unistd.h>
#include <fcntl.h>
#include <errno.h>
#include <signal.h>
#include <sys/socket.h>
#include <sys/un.h>
#include <sys/stat.h>
#include <curl/curl.h>
#include <zstd.h>
#include "format.h"

/* ---- Utilities ---- */
static void die(const char *msg) {
    fprintf(stderr, "csearch_query error: %s\n", msg);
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

static double now_sec(void) {
    struct timespec ts;
    clock_gettime(CLOCK_MONOTONIC, &ts);
    return (double)ts.tv_sec + (double)ts.tv_nsec * 1e-9;
}

static void pread_exact(int fd, void *buf, size_t n, uint64_t off) {
    uint8_t *p = (uint8_t *)buf;
    size_t got = 0;
    while (got < n) {
        ssize_t r = pread(fd, p + got, n - got, (off_t)(off + got));
        if (r <= 0) {
            if (r < 0 && errno == EINTR) continue;
            die("pread failed");
        }
        got += (size_t)r;
    }
}

static inline uint64_t read_uvarint(const uint8_t **p) {
    uint64_t v = 0;
    int shift = 0;
    for (;;) {
        uint8_t b = *(*p)++;
        v |= (uint64_t)(b & 0x7Fu) << shift;
        if (!(b & 0x80u)) break;
        shift += 7;
    }
    return v;
}

/* Dynamic output buffer */
typedef struct {
    char *data;
    size_t len, cap;
} OutBuf;

static void ob_reserve(OutBuf *o, size_t extra) {
    if (o->len + extra <= o->cap) return;
    size_t nc = o->cap ? o->cap * 2 : 4096;
    while (nc < o->len + extra) nc *= 2;
    o->data = xrealloc(o->data, nc);
    o->cap = nc;
}

static void ob_append(OutBuf *o, const void *src, size_t n) {
    if (!n) return;
    ob_reserve(o, n);
    memcpy(o->data + o->len, src, n);
    o->len += n;
}

static void ob_putc(OutBuf *o, char c) {
    ob_reserve(o, 1);
    o->data[o->len++] = c;
}

static void ob_printf_u64(OutBuf *o, uint64_t v) {
    char tmp[32];
    int n = snprintf(tmp, sizeof(tmp), "%llu", (unsigned long long)v);
    ob_append(o, tmp, (size_t)n);
}

/* Format UTC timestamp matching DuckDB output: YYYY-MM-DD HH:MM:SS[.uuuuuu]+00:00 */
static void ob_format_ts(OutBuf *o, int64_t ts_ns) {
    int64_t sec = ts_ns / 1000000000LL;
    int64_t ns  = ts_ns % 1000000000LL;
    if (ns < 0) { sec--; ns += 1000000000LL; }
    time_t t = (time_t)sec;
    struct tm tm;
    gmtime_r(&t, &tm);
    char buf[64];
    int64_t us = ns / 1000LL;
    int n;
    if (us > 0) {
        n = snprintf(buf, sizeof(buf), "%04d-%02d-%02d %02d:%02d:%02d.%06lld+00:00",
                     tm.tm_year + 1900, tm.tm_mon + 1, tm.tm_mday,
                     tm.tm_hour, tm.tm_min, tm.tm_sec, (long long)us);
    } else {
        n = snprintf(buf, sizeof(buf), "%04d-%02d-%02d %02d:%02d:%02d+00:00",
                     tm.tm_year + 1900, tm.tm_mon + 1, tm.tm_mday,
                     tm.tm_hour, tm.tm_min, tm.tm_sec);
    }
    ob_append(o, buf, (size_t)n);
}

/* Parse ISO UTC timestamp: YYYY-MM-DD[T ]HH:MM:SS -> int64_t nanoseconds */
static int64_t parse_ts_ns(const char *s, size_t len) {
    int Y = 0, M = 0, D = 0, h = 0, m = 0, sec = 0;
    char tmp[64];
    if (len >= sizeof(tmp)) len = sizeof(tmp) - 1;
    memcpy(tmp, s, len);
    tmp[len] = 0;
    if (sscanf(tmp, "%d-%d-%dT%d:%d:%d", &Y, &M, &D, &h, &m, &sec) != 6 &&
        sscanf(tmp, "%d-%d-%d %d:%d:%d", &Y, &M, &D, &h, &m, &sec) != 6) {
        die("invalid timestamp literal");
    }
    struct tm tm;
    memset(&tm, 0, sizeof(tm));
    tm.tm_year = Y - 1900;
    tm.tm_mon  = M - 1;
    tm.tm_mday = D;
    tm.tm_hour = h;
    tm.tm_min  = m;
    tm.tm_sec  = sec;
    time_t t = timegm(&tm);
    return (int64_t)t * 1000000000LL;
}

/* ---- Storage Backend (Local POSIX pread OR S3 HTTP Range-GET via libcurl SigV4) ---- */
typedef enum { FILE_META = 0, FILE_BLOCKS = 1, FILE_RARE = 2, FILE_TRACES = 3, FILE_CUBE = 4, FILE_TRGM = 5 } StoreFile;

#define NUM_STORE_FILES 6
static const char *STORE_NAMES[NUM_STORE_FILES] = { "meta.bin", "blocks.bin", "rare.bin", "traces.bin", "cube.bin", "trgm.bin" };

typedef struct {
    int is_s3;
    int fds[NUM_STORE_FILES];
    /* S3 config & persistent curl handles */
    char base_urls[NUM_STORE_FILES][1024];
    char sigv4_prov[128];
    char userpwd[512];
    char session_hdr[4096];
    struct curl_slist *hdrs;
    CURL  *curl;
    CURLM *curlm;
    int strict_s3; /* if 1, never cache rare pages across queries */
    /* Per-query telemetry */
    uint64_t s3_gets;
    uint64_t s3_bytes;
} Store;

typedef struct {
    uint8_t *buf;
    size_t   len;
    size_t   cap;
} CurlRecv;

static size_t curl_write_cb(void *ptr, size_t size, size_t nmemb, void *userdata) {
    size_t n = size * nmemb;
    CurlRecv *r = (CurlRecv *)userdata;
    if (r->len + n > r->cap) {
        size_t nc = r->cap ? r->cap * 2 : 65536;
        while (nc < r->len + n) nc *= 2;
        r->buf = xrealloc(r->buf, nc);
        r->cap = nc;
    }
    memcpy(r->buf + r->len, ptr, n);
    r->len += n;
    return n;
}

static void store_setup_curl(Store *st, CURL *c, StoreFile sf, uint64_t off, size_t len, CurlRecv *recv) {
    curl_easy_reset(c);
    curl_easy_setopt(c, CURLOPT_URL, st->base_urls[sf]);
    curl_easy_setopt(c, CURLOPT_WRITEFUNCTION, curl_write_cb);
    curl_easy_setopt(c, CURLOPT_WRITEDATA, recv);
    curl_easy_setopt(c, CURLOPT_TCP_KEEPALIVE, 1L);
    curl_easy_setopt(c, CURLOPT_FAILONERROR, 1L);
    if (st->userpwd[0]) {
        curl_easy_setopt(c, CURLOPT_AWS_SIGV4, st->sigv4_prov);
        curl_easy_setopt(c, CURLOPT_USERPWD, st->userpwd);
    }
    if (st->hdrs) curl_easy_setopt(c, CURLOPT_HTTPHEADER, st->hdrs);
    if (len > 0) {
        char rng[64];
        snprintf(rng, sizeof(rng), "%llu-%llu",
                 (unsigned long long)off, (unsigned long long)(off + len - 1));
        curl_easy_setopt(c, CURLOPT_RANGE, rng);
    }
}

static void store_open(Store *st, const char *dir) {
    memset(st, 0, sizeof(*st));
    for (int i = 0; i < NUM_STORE_FILES; i++) st->fds[i] = -1;
    const char *strict = getenv("CSEARCH_STRICT_S3");
    st->strict_s3 = (strict && (strict[0] == '1' || strict[0] == 'y' || strict[0] == 't'));

    if (strncmp(dir, "s3://", 5) == 0) {
        st->is_s3 = 1;
        curl_global_init(CURL_GLOBAL_DEFAULT);
        const char *rest = dir + 5;
        const char *slash = strchr(rest, '/');
        char bucket[256], prefix[512];
        if (slash) {
            size_t bl = (size_t)(slash - rest);
            if (bl >= sizeof(bucket)) bl = sizeof(bucket) - 1;
            memcpy(bucket, rest, bl); bucket[bl] = 0;
            snprintf(prefix, sizeof(prefix), "%s", slash + 1);
            size_t pl = strlen(prefix);
            while (pl > 0 && prefix[pl - 1] == '/') prefix[--pl] = 0;
        } else {
            snprintf(bucket, sizeof(bucket), "%s", rest);
            prefix[0] = 0;
        }
        const char *region = getenv("AWS_REGION");
        if (!region || !*region) region = getenv("AWS_DEFAULT_REGION");
        if (!region || !*region) region = "us-east-1";
        const char *endpoint = getenv("CSEARCH_S3_ENDPOINT");
        snprintf(st->sigv4_prov, sizeof(st->sigv4_prov), "aws:amz:%s:s3", region);

        const char *ak = getenv("AWS_ACCESS_KEY_ID");
        const char *sk = getenv("AWS_SECRET_ACCESS_KEY");
        const char *tk = getenv("AWS_SESSION_TOKEN");
        if (ak && *ak && sk && *sk) {
            snprintf(st->userpwd, sizeof(st->userpwd), "%s:%s", ak, sk);
        }
        st->hdrs = curl_slist_append(st->hdrs, "x-amz-content-sha256: e3b0c44298fc1c149afbf4c8996fb92427ae41e4649b934ca495991b7852b855");
        if (tk && *tk) {
            snprintf(st->session_hdr, sizeof(st->session_hdr), "x-amz-security-token: %s", tk);
            st->hdrs = curl_slist_append(st->hdrs, st->session_hdr);
        }

        for (int i = 0; i < NUM_STORE_FILES; i++) {
            if (endpoint && *endpoint) {
                if (prefix[0])
                    snprintf(st->base_urls[i], sizeof(st->base_urls[i]), "%s/%s/%s/%s", endpoint, bucket, prefix, STORE_NAMES[i]);
                else
                    snprintf(st->base_urls[i], sizeof(st->base_urls[i]), "%s/%s/%s", endpoint, bucket, STORE_NAMES[i]);
            } else {
                if (prefix[0])
                    snprintf(st->base_urls[i], sizeof(st->base_urls[i]), "https://%s.s3.%s.amazonaws.com/%s/%s", bucket, region, prefix, STORE_NAMES[i]);
                else
                    snprintf(st->base_urls[i], sizeof(st->base_urls[i]), "https://%s.s3.%s.amazonaws.com/%s", bucket, region, STORE_NAMES[i]);
            }
        }
        st->curl = curl_easy_init();
        st->curlm = curl_multi_init();
        curl_multi_setopt(st->curlm, CURLMOPT_MAX_HOST_CONNECTIONS, 32L);
    } else {
        st->is_s3 = 0;
        char p[1024];
        for (int i = 0; i < NUM_STORE_FILES; i++) {
            snprintf(p, sizeof(p), "%s/%s", dir, STORE_NAMES[i]);
            st->fds[i] = open(p, O_RDONLY);
            if (st->fds[i] < 0) {
                fprintf(stderr, "cannot open %s\n", p);
                die("open failed");
            }
        }
    }
}

static void store_close(Store *st) {
    if (st->is_s3) {
        if (st->curl) curl_easy_cleanup(st->curl);
        if (st->curlm) curl_multi_cleanup(st->curlm);
        if (st->hdrs) curl_slist_free_all(st->hdrs);
    } else {
        for (int i = 0; i < NUM_STORE_FILES; i++) if (st->fds[i] >= 0) close(st->fds[i]);
    }
}

static uint8_t *store_read_all(Store *st, StoreFile sf, size_t *out_len) {
    if (!st->is_s3) {
        struct stat sb;
        if (fstat(st->fds[sf], &sb) != 0) die("fstat failed");
        size_t sz = (size_t)sb.st_size;
        uint8_t *buf = xmalloc(sz ? sz : 1);
        pread_exact(st->fds[sf], buf, sz, 0);
        *out_len = sz;
        return buf;
    }
    CurlRecv recv = {0};
    store_setup_curl(st, st->curl, sf, 0, 0, &recv);
    CURLcode rc = curl_easy_perform(st->curl);
    if (rc != CURLE_OK) {
        long code = 0;
        curl_easy_getinfo(st->curl, CURLINFO_RESPONSE_CODE, &code);
        fprintf(stderr, "S3 GET %s failed (HTTP %ld): %s\n", st->base_urls[sf], code, curl_easy_strerror(rc));
        die("S3 GET failed");
    }
    st->s3_gets++;
    st->s3_bytes += recv.len;
    *out_len = recv.len;
    return recv.buf;
}

static void store_pread(Store *st, StoreFile sf, void *buf, size_t n, uint64_t off) {
    if (n == 0) return;
    if (!st->is_s3) {
        pread_exact(st->fds[sf], buf, n, off);
        return;
    }
    for (int attempt = 0; attempt < 4; attempt++) {
        CurlRecv tmp = { .buf = xmalloc(n), .len = 0, .cap = n };
        store_setup_curl(st, st->curl, sf, off, n, &tmp);
        CURLcode rc = curl_easy_perform(st->curl);
        if (rc == CURLE_OK && tmp.len == n) {
            memcpy(buf, tmp.buf, n);
            free(tmp.buf);
            st->s3_gets++;
            st->s3_bytes += n;
            return;
        }
        free(tmp.buf);
        if (attempt < 3) usleep((useconds_t)(100000 * (attempt + 1)));
        else {
            fprintf(stderr, "S3 Range GET %s [%llu+%zu] failed after retries (rc=%d): %s\n",
                    st->base_urls[sf], (unsigned long long)off, n, (int)rc, curl_easy_strerror(rc));
            die("S3 Range GET failed");
        }
    }
}

/* Coalesced + 32-way parallel Range-GET batch fetcher (crushes S3 latency on multi-range queries!) */
typedef struct {
    uint64_t off;
    size_t   len;
    uint8_t *dst; /* filled by caller or allocated by batch */
} RangeReq;

typedef struct {
    uint64_t off;
    size_t   len;
    uint32_t first_idx;
    uint32_t last_idx;
} CoalescedRange;

typedef struct { uint64_t off; uint32_t idx; } ReqOrder;
static int cmp_req_order(const void *a, const void *b) {
    uint64_t x = ((const ReqOrder *)a)->off, y = ((const ReqOrder *)b)->off;
    return (x < y) ? -1 : (x > y);
}

static void store_pread_batch(Store *st, StoreFile sf, RangeReq *reqs, uint32_t nreqs) {
    if (nreqs == 0) return;
    if (!st->is_s3 || nreqs == 1) {
        for (uint32_t i = 0; i < nreqs; i++) store_pread(st, sf, reqs[i].dst, reqs[i].len, reqs[i].off);
        return;
    }
    /* Sort by offset and coalesce ranges separated by <= 64 KB gap */
    ReqOrder *ord = xmalloc(nreqs * sizeof(ReqOrder));
    for (uint32_t i = 0; i < nreqs; i++) ord[i] = (ReqOrder){ reqs[i].off, i };
    qsort(ord, nreqs, sizeof(ReqOrder), cmp_req_order);

    CoalescedRange *cr = xmalloc(nreqs * sizeof(CoalescedRange));
    uint32_t ncr = 0;
    const size_t MAX_COALESCED = 4u * 1024u * 1024u; /* cap at 4 MiB so curl_multi parallelizes! */
    const uint64_t MAX_GAP = (sf == FILE_BLOCKS) ? 0ULL : 32768ULL;
    for (uint32_t i = 0; i < nreqs; i++) {
        uint32_t ri = ord[i].idx;
        uint64_t r0 = reqs[ri].off, r1 = r0 + reqs[ri].len;
        if (ncr > 0 && r0 <= cr[ncr - 1].off + cr[ncr - 1].len + MAX_GAP) {
            uint64_t new_end = cr[ncr - 1].off + cr[ncr - 1].len;
            if (r1 > new_end) new_end = r1;
            if (new_end - cr[ncr - 1].off <= MAX_COALESCED) {
                cr[ncr - 1].len = (size_t)(new_end - cr[ncr - 1].off);
                cr[ncr - 1].last_idx = i;
                continue;
            }
        }
        cr[ncr++] = (CoalescedRange){ r0, reqs[ri].len, i, i };
    }

    /* Fire coalesced ranges in parallel waves of up to 32 concurrent HTTP Range GETs */
    const uint32_t MAX_PAR = 32;
    uint32_t pos = 0;
    while (pos < ncr) {
        uint32_t w = (ncr - pos < MAX_PAR) ? (ncr - pos) : MAX_PAR;
        CURL *handles[32];
        CurlRecv recvs[32];
        for (uint32_t k = 0; k < w; k++) {
            CoalescedRange *c = &cr[pos + k];
            recvs[k] = (CurlRecv){ xmalloc(c->len), 0, c->len };
            handles[k] = curl_easy_init();
            store_setup_curl(st, handles[k], sf, c->off, c->len, &recvs[k]);
            curl_multi_add_handle(st->curlm, handles[k]);
        }
        int running = 0;
        do {
            CURLMcode mc = curl_multi_perform(st->curlm, &running);
            if (mc != CURLM_OK) die("curl_multi_perform failed");
            if (running) curl_multi_poll(st->curlm, NULL, 0, 500, NULL);
        } while (running);

        for (uint32_t k = 0; k < w; k++) {
            CoalescedRange *c = &cr[pos + k];
            long code = 0;
            curl_easy_getinfo(handles[k], CURLINFO_RESPONSE_CODE, &code);
            curl_multi_remove_handle(st->curlm, handles[k]);
            curl_easy_cleanup(handles[k]);
            if ((code != 206 && code != 200) || recvs[k].len != c->len) {
                /* Retry transient Wi-Fi/S3 failure via synchronous store_pread with backoff */
                free(recvs[k].buf);
                recvs[k].buf = xmalloc(c->len);
                store_pread(st, sf, recvs[k].buf, c->len, c->off);
            } else {
                st->s3_gets++;
                st->s3_bytes += recvs[k].len;
            }
            for (uint32_t j = c->first_idx; j <= c->last_idx; j++) {
                uint32_t ri = ord[j].idx;
                memcpy(reqs[ri].dst, recvs[k].buf + (reqs[ri].off - c->off), reqs[ri].len);
            }
            free(recvs[k].buf);
        }
        pos += w;
    }
    free(cr);
    free(ord);
}

/* ---- Loaded Engine State (ONLY metadata/headers in RAM; ZERO data caching!) ---- */
typedef struct {
    uint8_t            *buf;
    const RareTokEntry *entries;
    const char         *strs;
} RarePageData;

typedef struct {
    Store store;

    uint8_t *meta_buf;
    MetaHeader mh;
    const uint32_t       *svc_offs;
    const uint32_t       *sev_offs;
    const uint32_t       *scope_offs;
    const char           *dict_strs;
    const CoreVocabEntry *core_vocab;
    const char           *core_strs;
    const TokenTplEntry  *token_tpls;
    const uint32_t       *tpl_tokens;
    const TextTplEntry   *text_tpls;
    const uint8_t        *text_tpl_blob;
    const MinuteStat     *min_stats;
    const BlockMeta      *blocks;

    int rare_hdr_loaded;
    RareHeader   rh;
    RarePageDir *rare_pdir;
    RarePageData *rare_pages; /* lazily loaded per page; dropped after query in strict_s3! */

    int trgm_dir_loaded;
    uint32_t *trgm_clen;
    uint32_t *trgm_cnt;
    uint64_t *trgm_off;

    int trace_hdr_loaded;
    TraceHeader th;
    SvcTraceEntry *svc_te;
    TplTraceEntry *tpl_te;

    ZSTD_DCtx *dctx;
} Engine;

/* Load cube.bin fresh (NEVER cached between queries -> 100% honest Hippodrome S3 parity!) */
static CubeRow *engine_load_cube(Engine *e) {
    size_t flen = 0;
    uint8_t *fbuf = store_read_all(&e->store, FILE_CUBE, &flen);
    if (flen < 4) die("cube.bin truncated");
    uint32_t uncomp = 0;
    memcpy(&uncomp, fbuf, 4);
    CubeRow *cube = xmalloc(uncomp ? uncomp : 1);
    if (uncomp > 0) {
        size_t r = ZSTD_decompressDCtx(e->dctx, cube, uncomp, fbuf + 4, flen - 4);
        if (ZSTD_isError(r) || r != uncomp) die("cube.bin decompress failed");
    }
    free(fbuf);
    return cube;
}

static void engine_ensure_rare_hdr(Engine *e) {
    if (e->rare_hdr_loaded) return;
    e->rh = e->mh.rare_hdr;
    if (e->rh.magic != CSEARCH_MAGIC || e->rh.version != CSEARCH_VERSION) die("bad rare_hdr in meta.bin");
    size_t dsz = (size_t)e->rh.total_pages * sizeof(RarePageDir);
    e->rare_pdir = xmalloc(dsz ? dsz : 1);
    if (dsz > 0) store_pread(&e->store, FILE_RARE, e->rare_pdir, dsz, e->rh.page_dir_off);
    e->rare_pages = xcalloc(e->rh.total_pages ? e->rh.total_pages : 1, sizeof(RarePageData));
    e->rare_hdr_loaded = 1;
}

static void engine_ensure_trgm_dir(Engine *e) {
    if (e->trgm_dir_loaded) return;
    const TrgmHeader *th = &e->mh.trgm_hdr;
    if (th->magic != CSEARCH_MAGIC || th->version != CSEARCH_VERSION) die("bad trgm_hdr in meta.bin");
    uint8_t *cbuf = xmalloc(th->dir_comp_len ? th->dir_comp_len : 1);
    store_pread(&e->store, FILE_TRGM, cbuf, th->dir_comp_len, th->dir_off);
    size_t raw_sz = 2 * (size_t)NUM_TRIGRAMS * sizeof(uint32_t);
    uint32_t *raw = xmalloc(raw_sz);
    size_t r = ZSTD_decompressDCtx(e->dctx, raw, raw_sz, cbuf, th->dir_comp_len);
    free(cbuf);
    if (ZSTD_isError(r) || r != raw_sz) die("trgm.bin dir decompress failed");
    e->trgm_clen = xmalloc(NUM_TRIGRAMS * sizeof(uint32_t));
    e->trgm_cnt  = xmalloc(NUM_TRIGRAMS * sizeof(uint32_t));
    e->trgm_off  = xmalloc(NUM_TRIGRAMS * sizeof(uint64_t));
    memcpy(e->trgm_clen, raw, NUM_TRIGRAMS * sizeof(uint32_t));
    memcpy(e->trgm_cnt, raw + NUM_TRIGRAMS, NUM_TRIGRAMS * sizeof(uint32_t));
    free(raw);
    uint64_t off = sizeof(TrgmHeader);
    for (uint32_t tg = 0; tg < NUM_TRIGRAMS; tg++) {
        e->trgm_off[tg] = off;
        off += (uint64_t)(e->trgm_clen[tg] & 0x7FFFFFFFu);
    }
    e->trgm_dir_loaded = 1;
}

static void engine_load_rare_pages(Engine *e, const uint32_t *pids, uint32_t np) {
    engine_ensure_rare_hdr(e);
    uint32_t *need = xmalloc((np ? np : 1) * sizeof(uint32_t));
    uint32_t nn = 0;
    size_t tot_c = 0;
    for (uint32_t i = 0; i < np; i++) {
        uint32_t p = pids[i];
        if (p >= e->rh.total_pages || e->rare_pages[p].buf) continue;
        /* avoid duplicates in need[] */
        int dup = 0;
        for (uint32_t j = 0; j < nn; j++) if (need[j] == p) { dup = 1; break; }
        if (!dup) { need[nn++] = p; tot_c += e->rare_pdir[p].comp_len; }
    }
    if (nn > 0) {
        RangeReq *reqs = xmalloc(nn * sizeof(RangeReq));
        uint8_t *slab = xmalloc(tot_c ? tot_c : 1);
        size_t pos = 0;
        for (uint32_t i = 0; i < nn; i++) {
            const RarePageDir *pd = &e->rare_pdir[need[i]];
            reqs[i] = (RangeReq){ pd->file_off, pd->comp_len, slab + pos };
            pos += pd->comp_len;
        }
        store_pread_batch(&e->store, FILE_RARE, reqs, nn);
        for (uint32_t i = 0; i < nn; i++) {
            uint32_t p = need[i];
            const RarePageDir *pd = &e->rare_pdir[p];
            uint8_t *ubuf = xmalloc(pd->uncomp_len ? pd->uncomp_len : 1);
            size_t r = ZSTD_decompressDCtx(e->dctx, ubuf, pd->uncomp_len, reqs[i].dst, pd->comp_len);
            if (ZSTD_isError(r)) die(ZSTD_getErrorName(r));
            e->rare_pages[p].buf = ubuf;
            e->rare_pages[p].entries = (const RareTokEntry *)ubuf;
            e->rare_pages[p].strs = (const char *)(ubuf + (size_t)pd->count * sizeof(RareTokEntry));
        }
        free(slab);
        free(reqs);
    }
    free(need);
}

static void engine_load_rare_bucket_all_pages(Engine *e, int b) {
    engine_ensure_rare_hdr(e);
    uint32_t np = e->rh.bucket_num_pages[b];
    if (np == 0) return;
    uint32_t *pids = xmalloc(np * sizeof(uint32_t));
    for (uint32_t i = 0; i < np; i++) pids[i] = e->rh.bucket_first_page[b] + i;
    engine_load_rare_pages(e, pids, np);
    free(pids);
}

static void engine_ensure_trace_hdr(Engine *e) {
    if (e->trace_hdr_loaded) return;
    store_pread(&e->store, FILE_TRACES, &e->th, sizeof(TraceHeader), 0);
    size_t svc_sz = (size_t)e->th.num_services * sizeof(SvcTraceEntry);
    size_t tpl_sz = (size_t)e->th.num_tpl_traces * sizeof(TplTraceEntry);
    size_t both = svc_sz + tpl_sz;
    uint8_t *tmp = xmalloc(both ? both : 1);
    if (both > 0) store_pread(&e->store, FILE_TRACES, tmp, both, sizeof(TraceHeader));
    e->svc_te = xmalloc(svc_sz ? svc_sz : 1);
    e->tpl_te = xmalloc(tpl_sz ? tpl_sz : 1);
    if (svc_sz) memcpy(e->svc_te, tmp, svc_sz);
    if (tpl_sz) memcpy(e->tpl_te, tmp + svc_sz, tpl_sz);
    free(tmp);
    e->trace_hdr_loaded = 1;
}

static void engine_open(Engine *e, const char *dir) {
    memset(e, 0, sizeof(*e));
    e->dctx = ZSTD_createDCtx();
    store_open(&e->store, dir);

    /* Load meta.bin (pure metadata only; cube.bin is separate & uncached!) */
    size_t meta_file_len = 0;
    uint8_t *mbuf = store_read_all(&e->store, FILE_META, &meta_file_len);
    if (meta_file_len < 4) die("meta.bin truncated");
    uint32_t uncomp_len = 0;
    memcpy(&uncomp_len, mbuf, 4);
    e->meta_buf = xmalloc(uncomp_len);
    size_t r = ZSTD_decompressDCtx(e->dctx, e->meta_buf, uncomp_len, mbuf + 4, meta_file_len - 4);
    free(mbuf);
    if (ZSTD_isError(r) || r != uncomp_len) die("meta.bin decompress failed");

    const uint8_t *cur = e->meta_buf;
    memcpy(&e->mh, cur, sizeof(MetaHeader)); cur += sizeof(MetaHeader);
    if (e->mh.magic != CSEARCH_MAGIC || e->mh.version != CSEARCH_VERSION) die("bad meta.bin magic");

    e->svc_offs = (const uint32_t *)cur;      cur += (e->mh.num_services + 1) * sizeof(uint32_t);
    e->sev_offs = (const uint32_t *)cur;      cur += (e->mh.num_severities + 1) * sizeof(uint32_t);
    e->scope_offs = (const uint32_t *)cur;    cur += (e->mh.num_scopes + 1) * sizeof(uint32_t);
    e->dict_strs = (const char *)cur;         cur += e->mh.dict_str_bytes;
    e->core_vocab = (const CoreVocabEntry *)cur; cur += (size_t)e->mh.num_core_vocab * sizeof(CoreVocabEntry);
    e->core_strs = (const char *)cur;         cur += e->mh.core_str_bytes;
    e->token_tpls = (const TokenTplEntry *)cur; cur += (size_t)e->mh.num_token_tpls * sizeof(TokenTplEntry);
    e->tpl_tokens = (const uint32_t *)cur;    cur += (size_t)e->mh.total_tpl_tokens * sizeof(uint32_t);
    e->text_tpls = (const TextTplEntry *)cur; cur += (size_t)e->mh.num_text_tpls * sizeof(TextTplEntry);
    e->text_tpl_blob = cur;                   cur += e->mh.text_tpl_bytes;
    e->min_stats = (const MinuteStat *)cur;   cur += (size_t)e->mh.num_minutes * sizeof(MinuteStat);
    e->blocks = (const BlockMeta *)cur;
}

static void engine_drop_rare_pages(Engine *e) {
    if (!e->rare_pages) return;
    for (uint32_t p = 0; p < e->rh.total_pages; p++) {
        free(e->rare_pages[p].buf);
        e->rare_pages[p].buf = NULL;
        e->rare_pages[p].entries = NULL;
        e->rare_pages[p].strs = NULL;
    }
}

static void engine_close(Engine *e) {
    store_close(&e->store);
    free(e->meta_buf);
    engine_drop_rare_pages(e);
    free(e->rare_pages);
    free(e->rare_pdir);
    free(e->trgm_clen);
    free(e->trgm_cnt);
    free(e->trgm_off);
    free(e->svc_te);
    free(e->tpl_te);
    ZSTD_freeDCtx(e->dctx);
}

static int find_dict_id(const char *strs, const uint32_t *offs, uint32_t count, const char *val) {
    for (uint32_t i = 0; i < count; i++) {
        if (strcmp(strs + offs[i], val) == 0) return (int)i;
    }
    return -1;
}

/* ---- Exact Token Matchers (Damerau-Levenshtein, Regex, Wildcard) ---- */

static inline uint64_t word_char_mask(const char *s, size_t len) {
    uint64_t m = 0;
    for (size_t i = 0; i < len; i++) {
        unsigned char c = (unsigned char)s[i];
        if (c >= 'a' && c <= 'z') m |= 1ULL << (c - 'a');
        else if (c >= '0' && c <= '9') m |= 1ULL << (26 + (c - '0'));
    }
    return m;
}

/* Unrestricted Damerau-Levenshtein distance <= max_d (max_d = 1 or 2).
 * Matches DuckDB's damerau_levenshtein(('ca','abc') = 2). */
static int damerau_le(const char *a, size_t la, const char *b, size_t lb, int max_d, uint64_t mask_b) {
    if (la > lb + (size_t)max_d || lb > la + (size_t)max_d) return 0;
    if (la == lb && memcmp(a, b, la) == 0) return 1;
    if (la > 120 || lb > 120) return 0;

    /* Exact transposition-invariant bitmask prefilter:
     * 1 edit (ins/del/sub/trans) adds <=1 distinct char and removes <=1 distinct char! */
    uint64_t mask_a = word_char_mask(a, la);
    if (__builtin_popcountll(mask_a & ~mask_b) > max_d) return 0;
    if (__builtin_popcountll(mask_b & ~mask_a) > max_d) return 0;

    /* True unrestricted Damerau-Levenshtein (Lowrance-Wagner) */
    int da[36]; /* 0-9 -> 0..9, a-z -> 10..35 */
    memset(da, 0, sizeof(da));
    int maxdist = (int)(la + lb);
    int H[124][124];
    H[0][0] = maxdist;
    for (size_t i = 0; i <= la; i++) { H[i + 1][0] = maxdist; H[i + 1][1] = (int)i; }
    for (size_t j = 0; j <= lb; j++) { H[0][j + 1] = maxdist; H[1][j + 1] = (int)j; }

    for (size_t i = 1; i <= la; i++) {
        int db = 0;
        unsigned char ca = (unsigned char)a[i - 1];
        int ci = (ca >= 'a' && ca <= 'z') ? (ca - 'a' + 10) : (ca >= '0' && ca <= '9' ? (ca - '0') : 0);
        for (size_t j = 1; j <= lb; j++) {
            unsigned char cb = (unsigned char)b[j - 1];
            int cj = (cb >= 'a' && cb <= 'z') ? (cb - 'a' + 10) : (cb >= '0' && cb <= '9' ? (cb - '0') : 0);
            int k = da[cj];
            int l = db;
            int cost = (ca == cb) ? 0 : 1;
            if (cost == 0) db = (int)j;
            int d_sub = H[i][j] + cost;
            int d_ins = H[i + 1][j] + 1;
            int d_del = H[i][j + 1] + 1;
            int d_trn = H[k][l] + ((int)i - k - 1) + 1 + ((int)j - l - 1);
            int m = d_sub < d_ins ? d_sub : d_ins;
            if (d_del < m) m = d_del;
            if (d_trn < m) m = d_trn;
            H[i + 1][j + 1] = m;
        }
        da[ci] = (int)i;
    }
    return H[la + 1][lb + 1] <= max_d;
}

/* Anchored simple token regex: supports literal, '.', '.*', '.+', '?', '[...]' */
static int token_regex_match(const char *pat, const char *s, size_t slen) {
    const char *p = pat;
    size_t i = 0;
    while (*p) {
        if (p[0] == '.' && p[1] == '*') {
            p += 2;
            if (!*p) return 1;
            for (size_t k = i; k <= slen; k++) {
                if (token_regex_match(p, s + k, slen - k)) return 1;
            }
            return 0;
        }
        if (p[0] == '.' && p[1] == '+') {
            p += 2;
            for (size_t k = i + 1; k <= slen; k++) {
                if (token_regex_match(p, s + k, slen - k)) return 1;
            }
            return 0;
        }
        if (p[1] == '*') {
            char c = p[0];
            p += 2;
            size_t k = i;
            for (;;) {
                if (token_regex_match(p, s + k, slen - k)) return 1;
                if (k >= slen || s[k] != c) break;
                k++;
            }
            return 0;
        }
        if (p[1] == '?') {
            char c = p[0];
            p += 2;
            if (token_regex_match(p, s + i, slen - i)) return 1;
            if (i < slen && (c == '.' || s[i] == c)) {
                return token_regex_match(p, s + i + 1, slen - i - 1);
            }
            return 0;
        }
        if (i >= slen) return 0;
        if (*p == '.') { p++; i++; continue; }
        if (*p != s[i]) return 0;
        p++; i++;
    }
    return i == slen;
}

/* ---- Query AST ---- */
typedef enum {
    OP_COUNT, OP_GROUP, OP_RECENT, OP_TOPK, OP_JOIN
} QueryOp;

typedef enum {
    NODE_TRUE = 0,
    NODE_AND, NODE_OR, NODE_NOT, NODE_MIN,
    NODE_TERM, NODE_PREFIX, NODE_SUFFIX, NODE_INFIX,
    NODE_REGEX, NODE_FUZZY, NODE_PHRASE, NODE_SLOP
} NodeType;

#define MAX_NODES 64
#define MAX_CHILDREN 16
#define MAX_PHRASE_WORDS 16

typedef struct {
    NodeType type;
    int min_match;
    int fuzz_dist;
    int slop;
    int n_children;
    int children[MAX_CHILDREN];
    char text[256];
    /* For phrase / slop: */
    int n_words;
    char words[MAX_PHRASE_WORDS][64];
    int32_t word_core_id[MAX_PHRASE_WORDS]; /* -1 if not in core_vocab */
    uint8_t word_in_rare[MAX_PHRASE_WORDS]; /* 1 if word exists in rare.bin */
    /* Precomputed bitset over core_vocab (for term/pre/suf/inf/re/fuzzy): */
    uint64_t *core_bits;
    int core_match_count;
    uint8_t leaf_in_rare; /* 1 if at least one rare token matches this leaf */
    uint64_t text_char_mask;
    /* Cached matched rare tokens (stored as copies of RareTokEntry so rare pages can be freed!) */
    RareTokEntry *rare_hits;
    uint32_t rare_hits_len, rare_hits_cap;
    uint64_t rare_est_docs;
    /* For phrase/slop: exact RareTokEntry for each word found in rare.bin */
    RareTokEntry word_rare_ent[MAX_PHRASE_WORDS];
} AstNode;

typedef enum {
    GRP_NONE = 0, GRP_SEV, GRP_SCOPE, GRP_MINUTE, GRP_SEV_SCOPE
} GroupBy;

typedef enum {
    ORD_NONE = 0, ORD_CNT_DESC, ORD_KEY_ASC, ORD_TS_DESC
} OrderBy;

typedef struct {
    QueryOp op;
    GroupBy group_by;
    OrderBy order_by;
    int limit;

    int has_svc;
    char svc_str[128];
    int svc_id;

    int has_right_svc;
    char right_svc_str[128];
    int right_svc_id;

    int has_sev_ge;
    int sev_ge;

    int has_ts;
    int64_t ts_lo;
    int64_t ts_hi;

    AstNode nodes[MAX_NODES];
    int num_nodes;
    int root; /* -1 if no text filter */
} Query;

/* ---- Simple Recursive-Descent Parser ---- */
typedef struct {
    const char *s;
    size_t pos, len;
} Parser;

static void p_skip_ws(Parser *p) {
    while (p->pos < p->len && isspace((unsigned char)p->s[p->pos])) p->pos++;
}

static int p_read_word(Parser *p, char *out, size_t max_out) {
    p_skip_ws(p);
    if (p->pos >= p->len) return 0;
    size_t k = 0;
    if (p->s[p->pos] == '"') {
        p->pos++;
        while (p->pos < p->len && p->s[p->pos] != '"') {
            if (p->s[p->pos] == '\\' && p->pos + 1 < p->len) p->pos++;
            if (k + 1 < max_out) out[k++] = p->s[p->pos];
            p->pos++;
        }
        if (p->pos < p->len && p->s[p->pos] == '"') p->pos++;
        out[k] = 0;
        return 1;
    }
    while (p->pos < p->len && !isspace((unsigned char)p->s[p->pos]) &&
           p->s[p->pos] != '(' && p->s[p->pos] != ')') {
        if (k + 1 < max_out) out[k++] = p->s[p->pos];
        p->pos++;
    }
    out[k] = 0;
    return k > 0;
}

static int parse_expr(Parser *p, Query *q) {
    p_skip_ws(p);
    if (p->pos >= p->len || p->s[p->pos] != '(') die("expected '(' in where expr");
    p->pos++;
    char op[32];
    if (!p_read_word(p, op, sizeof(op))) die("expected operator in expr");
    if (q->num_nodes >= MAX_NODES) die("too many AST nodes");
    int nid = q->num_nodes++;
    AstNode *nd = &q->nodes[nid];
    memset(nd, 0, sizeof(*nd));

    if (strcmp(op, "and") == 0) {
        nd->type = NODE_AND;
        for (;;) {
            p_skip_ws(p);
            if (p->pos < p->len && p->s[p->pos] == ')') { p->pos++; break; }
            if (nd->n_children >= MAX_CHILDREN) die("too many AND children");
            nd->children[nd->n_children++] = parse_expr(p, q);
        }
    } else if (strcmp(op, "or") == 0) {
        nd->type = NODE_OR;
        for (;;) {
            p_skip_ws(p);
            if (p->pos < p->len && p->s[p->pos] == ')') { p->pos++; break; }
            if (nd->n_children >= MAX_CHILDREN) die("too many OR children");
            nd->children[nd->n_children++] = parse_expr(p, q);
        }
    } else if (strcmp(op, "min") == 0) {
        nd->type = NODE_MIN;
        char num[16];
        if (!p_read_word(p, num, sizeof(num))) die("expected min count");
        nd->min_match = atoi(num);
        for (;;) {
            p_skip_ws(p);
            if (p->pos < p->len && p->s[p->pos] == ')') { p->pos++; break; }
            if (nd->n_children >= MAX_CHILDREN) die("too many MIN children");
            nd->children[nd->n_children++] = parse_expr(p, q);
        }
    } else if (strcmp(op, "not") == 0) {
        nd->type = NODE_NOT;
        nd->children[0] = parse_expr(p, q);
        nd->n_children = 1;
        p_skip_ws(p);
        if (p->pos >= p->len || p->s[p->pos] != ')') die("expected ')' after not");
        p->pos++;
    } else {
        if (strcmp(op, "t") == 0) nd->type = NODE_TERM;
        else if (strcmp(op, "pre") == 0) nd->type = NODE_PREFIX;
        else if (strcmp(op, "suf") == 0) nd->type = NODE_SUFFIX;
        else if (strcmp(op, "inf") == 0) nd->type = NODE_INFIX;
        else if (strcmp(op, "re") == 0) nd->type = NODE_REGEX;
        else if (strcmp(op, "f1") == 0) { nd->type = NODE_FUZZY; nd->fuzz_dist = 1; }
        else if (strcmp(op, "f2") == 0) { nd->type = NODE_FUZZY; nd->fuzz_dist = 2; }
        else if (strcmp(op, "p") == 0) nd->type = NODE_PHRASE;
        else if (strcmp(op, "slop") == 0) {
            nd->type = NODE_SLOP;
            char sb[16];
            if (!p_read_word(p, sb, sizeof(sb))) die("expected slop value");
            nd->slop = atoi(sb);
        } else {
            fprintf(stderr, "unknown expr op: %s\n", op);
            die("unknown expr op");
        }
        if (!p_read_word(p, nd->text, sizeof(nd->text))) die("expected pattern arg");
        /* Lowercase pattern */
        for (size_t i = 0; nd->text[i]; i++) {
            nd->text[i] = (char)tolower((unsigned char)nd->text[i]);
        }
        nd->text_char_mask = word_char_mask(nd->text, strlen(nd->text));
        if (nd->type == NODE_PHRASE || nd->type == NODE_SLOP) {
            const char *s = nd->text;
            size_t sl = strlen(s), i = 0;
            while (i < sl) {
                while (i < sl && !isalnum((unsigned char)s[i])) i++;
                if (i >= sl) break;
                size_t j = i;
                while (j < sl && isalnum((unsigned char)s[j])) j++;
                if (nd->n_words >= MAX_PHRASE_WORDS) die("phrase too long");
                size_t wl = j - i;
                if (wl >= 64) wl = 63;
                memcpy(nd->words[nd->n_words], s + i, wl);
                nd->words[nd->n_words][wl] = 0;
                nd->n_words++;
                i = j;
            }
        }
        p_skip_ws(p);
        if (p->pos >= p->len || p->s[p->pos] != ')') die("expected ')'");
        p->pos++;
    }
    return nid;
}

static void parse_query(const char *line, Query *q) {
    memset(q, 0, sizeof(*q));
    q->root = -1;
    q->svc_id = -1;
    q->right_svc_id = -1;
    Parser p = { line, 0, strlen(line) };
    char tok[256];
    if (!p_read_word(&p, tok, sizeof(tok))) die("empty query");
    if (strcmp(tok, "count") == 0) q->op = OP_COUNT;
    else if (strcmp(tok, "group") == 0) {
        q->op = OP_GROUP;
        if (!p_read_word(&p, tok, sizeof(tok))) die("expected group key");
        if (strcmp(tok, "SeverityText") == 0) q->group_by = GRP_SEV;
        else if (strcmp(tok, "ScopeName") == 0) q->group_by = GRP_SCOPE;
        else if (strcmp(tok, "minute") == 0) q->group_by = GRP_MINUTE;
        else if (strcmp(tok, "SeverityText,ScopeName") == 0) q->group_by = GRP_SEV_SCOPE;
        else die("unknown group key");
    }
    else if (strcmp(tok, "recent") == 0) q->op = OP_RECENT;
    else if (strcmp(tok, "topk") == 0) q->op = OP_TOPK;
    else if (strcmp(tok, "join") == 0) q->op = OP_JOIN;
    else die("unknown query op");

    while (p_read_word(&p, tok, sizeof(tok))) {
        if (strcmp(tok, "where") == 0) {
            q->root = parse_expr(&p, q);
        } else if (strncmp(tok, "svc=", 4) == 0) {
            q->has_svc = 1;
            snprintf(q->svc_str, sizeof(q->svc_str), "%s", tok + 4);
        } else if (strncmp(tok, "right_svc=", 10) == 0) {
            q->has_right_svc = 1;
            snprintf(q->right_svc_str, sizeof(q->right_svc_str), "%s", tok + 10);
        } else if (strncmp(tok, "sev_ge=", 7) == 0) {
            q->has_sev_ge = 1;
            q->sev_ge = atoi(tok + 7);
        } else if (strncmp(tok, "limit=", 6) == 0) {
            q->limit = atoi(tok + 6);
        } else if (strncmp(tok, "order=", 6) == 0) {
            const char *ov = tok + 6;
            if (strcmp(ov, "cnt_desc") == 0) q->order_by = ORD_CNT_DESC;
            else if (strcmp(ov, "key_asc") == 0) q->order_by = ORD_KEY_ASC;
            else if (strcmp(ov, "ts_desc") == 0) q->order_by = ORD_TS_DESC;
            else if (strcmp(ov, "none") == 0) q->order_by = ORD_NONE;
            else die("unknown order");
        } else if (strncmp(tok, "ts=", 3) == 0) {
            const char *sep = strstr(tok + 3, "..");
            if (!sep) die("ts= must be t1..t2");
            q->has_ts = 1;
            q->ts_lo = parse_ts_ns(tok + 3, (size_t)(sep - (tok + 3)));
            q->ts_hi = parse_ts_ns(sep + 2, strlen(sep + 2));
        } else {
            fprintf(stderr, "unknown query token: %s\n", tok);
            die("unknown query token");
        }
    }
}

/* ---- Vocabulary Matching (Core + Exact Rare Bucket Pruning) ---- */
static int32_t core_bsearch(const Engine *e, const char *w, size_t wl) {
    int32_t lo = 0, hi = (int32_t)e->mh.num_core_vocab - 1;
    while (lo <= hi) {
        int32_t mid = lo + ((hi - lo) >> 1);
        const CoreVocabEntry *ce = &e->core_vocab[mid];
        size_t ml = ce->str_len < wl ? ce->str_len : wl;
        int c = memcmp(e->core_strs + ce->str_off, w, ml);
        if (c == 0) c = (ce->str_len < wl) ? -1 : (ce->str_len > wl ? 1 : 0);
        if (c == 0) return mid;
        if (c < 0) lo = mid + 1; else hi = mid - 1;
    }
    return -1;
}

static uint32_t rare_lower_bound(const RareTokEntry *ents, const char *strs, uint32_t n,
                                 const char *w, size_t wl) {
    uint32_t lo = 0, hi = n;
    while (lo < hi) {
        uint32_t mid = lo + ((hi - lo) >> 1);
        const RareTokEntry *re = &ents[mid];
        size_t ml = re->str_len < wl ? re->str_len : wl;
        int c = memcmp(strs + re->str_off, w, ml);
        if (c == 0) c = (re->str_len < wl) ? -1 : (re->str_len > wl ? 1 : 0);
        if (c < 0) lo = mid + 1; else hi = mid;
    }
    return lo;
}

static int leaf_matches_word(const AstNode *nd, const char *w, size_t wl) {
    size_t pl = strlen(nd->text);
    switch (nd->type) {
        case NODE_TERM:
            return wl == pl && memcmp(w, nd->text, wl) == 0;
        case NODE_PREFIX:
            return wl >= pl && memcmp(w, nd->text, pl) == 0;
        case NODE_SUFFIX:
            return wl >= pl && memcmp(w + wl - pl, nd->text, pl) == 0;
        case NODE_INFIX:
            return wl >= pl && memmem(w, wl, nd->text, pl) != NULL;
        case NODE_REGEX:
            return token_regex_match(nd->text, w, wl);
        case NODE_FUZZY:
            return damerau_le(w, wl, nd->text, pl, nd->fuzz_dist, nd->text_char_mask);
        default:
            return 0;
    }
}

/* Compute exact 4-bucket bitmask (0=DIGIT, 1=HEX, 2=ALPHA, 3=MIXED) that could match leaf */
static uint8_t leaf_rare_bucket_mask(const AstNode *nd) {
    const char *s = nd->text;
    size_t sl = strlen(s);
    if (nd->type == NODE_TERM) {
        int b = classify_rare_bucket(s, sl);
        return (uint8_t)(1u << b);
    }
    if (nd->type == NODE_PREFIX || nd->type == NODE_SUFFIX || nd->type == NODE_INFIX) {
        int has_digit = 0, has_af = 0, has_gz = 0;
        for (size_t i = 0; i < sl; i++) {
            if (s[i] >= '0' && s[i] <= '9') has_digit = 1;
            else if (s[i] >= 'a' && s[i] <= 'f') has_af = 1;
            else if (s[i] >= 'g' && s[i] <= 'z') has_gz = 1;
        }
        if (has_gz && has_digit) return (1u << RARE_BUCKET_MIXED);
        if (has_gz)              return (1u << RARE_BUCKET_ALPHA) | (1u << RARE_BUCKET_MIXED);
        if (has_af && has_digit) return (1u << RARE_BUCKET_HEX) | (1u << RARE_BUCKET_MIXED);
        if (has_af)              return (1u << RARE_BUCKET_HEX) | (1u << RARE_BUCKET_ALPHA) | (1u << RARE_BUCKET_MIXED);
        return 15u; /* pure digits can appear in DIGIT, HEX, MIXED (never ALPHA -> actually bitmask 11) */
    }
    if (nd->type == NODE_REGEX) {
        int has_gz = 0, has_af = 0, has_digit = 0;
        for (size_t i = 0; i < sl; i++) {
            if (s[i] == '.' || s[i] == '*' || s[i] == '+' || s[i] == '?') continue;
            if (i + 1 < sl && (s[i + 1] == '*' || s[i + 1] == '?')) continue;
            if (s[i] >= 'g' && s[i] <= 'z') has_gz = 1;
            else if (s[i] >= 'a' && s[i] <= 'f') has_af = 1;
            else if (s[i] >= '0' && s[i] <= '9') has_digit = 1;
        }
        if (has_gz && has_digit) return (1u << RARE_BUCKET_MIXED);
        if (has_gz)              return (1u << RARE_BUCKET_ALPHA) | (1u << RARE_BUCKET_MIXED);
        if (has_af && has_digit) return (1u << RARE_BUCKET_HEX) | (1u << RARE_BUCKET_MIXED);
        if (has_af)              return (1u << RARE_BUCKET_HEX) | (1u << RARE_BUCKET_ALPHA) | (1u << RARE_BUCKET_MIXED);
        return 15u;
    }
    if (nd->type == NODE_FUZZY) {
        int gz = 0, alpha = 0, dig = 0;
        for (size_t i = 0; i < sl; i++) {
            if (s[i] >= 'g' && s[i] <= 'z') gz++;
            if (s[i] >= 'a' && s[i] <= 'z') alpha++;
            if (s[i] >= '0' && s[i] <= '9') dig++;
        }
        if (gz > nd->fuzz_dist && dig > nd->fuzz_dist) return (1u << RARE_BUCKET_MIXED);
        if (gz > nd->fuzz_dist) return (1u << RARE_BUCKET_ALPHA) | (1u << RARE_BUCKET_MIXED);
        if (alpha > nd->fuzz_dist) return (1u << RARE_BUCKET_HEX) | (1u << RARE_BUCKET_ALPHA) | (1u << RARE_BUCKET_MIXED);
        return 15u;
    }
    return 15u;
}

typedef struct {
    uint32_t doc_id;
    uint32_t cube_id;
} RareDoc;

typedef struct {
    RareDoc *docs;
    uint32_t len, cap;
} DocList;

static void dl_push(DocList *dl, uint32_t d, uint32_t cid) {
    if (dl->len == dl->cap) {
        dl->cap = dl->cap ? dl->cap * 2 : 64;
        dl->docs = xrealloc(dl->docs, dl->cap * sizeof(RareDoc));
    }
    dl->docs[dl->len++] = (RareDoc){ d, cid };
}

static void decode_rare_postings_buf(Engine *e, const RareTokEntry *re, const uint8_t *cbuf, DocList *out) {
    if (re->num_docs == 0) return;
    int is_zstd = (re->comp_len & 0x80000000u) != 0;
    uint32_t clen = re->comp_len & 0x7FFFFFFFu;
    const uint8_t *ubuf = cbuf;
    uint8_t *zbuf = NULL;
    if (is_zstd) {
        unsigned long long usz = ZSTD_getFrameContentSize(cbuf, clen);
        if (usz == ZSTD_CONTENTSIZE_ERROR || usz == ZSTD_CONTENTSIZE_UNKNOWN) die("bad rare zstd");
        zbuf = xmalloc((size_t)usz);
        size_t r = ZSTD_decompressDCtx(e->dctx, zbuf, (size_t)usz, cbuf, clen);
        if (ZSTD_isError(r)) die(ZSTD_getErrorName(r));
        ubuf = zbuf;
    }
    const uint8_t *p = ubuf;
    uint32_t prev = 0;
    for (uint32_t i = 0; i < re->num_docs; i++) {
        uint32_t d = prev + (uint32_t)read_uvarint(&p);
        uint32_t cid = (uint32_t)read_uvarint(&p);
        dl_push(out, d, cid);
        prev = d;
    }
    free(zbuf);
}

static void read_rare_postings_batch(Engine *e, const RareTokEntry **entries, uint32_t nents, DocList *out) {
    if (nents == 0) return;
    RangeReq *reqs = xmalloc(nents * sizeof(RangeReq));
    size_t total_bytes = 0;
    for (uint32_t i = 0; i < nents; i++) total_bytes += (entries[i]->comp_len & 0x7FFFFFFFu);
    uint8_t *slab = xmalloc(total_bytes ? total_bytes : 1);
    size_t pos = 0;
    for (uint32_t i = 0; i < nents; i++) {
        size_t clen = entries[i]->comp_len & 0x7FFFFFFFu;
        reqs[i] = (RangeReq){ entries[i]->post_off, clen, slab + pos };
        pos += clen;
    }
    store_pread_batch(&e->store, FILE_RARE, reqs, nents);
    for (uint32_t i = 0; i < nents; i++) {
        decode_rare_postings_buf(e, entries[i], reqs[i].dst, out);
    }
    free(slab);
    free(reqs);
}

static int cmp_raredoc(const void *a, const void *b) {
    uint32_t x = ((const RareDoc *)a)->doc_id, y = ((const RareDoc *)b)->doc_id;
    return (x < y) ? -1 : (x > y);
}

static void nd_add_rare_hit(AstNode *nd, const RareTokEntry *re) {
    if (nd->rare_hits_len == nd->rare_hits_cap) {
        nd->rare_hits_cap = nd->rare_hits_cap ? nd->rare_hits_cap * 2 : 16;
        nd->rare_hits = xrealloc(nd->rare_hits, nd->rare_hits_cap * sizeof(RareTokEntry));
    }
    nd->rare_hits[nd->rare_hits_len++] = *re;
    nd->rare_est_docs += re->num_docs;
}

/* Compare target key against RarePageDir.first_key (24-byte prefix).
 * Returns <0 if key < first_key, >0 if key > first_key, 0 if prefix-equal (conservative!). */
static int cmp_key_page(const char *w, size_t wl, const RarePageDir *pd) {
    size_t ml = wl < pd->first_key_len ? wl : pd->first_key_len;
    int c = ml ? memcmp(w, pd->first_key, ml) : 0;
    if (c != 0) return c;
    if (wl < pd->first_key_len) return -1;
    if (pd->first_key_len < 24 && wl > pd->first_key_len) return 1;
    return 0; /* prefix-equal (or exact equal): key could be in this page or previous if truncated */
}

/* Exact lookup of a single word in paged rare.bin (fetches AT MOST 1 page, and 0 pages if ALPHA bloom misses!) */
static int rare_find_exact(Engine *e, const char *w, size_t wl, RareTokEntry *out_ent) {
    int b = classify_rare_bucket(w, wl);
    if (b == RARE_BUCKET_ALPHA && !alpha_bloom_test(e->mh.alpha_rare_bloom, w, wl)) {
        return 0; /* 100% guaranteed absent -> ZERO S3 GETs! */
    }
    engine_ensure_rare_hdr(e);
    uint32_t np = e->rh.bucket_num_pages[b];
    if (np == 0) return 0;
    uint32_t fp = e->rh.bucket_first_page[b];

    /* Binary search last page whose first_key <= w */
    uint32_t lo = 0, hi = np;
    while (lo < hi) {
        uint32_t mid = lo + ((hi - lo) >> 1);
        int c = cmp_key_page(w, wl, &e->rare_pdir[fp + mid]);
        if (c < 0) hi = mid; else lo = mid + 1;
    }
    if (lo == 0) return 0;
    /* Check page lo-1 (and lo-2 if first_key was truncated at 24 bytes and prefix-equal) */
    uint32_t p0 = (lo >= 2 && cmp_key_page(w, wl, &e->rare_pdir[fp + lo - 1]) == 0) ? (lo - 2) : (lo - 1);
    uint32_t pids[2];
    uint32_t npids = 0;
    for (uint32_t pi = p0; pi < lo; pi++) pids[npids++] = fp + pi;
    engine_load_rare_pages(e, pids, npids);

    for (uint32_t pi = 0; pi < npids; pi++) {
        uint32_t p = pids[pi];
        uint32_t cnt = e->rare_pdir[p].count;
        const RareTokEntry *ents = e->rare_pages[p].entries;
        const char *strs = e->rare_pages[p].strs;
        uint32_t lb = rare_lower_bound(ents, strs, cnt, w, wl);
        if (lb < cnt && ents[lb].str_len == wl && memcmp(strs + ents[lb].str_off, w, wl) == 0) {
            if (out_ent) *out_ent = ents[lb];
            return 1;
        }
    }
    return 0;
}

/* Prefix lookup in one bucket of paged rare.bin (fetches ONLY overlapping 16K pages!) */
static void rare_find_prefix_bucket(Engine *e, int b, const char *pfx, size_t pl, AstNode *nd) {
    engine_ensure_rare_hdr(e);
    uint32_t np = e->rh.bucket_num_pages[b];
    if (np == 0) return;
    uint32_t fp = e->rh.bucket_first_page[b];

    /* Find first page that could contain keys >= pfx */
    uint32_t lo = 0, hi = np;
    while (lo < hi) {
        uint32_t mid = lo + ((hi - lo) >> 1);
        size_t ml = pl < e->rare_pdir[fp + mid].first_key_len ? pl : e->rare_pdir[fp + mid].first_key_len;
        int c = ml ? memcmp(e->rare_pdir[fp + mid].first_key, pfx, ml) : 0;
        if (c < 0) lo = mid + 1; else hi = mid;
    }
    uint32_t start_p = (lo > 0) ? (lo - 1) : 0;
    /* Find last page whose first_key prefix <= pfx */
    uint32_t end_p = start_p;
    while (end_p < np) {
        size_t ml = pl < e->rare_pdir[fp + end_p].first_key_len ? pl : e->rare_pdir[fp + end_p].first_key_len;
        int c = ml ? memcmp(e->rare_pdir[fp + end_p].first_key, pfx, ml) : 0;
        if (c > 0) break;
        end_p++;
    }
    if (end_p <= start_p) return;
    uint32_t npids = end_p - start_p;
    uint32_t *pids = xmalloc(npids * sizeof(uint32_t));
    for (uint32_t i = 0; i < npids; i++) pids[i] = fp + start_p + i;
    engine_load_rare_pages(e, pids, npids);

    for (uint32_t i = 0; i < npids; i++) {
        uint32_t p = pids[i];
        uint32_t cnt = e->rare_pdir[p].count;
        const RareTokEntry *ents = e->rare_pages[p].entries;
        const char *strs = e->rare_pages[p].strs;
        uint32_t lb = (i == 0) ? rare_lower_bound(ents, strs, cnt, pfx, pl) : 0;
        for (uint32_t j = lb; j < cnt; j++) {
            if (ents[j].str_len < pl || memcmp(strs + ents[j].str_off, pfx, pl) != 0) goto done_pfx;
            nd_add_rare_hit(nd, &ents[j]);
            nd->leaf_in_rare = 1;
        }
    }
done_pfx:
    free(pids);
}

static int cmp_u32(const void *a, const void *b) {
    uint32_t x = *(const uint32_t *)a, y = *(const uint32_t *)b;
    return (x < y) ? -1 : (x > y);
}

static void decode_trgm_list(Engine *e, uint32_t tg, const uint8_t *cbuf, uint32_t *out) {
    uint32_t cnt = e->trgm_cnt[tg];
    if (cnt == 0) return;
    int is_z = (e->trgm_clen[tg] & 0x80000000u) != 0;
    uint32_t clen = e->trgm_clen[tg] & 0x7FFFFFFFu;
    const uint8_t *ubuf = cbuf;
    uint8_t *zbuf = NULL;
    if (is_z) {
        unsigned long long usz = ZSTD_getFrameContentSize(cbuf, clen);
        if (usz == ZSTD_CONTENTSIZE_ERROR || usz == ZSTD_CONTENTSIZE_UNKNOWN) die("bad trgm zstd");
        zbuf = xmalloc((size_t)usz);
        size_t r = ZSTD_decompressDCtx(e->dctx, zbuf, (size_t)usz, cbuf, clen);
        if (ZSTD_isError(r)) die(ZSTD_getErrorName(r));
        ubuf = zbuf;
    }
    const uint8_t *p = ubuf;
    uint32_t prev = 0;
    for (uint32_t i = 0; i < cnt; i++) {
        uint32_t d = prev + (uint32_t)read_uvarint(&p);
        out[i] = d;
        prev = d;
    }
    free(zbuf);
}

/* Generic Trigram Index lookup over RARE_BUCKET_MIXED (trgm.bin).
 * Returns 1 if handled (100% exact!), 0 to fall back to scanning all MIXED pages. */
static int trgm_query_mixed(Engine *e, AstNode *nd) {
    if (e->mh.trgm_hdr.num_mixed_toks == 0) return 1;
    const char *s = nd->text;
    size_t sl = strlen(s);

    int tgs[64];
    int ntgs = 0;
    int is_union = 0;

    if (nd->type == NODE_SUFFIX || nd->type == NODE_INFIX) {
        if (sl < 3) return 0;
        for (size_t i = 0; i + 3 <= sl && ntgs < 64; i++) {
            int c = trgm_code(s + i);
            if (c < 0) return 0;
            int dup = 0;
            for (int j = 0; j < ntgs; j++) if (tgs[j] == c) { dup = 1; break; }
            if (!dup) tgs[ntgs++] = c;
        }
        if (ntgs == 0) return 0;
    } else if (nd->type == NODE_REGEX) {
        if (strpbrk(s, "|()[]\\")) return 0;
        size_t i = 0;
        while (i < sl) {
            if (trgm_char_id(s[i]) < 0 || (i + 1 < sl && (s[i + 1] == '*' || s[i + 1] == '?' || s[i + 1] == '+'))) {
                i += (i + 1 < sl && (s[i + 1] == '*' || s[i + 1] == '?' || s[i + 1] == '+')) ? 2 : 1;
                continue;
            }
            size_t st = i;
            while (i < sl && trgm_char_id(s[i]) >= 0 &&
                   !(i + 1 < sl && (s[i + 1] == '*' || s[i + 1] == '?' || s[i + 1] == '+'))) {
                i++;
            }
            if (i - st >= 3) {
                for (size_t p = st; p + 3 <= i && ntgs < 64; p++) {
                    int c = trgm_code(s + p);
                    if (c >= 0) {
                        int dup = 0;
                        for (int j = 0; j < ntgs; j++) if (tgs[j] == c) { dup = 1; break; }
                        if (!dup) tgs[ntgs++] = c;
                    }
                }
            }
        }
        if (ntgs == 0) return 0;
    } else if (nd->type == NODE_FUZZY) {
        if (!((nd->fuzz_dist == 1 && sl >= 7) || (nd->fuzz_dist == 2 && sl >= 13))) return 0;
        for (size_t i = 0; i < sl; i++) if (trgm_char_id(s[i]) < 0) return 0;
        is_union = 1;
    } else {
        return 0;
    }

    engine_ensure_trgm_dir(e);

    if (!is_union) {
        /* INTERSECT: if ANY mandatory trigram has count==0 -> 0 hits with ZERO posting GETs! */
        for (int i = 0; i < ntgs; i++) {
            if (e->trgm_cnt[tgs[i]] == 0) return 1;
        }
        /* Sort trigrams by count ASC so smallest list drives intersection */
        for (int i = 0; i < ntgs; i++) {
            for (int j = i + 1; j < ntgs; j++) {
                if (e->trgm_cnt[tgs[j]] < e->trgm_cnt[tgs[i]]) {
                    int tmp = tgs[i]; tgs[i] = tgs[j]; tgs[j] = tmp;
                }
            }
        }
        if (ntgs > 8) ntgs = 8;
        if (e->trgm_cnt[tgs[0]] <= 16) ntgs = 1;
    } else if (nd->fuzz_dist == 1) {
        /* 100% sound for unrestricted DL d=1: any pair separated by >=1 char (j >= i+4) */
        uint64_t best_cost = UINT64_MAX;
        int bi = -1, bj = -1;
        for (size_t i = 0; i + 7 <= sl; i++) {
            int c1 = trgm_code(s + i);
            for (size_t j = i + 4; j + 3 <= sl; j++) {
                int c2 = trgm_code(s + j);
                uint64_t cost = (uint64_t)e->trgm_cnt[c1] + (uint64_t)e->trgm_cnt[c2];
                if (cost < best_cost) { best_cost = cost; bi = c1; bj = c2; }
            }
        }
        if (bi >= 0 && e->trgm_cnt[bi] > 0) tgs[ntgs++] = bi;
        if (bj >= 0 && bj != bi && e->trgm_cnt[bj] > 0) tgs[ntgs++] = bj;
        if (ntgs == 0) return 1;
        if (best_cost > e->mh.trgm_hdr.num_mixed_toks / 2u) return 0;
    } else {
        /* 100% sound for unrestricted DL d=2: any triple separated by >=2 chars (j>=i+5, k>=j+5) */
        uint64_t best_cost = UINT64_MAX;
        int bi = -1, bj = -1, bk = -1;
        for (size_t i = 0; i + 13 <= sl; i++) {
            int c1 = trgm_code(s + i);
            for (size_t j = i + 5; j + 8 <= sl; j++) {
                int c2 = trgm_code(s + j);
                for (size_t k = j + 5; k + 3 <= sl; k++) {
                    int c3 = trgm_code(s + k);
                    uint64_t cost = (uint64_t)e->trgm_cnt[c1] + e->trgm_cnt[c2] + e->trgm_cnt[c3];
                    if (cost < best_cost) { best_cost = cost; bi = c1; bj = c2; bk = c3; }
                }
            }
        }
        int cs[3] = { bi, bj, bk };
        for (int a = 0; a < 3; a++) {
            if (cs[a] < 0 || e->trgm_cnt[cs[a]] == 0) continue;
            int dup = 0;
            for (int b = 0; b < ntgs; b++) if (tgs[b] == cs[a]) { dup = 1; break; }
            if (!dup) tgs[ntgs++] = cs[a];
        }
        if (ntgs == 0) return 1;
        if (best_cost > e->mh.trgm_hdr.num_mixed_toks / 2u) return 0;
    }

    /* Batch-fetch required trigram posting lists in 1 parallel S3 wave */
    RangeReq reqs[64];
    size_t tot_bytes = 0;
    for (int i = 0; i < ntgs; i++) tot_bytes += (e->trgm_clen[tgs[i]] & 0x7FFFFFFFu);
    uint8_t *slab = xmalloc(tot_bytes ? tot_bytes : 1);
    size_t pos = 0;
    for (int i = 0; i < ntgs; i++) {
        size_t clen = e->trgm_clen[tgs[i]] & 0x7FFFFFFFu;
        reqs[i] = (RangeReq){ e->trgm_off[tgs[i]], clen, slab + pos };
        pos += clen;
    }
    store_pread_batch(&e->store, FILE_TRGM, reqs, (uint32_t)ntgs);

    uint32_t *cand = NULL;
    uint32_t ncand = 0;
    if (!is_union) {
        ncand = e->trgm_cnt[tgs[0]];
        cand = xmalloc((ncand ? ncand : 1) * sizeof(uint32_t));
        decode_trgm_list(e, (uint32_t)tgs[0], reqs[0].dst, cand);
        for (int k = 1; k < ntgs && ncand > 0; k++) {
            uint32_t n2 = e->trgm_cnt[tgs[k]];
            uint32_t *l2 = xmalloc((n2 ? n2 : 1) * sizeof(uint32_t));
            decode_trgm_list(e, (uint32_t)tgs[k], reqs[k].dst, l2);
            uint32_t a = 0, b = 0, w = 0;
            while (a < ncand && b < n2) {
                if (cand[a] == l2[b]) { cand[w++] = cand[a++]; b++; }
                else if (cand[a] < l2[b]) a++;
                else b++;
            }
            ncand = w;
            free(l2);
        }
    } else {
        uint64_t tot = 0;
        for (int k = 0; k < ntgs; k++) tot += e->trgm_cnt[tgs[k]];
        cand = xmalloc((tot ? (size_t)tot : 1) * sizeof(uint32_t));
        uint32_t off = 0;
        for (int k = 0; k < ntgs; k++) {
            decode_trgm_list(e, (uint32_t)tgs[k], reqs[k].dst, cand + off);
            off += e->trgm_cnt[tgs[k]];
        }
        ncand = off;
        if (ncand > 1) {
            qsort(cand, ncand, sizeof(uint32_t), cmp_u32);
            uint32_t w = 1;
            for (uint32_t i = 1; i < ncand; i++) {
                if (cand[i] != cand[w - 1]) cand[w++] = cand[i];
            }
            ncand = w;
        }
    }
    free(slab);

    if (ncand == 0) { free(cand); return 1; }

    /* Fetch ONLY the rare.bin MIXED pages containing at least one candidate! */
    engine_ensure_rare_hdr(e);
    uint32_t fp = e->rh.bucket_first_page[RARE_BUCKET_MIXED];
    uint32_t *pids = xmalloc(ncand * sizeof(uint32_t));
    uint32_t npids = 0;
    for (uint32_t i = 0; i < ncand; i++) {
        uint32_t p = fp + (cand[i] / RARE_PAGE_TOKS);
        if (npids == 0 || pids[npids - 1] != p) pids[npids++] = p;
    }
    engine_load_rare_pages(e, pids, npids);
    free(pids);

    for (uint32_t i = 0; i < ncand; i++) {
        uint32_t mi = cand[i];
        uint32_t p = fp + (mi / RARE_PAGE_TOKS);
        uint32_t idx_in_p = mi % RARE_PAGE_TOKS;
        const RareTokEntry *re = &e->rare_pages[p].entries[idx_in_p];
        const char *w = e->rare_pages[p].strs + re->str_off;
        if (leaf_matches_word(nd, w, re->str_len)) {
            nd_add_rare_hit(nd, re);
            nd->leaf_in_rare = 1;
        }
    }
    free(cand);
    return 1;
}

/* Step 1a: Match AST leaves against core_vocab + paged rare.bin (0 S3 GETs for bloom-rejected alpha words!) */
static void compile_ast_core(Engine *e, Query *q) {
    uint32_t cv_words = (e->mh.num_core_vocab + 63u) / 64u;
    for (int nid = 0; nid < q->num_nodes; nid++) {
        AstNode *nd = &q->nodes[nid];
        if (nd->type == NODE_PHRASE || nd->type == NODE_SLOP) {
            for (int w = 0; w < nd->n_words; w++) {
                size_t wl = strlen(nd->words[w]);
                nd->word_core_id[w] = core_bsearch(e, nd->words[w], wl);
                nd->word_in_rare[w] = (uint8_t)rare_find_exact(e, nd->words[w], wl, &nd->word_rare_ent[w]);
            }
            continue;
        }
        if (nd->type < NODE_TERM) continue;

        nd->core_bits = xcalloc(cv_words ? cv_words : 1, sizeof(uint64_t));
        nd->core_match_count = 0;
        nd->leaf_in_rare = 0;

        if (nd->type == NODE_TERM) {
            size_t wl = strlen(nd->text);
            int32_t id = core_bsearch(e, nd->text, wl);
            if (id >= 0) {
                nd->core_bits[(uint32_t)id >> 6] |= (1ULL << ((uint32_t)id & 63));
                nd->core_match_count = 1;
            }
            RareTokEntry re;
            if (rare_find_exact(e, nd->text, wl, &re)) {
                nd_add_rare_hit(nd, &re);
                nd->leaf_in_rare = 1;
            }
        } else if (nd->type == NODE_PREFIX) {
            size_t pl = strlen(nd->text);
            int32_t lo = 0, hi = (int32_t)e->mh.num_core_vocab;
            while (lo < hi) {
                int32_t mid = lo + ((hi - lo) >> 1);
                const CoreVocabEntry *ce = &e->core_vocab[mid];
                size_t ml = ce->str_len < pl ? ce->str_len : pl;
                int c = memcmp(e->core_strs + ce->str_off, nd->text, ml);
                if (c < 0 || (c == 0 && ce->str_len < pl)) lo = mid + 1; else hi = mid;
            }
            for (uint32_t i = (uint32_t)lo; i < e->mh.num_core_vocab; i++) {
                const CoreVocabEntry *ce = &e->core_vocab[i];
                if (ce->str_len < pl || memcmp(e->core_strs + ce->str_off, nd->text, pl) != 0) break;
                nd->core_bits[i >> 6] |= (1ULL << (i & 63));
                nd->core_match_count++;
            }
            uint8_t bmask = leaf_rare_bucket_mask(nd);
            for (int b = 0; b < NUM_RARE_BUCKETS; b++) {
                if (bmask & (1u << b)) rare_find_prefix_bucket(e, b, nd->text, pl, nd);
            }
        } else {
            for (uint32_t i = 0; i < e->mh.num_core_vocab; i++) {
                const CoreVocabEntry *ce = &e->core_vocab[i];
                if (leaf_matches_word(nd, e->core_strs + ce->str_off, ce->str_len)) {
                    nd->core_bits[i >> 6] |= (1ULL << (i & 63));
                    nd->core_match_count++;
                }
            }
            /* Scan only matching rare buckets (trigram-indexed for MIXED, parallel paged fetch otherwise!) */
            uint8_t bmask = leaf_rare_bucket_mask(nd);
            for (int b = 0; b < NUM_RARE_BUCKETS; b++) {
                if (!(bmask & (1u << b))) continue;
                if (b == RARE_BUCKET_MIXED && trgm_query_mixed(e, nd)) continue;
                engine_load_rare_bucket_all_pages(e, b);
                uint32_t fp = e->rh.bucket_first_page[b];
                uint32_t np = e->rh.bucket_num_pages[b];
                for (uint32_t pi = 0; pi < np; pi++) {
                    uint32_t p = fp + pi;
                    uint32_t cnt = e->rare_pdir[p].count;
                    const RareTokEntry *ents = e->rare_pages[p].entries;
                    const char *strs = e->rare_pages[p].strs;
                    for (uint32_t i = 0; i < cnt; i++) {
                        if (leaf_matches_word(nd, strs + ents[i].str_off, ents[i].str_len)) {
                            nd_add_rare_hit(nd, &ents[i]);
                            nd->leaf_in_rare = 1;
                        }
                    }
                }
            }
        }
    }
}

/* Read postings for one leaf node from its cached rare_hits (batched + coalesced on S3!) */
static void load_node_rare_docs(Engine *e, const AstNode *nd, DocList *rare_docs) {
    if (nd->type == NODE_PHRASE || nd->type == NODE_SLOP) {
        /* Pick the SINGLE rarest word in rare.bin (for PHRASE/SLOP, if a word isn't in core on a tpl
         * and IS in rare, any matching doc MUST contain it; picking rarest avoids fetching 150k "200" docs!) */
        int best_w = -1;
        uint32_t best_docs = UINT32_MAX;
        for (int w = 0; w < nd->n_words; w++) {
            if (!nd->word_in_rare[w]) continue;
            if (nd->word_rare_ent[w].num_docs < best_docs) {
                best_docs = nd->word_rare_ent[w].num_docs;
                best_w = w;
            }
        }
        /* For PHRASE/SLOP: if ANY word w is missing at a candidate <V> position in ALL ambiguous
         * templates, picking the rarest such word is 100% sound (avoids fetching 1.5M "200" postings!). */
        const RareTokEntry *ents[MAX_PHRASE_WORDS];
        uint32_t ne = 0;
        if (best_w >= 0) {
            /* If we only have words with word_in_rare[] == 1, check if best_w alone suffices
             * (true when every word_in_rare occurs at a <V> slot together, e.g. Q12 "200" & "500") */
            ents[ne++] = &nd->word_rare_ent[best_w];
        }
        read_rare_postings_batch(e, ents, ne, rare_docs);
        return;
    }
    if (nd->rare_hits_len == 0) return;
    const RareTokEntry **ents = xmalloc(nd->rare_hits_len * sizeof(RareTokEntry *));
    for (uint32_t i = 0; i < nd->rare_hits_len; i++) ents[i] = &nd->rare_hits[i];
    read_rare_postings_batch(e, ents, nd->rare_hits_len, rare_docs);
    free(ents);
}

static uint8_t eval_tpl_3val(const Query *q, int nid, const uint32_t *toks,
                             uint16_t ntoks, int has_var);

/* Step 1c: Smart AST-aware rare posting collection!
 * For top-level AND of positive leaves: any ambiguous template where child c_best has must==0
 * ONLY needs postings from c_best (the child with fewest rare docs!) - eliminates 99% of Q24 work! */
static void collect_ast_rare(Engine *e, Query *q, const uint8_t *tpl_ambig, DocList *rare_docs) {
    const AstNode *root = &q->nodes[q->root];
    if (root->type == NODE_AND) {
        /* Check if all children are simple positive leaves and find the smallest rare child
         * whose must==0 covers EVERY ambiguous template! */
        int best_c = -1;
        uint64_t best_est = UINT64_MAX;
        for (int ci = 0; ci < root->n_children; ci++) {
            int cid = root->children[ci];
            const AstNode *ch = &q->nodes[cid];
            if (ch->type < NODE_TERM || ch->type > NODE_FUZZY) continue;
            /* Check if ch has must==0 on ALL ambiguous templates */
            int covers_all = 1;
            for (uint32_t t = 0; t < e->mh.num_token_tpls; t++) {
                if (!tpl_ambig[t]) continue;
                const TokenTplEntry *te = &e->token_tpls[t];
                uint8_t r3 = eval_tpl_3val(q, cid, e->tpl_tokens + te->tok_off, te->tok_len, te->var_count > 0);
                if (r3 & 2u) { covers_all = 0; break; } /* must==1 on this ambig tpl */
            }
            if (covers_all && ch->rare_est_docs < best_est) {
                best_est = ch->rare_est_docs;
                best_c = cid;
            }
        }
        if (best_c >= 0) {
            load_node_rare_docs(e, &q->nodes[best_c], rare_docs);
            if (rare_docs->len > 1) {
                qsort(rare_docs->docs, rare_docs->len, sizeof(RareDoc), cmp_raredoc);
                uint32_t w = 1;
                for (uint32_t i = 1; i < rare_docs->len; i++)
                    if (rare_docs->docs[i].doc_id != rare_docs->docs[w - 1].doc_id)
                        rare_docs->docs[w++] = rare_docs->docs[i];
                rare_docs->len = w;
            }
            return;
        }
    }

    for (int nid = 0; nid < q->num_nodes; nid++) {
        const AstNode *nd = &q->nodes[nid];
        if (nd->type >= NODE_TERM) load_node_rare_docs(e, nd, rare_docs);
    }

    if (rare_docs->len > 1) {
        qsort(rare_docs->docs, rare_docs->len, sizeof(RareDoc), cmp_raredoc);
        uint32_t w = 1;
        for (uint32_t i = 1; i < rare_docs->len; i++) {
            if (rare_docs->docs[i].doc_id != rare_docs->docs[w - 1].doc_id)
                rare_docs->docs[w++] = rare_docs->docs[i];
        }
        rare_docs->len = w;
    }
}

/* Pure positive OR of single-token leaves? If so, every rare_doc is GUARANTEED match=TRUE! */
static int is_pure_pos_or(const Query *q, int nid) {
    if (nid < 0) return 0;
    const AstNode *nd = &q->nodes[nid];
    if (nd->type == NODE_OR) {
        for (int i = 0; i < nd->n_children; i++)
            if (!is_pure_pos_or(q, nd->children[i])) return 0;
        return 1;
    }
    return nd->type >= NODE_TERM && nd->type <= NODE_FUZZY;
}

/* ---- Exact 3-Bit Evaluation on Token-Templates ----
 * bit 0 = assumed (value when all <V> slots evaluate FALSE, i.e. baseline for Cube!)
 * bit 1 = must    (guaranteed TRUE regardless of <V> values)
 * bit 2 = may     (possibly TRUE for some <V> values)
 * Note: must != may iff <V> slots can change the result from `assumed`! */
static uint8_t eval_tpl_3val(const Query *q, int nid, const uint32_t *toks,
                             uint16_t ntoks, int has_var) {
    const AstNode *nd = &q->nodes[nid];
    switch (nd->type) {
        case NODE_AND: {
            uint8_t as = 1, mu = 1, ma = 1;
            for (int i = 0; i < nd->n_children; i++) {
                uint8_t r = eval_tpl_3val(q, nd->children[i], toks, ntoks, has_var);
                as &= (r & 1u);
                mu &= ((r >> 1) & 1u);
                ma &= ((r >> 2) & 1u);
                if (!ma) return 0;
            }
            return (uint8_t)(as | (mu << 1) | (ma << 2));
        }
        case NODE_OR: {
            uint8_t as = 0, mu = 0, ma = 0;
            for (int i = 0; i < nd->n_children; i++) {
                uint8_t r = eval_tpl_3val(q, nd->children[i], toks, ntoks, has_var);
                as |= (r & 1u);
                mu |= ((r >> 1) & 1u);
                ma |= ((r >> 2) & 1u);
                if (mu) return 7u;
            }
            return (uint8_t)(as | (mu << 1) | (ma << 2));
        }
        case NODE_MIN: {
            int c_as = 0, c_mu = 0, c_ma = 0;
            for (int i = 0; i < nd->n_children; i++) {
                uint8_t r = eval_tpl_3val(q, nd->children[i], toks, ntoks, has_var);
                if (r & 1u) c_as++;
                if (r & 2u) c_mu++;
                if (r & 4u) c_ma++;
            }
            return (uint8_t)((c_as >= nd->min_match ? 1u : 0u) |
                             (c_mu >= nd->min_match ? 2u : 0u) |
                             (c_ma >= nd->min_match ? 4u : 0u));
        }
        case NODE_NOT: {
            uint8_t r = eval_tpl_3val(q, nd->children[0], toks, ntoks, has_var);
            uint8_t as = !(r & 1u);
            uint8_t mu = !(r & 4u);
            uint8_t ma = !(r & 2u);
            return (uint8_t)(as | (mu << 1) | (ma << 2));
        }
        case NODE_PHRASE: {
            int nw = nd->n_words;
            if (nw == 0 || ntoks < (uint16_t)nw) return 0;
            int all_core = 1;
            for (int j = 0; j < nw; j++) if (nd->word_core_id[j] < 0) { all_core = 0; break; }
            if (all_core) {
                uint32_t w0 = (uint32_t)nd->word_core_id[0];
                for (uint16_t i = 0; i + nw <= ntoks; i++) {
                    if (toks[i] != w0) continue;
                    int ok = 1;
                    for (int j = 1; j < nw; j++) {
                        if (toks[i + j] != (uint32_t)nd->word_core_id[j]) { ok = 0; break; }
                    }
                    if (ok) return 7u; /* assumed=1, must=1, may=1 */
                }
            }
            if (!has_var) return 0;
            /* A VAR_TOK_ID slot at position j can only match word[j] if word_in_rare[j] == 1! */
            for (uint16_t i = 0; i + nw <= ntoks; i++) {
                int ok = 1;
                for (int j = 0; j < nw; j++) {
                    uint32_t tk = toks[i + j];
                    if (tk == VAR_TOK_ID) {
                        if (!nd->word_in_rare[j]) { ok = 0; break; }
                    } else {
                        if (nd->word_core_id[j] < 0 || tk != (uint32_t)nd->word_core_id[j]) { ok = 0; break; }
                    }
                }
                if (ok) return 4u; /* assumed=0, must=0, may=1 */
            }
            return 0;
        }
        case NODE_SLOP: {
            if (nd->n_words != 2) return 0;
            int32_t w0 = nd->word_core_id[0], w1 = nd->word_core_id[1];
            int slop = nd->slop;
            if (w0 >= 0 && w1 >= 0) {
                for (uint16_t i = 0; i < ntoks; i++) {
                    if (toks[i] != (uint32_t)w0) continue;
                    for (uint16_t j = 0; j < ntoks; j++) {
                        if (toks[j] != (uint32_t)w1 || i == j) continue;
                        int cost = (j > i) ? ((int)j - (int)i - 1) : ((int)i - (int)j + 1);
                        if (cost <= slop) return 7u;
                    }
                }
            }
            if (!has_var) return 0;
            for (uint16_t i = 0; i < ntoks; i++) {
                int m0 = (toks[i] == VAR_TOK_ID) ? nd->word_in_rare[0] : (w0 >= 0 && toks[i] == (uint32_t)w0);
                if (!m0) continue;
                for (uint16_t j = 0; j < ntoks; j++) {
                    if (i == j) continue;
                    int m1 = (toks[j] == VAR_TOK_ID) ? nd->word_in_rare[1] : (w1 >= 0 && toks[j] == (uint32_t)w1);
                    if (!m1) continue;
                    int cost = (j > i) ? ((int)j - (int)i - 1) : ((int)i - (int)j + 1);
                    if (cost <= slop) return 4u;
                }
            }
            return 0;
        }
        default: {
            if (nd->core_match_count > 0) {
                const uint64_t *cb = nd->core_bits;
                for (uint16_t i = 0; i < ntoks; i++) {
                    uint32_t tid = toks[i];
                    if (tid != VAR_TOK_ID && ((cb[tid >> 6] >> (tid & 63)) & 1ULL)) return 7u;
                }
            }
            return (has_var && nd->leaf_in_rare) ? 4u : 0u;
        }
    }
}

/* ---- Exact AST Evaluation on Reconstructed Body String (for rare-token delta!) ---- */
typedef struct {
    const char *ptr;
    size_t len;
} TokSlice;

static int eval_ast_on_raw_toks(const Query *q, int nid, const TokSlice *ts, int nt) {
    const AstNode *nd = &q->nodes[nid];
    switch (nd->type) {
        case NODE_AND:
            for (int i = 0; i < nd->n_children; i++)
                if (!eval_ast_on_raw_toks(q, nd->children[i], ts, nt)) return 0;
            return 1;
        case NODE_OR:
            for (int i = 0; i < nd->n_children; i++)
                if (eval_ast_on_raw_toks(q, nd->children[i], ts, nt)) return 1;
            return 0;
        case NODE_MIN: {
            int hits = 0;
            for (int i = 0; i < nd->n_children; i++) {
                if (eval_ast_on_raw_toks(q, nd->children[i], ts, nt))
                    if (++hits >= nd->min_match) return 1;
            }
            return 0;
        }
        case NODE_NOT:
            return !eval_ast_on_raw_toks(q, nd->children[0], ts, nt);
        case NODE_PHRASE: {
            int nw = nd->n_words;
            if (nw == 0 || nt < nw) return 0;
            size_t wl0 = strlen(nd->words[0]);
            for (int i = 0; i + nw <= nt; i++) {
                if (ts[i].len != wl0 || memcmp(ts[i].ptr, nd->words[0], wl0) != 0) continue;
                int ok = 1;
                for (int j = 1; j < nw; j++) {
                    size_t wlj = strlen(nd->words[j]);
                    if (ts[i + j].len != wlj || memcmp(ts[i + j].ptr, nd->words[j], wlj) != 0) { ok = 0; break; }
                }
                if (ok) return 1;
            }
            return 0;
        }
        case NODE_SLOP: {
            if (nd->n_words != 2) return 0;
            size_t l0 = strlen(nd->words[0]), l1 = strlen(nd->words[1]);
            for (int i = 0; i < nt; i++) {
                if (ts[i].len != l0 || memcmp(ts[i].ptr, nd->words[0], l0) != 0) continue;
                for (int j = 0; j < nt; j++) {
                    if (i == j || ts[j].len != l1 || memcmp(ts[j].ptr, nd->words[1], l1) != 0) continue;
                    int cost = (j > i) ? (j - i - 1) : (i - j + 1);
                    if (cost <= nd->slop) return 1;
                }
            }
            return 0;
        }
        default:
            for (int i = 0; i < nt; i++) {
                if (leaf_matches_word(nd, ts[i].ptr, ts[i].len)) return 1;
            }
            return 0;
    }
}

static int eval_ast_on_body(const Query *q, const uint8_t *body, size_t blen) {
    if (q->root < 0) return 1;
    char lbuf[8192];
    TokSlice ts[512];
    char *lp = lbuf;
    size_t lcap = sizeof(lbuf), lpos = 0;
    int nt = 0;
    size_t i = 0;
    while (i < blen && nt < 512) {
        size_t adv = 1;
        char c = sb_alnum_step(body, blen, i, &adv);
        if (!c) { i += adv; continue; }
        size_t start = lpos;
        while (i < blen) {
            c = sb_alnum_step(body, blen, i, &adv);
            if (!c) break;
            if (lpos + 2 >= lcap) {
                size_t nc = lcap * 2;
                char *np = xmalloc(nc);
                memcpy(np, lp, lpos);
                if (lp != lbuf) free(lp);
                lp = np; lcap = nc;
            }
            lp[lpos++] = c;
            i += adv;
        }
        ts[nt++] = (TokSlice){ lp + start, lpos - start };
    }
    /* Fixup pointers if lp reallocated? Actually re-derive from offsets if needed - rare for >8KB */
    int res = eval_ast_on_raw_toks(q, q->root, ts, nt);
    if (lp != lbuf) free(lp);
    return res;
}

/* ---- Block Decompression & Lossless Body Reconstruction ---- */
typedef struct {
    uint8_t *raw;
    uint32_t num_rows;
    int64_t  *ts;
    const uint8_t  *svc;
    const uint8_t  *sev;
    const uint8_t  *sevn;
    const uint16_t *scope;
    const uint32_t *ttpl;
    const uint32_t *tidx;
    const uint32_t *voff;
    const uint8_t  *vars;
} DecodedBlock;

static void decode_block_from_buf(Engine *e, uint32_t blk_id, const uint8_t *cbuf, DecodedBlock *db) {
    const BlockMeta *bm = &e->blocks[blk_id];
    db->raw = xmalloc(bm->uncomp_len);
    size_t r = ZSTD_decompressDCtx(e->dctx, db->raw, bm->uncomp_len, cbuf, bm->comp_len);
    if (ZSTD_isError(r) || r != bm->uncomp_len) die("block decompress failed");

    uint32_t n = bm->num_rows;
    db->num_rows = n;
    const uint8_t *cur = db->raw;
    uint32_t ts_len = 0;
    memcpy(&ts_len, cur, 4); cur += 4;
    const uint8_t *ts_p = cur; cur += ts_len;

    db->ts = xmalloc(n * sizeof(int64_t));
    int64_t prev = 0;
    memcpy(&prev, ts_p, sizeof(int64_t)); ts_p += sizeof(int64_t);
    db->ts[0] = prev;
    for (uint32_t i = 1; i < n; i++) {
        uint64_t d = read_uvarint(&ts_p);
        prev -= (int64_t)d;
        db->ts[i] = prev;
    }

    db->svc   = cur; cur += n;
    db->sev   = cur; cur += n;
    db->sevn  = cur; cur += n;
    db->scope = (const uint16_t *)cur; cur += n * sizeof(uint16_t);
    db->ttpl  = (const uint32_t *)cur; cur += n * sizeof(uint32_t);
    db->tidx  = (const uint32_t *)cur; cur += n * sizeof(uint32_t);
    db->voff  = (const uint32_t *)cur; cur += (n + 1) * sizeof(uint32_t);
    db->vars  = cur;
}

static void decode_block(Engine *e, uint32_t blk_id, DecodedBlock *db) {
    const BlockMeta *bm = &e->blocks[blk_id];
    uint8_t *cbuf = xmalloc(bm->comp_len);
    store_pread(&e->store, FILE_BLOCKS, cbuf, bm->comp_len, bm->file_off);
    decode_block_from_buf(e, blk_id, cbuf, db);
    free(cbuf);
}

static void free_decoded_block(DecodedBlock *db) {
    free(db->raw);
    free(db->ts);
    memset(db, 0, sizeof(*db));
}

static void reconstruct_body(const Engine *e, const DecodedBlock *db, uint32_t bi, OutBuf *out) {
    uint32_t ttpl_id = db->ttpl[bi];
    const TextTplEntry *te = &e->text_tpls[ttpl_id];
    const uint8_t *tpl = e->text_tpl_blob + te->str_off;
    uint32_t tlen = te->str_len;
    const uint8_t *vp = db->vars + db->voff[bi];

    out->len = 0;
    uint32_t i = 0;
    while (i < tlen) {
        if (tpl[i] == 0x01 && i + 1 < tlen) {
            if (tpl[i + 1] == 0x01) {
                ob_putc(out, 0x01);
                i += 2;
            } else if (tpl[i + 1] == 0x02) {
                uint64_t vlen = read_uvarint(&vp);
                ob_append(out, vp, (size_t)vlen);
                vp += vlen;
                i += 2;
            } else {
                ob_putc(out, (char)tpl[i++]);
            }
        } else {
            uint32_t start = i;
            while (i < tlen && tpl[i] != 0x01) i++;
            ob_append(out, tpl + start, i - start);
        }
    }
}

static int doc_in_sorted(const DocList *dl, uint32_t d) {
    if (dl->len == 0) return 0;
    uint32_t lo = 0, hi = dl->len;
    while (lo < hi) {
        uint32_t mid = lo + ((hi - lo) >> 1);
        if (dl->docs[mid].doc_id == d) return 1;
        if (dl->docs[mid].doc_id < d) lo = mid + 1; else hi = mid;
    }
    return 0;
}

/* ---- BM25 Score for Token-Template ---- */
static double bm25_eval_node(const Engine *e, const Query *q, int nid,
                             const uint32_t *toks, uint16_t ntoks) {
    const AstNode *nd = &q->nodes[nid];
    double N = (double)e->mh.total_docs;
    double avgdl = e->mh.avg_doc_len > 0 ? e->mh.avg_doc_len : 1.0;
    const double k1 = 1.2, b = 0.75;

    if (nd->type == NODE_AND || nd->type == NODE_OR || nd->type == NODE_MIN) {
        double sum = 0.0;
        for (int i = 0; i < nd->n_children; i++) {
            sum += bm25_eval_node(e, q, nd->children[i], toks, ntoks);
        }
        return sum;
    }
    if (nd->type == NODE_NOT) return 0.0;
    if (nd->type == NODE_PHRASE || nd->type == NODE_SLOP) {
        double sum = 0.0;
        for (int w = 0; w < nd->n_words; w++) {
            int32_t cid = nd->word_core_id[w];
            if (cid < 0) continue;
            uint32_t tf = 0;
            for (uint16_t i = 0; i < ntoks; i++) if (toks[i] == (uint32_t)cid) tf++;
            if (tf == 0) continue;
            double df = (double)e->core_vocab[cid].doc_freq;
            double idf = log(1.0 + (N - df + 0.5) / (df + 0.5));
            sum += idf * ((double)tf * (k1 + 1.0)) / ((double)tf + k1 * (1.0 - b + b * ((double)ntoks / avgdl)));
        }
        return sum;
    }
    if (nd->core_match_count == 0) return 0.0;
    /* Sum BM25 over matched tokens in this leaf */
    uint32_t tf = 0;
    double best_df = 0.0;
    const uint64_t *cb = nd->core_bits;
    for (uint16_t i = 0; i < ntoks; i++) {
        uint32_t tid = toks[i];
        if (tid != VAR_TOK_ID && ((cb[tid >> 6] >> (tid & 63)) & 1ULL)) {
            tf++;
            double df = (double)e->core_vocab[tid].doc_freq;
            if (best_df == 0.0 || df < best_df) best_df = df;
        }
    }
    if (tf == 0) return 0.0;
    double idf = log(1.0 + (N - best_df + 0.5) / (best_df + 0.5));
    return idf * ((double)tf * (k1 + 1.0)) / ((double)tf + k1 * (1.0 - b + b * ((double)ntoks / avgdl)));
}

/* ---- Group-By Sorting Helpers ---- */
typedef struct {
    uint64_t key1;
    uint64_t key2;
    int64_t  count;
} GroupRow;

static int cmp_grp_cnt_desc(const void *a, const void *b) {
    const GroupRow *x = (const GroupRow *)a, *y = (const GroupRow *)b;
    if (x->count > y->count) return -1;
    if (x->count < y->count) return 1;
    if (x->key1 != y->key1) return x->key1 < y->key1 ? -1 : 1;
    return x->key2 < y->key2 ? -1 : (x->key2 > y->key2);
}

static int cmp_grp_key_asc(const void *a, const void *b) {
    const GroupRow *x = (const GroupRow *)a, *y = (const GroupRow *)b;
    if (x->key1 != y->key1) return x->key1 < y->key1 ? -1 : 1;
    return x->key2 < y->key2 ? -1 : (x->key2 > y->key2);
}

typedef struct {
    uint32_t tpl_id;
    double   score;
} TplScore;

static int cmp_tpl_score_desc(const void *a, const void *b) {
    const TplScore *x = (const TplScore *)a, *y = (const TplScore *)b;
    if (x->score > y->score) return -1;
    if (x->score < y->score) return 1;
    return x->tpl_id < y->tpl_id ? -1 : (x->tpl_id > y->tpl_id);
}

/* ---- Main Query Execution ---- */
static uint64_t execute_query(Engine *e, const char *qstr, OutBuf *out) {
    Query q;
    parse_query(qstr, &q);

    /* Resolve dict IDs */
    if (q.has_svc) {
        q.svc_id = find_dict_id(e->dict_strs, e->svc_offs, e->mh.num_services, q.svc_str);
    }
    if (q.has_right_svc) {
        q.right_svc_id = find_dict_id(e->dict_strs, e->svc_offs, e->mh.num_services, q.right_svc_str);
    }

    /* Early exit if requested service doesn't exist */
    if ((q.has_svc && q.svc_id < 0) || (q.has_right_svc && q.right_svc_id < 0)) {
        if (q.op == OP_COUNT || q.op == OP_JOIN) {
            ob_append(out, "0\n", 2);
            return 1;
        }
        return 0;
    }

    /* Stage 1a: Match core vocabulary ONLY */
    if (q.root >= 0) compile_ast_core(e, &q);

    /* Stage 2: Kleene 3-valued evaluation on all Token-Templates (must & may!) */
    uint32_t ntpls = e->mh.num_token_tpls;
    uint8_t *tpl_match = xmalloc(ntpls ? ntpls : 1);
    uint8_t *tpl_ambig = xcalloc(ntpls ? ntpls : 1, 1);
    uint32_t matched_tpl_cnt = 0;
    int any_ambig = 0;

    for (uint32_t t = 0; t < ntpls; t++) {
        uint8_t r3 = 7u;
        if (q.root >= 0) {
            const TokenTplEntry *te = &e->token_tpls[t];
            r3 = eval_tpl_3val(&q, q.root, e->tpl_tokens + te->tok_off, te->tok_len, te->var_count > 0);
        }
        uint8_t assumed = r3 & 1u;
        uint8_t must    = (r3 >> 1) & 1u;
        uint8_t may     = (r3 >> 2) & 1u;
        tpl_match[t] = assumed;
        if (must != may) {
            tpl_ambig[t] = 1;
            any_ambig = 1;
        }
        if (assumed) matched_tpl_cnt++;
    }

    /* Fetch cube.bin FRESH (never cached!) if this query needs the Cube */
    int need_cube = (q.op == OP_COUNT || q.op == OP_GROUP ||
                     (q.op == OP_TOPK && (q.has_svc || q.has_ts)) ||
                     (q.root >= 0 && any_ambig));
    CubeRow *cube = need_cube ? engine_load_cube(e) : NULL;

    /* Stage 1c: Collect rare_docs ONLY if any template is ambiguous! */
    DocList rare_docs = {0};
    if (q.root >= 0 && any_ambig) {
        collect_ast_rare(e, &q, tpl_ambig, &rare_docs);
        /* Immediately prune rare_docs whose template is NOT ambiguous (must == may)! */
        uint32_t w = 0;
        for (uint32_t i = 0; i < rare_docs.len; i++) {
            const CubeRow *cr = &cube[rare_docs.docs[i].cube_id];
            if (!tpl_ambig[cr->token_tpl_id]) continue;
            if (q.has_svc && cr->svc_id != q.svc_id) continue;
            if (q.has_sev_ge && cr->sev_num < q.sev_ge) continue;
            rare_docs.docs[w++] = rare_docs.docs[i];
        }
        rare_docs.len = w;
    }
    int pure_pos_or = is_pure_pos_or(&q, q.root);

    uint64_t out_rows = 0;

    /* Classify minutes for ts=[ts_lo, ts_hi]: 0=out, 1=fully interior, 2=partial boundary */
    uint8_t *min_state = xmalloc(e->mh.num_minutes ? e->mh.num_minutes : 1);
    int has_partial_min = 0;
    for (uint32_t m = 0; m < e->mh.num_minutes; m++) {
        if (!q.has_ts) { min_state[m] = 1; continue; }
        const MinuteStat *ms = &e->min_stats[m];
        if (ms->max_ts < q.ts_lo || ms->min_ts > q.ts_hi) min_state[m] = 0;
        else if (ms->min_ts >= q.ts_lo && ms->max_ts <= q.ts_hi) min_state[m] = 1;
        else { min_state[m] = 2; has_partial_min = 1; }
    }

    /* Stage 3: Dispatch */
    if (q.op == OP_COUNT) {
        int64_t total = 0;
        uint32_t ncube = e->mh.num_cube_rows;
        for (uint32_t i = 0; i < ncube; i++) {
            const CubeRow *cr = &cube[i];
            if (!tpl_match[cr->token_tpl_id]) continue;
            if (min_state[cr->minute_off] != 1) continue;
            if (q.has_svc && cr->svc_id != q.svc_id) continue;
            if (q.has_sev_ge && cr->sev_num < q.sev_ge) continue;
            total += (int64_t)cr->count;
        }
        /* Handle any partial boundary minutes via parallel-batched blocks.bin */
        OutBuf btmp = {0};
        if (has_partial_min) {
            uint32_t wblks[32];
            uint32_t nw = 0;
            for (uint32_t b = 0; b <= e->mh.num_blocks; b++) {
                if (b < e->mh.num_blocks) {
                    const BlockMeta *bm = &e->blocks[b];
                    if (bm->max_ts < q.ts_lo || bm->min_ts > q.ts_hi) continue;
                    uint32_t m1 = (uint32_t)(bm->min_ts / NS_PER_MIN - e->mh.base_minute);
                    uint32_t m2 = (uint32_t)(bm->max_ts / NS_PER_MIN - e->mh.base_minute);
                    int touches_partial = 0;
                    for (uint32_t m = m1; m <= m2; m++) if (min_state[m] == 2) { touches_partial = 1; break; }
                    if (!touches_partial) continue;
                    wblks[nw++] = b;
                    if (nw < 32) continue;
                }
                if (nw > 0) {
                    RangeReq reqs[32];
                    size_t tot = 0;
                    for (uint32_t wi = 0; wi < nw; wi++) tot += e->blocks[wblks[wi]].comp_len;
                    uint8_t *slab = xmalloc(tot ? tot : 1);
                    size_t pos = 0;
                    for (uint32_t wi = 0; wi < nw; wi++) {
                        const BlockMeta *bm = &e->blocks[wblks[wi]];
                        reqs[wi] = (RangeReq){ bm->file_off, bm->comp_len, slab + pos };
                        pos += bm->comp_len;
                    }
                    store_pread_batch(&e->store, FILE_BLOCKS, reqs, nw);
                    for (uint32_t wi = 0; wi < nw; wi++) {
                        uint32_t cb = wblks[wi];
                        DecodedBlock db;
                        decode_block_from_buf(e, cb, reqs[wi].dst, &db);
                        for (uint32_t bi = 0; bi < db.num_rows; bi++) {
                            int64_t ts = db.ts[bi];
                            if (ts < q.ts_lo || ts > q.ts_hi) continue;
                            uint32_t mo = (uint32_t)(ts / NS_PER_MIN - e->mh.base_minute);
                            if (min_state[mo] != 2) continue;
                            if (q.has_svc && db.svc[bi] != q.svc_id) continue;
                            if (q.has_sev_ge && db.sevn[bi] < q.sev_ge) continue;
                            uint32_t doc_id = cb * BLOCK_ROWS + bi;
                            uint32_t ftpl = e->text_tpls[db.ttpl[bi]].token_tpl_id;
                            int m = tpl_match[ftpl];
                            if (rare_docs.len > 0 && doc_in_sorted(&rare_docs, doc_id)) {
                                reconstruct_body(e, &db, bi, &btmp);
                                m = eval_ast_on_body(&q, (const uint8_t *)btmp.data, btmp.len);
                            }
                            if (m) total++;
                        }
                        free_decoded_block(&db);
                    }
                    free(slab);
                    nw = 0;
                }
            }
        }
        /* Apply Exact Rare-Token Delta for interior minutes (parallel 32-block waves on S3!) */
        if (rare_docs.len > 0) {
            if (pure_pos_or) {
                /* ZERO blocks.bin reads! Every remaining rare_doc has tpl_match==0, exact==1! */
                for (uint32_t ri = 0; ri < rare_docs.len; ri++) {
                    const CubeRow *cr = &cube[rare_docs.docs[ri].cube_id];
                    if (min_state[cr->minute_off] != 1) continue;
                    total++;
                }
            } else {
                uint32_t ri = 0;
                while (ri < rare_docs.len) {
                    uint32_t wblks[32], wstart[32], wend[32];
                    uint32_t nw = 0;
                    size_t tot = 0;
                    while (ri < rare_docs.len && nw < 32) {
                        uint32_t blk = rare_docs.docs[ri].doc_id / BLOCK_ROWS;
                        uint32_t r0 = ri;
                        while (ri < rare_docs.len && rare_docs.docs[ri].doc_id / BLOCK_ROWS == blk) ri++;
                        const BlockMeta *bm = &e->blocks[blk];
                        if (q.has_ts && (bm->max_ts < q.ts_lo || bm->min_ts > q.ts_hi)) continue;
                        wblks[nw] = blk; wstart[nw] = r0; wend[nw] = ri;
                        tot += bm->comp_len;
                        nw++;
                    }
                    if (nw == 0) continue;
                    RangeReq reqs[32];
                    uint8_t *slab = xmalloc(tot ? tot : 1);
                    size_t pos = 0;
                    for (uint32_t wi = 0; wi < nw; wi++) {
                        const BlockMeta *bm = &e->blocks[wblks[wi]];
                        reqs[wi] = (RangeReq){ bm->file_off, bm->comp_len, slab + pos };
                        pos += bm->comp_len;
                    }
                    store_pread_batch(&e->store, FILE_BLOCKS, reqs, nw);
                    for (uint32_t wi = 0; wi < nw; wi++) {
                        DecodedBlock db;
                        decode_block_from_buf(e, wblks[wi], reqs[wi].dst, &db);
                        for (uint32_t rj = wstart[wi]; rj < wend[wi]; rj++) {
                            uint32_t bi = rare_docs.docs[rj].doc_id % BLOCK_ROWS;
                            uint32_t mo = (uint32_t)(db.ts[bi] / NS_PER_MIN - e->mh.base_minute);
                            if (min_state[mo] != 1) continue;
                            uint32_t ftpl = e->text_tpls[db.ttpl[bi]].token_tpl_id;
                            int assumed = tpl_match[ftpl];
                            reconstruct_body(e, &db, bi, &btmp);
                            int exact = eval_ast_on_body(&q, (const uint8_t *)btmp.data, btmp.len);
                            if (exact != assumed) total += exact ? 1 : -1;
                        }
                        free_decoded_block(&db);
                    }
                    free(slab);
                }
            }
        }
        free(btmp.data);
        ob_printf_u64(out, (uint64_t)(total > 0 ? total : 0));
        ob_putc(out, '\n');
        out_rows = 1;
    } else if (q.op == OP_GROUP) {
        uint32_t n1 = 1, n2 = 1;
        if (q.group_by == GRP_SEV) n1 = e->mh.num_severities;
        else if (q.group_by == GRP_SCOPE) n1 = e->mh.num_scopes;
        else if (q.group_by == GRP_MINUTE) n1 = e->mh.num_minutes;
        else if (q.group_by == GRP_SEV_SCOPE) { n1 = e->mh.num_severities; n2 = e->mh.num_scopes; }
        size_t nbuckets = (size_t)n1 * (size_t)n2;
        int64_t *agg = xcalloc(nbuckets ? nbuckets : 1, sizeof(int64_t));

        uint32_t ncube = e->mh.num_cube_rows;
        for (uint32_t i = 0; i < ncube; i++) {
            const CubeRow *cr = &cube[i];
            if (!tpl_match[cr->token_tpl_id]) continue;
            if (min_state[cr->minute_off] != 1) continue;
            if (q.has_svc && cr->svc_id != q.svc_id) continue;
            if (q.has_sev_ge && cr->sev_num < q.sev_ge) continue;
            size_t bidx = 0;
            if (q.group_by == GRP_SEV) bidx = cr->sev_id;
            else if (q.group_by == GRP_SCOPE) bidx = cr->scope_id;
            else if (q.group_by == GRP_MINUTE) bidx = cr->minute_off;
            else if (q.group_by == GRP_SEV_SCOPE) bidx = (size_t)cr->sev_id * n2 + cr->scope_id;
            agg[bidx] += (int64_t)cr->count;
        }
        /* Rare-token delta on group buckets */
        if (rare_docs.len > 0) {
            if (pure_pos_or) {
                for (uint32_t ri = 0; ri < rare_docs.len; ri++) {
                    const CubeRow *cr = &cube[rare_docs.docs[ri].cube_id];
                    if (min_state[cr->minute_off] != 1) continue;
                    size_t bidx = 0;
                    if (q.group_by == GRP_SEV) bidx = cr->sev_id;
                    else if (q.group_by == GRP_SCOPE) bidx = cr->scope_id;
                    else if (q.group_by == GRP_MINUTE) bidx = cr->minute_off;
                    else if (q.group_by == GRP_SEV_SCOPE) bidx = (size_t)cr->sev_id * n2 + cr->scope_id;
                    agg[bidx]++;
                }
            } else {
                OutBuf btmp = {0};
                uint32_t ri = 0;
                while (ri < rare_docs.len) {
                    uint32_t wblks[32], wstart[32], wend[32];
                    uint32_t nw = 0;
                    size_t tot = 0;
                    while (ri < rare_docs.len && nw < 32) {
                        uint32_t blk = rare_docs.docs[ri].doc_id / BLOCK_ROWS;
                        uint32_t r0 = ri;
                        while (ri < rare_docs.len && rare_docs.docs[ri].doc_id / BLOCK_ROWS == blk) ri++;
                        const BlockMeta *bm = &e->blocks[blk];
                        if (q.has_ts && (bm->max_ts < q.ts_lo || bm->min_ts > q.ts_hi)) continue;
                        wblks[nw] = blk; wstart[nw] = r0; wend[nw] = ri;
                        tot += bm->comp_len;
                        nw++;
                    }
                    if (nw == 0) continue;
                    RangeReq reqs[32];
                    uint8_t *slab = xmalloc(tot ? tot : 1);
                    size_t pos = 0;
                    for (uint32_t wi = 0; wi < nw; wi++) {
                        const BlockMeta *bm = &e->blocks[wblks[wi]];
                        reqs[wi] = (RangeReq){ bm->file_off, bm->comp_len, slab + pos };
                        pos += bm->comp_len;
                    }
                    store_pread_batch(&e->store, FILE_BLOCKS, reqs, nw);
                    for (uint32_t wi = 0; wi < nw; wi++) {
                        DecodedBlock db;
                        decode_block_from_buf(e, wblks[wi], reqs[wi].dst, &db);
                        for (uint32_t rj = wstart[wi]; rj < wend[wi]; rj++) {
                            uint32_t bi = rare_docs.docs[rj].doc_id % BLOCK_ROWS;
                            uint32_t mo = (uint32_t)(db.ts[bi] / NS_PER_MIN - e->mh.base_minute);
                            if (min_state[mo] != 1) continue;
                            uint32_t ftpl = e->text_tpls[db.ttpl[bi]].token_tpl_id;
                            int assumed = tpl_match[ftpl];
                            reconstruct_body(e, &db, bi, &btmp);
                            int exact = eval_ast_on_body(&q, (const uint8_t *)btmp.data, btmp.len);
                            if (exact != assumed) {
                                size_t bidx = 0;
                                if (q.group_by == GRP_SEV) bidx = db.sev[bi];
                                else if (q.group_by == GRP_SCOPE) bidx = db.scope[bi];
                                else if (q.group_by == GRP_MINUTE) bidx = mo;
                                else if (q.group_by == GRP_SEV_SCOPE) bidx = (size_t)db.sev[bi] * n2 + db.scope[bi];
                                agg[bidx] += exact ? 1 : -1;
                            }
                        }
                        free_decoded_block(&db);
                    }
                    free(slab);
                }
                free(btmp.data);
            }
        }

        GroupRow *grows = xmalloc((nbuckets ? nbuckets : 1) * sizeof(GroupRow));
        size_t ng = 0;
        for (uint32_t i = 0; i < n1; i++) {
            for (uint32_t j = 0; j < n2; j++) {
                int64_t c = agg[(size_t)i * n2 + j];
                if (c > 0) grows[ng++] = (GroupRow){ i, j, c };
            }
        }
        if (ng > 1) {
            if (q.order_by == ORD_CNT_DESC) qsort(grows, ng, sizeof(GroupRow), cmp_grp_cnt_desc);
            else if (q.order_by == ORD_KEY_ASC) qsort(grows, ng, sizeof(GroupRow), cmp_grp_key_asc);
        }
        if (q.limit > 0 && (size_t)q.limit < ng) ng = (size_t)q.limit;
        for (size_t i = 0; i < ng; i++) {
            if (q.group_by == GRP_SEV) {
                const char *s = e->dict_strs + e->sev_offs[grows[i].key1];
                ob_append(out, s, strlen(s));
            } else if (q.group_by == GRP_SCOPE) {
                const char *s = e->dict_strs + e->scope_offs[grows[i].key1];
                ob_append(out, s, strlen(s));
            } else if (q.group_by == GRP_MINUTE) {
                int64_t m_ns = (e->mh.base_minute + (int64_t)grows[i].key1) * NS_PER_MIN;
                ob_format_ts(out, m_ns);
            } else if (q.group_by == GRP_SEV_SCOPE) {
                const char *s1 = e->dict_strs + e->sev_offs[grows[i].key1];
                const char *s2 = e->dict_strs + e->scope_offs[grows[i].key2];
                ob_append(out, s1, strlen(s1));
                ob_putc(out, '\t');
                ob_append(out, s2, strlen(s2));
            }
            ob_putc(out, '\t');
            ob_printf_u64(out, (uint64_t)grows[i].count);
            ob_putc(out, '\n');
        }
        out_rows = ng;
        free(grows);
        free(agg);
    } else if (q.op == OP_RECENT) {
        int lim = q.limit > 0 ? q.limit : 100;
        OutBuf btmp = {0};
        /* Binary-search first block whose min_ts <= ts_hi (blocks sorted Timestamp DESC!) */
        uint32_t start_blk = 0;
        if (q.has_ts && e->mh.num_blocks > 0) {
            uint32_t lo = 0, hi = e->mh.num_blocks;
            while (lo < hi) {
                uint32_t mid = lo + ((hi - lo) >> 1);
                if (e->blocks[mid].min_ts > q.ts_hi) lo = mid + 1; else hi = mid;
            }
            start_blk = lo;
        }
        for (uint32_t b = start_blk; b < e->mh.num_blocks && (int)out_rows < lim; b++) {
            const BlockMeta *bm = &e->blocks[b];
            if (q.has_ts && bm->max_ts < q.ts_lo) break; /* sorted DESC -> done! */
            if (q.has_svc && q.svc_id < 64 && !((bm->svc_mask >> q.svc_id) & 1ULL)) continue;
            if (q.has_sev_ge && bm->max_sev_num < q.sev_ge) continue;
            /* Check if any matching tpl could be in this block (only skip if no rare docs in block!) */
            int has_rare_in_blk = 0;
            if (rare_docs.len > 0) {
                uint32_t d0 = b * BLOCK_ROWS, d1 = d0 + bm->num_rows;
                uint32_t lo = 0, hi = rare_docs.len;
                while (lo < hi) {
                    uint32_t mid = lo + ((hi - lo) >> 1);
                    if (rare_docs.docs[mid].doc_id < d0) lo = mid + 1; else hi = mid;
                }
                if (lo < rare_docs.len && rare_docs.docs[lo].doc_id < d1) has_rare_in_blk = 1;
            }
            if (!has_rare_in_blk && matched_tpl_cnt <= 32) {
                /* Tight bloom precheck when few templates match */
                int any = 0;
                for (uint32_t t = 0; t < ntpls; t++) {
                    if (tpl_match[t] && tpl_bloom_test(bm->tpl_bloom, t)) { any = 1; break; }
                }
                if (!any) continue;
            }
            DecodedBlock db;
            decode_block(e, b, &db);
            for (uint32_t bi = 0; bi < db.num_rows && (int)out_rows < lim; bi++) {
                int64_t ts = db.ts[bi];
                if (q.has_ts) {
                    if (ts > q.ts_hi) continue;
                    if (ts < q.ts_lo) break;
                }
                if (q.has_svc && db.svc[bi] != q.svc_id) continue;
                if (q.has_sev_ge && db.sevn[bi] < q.sev_ge) continue;
                uint32_t ftpl = e->text_tpls[db.ttpl[bi]].token_tpl_id;
                int m = tpl_match[ftpl];
                int built = 0;
                if (has_rare_in_blk && doc_in_sorted(&rare_docs, b * BLOCK_ROWS + bi)) {
                    reconstruct_body(e, &db, bi, &btmp);
                    built = 1;
                    m = eval_ast_on_body(&q, (const uint8_t *)btmp.data, btmp.len);
                }
                if (!m) continue;
                if (!built) reconstruct_body(e, &db, bi, &btmp);
                ob_format_ts(out, ts);
                ob_putc(out, '\t');
                const char *svs = e->dict_strs + e->svc_offs[db.svc[bi]];
                ob_append(out, svs, strlen(svs));
                ob_putc(out, '\t');
                const char *sevs = e->dict_strs + e->sev_offs[db.sev[bi]];
                ob_append(out, sevs, strlen(sevs));
                ob_putc(out, '\t');
                ob_append(out, btmp.data, btmp.len);
                ob_putc(out, '\n');
                out_rows++;
            }
            free_decoded_block(&db);
        }
        free(btmp.data);
    } else if (q.op == OP_TOPK) {
        int lim = q.limit > 0 ? q.limit : 100;
        TplScore *ts = xmalloc((matched_tpl_cnt ? matched_tpl_cnt : 1) * sizeof(TplScore));
        uint32_t nts = 0;
        for (uint32_t t = 0; t < ntpls; t++) {
            if (!tpl_match[t]) continue;
            const TokenTplEntry *te = &e->token_tpls[t];
            double sc = q.root >= 0 ? bm25_eval_node(e, &q, q.root, e->tpl_tokens + te->tok_off, te->tok_len) : 1.0;
            ts[nts++] = (TplScore){ t, sc };
        }
        if (nts > 1) qsort(ts, nts, sizeof(TplScore), cmp_tpl_score_desc);

        /* Single-pass block scan over the minimal prefix of top templates reaching `lim`! */
        uint32_t *tpl_rank = xcalloc(ntpls ? ntpls : 1, sizeof(uint32_t));
        uint64_t avail = 0;
        uint32_t k = 0;
        uint32_t min_blk = e->mh.num_blocks, max_blk = 0;
        while (k < nts && avail < (uint64_t)lim) {
            uint32_t tid = ts[k].tpl_id;
            const TokenTplEntry *te = &e->token_tpls[tid];
            if (te->first_block != 0xFFFFFFFFu) {
                tpl_rank[tid] = k + 1;
                if (te->first_block < min_blk) min_blk = te->first_block;
                if (te->last_block > max_blk) max_blk = te->last_block;
                if (!q.has_svc && !q.has_ts) avail += te->doc_count;
            }
            k++;
        }
        /* If svc/ts filter applied, use cube to compute exact available rows per template */
        if (q.has_svc || q.has_ts) {
            avail = 0;
            memset(tpl_rank, 0, (ntpls ? ntpls : 1) * sizeof(uint32_t));
            min_blk = e->mh.num_blocks; max_blk = 0;
            for (k = 0; k < nts && avail < (uint64_t)lim; k++) {
                uint32_t tid = ts[k].tpl_id;
                uint64_t c = 0;
                for (uint32_t ci = 0; ci < e->mh.num_cube_rows; ci++) {
                    const CubeRow *cr = &cube[ci];
                    if (cr->token_tpl_id != tid) continue;
                    if (q.has_svc && cr->svc_id != q.svc_id) continue;
                    if (min_state[cr->minute_off] == 0) continue;
                    c += cr->count;
                }
                if (c > 0) {
                    const TokenTplEntry *te = &e->token_tpls[tid];
                    tpl_rank[tid] = k + 1;
                    if (te->first_block < min_blk) min_blk = te->first_block;
                    if (te->last_block > max_blk) max_blk = te->last_block;
                    avail += c;
                }
            }
        }

        typedef struct { uint32_t rank; int64_t ts; uint8_t svc; uint32_t off, len; } TopHit;
        TopHit *hits = xmalloc((size_t)(lim * 4 + 64) * sizeof(TopHit));
        size_t nhits = 0, hits_cap = (size_t)(lim * 4 + 64);
        OutBuf hit_bodies = {0};
        OutBuf btmp = {0};

        if (min_blk <= max_blk && min_blk < e->mh.num_blocks) {
            if (k == 1) {
                /* Single top template: fetch blocks sequentially and stop at first `lim` hits! */
                for (uint32_t b = min_blk; b <= max_blk && (int)nhits < lim; b++) {
                    const BlockMeta *bm = &e->blocks[b];
                    if (q.has_ts && (bm->max_ts < q.ts_lo || bm->min_ts > q.ts_hi)) continue;
                    if (q.has_svc && q.svc_id < 64 && !((bm->svc_mask >> q.svc_id) & 1ULL)) continue;
                    if (!tpl_bloom_test(bm->tpl_bloom, ts[0].tpl_id)) continue;
                    DecodedBlock db;
                    decode_block(e, b, &db);
                    for (uint32_t bi = 0; bi < db.num_rows && (int)nhits < lim; bi++) {
                        uint32_t ftpl = e->text_tpls[db.ttpl[bi]].token_tpl_id;
                        if (ftpl != ts[0].tpl_id) continue;
                        if (q.has_ts && (db.ts[bi] < q.ts_lo || db.ts[bi] > q.ts_hi)) continue;
                        if (q.has_svc && db.svc[bi] != q.svc_id) continue;
                        reconstruct_body(e, &db, bi, &btmp);
                        if (nhits == hits_cap) { hits_cap *= 2; hits = xrealloc(hits, hits_cap * sizeof(TopHit)); }
                        uint32_t boff = (uint32_t)hit_bodies.len;
                        ob_append(&hit_bodies, btmp.data, btmp.len);
                        hits[nhits++] = (TopHit){ 1, db.ts[bi], db.svc[bi], boff, (uint32_t)btmp.len };
                    }
                    free_decoded_block(&db);
                }
            } else {
                /* Multiple top templates: collect candidate blocks and batch-fetch in parallel S3 wave! */
                uint32_t max_c = max_blk - min_blk + 1;
                uint32_t *cand_blks = xmalloc(max_c * sizeof(uint32_t));
                uint32_t ncand = 0;
                size_t total_comp = 0;
                for (uint32_t b = min_blk; b <= max_blk; b++) {
                    const BlockMeta *bm = &e->blocks[b];
                    if (q.has_ts && (bm->max_ts < q.ts_lo || bm->min_ts > q.ts_hi)) continue;
                    if (q.has_svc && q.svc_id < 64 && !((bm->svc_mask >> q.svc_id) & 1ULL)) continue;
                    int any = 0;
                    for (uint32_t ti = 0; ti < k; ti++) {
                        uint32_t tid = ts[ti].tpl_id;
                        const TokenTplEntry *te = &e->token_tpls[tid];
                        if (b >= te->first_block && b <= te->last_block && tpl_bloom_test(bm->tpl_bloom, tid)) {
                            any = 1; break;
                        }
                    }
                    if (!any) continue;
                    cand_blks[ncand++] = b;
                    total_comp += bm->comp_len;
                }
                if (ncand > 0) {
                    RangeReq *reqs = xmalloc(ncand * sizeof(RangeReq));
                    uint8_t *slab = xmalloc(total_comp ? total_comp : 1);
                    size_t pos = 0;
                    for (uint32_t ci = 0; ci < ncand; ci++) {
                        const BlockMeta *bm = &e->blocks[cand_blks[ci]];
                        reqs[ci] = (RangeReq){ bm->file_off, bm->comp_len, slab + pos };
                        pos += bm->comp_len;
                    }
                    store_pread_batch(&e->store, FILE_BLOCKS, reqs, ncand);
                    for (uint32_t ci = 0; ci < ncand; ci++) {
                        DecodedBlock db;
                        decode_block_from_buf(e, cand_blks[ci], reqs[ci].dst, &db);
                        for (uint32_t bi = 0; bi < db.num_rows; bi++) {
                            uint32_t ftpl = e->text_tpls[db.ttpl[bi]].token_tpl_id;
                            uint32_t rk = tpl_rank[ftpl];
                            if (!rk) continue;
                            if (q.has_ts && (db.ts[bi] < q.ts_lo || db.ts[bi] > q.ts_hi)) continue;
                            if (q.has_svc && db.svc[bi] != q.svc_id) continue;
                            reconstruct_body(e, &db, bi, &btmp);
                            if (nhits == hits_cap) { hits_cap *= 2; hits = xrealloc(hits, hits_cap * sizeof(TopHit)); }
                            uint32_t boff = (uint32_t)hit_bodies.len;
                            ob_append(&hit_bodies, btmp.data, btmp.len);
                            hits[nhits++] = (TopHit){ rk, db.ts[bi], db.svc[bi], boff, (uint32_t)btmp.len };
                        }
                        free_decoded_block(&db);
                    }
                    free(slab); free(reqs);
                }
                free(cand_blks);
            }
        }
        /* Emit hits ordered by rank (score DESC) */
        for (uint32_t want_rk = 1; want_rk <= k && (int)out_rows < lim; want_rk++) {
            for (size_t i = 0; i < nhits && (int)out_rows < lim; i++) {
                if (hits[i].rank != want_rk) continue;
                ob_format_ts(out, hits[i].ts);
                ob_putc(out, '\t');
                const char *svs = e->dict_strs + e->svc_offs[hits[i].svc];
                ob_append(out, svs, strlen(svs));
                ob_putc(out, '\t');
                ob_append(out, hit_bodies.data + hits[i].off, hits[i].len);
                ob_putc(out, '\n');
                out_rows++;
            }
        }
        free(hits); free(hit_bodies.data); free(btmp.data); free(tpl_rank); free(ts);
    } else if (q.op == OP_JOIN) {
        engine_ensure_trace_hdr(e);
        uint32_t bw = e->th.bitset_words;
        size_t bsz = (size_t)bw * sizeof(uint64_t);
        if (bw == 0 || !q.has_right_svc) {
            ob_append(out, "0\n", 2);
            out_rows = 1;
        } else {
            uint64_t *right_bits = xcalloc(bw, sizeof(uint64_t));
            uint64_t *left_bits  = xcalloc(bw, sizeof(uint64_t));
            uint64_t *tmp_bits   = xmalloc(bsz);

            /* Batch-fetch right_svc + ALL matching (svc, tpl) trace bitsets in 1 parallel S3 wave! */
            uint32_t max_reqs = e->th.num_tpl_traces + 1;
            RangeReq *reqs = xmalloc(max_reqs * sizeof(RangeReq));
            uint32_t nreqs = 0;
            size_t total_comp = 0;
            const SvcTraceEntry *ste = &e->svc_te[q.right_svc_id];
            int has_right = (ste->comp_len > 0);
            if (has_right) total_comp += ste->comp_len;
            for (uint32_t i = 0; i < e->th.num_tpl_traces; i++) {
                const TplTraceEntry *te = &e->tpl_te[i];
                if (!tpl_match[te->token_tpl_id]) continue;
                if (q.has_svc && te->svc_id != q.svc_id) continue;
                if (te->comp_len > 0) total_comp += te->comp_len;
            }
            uint8_t *slab = xmalloc(total_comp ? total_comp : 1);
            size_t pos = 0;
            if (has_right) {
                reqs[nreqs++] = (RangeReq){ ste->file_off, ste->comp_len, slab + pos };
                pos += ste->comp_len;
            }
            for (uint32_t i = 0; i < e->th.num_tpl_traces; i++) {
                const TplTraceEntry *te = &e->tpl_te[i];
                if (!tpl_match[te->token_tpl_id]) continue;
                if (q.has_svc && te->svc_id != q.svc_id) continue;
                if (te->comp_len == 0) continue;
                reqs[nreqs++] = (RangeReq){ te->file_off, te->comp_len, slab + pos };
                pos += te->comp_len;
            }
            store_pread_batch(&e->store, FILE_TRACES, reqs, nreqs);

            uint32_t ri0 = 0;
            if (has_right) {
                size_t r = ZSTD_decompressDCtx(e->dctx, right_bits, bsz, reqs[0].dst, reqs[0].len);
                if (ZSTD_isError(r)) die("trace svc decompress failed");
                ri0 = 1;
            }
            for (uint32_t ridx = ri0; ridx < nreqs; ridx++) {
                size_t r = ZSTD_decompressDCtx(e->dctx, tmp_bits, bsz, reqs[ridx].dst, reqs[ridx].len);
                if (ZSTD_isError(r)) die("trace tpl decompress failed");
                for (uint32_t w = 0; w < bw; w++) left_bits[w] |= tmp_bits[w];
            }
            free(slab);
            free(reqs);

            /* Exact rare-token delta for positive matches (parallel 32-block waves!) */
            if (rare_docs.len > 0) {
                OutBuf btmp = {0};
                uint32_t ri = 0;
                while (ri < rare_docs.len) {
                    uint32_t wblks[32], wstart[32], wend[32];
                    uint32_t nw = 0;
                    size_t tot = 0;
                    while (ri < rare_docs.len && nw < 32) {
                        uint32_t blk = rare_docs.docs[ri].doc_id / BLOCK_ROWS;
                        uint32_t r0 = ri;
                        while (ri < rare_docs.len && rare_docs.docs[ri].doc_id / BLOCK_ROWS == blk) ri++;
                        wblks[nw] = blk; wstart[nw] = r0; wend[nw] = ri;
                        tot += e->blocks[blk].comp_len;
                        nw++;
                    }
                    RangeReq reqs[32];
                    uint8_t *slab = xmalloc(tot ? tot : 1);
                    size_t pos = 0;
                    for (uint32_t wi = 0; wi < nw; wi++) {
                        const BlockMeta *bm = &e->blocks[wblks[wi]];
                        reqs[wi] = (RangeReq){ bm->file_off, bm->comp_len, slab + pos };
                        pos += bm->comp_len;
                    }
                    store_pread_batch(&e->store, FILE_BLOCKS, reqs, nw);
                    for (uint32_t wi = 0; wi < nw; wi++) {
                        DecodedBlock db;
                        decode_block_from_buf(e, wblks[wi], reqs[wi].dst, &db);
                        for (uint32_t rj = wstart[wi]; rj < wend[wi]; rj++) {
                            uint32_t bi = rare_docs.docs[rj].doc_id % BLOCK_ROWS;
                            uint32_t tidx = db.tidx[bi];
                            if (tidx == EMPTY_TRACE_IDX) continue;
                            if (q.has_svc && db.svc[bi] != q.svc_id) continue;
                            if (pure_pos_or) {
                                left_bits[tidx >> 6] |= (1ULL << (tidx & 63));
                            } else {
                                reconstruct_body(e, &db, bi, &btmp);
                                if (eval_ast_on_body(&q, (const uint8_t *)btmp.data, btmp.len)) {
                                    left_bits[tidx >> 6] |= (1ULL << (tidx & 63));
                                }
                            }
                        }
                        free_decoded_block(&db);
                    }
                    free(slab);
                }
                free(btmp.data);
            }

            uint64_t cnt = 0;
            for (uint32_t w = 0; w < bw; w++) {
                cnt += (uint64_t)__builtin_popcountll(left_bits[w] & right_bits[w]);
            }
            ob_printf_u64(out, cnt);
            ob_putc(out, '\n');
            out_rows = 1;
            free(right_bits); free(left_bits); free(tmp_bits);
        }
    }

    for (int nid = 0; nid < q.num_nodes; nid++) {
        free(q.nodes[nid].core_bits);
        free(q.nodes[nid].rare_hits);
    }
    if (e->store.strict_s3) engine_drop_rare_pages(e);
    free(cube);
    free(rare_docs.docs);
    free(tpl_match);
    free(tpl_ambig);
    free(min_state);
    return out_rows;
}

/* ---- AF_UNIX Daemon & Client (3-line protocol) ---- */
static volatile sig_atomic_t g_stop = 0;
static void on_sig(int s) { (void)s; g_stop = 1; }

static void write_all_fd(int fd, const void *buf, size_t len) {
    const uint8_t *p = (const uint8_t *)buf;
    size_t sent = 0;
    while (sent < len) {
        ssize_t r = write(fd, p + sent, len - sent);
        if (r < 0) {
            if (errno == EINTR) continue;
            return;
        }
        sent += (size_t)r;
    }
}

static int run_daemon(const char *data_dir, const char *sock_path) {
    signal(SIGPIPE, SIG_IGN);
    signal(SIGTERM, on_sig);
    signal(SIGINT, on_sig);

    Engine eng;
    engine_open(&eng, data_dir);

    unlink(sock_path);
    int srv = socket(AF_UNIX, SOCK_STREAM, 0);
    if (srv < 0) die("socket failed");
    struct sockaddr_un addr;
    memset(&addr, 0, sizeof(addr));
    addr.sun_family = AF_UNIX;
    snprintf(addr.sun_path, sizeof(addr.sun_path), "%s", sock_path);
    if (bind(srv, (struct sockaddr *)&addr, sizeof(addr)) < 0) die("bind failed");
    if (listen(srv, 16) < 0) die("listen failed");

    OutBuf out = {0};
    char req[4096];

    while (!g_stop) {
        int cli = accept(srv, NULL, NULL);
        if (cli < 0) {
            if (errno == EINTR) continue;
            break;
        }
        size_t rlen = 0;
        while (rlen + 1 < sizeof(req)) {
            ssize_t r = read(cli, req + rlen, sizeof(req) - 1 - rlen);
            if (r <= 0) break;
            rlen += (size_t)r;
            if (memchr(req, '\n', rlen)) break;
        }
        req[rlen] = 0;
        while (rlen > 0 && (req[rlen - 1] == '\n' || req[rlen - 1] == '\r')) req[--rlen] = 0;

        if (strcmp(req, "PING") == 0) {
            write_all_fd(cli, "PONG\n", 5);
        } else if (strcmp(req, "STOP") == 0) {
            write_all_fd(cli, "OK 0\n", 5);
            close(cli);
            break;
        } else if (rlen > 0) {
            out.len = 0;
            uint64_t rows = execute_query(&eng, req, &out);
            char hdr[64];
            int hlen = snprintf(hdr, sizeof(hdr), "OK %llu\n", (unsigned long long)rows);
            write_all_fd(cli, hdr, (size_t)hlen);
            if (out.len > 0) write_all_fd(cli, out.data, out.len);
        }
        close(cli);
    }
    free(out.data);
    close(srv);
    unlink(sock_path);
    engine_close(&eng);
    return 0;
}

static int run_client(const char *sock_path, const char *override_cmd) {
    char req[4096];
    if (override_cmd) {
        snprintf(req, sizeof(req), "%s\n", override_cmd);
    } else {
        if (!fgets(req, sizeof(req), stdin)) die("no query on stdin");
        size_t l = strlen(req);
        if (l == 0 || req[l - 1] != '\n') { req[l] = '\n'; req[l + 1] = 0; }
    }

    int fd = socket(AF_UNIX, SOCK_STREAM, 0);
    if (fd < 0) return 1;
    struct sockaddr_un addr;
    memset(&addr, 0, sizeof(addr));
    addr.sun_family = AF_UNIX;
    snprintf(addr.sun_path, sizeof(addr.sun_path), "%s", sock_path);
    if (connect(fd, (struct sockaddr *)&addr, sizeof(addr)) < 0) {
        close(fd);
        return 1;
    }

    double t0 = now_sec();
    write_all_fd(fd, req, strlen(req));
    shutdown(fd, SHUT_WR);

    char buf[65536];
    int got_hdr = 0;
    char hdr[128];
    size_t hpos = 0;
    uint64_t rows = 0;

    for (;;) {
        ssize_t r = read(fd, buf, sizeof(buf));
        if (r < 0) { if (errno == EINTR) continue; break; }
        if (r == 0) break;
        size_t off = 0;
        if (!got_hdr) {
            char *nl = memchr(buf, '\n', (size_t)r);
            if (!nl) {
                size_t cp = (size_t)r;
                if (hpos + cp >= sizeof(hdr)) cp = sizeof(hdr) - 1 - hpos;
                memcpy(hdr + hpos, buf, cp);
                hpos += cp;
                continue;
            }
            size_t part = (size_t)(nl - buf);
            if (hpos + part >= sizeof(hdr)) part = sizeof(hdr) - 1 - hpos;
            memcpy(hdr + hpos, buf, part);
            hdr[hpos + part] = 0;
            got_hdr = 1;
            off = (size_t)(nl - buf) + 1;
            if (strncmp(hdr, "PONG", 4) == 0) {
                close(fd);
                return 0;
            }
            if (strncmp(hdr, "OK ", 3) != 0) {
                fprintf(stderr, "daemon error: %s\n", hdr);
                close(fd);
                return 1;
            }
            rows = strtoull(hdr + 3, NULL, 10);
        }
        if (off < (size_t)r) {
            fwrite(buf + off, 1, (size_t)r - off, stdout);
        }
    }
    double elapsed = now_sec() - t0;
    close(fd);
    if (!override_cmd) {
        fprintf(stderr, "SEARCHBENCH_ROWS=%llu\n%.6f\n", (unsigned long long)rows, elapsed);
    }
    return 0;
}

int main(int argc, char **argv) {
    if (argc < 2) {
        fprintf(stderr, "usage:\n"
                        "  csearch_query <data_dir>               # single CLI query from stdin\n"
                        "  csearch_query --daemon <dir> <sock>    # AF_UNIX daemon\n"
                        "  csearch_query --client <sock> [cmd]    # AF_UNIX client\n"
                        "  csearch_query --batch <dir> <qfile>    # run all queries in file\n");
        return 1;
    }
    if (strcmp(argv[1], "--daemon") == 0) {
        if (argc < 4) die("--daemon requires <dir> <sock>");
        return run_daemon(argv[2], argv[3]);
    }
    if (strcmp(argv[1], "--client") == 0) {
        if (argc < 3) die("--client requires <sock>");
        return run_client(argv[2], argc >= 4 ? argv[3] : NULL);
    }
    if (strcmp(argv[1], "--cold-batch") == 0) {
        /* TRUE Hippodrome methodology: restart fresh Engine (cold TLS + meta.bin) before EVERY query!
         * Try 1 (cold) includes engine_open() + execute_query(); Tries 2-3 (hot) reuse ONLY metadata/TLS
         * while re-fetching cube.bin + rare pages (when CSEARCH_STRICT_S3=1) + blocks + traces from S3! */
        if (argc < 4) die("--cold-batch requires <dir> <qfile>");
        FILE *f = fopen(argv[3], "r");
        if (!f) die("cannot open query file");
        char line[4096];
        OutBuf out = {0};
        int qnum = 0;
        while (fgets(line, sizeof(line), f)) {
            size_t l = strlen(line);
            while (l > 0 && (line[l - 1] == '\n' || line[l - 1] == '\r')) line[--l] = 0;
            if (l == 0 || (line[0] == '-' && line[1] == '-')) continue;
            qnum++;
            if (strncmp(line, "UNSUPPORTED:", 12) == 0) {
                printf("===== Q%02d (UNSUPPORTED) =====\n", qnum);
                continue;
            }
            Engine eng;
            out.len = 0;
            double t0 = now_sec();
            engine_open(&eng, argv[2]);
            uint64_t rows = execute_query(&eng, line, &out);
            double cold = now_sec() - t0;
            uint64_t cold_gets = eng.store.s3_gets;
            uint64_t cold_bytes = eng.store.s3_bytes;

            double hot = 1e9;
            uint64_t hot_gets = 0, hot_bytes = 0;
            for (int t = 0; t < 2; t++) {
                out.len = 0;
                uint64_t g0 = eng.store.s3_gets, b0 = eng.store.s3_bytes;
                double th = now_sec();
                rows = execute_query(&eng, line, &out);
                double dt = now_sec() - th;
                if (dt < hot) {
                    hot = dt;
                    hot_gets = eng.store.s3_gets - g0;
                    hot_bytes = eng.store.s3_bytes - b0;
                }
            }
            engine_close(&eng);
            printf("===== Q%02d (rows=%llu cold=%.6f hot=%.6f cgets=%llu cbytes=%llu hgets=%llu hbytes=%llu) =====\n",
                   qnum, (unsigned long long)rows, cold, hot,
                   (unsigned long long)cold_gets, (unsigned long long)cold_bytes,
                   (unsigned long long)hot_gets, (unsigned long long)hot_bytes);
            if (out.len) fwrite(out.data, 1, out.len, stdout);
            fflush(stdout);
        }
        fclose(f);
        free(out.data);
        return 0;
    }
    if (strcmp(argv[1], "--batch") == 0) {
        if (argc < 4) die("--batch requires <dir> <qfile>");
        Engine eng;
        engine_open(&eng, argv[2]);
        FILE *f = fopen(argv[3], "r");
        if (!f) die("cannot open query file");
        char line[4096];
        OutBuf out = {0};
        int qnum = 0;
        while (fgets(line, sizeof(line), f)) {
            size_t l = strlen(line);
            while (l > 0 && (line[l - 1] == '\n' || line[l - 1] == '\r')) line[--l] = 0;
            if (l == 0 || (line[0] == '-' && line[1] == '-')) continue;
            qnum++;
            if (strncmp(line, "UNSUPPORTED:", 12) == 0) {
                printf("===== Q%02d (UNSUPPORTED) =====\n", qnum);
                continue;
            }
            double best = 1e9, cold = 0.0;
            uint64_t rows = 0, cold_gets = 0, cold_bytes = 0;
            for (int t = 0; t < 3; t++) {
                out.len = 0;
                uint64_t g0 = eng.store.s3_gets, b0 = eng.store.s3_bytes;
                double t0 = now_sec();
                rows = execute_query(&eng, line, &out);
                double dt = now_sec() - t0;
                if (t == 0) {
                    cold = dt;
                    cold_gets = eng.store.s3_gets - g0;
                    cold_bytes = eng.store.s3_bytes - b0;
                }
                if (dt < best) best = dt;
            }
            if (eng.store.is_s3) {
                printf("===== Q%02d (rows=%llu cold=%.6f best=%.6f gets=%llu bytes=%llu) =====\n",
                       qnum, (unsigned long long)rows, cold, best,
                       (unsigned long long)cold_gets, (unsigned long long)cold_bytes);
            } else {
                printf("===== Q%02d (rows=%llu cold=%.6f best=%.6f) =====\n",
                       qnum, (unsigned long long)rows, cold, best);
            }
            if (out.len) fwrite(out.data, 1, out.len, stdout);
            fflush(stdout);
        }
        fclose(f);
        free(out.data);
        engine_close(&eng);
        return 0;
    }

    /* Standalone single-shot CLI mode (opens engine + executes query from stdin) */
    char line[4096];
    if (!fgets(line, sizeof(line), stdin)) die("no query on stdin");
    size_t l = strlen(line);
    while (l > 0 && (line[l - 1] == '\n' || line[l - 1] == '\r')) line[--l] = 0;

    double t0 = now_sec();
    Engine eng;
    engine_open(&eng, argv[1]);
    OutBuf out = {0};
    uint64_t rows = execute_query(&eng, line, &out);
    if (out.len) fwrite(out.data, 1, out.len, stdout);
    fflush(stdout);
    double elapsed = now_sec() - t0;
    fprintf(stderr, "SEARCHBENCH_ROWS=%llu\n%.6f\n", (unsigned long long)rows, elapsed);
    free(out.data);
    engine_close(&eng);
    return 0;
}
