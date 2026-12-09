#ifndef CSEARCH_FORMAT_H
#define CSEARCH_FORMAT_H

#include <stdint.h>
#include <stddef.h>
#include <string.h>

#define CSEARCH_MAGIC    0x33584253u /* "SBX3" */
#define CSEARCH_VERSION  3u
#define VAR_TOK_ID       0xFFFFFFFFu
#define EMPTY_TRACE_IDX  0xFFFFFFFFu
#define BLOCK_ROWS       65536u
#define NS_PER_MIN       60000000000LL
#define RARE_PAGE_TOKS   4096u
#define RARE_BLOOM_WORDS 1024u  /* 65,536 bits = 8 KB bloom filter over PURE_ALPHA rare tokens */
#define NUM_TRIGRAMS     46656u /* 36^3 over [0-9a-z] */

/* 4 Rare vocabulary alphabet buckets (exact pruning!) */
#define RARE_BUCKET_DIGIT 0  /* [0-9]+ */
#define RARE_BUCKET_HEX   1  /* [0-9a-f]+ containing >=1 digit and >=1 a-f */
#define RARE_BUCKET_ALPHA 2  /* pure [a-z]+ (TINY! skips all digit/mixed usernames!) */
#define RARE_BUCKET_MIXED 3  /* contains >=1 g-z AND >=1 digit */
#define NUM_RARE_BUCKETS  4

/* Paged Rare index file (rare.bin):
 * Header + PageDirEntry[total_pages] let TERM/PREFIX queries fetch ONLY 1 single ~20 KB page
 * instead of downloading a 20 MB rare bucket at 100M/1B! */
typedef struct {
    uint32_t magic;
    uint32_t version;
    uint32_t bucket_count[NUM_RARE_BUCKETS];
    uint32_t bucket_first_page[NUM_RARE_BUCKETS];
    uint32_t bucket_num_pages[NUM_RARE_BUCKETS];
    uint32_t total_pages;
    uint32_t _pad;
    uint64_t page_dir_off;  /* offset to PageDirEntry[total_pages] (raw, tiny!) */
} RareHeader;

/* Trigram index over RARE_BUCKET_MIXED (trgm.bin):
 * Enables ANY suffix/infix/regex/fuzzy query to fetch only matching MIXED tokens (~100 KiB)
 * instead of scanning all 21 MiB of MIXED pages at 100M! */
typedef struct {
    uint32_t magic;
    uint32_t version;
    uint32_t num_mixed_toks;
    uint32_t dir_comp_len;   /* ZSTD-compressed uint32_t comp_len[NUM_TRIGRAMS] + count[NUM_TRIGRAMS] */
    uint64_t dir_off;        /* byte offset of compressed dir in trgm.bin */
} TrgmHeader;

typedef struct {
    uint32_t magic;
    uint32_t version;
    uint64_t total_docs;
    int64_t  min_ts_ns;
    int64_t  max_ts_ns;
    int64_t  base_minute;
    uint32_t num_minutes;
    uint32_t num_services;
    uint32_t num_severities;
    uint32_t num_scopes;
    uint32_t num_core_vocab;
    uint32_t num_token_tpls;
    uint32_t num_text_tpls;
    uint32_t num_cube_rows;
    uint32_t num_blocks;
    uint32_t num_traces;
    uint32_t num_tpl_traces;
    uint32_t total_tpl_tokens;
    uint32_t core_str_bytes;
    uint32_t text_tpl_bytes;
    uint32_t dict_str_bytes;
    uint32_t _pad;
    double   avg_doc_len;
    RareHeader rare_hdr;
    TrgmHeader trgm_hdr;
    /* 8 KB bloom filter over RARE_BUCKET_ALPHA tokens:
     * eliminates rare.bin GETs entirely for common English words not in rare! */
    uint64_t alpha_rare_bloom[RARE_BLOOM_WORDS];
} MetaHeader;

typedef struct {
    uint32_t str_off;
    uint16_t str_len;
    uint16_t _pad;
    uint64_t doc_freq;
} CoreVocabEntry;

typedef struct {
    uint32_t tok_off;       /* offset in tpl_tokens[] */
    uint16_t tok_len;       /* total token count (including VAR_TOK_ID) */
    uint16_t var_count;     /* number of VAR_TOK_ID slots */
    uint32_t first_block;   /* first block (Timestamp DESC) containing this tpl */
    uint32_t last_block;    /* last block (Timestamp DESC) containing this tpl */
    uint64_t doc_count;
} TokenTplEntry;

typedef struct {
    uint32_t str_off;       /* offset in text_tpl_blob */
    uint32_t str_len;       /* length in text_tpl_blob */
    uint32_t token_tpl_id;  /* deterministic mapping to TokenTplEntry */
    uint16_t num_vars;      /* number of 0x01 0x02 variable slots */
    uint16_t _pad;
} TextTplEntry;

typedef struct {
    int64_t  min_ts;
    int64_t  max_ts;
    uint32_t first_block;
    uint32_t last_block;
} MinuteStat;

typedef struct {
    uint32_t token_tpl_id;
    uint16_t scope_id;
    uint8_t  svc_id;
    uint8_t  sev_id;
    uint32_t minute_off;
    uint8_t  sev_num;
    uint8_t  _pad[3];
    uint64_t count;
} CubeRow;

typedef struct {
    int64_t  max_ts;         /* newest ts in block (row 0) */
    int64_t  min_ts;         /* oldest ts in block (row num_rows-1) */
    uint64_t svc_mask;       /* bit svc_id set if present */
    uint64_t tpl_bloom[16];  /* 1024-bit bloom filter over token_tpl_id (~0.5% FP!) */
    uint64_t file_off;       /* byte offset in blocks.bin */
    uint32_t comp_len;
    uint32_t uncomp_len;
    uint32_t num_rows;
    uint8_t  max_sev_num;
    uint8_t  _pad[3];
} BlockMeta;

typedef struct {
    char     first_key[24]; /* prefix of first token in page (NUL-padded) for binary search */
    uint16_t first_key_len; /* full length of first token (or 24 if truncated) */
    uint16_t _pad;
    uint32_t count;         /* number of RareTokEntry in this page (<= RARE_PAGE_TOKS) */
    uint64_t file_off;      /* offset of ZSTD-compressed page in rare.bin */
    uint32_t comp_len;
    uint32_t uncomp_len;
} RarePageDir;

typedef struct {
    uint32_t str_off;
    uint16_t str_len;
    uint16_t _pad;
    uint64_t post_off;   /* byte offset in rare.bin (from 0) */
    uint32_t comp_len;   /* top bit 0x80000000 = ZSTD */
    uint32_t num_docs;   /* number of unique doc_ids in posting list */
} RareTokEntry;

static inline int trgm_char_id(char c) {
    if (c >= '0' && c <= '9') return c - '0';
    if (c >= 'a' && c <= 'z') return 10 + (c - 'a');
    return -1;
}

static inline int trgm_code(const char *s) {
    int a = trgm_char_id(s[0]), b = trgm_char_id(s[1]), c = trgm_char_id(s[2]);
    if (a < 0 || b < 0 || c < 0) return -1;
    return (a * 36 + b) * 36 + c;
}

/* Trace index file (traces.bin) header */
typedef struct {
    uint32_t magic;
    uint32_t version;
    uint32_t num_traces;
    uint32_t num_services;
    uint32_t num_tpl_traces;
    uint32_t bitset_words; /* (num_traces + 63) / 64 */
} TraceHeader;

typedef struct {
    uint32_t token_tpl_id;
    uint8_t  svc_id;
    uint8_t  _pad[3];
    uint64_t file_off;
    uint32_t comp_len;
    uint32_t _pad2;
} TplTraceEntry;

typedef struct {
    uint64_t file_off;
    uint32_t comp_len;
    uint32_t _pad;
} SvcTraceEntry;

/* Bloom helpers for 1024-bit template bloom filter (3 hashes) */
static inline void tpl_bloom_set(uint64_t bloom[16], uint32_t tpl_id) {
    uint32_t h1 = tpl_id * 2654435761u;
    uint32_t h2 = (tpl_id ^ (tpl_id >> 16)) * 2246822519u;
    uint32_t h3 = (tpl_id * 3266489917u) ^ (h1 >> 11);
    uint32_t b1 = h1 & 1023u, b2 = h2 & 1023u, b3 = h3 & 1023u;
    bloom[b1 >> 6] |= (1ULL << (b1 & 63u));
    bloom[b2 >> 6] |= (1ULL << (b2 & 63u));
    bloom[b3 >> 6] |= (1ULL << (b3 & 63u));
}

static inline int tpl_bloom_test(const uint64_t bloom[16], uint32_t tpl_id) {
    uint32_t h1 = tpl_id * 2654435761u;
    uint32_t h2 = (tpl_id ^ (tpl_id >> 16)) * 2246822519u;
    uint32_t h3 = (tpl_id * 3266489917u) ^ (h1 >> 11);
    uint32_t b1 = h1 & 1023u, b2 = h2 & 1023u, b3 = h3 & 1023u;
    return ((bloom[b1 >> 6] >> (b1 & 63u)) & 1ULL) &&
           ((bloom[b2 >> 6] >> (b2 & 63u)) & 1ULL) &&
           ((bloom[b3 >> 6] >> (b3 & 63u)) & 1ULL);
}

static inline uint64_t fnv1a_64(const void *data, size_t len) {
    const uint8_t *p = (const uint8_t *)data;
    uint64_t h = 14695981039346656037ULL;
    for (size_t i = 0; i < len; i++) {
        h ^= (uint64_t)p[i];
        h *= 1099511628211ULL;
    }
    return h;
}

static inline void alpha_bloom_set(uint64_t bloom[RARE_BLOOM_WORDS], const char *s, size_t len) {
    uint64_t h1 = fnv1a_64(s, len);
    uint64_t h2 = (h1 >> 32) ^ (h1 * 0x9E3779B97F4A7C15ULL);
    uint32_t mask = RARE_BLOOM_WORDS * 64u - 1u;
    uint32_t b1 = (uint32_t)h1 & mask;
    uint32_t b2 = (uint32_t)h2 & mask;
    uint32_t b3 = (uint32_t)(h1 + h2) & mask;
    bloom[b1 >> 6] |= (1ULL << (b1 & 63u));
    bloom[b2 >> 6] |= (1ULL << (b2 & 63u));
    bloom[b3 >> 6] |= (1ULL << (b3 & 63u));
}

static inline int alpha_bloom_test(const uint64_t bloom[RARE_BLOOM_WORDS], const char *s, size_t len) {
    uint64_t h1 = fnv1a_64(s, len);
    uint64_t h2 = (h1 >> 32) ^ (h1 * 0x9E3779B97F4A7C15ULL);
    uint32_t mask = RARE_BLOOM_WORDS * 64u - 1u;
    uint32_t b1 = (uint32_t)h1 & mask;
    uint32_t b2 = (uint32_t)h2 & mask;
    uint32_t b3 = (uint32_t)(h1 + h2) & mask;
    return ((bloom[b1 >> 6] >> (b1 & 63u)) & 1ULL) &&
           ((bloom[b2 >> 6] >> (b2 & 63u)) & 1ULL) &&
           ((bloom[b3 >> 6] >> (b3 & 63u)) & 1ULL);
}

/* Exact DuckDB-compatible ASCII+U+0130+U+212A lowercase alnum step. */
static inline char sb_alnum_step(const uint8_t *s, size_t len, size_t pos, size_t *advance) {
    uint8_t c = s[pos];
    if (c >= 'a' && c <= 'z') { *advance = 1; return (char)c; }
    if (c >= 'A' && c <= 'Z') { *advance = 1; return (char)(c + 32); }
    if (c >= '0' && c <= '9') { *advance = 1; return (char)c; }
    if (c == 0xC4 && pos + 1 < len && s[pos + 1] == 0xB0) { *advance = 2; return 'i'; }
    if (c == 0xE2 && pos + 2 < len && s[pos + 1] == 0x84 && s[pos + 2] == 0xAA) { *advance = 3; return 'k'; }
    *advance = 1;
    return 0;
}

static inline int classify_rare_bucket(const char *s, size_t len) {
    int has_digit = 0, has_af = 0, has_gz = 0;
    for (size_t i = 0; i < len; i++) {
        char c = s[i];
        if (c >= '0' && c <= '9') has_digit = 1;
        else if (c >= 'a' && c <= 'f') has_af = 1;
        else has_gz = 1;
    }
    if (!has_af && !has_gz) return RARE_BUCKET_DIGIT;
    if (!has_digit) return RARE_BUCKET_ALPHA; /* pure [a-z]+ (no digits!) */
    if (!has_gz) return RARE_BUCKET_HEX;      /* [0-9a-f]+ with >=1 digit & >=1 a-f */
    return RARE_BUCKET_MIXED;                 /* >=1 g-z AND >=1 digit */
}

#endif /* CSEARCH_FORMAT_H */
