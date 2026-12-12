/*
 * Copyright 2026 Matrix Origin
 *
 * Licensed under the Apache License, Version 2.0 (the "License");
 * you may not use this file except in compliance with the License.
 * You may obtain a copy of the License at
 *
 *      http://www.apache.org/licenses/LICENSE-2.0
 *
 * Unless required by applicable law or agreed to in writing, software
 * distributed under the License is distributed on an "AS IS" BASIS,
 * WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
 * See the License for the specific language governing permissions and
 * limitations under the License.
 */

// Standalone check and timing of the paged bitmap design (no MO code):
//   - 8192-key pages; a page's keys are 16-bit offsets in one shared segment buffer
//     (size classes from 16 offsets, freed blocks reused per class);
//   - a page becomes a 1 KB bitmap at DENSE (512) keys; bitmaps come in 64 KB chunks;
//   - a page gets a page entry only once a hashed counter reaches PROMOTE (16); before
//     that its keys are 8-byte keys in a flat buffer;
//   - finish (per collector): flat keys of promoted pages move into their pages and each
//     segment is sorted and deduplicated; the flat buffer is not sorted;
//   - merge: the collectors' pages are merged first; flat keys of a merged page go into
//     it; the other flat keys are counted per page, and pages with PROMOTE or DENSE keys
//     get a segment or a bitmap without sorting; the keys left are split into buckets by
//     their top bits and the buckets are sorted on THREADS threads.
// Every shape is checked against a sorted reference (key count, lookups, no flat key in
// a page) and timed against a plain sorted64 build. Exits non-zero on a mismatch.
// Arguments: key count in millions (default 2), one shape number (default all), and
// worker sort 0 or 1 (default both).
#include <stdio.h>
#include <stdlib.h>
#include <stdint.h>
#include <string.h>
#include <time.h>
#include <pthread.h>

#ifndef BITS
#define BITS 13
#endif
#define SPAN (1u << BITS)
#define MASK (SPAN - 1)
#define WORDS (SPAN / 64)
#ifndef DENSE
#define DENSE (SPAN / 16)
#endif
#ifndef PROMOTE
#define PROMOTE 16
#endif
#define MINCLS 4
#define NCLS 17
#define CHUNK 64
#define NONE UINT32_MAX

enum { EMPTY, SEG, BITMAP };

typedef struct {
  uint64_t idx;
  uint32_t off;   // segment offset, or bitmap number
  uint16_t n;     // offsets in the segment
  uint8_t cls;    // segment size class
  uint8_t kind;   // EMPTY, SEG, BITMAP; bit 7: segment unsorted
} page_t;

typedef struct {
  page_t *slots;
  size_t cap, npages;
  uint16_t *seg;
  size_t segused, segcap;
  uint32_t freel[NCLS];
  uint64_t **chunks;
  size_t nbm, nchunks;
  uint64_t *keys;  // flat buffer
  uint8_t *cnt;    // keycap counters of the flat keys' pages
  size_t nkeys, keycap;
  // after a merge the flat keys are sorted in buckets of (key - lo) >> sh
  uint64_t lo;
  int sh;
  size_t nb;
  size_t *bstart;  // nb + 1 offsets
} pb_t;

static inline size_t hash(uint64_t idx, size_t cap) { return (size_t)((idx * 0x9E3779B97F4A7C15ULL) >> 16) & (cap - 1); }
static inline size_t cslot(uint64_t idx, size_t n) { return (size_t)((idx * 0x9E3779B97F4A7C15ULL) >> 20) & (n - 1); }
static inline uint64_t *bm(pb_t *b, uint32_t i) { return b->chunks[i / CHUNK] + (size_t)(i % CHUNK) * WORDS; }

static void pb_init(pb_t *b) {
  memset(b, 0, sizeof(*b));
  for (int c = 0; c < NCLS; c++) b->freel[c] = NONE;
}

static void pb_free(pb_t *b) {
  for (size_t i = 0; i < b->nchunks; i++) free(b->chunks[i]);
  free(b->chunks);
  free(b->slots);
  free(b->seg);
  free(b->keys);
  free(b->cnt);
  free(b->bstart);
}

static uint64_t pb_bytes(const pb_t *b) {
  return b->cap * sizeof(page_t) + b->segcap * 2 + b->nchunks * (uint64_t)CHUNK * WORDS * 8 + b->keycap * 9;
}

static void grow_slots(pb_t *b) {
  size_t cap = b->cap ? b->cap * 2 : 64;
  page_t *s = calloc(cap, sizeof(page_t));
  for (size_t i = 0; i < b->cap; i++) {
    if (!b->slots[i].kind) continue;
    size_t h = hash(b->slots[i].idx, cap);
    while (s[h].kind) h = (h + 1) & (cap - 1);
    s[h] = b->slots[i];
  }
  free(b->slots);
  b->slots = s;
  b->cap = cap;
}

static inline page_t *find(const pb_t *b, uint64_t idx) {
  if (!b->cap) return NULL;
  size_t h = hash(idx, b->cap);
  while (b->slots[h].kind) {
    if (b->slots[h].idx == idx) return &b->slots[h];
    h = (h + 1) & (b->cap - 1);
  }
  return NULL;
}

static uint32_t blk_alloc(pb_t *b, int cls) {
  uint32_t off = b->freel[cls];
  if (off != NONE) {
    memcpy(&b->freel[cls], b->seg + off, 4);
    return off;
  }
  const size_t size = (size_t)1 << cls;
  if (b->segused + size > b->segcap) {
    b->segcap = b->segcap ? b->segcap * 2 : 4096;
    while (b->segused + size > b->segcap) b->segcap *= 2;
    b->seg = realloc(b->seg, b->segcap * 2);
  }
  off = (uint32_t)b->segused;
  b->segused += size;
  return off;
}

static inline void blk_free(pb_t *b, int cls, uint32_t off) {
  memcpy(b->seg + off, &b->freel[cls], 4);
  b->freel[cls] = off;
}

static uint32_t bm_alloc(pb_t *b) {
  if (b->nbm == b->nchunks * CHUNK) {
    b->chunks = realloc(b->chunks, (b->nchunks + 1) * sizeof(uint64_t *));
    b->chunks[b->nchunks++] = calloc(CHUNK * WORDS, 8);
  }
  return (uint32_t)b->nbm++;
}

// new_page adds an empty segment page idx, which must not exist; it returns its slot.
static size_t new_page(pb_t *b, uint64_t idx, int cls) {
  if ((b->npages + 1) * 2 > b->cap) grow_slots(b);
  size_t h = hash(idx, b->cap);
  while (b->slots[h].kind) h = (h + 1) & (b->cap - 1);
  page_t *p = &b->slots[h];
  p->idx = idx;
  p->kind = SEG;
  p->cls = (uint8_t)cls;
  p->n = 0;
  p->off = blk_alloc(b, cls);
  b->npages++;
  return h;
}

static void to_bitmap(pb_t *b, page_t *p) {
  uint32_t i = bm_alloc(b);
  uint64_t *w = bm(b, i);
  for (uint32_t j = 0; j < p->n; j++) w[b->seg[p->off + j] >> 6] |= 1ULL << (b->seg[p->off + j] & 63);
  blk_free(b, p->cls, p->off);
  p->off = i;
  p->kind = BITMAP;
  p->n = 0;
}

static inline void add_off(pb_t *b, page_t *p, uint16_t o) {
  if ((p->kind & 0x7f) == BITMAP) {
    uint64_t *w = bm(b, p->off);
    w[o >> 6] |= 1ULL << (o & 63);
    return;
  }
  if (p->n == (1u << p->cls)) {
    if (p->n >= DENSE) {
      to_bitmap(b, p);
      bm(b, p->off)[o >> 6] |= 1ULL << (o & 63);
      return;
    }
    uint32_t off = blk_alloc(b, p->cls + 1);
    memcpy(b->seg + off, b->seg + p->off, p->n * 2);
    blk_free(b, p->cls, p->off);
    p->off = off;
    p->cls++;
  }
  b->seg[p->off + p->n++] = o;
  p->kind |= 0x80;
}

static void flat_grow(pb_t *b) {
  b->keycap = b->keycap ? b->keycap * 2 : 2048;
  b->keys = realloc(b->keys, b->keycap * 8);
  free(b->cnt);
  b->cnt = calloc(b->keycap, 1);
  for (size_t i = 0; i < b->nkeys; i++) {
    uint8_t *c = &b->cnt[cslot(b->keys[i] >> BITS, b->keycap)];
    if (*c < 255) (*c)++;
  }
}

static void pb_add(pb_t *b, const uint64_t *k, size_t n) {
  uint64_t cur = UINT64_MAX;
  size_t at = SIZE_MAX;
  for (size_t i = 0; i < n; i++) {
    const uint64_t idx = k[i] >> BITS;
    if (idx != cur) {
      cur = idx;
      page_t *p = find(b, idx);
      at = p ? (size_t)(p - b->slots) : SIZE_MAX;
    }
    if (at == SIZE_MAX) {
      if (b->nkeys == b->keycap) flat_grow(b);
      uint8_t *c = &b->cnt[cslot(idx, b->keycap)];
      if (*c + 1 < PROMOTE) {
        (*c)++;
        b->keys[b->nkeys++] = k[i];
        continue;
      }
      at = new_page(b, idx, MINCLS);
    }
    add_off(b, &b->slots[at], (uint16_t)(k[i] & MASK));
  }
}

// ---- sorting

static void radix(uint64_t *a, size_t n, int shift) {
  if (n < 64) {
    for (size_t i = 1; i < n; i++) {
      uint64_t v = a[i];
      size_t j = i;
      for (; j > 0 && a[j - 1] > v; j--) a[j] = a[j - 1];
      a[j] = v;
    }
    return;
  }
  size_t count[256];
  for (;;) {
    memset(count, 0, sizeof(count));
    for (size_t i = 0; i < n; i++) count[(a[i] >> shift) & 255]++;
    if (count[(a[0] >> shift) & 255] != n) break;
    if (shift == 0) return;
    shift -= 8;
  }
  size_t next[256], end[256], at = 0;
  for (int d = 0; d < 256; d++) { next[d] = at; at += count[d]; end[d] = at; }
  for (int d = 0; d < 256; d++) {
    while (next[d] < end[d]) {
      uint64_t v = a[next[d]];
      int vd = (int)((v >> shift) & 255);
      while (vd != d) {
        uint64_t t = a[next[vd]];
        a[next[vd]++] = v;
        v = t;
        vd = (int)((v >> shift) & 255);
      }
      a[next[d]++] = v;
    }
  }
  if (shift == 0) return;
  for (int d = 0; d < 256; d++)
    if (count[d] > 1) radix(a + end[d] - count[d], count[d], shift - 8);
}

static size_t sort_distinct(uint64_t *a, size_t n) {
  size_t i = 1;
  while (i < n && a[i - 1] < a[i]) i++;
  if (i < n) radix(a, n, 56);
  size_t m = 0;
  for (size_t j = 0; j < n; j++)
    if (m == 0 || a[m - 1] != a[j]) a[m++] = a[j];
  return m;
}

// sort_seg sorts and deduplicates a segment through a scratch page bitmap.
static void sort_seg(pb_t *b, page_t *p) {
  uint16_t *s = b->seg + p->off;
  if (p->n < 2) {
    p->kind &= 0x7f;
    return;
  }
  uint64_t w[WORDS];
  memset(w, 0, sizeof(w));
  for (uint32_t j = 0; j < p->n; j++) w[s[j] >> 6] |= 1ULL << (s[j] & 63);
  uint32_t m = 0;
  for (uint32_t j = 0; j < WORDS; j++) {
    uint64_t x = w[j];
    while (x) {
      s[m++] = (uint16_t)(j * 64 + (uint32_t)__builtin_ctzll(x));
      x &= x - 1;
    }
  }
  p->n = (uint16_t)m;
  p->kind &= 0x7f;
}

// worker_sort: each collector sorts its flat keys in pb_finish (one thread) and the merge
// k-way merges them; otherwise the merge sorts them in buckets on threads.
static int worker_sort;
static void sort_flat(pb_t *b);

// pb_finish readies a collector for reads and merges; with worker_sort it also sorts its
// flat keys, on one thread.
static void pb_finish(pb_t *b) {
  size_t m = 0;
  uint64_t cur = UINT64_MAX;
  page_t *p = NULL;
  for (size_t i = 0; i < b->nkeys; i++) {
    const uint64_t idx = b->keys[i] >> BITS;
    if (idx != cur) { cur = idx; p = find(b, idx); }
    if (p) add_off(b, p, (uint16_t)(b->keys[i] & MASK));
    else b->keys[m++] = b->keys[i];
  }
  b->nkeys = m;
  for (size_t i = 0; i < b->cap; i++)
    if (b->slots[i].kind & 0x80) sort_seg(b, &b->slots[i]);
  if (worker_sort) sort_flat(b);
}

// ---- merge

static int cls_for(uint32_t n) {
  int c = MINCLS;
  while ((1u << c) < n) c++;
  return c;
}

// merge_page adds the finished page s of src into dst.
static void merge_page(pb_t *d, pb_t *src, const page_t *s) {
  page_t *p = find(d, s->idx);
  if (!p) {
    if (s->kind == BITMAP) {
      size_t at = new_page(d, s->idx, MINCLS);
      p = &d->slots[at];
      blk_free(d, p->cls, p->off);
      p->off = bm_alloc(d);
      p->kind = BITMAP;
      memcpy(bm(d, p->off), bm(src, s->off), WORDS * 8);
      return;
    }
    size_t at = new_page(d, s->idx, cls_for(s->n));
    p = &d->slots[at];
    memcpy(d->seg + p->off, src->seg + s->off, s->n * 2);
    p->n = s->n;
    return;
  }
  if (s->kind == BITMAP) {
    if (p->kind != BITMAP) to_bitmap(d, p);
    uint64_t *w = bm(d, p->off);
    const uint64_t *x = bm(src, s->off);
    for (uint32_t j = 0; j < WORDS; j++) w[j] |= x[j];
    return;
  }
  const uint16_t *y = src->seg + s->off;
  if (p->kind == BITMAP) {
    uint64_t *w = bm(d, p->off);
    for (uint32_t j = 0; j < s->n; j++) w[y[j] >> 6] |= 1ULL << (y[j] & 63);
    return;
  }
  // two sorted segments
  const uint32_t total = p->n + s->n;
  const int cls = cls_for(total);
  uint32_t off = blk_alloc(d, cls);
  const uint16_t *x = d->seg + p->off;
  uint16_t *out = d->seg + off;
  uint32_t i = 0, j = 0, m = 0;
  while (i < p->n || j < s->n) {
    uint16_t v;
    if (j == s->n || (i < p->n && x[i] < y[j])) v = x[i++];
    else if (i == p->n || y[j] < x[i]) v = y[j++];
    else { v = x[i++]; j++; }
    out[m++] = v;
  }
  blk_free(d, p->cls, p->off);
  p->off = off;
  p->cls = (uint8_t)cls;
  p->n = (uint16_t)m;
  if (m >= DENSE) to_bitmap(d, p);
}

#ifndef THREADS
#define THREADS 8
#endif
#define NBUCKET_BITS 12

// lsd sorts a[0..n) by (a[i] - lo) & ((1 << bits) - 1) with 11-bit digits through tmp.
static void lsd(uint64_t *a, size_t n, uint64_t *tmp, uint64_t lo, int bits) {
  uint64_t *src = a, *dst = tmp;
  for (int shift = 0; shift < bits; shift += 11) {
    size_t c[2048] = {0};
    for (size_t i = 0; i < n; i++) c[((src[i] - lo) >> shift) & 2047]++;
    size_t at = 0;
    for (int d = 0; d < 2048; d++) { size_t t = c[d]; c[d] = at; at += t; }
    for (size_t i = 0; i < n; i++) dst[c[((src[i] - lo) >> shift) & 2047]++] = src[i];
    uint64_t *t = src; src = dst; dst = t;
  }
  if (src != a) memcpy(a, src, n * 8);
}

typedef struct {
  uint64_t *a;
  const size_t *start;
  size_t *cnt;
  size_t b0, b1;
  uint64_t lo;
  int sh;
} bucket_job_t;

// sort_buckets sorts and deduplicates buckets b0..b1-1; cnt gets their distinct counts.
static void *sort_buckets(void *arg) {
  bucket_job_t *j = arg;
  size_t maxn = 0;
  for (size_t b = j->b0; b < j->b1; b++)
    if (j->start[b + 1] - j->start[b] > maxn) maxn = j->start[b + 1] - j->start[b];
  uint64_t *tmp = maxn ? malloc(maxn * 8) : NULL;
  for (size_t b = j->b0; b < j->b1; b++) {
    uint64_t *a = j->a + j->start[b];
    const size_t n = j->start[b + 1] - j->start[b];
    size_t sorted = 1;
    while (sorted < n && a[sorted - 1] <= a[sorted]) sorted++;
    if (sorted >= n) {
    } else if (n > 64) {
      lsd(a, n, tmp, j->lo, j->sh);
    } else {
      for (size_t i = 1; i < n; i++) { uint64_t v = a[i]; size_t k = i; for (; k > 0 && a[k - 1] > v; k--) a[k] = a[k - 1]; a[k] = v; }
    }
    size_t m = 0;
    for (size_t i = 0; i < n; i++)
      if (m == 0 || a[m - 1] != a[i]) a[m++] = a[i];
    j->cnt[b] = m;
  }
  free(tmp);
  return NULL;
}

// flat_t is a sorted distinct key array with its bucket index: bucket b holds the keys
// with (key - lo) >> sh == b, at keys[bstart[b] .. bstart[b + 1]).
typedef struct {
  uint64_t *keys;
  size_t n;
  uint64_t lo;
  int sh;
  size_t nb;
  size_t *bstart;
} flat_t;

static void bucket_shape(uint64_t lo, uint64_t hi, flat_t *f) {
  const int width = hi > lo ? 64 - __builtin_clzll(hi - lo) : 0;
  f->lo = lo;
  f->sh = width > NBUCKET_BITS ? width - NBUCKET_BITS : 0;
  f->nb = (size_t)((hi - lo) >> f->sh) + 1;
}

// bucket_sort writes the distinct keys of the runs, all in [lo, hi], into f, sorted: it splits them into
// at most 2^NBUCKET_BITS buckets by their top bits and sorts the buckets on threads.
static void bucket_sort(uint64_t *const *runs, const size_t *lens, size_t nr, size_t total, uint64_t lo, uint64_t hi,
                        int threads, flat_t *f) {
  bucket_shape(lo, hi, f);
  const int sh = f->sh;
  const size_t nb = f->nb;
  size_t *start = calloc(nb + 1, sizeof(size_t));
  for (size_t r = 0; r < nr; r++)
    for (size_t i = 0; i < lens[r]; i++) start[((runs[r][i] - lo) >> sh) + 1]++;
  for (size_t i = 0; i < nb; i++) start[i + 1] += start[i];
  size_t *pos = malloc(nb * sizeof(size_t));
  memcpy(pos, start, nb * sizeof(size_t));
  uint64_t *out = malloc(total * 8);
  for (size_t r = 0; r < nr; r++)
    for (size_t i = 0; i < lens[r]; i++) out[pos[(runs[r][i] - lo) >> sh]++] = runs[r][i];
  free(pos);
  size_t *cnt = malloc(nb * sizeof(size_t));
  bucket_job_t jobs[THREADS];
  pthread_t th[THREADS];
  size_t b0 = 0;
  for (int t = 0; t < threads; t++) {
    size_t b1 = b0;
    const size_t want = total * (size_t)(t + 1) / (size_t)threads;
    while (b1 < nb && start[b1] < want) b1++;
    if (t == threads - 1) b1 = nb;
    jobs[t] = (bucket_job_t){out, start, cnt, b0, b1, lo, sh};
    if (threads == 1) sort_buckets(&jobs[t]);
    else pthread_create(&th[t], NULL, sort_buckets, &jobs[t]);
    b0 = b1;
  }
  for (int t = 0; threads > 1 && t < threads; t++) pthread_join(th[t], NULL);
  size_t m = 0;
  for (size_t i = 0; i < nb; i++) {
    if (m != start[i]) memmove(out + m, out + start[i], cnt[i] * 8);
    start[i] = m;
    m += cnt[i];
  }
  start[nb] = m;
  free(cnt);
  f->keys = out;
  f->n = m;
  f->bstart = start;
}

// index_sorted makes f the sorted distinct keys[0..m) with their bucket index.
static void index_sorted(uint64_t *keys, size_t m, flat_t *f) {
  bucket_shape(keys[0], keys[m - 1], f);
  size_t *start = calloc(f->nb + 1, sizeof(size_t));
  for (size_t i = 0; i < m; i++) start[((keys[i] - f->lo) >> f->sh) + 1]++;
  for (size_t i = 0; i < f->nb; i++) start[i + 1] += start[i];
  f->keys = keys;
  f->n = m;
  f->bstart = start;
}

typedef struct { const uint64_t *at, *end; } run_t;

static inline void sift(run_t *h, size_t n, size_t i) {
  for (;;) {
    size_t c = 2 * i + 1;
    if (c >= n) return;
    if (c + 1 < n && *h[c + 1].at < *h[c].at) c++;
    if (*h[i].at <= *h[c].at) return;
    run_t t = h[i]; h[i] = h[c]; h[c] = t;
    i = c;
  }
}

// kway writes the distinct keys of the sorted runs into f with a k-way merge, then
// builds the bucket index in one pass.
static void kway(uint64_t *const *runs, const size_t *lens, size_t nr, size_t total, flat_t *f) {
  uint64_t *out = malloc(total * 8);
  run_t *h = malloc(nr * sizeof(run_t));
  size_t nh = 0, m = 0;
  for (size_t r = 0; r < nr; r++)
    if (lens[r]) { h[nh].at = runs[r]; h[nh].end = runs[r] + lens[r]; nh++; }
  for (size_t i = nh; i-- > 0;) sift(h, nh, i);
  while (nh) {
    const uint64_t k = *h[0].at++;
    if (h[0].at == h[0].end) h[0] = h[--nh];
    sift(h, nh, 0);
    if (m == 0 || out[m - 1] != k) out[m++] = k;
  }
  free(h);
  index_sorted(out, m, f);
}

// set_flat replaces the flat buffer of b by f.
static void set_flat(pb_t *b, const flat_t *f) {
  free(b->keys);
  free(b->cnt);
  free(b->bstart);
  b->cnt = NULL;
  b->keys = f->keys;
  b->nkeys = f->n;
  b->keycap = f->n;
  b->lo = f->lo;
  b->sh = f->sh;
  b->nb = f->nb;
  b->bstart = f->bstart;
}

// sort_flat sorts the flat keys of one collector in buckets, on one thread.
static void sort_flat(pb_t *b) {
  if (!b->nkeys) return;
  uint64_t *runs[1] = {b->keys};
  const size_t lens[1] = {b->nkeys};
  uint64_t lo = UINT64_MAX, hi = 0;
  for (size_t i = 0; i < b->nkeys; i++) {
    lo = b->keys[i] < lo ? b->keys[i] : lo;
    hi = b->keys[i] > hi ? b->keys[i] : hi;
  }
  flat_t f;
  bucket_sort(runs, lens, 1, b->nkeys, lo, hi, 1, &f);
  set_flat(b, &f);
}

// pb_merge merges the finished srcs into the finished dst.
static void pb_merge(pb_t *d, pb_t **srcs, size_t n) {
  size_t total = d->nkeys;
  for (size_t r = 0; r < n; r++) {
    pb_t *s = srcs[r];
    for (size_t i = 0; i < s->cap; i++)
      if (s->slots[i].kind) merge_page(d, s, &s->slots[i]);
    total += s->nkeys;
  }
  // Count the flat keys of each page over all collectors; pages with PROMOTE or more
  // get their keys moved into a segment, or a bitmap from DENSE, without sorting. A
  // single collector skips this: its counters already promoted those pages. The pass over
  // the keys left also records each run's range and whether it is in order.
  uint16_t *cnt = NULL;
  size_t nc = 1;
  if (n > 0 && total) {
    while (nc < total) nc <<= 1;
    cnt = calloc(nc, 2);
    for (size_t r = 0; r <= n; r++) {
      const pb_t *s = r == 0 ? d : srcs[r - 1];
      for (size_t i = 0; i < s->nkeys; i++) {
        uint16_t *c = &cnt[cslot(s->keys[i] >> BITS, nc)];
        if (*c < UINT16_MAX) (*c)++;
      }
    }
  }
  uint64_t *runs[n + 1], rlo[n + 1], rhi[n + 1];
  size_t lens[n + 1];
  uint64_t lo = UINT64_MAX, hi = 0;
  int sorted = 1;
  total = 0;
  for (size_t r = 0; r <= n; r++) {
    pb_t *s = r == 0 ? d : srcs[r - 1];
    if (cnt) {
      size_t m = 0;
      uint64_t cur = UINT64_MAX;
      size_t at = SIZE_MAX;
      for (size_t i = 0; i < s->nkeys; i++) {
        const uint64_t k = s->keys[i], idx = k >> BITS;
        if (idx != cur) {
          cur = idx;
          page_t *p = find(d, idx);
          at = p ? (size_t)(p - d->slots) : SIZE_MAX;
          const uint16_t c = cnt[cslot(idx, nc)];
          if (at == SIZE_MAX && c >= PROMOTE) {
            at = new_page(d, idx, cls_for(c < DENSE ? c : DENSE));
            if (c >= DENSE) {
              page_t *np = &d->slots[at];
              blk_free(d, np->cls, np->off);
              np->off = bm_alloc(d);
              np->kind = BITMAP;
            }
          }
        }
        if (at != SIZE_MAX) add_off(d, &d->slots[at], (uint16_t)(k & MASK));
        else s->keys[m++] = k;
      }
      s->nkeys = m;
    }
    // range of the keys left
    const uint64_t *kk = s->keys;
    const size_t m = s->nkeys;
    uint64_t l = UINT64_MAX, h = 0;
    for (size_t i = 0; i < m; i++) {
      l = kk[i] < l ? kk[i] : l;
      h = kk[i] > h ? kk[i] : h;
    }
    total += m;
    runs[r] = s->keys;
    lens[r] = m;
    rlo[r] = l;
    rhi[r] = h;
    lo = m && l < lo ? l : lo;
    hi = m && h > hi ? h : hi;
  }
  free(cnt);
  if (total == 0) {
    d->nkeys = 0;
    for (size_t i = 0; i < d->cap; i++)
      if (d->slots[i].kind & 0x80) sort_seg(d, &d->slots[i]);
    return;
  }
  flat_t f;
  // Runs whose ranges do not overlap and that are each in order are concatenated in key
  // order; the order of a run is checked only when the ranges do not overlap.
  size_t order[n + 1], no = 0;
  sorted = !worker_sort;
  if (sorted) {
    for (size_t r = 0; r <= n; r++)
      if (lens[r]) order[no++] = r;
    for (size_t i = 1; i < no; i++) {
      size_t v = order[i], j = i;
      for (; j > 0 && rlo[order[j - 1]] > rlo[v]; j--) order[j] = order[j - 1];
      order[j] = v;
    }
    for (size_t i = 1; i < no; i++) sorted &= rhi[order[i - 1]] <= rlo[order[i]];
    for (size_t i = 0; sorted && i < no; i++) {
      const uint64_t *kk = runs[order[i]];
      size_t desc = 0;
      for (size_t j = 1; j < lens[order[i]]; j++) desc += kk[j - 1] > kk[j];
      sorted = desc == 0;
    }
  }
  if (sorted && !worker_sort) {
    uint64_t *out = no == 1 ? runs[order[0]] : malloc(total * 8);
    size_t m = 0;
    for (size_t i = 0; i < no; i++)
      for (size_t j = 0; j < lens[order[i]]; j++) {
        const uint64_t k = runs[order[i]][j];
        if (m == 0 || out[m - 1] != k) out[m++] = k;
      }
    size_t cap = total;
    if (no == 1) {
      pb_t *owner = order[0] == 0 ? d : srcs[order[0] - 1];
      cap = owner->keycap;
      owner->keys = NULL;  // out now belongs to d
    }
    index_sorted(out, m, &f);
    set_flat(d, &f);
    d->keycap = cap;
    for (size_t i = 0; i < d->cap; i++)
      if (d->slots[i].kind & 0x80) sort_seg(d, &d->slots[i]);
    return;
  } else if (worker_sort) {
    kway(runs, lens, n + 1, total, &f);
  } else {
    bucket_sort(runs, lens, n + 1, total, lo, hi, THREADS, &f);
  }
  set_flat(d, &f);
  d->keycap = total;
  for (size_t i = 0; i < d->cap; i++)
    if (d->slots[i].kind & 0x80) sort_seg(d, &d->slots[i]);
}

// ---- reads

static int pb_contains(pb_t *b, uint64_t key) {
  const page_t *p = find(b, key >> BITS);
  const uint16_t o = (uint16_t)(key & MASK);
  if (p) {
    if (p->kind == BITMAP) return (bm(b, p->off)[o >> 6] >> (o & 63)) & 1;
    const uint16_t *s = b->seg + p->off;
    uint32_t lo = 0, hi = p->n;
    while (lo < hi) { uint32_t mid = (lo + hi) / 2; if (s[mid] < o) lo = mid + 1; else hi = mid; }
    return lo < p->n && s[lo] == o;
  }
  if (!b->nkeys || key < b->lo) return 0;
  const uint64_t bk = (key - b->lo) >> b->sh;
  if (bk >= b->nb) return 0;
  size_t lo = b->bstart[bk], hi = b->bstart[bk + 1];
  const size_t end = hi;
  while (lo < hi) { size_t mid = lo + (hi - lo) / 2; if (b->keys[mid] < key) lo = mid + 1; else hi = mid; }
  return lo < end && b->keys[lo] == key;
}

static uint64_t pb_count(pb_t *b) {
  uint64_t n = b->nkeys;
  for (size_t i = 0; i < b->cap; i++) {
    const page_t *p = &b->slots[i];
    if (p->kind == SEG) n += p->n;
    else if (p->kind == BITMAP)
      for (uint32_t j = 0; j < WORDS; j++) n += (uint64_t)__builtin_popcountll(bm(b, p->off)[j]);
  }
  return n;
}

static int failures;

static double now(void) { struct timespec t; clock_gettime(CLOCK_MONOTONIC, &t); return t.tv_sec * 1e3 + t.tv_nsec / 1e6; }

int main(int argc, char **argv) {
  const size_t n = (argc > 1 ? (size_t)atol(argv[1]) : 2) << 20, batch = 8192, probes = 1 << 20;
  const int only = argc > 2 ? atoi(argv[2]) : -1;
  const int mode = argc > 3 ? atoi(argv[3]) : -1;
  const char *names[] = {"dense", "10%", "1%", "cluster", "lone", "random", "spread", "mixed"};
  uint64_t *k = malloc(n * 8), *q = malloc(probes * 8), *ref = malloc(n * 8);
  printf("page %u keys, bitmap at %u keys, own page from %u keys; flat keys sorted by the merge on %d threads (merge) or by each worker, then k-way merged (worker)\n", SPAN, DENSE, PROMOTE, THREADS);
  printf("%-14s | %-27s | %-55s | %-22s | %s\n", "keys / sort", "1 collector (add + finish)", "8 collectors wall (add + slowest finish + merge)", "memory 1c, 8c, lookup", "after 8-collector merge");
  for (int shape = 0; shape < 8; shape++) {
    if (only >= 0 && shape != only) continue;
    uint64_t x = 88172645463325252ULL;
    for (size_t i = 0; i < n; i++) {
      x ^= x << 13; x ^= x >> 7; x ^= x << 17;
      k[i] = shape == 0 ? i : shape == 1 ? i * 10 : shape == 2 ? i * 100 : shape == 3 ? (i / 3000) * 65536 + i % 3000
           : shape == 4 ? (uint64_t)i << 20 : shape == 5 ? (x & ((1ULL << 40) - 1)) : shape == 6 ? ((uint64_t)(i % 52429) << BITS) | (i / 52429)
           : (i / batch) % 8 == 0 ? (uint64_t)(i / batch / 8) * SPAN * 4 + (i % batch) : (uint64_t)((i % 2731) * 4) * SPAN + 600 + (i / 2731) % 4000;
    }
    memcpy(ref, k, n * 8);
    const size_t distinct = sort_distinct(ref, n);
    for (size_t i = 0; i < probes; i++) q[i] = k[(i * 2654435761u) % n] + (i & 1);
    for (worker_sort = 0; worker_sort <= 1; worker_sort++) {
    if (mode >= 0 && worker_sort != mode) continue;
    double a1 = 1e9, f1 = 1e9, a8 = 1e9, fmax = 1e9, fsum = 1e9, mg = 1e9, pr = 1e9, mem = 0;
    size_t pages = 0, bms = 0, hits1 = 0, hits8 = 0, pages8 = 0, bms8 = 0, flat8 = 0;
    double mem8 = 0;
    for (int r = 0; r < 5; r++) {
      pb_t one;
      pb_init(&one);
      double t0 = now();
      for (size_t i = 0; i < n; i += batch) pb_add(&one, k + i, batch);
      double t1 = now();
      pb_finish(&one);
      pb_merge(&one, NULL, 0);
      double t2 = now();
      a1 = t1 - t0 < a1 ? t1 - t0 : a1;
      f1 = t2 - t1 < f1 ? t2 - t1 : f1;
      if (pb_count(&one) != distinct) failures++, printf("COUNT MISMATCH 1: %llu %zu\n", (unsigned long long)pb_count(&one), distinct);
      size_t h = 0;
      t0 = now();
      for (size_t i = 0; i < probes; i++) h += pb_contains(&one, q[i]);
      t1 = now();
      pr = t1 - t0 < pr ? t1 - t0 : pr;
      hits1 = h;
      mem = (double)pb_bytes(&one) / n;
      pages = one.npages;
      bms = one.nbm;
      pb_free(&one);

      pb_t parts[8], *srcs[7];
      for (int c = 0; c < 8; c++) pb_init(&parts[c]);
      t0 = now();
      for (size_t i = 0, b = 0; i < n; i += batch, b++) pb_add(&parts[b % 8], k + i, batch);
      t1 = now();
      double mx = 0, sum = 0;
      for (int c = 0; c < 8; c++) {
        double s0 = now();
        pb_finish(&parts[c]);
        double s1 = now() - s0;
        sum += s1;
        mx = s1 > mx ? s1 : mx;
      }
      for (int c = 0; c < 7; c++) srcs[c] = &parts[c + 1];
      t2 = now();
      pb_merge(&parts[0], srcs, 7);
      double t3 = now();
      a8 = t1 - t0 < a8 ? t1 - t0 : a8;
      fmax = mx < fmax ? mx : fmax;
      fsum = sum < fsum ? sum : fsum;
      mg = t3 - t2 < mg ? t3 - t2 : mg;
      if (pb_count(&parts[0]) != distinct) failures++, printf("COUNT MISMATCH 8: %llu %zu\n", (unsigned long long)pb_count(&parts[0]), distinct);
      h = 0;
      for (size_t i = 0; i < probes; i++) h += pb_contains(&parts[0], q[i]);
      hits8 = h;
      for (size_t i = 0; i < parts[0].nkeys; i++)
        if (find(&parts[0], parts[0].keys[i] >> BITS)) { failures++; printf("FLAT KEY IN A PAGE %llx\n", (unsigned long long)parts[0].keys[i]); break; }
      pages8 = parts[0].npages; bms8 = parts[0].nbm; flat8 = parts[0].nkeys; mem8 = (double)pb_bytes(&parts[0]) / n;
      for (int c = 0; c < 8; c++) pb_free(&parts[c]);
    }
    if (hits1 != hits8) failures++, printf("HITS MISMATCH %zu %zu\n", hits1, hits8);
    printf("%-7s %-6s | %6.1f ms (%5.1f + %5.1f)   | %6.1f ms (%5.1f + %5.1f + %5.1f; finish sum %5.1f) | %6.2f B %6.2f B %6.1f ns | %zu/%zu pages/bitmaps, %zu flat\n",
           names[shape], worker_sort ? "worker" : "merge", a1 + f1, a1, f1, a8 + fmax + mg, a8, fmax, mg, fsum, mem, mem8, pr * 1e6 / probes, pages8, bms8, flat8);
    (void)pages; (void)bms;
    }
    // pure sorted64: append every key, then sort and deduplicate once
    double s1 = 1e9, s8a = 1e9, s8m = 1e9;
    for (int r = 0; r < 5; r++) {
      uint64_t *a = NULL;
      size_t na = 0, ca = 0;
      double t0 = now();
      for (size_t i = 0; i < n; i += batch) {
        if (na + batch > ca) { ca = ca ? ca * 2 : 2048; while (na + batch > ca) ca *= 2; a = realloc(a, ca * 8); }
        memcpy(a + na, k + i, batch * 8);
        na += batch;
      }
      na = sort_distinct(a, na);
      double t1 = now();
      s1 = t1 - t0 < s1 ? t1 - t0 : s1;
      if (na != distinct) failures++, printf("SORTED64 MISMATCH\n");
      free(a);
      uint64_t *pa[8] = {0};
      size_t pn[8] = {0}, pc[8] = {0};
      t0 = now();
      for (size_t i = 0, b = 0; i < n; i += batch, b++) {
        int c = (int)(b % 8);
        if (pn[c] + batch > pc[c]) { pc[c] = pc[c] ? pc[c] * 2 : 2048; while (pn[c] + batch > pc[c]) pc[c] *= 2; pa[c] = realloc(pa[c], pc[c] * 8); }
        memcpy(pa[c] + pn[c], k + i, batch * 8);
        pn[c] += batch;
      }
      t1 = now();
      size_t tot = 0;
      for (int c = 0; c < 8; c++) tot += pn[c];
      uint64_t *all = malloc(tot * 8);
      tot = 0;
      for (int c = 0; c < 8; c++) { memcpy(all + tot, pa[c], pn[c] * 8); tot += pn[c]; free(pa[c]); }
      tot = sort_distinct(all, tot);
      double t2 = now();
      free(all);
      s8a = t1 - t0 < s8a ? t1 - t0 : s8a;
      s8m = t2 - t1 < s8m ? t2 - t1 : s8m;
    }
    printf("%-7s %-6s | %6.1f ms                  | %6.1f ms (%5.1f + %5.1f)                       |  8-16 B\n", names[shape], "sorted64", s1, s8a + s8m, s8a, s8m);
  }
  if (failures) printf("%d failures\n", failures);
  else printf("All pbitmap design checks passed\n");
  return failures != 0;
}
