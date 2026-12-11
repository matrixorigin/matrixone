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

#include "pbitmap.h"
#include <pthread.h>
#include <stdlib.h>
#include <string.h>

#define BITS MO_PBITMAP_PAGE_BITS
#define SPAN (1u << BITS)
#define MASK (SPAN - 1)
#define WORDS (SPAN / 64)
#define PAGE_BYTES ((uint64_t)WORDS * sizeof(uint64_t))
#define MINCLS 4         // smallest segment: 16 offsets
#define NCLS 17
#define CHUNK 8          // bitmap pages per chunk
#define MIN_KEYS 2048    // first flat buffer
#define MIN_SEG 4096     // first segment buffer, in offsets
#define MIN_SLOTS 64
#define NONE UINT32_MAX
#define NBUCKET_BITS 12  // flat keys are sorted in at most 2^NBUCKET_BITS buckets
#define MAX_THREADS 8
#define THREAD_KEYS (1u << 16)  // keys per sorting thread at least

// RANGE: after finalize, a sparse page whose keys fit a bitmap over the words covering
// them, within the sparse ratio's bits per key.
enum { EMPTY = 0, SEG = 1, BITMAP = 2, RANGE = 3 };
_Static_assert(WORDS <= 256, "a RANGE page's first word must fit in a byte");
#define UNSORTED 0x80

typedef struct {
  uint64_t idx;
  uint32_t off;  // segment offset, bitmap number, or RANGE position in the range words
  uint16_t n;    // offsets in the segment, or keys of a RANGE page
  uint8_t cls;   // segment size class: 2^cls offsets; first word of a RANGE page
  uint8_t kind;  // EMPTY, SEG, BITMAP or RANGE; UNSORTED for a segment not sorted
} mo_pb_page_t;

typedef struct {
  mo_pb_page_t *slots;  // pages with an entry, open addressing
  size_t cap, npages;
  uint16_t *seg;        // segments of 16-bit offsets
  size_t segused, segcap;
  uint32_t freel[NCLS]; // freed segments per class, linked through their first 2 offsets
  uint64_t **chunks;    // bitmap pages, CHUNK per chunk
  size_t nbm, nchunks;
  uint64_t *keys;       // flat buffer: keys of pages without an entry
  uint8_t *cnt;         // keycap hashed counters of the flat keys' pages
  size_t nkeys, keycap;
  uint64_t *rw;         // RANGE pages: a word count, then the words
  size_t rwcap;
  bool packed;          // sparse pages packed by mo_pb_pack: segments exact, RANGE pages
  uint64_t *bmflat;     // a loaded set's bitmap pages, contiguous
  uint64_t loaded;      // bytes of a loaded set's block, 0 for a built set
  uint32_t ratio;       // sparse ratio
  uint32_t dense;       // keys from which a page is a bitmap
  uint32_t promote;     // keys from which a page gets an entry
  bool readable;        // finalized: segments sorted, flat keys sorted with their index
  uint64_t blo;         // flat bucket index: bucket b holds (key - blo) >> bsh == b
  int bsh;
  size_t nb;
  size_t *bstart;
  uint64_t added, lo, hi;
  uint64_t max_bytes, need;
  uint64_t scratch;     // bytes of a merge's temporary buffers, charged to the budget
  size_t next;
} mo_pbitmap_t;

static inline bool mo_pb_null(const void *nulls, size_t i) {
  return (((const unsigned char *)nulls)[i >> 3] >> (i & 7)) & 1;
}

static inline uint64_t mo_pb_decode(const unsigned char *p, size_t elemsz) {
  switch (elemsz) {
  case 1:
    return p[0];
  case 2: {
    uint16_t x;
    memcpy(&x, p, sizeof(x));
    return x;
  }
  case 4: {
    uint32_t x;
    memcpy(&x, p, sizeof(x));
    return x;
  }
  default: {
    uint64_t x;
    memcpy(&x, p, sizeof(x));
    return x;
  }
  }
}

static inline size_t mo_pb_hash(uint64_t idx, size_t cap) {
  return (size_t)((idx * 0x9E3779B97F4A7C15ULL) >> 16) & (cap - 1);
}

static inline size_t mo_pb_cslot(uint64_t idx, size_t n) {
  return (size_t)((idx * 0x9E3779B97F4A7C15ULL) >> 20) & (n - 1);
}

static inline uint64_t *mo_pb_bm(const mo_pbitmap_t *b, uint32_t i) {
  if (b->bmflat) return b->bmflat + (size_t)i * WORDS;
  return b->chunks[i / CHUNK] + (size_t)(i % CHUNK) * WORDS;
}

static uint64_t mo_pb_bytes(const mo_pbitmap_t *b) {
  if (b->loaded) return b->loaded;
  return (uint64_t)b->cap * sizeof(mo_pb_page_t) + (uint64_t)b->segcap * 2 +
         (uint64_t)b->nchunks * (CHUNK * PAGE_BYTES + sizeof(uint64_t *)) +
         (uint64_t)b->keycap * sizeof(uint64_t) + (b->cnt ? b->keycap : 0) +
         (uint64_t)b->rwcap * sizeof(uint64_t) +
         (b->bstart ? (uint64_t)(b->nb + 1) * sizeof(size_t) : 0) + b->scratch;
}

// mo_pb_fits reports whether extra bytes on top of the memory held stay within the
// budget; otherwise it records the memory needed.
static bool mo_pb_fits(mo_pbitmap_t *b, uint64_t extra) {
  const uint64_t total = mo_pb_bytes(b) + extra;
  if (b->max_bytes && total > b->max_bytes) {
    b->need = total;
    return false;
  }
  return true;
}

// ---- room: each makes room for what one operation allocates, within the budget

static int mo_pb_ensure_slots(mo_pbitmap_t *b, size_t add) {
  if ((b->npages + add) * 2 <= b->cap) return MO_PBITMAP_OK;
  size_t cap = b->cap ? b->cap : MIN_SLOTS;
  while ((b->npages + add) * 2 > cap) cap *= 2;
  if (!mo_pb_fits(b, cap * sizeof(mo_pb_page_t))) return MO_PBITMAP_BUDGET;
  mo_pb_page_t *s = calloc(cap, sizeof(mo_pb_page_t));
  if (!s) return MO_PBITMAP_OOM;
  for (size_t i = 0; i < b->cap; i++) {
    if (!b->slots[i].kind) continue;
    size_t h = mo_pb_hash(b->slots[i].idx, cap);
    while (s[h].kind) h = (h + 1) & (cap - 1);
    s[h] = b->slots[i];
  }
  free(b->slots);
  b->slots = s;
  b->cap = cap;
  return MO_PBITMAP_OK;
}

static int mo_pb_ensure_seg(mo_pbitmap_t *b, int cls) {
  const size_t size = (size_t)1 << cls;
  if (b->freel[cls] != NONE || b->segused + size <= b->segcap) return MO_PBITMAP_OK;
  size_t cap = b->segcap ? b->segcap * 2 : MIN_SEG;
  while (b->segused + size > cap) cap *= 2;
  if (cap > UINT32_MAX) return MO_PBITMAP_OOM;
  if (!mo_pb_fits(b, (uint64_t)cap * 2)) return MO_PBITMAP_BUDGET;
  uint16_t *seg = realloc(b->seg, cap * 2);
  if (!seg) return MO_PBITMAP_OOM;
  b->seg = seg;
  b->segcap = cap;
  return MO_PBITMAP_OK;
}

static int mo_pb_ensure_bm(mo_pbitmap_t *b) {
  if (b->nbm < b->nchunks * CHUNK) return MO_PBITMAP_OK;
  if (!mo_pb_fits(b, CHUNK * PAGE_BYTES + (b->nchunks + 1) * sizeof(uint64_t *))) return MO_PBITMAP_BUDGET;
  uint64_t **chunks = realloc(b->chunks, (b->nchunks + 1) * sizeof(uint64_t *));
  if (!chunks) return MO_PBITMAP_OOM;
  b->chunks = chunks;
  if (!(b->chunks[b->nchunks] = calloc(CHUNK, PAGE_BYTES))) return MO_PBITMAP_OOM;
  b->nchunks++;
  return MO_PBITMAP_OK;
}

// mo_pb_ensure_flat makes room for one flat key and its counters.
static int mo_pb_ensure_flat(mo_pbitmap_t *b) {
  size_t cap = b->keycap;
  if (b->nkeys == cap) cap = cap ? cap * 2 : MIN_KEYS;
  if (cap > SIZE_MAX / sizeof(uint64_t)) return MO_PBITMAP_OOM;
  const uint64_t grow = cap != b->keycap ? (uint64_t)cap * sizeof(uint64_t) : 0;
  if (!mo_pb_fits(b, grow + cap)) return MO_PBITMAP_BUDGET;
  if (cap != b->keycap) {
    uint64_t *keys = realloc(b->keys, cap * sizeof(uint64_t));
    if (!keys) return MO_PBITMAP_OOM;
    b->keys = keys;
    b->keycap = cap;
  }
  free(b->cnt);
  if (!(b->cnt = calloc(cap, 1))) return MO_PBITMAP_OOM;
  for (size_t i = 0; i < b->nkeys; i++) {
    uint8_t *c = &b->cnt[mo_pb_cslot(b->keys[i] >> BITS, cap)];
    if (*c < UINT8_MAX) (*c)++;
  }
  return MO_PBITMAP_OK;
}

// ---- pages

static inline mo_pb_page_t *mo_pb_find(const mo_pbitmap_t *b, uint64_t idx) {
  if (!b->npages) return NULL;
  size_t h = mo_pb_hash(idx, b->cap);
  while (b->slots[h].kind) {
    if (b->slots[h].idx == idx) return &b->slots[h];
    h = (h + 1) & (b->cap - 1);
  }
  return NULL;
}

static uint32_t mo_pb_blk_alloc(mo_pbitmap_t *b, int cls) {
  uint32_t off = b->freel[cls];
  if (off != NONE) {
    memcpy(&b->freel[cls], b->seg + off, sizeof(uint32_t));
    return off;
  }
  off = (uint32_t)b->segused;
  b->segused += (size_t)1 << cls;
  return off;
}

static inline void mo_pb_blk_free(mo_pbitmap_t *b, int cls, uint32_t off) {
  memcpy(b->seg + off, &b->freel[cls], sizeof(uint32_t));
  b->freel[cls] = off;
}

static int mo_pb_cls_for(uint32_t n) {
  int c = MINCLS;
  while ((1u << c) < n) c++;
  return c;
}

// mo_pb_insert adds page idx, which must not exist; the table must have room.
static mo_pb_page_t *mo_pb_insert(mo_pbitmap_t *b, uint64_t idx) {
  size_t h = mo_pb_hash(idx, b->cap);
  while (b->slots[h].kind) h = (h + 1) & (b->cap - 1);
  mo_pb_page_t *p = &b->slots[h];
  p->idx = idx;
  p->n = 0;
  b->npages++;
  return p;
}

// mo_pb_new_seg adds an empty segment page of class cls; its room must be ensured.
static mo_pb_page_t *mo_pb_new_seg(mo_pbitmap_t *b, uint64_t idx, int cls) {
  mo_pb_page_t *p = mo_pb_insert(b, idx);
  p->kind = SEG;
  p->cls = (uint8_t)cls;
  p->off = mo_pb_blk_alloc(b, cls);
  return p;
}

// mo_pb_new_bitmap adds an empty bitmap page; its room must be ensured.
static mo_pb_page_t *mo_pb_new_bitmap(mo_pbitmap_t *b, uint64_t idx) {
  mo_pb_page_t *p = mo_pb_insert(b, idx);
  p->kind = BITMAP;
  p->cls = 0;
  p->off = (uint32_t)b->nbm++;
  return p;
}

static void mo_pb_to_bitmap(mo_pbitmap_t *b, mo_pb_page_t *p) {
  const uint32_t i = (uint32_t)b->nbm++;
  uint64_t *w = mo_pb_bm(b, i);
  const uint16_t *s = b->seg + p->off;
  for (uint32_t j = 0; j < p->n; j++) w[s[j] >> 6] |= 1ULL << (s[j] & 63);
  mo_pb_blk_free(b, p->cls, p->off);
  p->off = i;
  p->kind = BITMAP;
  p->n = 0;
}

static void mo_pb_sort_seg(mo_pbitmap_t *b, mo_pb_page_t *p);

// mo_pb_off_room makes room for one more offset of p. An unsorted segment reaching the
// sparse ratio is deduplicated first, so that it becomes a bitmap by its distinct keys.
static inline int mo_pb_off_room(mo_pbitmap_t *b, mo_pb_page_t *p) {
  if (p->kind == BITMAP) return MO_PBITMAP_OK;
  if (p->n + 1u >= b->dense && p->kind == (SEG | UNSORTED)) mo_pb_sort_seg(b, p);
  if (p->n + 1u >= b->dense) return mo_pb_ensure_bm(b);
  return p->n < (1u << p->cls) ? MO_PBITMAP_OK : mo_pb_ensure_seg(b, p->cls + 1);
}

// mo_pb_add_off adds offset o to p; mo_pb_off_room made its room.
static inline void mo_pb_add_off(mo_pbitmap_t *b, mo_pb_page_t *p, uint16_t o) {
  if (p->kind == BITMAP) {
    mo_pb_bm(b, p->off)[o >> 6] |= 1ULL << (o & 63);
    return;
  }
  if (p->n + 1u >= b->dense) {
    mo_pb_to_bitmap(b, p);
    mo_pb_bm(b, p->off)[o >> 6] |= 1ULL << (o & 63);
    return;
  }
  if (p->n == (1u << p->cls)) {
    const uint32_t off = mo_pb_blk_alloc(b, p->cls + 1);
    memcpy(b->seg + off, b->seg + p->off, p->n * sizeof(uint16_t));
    mo_pb_blk_free(b, p->cls, p->off);
    p->off = off;
    p->cls++;
  }
  b->seg[p->off + p->n++] = o;
  p->kind = SEG | UNSORTED;
}

// mo_pb_sort_seg sorts and deduplicates a segment through a page-sized scratch bitmap.
static void mo_pb_sort_seg(mo_pbitmap_t *b, mo_pb_page_t *p) {
  p->kind = SEG;
  if (p->n < 2) return;
  uint16_t *s = b->seg + p->off;
  uint64_t w[WORDS];
  memset(w, 0, sizeof(w));
  for (uint32_t j = 0; j < p->n; j++) w[s[j] >> 6] |= 1ULL << (s[j] & 63);
  uint32_t m = 0;
  for (uint32_t j = 0; j < WORDS; j++) {
    for (uint64_t x = w[j]; x; x &= x - 1) s[m++] = (uint16_t)(j * 64 + (uint32_t)__builtin_ctzll(x));
  }
  p->n = (uint16_t)m;
}

static void mo_pb_sort_segs(mo_pbitmap_t *b) {
  for (size_t i = 0; i < b->cap; i++)
    if (b->slots[i].kind == (SEG | UNSORTED)) mo_pb_sort_seg(b, &b->slots[i]);
}

// ---- packing of a finalized bitmap

// mo_pb_range_words returns the words covering the sorted segment p.
static inline uint32_t mo_pb_range_words(const mo_pbitmap_t *b, const mo_pb_page_t *p) {
  const uint16_t *s = b->seg + p->off;
  return (uint32_t)(s[p->n - 1] >> 6) - (uint32_t)(s[0] >> 6) + 1;
}

// mo_pb_range_offsets writes the offsets of RANGE page p into out in ascending order.
static void mo_pb_range_offsets(const mo_pbitmap_t *b, const mo_pb_page_t *p, uint16_t *out) {
  const uint64_t *w = b->rw + p->off + 1;
  const uint32_t nw = (uint32_t)b->rw[p->off];
  uint32_t m = 0;
  for (uint32_t j = 0; j < nw; j++)
    for (uint64_t x = w[j]; x; x &= x - 1) out[m++] = (uint16_t)((p->cls + j) * 64 + (uint32_t)__builtin_ctzll(x));
}

// mo_pb_pack packs the sorted segments of a finalized bitmap: a page whose covering words
// hold at most ratio bits per key becomes a RANGE page, the others keep exactly their
// offsets. It keeps the bitmap as it is when the packed form does not fit the budget.
static void mo_pb_pack(mo_pbitmap_t *b) {
  size_t nseg = 0, nrw = 0;
  for (size_t i = 0; i < b->cap; i++) {
    const mo_pb_page_t *p = &b->slots[i];
    if (p->kind != SEG || !p->n) continue;
    const uint32_t nw = mo_pb_range_words(b, p);
    if ((uint64_t)nw * 64 <= (uint64_t)b->ratio * p->n) {
      nrw += 1 + nw;
    } else {
      nseg += p->n;
    }
  }
  if (!mo_pb_fits(b, (uint64_t)nseg * 2 + (uint64_t)nrw * 8)) return;
  uint16_t *seg = nseg ? malloc(nseg * 2) : NULL;
  uint64_t *rw = nrw ? calloc(nrw, sizeof(uint64_t)) : NULL;
  if ((nseg && !seg) || (nrw && !rw)) {
    free(seg);
    free(rw);
    return;
  }
  size_t at = 0, rat = 0;
  for (size_t i = 0; i < b->cap; i++) {
    mo_pb_page_t *p = &b->slots[i];
    if (p->kind != SEG || !p->n) continue;
    const uint16_t *s = b->seg + p->off;
    const uint32_t nw = mo_pb_range_words(b, p);
    if ((uint64_t)nw * 64 <= (uint64_t)b->ratio * p->n) {
      const uint32_t first = s[0] >> 6;
      rw[rat] = nw;
      uint64_t *w = rw + rat + 1;
      // each run of consecutive offsets sets its bits word by word
      for (uint32_t j = 0; j < p->n;) {
        uint32_t e = j;
        while (e + 1 < p->n && s[e + 1] == s[e] + 1) e++;
        uint32_t a = s[j] - first * 64;
        const uint32_t z = s[e] - first * 64;
        while (a <= z) {
          const uint32_t top = (a | 63) < z ? (a | 63) : z, len = top - a + 1;
          w[a >> 6] |= (len == 64 ? ~0ULL : ((1ULL << len) - 1)) << (a & 63);
          a = top + 1;
        }
        j = e + 1;
      }
      p->kind = RANGE;
      p->cls = (uint8_t)first;
      p->off = (uint32_t)rat;
      rat += 1 + nw;
    } else {
      memcpy(seg + at, s, p->n * sizeof(uint16_t));
      p->off = (uint32_t)at;
      at += p->n;
    }
  }
  free(b->seg);
  free(b->rw);
  b->seg = seg;
  b->segcap = b->segused = nseg;
  for (int c = 0; c < NCLS; c++) b->freel[c] = NONE;
  b->rw = rw;
  b->rwcap = nrw;
  b->packed = true;
}

// mo_pb_unpack turns a packed bitmap back into segments of size classes before it changes.
static int mo_pb_unpack(mo_pbitmap_t *b) {
  if (!b->packed) return MO_PBITMAP_OK;
  size_t total = 0;
  for (size_t i = 0; i < b->cap; i++) {
    const mo_pb_page_t *p = &b->slots[i];
    if (p->kind == SEG || p->kind == RANGE) total += (size_t)1 << mo_pb_cls_for(p->n);
  }
  if (total > UINT32_MAX) return MO_PBITMAP_OOM;
  if (!mo_pb_fits(b, (uint64_t)total * 2)) return MO_PBITMAP_BUDGET;
  uint16_t *seg = total ? malloc(total * 2) : NULL;
  if (total && !seg) return MO_PBITMAP_OOM;
  size_t at = 0;
  for (size_t i = 0; i < b->cap; i++) {
    mo_pb_page_t *p = &b->slots[i];
    if (p->kind != SEG && p->kind != RANGE) continue;
    const int cls = mo_pb_cls_for(p->n);
    if (p->kind == RANGE) {
      mo_pb_range_offsets(b, p, seg + at);
    } else {
      memcpy(seg + at, b->seg + p->off, p->n * sizeof(uint16_t));
    }
    p->kind = SEG;
    p->cls = (uint8_t)cls;
    p->off = (uint32_t)at;
    at += (size_t)1 << cls;
  }
  free(b->seg);
  free(b->rw);
  b->seg = seg;
  b->segcap = b->segused = total;
  b->rw = NULL;
  b->rwcap = 0;
  b->packed = false;
  return MO_PBITMAP_OK;
}

// ---- add

// PB_RUN_NOT_TAKEN tells the add loop to add a run key by key.
#define PB_RUN_NOT_TAKEN (-1)

// mo_pb_add_run adds a run of n offsets o of page idx, which is not a bitmap and gets
// fewer than its sparse ratio of them, in one step: into its segment, grown once to the class it
// needs, or into a new segment when there are at least the entry threshold. sorted tells o is
// ascending. A run it does not take is left to the add loop. Room is made before
// anything is changed.
static int mo_pb_add_run(mo_pbitmap_t *b, uint64_t idx, const uint16_t *o, size_t n, bool sorted) {
  int status;
  mo_pb_page_t *p = mo_pb_find(b, idx);
  if (!p) {
    if (n < b->promote) return PB_RUN_NOT_TAKEN;
    const int cls = mo_pb_cls_for((uint32_t)n);
    if ((status = mo_pb_ensure_slots(b, 1)) || (status = mo_pb_ensure_seg(b, cls))) return status;
    p = mo_pb_new_seg(b, idx, cls);
  } else {
    const size_t total = (size_t)p->n + n;
    if (total >= b->dense) return PB_RUN_NOT_TAKEN;
    const int cls = mo_pb_cls_for((uint32_t)total);
    if (cls != p->cls) {
      if ((status = mo_pb_ensure_seg(b, cls))) return status;
      const uint32_t off = mo_pb_blk_alloc(b, cls);
      memcpy(b->seg + off, b->seg + p->off, p->n * sizeof(uint16_t));
      mo_pb_blk_free(b, p->cls, p->off);
      p->off = off;
      p->cls = (uint8_t)cls;
    }
  }
  uint16_t *out = b->seg + p->off + p->n;
  const bool keep = p->kind == SEG && sorted && (p->n == 0 || out[-1] < o[0]);
  memcpy(out, o, n * sizeof(uint16_t));
  p->n = (uint16_t)(p->n + n);
  p->kind = keep ? SEG : SEG | UNSORTED;
  return MO_PBITMAP_OK;
}

// mo_pb_bitmap_for makes page idx a bitmap, making the page or turning its segment into
// a bitmap; p is its page or NULL. Room is made before anything is changed.
static int mo_pb_bitmap_for(mo_pbitmap_t *b, uint64_t idx, mo_pb_page_t **p) {
  int status;
  if (!*p) {
    if ((status = mo_pb_ensure_slots(b, 1)) || (status = mo_pb_ensure_bm(b))) return status;
    *p = mo_pb_new_bitmap(b, idx);
  } else if ((*p)->kind != BITMAP) {
    if ((status = mo_pb_ensure_bm(b))) return status;
    mo_pb_to_bitmap(b, *p);
  }
  return MO_PBITMAP_OK;
}

// PB_DEFINE_ADD defines NAME, which adds the non-NULL keys of type T. Without NULLs,
// a run of keys of one page is added in one pass: straight into a bitmap when the page
// is one or the run fills it to the sparse ratio, else as offsets into a segment
// (mo_pb_add_run); other keys one by one:
// a key of a page with an entry goes into it, another into the flat buffer until its
// page's counter reaches the entry threshold, when the page gets an entry.
#define PB_DEFINE_ADD(T, NAME)                                                       \
  static int NAME(mo_pbitmap_t *b, const unsigned char *data, size_t nitem,             \
                  const void *nulls, size_t start) {                                    \
    uint64_t lo = b->lo, hi = b->hi, added = 0, cur = UINT64_MAX;                       \
    mo_pb_page_t *p = NULL;                                                             \
    int status = MO_PBITMAP_OK;                                                         \
    size_t i = start, looked = start;                                                   \
    uint16_t run[SPAN];                                                                 \
    uint64_t scratch[WORDS];                                                            \
    memset(scratch, 0, sizeof(scratch));                                                \
    for (; i < nitem; i++) {                                                            \
      if (nulls && mo_pb_null(nulls, i)) continue;                                      \
      T x;                                                                              \
      memcpy(&x, data + i * sizeof(T), sizeof(T));                                      \
      const uint64_t k = (uint64_t)x, idx = k >> BITS;                                  \
      if (!nulls && i >= looked && i + 1 < nitem) {                                     \
        T nx;                                                                           \
        memcpy(&nx, data + (i + 1) * sizeof(T), sizeof(T));                             \
        looked = (uint64_t)nx >> BITS == idx ? i : i + 1;                               \
      }                                                                                 \
      if (!nulls && i >= looked) {                                                      \
        /* a run that fills its page to the sparse ratio goes into a bitmap */    \
        p = mo_pb_find(b, idx);                                                         \
        cur = idx;                                                                      \
        const bool was_bitmap = p && p->kind == BITMAP;                                 \
        bool to_bitmap = was_bitmap;                                                    \
        const size_t need = !p ? b->dense : p->n < b->dense ? b->dense - p->n : 1;      \
        if (!to_bitmap && i + need - 1 < nitem) {                                       \
          T z;                                                                          \
          memcpy(&z, data + (i + need - 1) * sizeof(T), sizeof(T));                     \
          to_bitmap = (uint64_t)z >> BITS == idx;                                       \
        }                                                                               \
        size_t j = i + 1;                                                               \
        uint64_t rlo = k, rhi = k;                                                      \
        if (to_bitmap) {                                                                \
          /* a page that is not a bitmap gets the run's bits through scratch once       \
             the run brings it to the sparse ratio */                               \
          uint64_t *w = was_bitmap ? mo_pb_bm(b, p->off) : scratch;                     \
          uint64_t acc = 1ULL << (k & 63);                                              \
          size_t word = (size_t)((k & MASK) >> 6), wlo = word, whi = word;              \
          for (; j < nitem; j++) {                                                      \
            T y;                                                                        \
            memcpy(&y, data + j * sizeof(T), sizeof(T));                                \
            const uint64_t ky = (uint64_t)y;                                            \
            if (ky >> BITS != idx) break;                                               \
            const size_t wy = (size_t)((ky & MASK) >> 6);                               \
            if (wy != word) {                                                           \
              w[word] |= acc;                                                           \
              acc = 0;                                                                  \
              word = wy;                                                                \
              wlo = wy < wlo ? wy : wlo;                                                \
              whi = wy > whi ? wy : whi;                                                \
            }                                                                           \
            acc |= 1ULL << (ky & 63);                                                   \
          }                                                                             \
          w[word] |= acc;                                                               \
          if (!was_bitmap) {                                                            \
            /* distinct keys: the run's bits with the page's offsets added to them */   \
            size_t keys = 0;                                                            \
            for (size_t q = wlo; q <= whi; q++) keys += (size_t)__builtin_popcountll(w[q]);\
            for (uint32_t q = 0; p && q < p->n; q++) {                                  \
              const uint16_t o = b->seg[p->off + q];                                    \
              const size_t wo = o >> 6;                                                 \
              if ((w[wo] >> (o & 63)) & 1) continue;                                    \
              w[wo] |= 1ULL << (o & 63);                                                \
              keys++;                                                                   \
              wlo = wo < wlo ? wo : wlo;                                                \
              whi = wo > whi ? wo : whi;                                                \
            }                                                                           \
            if (keys >= b->dense && !(status = mo_pb_bitmap_for(b, idx, &p))) {         \
              uint64_t *d = mo_pb_bm(b, p->off);                                        \
              for (size_t q = wlo; q <= whi; q++) d[q] |= w[q];                         \
              memset(w + wlo, 0, (whi - wlo + 1) * sizeof(uint64_t));                   \
              w = d;                                                                    \
            } else {                                                                    \
              memset(w + wlo, 0, (whi - wlo + 1) * sizeof(uint64_t));                   \
              if (status) break;                                                        \
              to_bitmap = false;                                                        \
              j = i + 1;                                                                \
            }                                                                           \
          }                                                                             \
          if (to_bitmap) {                                                              \
            looked = j;                                                                 \
            added += j - i;                                                             \
            /* the first and last set bits of the touched words are added keys */       \
            rlo = (idx << BITS) + wlo * 64 + (uint64_t)__builtin_ctzll(w[wlo]);         \
            rhi = (idx << BITS) + whi * 64 + 63 - (uint64_t)__builtin_clzll(w[whi]);    \
            lo = rlo < lo ? rlo : lo;                                                   \
            hi = rhi > hi ? rhi : hi;                                                   \
            i = j - 1;                                                                  \
            continue;                                                                   \
          }                                                                             \
        }                                                                               \
        bool sorted = true;                                                             \
        run[0] = (uint16_t)(k & MASK);                                                  \
        for (; j < nitem && j - i < SPAN; j++) {                                        \
          T y;                                                                          \
          memcpy(&y, data + j * sizeof(T), sizeof(T));                                  \
          const uint64_t ky = (uint64_t)y;                                              \
          if (ky >> BITS != idx) break;                                                 \
          const uint16_t o = (uint16_t)(ky & MASK);                                     \
          sorted = sorted && run[j - i - 1] < o;                                        \
          run[j - i] = o;                                                               \
          rlo = ky < rlo ? ky : rlo;                                                    \
          rhi = ky > rhi ? ky : rhi;                                                    \
        }                                                                               \
        looked = j;                                                                     \
        if (j - i > 1) {                                                                \
          status = mo_pb_add_run(b, idx, run, j - i, sorted);                           \
          if (status == MO_PBITMAP_OK) {                                                \
            added += j - i;                                                             \
            lo = rlo < lo ? rlo : lo;                                                   \
            hi = rhi > hi ? rhi : hi;                                                   \
            cur = UINT64_MAX;                                                           \
            i = j - 1;                                                                  \
            continue;                                                                   \
          }                                                                             \
          if (status != PB_RUN_NOT_TAKEN) break;                                     \
          status = MO_PBITMAP_OK;                                                       \
          cur = UINT64_MAX;                                                             \
        }                                                                               \
      }                                                                                 \
      if (idx != cur) {                                                                 \
        p = mo_pb_find(b, idx);                                                         \
        cur = idx;                                                                      \
      }                                                                                 \
      if (!p) {                                                                         \
        if ((b->nkeys == b->keycap || !b->cnt) && (status = mo_pb_ensure_flat(b))) break; \
        uint8_t *c = &b->cnt[mo_pb_cslot(idx, b->keycap)];                              \
        if (*c + 1u < b->promote) {                                                     \
          (*c)++;                                                                       \
          b->keys[b->nkeys++] = k;                                                      \
        } else {                                                                        \
          if ((status = mo_pb_ensure_slots(b, 1)) || (status = mo_pb_ensure_seg(b, MINCLS))) \
            break;                                                                      \
          p = mo_pb_new_seg(b, idx, MINCLS);                                            \
        }                                                                               \
      }                                                                                 \
      if (p) {                                                                          \
        if ((status = mo_pb_off_room(b, p))) break;                                     \
        mo_pb_add_off(b, p, (uint16_t)(k & MASK));                                      \
      }                                                                                 \
      added++;                                                                          \
      lo = k < lo ? k : lo;                                                             \
      hi = k > hi ? k : hi;                                                             \
    }                                                                                   \
    b->added += added;                                                                  \
    b->lo = lo;                                                                         \
    b->hi = hi;                                                                         \
    b->next = i;                                                                        \
    return status;                                                                      \
  }

PB_DEFINE_ADD(uint8_t, mo_pb_add_u8)
PB_DEFINE_ADD(uint16_t, mo_pb_add_u16)
PB_DEFINE_ADD(uint32_t, mo_pb_add_u32)
PB_DEFINE_ADD(uint64_t, mo_pb_add_u64)

int mo_pbitmap_create(void **out, uint32_t sparse_ratio, uint32_t entry_keys) {
  if (!sparse_ratio) sparse_ratio = MO_PBITMAP_SPARSE_RATIO;
  if (!entry_keys) entry_keys = MO_PBITMAP_ENTRY_KEYS;
  const uint32_t dense_keys = sparse_ratio <= SPAN ? SPAN / sparse_ratio : 0;
  if (!out || entry_keys < 2 || entry_keys > UINT8_MAX || dense_keys < entry_keys) return MO_PBITMAP_INVALID_INPUT;
  mo_pbitmap_t *b = calloc(1, sizeof(mo_pbitmap_t));
  if (!b) return MO_PBITMAP_OOM;
  b->ratio = sparse_ratio;
  b->dense = dense_keys;
  b->promote = entry_keys;
  for (int c = 0; c < NCLS; c++) b->freel[c] = NONE;
  b->lo = UINT64_MAX;
  b->readable = true;
  *out = b;
  return MO_PBITMAP_OK;
}

void mo_pbitmap_free(void *pb) {
  mo_pbitmap_t *b = pb;
  if (!b) return;
  if (b->loaded) {
    free(b);
    return;
  }
  for (size_t i = 0; i < b->nchunks; i++) free(b->chunks[i]);
  free(b->chunks);
  free(b->slots);
  free(b->seg);
  free(b->rw);
  free(b->keys);
  free(b->cnt);
  free(b->bstart);
  free(b);
}

int mo_pbitmap_add_fixed_from(void *pb, const void *key, size_t len, size_t elemsz,
                              size_t nitem, const void *nullmap, size_t nullmaplen,
                              size_t start, uint64_t max_bytes) {
  if (!pb || (elemsz != 1 && elemsz != 2 && elemsz != 4 && elemsz != 8) ||
      nitem > len / elemsz || (nitem && !key) || start > nitem ||
      (nullmap && nitem && (nitem - 1) / 8 >= nullmaplen) || ((mo_pbitmap_t *)pb)->loaded)
    return MO_PBITMAP_INVALID_INPUT;
  mo_pbitmap_t *b = pb;
  int status;
  b->max_bytes = max_bytes;
  if (start < nitem && b->packed && (status = mo_pb_unpack(b)) != MO_PBITMAP_OK) {
    b->next = start;
    b->max_bytes = 0;
    return status;
  }
  if (start < nitem) b->readable = false;
  switch (elemsz) {
  case 1:
    status = mo_pb_add_u8(b, key, nitem, nullmap, start);
    break;
  case 2:
    status = mo_pb_add_u16(b, key, nitem, nullmap, start);
    break;
  case 4:
    status = mo_pb_add_u32(b, key, nitem, nullmap, start);
    break;
  default:
    status = mo_pb_add_u64(b, key, nitem, nullmap, start);
  }
  b->max_bytes = 0;
  return status;
}

int mo_pbitmap_add_fixed(void *pb, const void *key, size_t len, size_t elemsz,
                         size_t nitem, const void *nullmap, size_t nullmaplen) {
  int status = mo_pbitmap_add_fixed_from(pb, key, len, elemsz, nitem, nullmap, nullmaplen, 0, 0);
  return status == MO_PBITMAP_OK ? mo_pbitmap_finalize(pb, 0) : status;
}

size_t mo_pbitmap_next(const void *pb) {
  return pb ? ((const mo_pbitmap_t *)pb)->next : 0;
}

uint64_t mo_pbitmap_need(const void *pb) {
  return pb ? ((const mo_pbitmap_t *)pb)->need : 0;
}

// ---- finish

// mo_pb_flat_to_pages moves the flat keys of owner whose page has an entry in b into it,
// keeping the order of the others; on a stop the keys not looked at stay flat.
static int mo_pb_flat_to_pages(mo_pbitmap_t *b, mo_pbitmap_t *owner) {
  size_t m = 0;
  uint64_t cur = UINT64_MAX;
  mo_pb_page_t *p = NULL;
  int status = MO_PBITMAP_OK;
  for (size_t i = 0; i < owner->nkeys; i++) {
    const uint64_t k = owner->keys[i], idx = k >> BITS;
    if (idx != cur) {
      p = mo_pb_find(b, idx);
      cur = idx;
    }
    if (!p) {
      owner->keys[m++] = k;
      continue;
    }
    if ((status = mo_pb_off_room(b, p))) {
      memmove(owner->keys + m, owner->keys + i, (owner->nkeys - i) * sizeof(uint64_t));
      m += owner->nkeys - i;
      break;
    }
    mo_pb_add_off(b, p, (uint16_t)(k & MASK));
  }
  owner->nkeys = m;
  return status;
}

int mo_pbitmap_finish(void *pb, uint64_t max_bytes) {
  mo_pbitmap_t *b = pb;
  if (!b) return MO_PBITMAP_INVALID_INPUT;
  if (b->readable) return MO_PBITMAP_OK;
  b->max_bytes = max_bytes;
  int status = b->npages && b->nkeys ? mo_pb_flat_to_pages(b, b) : MO_PBITMAP_OK;
  b->max_bytes = 0;
  if (status != MO_PBITMAP_OK) return status;
  mo_pb_sort_segs(b);
  return MO_PBITMAP_OK;
}

// ---- merge

// mo_pb_merge_page adds the finished page s of src into dst.
static int mo_pb_merge_page(mo_pbitmap_t *d, const mo_pbitmap_t *src, const mo_pb_page_t *s) {
  int status;
  mo_pb_page_t *p = mo_pb_find(d, s->idx);
  if (!p) {
    if (s->kind == BITMAP) {
      if ((status = mo_pb_ensure_slots(d, 1)) || (status = mo_pb_ensure_bm(d))) return status;
      p = mo_pb_new_bitmap(d, s->idx);
      memcpy(mo_pb_bm(d, p->off), mo_pb_bm(src, s->off), PAGE_BYTES);
      return MO_PBITMAP_OK;
    }
    const uint16_t *y = src->seg + s->off;
    if (s->n >= d->dense) {
      // a page past dst's threshold (src was created with another one) is a bitmap
      if ((status = mo_pb_ensure_slots(d, 1)) || (status = mo_pb_ensure_bm(d))) return status;
      p = mo_pb_new_bitmap(d, s->idx);
      uint64_t *w = mo_pb_bm(d, p->off);
      for (uint32_t j = 0; j < s->n; j++) w[y[j] >> 6] |= 1ULL << (y[j] & 63);
      return MO_PBITMAP_OK;
    }
    const int cls = mo_pb_cls_for(s->n);
    if ((status = mo_pb_ensure_slots(d, 1)) || (status = mo_pb_ensure_seg(d, cls))) return status;
    p = mo_pb_new_seg(d, s->idx, cls);
    memcpy(d->seg + p->off, y, s->n * sizeof(uint16_t));
    p->n = s->n;
    return MO_PBITMAP_OK;
  }
  if (s->kind == BITMAP) {
    if (p->kind != BITMAP) {
      if ((status = mo_pb_ensure_bm(d))) return status;
      mo_pb_to_bitmap(d, p);
    }
    uint64_t *w = mo_pb_bm(d, p->off);
    const uint64_t *x = mo_pb_bm(src, s->off);
    for (uint32_t j = 0; j < WORDS; j++) w[j] |= x[j];
    return MO_PBITMAP_OK;
  }
  const uint16_t *y = src->seg + s->off;
  if (p->kind == BITMAP) {
    uint64_t *w = mo_pb_bm(d, p->off);
    for (uint32_t j = 0; j < s->n; j++) w[y[j] >> 6] |= 1ULL << (y[j] & 63);
    return MO_PBITMAP_OK;
  }
  // two sorted segments
  const uint32_t total = (uint32_t)p->n + s->n;
  const int cls = mo_pb_cls_for(total);
  if ((status = mo_pb_ensure_seg(d, cls)) || (total >= d->dense && (status = mo_pb_ensure_bm(d)))) return status;
  const uint32_t off = mo_pb_blk_alloc(d, cls);
  const uint16_t *x = d->seg + p->off;
  uint16_t *out = d->seg + off;
  uint32_t i = 0, j = 0, m = 0;
  while (i < p->n || j < s->n) {
    if (j == s->n || (i < p->n && x[i] < y[j])) {
      out[m++] = x[i++];
    } else if (i == p->n || y[j] < x[i]) {
      out[m++] = y[j++];
    } else {
      out[m++] = x[i++];
      j++;
    }
  }
  mo_pb_blk_free(d, p->cls, p->off);
  p->off = off;
  p->cls = (uint8_t)cls;
  p->n = (uint16_t)m;
  if (m >= d->dense) mo_pb_to_bitmap(d, p);
  return MO_PBITMAP_OK;
}

// mo_pb_promote moves the flat keys of owner into a page of d: an existing page, or a
// new segment (a bitmap from the sparse ratio) for a page whose keys counted over all
// runs reach the entry threshold, without sorting; cnt counts the keys of each page, hashed into nc counters.
static int mo_pb_promote(mo_pbitmap_t *d, mo_pbitmap_t *owner, const uint16_t *cnt, size_t nc) {
  size_t m = 0;
  uint64_t cur = UINT64_MAX;
  mo_pb_page_t *p = NULL;
  int status = MO_PBITMAP_OK;
  for (size_t i = 0; i < owner->nkeys; i++) {
    const uint64_t k = owner->keys[i], idx = k >> BITS;
    if (idx != cur) {
      cur = idx;
      p = mo_pb_find(d, idx);
      const uint16_t c = cnt[mo_pb_cslot(idx, nc)];
      if (!p && c >= d->promote) {
        if (c >= d->dense) {
          if (!(status = mo_pb_ensure_slots(d, 1)) && !(status = mo_pb_ensure_bm(d))) p = mo_pb_new_bitmap(d, idx);
        } else {
          const int cls = mo_pb_cls_for(c);
          if (!(status = mo_pb_ensure_slots(d, 1)) && !(status = mo_pb_ensure_seg(d, cls))) p = mo_pb_new_seg(d, idx, cls);
        }
      }
    }
    if (!status && p) status = mo_pb_off_room(d, p);
    if (status) {
      memmove(owner->keys + m, owner->keys + i, (owner->nkeys - i) * sizeof(uint64_t));
      m += owner->nkeys - i;
      break;
    }
    if (p) {
      mo_pb_add_off(d, p, (uint16_t)(k & MASK));
    } else {
      owner->keys[m++] = k;
    }
  }
  owner->nkeys = m;
  return status;
}

// ---- sorting the flat keys

static void mo_pb_radix(uint64_t *a, size_t n, int shift) {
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
  for (int d = 0; d < 256; d++) {
    next[d] = at;
    at += count[d];
    end[d] = at;
  }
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
    if (count[d] > 1) mo_pb_radix(a + end[d] - count[d], count[d], shift - 8);
}

void mo_pbitmap_sort_keys(uint64_t *a, size_t n) {
  for (size_t i = 1; i < n; i++) {
    if (a[i - 1] > a[i]) {
      mo_pb_radix(a, n, 56);
      return;
    }
  }
}

// mo_pb_lsd sorts a[0..n) by the low bits bits of a[i] - lo through tmp.
static void mo_pb_lsd(uint64_t *a, size_t n, uint64_t *tmp, uint64_t lo, int bits) {
  uint64_t *src = a, *dst = tmp;
  for (int shift = 0; shift < bits; shift += 11) {
    size_t c[2048];
    memset(c, 0, sizeof(c));
    for (size_t i = 0; i < n; i++) c[((src[i] - lo) >> shift) & 2047]++;
    size_t at = 0;
    for (int d = 0; d < 2048; d++) {
      const size_t t = c[d];
      c[d] = at;
      at += t;
    }
    for (size_t i = 0; i < n; i++) dst[c[((src[i] - lo) >> shift) & 2047]++] = src[i];
    uint64_t *t = src;
    src = dst;
    dst = t;
  }
  if (src != a) memcpy(a, src, n * sizeof(uint64_t));
}

typedef struct {
  uint64_t *a;
  const size_t *start;
  size_t *cnt;
  size_t b0, b1;
  uint64_t lo;
  int sh;
  uint64_t *tmp;
} mo_pb_job_t;

// mo_pb_sort_buckets sorts and deduplicates buckets b0..b1-1; cnt gets their counts.
static void *mo_pb_sort_buckets(void *arg) {
  mo_pb_job_t *j = arg;
  for (size_t bk = j->b0; bk < j->b1; bk++) {
    uint64_t *a = j->a + j->start[bk];
    const size_t n = j->start[bk + 1] - j->start[bk];
    size_t sorted = 1;
    while (sorted < n && a[sorted - 1] <= a[sorted]) sorted++;
    if (sorted < n) {
      if (n > 64) {
        mo_pb_lsd(a, n, j->tmp, j->lo, j->sh);
      } else {
        for (size_t i = 1; i < n; i++) {
          uint64_t v = a[i];
          size_t k = i;
          for (; k > 0 && a[k - 1] > v; k--) a[k] = a[k - 1];
          a[k] = v;
        }
      }
    }
    size_t m = 0;
    for (size_t i = 0; i < n; i++)
      if (m == 0 || a[m - 1] != a[i]) a[m++] = a[i];
    j->cnt[bk] = m;
  }
  return NULL;
}

static void mo_pb_shape(uint64_t lo, uint64_t hi, int *sh, size_t *nb) {
  const int width = hi > lo ? 64 - __builtin_clzll(hi - lo) : 0;
  *sh = width > NBUCKET_BITS ? width - NBUCKET_BITS : 0;
  *nb = (size_t)((hi - lo) >> *sh) + 1;
}

// mo_pb_set_flat makes keys[0..m), sorted and distinct, the flat keys of b with their
// bucket index start (nb + 1 offsets, or NULL to build it), shrunk to its keys.
static int mo_pb_set_flat(mo_pbitmap_t *b, uint64_t *keys, size_t m, size_t cap, uint64_t lo, int sh,
                          size_t nb, size_t *start) {
  if (!start && m) {
    if (!(start = calloc(nb + 1, sizeof(size_t)))) return MO_PBITMAP_OOM;
    for (size_t i = 0; i < m; i++) start[((keys[i] - lo) >> sh) + 1]++;
    for (size_t i = 0; i < nb; i++) start[i + 1] += start[i];
  }
  if (keys != b->keys) free(b->keys);
  if (m && m < cap) {
    uint64_t *shrunk = realloc(keys, m * sizeof(uint64_t));
    if (shrunk) {
      keys = shrunk;
      cap = m;
    }
  } else if (!m) {
    free(keys);
    keys = NULL;
    cap = 0;
  }
  free(b->cnt);
  free(b->bstart);
  b->cnt = NULL;
  b->keys = keys;
  b->nkeys = m;
  b->keycap = cap;
  b->blo = lo;
  b->bsh = sh;
  b->nb = m ? nb : 0;
  b->bstart = m ? start : NULL;
  if (!m) free(start);
  return MO_PBITMAP_OK;
}

// mo_pb_sort_flat makes the flat keys of the runs, all in [lo, hi], the sorted flat keys
// of d: runs that do not overlap and are each in order are concatenated; otherwise the
// keys are split into buckets by their top bits and the buckets are sorted on threads.
static int mo_pb_sort_flat(mo_pbitmap_t *d, mo_pbitmap_t **runs, size_t nr, size_t total, uint64_t lo,
                           uint64_t hi, const uint64_t *rlo, const uint64_t *rhi) {
  int sh;
  size_t nb;
  mo_pb_shape(lo, hi, &sh, &nb);
  size_t order[nr], no = 0;
  for (size_t r = 0; r < nr; r++)
    if (runs[r]->nkeys) order[no++] = r;
  for (size_t i = 1; i < no; i++) {
    const size_t v = order[i];
    size_t j = i;
    for (; j > 0 && rlo[order[j - 1]] > rlo[v]; j--) order[j] = order[j - 1];
    order[j] = v;
  }
  bool ordered = true;
  for (size_t i = 1; i < no; i++) ordered = ordered && rhi[order[i - 1]] <= rlo[order[i]];
  for (size_t i = 0; ordered && i < no; i++) {
    const uint64_t *k = runs[order[i]]->keys;
    size_t desc = 0;
    for (size_t j = 1; j < runs[order[i]]->nkeys; j++) desc += k[j - 1] > k[j];
    ordered = desc == 0;
  }
  const uint64_t index = (uint64_t)(nb + 1) * sizeof(size_t);
  if (ordered) {
    const bool own = no == 1 && runs[order[0]] == d;
    if (!mo_pb_fits(d, index + (own ? 0 : (uint64_t)total * sizeof(uint64_t)))) return MO_PBITMAP_BUDGET;
    uint64_t *out = own ? d->keys : malloc(total * sizeof(uint64_t));
    if (!out) return MO_PBITMAP_OOM;
    size_t m = 0;
    for (size_t i = 0; i < no; i++) {
      const mo_pbitmap_t *s = runs[order[i]];
      for (size_t j = 0; j < s->nkeys; j++)
        if (m == 0 || out[m - 1] != s->keys[j]) out[m++] = s->keys[j];
    }
    const int status = mo_pb_set_flat(d, out, m, own ? d->keycap : total, lo, sh, nb, NULL);
    if (status != MO_PBITMAP_OK && !own) free(out);
    return status;
  }
  size_t threads = total / THREAD_KEYS;
  threads = threads < 1 ? 1 : threads > MAX_THREADS ? MAX_THREADS : threads;
  // out, the bucket offsets, positions and counts, and at most the keys again as scratch
  if (!mo_pb_fits(d, (uint64_t)total * 2 * sizeof(uint64_t) + 3 * index)) return MO_PBITMAP_BUDGET;
  size_t *start = calloc(nb + 1, sizeof(size_t)), *pos = malloc(nb * sizeof(size_t)),
         *cnt = malloc(nb * sizeof(size_t));
  uint64_t *out = malloc(total * sizeof(uint64_t));
  if (!start || !pos || !cnt || !out) {
    free(start);
    free(pos);
    free(cnt);
    free(out);
    return MO_PBITMAP_OOM;
  }
  for (size_t r = 0; r < nr; r++)
    for (size_t i = 0; i < runs[r]->nkeys; i++) start[((runs[r]->keys[i] - lo) >> sh) + 1]++;
  for (size_t i = 0; i < nb; i++) start[i + 1] += start[i];
  memcpy(pos, start, nb * sizeof(size_t));
  for (size_t r = 0; r < nr; r++)
    for (size_t i = 0; i < runs[r]->nkeys; i++) out[pos[(runs[r]->keys[i] - lo) >> sh]++] = runs[r]->keys[i];
  free(pos);
  mo_pb_job_t jobs[MAX_THREADS];
  pthread_t th[MAX_THREADS];
  bool started[MAX_THREADS] = {false};
  int status = MO_PBITMAP_OK;
  size_t b0 = 0;
  for (size_t t = 0; t < threads; t++) {
    size_t b1 = b0;
    const size_t want = total * (t + 1) / threads;
    while (b1 < nb && start[b1] < want) b1++;
    if (t == threads - 1) b1 = nb;
    size_t maxn = 0;
    for (size_t bk = b0; bk < b1; bk++)
      if (start[bk + 1] - start[bk] > maxn) maxn = start[bk + 1] - start[bk];
    jobs[t] = (mo_pb_job_t){out, start, cnt, b0, b1, lo, sh, maxn ? malloc(maxn * sizeof(uint64_t)) : NULL};
    if (maxn && !jobs[t].tmp) status = MO_PBITMAP_OOM;
    b0 = b1;
  }
  for (size_t t = 0; status == MO_PBITMAP_OK && t < threads; t++) {
    if (threads == 1 || pthread_create(&th[t], NULL, mo_pb_sort_buckets, &jobs[t]) != 0) {
      mo_pb_sort_buckets(&jobs[t]);
    } else {
      started[t] = true;
    }
  }
  for (size_t t = 0; t < threads; t++) {
    if (started[t]) pthread_join(th[t], NULL);
    free(jobs[t].tmp);
  }
  if (status != MO_PBITMAP_OK) {
    free(start);
    free(cnt);
    free(out);
    return status;
  }
  size_t m = 0;
  for (size_t i = 0; i < nb; i++) {
    if (m != start[i]) memmove(out + m, out + start[i], cnt[i] * sizeof(uint64_t));
    start[i] = m;
    m += cnt[i];
  }
  start[nb] = m;
  free(cnt);
  return mo_pb_set_flat(d, out, m, total, lo, sh, nb, start);
}

int mo_pbitmap_merge_all(void *dst, void *const *srcs, size_t n, uint64_t max_bytes) {
  mo_pbitmap_t *d = dst;
  if (!d || (n && !srcs) || (n && d->loaded)) return MO_PBITMAP_INVALID_INPUT;
  for (size_t r = 0; r < n; r++)
    if (!srcs[r] || srcs[r] == d || ((const mo_pbitmap_t *)srcs[r])->loaded) return MO_PBITMAP_INVALID_INPUT;
  if (d->readable && n == 0) return MO_PBITMAP_OK;
  d->max_bytes = max_bytes;
  int status = mo_pb_unpack(d);
  d->max_bytes = 0;
  for (size_t r = 0; status == MO_PBITMAP_OK && r < n; r++) status = mo_pb_unpack(srcs[r]);
  if (status != MO_PBITMAP_OK) return status;
  status = mo_pbitmap_finish(d, max_bytes);
  for (size_t r = 0; status == MO_PBITMAP_OK && r < n; r++) status = mo_pbitmap_finish(srcs[r], 0);
  if (status != MO_PBITMAP_OK) return status;
  d->max_bytes = max_bytes;
  mo_pbitmap_t *runs[n + 1];
  runs[0] = d;
  for (size_t r = 0; r < n; r++) runs[r + 1] = srcs[r];
  // pages first; a retry after a stop merges a page again to the same result
  for (size_t r = 1; status == MO_PBITMAP_OK && r <= n; r++) {
    const mo_pbitmap_t *s = runs[r];
    for (size_t i = 0; status == MO_PBITMAP_OK && i < s->cap; i++)
      if (s->slots[i].kind) status = mo_pb_merge_page(d, s, &s->slots[i]);
  }
  // flat keys: into a merged page; with several bitmaps counted per page and moved into
  // a new page when there are enough; one bitmap's counters already promoted its pages
  size_t total = 0;
  for (size_t r = 0; r <= n; r++) total += runs[r]->nkeys;
  if (status == MO_PBITMAP_OK && n > 0 && total) {
    size_t nc = 1;
    while (nc < total) nc <<= 1;
    uint16_t *cnt = NULL;
    if (!mo_pb_fits(d, (uint64_t)nc * sizeof(uint16_t))) {
      status = MO_PBITMAP_BUDGET;
    } else if (!(cnt = calloc(nc, sizeof(uint16_t)))) {
      status = MO_PBITMAP_OOM;
    } else {
      for (size_t r = 0; r <= n; r++)
        for (size_t i = 0; i < runs[r]->nkeys; i++) {
          uint16_t *c = &cnt[mo_pb_cslot(runs[r]->keys[i] >> BITS, nc)];
          if (*c < UINT16_MAX) (*c)++;
        }
      d->scratch = (uint64_t)nc * sizeof(uint16_t);
      for (size_t r = 0; status == MO_PBITMAP_OK && r <= n; r++) status = mo_pb_promote(d, runs[r], cnt, nc);
      d->scratch = 0;
      free(cnt);
    }
  }
  if (status == MO_PBITMAP_OK) {
    uint64_t lo = UINT64_MAX, hi = 0, rlo[n + 1], rhi[n + 1];
    total = 0;
    for (size_t r = 0; r <= n; r++) {
      const uint64_t *k = runs[r]->keys;
      uint64_t l = UINT64_MAX, h = 0;
      for (size_t i = 0; i < runs[r]->nkeys; i++) {
        l = k[i] < l ? k[i] : l;
        h = k[i] > h ? k[i] : h;
      }
      rlo[r] = l;
      rhi[r] = h;
      if (runs[r]->nkeys) {
        lo = l < lo ? l : lo;
        hi = h > hi ? h : hi;
      }
      total += runs[r]->nkeys;
    }
    status = total ? mo_pb_sort_flat(d, runs, n + 1, total, lo, hi, rlo, rhi)
                   : mo_pb_set_flat(d, d->keys, 0, d->keycap, 0, 0, 0, NULL);
  }
  d->max_bytes = 0;
  if (status != MO_PBITMAP_OK) return status;
  mo_pb_sort_segs(d);
  d->max_bytes = max_bytes;
  mo_pb_pack(d);
  d->max_bytes = 0;
  d->readable = true;
  for (size_t r = 1; r <= n; r++) {
    const mo_pbitmap_t *s = runs[r];
    if (!s->added) continue;
    d->lo = s->lo < d->lo ? s->lo : d->lo;
    d->hi = s->hi > d->hi ? s->hi : d->hi;
    d->added += s->added;
  }
  return MO_PBITMAP_OK;
}

int mo_pbitmap_finalize(void *pb, uint64_t max_bytes) {
  return mo_pbitmap_merge_all(pb, NULL, 0, max_bytes);
}

// ---- accessors

uint64_t mo_pbitmap_bytes(const void *pb) {
  return pb ? mo_pb_bytes(pb) : 0;
}

uint64_t mo_pbitmap_pages(const void *pb) {
  return pb ? ((const mo_pbitmap_t *)pb)->npages : 0;
}

uint64_t mo_pbitmap_buffer_keys(const void *pb) {
  return pb ? ((const mo_pbitmap_t *)pb)->nkeys : 0;
}

uint64_t mo_pbitmap_added(const void *pb) {
  return pb ? ((const mo_pbitmap_t *)pb)->added : 0;
}

bool mo_pbitmap_range(const void *pb, uint64_t *min, uint64_t *max) {
  const mo_pbitmap_t *b = pb;
  if (!b || !b->added) return false;
  *min = b->lo;
  *max = b->hi;
  return true;
}

// ---- reads

uint64_t mo_pbitmap_count(const void *pb) {
  const mo_pbitmap_t *b = pb;
  if (!b) return 0;
  uint64_t n = b->nkeys;
  for (size_t i = 0; i < b->cap; i++) {
    const mo_pb_page_t *p = &b->slots[i];
    if (p->kind == BITMAP) {
      const uint64_t *w = mo_pb_bm(b, p->off);
      for (uint32_t j = 0; j < WORDS; j++) n += (uint64_t)__builtin_popcountll(w[j]);
    } else if (p->kind) {
      n += p->n;
    }
  }
  return n;
}

static inline bool mo_pb_page_has(const mo_pbitmap_t *b, const mo_pb_page_t *p, uint16_t o) {
  if (p->kind == BITMAP) return (mo_pb_bm(b, p->off)[o >> 6] >> (o & 63)) & 1;
  if (p->kind == RANGE) {
    const uint32_t j = (uint32_t)(o >> 6) - p->cls;
    return j < b->rw[p->off] && (b->rw[p->off + 1 + j] >> (o & 63)) & 1;
  }
  const uint16_t *s = b->seg + p->off;
  uint32_t lo = 0, hi = p->n;
  while (lo < hi) {
    const uint32_t mid = (lo + hi) / 2;
    if (s[mid] < o) {
      lo = mid + 1;
    } else {
      hi = mid;
    }
  }
  return lo < p->n && s[lo] == o;
}

static inline bool mo_pb_flat_has(const mo_pbitmap_t *b, uint64_t key) {
  if (!b->nkeys || key < b->blo) return false;
  const uint64_t bk = (key - b->blo) >> b->bsh;
  if (bk >= b->nb) return false;
  size_t lo = b->bstart[bk], hi = b->bstart[bk + 1];
  const size_t end = hi;
  while (lo < hi) {
    const size_t mid = lo + (hi - lo) / 2;
    if (b->keys[mid] < key) {
      lo = mid + 1;
    } else {
      hi = mid;
    }
  }
  return lo < end && b->keys[lo] == key;
}

bool mo_pbitmap_contains(const void *pb, uint64_t key) {
  const mo_pbitmap_t *b = pb;
  if (!b) return false;
  const mo_pb_page_t *p = mo_pb_find(b, key >> BITS);
  return p ? mo_pb_page_has(b, p, (uint16_t)(key & MASK)) : mo_pb_flat_has(b, key);
}

void mo_pbitmap_test_fixed(const void *pb, const void *key, size_t len, size_t elemsz,
                           size_t nitem, const void *nullmap, size_t nullmaplen,
                           void *result) {
  (void)nullmaplen;
  const mo_pbitmap_t *b = pb;
  const unsigned char *data = key;
  uint8_t *out = result;
  uint64_t cur = UINT64_MAX;
  const mo_pb_page_t *p = NULL;
  for (size_t i = 0, j = 0; i < nitem; i++, j += elemsz) {
    if (!b || (nullmap && mo_pb_null(nullmap, i)) || j >= len) {
      out[i] = 0;
      continue;
    }
    const uint64_t v = mo_pb_decode(data + j, elemsz), idx = v >> BITS;
    if (idx != cur) {
      cur = idx;
      p = mo_pb_find(b, idx);
    }
    out[i] = (p ? mo_pb_page_has(b, p, (uint16_t)(v & MASK)) : mo_pb_flat_has(b, v)) ? 1 : 0;
  }
}

int mo_pbitmap_or_words(const void *pb, uint64_t base, uint64_t nbits, uint64_t *words) {
  const mo_pbitmap_t *b = pb;
  if (!b || (base & 63) || (nbits && !words)) return MO_PBITMAP_INVALID_INPUT;
  const uint64_t nwords = (nbits + 63) / 64;
  // the last word holds only the bits below nbits
  const uint64_t last = nbits & 63 ? (1ULL << (nbits & 63)) - 1 : ~0ULL;
  for (size_t i = 0; i < b->cap; i++) {
    const mo_pb_page_t *p = &b->slots[i];
    if (!p->kind) continue;
    const uint64_t first = p->idx << BITS;
    if (p->kind == BITMAP || p->kind == RANGE) {
      const uint64_t *w = p->kind == BITMAP ? mo_pb_bm(b, p->off) : b->rw + p->off + 1;
      const uint32_t nw = p->kind == BITMAP ? WORDS : (uint32_t)b->rw[p->off];
      const uint64_t from = first + (p->kind == BITMAP ? 0 : (uint64_t)p->cls * 64);
      for (uint32_t j = 0; j < nw; j++) {
        const uint64_t at = from + (uint64_t)j * 64;
        if (!w[j] || at < base) continue;
        const uint64_t wi = (at - base) / 64;
        if (wi < nwords) words[wi] |= wi == nwords - 1 ? w[j] & last : w[j];
      }
    } else {
      for (uint32_t j = 0; j < p->n; j++) {
        const uint64_t k = first + b->seg[p->off + j];
        if (k >= base && k - base < nbits) words[(k - base) >> 6] |= 1ULL << ((k - base) & 63);
      }
    }
  }
  for (size_t i = 0; i < b->nkeys; i++) {
    const uint64_t k = b->keys[i];
    if (k >= base && k - base < nbits) words[(k - base) >> 6] |= 1ULL << ((k - base) & 63);
  }
  return MO_PBITMAP_OK;
}

static int mo_pb_cmp_page(const void *x, const void *y) {
  const uint64_t a = (*(const mo_pb_page_t *const *)x)->idx, b = (*(const mo_pb_page_t *const *)y)->idx;
  return a < b ? -1 : a > b;
}

// mo_pb_sorted_pages returns the pages in ascending order, or NULL with *ok false when
// allocation fails.
static const mo_pb_page_t **mo_pb_sorted_pages(const mo_pbitmap_t *b, bool *ok) {
  *ok = true;
  if (!b->npages) return NULL;
  const mo_pb_page_t **pages = malloc(b->npages * sizeof(*pages));
  if (!pages) {
    *ok = false;
    return NULL;
  }
  size_t np = 0;
  for (size_t i = 0; i < b->cap; i++)
    if (b->slots[i].kind) pages[np++] = &b->slots[i];
  qsort(pages, np, sizeof(*pages), mo_pb_cmp_page);
  return pages;
}

// mo_pb_walk calls fn on each key in ascending order; false when fn stops it or
// allocation fails, and *oom tells allocation failure.
static bool mo_pb_walk(const mo_pbitmap_t *b, bool (*fn)(uint64_t key, void *state), void *state, bool *oom) {
  bool ok;
  const mo_pb_page_t **pages = mo_pb_sorted_pages(b, &ok);
  *oom = !ok;
  if (!ok) return false;
  size_t ki = 0;
  for (size_t pi = 0; ok && pi < b->npages; pi++) {
    const mo_pb_page_t *p = pages[pi];
    const uint64_t first = p->idx << BITS;
    while (ok && ki < b->nkeys && b->keys[ki] < first) ok = fn(b->keys[ki++], state);
    if (p->kind == BITMAP || p->kind == RANGE) {
      const uint64_t *w = p->kind == BITMAP ? mo_pb_bm(b, p->off) : b->rw + p->off + 1;
      const uint32_t nw = p->kind == BITMAP ? WORDS : (uint32_t)b->rw[p->off];
      const uint64_t from = first + (p->kind == BITMAP ? 0 : (uint64_t)p->cls * 64);
      for (uint32_t j = 0; ok && j < nw; j++)
        for (uint64_t x = w[j]; ok && x; x &= x - 1) ok = fn(from + (uint64_t)j * 64 + (uint64_t)__builtin_ctzll(x), state);
    } else {
      for (uint32_t j = 0; ok && j < p->n; j++) ok = fn(first + b->seg[p->off + j], state);
    }
  }
  while (ok && ki < b->nkeys) ok = fn(b->keys[ki++], state);
  free(pages);
  return ok;
}

typedef struct {
  uint64_t *out;
  size_t n, cap;
} mo_pb_out_t;

static bool mo_pb_put(uint64_t key, void *state) {
  mo_pb_out_t *o = state;
  if (o->n == o->cap) return false;
  o->out[o->n++] = key;
  return true;
}

size_t mo_pbitmap_keys(const void *pb, uint64_t *out, size_t cap) {
  if (!pb) return 0;
  mo_pb_out_t o = {out, 0, cap};
  bool oom;
  return mo_pb_walk(pb, mo_pb_put, &o, &oom) ? o.n : SIZE_MAX;
}

int mo_pbitmap_foreach(const void *pb, bool (*fn)(uint64_t key, void *state), void *state) {
  bool oom = false;
  if (pb && fn) mo_pb_walk(pb, fn, state, &oom);
  return oom ? MO_PBITMAP_OOM : MO_PBITMAP_OK;
}

// ---- serialization: the bytes are the read-only set

#define MAGIC 0x3250424D4F4DULL  // "MOMBP2"
#define HEAD_WORDS 10

_Static_assert(sizeof(mo_pb_page_t) == 16, "page slot is 16 bytes");
_Static_assert(sizeof(size_t) == sizeof(uint64_t), "bucket starts are 8 bytes");

static size_t mo_pb_pad8(size_t n) {
  return (n + 7) & ~(size_t)7;
}

// mo_pb_layout counts what the bytes of b hold: 16-bit offsets of its segments, its bitmaps
// and the words of its RANGE pages with their counts.
static void mo_pb_layout(const mo_pbitmap_t *b, size_t *segn, size_t *nbm, size_t *nrw) {
  *segn = *nbm = *nrw = 0;
  for (size_t i = 0; b->npages && i < b->cap; i++) {
    const mo_pb_page_t *p = &b->slots[i];
    if (p->kind == BITMAP) {
      (*nbm)++;
    } else if (p->kind == RANGE) {
      *nrw += 1 + b->rw[p->off];
    } else if (p->kind) {
      *segn += p->n;
    }
  }
}

size_t mo_pbitmap_serialized_size(const void *pb) {
  const mo_pbitmap_t *b = pb;
  size_t n = HEAD_WORDS * sizeof(uint64_t);
  if (!b) return n;
  size_t segn, nbm, nrw;
  mo_pb_layout(b, &segn, &nbm, &nrw);
  if (b->npages) n += b->cap * sizeof(mo_pb_page_t);
  n += mo_pb_pad8(segn * sizeof(uint16_t)) + nbm * PAGE_BYTES + nrw * sizeof(uint64_t) + b->nkeys * sizeof(uint64_t);
  if (b->nkeys) n += (b->nb + 1) * sizeof(uint64_t);
  return n;
}

bool mo_pbitmap_serialize_into(const void *pb, uint8_t *buf, size_t len) {
  const mo_pbitmap_t *b = pb;
  if (!b || !buf || !b->readable || len != mo_pbitmap_serialized_size(pb)) return false;
  size_t segn, nbm, nrw;
  mo_pb_layout(b, &segn, &nbm, &nrw);
  const size_t cap = b->npages ? b->cap : 0;
  const uint64_t head[HEAD_WORDS] = {MAGIC, cap, b->npages, segn, nbm, nrw, b->nkeys,
                                     b->nkeys ? b->nb : 0, b->blo, (uint64_t)b->bsh};
  memcpy(buf, head, sizeof(head));
  uint8_t *slots = buf + sizeof(head);
  uint8_t *seg = slots + cap * sizeof(mo_pb_page_t);
  uint8_t *bm = seg + mo_pb_pad8(segn * sizeof(uint16_t));
  uint8_t *rw = bm + nbm * PAGE_BYTES;
  uint8_t *keys = rw + nrw * sizeof(uint64_t);
  memset(seg, 0, (size_t)(bm - seg));
  uint32_t so = 0, bo = 0, ro = 0;
  for (size_t i = 0; i < cap; i++) {
    mo_pb_page_t p = b->slots[i];
    if (p.kind == BITMAP) {
      memcpy(bm + (size_t)bo * PAGE_BYTES, mo_pb_bm(b, p.off), PAGE_BYTES);
      p.off = bo++;
      p.cls = 0;
    } else if (p.kind == RANGE) {
      const size_t nw = 1 + b->rw[p.off];
      memcpy(rw + (size_t)ro * sizeof(uint64_t), b->rw + p.off, nw * sizeof(uint64_t));
      p.off = ro;
      ro += (uint32_t)nw;
    } else if (p.kind) {
      memcpy(seg + (size_t)so * sizeof(uint16_t), b->seg + p.off, p.n * sizeof(uint16_t));
      p.off = so;
      p.kind = SEG;
      p.cls = 0;
      so += p.n;
    } else {
      memset(&p, 0, sizeof(p));
    }
    memcpy(slots + i * sizeof(mo_pb_page_t), &p, sizeof(p));
  }
  if (b->nkeys) {
    memcpy(keys, b->keys, b->nkeys * sizeof(uint64_t));
    memcpy(keys + b->nkeys * sizeof(uint64_t), b->bstart, (b->nb + 1) * sizeof(uint64_t));
  }
  return true;
}

// mo_pb_words_range adds the keys of the nw words w, the first covering key first, to the
// count and range of b; false when a word at either end is empty.
static bool mo_pb_words_range(mo_pbitmap_t *b, const uint64_t *w, uint32_t nw, uint64_t first, uint64_t *n) {
  if (!w[0] || !w[nw - 1]) return false;
  for (uint32_t j = 0; j < nw; j++) {
    if (!w[j]) continue;
    const uint64_t at = first + (uint64_t)j * 64;
    const uint64_t lo = at + (uint64_t)__builtin_ctzll(w[j]), hi = at + 63 - (uint64_t)__builtin_clzll(w[j]);
    b->lo = lo < b->lo ? lo : b->lo;
    b->hi = hi > b->hi ? hi : b->hi;
    *n += (uint64_t)__builtin_popcountll(w[j]);
  }
  return true;
}

// mo_pb_check validates a loaded set and computes its count and range; false when the
// bytes are not a set mo_pbitmap_serialize_into writes.
static bool mo_pb_check(mo_pbitmap_t *b, size_t segn, size_t nbm, size_t nrw) {
  size_t used = 0;
  for (size_t i = 0; b->npages && i < b->cap; i++) {
    const mo_pb_page_t *p = &b->slots[i];
    if (!p->kind) continue;
    used++;
    if (p->idx > (UINT64_MAX >> BITS) || mo_pb_find(b, p->idx) != p) return false;
    const uint64_t first = p->idx << BITS;
    if (p->kind == BITMAP) {
      uint64_t n = 0;
      if (p->off >= nbm) return false;
      const uint64_t *w = mo_pb_bm(b, p->off);
      for (uint32_t j = 0; j < WORDS; j++) n += (uint64_t)__builtin_popcountll(w[j]);
      if (!n) return false;
      n = 0;
      // the first and last non-empty words bound the page's range
      uint32_t lo = 0, hi = WORDS - 1;
      while (!w[lo]) lo++;
      while (!w[hi]) hi--;
      mo_pb_words_range(b, w + lo, hi - lo + 1, first + (uint64_t)lo * 64, &n);
      b->added += n;
    } else if (p->kind == RANGE) {
      if (p->off >= nrw) return false;
      const uint64_t nw = b->rw[p->off];
      uint64_t n = 0;
      if (!nw || nw > nrw - p->off - 1 || p->cls + nw > WORDS) return false;
      if (!mo_pb_words_range(b, b->rw + p->off + 1, (uint32_t)nw, first + (uint64_t)p->cls * 64, &n)) return false;
      if (n != p->n) return false;
      b->added += n;
    } else if (p->kind == SEG) {
      if (!p->n || p->off > segn || p->n > segn - p->off) return false;
      const uint16_t *o = b->seg + p->off;
      for (uint32_t j = 0; j < p->n; j++)
        if (o[j] >= SPAN || (j && o[j] <= o[j - 1])) return false;
      b->lo = first + o[0] < b->lo ? first + o[0] : b->lo;
      b->hi = first + o[p->n - 1] > b->hi ? first + o[p->n - 1] : b->hi;
      b->added += p->n;
    } else {
      return false;
    }
  }
  if (used != b->npages) return false;
  if (!b->nkeys) return true;
  if (b->bsh < 0 || b->bsh > 63 || !b->nb || b->bstart[0] != 0 || b->bstart[b->nb] != b->nkeys) return false;
  for (size_t k = 0; k < b->nb; k++)
    if (b->bstart[k] > b->bstart[k + 1]) return false;
  for (size_t k = 0, i = 0; i < b->nkeys; i++) {
    const uint64_t key = b->keys[i];
    if ((i && key <= b->keys[i - 1]) || key < b->blo || mo_pb_find(b, key >> BITS)) return false;
    while (k < b->nb && b->bstart[k + 1] <= i) k++;
    if (k >= b->nb || (key - b->blo) >> b->bsh != k) return false;
  }
  b->lo = b->keys[0] < b->lo ? b->keys[0] : b->lo;
  b->hi = b->keys[b->nkeys - 1] > b->hi ? b->keys[b->nkeys - 1] : b->hi;
  b->added += b->nkeys;
  return true;
}

int mo_pbitmap_load(const void *data, size_t len, void **out) {
  if (!out) return MO_PBITMAP_INVALID_INPUT;
  *out = NULL;
  uint64_t h[HEAD_WORDS];
  if (!data || len < sizeof(h)) return MO_PBITMAP_INVALID_INPUT;
  memcpy(h, data, sizeof(h));
  const uint64_t cap = h[1], np = h[2], segn = h[3], nbm = h[4], nrw = h[5], nk = h[6], nb = h[7];
  // every count is bounded by len before the sizes are added up
  if (h[0] != MAGIC || cap > len / sizeof(mo_pb_page_t) || np > cap || (cap && (np == cap || (cap & (cap - 1)))) ||
      (!cap && np) || segn > len / 2 || nbm > len / PAGE_BYTES || nrw > len / 8 || nk > len / 8 || nb > len / 8 ||
      (nk && !nb) || (!nk && nb) || h[9] > 63)
    return MO_PBITMAP_INVALID_INPUT;
  const size_t want = sizeof(h) + cap * sizeof(mo_pb_page_t) + mo_pb_pad8(segn * 2) + nbm * PAGE_BYTES + nrw * 8 +
                      nk * 8 + (nk ? (nb + 1) * 8 : 0);
  if (want != len) return MO_PBITMAP_INVALID_INPUT;
  const size_t at = (sizeof(mo_pbitmap_t) + 63) & ~(size_t)63;
  mo_pbitmap_t *b = malloc(at + len);
  if (!b) return MO_PBITMAP_OOM;
  memset(b, 0, sizeof(*b));
  uint8_t *body = (uint8_t *)b + at;
  memcpy(body, data, len);
  b->loaded = at + len;
  b->cap = cap;
  b->npages = np;
  b->slots = (mo_pb_page_t *)(body + sizeof(h));
  b->seg = (uint16_t *)((uint8_t *)b->slots + cap * sizeof(mo_pb_page_t));
  b->bmflat = (uint64_t *)((uint8_t *)b->seg + mo_pb_pad8(segn * 2));
  b->rw = b->bmflat + nbm * WORDS;
  b->keys = b->rw + nrw;
  b->nkeys = nk;
  b->nb = nb;
  b->bstart = nk ? (size_t *)(b->keys + nk) : NULL;
  b->blo = h[8];
  b->bsh = (int)h[9];
  b->ratio = MO_PBITMAP_SPARSE_RATIO;
  for (int c = 0; c < NCLS; c++) b->freel[c] = NONE;
  b->lo = UINT64_MAX;
  b->packed = true;
  b->readable = true;
  if (!mo_pb_check(b, segn, nbm, nrw)) {
    free(b);
    return MO_PBITMAP_INVALID_INPUT;
  }
  *out = b;
  return MO_PBITMAP_OK;
}
