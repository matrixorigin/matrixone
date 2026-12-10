// Copyright 2021 - 2022 Matrix Origin
//
// Licensed under the Apache License, Version 2.0 (the "License");
// you may not use this file except in compliance with the License.
// You may obtain a copy of the License at
//
//      http://www.apache.org/licenses/LICENSE-2.0
//
// Unless required by applicable law or agreed to in writing, software
// distributed under the License is distributed on an "AS IS" BASIS,
// WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
// See the License for the specific language governing permissions and
// limitations under the License.

#include "cbitmap.h"
#include "bitmap.h"
#include "croaring.h"
#include "sorted64.h"
#include <stdlib.h>
#include <string.h>

// WARNING: HOST-ENDIAN serialization (deliberate, for speed). mo_cbitmap_serialize
// memcpy's the [base][nbits][raw words] payload in the machine's native byte
// order, so a payload is only valid when exchanged between same-endianness MO
// nodes. This differs from the CRoaring filter, which uses CRoaring's PORTABLE
// serialization. All current MO targets are little-endian; this assert turns a
// big-endian build into a loud compile error rather than letting it silently
// emit payloads other nodes would misread. If MO ever runs on a big-endian or
// mixed-endian deployment, port mo_cbitmap_serialize/deserialize to explicit
// little-endian (de)serialization first.
#if defined(__BYTE_ORDER__) && (__BYTE_ORDER__ != __ORDER_LITTLE_ENDIAN__)
#error "cbitmap serialization is host-endian and assumes little-endian; port to portable (de)serialization before building for a big-endian target"
#endif

// A dense bitset over [base, base+nbits). bit i represents value base+i, so the
// structure is sized to the value SPAN, not the max value. When the builder is
// told not to offset, base is 0 and bit i == value i (legacy layout). words
// holds bitmap_size(nbits) uint64s; NULL when nbits == 0 (matches nothing).
// Decode elemsz little-endian bytes (1/2/4/8) of a fixed integer into uint64 by
// zero-extension. MUST match mo_decode_uint in croaring.c and rawIntToUint64 in
// Go so the build and probe sides map a value to the same bit.
static inline uint64_t mo_cbm_decode(const unsigned char *p, size_t elemsz) {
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
  case 8: {
    uint64_t x;
    memcpy(&x, p, sizeof(x));
    return x;
  }
  default: {
    uint64_t x = 0;
    for (size_t b = 0; b < elemsz && b < 8; b++) {
      x |= ((uint64_t)p[b]) << (8 * b);
    }
    return x;
  }
  }
}

int mo_cbitmap_build_fixed(const void *key, size_t len, size_t elemsz,
                           size_t nitem, const void *nullmap,
                           size_t nullmaplen, uint64_t max_bits,
                           int use_offset, void **out) {
  (void)nullmaplen;
  if (!out) return MO_CBITMAP_INVALID_INPUT;
  *out = NULL;
  // A non-empty column must have a supported integer width; reject anything
  // else rather than silently mis-decoding it.
  if (nitem != 0 &&
      elemsz != 1 && elemsz != 2 && elemsz != 4 && elemsz != 8) {
    return MO_CBITMAP_INVALID_INPUT;
  }
  const unsigned char *p = (const unsigned char *)key;

  // Pass 1: find the min and max non-null value. With use_offset the bitset is
  // based at min, so its size is the value SPAN (max-min); otherwise base is 0
  // and it is sized by max (legacy layout).
  uint64_t minv = 0, maxv = 0;
  int any = 0;
  if (elemsz != 0) {
    for (size_t i = 0, j = 0; i < nitem && j < len; i++, j += elemsz) {
      if (nullmap && bitmap_test((uint64_t *)nullmap, i)) continue;
      uint64_t v = mo_cbm_decode(p + j, elemsz);
      if (!any) {
        minv = maxv = v;
        any = 1;
      } else {
        if (v < minv) minv = v;
        if (v > maxv) maxv = v;
      }
    }
  }

  uint64_t base = use_offset ? minv : 0;
  // span = maxv - base (never overflows: maxv >= base); span+1 is the bit count.
  uint64_t span = any ? (maxv - base) : 0;
  // Feasibility gate: bail (caller selects its sparse exact representation)
  // if the bit count would exceed the cap. Checking span >= max_bits also
  // avoids the span+1 overflow for pathological ranges.
  if (any && span >= max_bits) return MO_CBITMAP_RANGE_TOO_LARGE;

  mo_cbitmap_t *f = (mo_cbitmap_t *)malloc(sizeof(mo_cbitmap_t));
  if (!f) return MO_CBITMAP_OOM;
  f->base = base;
  f->nbits = any ? (span + 1) : 0;
  f->words = NULL;
  uint64_t nwords = bitmap_size(f->nbits);  // (nbits+63)>>6; 0 when nbits == 0
  if (nwords) {
    f->words = (uint64_t *)calloc(nwords, sizeof(uint64_t));
    if (!f->words) {
      free(f);
      return MO_CBITMAP_OOM;
    }
  }

  // Pass 2: set a bit per non-null value, offset by base. Bits of the same word
  // are or-ed in a register and stored once per word.
  if (elemsz != 0 && f->words) {
    uint64_t cur = 0, acc = 0;
    for (size_t i = 0, j = 0; i < nitem && j < len; i++, j += elemsz) {
      if (nullmap && bitmap_test((uint64_t *)nullmap, i)) continue;
      uint64_t pos = mo_cbm_decode(p + j, elemsz) - base;
      uint64_t idx = bitmap_pos2idx(pos);
      if (idx != cur) {
        f->words[cur] |= acc;
        cur = idx;
        acc = 0;
      }
      acc |= bitmap_pos2mask(pos);
    }
    if (acc) f->words[cur] |= acc;
  }
  *out = f;
  return MO_CBITMAP_OK;
}

void mo_cbitmap_free(void *f) {
  if (!f) return;
  mo_cbitmap_t *b = (mo_cbitmap_t *)f;
  free(b->words);
  free(b);
}

int mo_cbitmap_create(uint64_t base, uint64_t nbits, void **out) {
  if (!out) return MO_CBITMAP_INVALID_INPUT;
  *out = NULL;
  if (nbits > UINT64_MAX - 63 || (nbits && base > UINT64_MAX - (nbits - 1)) ||
      (nbits + 63) / 64 > SIZE_MAX / sizeof(uint64_t)) return MO_CBITMAP_RANGE_TOO_LARGE;
  mo_cbitmap_t *f = malloc(sizeof(mo_cbitmap_t));
  if (!f) return MO_CBITMAP_OOM;
  f->base = base;
  f->nbits = nbits;
  f->words = nbits ? calloc((nbits + 63) / 64, sizeof(uint64_t)) : NULL;
  if (nbits && !f->words) { free(f); return MO_CBITMAP_OOM; }
  *out = f;
  return MO_CBITMAP_OK;
}

// MO_CBM_DEFINE_ADD defines NAME, which adds the non-NULL keys of type T to f
// after checking that every one lies in [base, base + nbits). Bits of the same
// word are or-ed in a register and stored once per word.
#define MO_CBM_DEFINE_ADD(T, NAME)                                               \
  static int NAME(mo_cbitmap_t *f, const unsigned char *data, size_t nitem,      \
                  uint64_t *nulls) {                                             \
    uint64_t lo = UINT64_MAX, hi = 0;                                            \
    for (size_t i = 0; i < nitem; i++) {                                         \
      if (nulls && bitmap_test(nulls, i)) continue;                              \
      T x;                                                                       \
      memcpy(&x, data + i * sizeof(T), sizeof(T));                               \
      lo = (uint64_t)x < lo ? (uint64_t)x : lo;                                  \
      hi = (uint64_t)x > hi ? (uint64_t)x : hi;                                  \
    }                                                                            \
    if (lo <= hi && (lo < f->base || hi - f->base >= f->nbits))                  \
      return MO_CBITMAP_RANGE_TOO_LARGE;                                         \
    uint64_t cur = 0, acc = 0;                                                   \
    for (size_t i = 0; i < nitem; i++) {                                         \
      if (nulls && bitmap_test(nulls, i)) continue;                              \
      T x;                                                                       \
      memcpy(&x, data + i * sizeof(T), sizeof(T));                               \
      uint64_t pos = (uint64_t)x - f->base;                                      \
      if (bitmap_pos2idx(pos) != cur) {                                          \
        f->words[cur] |= acc;                                                    \
        cur = bitmap_pos2idx(pos);                                               \
        acc = 0;                                                                 \
      }                                                                          \
      acc |= bitmap_pos2mask(pos);                                               \
    }                                                                            \
    if (acc) f->words[cur] |= acc;                                               \
    return MO_CBITMAP_OK;                                                        \
  }

MO_CBM_DEFINE_ADD(uint8_t, mo_cbm_add_u8)
MO_CBM_DEFINE_ADD(uint16_t, mo_cbm_add_u16)
MO_CBM_DEFINE_ADD(uint32_t, mo_cbm_add_u32)
MO_CBM_DEFINE_ADD(uint64_t, mo_cbm_add_u64)

int mo_cbitmap_add_fixed(void *filter, const void *key, size_t len, size_t elemsz,
                         size_t nitem, const void *nullmap, size_t nullmaplen) {
  if (!filter || (elemsz != 1 && elemsz != 2 && elemsz != 4 && elemsz != 8) ||
      nitem > len / elemsz || (nitem && !key) ||
      (nullmap && nitem && (nitem - 1) / 8 >= nullmaplen)) return MO_CBITMAP_INVALID_INPUT;
  mo_cbitmap_t *f = filter;
  uint64_t *nulls = (uint64_t *)nullmap;
  // Validate the complete input before publishing any bits.
  switch (elemsz) {
  case 1:
    return mo_cbm_add_u8(f, key, nitem, nulls);
  case 2:
    return mo_cbm_add_u16(f, key, nitem, nulls);
  case 4:
    return mo_cbm_add_u32(f, key, nitem, nulls);
  default:
    return mo_cbm_add_u64(f, key, nitem, nulls);
  }
}

void mo_cbitmap_test_fixed(void *f, const void *key, size_t len, size_t elemsz,
                           size_t nitem, const void *nullmap,
                           size_t nullmaplen, void *result) {
  (void)nullmaplen;
  mo_cbitmap_t *b = (mo_cbitmap_t *)f;
  const unsigned char *p = (const unsigned char *)key;
  uint8_t *out = (uint8_t *)result;
  for (size_t i = 0, j = 0; i < nitem; i++, j += elemsz) {
    if (!b || (nullmap && bitmap_test((uint64_t *)nullmap, i)) || j >= len) {
      out[i] = 0;
      continue;
    }
    uint64_t v = mo_cbm_decode(p + j, elemsz);
    if (v < b->base) {
      out[i] = 0;
      continue;
    }
    uint64_t idx = v - b->base;
    out[i] = (idx < b->nbits && bitmap_test(b->words, idx)) ? 1 : 0;
  }
}

uint8_t *mo_cbitmap_serialize(void *f, size_t *len) {
  mo_cbitmap_t *b = (mo_cbitmap_t *)f;
  uint64_t nwords = bitmap_size(b->nbits);
  // Header: [base u64][nbits u64], then the bitmap words.
  size_t sz = 2 * sizeof(uint64_t) + (size_t)nwords * sizeof(uint64_t);
  uint8_t *buf = (uint8_t *)malloc(sz);
  if (!buf) {
    *len = 0;
    return NULL;
  }
  memcpy(buf, &b->base, sizeof(uint64_t));
  memcpy(buf + sizeof(uint64_t), &b->nbits, sizeof(uint64_t));
  if (nwords) {
    memcpy(buf + 2 * sizeof(uint64_t), b->words,
           (size_t)nwords * sizeof(uint64_t));
  }
  *len = sz;
  return buf;
}

void mo_cbitmap_free_buf(uint8_t *buf) { free(buf); }

size_t mo_cbitmap_serialized_size(void *f) {
  if (!f) return 0;
  mo_cbitmap_t *b = (mo_cbitmap_t *)f;
  uint64_t nwords = bitmap_size(b->nbits);
  return 2 * sizeof(uint64_t) + (size_t)nwords * sizeof(uint64_t);
}

bool mo_cbitmap_serialize_into(void *f, uint8_t *buf, size_t len) {
  if (!f || !buf) return false;
  mo_cbitmap_t *b = (mo_cbitmap_t *)f;
  uint64_t nwords = bitmap_size(b->nbits);
  size_t required = 2 * sizeof(uint64_t) + (size_t)nwords * sizeof(uint64_t);
  if (len != required) return false;
  memcpy(buf, &b->base, sizeof(uint64_t));
  memcpy(buf + sizeof(uint64_t), &b->nbits, sizeof(uint64_t));
  if (nwords) {
    memcpy(buf + 2 * sizeof(uint64_t), b->words,
           (size_t)nwords * sizeof(uint64_t));
  }
  return true;
}

void *mo_cbitmap_deserialize(const uint8_t *buf, size_t len) {
  if (!buf || len < 2 * sizeof(uint64_t)) return NULL;
  uint64_t base = 0, nbits = 0;
  memcpy(&base, buf, sizeof(uint64_t));
  memcpy(&nbits, buf + sizeof(uint64_t), sizeof(uint64_t));

  // Derive the word count from the ACTUAL payload length and require nbits to be
  // exactly consistent with it, rather than trusting nbits to size the read.
  // Computing bitmap_size(nbits) = (nbits+63)>>6 from an untrusted nbits
  // OVERFLOWS for large nbits (e.g. nbits=MaxUint64 -> nwords=0), so a forged
  // 16-byte payload would otherwise be accepted as a "valid" filter that then
  // crashes / matches nothing on probe. Reject any header that does not match.
  size_t payload = len - 2 * sizeof(uint64_t);
  if (payload % sizeof(uint64_t) != 0) return NULL;  // not a whole number of words
  uint64_t nwords = (uint64_t)(payload / sizeof(uint64_t));
  // ceil(nbits/64) must equal nwords, checked WITHOUT the nbits+63 overflow: for
  // nwords words, nbits must lie in ((nwords-1)*64, nwords*64]; nbits==0 iff
  // nwords==0. nwords comes from len, so nwords*64 cannot overflow here.
  if (nbits == 0) {
    if (nwords != 0) return NULL;
  } else {
    if (nwords == 0) return NULL;
    if (nbits > nwords * 64) return NULL;
    if (nbits <= (nwords - 1) * 64) return NULL;
  }

  mo_cbitmap_t *f = (mo_cbitmap_t *)malloc(sizeof(mo_cbitmap_t));
  if (!f) return NULL;
  f->base = base;
  f->nbits = nbits;
  f->words = NULL;
  if (nwords) {
    f->words = (uint64_t *)malloc((size_t)nwords * sizeof(uint64_t));
    if (!f->words) {
      free(f);
      return NULL;
    }
    memcpy(f->words, buf + 2 * sizeof(uint64_t),
           (size_t)nwords * sizeof(uint64_t));
  }
  return f;
}

void mo_cbitmap_foreach(const void *f, bool (*fn)(uint64_t key, void *state),
                        void *state) {
  const mo_cbitmap_t *b = (const mo_cbitmap_t *)f;
  if (!b || !b->words || !fn) return;
  const uint64_t nwords = (b->nbits + 63) / 64;
  for (uint64_t w = 0; w < nwords; w++) {
    uint64_t word = b->words[w];
    if (w == nwords - 1 && (b->nbits & 63) != 0) {
      word &= (((uint64_t)1) << (b->nbits & 63)) - 1;
    }
    while (word) {
      const uint64_t bit = (uint64_t)__builtin_ctzll(word);
      if (!fn(b->base + w * 64 + bit, state)) return;
      word &= word - 1;
    }
  }
}

#define MO_PB_PAGE_WORDS ((size_t)1 << (MO_PBITMAP_PAGE_BITS - 6))

typedef struct {
  uint64_t idx;
  uint64_t *words;
} mo_pb_page_t;

typedef struct {
  mo_pb_page_t *slots;  // open addressing, words == NULL is empty
  size_t cap;           // power of two
  size_t npages;
  uint64_t added;       // non-NULL keys added
  uint64_t lo, hi;      // smallest and largest key added
  mo_pb_page_t *last;   // page of the previous key
  uint64_t max_pages;   // page budget of the current add, 0 for none
  size_t next;          // first row the last add did not add
} mo_pbitmap_t;

static inline size_t mo_pb_hash(uint64_t idx, size_t cap) {
  return (size_t)((idx * 0x9E3779B97F4A7C15ULL) >> 16) & (cap - 1);
}

static int mo_pb_grow(mo_pbitmap_t *b) {
  size_t cap = b->cap ? b->cap * 2 : 64;
  mo_pb_page_t *slots = calloc(cap, sizeof(mo_pb_page_t));
  if (!slots) return MO_CBITMAP_OOM;
  for (size_t i = 0; i < b->cap; i++) {
    if (!b->slots[i].words) continue;
    size_t h = mo_pb_hash(b->slots[i].idx, cap);
    while (slots[h].words) h = (h + 1) & (cap - 1);
    slots[h] = b->slots[i];
  }
  free(b->slots);
  b->slots = slots;
  b->cap = cap;
  b->last = NULL;
  return MO_CBITMAP_OK;
}

// mo_pb_new_page adds an empty page idx, which must not exist yet.
static uint64_t *mo_pb_new_page(mo_pbitmap_t *b, uint64_t idx, int *status) {
  if ((b->npages + 1) * 2 > b->cap && (*status = mo_pb_grow(b)) != MO_CBITMAP_OK) return NULL;
  uint64_t *words = calloc(MO_PB_PAGE_WORDS, sizeof(uint64_t));
  if (!words) {
    *status = MO_CBITMAP_OOM;
    return NULL;
  }
  size_t h = mo_pb_hash(idx, b->cap);
  while (b->slots[h].words) h = (h + 1) & (b->cap - 1);
  b->slots[h].idx = idx;
  b->slots[h].words = words;
  b->npages++;
  b->last = &b->slots[h];
  return words;
}

// mo_pb_find returns the page of idx, or NULL; it changes nothing, so readers may call
// it concurrently.
static inline const uint64_t *mo_pb_find(const mo_pbitmap_t *b, uint64_t idx) {
  if (!b || !b->cap) return NULL;
  size_t h = mo_pb_hash(idx, b->cap);
  while (b->slots[h].words) {
    if (b->slots[h].idx == idx) return b->slots[h].words;
    h = (h + 1) & (b->cap - 1);
  }
  return NULL;
}

// mo_pb_page returns the page of idx, allocating it unless that would break the
// sparse limit; *status reports why it returned NULL.
static uint64_t *mo_pb_page(mo_pbitmap_t *b, uint64_t idx, int *status) {
  if (b->last && b->last->idx == idx) return b->last->words;
  if (b->cap) {
    size_t h = mo_pb_hash(idx, b->cap);
    while (b->slots[h].words) {
      if (b->slots[h].idx == idx) {
        b->last = &b->slots[h];
        return b->last->words;
      }
      h = (h + 1) & (b->cap - 1);
    }
  }
  uint64_t limit = b->added > MO_PBITMAP_MIN_BYTES / 8 ? b->added * 8 : MO_PBITMAP_MIN_BYTES;
  if ((uint64_t)(b->npages + 1) * MO_PB_PAGE_WORDS * 8 > limit) {
    *status = MO_PBITMAP_SPARSE;
    return NULL;
  }
  if (b->max_pages && b->npages + 1 > b->max_pages) {
    *status = MO_PBITMAP_BUDGET;
    return NULL;
  }
  return mo_pb_new_page(b, idx, status);
}

int mo_pbitmap_create(void **out) {
  if (!out) return MO_CBITMAP_INVALID_INPUT;
  mo_pbitmap_t *b = calloc(1, sizeof(mo_pbitmap_t));
  if (!b) return MO_CBITMAP_OOM;
  b->lo = UINT64_MAX;
  *out = b;
  return MO_CBITMAP_OK;
}

void mo_pbitmap_free(void *pb) {
  mo_pbitmap_t *b = pb;
  if (!b) return;
  for (size_t i = 0; i < b->cap; i++) free(b->slots[i].words);
  free(b->slots);
  free(b);
}

// MO_PB_DEFINE_ADD defines NAME, which adds the non-NULL keys of type T to b. Bits of the
// same word are or-ed in a register and stored once per run of keys in that word; the
// page is looked up only when it changes. Keys added before a sparse or budget stop stay
// added, and *next is the row of the stop.
#define MO_PB_DEFINE_ADD(T, NAME)                                               \
  static int NAME(mo_pbitmap_t *b, const unsigned char *data, size_t nitem,     \
                  uint64_t *nulls, size_t start) {                              \
    uint64_t *words = NULL, page = UINT64_MAX, acc = 0;                         \
    uint64_t lo = b->lo, hi = b->hi, added = 0;                                 \
    size_t word = 0;                                                            \
    int status = MO_CBITMAP_OK;                                                 \
    size_t i = start;                                                           \
    for (; i < nitem; i++) {                                                    \
      if (nulls && bitmap_test(nulls, i)) continue;                             \
      T x;                                                                      \
      memcpy(&x, data + i * sizeof(T), sizeof(T));                              \
      const uint64_t k = (uint64_t)x;                                           \
      const uint64_t idx = k >> MO_PBITMAP_PAGE_BITS;                           \
      const size_t w = (size_t)((k & ((1ULL << MO_PBITMAP_PAGE_BITS) - 1)) >> 6); \
      if (idx != page || w != word) {                                           \
        if (words) words[word] |= acc;                                          \
        acc = 0;                                                                \
        if (idx != page) {                                                      \
          b->added += added;                                                    \
          added = 0;                                                            \
          words = mo_pb_page(b, idx, &status);                                  \
          if (!words) break;                                                    \
          page = idx;                                                           \
        }                                                                       \
        word = w;                                                               \
      }                                                                         \
      acc |= 1ULL << (k & 63);                                                  \
      added++;                                                                  \
      lo = k < lo ? k : lo;                                                     \
      hi = k > hi ? k : hi;                                                     \
    }                                                                           \
    if (words) words[word] |= acc;                                              \
    b->added += added;                                                          \
    b->lo = lo;                                                                 \
    b->hi = hi;                                                                 \
    b->next = i;                                                                \
    return status;                                                              \
  }

MO_PB_DEFINE_ADD(uint8_t, mo_pb_add_u8)
MO_PB_DEFINE_ADD(uint16_t, mo_pb_add_u16)
MO_PB_DEFINE_ADD(uint32_t, mo_pb_add_u32)
MO_PB_DEFINE_ADD(uint64_t, mo_pb_add_u64)

int mo_pbitmap_add_fixed_from(void *pb, const void *key, size_t len, size_t elemsz,
                              size_t nitem, const void *nullmap, size_t nullmaplen,
                              size_t start, uint64_t max_pages) {
  if (!pb || (elemsz != 1 && elemsz != 2 && elemsz != 4 && elemsz != 8) ||
      nitem > len / elemsz || (nitem && !key) || start > nitem ||
      (nullmap && nitem && (nitem - 1) / 8 >= nullmaplen)) return MO_CBITMAP_INVALID_INPUT;
  mo_pbitmap_t *b = pb;
  uint64_t *nulls = (uint64_t *)nullmap;
  int status;
  b->max_pages = max_pages;
  switch (elemsz) {
  case 1:
    status = mo_pb_add_u8(b, key, nitem, nulls, start);
    break;
  case 2:
    status = mo_pb_add_u16(b, key, nitem, nulls, start);
    break;
  case 4:
    status = mo_pb_add_u32(b, key, nitem, nulls, start);
    break;
  default:
    status = mo_pb_add_u64(b, key, nitem, nulls, start);
  }
  b->max_pages = 0;
  return status;
}

int mo_pbitmap_add_fixed(void *pb, const void *key, size_t len, size_t elemsz,
                         size_t nitem, const void *nullmap, size_t nullmaplen) {
  return mo_pbitmap_add_fixed_from(pb, key, len, elemsz, nitem, nullmap, nullmaplen, 0, 0);
}

size_t mo_pbitmap_next(const void *pb) {
  return pb ? ((const mo_pbitmap_t *)pb)->next : 0;
}

uint64_t mo_pbitmap_pages(const void *pb) {
  return pb ? ((const mo_pbitmap_t *)pb)->npages : 0;
}

bool mo_pbitmap_range(const void *pb, uint64_t *min, uint64_t *max) {
  const mo_pbitmap_t *b = pb;
  if (!b || !b->added) return false;
  *min = b->lo;
  *max = b->hi;
  return true;
}

uint64_t mo_pbitmap_count(const void *pb) {
  const mo_pbitmap_t *b = pb;
  uint64_t n = 0;
  for (size_t i = 0; b && i < b->cap; i++) {
    const uint64_t *w = b->slots[i].words;
    if (!w) continue;
    for (size_t j = 0; j < MO_PB_PAGE_WORDS; j++) n += (uint64_t)__builtin_popcountll(w[j]);
  }
  return n;
}

int mo_pbitmap_or_into(const void *pb, void *f) {
  const mo_pbitmap_t *b = pb;
  mo_cbitmap_t *c = f;
  if (!b || !c || (c->base & 63)) return MO_CBITMAP_INVALID_INPUT;
  if (b->added && (b->lo < c->base || b->hi - c->base >= c->nbits)) return MO_CBITMAP_RANGE_TOO_LARGE;
  const size_t cwords = (c->nbits + 63) / 64;
  for (size_t i = 0; i < b->cap; i++) {
    const uint64_t *w = b->slots[i].words;
    if (!w) continue;
    uint64_t first = b->slots[i].idx << MO_PBITMAP_PAGE_BITS;
    for (size_t j = 0; j < MO_PB_PAGE_WORDS; j++) {
      if (!w[j]) continue;
      // Every set bit is a key in [base, base + nbits), so its word is in range.
      size_t at = (size_t)((first + j * 64 - c->base) >> 6);
      if (at < cwords) c->words[at] |= w[j];
    }
  }
  return MO_CBITMAP_OK;
}

static int mo_pb_cmp_page(const void *a, const void *b) {
  uint64_t x = (*(const mo_pb_page_t *const *)a)->idx;
  uint64_t y = (*(const mo_pb_page_t *const *)b)->idx;
  return x < y ? -1 : x > y;
}

// mo_pb_sorted_pages returns the pages in ascending order (*np of them), or NULL when
// there are none or allocation fails (*np is then SIZE_MAX).
static const mo_pb_page_t **mo_pb_sorted_pages(const mo_pbitmap_t *b, size_t *np) {
  *np = 0;
  if (!b || !b->npages) return NULL;
  const mo_pb_page_t **pages = malloc(b->npages * sizeof(*pages));
  if (!pages) {
    *np = SIZE_MAX;
    return NULL;
  }
  for (size_t i = 0; i < b->cap; i++)
    if (b->slots[i].words) pages[(*np)++] = &b->slots[i];
  qsort(pages, *np, sizeof(*pages), mo_pb_cmp_page);
  return pages;
}

// mo_pb_page_keys writes the keys of one page in ascending order into out (at least
// 2^MO_PBITMAP_PAGE_BITS values) and returns their number.
static size_t mo_pb_page_keys(const mo_pb_page_t *page, uint64_t *out) {
  uint64_t first = page->idx << MO_PBITMAP_PAGE_BITS;
  size_t n = 0;
  for (size_t j = 0; j < MO_PB_PAGE_WORDS; j++) {
    uint64_t w = page->words[j];
    while (w) {
      out[n++] = first + j * 64 + (uint64_t)__builtin_ctzll(w);
      w &= w - 1;
    }
  }
  return n;
}

size_t mo_pbitmap_keys(const void *pb, uint64_t *out, size_t cap) {
  size_t np;
  const mo_pb_page_t **pages = mo_pb_sorted_pages(pb, &np);
  if (np == SIZE_MAX) return SIZE_MAX;
  uint64_t *buf = np ? malloc(((size_t)1 << MO_PBITMAP_PAGE_BITS) * sizeof(uint64_t)) : NULL;
  if (np && !buf) {
    free(pages);
    return SIZE_MAX;
  }
  size_t n = 0;
  for (size_t p = 0; p < np; p++) {
    size_t k = mo_pb_page_keys(pages[p], buf);
    if (k > cap - n) {
      n = SIZE_MAX;
      break;
    }
    memcpy(out + n, buf, k * sizeof(uint64_t));
    n += k;
  }
  free(buf);
  free(pages);
  return n;
}

bool mo_pbitmap_emit(const void *pb, void *croaring, uint64_t *sorted64, size_t capacity) {
  if ((croaring == NULL) == (sorted64 == NULL)) return false;
  size_t np;
  const mo_pb_page_t **pages = mo_pb_sorted_pages(pb, &np);
  if (np == SIZE_MAX) return false;
  uint64_t *buf = np ? malloc(((size_t)1 << MO_PBITMAP_PAGE_BITS) * sizeof(uint64_t)) : NULL;
  bool ok = !np || buf;
  for (size_t p = 0; ok && p < np; p++) {
    size_t k = mo_pb_page_keys(pages[p], buf);
    ok = croaring ? mo_croaring_add_fixed(croaring, buf, k * sizeof(uint64_t), sizeof(uint64_t), k, NULL, 0)
                  : mo_sorted64_add_fixed(sorted64, capacity, buf, k * sizeof(uint64_t), sizeof(uint64_t), k, NULL, 0);
  }
  free(buf);
  free(pages);
  return ok;
}

bool mo_pbitmap_contains(const void *pb, uint64_t key) {
  const uint64_t *w = mo_pb_find(pb, key >> MO_PBITMAP_PAGE_BITS);
  const uint64_t off = key & ((1ULL << MO_PBITMAP_PAGE_BITS) - 1);
  return w && ((w[off >> 6] >> (off & 63)) & 1);
}

void mo_pbitmap_test_fixed(const void *pb, const void *key, size_t len, size_t elemsz,
                           size_t nitem, const void *nullmap, size_t nullmaplen,
                           void *result) {
  (void)nullmaplen;
  const unsigned char *p = (const unsigned char *)key;
  uint8_t *out = (uint8_t *)result;
  uint64_t cur = UINT64_MAX;
  const uint64_t *words = NULL;
  for (size_t i = 0, j = 0; i < nitem; i++, j += elemsz) {
    if (!pb || (nullmap && bitmap_test((uint64_t *)nullmap, i)) || j >= len) {
      out[i] = 0;
      continue;
    }
    const uint64_t v = mo_cbm_decode(p + j, elemsz);
    const uint64_t idx = v >> MO_PBITMAP_PAGE_BITS;
    if (idx != cur) {
      cur = idx;
      words = mo_pb_find(pb, idx);
    }
    const uint64_t off = v & ((1ULL << MO_PBITMAP_PAGE_BITS) - 1);
    out[i] = words && ((words[off >> 6] >> (off & 63)) & 1) ? 1 : 0;
  }
}

void mo_pbitmap_foreach(const void *pb, bool (*fn)(uint64_t key, void *state), void *state) {
  size_t np;
  const mo_pb_page_t **pages = mo_pb_sorted_pages(pb, &np);
  if (!fn || np == SIZE_MAX) {
    free(pages);
    return;
  }
  for (size_t p = 0; p < np; p++) {
    const uint64_t first = pages[p]->idx << MO_PBITMAP_PAGE_BITS;
    for (size_t j = 0; j < MO_PB_PAGE_WORDS; j++) {
      uint64_t w = pages[p]->words[j];
      while (w) {
        if (!fn(first + j * 64 + (uint64_t)__builtin_ctzll(w), state)) {
          free(pages);
          return;
        }
        w &= w - 1;
      }
    }
  }
  free(pages);
}

// Serialized form: [npages u64] then, in ascending page order, [idx u64][page words].
size_t mo_pbitmap_serialized_size(const void *pb) {
  return sizeof(uint64_t) + mo_pbitmap_pages(pb) * (1 + MO_PB_PAGE_WORDS) * sizeof(uint64_t);
}

bool mo_pbitmap_serialize_into(const void *pb, uint8_t *buf, size_t len) {
  if (!buf) return false;
  size_t np;
  const mo_pb_page_t **pages = mo_pb_sorted_pages(pb, &np);
  const size_t page_bytes = (1 + MO_PB_PAGE_WORDS) * sizeof(uint64_t);
  if (np == SIZE_MAX || len != sizeof(uint64_t) + np * page_bytes) {
    free(pages);
    return false;
  }
  uint64_t n = np;
  memcpy(buf, &n, sizeof(n));
  for (size_t p = 0; p < np; p++) {
    uint8_t *at = buf + sizeof(uint64_t) + p * page_bytes;
    memcpy(at, &pages[p]->idx, sizeof(uint64_t));
    memcpy(at + sizeof(uint64_t), pages[p]->words, MO_PB_PAGE_WORDS * sizeof(uint64_t));
  }
  free(pages);
  return true;
}

int mo_pbitmap_deserialize(const void *data, size_t len, void **out) {
  if (!out || !data || len < sizeof(uint64_t)) return MO_CBITMAP_INVALID_INPUT;
  *out = NULL;
  uint64_t np;
  memcpy(&np, data, sizeof(np));
  const size_t page_bytes = (1 + MO_PB_PAGE_WORDS) * sizeof(uint64_t);
  if (np > (len - sizeof(uint64_t)) / page_bytes || len != sizeof(uint64_t) + np * page_bytes)
    return MO_CBITMAP_INVALID_INPUT;
  void *pb = NULL;
  int status = mo_pbitmap_create(&pb);
  if (status != MO_CBITMAP_OK) return status;
  mo_pbitmap_t *b = pb;
  const uint8_t *at = (const uint8_t *)data + sizeof(uint64_t);
  for (uint64_t p = 0; p < np; p++, at += page_bytes) {
    uint64_t idx;
    memcpy(&idx, at, sizeof(idx));
    if (mo_pb_find(b, idx) || (p > 0 && idx <= b->hi >> MO_PBITMAP_PAGE_BITS)) {
      mo_pbitmap_free(pb);
      return MO_CBITMAP_INVALID_INPUT;
    }
    uint64_t *words = mo_pb_new_page(b, idx, &status);
    if (!words) {
      mo_pbitmap_free(pb);
      return status;
    }
    memcpy(words, at + sizeof(uint64_t), MO_PB_PAGE_WORDS * sizeof(uint64_t));
    for (size_t j = 0; j < MO_PB_PAGE_WORDS; j++) {
      uint64_t w = words[j];
      if (!w) continue;
      const uint64_t lo = (idx << MO_PBITMAP_PAGE_BITS) + j * 64 + (uint64_t)__builtin_ctzll(w);
      const uint64_t hi = (idx << MO_PBITMAP_PAGE_BITS) + j * 64 + 63 - (uint64_t)__builtin_clzll(w);
      b->lo = lo < b->lo ? lo : b->lo;
      b->hi = hi > b->hi ? hi : b->hi;
      b->added += (uint64_t)__builtin_popcountll(w);
    }
  }
  *out = pb;
  return MO_CBITMAP_OK;
}

int mo_pbitmap_merge(void *dst, const void *src) {
  mo_pbitmap_t *d = dst;
  const mo_pbitmap_t *s = src;
  if (!d || !s) return MO_CBITMAP_INVALID_INPUT;
  for (size_t i = 0; i < s->cap; i++) {
    const uint64_t *w = s->slots[i].words;
    if (!w) continue;
    uint64_t *to = (uint64_t *)mo_pb_find(d, s->slots[i].idx);
    if (!to) {
      int status = MO_CBITMAP_OK;
      if (!(to = mo_pb_new_page(d, s->slots[i].idx, &status))) return status;
    }
    for (size_t j = 0; j < MO_PB_PAGE_WORDS; j++) to[j] |= w[j];
  }
  if (s->added) {
    d->lo = s->lo < d->lo ? s->lo : d->lo;
    d->hi = s->hi > d->hi ? s->hi : d->hi;
    d->added += s->added;
  }
  return MO_CBITMAP_OK;
}

uint64_t mo_pbitmap_added(const void *pb) {
  return pb ? ((const mo_pbitmap_t *)pb)->added : 0;
}
