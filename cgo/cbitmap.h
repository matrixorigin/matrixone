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

// Dense doc_id membership bitset, indexed by the doc_id VALUE (one bit per
// possible id), the integer-PK counterpart to cgo/croaring. The *_fixed entry
// points read a fixed-width integer column buffer directly in C (one cgo call
// per vector), mirroring mo_croaring_add_fixed / mo_croaring_test_fixed, so
// there is no per-row Go<->C crossing or Go-side value extraction.
//
// A dense bitset is sized to (max id + 1) bits, so it is only viable when the
// max id is bounded (see max_bits below); for sparse/large id ranges the caller
// selects its sparse exact representation.
#ifndef MO_CBITMAP_H
#define MO_CBITMAP_H

#include <stddef.h>
#include <stdint.h>
#include <stdbool.h>

#ifdef __cplusplus
extern "C" {
#endif

// Build status codes for mo_cbitmap_build_fixed. They disambiguate the reasons
// a build produces no filter so the Go caller reacts correctly: RANGE_TOO_LARGE
// -> select the sparse exact representation; OOM / INVALID_INPUT -> surface an
// error (never silently disable filtering, which would drop matching rows).
#define MO_CBITMAP_OK              0  // *out set to a valid filter (may be empty)
#define MO_CBITMAP_RANGE_TOO_LARGE 1  // value span >= max_bits
#define MO_CBITMAP_OOM             2  // allocation failed
#define MO_CBITMAP_INVALID_INPUT   3  // bad arguments (e.g. elemsz not 1/2/4/8, NULL out)

// Build a dense bitset from a fixed-width integer column read directly from the
// vector's data buffer (one cgo call).
//   key:        pointer to the fixed column data (may be NULL when nitem == 0)
//   len:        total bytes of the data buffer
//   elemsz:     bytes per element (1/2/4/8)
//   nitem:      number of rows
//   nullmap:    optional MO null bitmap (uint64 words) or NULL
//   nullmaplen: bytes of nullmap
//   max_bits:   dense-bitset size cap in bits
//   use_offset: when nonzero, base the bitset at min(values) so its size is the
//               value SPAN (max-min) rather than the max value; 0 keeps the
//               legacy value-indexed layout (base 0).
//   out:        on MO_CBITMAP_OK receives the filter handle (an empty input
//               yields a valid empty filter that matches nothing); set to NULL
//               on every non-OK status.
// Returns one of the MO_CBITMAP_* status codes above. The status — not a NULL
// return — tells the caller whether to fall back (RANGE_TOO_LARGE) or to error
// (OOM / INVALID_INPUT); the two must not be conflated.
int mo_cbitmap_build_fixed(const void *key, size_t len, size_t elemsz,
                           size_t nitem, const void *nullmap,
                           size_t nullmaplen, uint64_t max_bits,
                           int use_offset, void **out);
void mo_cbitmap_free(void *f);

// Build a globally sized bitset once, then add bounded vectors to that set.
int mo_cbitmap_create(uint64_t base, uint64_t nbits, void **out);
int mo_cbitmap_add_fixed(void *f, const void *key, size_t len, size_t elemsz,
                         size_t nitem, const void *nullmap, size_t nullmaplen);

// A cbitmap: bit i of words (bit i & 63 of words[i >> 6]) is the value base + i, for
// i < nbits. words is NULL when nbits is 0.
typedef struct {
  uint64_t base;
  uint64_t nbits;
  uint64_t *words;
} mo_cbitmap_t;

// Single membership test (value already decoded to uint64). Inline and branch-free on
// the value: val - base wraps for a value below base, so one compare checks the span,
// and an out-of-span value reads word 0 under a zero mask.
static inline bool mo_cbitmap_contain(const void *f, uint64_t val) {
  const mo_cbitmap_t *b = (const mo_cbitmap_t *)f;
  if (!b || !b->words) return false;
  const uint64_t off = val - b->base;
  const uint64_t in = off < b->nbits;
  const uint64_t at = off & (0 - in);
  return ((b->words[at >> 6] >> (at & 63)) & in) != 0;
}

// Calls fn on each key of the bitmap in ascending order until fn returns false.
void mo_cbitmap_foreach(const void *f, bool (*fn)(uint64_t key, void *state),
                        void *state);

// Test a fixed-width integer column; result[i] = 1 if present, 0 if absent/null.
void mo_cbitmap_test_fixed(void *f, const void *key, size_t len, size_t elemsz,
                           size_t nitem, const void *nullmap,
                           size_t nullmaplen, void *result);

// Serialize into a freshly malloc'd buffer ([base u64][nbits u64][bitmap
// words]); *len gets the length. Caller frees with mo_cbitmap_free_buf. Returns
// NULL on OOM.
// The format is host-endian and only exchanged between same-architecture MO
// nodes (same as the build/probe data path).
uint8_t *mo_cbitmap_serialize(void *f, size_t *len);
void mo_cbitmap_free_buf(uint8_t *buf);
size_t mo_cbitmap_serialized_size(void *f);
bool mo_cbitmap_serialize_into(void *f, uint8_t *buf, size_t len);

// Deserialize a buffer produced by mo_cbitmap_serialize; returns NULL on error.
void *mo_cbitmap_deserialize(const uint8_t *buf, size_t len);

// A paged bitmap: the integer keys added so far, in 2^16-bit pages allocated when a
// key first falls in them, so no span is needed up front. mo_pbitmap_add_fixed adds
// the non-NULL keys of a fixed-width column (zero-extended as mo_cbitmap). It returns
// MO_PBITMAP_SPARSE, keeping the keys added before it, when a new page would make the
// pages larger than 8 bytes per key added (at least MO_PBITMAP_MIN_BYTES).
#define MO_PBITMAP_SPARSE 4
#define MO_PBITMAP_PAGE_BITS 16
#define MO_PBITMAP_MIN_BYTES (1u << 20)
int mo_pbitmap_create(void **out);
void mo_pbitmap_free(void *pb);
int mo_pbitmap_add_fixed(void *pb, const void *key, size_t len, size_t elemsz,
                         size_t nitem, const void *nullmap, size_t nullmaplen);
// mo_pbitmap_add_fixed_from adds rows start..nitem-1 like mo_pbitmap_add_fixed, with at
// most max_pages pages (0: no limit). It returns MO_PBITMAP_BUDGET, keeping the keys
// added before it, when a new page would exceed max_pages; mo_pbitmap_next is then the
// first row not added (nitem when every row was added).
#define MO_PBITMAP_BUDGET 5
int mo_pbitmap_add_fixed_from(void *pb, const void *key, size_t len, size_t elemsz,
                              size_t nitem, const void *nullmap, size_t nullmaplen,
                              size_t start, uint64_t max_pages);
size_t mo_pbitmap_next(const void *pb);
// Number of pages, and the smallest and largest key added (false when none).
uint64_t mo_pbitmap_pages(const void *pb);
// Number of non-NULL keys added, duplicates included.
uint64_t mo_pbitmap_added(const void *pb);
bool mo_pbitmap_range(const void *pb, uint64_t *min, uint64_t *max);
// Number of keys set.
uint64_t mo_pbitmap_count(const void *pb);
// ORs every page into cbitmap f, whose base must be a multiple of 64 and whose span
// must hold every key.
int mo_pbitmap_or_into(const void *pb, void *f);
// Writes the keys in ascending order into out (cap values); returns the number
// written, or SIZE_MAX when cap is too small or allocation fails.
size_t mo_pbitmap_keys(const void *pb, uint64_t *out, size_t cap);
// Adds the keys, a page at a time in ascending order, to exactly one of a CRoaring
// bitmap and a sorted64 payload of capacity keys; false on failure.
bool mo_pbitmap_emit(const void *pb, void *croaring, uint64_t *sorted64, size_t capacity);
// Read-only tests, safe from concurrent readers: one key, and the non-NULL keys of a
// fixed-width column (result[i] = 1 when present, 0 when absent or NULL).
bool mo_pbitmap_contains(const void *pb, uint64_t key);
void mo_pbitmap_test_fixed(const void *pb, const void *key, size_t len, size_t elemsz,
                           size_t nitem, const void *nullmap, size_t nullmaplen,
                           void *result);
// Calls fn on each key in ascending order until fn returns false.
void mo_pbitmap_foreach(const void *pb, bool (*fn)(uint64_t key, void *state), void *state);
// [npages u64] then, in ascending page order, [idx u64][2^MO_PBITMAP_PAGE_BITS bits].
// Size of the serialized pages, and the serialization written into buf of exactly that
// size (false when len differs or allocation fails).
size_t mo_pbitmap_serialized_size(const void *pb);
bool mo_pbitmap_serialize_into(const void *pb, uint8_t *buf, size_t len);
int mo_pbitmap_deserialize(const void *data, size_t len, void **out);
// ORs every page of src into dst, allocating the pages dst lacks.
int mo_pbitmap_merge(void *dst, const void *src);

#ifdef __cplusplus
}
#endif

#endif  // MO_CBITMAP_H
