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

#ifndef MO_PBITMAP_H
#define MO_PBITMAP_H

#include <stdbool.h>
#include <stddef.h>
#include <stdint.h>

#ifdef __cplusplus
extern "C" {
#endif

// A paged bitmap: a set of integer keys in pages of 2^MO_PBITMAP_PAGE_BITS keys, with two
// thresholds set at create:
//   - the entry threshold: a page gets an entry once a hashed counter of its keys reaches
//     it; before that its keys are 8-byte keys in a flat buffer;
//   - the sparse ratio: a page with an entry holds its keys as 16-bit offsets in a
//     segment of one shared buffer, and becomes a bitmap of 2^MO_PBITMAP_PAGE_BITS bits
//     once it holds 1/sparse_ratio of the page's keys.
//   - mo_pbitmap_finish moves the flat keys of pages that got an entry into them and
//     sorts the segments; it does not sort the flat buffer.
//   - mo_pbitmap_merge_all merges finished bitmaps: pages first, then flat keys of a
//     merged page into it; the other flat keys are counted per page and pages with enough
//     keys get a segment or a bitmap; the keys left are sorted in buckets on threads.
//   - mo_pbitmap_finalize is mo_pbitmap_merge_all of one bitmap. The read functions need
//     a finalized bitmap and are then safe from concurrent readers.
#define MO_PBITMAP_PAGE_BITS 13
// Default sparse ratio (a page is a bitmap from 1/16 of its keys, where a bitmap is no
// larger than its keys' offsets) and entry threshold.
#define MO_PBITMAP_SPARSE_RATIO 16
#define MO_PBITMAP_ENTRY_KEYS 16
#define MO_PBITMAP_OK 0
#define MO_PBITMAP_OOM 2
#define MO_PBITMAP_INVALID_INPUT 3
// Returned when an allocation would exceed the byte budget of the call.
#define MO_PBITMAP_BUDGET 5

// Creates an empty bitmap in which a page is a bitmap from 1/sparse_ratio of its
// 2^MO_PBITMAP_PAGE_BITS keys and gets an entry at entry_keys keys; 0 takes the default.
// 2 <= entry_keys <= 255 and entry_keys <= 2^MO_PBITMAP_PAGE_BITS / sparse_ratio.
int mo_pbitmap_create(void **out, uint32_t sparse_ratio, uint32_t entry_keys);
void mo_pbitmap_free(void *pb);
// Adds the non-NULL keys of a fixed-width little-endian unsigned column (1, 2, 4 or 8
// bytes, zero-extended; nullmap bit i set for a NULL row) and finalizes, with no budget.
int mo_pbitmap_add_fixed(void *pb, const void *key, size_t len, size_t elemsz,
                         size_t nitem, const void *nullmap, size_t nullmaplen);
// Adds rows start..nitem-1, holding at most max_bytes in all (0: no limit). On
// MO_PBITMAP_BUDGET the rows before mo_pbitmap_next are added and mo_pbitmap_need is
// the memory the refused allocation needs in all.
int mo_pbitmap_add_fixed_from(void *pb, const void *key, size_t len, size_t elemsz,
                              size_t nitem, const void *nullmap, size_t nullmaplen,
                              size_t start, uint64_t max_bytes);
size_t mo_pbitmap_next(const void *pb);
uint64_t mo_pbitmap_need(const void *pb);
// Readies a bitmap for a merge; budget as mo_pbitmap_add_fixed_from, and repeating the
// call after MO_PBITMAP_BUDGET completes it.
int mo_pbitmap_finish(void *pb, uint64_t max_bytes);
// Merges the n bitmaps srcs into dst and makes dst readable; srcs may be changed and are
// to be freed after. Budget as mo_pbitmap_finish. With n == 0 it finalizes dst.
int mo_pbitmap_merge_all(void *dst, void *const *srcs, size_t n, uint64_t max_bytes);
int mo_pbitmap_finalize(void *pb, uint64_t max_bytes);
// Memory held.
uint64_t mo_pbitmap_bytes(const void *pb);
// Number of pages with an entry, and of keys in the flat buffer.
uint64_t mo_pbitmap_pages(const void *pb);
uint64_t mo_pbitmap_buffer_keys(const void *pb);
// Number of non-NULL keys added, duplicates included, and the smallest and largest
// key added (false when none).
uint64_t mo_pbitmap_added(const void *pb);
bool mo_pbitmap_range(const void *pb, uint64_t *min, uint64_t *max);

// Read functions of a finalized bitmap.
uint64_t mo_pbitmap_count(const void *pb);
// ORs every key into the words of a bitset whose bit i is the key base + i, for
// i < nbits; base is a multiple of 64.
int mo_pbitmap_or_words(const void *pb, uint64_t base, uint64_t nbits, uint64_t *words);
// Writes the keys in ascending order into out (cap values); returns the number
// written, or SIZE_MAX when cap is too small or allocation fails.
size_t mo_pbitmap_keys(const void *pb, uint64_t *out, size_t cap);
bool mo_pbitmap_contains(const void *pb, uint64_t key);
// result[i] = 1 when row i is present, 0 when absent or NULL.
void mo_pbitmap_test_fixed(const void *pb, const void *key, size_t len, size_t elemsz,
                           size_t nitem, const void *nullmap, size_t nullmaplen,
                           void *result);
// Calls fn on each key in ascending order until fn returns false; MO_PBITMAP_OOM when
// allocation fails before any key.
int mo_pbitmap_foreach(const void *pb, bool (*fn)(uint64_t key, void *state), void *state);
// The bytes of a finalized bitmap are the structure its reads use, at fixed places:
// [magic][cap][npages][segment offsets][bitmaps][range words][flat keys][buckets][bucket
// base][bucket shift] (10 u64), the page table (cap 16-byte slots: idx u64, offset u32,
// count u16, first word u8, kind u8: 0 empty, 1 offsets, 2 bitmap, 3 range), the sorted
// 16-bit offsets padded to 8 bytes, the bitmaps, the range words (per range page its
// word count, then its words from the first word), the flat keys in ascending order and
// the buckets' first keys (buckets + 1 u64). A slot's offset is the position of its
// first 16-bit offset, its bitmap's number, or the position of its word count; its count
// is its keys (offsets and range pages).
size_t mo_pbitmap_serialized_size(const void *pb);
// Writes the bytes of a finalized bitmap; false for one not finalized or a wrong len.
bool mo_pbitmap_serialize_into(const void *pb, uint8_t *buf, size_t len);
// Copies the bytes into one block and checks them once; the set is read where it lies,
// is read-only (add and merge refuse it), and is freed by mo_pbitmap_free.
// MO_PBITMAP_INVALID_INPUT for bytes mo_pbitmap_serialize_into does not write.
int mo_pbitmap_load(const void *data, size_t len, void **out);

// Sorts a[0..n) in place (an in-place radix sort); keys already in order are left.
void mo_pbitmap_sort_keys(uint64_t *a, size_t n);

#ifdef __cplusplus
}
#endif

#endif  // MO_PBITMAP_H
