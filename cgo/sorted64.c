// Copyright 2026 Matrix Origin
//
// Licensed under the Apache License, Version 2.0 (the "License");
// you may not use this file except in compliance with the License.
// You may obtain a copy of the License at
//
//     http://www.apache.org/licenses/LICENSE-2.0
//
// Unless required by applicable law or agreed to in writing, software
// distributed under the License is distributed on an "AS IS" BASIS,
// WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
// See the License for the specific language governing permissions and
// limitations under the License.

#include "sorted64.h"
#include "bitmap.h"

#include <stdlib.h>
#include <string.h>

static inline uint64_t mo_sorted64_decode_le(const uint8_t *p, size_t len) {
  uint64_t value = 0;
  for (size_t i = 0; i < len && i < sizeof(value); i++) {
    value |= ((uint64_t)p[i]) << (8 * i);
  }
  return value;
}

bool mo_sorted64_contains(const void *filter, uint64_t key) {
  if (!filter) return false;
  const uint8_t *data = (const uint8_t *)filter;
  uint64_t count64 = mo_sorted64_decode_le(data, sizeof(uint64_t));
  if (count64 > SIZE_MAX) return false;
  size_t lo = 0;
  size_t hi = (size_t)count64;
  while (lo < hi) {
    size_t mid = lo + (hi - lo) / 2;
    uint64_t value = mo_sorted64_decode_le(
        data + sizeof(uint64_t) * (mid + 1), sizeof(uint64_t));
    if (value < key) {
      lo = mid + 1;
    } else {
      hi = mid;
    }
  }
  if (lo >= (size_t)count64) return false;
  uint64_t value = mo_sorted64_decode_le(
      data + sizeof(uint64_t) * (lo + 1), sizeof(uint64_t));
  return value == key;
}

void mo_sorted64_test_fixed(const void *filter, const void *key, size_t len,
                            size_t elemsz, size_t nitem, const void *nullmap,
                            size_t nullmaplen, void *result) {
  (void)nullmaplen;
  const uint8_t *data = (const uint8_t *)key;
  uint8_t *out = (uint8_t *)result;
  for (size_t i = 0, offset = 0; i < nitem; i++, offset += elemsz) {
    if (!filter || offset >= len ||
        (nullmap && bitmap_test((uint64_t *)nullmap, i))) {
      out[i] = 0;
      continue;
    }
    uint64_t value = mo_sorted64_decode_le(data + offset, elemsz);
    out[i] = mo_sorted64_contains(filter, value) ? 1 : 0;
  }
}

// mo_sorted64_radix sorts a[0..n) in place: a most-significant-byte radix sort from the
// byte at shift down, insertion sort below 64 values.
static void mo_sorted64_radix(uint64_t *a, size_t n, int shift) {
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
  for (int d = 0; d < 256; d++) {
    if (count[d] > 1) mo_sorted64_radix(a + end[d] - count[d], count[d], shift - 8);
  }
}

// mo_sorted64_sort sorts a[0..n) in place; keys already in order are left as they are.
static void mo_sorted64_sort(uint64_t *a, size_t n) {
  for (size_t i = 1; i < n; i++) {
    if (a[i - 1] > a[i]) {
      mo_sorted64_radix(a, n, 56);
      return;
    }
  }
}

uint64_t *mo_sorted64_create(size_t capacity) {
  if (capacity > SIZE_MAX / sizeof(uint64_t) - 1) return NULL;
  uint64_t *payload = malloc((capacity + 1) * sizeof(uint64_t));
  if (payload) payload[0] = 0;
  return payload;
}

bool mo_sorted64_add_fixed(uint64_t *payload, size_t capacity,
                           const void *key, size_t len, size_t elemsz,
                           size_t nitem, const void *nullmap, size_t nullmaplen) {
  if (!payload || (elemsz != 1 && elemsz != 2 && elemsz != 4 && elemsz != 8) ||
      nitem > len / elemsz || (nitem && !key) || payload[0] > capacity ||
      nitem > capacity - payload[0] ||
      (nullmap && nitem && (nitem - 1) / 8 >= nullmaplen)) return false;
  const uint8_t *data = key;
  size_t count = payload[0];
  for (size_t i = 0; i < nitem; i++) {
    if (nullmap && bitmap_test((uint64_t *)nullmap, i)) continue;
    payload[1 + count++] = mo_sorted64_decode_le(data + i * elemsz, elemsz);
  }
  payload[0] = count;
  return true;
}

void mo_sorted64_finalize(uint64_t *payload) {
  if (!payload) return;
  uint64_t *values = payload + 1;
  size_t count = payload[0], unique = 0;
  mo_sorted64_sort(values, count);
  for (size_t i = 0; i < count; i++) {
    if (unique == 0 || values[unique - 1] != values[i]) values[unique++] = values[i];
  }
  payload[0] = unique;
}

uint64_t *mo_sorted64_build_fixed(const void *key, size_t len, size_t elemsz,
                                  size_t nitem, const void *nullmap,
                                  size_t nullmaplen) {
  (void)nullmaplen;
  if (elemsz != 1 && elemsz != 2 && elemsz != 4 && elemsz != 8) return NULL;
  if (nitem > (SIZE_MAX / sizeof(uint64_t)) - 1) return NULL;
  uint64_t *payload = (uint64_t *)malloc(sizeof(uint64_t) * (nitem + 1));
  if (!payload) return NULL;
  const uint8_t *data = (const uint8_t *)key;
  uint64_t *values = payload + 1;
  size_t n = 0;
  for (size_t i = 0, offset = 0; i < nitem; i++, offset += elemsz) {
    if (offset + elemsz > len || (nullmap && bitmap_test((uint64_t *)nullmap, i))) continue;
    values[n++] = mo_sorted64_decode_le(data + offset, elemsz);
  }
  mo_sorted64_sort(values, n);
  size_t unique = 0;
  for (size_t i = 0; i < n; i++) {
    if (unique == 0 || values[unique - 1] != values[i]) values[unique++] = values[i];
  }
  payload[0] = unique;
  return payload;
}

void mo_sorted64_free(uint64_t *payload) { free(payload); }


void mo_sorted64_foreach(const void *filter,
                         bool (*fn)(uint64_t key, void *state), void *state) {
  if (!filter || !fn) return;
  const uint8_t *data = (const uint8_t *)filter;
  uint64_t count = mo_sorted64_decode_le(data, sizeof(uint64_t));
  for (uint64_t i = 0; i < count; i++) {
    uint64_t value = mo_sorted64_decode_le(data + sizeof(uint64_t) * (i + 1),
                                           sizeof(uint64_t));
    if (!fn(value, state)) return;
  }
}
