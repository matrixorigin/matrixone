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

#include "blockbloom.h"
#include <stdlib.h>
#include <string.h>

/* Odd multipliers that pick a bit in each word (as in Parquet's split-block filter). */
static const uint32_t blockbloom_salt[8] = {
    0x47b6137bU, 0x44974d91U, 0x8824ad5bU, 0xa2b7289dU,
    0x705495c7U, 0x2df1424bU, 0x9efc4947U, 0x5c6bfb31U,
};

/* murmur3's 64-bit finalizer: a bijection that spreads dense integer keys. */
static inline uint64_t blockbloom_hash(uint64_t x) {
    x ^= x >> 33;
    x *= 0xff51afd7ed558ccdULL;
    x ^= x >> 33;
    x *= 0xc4ceb9fe1a85ec53ULL;
    x ^= x >> 33;
    return x;
}

static inline uint64_t blockbloom_key(const uint8_t *p, size_t elemsz) {
    switch (elemsz) {
    case 1: { int8_t v; memcpy(&v, p, 1); return (uint64_t)(int64_t)v; }
    case 2: { int16_t v; memcpy(&v, p, 2); return (uint64_t)(int64_t)v; }
    case 4: { int32_t v; memcpy(&v, p, 4); return (uint64_t)(int64_t)v; }
    default: { uint64_t v; memcpy(&v, p, 8); return v; }
    }
}

static inline uint32_t *blockbloom_block(uint32_t *words, uint64_t mask, uint64_t h) {
    return words + ((h >> 32) & mask) * 8;
}

static inline void blockbloom_insert(uint32_t *block, uint32_t h) {
    for (int j = 0; j < 8; j++) {
        block[j] |= 1U << ((h * blockbloom_salt[j]) >> 27);
    }
}

static inline uint8_t blockbloom_contains(const uint32_t *block, uint32_t h) {
    uint32_t missing = 0;
    for (int j = 0; j < 8; j++) {
        missing |= ~block[j] & (1U << ((h * blockbloom_salt[j]) >> 27));
    }
    return missing == 0;
}

static inline int blockbloom_is_null(const uint64_t *nulls, size_t nullwords, size_t i) {
    return nulls && i / 64 < nullwords && (nulls[i / 64] >> (i % 64)) & 1;
}

blockbloom_t *blockbloom_init(uint64_t nblocks) {
    if (nblocks == 0 || (nblocks & (nblocks - 1)) != 0 ||
        nblocks > (SIZE_MAX - BLOCKBLOOM_HEADER_BYTES - 63) / BLOCKBLOOM_BLOCK_BYTES) {
        return NULL;
    }
    /* aligned_alloc needs a size that is a multiple of the alignment. */
    size_t bytes = BLOCKBLOOM_HEADER_BYTES + nblocks * BLOCKBLOOM_BLOCK_BYTES;
    bytes = (bytes + 63) & ~(size_t)63;
    blockbloom_t *bf = (blockbloom_t *)aligned_alloc(64, bytes);
    if (!bf) {
        return NULL;
    }
    memset(bf, 0, bytes);
    bf->nblocks = nblocks;
    bf->words = (uint32_t *)((uint8_t *)bf + BLOCKBLOOM_HEADER_BYTES);
    return bf;
}

void blockbloom_free(blockbloom_t *bf) {
    free(bf);
}

static inline __attribute__((always_inline)) void
blockbloom_add_impl(blockbloom_t *bf, const uint8_t *keys, size_t elemsz, size_t nitem,
                    const uint64_t *nulls, size_t nullwords) {
    const uint64_t mask = bf->nblocks - 1;
    for (size_t i = 0; i < nitem; i++) {
        if (blockbloom_is_null(nulls, nullwords, i)) {
            continue;
        }
        uint64_t h = blockbloom_hash(blockbloom_key(keys + i * elemsz, elemsz));
        blockbloom_insert(blockbloom_block(bf->words, mask, h), (uint32_t)h);
    }
}

int blockbloom_add_fixed(blockbloom_t *bf, const uint8_t *keys, size_t elemsz, size_t nitem,
                         const uint64_t *nulls, size_t nullwords) {
    switch (elemsz) {
    case 1: blockbloom_add_impl(bf, keys, 1, nitem, nulls, nullwords); return 0;
    case 2: blockbloom_add_impl(bf, keys, 2, nitem, nulls, nullwords); return 0;
    case 4: blockbloom_add_impl(bf, keys, 4, nitem, nulls, nullwords); return 0;
    case 8: blockbloom_add_impl(bf, keys, 8, nitem, nulls, nullwords); return 0;
    default: return -1;
    }
}

static inline __attribute__((always_inline)) void
blockbloom_test_impl(const blockbloom_t *bf, const uint8_t *keys, size_t elemsz, size_t nitem,
                     uint8_t *result) {
    /* Iterations are independent, so the core overlaps their block loads
     * without explicit prefetching (measured no faster). A key equal to the
     * previous one reuses its answer: probe columns are often clustered or
     * sorted (a primary-key prefix such as TPC-H l_orderkey), where this halves
     * the cost; on keys without runs the extra compare costs about 2%. */
    if (nitem == 0) {
        return;
    }
    uint32_t *words = bf->words;
    const uint64_t mask = bf->nblocks - 1;
    uint64_t prev = blockbloom_key(keys, elemsz);
    uint64_t h = blockbloom_hash(prev);
    uint8_t found = blockbloom_contains(blockbloom_block(words, mask, h), (uint32_t)h);
    result[0] = found;
    for (size_t i = 1; i < nitem; i++) {
        uint64_t key = blockbloom_key(keys + i * elemsz, elemsz);
        if (key != prev) {
            prev = key;
            h = blockbloom_hash(key);
            found = blockbloom_contains(blockbloom_block(words, mask, h), (uint32_t)h);
        }
        result[i] = found;
    }
}

int blockbloom_test_fixed(const blockbloom_t *bf, const uint8_t *keys, size_t elemsz, size_t nitem,
                          const uint64_t *nulls, size_t nullwords, uint8_t *result) {
    switch (elemsz) {
    case 1: blockbloom_test_impl(bf, keys, 1, nitem, result); break;
    case 2: blockbloom_test_impl(bf, keys, 2, nitem, result); break;
    case 4: blockbloom_test_impl(bf, keys, 4, nitem, result); break;
    case 8: blockbloom_test_impl(bf, keys, 8, nitem, result); break;
    default: return -1;
    }
    if (nulls) {
        size_t words = (nitem + 63) / 64;
        if (words > nullwords) {
            words = nullwords;
        }
        for (size_t w = 0; w < words; w++) {
            for (uint64_t bits = nulls[w]; bits != 0; bits &= bits - 1) {
                size_t i = w * 64 + (size_t)__builtin_ctzll(bits);
                if (i < nitem) {
                    result[i] = 0;
                }
            }
        }
    }
    return 0;
}

int blockbloom_fold(blockbloom_t *bf, uint64_t nblocks) {
    if (nblocks == 0 || (nblocks & (nblocks - 1)) != 0 || nblocks > bf->nblocks) {
        return -1;
    }
    const size_t n = nblocks * 8;
    for (size_t from = n; from < bf->nblocks * 8; from += n) {
        for (size_t i = 0; i < n; i++) {
            bf->words[i] |= bf->words[from + i];
        }
    }
    bf->nblocks = nblocks;
    return 0;
}
