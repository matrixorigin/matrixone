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

#ifndef _BLOCKBLOOM_H_
#define _BLOCKBLOOM_H_

#include <stdint.h>
#include <stddef.h>

/*
 * Split-block bloom filter over fixed-width integer keys, for use within one
 * process: it has no serialized form.
 *
 * The bitmap is an array of 256-bit blocks of eight 32-bit words. A key selects
 * one block and sets one bit in each of its words, so a probe reads a single
 * 32-byte block, in one cache line.
 *
 * Keys are hashed by value after widening to 64 bits (sign-extending 1, 2 and
 * 4 byte keys), so build and probe must use the same key type.
 *
 * The block count is a power of two and a key's block is the low bits of its
 * hash, so OR-ing blocks i + j*n into block i gives exactly the filter that
 * would have been built with n blocks (blockbloom_fold).
 */
typedef struct {
    uint64_t nblocks;
    uint32_t *words;
} blockbloom_t;

#define BLOCKBLOOM_BLOCK_BYTES 32
#define BLOCKBLOOM_HEADER_BYTES 64

/*
 * Allocates a zeroed filter of nblocks blocks, a nonzero power of two.
 * The allocation is BLOCKBLOOM_HEADER_BYTES + nblocks * BLOCKBLOOM_BLOCK_BYTES.
 * Returns NULL on an invalid block count or allocation failure.
 */
blockbloom_t *blockbloom_init(uint64_t nblocks);

void blockbloom_free(blockbloom_t *bf);

/*
 * Adds nitem keys of elemsz bytes (1, 2, 4 or 8). Row i is skipped when bit i
 * of nulls is set; nulls may be NULL, and holds nullwords 64-bit words.
 * Returns 0, or -1 for an unsupported elemsz.
 */
int blockbloom_add_fixed(blockbloom_t *bf, const uint8_t *keys, size_t elemsz, size_t nitem,
                         const uint64_t *nulls, size_t nullwords);

/*
 * Tests nitem keys, writing 1 (maybe present) or 0 (absent) to result[i].
 * NULL rows, as in blockbloom_add_fixed, get 0.
 * Returns 0, or -1 for an unsupported elemsz.
 */
int blockbloom_test_fixed(const blockbloom_t *bf, const uint8_t *keys, size_t elemsz, size_t nitem,
                          const uint64_t *nulls, size_t nullwords, uint8_t *result);

/*
 * Folds the filter to nblocks blocks, a nonzero power of two no larger than
 * the current count. The allocation is kept; only the first nblocks blocks
 * are used afterwards. Returns 0, or -1 for an invalid block count.
 */
int blockbloom_fold(blockbloom_t *bf, uint64_t nblocks);

#endif /* _BLOCKBLOOM_H_ */
