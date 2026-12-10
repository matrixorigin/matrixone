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

#include <stdio.h>
#include <stdlib.h>
#include <stdint.h>
#include <string.h>
#include <sys/mman.h>
#include <unistd.h>
#include "../pbitmap.h"

#define CHECK(cond, msg) if (!(cond)) { printf("Error: %s (line %d)\n", msg, __LINE__); exit(1); }

static uint64_t rnd_state = 88172645463325252ULL;
static uint64_t rnd(void) {
    rnd_state ^= rnd_state << 13;
    rnd_state ^= rnd_state >> 7;
    rnd_state ^= rnd_state << 17;
    return rnd_state;
}

static int cmp_u64(const void *a, const void *b) {
    uint64_t x = *(const uint64_t *)a, y = *(const uint64_t *)b;
    return (x > y) - (x < y);
}

// distinct sorts and deduplicates k[0..n) and returns the distinct count.
static size_t distinct(uint64_t *k, size_t n) {
    qsort(k, n, 8, cmp_u64);
    size_t u = 0;
    for (size_t i = 0; i < n; i++)
        if (u == 0 || k[u - 1] != k[i]) k[u++] = k[i];
    return u;
}

// check compares a finalized bitmap with the distinct keys want[0..n).
static void check(void *pb, const uint64_t *want, size_t n, const char *msg) {
    CHECK(mo_pbitmap_count(pb) == n, msg);
    uint64_t lo, hi;
    CHECK(mo_pbitmap_range(pb, &lo, &hi) == (n > 0), msg);
    if (n) CHECK(lo == want[0] && hi == want[n - 1], "range is the smallest and largest key");
    uint64_t *got = malloc((n + 1) * 8);
    CHECK(mo_pbitmap_keys(pb, got, n) == n, msg);
    CHECK(n == 0 || memcmp(got, want, n * 8) == 0, msg);
    if (n) CHECK(mo_pbitmap_keys(pb, got, n - 1) == SIZE_MAX, msg);
    for (size_t i = 0; i < n; i++) {
        CHECK(mo_pbitmap_contains(pb, want[i]), msg);
        if (want[i] + 1 != (i + 1 < n ? want[i + 1] : 0)) CHECK(!mo_pbitmap_contains(pb, want[i] + 1), msg);
    }
    uint8_t *res = malloc(n + 1);
    mo_pbitmap_test_fixed(pb, want, n * 8, 8, n, NULL, 0, res);
    for (size_t i = 0; i < n; i++) CHECK(res[i] == 1, msg);
    size_t sz = mo_pbitmap_serialized_size(pb);
    uint8_t *buf = malloc(sz);
    CHECK(mo_pbitmap_serialize_into(pb, buf, sz), msg);
    void *back = NULL;
    CHECK(mo_pbitmap_deserialize(buf, sz, &back) == MO_PBITMAP_OK, msg);
    CHECK(mo_pbitmap_count(back) == n && mo_pbitmap_keys(back, got, n) == n, msg);
    CHECK(n == 0 || memcmp(got, want, n * 8) == 0, msg);
    mo_pbitmap_free(back);
    free(buf);
    free(res);
    free(got);
}

// build adds keys in batches of rows with an unlimited budget and finalizes.
static void *build(const uint64_t *k, size_t n, size_t rows) {
    void *pb = NULL;
    CHECK(mo_pbitmap_create(&pb, 0, 0) == MO_PBITMAP_OK, "create");
    for (size_t i = 0; i < n; i += rows) {
        size_t m = n - i < rows ? n - i : rows;
        CHECK(mo_pbitmap_add_fixed_from(pb, k + i, m * 8, 8, m, NULL, 0, 0, 0) == MO_PBITMAP_OK, "add");
    }
    CHECK(mo_pbitmap_finalize(pb, 0) == MO_PBITMAP_OK, "finalize");
    return pb;
}

// Dense, lone, mixed and duplicated keys give the same keys back; dense pages become
// bitmaps and lone keys stay in the buffer. Shape 5 adds pages of 4 keys in pairs, each
// page coming back 255 pairs later, so the key 511 rows ahead is in the same page.
void test_shapes(void) {
    printf("Testing key shapes...\n");
    const size_t n = 300000;
    uint64_t *k = malloc(n * 8), *want = malloc(n * 8);
    for (int shape = 0; shape < 6; shape++) {
        for (size_t i = 0; i < n; i++) {
            switch (shape) {
            case 0: k[i] = i; break;                                  // dense
            case 1: k[i] = (uint64_t)i << 20; break;                  // lone
            case 2: k[i] = i % 2 ? i : rnd(); break;                   // mixed
            case 3: k[i] = rnd() % 5000; break;                        // duplicates
            case 4: k[i] = (rnd() % 64) << 16 | (rnd() % 1500); break; // pages around the threshold
            default: {                                                    // interleaved pairs
                const size_t pair = i / 2, round = pair / 510, rep = pair % 510 / 255;
                k[i] = (round * 255 + pair % 255) << 13 | (rep * 2 + i % 2);
            }
            }
        }
        memcpy(want, k, n * 8);
        size_t u = distinct(want, n);
        void *pb = build(k, n, 8192);
        check(pb, want, u, "shape");
        if (shape == 0) CHECK(mo_pbitmap_buffer_keys(pb) == 0 && mo_pbitmap_bytes(pb) < u, "dense is bitmaps");
        if (shape == 1) CHECK(mo_pbitmap_pages(pb) == 0 && mo_pbitmap_bytes(pb) <= u * 8 + 64 * 1024, "lone keys are 8 bytes");
        CHECK(mo_pbitmap_bytes(pb) <= u * 8 + 64 * 1024, "at most 8 bytes per key");
        mo_pbitmap_free(pb);
    }
    free(k);
    free(want);
}

// Narrow keys and NULL rows: NULL rows are not added.
void test_widths_and_nulls(void) {
    printf("Testing widths and nulls...\n");
    uint32_t k[200];
    uint64_t nulls[4] = {0};
    for (int i = 0; i < 200; i++) k[i] = (uint32_t)(i * 7);
    nulls[0] = 1ULL << 3;
    nulls[2] = 1ULL << 1;  // row 129
    void *pb = NULL;
    CHECK(mo_pbitmap_create(&pb, 0, 0) == MO_PBITMAP_OK, "create");
    CHECK(mo_pbitmap_add_fixed(pb, k, sizeof(k), 4, 200, nulls, sizeof(nulls)) == MO_PBITMAP_OK, "add");
    CHECK(mo_pbitmap_count(pb) == 198, "two NULL rows");
    CHECK(!mo_pbitmap_contains(pb, 21) && !mo_pbitmap_contains(pb, 129 * 7) && mo_pbitmap_contains(pb, 14), "nulls");
    CHECK(mo_pbitmap_added(pb) == 198, "added");
    uint8_t res[200];
    mo_pbitmap_test_fixed(pb, k, sizeof(k), 4, 200, nulls, sizeof(nulls), res);
    for (int i = 0; i < 200; i++) CHECK(res[i] == (i != 3 && i != 129), "test_fixed");
    CHECK(mo_pbitmap_add_fixed(pb, k, sizeof(k), 3, 1, NULL, 0) == MO_PBITMAP_INVALID_INPUT, "elemsz");
    mo_pbitmap_free(pb);
}

// A budget stop keeps the rows before it; resuming with the memory it asks for adds
// every key, and the memory never exceeds the budget given.
static void budget_case(int dense) {
    printf("Testing budget (%s keys)...\n", dense ? "dense" : "mixed");
    const size_t n = 200000;
    uint64_t *k = malloc(n * 8), *want = malloc(n * 8);
    for (size_t i = 0; i < n; i++) k[i] = dense ? i * 3 : i % 3 ? i : rnd() >> 8;
    memcpy(want, k, n * 8);
    size_t u = distinct(want, n);
    void *pb = NULL;
    CHECK(mo_pbitmap_create(&pb, 0, 0) == MO_PBITMAP_OK, "create");
    int stops = 0;
    for (size_t i = 0; i < n; i += 8192) {
        size_t m = n - i < 8192 ? n - i : 8192, next = 0;
        uint64_t budget = mo_pbitmap_bytes(pb) + 4096;
        for (;;) {
            int s = mo_pbitmap_add_fixed_from(pb, k + i, m * 8, 8, m, NULL, 0, next, budget);
            CHECK(mo_pbitmap_bytes(pb) <= budget, "within budget");
            if (s == MO_PBITMAP_OK) break;
            CHECK(s == MO_PBITMAP_BUDGET, "budget status");
            CHECK(mo_pbitmap_need(pb) > budget, "need above budget");
            next = mo_pbitmap_next(pb);
            budget = mo_pbitmap_need(pb);
            stops++;
        }
    }
    CHECK(stops > 0, "stopped at least once");
    uint64_t budget = mo_pbitmap_bytes(pb);
    int s;
    while ((s = mo_pbitmap_finalize(pb, budget)) == MO_PBITMAP_BUDGET) budget = mo_pbitmap_need(pb);
    CHECK(s == MO_PBITMAP_OK, "finalize");
    check(pb, want, u, "budget");
    mo_pbitmap_free(pb);
    free(k);
    free(want);
}

void test_budget(void) {
    budget_case(0);
    budget_case(1);
}

// Merging finished bitmaps of interleaved batches equals one bitmap of all keys; a merge
// refused for memory asks for more and completes when repeated with it.
void test_merge(void) {
    printf("Testing merge...\n");
    const size_t n = 400000;
    uint64_t *k = malloc(n * 8), *want = malloc(n * 8);
    for (size_t i = 0; i < n; i++) k[i] = i % 5 ? i * 3 : rnd() >> 4;
    memcpy(want, k, n * 8);
    size_t u = distinct(want, n);
    void *parts[4];
    for (int p = 0; p < 4; p++) {
        CHECK(mo_pbitmap_create(&parts[p], 0, 0) == MO_PBITMAP_OK, "create");
        for (size_t i = (size_t)p * 8192; i < n; i += 4 * 8192) {
            size_t m = n - i < 8192 ? n - i : 8192;
            CHECK(mo_pbitmap_add_fixed_from(parts[p], k + i, m * 8, 8, m, NULL, 0, 0, 0) == MO_PBITMAP_OK, "add");
        }
    }
    for (int p = 0; p < 4; p++) CHECK(mo_pbitmap_finish(parts[p], 0) == MO_PBITMAP_OK, "finish part");
    uint64_t budget = mo_pbitmap_bytes(parts[0]) + 1;
    int s = mo_pbitmap_merge_all(parts[0], parts + 1, 3, budget);
    CHECK(s == MO_PBITMAP_BUDGET && mo_pbitmap_need(parts[0]) > budget, "refused");
    while (s == MO_PBITMAP_BUDGET) {
        budget = mo_pbitmap_need(parts[0]);
        s = mo_pbitmap_merge_all(parts[0], parts + 1, 3, budget);
        CHECK(mo_pbitmap_bytes(parts[0]) <= budget, "within budget");
    }
    CHECK(s == MO_PBITMAP_OK, "merge all");
    for (int p = 1; p < 4; p++) mo_pbitmap_free(parts[p]);
    check(parts[0], want, u, "merge");
    mo_pbitmap_free(parts[0]);
    free(k);
    free(want);
}

// A merge that promotes flat keys charges its page counters while they are live: a
// refusal then asks for them on top of the new page's slot table (64 slots, 16 bytes each).
void test_merge_counts_counters(void) {
    printf("Testing merge budget with counters...\n");
    void *d = NULL, *s = NULL;
    uint64_t a[10], b[10];
    for (int i = 0; i < 10; i++) {
        a[i] = (uint64_t)i * 2;
        b[i] = (uint64_t)i * 2 + 1;
    }
    CHECK(mo_pbitmap_create(&d, 0, 0) == MO_PBITMAP_OK && mo_pbitmap_create(&s, 0, 0) == MO_PBITMAP_OK, "create");
    CHECK(mo_pbitmap_add_fixed_from(d, a, sizeof(a), 8, 10, NULL, 0, 0, 0) == MO_PBITMAP_OK, "add");
    CHECK(mo_pbitmap_add_fixed_from(s, b, sizeof(b), 8, 10, NULL, 0, 0, 0) == MO_PBITMAP_OK, "add");
    CHECK(mo_pbitmap_finish(d, 0) == MO_PBITMAP_OK && mo_pbitmap_finish(s, 0) == MO_PBITMAP_OK, "finish");
    CHECK(mo_pbitmap_pages(d) == 0 && mo_pbitmap_pages(s) == 0, "flat keys only");
    // 20 keys: 32 counters of 2 bytes
    uint64_t budget = mo_pbitmap_bytes(d) + 32 * 2;
    CHECK(mo_pbitmap_merge_all(d, &s, 1, budget) == MO_PBITMAP_BUDGET, "refused");
    CHECK(mo_pbitmap_need(d) >= budget + 64 * 16, "need includes the counters");
    int st;
    while ((st = mo_pbitmap_merge_all(d, &s, 1, budget)) == MO_PBITMAP_BUDGET) budget = mo_pbitmap_need(d);
    CHECK(st == MO_PBITMAP_OK && mo_pbitmap_pages(d) == 1 && mo_pbitmap_count(d) == 20, "merged into one page");
    mo_pbitmap_free(s);
    mo_pbitmap_free(d);
}

// Corrupt serializations are rejected.
void test_deserialize_rejects(void) {
    printf("Testing deserialize validation...\n");
    uint64_t k[] = {5, 1 << 20, 3 << 20};
    void *pb = NULL, *back = NULL;
    CHECK(mo_pbitmap_create(&pb, 0, 0) == MO_PBITMAP_OK, "create");
    CHECK(mo_pbitmap_add_fixed(pb, k, sizeof(k), 8, 3, NULL, 0) == MO_PBITMAP_OK, "add");
    size_t sz = mo_pbitmap_serialized_size(pb);
    uint8_t *buf = malloc(sz);
    CHECK(mo_pbitmap_serialize_into(pb, buf, sz), "serialize");
    CHECK(mo_pbitmap_deserialize(buf, sz - 1, &back) == MO_PBITMAP_INVALID_INPUT, "short");
    uint64_t swap;
    memcpy(&swap, buf + 16, 8);
    memcpy(buf + 16, buf + 24, 8);
    memcpy(buf + 24, &swap, 8);
    CHECK(mo_pbitmap_deserialize(buf, sz, &back) == MO_PBITMAP_INVALID_INPUT, "unsorted keys");
    uint64_t huge[2] = {UINT64_MAX, 0};
    CHECK(mo_pbitmap_deserialize(huge, sizeof(huge), &back) == MO_PBITMAP_INVALID_INPUT, "page count");
    free(buf);
    mo_pbitmap_free(pb);
}

// The thresholds set at create decide a page's form: a bitmap from 1/sparse_ratio of its
// keys, a segment from entry_keys keys, flat keys below; invalid thresholds are rejected,
// and a segment above the default sparse ratio survives serialization.
void test_thresholds(void) {
    printf("Testing thresholds...\n");
    void *pb = NULL;
    const uint32_t span = 1u << MO_PBITMAP_PAGE_BITS;
    CHECK(mo_pbitmap_create(&pb, span / 8, 0) == MO_PBITMAP_INVALID_INPUT, "bitmap below the entry threshold");
    CHECK(mo_pbitmap_create(&pb, 0, 1) == MO_PBITMAP_INVALID_INPUT, "entry 1");
    CHECK(mo_pbitmap_create(&pb, 0, 256) == MO_PBITMAP_INVALID_INPUT, "entry 256");
    CHECK(mo_pbitmap_create(&pb, span + 1, 2) == MO_PBITMAP_INVALID_INPUT, "ratio above a page");
    CHECK(mo_pbitmap_create(&pb, span / 2, 2) == MO_PBITMAP_OK, "a bitmap from 2 keys");
    mo_pbitmap_free(pb);
    CHECK(mo_pbitmap_create(&pb, 1, 0) == MO_PBITMAP_OK, "a bitmap from a full page");
    mo_pbitmap_free(pb);
    CHECK(mo_pbitmap_create(NULL, 0, 0) == MO_PBITMAP_INVALID_INPUT, "no out");
    const uint64_t page = 1ULL << MO_PBITMAP_PAGE_BITS;
    uint64_t k[200], want[200];
    size_t n = 0;
    for (int i = 0; i < 70; i++) k[n++] = 3 * page + (uint64_t)i * 7;   // bitmap page
    for (int i = 0; i < 10; i++) k[n++] = 9 * page + (uint64_t)i * 5;   // segment page
    for (int i = 0; i < 2; i++) k[n++] = 20 * page + (uint64_t)i;       // flat keys
    for (int mode = 0; mode < 2; mode++) {  // in order, then one key per batch
        CHECK(mo_pbitmap_create(&pb, span / 64, 4) == MO_PBITMAP_OK, "create");
        if (mode == 0) {
            CHECK(mo_pbitmap_add_fixed(pb, k, n * 8, 8, n, NULL, 0) == MO_PBITMAP_OK, "add");
        } else {
            for (size_t i = 0; i < n; i++)
                CHECK(mo_pbitmap_add_fixed_from(pb, k + i, 8, 8, 1, NULL, 0, 0, 0) == MO_PBITMAP_OK, "add one");
            CHECK(mo_pbitmap_finalize(pb, 0) == MO_PBITMAP_OK, "finalize");
        }
        CHECK(mo_pbitmap_pages(pb) == 2 && mo_pbitmap_buffer_keys(pb) == 2, "a bitmap, a segment and 2 flat keys");
        // header, a bitmap page (header and 1 KB), a 10-offset segment page (header and 24
        // bytes) and 2 flat keys
        CHECK(mo_pbitmap_serialized_size(pb) == 16 + (16 + page / 8) + (16 + 24) + 2 * 8, "a bitmap and a segment");
        memcpy(want, k, n * 8);
        check(pb, want, distinct(want, n), "thresholds");
        mo_pbitmap_free(pb);
    }
    uint64_t big[1000];
    for (int i = 0; i < 1000; i++) big[i] = 5 * page + (uint64_t)i * 3;
    CHECK(mo_pbitmap_create(&pb, span / 2048, 0) == MO_PBITMAP_OK, "create");
    CHECK(mo_pbitmap_add_fixed(pb, big, sizeof(big), 8, 1000, NULL, 0) == MO_PBITMAP_OK, "add");
    CHECK(mo_pbitmap_pages(pb) == 1 && mo_pbitmap_serialized_size(pb) == 16 + 16 + 2000, "a 1000-key segment");
    check(pb, big, 1000, "large segment");
    mo_pbitmap_free(pb);
}

// Regressions: a NULL map read within the length given, distinct keys deciding the
// bitmap form, a merged page taking the destination's threshold, and or_words writing
// only the bits requested.
void test_regressions(void) {
    printf("Testing regressions...\n");
    // a 1-byte NULL map ending at a page that cannot be read
    const long psz = sysconf(_SC_PAGESIZE);
    unsigned char *mem = mmap(NULL, (size_t)psz * 2, PROT_READ | PROT_WRITE, MAP_PRIVATE | MAP_ANON, -1, 0);
    CHECK(mem != MAP_FAILED && mprotect(mem + psz, (size_t)psz, PROT_NONE) == 0, "guard page");
    unsigned char *nulls = mem + psz - 1;
    *nulls = 0;
    void *pb = NULL;
    const uint64_t one = 42;
    CHECK(mo_pbitmap_create(&pb, 0, 0) == MO_PBITMAP_OK, "create");
    CHECK(mo_pbitmap_add_fixed(pb, &one, 8, 8, 1, nulls, 1) == MO_PBITMAP_OK && mo_pbitmap_contains(pb, 42), "1-byte NULL map");
    mo_pbitmap_free(pb);
    munmap(mem, (size_t)psz * 2);

    // the same 300 keys twice stay offsets; 300 and 212 other keys become a bitmap
    for (int repeated = 0; repeated < 2; repeated++) {
        uint64_t k[600], want[512];
        const size_t n = repeated ? 600 : 512, distinct_keys = repeated ? 300 : 512;
        for (size_t i = 0; i < n; i++) k[i] = repeated && i >= 300 ? i - 300 : i;
        CHECK(mo_pbitmap_create(&pb, 0, 0) == MO_PBITMAP_OK, "create");
        CHECK(mo_pbitmap_add_fixed_from(pb, k, 300 * 8, 8, 300, NULL, 0, 0, 0) == MO_PBITMAP_OK, "first run");
        CHECK(mo_pbitmap_add_fixed_from(pb, k + 300, (n - 300) * 8, 8, n - 300, NULL, 0, 0, 0) == MO_PBITMAP_OK, "second run");
        CHECK(mo_pbitmap_finalize(pb, 0) == MO_PBITMAP_OK, "finalize");
        CHECK(mo_pbitmap_serialized_size(pb) == (repeated ? 16u + 16 + 600 : 16u + 16 + 1024), "page form by distinct keys");
        for (size_t i = 0; i < distinct_keys; i++) want[i] = i;
        check(pb, want, distinct_keys, "repeated runs");
        mo_pbitmap_free(pb);
    }

    // a 300-key page merged into a set whose bitmap threshold is 128 keys
    for (int ratio = 16; ratio <= 64; ratio *= 4) {
        uint64_t k[300];
        for (int i = 0; i < 300; i++) k[i] = (uint64_t)i * 3;
        void *dst = NULL, *src = NULL;
        CHECK(mo_pbitmap_create(&dst, (uint32_t)ratio, 0) == MO_PBITMAP_OK && mo_pbitmap_create(&src, 16, 0) == MO_PBITMAP_OK, "create");
        CHECK(mo_pbitmap_add_fixed_from(src, k, sizeof(k), 8, 300, NULL, 0, 0, 0) == MO_PBITMAP_OK, "add");
        CHECK(mo_pbitmap_merge_all(dst, &src, 1, 0) == MO_PBITMAP_OK, "merge");
        CHECK(mo_pbitmap_serialized_size(dst) == (ratio == 64 ? 16u + 16 + 1024 : 16u + 16 + 600), "destination threshold");
        check(dst, k, 300, "merged page");
        mo_pbitmap_free(dst);
        mo_pbitmap_free(src);
    }

    // or_words of 1 bit from a bitmap page and from a packed range page
    for (int dense = 0; dense < 2; dense++) {
        uint64_t k[600];
        const size_t n = dense ? 600 : 100;
        for (size_t i = 0; i < n; i++) k[i] = i;
        CHECK(mo_pbitmap_create(&pb, 0, 0) == MO_PBITMAP_OK, "create");
        CHECK(mo_pbitmap_add_fixed(pb, k, n * 8, 8, n, NULL, 0) == MO_PBITMAP_OK, "add");
        uint64_t w = 0;
        CHECK(mo_pbitmap_or_words(pb, 0, 1, &w) == MO_PBITMAP_OK && w == 1, "or_words keeps to nbits");
        w = 0;
        CHECK(mo_pbitmap_or_words(pb, 0, 64, &w) == MO_PBITMAP_OK && w == ~0ULL, "or_words of a whole word");
        mo_pbitmap_free(pb);
    }
}

int main(void) {
    test_thresholds();
    test_shapes();
    test_widths_and_nulls();
    test_budget();
    test_merge();
    test_merge_counts_counters();
    test_deserialize_rejects();
    test_regressions();
    printf("All pbitmap tests passed\n");
    return 0;
}
