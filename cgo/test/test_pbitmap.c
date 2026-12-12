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

typedef struct {
    uint64_t *out;
    size_t n, cap, stop;
} visit_t;

static bool visit(uint64_t key, void *state) {
    visit_t *v = state;
    if (v->n < v->cap) v->out[v->n] = key;
    return ++v->n != v->stop;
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
    // the walk visits each key once, in any order, and stops when fn returns false
    visit_t v = {got, 0, n + 1, SIZE_MAX};
    CHECK(mo_pbitmap_foreach(pb, visit, &v) == MO_PBITMAP_OK && v.n == n, msg);
    CHECK(distinct(got, n) == n && (n == 0 || memcmp(got, want, n * 8) == 0), msg);
    if (n > 1) {
        visit_t stop = {got, 0, n + 1, n - 1};
        CHECK(mo_pbitmap_foreach(pb, visit, &stop) == MO_PBITMAP_OK && stop.n == n - 1, msg);
    }
    for (size_t i = 0; i < n; i++) {
        CHECK(mo_pbitmap_contains(pb, want[i]), msg);
        if (want[i] + 1 != (i + 1 < n ? want[i + 1] : 0)) CHECK(!mo_pbitmap_contains(pb, want[i] + 1), msg);
    }
    uint8_t *res = malloc(n + 1);
    mo_pbitmap_test_fixed(pb, want, n * 8, 8, n, NULL, 0, res);
    for (size_t i = 0; i < n; i++) CHECK(res[i] == 1, msg);
    size_t sz = mo_pbitmap_serialized_size(pb);
    uint8_t *buf = malloc(sz), *again = malloc(sz);
    CHECK(mo_pbitmap_serialize_into(pb, buf, sz), msg);
    void *back = NULL;
    CHECK(mo_pbitmap_load(buf, sz, &back) == MO_PBITMAP_OK, msg);
    CHECK(mo_pbitmap_count(back) == n && mo_pbitmap_keys(back, got, n) == n, msg);
    CHECK(n == 0 || memcmp(got, want, n * 8) == 0, msg);
    uint64_t blo, bhi;
    CHECK(mo_pbitmap_range(back, &blo, &bhi) == (n > 0) && (n == 0 || (blo == want[0] && bhi == want[n - 1])), msg);
    for (size_t i = 0; i < n; i++) {
        CHECK(mo_pbitmap_contains(back, want[i]), msg);
        if (want[i] + 1 != (i + 1 < n ? want[i + 1] : 0)) CHECK(!mo_pbitmap_contains(back, want[i] + 1), msg);
    }
    mo_pbitmap_test_fixed(back, want, n * 8, 8, n, NULL, 0, res);
    for (size_t i = 0; i < n; i++) CHECK(res[i] == 1, msg);
    // a loaded set writes the same bytes and takes no keys
    CHECK(mo_pbitmap_serialized_size(back) == sz && mo_pbitmap_serialize_into(back, again, sz), msg);
    CHECK(memcmp(buf, again, sz) == 0, msg);
    const uint64_t extra = 7;
    CHECK(mo_pbitmap_add_fixed(back, &extra, 8, 8, 1, NULL, 0) == MO_PBITMAP_INVALID_INPUT, msg);
    void *srcs[1] = {back}, *dst = NULL;
    CHECK(mo_pbitmap_create(&dst, 0, 0) == MO_PBITMAP_OK, msg);
    CHECK(mo_pbitmap_merge_all(dst, srcs, 1, 0) == MO_PBITMAP_INVALID_INPUT, msg);
    mo_pbitmap_free(dst);
    mo_pbitmap_free(back);
    free(again);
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


// head returns word i of the serialized header of pb.
static uint64_t head(void *pb, int i) {
    size_t sz = mo_pbitmap_serialized_size(pb);
    uint8_t *buf = malloc(sz);
    CHECK(mo_pbitmap_serialize_into(pb, buf, sz), "serialize");
    uint64_t w;
    memcpy(&w, buf + (size_t)i * 8, 8);
    free(buf);
    return w;
}

// bitmaps and range_words are the bitmaps and the range words (counts included) pb holds.
static uint64_t bitmaps(void *pb) { return head(pb, 4); }
static uint64_t range_words(void *pb) { return head(pb, 5); }

// rejected reports whether the bytes of pb, changed by edit, fail to load; the unchanged
// bytes load.
static int rejected(void *pb, size_t cut, void (*edit)(uint8_t *buf, size_t sz)) {
    size_t sz = mo_pbitmap_serialized_size(pb);
    uint8_t *buf = malloc(sz);
    void *back = NULL;
    CHECK(mo_pbitmap_serialize_into(pb, buf, sz), "serialize");
    CHECK(mo_pbitmap_load(buf, sz, &back) == MO_PBITMAP_OK, "control loads");
    mo_pbitmap_free(back);
    back = NULL;
    if (edit) edit(buf, sz);
    const int status = mo_pbitmap_load(buf, sz - cut, &back);
    CHECK(back == NULL, "no set on a rejected load");
    free(buf);
    return status == MO_PBITMAP_INVALID_INPUT;
}

static void put64(uint8_t *buf, size_t at, uint64_t v) { memcpy(buf + at, &v, 8); }
static uint64_t get64(const uint8_t *buf, size_t at) {
    uint64_t v;
    memcpy(&v, buf + at, 8);
    return v;
}
// the page table follows the 10-word header; the flat keys of a set without pages follow it
#define HEAD_BYTES 80
static size_t seg_at(const uint8_t *buf) { return HEAD_BYTES + get64(buf, 8) * 16; }
static size_t rw_at(const uint8_t *buf) {
    return seg_at(buf) + ((get64(buf, 24) * 2 + 7) & ~(size_t)7) + get64(buf, 32) * (1u << (MO_PBITMAP_PAGE_BITS - 3));
}
// slot_of returns the place of the first used slot.
static size_t slot_of(const uint8_t *buf) {
    const size_t cap = get64(buf, 8);
    for (size_t i = 0; i < cap; i++)
        if (buf[HEAD_BYTES + i * 16 + 15]) return HEAD_BYTES + i * 16;
    return 0;
}
static void bad_magic(uint8_t *buf, size_t sz) { (void)sz; buf[0] ^= 1; }
static void swap_flat_keys(uint8_t *buf, size_t sz) {
    (void)sz;
    const uint64_t a = get64(buf, HEAD_BYTES), b = get64(buf, HEAD_BYTES + 8);
    put64(buf, HEAD_BYTES, b);
    put64(buf, HEAD_BYTES + 8, a);
}
static void full_table(uint8_t *buf, size_t sz) { (void)sz; put64(buf, 16, get64(buf, 8)); }
static void wrong_bucket_shift(uint8_t *buf, size_t sz) { (void)sz; put64(buf, 72, 64); }
static void unsorted_offsets(uint8_t *buf, size_t sz) {
    (void)sz;
    uint16_t o[2];
    memcpy(o, buf + seg_at(buf), 4);
    const uint16_t t = o[0];
    o[0] = o[1];
    o[1] = t;
    memcpy(buf + seg_at(buf), o, 4);
}
static void offset_past_page(uint8_t *buf, size_t sz) {
    (void)sz;
    const uint16_t o = 1u << MO_PBITMAP_PAGE_BITS;
    memcpy(buf + seg_at(buf) + 2 * 19, &o, 2);
}
// moves the page's slot by one, off the place its hash gives
static void moved_slot(uint8_t *buf, size_t sz) {
    (void)sz;
    const size_t cap = get64(buf, 8), at = (slot_of(buf) - HEAD_BYTES) / 16;
    uint8_t slot[16];
    memcpy(slot, buf + HEAD_BYTES + at * 16, 16);
    memset(buf + HEAD_BYTES + at * 16, 0, 16);
    memcpy(buf + HEAD_BYTES + ((at + 1) % cap) * 16, slot, 16);
}
static void empty_bitmap(uint8_t *buf, size_t sz) {
    (void)sz;
    memset(buf + seg_at(buf), 0, 1u << (MO_PBITMAP_PAGE_BITS - 3));
}
static void range_too_long(uint8_t *buf, size_t sz) { (void)sz; put64(buf, rw_at(buf), get64(buf, rw_at(buf)) + 1); }
static void range_empty_first_word(uint8_t *buf, size_t sz) { (void)sz; put64(buf, rw_at(buf) + 8, 0); }
static void range_past_page(uint8_t *buf, size_t sz) { (void)sz; buf[slot_of(buf) + 14] = 255; }
static void range_wrong_count(uint8_t *buf, size_t sz) {
    (void)sz;
    uint16_t n;
    memcpy(&n, buf + slot_of(buf) + 12, 2);
    n++;
    memcpy(buf + slot_of(buf) + 12, &n, 2);
}

// Bytes mo_pbitmap_serialize_into does not write are rejected.
void test_load_rejects(void) {
    printf("Testing load validation...\n");
    uint64_t k[] = {5, 1 << 20, 3 << 20};
    void *flat = NULL, *seg = NULL, *bm = NULL, *rng = NULL;
    CHECK(mo_pbitmap_create(&flat, 0, 0) == MO_PBITMAP_OK, "create");
    CHECK(mo_pbitmap_add_fixed(flat, k, sizeof(k), 8, 3, NULL, 0) == MO_PBITMAP_OK, "add");
    CHECK(mo_pbitmap_pages(flat) == 0 && mo_pbitmap_buffer_keys(flat) == 3, "3 flat keys");
    CHECK(rejected(flat, 1, NULL), "short");
    CHECK(rejected(flat, 0, bad_magic), "magic");
    CHECK(rejected(flat, 0, swap_flat_keys), "unsorted flat keys");
    CHECK(rejected(flat, 0, wrong_bucket_shift), "bucket shift");
    // 20 keys 600 apart stay offsets: their words hold more than the ratio's bits per key
    uint64_t s[20];
    for (int i = 0; i < 20; i++) s[i] = (7ULL << MO_PBITMAP_PAGE_BITS) + (uint64_t)i * 400;
    CHECK(mo_pbitmap_create(&seg, 0, 0) == MO_PBITMAP_OK, "create");
    CHECK(mo_pbitmap_add_fixed(seg, s, sizeof(s), 8, 20, NULL, 0) == MO_PBITMAP_OK, "add");
    CHECK(mo_pbitmap_pages(seg) == 1 && head(seg, 3) == 20, "one segment");
    CHECK(rejected(seg, 0, full_table), "a table with no empty slot");
    CHECK(rejected(seg, 0, unsorted_offsets), "unsorted offsets");
    CHECK(rejected(seg, 0, offset_past_page), "offset past the page");
    CHECK(rejected(seg, 0, moved_slot), "a slot its lookup does not reach");
    uint64_t d[600];
    for (int i = 0; i < 600; i++) d[i] = (9ULL << MO_PBITMAP_PAGE_BITS) + (uint64_t)i;
    CHECK(mo_pbitmap_create(&bm, 0, 0) == MO_PBITMAP_OK, "create");
    CHECK(mo_pbitmap_add_fixed(bm, d, sizeof(d), 8, 600, NULL, 0) == MO_PBITMAP_OK, "add");
    CHECK(bitmaps(bm) == 1 && head(bm, 3) == 0, "one bitmap");
    CHECK(rejected(bm, 0, empty_bitmap), "an empty bitmap");
    // 20 consecutive keys are a range page of one word
    uint64_t r[20];
    for (int i = 0; i < 20; i++) r[i] = (11ULL << MO_PBITMAP_PAGE_BITS) + 100 + (uint64_t)i;
    CHECK(mo_pbitmap_create(&rng, 0, 0) == MO_PBITMAP_OK, "create");
    CHECK(mo_pbitmap_add_fixed(rng, r, sizeof(r), 8, 20, NULL, 0) == MO_PBITMAP_OK, "add");
    CHECK(range_words(rng) == 2 && head(rng, 3) == 0, "one range page");
    CHECK(rejected(rng, 0, range_too_long), "range words past the area");
    CHECK(rejected(rng, 0, range_empty_first_word), "range with an empty first word");
    CHECK(rejected(rng, 0, range_past_page), "range past the page");
    CHECK(rejected(rng, 0, range_wrong_count), "range with a wrong key count");
    uint64_t huge[10] = {0, UINT64_MAX, 0, 0, 0, 0, 0, 0, 0, 0};
    memcpy(huge, (uint8_t[]){0x4D, 0x4F, 0x4D, 0x42, 0x50, 0x32, 0, 0}, 8);
    void *back = NULL;
    CHECK(mo_pbitmap_load(huge, sizeof(huge), &back) == MO_PBITMAP_INVALID_INPUT && !back, "page count");
    mo_pbitmap_free(flat);
    mo_pbitmap_free(seg);
    mo_pbitmap_free(bm);
    mo_pbitmap_free(rng);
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
        CHECK(bitmaps(pb) == 1, "a bitmap and a sparse page");
        memcpy(want, k, n * 8);
        check(pb, want, distinct(want, n), "thresholds");
        mo_pbitmap_free(pb);
    }
    uint64_t big[1000];
    for (int i = 0; i < 1000; i++) big[i] = 5 * page + (uint64_t)i * 3;
    CHECK(mo_pbitmap_create(&pb, span / 2048, 0) == MO_PBITMAP_OK, "create");
    CHECK(mo_pbitmap_add_fixed(pb, big, sizeof(big), 8, 1000, NULL, 0) == MO_PBITMAP_OK, "add");
    CHECK(mo_pbitmap_pages(pb) == 1 && bitmaps(pb) == 0, "a 1000-key sparse page");
    check(pb, big, 1000, "large segment");
    mo_pbitmap_free(pb);
}

// Clustered sparse pages are packed at finalize (as a bitmap over the words covering their
// keys when within the sparse ratio); adding to a finalized set, merging finalized sets
// and tight budgets unpack them, and every step keeps the exact keys.
static int add_budget(void *pb, const uint64_t *k, size_t n, uint64_t budget) {
    size_t start = 0;
    for (;;) {
        int st = mo_pbitmap_add_fixed_from(pb, k, n * 8, 8, n, NULL, 0, start, budget);
        if (st != MO_PBITMAP_BUDGET) return st;
        start = mo_pbitmap_next(pb);
        budget = mo_pbitmap_need(pb) * 2;
    }
}
static int finalize_budget(void *pb, void *const *srcs, size_t ns, uint64_t budget) {
    for (;;) {
        int st = mo_pbitmap_merge_all(pb, srcs, ns, budget);
        if (st != MO_PBITMAP_BUDGET) return st;
        budget = mo_pbitmap_need(pb) * 2;
    }
}
void test_packed(void) {
    printf("Testing packed pages...\n");
    const size_t n = 60000;
    uint64_t *k = malloc(3 * n * 8), *want = malloc(3 * n * 8);
    for (int ratio = 16; ratio <= 64; ratio *= 4) {
        for (int round = 0; round < 20; round++) {
            for (size_t i = 0; i < 3 * n; i++) {
                const uint64_t page = rnd() % 400, run = rnd() % 4;
                switch (round % 4) {
                case 0: k[i] = page << 13 | ((rnd() % 3) * 2000 + rnd() % (40 << run)); break;  // runs
                case 1: k[i] = page << 13 | (rnd() % 8192); break;                               // spread
                case 2: k[i] = (page << 13 | (rnd() % 300)) + (i % 7 == 0 ? (rnd() % 1000) << 13 : 0); break;
                default: k[i] = rnd() % 3 ? page << 13 | (rnd() % 100) : rnd(); break;
                }
            }
            const uint64_t budget = round % 3 == 0 ? 4096 : 0;
            void *a = NULL, *b = NULL, *c = NULL;
            CHECK(mo_pbitmap_create(&a, (uint32_t)ratio, 0) == MO_PBITMAP_OK, "create");
            CHECK(mo_pbitmap_create(&b, (uint32_t)ratio, 0) == MO_PBITMAP_OK, "create");
            CHECK(mo_pbitmap_create(&c, (uint32_t)ratio, 0) == MO_PBITMAP_OK, "create");
            CHECK(add_budget(a, k, n, budget) == MO_PBITMAP_OK, "add a");
            CHECK(finalize_budget(a, NULL, 0, budget) == MO_PBITMAP_OK, "finalize a");
            memcpy(want, k, n * 8);
            check(a, want, distinct(want, n), "packed a");
            CHECK(add_budget(a, k + n, n / 2, budget) == MO_PBITMAP_OK, "add to a finalized set");
            CHECK(finalize_budget(a, NULL, 0, budget) == MO_PBITMAP_OK, "finalize a again");
            memcpy(want, k, (n + n / 2) * 8);
            check(a, want, distinct(want, n + n / 2), "packed a again");
            CHECK(add_budget(b, k + n + n / 2, n / 2, budget) == MO_PBITMAP_OK, "add b");
            CHECK(finalize_budget(b, NULL, 0, budget) == MO_PBITMAP_OK, "finalize b");
            CHECK(add_budget(c, k + 2 * n, n, budget) == MO_PBITMAP_OK, "add c");
            void *srcs[2] = {b, c};
            CHECK(finalize_budget(a, srcs, 2, budget) == MO_PBITMAP_OK, "merge finalized sets");
            memcpy(want, k, 3 * n * 8);
            check(a, want, distinct(want, 3 * n), "merged");
            mo_pbitmap_free(a);
            mo_pbitmap_free(b);
            mo_pbitmap_free(c);
        }
    }
    // runs of 100 in a page: packed as covering words, smaller than offsets
    uint64_t runs[2000];
    for (int i = 0; i < 2000; i++) runs[i] = (uint64_t)(i / 100) << 13 | (uint64_t)(3000 + i % 100);
    void *pb = NULL;
    CHECK(mo_pbitmap_create(&pb, 0, 0) == MO_PBITMAP_OK, "create");
    CHECK(mo_pbitmap_add_fixed(pb, runs, sizeof(runs), 8, 2000, NULL, 0) == MO_PBITMAP_OK, "add runs");
    CHECK(mo_pbitmap_count(pb) == 2000, "runs count");
    CHECK(mo_pbitmap_bytes(pb) < 64 * 32 + 20 * (8 + 3 * 8) + 1024, "runs are packed as covering words");
    mo_pbitmap_free(pb);
    free(k);
    free(want);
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
        CHECK(mo_pbitmap_pages(pb) == 1 && bitmaps(pb) == (repeated ? 0u : 1u), "page form by distinct keys");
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
        CHECK(mo_pbitmap_pages(dst) == 1 && bitmaps(dst) == (ratio == 64 ? 1u : 0u), "destination threshold");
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
    test_load_rejects();
    test_packed();
    test_regressions();
    printf("All pbitmap tests passed\n");
    return 0;
}
