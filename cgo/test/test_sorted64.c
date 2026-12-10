// Copyright 2026 Matrix Origin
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

#include <stdio.h>
#include <stdlib.h>
#include <stdint.h>
#include <string.h>
#include "../sorted64.h"

#define CHECK(cond, msg) if (!(cond)) { printf("Error: %s\n", msg); exit(1); }

// The payload holds the non-null keys sorted and deduplicated.
void test_build_sorts_and_dedups() {
    printf("Testing build sort, dedup and nulls...\n");
    int64_t k[] = {9, 3, 9, -1, 3, 7};
    uint64_t nulls[1] = {1ULL << 5};  // row 5 (key 7) is null
    uint64_t *p = mo_sorted64_build_fixed(k, sizeof(k), sizeof(int64_t), 6, nulls, sizeof(nulls));
    CHECK(p != NULL, "build");
    CHECK(p[0] == 3, "three distinct non-null keys");
    CHECK(p[1] == 3 && p[2] == 9 && p[3] == (uint64_t)-1, "sorted as uint64");
    CHECK(mo_sorted64_contains(p, 9) && mo_sorted64_contains(p, (uint64_t)-1), "contains");
    CHECK(!mo_sorted64_contains(p, 7), "null key absent");
    mo_sorted64_free(p);
}

// An elemsz other than 1, 2, 4 or 8 is rejected.
void test_build_rejects_elemsz() {
    printf("Testing build elemsz validation...\n");
    uint8_t k[6] = {1, 2, 3, 4, 5, 6};
    CHECK(mo_sorted64_build_fixed(k, sizeof(k), 0, 3, NULL, 0) == NULL, "elemsz 0");
    CHECK(mo_sorted64_build_fixed(k, sizeof(k), 3, 2, NULL, 0) == NULL, "elemsz 3");
    CHECK(mo_sorted64_build_fixed(k, sizeof(k), 16, 1, NULL, 0) == NULL, "elemsz 16");
    uint64_t *p = mo_sorted64_build_fixed(k, sizeof(k), 2, 3, NULL, 0);
    CHECK(p != NULL && p[0] == 3, "elemsz 2");
    mo_sorted64_free(p);
}

// An item whose bytes end past len is skipped.
void test_build_skips_truncated_item() {
    printf("Testing build truncated input...\n");
    uint32_t k[2] = {5, 6};
    uint64_t *p = mo_sorted64_build_fixed(k, sizeof(k) - 1, sizeof(uint32_t), 2, NULL, 0);
    CHECK(p != NULL && p[0] == 1 && p[1] == 5, "only the complete item");
    mo_sorted64_free(p);
}

static int cmp_u64(const void *a, const void *b) {
    uint64_t x = *(const uint64_t *)a, y = *(const uint64_t *)b;
    return (x > y) - (x < y);
}

// check_sorted builds from n keys and compares the payload with qsort plus dedup.
static void check_sorted(uint64_t *k, size_t n, const char *msg) {
    uint64_t *p = mo_sorted64_build_fixed(k, n * 8, 8, n, NULL, 0);
    uint64_t *c = mo_sorted64_create(n);
    CHECK(p != NULL && c != NULL, msg);
    CHECK(mo_sorted64_add_fixed(c, n, k, n * 8, 8, n, NULL, 0), msg);
    mo_sorted64_finalize(c);
    uint64_t *want = malloc((n + 1) * 8);
    memcpy(want, k, n * 8);
    qsort(want, n, 8, cmp_u64);
    size_t u = 0;
    for (size_t i = 0; i < n; i++) {
        if (u == 0 || want[u - 1] != want[i]) want[u++] = want[i];
    }
    CHECK(p[0] == u && c[0] == u, msg);
    CHECK(memcmp(p + 1, want, u * 8) == 0 && memcmp(c + 1, want, u * 8) == 0, msg);
    free(want);
    mo_sorted64_free(p);
    mo_sorted64_free(c);
}

// The radix sort orders keys that differ in any byte, share bytes, repeat, or are few.
void test_build_sorts_any_keys() {
    printf("Testing build sort over key shapes...\n");
    size_t n = 200000;
    uint64_t *k = malloc(n * 8);
    uint64_t x = 88172645463325252ULL;
    for (size_t i = 0; i < n; i++) {
        x ^= x << 13; x ^= x >> 7; x ^= x << 17;
        k[i] = x;
    }
    check_sorted(k, n, "random");
    for (size_t i = 0; i < n; i++) k[i] = (k[i] % 3000) << 44;
    check_sorted(k, n, "repeated high bytes");
    for (size_t i = 0; i < n; i++) k[i] = (1ULL << 50) | (k[i] >> 44 & 255);
    check_sorted(k, n, "low byte only");
    for (size_t i = 0; i < n; i++) k[i] = 42;
    check_sorted(k, n, "one key");
    for (size_t i = 0; i < n; i++) k[i] = n - i;
    check_sorted(k, n, "descending");
    for (size_t m = 0; m < 130; m++) {
        for (size_t i = 0; i < m; i++) k[i] = (m * 7919 + i * 104729) % 97;
        check_sorted(k, m, "small");
    }
    free(k);
}

int main() {
    test_build_sorts_any_keys();
    test_build_sorts_and_dedups();
    test_build_rejects_elemsz();
    test_build_skips_truncated_item();
    printf("All sorted64 tests passed\n");
    return 0;
}
