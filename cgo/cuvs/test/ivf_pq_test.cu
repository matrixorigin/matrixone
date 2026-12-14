/* 
 * Copyright 2021 Matrix Origin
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

#include "cuvs_worker.hpp"
#include "ivf_pq.hpp"
#include "helper.h"
#include "test_framework.hpp"
#include <cmath>
#include <limits>
#include <algorithm>
#include <cstdio>
#include <cstdlib>
#include <thread>
#include <cuda_fp16.h>
#include <algorithm>
#include <set>
#include <map>
#include <vector>
#include <random>
#include <algorithm>
#include <numeric>
#include <utility>

using namespace matrixone;

TEST(GpuIvfPqTest, BasicLoadSearchAndCenters) {
    const uint32_t dimension = 16;
    const uint64_t count = 4;
    std::vector<float> dataset(count * dimension);
    for (size_t i = 0; i < count; ++i) {
        for (size_t j = 0; j < dimension; ++j) {
            dataset[i * dimension + j] = (float)i;
        }
    }
    
    std::vector<int> devices = {0};
    ivf_pq_build_params_t bp = ivf_pq_build_params_default();
    bp.n_lists = 2;
    bp.m = 8;
    gpu_ivf_pq_t<float, float> index(dataset.data(), count, dimension, DistanceType_L2Expanded, bp, devices, 1, DistributionMode_SINGLE_GPU);
    index.start();
    index.build();

    // Verify centers
    auto centers = index.get_centers();
    ASSERT_TRUE(centers.size() > 0);

    std::vector<float> queries(dimension);
    for (size_t j = 0; j < dimension; ++j) queries[j] = 0.9f;
    
    ivf_pq_search_params_t sp = ivf_pq_search_params_default();
    sp.n_probes = 2;
    auto result = index.search(queries.data(), 1, dimension, 2, sp);

    ASSERT_EQ(result.neighbors.size(), (size_t)2);
    // Should be either 0 or 1
    ASSERT_TRUE(result.neighbors[0] == 0 || result.neighbors[0] == 1);

    index.destroy();
}

TEST(GpuIvfPqTest, BasicLoadAndSearchWithIds) {
    const uint32_t dimension = 16;
    const uint64_t count = 1000;
    std::vector<float> dataset(count * dimension);
    std::vector<int64_t> ids(count);
    for (size_t i = 0; i < count; ++i) {
        for (size_t j = 0; j < dimension; ++j) dataset[i * dimension + j] = (float)rand() / RAND_MAX;
        ids[i] = (int64_t)(i + 2000);
    }
    
    std::vector<int> devices = {0};
    ivf_pq_build_params_t bp = ivf_pq_build_params_default();
    bp.n_lists = 100;
    gpu_ivf_pq_t<float, float> index(dataset.data(), count, dimension, DistanceType_L2Expanded, bp, devices, 1, DistributionMode_SINGLE_GPU, ids.data());
    index.start();
    index.build();

    std::vector<float> queries(dataset.begin(), dataset.begin() + dimension);
    ivf_pq_search_params_t sp = ivf_pq_search_params_default();
    auto result = index.search(queries.data(), 1, dimension, 5, sp);

    ASSERT_EQ(result.neighbors.size(), (size_t)5);
    ASSERT_EQ(result.neighbors[0], 2000);

    index.destroy();
}

// Native half (f16) build + search — validates the direct vecf16-base path
// (gpu_ivf_pq_t<half, half> native add_chunk/search, no quantizer). Linking this proves
// cuVS supports ivf_pq over half (unlike brute force over int8/uint8).
TEST(GpuIvfPqTest, BasicLoadAndSearchHalf) {
    const uint32_t dimension = 16;
    const uint64_t count = 1000;
    std::vector<half> dataset(count * dimension);
    std::vector<int64_t> ids(count);
    for (size_t i = 0; i < count; ++i) {
        for (size_t j = 0; j < dimension; ++j)
            dataset[i * dimension + j] = __float2half((float)rand() / RAND_MAX);
        ids[i] = (int64_t)(i + 2000);
    }

    std::vector<int> devices = {0};
    ivf_pq_build_params_t bp = ivf_pq_build_params_default();
    bp.n_lists = 100;
    gpu_ivf_pq_t<half, half> index(dataset.data(), count, dimension, DistanceType_L2Expanded, bp, devices, 1, DistributionMode_SINGLE_GPU, ids.data());
    index.start();
    index.build();

    // Query == row 0, so the nearest neighbour must be its id (2000).
    std::vector<half> queries(dataset.begin(), dataset.begin() + dimension);
    ivf_pq_search_params_t sp = ivf_pq_search_params_default();
    auto result = index.search(queries.data(), 1, dimension, 5, sp);

    ASSERT_EQ(result.neighbors.size(), (size_t)5);
    ASSERT_EQ(result.neighbors[0], 2000);

    index.destroy();
}

// vecf16 base -> int8 storage via the native B(half)-source quantizer
// (add_chunk_quantize). Verifies the quantize-build path: train the half-source
// quantizer on the buffered vecf16 sample, transform half->int8, store as int8,
// and build a searchable int8 index. No f32 detour.
TEST(GpuIvfPqTest, HalfQuantizeToInt8Build) {
    const uint32_t dimension = 16;
    const uint64_t count = 2000;
    std::vector<half> dataset(count * dimension);
    std::vector<int64_t> ids(count);
    for (size_t i = 0; i < count; ++i) {
        for (size_t j = 0; j < dimension; ++j)
            dataset[i * dimension + j] = __float2half((float)(rand() % 256) / 255.0f);
        ids[i] = (int64_t)(i + 5000);
    }

    std::vector<int> devices = {0};
    ivf_pq_build_params_t bp = ivf_pq_build_params_default();
    bp.n_lists = 50;
    gpu_ivf_pq_t<half, int8_t> index(count, dimension, DistanceType_L2Expanded, bp, devices, 1, DistributionMode_SINGLE_GPU);
    index.start();
    index.add_chunk_quantize(dataset.data(), count, -1, ids.data());
    index.build();

    // The resulting int8 index is searchable with a native int8 query.
    std::vector<int8_t> q(dimension, 0);
    ivf_pq_search_params_t sp = ivf_pq_search_params_default();
    sp.n_probes = 50;
    auto result = index.search(q.data(), 1, dimension, 5, sp);
    ASSERT_EQ(result.neighbors.size(), (size_t)5);
    for (auto n : result.neighbors) {
        ASSERT_GE(n, (int64_t)5000);
        ASSERT_LT(n, (int64_t)(5000 + count));
    }

    index.destroy();
}

// BoundedQuantizerTrainSampleCoversRange: the builder feeds rows ONE AT A TIME
// and in RANDOM order (pkg/vectorindex/{cagra,ivfpq}/build_gpu.go AddRow, driven
// by parallel readers), so a bounded PREFIX of the arrival stream is itself a
// random sample of the table. That is what lets the index stage only
// quantizer_train_limit rows, train on them, free them, and quantize everything
// after on the fly — instead of retaining the whole table to draw a sample from.
//
// This asserts the property that makes the bound safe: with random arrival, the
// learned [min,max] spans the population even though training saw only 500 of
// 5000 rows. Values are 0..4999 (row i has value i) but shuffled on the way in,
// so a 500-row prefix reaches the high tail with probability ~1; a sample that
// somehow tracked arrival order instead would learn a max near its own first
// values and saturate everything above it to int8 127.
TEST(GpuIvfPqTest, BoundedQuantizerTrainSampleCoversRange) {
    const uint32_t dimension = 16;
    const uint64_t count = 5000;
    std::vector<float> dataset(count * dimension);
    std::vector<int64_t> ids(count);
    for (size_t i = 0; i < count; ++i) {
        for (size_t j = 0; j < dimension; ++j)
            dataset[i * dimension + j] = (float)i;
        ids[i] = (int64_t)(i + 7000);
    }
    // Deterministic shuffle of the ARRIVAL order — the values stay 0..4999, only
    // the order they are fed in changes. Fixed seed so the test is reproducible.
    std::vector<size_t> order(count);
    std::iota(order.begin(), order.end(), 0);
    std::shuffle(order.begin(), order.end(), std::mt19937(12345));

    std::vector<int> devices = {0};
    ivf_pq_build_params_t bp = ivf_pq_build_params_default();
    bp.n_lists = 50;
    gpu_ivf_pq_t<float, int8_t> index(count, dimension, DistanceType_L2Expanded, bp, devices, 1, DistributionMode_SINGLE_GPU);
    index.start();
    index.set_quantizer_train_limit(500); // stage + train on 500 rows, then stream
    for (uint64_t k = 0; k < count; ++k) {
        size_t i = order[k];
        index.add_chunk_quantize(&dataset[i * dimension], 1, -1, &ids[i]);
    }
    index.build();

    // A random 500 of 5000 reaches the tail: P(max < 3000) = (3000/5000)^500 ~ 0.
    float qmin = 0.0f, qmax = 0.0f;
    index.get_quantizer(&qmin, &qmax);
    ASSERT_GE(qmax, 3000.0f);
    ASSERT_LE(qmin, 2000.0f);

    index.destroy();
}

// ---------------------------------------------------------------------------
// REPRODUCTION: f32 base -> int8 vs uint8 storage recall on SIGNED data.
//
// Isolates whether the uint8 quantization recall collapse (seen at 1M scale:
// int8 ~0.83, uint8 ~0.24) is a cuVS-layer bug or mo Go plumbing. This test
// builds BOTH indexes purely through the C++ cuVS wrapper (no mo storage/CDC),
// from the SAME signed dataset with the SAME scalar quantizer. transform<uint8>
// differs from transform<int8> only by a monotonic +128 shift (asserted below)
// which is L2-invariant -- so cuVS uint8 recall MUST match int8 unless cuVS
// mishandles uint8 datasets.
namespace {
struct RecallData {
    uint32_t dim; uint64_t count; uint64_t nq;
    std::vector<float> base, queries;
    std::vector<int64_t> ids;
    std::vector<std::vector<int64_t>> gt;
};

RecallData make_signed_recall_data(uint32_t dim, uint64_t count, uint64_t nq, uint32_t k) {
    RecallData d; d.dim = dim; d.count = count; d.nq = nq;
    d.base.resize(count * dim); d.queries.resize(nq * dim); d.ids.resize(count);
    srand(1234);
    auto sgn = []() { return ((float)rand() / RAND_MAX) * 2.0f - 1.0f; }; // [-1,1], zero-centered
    for (uint64_t i = 0; i < count; ++i) {
        for (uint32_t j = 0; j < dim; ++j) d.base[i * dim + j] = sgn();
        d.ids[i] = (int64_t)i;
    }
    for (uint64_t q = 0; q < nq; ++q)
        for (uint32_t j = 0; j < dim; ++j) d.queries[q * dim + j] = sgn();
    d.gt.resize(nq);
    for (uint64_t q = 0; q < nq; ++q) {
        std::vector<std::pair<float, int64_t>> dist(count);
        for (uint64_t i = 0; i < count; ++i) {
            float s = 0;
            for (uint32_t j = 0; j < dim; ++j) { float df = d.queries[q * dim + j] - d.base[i * dim + j]; s += df * df; }
            dist[i] = {s, (int64_t)i};
        }
        std::partial_sort(dist.begin(), dist.begin() + k, dist.end());
        d.gt[q].resize(k);
        for (uint32_t r = 0; r < k; ++r) d.gt[q][r] = dist[r].second;
    }
    return d;
}

template <typename T>
double measure_quantize_recall(RecallData& d, uint32_t k) {
    std::vector<int> devices = {0};
    ivf_pq_build_params_t bp = ivf_pq_build_params_default();
    bp.n_lists = 64;
    gpu_ivf_pq_t<float, T> index(d.count, d.dim, DistanceType_L2Expanded, bp, devices, 1, DistributionMode_SINGLE_GPU);
    index.start();
    index.add_chunk_quantize(d.base.data(), d.count, -1, d.ids.data());
    index.build();
    ivf_pq_search_params_t sp = ivf_pq_search_params_default();
    sp.n_probes = 64;
    auto res = index.search_quantize(d.queries.data(), d.nq, d.dim, k, sp);
    size_t hit = 0, tot = 0;
    for (uint64_t q = 0; q < d.nq; ++q) {
        std::set<int64_t> gt(d.gt[q].begin(), d.gt[q].end());
        for (uint32_t r = 0; r < k; ++r) {
            int64_t n = res.neighbors[q * k + r];
            if (gt.count(n)) ++hit;
        }
        tot += k;
    }
    index.destroy();
    return (double)hit / (double)tot;
}
} // namespace

TEST(GpuIvfPqRecall, Int8VsUint8SignedData) {
    const uint32_t dim = 32, k = 10;
    const uint64_t count = 4000, nq = 200;
    RecallData d = make_signed_recall_data(dim, count, nq, k);

    double r_int8  = measure_quantize_recall<int8_t>(d, k);
    double r_uint8 = measure_quantize_recall<uint8_t>(d, k);

    // Confirm uint8 codes == int8 codes + 128 (monotonic, L2-invariant). If 0
    // mismatches, the quantization is identical up to a constant shift, so any
    // recall gap is purely cuVS's uint8 dataset handling.
    int mism = 0;
    {
        std::vector<int> devices = {0};
        ivf_pq_build_params_t bp = ivf_pq_build_params_default(); bp.n_lists = 64;
        gpu_ivf_pq_t<float, int8_t>  qi(d.count, d.dim, DistanceType_L2Expanded, bp, devices, 1, DistributionMode_SINGLE_GPU);
        qi.start(); qi.add_chunk_quantize(d.base.data(), d.count, -1, d.ids.data()); qi.build();
        gpu_ivf_pq_t<float, uint8_t> qu(d.count, d.dim, DistanceType_L2Expanded, bp, devices, 1, DistributionMode_SINGLE_GPU);
        qu.start(); qu.add_chunk_quantize(d.base.data(), d.count, -1, d.ids.data()); qu.build();
        std::vector<int8_t> ci(dim); std::vector<uint8_t> cu(dim);
        qi.quantize_query(d.queries.data(), 1, ci.data());
        qu.quantize_query(d.queries.data(), 1, cu.data());
        for (uint32_t j = 0; j < dim; ++j) if ((int)cu[j] != (int)ci[j] + 128) ++mism;
        qi.destroy(); qu.destroy();
    }

    printf("[repro] +128 mismatches: %d / %u dims (0 => uint8==int8+128, L2-invariant)\n", mism, dim);
    printf("[repro] f32->int8  recall@%u = %.4f\n", k, r_int8);
    printf("[repro] f32->uint8 recall@%u = %.4f\n", k, r_uint8);
    printf("[repro] VERDICT: int8 high + uint8 low + 0 mismatches => cuVS uint8 bug (not mo plumbing)\n");

    ASSERT_TRUE(r_int8 > 0.5);  // int8 quantize recall should be reasonable
    ASSERT_TRUE(mism == 0);     // uint8 codes must equal int8 codes + 128
}

// ---------------------------------------------------------------------------
// PURE cuVS reproduction: calls cuvs::neighbors::ivf_pq::build/search DIRECTLY
// on raw int8 vs uint8 device matrices. No gpu_ivf_pq_t wrapper, no
// scalar_quantizer_t, no add_chunk/search_float -- zero matrixone code in the
// index path. The uint8 dataset is the int8 dataset + 128 (an exact, monotonic,
// L2-identical shift), so cuVS MUST return identical recall unless it mishandles
// uint8 ivf_pq datasets. This is the definitive cuVS-vs-ours test.
namespace {
// CPU scalar quantize float -> int8 via a global [lo,hi] -> [-128,127] map.
void cpu_quantize_int8(const std::vector<float>& src, std::vector<int8_t>& out, float lo, float hi) {
    out.resize(src.size());
    const float scale = 255.0f / (hi - lo);
    for (size_t i = 0; i < src.size(); ++i) {
        int iv = (int)lroundf((src[i] - lo) * scale - 128.0f); // [lo,hi] -> [-128,127]
        iv = std::max(-128, std::min(127, iv));
        out[i] = (int8_t)iv;
    }
}

template <typename T>
double pure_cuvs_ivfpq_recall(const std::vector<T>& base_q, const std::vector<T>& query_q,
                              uint64_t count, uint64_t nq, uint32_t dim, uint32_t k,
                              const std::vector<std::vector<int64_t>>& gt) {
    raft::resources res;
    auto base_dev = raft::make_device_matrix<T, int64_t>(res, count, dim);
    raft::copy(res, base_dev.view(), raft::make_host_matrix_view<const T, int64_t>(base_q.data(), count, dim));
    auto query_dev = raft::make_device_matrix<T, int64_t>(res, nq, dim);
    raft::copy(res, query_dev.view(), raft::make_host_matrix_view<const T, int64_t>(query_q.data(), nq, dim));
    raft::resource::sync_stream(res);

    cuvs::neighbors::ivf_pq::index_params ip;
    ip.metric = cuvs::distance::DistanceType::L2Expanded;
    ip.n_lists = 64;
    ip.pq_dim = dim / 2;
    ip.pq_bits = 8;
    auto index = cuvs::neighbors::ivf_pq::build(res, ip, raft::make_const_mdspan(base_dev.view()));

    cuvs::neighbors::ivf_pq::search_params sp;
    sp.n_probes = 64;
    auto neighbors = raft::make_device_matrix<int64_t, int64_t>(res, nq, k);
    auto distances = raft::make_device_matrix<float, int64_t>(res, nq, k);
    cuvs::neighbors::ivf_pq::search(res, sp, index, raft::make_const_mdspan(query_dev.view()),
                                    neighbors.view(), distances.view());
    raft::resource::sync_stream(res);

    std::vector<int64_t> nh(nq * k);
    raft::copy(res, raft::make_host_matrix_view<int64_t, int64_t>(nh.data(), nq, k), neighbors.view());
    raft::resource::sync_stream(res);

    size_t hit = 0, tot = 0;
    for (uint64_t q = 0; q < nq; ++q) {
        std::set<int64_t> g(gt[q].begin(), gt[q].end());
        for (uint32_t r = 0; r < k; ++r) if (g.count(nh[q * k + r])) ++hit;
        tot += k;
    }
    return (double)hit / (double)tot;
}
} // namespace

TEST(PureCuvsIvfPqRecall, Int8VsUint8SignedData) {
    const uint32_t dim = 32, k = 10;
    const uint64_t count = 4000, nq = 200;
    RecallData d = make_signed_recall_data(dim, count, nq, k); // signed float data + float-L2 GT

    float lo = 1e30f, hi = -1e30f;
    for (float v : d.base) { lo = std::min(lo, v); hi = std::max(hi, v); }

    std::vector<int8_t> base_i8, query_i8;
    cpu_quantize_int8(d.base, base_i8, lo, hi);
    cpu_quantize_int8(d.queries, query_i8, lo, hi);

    // uint8 dataset = int8 dataset + 128 (exact; L2(a-b) is identical).
    std::vector<uint8_t> base_u8(base_i8.size()), query_u8(query_i8.size());
    for (size_t i = 0; i < base_i8.size(); ++i)  base_u8[i]  = (uint8_t)((int)base_i8[i]  + 128);
    for (size_t i = 0; i < query_i8.size(); ++i) query_u8[i] = (uint8_t)((int)query_i8[i] + 128);

    double r_i8 = pure_cuvs_ivfpq_recall<int8_t>(base_i8, query_i8, count, nq, dim, k, d.gt);
    double r_u8 = pure_cuvs_ivfpq_recall<uint8_t>(base_u8, query_u8, count, nq, dim, k, d.gt);

    printf("[pure-cuvs] f32->int8  recall@%u = %.4f\n", k, r_i8);
    printf("[pure-cuvs] f32->uint8 recall@%u = %.4f (uint8 = int8+128, L2-identical)\n", k, r_u8);
    printf("[pure-cuvs] VERDICT: int8 high + uint8 low => cuVS uint8 ivf_pq bug (zero matrixone code in path)\n");
    ASSERT_TRUE(r_i8 > 0.3);
}

// ---------------------------------------------------------------------------
// REPRODUCTION: f16 (half) base -> int8 vs uint8 storage recall on SIGNED data.
//
// Same isolation as GpuIvfPqRecall.Int8VsUint8SignedData, but the source
// element type is half (gpu_ivf_pq_t<half, T> + the native half-source
// quantizer) instead of float. The base/query halves are derived from the SAME
// signed float dataset and graded against the SAME float-L2 ground truth.
// transform<uint8> again differs from transform<int8> only by the monotonic
// +128 shift (asserted below), which is L2-invariant -- so cuVS uint8 recall
// MUST match int8 unless cuVS mishandles uint8 ivf_pq datasets. Proves the
// uint8 collapse is independent of the source element type (f32 vs f16).
namespace {
template <typename T>
double measure_half_quantize_recall(RecallData& d, uint32_t k) {
    // Convert the float base/queries to half — the native B source type.
    std::vector<half> base_h(d.base.size()), query_h(d.queries.size());
    for (size_t i = 0; i < d.base.size(); ++i)   base_h[i]  = __float2half(d.base[i]);
    for (size_t i = 0; i < d.queries.size(); ++i) query_h[i] = __float2half(d.queries[i]);

    std::vector<int> devices = {0};
    ivf_pq_build_params_t bp = ivf_pq_build_params_default();
    bp.n_lists = 64;
    gpu_ivf_pq_t<half, T> index(d.count, d.dim, DistanceType_L2Expanded, bp, devices, 1, DistributionMode_SINGLE_GPU);
    index.start();
    index.add_chunk_quantize(base_h.data(), d.count, -1, d.ids.data());
    index.build();

    // Quantize the half queries to storage codes via the half-source quantizer,
    // then run the native T search path (same as production).
    std::vector<T> qcodes(d.nq * d.dim);
    index.quantize_query(query_h.data(), d.nq, qcodes.data());
    ivf_pq_search_params_t sp = ivf_pq_search_params_default();
    sp.n_probes = 64;
    auto res = index.search(qcodes.data(), d.nq, d.dim, k, sp);

    size_t hit = 0, tot = 0;
    for (uint64_t q = 0; q < d.nq; ++q) {
        std::set<int64_t> gt(d.gt[q].begin(), d.gt[q].end());
        for (uint32_t r = 0; r < k; ++r) {
            int64_t n = res.neighbors[q * k + r];
            if (gt.count(n)) ++hit;
        }
        tot += k;
    }
    index.destroy();
    return (double)hit / (double)tot;
}
} // namespace

TEST(GpuIvfPqRecall, Int8VsUint8SignedDataHalf) {
    const uint32_t dim = 32, k = 10;
    const uint64_t count = 4000, nq = 200;
    RecallData d = make_signed_recall_data(dim, count, nq, k);

    double r_int8  = measure_half_quantize_recall<int8_t>(d, k);
    double r_uint8 = measure_half_quantize_recall<uint8_t>(d, k);

    // Confirm uint8 query codes == int8 query codes + 128 (monotonic,
    // L2-invariant), produced by the SAME half source. 0 mismatches => any
    // recall gap is purely cuVS's uint8 dataset handling, not f16 conversion.
    int mism = 0;
    {
        std::vector<half> base_h(d.base.size()), query_h(d.queries.size());
        for (size_t i = 0; i < d.base.size(); ++i)   base_h[i]  = __float2half(d.base[i]);
        for (size_t i = 0; i < d.queries.size(); ++i) query_h[i] = __float2half(d.queries[i]);

        std::vector<int> devices = {0};
        ivf_pq_build_params_t bp = ivf_pq_build_params_default(); bp.n_lists = 64;
        gpu_ivf_pq_t<half, int8_t>  qi(d.count, d.dim, DistanceType_L2Expanded, bp, devices, 1, DistributionMode_SINGLE_GPU);
        qi.start(); qi.add_chunk_quantize(base_h.data(), d.count, -1, d.ids.data()); qi.build();
        gpu_ivf_pq_t<half, uint8_t> qu(d.count, d.dim, DistanceType_L2Expanded, bp, devices, 1, DistributionMode_SINGLE_GPU);
        qu.start(); qu.add_chunk_quantize(base_h.data(), d.count, -1, d.ids.data()); qu.build();
        std::vector<int8_t> ci(dim); std::vector<uint8_t> cu(dim);
        qi.quantize_query(query_h.data(), 1, ci.data());
        qu.quantize_query(query_h.data(), 1, cu.data());
        for (uint32_t j = 0; j < dim; ++j) if ((int)cu[j] != (int)ci[j] + 128) ++mism;
        qi.destroy(); qu.destroy();
    }

    printf("[repro-f16] +128 mismatches: %d / %u dims (0 => uint8==int8+128, L2-invariant)\n", mism, dim);
    printf("[repro-f16] f16->int8  recall@%u = %.4f\n", k, r_int8);
    printf("[repro-f16] f16->uint8 recall@%u = %.4f\n", k, r_uint8);
    printf("[repro-f16] VERDICT: int8 high + uint8 low + 0 mismatches => cuVS uint8 bug (f16 source)\n");

    ASSERT_TRUE(r_int8 > 0.5);  // f16->int8 quantize recall should be reasonable
    ASSERT_TRUE(mism == 0);     // uint8 codes must equal int8 codes + 128
}

TEST(GpuIvfPqTest, ParallelAddChunkWithIds) {
    const uint32_t dimension = 16;
    const uint64_t count_per_chunk = 500;
    const uint64_t total_count = count_per_chunk * 2;
    std::vector<float> chunk1(count_per_chunk * dimension);
    std::vector<float> chunk2(count_per_chunk * dimension);
    std::vector<int64_t> ids1(count_per_chunk);
    std::vector<int64_t> ids2(count_per_chunk);

    for (size_t i = 0; i < count_per_chunk; ++i) {
        for (size_t j = 0; j < dimension; ++j) {
            chunk1[i * dimension + j] = (float)rand() / RAND_MAX;
            chunk2[i * dimension + j] = (float)rand() / RAND_MAX;
        }
        ids1[i] = (int64_t)(1000 + count_per_chunk - 1 - i);
        ids2[i] = (int64_t)(5000 + count_per_chunk - 1 - i);
    }

    std::vector<int> devices = {0};
    ivf_pq_build_params_t bp = ivf_pq_build_params_default();
    bp.n_lists = 100;
    gpu_ivf_pq_t<float, float> index(total_count, dimension, DistanceType_L2Expanded, bp, devices, 1, DistributionMode_SINGLE_GPU);
    index.start();

    std::thread t1([&]() { index.add_chunk(chunk1.data(), count_per_chunk, -1, ids1.data()); });
    std::thread t2([&]() { index.add_chunk(chunk2.data(), count_per_chunk, -1, ids2.data()); });
    t1.join();
    t2.join();

    index.build();

    std::vector<float> queries(chunk2.begin(), chunk2.begin() + dimension);
    ivf_pq_search_params_t sp = ivf_pq_search_params_default();
    auto result = index.search(queries.data(), 1, dimension, 5, sp);

    ASSERT_EQ(result.neighbors[0], ids2[0]);

    index.destroy();
}

TEST(GpuIvfPqTest, SaveAndLoadFromFile) {
    const uint32_t dimension = 4;
    const uint64_t count = 4;
    std::vector<float> dataset = {
        0.0, 0.0, 0.0, 0.0,
        1.0, 1.0, 1.0, 1.0,
        10.0, 10.0, 10.0, 10.0,
        11.0, 11.0, 11.0, 11.0
    };
    std::string filename = "test_ivf_pq.bin";
    std::vector<int> devices = {0};

    // 1. Build and Save
    {
        ivf_pq_build_params_t bp = ivf_pq_build_params_default();
        bp.n_lists = 2;
        bp.m = 2;
        gpu_ivf_pq_t<float, float> index(dataset.data(), count, dimension, DistanceType_L2Expanded, bp, devices, 1, DistributionMode_SINGLE_GPU);
        index.start();
        index.build();
        index.save(filename);
        index.destroy();
    }

    // 2. Load and Search
    {
        ivf_pq_build_params_t bp = ivf_pq_build_params_default();
        bp.n_lists = 2;
        bp.m = 2;
        gpu_ivf_pq_t<float, float> index(filename, dimension, DistanceType_L2Expanded, bp, devices, 1, DistributionMode_SINGLE_GPU);
        index.start();
        index.load(filename);
        
        std::vector<float> queries = {10.5, 10.5, 10.5, 10.5};
        ivf_pq_search_params_t sp = ivf_pq_search_params_default();
        sp.n_probes = 2;
        auto result = index.search(queries.data(), 1, dimension, 2, sp);
        
        ASSERT_EQ(result.neighbors.size(), (size_t)2);
        ASSERT_TRUE(result.neighbors[0] == 2 || result.neighbors[0] == 3);

        index.destroy();
    }

    std::remove(filename.c_str());
}

TEST(GpuIvfPqTest, ManualShardedSearch) {
    const uint32_t dimension = 16;
    const uint64_t count = 1000;
    std::vector<float> dataset(count * dimension);
    for (size_t i = 0; i < dataset.size(); ++i) dataset[i] = (float)rand() / RAND_MAX;
    
    int dev_count = gpu_get_device_count();
    if (dev_count < 2) {
        TEST_LOG("Skipping ManualShardedSearch: Need at least 2 GPUs");
        return;
    }
    if (dev_count > 4) dev_count = 4;
    std::vector<int> devices(dev_count);
    gpu_get_device_list(devices.data(), dev_count);

    ivf_pq_build_params_t bp = ivf_pq_build_params_default();
    bp.n_lists = 50;
    bp.m = 8;
    gpu_ivf_pq_t<float, float> index(dataset.data(), count, dimension, DistanceType_L2Expanded, bp, devices, 1, DistributionMode_SHARDED);
    index.start();
    index.build();
    
    std::vector<float> queries(dataset.begin(), dataset.begin() + dimension);
    ivf_pq_search_params_t sp = ivf_pq_search_params_default();
    auto result = index.search(queries.data(), 1, dimension, 5, sp);

    ASSERT_EQ(result.neighbors.size(), (size_t)5);
    ASSERT_EQ(result.neighbors[0], 0);

    index.destroy();
}

TEST(GpuIvfPqTest, ManualShardedSearchWithIds) {
    const uint32_t dimension = 16;
    const uint64_t count = 1000;
    std::vector<float> dataset(count * dimension);
    std::vector<int64_t> ids(count);
    for (size_t i = 0; i < dataset.size(); ++i) dataset[i] = (float)rand() / RAND_MAX;
    for (size_t i = 0; i < count; ++i) ids[i] = (int64_t)(i + 20000);
    
    int dev_count = gpu_get_device_count();
    if (dev_count < 2) {
        TEST_LOG("Skipping ManualShardedSearchWithIds: Need at least 2 GPUs");
        return;
    }
    if (dev_count > 4) dev_count = 4;
    std::vector<int> devices(dev_count);
    gpu_get_device_list(devices.data(), dev_count);

    ivf_pq_build_params_t bp = ivf_pq_build_params_default();
    bp.n_lists = 50;
    bp.m = 8;
    gpu_ivf_pq_t<float, float> index(dataset.data(), count, dimension, DistanceType_L2Expanded, bp, devices, 1, DistributionMode_SHARDED, ids.data());
    index.start();
    index.build();
    
    std::vector<float> queries(dataset.begin(), dataset.begin() + dimension);
    ivf_pq_search_params_t sp = ivf_pq_search_params_default();
    auto result = index.search(queries.data(), 1, dimension, 5, sp);

    ASSERT_EQ(result.neighbors.size(), (size_t)5);
    ASSERT_EQ(result.neighbors[0], 20000);

    index.destroy();
}

TEST(GpuIvfPqTest, ManualShardedGetCenters) {
    const uint32_t dimension = 16;
    const uint64_t count = 1000;
    std::vector<float> dataset(count * dimension);
    for (size_t i = 0; i < dataset.size(); ++i) dataset[i] = (float)rand() / RAND_MAX;
    
    int dev_count = gpu_get_device_count();
    if (dev_count < 2) {
        TEST_LOG("Skipping ManualShardedGetCenters: Need at least 2 GPUs");
        return;
    }
    if (dev_count > 4) dev_count = 4;
    std::vector<int> devices(dev_count);
    gpu_get_device_list(devices.data(), dev_count);

    ivf_pq_build_params_t bp = ivf_pq_build_params_default();
    bp.n_lists = 50;
    bp.m = 8;
    gpu_ivf_pq_t<float, float> index(dataset.data(), count, dimension, DistanceType_L2Expanded, bp, devices, 1, DistributionMode_SHARDED);
    index.start();
    index.build();
    
    auto centers = index.get_centers();
    // In sharded mode, get_centers returns the cluster centers from a SINGLE
    // shard (n_lists rows × rot_dim cols, with the squared-norm/padding stripped
    // — see ivf_pq.hpp::get_centers and commit d4e0409d1). rot_dim is the
    // original dim rounded up to a multiple of pq_dim (m). For this test
    // dim=16, m=8, so rot_dim=16. Expected: n_lists * rot_dim = 50 * 16 = 800.
    ASSERT_EQ(centers.size(), (size_t)800);

    index.destroy();
}

TEST(GpuIvfPqTest, ReplicatedModeSimulation) {
    const uint32_t dimension = 16;
    const uint64_t count = 1000;
    std::vector<float> dataset(count * dimension);
    for (size_t i = 0; i < dataset.size(); ++i) dataset[i] = (float)rand() / RAND_MAX;
    
    int dev_count = gpu_get_device_count();
    if (dev_count > 4) dev_count = 4;
    std::vector<int> devices(dev_count);
    gpu_get_device_list(devices.data(), dev_count);

    ivf_pq_build_params_t bp = ivf_pq_build_params_default();
    bp.n_lists = 100;
    bp.m = 8;
    gpu_ivf_pq_t<float, float> index(dataset.data(), count, dimension, DistanceType_L2Expanded, bp, devices, 1, DistributionMode_REPLICATED);
    index.start();
    index.build();
    std::vector<float> queries(dataset.begin(), dataset.begin() + dimension);
    ivf_pq_search_params_t sp = ivf_pq_search_params_default();
    auto result = index.search(queries.data(), 1, dimension, 5, sp);

    ASSERT_EQ(result.neighbors.size(), (size_t)5);
    ASSERT_EQ(result.neighbors[0], 0);

    index.destroy();
}

TEST(GpuIvfPqTest, ExtendWithoutHostIds) {
    const uint32_t dimension = 16;
    const uint64_t n_base = 100;
    const uint64_t n_ext  = 50;

    // Base dataset: vector i has all components = i
    std::vector<float> dataset(n_base * dimension);
    for (uint64_t i = 0; i < n_base; ++i)
        for (uint32_t j = 0; j < dimension; ++j)
            dataset[i * dimension + j] = (float)i;

    std::vector<int> devices = {0};
    ivf_pq_build_params_t bp = ivf_pq_build_params_default();
    bp.n_lists = 10;
    bp.m = 8;
    gpu_ivf_pq_t<float, float> index(dataset.data(), n_base, dimension,
                              DistanceType_L2Expanded, bp, devices, 1,
                              DistributionMode_SINGLE_GPU);
    index.start();
    index.build();

    // Extended vectors: all components = 500.5 (outside trained range [0..99])
    std::vector<float> ext(n_ext * dimension);
    for (uint64_t i = 0; i < n_ext; ++i)
        for (uint32_t j = 0; j < dimension; ++j)
            ext[i * dimension + j] = 500.5f;

    index.extend(ext.data(), n_ext, nullptr);

    ASSERT_EQ((uint64_t)index.len(), n_base + n_ext);

    ivf_pq_search_params_t sp = ivf_pq_search_params_default();
    sp.n_probes = 10;

    // PQ is approximate, and after extend the encoded extended vectors can
    // shift the per-list ranking enough that near-tied base vectors swap
    // top-1. Assert top-k membership rather than top-1 equality — that still
    // proves both base and extended vectors are searchable post-extend.
    const uint32_t k = 5;

    // Query near base: vector 0 should be in the top-k.
    std::vector<float> q0(dimension, 0.0f);
    auto r0 = index.search(q0.data(), 1, dimension, k, sp);
    bool found_zero = false;
    for (size_t i = 0; i < r0.neighbors.size(); ++i) {
        if (r0.neighbors[i] == (int64_t)0) { found_zero = true; break; }
    }
    ASSERT_TRUE(found_zero);

    // Query exactly at extended set: at least one of the top-k should be an
    // extended vector (IDs in [n_base, n_base + n_ext)). The 50 extended
    // vectors are identical so any of them is a valid hit.
    std::vector<float> q50(dimension, 500.5f);
    auto r500 = index.search(q50.data(), 1, dimension, k, sp);
    bool found_ext = false;
    for (size_t i = 0; i < r500.neighbors.size(); ++i) {
        int64_t id = r500.neighbors[i];
        if (id >= (int64_t)n_base && id < (int64_t)(n_base + n_ext)) {
            found_ext = true; break;
        }
    }
    ASSERT_TRUE(found_ext);

    index.destroy();
}

TEST(GpuIvfPqTest, ExtendWithHostIds) {
    const uint32_t dimension = 16;
    const uint64_t n_base = 100;
    const uint64_t n_ext  = 50;

    std::vector<float> dataset(n_base * dimension);
    std::vector<int64_t> base_ids(n_base);
    for (uint64_t i = 0; i < n_base; ++i) {
        for (uint32_t j = 0; j < dimension; ++j)
            dataset[i * dimension + j] = (float)i;
        base_ids[i] = (int64_t)(1000 + i);  // external IDs 1000..1099
    }

    std::vector<int> devices = {0};
    ivf_pq_build_params_t bp = ivf_pq_build_params_default();
    bp.n_lists = 10;
    bp.m = 8;
    gpu_ivf_pq_t<float, float> index(dataset.data(), n_base, dimension,
                              DistanceType_L2Expanded, bp, devices, 1,
                              DistributionMode_SINGLE_GPU, base_ids.data());
    index.start();
    index.build();

    std::vector<float> ext(n_ext * dimension);
    std::vector<int64_t> ext_ids(n_ext);
    for (uint64_t i = 0; i < n_ext; ++i) {
        for (uint32_t j = 0; j < dimension; ++j)
            ext[i * dimension + j] = 500.5f;  // outside trained range [0..99]
        ext_ids[i] = (int64_t)(2000 + i);  // external IDs 2000..2049
    }
    index.extend(ext.data(), n_ext, ext_ids.data());

    ASSERT_EQ((uint64_t)index.len(), n_base + n_ext);

    ivf_pq_search_params_t sp = ivf_pq_search_params_default();
    sp.n_probes = 10;

    // Query near base: expect host ID 1000
    std::vector<float> q0(dimension, 0.0f);
    auto r0 = index.search(q0.data(), 1, dimension, 1, sp);
    ASSERT_GE(r0.neighbors[0], (int64_t)1000);
    ASSERT_LE(r0.neighbors[0], (int64_t)1100);

    // Query exactly at extended set: expect host ID in [2000, 2050)
    std::vector<float> q50(dimension, 500.5f);
    auto r500 = index.search(q50.data(), 1, dimension, 1, sp);
    ASSERT_GE(r500.neighbors[0], (int64_t)2000);
    ASSERT_TRUE(r500.neighbors[0] < (int64_t)2050);

    index.destroy();
}

TEST(GpuIvfPqTest, ExtendReplicatedWithHostIds) {
    const uint32_t dimension = 16;
    const uint64_t n_base = 100;
    const uint64_t n_ext  = 50;

    int dev_count = gpu_get_device_count();
    if (dev_count > 4) dev_count = 4;
    std::vector<int> devices(dev_count);
    gpu_get_device_list(devices.data(), dev_count);

    std::vector<float> dataset(n_base * dimension);
    std::vector<int64_t> base_ids(n_base);
    for (uint64_t i = 0; i < n_base; ++i) {
        for (uint32_t j = 0; j < dimension; ++j)
            dataset[i * dimension + j] = (float)i;
        base_ids[i] = (int64_t)(1000 + i);
    }

    ivf_pq_build_params_t bp = ivf_pq_build_params_default();
    bp.n_lists = 10;
    bp.m = 8;
    gpu_ivf_pq_t<float, float> index(dataset.data(), n_base, dimension,
                              DistanceType_L2Expanded, bp, devices, 1,
                              DistributionMode_REPLICATED, base_ids.data());
    index.start();
    index.build();

    std::vector<float> ext(n_ext * dimension);
    std::vector<int64_t> ext_ids(n_ext);
    for (uint64_t i = 0; i < n_ext; ++i) {
        for (uint32_t j = 0; j < dimension; ++j)
            ext[i * dimension + j] = 50.5f;  // within trained range [0..99]
        ext_ids[i] = (int64_t)(2000 + i);
    }
    index.extend(ext.data(), n_ext, ext_ids.data());

    ASSERT_EQ((uint64_t)index.len(), n_base + n_ext);

    ivf_pq_search_params_t sp = ivf_pq_search_params_default();
    sp.n_probes = 10;

    index.destroy();
}

TEST(GpuIvfPqTest, ExtendShardedWithHostIds) {
    const uint32_t dimension = 2;
    const uint64_t n_base = 200;
    const uint64_t n_ext  = 50;

    int dev_count = gpu_get_device_count();
    if (dev_count < 2) return; // Need at least 2 GPUs for sharded test
    if (dev_count > 4) dev_count = 4;
    std::vector<int> devices(dev_count);
    gpu_get_device_list(devices.data(), dev_count);

    std::vector<float> dataset(n_base * dimension);
    std::vector<int64_t> base_ids(n_base);
    for (uint64_t i = 0; i < n_base; ++i) {
        dataset[i * dimension]     = (float)(i % 100);
        dataset[i * dimension + 1] = (float)(i % 100);
        base_ids[i] = (int64_t)(1000 + i);
    }

    ivf_pq_build_params_t bp = ivf_pq_build_params_default();
    bp.n_lists = 10;
    gpu_ivf_pq_t<float, float> index(dataset.data(), n_base, dimension,
                                DistanceType_L2Expanded, bp, devices, 1,
                                DistributionMode_SHARDED, base_ids.data());
    index.start();
    index.build();

    std::vector<float> ext(n_ext * dimension);
    std::vector<int64_t> ext_ids(n_ext);
    for (uint64_t i = 0; i < n_ext; ++i) {
        ext[i * dimension]     = 500.5f;
        ext[i * dimension + 1] = 500.5f;
        ext_ids[i] = (int64_t)(2000 + i);
    }
    index.extend(ext.data(), n_ext, ext_ids.data());

    ASSERT_EQ((uint64_t)index.len(), n_base + n_ext);

    ivf_pq_search_params_t sp = ivf_pq_search_params_default();
    sp.n_probes = 10;

    // Query exactly at extended set: expect host ID in [2000, 2050)
    std::vector<float> q50 = {500.5f, 500.5f};
    auto r = index.search(q50.data(), 1, dimension, 1, sp);
    ASSERT_GE(r.neighbors[0], (int64_t)2000);
    ASSERT_LT(r.neighbors[0], (int64_t)2050);

    index.destroy();
}

TEST(GpuIvfPqTest, ExtendShardedWithoutHostIds) {
    const uint32_t dimension = 2;
    const uint64_t n_base = 200;
    const uint64_t n_ext  = 50;

    int dev_count = gpu_get_device_count();
    if (dev_count < 2) return; // Need at least 2 GPUs for sharded test
    if (dev_count > 4) dev_count = 4;
    std::vector<int> devices(dev_count);
    gpu_get_device_list(devices.data(), dev_count);

    std::vector<float> dataset(n_base * dimension);
    for (uint64_t i = 0; i < n_base; ++i) {
        dataset[i * dimension]     = (float)(i % 100);
        dataset[i * dimension + 1] = (float)(i % 100);
    }

    ivf_pq_build_params_t bp = ivf_pq_build_params_default();
    bp.n_lists = 10;
    gpu_ivf_pq_t<float, float> index(dataset.data(), n_base, dimension,
                                DistanceType_L2Expanded, bp, devices, 1,
                                DistributionMode_SHARDED, nullptr);
    index.start();
    index.build();

    std::vector<float> ext(n_ext * dimension);
    for (uint64_t i = 0; i < n_ext; ++i) {
        ext[i * dimension]     = 500.5f;
        ext[i * dimension + 1] = 500.5f;
    }
    index.extend(ext.data(), n_ext, nullptr);

    ASSERT_EQ((uint64_t)index.len(), n_base + n_ext);

    ivf_pq_search_params_t sp = ivf_pq_search_params_default();
    sp.n_probes = 10;

    // Query exactly at extended set: expect sequential ID in [n_base, n_base+n_ext)
    std::vector<float> q50 = {500.5f, 500.5f};
    auto r = index.search(q50.data(), 1, dimension, 1, sp);
    ASSERT_GE(r.neighbors[0], (int64_t)n_base);
    ASSERT_LT(r.neighbors[0], (int64_t)(n_base + n_ext));

    index.destroy();
}

// Pre-filtered search tests — mirrors GpuCagraTest::FilteredSearch* pattern.
// IVF-PQ is a lossy approximate index, so tests assert set membership rather
// than exact top-k ordering. dimension=8 with m=4 gives pq_dim=8, pq_len=2.
TEST(GpuIvfPqTest, FilteredSearchExcludesForbiddenCategory) {
    const uint32_t dimension = 8;
    const uint64_t count = 200;
    std::vector<float> dataset(count * dimension);
    // ID 0, 1, 2 are the distinguishable close vectors.
    for (uint32_t j = 0; j < dimension; ++j) dataset[0 * dimension + j] = 1.0f;
    for (uint32_t j = 0; j < dimension; ++j) dataset[1 * dimension + j] = 2.0f;
    for (uint32_t j = 0; j < dimension; ++j) dataset[2 * dimension + j] = 3.0f;
    for (uint64_t i = 3; i < count; ++i)
        for (uint32_t j = 0; j < dimension; ++j)
            dataset[i * dimension + j] = 1e4f + (float)i;

    std::vector<int64_t> cats(count, 99);
    cats[0] = 10; cats[1] = 20; cats[2] = 30;

    std::vector<int> devices = {0};
    ivf_pq_build_params_t bp = ivf_pq_build_params_default();
    bp.n_lists = 4;
    bp.m = 4;
    gpu_ivf_pq_t<float, float> index(dataset.data(), count, dimension,
                              DistanceType_L2Expanded, bp, devices, 1,
                              DistributionMode_SINGLE_GPU);
    index.start();
    index.set_filter_columns("[{\"name\":\"cat\",\"type\":1}]", count);
    index.add_filter_chunk(0, cats.data(), nullptr, count);
    index.build();

    std::vector<float> query(dimension, 1.0f);  // closest to ID 0
    ivf_pq_search_params_t sp = ivf_pq_search_params_default();
    sp.n_probes = 4;

    // Filter cat != 10 — ID 0 must NOT appear in any result slot.
    auto filtered = index.search_with_filter(
        query.data(), 1, dimension, 3, sp,
        "[{\"col\":0,\"op\":\"!=\",\"val\":10}]");
    for (size_t i = 0; i < filtered.neighbors.size(); ++i) {
        ASSERT_NE(filtered.neighbors[i], 0LL);
    }

    // IN [30] — top-1 must be ID 2 (the only cat=30 entry).
    auto in_pred = index.search_with_filter(
        query.data(), 1, dimension, 1, sp,
        "[{\"col\":0,\"op\":\"in\",\"vals\":[30]}]");
    ASSERT_EQ(in_pred.neighbors[0], 2LL);

    index.destroy();
}

TEST(GpuIvfPqTest, FilteredSearchCombinesWithDeleteBitset) {
    const uint32_t dimension = 8;
    const uint64_t count = 200;
    std::vector<float> dataset(count * dimension);
    for (uint32_t j = 0; j < dimension; ++j) dataset[0 * dimension + j] = 1.0f;
    for (uint32_t j = 0; j < dimension; ++j) dataset[1 * dimension + j] = 2.0f;
    for (uint32_t j = 0; j < dimension; ++j) dataset[2 * dimension + j] = 3.0f;
    for (uint64_t i = 3; i < count; ++i)
        for (uint32_t j = 0; j < dimension; ++j)
            dataset[i * dimension + j] = 1e4f + (float)i;

    std::vector<int64_t> cats(count, 99);
    cats[0] = 10; cats[1] = 20; cats[2] = 30;

    std::vector<int> devices = {0};
    ivf_pq_build_params_t bp = ivf_pq_build_params_default();
    bp.n_lists = 4;
    bp.m = 4;
    gpu_ivf_pq_t<float, float> index(dataset.data(), count, dimension,
                              DistanceType_L2Expanded, bp, devices, 1,
                              DistributionMode_SINGLE_GPU);
    index.start();
    index.set_filter_columns("[{\"name\":\"cat\",\"type\":1}]", count);
    index.add_filter_chunk(0, cats.data(), nullptr, count);
    index.build();

    index.delete_id(1);

    std::vector<float> query(dimension, 1.0f);
    ivf_pq_search_params_t sp = ivf_pq_search_params_default();
    sp.n_probes = 4;
    // limit=5 deliberately exceeds the number of valid rows (2: IDs 0 and 2;
    // ID 1 is soft-deleted). Exercises the host-side post-filter in
    // apply_host_post_filter_locked (index_base.hpp), which was added to defeat
    // cuVS IVF-PQ's bitset_filter padding quirk: without it, the 3 extra
    // result slots would be filled with filter-excluded (cat=99) rows rather
    // than the -1 sentinel.
    const uint32_t k = 5;
    auto result = index.search_with_filter(
        query.data(), 1, dimension, k, sp,
        "[{\"col\":0,\"op\":\"in\",\"vals\":[10, 20, 30]}]");
    ASSERT_EQ(result.neighbors.size(), (size_t)k);

    bool saw_0 = false, saw_2 = false;
    int valid_slots = 0;
    for (size_t i = 0; i < result.neighbors.size(); ++i) {
        ASSERT_NE(result.neighbors[i], 1LL);  // never the deleted ID
        if (result.neighbors[i] == -1) continue;
        ++valid_slots;
        // Only IDs that pass (cat IN {10,20,30}) AND are not deleted may appear.
        // A cat=99 ID leaking here would indicate the post-filter failed.
        ASSERT_TRUE(result.neighbors[i] == 0LL || result.neighbors[i] == 2LL);
        if (result.neighbors[i] == 0LL) saw_0 = true;
        if (result.neighbors[i] == 2LL) saw_2 = true;
    }
    ASSERT_TRUE(saw_0);
    ASSERT_TRUE(saw_2);
    ASSERT_EQ(valid_slots, 2);  // exactly the 2 filter-matching, non-deleted rows

    index.destroy();
}

TEST(GpuIvfPqTest, FilteredSearchEmptyPredsMatchesUnfiltered) {
    const uint32_t dimension = 8;
    const uint64_t count = 200;
    std::vector<float> dataset(count * dimension);
    for (uint32_t j = 0; j < dimension; ++j) dataset[0 * dimension + j] = 1.0f;
    for (uint32_t j = 0; j < dimension; ++j) dataset[1 * dimension + j] = 2.0f;
    for (uint32_t j = 0; j < dimension; ++j) dataset[2 * dimension + j] = 3.0f;
    for (uint64_t i = 3; i < count; ++i)
        for (uint32_t j = 0; j < dimension; ++j)
            dataset[i * dimension + j] = 1e4f + (float)i;

    std::vector<int64_t> cats(count, 99);
    cats[0] = 10; cats[1] = 20; cats[2] = 30;

    std::vector<int> devices = {0};
    ivf_pq_build_params_t bp = ivf_pq_build_params_default();
    bp.n_lists = 4;
    bp.m = 4;
    gpu_ivf_pq_t<float, float> index(dataset.data(), count, dimension,
                              DistanceType_L2Expanded, bp, devices, 1,
                              DistributionMode_SINGLE_GPU);
    index.start();
    index.set_filter_columns("[{\"name\":\"cat\",\"type\":1}]", count);
    index.add_filter_chunk(0, cats.data(), nullptr, count);
    index.build();

    std::vector<float> query(dimension, 1.0f);
    ivf_pq_search_params_t sp = ivf_pq_search_params_default();
    sp.n_probes = 4;
    auto unfiltered = index.search(query.data(), 1, dimension, 3, sp);
    auto empty_pred = index.search_with_filter(query.data(), 1, dimension, 3, sp, "");

    ASSERT_EQ(unfiltered.neighbors[0], empty_pred.neighbors[0]);
    ASSERT_EQ(unfiltered.neighbors[1], empty_pred.neighbors[1]);
    ASSERT_EQ(unfiltered.neighbors[2], empty_pred.neighbors[2]);

    index.destroy();
}

// Regression test for the k > index_size cuVS rejection that erictest/21
// surfaced via the Go-side over-fetch path (apply_indices.go:84 5× factor on
// small limits). search_internal now clamps to effective_k = min(limit, shard_sz)
// and pads the tail with (-1, FLT_MAX). See filter.hpp helpers.
TEST(GpuIvfPqTest, KExceedsIndexSizeClampsAndPads) {
    const uint32_t dimension = 8;
    const uint64_t count = 20;
    std::vector<float> dataset(count * dimension);
    for (size_t i = 0; i < count; ++i) {
        for (size_t j = 0; j < dimension; ++j) {
            dataset[i * dimension + j] = static_cast<float>(i + 1);
        }
    }

    std::vector<int> devices = {0};
    ivf_pq_build_params_t bp = ivf_pq_build_params_default();
    bp.n_lists = 2;
    bp.m = 2;
    bp.bits_per_code = 8;
    gpu_ivf_pq_t<float, float> index(dataset.data(), count, dimension, DistanceType_L2Expanded,
                              bp, devices, 1, DistributionMode_SINGLE_GPU);
    index.start();
    index.build();

    // Query near id=10 (vector value 11). limit=25 > count=20 — cuVS would
    // reject without the clamp.
    std::vector<float> query(dimension, 11.0f);
    const uint32_t limit = 25;
    ivf_pq_search_params_t sp = ivf_pq_search_params_default();
    sp.n_probes = 2;

    auto result = index.search(query.data(), 1, dimension, limit, sp);

    // Buffer shape preserved.
    ASSERT_EQ(result.neighbors.size(), (size_t)limit);
    ASSERT_EQ(result.distances.size(), (size_t)limit);

    // The first 20 slots should all be valid (in [0, 20)). cuVS may or may
    // not return them in true L2 order under PQ approximation, so we just
    // assert they're in range and unique.
    std::vector<int64_t> seen;
    for (uint32_t i = 0; i < count; ++i) {
        int64_t n = result.neighbors[i];
        ASSERT_GE(n, 0);
        ASSERT_LT(n, (int64_t)count);
        seen.push_back(n);
    }
    std::sort(seen.begin(), seen.end());
    for (uint32_t i = 1; i < count; ++i) {
        ASSERT_NE(seen[i], seen[i - 1]);
    }

    // Pad slots [20, 25) MUST be (-1, FLT_MAX).
    for (uint32_t i = count; i < limit; ++i) {
        ASSERT_EQ(result.neighbors[i], (int64_t)-1);
        ASSERT_EQ(result.distances[i], std::numeric_limits<float>::max());
    }

    index.destroy();
}

// Multi-query variant — exercises the per-row strided scatter in
// scatter_with_padding (production uses num_queries=1, so this is the only
// guard against the row-stride bug class). Each query row's tail slots must
// independently land at -1 / FLT_MAX.
TEST(GpuIvfPqTest, MultiQueryKExceedsIndexSize) {
    const uint32_t dimension = 8;
    const uint64_t count = 20;
    std::vector<float> dataset(count * dimension);
    for (size_t i = 0; i < count; ++i) {
        for (size_t j = 0; j < dimension; ++j) {
            dataset[i * dimension + j] = static_cast<float>(i + 1);
        }
    }

    std::vector<int> devices = {0};
    ivf_pq_build_params_t bp = ivf_pq_build_params_default();
    bp.n_lists = 2;
    bp.m = 2;
    bp.bits_per_code = 8;
    gpu_ivf_pq_t<float, float> index(dataset.data(), count, dimension, DistanceType_L2Expanded,
                              bp, devices, 1, DistributionMode_SINGLE_GPU);
    index.start();
    index.build();

    const uint64_t num_queries = 4;
    const uint32_t limit = 25;
    std::vector<float> queries(num_queries * dimension);
    for (uint64_t q = 0; q < num_queries; ++q) {
        const float v = static_cast<float>(2 * q + 3);  // targets ids ~2, 4, 6, 8
        for (uint32_t j = 0; j < dimension; ++j) {
            queries[q * dimension + j] = v;
        }
    }

    ivf_pq_search_params_t sp = ivf_pq_search_params_default();
    sp.n_probes = 2;

    auto result = index.search(queries.data(), num_queries, dimension, limit, sp);

    ASSERT_EQ(result.neighbors.size(), (size_t)(num_queries * limit));
    ASSERT_EQ(result.distances.size(), (size_t)(num_queries * limit));

    // Per-query row: first 20 slots valid in [0, 20), last 5 slots sentinel.
    for (uint64_t q = 0; q < num_queries; ++q) {
        for (uint32_t i = 0; i < count; ++i) {
            int64_t n = result.neighbors[q * limit + i];
            ASSERT_GE(n, 0);
            ASSERT_LT(n, (int64_t)count);
        }
        for (uint32_t i = count; i < limit; ++i) {
            ASSERT_EQ(result.neighbors[q * limit + i], (int64_t)-1);
            ASSERT_EQ(result.distances[q * limit + i], std::numeric_limits<float>::max());
        }
    }

    index.destroy();
}

// Slots past the allowed rows are (-1, FLT_MAX); only allowed ids appear.
// make_cbitmap lays out keys as MO_MEMBERSHIP_CBITMAP ([base][nbits][words],
// see cgo/membership.h), based at the smallest key, as docfilter builds it.
static std::vector<uint64_t> make_cbitmap(const std::vector<int64_t>& keys) {
    const uint64_t base = (uint64_t)*std::min_element(keys.begin(), keys.end());
    const uint64_t nbits = (uint64_t)*std::max_element(keys.begin(), keys.end()) - base + 1;
    std::vector<uint64_t> payload(2 + (nbits + 63) / 64, 0);
    payload[0] = base;
    payload[1] = nbits;
    for (auto k : keys) payload[2 + ((uint64_t)k - base) / 64] |= uint64_t(1) << (((uint64_t)k - base) % 64);
    return payload;
}

static void expect_only_allowed_ivfpq(const std::vector<int64_t>& n, const std::vector<float>& d,
                                uint32_t limit, const std::vector<int64_t>& allowed) {
    ASSERT_EQ(n.size(), (size_t)limit);
    for (uint32_t i = 0; i < limit; ++i) {
        if (i < allowed.size()) {
            ASSERT_TRUE(std::find(allowed.begin(), allowed.end(), n[i]) != allowed.end());
            ASSERT_TRUE(std::isfinite(d[i]));
        } else {
            ASSERT_EQ(n[i], (int64_t)-1);
            ASSERT_EQ(d[i], std::numeric_limits<float>::max());
        }
    }
}

// A filter that admits fewer rows than k returns those rows, then sentinels.
TEST(GpuIvfPqTest, FilterAdmittingFewerThanKPadsWithSentinels) {
    const uint32_t dimension = 8;
    const uint64_t count = 200;
    std::vector<float> dataset(count * dimension);
    for (uint64_t i = 0; i < count; ++i)
        for (uint32_t j = 0; j < dimension; ++j)
            dataset[i * dimension + j] = (float)i;
    std::vector<int64_t> cats(count, 1);
    cats[count - 2] = 2;
    cats[count - 1] = 2;

    std::vector<int> devices = {0};
    ivf_pq_build_params_t bp = ivf_pq_build_params_default();
    bp.n_lists = 4;
    bp.m = 4;
    gpu_ivf_pq_t<float, float> index(dataset.data(), count, dimension, DistanceType_L2Expanded, bp, devices, 1, DistributionMode_SINGLE_GPU);
    index.start();
    index.set_filter_columns("[{\"name\":\"cat\",\"type\":1}]", count);
    index.add_filter_chunk(0, cats.data(), nullptr, count);
    index.build();

    std::vector<float> query(dimension, 0.0f);
    ivf_pq_search_params_t sp = ivf_pq_search_params_default();
    sp.n_probes = 4;
    const uint32_t limit = 5;
    auto r = index.search_with_filter(query.data(), 1, dimension, limit, sp,
                                      "[{\"col\":0,\"op\":\"=\",\"val\":2}]");
    expect_only_allowed_ivfpq(r.neighbors, r.distances, limit, {(int64_t)count - 1, (int64_t)count - 2});
    index.destroy();
}

// The filter admits half the rows, none of them in the one probed list: every
// slot is a sentinel, not a filter-excluded row.
TEST(GpuIvfPqTest, FilterEmptyInProbedListsPadsWithSentinels) {
    const uint32_t dimension = 8;
    const uint64_t count = 200;
    std::vector<float> dataset(count * dimension);
    for (uint64_t i = 0; i < count; ++i)
        for (uint32_t j = 0; j < dimension; ++j)
            dataset[i * dimension + j] = (float)i;
    std::vector<int64_t> cats(count);
    for (uint64_t i = 0; i < count; ++i) cats[i] = i < count / 2 ? 1 : 2;

    std::vector<int> devices = {0};
    ivf_pq_build_params_t bp = ivf_pq_build_params_default();
    bp.n_lists = 4;
    bp.m = 4;
    gpu_ivf_pq_t<float, float> index(dataset.data(), count, dimension, DistanceType_L2Expanded, bp, devices, 1, DistributionMode_SINGLE_GPU);
    index.start();
    index.set_filter_columns("[{\"name\":\"cat\",\"type\":1}]", count);
    index.add_filter_chunk(0, cats.data(), nullptr, count);
    index.build();

    std::vector<float> query(dimension, 0.0f);
    ivf_pq_search_params_t sp = ivf_pq_search_params_default();
    sp.n_probes = 1;
    const uint32_t limit = 5;
    auto r = index.search_with_filter(query.data(), 1, dimension, limit, sp,
                                      "[{\"col\":0,\"op\":\"=\",\"val\":2}]");
    ASSERT_EQ(r.neighbors.size(), (size_t)limit);
    for (uint32_t i = 0; i < limit; ++i) {
        if (r.neighbors[i] == -1) {
            ASSERT_EQ(r.distances[i], std::numeric_limits<float>::max());
        } else {
            ASSERT_GE(r.neighbors[i], (int64_t)(count / 2));
            ASSERT_TRUE(std::isfinite(r.distances[i]));
        }
    }
    index.destroy();
}

// Deleting all but two rows leaves two results, then sentinels.
TEST(GpuIvfPqTest, DeletesLeavingFewerThanKPadWithSentinels) {
    const uint32_t dimension = 8;
    const uint64_t count = 200;
    std::vector<float> dataset(count * dimension);
    for (uint64_t i = 0; i < count; ++i)
        for (uint32_t j = 0; j < dimension; ++j)
            dataset[i * dimension + j] = (float)i;

    std::vector<int> devices = {0};
    ivf_pq_build_params_t bp = ivf_pq_build_params_default();
    bp.n_lists = 4;
    bp.m = 4;
    gpu_ivf_pq_t<float, float> index(dataset.data(), count, dimension, DistanceType_L2Expanded, bp, devices, 1, DistributionMode_SINGLE_GPU);
    index.start();
    index.build();
    for (uint64_t i = 0; i + 2 < count; ++i) index.delete_id((int64_t)i);

    std::vector<float> query(dimension, 0.0f);
    ivf_pq_search_params_t sp = ivf_pq_search_params_default();
    sp.n_probes = 4;
    const uint32_t limit = 5;
    auto r = index.search(query.data(), 1, dimension, limit, sp);
    expect_only_allowed_ivfpq(r.neighbors, r.distances, limit, {(int64_t)count - 1, (int64_t)count - 2});
    index.destroy();
}

// A membership of external ids (cbitmap and sorted64) is ANDed with the predicates
// and the delete bitset in the search mask; with fewer members than k the rest of
// the page is sentinels, not excluded rows.
TEST(GpuIvfPqTest, FilteredSearchAppliesMembership) {
    const uint32_t dimension = 8;
    const uint64_t count = 200;
    std::vector<float> dataset(count * dimension);
    for (uint64_t i = 0; i < count; ++i)
        for (uint32_t j = 0; j < dimension; ++j)
            dataset[i * dimension + j] = (float)i;
    std::vector<int64_t> ids(count);
    for (uint64_t i = 0; i < count; ++i) ids[i] = 9000 + 2 * (int64_t)i;
    std::vector<int64_t> cats(count, 1);
    cats[150] = 2;

    std::vector<int> devices = {0};
    ivf_pq_build_params_t bp = ivf_pq_build_params_default();
    bp.n_lists = 4;
    bp.m = 4;
    gpu_ivf_pq_t<float, float> index(dataset.data(), count, dimension, DistanceType_L2Expanded, bp, devices, 1,
                                     DistributionMode_SINGLE_GPU, ids.data());
    index.start();
    index.set_filter_columns("[{\"name\":\"cat\",\"type\":1}]", count);
    index.add_filter_chunk(0, cats.data(), nullptr, count);
    index.build();

    std::vector<float> query(dimension, 0.0f);
    ivf_pq_search_params_t sp = ivf_pq_search_params_default();
    sp.n_probes = 4;
    const uint32_t limit = 5;

    // cbitmap: members far from the query are the only rows returned
    std::vector<int64_t> keys = {ids[150], ids[170], ids[199]};
    auto bm = make_cbitmap(keys);
    const mo_membership_t cbitmap{bm.data(), MO_MEMBERSHIP_CBITMAP};
    auto r = index.search_with_filter(query.data(), 1, dimension, limit, sp, "", cbitmap);
    expect_only_allowed_ivfpq(r.neighbors, r.distances, limit, keys);

    // membership AND cat = 1 drops row 150; deleting row 170 leaves row 199
    index.delete_id(ids[170]);
    auto r2 = index.search_with_filter(query.data(), 1, dimension, limit, sp,
                                       "[{\"col\":0,\"op\":\"=\",\"val\":1}]", cbitmap);
    expect_only_allowed_ivfpq(r2.neighbors, r2.distances, limit, {ids[199]});
    ASSERT_EQ(r2.neighbors[0], ids[199]);

    // sorted64 through the quantize async entry
    std::vector<uint64_t> payload = {2, (uint64_t)ids[3], (uint64_t)ids[4]};
    const mo_membership_t sorted64{payload.data(), MO_MEMBERSHIP_SORTED64};
    auto job = index.search_quantize_with_filter_async(query.data(), 1, dimension, limit, sp, "", sorted64);
    auto r3 = index.search_wait(job);
    expect_only_allowed_ivfpq(r3.neighbors, r3.distances, limit, {ids[3], ids[4]});

    // a sorted64 membership AND cat = 1: row 150 (cat 2) and row 170 (deleted) drop out
    std::vector<uint64_t> wide = {(uint64_t)ids[10], (uint64_t)ids[150], (uint64_t)ids[170], (uint64_t)ids[180]};
    std::sort(wide.begin(), wide.end());
    wide.insert(wide.begin(), wide.size());
    const mo_membership_t wide_sorted64{wide.data(), MO_MEMBERSHIP_SORTED64};
    auto r4 = index.search_with_filter(query.data(), 1, dimension, limit, sp,
                                       "[{\"col\":0,\"op\":\"=\",\"val\":1}]", wide_sorted64);
    expect_only_allowed_ivfpq(r4.neighbors, r4.distances, limit, {ids[10], ids[180]});
    ASSERT_EQ(r4.neighbors[0], ids[10]);
    index.destroy();
}

// A SHARDED index prepares one mask per shard; each shard searches with its own.
TEST(GpuIvfPqTest, PreparedBitsetSearchSharded) {
    const uint32_t dimension = 8;
    const uint64_t count = 200;
    std::vector<float> dataset(count * dimension);
    for (uint64_t i = 0; i < count; ++i)
        for (uint32_t j = 0; j < dimension; ++j)
            dataset[i * dimension + j] = (float)i;
    std::vector<int64_t> ids(count);
    for (uint64_t i = 0; i < count; ++i) ids[i] = 9000 + 2 * (int64_t)i;

    std::vector<int> sim2 = {0, 0};  // 2 logical GPUs on physical device 0
    ivf_pq_build_params_t bp = ivf_pq_build_params_default();
    bp.n_lists = 4;
    bp.m = 4;
    gpu_ivf_pq_t<float, float> index(dataset.data(), count, dimension, DistanceType_L2Expanded, bp, sim2, 1,
                                     DistributionMode_SHARDED, ids.data());
    index.start();
    index.build();

    std::vector<float> query(dimension, 0.0f);
    ivf_pq_search_params_t sp = ivf_pq_search_params_default();
    sp.n_probes = 4;
    const uint32_t limit = 5;
    // members on both shards
    std::vector<int64_t> keys = {ids[10], ids[150], ids[199]};
    auto bm = make_cbitmap(keys);
    const mo_membership_t cbitmap{bm.data(), MO_MEMBERSHIP_CBITMAP};

    auto want = index.search_quantize_with_filter(query.data(), 1, dimension, limit, sp, "", cbitmap);
    auto bitset = index.prepare_bitset("", cbitmap);
    std::vector<uint64_t>().swap(bm);  // the bitset does not read the membership
    ASSERT_EQ(bitset->masks.size(), (size_t)2);
    for (int round = 0; round < 2; ++round) {
        auto r = index.search_quantize_with_bitset(query.data(), 1, dimension, limit, sp, bitset.get());
        expect_only_allowed_ivfpq(r.neighbors, r.distances, limit, keys);
        ASSERT_TRUE(r.neighbors == want.neighbors);
    }
    ASSERT_EQ(want.neighbors[0], ids[10]);

    // a bitset with another shard count is refused
    bitset->masks.pop_back();
    ASSERT_THROW(index.search_quantize_with_bitset(query.data(), 1, dimension, limit, sp, bitset.get()),
                 std::invalid_argument);
    index.destroy();
}

// prepare_bitset builds the mask of membership AND predicates once;
// search_quantize_with_bitset reuses it.
TEST(GpuIvfPqTest, PreparedBitsetSearch) {
    const uint32_t dimension = 8;
    const uint64_t count = 200;
    std::vector<float> dataset(count * dimension);
    for (uint64_t i = 0; i < count; ++i)
        for (uint32_t j = 0; j < dimension; ++j)
            dataset[i * dimension + j] = (float)i;
    std::vector<int64_t> ids(count);
    for (uint64_t i = 0; i < count; ++i) ids[i] = 9000 + 2 * (int64_t)i;
    std::vector<int64_t> cats(count, 1);
    cats[150] = 2;

    std::vector<int> devices = {0};
    ivf_pq_build_params_t bp = ivf_pq_build_params_default();
    bp.n_lists = 4;
    bp.m = 4;
    gpu_ivf_pq_t<float, float> index(dataset.data(), count, dimension, DistanceType_L2Expanded, bp, devices, 1,
                                     DistributionMode_SINGLE_GPU, ids.data());
    index.start();
    index.set_filter_columns("[{\"name\":\"cat\",\"type\":1}]", count);
    index.add_filter_chunk(0, cats.data(), nullptr, count);
    index.build();

    std::vector<float> query(dimension, 0.0f);
    ivf_pq_search_params_t sp = ivf_pq_search_params_default();
    sp.n_probes = 4;
    const uint32_t limit = 5;
    const std::string cat1 = "[{\"col\":0,\"op\":\"=\",\"val\":1}]";

    std::vector<int64_t> keys = {ids[150], ids[170], ids[199]};
    auto bm = make_cbitmap(keys);
    const mo_membership_t cbitmap{bm.data(), MO_MEMBERSHIP_CBITMAP};

    // membership AND cat = 1 drops row 150: rows 170, 199, as search_quantize_with_filter
    auto want = index.search_quantize_with_filter(query.data(), 1, dimension, limit, sp, cat1, cbitmap);
    auto bitset = index.prepare_bitset(cat1, cbitmap);
    std::vector<uint64_t>().swap(bm);  // the bitset does not read the membership
    for (int round = 0; round < 2; ++round) {
        auto r = index.search_quantize_with_bitset(query.data(), 1, dimension, limit, sp, bitset.get());
        expect_only_allowed_ivfpq(r.neighbors, r.distances, limit, {ids[170], ids[199]});
        ASSERT_TRUE(r.neighbors == want.neighbors);
    }

    // a running search holds its mask after the bitset is freed
    auto job = index.search_quantize_with_bitset_async(query.data(), 1, dimension, limit, sp, bitset.get());
    bitset.reset();
    auto r2 = index.search_wait(job);
    ASSERT_TRUE(r2.neighbors == want.neighbors);

    // a null bitset and one of another index are refused
    ASSERT_THROW(index.search_quantize_with_bitset(query.data(), 1, dimension, limit, sp, nullptr), std::invalid_argument);
    gpu_ivf_pq_t<float, float> other(dataset.data(), count, dimension, DistanceType_L2Expanded, bp, devices, 1,
                                     DistributionMode_SINGLE_GPU, ids.data());
    other.start();
    other.build();
    auto foreign = other.prepare_bitset("", mo_membership_t{});
    ASSERT_THROW(index.search_quantize_with_bitset(query.data(), 1, dimension, limit, sp, foreign.get()),
                 std::invalid_argument);
    other.destroy();
    index.destroy();
}

TEST(IvfProbedRowsLowerBound, SumsTheSmallestLists) {
    // list sizes 50, 30, 15, 5 summed in descending order
    const int64_t accum[] = {0, 50, 80, 95, 100};
    ASSERT_EQ(matrixone::ivf_probed_rows_lower_bound(accum, 4, 1), 5u);
    ASSERT_EQ(matrixone::ivf_probed_rows_lower_bound(accum, 4, 2), 20u);
    ASSERT_EQ(matrixone::ivf_probed_rows_lower_bound(accum, 4, 4), 100u);
    ASSERT_EQ(matrixone::ivf_probed_rows_lower_bound(accum, 4, 9), 100u);  // n_probes above n_lists
    ASSERT_EQ(matrixone::ivf_probed_rows_lower_bound(accum, 0, 1), 0u);
    ASSERT_EQ(matrixone::ivf_probed_rows_lower_bound<int64_t>(nullptr, 4, 1), 0u);
    // empty lists count: sizes 50, 30, 15, 5, 0, 0; a sum of 0 is the smallest non-empty list
    const int64_t with_empty[] = {0, 50, 80, 95, 100, 100, 100};
    ASSERT_EQ(matrixone::ivf_probed_rows_lower_bound(with_empty, 6, 1), 5u);
    ASSERT_EQ(matrixone::ivf_probed_rows_lower_bound(with_empty, 6, 2), 5u);
    ASSERT_EQ(matrixone::ivf_probed_rows_lower_bound(with_empty, 6, 3), 5u);
    ASSERT_EQ(matrixone::ivf_probed_rows_lower_bound(with_empty, 6, 4), 20u);
    ASSERT_EQ(matrixone::ivf_probed_rows_lower_bound(with_empty, 6, 6), 100u);
    ASSERT_EQ(matrixone::ivf_probed_rows_lower_bound(with_empty, 6, 0), 0u);
    // sizes 100, 3, 0: two probes may select the 3-row and the empty list
    const int64_t one_empty[] = {0, 100, 103, 103};
    ASSERT_EQ(matrixone::ivf_probed_rows_lower_bound(one_empty, 3, 1), 3u);
    ASSERT_EQ(matrixone::ivf_probed_rows_lower_bound(one_empty, 3, 2), 3u);
    const int64_t all_empty[] = {0, 0, 0};
    ASSERT_EQ(matrixone::ivf_probed_rows_lower_bound(all_empty, 2, 1), 0u);
}

// A k above the rows the probed lists hold returns only neighbors: each with the distance an
// every-list search gives it, distinct, finite and ascending. Before the k clamp the same
// searches returned no rows (after smaller searches) or more rows than one list holds.
TEST(GpuIvfPqTest, KAboveProbedRowsReturnsOnlyNeighbors) {
    const uint32_t dimension = 8;
    const uint64_t count = 1000;
    std::vector<float> dataset(count * dimension, 0.0f);
    std::vector<int64_t> ids(count);
    for (uint64_t i = 0; i < count; ++i) {
        dataset[i * dimension] = static_cast<float>(i + 1) / 100.0f;
        ids[i] = static_cast<int64_t>(i + 1);
    }
    std::vector<int> devices = {0};
    std::vector<float> query(dimension, 0.0f);
    for (int order = 0; order < 2; ++order) {
        ivf_pq_build_params_t bp = ivf_pq_build_params_default();
        bp.n_lists = 8;
        bp.m = 8;
        gpu_ivf_pq_t<float, float> index(dataset.data(), count, dimension, DistanceType_L2Expanded, bp, devices, 1,
                                         DistributionMode_SINGLE_GPU, ids.data());
        index.start();
        index.build();

        ivf_pq_search_params_t all = ivf_pq_search_params_default();
        all.n_probes = bp.n_lists;
        auto truth = index.search_quantize(query.data(), 1, dimension, static_cast<uint32_t>(count), all);
        std::map<int64_t, float> dist_of;
        for (size_t i = 0; i < truth.neighbors.size(); ++i) {
            if (truth.neighbors[i] != -1) dist_of[truth.neighbors[i]] = truth.distances[i];
        }
        ASSERT_EQ(dist_of.size(), count);

        ivf_pq_search_params_t one = ivf_pq_search_params_default();
        one.n_probes = 1;
        if (order == 0) {
            // the call order that returned no rows: smaller searches first
            index.search_quantize(query.data(), 1, dimension, 3, one);
            index.search_quantize(query.data(), 1, dimension, 3, all);
        }
        for (uint32_t k : {500u, 1000u, 500u}) {
            auto r = index.search_quantize(query.data(), 1, dimension, k, one);
            ASSERT_EQ(r.neighbors.size(), static_cast<size_t>(k));
            std::set<int64_t> seen;
            float prev = -std::numeric_limits<float>::max();
            size_t valid = 0;
            for (size_t i = 0; i < r.neighbors.size(); ++i) {
                const int64_t id = r.neighbors[i];
                if (id == -1) {
                    ASSERT_EQ(r.distances[i], std::numeric_limits<float>::max());
                    continue;
                }
                ++valid;
                ASSERT_TRUE(seen.insert(id).second);  // a distinct id
                ASSERT_TRUE(std::isfinite(r.distances[i]));
                ASSERT_GE(r.distances[i], prev);
                prev = r.distances[i];
                auto it = dist_of.find(id);
                ASSERT_TRUE(it != dist_of.end());  // an indexed id
                ASSERT_EQ(r.distances[i], it->second);  // the every-list distance of that id
            }
            ASSERT_TRUE(valid > 0);
            ASSERT_LT(valid, count);  // one list cannot hold every row
        }
        index.destroy();
    }
}

// Two groups of identical rows leave lists empty: trained centers coincide and every row goes
// to one of them. Two probes return a full page of the group's rows; with the probed-rows cap
// at 0 they returned none.
TEST(GpuIvfPqTest, EmptyListsKeepAFullPage) {
    const uint32_t dimension = 8;
    const uint64_t half = 60, count = 2 * half;
    std::vector<float> dataset(count * dimension, 0.0f);
    std::vector<int64_t> ids(count);
    for (uint64_t i = 0; i < count; ++i) {
        dataset[i * dimension] = i < half ? 0.0f : 10.0f;
        ids[i] = static_cast<int64_t>(i + 1);
    }
    std::vector<int> devices = {0};
    std::vector<float> query(dimension, 0.0f);
    ivf_pq_build_params_t bp = ivf_pq_build_params_default();
    bp.n_lists = 4;
    bp.m = 8;
    gpu_ivf_pq_t<float, float> index(dataset.data(), count, dimension, DistanceType_L2Expanded, bp, devices, 1,
                                     DistributionMode_SINGLE_GPU, ids.data());
    index.start();
    index.build();
    ivf_pq_search_params_t all = ivf_pq_search_params_default();
    all.n_probes = bp.n_lists;
    auto truth = index.search_quantize(query.data(), 1, dimension, static_cast<uint32_t>(count), all);
    std::map<int64_t, float> dist_of;
    for (size_t i = 0; i < truth.neighbors.size(); ++i) {
        if (truth.neighbors[i] != -1) dist_of[truth.neighbors[i]] = truth.distances[i];
    }
    ivf_pq_search_params_t sp = ivf_pq_search_params_default();
    sp.n_probes = 2;
    auto r = index.search_quantize(query.data(), 1, dimension, 10, sp);
    std::set<int64_t> seen;
    for (size_t i = 0; i < r.neighbors.size(); ++i) {
        ASSERT_TRUE(r.neighbors[i] >= 1 && r.neighbors[i] <= static_cast<int64_t>(half));
        ASSERT_TRUE(seen.insert(r.neighbors[i]).second);
        ASSERT_EQ(r.distances[i], dist_of.at(r.neighbors[i]));
    }
    ASSERT_EQ(seen.size(), 10u);
    index.destroy();
}

// One probe on an index with empty lists selects either the list holding the query's group or
// an empty list whose center coincides with it. Either way every returned slot is a row of the
// group at its every-list distance: a full page from the non-empty list, no row from the empty one.
TEST(GpuIvfPqTest, EmptyListsOneProbeReturnsOnlyNeighbors) {
    const uint32_t dimension = 8;
    const uint64_t half = 60, count = 2 * half;
    std::vector<float> dataset(count * dimension, 0.0f);
    std::vector<int64_t> ids(count);
    for (uint64_t i = 0; i < count; ++i) {
        dataset[i * dimension] = i < half ? 0.0f : 10.0f;
        ids[i] = static_cast<int64_t>(i + 1);
    }
    std::vector<int> devices = {0};
    ivf_pq_build_params_t bp = ivf_pq_build_params_default();
    bp.n_lists = 4;
    bp.m = 8;
    gpu_ivf_pq_t<float, float> index(dataset.data(), count, dimension, DistanceType_L2Expanded, bp, devices, 1,
                                     DistributionMode_SINGLE_GPU, ids.data());
    index.start();
    index.build();
    ivf_pq_search_params_t all = ivf_pq_search_params_default();
    all.n_probes = bp.n_lists;
    ivf_pq_search_params_t sp = ivf_pq_search_params_default();
    sp.n_probes = 1;
    for (int group = 0; group < 2; ++group) {
        std::vector<float> query(dimension, 0.0f);
        query[0] = group == 0 ? 0.0f : 10.0f;
        const int64_t lo = group == 0 ? 1 : static_cast<int64_t>(half) + 1;
        auto truth = index.search_quantize(query.data(), 1, dimension, static_cast<uint32_t>(count), all);
        std::map<int64_t, float> dist_of;
        for (size_t i = 0; i < truth.neighbors.size(); ++i) {
            if (truth.neighbors[i] != -1) dist_of[truth.neighbors[i]] = truth.distances[i];
        }
        for (uint32_t k : {10u, 1u, 100u}) {
            auto r = index.search_quantize(query.data(), 1, dimension, k, sp);
            std::set<int64_t> seen;
            for (size_t i = 0; i < r.neighbors.size(); ++i) {
                if (r.neighbors[i] == -1) continue;
                ASSERT_TRUE(r.neighbors[i] >= lo && r.neighbors[i] < lo + static_cast<int64_t>(half));
                ASSERT_TRUE(seen.insert(r.neighbors[i]).second);
                ASSERT_EQ(r.distances[i], dist_of.at(r.neighbors[i]));
            }
            ASSERT_TRUE(seen.empty() || seen.size() == std::min<size_t>(k, half));
        }
    }
    index.destroy();
}
