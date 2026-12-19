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

/*
 * The CUDA runtime's l2 distance: XCall_l2distance*_cuda. A batch the GPU
 * path cannot take (DICT, NULLs, both sides const, small, or a vector area
 * that is not n contiguous values) runs the C loop instead.
 */

#ifdef MO_CL_CUDA

#include <string.h>

#include "l2distance.h"
#include "xcall_cuda.h"

/* gpuShape reports whether v can go to the GPU and the vector byte size. */
static bool gpuShape(const XCVector *v, int64_t n, bool *isConst, int64_t *vecSz) {
    if (v->cls == XC_DICT || v->nulls_len != 0 || (v->flags & XC_FLAG_CONST_NULL)) {
        return false;
    }
    *isConst = v->cls == XC_CONST;
    const uint8_t *p;
    int64_t sz = xc_bytes(v, 0, &p);
    if (sz <= 128) {
        return false;
    }
    if (!*isConst) {
        /* Every row must be a long value of the same size, laid out in area
         * in row order, as the launcher copies area as one block. */
        if (v->area_len != (uint64_t)(n * sz)) {
            return false;
        }
        for (int64_t i = 0; i < n; i++) {
            const uint32_t *h = (const uint32_t *)(v->data + i * XC_VARLENA_SIZE);
            if (h[0] != 0xffffffffu || h[2] != (uint32_t)sz || h[1] != (uint32_t)(i * sz)) {
                return false;
            }
        }
    }
    *vecSz = sz;
    return true;
}

static int32_t l2_cuda(XCContext *ctx, XCVector *in, int32_t nIn, XCVector *out, int32_t nOut,
                       uint8_t oid, bool sq) {
    int32_t rc = xc_l2_check(in, nIn, out, nOut, oid);
    if (rc != XC_OK) {
        return rc;
    }
    int64_t n = out->length;
    bool c1, c2;
    int64_t sz1, sz2;
    if (n >= CUDA_THREADS_PER_BLOCK && n <= INT32_MAX &&
        gpuShape(&in[0], n, &c1, &sz1) && gpuShape(&in[1], n, &c2, &sz2) &&
        !(c1 && c2) && sz1 == sz2 && sz1 <= INT32_MAX) {
        uint8_t errBuf[256];
        errBuf[0] = 0;
        int32_t crc;
        if (oid == XC_T_array_float32) {
            crc = cuda_l2distance_f32(errBuf, (double *)out->data, (int)n, (int)sz1, sq,
                    (varlena_t *)in[0].data, in[0].area, c1,
                    (varlena_t *)in[1].data, in[1].area, c2);
        } else {
            crc = cuda_l2distance_f64(errBuf, (double *)out->data, (int)n, (int)sz1, sq,
                    (varlena_t *)in[0].data, in[0].area, c1,
                    (varlena_t *)in[1].data, in[1].area, c2);
        }
        if (crc != 0) {
            /* errBuf is a length byte followed by the CUDA message. */
            xc_ctx_error(ctx, "cuda_l2distance %d: %.*s", crc, (int)errBuf[0], (const char *)errBuf + 1);
            return XC_ERR_RUNTIME;
        }
        return XC_OK;
    }
    return oid == XC_T_array_float32 ? xc_l2_f32_loop(in, out, sq) : xc_l2_f64_loop(in, out, sq);
}

XC_EXPORT int32_t XCall_l2distance_f32_cuda(XCContext *ctx, XCVector *in, int32_t nIn, XCVector *out, int32_t nOut) {
    return l2_cuda(ctx, in, nIn, out, nOut, XC_T_array_float32, false);
}

XC_EXPORT int32_t XCall_l2distance_f64_cuda(XCContext *ctx, XCVector *in, int32_t nIn, XCVector *out, int32_t nOut) {
    return l2_cuda(ctx, in, nIn, out, nOut, XC_T_array_float64, false);
}

XC_EXPORT int32_t XCall_l2distance_sq_f32_cuda(XCContext *ctx, XCVector *in, int32_t nIn, XCVector *out, int32_t nOut) {
    return l2_cuda(ctx, in, nIn, out, nOut, XC_T_array_float32, true);
}

XC_EXPORT int32_t XCall_l2distance_sq_f64_cuda(XCContext *ctx, XCVector *in, int32_t nIn, XCVector *out, int32_t nOut) {
    return l2_cuda(ctx, in, nIn, out, nOut, XC_T_array_float64, true);
}

#endif /* MO_CL_CUDA */
