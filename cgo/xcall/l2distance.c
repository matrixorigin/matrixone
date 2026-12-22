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

#include <math.h>

#include "l2distance.h"

/*
 * l2_distance and l2_distance_sq over vecf32 or vecf64: two vector inputs,
 * one float64 output. A NULL in either input makes the row NULL. The
 * accumulation is in double; the caller checks the result's domain.
 */

int32_t xc_l2_check(XCVector *in, int32_t nIn, XCVector *out, int32_t nOut, uint8_t oid) {
    if (nIn != 2 || nOut != 1) {
        return XC_ERR_NARGS;
    }
    if (in[0].typ.oid != oid || in[1].typ.oid != oid || out->typ.oid != XC_T_float64) {
        return XC_ERR_TYPE;
    }
    int32_t rc;
    if ((rc = xc_check_input(&in[0], out->length)) != XC_OK ||
        (rc = xc_check_input(&in[1], out->length)) != XC_OK) {
        return rc;
    }
    return xc_out_begin(out);
}

#define L2_KERNEL(NAME, ELEM, ACC)                                                     \
    int32_t NAME(XCVector *in, XCVector *out, bool sq) {                               \
        const XCVector *a = &in[0], *b = &in[1];                                       \
        double *res = (double *)out->data;                                             \
        for (int64_t i = 0; i < out->length; i++) {                                    \
            if (xc_is_null(a, i) || xc_is_null(b, i)) {                                \
                res[i] = 0;                                                            \
                int32_t rc = xc_out_set_null(out, i);                                  \
                if (rc != XC_OK) {                                                     \
                    return rc;                                                         \
                }                                                                      \
                continue;                                                              \
            }                                                                          \
            const uint8_t *pa = NULL, *pb = NULL;                                      \
            int64_t la = xc_bytes(a, i, &pa);                                          \
            int64_t lb = xc_bytes(b, i, &pb);                                          \
            if (la < 0 || lb < 0) {                                                    \
                return XC_ERR_BAD_VEC;                                                 \
            }                                                                          \
            if (la != lb) {                                                            \
                return XC_ERR_DIM;                                                     \
            }                                                                          \
            const ELEM *va = (const ELEM *)pa;                                         \
            const ELEM *vb = (const ELEM *)pb;                                         \
            int64_t dim = la / (int64_t)sizeof(ELEM);                                  \
            double acc = 0;                                                            \
            for (int64_t j = 0; j < dim; j++) {                                        \
                ELEM diff = va[j] - vb[j];                                             \
                acc += ACC(diff * diff);                                               \
            }                                                                          \
            res[i] = sq ? acc : sqrt(acc);                                             \
        }                                                                              \
        return XC_OK;                                                                  \
    }

#define TO_DOUBLE(x) ((double)(x))

L2_KERNEL(xc_l2_f32_loop, float, TO_DOUBLE)
L2_KERNEL(xc_l2_f64_loop, double, TO_DOUBLE)

static int32_t l2_f32(XCVector *in, int32_t nIn, XCVector *out, int32_t nOut, bool sq) {
    int32_t rc = xc_l2_check(in, nIn, out, nOut, XC_T_array_float32);
    return rc != XC_OK ? rc : xc_l2_f32_loop(in, out, sq);
}

static int32_t l2_f64(XCVector *in, int32_t nIn, XCVector *out, int32_t nOut, bool sq) {
    int32_t rc = xc_l2_check(in, nIn, out, nOut, XC_T_array_float64);
    return rc != XC_OK ? rc : xc_l2_f64_loop(in, out, sq);
}

XC_EXPORT int32_t XCall_l2distance_f32(XCContext *ctx, XCVector *in, int32_t nIn, XCVector *out, int32_t nOut) {
    (void)ctx;
    return l2_f32(in, nIn, out, nOut, false);
}

XC_EXPORT int32_t XCall_l2distance_f64(XCContext *ctx, XCVector *in, int32_t nIn, XCVector *out, int32_t nOut) {
    (void)ctx;
    return l2_f64(in, nIn, out, nOut, false);
}

XC_EXPORT int32_t XCall_l2distance_sq_f32(XCContext *ctx, XCVector *in, int32_t nIn, XCVector *out, int32_t nOut) {
    (void)ctx;
    return l2_f32(in, nIn, out, nOut, true);
}

XC_EXPORT int32_t XCall_l2distance_sq_f64(XCContext *ctx, XCVector *in, int32_t nIn, XCVector *out, int32_t nOut) {
    (void)ctx;
    return l2_f64(in, nIn, out, nOut, true);
}
