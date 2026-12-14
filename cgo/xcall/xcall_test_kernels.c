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
 * Kernels that exercise the interface itself; used by pkg/common/xcall's tests.
 */

#include <stdlib.h>
#include <string.h>

#include "xcall_sdk.h"

/* XCall_test_copy copies one input of any type to a FLAT output of the same
 * type, row by row, through the accessors: it decodes FLAT, CONST and DICT. */
XC_EXPORT int32_t XCall_test_copy(XCVector *in, int32_t nIn, XCVector *out, int32_t nOut) {
    if (nIn != 1 || nOut != 1) {
        return XC_ERR_NARGS;
    }
    const XCVector *src = &in[0];
    if (src->typ.oid != out->typ.oid || src->typ.size != out->typ.size) {
        return XC_ERR_TYPE;
    }
    int32_t rc;
    if ((rc = xc_check_input(src, out->length)) != XC_OK || (rc = xc_out_begin(out)) != XC_OK) {
        return rc;
    }
    bool varlena = xc_type_varlena[src->typ.oid] != 0;
    for (int64_t i = 0; i < out->length; i++) {
        if (xc_is_null(src, i)) {
            memset(xc_out_fixed(out, i), 0, (size_t)out->typ.size);
            if ((rc = xc_out_set_null(out, i)) != XC_OK) {
                return rc;
            }
        } else if (varlena) {
            const uint8_t *p;
            int64_t n = xc_bytes(src, i, &p);
            if (n < 0) {
                return XC_ERR_BAD_VEC;
            }
            if ((rc = xc_out_set_bytes(out, i, p, (uint64_t)n)) != XC_OK) {
                return rc;
            }
        } else {
            memcpy(xc_out_fixed(out, i), xc_fixed(src, i), (size_t)out->typ.size);
        }
    }
    return XC_OK;
}

/* XCall_test_inc_i64 sets out = x + 1 over int64; out may be x itself. */
XC_EXPORT int32_t XCall_test_inc_i64(XCVector *in, int32_t nIn, XCVector *out, int32_t nOut) {
    if (nIn != 1 || nOut != 1) {
        return XC_ERR_NARGS;
    }
    if (in[0].typ.oid != XC_T_int64 || out->typ.oid != XC_T_int64) {
        return XC_ERR_TYPE;
    }
    int32_t rc;
    if ((rc = xc_check_input(&in[0], out->length)) != XC_OK) {
        return rc;
    }
    /* Read the input's nulls before xc_out_begin clears them: when out is
     * the input, they are the same bitmap. Only a FLAT alias can lose them. */
    bool aliased = &in[0] == out;
    uint64_t *saved = NULL;
    uint64_t savedBits = 0;
    if (aliased && out->nulls_len > 0) {
        savedBits = out->nulls_len;
        size_t bytes = (size_t)((savedBits + 63) / 64 * 8);
        saved = (uint64_t *)malloc(bytes);
        if (saved == NULL) {
            return XC_ERR_NOMEM;
        }
        memcpy(saved, out->nulls, bytes);
    }
    XCVector src = in[0];
    if ((rc = xc_out_begin(out)) != XC_OK) {
        free(saved);
        return rc;
    }
    if (aliased) {
        /* data may have moved; the values are kept. */
        src.data = out->data;
        src.nulls = saved;
        src.nulls_len = savedBits;
    }
    for (int64_t i = 0; i < out->length; i++) {
        if (xc_is_null(&src, i)) {
            *(int64_t *)xc_out_fixed(out, i) = 0;
            if ((rc = xc_out_set_null(out, i)) != XC_OK) {
                free(saved);
                return rc;
            }
        } else {
            *(int64_t *)xc_out_fixed(out, i) = XC_FIXED(int64_t, &src, i) + 1;
        }
    }
    free(saved);
    return XC_OK;
}

/* XCall_test_fail always fails with XC_ERR_TEST, recording an error detail. */
XC_EXPORT int32_t XCall_test_fail(XCVector *in, int32_t nIn, XCVector *out, int32_t nOut) {
    (void)in; (void)nIn; (void)out; (void)nOut;
    xc_set_err_detail("injected detail");
    return XC_ERR_TEST;
}
