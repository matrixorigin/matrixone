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

#define _POSIX_C_SOURCE 200809L

#include <stdlib.h>
#include <string.h>
#include <time.h>

#include "xcall_sdk.h"

/* XCall_test_copy copies one input of any type to a FLAT output of the same
 * type, row by row, through the accessors: it decodes FLAT, CONST and DICT. */
XC_EXPORT int32_t XCall_test_copy(XCContext *ctx, XCVector *in, int32_t nIn, XCVector *out, int32_t nOut) {
    (void)ctx;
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
XC_EXPORT int32_t XCall_test_inc_i64(XCContext *ctx, XCVector *in, int32_t nIn, XCVector *out, int32_t nOut) {
    (void)ctx;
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

/* XCall_test_fail always fails with XC_ERR_TEST. With an int64 input n it
 * reports a message of n 'x's, to test truncation, or for n = -1 fills the
 * whole message buffer with 'y's and no NUL, as a careless function might;
 * otherwise it reports "injected detail". */
XC_EXPORT int32_t XCall_test_fail(XCContext *ctx, XCVector *in, int32_t nIn, XCVector *out, int32_t nOut) {
    (void)out; (void)nOut;
    if (nIn == 1 && in[0].typ.oid == XC_T_int64 && in[0].length > 0 && !xc_is_null(&in[0], 0)) {
        int64_t n = XC_FIXED(int64_t, &in[0], 0);
        if (n == -1 && ctx != NULL && ctx->err != NULL) {
            memset(ctx->err, 'y', ctx->err_cap);
            return XC_ERR_TEST;
        }
        if (n < 0 || n > 65536) {
            return XC_ERR_TEST;
        }
        char *s = (char *)malloc((size_t)n + 1);
        if (s == NULL) {
            return XC_ERR_NOMEM;
        }
        memset(s, 'x', (size_t)n);
        s[n] = '\0';
        xc_ctx_error(ctx, "%s", s);
        free(s);
        return XC_ERR_TEST;
    }
    xc_ctx_error(ctx, "injected detail");
    return XC_ERR_TEST;
}

/* ---------------------------------------------------------------------------
 * The instance lifecycle. XCall_test_hook_counts reads how many times the
 * hooks below have run in this process.
 * ------------------------------------------------------------------------ */

static int64_t test_inits, test_frees, test_bad_frees;

XC_EXPORT void XCall_test_hook_counts(int64_t *inits, int64_t *frees, int64_t *badFrees) {
    *inits = __atomic_load_n(&test_inits, __ATOMIC_SEQ_CST);
    *frees = __atomic_load_n(&test_frees, __ATOMIC_SEQ_CST);
    *badFrees = __atomic_load_n(&test_bad_frees, __ATOMIC_SEQ_CST);
}

/* XCall_test_calls counts its calls per instance, in state its _init
 * allocates: every row of its int64 output is the number of this call on
 * the instance, from 1. */
XC_EXPORT int32_t XCall_test_calls_init(XCContext *ctx) {
    int64_t *n = (int64_t *)calloc(1, sizeof(int64_t));
    if (n == NULL) {
        return XC_ERR_NOMEM;
    }
    ctx->user = n;
    __atomic_add_fetch(&test_inits, 1, __ATOMIC_SEQ_CST);
    return XC_OK;
}

XC_EXPORT void XCall_test_calls_free(XCContext *ctx) {
    free(ctx->user);
    ctx->user = NULL;
    __atomic_add_fetch(&test_frees, 1, __ATOMIC_SEQ_CST);
}

XC_EXPORT int32_t XCall_test_calls(XCContext *ctx, XCVector *in, int32_t nIn, XCVector *out, int32_t nOut) {
    (void)in; (void)nIn;
    if (nOut != 1 || out->typ.oid != XC_T_int64) {
        return XC_ERR_NARGS;
    }
    int64_t *n = (int64_t *)ctx->user;
    if (n == NULL) {
        xc_ctx_error(ctx, "called without its init");
        return XC_ERR_TEST;
    }
    int32_t rc = xc_out_begin(out);
    if (rc != XC_OK) {
        return rc;
    }
    (*n)++;
    for (int64_t i = 0; i < out->length; i++) {
        *(int64_t *)xc_out_fixed(out, i) = *n;
    }
    return XC_OK;
}

/* XCall_test_badinit's _init fails, so its _free must never run. */
XC_EXPORT int32_t XCall_test_badinit_init(XCContext *ctx) {
    xc_ctx_error(ctx, "init refused");
    return XC_ERR_TEST;
}

XC_EXPORT void XCall_test_badinit_free(XCContext *ctx) {
    (void)ctx;
    __atomic_add_fetch(&test_bad_frees, 1, __ATOMIC_SEQ_CST);
}

XC_EXPORT int32_t XCall_test_badinit(XCContext *ctx, XCVector *in, int32_t nIn, XCVector *out, int32_t nOut) {
    (void)ctx; (void)in; (void)nIn; (void)out; (void)nOut;
    return XC_OK;
}

/* XCall_test_wait_cancel polls its context until the statement is cancelled,
 * then returns XC_ERR_CANCELLED; it gives up with XC_ERR_TEST after about
 * 10 s. */
XC_EXPORT int32_t XCall_test_wait_cancel(XCContext *ctx, XCVector *in, int32_t nIn, XCVector *out, int32_t nOut) {
    (void)in; (void)nIn; (void)out; (void)nOut;
    for (int i = 0; i < 10000; i++) {
        if (xc_ctx_cancelled(ctx)) {
            return XC_ERR_CANCELLED;
        }
        struct timespec ts = {0, 1000000};
        nanosleep(&ts, NULL);
    }
    xc_ctx_error(ctx, "never cancelled");
    return XC_ERR_TEST;
}

/* Per-row functions for SCALAR LANGUAGE LIB tests: a STRICT one, called on
 * non-NULL rows only, and one that sees NULLs (each argument followed by
 * its NULL flag; *r_null set returns NULL). */
XC_EXPORT int64_t xc_test_add_i64(int64_t a, int64_t b) { return a + b; }

XC_EXPORT int64_t xc_test_add_i64_nulls(int64_t a, bool a_null, int64_t b, bool b_null, bool *r_null) {
    if (a_null && b_null) {
        *r_null = true;
        return 0;
    }
    return (a_null ? 0 : a) + (b_null ? 0 : b);
}

XC_EXPORT double xc_test_scale_f64(double x, float k) { return x * (double)k; }
