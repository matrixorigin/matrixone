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

#include <stdarg.h>
#include <stdio.h>
#include <stdlib.h>
#include <string.h>

#include "xcall_sdk.h"

XC_EXPORT int32_t XCall_AbiInfo(XCAbiInfo *info) {
    if (info == NULL) {
        return XC_ERR_NARGS;
    }
    memset(info, 0, sizeof(*info));
    info->abi_version = XC_ABI_VERSION;
    info->sizeof_vector = (int32_t)sizeof(XCVector);
    info->sizeof_type = (int32_t)sizeof(XCType);
    info->off_typ = (int32_t)offsetof(XCVector, typ);
    info->off_data = (int32_t)offsetof(XCVector, data);
    info->off_area = (int32_t)offsetof(XCVector, area);
    info->off_length = (int32_t)offsetof(XCVector, length);
    info->off_nulls = (int32_t)offsetof(XCVector, nulls);
    info->off_flags = (int32_t)offsetof(XCVector, flags);
    info->off_data_cap = (int32_t)offsetof(XCVector, data_cap);
    info->sizeof_context = (int32_t)sizeof(XCContext);
    info->off_ctx_user = (int32_t)offsetof(XCContext, user);
    info->off_ctx_cancelled = (int32_t)offsetof(XCContext, cancelled);
    info->off_ctx_err = (int32_t)offsetof(XCContext, err);
    info->off_ctx_err_cap = (int32_t)offsetof(XCContext, err_cap);
    info->runtimes = XC_RUNTIME_C;
#ifdef MO_CL_CUDA
    info->runtimes |= XC_RUNTIME_CUDA;
#endif
    return XC_OK;
}

XC_EXPORT void XCall_FreeVec(XCVector *vecs, int32_t nVecs) {
    if (vecs == NULL) {
        return;
    }
    for (int32_t i = 0; i < nVecs; i++) {
        free(vecs[i].data);
        free(vecs[i].area);
        free(vecs[i].nulls);
        memset(&vecs[i], 0, sizeof(XCVector));
    }
}

/* A context is one allocation: the struct, the cancel flag (padded to 8
 * bytes) and the message buffer, so every pointer in it stays valid for as
 * long as the context lives. */
#define XC_CTX_FLAG_SIZE 8
#define XC_CTX_MIN_ERR   64

XC_EXPORT XCContext *XCall_CtxNew(uint64_t err_cap) {
    if (err_cap < XC_CTX_MIN_ERR) {
        err_cap = XC_CTX_MIN_ERR;
    }
    if (err_cap > ((uint64_t)1 << 20)) {
        return NULL;
    }
    uint8_t *p = (uint8_t *)calloc(1, sizeof(XCContext) + XC_CTX_FLAG_SIZE + err_cap);
    if (p == NULL) {
        return NULL;
    }
    XCContext *ctx = (XCContext *)p;
    ctx->struct_size = sizeof(XCContext);
    ctx->abi_version = XC_ABI_VERSION;
    ctx->cancelled = (const volatile int32_t *)(p + sizeof(XCContext));
    ctx->err = (char *)(p + sizeof(XCContext) + XC_CTX_FLAG_SIZE);
    ctx->err_cap = err_cap;
    return ctx;
}

XC_EXPORT void XCall_CtxFree(XCContext *ctx) {
    free(ctx);
}

XC_EXPORT void xc_ctx_error(XCContext *ctx, const char *fmt, ...) {
    if (ctx == NULL || ctx->err == NULL || ctx->err_cap == 0) {
        return;
    }
    va_list ap;
    va_start(ap, fmt);
    vsnprintf(ctx->err, ctx->err_cap, fmt, ap);
    va_end(ap);
}

XC_EXPORT const char *XCall_StrError(int32_t rc) {
    switch (rc) {
    case XC_OK:
        return "ok";
    case XC_ERR_NARGS:
        return "wrong number of arguments";
    case XC_ERR_TYPE:
        return "unsupported argument type";
    case XC_ERR_NOMEM:
        return "out of memory";
    case XC_ERR_BAD_VEC:
        return "malformed vector";
    case XC_ERR_DIM:
        return "vector dimensions differ";
    case XC_ERR_RUNTIME:
        return "accelerator runtime failure";
    case XC_ERR_CANCELLED:
        return "cancelled";
    case XC_ERR_TEST:
        return "test failure";
    default:
        return "unknown error";
    }
}

int32_t xc_check_input(const XCVector *v, int64_t length) {
    if (v->length != length || v->typ.size <= 0) {
        return XC_ERR_BAD_VEC;
    }
    uint64_t size = (uint64_t)v->typ.size;
    switch (v->cls) {
    case XC_CONST:
        if ((v->flags & XC_FLAG_CONST_NULL) == 0 && (v->data == NULL || v->data_len < size)) {
            return XC_ERR_BAD_VEC;
        }
        return XC_OK;
    case XC_FLAT:
        if (length > 0 && (v->data == NULL || v->data_len < (uint64_t)length * size)) {
            return XC_ERR_BAD_VEC;
        }
        break;
    case XC_DICT: {
        if (v->area == NULL || v->area_len < XC_DICT_HDR_SIZE) {
            return XC_ERR_BAD_VEC;
        }
        uint64_t ndv = xc_dict_ndv(v);
        if (v->area_len < XC_DICT_HDR_SIZE + ndv * size) {
            return XC_ERR_BAD_VEC;
        }
        if (length > 0 && (v->data == NULL || v->data_len < (uint64_t)length)) {
            return XC_ERR_BAD_VEC;
        }
        for (int64_t i = 0; i < length; i++) {
            uint8_t c = v->data[i];
            if (c != XC_DICT_NULL_CODE && c >= ndv) {
                return XC_ERR_BAD_VEC;
            }
        }
        break;
    }
    default:
        return XC_ERR_BAD_VEC;
    }
    if (v->nulls_len > 0 && v->nulls == NULL) {
        return XC_ERR_BAD_VEC;
    }
    return XC_OK;
}

/* grow makes *buf hold at least need bytes, tracking capacity in *cap. */
static int32_t grow(uint8_t **buf, uint64_t *cap, uint64_t need) {
    if (need <= *cap && (*buf != NULL || need == 0)) {
        return XC_OK;
    }
    uint64_t ncap = *cap < 64 ? 64 : *cap;
    while (ncap < need) {
        ncap *= 2;
    }
    uint8_t *p = (uint8_t *)realloc(*buf, ncap);
    if (p == NULL) {
        return XC_ERR_NOMEM;
    }
    *buf = p;
    *cap = ncap;
    return XC_OK;
}

int32_t xc_out_begin(XCVector *out) {
    if (out->length < 0 || out->typ.size <= 0) {
        return XC_ERR_BAD_VEC;
    }
    uint64_t need = (uint64_t)out->length * (uint64_t)out->typ.size;
    int32_t rc = grow(&out->data, &out->data_cap, need);
    if (rc != XC_OK) {
        return rc;
    }
    out->cls = XC_FLAT;
    out->data_len = need;
    out->area_len = 0;
    out->nulls_len = 0;
    out->flags = 0;
    return XC_OK;
}

int32_t xc_out_set_null(XCVector *out, int64_t i) {
    if (i < 0 || i >= out->length) {
        return XC_ERR_BAD_VEC;
    }
    if (out->nulls_len == 0) {
        /* First NULL of this batch: the bitmap covers every row, all clear. */
        uint64_t words = ((uint64_t)out->length + 63) / 64;
        uint64_t capBytes = out->nulls_cap / 8;
        uint8_t *buf = (uint8_t *)out->nulls;
        int32_t rc = grow(&buf, &capBytes, words * 8);
        if (rc != XC_OK) {
            return rc;
        }
        out->nulls = (uint64_t *)buf;
        out->nulls_cap = capBytes * 8;
        memset(out->nulls, 0, words * 8);
        out->nulls_len = (uint64_t)out->length;
    }
    out->nulls[i >> 6] |= (uint64_t)1 << (i & 63);
    return XC_OK;
}

int32_t xc_out_set_bytes(XCVector *out, int64_t i, const uint8_t *p, uint64_t len) {
    if (i < 0 || i >= out->length || out->typ.size != XC_VARLENA_SIZE) {
        return XC_ERR_BAD_VEC;
    }
    uint8_t *hdr = out->data + i * XC_VARLENA_SIZE;
    if (len <= XC_VARLENA_INLINE_SIZE) {
        /* p may be this very header (an aliased input): build it aside. */
        uint8_t tmp[XC_VARLENA_SIZE] = {0};
        tmp[0] = (uint8_t)len;
        if (len > 0) {
            memcpy(tmp + 1, p, len);
        }
        memcpy(hdr, tmp, XC_VARLENA_SIZE);
        return XC_OK;
    }
    if (out->area_len + len > UINT32_MAX) {
        return XC_ERR_NOMEM;
    }
    /* p may point into this vector's own area (an aliased input): copy it
     * out of the way only if growing could move it. */
    uint64_t off = out->area_len;
    if (off + len > out->area_cap && p >= out->area && p < out->area + out->area_cap) {
        uint64_t rel = (uint64_t)(p - out->area);
        int32_t rc = grow(&out->area, &out->area_cap, off + len);
        if (rc != XC_OK) {
            return rc;
        }
        p = out->area + rel;
    } else {
        int32_t rc = grow(&out->area, &out->area_cap, off + len);
        if (rc != XC_OK) {
            return rc;
        }
    }
    memmove(out->area + off, p, len);
    out->area_len = off + len;
    uint32_t w[XC_VARLENA_SIZE / 4] = {0};
    w[0] = 0xffffffffu;
    w[1] = (uint32_t)off;
    w[2] = (uint32_t)len;
    memcpy(hdr, w, XC_VARLENA_SIZE);
    return XC_OK;
}
