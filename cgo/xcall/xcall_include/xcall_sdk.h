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
 * The XCall SDK interface. See docs/sql/xcall-sdk.md.
 *
 * Every XCall function has the signature
 *
 *     int32_t XCall_<name>(XCContext *ctx, XCVector *inArgs, int32_t nInArgs,
 *                          XCVector *outArgs, int32_t nOutArgs);
 *
 * and processes one batch: every input and output has the same row count.
 * ctx belongs to one function instance (one call site in one pipeline of one
 * statement), so the function never sees it from two threads at once. Two
 * optional hooks bracket the instance:
 *
 *     int32_t XCall_<name>_init(XCContext *ctx);  before its first call
 *     void    XCall_<name>_free(XCContext *ctx);  when it ends
 *
 * _free runs exactly once after a successful _init (at statement end, reset,
 * an error or a cancel), never during a call, and not at all after a failed
 * _init. A failing call or _init reports its message with xc_ctx_error.
 * Inputs are read-only and owned by MatrixOne. Output buffers (data, area,
 * nulls) are owned by this library; MatrixOne releases them with
 * XCall_FreeVec. An output may also appear as an input (*x = *x + 1); a
 * kernel must read such a vector before it overwrites it.
 *
 * An input is FLAT, CONST or DICT. Kernels read inputs through the xc_*
 * accessors below, which decode all three classes.
 */

#ifndef _XCALL_SDK_H_
#define _XCALL_SDK_H_

/* A LANGUAGE C function compiles against this header too; its standard
 * headers are the ones in jit/ beside it. */
#include <stdbool.h>
#include <stddef.h>
#include <stdint.h>

#include "xcall_types.h"

#ifdef __cplusplus
extern "C" {
#endif

#define XC_EXPORT __attribute__((visibility("default")))

#define XC_ABI_VERSION 2

/* Vector classes; the values are pkg/container/vector's FLAT, CONSTANT, DICT. */
#define XC_FLAT  0
#define XC_CONST 1
#define XC_DICT  2

#define XC_FLAG_SORTED     ((uint64_t)1 << 0)
#define XC_FLAG_CONST_NULL ((uint64_t)1 << 1) /* a CONST vector whose value is NULL */

/* DICT layout: data holds one code per row; area holds an 8-byte header
 * (uint32 ndv, uint32 flags), then ndv entries in the FLAT encoding of the
 * type. A varlena entry's long-string offset is absolute within area. */
#define XC_DICT_HDR_SIZE  8
#define XC_DICT_NULL_CODE 0xFF

#define XC_VARLENA_SIZE        24
#define XC_VARLENA_INLINE_SIZE 23

/* types.Type: same 16-byte layout. */
typedef struct XCType {
    uint8_t oid;               /* XC_T_* */
    uint8_t charset;
    uint8_t notnull;
    uint8_t collation_version;
    int32_t size;              /* bytes of one value in data (24 for varlena) */
    int32_t width;
    int32_t scale;
} XCType;

/* vector.Vector's fields in the same order, each slice as pointer + length,
 * then the owner's capacities. */
typedef struct XCVector {
    int64_t   cls;         /* XC_FLAT, XC_CONST or XC_DICT                     */
    XCType    typ;
    uint8_t  *data;        /* values, varlena headers, or DICT codes            */
    uint64_t  data_len;    /* bytes                                             */
    uint8_t  *area;        /* varlena payloads, or the DICT dictionary          */
    uint64_t  area_len;    /* bytes                                             */
    int64_t   length;      /* rows                                              */
    uint64_t *nulls;       /* null bitmap, LSB first                            */
    uint64_t  nulls_len;   /* bits; 0 means no row is null by the bitmap        */
    uint64_t  flags;       /* XC_FLAG_*                                         */
    uint64_t  data_cap;    /* bytes; buffer owner's bookkeeping                 */
    uint64_t  area_cap;    /* bytes                                             */
    uint64_t  nulls_cap;   /* bits, a multiple of 64                            */
    uint64_t  reserved[2]; /* zero                                              */
} XCVector;

#ifndef __cplusplus
_Static_assert(sizeof(XCType) == 16, "XCType must match types.Type");
_Static_assert(sizeof(XCVector) == 128, "XCVector layout");
_Static_assert(offsetof(XCVector, typ) == 8, "XCVector.typ");
_Static_assert(offsetof(XCVector, data) == 24, "XCVector.data");
_Static_assert(offsetof(XCVector, area) == 40, "XCVector.area");
_Static_assert(offsetof(XCVector, length) == 56, "XCVector.length");
_Static_assert(offsetof(XCVector, nulls) == 64, "XCVector.nulls");
_Static_assert(offsetof(XCVector, flags) == 80, "XCVector.flags");
_Static_assert(offsetof(XCVector, data_cap) == 88, "XCVector.data_cap");
_Static_assert(offsetof(XCVector, reserved) == 112, "XCVector.reserved");
#endif

/* The per-instance context, allocated by XCall_CtxNew. MatrixOne never reads
 * user; cancelled turns non-zero once the statement is cancelled, and a long
 * call may poll it (xc_ctx_cancelled) and return XC_ERR_CANCELLED. The
 * context is C memory, so a function may keep pointers into it between
 * calls. */
typedef struct XCContext {
    uint64_t struct_size;              /* sizeof(XCContext)                       */
    uint32_t abi_version;              /* XC_ABI_VERSION                          */
    uint32_t reserved0;
    void    *user;                     /* the function's own state, set by _init  */
    const volatile int32_t *cancelled; /* non-zero once the statement is cancelled */
    char    *err;                      /* message for a failed call               */
    uint64_t err_cap;                  /* bytes in err, its NUL included          */
    uint64_t reserved[4];              /* zero                                    */
} XCContext;

#ifndef __cplusplus
_Static_assert(sizeof(XCContext) == 80, "XCContext layout");
_Static_assert(offsetof(XCContext, user) == 16, "XCContext.user");
_Static_assert(offsetof(XCContext, cancelled) == 24, "XCContext.cancelled");
_Static_assert(offsetof(XCContext, err) == 32, "XCContext.err");
_Static_assert(offsetof(XCContext, err_cap) == 40, "XCContext.err_cap");
#endif

/* Runtimes a build supports, reported in XCAbiInfo.runtimes. */
#define XC_RUNTIME_C    ((uint64_t)1 << 0)
#define XC_RUNTIME_CUDA ((uint64_t)1 << 1)

typedef struct XCAbiInfo {
    int32_t  abi_version;
    int32_t  sizeof_vector;
    int32_t  sizeof_type;
    int32_t  off_typ;
    int32_t  off_data;
    int32_t  off_area;
    int32_t  off_length;
    int32_t  off_nulls;
    int32_t  off_flags;
    int32_t  off_data_cap;
    int32_t  sizeof_context;
    int32_t  off_ctx_user;
    int32_t  off_ctx_cancelled;
    int32_t  off_ctx_err;
    int32_t  off_ctx_err_cap;
    int32_t  reserved0;
    uint64_t runtimes;
} XCAbiInfo;

/* Error codes. 0 is success. */
#define XC_OK            0
#define XC_ERR_NARGS     1  /* wrong number of inputs or outputs        */
#define XC_ERR_TYPE      2  /* an argument has a type the kernel rejects */
#define XC_ERR_NOMEM     3  /* allocation failed                        */
#define XC_ERR_BAD_VEC   4  /* malformed vector                         */
#define XC_ERR_DIM       5  /* vector arguments of different dimensions */
#define XC_ERR_RUNTIME   6  /* the accelerator runtime failed           */
#define XC_ERR_CANCELLED 7  /* the statement was cancelled             */
#define XC_ERR_TEST      99 /* returned on purpose by XCall_test_fail   */

/* The library's own entry points. */
XC_EXPORT int32_t     XCall_AbiInfo(XCAbiInfo *info);
XC_EXPORT void        XCall_FreeVec(XCVector *vecs, int32_t nVecs);
XC_EXPORT const char *XCall_StrError(int32_t rc);
/* XCall_CtxNew allocates a context whose message buffer holds err_cap bytes
 * (at least 64), all fields zero but the buffer and the cancel flag; NULL
 * when out of memory. XCall_CtxFree releases it; NULL is ignored. */
XC_EXPORT XCContext  *XCall_CtxNew(uint64_t err_cap);
XC_EXPORT void        XCall_CtxFree(XCContext *ctx);

/* xc_ctx_error records a failed call's message, printf-style, truncated to
 * ctx->err_cap. A function calls it before returning an error code. */
XC_EXPORT void xc_ctx_error(XCContext *ctx, const char *fmt, ...)
    __attribute__((format(printf, 2, 3)));

/* xc_ctx_cancelled reports whether the statement has been cancelled. */
static inline bool xc_ctx_cancelled(const XCContext *ctx) {
    return ctx != NULL && ctx->cancelled != NULL && *ctx->cancelled != 0;
}

/* ---------------------------------------------------------------------------
 * Reading inputs. Row i is in [0, length).
 * ------------------------------------------------------------------------ */

static inline bool xc_bitmap_test(const uint64_t *words, uint64_t nbits, uint64_t i) {
    return words != NULL && i < nbits && ((words[i >> 6] >> (i & 63)) & 1) != 0;
}

/* xc_is_null reports whether row i is NULL. */
static inline bool xc_is_null(const XCVector *v, int64_t i) {
    switch (v->cls) {
    case XC_CONST:
        return (v->flags & XC_FLAG_CONST_NULL) != 0 || v->data == NULL;
    case XC_DICT:
        if (v->data[i] == XC_DICT_NULL_CODE) {
            return true;
        }
        return xc_bitmap_test(v->nulls, v->nulls_len, (uint64_t)i);
    default:
        return xc_bitmap_test(v->nulls, v->nulls_len, (uint64_t)i);
    }
}

/* xc_entry returns the position of row i's value among the vector's values:
 * 0 for CONST, i for FLAT, the code for DICT. Row i must not be NULL. */
static inline int64_t xc_entry(const XCVector *v, int64_t i) {
    switch (v->cls) {
    case XC_CONST:
        return 0;
    case XC_DICT:
        return (int64_t)v->data[i];
    default:
        return i;
    }
}

/* xc_values returns the start of the vector's values: data, or the
 * dictionary entries of a DICT vector. */
static inline const uint8_t *xc_values(const XCVector *v) {
    return v->cls == XC_DICT ? v->area + XC_DICT_HDR_SIZE : v->data;
}

/* xc_dict_ndv is the number of entries in a DICT vector's dictionary. */
static inline uint32_t xc_dict_ndv(const XCVector *v) {
    return *(const uint32_t *)v->area;
}

/* xc_fixed returns a pointer to row i's fixed-width value. */
static inline const void *xc_fixed(const XCVector *v, int64_t i) {
    return xc_values(v) + xc_entry(v, i) * (int64_t)v->typ.size;
}

#define XC_FIXED(T, v, i) (*(const T *)xc_fixed((v), (i)))

/* xc_decode_varlena decodes one 24-byte varlena header against area. It
 * returns the length, or -1 when the header points outside area. */
static inline int64_t xc_decode_varlena(const uint8_t *hdr, const uint8_t *area,
                                        uint64_t area_len, const uint8_t **ptr) {
    if (hdr[0] <= XC_VARLENA_INLINE_SIZE) {
        *ptr = hdr + 1;
        return hdr[0];
    }
    const uint32_t *p = (const uint32_t *)hdr;
    uint64_t off = p[1], len = p[2];
    if (area == NULL || off + len > area_len) {
        return -1;
    }
    *ptr = area + off;
    return (int64_t)len;
}

/* xc_bytes returns row i of a varlena vector: its length, with *ptr set to
 * the bytes, or -1 when the vector is malformed. */
static inline int64_t xc_bytes(const XCVector *v, int64_t i, const uint8_t **ptr) {
    const uint8_t *hdr = xc_values(v) + xc_entry(v, i) * XC_VARLENA_SIZE;
    return xc_decode_varlena(hdr, v->area, v->area_len, ptr);
}

/* xc_check_input validates the shape of an input against length rows. */
XC_EXPORT int32_t xc_check_input(const XCVector *v, int64_t length);

/* ---------------------------------------------------------------------------
 * Writing outputs. MatrixOne sets cls, typ and length before the call; the
 * kernel calls xc_out_begin, then writes every row.
 * ------------------------------------------------------------------------ */

/* xc_out_begin makes room for length values in data, empties area, and
 * clears the null bitmap. Existing data is kept, so an aliased input can
 * still be read afterwards. */
XC_EXPORT int32_t xc_out_begin(XCVector *out);

/* xc_out_fixed returns where row i's fixed-width value goes. */
static inline void *xc_out_fixed(XCVector *out, int64_t i) {
    return out->data + i * (int64_t)out->typ.size;
}

/* xc_out_set_null marks row i NULL. */
XC_EXPORT int32_t xc_out_set_null(XCVector *out, int64_t i);

/* xc_out_set_bytes writes row i of a varlena output. xc_out_begin restarts
 * the area at 0, so a kernel whose varlena output is also an input must read
 * every long (> 23 byte) value it still needs before writing any row. A
 * fixed-width in-place update (row i read, then row i written) is safe. */
XC_EXPORT int32_t xc_out_set_bytes(XCVector *out, int64_t i, const uint8_t *p, uint64_t len);

/* ---------------------------------------------------------------------------
 * The JIT (LANGUAGE C, and SCALAR LANGUAGE LIB functions). libtcc is opened
 * at first use from beside this library; without it these report
 * XC_ERR_RUNTIME and every other entry point keeps working.
 * ------------------------------------------------------------------------ */

/* XCJitArgs are XCJit_Compile's scalar arguments, and its result. */
typedef struct XCJitArgs {
    uint64_t src_len;  /* bytes of src, its NUL excluded               */
    uint64_t err_cap;  /* bytes in err, its NUL included               */
    int32_t  nsyms;    /* names and addrs entries                      */
    int32_t  reserved0;
    void    *unit;     /* out: the compiled unit, for XCJit_Symbol/Free */
} XCJitArgs;

/* XCJit_Available returns XC_OK when the compiler can be used, otherwise
 * XC_ERR_RUNTIME with the reason in err. */
XC_EXPORT int32_t XCJit_Available(char *err, uint64_t err_cap);

/* XCJit_Compile compiles src, NUL-terminated, in memory, after an implicit
 * #include <xcall_c.h>. Its headers are xcall_include/ beside this library.
 * names holds args->nsyms NUL-terminated names back to back and addrs their
 * addresses: symbols the source may use besides the whitelisted ones that
 * xcall_include/jit declares. On failure the compiler's messages are in
 * err. */
XC_EXPORT int32_t XCJit_Compile(const char *src, const char *names, const uint64_t *addrs,
                                char *err, XCJitArgs *args);

/* XCJit_Symbol returns the address of name in a compiled unit, or NULL. */
XC_EXPORT void *XCJit_Symbol(void *unit, const char *name);

/* XCJit_Free releases a compiled unit and its code. */
XC_EXPORT void XCJit_Free(void *unit);

#ifdef __cplusplus
}
#endif

#endif /* _XCALL_SDK_H_ */
