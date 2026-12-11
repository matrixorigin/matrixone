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
 *     int32_t XCall_<name>(XCVector *inArgs, int32_t nInArgs,
 *                          XCVector *outArgs, int32_t nOutArgs);
 *
 * and processes one batch: every input and output has the same row count.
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

#include <stdbool.h>
#include <stddef.h>
#include <stdint.h>

#include "xcall_types.h"

#ifdef __cplusplus
extern "C" {
#endif

#define XC_EXPORT __attribute__((visibility("default")))

#define XC_ABI_VERSION 1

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
#define XC_ERR_TEST      99 /* returned on purpose by XCall_test_fail   */

/* The library's own entry points. */
XC_EXPORT int32_t     XCall_AbiInfo(XCAbiInfo *info);
XC_EXPORT void        XCall_FreeVec(XCVector *vecs, int32_t nVecs);
XC_EXPORT const char *XCall_StrError(int32_t rc);
/* XCall_ErrDetail returns and clears the detail the calling thread's last
 * failed call recorded, such as the accelerator runtime's own message, or ""
 * when it recorded none. The string is valid until the thread's next call
 * into the SDK. */
XC_EXPORT const char *XCall_ErrDetail(void);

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

/* xc_set_err_detail records msg as the calling thread's error detail, for
 * XCall_ErrDetail. A kernel calls it just before returning an error code. */
void xc_set_err_detail(const char *msg);

/* xc_check_input validates the shape of an input against length rows. */
int32_t xc_check_input(const XCVector *v, int64_t length);

/* ---------------------------------------------------------------------------
 * Writing outputs. MatrixOne sets cls, typ and length before the call; the
 * kernel calls xc_out_begin, then writes every row.
 * ------------------------------------------------------------------------ */

/* xc_out_begin makes room for length values in data, empties area, and
 * clears the null bitmap. Existing data is kept, so an aliased input can
 * still be read afterwards. */
int32_t xc_out_begin(XCVector *out);

/* xc_out_fixed returns where row i's fixed-width value goes. */
static inline void *xc_out_fixed(XCVector *out, int64_t i) {
    return out->data + i * (int64_t)out->typ.size;
}

/* xc_out_set_null marks row i NULL. */
int32_t xc_out_set_null(XCVector *out, int64_t i);

/* xc_out_set_bytes writes row i of a varlena output. xc_out_begin restarts
 * the area at 0, so a kernel whose varlena output is also an input must read
 * every long (> 23 byte) value it still needs before writing any row. A
 * fixed-width in-place update (row i read, then row i written) is safe. */
int32_t xc_out_set_bytes(XCVector *out, int64_t i, const uint8_t *p, uint64_t len);

#ifdef __cplusplus
}
#endif

#endif /* _XCALL_SDK_H_ */
