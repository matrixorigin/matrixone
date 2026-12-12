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
 * The CUDA l2 distance launcher (cgo/cuda/cuda.cpp), linked into the XCall
 * SDK when MO_CL_CUDA=1. Plain C types only: cuda.cpp is C++.
 */

#ifndef _XCALL_CUDA_H_
#define _XCALL_CUDA_H_

#include <stdbool.h>
#include <stddef.h>
#include <stdint.h>

#define VARLENA_SZ 24
#define VARLENA_INLINE_SZ 23
#define CUDA_THREADS_PER_BLOCK 256

typedef struct varlena_t {
    uint8_t bs[24];
} varlena_t;

typedef struct ptrlen_t {
    void *ptr;
    int len;
} ptrlen_t;

static inline int varlena_get_ptrlen(varlena_t *va, uint8_t *area, ptrlen_t *pl) {
    if (va->bs[0] <= VARLENA_INLINE_SZ) {
        pl->ptr = &(va->bs[1]);
        pl->len = (int)(va->bs[0]);
    } else {
        if (area == NULL) {
            return -1;
        }
        uint32_t *p = (uint32_t *) va;
        pl->ptr = area + p[1];
        pl->len = p[2];
    }
    return pl->len;
}

/* Both return 0, or a negative code with a length-prefixed message in errBuf
 * (256 bytes). area1/area2 hold the n vectors contiguously, n * vecSz bytes,
 * unless the side is const. */
int32_t cuda_l2distance_f32(uint8_t *errBuf, double *pres, int n, int vecSz, bool sq,
        varlena_t *p1, uint8_t *area1, bool isconst1,
        varlena_t *p2, uint8_t *area2, bool isconst2);
int32_t cuda_l2distance_f64(uint8_t *errBuf, double *pres, int n, int vecSz, bool sq,
        varlena_t *p1, uint8_t *area1, bool isconst1,
        varlena_t *p2, uint8_t *area2, bool isconst2);

#endif /* _XCALL_CUDA_H_ */
