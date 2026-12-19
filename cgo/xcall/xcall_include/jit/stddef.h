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

/* The standard headers of a LANGUAGE C function, which is compiled by tcc
 * with -nostdinc: these, not the host's. A function may call only the libc
 * and libm functions they declare (xc_jit_symbols in xcall_jit.c). */

#ifndef _XC_JIT_STDDEF_H_
#define _XC_JIT_STDDEF_H_

_Static_assert(sizeof(long) == 8 && sizeof(void *) == 8, "XCall C functions need LP64");

typedef unsigned long size_t;
typedef long ptrdiff_t;

#define NULL ((void *)0)
#define offsetof(type, member) ((size_t) & ((type *)0)->member)

#endif
