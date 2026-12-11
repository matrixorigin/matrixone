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

#ifndef _XCALL_L2DISTANCE_H_
#define _XCALL_L2DISTANCE_H_

#include "xcall_sdk.h"

/* Shared by the C and CUDA entry points. */
int32_t xc_l2_check(XCVector *in, int32_t nIn, XCVector *out, int32_t nOut, uint8_t oid);
int32_t xc_l2_f32_loop(XCVector *in, XCVector *out, bool sq);
int32_t xc_l2_f64_loop(XCVector *in, XCVector *out, bool sq);

#endif /* _XCALL_L2DISTANCE_H_ */
