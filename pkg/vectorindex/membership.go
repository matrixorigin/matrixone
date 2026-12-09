// Copyright 2026 Matrix Origin
//
// Licensed under the Apache License, Version 2.0 (the "License");
// you may not use this file except in compliance with the License.
// You may obtain a copy of the License at
//
//      http://www.apache.org/licenses/LICENSE-2.0
//
// Unless required by applicable law or agreed to in writing, software
// distributed under the License is distributed on an "AS IS" BASIS,
// WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
// See the License for the specific language governing permissions and
// limitations under the License.

package vectorindex

import (
	"math"

	"github.com/matrixorigin/matrixone/pkg/common/docfilter"
	"github.com/matrixorigin/matrixone/pkg/common/moerr"
)

// ShareMembership takes a reference to the membership filter of a runtime filter
// producer, with count distinct keys, for an index search of algo. The search tests
// it in C or C++, so it must be an exact set in C memory (cbitmap, CRoaring, sorted64
// or paged bitmap). empty reports an exact empty key set; then filter is nil. The caller
// frees filter.
func ShareMembership(algo string, f docfilter.MembershipFilter, count uint64) (
	filter docfilter.MembershipFilter, empty bool, err error) {
	if f == nil || count == 0 {
		return nil, true, nil
	}
	if _, err = docfilter.CExactMembershipOf(f); err != nil {
		return nil, false, moerr.NewInvalidInputNoCtxf("%s membership filter is not an exact integer key set", algo)
	}
	if filter = docfilter.TryShare(f); filter == nil {
		return nil, false, moerr.NewInvalidStateNoCtxf("%s membership filter was released", algo)
	}
	return filter, false, nil
}

// FilterMaskAdmissionBytes is the smallest filter-mask estimate AdmitFilterMask
// reserves; a smaller estimate is not admitted.
const FilterMaskAdmissionBytes = int64(1 << 20)

// AdmitFilterMask reserves with admission the host memory a filtered cuVS search over
// rows builds on the CPU: its per-row filter mask and the copy of the delete bitmap
// ANDed into it, rows/8 bytes each. A search without a filter, or a reservation below
// FilterMaskAdmissionBytes, reserves nothing. The returned release is never nil.
func AdmitFilterMask(admission docfilter.MemoryAdmission, rt RuntimeConfig, rows uint64) (func(), error) {
	noop := func() {}
	if rt.FilterJSON == "" && rt.Membership == nil {
		return noop, nil
	}
	mask := (rows + 7) / 8
	if mask > uint64(math.MaxInt64)/2 {
		return noop, nil
	}
	bytes := 2 * mask
	if int64(bytes) < FilterMaskAdmissionBytes {
		return noop, nil
	}
	release, err := docfilter.AcquireMemory(admission, int64(bytes))
	if err != nil {
		return nil, err
	}
	if release == nil {
		return noop, nil
	}
	return release, nil
}
