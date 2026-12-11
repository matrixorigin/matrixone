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

//go:build linux

package mpool

import (
	"bytes"
	"os"
	"strconv"

	"golang.org/x/sys/unix"
)

// hugePageSize is the transparent huge page size, or 0 when transparent huge
// pages are off or unknown. It is read once: the size is fixed when the
// kernel boots.
var hugePageSize = readHugePageSize()

func readHugePageSize() int64 {
	const thp = "/sys/kernel/mm/transparent_hugepage/"
	enabled, err := os.ReadFile(thp + "enabled")
	if err != nil || bytes.Contains(enabled, []byte("[never]")) {
		return 0
	}
	text, err := os.ReadFile(thp + "hpage_pmd_size")
	if err != nil {
		return 0
	}
	size, err := strconv.ParseInt(string(bytes.TrimSpace(text)), 10, 64)
	if err != nil || size <= int64(os.Getpagesize()) || size&(size-1) != 0 {
		return 0
	}
	return size
}

// adviseHugePages asks the kernel to back bs with huge pages. It is only
// advice: without a free huge page the memory is ordinary pages, which is
// still correct.
func adviseHugePages(bs []byte) {
	_ = unix.Madvise(bs, unix.MADV_HUGEPAGE)
}
