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

package ctl

import (
	"strings"

	"github.com/matrixorigin/matrixone/pkg/common/moerr"
	"github.com/matrixorigin/matrixone/pkg/fileservice"
	"github.com/matrixorigin/matrixone/pkg/objectio"
	"github.com/matrixorigin/matrixone/pkg/vm/process"
)

// ClearMemoryCacheScope is the scope a clear reports: the process that ran it.
const ClearMemoryCacheScope = "process"

// ClearMemoryCacheResult reports what a clear covered and the bytes each kind
// of memory cache held before it was emptied.
type ClearMemoryCacheResult struct {
	Scope              string `json:"scope"`
	DataCacheBytes     int64  `json:"data_cache_bytes"`
	MetadataCacheBytes int64  `json:"metadata_cache_bytes"`
}

// handleClearMemoryCache removes every entry cached before the call from the
// memory caches of the process that runs the statement, the file-service data
// caches and the object metadata cache, so later reads fill them from the
// beginning. Freed buffers stay with the cache allocators for the refill.
//
// The caches belong to the process, not to the CN: in a launch that runs
// several services in one process, they share the caches and all of them are
// cleared. Other processes and disk caches are not affected. A cold-cache
// benchmark can use it instead of restarting the service, which also discards
// statistics, plans and in-memory timers.
//
// Usage:
//
//	select mo_ctl('cn', 'ClearMemoryCache', '');
func handleClearMemoryCache(
	proc *process.Process,
	service serviceType,
	parameter string,
	_ requestSender,
) (Result, error) {
	if service != cn {
		return Result{}, moerr.NewWrongServiceNoCtx("CN", string(service))
	}
	if strings.TrimSpace(parameter) != "" {
		return Result{}, moerr.NewInvalidInput(
			proc.Ctx, "ClearMemoryCache takes no parameter")
	}

	result := ClearMemoryCacheResult{Scope: ClearMemoryCacheScope}
	dataCaches, err := fileservice.ClearMemoryCaches(proc.Ctx)
	if err != nil {
		return Result{}, err
	}
	for _, used := range dataCaches {
		result.DataCacheBytes += used
	}
	if result.MetadataCacheBytes, err = objectio.ClearCache(proc.Ctx); err != nil {
		return Result{}, err
	}
	return Result{
		Method: ClearMemoryCacheMethod,
		Data:   result,
	}, nil
}
