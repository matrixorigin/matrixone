// Copyright 2021 Matrix Origin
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

package ioutil

import (
	"context"

	"github.com/matrixorigin/matrixone/pkg/common/moerr"
	"github.com/matrixorigin/matrixone/pkg/container/types"
	"github.com/matrixorigin/matrixone/pkg/fileservice"
	"github.com/matrixorigin/matrixone/pkg/objectio"
)

type PrefetchType uint8

const (
	PrefetchFileType PrefetchType = iota
	PrefetchMetaType
)

// PrefetchParams is the parameter of the executed IoPipeline.PrefetchParams, which
// provides the merge function, which can merge the PrefetchParams requests of
// multiple blocks in an object/file
type PrefetchParams struct {
	fs  fileservice.FileService
	key objectio.Location
	typ PrefetchType
	// policy is the file-service policy the prefetch of the object runs under.
	policy fileservice.Policy
}

func BuildPrefetchParams(service fileservice.FileService, key objectio.Location) (PrefetchParams, error) {
	if err := validatePrefetchLocation(key); err != nil {
		return PrefetchParams{}, err
	}
	pp := buildPrefetchParams(service, key)
	return pp, nil
}

func validatePrefetchLocation(key objectio.Location) error {
	if key.IsEmpty() {
		return moerr.NewInvalidInputNoCtx("object location is empty")
	}
	return nil
}

type fetchParams struct {
	idxes  []uint16
	typs   []types.Type
	blk    uint16
	reader *objectio.ObjectReader
}

func buildPrefetchParams(service fileservice.FileService, key objectio.Location) PrefetchParams {
	return PrefetchParams{
		fs:  service,
		key: key,
	}
}

// prefetchTarget identifies the prefetch of an object into one cache: the index-file
// cache for an IndexFileObject prefetch, the disk cache otherwise.
type prefetchTarget struct {
	name  string
	index bool
}

// mergePrefetch merges the prefetches of each object into one per cache it fills.
func mergePrefetch(processes []PrefetchParams) map[prefetchTarget]PrefetchParams {
	pc := make(map[prefetchTarget]PrefetchParams)
	for _, p := range processes {
		key := prefetchTarget{name: p.key.Name().String(), index: p.policy.Any(fileservice.IndexFileObject)}
		p.policy |= pc[key].policy
		pc[key] = p
	}
	return pc
}

func Prefetch(
	sid string,
	service fileservice.FileService,
	key objectio.Location,
) error {
	return PrefetchWithPolicy(sid, service, key, 0)
}

// PrefetchWithPolicy prefetches the object at key, its download running under the
// file-service policy bits policy.
func PrefetchWithPolicy(
	sid string,
	service fileservice.FileService,
	key objectio.Location,
	policy fileservice.Policy,
) error {
	params, err := BuildPrefetchParams(service, key)
	if err != nil {
		return err
	}
	params.typ = PrefetchFileType
	params.policy = policy
	return MustGetPipeline(sid).Prefetch(params)
}

// PrefetchSkipped reports whether the whole-object preload of blk's object is
// skipped for a read under policy.
func PrefetchSkipped(ctx context.Context, service fileservice.FileService, policy fileservice.Policy, blk *objectio.BlockInfo) bool {
	if !policy.SkipsFullFilePreloads() && !policy.Any(fileservice.NarrowRead, fileservice.IndexFileObject) {
		return false
	}
	return fileservice.FullFilePreloadSkipped(ctx, service, policy, blk.MetaLocation().Name().String())
}

func PrefetchMeta(
	sid string,
	service fileservice.FileService,
	key objectio.Location,
) error {
	params, err := BuildPrefetchParams(service, key)
	if err != nil {
		return err
	}
	params.typ = PrefetchMetaType
	return MustGetPipeline(sid).Prefetch(params)
}
