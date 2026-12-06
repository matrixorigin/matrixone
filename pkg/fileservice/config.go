// Copyright 2022 Matrix Origin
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

package fileservice

import (
	"context"
	"fmt"
	"strings"

	"github.com/matrixorigin/matrixone/pkg/common/moerr"
	"github.com/matrixorigin/matrixone/pkg/perfcounter"
)

const (
	memFileServiceBackend     = "MEM"
	diskFileServiceBackend    = "DISK"
	diskV2FileServiceBackend  = "DISK-V2"
	diskETLFileServiceBackend = "DISK-ETL"
	diskTmpFileServiceBackend = "DISK-TMP"
	s3FileServiceBackend      = "S3"
	minioFileServiceBackend   = "MINIO"
)

// Config fileService config
type Config struct {
	// Name name of fileservice, describe what an instance of fileservice is used for
	Name string `toml:"name"`
	// Backend fileservice backend. [MEM|DISK|DISK-V2|DISK-ETL|S3|MINIO]
	// DISK uses the legacy per-2KB-block CRC32 format; DISK-V2 stores raw bytes
	// matching the S3 (disk-backed) on-disk format.
	Backend string `toml:"backend"`
	// S3 used to create fileservice using s3 as the backend
	S3 ObjectStorageArguments `toml:"s3"`
	// Cache specifies configs for cache
	Cache CacheConfig `toml:"cache"`
	// DataDir used to create fileservice using DISK as the backend
	DataDir string `toml:"data-dir"`
	// FixMissing inidicates the file service to try its best to fix missing files
	FixMissing bool `toml:"fix-missing"`
	// DropPageCacheOnRead makes the DISK / DISK-V2 backends advise the kernel
	// to drop the page cache of every range they read. Off by default: the
	// page cache is what keeps repeated scans of a local-disk store off the
	// device. Enabling it lowers the page cache charged to a memory-limited
	// container; the advice is best effort, not a limit. Fixed when the file
	// service is created.
	DropPageCacheOnRead bool `toml:"drop-page-cache-on-read"`
}

// NewFileServicesFunc creates a new *FileServices
type NewFileServicesFunc = func(defaultName string) (*FileServices, error)

// NewFileService create file service from config
func NewFileService(
	ctx context.Context, cfg Config, perfCounterSets []*perfcounter.CounterSet,
) (FileService, error) {
	if cfg.Name == "" {
		panic("empty name")
	}
	switch strings.ToUpper(cfg.Backend) {
	case memFileServiceBackend:
		return newMemFileService(cfg, perfCounterSets)
	case diskFileServiceBackend:
		return newDiskFileService(ctx, cfg, perfCounterSets)
	case diskV2FileServiceBackend:
		return newDiskV2FileService(ctx, cfg, perfCounterSets)
	case diskETLFileServiceBackend:
		return newDiskETLFileService(cfg, perfCounterSets)
	case diskTmpFileServiceBackend:
		return newTmpFileService(cfg, perfCounterSets)
	case minioFileServiceBackend:
		return newMinioFileService(ctx, cfg, perfCounterSets)
	case s3FileServiceBackend:
		return newS3FileService(ctx, cfg, perfCounterSets)
	default:
		return nil, moerr.NewInternalErrorNoCtxf("file service backend %s not implemented", cfg.Backend)
	}
}

func newMemFileService(cfg Config, perfCounters []*perfcounter.CounterSet) (FileService, error) {
	fs, err := NewMemoryFS(
		cfg.Name,
		cfg.Cache,
		perfCounters,
	)
	if err != nil {
		return nil, err
	}
	return fs, nil
}

func newDiskFileService(ctx context.Context, cfg Config, perfCounters []*perfcounter.CounterSet) (FileService, error) {
	if cfg.DataDir == "" {
		panic(fmt.Sprintf("empty data dir: %+v", cfg))
	}
	fs, err := NewLocalFS(
		ctx,
		cfg.Name,
		cfg.DataDir,
		cfg.Cache,
		perfCounters,
	)
	if err != nil {
		return nil, err
	}
	fs.dropPageCacheOnRead = cfg.DropPageCacheOnRead
	return fs, nil
}

func newDiskV2FileService(ctx context.Context, cfg Config, perfCounters []*perfcounter.CounterSet) (FileService, error) {
	if cfg.DataDir == "" {
		panic(fmt.Sprintf("empty data dir: %+v", cfg))
	}
	fs, err := NewLocalFS2(
		ctx,
		cfg.Name,
		cfg.DataDir,
		cfg.Cache,
		perfCounters,
	)
	if err != nil {
		return nil, err
	}
	fs.dropPageCacheOnRead = cfg.DropPageCacheOnRead
	return fs, nil
}

func newDiskETLFileService(cfg Config, _ []*perfcounter.CounterSet) (FileService, error) {
	fs, err := NewLocalETLFS(
		cfg.Name,
		cfg.DataDir,
	)
	if err != nil {
		return nil, err
	}
	return fs, nil
}

func newTmpFileService(cfg Config, _ []*perfcounter.CounterSet) (FileService, error) {
	fs, err := NewTmpFileService(
		cfg.Name,
		cfg.DataDir,
		TmpFileGCInterval,
	)
	if err != nil {
		return nil, err
	}
	return fs, nil
}

func newMinioFileService(
	ctx context.Context, cfg Config, perfCounters []*perfcounter.CounterSet,
) (FileService, error) {
	cfg.S3.Name = cfg.Name
	cfg.S3.IsMinio = true
	fs, err := NewS3FS(
		ctx,
		cfg.S3,
		cfg.Cache,
		perfCounters,
		false,
		false,
	)
	if err != nil {
		return nil, err
	}
	return fs, nil
}

func newS3FileService(
	ctx context.Context, cfg Config, perfCounters []*perfcounter.CounterSet,
) (FileService, error) {

	cfg.S3.Name = cfg.Name
	fs, err := NewS3FS(
		ctx,
		cfg.S3,
		cfg.Cache,
		perfCounters,
		false,
		false,
	)
	if err != nil {
		return nil, err
	}

	if cfg.FixMissing || *fixMissingFlag || fixMissingFromEnv {
		//TODO use context.WithoutCancel(ctx)
		go fs.restoreFromDiskCache(context.Background())
	}

	return fs, nil
}
