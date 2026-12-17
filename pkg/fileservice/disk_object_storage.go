// Copyright 2024 Matrix Origin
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
	"errors"
	"io"
	"iter"
	"os"
	"path"
	"path/filepath"
	"strings"
	"syscall"
	"time"

	"github.com/matrixorigin/matrixone/pkg/common/moerr"
	"github.com/matrixorigin/matrixone/pkg/logutil"
	"github.com/matrixorigin/matrixone/pkg/perfcounter"
	"go.uber.org/zap"
)

type diskObjectStorage struct {
	path            string
	perfCounterSets []*perfcounter.CounterSet
}

func newDiskObjectStorage(
	_ context.Context,
	args ObjectStorageArguments,
	perfCounterSets []*perfcounter.CounterSet,
) (*diskObjectStorage, error) {

	if err := args.validate(); err != nil {
		return nil, err
	}

	logutil.Info("new object storage",
		zap.Any("sdk", "disk"),
		zap.Any("arguments", args),
	)

	path, err := filepath.Abs(args.Bucket)
	if err != nil {
		return nil, err
	}
	if err := os.MkdirAll(path, 0755); err != nil && !os.IsExist(err) {
		return nil, err
	}

	return &diskObjectStorage{
		path:            path,
		perfCounterSets: perfCounterSets,
	}, nil
}

var _ ObjectStorage = new(diskObjectStorage)

func (d *diskObjectStorage) Delete(ctx context.Context, keys ...string) (err error) {
	if err := ctx.Err(); err != nil {
		return err
	}

	perfcounter.Update(ctx, func(counter *perfcounter.CounterSet) {
		counter.FileService.S3.Delete.Add(1)
	}, d.perfCounterSets...)

	for _, key := range keys {
		path := filepath.Join(d.path, key)
		if removeErr := os.Remove(path); removeErr != nil && !os.IsNotExist(removeErr) {
			err = errors.Join(err, removeErr)
		}
	}
	return err
}

func (d *diskObjectStorage) Exists(ctx context.Context, key string) (bool, error) {
	if err := ctx.Err(); err != nil {
		return false, err
	}
	path := filepath.Join(d.path, key)
	_, err := os.Stat(path)
	if err != nil {
		if os.IsNotExist(err) {
			return false, nil
		}
		return false, err
	}
	return true, nil
}

func (d *diskObjectStorage) List(
	ctx context.Context,
	prefix string,
) iter.Seq2[*DirEntry, error] {
	return func(yield func(*DirEntry, error) bool) {
		if err := ctx.Err(); err != nil {
			yield(nil, err)
			return
		}

		perfcounter.Update(ctx, func(counter *perfcounter.CounterSet) {
			counter.FileService.S3.List.Add(1)
		}, d.perfCounterSets...)

		dir, prefix := path.Split(prefix)

		end, err := pageRequest(ctx)
		if err != nil {
			yield(nil, err)
			return
		}
		f, err := os.Open(filepath.Join(d.path, dir))
		end()
		if err != nil {
			if os.IsNotExist(err) {
				return
			}
			yield(nil, err)
			return
		}
		defer f.Close()

	read:
		for {
			end, err := pageRequest(ctx)
			if err != nil {
				yield(nil, err)
				return
			}
			infos, err := f.Readdir(256)
			end()

			for _, info := range infos {
				name := info.Name()
				if strings.HasSuffix(name, ".mofstemp") {
					continue
				}
				if !strings.HasPrefix(name, prefix) {
					continue
				}
				if !yield(&DirEntry{
					IsDir: info.IsDir(),
					Name:  path.Join(dir, name),
					Size:  info.Size(),
				}, nil) {
					break read
				}
			}

			if err != nil {
				if err == io.EOF {
					break read
				}
				yield(nil, err)
				return
			}

		}
	}
}

func (d *diskObjectStorage) Read(ctx context.Context, key string, min *int64, max *int64) (r io.ReadCloser, err error) {
	if err := ctx.Err(); err != nil {
		return nil, err
	}

	perfcounter.Update(ctx, func(counter *perfcounter.CounterSet) {
		counter.FileService.S3.Get.Add(1)
	}, d.perfCounterSets...)

	path := filepath.Join(d.path, key)
	f, err := os.Open(path)
	if err != nil {
		if os.IsNotExist(err) {
			return nil, moerr.NewFileNotFoundNoCtx(key)
		}
		return nil, err
	}
	defer closeOnError(&err, f)
	if stat, err := f.Stat(); err == nil {
		noteObjectSize(ctx, stat.Size())
	}

	reader, err := readObjectRange(f, key, min, max)
	if err != nil {
		info, statErr := f.Stat()
		if min == nil || !errors.Is(err, syscall.EINVAL) || statErr != nil || !info.Mode().IsRegular() || *min <= info.Size() {
			return nil, err
		}
		reader, err = strings.NewReader(""), nil
	}

	adviseOffset := int64(0)
	adviseLength := int64(0)
	if min != nil {
		adviseOffset = *min
	}
	if max != nil {
		adviseLength = *max - adviseOffset
	}

	return &readCloser{
		r: reader,
		closeFunc: func() error {
			fadviseDontNeed(f, adviseOffset, adviseLength)
			return f.Close()
		},
	}, nil
}

func (d *diskObjectStorage) Stat(ctx context.Context, key string) (size int64, err error) {
	if err := ctx.Err(); err != nil {
		return 0, err
	}

	perfcounter.Update(ctx, func(counter *perfcounter.CounterSet) {
		counter.FileService.S3.Head.Add(1)
	}, d.perfCounterSets...)

	path := filepath.Join(d.path, key)
	stat, err := os.Stat(path)
	if err != nil {
		if os.IsNotExist(err) {
			return 0, moerr.NewFileNotFoundNoCtx(key)
		}
		return 0, err
	}

	size = stat.Size()

	return
}

func (d *diskObjectStorage) Write(ctx context.Context, key string, r io.Reader, sizeHint *int64, expire *time.Time) (err error) {
	tempPath, err := d.stage(ctx, key, r, sizeHint)
	if err != nil {
		return err
	}
	return d.publish(ctx, key, tempPath)
}

// stage writes the bytes of r, sizeHint when set, into a durable temporary file of d and
// returns its path.
func (d *diskObjectStorage) stage(ctx context.Context, key string, r io.Reader, sizeHint *int64) (tempPath string, err error) {
	if err := ctx.Err(); err != nil {
		return "", err
	}

	perfcounter.Update(ctx, func(counter *perfcounter.CounterSet) {
		counter.FileService.S3.Put.Add(1)
	}, d.perfCounterSets...)

	var tempFile *os.File
	if exclusiveWrite(ctx) {
		tempFile, err = newExclusiveStage(d.path, key)
	} else {
		tempFile, err = os.CreateTemp(d.path, "*.mofstemp")
	}
	if err != nil {
		return "", err
	}
	staged := false
	defer func() {
		if closeErr := tempFile.Close(); closeErr != nil && !errors.Is(closeErr, os.ErrClosed) {
			err = errors.Join(err, closeErr)
		}
		// The file is removed unless its path is returned.
		if !staged {
			if removeErr := os.Remove(tempFile.Name()); removeErr != nil && !os.IsNotExist(removeErr) {
				err = errors.Join(err, removeErr)
			}
		}
	}()

	var buf []byte
	put := ioBufferPool.Get(&buf)
	defer put.Put()
	// The writer hides ReadFrom, so the copy uses buf.
	n, err := io.CopyBuffer(struct{ io.Writer }{tempFile}, r, buf)
	if err != nil {
		return "", err
	}
	if sizeHint != nil && n != *sizeHint {
		return "", moerr.NewSizeNotMatchNoCtx(key)
	}
	if err := tempFile.Sync(); err != nil {
		return "", err
	}
	if err := tempFile.Close(); err != nil {
		return "", err
	}
	staged = true
	return tempFile.Name(), nil
}

// publish takes ownership of tempPath on entry, including on failure.
func (d *diskObjectStorage) publish(ctx context.Context, key, tempPath string) (err error) {
	owned := true
	defer func() {
		if owned {
			if removeErr := os.Remove(tempPath); removeErr != nil && !os.IsNotExist(removeErr) {
				err = errors.Join(err, removeErr)
			}
		}
	}()
	path := filepath.Join(d.path, key)
	if err := os.MkdirAll(filepath.Dir(path), 0755); err != nil && !os.IsExist(err) {
		return err
	}
	if exclusiveWrite(ctx) {
		owned = false
		if err := publishExclusive(tempPath, path, key); err != nil {
			return err
		}
		fadviseDontNeedPath(path, 0, 0)
		return nil
	}
	if err := os.Rename(tempPath, path); err != nil {
		return err
	}
	owned = false
	fadviseDontNeedPath(path, 0, 0)
	return nil
}
