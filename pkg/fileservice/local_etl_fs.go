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
	"cmp"
	"context"
	"io"
	"iter"
	"math"
	"os"
	pathpkg "path"
	"path/filepath"
	"slices"
	"strings"
	"sync"

	"github.com/matrixorigin/matrixone/pkg/common/moerr"
)

// LocalETLFS is a FileService implementation backed by local file system and suitable for ETL operations
type LocalETLFS struct {
	confined bool
	name     string
	rootPath string
}

var _ FileService = new(LocalETLFS)

func NewLocalETLFS(name string, rootPath string) (*LocalETLFS, error) {

	// get absolute path
	if rootPath != "" {
		var err error
		rootPath, err = filepath.Abs(rootPath)
		if err != nil {
			return nil, err
		}

		// ensure dir
		f, err := os.Open(rootPath)
		if os.IsNotExist(err) {
			// not exists, create
			err := os.MkdirAll(rootPath, 0755)
			if err != nil {
				return nil, err
			}

		} else if err != nil {
			// stat error
			return nil, err

		} else {
			defer f.Close()
		}

		// resolve symlinks in the path to get the canonical path
		// This is best-effort: if EvalSymlinks fails (e.g., due to race conditions
		// in concurrent tests), we fall back to using the original path
		if resolved, err := filepath.EvalSymlinks(rootPath); err == nil {
			rootPath = resolved
		}
		// If EvalSymlinks fails, continue with the original rootPath
		// This makes the code more resilient to race conditions in test environments
	}

	return &LocalETLFS{
		name:     name,
		rootPath: rootPath,
	}, nil
}

func (l *LocalETLFS) Name() string {
	return l.name
}

func (l *LocalETLFS) Close(ctx context.Context) {
}

func (l *LocalETLFS) Write(ctx context.Context, vector IOVector) error {
	select {
	case <-ctx.Done():
		return ctx.Err()
	default:
	}

	path, err := ParsePathAtService(vector.FilePath, l.name)
	if err != nil {
		return err
	}
	nativePath := l.toNativeFilePath(path.File)

	if err := checkLocalFileAbsent(nativePath, path.File); err != nil {
		return err
	}

	// sort
	slices.SortFunc(vector.Entries, func(a, b IOEntry) int {
		return cmp.Compare(a.Offset, b.Offset)
	})

	// size
	var size int64
	if len(vector.Entries) > 0 {
		last := vector.Entries[len(vector.Entries)-1]
		size = int64(last.Offset + last.Size)
	}

	r := newIOEntriesReader(ctx, vector.Entries)

	// write
	stage, err := newLocalStage(l.rootPath, false)
	if err != nil {
		return err
	}
	defer stage.discard()
	f := stage.file

	var buf []byte
	put := ioBufferPool.Get(&buf)
	defer put.Put()
	n, err := io.CopyBuffer(f, r, buf)
	if err != nil {
		return err
	}
	if n != size {
		sizeUnknown := false
		for _, entry := range vector.Entries {
			if entry.Size < 0 {
				sizeUnknown = true
				break
			}
		}
		if !sizeUnknown {
			return moerr.NewSizeNotMatchNoCtx(path.File)
		}
	}
	if err := f.Close(); err != nil {
		return err
	}

	_, err = stage.publish(nativePath, path.File)
	return err
}

func (l *LocalETLFS) openLocal(ctx context.Context, nativePath string) (*os.File, error) {
	if !l.confined {
		return os.Open(nativePath)
	}
	rel, err := filepath.Rel(l.rootPath, nativePath)
	if err != nil || !filepath.IsLocal(rel) {
		return nil, moerr.NewSecureFilePriv(ctx)
	}
	f, err := os.OpenInRoot(l.rootPath, rel)
	if err != nil && !os.IsNotExist(err) {
		return nil, moerr.NewSecureFilePriv(ctx)
	}
	return f, err
}

func (l *LocalETLFS) statLocal(ctx context.Context, nativePath string) (os.FileInfo, error) {
	if !l.confined {
		return os.Stat(nativePath)
	}
	root, err := os.OpenRoot(l.rootPath)
	if err != nil {
		return nil, moerr.NewSecureFilePriv(ctx)
	}
	defer root.Close()
	rel, err := filepath.Rel(l.rootPath, nativePath)
	if err != nil || !filepath.IsLocal(rel) {
		return nil, moerr.NewSecureFilePriv(ctx)
	}
	info, err := root.Stat(rel)
	if err != nil && !os.IsNotExist(err) {
		return nil, moerr.NewSecureFilePriv(ctx)
	}
	return info, err
}

func (l *LocalETLFS) Read(ctx context.Context, vector *IOVector) error {
	select {
	case <-ctx.Done():
		return ctx.Err()
	default:
	}

	if len(vector.Entries) == 0 {
		return moerr.NewEmptyVectorNoCtx()
	}

	path, err := ParsePathAtService(vector.FilePath, l.name)
	if err != nil {
		return err
	}
	nativePath := l.toNativeFilePath(path.File)

	_, err = l.statLocal(ctx, nativePath)
	if os.IsNotExist(err) {
		return moerr.NewFileNotFoundNoCtx(path.File)
	}
	if err != nil {
		return err
	}

	for i := range vector.Entries {
		entry := &vector.Entries[i]
		if entry.Size == 0 {
			return moerr.NewEmptyRangeNoCtx(path.File)
		}
		if entry.done {
			continue
		}
		if err := l.readLocalETLEntry(ctx, path.File, nativePath, entry); err != nil {
			return err
		}
	}
	return nil
}

// A synchronous read closes its descriptor here. A returned reader takes
// ownership when it is the only stream destination.
func (l *LocalETLFS) readLocalETLEntry(ctx context.Context, path, nativePath string, e *IOEntry) (err error) {
	f, err := l.openLocal(ctx, nativePath)
	if os.IsNotExist(err) {
		return moerr.NewFileNotFoundNoCtx(path)
	}
	if err != nil {
		return err
	}
	defer func() {
		if err != nil || e.ReadCloserForRead == nil || e.WriterForRead != nil {
			_ = f.Close()
		}
	}()

	size := e.Size
	if size < 0 {
		size = math.MaxInt64
	}
	var r io.Reader = io.LimitReader(f, size)
	if e.Offset > 0 {
		r = io.NewSectionReader(f, e.Offset, size)
	}
	a := DefaultCacheDataAllocator()
	if e.WriterForRead != nil {
		return e.readToWriter(ctx, r, a, path)
	}
	if e.ReadCloserForRead != nil {
		e.setReadCloser(ctx, &readCloser{r: r, closeFunc: f.Close}, a)
		return nil
	}
	if e.Size < 0 {
		data, err := io.ReadAll(r)
		if err != nil {
			return err
		}
		return e.readFromBytes(ctx, data, a)
	}
	if cap(e.Data) < int(e.Size) {
		e.Data = make([]byte, e.Size)
	} else {
		e.Data = e.Data[:e.Size]
	}
	if _, err := io.ReadFull(r, e.Data); err != nil {
		return err
	}
	return e.setCachedData(ctx, e.Data, a)
}

func (l *LocalETLFS) ReadCache(ctx context.Context, vector *IOVector) error {
	return nil
}

func (l *LocalETLFS) StatFile(ctx context.Context, filePath string) (*DirEntry, error) {
	select {
	case <-ctx.Done():
		return nil, ctx.Err()
	default:
	}

	path, err := ParsePathAtService(filePath, l.name)
	if err != nil {
		return nil, err
	}
	nativePath := l.toNativeFilePath(path.File)

	stat, err := l.statLocal(ctx, nativePath)
	if os.IsNotExist(err) {
		return nil, moerr.NewFileNotFoundNoCtx(path.File)
	}
	if err != nil {
		return nil, err
	}

	if stat.IsDir() {
		return nil, moerr.NewFileNotFoundNoCtx(path.File)
	}

	return &DirEntry{
		Name:  pathpkg.Base(filePath),
		IsDir: false,
		Size:  stat.Size(),
	}, nil
}

func (l *LocalETLFS) PrefetchFile(ctx context.Context, filePath string) error {
	return nil
}

func (l *LocalETLFS) List(ctx context.Context, dirPath string) iter.Seq2[*DirEntry, error] {
	return l.list(ctx, dirPath, false)
}

// ListWithHidden includes user dot files but never unpublished writes.
func (l *LocalETLFS) ListWithHidden(ctx context.Context, dirPath string) iter.Seq2[*DirEntry, error] {
	return l.list(ctx, dirPath, true)
}

func (l *LocalETLFS) list(ctx context.Context, dirPath string, includeHidden bool) iter.Seq2[*DirEntry, error] {
	return func(yield func(*DirEntry, error) bool) {
		select {
		case <-ctx.Done():
			yield(nil, ctx.Err())
			return
		default:
		}

		path, err := ParsePathAtService(dirPath, l.name)
		if err != nil {
			yield(nil, err)
			return
		}
		nativePath := l.toNativeFilePath(path.File)

		f, err := l.openLocal(ctx, nativePath)
		if os.IsNotExist(err) {
			return
		}
		if err != nil {
			yield(nil, err)
			return
		}
		defer f.Close()

		entries, err := f.ReadDir(-1)
		for _, entry := range entries {
			name := entry.Name()
			if strings.HasPrefix(name, ".") && (!includeHidden || strings.HasPrefix(name, localStagePrefix)) {
				continue
			}
			info, ok, err := localDirEntryInfo(nativePath, entry)
			if err != nil {
				yield(nil, err)
				return
			}
			if !ok {
				continue
			}
			if !yield(&DirEntry{
				Name:  name,
				IsDir: info.IsDir(),
				Size:  info.Size(),
			}, nil) {
				return
			}
		}

		if err != nil {
			yield(nil, err)
			return
		}

	}
}

func (l *LocalETLFS) Delete(ctx context.Context, filePaths ...string) error {
	if err := ctx.Err(); err != nil {
		return err
	}
	for _, filePath := range filePaths {
		path, err := ParsePathAtService(filePath, l.name)
		if err != nil {
			return err
		}
		if err := removeLocalFiles(l.toNativeFilePath(path.File)); err != nil {
			return err
		}
	}
	return nil
}

var _ ReaderWriterFileService = new(LocalETLFS)

func (l *LocalETLFS) NewReader(ctx context.Context, filePath string) (io.ReadCloser, error) {
	select {
	case <-ctx.Done():
		return nil, ctx.Err()
	default:
	}

	path, err := ParsePathAtService(filePath, l.name)
	if err != nil {
		return nil, err
	}
	nativePath := l.toNativeFilePath(path.File)

	_, err = l.statLocal(ctx, nativePath)
	if os.IsNotExist(err) {
		return nil, moerr.NewFileNotFoundNoCtx(path.File)
	}
	if err != nil {
		return nil, err
	}

	f, err := l.openLocal(ctx, nativePath)
	if os.IsNotExist(err) {
		return nil, moerr.NewFileNotFoundNoCtx(path.File)
	}
	if err != nil {
		return nil, err
	}
	return &readCloser{
		r:         f,
		closeFunc: f.Close,
	}, nil
}

func (l *LocalETLFS) NewWriter(ctx context.Context, filePath string) (io.WriteCloser, error) {
	select {
	case <-ctx.Done():
		return nil, ctx.Err()
	default:
	}

	path, err := ParsePathAtService(filePath, l.name)
	if err != nil {
		return nil, err
	}
	nativePath := l.toNativeFilePath(path.File)

	if err := checkLocalFileAbsent(nativePath, path.File); err != nil {
		return nil, err
	}

	stage, err := newLocalStage(l.rootPath, false)
	if err != nil {
		return nil, err
	}
	f := stage.file
	return &writeCloser{
		w: f,
		closeFunc: sync.OnceValue(func() error {
			defer stage.discard()
			if err := f.Close(); err != nil {
				return err
			}
			_, err := stage.publish(nativePath, path.File)
			return err
		}),
	}, nil
}

func (l *LocalETLFS) toOSPath(filePath string) string {
	if os.PathSeparator == '/' {
		return filePath
	}
	return strings.ReplaceAll(filePath, "/", osPathSeparatorStr)
}

func (l *LocalETLFS) Cost() *CostAttr {
	return &CostAttr{
		List: CostLow,
	}
}

func (l *LocalETLFS) toNativeFilePath(filePath string) string {
	return filepath.Join(l.rootPath, l.toOSPath(filePath))
}

var _ ETLFileService = new(LocalETLFS)

func (l *LocalETLFS) ETLCompatible() {}

var _ MutableFileService = new(LocalETLFS)

func (l *LocalETLFS) NewMutator(ctx context.Context, filePath string) (Mutator, error) {
	path, err := ParsePathAtService(filePath, l.name)
	if err != nil {
		return nil, err
	}
	nativePath := l.toNativeFilePath(path.File)
	f, err := os.OpenFile(nativePath, os.O_RDWR, 0644)
	if os.IsNotExist(err) {
		return nil, moerr.NewFileNotFoundNoCtx(path.File)
	}
	return &LocalETLFSMutator{
		osFile: f,
	}, nil
}

type LocalETLFSMutator struct {
	osFile *os.File
}

func (l *LocalETLFSMutator) Mutate(ctx context.Context, entries ...IOEntry) error {
	return l.mutate(ctx, 0, entries...)
}

func (l *LocalETLFSMutator) Append(ctx context.Context, entries ...IOEntry) error {
	offset, err := l.osFile.Seek(0, io.SeekEnd)
	if err != nil {
		return err
	}
	return l.mutate(ctx, offset, entries...)
}

func (l *LocalETLFSMutator) mutate(ctx context.Context, baseOffset int64, entries ...IOEntry) error {
	select {
	case <-ctx.Done():
		return ctx.Err()
	default:
	}

	// write
	for _, entry := range entries {

		if entry.ReaderForWrite != nil {
			// seek and copy
			_, err := l.osFile.Seek(int64(entry.Offset+baseOffset), 0)
			if err != nil {
				return err
			}
			var buf []byte
			put := ioBufferPool.Get(&buf)
			defer put.Put()
			n, err := io.CopyBuffer(l.osFile, entry.ReaderForWrite, buf)
			if err != nil {
				return err
			}
			if n != entry.Size {
				return moerr.NewSizeNotMatchNoCtx("")
			}

		} else {
			// WriteAt
			n, err := l.osFile.WriteAt(entry.Data, int64(entry.Offset+baseOffset))
			if err != nil {
				return err
			}
			if int64(n) != entry.Size {
				return moerr.NewSizeNotMatchNoCtx("")
			}
		}

	}

	return nil
}

func (l *LocalETLFSMutator) Close() error {
	// sync
	if err := l.osFile.Sync(); err != nil {
		return err
	}

	// close
	if err := l.osFile.Close(); err != nil {
		return err
	}

	return nil
}

// open for read and write, raw os.File API.
func (l *LocalETLFS) EnsureDir(ctx context.Context, filePath string) error {
	return ensureLocalDir(l.toNativeFilePath(filePath))
}

func (l *LocalETLFS) OpenFile(ctx context.Context, filePath string) (*os.File, error) {
	err := ctx.Err()
	if err != nil {
		return nil, err
	}

	path, err := ParsePathAtService(filePath, l.name)
	if err != nil {
		return nil, err
	}
	nativePath := l.toNativeFilePath(path.File)
	return os.OpenFile(nativePath, os.O_RDWR, 0644)
}

// create or truncate.
func (l *LocalETLFS) CreateFile(ctx context.Context, filePath string) (*os.File, error) {
	err := ctx.Err()
	if err != nil {
		return nil, err
	}

	path, err := ParsePathAtService(filePath, l.name)
	if err != nil {
		return nil, err
	}
	nativePath := l.toNativeFilePath(path.File)
	return os.Create(nativePath)
}

// remove file
func (l *LocalETLFS) RemoveFile(ctx context.Context, filePath string) error {
	err := ctx.Err()
	if err != nil {
		return err
	}

	path, err := ParsePathAtService(filePath, l.name)
	if err != nil {
		return err
	}
	nativePath := l.toNativeFilePath(path.File)
	return os.Remove(nativePath)
}

// open/create then immediately remove.   the opend file is good for read/write.
func (l *LocalETLFS) CreateAndRemoveFile(ctx context.Context, filePath string) (*os.File, error) {
	err := ctx.Err()
	if err != nil {
		return nil, err
	}

	path, err := ParsePathAtService(filePath, l.name)
	if err != nil {
		return nil, err
	}
	nativePath := l.toNativeFilePath(path.File)
	f, err := os.Create(nativePath)
	if err != nil {
		return nil, err
	}

	// do not check error for this one
	os.Remove(nativePath)
	return f, nil
}
