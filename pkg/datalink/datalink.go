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

package datalink

import (
	"context"
	"io"
	"net/url"
	"path/filepath"
	"strconv"
	"strings"
	"sync"

	"github.com/matrixorigin/matrixone/pkg/common/async"
	"github.com/matrixorigin/matrixone/pkg/common/moerr"
	"github.com/matrixorigin/matrixone/pkg/datalink/docx"
	"github.com/matrixorigin/matrixone/pkg/datalink/pdf"
	"github.com/matrixorigin/matrixone/pkg/fileservice"
	"github.com/matrixorigin/matrixone/pkg/stage"
	"github.com/matrixorigin/matrixone/pkg/stage/stageutil"
	"github.com/matrixorigin/matrixone/pkg/vm/process"
	"golang.org/x/sync/semaphore"
)

type Datalink struct {
	Url    *url.URL
	Offset int64
	Size   int64
	MoPath string
	path   fileservice.Path
}

func NewDatalink(aurl string, proc *process.Process) (Datalink, error) {
	d, err := parseDatalink(aurl, proc)
	if err != nil {
		return Datalink{}, err
	}
	if err = process.AuthorizeSQLFileAccessPath(proc, d.path); err != nil {
		return Datalink{}, err
	}
	return d, nil
}

// NewAsyncDatalink admits only sources readable without a historical caller role.
// Parsing and stage resolution are shared with ordinary Datalinks; no I/O occurs.
func NewAsyncDatalink(aurl string, proc *process.Process) (Datalink, error) {
	d, err := parseDatalink(aurl, proc)
	if err != nil {
		return Datalink{}, err
	}
	if err = d.validateAsyncSource(); err != nil {
		return Datalink{}, err
	}
	return d, nil
}

func parseDatalink(aurl string, proc *process.Process) (Datalink, error) {

	u, err := url.Parse(aurl)
	if err != nil {
		return Datalink{}, err
	}

	moUrl, offset, size, err := parseDatalinkURL(u, proc)
	if err != nil {
		return Datalink{}, err
	}
	path, err := fileservice.ParsePath(moUrl)
	if err != nil {
		return Datalink{}, err
	}
	return Datalink{
		Url:    u,
		Offset: offset,
		Size:   size,
		MoPath: moUrl,
		path:   path,
	}, nil
}

// validateAsyncSource admits a source that a role-less CDC consumer can read.
// It classifies the resolved provider without constructing it or reading data.
// Call it on the same Datalink used for acquisition during an initial build.
func (d Datalink) validateAsyncSource() error {
	path, err := d.parsedPath()
	if err != nil {
		return err
	}
	return validateAsyncPath(path)
}

func validateAsyncPath(path fileservice.Path) error {
	local, err := fileservice.SQLFilePathRequiresAdmin(path)
	if err != nil {
		return err
	}
	if path.Service == "" || len(path.ServiceArguments) == 0 || local {
		return moerr.NewNotSupportedNoCtx("asynchronous indexes require remote Datalink sources; read local documents into a TEXT column with load_text before indexing")
	}
	return nil
}

func (d Datalink) GetBytes(proc *process.Process) ([]byte, error) {
	return d.ReadUpTo(proc, -1)
}

// ReadUpTo returns at most limit bytes. A negative limit reads all the input.
func (d Datalink) ReadUpTo(proc *process.Process, limit int64) ([]byte, error) {
	return readDatalink(proc, d, func(ctx context.Context, fs fileservice.FileService) ([]byte, error) {
		return d.readBytes(ctx, fs, limit)
	})
}

func (d Datalink) readBytes(ctx context.Context, fs fileservice.FileService, limit int64) (data []byte, err error) {
	r, err := d.newReadCloser(ctx, fs)
	if err != nil {
		return nil, err
	}

	defer func() {
		if closeErr := r.Close(); err == nil {
			err = closeErr
			if closeErr != nil {
				data = nil
			}
		}
	}()

	var reader io.Reader = r
	if ctx.Done() != nil {
		reader = datalinkContextReader{ctx: ctx, reader: r}
	}
	if limit >= 0 {
		reader = io.LimitReader(reader, limit)
	}
	return io.ReadAll(reader)
}

type datalinkContextReader struct {
	ctx    context.Context
	reader io.Reader
}

func (r datalinkContextReader) Read(p []byte) (int, error) {
	if err := r.ctx.Err(); err != nil {
		return 0, err
	}
	n, err := r.reader.Read(p)
	if ctxErr := r.ctx.Err(); ctxErr != nil {
		return 0, ctxErr
	}
	return n, err
}

// Document converters may outlive cancellation. A stalled conversion must not
// reserve an I/O slot or prevent other SQL file reads.
var documentSlots = semaphore.NewWeighted(int64(perProviderReads))

func (d Datalink) GetPlainText(proc *process.Process) ([]byte, error) {
	var extract func([]byte) ([]byte, error)
	switch strings.ToLower(filepath.Ext(d.Url.Path)) {
	case ".pdf":
		extract = pdf.GetPlainText
	case ".docx":
		extract = docx.GetPlainText
	default:
		return d.GetBytes(proc)
	}
	ctx := proc.Ctx
	if process.StatementTimeoutFromContext(ctx) == process.StatementTimeoutNone {
		data, err := d.GetBytes(proc)
		if err != nil {
			return nil, err
		}
		return extract(data)
	}
	if err := ctx.Err(); err != nil {
		return nil, err
	}
	path, err := d.parsedPath()
	if err != nil {
		return nil, err
	}
	mode, source := fileservice.SQLReadModeForPath(proc.GetFileService(), d.MoPath, path, false, true)
	releaseInput, err := documentInputs.acquire(ctx, mode, source)
	if err != nil {
		return nil, err
	}
	data, err := readClassifiedDatalink(proc, mode, source, func(ctx context.Context, fs fileservice.FileService) ([]byte, error) {
		return d.readBytes(ctx, fs, -1)
	}, releaseInput)
	if err != nil {
		return nil, err
	}
	if err = documentSlots.Acquire(ctx, 1); err != nil {
		releaseInput()
		return nil, err
	}
	release := func() {
		documentSlots.Release(1)
		releaseInput()
	}
	return async.Await(ctx, release, func(ctx context.Context) ([]byte, error) {
		if err := ctx.Err(); err != nil {
			return nil, err
		}
		return extract(data)
	}, nil)
}

func (d Datalink) NewWriter(proc *process.Process) (*fileservice.FileServiceWriter, error) {
	return fileservice.NewFileServiceWriterWithFileService(proc.GetFileService(), d.MoPath, process.SQLFileAccessContext(proc.Ctx, proc))
}

// ParseDatalink extracts data from a Datalink string
// and returns the Mo FS url, []int{offset,size}, fileType and error
// Mo FS url: The URL that is used by MO FS to access the file
// offsetSize: The offset and size of the file to be read
func ParseDatalink(fsPath string, proc *process.Process) (string, []int64, error) {
	u, err := url.Parse(fsPath)
	if err != nil {
		return "", nil, err
	}
	moURL, offset, size, err := parseDatalinkURL(u, proc)
	if err != nil {
		return "", nil, err
	}
	return moURL, []int64{offset, size}, nil
}

// ValidateAsyncDatalinkSource checks a final stored value using the same
// resolver and policy as NewAsyncDatalink, without constructing an I/O object.
func ValidateAsyncDatalinkSource(aurl string, proc *process.Process) error {
	u, err := url.Parse(aurl)
	if err != nil {
		return err
	}
	var scratch [7]string
	fields, file, err := resolveDatalinkURL(u, proc, scratch[:0])
	if err != nil {
		return err
	}
	if _, _, err = parseDatalinkRange(u); err != nil {
		return err
	}
	path, err := fileservice.ParsePathFromServiceFields(fields, file)
	if err != nil {
		return err
	}
	return validateAsyncPath(path)
}

func parseDatalinkURL(u *url.URL, proc *process.Process) (string, int64, int64, error) {
	var scratch [7]string
	fields, file, err := resolveDatalinkURL(u, proc, scratch[:0])
	if err != nil {
		return "", 0, 0, err
	}
	moURL, err := fileservice.EncodeServicePath(fields, file)
	if err != nil {
		return "", 0, 0, err
	}
	offset, size, err := parseDatalinkRange(u)
	if err != nil {
		return "", 0, 0, err
	}
	return moURL, offset, size, nil
}

func resolveDatalinkURL(u *url.URL, proc *process.Process, fields []string) ([]string, string, error) {
	switch u.Scheme {
	case stage.FILE_PROTOCOL:
		return fields, strings.Join([]string{u.Host, u.Path}, ""), nil
	case stage.HDFS_PROTOCOL:
		return append(fields, "hdfs", "endpoint="+u.Host), u.Path, nil
	case stage.STAGE_PROTOCOL:
		source, err := stageutil.UrlToStageDefFromURL(u, proc)
		if err != nil {
			return nil, "", err
		}
		fields, file, _, err := source.AppendPathParts(fields)
		return fields, file, err
	default:
		return nil, "", moerr.NewNYINoCtxf("unsupported url scheme %s", u.Scheme)
	}
}

func parseDatalinkRange(u *url.URL) (int64, int64, error) {
	var err error
	// Keep the public range slice at the public boundary. Most row values have
	// no query and need neither a range allocation nor an empty query map.
	offset, size := int64(0), int64(-1)
	if u.RawQuery != "" {
		urlParams := make(map[string]string)
		for k, v := range u.Query() {
			urlParams[strings.ToLower(k)] = strings.ToLower(v[0])
		}
		if _, ok := urlParams["offset"]; ok {
			if offset, err = strconv.ParseInt(urlParams["offset"], 10, 64); err != nil {
				return 0, 0, err
			}
		}
		if _, ok := urlParams["size"]; ok {
			if size, err = strconv.ParseInt(urlParams["size"], 10, 64); err != nil {
				return 0, 0, err
			}
		}
	}
	if offset < 0 {
		return 0, 0, moerr.NewInternalErrorNoCtx("offset cannot be negative")
	}

	if size < -1 {
		return 0, 0, moerr.NewInternalErrorNoCtx("size cannot be less than -1")
	}

	return offset, size, nil
}

func (d Datalink) NewReadCloser(proc *process.Process) (io.ReadCloser, error) {
	return d.newReadCloser(process.SQLFileAccessContext(proc.Ctx, proc), proc.GetFileService())
}

func (d Datalink) newReadCloser(ctx context.Context, fs fileservice.FileService) (io.ReadCloser, error) {
	etl, readPath, release, err := d.openService(ctx, fs)
	if err != nil {
		return nil, err
	}
	var r io.ReadCloser
	vec := fileservice.IOVector{
		FilePath: readPath,
		Entries:  []fileservice.IOEntry{fileservice.ReadAtMostEntry(d.Offset, d.Size, &r)},
	}
	// A named service may hold ranges or whole files warmed by other
	// consumers. External names can be deleted and reused by a peer
	// without invalidating this service's caches.
	if release == nil {
		vec.Policy = fileservice.SkipAllCache
		ctx = fileservice.WithHDFSReadCancellation(ctx, etl)
	}
	err = etl.Read(ctx, &vec)
	if err == nil {
		err = ctx.Err()
	}
	if err != nil {
		if r != nil {
			_ = r.Close()
		}
		vec.Release()
		if release != nil {
			release()
		}
		return nil, err
	}
	// A disk-cache reader may borrow the entry's allocated data until Close.
	if vec.Entries[0].Data != nil || vec.Entries[0].CachedData != nil {
		r = fileservice.NewReadCloserWithCleanup(r, vec.Release)
	}
	if release != nil {
		return fileservice.NewReadCloserWithCleanup(r, release), nil
	}
	return r, nil
}

// StatFile authorizes and stats the resolved target while closing a temporary
// ETL service on every exit path. Configured named services are borrowed and
// remain owned by the process registry.
func (d Datalink) StatFile(proc *process.Process) (*fileservice.DirEntry, error) {
	return readDatalink(proc, d, d.statFile)
}

func (d Datalink) statFile(ctx context.Context, fs fileservice.FileService) (*fileservice.DirEntry, error) {
	etl, readPath, release, err := d.openService(ctx, fs)
	if err != nil {
		return nil, err
	}
	if release != nil {
		defer release()
	}
	return etl.StatFile(ctx, readPath)
}

// Named services belong to their registry. For an owned service, cancellation
// can interrupt a blocked open or read. The worker always joins that cleanup.
func (d Datalink) openService(ctx context.Context, fs fileservice.FileService) (fileservice.ETLFileService, string, func(), error) {
	path, err := d.parsedPath()
	if err != nil {
		return nil, "", nil, err
	}
	etl, readPath, err := fileservice.GetForETLWithParsedPath(ctx, fs, d.MoPath, path)
	if err != nil {
		return nil, "", nil, err
	}
	if path.Service != "" && len(path.ServiceArguments) == 0 {
		return etl, readPath, nil, nil
	}
	closeService := func() { etl.Close(context.WithoutCancel(ctx)) }
	if ctx.Done() == nil {
		return etl, readPath, closeService, nil
	}
	closeOnce := sync.OnceFunc(closeService)
	stop := context.AfterFunc(ctx, closeOnce)
	return etl, readPath, func() {
		stop()
		closeOnce()
	}, nil
}

func (d Datalink) parsedPath() (fileservice.Path, error) {
	if d.path.File != "" || d.path.Service != "" || len(d.path.ServiceArguments) != 0 {
		return d.path, nil
	}
	return fileservice.ParsePath(d.MoPath)
}
