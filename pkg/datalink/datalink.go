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
	"math"
	"net/url"
	"path/filepath"
	"runtime"
	"strconv"
	"strings"
	"sync"

	"github.com/matrixorigin/matrixone/pkg/common/async"
	"github.com/matrixorigin/matrixone/pkg/common/moerr"
	"github.com/matrixorigin/matrixone/pkg/container/types"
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
	return d.GetBytesLimit(proc, -1)
}

func (d Datalink) GetBytesLimit(proc *process.Process, maxBytes int64) ([]byte, error) {
	ctx, fs := proc.Ctx, proc.GetFileService()
	if _, timed := ctx.Deadline(); !timed {
		return d.GetBytesWithContext(process.SQLFileAccessContext(ctx, proc), fs, maxBytes)
	}
	account, role := proc.GetSessionInfo().Account, proc.GetSessionInfo().Role
	read := func(ctx context.Context) ([]byte, error) {
		return d.GetBytesWithContext(fileservice.WithSQLFileAccess(ctx, account, role), fs, maxBytes)
	}
	return awaitFileRead(ctx, d, fs, read)
}

// Some file operations do not respond to cancellation. Limit detached work and
// retain its slot until the backend returns, even after the query has expired.
func awaitFileRead[T any](ctx context.Context, source Datalink, fs fileservice.FileService, read func(context.Context) (T, error)) (T, error) {
	release, err := source.AcquireRead(ctx, fs)
	if err != nil {
		var zero T
		return zero, err
	}
	return async.Await(ctx, release, read, nil)
}

// GetBytesWithContext reads an already authorized datalink using a captured
// request identity and file service. It does not retain the query process.
func (d Datalink) GetBytesWithContext(ctx context.Context, fs fileservice.FileService, maxBytes int64) (data []byte, err error) {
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
	if maxBytes >= 0 && maxBytes < math.MaxInt64 {
		reader = io.LimitReader(reader, maxBytes+1)
	}
	fileBytes, err := io.ReadAll(reader)
	if err != nil {
		return nil, err
	}
	if maxBytes >= 0 && int64(len(fileBytes)) > maxBytes {
		return nil, moerr.NewInvalidInputNoCtxf("datalink exceeds the %d-byte limit", maxBytes)
	}
	return fileBytes, nil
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
var documentSlots = semaphore.NewWeighted(int64(runtime.GOMAXPROCS(0)))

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
	if err := documentSlots.Acquire(ctx, 1); err != nil {
		return nil, err
	}
	release := func() { documentSlots.Release(1) }
	data, err := d.GetBytesLimit(proc, int64(types.MaxBlobLen))
	if err != nil {
		release()
		return nil, err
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
		Entries: []fileservice.IOEntry{
			0: {
				Offset:            d.Offset, //0 - default
				Size:              d.Size,   //-1 - default
				ReadCloserForRead: &r,
			},
		},
	}
	err = etl.Read(ctx, &vec)
	if err == nil {
		err = ctx.Err()
	}
	if err != nil {
		if r != nil {
			_ = r.Close()
		}
		if release != nil {
			release()
		}
		return nil, err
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
	ctx, fs := proc.Ctx, proc.GetFileService()
	if _, timed := ctx.Deadline(); !timed {
		return d.statFile(process.SQLFileAccessContext(ctx, proc), fs)
	}
	account, role := proc.GetSessionInfo().Account, proc.GetSessionInfo().Role
	stat := func(ctx context.Context) (*fileservice.DirEntry, error) {
		return d.statFile(fileservice.WithSQLFileAccess(ctx, account, role), fs)
	}
	return awaitFileRead(ctx, d, fs, stat)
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
