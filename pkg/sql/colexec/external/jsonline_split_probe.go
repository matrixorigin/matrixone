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

package external

import (
	"context"
	"io"

	"github.com/matrixorigin/matrixone/pkg/common/moerr"
	"github.com/matrixorigin/matrixone/pkg/fileservice"
	"github.com/matrixorigin/matrixone/pkg/sql/parsers/tree"
)

var errJSONLineProbeBudget = moerr.NewInternalError(moerr.NoReportContext(), "JSONLINE split probe budget exhausted")

// probeJSONLineBoundary preserves the physical terminator scanner's state across
// requests. A budget stop and a genuine EOF both keep the remaining tail intact.
func probeJSONLineBoundary(ctx context.Context, param *tree.ExternParam, fs fileservice.ETLFileService, path string, start, fileSize int64) (int64, string, error) {
	probe := jsonLineProbeReader{
		ctx:      ctx,
		fs:       fs,
		path:     path,
		offset:   start,
		limit:    start + min(fileSize-start, strictProbeSoftBytes),
		fileSize: fileSize,
	}
	tailSize, scanErr := getTailSizeNoStrict(param, &probe)
	closeErr := probe.closePage()
	if err := ctx.Err(); err != nil {
		return 0, "", err
	}
	// bufio can find a delimiter in the same bytes that arrived with a read
	// error. The underlying error still takes precedence over the boundary.
	if probe.err != nil {
		return 0, "", probe.err
	}
	if scanErr != nil && scanErr != io.EOF && scanErr != errJSONLineProbeBudget {
		return 0, "", scanErr
	}
	if closeErr != nil {
		return 0, "", closeErr
	}
	if scanErr == errJSONLineProbeBudget {
		return 0, "probe_budget_exhausted", nil
	}
	if scanErr == io.EOF || (scanErr == nil && start+tailSize == fileSize) {
		return 0, "end_of_file", nil
	}
	return start + tailSize, "", nil
}

// jsonLineProbeReader owns at most one range response. It opens the next page
// only when the scanner needs more bytes, and closes the current one first.
type jsonLineProbeReader struct {
	ctx      context.Context
	fs       fileservice.ETLFileService
	path     string
	offset   int64
	limit    int64
	fileSize int64
	page     io.ReadCloser
	pageLeft int64
	err      error
}

func (r *jsonLineProbeReader) Read(p []byte) (int, error) {
	if len(p) == 0 {
		return 0, nil
	}
	if err := r.ctx.Err(); err != nil {
		return 0, err
	}
	if r.err != nil {
		return 0, r.err
	}
	if r.pageLeft == 0 {
		if r.err = r.closePage(); r.err != nil {
			return 0, r.err
		}
		if err := r.ctx.Err(); err != nil {
			return 0, err
		}
		if r.offset == r.fileSize {
			return 0, io.EOF
		}
		if r.offset == r.limit {
			return 0, errJSONLineProbeBudget
		}
		r.pageLeft = min(strictProbeBlockSize, r.limit-r.offset)
		vec := fileservice.IOVector{
			FilePath: r.path,
			Policy:   fileservice.SkipAllCache,
			Entries:  []fileservice.IOEntry{{Offset: r.offset, Size: r.pageLeft, ReadCloserForRead: &r.page}},
		}
		if r.err = r.fs.Read(r.ctx, &vec); r.err != nil {
			return 0, r.err
		}
		if err := r.ctx.Err(); err != nil {
			return 0, err
		}
	}
	n, err := r.page.Read(p[:min(int64(len(p)), r.pageLeft)])
	r.offset += int64(n)
	r.pageLeft -= int64(n)
	if err == io.EOF {
		// A page can complete with (n, EOF). EOF before the requested range
		// ends is a short read, even if its bytes contain a terminator.
		err = nil
		if r.pageLeft != 0 {
			err = io.ErrUnexpectedEOF
		}
	}
	r.err = err
	return n, err
}

func (r *jsonLineProbeReader) closePage() error {
	if r.page == nil {
		return nil
	}
	page := r.page
	r.page = nil
	return page.Close()
}
