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
	"errors"
	"fmt"
	"io"
	"strings"
	"testing"

	"github.com/matrixorigin/matrixone/pkg/common/moerr"
	"github.com/matrixorigin/matrixone/pkg/fileservice"
	"github.com/matrixorigin/matrixone/pkg/logutil"
	"github.com/matrixorigin/matrixone/pkg/sql/parsers/tree"
	"github.com/stretchr/testify/require"
	"go.uber.org/zap"
	"go.uber.org/zap/buffer"
	"go.uber.org/zap/zapcore"
	"go.uber.org/zap/zaptest/observer"
)

func jsonLineProbeParam(t *testing.T, fs *prescanTrackingFS, term string) *tree.ExternParam {
	t.Helper()
	return &tree.ExternParam{
		ExParamConst: tree.ExParamConst{
			Filepath: "etl:/prescan.csv", Format: tree.JSONLINE, ScanType: tree.INFILE, CompressType: tree.NOCOMPRESS,
			Tail: &tree.TailParameter{Lines: tree.NewLines("", term)},
		},
		ExParam: tree.ExParam{FileService: fs, Ctx: fileservice.WithSQLFileAccess(t.Context(), "sys", "moadmin")},
	}
}

func TestReadFileOffsetJSONLineProbe(t *testing.T) {
	// The diagnostics are process-wide. Keep these subtests serial.
	const event = "load.jsonline.split_downgraded"
	core, logs := observer.New(zap.WarnLevel)
	previous := logutil.GetReportZapFunc()
	logutil.SetLogReporter(&logutil.TraceReporter{
		ReportZap: func(enc zapcore.Encoder, entry zapcore.Entry, fields []zapcore.Field) (*buffer.Buffer, error) {
			if entry.Message == event {
				_ = core.Write(entry, fields)
			}
			return previous(enc, entry, fields)
		},
	})
	t.Cleanup(func() { logutil.SetLogReporter(&logutil.TraceReporter{ReportZap: previous}) })
	restore := logutil.SetupMOLoggerForTest(&logutil.LogConfig{Level: "warn", DisableLog: true})
	t.Cleanup(func() { require.True(t, restore()) })

	t.Run("short JSON records and CSV control", func(t *testing.T) {
		const header = "header\n"
		var fixture strings.Builder
		fixture.WriteString(header)
		wantRows := make([][]string, 0, 12)
		for id := 10; id < 22; id++ {
			row := fmt.Sprintf(`{"id":%d}`, id)
			fmt.Fprintln(&fixture, row)
			wantRows = append(wantRows, []string{row})
		}
		data := fixture.String()
		for _, tc := range []struct {
			readers int
			offsets []int64
		}{
			{1, []int64{7, -1}},
			{2, []int64{7, 77, 77, -1}},
			{3, []int64{7, 57, 57, 107, 107, -1}},
		} {
			fs := newPrescanTrackingFS(t, data)
			param := jsonLineProbeParam(t, fs, "\n")
			param.FileStartOff = int64(len(header))
			offsets, err := ReadFileOffset(param, tc.readers, int64(len(data)), nil)
			require.NoError(t, err)
			require.Equal(t, tc.offsets, offsets)
			require.Len(t, fs.readers, tc.readers-1, "short records need only one page per candidate")
			var got [][]string
			for i := 0; i < len(offsets); i += 2 {
				end := offsets[i+1]
				if end == -1 {
					end = int64(len(data))
				}
				got = append(got, parseBoundaryRows(t, param, []byte(data[offsets[i]:end]))...)
			}
			require.Equal(t, wantRows, got)
			for _, page := range fs.readers {
				require.Equal(t, int64(len(data))-page.offset, page.size)
				require.Equal(t, 1, page.closes)
			}
		}

		const csv = "a,1\nb,2\nc,3\nd,4\n"
		fs := newPrescanTrackingFS(t, csv)
		param := jsonLineProbeParam(t, fs, "\n")
		param.Format = tree.CSV
		offsets, err := ReadFileOffset(param, 2, int64(len(csv)), nil)
		require.NoError(t, err)
		require.Equal(t, []int64{0, 8, 8, -1}, offsets)
		require.Len(t, fs.readers, 1)
		require.Equal(t, int64(-1), fs.readers[0].size)
		require.Equal(t, int64(len(csv)), fs.readers[0].bytesRead)
		require.Equal(t, 1, fs.readers[0].closes)
		require.Zero(t, logs.Len())
	})

	const pageSize = 16 * 1024
	const budget = 256 * 1024
	t.Run("overlapping delimiter across pages", func(t *testing.T) {
		const guess = 2 * pageSize
		// The initial overlapping matches are ambiguous. The later delimiter
		// starts on the last byte of the first page and ends on the second.
		tail := "|||" + strings.Repeat("x", pageSize-4) + "||"
		data := strings.Repeat("x", guess) + tail + strings.Repeat("x", guess-len(tail))
		fs := newPrescanTrackingFS(t, data)
		offsets, err := ReadFileOffset(jsonLineProbeParam(t, fs, "||"), 2, int64(len(data)), nil)
		require.NoError(t, err)
		require.Equal(t, []int64{0, guess + pageSize + 1, guess + pageSize + 1, -1}, offsets)
		require.Len(t, fs.readers, 2)
		require.Equal(t, int64(guess), fs.readers[0].offset)
		require.Equal(t, int64(guess+pageSize), fs.readers[1].offset)
		for _, page := range fs.readers {
			require.Equal(t, int64(pageSize), page.size)
			require.Equal(t, fileservice.Policy(fileservice.SkipAllCache), page.policy)
			require.Equal(t, 1, page.closes)
		}
		require.Zero(t, logs.Len())
	})

	for _, tc := range []struct {
		name, reason, afterCap string
		stride                 int
	}{
		{"delimiter across cap", "probe_budget_exhausted", ">", 2 * budget},
		{"longer tail without a terminator", "probe_budget_exhausted", "", 4 * budget},
		{"EOF at cap", "end_of_file", "", budget + len("<>")},
	} {
		t.Run(tc.name, func(t *testing.T) {
			const term = "<>"
			firstCut := tc.stride + len(term)
			secondGuess := firstCut + tc.stride
			data := strings.Repeat("x", tc.stride) + term + strings.Repeat("x", tc.stride+budget-1) + "<"
			data += tc.afterCap + strings.Repeat("x", tc.stride-budget-len(term)-len(tc.afterCap))
			fs := newPrescanTrackingFS(t, data)
			offsets, err := ReadFileOffset(jsonLineProbeParam(t, fs, term), 3, int64(len(data)), nil)
			require.NoError(t, err)
			require.Equal(t, []int64{0, int64(firstCut), int64(firstCut), -1}, offsets)
			require.Len(t, fs.readers, 1+budget/pageSize)
			require.Equal(t, int64(tc.stride), fs.readers[0].offset)
			require.Equal(t, int64(pageSize), fs.readers[0].size)
			require.Less(t, fs.readers[0].bytesRead, int64(pageSize), "do not consume the full requested page for a short record")
			for i, page := range fs.readers[1:] {
				require.Equal(t, int64(secondGuess+i*pageSize), page.offset)
				require.Equal(t, int64(pageSize), page.size)
				require.Equal(t, page.size, page.bytesRead)
				require.Equal(t, fileservice.Policy(fileservice.SkipAllCache), page.policy)
			}
			for _, page := range fs.readers {
				require.Equal(t, 1, page.closes)
			}
			entries := logs.TakeAll()
			require.Len(t, entries, 1)
			require.Equal(t, zap.WarnLevel, entries[0].Level)
			fields := entries[0].ContextMap()
			for _, key := range []string{"span", "reason", "requested_readers", "admitted_readers", "actual_readers", "confirmed_boundaries", "offsets", "file_size"} {
				require.Contains(t, fields, key)
			}
			require.Len(t, fields, 8, "diagnostic must only expose allowlisted metadata")
			require.Equal(t, tc.reason, fields["reason"])
			require.EqualValues(t, 3, fields["requested_readers"])
			require.EqualValues(t, 3, fields["admitted_readers"])
			require.EqualValues(t, 2, fields["actual_readers"])
			require.EqualValues(t, 1, fields["confirmed_boundaries"])
			require.Equal(t, []any{int64(0), int64(firstCut), int64(firstCut), int64(-1)}, fields["offsets"])
			require.EqualValues(t, len(data), fields["file_size"])
		})
	}
}

func TestReadFileOffsetJSONLineProbeErrors(t *testing.T) {
	readErr, closeErr := errors.New("read failed"), errors.New("close failed")
	similarErr := moerr.NewInternalError(moerr.NoReportContext(), "JSONLINE split probe budget exhausted")
	for _, tc := range []struct {
		name                      string
		readErr, closeErr, expect error
		failReadAt                int
		cancel, more              bool
	}{
		{name: "read beats close despite buffered delimiter", readErr: readErr, closeErr: closeErr, expect: readErr},
		{name: "close beats buffered delimiter", closeErr: closeErr, expect: closeErr},
		{name: "close before requesting the next page", closeErr: closeErr, expect: closeErr, more: true},
		{name: "open error after closing the previous page", failReadAt: 2, expect: context.Canceled, more: true},
		{name: "truncated page is an IO error", readErr: io.EOF, expect: io.ErrUnexpectedEOF},
		{name: "read error with budget sentinel message", readErr: similarErr, expect: similarErr},
		{name: "cancellation beats read and close", readErr: readErr, closeErr: closeErr, expect: context.Canceled, cancel: true},
	} {
		t.Run(tc.name, func(t *testing.T) {
			// At byte 5 the short probe starts with a delimiter, so
			// (n > 0, err) can look like a successful scan to bufio.
			data := "{}\n{}\n{}x\n"
			if tc.more {
				data = strings.Repeat("x", 4*16*1024)
			}
			fs := newPrescanTrackingFS(t, data)
			param := jsonLineProbeParam(t, fs, "\n")
			fs.readErr, fs.closeErr, fs.partialRead = tc.readErr, tc.closeErr, true
			fs.failReadAt = tc.failReadAt
			if tc.cancel {
				ctx, cancel := context.WithCancel(param.Ctx)
				t.Cleanup(cancel)
				param.Ctx, fs.onRead = ctx, cancel
			}
			offsets, err := ReadFileOffset(param, 2, int64(len(data)), nil)
			require.ErrorIs(t, err, tc.expect)
			require.Nil(t, offsets)
			require.Equal(t, max(1, tc.failReadAt), fs.readCalls)
			require.Len(t, fs.readers, 1)
			require.Equal(t, 1, fs.readers[0].closes)
		})
	}
}
