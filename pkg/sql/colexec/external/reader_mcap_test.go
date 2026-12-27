// Copyright 2026 Matrix Origin
//
// Licensed under the Apache License, Version 2.0 (the "License");
// you may not use this file except in compliance with the License.
// You may obtain a copy of the License at
//
//     http://www.apache.org/licenses/LICENSE-2.0
//
// Unless required by applicable law or agreed to in writing, software
// distributed under the License is distributed on an "AS IS" BASIS,
// WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
// See the License for the specific language governing permissions and
// limitations under the License.

package external

import (
	"bytes"
	"context"
	"encoding/binary"
	"errors"
	"io"
	"math"
	"os"
	"path/filepath"
	"strconv"
	"strings"
	"testing"
	"testing/synctest"
	"time"

	"github.com/matrixorigin/matrixone/pkg/catalog"
	"github.com/matrixorigin/matrixone/pkg/common/mpool"
	"github.com/matrixorigin/matrixone/pkg/container/types"
	"github.com/matrixorigin/matrixone/pkg/container/vector"
	"github.com/matrixorigin/matrixone/pkg/fileservice"
	"github.com/matrixorigin/matrixone/pkg/pb/plan"
	"github.com/matrixorigin/matrixone/pkg/sql/colexec/dispatch"
	"github.com/matrixorigin/matrixone/pkg/sql/parsers/tree"
	"github.com/matrixorigin/matrixone/pkg/testutil"
	"github.com/matrixorigin/matrixone/pkg/vm"
	"github.com/matrixorigin/matrixone/pkg/vm/process"
	"github.com/stretchr/testify/require"
)

func referenceMCAP(t testing.TB, name string) []byte {
	t.Helper()
	b, err := os.ReadFile(filepath.Join("testdata", "mcap", name+".mcap"))
	require.NoError(t, err)
	return b
}

// Independent writer files are also exercised through External/CRT and the
// normal FileService contract. The borrowed service counts one range per file
// and every provider closer, including partially acquired streams.
type mcapProbeFS struct {
	*fileservice.MemoryFS
	files                      map[string][]byte
	streams                    []*mcapProbeStream
	openErr, readErr, closeErr error
	blockAfter                 int
	blocked                    chan struct{}
}

type mcapProbeStream struct {
	*bytes.Reader
	ctx          context.Context
	fs           *mcapProbeFS
	read, closes int
}

func (s *mcapProbeStream) Read(p []byte) (int, error) {
	if s.fs.blocked != nil && s.read >= s.fs.blockAfter {
		close(s.fs.blocked)
		<-s.ctx.Done()
		return 0, s.ctx.Err()
	}
	n, err := s.Reader.Read(p)
	s.read += n
	if s.Reader.Len() == 0 && s.fs.readErr != nil {
		return n, s.fs.readErr
	}
	return n, err
}
func (s *mcapProbeStream) Close() error { s.closes++; return s.fs.closeErr }

func (f *mcapProbeFS) Read(ctx context.Context, vec *fileservice.IOVector) error {
	if len(vec.Entries) != 1 || vec.Entries[0].Offset != 0 || vec.Entries[0].Size != -1 || vec.Entries[0].ReadCloserForRead == nil {
		return errors.New("unexpected MCAP read shape")
	}
	data, ok := f.files[vec.FilePath]
	if !ok {
		return errors.New("missing probe object")
	}
	s := &mcapProbeStream{Reader: bytes.NewReader(data), ctx: ctx, fs: f}
	f.streams = append(f.streams, s)
	*vec.Entries[0].ReadCloserForRead = s
	return f.openErr
}

func mcapColumn(name string, oid types.T, width int32) *plan.ColDef {
	return &plan.ColDef{Name: name, Typ: plan.Type{Id: int32(oid), Width: width}}
}

func mcapTestOperator(t testing.TB, paths []string, files map[string][]byte, topic string, desc *tree.MCAPLoadDescriptor, cols []*plan.ColDef, attrs []plan.ExternAttr) (*External, *process.Process, *mcapProbeFS) {
	t.Helper()
	fs, err := fileservice.NewMemoryFS("mcap-probe", fileservice.DisabledCacheConfig, nil)
	require.NoError(t, err)
	probe := &mcapProbeFS{MemoryFS: fs, files: files}
	t.Cleanup(func() { fs.Close(context.Background()) })
	proc := testutil.NewProcess(t, testutil.WithFileService(probe))
	proc.Base.SessionInfo.Account = "sys"
	proc.Base.SessionInfo.Role = "moadmin"
	param := &tree.ExternParam{ExParamConst: tree.ExParamConst{Format: tree.MCAP, ScanType: tree.INFILE, Option: []string{"format", "mcap", "filepath", "mcap-probe:*.mcap"}, Tail: &tree.TailParameter{}, MCAPLoad: desc}, ExParam: tree.ExParam{Strict: true, ExternType: int32(plan.ExternType_EXTERNAL_TB)}}
	if desc == nil {
		param.Option = append(param.Option, "topic", topic)
	} else {
		param.ExternType = int32(plan.ExternType_LOAD)
		param.Option = append(param.Option, "allow_missing", strconv.FormatBool(desc.AllowMissing))
	}
	op := &External{Es: &ExternalParam{ExParamConst: ExParamConst{Extern: param, FileList: paths, Cols: cols, Attrs: attrs}, ExParam: ExParam{Fileparam: &ExFileparam{}}}}
	t.Cleanup(func() { op.Free(proc, false, nil) })
	return op, proc, probe
}

func mcapAttrs(cols []*plan.ColDef, order ...int) []plan.ExternAttr {
	attrs := make([]plan.ExternAttr, 0, len(order))
	for _, i := range order {
		attrs = append(attrs, plan.ExternAttr{ColName: cols[i].Name, ColIndex: int32(i)})
	}
	return attrs
}

func TestMCAPExternalReaderReference(t *testing.T) {
	paths := []string{"mcap-probe:direct.mcap", "mcap-probe:none.mcap", "mcap-probe:zstd.mcap", "mcap-probe:lz4.mcap"}
	files := map[string][]byte{}
	for i, name := range []string{"direct", "none", "zstd", "lz4"} {
		files[paths[i]] = referenceMCAP(t, name)
	}
	cols := []*plan.ColDef{mcapColumn("speed", types.T_int32, 0), mcapColumn("mcap_sequence", types.T_uint32, 0), mcapColumn("mcap_log_time", types.T_uint64, 0), mcapColumn("mcap_publish_time", types.T_uint64, 0), mcapColumn("pose", types.T_json, 0), mcapColumn("s", types.T_varchar, 10), mcapColumn("nullable", types.T_int32, 0), mcapColumn("j", types.T_json, 0), mcapColumn("b", types.T_bool, 0), mcapColumn("missing", types.T_int32, 0), {Name: catalog.ExternalFilePath, ColId: catalog.ExternalFilePathColId, Typ: plan.Type{Id: int32(types.T_varchar), Width: types.MaxVarcharLen}}}
	// Deliberately reverse physical order and omit an unrelated field.
	op, proc, fs := mcapTestOperator(t, paths, files, "/speed", nil, cols, mcapAttrs(cols, 3, 0, 2, 1, 5, 4, 6, 7, 8, 9, 10))
	require.NoError(t, op.Prepare(proc))
	for i, path := range paths {
		result, err := op.Call(proc)
		require.NoError(t, err)
		bat := result.Batch
		require.Equal(t, 2, bat.RowCount())
		timeBase := uint64(9007199254740993 + i)
		require.Equal(t, []uint64{timeBase + 100, timeBase + 200}, vector.MustFixedColWithTypeCheck[uint64](bat.Vecs[0]))
		require.Equal(t, []int32{17, 18}, vector.MustFixedColWithTypeCheck[int32](bat.Vecs[1]))
		require.Equal(t, []uint64{timeBase, timeBase + 1}, vector.MustFixedColWithTypeCheck[uint64](bat.Vecs[2]))
		require.Equal(t, []uint32{math.MaxUint32, 0}, vector.MustFixedColWithTypeCheck[uint32](bat.Vecs[3]))
		require.Equal(t, `\N`, bat.Vecs[4].GetStringAt(0))
		require.False(t, bat.Vecs[4].IsNull(0))
		require.Equal(t, "", bat.Vecs[4].GetStringAt(1))
		require.False(t, bat.Vecs[4].IsNull(1))
		require.JSONEq(t, `{"x":[1,true]}`, types.DecodeJson(bat.Vecs[5].GetBytesAt(0)).String())
		require.True(t, bat.Vecs[5].IsNull(1))
		require.True(t, bat.Vecs[6].IsNull(0))
		require.True(t, bat.Vecs[6].IsNull(1))
		require.Equal(t, `"null"`, types.DecodeJson(bat.Vecs[7].GetBytesAt(0)).String())
		require.JSONEq(t, `[1,2]`, types.DecodeJson(bat.Vecs[7].GetBytesAt(1)).String())
		require.Equal(t, []bool{true, false}, vector.MustFixedColWithTypeCheck[bool](bat.Vecs[8]))
		require.True(t, bat.Vecs[9].IsNull(0))
		require.True(t, bat.Vecs[9].IsNull(1))
		require.Equal(t, path, bat.Vecs[10].GetStringAt(0))
		// The returned batch is still readable after EOF triggered Close.
		require.Equal(t, len(files[path]), fs.streams[i].read)
		require.Equal(t, 1, fs.streams[i].closes)
	}
	result, err := op.Call(proc)
	require.NoError(t, err)
	require.Equal(t, vm.ExecStop, result.Status)
	op.Free(proc, false, nil)
	require.Zero(t, proc.Mp().CurrNB())
}

func TestMCAPRawAndCount(t *testing.T) {
	path := "mcap-probe:direct.mcap"
	files := map[string][]byte{path: referenceMCAP(t, "direct")}
	for _, oid := range []types.T{types.T_blob, types.T_varbinary} {
		t.Run(oid.String(), func(t *testing.T) {
			cols := []*plan.ColDef{mcapColumn("mcap_data", oid, 3), mcapColumn("speed", types.T_int32, 0)}
			op, proc, _ := mcapTestOperator(t, []string{path}, files, "/camera", nil, cols, mcapAttrs(cols, 0, 1))
			require.NoError(t, op.Prepare(proc))
			res, err := op.Call(proc)
			require.NoError(t, err)
			require.Equal(t, 2, res.Batch.RowCount())
			require.Equal(t, []byte{0, 255, 48}, res.Batch.Vecs[0].GetBytesAt(0))
			require.Empty(t, res.Batch.Vecs[0].GetBytesAt(1))
			require.False(t, res.Batch.Vecs[0].IsNull(1))
			require.True(t, res.Batch.Vecs[1].IsNull(0))
			require.True(t, res.Batch.Vecs[1].IsNull(1))
		})
	}
	for _, topic := range []string{"/speed", "/unselected", "/empty", "/absent"} {
		t.Run(topic, func(t *testing.T) {
			op, proc, _ := mcapTestOperator(t, []string{path}, files, topic, nil, nil, nil)
			require.NoError(t, op.Prepare(proc))
			res, err := op.Call(proc)
			require.NoError(t, err)
			want := map[string]int{"/speed": 2, "/unselected": 1}[topic]
			require.Equal(t, want, res.Batch.RowCount())
		})
	}
}

// Small hand-framed records are useful for violations which the reference
// writer will not produce. CRC flags are zero unless the test targets CRC.
func mcapTestFrame(op byte, body []byte) []byte {
	return append(binary.LittleEndian.AppendUint64([]byte{op}, uint64(len(body))), body...)
}
func mcapPrefixed(s string) []byte {
	return append(binary.LittleEndian.AppendUint32(nil, uint32(len(s))), s...)
}
func mcapTestChannel(id, schema uint16, topic, encoding string) []byte {
	b := binary.LittleEndian.AppendUint16(nil, id)
	b = binary.LittleEndian.AppendUint16(b, schema)
	b = append(b, mcapPrefixed(topic)...)
	b = append(b, mcapPrefixed(encoding)...)
	b = binary.LittleEndian.AppendUint32(b, 0)
	return mcapTestFrame(mcapChannelRecord, b)
}
func mcapTestMessage(id uint16, data string) []byte {
	b := make([]byte, mcapMessageHeader+len(data))
	binary.LittleEndian.PutUint16(b, id)
	copy(b[mcapMessageHeader:], data)
	return mcapTestFrame(mcapMessageRecord, b)
}
func mcapTestFile(records ...[]byte) []byte {
	b := append([]byte(nil), mcapMagic[:]...)
	b = append(b, mcapTestFrame(mcapHeader, make([]byte, 8))...)
	for _, record := range records {
		b = append(b, record...)
	}
	b = append(b, mcapTestFrame(mcapDataEnd, make([]byte, 4))...)
	b = append(b, mcapTestFrame(mcapFooter, make([]byte, 20))...)
	return append(b, mcapMagic[:]...)
}
func mcapTestChunk(decoded []byte, size uint64, compression string) []byte {
	b := make([]byte, 28)
	binary.LittleEndian.PutUint64(b[16:24], size)
	b = append(b, mcapPrefixed(compression)...)
	b = binary.LittleEndian.AppendUint64(b, uint64(len(decoded)))
	return mcapTestFrame(mcapChunk, append(b, decoded...))
}

func TestMCAPPresenceAndReuse(t *testing.T) {
	paths := []string{"mcap-probe:a.mcap", "mcap-probe:b.mcap"}
	files := map[string][]byte{paths[0]: mcapTestFile(mcapTestChannel(0, 0, "/a", "json"), mcapTestMessage(0, `{"x":1}`)), paths[1]: mcapTestFile(mcapTestChannel(0, 0, "/b", "json"), mcapTestChannel(3, 0, "/empty", "json"), mcapTestMessage(0, `{"x":"b"}`))}
	desc := &tree.MCAPLoadDescriptor{Topics: []string{"/a", "/b", "/empty"}, RouteColumn: "route", Slots: map[string]tree.MCAPSlot{"s0": {Route: 0, Field: "x"}, "s1": {Route: 1, Field: "x"}}}
	cols := []*plan.ColDef{mcapColumn("route", types.T_int32, 0), mcapColumn("s0", types.T_int32, 0), mcapColumn("s1", types.T_varchar, 10)}
	op, proc, fs := mcapTestOperator(t, paths, files, "", desc, cols, mcapAttrs(cols, 2, 0, 1))
	require.NoError(t, op.Prepare(proc))
	res, err := op.Call(proc)
	require.NoError(t, err)
	require.Equal(t, 1, res.Batch.RowCount())
	require.True(t, res.Batch.Vecs[0].IsNull(0))
	require.Equal(t, int32(0), vector.GetFixedAtWithTypeCheck[int32](res.Batch.Vecs[1], 0))
	require.Equal(t, int32(1), vector.GetFixedAtWithTypeCheck[int32](res.Batch.Vecs[2], 0))
	res, err = op.Call(proc)
	require.NoError(t, err)
	require.Equal(t, 1, res.Batch.RowCount())
	require.Equal(t, "b", res.Batch.Vecs[0].GetStringAt(0))
	require.Equal(t, int32(1), vector.GetFixedAtWithTypeCheck[int32](res.Batch.Vecs[1], 0))
	require.True(t, res.Batch.Vecs[2].IsNull(0))
	res, err = op.Call(proc)
	require.NoError(t, err)
	require.Equal(t, vm.ExecStop, res.Status)
	require.Len(t, fs.streams, 2)
	op.Reset(proc, false, nil)
	// A fresh attempt must not retain the /empty declaration from its predecessor.
	files[paths[1]] = mcapTestFile(mcapTestChannel(0, 0, "/b", "json"))
	require.NoError(t, op.Prepare(proc))
	_, err = op.Call(proc)
	require.NoError(t, err)
	res, err = op.Call(proc)
	require.ErrorContains(t, err, "missing topic \"/empty\"")
	require.Nil(t, res.Batch)
	require.Equal(t, 0, op.ctr.buf.RowCount())
	require.Equal(t, 1, fs.streams[3].closes)
	op.Reset(proc, true, err)
	desc.AllowMissing = true
	op.Es.Extern.Option[len(op.Es.Extern.Option)-1] = "true"
	require.NoError(t, op.Prepare(proc))
	_, err = op.Call(proc)
	require.NoError(t, err)
	_, err = op.Call(proc)
	require.NoError(t, err)
	res, err = op.Call(proc)
	require.NoError(t, err)
	require.Equal(t, vm.ExecStop, res.Status)
	op.Free(proc, false, nil)
	require.Zero(t, proc.Mp().CurrNB())
}

func TestMCAPFinalFullBatchChecksMissing(t *testing.T) {
	path := "mcap-probe:rows.mcap"
	records := [][]byte{mcapTestChannel(1, 0, "/a", "json")}
	for i := 0; i < mcapBatchRows; i++ {
		records = append(records, mcapTestMessage(1, `{}`))
	}
	desc := &tree.MCAPLoadDescriptor{Topics: []string{"/a", "/missing"}, RouteColumn: "route"}
	op, proc, fs := mcapTestOperator(t, []string{path}, map[string][]byte{path: mcapTestFile(records...)}, "", desc, nil, nil)
	require.NoError(t, op.Prepare(proc))
	res, err := op.Call(proc)
	require.NoError(t, err)
	require.Equal(t, mcapBatchRows, res.Batch.RowCount())
	require.Zero(t, fs.streams[0].closes)
	res, err = op.Call(proc)
	require.ErrorContains(t, err, "missing topic")
	require.Nil(t, res.Batch)
	require.Equal(t, 1, fs.streams[0].closes)
}

func TestMCAPBackpressuredDispatchTerminates(t *testing.T) {
	t.Run("cancel", func(t *testing.T) {
		testMCAPBackpressuredDispatchTerminates(t, context.Canceled)
	})
	t.Run("target error", func(t *testing.T) {
		testMCAPBackpressuredDispatchTerminates(t, errors.New("target write failed"))
	})
}

func testMCAPBackpressuredDispatchTerminates(t *testing.T, cause error) {
	t.Helper()
	path := "mcap-probe:rows.mcap"
	records := [][]byte{mcapTestChannel(1, 0, "/a", "json"), mcapTestChannel(2, 0, "/b", "json")}
	for i := 0; i < 5*mcapBatchRows; i++ {
		records = append(records, mcapTestMessage(uint16(1+i%2), `{"x":`+strconv.Itoa(i)+`}`))
	}
	file := mcapTestFile(records...)
	desc := &tree.MCAPLoadDescriptor{
		Topics: []string{"/a", "/b"}, RouteColumn: "route",
		Slots: map[string]tree.MCAPSlot{"a": {Route: 0, Field: "x"}, "b": {Route: 1, Field: "x"}},
	}
	cols := []*plan.ColDef{mcapColumn("route", types.T_int32, 0), mcapColumn("a", types.T_int32, 0), mcapColumn("b", types.T_int32, 0)}
	op, proc, fs := mcapTestOperator(t, []string{path}, map[string][]byte{path: file}, "", desc, cols, mcapAttrs(cols, 0, 1, 2))
	originalCtx := proc.Ctx
	synctest.Test(t, func(t *testing.T) {
		ctx, cancel := context.WithCancelCause(originalCtx)
		defer cancel(context.Canceled)
		proc.Ctx = ctx
		defer func() { proc.Ctx = originalCtx }()
		d := dispatch.NewArgument()
		defer d.Release()
		d.FuncId = dispatch.SendToAllLocalFunc
		d.IsSink = true
		fast, slow := process.NewPipelineEdge(2, 0), process.NewPipelineEdge(2, 0)
		d.LocalRegs = []*process.WaitRegister{fast, slow}
		d.AppendChild(op)
		fastReceiver := process.InitPipelineSignalReceiver(ctx, []*process.WaitRegister{fast})
		slowReceiver := process.InitPipelineSignalReceiver(ctx, []*process.WaitRegister{slow})
		var done chan error
		reset := false
		defer func() {
			cancel(context.Canceled)
			if done != nil {
				<-done
			}
			if !reset {
				d.Reset(proc, true, context.Canceled)
				fastReceiver.WaitingEndWithTimeout(time.Second)
				slowReceiver.WaitingEndWithTimeout(time.Second)
				op.Reset(proc, true, context.Canceled)
			}
			d.Free(proc, true, context.Canceled)
		}()
		require.NoError(t, op.Prepare(proc))
		require.NoError(t, d.Prepare(proc))
		for i := 0; i < 2; i++ {
			_, err := d.Call(proc)
			require.NoError(t, err)
			bat, err := fastReceiver.GetNextBatch(nil)
			require.NoError(t, err)
			require.Equal(t, mcapBatchRows, bat.RowCount())
			require.Equal(t, int32(i*mcapBatchRows), vector.GetFixedAtWithTypeCheck[int32](bat.Vecs[1], 0))
			require.True(t, bat.Vecs[2].IsNull(0))
		}
		// No consumer drains the slow edge. The third actual MCAP batch
		// reaches dispatch but cannot be delivered while that edge is full.
		require.Len(t, slow.Ch2, cap(slow.Ch2))
		done = make(chan error, 1)
		go func() { _, err := d.Call(proc); done <- err }()
		synctest.Wait()
		require.Len(t, done, 0)
		require.Len(t, fs.streams, 1)
		require.Zero(t, fs.streams[0].closes)
		require.Less(t, fs.streams[0].read, len(file))
		// A failed target scope cancels every root step with its causal
		// error (compile.Scope.cancelStepsOnError). Caller cancellation
		// uses the same interruption path with context.Canceled.
		cancel(cause)
		err := <-done
		done = nil
		require.ErrorIs(t, err, cause)
		d.Reset(proc, true, err)
		for _, edge := range d.LocalRegs {
			require.ErrorIs(t, edge.Err(), cause)
			select {
			case <-edge.Done():
			default:
				t.Fatal("dispatch edge did not become terminal")
			}
		}
		require.True(t, fastReceiver.WaitingEndWithTimeout(time.Second))
		require.True(t, slowReceiver.WaitingEndWithTimeout(time.Second))
		op.Reset(proc, true, err)
		reset = true
		require.Equal(t, 1, fs.streams[0].closes)
	})
	// Retrying a new generation starts at the beginning of the source.
	require.NoError(t, op.Prepare(proc))
	rows := 0
	for {
		result, err := op.Call(proc)
		require.NoError(t, err)
		if result.Status == vm.ExecStop {
			break
		}
		rows += result.Batch.RowCount()
	}
	require.Equal(t, 5*mcapBatchRows, rows)
	require.Len(t, fs.streams, 2)
	require.Equal(t, len(file), fs.streams[1].read)
	require.Equal(t, 1, fs.streams[1].closes)
	op.Free(proc, false, nil)
	require.Zero(t, proc.Mp().CurrNB())
}

func TestMCAPCursorRejectsInvalidFraming(t *testing.T) {
	valid := mcapTestFile(mcapTestChannel(0, 0, "/a", "json"), mcapTestMessage(0, `{}`))
	ref := referenceMCAP(t, "direct")
	badCRC := bytes.Clone(ref)
	badCRC[8+9+4+4] ^= 1 // change a header string byte, leave CRC intact
	badSummaryCRC := bytes.Clone(ref)
	badSummaryCRC[len(ref)-9] ^= 1
	oversized := binary.LittleEndian.AppendUint64([]byte{mcapMessageRecord}, math.MaxUint64)
	chunkHuge := mcapTestChunk(nil, mcapChunkLimit+1, "")
	nested := mcapTestChunk(nil, 0, "")
	channel := mcapTestChannel(0, 0, "/a", "json")
	crcChunk := mcapTestChunk(channel, uint64(len(channel)), "")
	binary.LittleEndian.PutUint32(crcChunk[9+24:], 1)
	type framingCase struct {
		name, want string
		data       []byte
	}
	cases := []framingCase{
		{"zero", "leading magic", nil},
		{"leading magic", "leading magic", valid[1:]},
		{"header frame", "header frame", append(append([]byte(nil), mcapMagic[:]...), oversized...)},
		{"truncated", "final magic", valid[:len(valid)-1]},
		{"trailing", "terminal extent", append(bytes.Clone(valid), 0)},
		{"bad data CRC", "data CRC", badCRC},
		{"bad summary CRC", "summary CRC", badSummaryCRC},
		{"oversized record", "message size", mcapTestFile(oversized)},
		{"undeclared channel", "undeclared message channel", mcapTestFile(mcapTestMessage(1, `{}`))},
		{"undeclared schema", "undeclared channel schema", mcapTestFile(mcapTestChannel(0, 1, "/a", "json"))},
		{"conflicting channel", "conflicting channel", mcapTestFile(channel, mcapTestChannel(0, 0, "/b", "json"))},
		{"nested chunk", "record inside chunk", mcapTestFile(mcapTestChunk(nested, uint64(len(nested)), ""))},
		{"chunk size mismatch", "uncompressed chunk size", mcapTestFile(mcapTestChunk([]byte{1}, 2, ""))},
		{"chunk limit", "chunk limits", mcapTestFile(chunkHuge)},
		{"unsupported compression", "unsupported chunk compression", mcapTestFile(mcapTestChunk(nil, 0, "blah"))},
		{"short message", "message size", mcapTestFile(mcapTestFrame(mcapMessageRecord, []byte{0}))},
		{"data section", "record outside summary section", mcapTestFile(mcapTestFrame(mcapFooter, make([]byte, 20)))},
		{"duplicate DataEnd", "record outside data section", mcapTestFile(mcapTestFrame(mcapDataEnd, make([]byte, 4)))},
		{"chunk CRC", "chunk CRC", mcapTestFile(crcChunk)},
	}

	runCase := func(tc framingCase) {
		name, data := tc.name, tc.data
		t.Run(name, func(t *testing.T) {
			path := "mcap-probe:bad.mcap"
			op, proc, fs := mcapTestOperator(t, []string{path}, map[string][]byte{path: data}, "/a", nil, nil, nil)
			require.NoError(t, op.Prepare(proc))
			res, err := op.Call(proc)
			require.ErrorContains(t, err, tc.want)
			require.Nil(t, res.Batch)
			require.Len(t, fs.streams, 1)
			require.Equal(t, 1, fs.streams[0].closes)
			require.Zero(t, op.ctr.buf.RowCount())
			op.Free(proc, true, err)
			require.Zero(t, proc.Mp().CurrNB())
		})
	}
	for _, tc := range cases {
		runCase(tc)
	}
	for _, compression := range []string{"zstd", "lz4"} {
		// Both reference files start with Header then Chunk. Mutations
		// must fail at decompression, before the file's unchanged CRC.
		data := referenceMCAP(t, compression)
		chunk := 8 + 9 + int(binary.LittleEndian.Uint64(data[9:17]))
		require.Equal(t, byte(mcapChunk), data[chunk])
		body := chunk + 9
		compressedOffset := body + 40 + len(compression)
		corrupt := bytes.Clone(data)
		corrupt[compressedOffset] ^= 0xff
		short := bytes.Clone(data)
		binary.LittleEndian.PutUint64(short[body+16:], 1)
		badExtent := bytes.Clone(data)
		binary.LittleEndian.PutUint64(badExtent[compressedOffset-8:], math.MaxUint64)
		runCase(framingCase{compression + " corrupt", "chunk decoded length", corrupt})
		runCase(framingCase{compression + " overflow", "chunk decoded extent", short})
		runCase(framingCase{compression + " encoded extent", "chunk encoded length", badExtent})
	}
}

func TestMCAPConversionFailures(t *testing.T) {
	for _, test := range []struct {
		name, payload string
		col           *plan.ColDef
	}{
		{"duplicate", `{"x":1,"X":2}`, mcapColumn("x", types.T_int32, 0)},
		{"trailing JSON", `{"x":1} {}`, mcapColumn("x", types.T_int32, 0)},
		{"bad UTF8", `{"x":"` + string([]byte{255}) + `"}`, mcapColumn("x", types.T_varchar, 3)},
		{"object to scalar", `{"x":{"k":1}}`, mcapColumn("x", types.T_int32, 0)},
		{"integer overflow", `{"x":2147483648}`, mcapColumn("x", types.T_int32, 0)},
		{"char width", `{"x":"中文字"}`, mcapColumn("x", types.T_varchar, 2)},
		{"zero char width", `{"x":"a"}`, mcapColumn("x", types.T_char, 0)},
		{"zero varchar width", `{"x":"a"}`, mcapColumn("x", types.T_varchar, 0)},
		{"raw width", `123`, mcapColumn("mcap_data", types.T_varbinary, 2)},
		{"depth", `{"x":` + strings.Repeat("[", mcapJSONDepth) + `0` + strings.Repeat("]", mcapJSONDepth) + `}`, mcapColumn("x", types.T_json, 0)},
		{"tokens", `{"x":[` + strings.Repeat("0,", mcapJSONTokens) + `0]}`, mcapColumn("x", types.T_json, 0)},
		{"JSON byte limit", `{"x":"` + strings.Repeat("a", mcapJSONLimit) + `"}`, mcapColumn("x", types.T_json, 0)},
	} {
		t.Run(test.name, func(t *testing.T) {
			path := "mcap-probe:invalid.mcap"
			cols := []*plan.ColDef{test.col}
			op, proc, fs := mcapTestOperator(t, []string{path}, map[string][]byte{path: mcapTestFile(mcapTestChannel(0, 0, "/a", "json"), mcapTestMessage(0, test.payload))}, "/a", nil, cols, mcapAttrs(cols, 0))
			require.NoError(t, op.Prepare(proc))
			res, err := op.Call(proc)
			require.Error(t, err)
			require.Nil(t, res.Batch)
			require.Equal(t, 1, fs.streams[0].closes)
			require.Zero(t, op.ctr.buf.RowCount())
			op.Free(proc, true, err)
			require.Zero(t, proc.Mp().CurrNB())
		})
	}
}

func TestMCAPZeroWidthEmptyAndNull(t *testing.T) {
	path := "mcap-probe:empty.mcap"
	files := map[string][]byte{path: mcapTestFile(
		mcapTestChannel(0, 0, "/a", "json"),
		mcapTestMessage(0, `{"x":"","y":"text"}`),
		mcapTestMessage(0, `{"x":null}`),
	)}
	for _, oid := range []types.T{types.T_char, types.T_varchar} {
		t.Run(oid.String(), func(t *testing.T) {
			cols := []*plan.ColDef{mcapColumn("x", oid, 0), mcapColumn("y", types.T_text, 0)}
			op, proc, _ := mcapTestOperator(t, []string{path}, files, "/a", nil, cols, mcapAttrs(cols, 0, 1))
			require.NoError(t, op.Prepare(proc))
			res, err := op.Call(proc)
			require.NoError(t, err)
			require.Equal(t, 2, res.Batch.RowCount())
			require.False(t, res.Batch.Vecs[0].IsNull(0))
			require.Empty(t, res.Batch.Vecs[0].GetBytesAt(0))
			require.True(t, res.Batch.Vecs[0].IsNull(1))
			require.Equal(t, "text", res.Batch.Vecs[1].GetStringAt(0))
		})
	}
}

func TestMCAPStreamErrorsAndCancel(t *testing.T) {
	path := "mcap-probe:rows.mcap"
	files := map[string][]byte{path: referenceMCAP(t, "direct")}
	for _, mode := range []string{"partial open", "read", "provider deadline", "close", "cancel"} {
		t.Run(mode, func(t *testing.T) {
			op, proc, fs := mcapTestOperator(t, []string{path}, files, "/speed", nil, nil, nil)
			switch mode {
			case "partial open":
				fs.openErr = errors.New("secret URL")
			case "read":
				fs.readErr = errors.New("secret URL")
			case "provider deadline":
				fs.readErr = errors.Join(errors.New("secret URL"), context.DeadlineExceeded)
			case "close":
				fs.closeErr = errors.New("secret URL")
			case "cancel":
				fs.blockAfter = 8
				fs.blocked = make(chan struct{})
			}
			require.NoError(t, op.Prepare(proc))
			var err error
			if mode == "cancel" {
				// A barrier ensures cancellation happens during a provider read.
				ctx, cancel := context.WithCancel(proc.Ctx)
				proc.Ctx = ctx
				defer cancel()
				done := make(chan error, 1)
				go func() { _, err := op.Call(proc); done <- err }()
				defer func() {
					cancel()
					if done != nil {
						<-done
					}
				}()
				select {
				case <-fs.blocked:
				case <-time.After(5 * time.Second):
					t.Fatal("provider read did not block")
				}
				cancel()
				err = <-done
				done = nil
				require.ErrorIs(t, err, context.Canceled)
			} else {
				res, callErr := op.Call(proc)
				err = callErr
				require.Nil(t, res.Batch)
				require.Error(t, err)
				require.NotContains(t, err.Error(), "secret URL")
				if mode == "provider deadline" {
					require.ErrorIs(t, err, context.DeadlineExceeded)
				}
			}
			require.Len(t, fs.streams, 1)
			require.Equal(t, 1, fs.streams[0].closes)
			op.Reset(proc, true, err)
			op.Free(proc, true, err)
			require.Equal(t, 1, fs.streams[0].closes)
			require.Zero(t, proc.Mp().CurrNB())
		})
	}
}

func TestMCAPOutputPoolAndBatchLimit(t *testing.T) {
	path := "mcap-probe:rows.mcap"
	data := strings.Repeat("x", mcapBatchLimit)
	file := mcapTestFile(mcapTestChannel(1, 0, "/a", "opaque"), mcapTestMessage(1, data), mcapTestMessage(1, data))
	cols := []*plan.ColDef{mcapColumn("mcap_data", types.T_blob, 0)}
	op, proc, fs := mcapTestOperator(t, []string{path}, map[string][]byte{path: file}, "/a", nil, cols, mcapAttrs(cols, 0))
	mp, err := mpool.NewMPool("mcap-output", 0, mpool.NoFixed)
	require.NoError(t, err)
	t.Cleanup(func() { op.Free(proc, false, nil); mpool.DeleteMPool(mp) })
	op.OutputAllocation = mp
	require.NoError(t, op.Prepare(proc))
	for i := 0; i < 2; i++ {
		res, err := op.Call(proc)
		require.NoError(t, err)
		require.Equal(t, 1, res.Batch.RowCount())
		require.Len(t, res.Batch.Vecs[0].GetBytesAt(0), len(data))
		require.Positive(t, mp.CurrNB())
		require.Zero(t, proc.Mp().CurrNB())
	}
	res, err := op.Call(proc)
	require.NoError(t, err)
	require.Zero(t, res.Batch.RowCount())
	require.Equal(t, 1, fs.streams[0].closes)
	op.Free(proc, false, nil)
	require.Zero(t, mp.CurrNB())
}

var _ io.ReadCloser = (*mcapProbeStream)(nil)

func TestMCAPAdmissionBeforeIO(t *testing.T) {
	path := "mcap-probe:rows.mcap"
	for _, test := range []struct {
		name   string
		mutate func(*ExternalParam)
	}{
		{"missing source", func(p *ExternalParam) { p.FileList = nil }},
		{"descriptor on ordinary format", func(p *ExternalParam) { p.Extern.Format = tree.CSV }},
		{"descriptor on external table", func(p *ExternalParam) { p.Extern.ExternType = int32(plan.ExternType_EXTERNAL_TB) }},
		{"duplicate topics", func(p *ExternalParam) { p.Extern.MCAPLoad.Topics = []string{"/a", "/a"} }},
		{"missing slot", func(p *ExternalParam) { delete(p.Extern.MCAPLoad.Slots, "s0") }},
		{"out of range slot", func(p *ExternalParam) { p.Extern.MCAPLoad.Slots["s0"] = tree.MCAPSlot{Route: 2, Field: "x"} }},
		{"duplicate fields", func(p *ExternalParam) { p.Extern.MCAPLoad.Slots["s1"] = p.Extern.MCAPLoad.Slots["s0"] }},
		{"unsupported type", func(p *ExternalParam) { p.Cols[1].Typ.Id = int32(types.T_date) }},
		{"invalid type ID", func(p *ExternalParam) { p.Cols[1].Typ.Id = 255 }},
		{"bad attr", func(p *ExternalParam) { p.Attrs[1].ColIndex = 99 }},
		{"repeated attr", func(p *ExternalParam) { p.Attrs[1] = p.Attrs[0] }},
		{"parallel", func(p *ExternalParam) { p.Extern.Parallel = true }},
		{"offset", func(p *ExternalParam) { p.Extern.FileStartOff = 1 }},
	} {
		t.Run(test.name, func(t *testing.T) {
			desc := &tree.MCAPLoadDescriptor{Topics: []string{"/a"}, RouteColumn: "route", Slots: map[string]tree.MCAPSlot{"s0": {Route: 0, Field: "x"}}}
			cols := []*plan.ColDef{mcapColumn("route", types.T_int32, 0), mcapColumn("s0", types.T_int32, 0)}
			op, proc, fs := mcapTestOperator(t, []string{path}, map[string][]byte{path: mcapTestFile()}, "", desc, cols, mcapAttrs(cols, 0, 1))
			test.mutate(op.Es)
			require.Error(t, op.Prepare(proc))
			require.Empty(t, fs.streams)
			require.Nil(t, op.reader)
			require.Nil(t, op.ctr.buf)
		})
	}
}

func TestMCAPPoolFailureAndPartialRow(t *testing.T) {
	path := "mcap-probe:rows.mcap"
	data := strings.Repeat("x", 2<<20)
	file := mcapTestFile(mcapTestChannel(1, 0, "/a", "opaque"), mcapTestMessage(1, data))
	cols := []*plan.ColDef{mcapColumn("mcap_sequence", types.T_uint32, 0), mcapColumn("mcap_data", types.T_blob, 0)}
	op, proc, fs := mcapTestOperator(t, []string{path}, map[string][]byte{path: file}, "/a", nil, cols, mcapAttrs(cols, 0, 1))
	mp, err := mpool.NewMPool("mcap-output-failure", 1<<20, mpool.NoFixed)
	require.NoError(t, err)
	t.Cleanup(func() { op.Free(proc, true, nil); mpool.DeleteMPool(mp) })
	op.OutputAllocation = mp
	require.NoError(t, op.Prepare(proc))
	res, err := op.Call(proc)
	require.Error(t, err)
	require.True(t, mpool.IsMPoolCapacityFailure(err))
	require.Nil(t, res.Batch)
	require.Zero(t, op.ctr.buf.RowCount())
	for _, v := range op.ctr.buf.Vecs {
		require.Zero(t, v.Length())
	}
	require.Equal(t, 1, fs.streams[0].closes)
	op.Free(proc, true, err)
	require.Zero(t, mp.CurrNB())
}

func TestMCAPMetadataBoundsAndSummaryPresence(t *testing.T) {
	path := "mcap-probe:rows.mcap"
	msg := mcapTestMessage(1, `{"mcap_log_time":0,"mcap_sequence":1}`)
	binary.LittleEndian.PutUint64(msg[9+6:], math.MaxUint64)
	file := mcapTestFile(mcapTestChannel(1, 0, "/a", "json"), msg)
	for _, oid := range []types.T{types.T_int64, types.T_uint64} {
		t.Run(oid.String(), func(t *testing.T) {
			cols := []*plan.ColDef{mcapColumn("mcap_log_time", oid, 0)}
			op, proc, _ := mcapTestOperator(t, []string{path}, map[string][]byte{path: file}, "/a", nil, cols, mcapAttrs(cols, 0))
			require.NoError(t, op.Prepare(proc))
			res, err := op.Call(proc)
			if oid == types.T_int64 {
				require.Error(t, err)
				require.Nil(t, res.Batch)
			} else {
				require.NoError(t, err)
				require.Equal(t, uint64(math.MaxUint64), vector.GetFixedAtWithTypeCheck[uint64](res.Batch.Vecs[0], 0))
			}
		})
	}
	// A channel that occurs only in the summary is not a data-section
	// declaration. Construct an otherwise valid empty file with that summary.
	empty := mcapTestFile()
	footerPos := len(empty) - 8 - 29
	withSummary := append(bytes.Clone(empty[:footerPos]), mcapTestChannel(1, 0, "/a", "json")...)
	footer := make([]byte, 20)
	binary.LittleEndian.PutUint64(footer, uint64(footerPos))
	withSummary = append(withSummary, mcapTestFrame(mcapFooter, footer)...)
	withSummary = append(withSummary, mcapMagic[:]...)
	desc := &tree.MCAPLoadDescriptor{Topics: []string{"/a"}, RouteColumn: "route"}
	op, proc, _ := mcapTestOperator(t, []string{path}, map[string][]byte{path: withSummary}, "", desc, nil, nil)
	require.NoError(t, op.Prepare(proc))
	_, err := op.Call(proc)
	require.ErrorContains(t, err, "missing topic")
}

func BenchmarkMCAPReader(b *testing.B) {
	path := "mcap-probe:reference.mcap"
	file := referenceMCAP(b, "direct")
	for _, targets := range []int{1, 2} {
		b.Run(strconv.Itoa(targets), func(b *testing.B) {
			desc := &tree.MCAPLoadDescriptor{Topics: []string{"/speed"}, RouteColumn: "route", Slots: map[string]tree.MCAPSlot{"s0": {Route: 0, Field: "speed"}}}
			cols := []*plan.ColDef{mcapColumn("route", types.T_int32, 0), mcapColumn("s0", types.T_int32, 0)}
			order := []int{0, 1}
			if targets == 2 {
				desc.Topics = append(desc.Topics, "/camera")
				desc.Slots["s1"] = tree.MCAPSlot{Route: 1, Field: "mcap_data"}
				cols = append(cols, mcapColumn("s1", types.T_blob, 0))
				order = append(order, 2)
			}
			op, proc, fs := mcapTestOperator(b, []string{path}, map[string][]byte{path: file}, "", desc, cols, mcapAttrs(cols, order...))
			b.ReportAllocs()
			b.SetBytes(int64(len(file)))
			b.ResetTimer()
			for i := 0; i < b.N; i++ {
				require.NoError(b, op.Prepare(proc))
				res, err := op.Call(proc)
				require.NoError(b, err)
				require.Equal(b, targets*2, res.Batch.RowCount())
				require.Len(b, fs.streams, 1)
				require.Equal(b, len(file), fs.streams[0].read)
				require.Equal(b, 1, fs.streams[0].closes)
				op.Reset(proc, false, nil)
				fs.streams = fs.streams[:0]
			}
		})
	}
}
