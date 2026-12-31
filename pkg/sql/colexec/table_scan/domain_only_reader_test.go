// Copyright 2026 Matrix Origin
//
// Licensed under the Apache License, Version 2.0 (the "License");
// you may not use this file except in compliance with the License.
// You may obtain a copy of the License at
//
// http://www.apache.org/licenses/LICENSE-2.0
//
// Unless required by applicable law or agreed to in writing, software
// distributed under the License is distributed on an "AS IS" BASIS,
// WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
// See the License for the specific language governing permissions and
// limitations under the License.

package table_scan

import (
	"bytes"
	"context"
	"fmt"
	"hash/crc32"
	"slices"
	"strings"
	"testing"

	"github.com/matrixorigin/matrixone/pkg/common/bitmap"
	"github.com/matrixorigin/matrixone/pkg/common/mpool"
	"github.com/matrixorigin/matrixone/pkg/container/batch"
	"github.com/matrixorigin/matrixone/pkg/container/types"
	"github.com/matrixorigin/matrixone/pkg/container/vector"
	"github.com/matrixorigin/matrixone/pkg/defines"
	"github.com/matrixorigin/matrixone/pkg/fileservice"
	"github.com/matrixorigin/matrixone/pkg/logutil"
	"github.com/matrixorigin/matrixone/pkg/objectio"
	"github.com/matrixorigin/matrixone/pkg/objectio/ioutil"
	"github.com/matrixorigin/matrixone/pkg/pb/plan"
	"github.com/matrixorigin/matrixone/pkg/pb/timestamp"
	"github.com/matrixorigin/matrixone/pkg/sql/colexec/runtimefilter"
	"github.com/matrixorigin/matrixone/pkg/testutil"
	"github.com/matrixorigin/matrixone/pkg/util/toml"
	"github.com/matrixorigin/matrixone/pkg/vm"
	"github.com/matrixorigin/matrixone/pkg/vm/engine"
	"github.com/matrixorigin/matrixone/pkg/vm/engine/tae/blockio"
	"github.com/matrixorigin/matrixone/pkg/vm/message"
	"github.com/matrixorigin/matrixone/pkg/vm/process"
	"github.com/stretchr/testify/require"
	"go.uber.org/zap/buffer"
	"go.uber.org/zap/zapcore"
)

var domainOnlyTypes = []types.Type{types.T_int32.ToType(), types.T_int32.ToType(), types.T_varchar.ToType()}

// storedBlocksReader reads blocks of one object through blockio, as the engine
// reader does: Read for a plain scan, ReadWithFilter for a reader request.
type storedBlocksReader struct {
	lateMaterializationTestReader
	fs      fileservice.FileService
	blocks  []objectio.BlockInfo
	columns int
	deleted []uint64
	// deletedIn lists further deleted rows by block.
	deletedIn map[int][]uint64
	next      int
	plain     int
	// members counts the blocks whose domain test ran inside the reader.
	members int
	tested  map[int]bool
	cache   batch.Batch
}

func (r *storedBlocksReader) seqnums() []uint16 { return []uint16{0, 1, 2}[:r.columns] }

func (r *storedBlocksReader) Read(ctx context.Context, _ []string, _ *plan.Expr, mp *mpool.MPool, out *batch.Batch) (bool, error) {
	out.CleanOnlyData()
	if r.next == len(r.blocks) {
		return true, nil
	}
	r.next++
	r.plain++
	return false, blockio.BlockDataRead(ctx, &r.blocks[r.next-1], storedBlocksSource{r}, r.seqnums(), domainOnlyTypes[:r.columns], -1,
		timestamp.Timestamp{}, nil, nil, objectio.BlockReadFilter{}, nil, fileservice.Policy(0), "stored", out, &r.cache, mp, r.fs)
}

func (r *storedBlocksReader) ReadWithFilter(ctx context.Context, _ []string, early []int, filter *engine.ReaderFilterRequest, mp *mpool.MPool, out *batch.Batch) (bool, error) {
	out.CleanOnlyData()
	if r.next == len(r.blocks) {
		return true, nil
	}
	r.next++
	var before int64
	if filter.Membership != nil {
		before = filter.Membership.InputRows
	}
	_, err := blockio.BlockDataReadWithFilter(ctx, &r.blocks[r.next-1], storedBlocksSource{r}, r.seqnums(), domainOnlyTypes[:r.columns], -1,
		timestamp.Timestamp{}, nil, nil, objectio.BlockReadFilter{}, nil, fileservice.Policy(0), "stored", out, &r.cache, mp, r.fs, early, filter)
	if filter.Membership != nil && filter.Membership.InputRows > before {
		r.members++
		if r.tested == nil {
			r.tested = make(map[int]bool)
		}
		r.tested[r.next-1] = true
	}
	return false, err
}

// The reader is its own data source: every block is visible but for deleted.
func (r *storedBlocksReader) Next(context.Context, []string, []types.Type, []uint16, int32, any, *mpool.MPool, *batch.Batch) (*objectio.BlockInfo, engine.DataState, error) {
	return nil, engine.End, nil
}

func (r *storedBlocksReader) ApplyTombstones(context.Context, *objectio.Blockid, *bitmap.Bitmap, engine.TombstoneApplyPolicy) error {
	return nil
}

func (r *storedBlocksReader) GetTombstones(context.Context, *objectio.Blockid) (objectio.Bitmap, error) {
	ret := objectio.GetReusableBitmap()
	for _, row := range append(slices.Clone(r.deleted), r.deletedIn[r.next-1]...) {
		ret.Add(row)
	}
	return ret, nil
}

func (r *storedBlocksReader) Close() error { return nil }

type storedBlocksSource struct{ *storedBlocksReader }

func (storedBlocksSource) Close()                          {}
func (storedBlocksSource) GetOrderBy() []*plan.OrderBySpec { return nil }
func (storedBlocksSource) SetOrderBy([]*plan.OrderBySpec)  {}
func (storedBlocksSource) SetFilterZM(objectio.ZoneMap)    {}
func (storedBlocksSource) String() string                  { return "stored" }

// writeStoredBlocks writes blocks of rows rows, each as its own object (only
// an object's last block may be short): an int32 key that cycles through keys
// distinct values (every 97th row NULL when nulls is set), an int32 and a
// varchar payload that name the row.
func writeStoredBlocks(tb testing.TB, fs fileservice.FileService, mp *mpool.MPool, blocks, rows, keys int, nulls bool) []objectio.BlockInfo {
	infos := make([]objectio.BlockInfo, blocks)
	for block := range blocks {
		input := batch.NewWithTypes(domainOnlyTypes, mp)
		for i := range rows {
			row := block*rows + i
			require.NoError(tb, vector.AppendFixed(input.Vecs[0], int32(row%keys), nulls && i%97 == 5, mp))
			require.NoError(tb, vector.AppendFixed(input.Vecs[1], int32(row), false, mp))
			require.NoError(tb, vector.AppendBytes(input.Vecs[2], fmt.Appendf(nil, "payload of row %d", row), false, mp))
		}
		input.SetRowCount(rows)
		infos[block] = storeBlock(tb, fs, input)
		input.Clean(mp)
	}
	return infos
}

// writeStoredBlock writes one block whose row i holds row(i).
func writeStoredBlock(tb testing.TB, fs fileservice.FileService, mp *mpool.MPool, rows int, row func(i int) (int32, int32, []byte)) objectio.BlockInfo {
	input := batch.NewWithTypes(domainOnlyTypes, mp)
	defer input.Clean(mp)
	for i := range rows {
		key, value, payload := row(i)
		require.NoError(tb, vector.AppendFixed(input.Vecs[0], key, false, mp))
		require.NoError(tb, vector.AppendFixed(input.Vecs[1], value, false, mp))
		require.NoError(tb, vector.AppendBytes(input.Vecs[2], payload, false, mp))
	}
	input.SetRowCount(rows)
	return storeBlock(tb, fs, input)
}

func storeBlock(tb testing.TB, fs fileservice.FileService, input *batch.Batch) objectio.BlockInfo {
	writer := ioutil.ConstructWriter(0, []uint16{0, 1, 2}, -1, false, false, fs)
	_, err := writer.WriteBatch(input)
	require.NoError(tb, err)
	_, _, err = writer.Sync(context.Background())
	require.NoError(tb, err)
	stats := writer.GetObjectStats()
	return stats.ConstructBlockInfo(0)
}

// domainOnlyScan is a scan without filters whose key is tested against the
// domain {0, ..., members-1}.
func domainOnlyScan(tb testing.TB, proc *process.Process, columns, members int) (*TableScan, *runtimefilter.LocalDomain) {
	return domainScanWithKeySet(tb, proc, columns, members, false)
}

func domainScanWithKeySet(tb testing.TB, proc *process.Process, columns, members int, exact bool) (*TableScan, *runtimefilter.LocalDomain) {
	ndv := max(1e6, float64(members)*100)
	domain, _ := runtimefilter.NewLocalDomain(types.T_int32, int64(max(members, 1000)), 1, 1, ndv)
	if exact {
		require.LessOrEqual(tb, members, int(runtimefilter.LocalDomainBatchRows))
		domain.PlanBitmap()
		domain.PlanExactKeySet()
	}
	source, err := domain.Begin(proc, 0, 1)
	require.NoError(tb, err)
	keys := vector.NewVec(types.T_int32.ToType(), proc.Mp())
	defer keys.Free(proc.Mp())
	for i := range members {
		require.NoError(tb, vector.AppendFixed(keys, int32(i), false, proc.Mp()))
		if keys.Length() == runtimefilter.LocalDomainBatchRows || i+1 == members {
			require.NoError(tb, source.AddVector(proc.Ctx, keys, keys.Length()))
			if exact {
				b := batch.NewWithSize(1)
				b.Vecs[0] = keys
				b.SetRowCount(members)
				set, err := source.TryExactKeySet(proc.Ctx, []*batch.Batch{b}, 0)
				require.NoError(tb, err)
				require.NotNil(tb, set)
				set.Free()
			}
			keys.CleanOnlyData()
		}
	}
	source.Complete(false)
	scan := NewArgument()
	for i, typ := range domainOnlyTypes[:columns] {
		scan.Attrs = append(scan.Attrs, []string{"key", "value", "payload"}[i])
		scan.Types = append(scan.Types, typ.PlanType())
	}
	scan.LocalDomainProbes = []runtimefilter.LocalDomainBinding{{Domain: domain, Column: "key", ProbeNDV: ndv}}
	scan.SetAnalyzeControl(0, true)
	return scan, domain
}

func domainOnlyProcess(tb testing.TB) *process.Process {
	return domainOnlyProcessWithPool(tb, mpool.MustNewZero())
}

func domainOnlyProcessWithPool(tb testing.TB, mp *mpool.MPool) *process.Process {
	proc := testutil.NewProcessWithOwnedMPool(tb, "", mp)
	proc.SetMessageBoard(message.NewMessageBoard())
	generation, err := process.MustNewExecutionResourceBudget(64<<20, 64<<20).OpenGeneration(1)
	require.NoError(tb, err)
	require.NoError(tb, proc.SetExecutionResourceBudgetForTesting(generation))
	tb.Cleanup(func() {
		proc.Free()
		generation.Close()
	})
	return proc
}

func TestDomainOnlyReaderMatchesPlainRead(t *testing.T) {
	const rows = 8192
	for _, tc := range []struct {
		name                           string
		blocks, columns, keys, members int
		rows                           int // per block, 8192 when zero
		nulls                          bool
		deleted                        []uint64
		// inReader is the number of blocks the reader tests.
		inReader int
		// plain: the scan went back to the plain read after them.
		plain bool
		// retired: so did its domain, which rejects too few rows.
		retired bool
	}{
		{name: "selective", blocks: 3, columns: 3, keys: 1000, members: 40, nulls: true, inReader: 3},
		{name: "no row survives a block", blocks: 3, columns: 3, keys: 3 * rows, members: 100, inReader: 3},
		{name: "short blocks", blocks: 3, columns: 3, keys: 40, members: 4, rows: 100, inReader: 3},
		{name: "key column only takes the plain read", blocks: 2, columns: 1, keys: 1000, members: 40, plain: true},
		{name: "deleted rows take the ordinary read", blocks: 2, columns: 3, keys: 1000, members: 40, nulls: true, deleted: []uint64{0, 7, 1001, 8191}},
		{name: "a domain that keeps most rows retires", blocks: 3, columns: 3, keys: 1000, members: 990, inReader: 1, plain: true, retired: true},
		{name: "a domain that keeps half the rows stays after the read", blocks: 3, columns: 3, keys: 1000, members: 500, nulls: true, inReader: 1, plain: true},
		{name: "one fixed column is worth a twentieth of the rows", blocks: 3, columns: 2, keys: 1000, members: 40, inReader: 3},
		{name: "but not a tenth", blocks: 3, columns: 2, keys: 1000, members: 100, inReader: 1, plain: true},
		{name: "a varlen column is worth a fifth", blocks: 3, columns: 3, keys: 1000, members: 200, inReader: 3},
	} {
		t.Run(tc.name, func(t *testing.T) {
			proc := domainOnlyProcess(t)
			fs := testutil.NewSharedFS()
			blockRows := rows
			if tc.rows != 0 {
				blockRows = tc.rows
			}
			infos := writeStoredBlocks(t, fs, proc.Mp(), tc.blocks, blockRows, tc.keys, tc.nulls)

			run := func(plain bool) (out []string, reader *storedBlocksReader, scan *TableScan) {
				scan, domain := domainOnlyScan(t, proc, tc.columns, tc.members)
				t.Cleanup(domain.Close)
				t.Cleanup(scan.Release)
				reader = &storedBlocksReader{fs: fs, blocks: infos, columns: tc.columns, deleted: tc.deleted}
				scan.Reader = reader
				if plain {
					scan.Reader = &eagerSelectionTestReader{Reader: reader}
				}
				require.NoError(t, scan.Prepare(proc))
				require.Nil(t, scan.ctr.readerFilter, "no request before the domain is ready")
				for {
					result, err := vm.Exec(scan, proc)
					require.NoError(t, err)
					if result.Batch == nil {
						break
					}
					bat := result.Batch
					for row := range bat.RowCount() {
						line := ""
						for _, vec := range bat.Vecs {
							require.Equal(t, bat.RowCount(), vec.Length())
							line += vec.RowToString(row) + "|"
						}
						out = append(out, line)
					}
				}
				require.Equal(t, tc.retired, scan.ctr.domainProbes[0].pass)
				require.EqualValues(t, tc.blocks*(blockRows-len(tc.deleted)), scan.OpAnalyzer.GetOpStats().InputRows, "every live row is read once")
				if tc.plain && !plain {
					require.Nil(t, scan.ctr.readerFilter)
				}
				scan.Free(proc, false, nil)
				require.Nil(t, scan.ctr.readerFilter)
				return out, reader, scan
			}

			want, plain, _ := run(true)
			require.Equal(t, tc.blocks, plain.plain)
			got, reader, _ := run(false)
			require.NotEmpty(t, want)
			require.Equal(t, want, got)
			require.Equal(t, tc.inReader, reader.members)
			if tc.plain {
				require.Equal(t, tc.blocks-tc.inReader, reader.plain)
			} else {
				require.Zero(t, reader.plain)
			}
		})
	}
}

// A scan without filters must run in the memory its plain read needs. The
// plain read frees a varlen column before it copies the next block's, so the
// reader must not hold the rows it gathered from one block while it makes room
// for the next, nor leave them to a plain read that follows.
func TestDomainOnlyReaderKeepsPlainReadCapacity(t *testing.T) {
	const (
		rows  = 8192
		keys  = 1000
		large = 1 << 10
	)
	// payload is the length of a row's varchar: the kept rows (key < 40) hold
	// nearly all bytes of a block, and each block holds more than the last.
	payload := func(block, key int) int {
		if key < 40 {
			return large * (8 + block)
		}
		return 30
	}
	for _, tc := range []struct {
		name     string
		capacity int64
		members  int // 40 when zero
		// deleted rows make the reader decline a block.
		deleted map[int][]uint64
		// inReader is the number of blocks the reader tests, plain the number
		// read without a reader request.
		inReader, plain int
	}{
		{name: "room to spare", capacity: 64 << 20, inReader: 4},
		{name: "room for the plain read only", capacity: 5 << 20, inReader: 2, plain: 2},
		{name: "a declined block inherits no gathered rows", capacity: 5 << 20, deleted: map[int][]uint64{1: {7}}, inReader: 2, plain: 1},
		{name: "every block has deleted rows", capacity: 64 << 20, deleted: map[int][]uint64{0: {0}, 1: {7}, 2: {1, 2}, 3: {8191}}},
		{name: "plain reads after a domain that keeps half the rows", capacity: 64 << 20, members: 500, inReader: 1, plain: 3},
	} {
		t.Run(tc.name, func(t *testing.T) {
			setup := domainOnlyProcess(t)
			fs := testutil.NewSharedFS()
			infos := make([]objectio.BlockInfo, 4)
			for block := range infos {
				infos[block] = writeStoredBlock(t, fs, setup.Mp(), rows, func(i int) (int32, int32, []byte) {
					key := i % keys
					return int32(key), int32(block*rows + i), bytes.Repeat([]byte{byte('a' + block)}, payload(block, key))
				})
			}
			run := func(plain bool) (out []string, held map[int]int64, peak int64, reader *storedBlocksReader) {
				held = make(map[int]int64)
				mp, err := mpool.NewMPool("domain_only_capacity", tc.capacity, mpool.NoFixed)
				require.NoError(t, err)
				proc := domainOnlyProcessWithPool(t, mp)
				scan, domain := domainOnlyScan(t, proc, 3, max(tc.members, 40))
				t.Cleanup(scan.Release)
				defer domain.Close()
				reader = &storedBlocksReader{fs: fs, blocks: infos, columns: 3, deletedIn: tc.deleted}
				scan.Reader = reader
				if plain {
					scan.Reader = &eagerSelectionTestReader{Reader: reader}
				}
				defer scan.Free(proc, false, nil)
				require.NoError(t, scan.Prepare(proc))
				for {
					result, err := vm.Exec(scan, proc)
					require.NoError(t, err, "plain=%v block %d", plain, reader.next)
					if result.Batch == nil {
						break
					}
					held[reader.next-1] = scan.ctr.scanMP.CurrNB()
					peak = max(peak, scan.ctr.scanMP.Stats().HighWaterMark.Load())
					for row := range result.Batch.RowCount() {
						out = append(out, fmt.Sprint(
							vector.GetFixedAtNoTypeCheck[int32](result.Batch.Vecs[0], row),
							vector.GetFixedAtNoTypeCheck[int32](result.Batch.Vecs[1], row),
							crc32.ChecksumIEEE(result.Batch.Vecs[2].GetBytesAt(row))))
					}
				}
				deleted := 0
				for _, d := range tc.deleted {
					deleted += len(d)
				}
				require.EqualValues(t, len(infos)*rows-deleted, scan.OpAnalyzer.GetOpStats().InputRows, "every live row is read once")
				return out, held, peak, reader
			}
			want, wantHeld, wantPeak, _ := run(true)
			got, held, peak, reader := run(false)
			require.NotEmpty(t, want)
			require.Equal(t, want, got)
			require.Equal(t, tc.inReader, reader.members)
			require.Equal(t, tc.plain, reader.plain)
			if tc.inReader == 0 {
				// Memory held only during a read counts too. A block tested in
				// the reader may use more while there is room, and is read
				// plainly when there is not.
				require.Positive(t, wantPeak)
				require.LessOrEqual(t, peak, wantPeak)
			}
			for block, bytes := range held {
				if !reader.tested[block] {
					require.LessOrEqual(t, bytes, wantHeld[block], "block %d was read plainly", block)
				}
			}
		})
	}
}

func TestDomainOnlyMaxKeep(t *testing.T) {
	for _, tc := range []struct {
		untested []types.T
		want     float64
	}{
		{nil, 0},
		{[]types.T{types.T_int32}, 0.05},
		{[]types.T{types.T_int32, types.T_decimal64, types.T_date}, 0.15},
		{[]types.T{types.T_int32, types.T_int32, types.T_int32, types.T_int32, types.T_int32, types.T_int32}, 0.25},
		{[]types.T{types.T_varchar}, 0.25},
		{[]types.T{types.T_int32, types.T_char}, 0.25},
	} {
		scan := NewArgument()
		for i, oid := range tc.untested {
			scan.Types = append(scan.Types, plan.Type{Id: int32(oid)})
			scan.ctr.lateColumns = append(scan.ctr.lateColumns, i)
		}
		require.InDelta(t, tc.want, scan.domainOnlyMaxKeep(), 1e-9, "%v", tc.untested)
		scan.Release()
	}
}

// The reader request of one execution must not outlive it: the next one gets
// a new domain.
func TestDomainOnlyReaderEndsWithTheExecution(t *testing.T) {
	proc := domainOnlyProcess(t)
	fs := testutil.NewSharedFS()
	infos := writeStoredBlocks(t, fs, proc.Mp(), 1, 1024, 100, false)
	scan, domain := domainOnlyScan(t, proc, 3, 4)
	t.Cleanup(domain.Close)
	t.Cleanup(func() { scan.Free(proc, false, nil); scan.Release() })
	scan.Reader = &storedBlocksReader{fs: fs, blocks: infos, columns: 3}
	require.NoError(t, scan.Prepare(proc))
	_, err := vm.Exec(scan, proc)
	require.NoError(t, err)
	require.NotNil(t, scan.ctr.readerFilter)
	require.True(t, scan.ctr.domainOnlyReader)
	scan.Reset(proc, false, nil)

	// Without a domain the scan reads plainly.
	reader := &storedBlocksReader{fs: fs, blocks: infos, columns: 3}
	scan.Reader = reader
	require.NoError(t, scan.Prepare(proc))
	result, err := vm.Exec(scan, proc)
	require.NoError(t, err)
	require.Equal(t, 1024, result.Batch.RowCount())
	require.Nil(t, scan.ctr.readerFilter)
	require.False(t, scan.ctr.domainOnlyReader)
	require.Equal(t, 1, reader.plain)
}

// The reader's scratch lives in the scan's own pool, which reports an error
// when it is closed with memory still allocated from it.
func TestDomainOnlyReaderFreesScratchBeforePool(t *testing.T) {
	var leaks []string
	previous := logutil.GetReportZapFunc()
	logutil.SetLogReporter(&logutil.TraceReporter{
		ReportZap: func(enc zapcore.Encoder, entry zapcore.Entry, fields []zapcore.Field) (*buffer.Buffer, error) {
			if strings.HasPrefix(entry.Message, "mp error") {
				leaks = append(leaks, entry.Message)
			}
			return previous(enc, entry, fields)
		},
	})
	t.Cleanup(func() { logutil.SetLogReporter(&logutil.TraceReporter{ReportZap: previous}) })
	restore := logutil.SetupMOLoggerForTest(&logutil.LogConfig{Level: "info", DisableLog: true})
	t.Cleanup(func() { require.True(t, restore()) })

	proc := domainOnlyProcess(t)
	fs := testutil.NewSharedFS()
	infos := writeStoredBlocks(t, fs, proc.Mp(), 1, 1024, 100, false)
	scan, domain := domainOnlyScan(t, proc, 3, 4)
	t.Cleanup(domain.Close)
	t.Cleanup(scan.Release)
	scan.Reader = &storedBlocksReader{fs: fs, blocks: infos, columns: 3}
	require.NoError(t, scan.Prepare(proc))
	_, err := vm.Exec(scan, proc)
	require.NoError(t, err)
	require.NotNil(t, scan.ctr.readerFilter.Membership)
	require.NotNil(t, scan.ctr.scanMP)
	// A failed pipeline can free the scan without resetting it.
	scan.Free(proc, true, nil)
	require.Empty(t, leaks)
}

func BenchmarkDomainOnlyScan(b *testing.B) {
	// Distinct blocks, so that the columns come from memory and not from the
	// CPU caches. Every benchmark of one block size reads the same blocks.
	const blocks = 256
	// The blocks must come from the memory cache, as a warm scan's do;
	// testutil's file service decodes them on every read.
	capacity := toml.ByteSize(1 << 30)
	fs, err := fileservice.NewLocalFS2(context.Background(), defines.SharedFileServiceName, b.TempDir(),
		fileservice.CacheConfig{MemoryCapacity: &capacity}, nil)
	require.NoError(b, err)
	b.Cleanup(func() { fs.Close(context.Background()) })
	stored := map[int][]objectio.BlockInfo{}
	writer := domainOnlyProcess(b)
	for rows, keys := range map[int]int{8192: 1000, 8: 4} {
		stored[rows] = writeStoredBlocks(b, fs, writer.Mp(), blocks, rows, keys, false)
	}
	for _, bc := range []struct {
		name                   string
		rows, columns, members int
		deleted                []uint64
	}{
		{name: "keep=1%", rows: 8192, columns: 2, members: 10},
		{name: "keep=2%", rows: 8192, columns: 2, members: 20},
		{name: "keep=4%", rows: 8192, columns: 2, members: 43},
		{name: "keep=10%", rows: 8192, columns: 2, members: 100},
		{name: "keep=20%", rows: 8192, columns: 2, members: 200},
		{name: "keep=50%", rows: 8192, columns: 2, members: 500},
		{name: "keep=85%", rows: 8192, columns: 2, members: 850},
		{name: "retired", rows: 8192, columns: 2, members: 990},
		{name: "varchar/keep=4%", rows: 8192, columns: 3, members: 43},
		{name: "varchar/keep=10%", rows: 8192, columns: 3, members: 100},
		{name: "varchar/keep=20%", rows: 8192, columns: 3, members: 200},
		{name: "key-only/keep=4%", rows: 8192, columns: 1, members: 43},
		{name: "key-only/keep=13%", rows: 8192, columns: 1, members: 130},
		{name: "tiny", rows: 8, columns: 2, members: 1},
		{name: "deleted/keep=4%", rows: 8192, columns: 2, members: 43, deleted: []uint64{3}},
	} {
		for _, plain := range []bool{true, false} {
			b.Run(fmt.Sprintf("%s/plain=%v", bc.name, plain), func(b *testing.B) {
				proc := domainOnlyProcess(b)
				b.ReportAllocs()
				for range b.N {
					b.StopTimer()
					scan, domain := domainOnlyScan(b, proc, bc.columns, bc.members)
					reader := &storedBlocksReader{fs: fs, blocks: stored[bc.rows], columns: bc.columns, deleted: bc.deleted}
					scan.Reader = reader
					if plain {
						scan.Reader = &eagerSelectionTestReader{Reader: reader}
					}
					b.StartTimer()
					require.NoError(b, scan.Prepare(proc))
					for {
						result, err := vm.Exec(scan, proc)
						if err != nil {
							b.Fatal(err)
						}
						if result.Batch == nil {
							break
						}
					}
					scan.Free(proc, false, nil)
					b.StopTimer()
					scan.Release()
					domain.Close()
					b.StartTimer()
				}
			})
		}
	}
}
