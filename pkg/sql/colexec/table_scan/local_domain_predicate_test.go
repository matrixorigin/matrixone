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
	"context"
	"fmt"
	"slices"
	"testing"

	"github.com/matrixorigin/matrixone/pkg/defines"
	"github.com/matrixorigin/matrixone/pkg/fileservice"
	"github.com/matrixorigin/matrixone/pkg/objectio"
	"github.com/matrixorigin/matrixone/pkg/pb/plan"
	"github.com/matrixorigin/matrixone/pkg/testutil"
	"github.com/matrixorigin/matrixone/pkg/util/toml"
	"github.com/matrixorigin/matrixone/pkg/vm"
	"github.com/stretchr/testify/require"
)

func TestLocalDomainPredicateFirst(t *testing.T) {
	const rows = 1024
	fs := testutil.NewSharedFS()
	setup := domainOnlyProcess(t)
	infos := writeStoredBlocks(t, fs, setup.Mp(), 2, rows, 101, true)
	// The first block is broad. The next sixteen are selective, including
	// the first block that the scan samples again.
	changing := append(slices.Clone(infos[:1]), slices.Repeat(infos[1:], 16)...)
	for _, tc := range []struct {
		name              string
		changing          bool
		col, lower, upper int32
		deleted           []uint64
		exact, tested     int
	}{
		{name: "sparse", col: 1, lower: 501, upper: 656, exact: rows, tested: 155},
		{name: "empty", col: 1, lower: 1500, upper: 1700, exact: rows},
		{name: "broad", col: 1, lower: 12, upper: 901, tested: rows},
		{name: "overlap with nullable key", col: 0, lower: 0, upper: 12, exact: rows, tested: 130},
		{name: "resample", changing: true, col: 1, lower: 501, upper: 1179, exact: rows, tested: 16*rows + 155},
		{name: "deleted", col: 1, lower: 501, upper: 656, deleted: []uint64{505}, tested: 154},
	} {
		t.Run(tc.name, func(t *testing.T) {
			blocks := infos[:1]
			if tc.changing {
				blocks = changing
			}
			run := func(plain, bitmap bool) []string {
				proc := domainOnlyProcess(t)
				scan, domain := domainScanWithKeySet(t, proc, 3, 12, bitmap)
				t.Cleanup(domain.Close)
				t.Cleanup(func() { scan.Free(proc, false, nil); scan.Release() })
				reader := &storedBlocksReader{fs: fs, blocks: blocks, columns: 3, deleted: tc.deleted}
				scan.Reader = reader
				if plain {
					scan.Reader = &eagerSelectionTestReader{Reader: reader}
				}
				// A narrow payload permits the same exact program as a
				// fixed-width scan while exercising late payload gathering.
				scan.Types[2].Width = 32
				scan.OutputAllocation = proc.Mp()
				scan.FilterExprs = []*plan.Expr{lateTestCompare(t, ">=", tc.col, tc.lower), lateTestCompare(t, "<", tc.col, tc.upper)}
				require.NoError(t, scan.Prepare(proc))
				var out []string
				for {
					result, err := vm.Exec(scan, proc)
					require.NoError(t, err)
					if result.Batch == nil {
						break
					}
					for i := range result.Batch.RowCount() {
						out = append(out, result.Batch.Vecs[0].RowToString(i)+"|"+result.Batch.Vecs[2].RowToString(i))
					}
				}
				if bitmap {
					// The full probe owns the bitmap counters, even on blocks
					// where a Bloom probe would run the predicate first.
					require.Zero(t, scan.ctr.domainProbes[0].exactFirst)
					scan.Reset(proc, false, nil)
					require.EqualValues(t, rows, scan.OpAnalyzer.GetOpStats().ExtraStats["RuntimeDomainBitmapRows"])
				} else if !plain {
					require.EqualValues(t, len(blocks)*rows-len(tc.deleted), scan.OpAnalyzer.GetOpStats().InputRows)
					require.EqualValues(t, tc.exact, scan.ctr.domainProbes[0].exactFirst)
					require.EqualValues(t, tc.tested, scan.ctr.domainProbes[0].tested)
					scan.Reset(proc, false, nil)
					require.EqualValues(t, tc.exact, scan.OpAnalyzer.GetOpStats().ExtraStats["RuntimeDomainPredicateFirstRows"])
					require.Nil(t, scan.ctr.parkedExact)
					require.Nil(t, scan.ctr.readerFilter)
				}
				return out
			}
			want := run(true, false)
			if tc.tested > 0 {
				require.NotEmpty(t, want)
			}
			require.Equal(t, want, run(false, false))
			if tc.name == "sparse" {
				require.Equal(t, want, run(false, true))
			}
		})
	}
}

// Compare the two orders on the same cached blocks. Predicates and keys are
// independent. The less selective controls measure the cost of resampling.
func BenchmarkLocalDomainPredicateOrder(b *testing.B) {
	const blocks, rows = 32, 8192
	capacity := toml.ByteSize(64 << 20)
	fs, err := fileservice.NewLocalFS2(context.Background(), defines.SharedFileServiceName, b.TempDir(), fileservice.CacheConfig{MemoryCapacity: &capacity}, nil)
	require.NoError(b, err)
	b.Cleanup(func() { fs.Close(context.Background()) })
	setup := domainOnlyProcess(b)
	infos := make([]objectio.BlockInfo, blocks)
	for i := range infos {
		infos[i] = writeStoredBlock(b, fs, setup.Mp(), rows, func(j int) (int32, int32, []byte) {
			x := uint32(i*rows+j) * 2654435761
			return int32(x % 20_000_000), int32((x ^ (x >> 13)) % 1000), nil
		})
	}
	for _, keep := range []int32{50, 150, 250, 500} {
		for _, adaptive := range []bool{false, true} {
			b.Run(fmt.Sprintf("keep=%d/adaptive=%t", keep, adaptive), func(b *testing.B) {
				proc := domainOnlyProcess(b)
				scan, domain := domainOnlyScan(b, proc, 2, 217_222)
				b.Cleanup(domain.Close)
				b.Cleanup(func() { scan.Free(proc, false, nil); scan.Release() })
				reader := &storedBlocksReader{fs: fs, blocks: infos, columns: 2}
				scan.Reader = reader
				scan.OutputAllocation = proc.Mp()
				scan.FilterExprs = []*plan.Expr{lateTestCompare(b, ">=", 1, 125), lateTestCompare(b, "<", 1, 125+keep)}
				require.NoError(b, scan.Prepare(proc))
				require.NoError(b, scan.waitLocalDomains(proc))
				scan.prepareReaderMembership(proc)
				scan.ctr.membershipPrepared = true
				member := scan.ctr.readerFilter.Membership
				require.NotNil(b, member)
				require.NotNil(b, member.SelectBoth)
				if !adaptive {
					member.SelectBoth = nil
				}
				run := func() {
					reader.next = 0
					for {
						result, err := vm.Exec(scan, proc)
						if err != nil {
							b.Fatal(err)
						}
						if result.Batch == nil {
							break
						}
					}
					if reader.next != blocks {
						b.Fatalf("read %d of %d blocks", reader.next, blocks)
					}
				}
				run() // warm the input cache and output buffers for both orders
				probe := &scan.ctr.domainProbes[0]
				before := probe.tested
				if adaptive && keep < 250 {
					require.EqualValues(b, blocks*rows, probe.exactFirst)
				}
				b.ReportAllocs()
				for b.Loop() {
					run()
				}
				b.ReportMetric(float64(probe.tested-before)/float64(b.N*blocks), "probes/block")
				b.ReportMetric(float64(b.Elapsed().Nanoseconds())/float64(b.N*blocks*rows), "ns/row")
			})
		}
	}
}
