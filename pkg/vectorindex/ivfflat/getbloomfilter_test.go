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

package ivfflat

import (
	"fmt"
	"testing"
	"time"

	"github.com/matrixorigin/matrixone/pkg/common/docfilter"
	"github.com/matrixorigin/matrixone/pkg/common/mpool"
	"github.com/matrixorigin/matrixone/pkg/container/types"
	"github.com/matrixorigin/matrixone/pkg/container/vector"
	"github.com/matrixorigin/matrixone/pkg/pb/plan"
	"github.com/matrixorigin/matrixone/pkg/testutil"
	"github.com/matrixorigin/matrixone/pkg/vectorindex/sqlexec"
	"github.com/matrixorigin/matrixone/pkg/vm/message"
	"github.com/stretchr/testify/require"
)

// setupKeyFilter builds an int64 key vector of n rows, broadcasts it as the
// build-side runtime bloom filter, and wires the matching RuntimeFilterSpec so
// getBloomFilter's WaitUniqueJoinKeys receives it.
func setupKeyFilter(t *testing.T, n int) *sqlexec.SqlProcess {
	m := mpool.MustNewZero()
	proc := testutil.NewProcessWithMPool(t, "", m)
	t.Cleanup(func() {
		proc.Free()
	})
	mb := message.NewMessageBoard()
	proc.SetMessageBoard(mb)
	sqlproc := sqlexec.NewSqlProcess(proc)

	keyvec := vector.NewVec(types.T_int64.ToType())
	for i := 0; i < n; i++ {
		require.NoError(t, vector.AppendFixed(keyvec, int64(i+1), false, m))
	}
	data, err := keyvec.MarshalBinary()
	require.NoError(t, err)
	// MarshalBinary returns an independent byte buffer. Release the build-side
	// vector before the helper returns; the process owns only the message board.
	keyvec.Free(m)

	tag := int32(42)
	message.SendMessage(message.RuntimeFilterMessage{
		Tag:  tag,
		Typ:  message.RuntimeFilter_UNIQUEJOINKEYS,
		Keys: testutil.RuntimeKeyPayload(t, data),
	}, mb)
	sqlproc.RuntimeFilterSpecs = []*plan.RuntimeFilterSpec{
		{Tag: tag, UseMembershipFilter: true},
	}
	return sqlproc
}

func setupVarcharKeyFilter(t *testing.T, n int, mustApply bool) *sqlexec.SqlProcess {
	m := mpool.MustNewZero()
	proc := testutil.NewProcessWithMPool(t, "", m)
	t.Cleanup(func() {
		proc.Free()
	})
	mb := message.NewMessageBoard()
	proc.SetMessageBoard(mb)
	sqlproc := sqlexec.NewSqlProcess(proc)

	keyvec := vector.NewVec(types.New(types.T_varchar, 128, 0))
	for i := 0; i < n; i++ {
		require.NoError(t, vector.AppendBytes(
			keyvec,
			[]byte(fmt.Sprintf("key-%06d", i+1)),
			false,
			m,
		))
	}
	data, err := keyvec.MarshalBinary()
	require.NoError(t, err)
	keyvec.Free(m)

	tag := int32(43)
	message.SendMessage(message.RuntimeFilterMessage{
		Tag:  tag,
		Typ:  message.RuntimeFilter_UNIQUEJOINKEYS,
		Keys: testutil.RuntimeKeyPayload(t, data),
	}, mb)
	sqlproc.RuntimeFilterSpecs = []*plan.RuntimeFilterSpec{
		{Tag: tag, UseMembershipFilter: true, MustApply: mustApply},
	}
	return sqlproc
}

// runGetBloomFilter calls getBloomFilter with a timeout guard (WaitUniqueJoinKeys
// blocks on the message board).
func runGetBloomFilter(t *testing.T, sqlproc *sqlexec.SqlProcess) {
	idx := &IvfflatSearchIndex[float32]{}
	done := make(chan error, 1)
	go func() {
		done <- idx.getBloomFilter(sqlproc, func(predicate string) error {
			if sqlproc.ExactPkFilter != "" {
				sqlproc.ExactPkFilter += ","
			}
			sqlproc.ExactPkFilter += predicate
			return nil
		})
	}()
	select {
	case err := <-done:
		require.NoError(t, err)
	case <-time.After(30 * time.Second):
		t.Fatal("getBloomFilter timed out")
	}
}

// Larger-than-threshold integer key set -> builds an exact doc_id pushdown filter.
func TestGetBloomFilter_DocFilter(t *testing.T) {
	for _, rows := range []int{exactPkFilterThreshold + 50, 8193} {
		t.Run(fmt.Sprint(rows), func(t *testing.T) {
			sqlproc := setupKeyFilter(t, rows)
			runGetBloomFilter(t, sqlproc)

			require.NotEmpty(t, sqlproc.IvfMembershipFilter)
			require.Empty(t, sqlproc.ExactPkFilter)

			// The payload reconstructs into a usable membership filter.
			f, err := docfilter.New(sqlproc.IvfMembershipFilter)
			require.NoError(t, err)
			require.True(t, f.Valid())
			require.True(t, f.Test(types.EncodeFixed(int64(rows))), "last chunk must participate")
			f.Free()
		})
	}
}

// A required membership filter cannot use the approximate non-integer Bloom
// representation: a false positive can occupy IVF pre-filter Top-K and be
// removed only after the limit. It must therefore remain an exact PK predicate
// even when the key set is larger than the optional small-list threshold.
func TestGetBloomFilter_RequiredVarcharUsesExactPkAboveThreshold(t *testing.T) {
	for _, rows := range []int{exactPkFilterThreshold + 1, 8193} {
		t.Run(fmt.Sprint(rows), func(t *testing.T) {
			sqlproc := setupVarcharKeyFilter(t, rows, true)
			runGetBloomFilter(t, sqlproc)

			require.NotEmpty(t, sqlproc.ExactPkFilter)
			require.Empty(t, sqlproc.IvfMembershipFilter)
			require.Contains(t, sqlproc.ExactPkFilter, "'key-000001'")
			require.Contains(t, sqlproc.ExactPkFilter, "'key-000101'")
			require.Contains(t, sqlproc.ExactPkFilter, fmt.Sprintf("'key-%06d'", rows))
		})
	}
}

// Optional non-integer membership filters retain the approximate Bloom path so
// the correctness-only exact fallback does not regress ordinary performance.
func TestGetBloomFilter_OptionalVarcharUsesBloomAboveThreshold(t *testing.T) {
	for _, rows := range []int{exactPkFilterThreshold + 1, 8193} {
		t.Run(fmt.Sprint(rows), func(t *testing.T) {
			sqlproc := setupVarcharKeyFilter(t, rows, false)
			runGetBloomFilter(t, sqlproc)

			require.Empty(t, sqlproc.ExactPkFilter)
			require.NotEmpty(t, sqlproc.IvfMembershipFilter)
			f, err := docfilter.New(sqlproc.IvfMembershipFilter)
			require.NoError(t, err)
			require.False(t, f.Exact())
			require.True(t, f.Test([]byte(fmt.Sprintf("key-%06d", rows))), "last chunk must participate")
			f.Free()
		})
	}
}

// Small key set -> emits an exact "pk IN (...)" SQL filter instead.
func TestGetBloomFilter_ExactPk(t *testing.T) {
	sqlproc := setupKeyFilter(t, 5)
	runGetBloomFilter(t, sqlproc)

	require.NotEmpty(t, sqlproc.ExactPkFilter)
	require.Empty(t, sqlproc.IvfMembershipFilter)
}
