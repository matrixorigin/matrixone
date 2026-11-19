// Copyright 2021 Matrix Origin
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

package txnimpl

import (
	"bytes"
	"testing"

	"github.com/matrixorigin/matrixone/pkg/container/batch"
	"github.com/matrixorigin/matrixone/pkg/container/types"
	"github.com/matrixorigin/matrixone/pkg/pb/api"
	"github.com/matrixorigin/matrixone/pkg/vm/engine/tae/catalog"
	"github.com/matrixorigin/matrixone/pkg/vm/engine/tae/common"
	"github.com/matrixorigin/matrixone/pkg/vm/engine/tae/testutils"
	"github.com/matrixorigin/matrixone/pkg/vm/engine/tae/txn/txnbase"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
)

func TestAppendCmd_MarshalUnmarshal_RoundTrip(t *testing.T) {
	bat := batch.NewBatchWithDeletes(0)
	defer bat.Close()

	cmd := NewEmptyAppendCmd()
	cmd.Data = bat
	cmd.Ts = types.BuildTS(1, 1)

	buf, err := cmd.MarshalBinary()
	require.NoError(t, err)
	require.NotNil(t, buf)

	// Use BuildCommandFrom which handles the header
	cmdInterface, err := txnbase.BuildCommandFrom(buf)
	require.NoError(t, err)
	cmd2, ok := cmdInterface.(*AppendCmd)
	require.True(t, ok)
	assert.Equal(t, cmd.Ts, cmd2.Ts)
}

// A command whose batch is damaged keeps the part that could be read.
func TestAppendCmdDamagedBatch(t *testing.T) {
	cmd := NewEmptyAppendCmd()
	schema := catalog.MockSchema(2, 0)
	cmd.Data = testutils.MockSchemaBatch(schema, 10)
	defer cmd.Data.Close()
	cmd.Attrs = schema.Attrs()
	var batchSize bytes.Buffer
	_, err := cmd.Data.WriteWAL(&batchSize, cmd.Attrs, common.DefaultAllocator)
	require.NoError(t, err)
	buf, err := cmd.MarshalBinary()
	require.NoError(t, err)

	body := buf[4:] // without the IO entry header
	var read AppendCmd
	read.BaseCustomizedCmd = txnbase.NewBaseCustomizedCmd(0, &read)
	n, err := read.ReadFrom(bytes.NewReader(body))
	require.NoError(t, err)
	require.Equal(t, int64(len(body)), n)
	require.Equal(t, cmd.Attrs, read.Attrs)
	require.True(t, cmd.Data.Equals(read.Data))

	var damaged AppendCmd
	damaged.BaseCustomizedCmd = txnbase.NewBaseCustomizedCmd(0, &damaged)
	for size := 8; size < 8+batchSize.Len(); size += 7 {
		require.NotPanics(t, func() { _, _ = damaged.ReadFrom(bytes.NewReader(body[:size])) }, "%d bytes", size)
		require.NotNil(t, damaged.Data)
		require.LessOrEqual(t, len(damaged.Data.Vecs), len(cmd.Attrs))
		damaged.Data.Close()
	}
}

func TestLegacyRenameAppendRequiresExactLayout(t *testing.T) {
	previous := catalog.NewEmptySchema("legacy_rename")
	typ := types.T_int32.ToType()
	require.NoError(t, previous.AppendPKCol("c", typ, 0))
	require.NoError(t, previous.AppendCol("d", typ))
	require.NoError(t, previous.Finalize(false))
	current := previous.Clone()
	require.NoError(t, current.ApplyAlterTable(api.NewRenameColumnReq(0, 0, "c", "new_key", 0)))

	attrs := previous.AllNames()
	require.True(t, isLegacyRenameAppend(attrs, previous, current))
	require.False(t, isLegacyRenameAppend(current.AllNames(), previous, current))
	require.False(t, isLegacyRenameAppend(attrs[:len(attrs)-1], previous, current))
	wrongNames := previous.AllNames()
	wrongNames[0] = "unknown"
	require.False(t, isLegacyRenameAppend(wrongNames, previous, current))
	wrongNames[0], wrongNames[1] = attrs[1], attrs[0]
	require.False(t, isLegacyRenameAppend(wrongNames, previous, current))

	changedType := current.Clone()
	changedType.ColDefs[0].Type = types.T_int64.ToType()
	require.False(t, isLegacyRenameAppend(attrs, previous, changedType))
	changedSeq := current.Clone()
	changedSeq.ColDefs[0], changedSeq.ColDefs[1] = changedSeq.ColDefs[1], changedSeq.ColDefs[0]
	require.False(t, isLegacyRenameAppend(attrs, previous, changedSeq))
}
