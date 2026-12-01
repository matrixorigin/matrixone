// Copyright 2022 Matrix Origin
//
// Licensed under the Apache License, Version 2.0 (the "License");
// you may not use this file except in compliance with the License.
// You may obtain a copy of the License at
//
//	http://www.apache.org/licenses/LICENSE-2.0
//
// Unless required by applicable law or agreed to in writing, software
// distributed under the License is distributed on an "AS IS" BASIS,
// WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
// See the License for the specific language governing permissions and
// limitations under the License.

package table_function

import (
	"context"
	"fmt"
	"testing"

	"github.com/matrixorigin/matrixone/pkg/common/pubsub"
	"github.com/matrixorigin/matrixone/pkg/container/types"
	"github.com/matrixorigin/matrixone/pkg/container/vector"
	plan2 "github.com/matrixorigin/matrixone/pkg/sql/plan"
	"github.com/matrixorigin/matrixone/pkg/testutil"
	"github.com/stretchr/testify/require"
)

type testQueryPublicationMetadataCursor struct {
	pages  [][]pubsub.QueryPublicationMetadata
	closes int
}

func (c *testQueryPublicationMetadataCursor) Next(context.Context) ([]pubsub.QueryPublicationMetadata, error) {
	if len(c.pages) == 0 {
		return nil, nil
	}
	page := c.pages[0]
	c.pages = c.pages[1:]
	return page, nil
}

func (c *testQueryPublicationMetadataCursor) Close() { c.closes++ }

func TestQueryPublicationMetadataStreamsColumnPage(t *testing.T) {
	proc := testutil.NewProcess(t)
	tf := &TableFunction{FuncName: plan2.QueryPublicationColumnsFunction, Attrs: []string{"col_name", "ord"}}
	tf.ctr.retSchema = []types.Type{types.T_varchar.ToType(), types.T_int32.ToType()}

	cols := make([]pubsub.QueryPublicationColumn, 1025)
	for i := range cols {
		cols[i].Name = fmt.Sprintf("col%d", i)
	}
	cursor := &testQueryPublicationMetadataCursor{
		pages: [][]pubsub.QueryPublicationMetadata{
			{{Name: "first", Columns: cols}},
			{{Name: "second", Columns: []pubsub.QueryPublicationColumn{{Name: "other"}}}},
		},
	}
	state := &queryPublicationMetadataState{cursor: cursor}
	defer state.free(tf, proc, false, nil)
	out, err := state.call(tf, proc)
	require.NoError(t, err)
	require.Equal(t, 1024, out.Batch.RowCount())
	require.Equal(t, "col0", out.Batch.Vecs[0].GetStringAt(0))
	require.Equal(t, int32(1024), vector.GetFixedAtNoTypeCheck[int32](out.Batch.Vecs[1], 1023))
	require.Zero(t, cursor.closes)

	out, err = state.call(tf, proc)
	require.NoError(t, err)
	require.Equal(t, 2, out.Batch.RowCount())
	require.Equal(t, "col1024", out.Batch.Vecs[0].GetStringAt(0))
	require.Equal(t, "other", out.Batch.Vecs[0].GetStringAt(1))
	require.Equal(t, int32(1), vector.GetFixedAtNoTypeCheck[int32](out.Batch.Vecs[1], 1))
	require.Equal(t, 1, cursor.closes)
	state.reset(tf, proc)
	require.Equal(t, 1, cursor.closes)
	require.Zero(t, state.batch.RowCount())
}

func TestQueryPublicationMetadataResetClosesPartialReader(t *testing.T) {
	proc := testutil.NewProcess(t)
	cursor := &testQueryPublicationMetadataCursor{}
	state := &queryPublicationMetadataState{cursor: cursor}
	state.reset(nil, proc)
	state.free(nil, proc, false, nil)
	require.Equal(t, 1, cursor.closes)
}

type queryPublicationBrokenMetadataCursor struct {
	testQueryPublicationMetadataCursor
}

func (*queryPublicationBrokenMetadataCursor) Next(context.Context) ([]pubsub.QueryPublicationMetadata, error) {
	return nil, fmt.Errorf("catalog read interrupted")
}

func TestQueryPublicationMetadataErrorClosesCursor(t *testing.T) {
	proc := testutil.NewProcess(t)
	tf := &TableFunction{FuncName: plan2.QueryPublicationTablesFunction, Attrs: []string{"sub_db"}}
	tf.ctr.retSchema = []types.Type{types.T_varchar.ToType()}
	cursor := &queryPublicationBrokenMetadataCursor{}
	state := &queryPublicationMetadataState{cursor: cursor}
	_, err := state.call(tf, proc)
	require.ErrorContains(t, err, "catalog read interrupted")
	require.Equal(t, 1, cursor.closes)
	state.free(tf, proc, true, err)
	require.Equal(t, 1, cursor.closes)
}
