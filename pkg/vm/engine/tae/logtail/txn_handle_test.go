// Copyright 2024 Matrix Origin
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

package logtail

import (
	"testing"

	"github.com/stretchr/testify/require"

	catalogpkg "github.com/matrixorigin/matrixone/pkg/catalog"
	"github.com/matrixorigin/matrixone/pkg/common/mpool"
	"github.com/matrixorigin/matrixone/pkg/container/batch"
	"github.com/matrixorigin/matrixone/pkg/container/types"
	"github.com/matrixorigin/matrixone/pkg/container/vector"
	"github.com/matrixorigin/matrixone/pkg/pb/api"
)

func TestAnnotateLazyCatalogEntryAccountSummaryUsesEntryAccountNotCurrentAccount(t *testing.T) {
	bat := batch.NewBatchWithDeletes(1)
	mp := mpool.MustNewZero()
	v := vector.NewVec(types.T_uint32.ToType(), mp)
	t.Cleanup(func() { v.Free(mp) })
	require.NoError(t, vector.AppendFixed(v, uint32(10001), false, mp))
	bat.AddVector(v)

	entry := api.Entry{
		EntryType:  api.Entry_Insert,
		Attrs:      []string{catalogpkg.SystemDBAttr_AccID},
		TableId:    catalogpkg.MO_DATABASE_ID,
		DatabaseId: catalogpkg.MO_CATALOG_ID,
	}

	builder := &TxnLogtailRespBuilder{currentAccID: 0}
	require.NotPanics(t, func() {
		builder.annotateLazyCatalogEntryAccountSummary(&entry, bat)
	})

	accountID, ok := catalogpkg.LazyCatalogEntryAccountSummary(entry)
	require.True(t, ok)
	require.Equal(t, uint32(10001), accountID)
}

func TestCatalogDeleteSummaryNeedsValidAccountOnEveryRow(t *testing.T) {
	mp := mpool.MustNewZero()
	p := types.NewPacker()
	defer p.Close()
	builder := &TxnLogtailRespBuilder{}
	for _, tc := range []struct {
		name    string
		last    uint32
		invalid bool
	}{
		{"same", 10001, false}, {"mixed", 10002, false}, {"invalid", 0, true},
	} {
		t.Run(tc.name, func(t *testing.T) {
			bat := batch.NewBatchWithDeletes(1)
			v := vector.NewVec(types.T_varchar.ToType(), mp)
			defer v.Free(mp)
			for _, id := range []uint32{10001, tc.last} {
				p.Reset()
				if !tc.invalid || id != tc.last {
					p.EncodeUint32(id)
				}
				p.EncodeStringType([]byte("db"))
				require.NoError(t, vector.AppendBytes(v, p.GetBuf(), false, mp))
			}
			bat.AddVector(v)
			entry := api.Entry{
				EntryType: api.Entry_Delete, TableId: catalogpkg.MO_DATABASE_ID,
				Attrs: []string{catalogpkg.CPrimaryKeyColName},
			}
			builder.annotateLazyCatalogEntryAccountSummary(&entry, bat)
			id, ok := catalogpkg.LazyCatalogEntryAccountSummary(entry)
			require.Equal(t, tc.last == 10001, ok)
			if ok {
				require.Equal(t, uint32(10001), id)
			}
		})
	}
}
