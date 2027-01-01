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

package frontend

import (
	"context"
	"fmt"
	"strings"

	"github.com/matrixorigin/matrixone/pkg/common/moerr"
	"github.com/matrixorigin/matrixone/pkg/sql/compile"
	"github.com/matrixorigin/matrixone/pkg/vm/process"
)

type catalogLockBackgroundExec interface {
	execWithProcessHook(context.Context, string, backExecProcessHook) error
}

// The hook runs inside the background executor's active transaction. All
// subsequent role and grant lookups must use that same executor until commit.
func lockRoleGrantGraphInBackground(ctx context.Context, bh BackgroundExec) error {
	locker, ok := bh.(catalogLockBackgroundExec)
	if !ok {
		return moerr.NewInternalError(ctx, "role grant graph requires a native background executor")
	}
	return locker.execWithProcessHook(ctx, "select 1", func(ctx context.Context, proc *process.Process) error {
		if proc == nil || proc.GetSessionInfo() == nil {
			return moerr.NewInternalError(ctx, "role grant graph background process is unavailable")
		}
		return compile.LockRoleGrantGraph(ctx, proc.GetSessionInfo().StorageEngine, proc)
	})
}

// Only a complete index can rule out candidates. A hit must still go through
// the normal database, scope and privilege checks in the same transaction.
type databaseRoleIndex struct {
	edges      map[int64][]int64
	candidates map[int64]bool
}

const databaseRoleIndexLimit = 4096

func loadDatabaseRoleIndex(ctx context.Context, bh BackgroundExec, priv *privilege) (*databaseRoleIndex, error) {
	if priv.objType != objectTypeDatabase || priv.needMatchedRole || priv.writeDatabaseAndTableDirectly || len(priv.entries) == 0 {
		return nil, nil
	}
	ids := make([]string, 0, len(priv.entries))
	for _, e := range priv.entries {
		if e.privilegeEntryTyp != privilegeEntryTypeGeneral || e.objType != objectTypeDatabase {
			return nil, nil
		}
		ids = append(ids, fmt.Sprintf("%d", e.privilegeId))
	}
	// UNION ALL avoids multiplying edges by grants. A NULL grantee identifies
	// a possible privilege holder, not an inheritance edge.
	query := fmt.Sprintf(`select grantee_id, granted_id from mo_catalog.mo_role_grant
		union all select null, role_id from mo_catalog.mo_role_privs
		where obj_type = 'database' and privilege_id in (%s)
		limit %d`, strings.Join(ids, ","), databaseRoleIndexLimit+1)
	bh.ClearExecResultSet()
	if err := bh.Exec(ctx, query); err != nil {
		return nil, err
	}
	rows, err := getResultSet(ctx, bh)
	if err != nil {
		return nil, err
	}
	var total uint64
	for _, r := range rows {
		total += r.GetRowCount()
		if total > databaseRoleIndexLimit {
			return nil, nil
		}
	}
	if total == 0 {
		return nil, nil
	}
	idx := &databaseRoleIndex{edges: make(map[int64][]int64), candidates: make(map[int64]bool)}
	for _, r := range rows {
		for i := uint64(0); i < r.GetRowCount(); i++ {
			child, err := r.GetInt64(ctx, i, 1)
			if err != nil {
				return nil, err
			}
			holder, err := r.ColumnIsNull(ctx, i, 0)
			if err != nil {
				return nil, err
			}
			if holder {
				idx.candidates[child] = true
				continue
			}
			parent, err := r.GetInt64(ctx, i, 0)
			if err != nil {
				return nil, err
			}
			idx.edges[parent] = append(idx.edges[parent], child)
		}
	}
	return idx, ctx.Err()
}

func (idx *databaseRoleIndex) grants(ctx context.Context, bh BackgroundExec, parent int64) ([]int64, error) {
	if idx != nil {
		return idx.edges[parent], nil
	}
	bh.ClearExecResultSet()
	if err := bh.Exec(ctx, getSqlForInheritedRoleIdOfRoleId(parent)); err != nil {
		return nil, err
	}
	rows, err := getResultSet(ctx, bh)
	if err != nil {
		return nil, err
	}
	var children []int64
	for _, r := range rows {
		for i := uint64(0); i < r.GetRowCount(); i++ {
			id, err := r.GetInt64(ctx, i, 0)
			if err != nil {
				return nil, err
			}
			children = append(children, id)
		}
	}
	return children, nil
}
