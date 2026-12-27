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

package compile

import (
	"context"
	"fmt"
	"strconv"
	"strings"

	"github.com/matrixorigin/matrixone/pkg/common/sqlquote"
	"github.com/matrixorigin/matrixone/pkg/container/types"
	"github.com/matrixorigin/matrixone/pkg/container/vector"
	"github.com/matrixorigin/matrixone/pkg/incrservice"
	indexplugin "github.com/matrixorigin/matrixone/pkg/indexplugin"
	"github.com/matrixorigin/matrixone/pkg/pb/plan"
	"github.com/matrixorigin/matrixone/pkg/util/executor"
	"github.com/matrixorigin/matrixone/pkg/vm/engine"
)

// A non-empty result certifies every inserted and deleted signed integer key
// in (from, to]. An engine that cannot prove coverage returns no keys.
type alterCopyKeyProvider interface {
	AlterCopyChangedKeys(ctx context.Context, from, to types.TS) ([]int64, error)
}

func alterCopyRefreshColumns(q *plan.AlterTable, source *plan.TableDef) (string, []string) {
	if !addColumnsOnlyCopyPlan(q, source) || len(source.Pkey.GetNames()) != 1 {
		return "", nil
	}
	for _, idx := range source.Indexes {
		async, err := indexplugin.IsAsync(idx.IndexAlgo, idx.IndexAlgoParams)
		if err != nil || async || idx.Unique || !idx.TableExist {
			return "", nil
		}
	}
	// addColumnsOnlyCopyPlan proves each ADD position and retained column.
	for _, action := range q.Actions {
		added := q.CopyTableDef.Cols[action.GetAddColumn().Pos]
		if added.OnUpdate != nil {
			return "", nil
		}
		if expr := added.Default.GetExpr(); expr != nil && expr.GetLit() == nil {
			return "", nil
		}
	}
	pk := source.Pkey.Names[0]
	var assignments []string
	found := false
	for _, col := range source.Cols {
		if col.OnUpdate != nil {
			return "", nil
		}
		if col.Hidden {
			continue
		}
		if col.Name == pk {
			found = types.T(col.Typ.Id).IsSignedInt()
			continue
		}
		if col.Typ.AutoIncr {
			return "", nil
		}
		name := sqlquote.Ident(col.Name)
		assignments = append(assignments, "dst."+name+"=src."+name)
	}
	if !found || len(assignments) == 0 {
		return "", nil
	}
	return sqlquote.Ident(pk), assignments
}

// Only refresh updates with unchanged key membership. A missing source or
// replica key requires the ordinary rebuild. No fallback is allowed once the
// private UPDATE has begun.
func (c *Compile) refreshAlterCopyUpdates(q *plan.AlterTable, source, replica engine.Relation, from, to types.TS) (bool, error) {
	provider, ok := source.(alterCopyKeyProvider)
	if !ok || q.TableDef.GetVersion() != source.GetTableDef(c.proc.Ctx).GetVersion() {
		return false, nil
	}
	ctx := c.proc.Ctx
	pk, assignments := alterCopyRefreshColumns(q, source.GetTableDef(ctx))
	if pk == "" || !scopedAlterCopyDefinition(replica.GetTableDef(ctx)) {
		return false, nil
	}
	keys, err := provider.AlterCopyChangedKeys(ctx, from, to)
	if err != nil || len(keys) == 0 {
		return false, err
	}
	values := make([]string, len(keys))
	for i, key := range keys {
		values[i] = strconv.FormatInt(key, 10)
	}
	filter := pk + " in (" + strings.Join(values, ",") + ")"
	src := sqlquote.QualifiedIdent(q.Database, q.TableDef.Name)
	dst := sqlquote.QualifiedIdent(q.Database, q.CopyTableDef.Name)
	opt := executor.StatementOption{}.WithDisableLock()
	countMatches := func(sql string, expected int64) (bool, error) {
		res, err := c.runSqlWithResultAndOptions(sql, NoAccountId, opt)
		if err != nil {
			res.Close()
			return false, err
		}
		defer res.Close()
		var count int64
		res.ReadRows(func(rows int, cols []*vector.Vector) bool {
			if rows > 0 {
				count = executor.GetFixedRows[int64](cols[0])[0]
			}
			return false
		})
		return count == expected, nil
	}
	for _, table := range []string{src, dst} {
		if len(keys) == 1 {
			if ok, err := countMatches("select count(*) from "+table+" where "+filter, 1); err != nil || !ok {
				return false, err
			}
			continue
		}
		// Private multi-key scans can repeat a row. A total count alone
		// could then mask a concurrent INSERT missing from the replica.
		sql := fmt.Sprintf("select cast(%s as bigint) from %s where %s limit %d", pk, table, filter, len(keys)+1)
		res, err := c.runSqlWithResultAndOptions(sql, NoAccountId, opt)
		if err != nil {
			res.Close()
			return false, err
		}
		matched := alterCopyExactKeys(res, keys)
		res.Close()
		if !matched {
			return false, nil
		}
	}
	// PK membership is unchanged, but the source may have reserved more
	// auto-increment values since preparation. Never reset the same private
	// epoch twice. Rebuild if the prepared offset no longer covers the source.
	if len(incrservice.GetUserAutoColumnFromDef(q.TableDef)) > 0 {
		sql := fmt.Sprintf("select count(*) from mo_catalog.mo_increment_columns s "+
			"join mo_catalog.mo_increment_columns d on s.col_name=d.col_name "+
			"where s.table_id=%d and d.table_id=%d and s.offset<=d.offset",
			source.GetTableID(ctx), replica.GetTableID(ctx))
		if ok, err := countMatches(sql, 1); err != nil || !ok {
			return false, err
		}
	}
	// The population's SkipIndexesCopy applies only to the initial clone.
	// Let ordinary UPDATE planning maintain the private secondary indexes.
	sql := fmt.Sprintf("update %s as dst join %s as src on dst.%s=src.%s set %s where dst.%s and src.%s",
		dst, src, pk, pk, strings.Join(assignments, ","), filter, filter)
	return true, c.runSqlWithOptions(sql, opt)
}

func alterCopyExactKeys(res executor.Result, keys []int64) bool {
	pending := make(map[int64]struct{}, len(keys))
	for _, k := range keys {
		pending[k] = struct{}{}
	}
	valid := true
	res.ReadRows(func(rows int, cols []*vector.Vector) bool {
		for i := 0; i < rows; i++ {
			if cols[0].IsNull(uint64(i)) {
				valid = false
				return false
			}
			key := vector.GetFixedAtNoTypeCheck[int64](cols[0], i)
			if _, ok := pending[key]; !ok {
				valid = false
				return false
			}
			delete(pending, key)
		}
		return true
	})
	return valid && len(pending) == 0
}
