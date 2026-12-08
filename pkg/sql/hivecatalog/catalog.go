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

package hivecatalog

import (
	"context"
	"fmt"

	"github.com/matrixorigin/matrixone/pkg/common/moerr"
	moruntime "github.com/matrixorigin/matrixone/pkg/common/runtime"
	"github.com/matrixorigin/matrixone/pkg/common/sqlquote"
	"github.com/matrixorigin/matrixone/pkg/container/vector"
	"github.com/matrixorigin/matrixone/pkg/defines"
	"github.com/matrixorigin/matrixone/pkg/util/executor"
	"github.com/matrixorigin/matrixone/pkg/vm/process"
)

type Catalog struct {
	ID              uint64
	Endpoint, Stage string
}

// Resolve reads the tenant's catalog row in the caller's transaction. A new
// catalog with the same name receives a new ID, so existing aliases fail closed.
func Resolve(ctx context.Context, proc *process.Process, name string) (Catalog, error) {
	tenant, err := defines.GetAccountId(ctx)
	if err != nil {
		return Catalog{}, err
	}
	v, ok := moruntime.ServiceRuntime(proc.GetService()).GetGlobalVariables(moruntime.InternalSQLExecutor)
	if !ok {
		return Catalog{}, moerr.NewInternalError(ctx, "Hive catalog requires internal SQL executor")
	}
	sql := fmt.Sprintf("select catalog_id,metastore_uri,storage_stage from mo_catalog.mo_hive_catalogs where name=%s", sqlquote.String(name))
	res, err := v.(executor.SQLExecutor).Exec(ctx, sql, executor.Options{}.WithAccountID(tenant).WithTxn(proc.GetTxnOperator()).WithDisableIncrStatement())
	if err != nil {
		return Catalog{}, err
	}
	defer res.Close()
	for _, b := range res.Batches {
		if b != nil && b.RowCount() > 0 {
			return Catalog{ID: vector.GetFixedAtWithTypeCheck[uint64](b.Vecs[0], 0), Endpoint: string(b.Vecs[1].GetBytesAt(0)), Stage: string(b.Vecs[2].GetBytesAt(0))}, nil
		}
	}
	return Catalog{}, moerr.NewInvalidInputf(ctx, "Hive catalog %q does not exist", name)
}
