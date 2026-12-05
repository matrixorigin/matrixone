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

package cdc

import (
	"context"

	"github.com/matrixorigin/matrixone/pkg/catalog"
	"github.com/matrixorigin/matrixone/pkg/common/moerr"
	"github.com/matrixorigin/matrixone/pkg/util/executor"
)

// ValidateTaskCreationCatalog checks the actual catalog inside the same
// transaction that writes the CDC task, since the protocol version may
// advance before the catalog upgrade commits.
func ValidateTaskCreationCatalog(ctx context.Context, tx executor.TxnExecutor) error {
	result, err := tx.Exec("SELECT pending_source_table_id, target_identity FROM mo_catalog.mo_cdc_watermark LIMIT 0", executor.StatementOption{})
	if err != nil {
		return moerr.NewNotSupportedf(ctx, "CDC target identity catalog columns are not available: %v", err)
	}
	defer result.Close()
	for _, rows := range result.Batches {
		if rows.RowCount() != 0 {
			return moerr.NewInternalError(ctx, "CDC target identity catalog probe unexpectedly returned a row")
		}
	}
	return nil
}

// EncodeTaskPassword reads the system data key in the task transaction.
func EncodeTaskPassword(ctx context.Context, tx executor.TxnExecutor, password, keyEncryptionKey string) (string, error) {
	result, err := tx.Exec(CDCSQLBuilder.GetDataKeySQL(uint64(catalog.System_Account), InitKeyId), executor.StatementOption{})
	if err != nil {
		return "", err
	}
	defer result.Close()
	for _, rows := range result.Batches {
		if rows.RowCount() == 0 {
			continue
		}
		key, err := AesCFBDecodeWithKey(ctx, rows.Vecs[0].GetStringAt(0), []byte(keyEncryptionKey))
		if err != nil {
			return "", err
		}
		return AesCFBEncodeWithKey([]byte(password), []byte(key))
	}
	return "", moerr.NewInternalError(ctx, "no data key")
}
