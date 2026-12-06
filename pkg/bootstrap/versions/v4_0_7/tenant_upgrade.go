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

package v4_0_7

import (
	"context"
	"fmt"
	"time"

	"github.com/matrixorigin/matrixone/pkg/bootstrap/versions"
	"github.com/matrixorigin/matrixone/pkg/bootstrap/versions/v4_0_6"
	"github.com/matrixorigin/matrixone/pkg/util/executor"
	"go.uber.org/zap"
)

// TenantUpgradeRunner owns the transaction. false means another worker already
// completed this account. A successful return makes the next scan cursor usable.
type TenantUpgradeRunner func(operation string, limit uint64, adjustable bool, work func(executor.TxnExecutor) error) (bool, error)

// UpgradeTenant runs the same bounded sequence for background, manual and login
// upgrades. Supplied transactions retain atomicity; service-owned transactions
// commit each operation. No durable progress exists beyond the account version.
func (v *versionHandle) UpgradeTenant(ctx context.Context, accountID int32, objectLimit uint64, run TenantUpgradeRunner) (bool, error) {
	// The legacy entries already log their durations. Time the paged runner at
	// its transaction boundary too, but emit only slow or failed operations so
	// ordinary tenant logins do not produce one log line per page.
	timedRun := run
	run = func(operation string, limit uint64, adjustable bool, work func(executor.TxnExecutor) error) (bool, error) {
		cn := ""
		start := time.Now()
		active, err := timedRun(operation, limit, adjustable, func(tx executor.TxnExecutor) error {
			cn = tx.Txn().TxnOptions().CN
			return work(tx)
		})
		duration := time.Since(start)
		if err == nil && duration < time.Second {
			return active, nil
		}
		fields := []zap.Field{
			zap.String("version", v.Metadata().Version),
			zap.Int32("tenantId", accountID),
			zap.String("operation", operation),
			zap.Uint64("objectLimit", limit),
			zap.Bool("adjustable", adjustable),
			zap.Bool("active", active),
			zap.Duration("duration", duration),
		}
		logger := versions.StrictServiceLogger(cn)
		if err != nil {
			logger.Error("tenant upgrade operation failed", append(fields, zap.Error(err))...)
			return active, err
		}
		logger.Info("slow tenant upgrade operation", fields...)
		return active, nil
	}

	for index := 0; index < v.TenantUpgradeEntryCount(); index++ {
		var cursor TenantPageCursor
		for {
			if err := ctx.Err(); err != nil {
				return false, err
			}
			next := cursor
			var more bool
			active, err := run(fmt.Sprintf("entry %d", index), objectLimit, true, func(tx executor.TxnExecutor) error {
				var err error
				more, err = v.UpgradeTenantEntryPage(ctx, accountID, index, tx, objectLimit, &next)
				return err
			})
			if err != nil || !active {
				return false, err
			}
			cursor = next
			if !more {
				break
			}
		}
	}
	var after CatalogTableKey
	for {
		if err := ctx.Err(); err != nil {
			return false, err
		}
		var tables []CatalogTableKey
		active, err := run("enumerating foreign-key tables", versions.CatalogUpgradePageBytes, false, func(tx executor.TxnExecutor) error {
			var err error
			tables, err = v.ListForeignKeyTables(tx, accountID, after, versions.CatalogUpgradePageBytes)
			return err
		})
		if err != nil || !active {
			return false, err
		}
		for _, table := range tables {
			if err := ctx.Err(); err != nil {
				return false, err
			}
			active, err = run("foreign-key table "+table.Database+"."+table.Table, objectLimit, true, func(tx executor.TxnExecutor) error {
				return v.UpgradeForeignKeyTable(ctx, accountID, tx, table, objectLimit)
			})
			if err != nil || !active {
				return false, err
			}
			after = table
		}
		if len(tables) < CatalogDataPageSize {
			break
		}
	}
	var afterIndex IndexMetadataKey
	for {
		if err := ctx.Err(); err != nil {
			return false, err
		}
		var tables []IndexMetadataKey
		active, err := run("enumerating index metadata tables", versions.CatalogUpgradePageBytes, false, func(tx executor.TxnExecutor) error {
			var err error
			tables, err = v.ListIndexMetadataTables(tx, uint32(accountID), afterIndex, versions.CatalogUpgradePageBytes)
			return err
		})
		if err != nil || !active {
			return false, err
		}
		for _, table := range tables {
			if err := ctx.Err(); err != nil {
				return false, err
			}
			active, err = run("index metadata table "+table[0]+"."+table[1], objectLimit, true, func(tx executor.TxnExecutor) error {
				return v.UpgradeIndexMetadataTable(ctx, accountID, limitedCatalogTxn{TxnExecutor: tx, limit: objectLimit}, table)
			})
			if err != nil || !active {
				return false, err
			}
			afterIndex = table
		}
		if len(tables) < CatalogDataPageSize {
			break
		}
	}
	var scan v4_0_6.OrphanPrivilegeScan
	for {
		if err := ctx.Err(); err != nil {
			return false, err
		}
		var next v4_0_6.OrphanPrivilegeScan
		var done bool
		active, err := run("reconciling orphan object privileges", versions.CatalogUpgradePageBytes, false, func(tx executor.TxnExecutor) error {
			var err error
			next, done, err = v4_0_6.MaintainOrphanObjectPrivilegesPage(
				limitedCatalogTxn{TxnExecutor: tx, limit: versions.CatalogUpgradePageBytes}, uint32(accountID), scan)
			return err
		})
		if err != nil || !active {
			return false, err
		}
		scan = next
		if done {
			break
		}
	}
	return true, nil
}
