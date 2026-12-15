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

package v4_0_9

import (
	"context"

	"github.com/matrixorigin/matrixone/pkg/bootstrap/versions"
	"github.com/matrixorigin/matrixone/pkg/bootstrap/versions/v4_0_7"
	"github.com/matrixorigin/matrixone/pkg/bootstrap/versions/v4_0_8"
	"github.com/matrixorigin/matrixone/pkg/defines"
	"github.com/matrixorigin/matrixone/pkg/util/executor"
	"github.com/matrixorigin/matrixone/pkg/util/sysview"
)

var Handler = &versionHandle{}

type versionHandle struct{}

func (*versionHandle) Metadata() versions.Version {
	return versions.Version{
		Version:                 "4.0.9",
		MinUpgradeVersion:       "4.0.8",
		UpgradeCluster:          versions.Yes,
		UpgradeTenant:           versions.Yes,
		VersionOffset:           1,
		RequiredProtocolVersion: defines.MORPCVersion126,
	}
}

func (*versionHandle) Prepare(ctx context.Context, txn executor.TxnExecutor, final bool) error {
	return v4_0_8.Handler.Prepare(ctx, txn, final)
}

func (*versionHandle) HandleClusterUpgrade(ctx context.Context, txn executor.TxnExecutor) error {
	// A ready 4.0.8/1 cluster can lack the metric tables installed by 4.0.8/2.
	if err := v4_0_8.Handler.HandleClusterUpgrade(ctx, txn); err != nil {
		return err
	}
	return v4_0_7.EnsureBranchRestoreOrigin(txn)
}

func (*versionHandle) HandleTenantUpgrade(_ context.Context, tenantID int32, txn executor.TxnExecutor) error {
	accountID := uint32(tenantID)
	// Ready main catalogs before this upgrade can still have the old COLUMNS
	// and TABLES definitions. PG_PROPERTY_DATA_TYPES depends on COLUMNS.
	columns := versions.InformationSchemaColumnsUpgradeEntry()
	columns.RequiredProtocolVersion = defines.MORPCVersion118
	tables := versions.InformationSchemaTablesUpgradeEntry()
	// Catalogs already at 4.0.7 or 4.0.8 may have skipped the admission-token migration.
	for _, entry := range []versions.UpgradeEntry{columns, tables, v4_0_7.IcebergPublishAdmissionTokenUpgradeEntry()} {
		if err := entry.Upgrade(txn, accountID); err != nil {
			return err
		}
	}
	for _, view := range sysview.PropertyGraphViews {
		entry := versions.InformationSchemaViewUpgradeEntry(view.Name, view.DDL, defines.MORPCVersion41)
		if err := entry.Upgrade(txn, accountID); err != nil {
			return err
		}
	}
	return nil
}

func (*versionHandle) HandleCreateFrameworkDeps(txn executor.TxnExecutor) error {
	return v4_0_8.Handler.HandleCreateFrameworkDeps(txn)
}
