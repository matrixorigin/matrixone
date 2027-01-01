// Copyright 2026 Matrix Origin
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

package v4_0_10

import (
	"context"

	"github.com/matrixorigin/matrixone/pkg/bootstrap/versions"
	"github.com/matrixorigin/matrixone/pkg/catalog"
	"github.com/matrixorigin/matrixone/pkg/common/moerr"
	"github.com/matrixorigin/matrixone/pkg/defines"
	"github.com/matrixorigin/matrixone/pkg/util/executor"
	"github.com/matrixorigin/matrixone/pkg/util/sysview"
)

type versionHandle struct{}

var Handler = &versionHandle{}

func (*versionHandle) Metadata() versions.Version {
	return versions.Version{
		Version:                 "4.0.10",
		MinUpgradeVersion:       "4.0.9",
		UpgradeCluster:          versions.No,
		UpgradeTenant:           versions.Yes,
		VersionOffset:           5,
		RequiredProtocolVersion: defines.MORPCVersion126,
		// The new objects are mo_hive_catalogs and views of information_schema.
		// Only statements of the account itself use them.
		TenantUpgradeOnline: true,
	}
}

func (*versionHandle) Prepare(_ context.Context, txn executor.TxnExecutor, _ bool) error {
	txn.Use(catalog.MO_CATALOG)
	return nil
}

func (*versionHandle) HandleClusterUpgrade(context.Context, executor.TxnExecutor) error { return nil }

func (*versionHandle) HandleTenantUpgrade(_ context.Context, tenantID int32, txn executor.TxnExecutor) error {
	hiveCatalogs := versions.UpgradeEntry{
		Schema:    catalog.MO_CATALOG,
		TableName: catalog.HiveCatalogs,
		UpgType:   versions.CREATE_NEW_TABLE,
		UpgSql:    catalog.HiveCatalogsDDL,
		CheckFunc: func(txn executor.TxnExecutor, accountID uint32) (bool, error) {
			return versions.CheckTableDefinition(txn, accountID, catalog.MO_CATALOG, catalog.HiveCatalogs)
		},
	}
	for _, entry := range [...]versions.UpgradeEntry{
		hiveCatalogs,
		versions.InformationSchemaViewUpgradeEntry("STATISTICS", sysview.InformationSchemaStatisticsIndexOrderDDL, defines.MORPCVersion126),
		versions.InformationSchemaViewUpgradeEntry("PROCESSLIST", sysview.InformationSchemaProcesslistWithIDDDL, defines.MORPCVersion126),
		versions.InformationSchemaViewUpgradeEntry("COLUMNS", sysview.InformationSchemaColumnsDDL, defines.MORPCVersion126),
		versions.InformationSchemaViewUpgradeEntry("TABLES", sysview.InformationSchemaTablesCurrentDDL, defines.MORPCVersion126),
	} {
		if err := entry.Upgrade(txn, uint32(tenantID)); err != nil {
			return err
		}
	}
	return nil
}

func (*versionHandle) HandleCreateFrameworkDeps(executor.TxnExecutor) error {
	return moerr.NewInternalErrorNoCtx("only v1.2.0 can initialize the upgrade framework")
}
