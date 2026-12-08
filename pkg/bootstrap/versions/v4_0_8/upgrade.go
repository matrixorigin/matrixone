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

package v4_0_8

import (
	"context"
	"strings"

	"github.com/matrixorigin/matrixone/pkg/bootstrap/versions"
	"github.com/matrixorigin/matrixone/pkg/catalog"
	"github.com/matrixorigin/matrixone/pkg/common/moerr"
	"github.com/matrixorigin/matrixone/pkg/util/executor"
	dbholder "github.com/matrixorigin/matrixone/pkg/util/export/etl/db"
)

// QueryPublicationPreviewOffset identifies a ready 4.0.7 catalog from the
// earlier QUERY preview. Main also uses this offset after adding the metric
// tables, so the upgrade reconciles both schemas.
const QueryPublicationPreviewOffset uint32 = 55

var Handler = &versionHandle{}

type versionHandle struct{}

func (*versionHandle) Metadata() versions.Version {
	return versions.Version{
		Version:           "4.0.8",
		MinUpgradeVersion: "4.0.7",
		UpgradeCluster:    versions.Yes,
		UpgradeTenant:     versions.No,
		VersionOffset:     2,
	}
}

func (*versionHandle) Prepare(_ context.Context, txn executor.TxnExecutor, _ bool) error {
	txn.Use(catalog.MO_CATALOG)
	return nil
}

func (*versionHandle) HandleTenantUpgrade(context.Context, int32, executor.TxnExecutor) error {
	return nil
}

func (*versionHandle) HandleClusterUpgrade(_ context.Context, txn executor.TxnExecutor) error {
	const scopeColumn = "scope_kind"
	const definitionColumn = "query_definition"
	scope, err := versions.CheckTableColumn(txn, catalog.System_Account, catalog.MO_CATALOG, catalog.MO_PUBS, scopeColumn)
	if err != nil {
		return err
	}
	if scope.IsExits && (!strings.EqualFold(scope.ColType, "tinyint unsigned") || scope.Nullable || scope.Default != "0") {
		return moerr.NewInvalidStateNoCtx("incompatible mo_pubs column scope_kind")
	}
	definition, err := versions.CheckTableColumn(txn, catalog.System_Account, catalog.MO_CATALOG, catalog.MO_PUBS, definitionColumn)
	if err != nil {
		return err
	}

	var definitionDDL string
	switch {
	case !definition.IsExits:
		definitionDDL = "add column query_definition mediumtext default null"
	case !definition.Nullable || (definition.Default != "" && !strings.EqualFold(definition.Default, "null")):
		return moerr.NewInvalidStateNoCtx("incompatible mo_pubs column query_definition")
	case strings.EqualFold(definition.ColType, "text"):
		definitionDDL = "modify column query_definition mediumtext default null"
	case !strings.EqualFold(definition.ColType, "mediumtext"):
		return moerr.NewInvalidStateNoCtx("incompatible mo_pubs column query_definition")
	}

	if !scope.IsExits {
		if err := execClusterDDL(txn, "alter table mo_catalog.mo_pubs add column scope_kind tinyint unsigned not null default 0"); err != nil {
			return err
		}
	}
	if definitionDDL != "" {
		if err := execClusterDDL(txn, "alter table mo_catalog.mo_pubs "+definitionDDL); err != nil {
			return err
		}
	}

	for _, ddl := range [...]string{dbholder.CreateMetricBatchReceipt, dbholder.CreateMetricFileProgress} {
		if err := execClusterDDL(txn, ddl); err != nil {
			return err
		}
	}
	return nil
}

func (*versionHandle) HandleCreateFrameworkDeps(executor.TxnExecutor) error {
	return moerr.NewInternalErrorNoCtx("only v1.2.0 can initialize the upgrade framework")
}

func execClusterDDL(txn executor.TxnExecutor, sql string) error {
	result, err := txn.Exec(sql, versions.UpgradeStatementOption(catalog.System_Account))
	if err != nil {
		return err
	}
	result.Close()
	return nil
}
