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

package v4_0_10

import (
	"context"

	"github.com/matrixorigin/matrixone/pkg/bootstrap/versions"
	"github.com/matrixorigin/matrixone/pkg/bootstrap/versions/v4_0_9"
	"github.com/matrixorigin/matrixone/pkg/defines"
	"github.com/matrixorigin/matrixone/pkg/util/executor"
	"github.com/matrixorigin/matrixone/pkg/util/sysview"
)

var Handler = &versionHandle{}

type versionHandle struct{}

func (*versionHandle) Metadata() versions.Version {
	return versions.Version{
		Version:                 "4.0.10",
		MinUpgradeVersion:       "4.0.9",
		UpgradeCluster:          versions.No,
		UpgradeTenant:           versions.Yes,
		VersionOffset:           1,
		RequiredProtocolVersion: defines.MORPCVersion126,
	}
}

func (*versionHandle) Prepare(ctx context.Context, txn executor.TxnExecutor, final bool) error {
	return v4_0_9.Handler.Prepare(ctx, txn, final)
}

func (*versionHandle) HandleClusterUpgrade(context.Context, executor.TxnExecutor) error {
	return nil
}

func (*versionHandle) HandleTenantUpgrade(_ context.Context, tenantID int32, txn executor.TxnExecutor) error {
	for _, entry := range [...]versions.UpgradeEntry{
		versions.InformationSchemaViewUpgradeEntry("STATISTICS", sysview.InformationSchemaStatisticsIndexOrderDDL, defines.MORPCVersion126),
		versions.InformationSchemaViewUpgradeEntry("PROCESSLIST", sysview.InformationSchemaProcesslistWithIDDDL, defines.MORPCVersion126),
	} {
		if err := entry.Upgrade(txn, uint32(tenantID)); err != nil {
			return err
		}
	}
	return nil
}

func (*versionHandle) HandleCreateFrameworkDeps(txn executor.TxnExecutor) error {
	return v4_0_9.Handler.HandleCreateFrameworkDeps(txn)
}
