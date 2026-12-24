// Copyright 2024 Matrix Origin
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

package versions

import (
	"fmt"
	"strings"

	"github.com/fagongzi/util/format"

	"github.com/matrixorigin/matrixone/pkg/catalog"
	"github.com/matrixorigin/matrixone/pkg/common/moerr"
	"github.com/matrixorigin/matrixone/pkg/container/vector"
	"github.com/matrixorigin/matrixone/pkg/util/executor"
)

func (v Version) IsReady() bool {
	return v.State == StateReady
}

func (v Version) IsUpgradingTenant() bool {
	return v.State == StateUpgradingTenant
}

func (v Version) NeedUpgradeCluster() bool {
	return v.UpgradeCluster == Yes
}

func (v Version) NeedUpgradeTenant() bool {
	return v.UpgradeTenant == Yes
}

func (v Version) CanDirectUpgrade(version string) bool {
	return Compare(v.MinUpgradeVersion, version) <= 0
}

func (v Version) GetInitVersionSQL(state int32) string {
	return fmt.Sprintf(`insert into %s values ('%s', %d, %d, current_timestamp(), current_timestamp())`,
		catalog.MOVersionTable,
		v.MinUpgradeVersion,
		0,
		state,
	)
}

func AddVersion(
	version string,
	versionOffset uint32,
	state int32,
	txn executor.TxnExecutor) error {
	sql := fmt.Sprintf(`insert into %s values ('%s', %d, %d, current_timestamp(), current_timestamp())`,
		catalog.MOVersionTable,
		version,
		versionOffset,
		state)
	res, err := txn.Exec(sql, executor.StatementOption{})
	if err != nil {
		return err
	}
	res.Close()
	return nil
}

// GetStartupVersions reads the latest attempt and the highest completed
// catalog from one snapshot. A newer Created row can survive an interrupted
// upgrade. Creation time orders attempts, not compatibility.
func GetStartupVersions(txn executor.TxnExecutor) (latest, ready Version, err error) {
	sql := fmt.Sprintf("select version, version_offset, state from %s order by create_at desc", catalog.MOVersionTable)
	res, err := txn.Exec(sql, executor.StatementOption{})
	if err != nil {
		return Version{}, Version{}, err
	}
	defer res.Close()
	res.ReadRows(func(rows int, cols []*vector.Vector) bool {
		for i := 0; i < rows; i++ {
			v := versionAt(cols, i)
			if latest.Version == "" {
				latest = v
			}
			if v.IsReady() && (!ready.IsReady() || Compare(v.Version, ready.Version) > 0 ||
				(v.Version == ready.Version && v.VersionOffset > ready.VersionOffset)) {
				ready = v
			}
		}
		return true
	})
	return latest, ready, nil
}

func versionAt(cols []*vector.Vector, row int) Version {
	return Version{
		Version:       cols[0].GetStringAt(row),
		VersionOffset: vector.GetFixedAtWithTypeCheck[uint32](cols[1], row),
		State:         vector.GetFixedAtWithTypeCheck[int32](cols[2], row),
	}
}

func GetLatestVersion(txn executor.TxnExecutor) (Version, error) {
	sql := fmt.Sprintf(`select version, version_offset, state from %s order by create_at desc limit 1`, catalog.MOVersionTable)
	res, err := txn.Exec(sql, executor.StatementOption{})
	if err != nil {
		return Version{}, err
	}
	defer res.Close()

	var version Version
	loaded, rows := readSingleRow(res, func(cols []*vector.Vector) {
		version = versionAt(cols, 0)
	})
	if rows > 1 {
		return Version{}, moerr.NewInternalErrorNoCtx(fmt.Sprintf("unexpected rows count: %d", rows))
	}
	if !loaded {
		return Version{}, nil
	}
	return version, nil
}

func GetLatestUpgradeVersion(txn executor.TxnExecutor) (Version, error) {
	sql := fmt.Sprintf(`select version from %s where state != %d order by create_at desc limit 1`,
		catalog.MOVersionTable,
		StateReady)
	res, err := txn.Exec(sql, executor.StatementOption{})
	if err != nil {
		return Version{}, err
	}
	defer res.Close()

	var version Version
	loaded, rows := readSingleRow(res, func(cols []*vector.Vector) {
		version.Version = cols[0].GetStringAt(0)
	})
	if rows > 1 {
		return Version{}, moerr.NewInternalErrorNoCtx(fmt.Sprintf("unexpected rows count: %d", rows))
	}
	if !loaded {
		return Version{}, nil
	}
	return version, nil
}

func MustGetLatestReadyVersion(
	txn executor.TxnExecutor) (string, error) {
	sql := fmt.Sprintf(`select version from %s
			where state = %d
			order by create_at desc limit 1`,
		catalog.MOVersionTable,
		StateReady)

	res, err := txn.Exec(sql, executor.StatementOption{})
	if err != nil {
		return "", err
	}
	defer res.Close()

	version := ""
	_, rows := readSingleRow(res, func(cols []*vector.Vector) {
		version = cols[0].GetStringAt(0)
	})
	if rows > 1 {
		return "", moerr.NewInternalErrorNoCtx(fmt.Sprintf("unexpected rows count: %d", rows))
	}
	if version == "" {
		getLogger(txn.Txn().TxnOptions().CN).Fatal("missing latest ready version")
	}
	return version, nil
}

func GetVersionState(
	version string,
	versionOffset uint32,
	txn executor.TxnExecutor,
	forUpdate bool) (int32, bool, error) {
	withForUpdate := ""
	if forUpdate {
		withForUpdate = "for update"
	}
	sql := fmt.Sprintf(`select state from %s where version = '%s' and version_offset = %d %s`,
		catalog.MOVersionTable,
		version,
		versionOffset,
		withForUpdate)

	res, err := txn.Exec(sql, executor.StatementOption{})
	if err != nil {
		return 0, false, err
	}
	defer res.Close()

	state := int32(0)
	loaded, rows := readSingleRow(res, func(cols []*vector.Vector) {
		state = vector.GetFixedAtWithTypeCheck[int32](cols[0], 0)
	})
	if rows > 1 {
		getLogger(txn.Txn().TxnOptions().CN).Fatal(fmt.Sprintf("BUG: duplicate version state for %s, rows=%d", version, rows))
	}
	return state, loaded, nil
}

func UpdateVersionState(
	version string,
	versionOffset uint32,
	state int32,
	txn executor.TxnExecutor) error {
	sql := fmt.Sprintf("update %s set state = %d, update_at = current_timestamp() where version = '%s' and version_offset = %d",
		catalog.MOVersionTable,
		state,
		version,
		versionOffset)
	res, err := txn.Exec(sql, executor.StatementOption{})
	if err != nil {
		return err
	}
	res.Close()
	return nil
}

func readSingleRow(res executor.Result, onRow func(cols []*vector.Vector)) (loaded bool, totalRows int) {
	res.ReadRows(func(rows int, cols []*vector.Vector) bool {
		if rows == 0 {
			return true
		}
		totalRows += rows
		if totalRows > 1 {
			return false
		}
		onRow(cols)
		loaded = true
		return true
	})
	return
}

func Compare(v1, v2 string) int {
	x1, y1, z1 := parseVersion(v1)
	x2, y2, z2 := parseVersion(v2)

	if x1 > x2 {
		return 1
	} else if x1 < x2 {
		return -1
	}

	if y1 > y2 {
		return 1
	} else if y1 < y2 {
		return -1
	}

	return z1 - z2
}

// x.y.z
func parseVersion(version string) (int, int, int) {
	fields := strings.SplitN(version, ".", 3)
	return format.MustParseStringInt(fields[0]),
		format.MustParseStringInt(fields[1]),
		format.MustParseStringInt(fields[2])
}

func IsFrameworkTablesCreated(txn executor.TxnExecutor) (bool, error) {
	// Check if the `mo_version` table exists
	tableExist, err := CheckTableDefinition(txn, catalog.System_Account, catalog.MO_CATALOG, catalog.MOVersionTable)
	if err != nil {
		return false, err
	}

	// If the `mo_version` table exists
	if tableExist {
		return true, nil
	}
	// Return the status of the framework table that has not been created
	return false, nil
}

// FetchAllTenants get all tenantIDs in mo system, including system tenants
func FetchAllTenants(txn executor.TxnExecutor) ([]int32, error) {
	ids := make([]int32, 0, 10)
	sql := "select account_id from mo_account where account_id >= 0 order by account_id"
	res, err := txn.Exec(sql, executor.StatementOption{})
	if err != nil {
		return ids, err
	}

	res.ReadRows(func(rows int, cols []*vector.Vector) bool {
		for i := 0; i < rows; i++ {
			last := vector.GetFixedAtWithTypeCheck[int32](cols[0], i)
			ids = append(ids, last)
		}
		return true
	})
	res.Close()
	return ids, nil
}
