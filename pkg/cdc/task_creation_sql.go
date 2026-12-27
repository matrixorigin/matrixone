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
	"encoding/json"
	"fmt"
	"regexp"
	"strings"

	"github.com/matrixorigin/matrixone/pkg/catalog"
	"github.com/matrixorigin/matrixone/pkg/common/moerr"
	"github.com/matrixorigin/matrixone/pkg/common/sqlquote"
	"github.com/matrixorigin/matrixone/pkg/container/types"
	"github.com/matrixorigin/matrixone/pkg/container/vector"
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

type resolvedCDCSourceObject struct {
	dbID    uint64
	tableID uint64
}

// ValidateTaskSourceEligibility rechecks CDC source primary keys and active
// PITR retention inside the registration transaction after the schema-evolution
// shared admission lock is acquired (which can advance the RC snapshot while
// waiting). This prevents a concurrent PITR reduction, drop/recreate, or source
// schema change during the wait from committing an ineligible CDC task.
func ValidateTaskSourceEligibility(
	ctx context.Context,
	tx executor.TxnExecutor,
	accountID uint32,
	pitrTablesJSON string,
	excludePattern string,
	extraOptsJSON string,
) error {
	var pts PatternTuples
	if err := JsonDecode(pitrTablesJSON, &pts); err != nil {
		return err
	}
	resolvedObjects, err := validateTaskSourcePrimaryKeys(ctx, tx, accountID, &pts, excludePattern)
	if err != nil {
		return err
	}
	minPitrLen, err := requiredTaskPitrHours(extraOptsJSON)
	if err != nil {
		return err
	}
	return validateTaskSourcePitrRetention(ctx, tx, accountID, &pts, resolvedObjects, minPitrLen)
}

func validateTaskSourcePrimaryKeys(
	ctx context.Context,
	tx executor.TxnExecutor,
	accountID uint32,
	pts *PatternTuples,
	excludePattern string,
) ([][]resolvedCDCSourceObject, error) {
	resolvedObjects := make([][]resolvedCDCSourceObject, len(pts.Pts))
	for idx, pt := range pts.Pts {
		if pt == nil {
			continue
		}
		isWildcard := pt.Source.Database == CDCPitrGranularity_All || pt.Source.Table == CDCPitrGranularity_All
		res, err := tx.Exec(
			CollectCDCSourceCandidateSQL(accountID, pt.Source.Database, pt.Source.Table, pts.SourceCaseMode),
			executor.StatementOption{},
		)
		if err != nil {
			return nil, err
		}
		valid := false
		var validationErr error
		res.ReadRows(func(rows int, cols []*vector.Vector) bool {
			for i := 0; i < rows; i++ {
				dbName := cols[3].GetStringAt(i)
				tableName := cols[1].GetStringAt(i)
				if !CDCSourceNameMatches(dbName, pt.Source.Database, pts.SourceCaseMode) ||
					!CDCSourceNameMatches(tableName, pt.Source.Table, pts.SourceCaseMode) {
					continue
				}
				if !isWildcard {
					resolvedObjects[idx] = append(resolvedObjects[idx], resolvedCDCSourceObject{
						dbID:    vector.GetFixedAtNoTypeCheck[uint64](cols[2], i),
						tableID: vector.GetFixedAtNoTypeCheck[uint64](cols[0], i),
					})
				}
				if excludePattern != "" {
					matched, matchErr := regexp.MatchString(excludePattern, dbName+"."+tableName)
					if matchErr != nil {
						validationErr = matchErr
						return false
					}
					if matched {
						if !isWildcard {
							valid = true
						}
						continue
					}
				}
				if len(cols) <= 8 {
					validationErr = moerr.NewInternalError(ctx, "CDC source eligibility query missing extra_info column")
					return false
				}
				if !cols[8].IsNull(uint64(i)) {
					evolved, decodeErr := catalog.ExtraInfoHasSchemaEvolved(cols[8].GetBytesAt(i))
					if decodeErr != nil {
						validationErr = decodeErr
						return false
					}
					if evolved {
						validationErr = moerr.NewNotSupportedf(ctx, "CDC does not support schema-evolved source table %s.%s", dbName, tableName)
						return false
					}
				}
				hasForeignKey, decodeErr := TableHasForeignKeyConstraint(cols[6].GetBytesAt(i))
				if decodeErr != nil {
					validationErr = decodeErr
					return false
				}
				if hasForeignKey {
					if !isWildcard {
						valid = true
					}
					continue
				}
				hasUserPK := vector.MustFixedColNoTypeCheck[bool](cols[7])[i]
				if isWildcard {
					if !hasUserPK {
						validationErr = moerr.NewInternalErrorf(ctx, "CDC source scope %s contains table %s.%s without a primary key", pt.Source, dbName, tableName)
						return false
					}
				} else if hasUserPK {
					valid = true
				}
			}
			return true
		})
		res.Close()
		if validationErr != nil {
			return nil, validationErr
		}
		if !isWildcard && !valid {
			return nil, moerr.NewInternalErrorf(ctx, "source table %s has no primary key; CDC does not support tables without a user-visible primary key", pt.Source)
		}
	}
	return resolvedObjects, nil
}

func resolveLiveDatabaseIDs(
	tx executor.TxnExecutor,
	accountID uint32,
	dbName string,
	caseMode int64,
) ([]uint64, error) {
	var q string
	if CDCSourceNameNeedsCatalogSuperset(dbName, caseMode) {
		q = fmt.Sprintf(
			"SELECT dat_id, datname FROM %s.%s WHERE account_id = %d",
			catalog.MO_CATALOG, catalog.MO_DATABASE, accountID,
		)
	} else {
		q = fmt.Sprintf(
			"SELECT dat_id, datname FROM %s.%s WHERE account_id = %d AND lower(datname) = '%s'",
			catalog.MO_CATALOG, catalog.MO_DATABASE, accountID, sqlquote.EscapeString(strings.ToLower(dbName)),
		)
	}
	res, err := tx.Exec(q, executor.StatementOption{})
	if err != nil {
		return nil, err
	}
	defer res.Close()
	var ids []uint64
	res.ReadRows(func(rows int, cols []*vector.Vector) bool {
		for i := 0; i < rows; i++ {
			name := cols[1].GetStringAt(i)
			if !CDCSourceNameMatches(name, dbName, caseMode) {
				continue
			}
			ids = append(ids, vector.GetFixedAtNoTypeCheck[uint64](cols[0], i))
		}
		return true
	})
	return ids, nil
}

func requiredTaskPitrHours(extraOptsJSON string) (int64, error) {
	var minPitrLen int64 = 2
	if extraOptsJSON == "" {
		return minPitrLen, nil
	}
	var extra map[string]any
	if err := json.Unmarshal([]byte(extraOptsJSON), &extra); err != nil {
		return 0, err
	}
	if freq, ok := extra[CDCTaskExtraOptions_Frequency].(string); ok && freq != "" {
		minPitrLen = max(FrequencyHours(freq)+1, minPitrLen)
	}
	return minPitrLen, nil
}

// clusterPITRRetentionSQL reads active cluster policies, which cover all accounts.
const clusterPITRRetentionSQL = "SELECT pitr_length, pitr_unit FROM " +
	catalog.MO_CATALOG + "." + catalog.MO_PITR + " WHERE level = 'cluster' AND " + catalog.MO_PITR_STATUS + " = 1"

// InsufficientPITRRetentionError identifies the source pattern that lacks coverage.
type InsufficientPITRRetentionError struct {
	error
	PatternIndex int
	MinHours     int64
}

func (e *InsufficientPITRRetentionError) Unwrap() error { return e.error }

func validateTaskSourcePitrRetention(
	ctx context.Context,
	tx executor.TxnExecutor,
	accountID uint32,
	pts *PatternTuples,
	resolvedObjects [][]resolvedCDCSourceObject,
	minPitrLen int64,
) error {
	checkQuery := func(q string) (bool, error) {
		res, err := tx.Exec(q, executor.StatementOption{})
		if err != nil {
			return false, err
		}
		defer res.Close()
		satisfied := false
		var readErr error
		res.ReadRows(func(rows int, cols []*vector.Vector) bool {
			for i := 0; i < rows; i++ {
				val, err := readPitrLengthAt(ctx, cols[0], i)
				if err != nil {
					readErr = err
					return false
				}
				unit := strings.ToLower(cols[1].GetStringAt(i))
				if pitrToHours(val, unit) >= minPitrLen {
					satisfied = true
					return false
				}
			}
			return true
		})
		return satisfied, readErr
	}

	if ok, err := checkQuery(clusterPITRRetentionSQL); err != nil {
		return err
	} else if ok {
		return nil
	}

	// Account-level PITR covers every object owned by accountID when active.
	qAcc := fmt.Sprintf(
		"SELECT pitr_length, pitr_unit FROM %s.%s WHERE level = 'account' AND account_id = %d AND %s = %d AND %s = 1",
		catalog.MO_CATALOG, catalog.MO_PITR, accountID, catalog.MO_PITR_OBJECT_ID, accountID, catalog.MO_PITR_STATUS,
	)
	if ok, err := checkQuery(qAcc); err != nil {
		return err
	} else if ok {
		return nil
	}

	checkDBByID := func(dbID uint64) (bool, error) {
		qDB := fmt.Sprintf(
			"SELECT pitr_length, pitr_unit FROM %s.%s WHERE level = 'database' AND account_id = %d AND %s = %d AND %s = 1",
			catalog.MO_CATALOG, catalog.MO_PITR, accountID, catalog.MO_PITR_OBJECT_ID, dbID, catalog.MO_PITR_STATUS,
		)
		return checkQuery(qDB)
	}
	checkTableByID := func(tableID uint64) (bool, error) {
		qTbl := fmt.Sprintf(
			"SELECT pitr_length, pitr_unit FROM %s.%s WHERE level = 'table' AND account_id = %d AND %s = %d AND %s = 1",
			catalog.MO_CATALOG, catalog.MO_PITR, accountID, catalog.MO_PITR_OBJECT_ID, tableID, catalog.MO_PITR_STATUS,
		)
		return checkQuery(qTbl)
	}
	checkDBByName := func(dbName string) (bool, error) {
		dbIDs, err := resolveLiveDatabaseIDs(tx, accountID, dbName, pts.SourceCaseMode)
		if err != nil || len(dbIDs) == 0 {
			return false, err
		}
		for _, dbID := range dbIDs {
			ok, err := checkDBByID(dbID)
			if err != nil || !ok {
				return false, err
			}
		}
		return true, nil
	}

	insufficient := func(idx int, source PatternTable) error {
		return &InsufficientPITRRetentionError{
			error: moerr.NewInternalErrorf(ctx, "PITR config of %s.%s insufficient (<%dh)",
				source.Database, source.Table, minPitrLen),
			PatternIndex: idx,
			MinHours:     minPitrLen,
		}
	}

	for idx, pt := range pts.Pts {
		if pt == nil {
			continue
		}

		isAccountPattern := pt.Source.Database == CDCPitrGranularity_All && pt.Source.Table == CDCPitrGranularity_All
		if isAccountPattern {
			// Only the account or cluster policy can cover all databases.
			return insufficient(idx, pt.Source)
		}

		if pt.Source.Table == CDCPitrGranularity_All {
			if ok, err := checkDBByName(pt.Source.Database); err != nil {
				return err
			} else if ok {
				continue
			}
			return insufficient(idx, pt.Source)
		}

		objs := resolvedObjects[idx]
		if len(objs) == 0 {
			return insufficient(idx, pt.Source)
		}
		allCovered := true
		for _, obj := range objs {
			if ok, err := checkDBByID(obj.dbID); err != nil {
				return err
			} else if ok {
				continue
			}
			if ok, err := checkTableByID(obj.tableID); err != nil {
				return err
			} else if ok {
				continue
			}
			allCovered = false
			break
		}
		if allCovered {
			continue
		}

		return insufficient(idx, pt.Source)
	}
	return nil
}

func readPitrLengthAt(ctx context.Context, vec *vector.Vector, row int) (int64, error) {
	switch vec.GetType().Oid {
	case types.T_uint8:
		return int64(vector.GetFixedAtNoTypeCheck[uint8](vec, row)), nil
	case types.T_uint16:
		return int64(vector.GetFixedAtNoTypeCheck[uint16](vec, row)), nil
	case types.T_uint32:
		return int64(vector.GetFixedAtNoTypeCheck[uint32](vec, row)), nil
	case types.T_uint64:
		return int64(vector.GetFixedAtNoTypeCheck[uint64](vec, row)), nil
	case types.T_int8:
		return int64(vector.GetFixedAtNoTypeCheck[int8](vec, row)), nil
	case types.T_int16:
		return int64(vector.GetFixedAtNoTypeCheck[int16](vec, row)), nil
	case types.T_int32:
		return int64(vector.GetFixedAtNoTypeCheck[int32](vec, row)), nil
	case types.T_int64:
		return vector.GetFixedAtNoTypeCheck[int64](vec, row), nil
	default:
		return 0, moerr.NewInternalErrorf(ctx, "unexpected PITR length type %s", vec.GetType().Oid.OidString())
	}
}

func pitrToHours(val int64, unit string) int64 {
	switch unit {
	case "h":
		return val
	case "d":
		return val * 24
	case "mo":
		return val * 24 * 30
	case "y":
		return val * 24 * 365
	default:
		return val
	}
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
