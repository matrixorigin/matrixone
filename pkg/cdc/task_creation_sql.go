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

// ValidateTaskSourceEligibility rechecks CDC source primary keys and covering
// PITR retention inside the registration transaction after the schema-evolution
// shared admission lock is acquired (which can advance the RC snapshot while
// waiting). This prevents a concurrent PITR reduction or source schema change
// during the wait from committing an ineligible CDC task.
func ValidateTaskSourceEligibility(
	ctx context.Context,
	tx executor.TxnExecutor,
	accountID uint32,
	currentDB string,
	pitrTablesJSON string,
	excludePattern string,
	extraOptsJSON string,
) error {
	var pts PatternTuples
	if err := JsonDecode(pitrTablesJSON, &pts); err != nil {
		return err
	}
	if err := validateTaskSourcePrimaryKeys(ctx, tx, accountID, &pts, excludePattern); err != nil {
		return err
	}
	minPitrLen, err := requiredTaskPitrHours(extraOptsJSON)
	if err != nil {
		return err
	}
	return validateTaskSourcePitrRetention(ctx, tx, accountID, currentDB, &pts, minPitrLen)
}

func validateTaskSourcePrimaryKeys(
	ctx context.Context,
	tx executor.TxnExecutor,
	accountID uint32,
	pts *PatternTuples,
	excludePattern string,
) error {
	for _, pt := range pts.Pts {
		if pt == nil {
			continue
		}
		isWildcard := pt.Source.Database == CDCPitrGranularity_All || pt.Source.Table == CDCPitrGranularity_All
		res, err := tx.Exec(
			CollectCDCSourceCandidateSQL(accountID, pt.Source.Database, pt.Source.Table, pts.SourceCaseMode),
			executor.StatementOption{},
		)
		if err != nil {
			return err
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
			return validationErr
		}
		if !isWildcard && !valid {
			return moerr.NewInternalErrorf(ctx, "source table %s has no primary key; CDC does not support tables without a user-visible primary key", pt.Source)
		}
	}
	return nil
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

func validateTaskSourcePitrRetention(
	ctx context.Context,
	tx executor.TxnExecutor,
	accountID uint32,
	currentDB string,
	pts *PatternTuples,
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

	sqlCluster := fmt.Sprintf(
		"SELECT pitr_length, pitr_unit FROM %s.%s WHERE level = 'cluster' AND account_id = %d",
		catalog.MO_CATALOG, catalog.MO_PITR, accountID,
	)
	if ok, err := checkQuery(sqlCluster); err != nil {
		return err
	} else if ok {
		return nil
	}

	checkDB := func(nameLower string) (bool, error) {
		nameLit := sqlquote.EscapeString(nameLower)
		qDB := fmt.Sprintf(
			"SELECT pitr_length, pitr_unit FROM %s.%s WHERE level = 'database' AND lower(database_name) = '%s' AND account_id = %d",
			catalog.MO_CATALOG, catalog.MO_PITR, nameLit, accountID,
		)
		return checkQuery(qDB)
	}

	qAcc := fmt.Sprintf(
		"SELECT pitr_length, pitr_unit FROM %s.%s WHERE level = 'account' AND account_id = %d",
		catalog.MO_CATALOG, catalog.MO_PITR, accountID,
	)
	for _, pt := range pts.Pts {
		if pt == nil {
			continue
		}
		if ok, err := checkQuery(qAcc); err != nil {
			return err
		} else if ok {
			continue
		}

		dbNameLower := strings.ToLower(pt.Source.Database)
		tblNameLower := strings.ToLower(pt.Source.Table)
		isAccountPattern := pt.Source.Database == CDCPitrGranularity_All && pt.Source.Table == CDCPitrGranularity_All
		if isAccountPattern {
			if currentDB != "" {
				if ok, err := checkDB(strings.ToLower(currentDB)); err != nil {
					return err
				} else if ok {
					continue
				}
			}
		} else {
			if ok, err := checkDB(dbNameLower); err != nil {
				return err
			} else if ok {
				continue
			}
		}

		if pt.Source.Table != CDCPitrGranularity_All {
			qTbl := fmt.Sprintf(
				"SELECT pitr_length, pitr_unit FROM %s.%s WHERE level = 'table' AND lower(database_name) = '%s' AND lower(table_name) = '%s' AND account_id = %d",
				catalog.MO_CATALOG, catalog.MO_PITR,
				sqlquote.EscapeString(dbNameLower), sqlquote.EscapeString(tblNameLower), accountID,
			)
			if ok, err := checkQuery(qTbl); err != nil {
				return err
			} else if ok {
				continue
			}
		}

		return moerr.NewInternalErrorf(ctx,
			"PITR config of %s.%s insufficient (<%dh)", pt.Source.Database, pt.Source.Table, minPitrLen)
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
