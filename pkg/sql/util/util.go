// Copyright 2021 Matrix Origin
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

package util

import (
	"fmt"
	"strconv"
	"strings"

	"github.com/matrixorigin/matrixone/pkg/catalog"
	"github.com/matrixorigin/matrixone/pkg/common/mpool"
	"github.com/matrixorigin/matrixone/pkg/container/batch"
	"github.com/matrixorigin/matrixone/pkg/defines"
	"github.com/matrixorigin/matrixone/pkg/sql/parsers/tree"
	"github.com/matrixorigin/matrixone/pkg/vm/process"
)

var (
	//every account have these tables.
	predefinedTables []string
	specialTables    = map[string]struct{}{
		catalog.MO_DATABASE: {},
		catalog.MO_TABLES:   {},
		catalog.MO_COLUMNS:  {},
	}
)

func InitPredefinedTables(tables []string) {
	predefinedTables = tables
}

func CopyBatch(bat *batch.Batch, proc *process.Process) (*batch.Batch, error) {
	rbat := batch.NewWithSize(len(bat.Vecs))
	for i, srcVec := range bat.Vecs {
		vec, err := srcVec.CloneToFlatCompact(proc.Mp())
		if err != nil {
			rbat.Clean(proc.Mp())
			return nil, err
		}
		rbat.SetVector(int32(i), vec)
	}
	rbat.SetRowCount(bat.RowCount())
	return rbat, nil
}

// CopyBatchWithAllocation creates an independent off-heap copy charged through
// mp, the destination owner's accounted view. A nil mp is CopyBatch. Later
// growth of the copy must again go through the owner's view.
func CopyBatchWithAllocation(bat *batch.Batch, proc *process.Process, mp *mpool.MPool) (*batch.Batch, error) {
	if mp == nil {
		return CopyBatch(bat, proc)
	}
	dst := batch.NewWithSize(len(bat.Vecs))
	for i, src := range bat.Vecs {
		v, err := src.CloneToFlatCompact(mp)
		if err != nil {
			dst.Clean(mp)
			return nil, err
		}
		dst.SetVector(int32(i), v)
	}
	dst.SetRowCount(bat.RowCount())
	return dst, nil
}

func TableIsLoggingTable(dbName string, tableName string) bool {
	if tableName == "statement_info" && dbName == "system" {
		return true
	} else if tableName == "metric" && dbName == "system_metrics" {
		return true
	} else if tableName == catalog.MO_SQL_STMT_CU && dbName == catalog.MO_SYSTEM_METRICS {
		return true
	}
	return false
}

// TableIsClusterTable check the table type is cluster table
func TableIsClusterTable(tableType string) bool {
	return tableType == catalog.SystemClusterRel
}
func DbIsSystemDb(dbName string) bool {
	if dbName == catalog.MO_CATALOG {
		return true
	}
	if dbName == catalog.MO_DATABASE {
		return true
	}
	if dbName == catalog.MO_TABLES {
		return true
	}
	if dbName == catalog.MO_COLUMNS {
		return true
	}
	if dbName == catalog.MOTaskDB {
		return true
	}
	if dbName == "information_schema" {
		return true
	}
	if dbName == "system" {
		return true
	}
	if dbName == "system_metrics" {
		return true
	}
	return false
}

// withAccounts adds to filter, which accepts only rows of curAccountId and of the
// sys account, that condition itself. A scan finds the blocks with these accounts
// by it, but not by the "or" in filter, and would read the rows of all accounts.
func withAccounts(curAccountId uint64, filter tree.Expr) tree.Expr {
	accounts := tree.Exprs{tree.NewNumVal(uint64(catalog.System_Account), "0", false, tree.P_uint64)}
	if curAccountId != uint64(catalog.System_Account) {
		accounts = append(accounts, tree.NewNumVal(curAccountId, strconv.FormatUint(curAccountId, 10), false, tree.P_uint64))
	}
	in := tree.NewComparisonExpr(tree.IN, tree.NewUnresolvedColName(catalog.SystemRelAttr_AccID), tree.NewTuple(accounts))
	return tree.NewAndExpr(in, tree.NewParentExpr(filter))
}

// AccountClause is the SQL condition for the rows of an account, and for the rows
// of the sys account that match visible, in one of the catalog tables. It names
// the accounts first, see withAccounts. qualifier is empty or like "tbl.".
func AccountClause(qualifier string, accountId uint32, visible string) string {
	if accountId == catalog.System_Account {
		return qualifier + "account_id = 0"
	}
	return fmt.Sprintf("%[1]saccount_id in (0, %[2]d) and (%[1]saccount_id = %[2]d or (%[1]saccount_id = 0 and (%[3]s)))",
		qualifier, accountId, visible)
}

// Build the filter condition AST expression for mo_database, as follows:
// account_id = cur_accountId or (account_id = 0 and datname in ('mo_catalog'))
func BuildMoDataBaseFilter(curAccountId uint64) tree.Expr {
	// left is: account_id = cur_accountId
	left := makeAccountIdEqualAst(curAccountId)

	datnameColName := tree.NewUnresolvedColName(catalog.SystemDBAttr_Name)

	mo_catalogConst := tree.NewNumVal(catalog.MO_CATALOG, catalog.MO_CATALOG, false, tree.P_char)
	inValues := tree.NewTuple(tree.Exprs{mo_catalogConst})
	// datname in ('mo_catalog')
	inExpr := tree.NewComparisonExpr(tree.IN, datnameColName, inValues)

	// account_id = 0
	accountIdEqulZero := makeAccountIdEqualAst(0)
	// andExpr is:account_id = 0 and datname in ('mo_catalog')
	andExpr := tree.NewAndExpr(accountIdEqulZero, inExpr)

	// right is:(account_id = 0 and datname in ('mo_catalog'))
	right := tree.NewParentExpr(andExpr)
	// return is: account_id = cur_accountId or (account_id = 0 and datname in ('mo_catalog'))
	return withAccounts(curAccountId, tree.NewOrExpr(left, right))
}

func BuildSysStatementInfoFilter(curAccountId uint64) tree.Expr {
	return makeAccountIdEqualAst(curAccountId)
}

func BuildSysMetricFilter(curAccountId uint64) tree.Expr {
	return makeAccountIdEqualAst(curAccountId)
}

// BuildTableScanAccountFilter returns the implicit account filter that the
// planner must apply when accountID scans the named physical table. A nil
// result means the scan covers the table's complete physical row domain.
//
// Keep this as the single classification point for both plan construction and
// consumers that decide whether a query result is safe to publish as
// process-global table metadata (for example, ANALYZE statistics).
func BuildTableScanAccountFilter(
	accountID uint32,
	databaseName string,
	tableName string,
	tableType string,
) tree.Expr {
	if accountID == catalog.System_Account {
		return nil
	}

	switch {
	case databaseName == catalog.MO_CATALOG && tableName == catalog.MO_DATABASE:
		return BuildMoDataBaseFilter(uint64(accountID))
	case databaseName == catalog.MO_SYSTEM_METRICS &&
		(tableName == catalog.MO_METRIC || tableName == catalog.MO_SQL_STMT_CU):
		return BuildSysMetricFilter(uint64(accountID))
	case databaseName == catalog.MO_SYSTEM && tableName == catalog.MO_STATEMENT:
		return BuildSysStatementInfoFilter(uint64(accountID))
	case databaseName == catalog.MO_CATALOG && tableName == catalog.MO_TABLES:
		return BuildMoTablesFilter(uint64(accountID))
	case databaseName == catalog.MO_CATALOG && tableName == catalog.MO_COLUMNS:
		return BuildMoColumnsFilter(uint64(accountID))
	case TableIsClusterTable(tableType):
		return makeAccountIdEqualAst(uint64(accountID))
	default:
		return nil
	}
}

// BuildTableScanTemporaryFilter hides session temporary roots from direct
// mo_catalog.mo_tables scans. The durable relkind marker is the classifier;
// the generated physical-name prefix only selects the current session's rows.
// An empty string leaves the scan unchanged. Internal processes normally pass
// the zero UUID instead, which hides all real session-owned temporary rows.
// Authorized maintenance bypasses this filter with TemporaryTableAccessKey;
// it must not rely on an absent frontend session to obtain catalog visibility.
func BuildTableScanTemporaryFilter(sessionID string) tree.Expr {
	if sessionID == "" {
		return nil
	}
	sessionID = strings.ReplaceAll(sessionID, "-", "")
	relKind := tree.NewUnresolvedColName(catalog.SystemRelAttr_Kind)
	relName := tree.NewUnresolvedColName(catalog.SystemRelAttr_Name)
	temporaryRoot := tree.NewComparisonExpr(
		tree.EQUAL,
		relKind,
		tree.NewNumVal(catalog.SystemTemporaryTable, catalog.SystemTemporaryTable, false, tree.P_char),
	)
	coalesce := func(column string) tree.Expr {
		return &tree.FuncExpr{
			Func: tree.FuncName2ResolvableFunctionReference(tree.NewUnresolvedName(tree.NewCStr("coalesce", 1))),
			Exprs: tree.Exprs{
				tree.NewUnresolvedColName(column),
				tree.NewNumVal("", "", false, tree.P_char),
			},
		}
	}
	legacyTemporary := &tree.FuncExpr{
		Func: tree.FuncName2ResolvableFunctionReference(tree.NewUnresolvedName(tree.NewCStr("mo_is_legacy_temporary_table", 1))),
		Exprs: tree.Exprs{
			coalesce(catalog.SystemRelAttr_Kind),
			coalesce(catalog.SystemRelAttr_Name),
			coalesce(catalog.SystemRelAttr_DBName),
			coalesce(catalog.SystemRelAttr_CreateSQL),
			coalesce(catalog.SystemRelAttr_ExtraInfo),
		},
	}
	temporary := tree.NewOrExpr(temporaryRoot, legacyTemporary)
	legacyDerived := tree.NewAndExpr(
		tree.NewComparisonExpr(tree.NOT_IN, relKind, tree.NewTuple(tree.Exprs{
			tree.NewNumVal(catalog.SystemOrdinaryRel, catalog.SystemOrdinaryRel, false, tree.P_char),
			tree.NewNumVal(catalog.SystemViewRel, catalog.SystemViewRel, false, tree.P_char),
			tree.NewNumVal(catalog.SystemExternalRel, catalog.SystemExternalRel, false, tree.P_char),
			tree.NewNumVal(catalog.SystemMaterializedRel, catalog.SystemMaterializedRel, false, tree.P_char),
			tree.NewNumVal(catalog.SystemSourceRel, catalog.SystemSourceRel, false, tree.P_char),
			tree.NewNumVal(catalog.SystemClusterRel, catalog.SystemClusterRel, false, tree.P_char),
			tree.NewNumVal(catalog.SystemPartitionRel, catalog.SystemPartitionRel, false, tree.P_char),
			tree.NewNumVal(catalog.SystemSequenceRel, catalog.SystemSequenceRel, false, tree.P_char),
		})),
		&tree.FuncExpr{
			Func: tree.FuncName2ResolvableFunctionReference(tree.NewUnresolvedName(tree.NewCStr("regexp_like", 1))),
			Exprs: tree.Exprs{
				relName,
				tree.NewNumVal(`^__mo_tmp_[0-9a-f]{32}_`, `^__mo_tmp_[0-9a-f]{32}_`, false, tree.P_char),
			},
		},
	)
	temporary = tree.NewOrExpr(temporary, legacyDerived)
	prefix := defines.TempTableNamePrefix + sessionID + "_"
	owned := &tree.FuncExpr{
		Func: tree.FuncName2ResolvableFunctionReference(tree.NewUnresolvedName(tree.NewCStr("startswith", 1))),
		Exprs: tree.Exprs{
			relName,
			tree.NewNumVal(prefix, prefix, false, tree.P_char),
		},
	}
	return tree.NewOrExpr(tree.NewNotExpr(temporary), owned)
}

// BuildViewMetadataDependenciesFilter exposes only the current account's
// dependency rows plus the system activation sentinel. The sentinel is cluster
// wide state used by tenant information_schema views to fail closed while a
// rolling-upgrade revalidation pass is required or running.
func BuildViewMetadataDependenciesFilter(curAccountId uint64) tree.Expr {
	currentAccount := makeAccountIdEqualAst(curAccountId)
	globalSentinel := tree.NewAndExpr(
		makeAccountIdEqualAst(uint64(catalog.System_Account)),
		tree.NewAndExpr(
			tree.NewComparisonExpr(tree.EQUAL,
				tree.NewUnresolvedColName("target_relation_id"),
				tree.NewNumVal(uint64(0), "0", false, tree.P_uint64)),
			tree.NewComparisonExpr(tree.EQUAL,
				tree.NewUnresolvedColName("dependency_ordinal"),
				tree.NewNumVal(uint64(0), "0", false, tree.P_uint64)),
		),
	)
	return tree.NewOrExpr(currentAccount, tree.NewParentExpr(globalSentinel))
}

// Build the filter condition AST expression for mo_tables, as follows:
// account_id = cur_account_id or (account_id = 0 and (relname in ('mo_tables','mo_database','mo_columns') or relkind = 'cluster'))
func BuildMoTablesFilter(curAccountId uint64) tree.Expr {
	// left is: account_id = cur_accountId
	left := makeAccountIdEqualAst(curAccountId)

	relnameColName := tree.NewUnresolvedColName(catalog.SystemRelAttr_Name)

	mo_databaseConst := tree.NewNumVal(catalog.MO_DATABASE, catalog.MO_DATABASE, false, tree.P_char)
	mo_tablesConst := tree.NewNumVal(catalog.MO_TABLES, catalog.MO_TABLES, false, tree.P_char)
	mo_columnsConst := tree.NewNumVal(catalog.MO_COLUMNS, catalog.MO_COLUMNS, false, tree.P_char)
	inValues := tree.NewTuple(tree.Exprs{mo_databaseConst, mo_tablesConst, mo_columnsConst})

	// relname in ('mo_tables','mo_database','mo_columns')
	inExpr := tree.NewComparisonExpr(tree.IN, relnameColName, inValues)
	//relkindEqualAst := makeRelkindEqualAst("cluster")

	relkindEqualAst := makeStringEqualAst(catalog.SystemRelAttr_Kind, "cluster")

	// (relname in ('mo_tables','mo_database','mo_columns') or relkind = 'cluster')
	tempExpr := tree.NewOrExpr(inExpr, relkindEqualAst)
	tempExpr2 := tree.NewParentExpr(tempExpr)
	// account_id = 0
	accountIdEqulZero := makeAccountIdEqualAst(0)
	// andExpr is: account_id = 0 and (relname in ('mo_tables','mo_database','mo_columns') or relkind = 'cluster')
	andExpr := tree.NewAndExpr(accountIdEqulZero, tempExpr2)

	// right is: (account_id = 0 and (relname in ('mo_tables','mo_database','mo_columns') or relkind = 'cluster'))
	right := tree.NewParentExpr(andExpr)

	// return is: account_id = cur_account_id or (account_id = 0 and (relname in ('mo_tables','mo_database','mo_columns') or relkind = 'cluster'));
	return withAccounts(curAccountId, tree.NewOrExpr(left, right))
}

// Build the filter condition AST expression for mo_columns, as follows:
// account_id = current_id or (account_id = 0 and attr_databse in mo_catalog and att_relname not in other tables)
func BuildMoColumnsFilter(curAccountId uint64) tree.Expr {
	// left is: account_id = cur_accountId
	left := makeAccountIdEqualAst(curAccountId)

	att_relnameColName := tree.NewUnresolvedColName(catalog.SystemColAttr_RelName)

	att_dblnameColName := tree.NewUnresolvedColName(catalog.SystemColAttr_DBName)

	mo_catalogConst := tree.NewNumVal(catalog.MO_CATALOG, catalog.MO_CATALOG, false, tree.P_char)
	inValues := tree.NewTuple(tree.Exprs{mo_catalogConst})
	// datname in ('mo_catalog')
	inExpr := tree.NewComparisonExpr(tree.IN, att_dblnameColName, inValues)

	exprs := make([]tree.Expr, 0)
	for _, table := range predefinedTables {
		if _, ok := specialTables[table]; ok {
			continue
		}
		exprs = append(exprs, tree.NewNumVal(table, table, false, tree.P_char))
	}

	notInValues := tree.NewTuple(exprs)

	notInexpr := tree.NewComparisonExpr(tree.NOT_IN, att_relnameColName, notInValues)

	// account_id = 0
	accountIdEqulZero := makeAccountIdEqualAst(0)
	// andExpr is:account_id = 0 and datname in ('mo_catalog')
	andExpr := tree.NewAndExpr(accountIdEqulZero, inExpr)
	andExpr = tree.NewAndExpr(andExpr, notInexpr)

	// right is:(account_id = 0 and datname in ('mo_catalog'))
	right := tree.NewParentExpr(andExpr)
	// return is: account_id = cur_accountId or (account_id = 0 and datname in ('mo_catalog'))
	return withAccounts(curAccountId, tree.NewOrExpr(left, right))
}

// build equal ast expr: colName = 'xxx'
func makeStringEqualAst(lColName, rValue string) tree.Expr {
	relkindColName := tree.NewUnresolvedColName(lColName)
	clusterConst := tree.NewNumVal(rValue, rValue, false, tree.P_char)
	return tree.NewComparisonExpr(tree.EQUAL, relkindColName, clusterConst)
}

// build ast expr: account_id = cur_accountId
func makeAccountIdEqualAst(curAccountId uint64) tree.Expr {
	accountIdColName := tree.NewUnresolvedColName("account_id")
	curAccountIdConst := tree.NewNumVal(curAccountId, strconv.Itoa(int(curAccountId)), false, tree.P_uint64)
	return tree.NewComparisonExpr(tree.EQUAL, accountIdColName, curAccountIdConst)
}

var (
	clusterTableAttributeName = "account_id"
	clusterTableAttributeType = &tree.T{InternalType: tree.InternalType{
		Family:   tree.IntFamily,
		Width:    32,
		Oid:      uint32(defines.MYSQL_TYPE_LONG),
		Unsigned: true,
	}}
)

func GetClusterTableAttributeName() string {
	return clusterTableAttributeName
}

func GetClusterTableAttributeType() *tree.T {
	return clusterTableAttributeType
}

func IsClusterTableAttribute(name string) bool {
	return name == clusterTableAttributeName
}

// AccountIdResolver is a function type that resolves account name to account_id.
// It returns the account_id if found, or an error if not found or on failure.
// If the account is not found, it should return (0, nil) to indicate the account doesn't exist.
type AccountIdResolver func(accountName string) (uint32, error)

// ConvertAccountToAccountIdWithTableCheck converts account column references to account_id comparisons in AST.
// This conversion is primarily designed for compatibility with mo-cloud's business-level usage of the account field.
//
// The function only handles EQUAL operations (account = 'xxx') for system accounts. For other operations (IN, LIKE, etc.), it keeps the original condition unchanged.
//
// For system accounts (account_id = 0):
//   - If account = 'sys', it directly converts to account_id = 0 without query
//   - If account = 'xxx' and accountIdResolver is provided, it queries account_id:
//   - If account_id is found, replaces with account_id = <id> (can be pushed down to tablescan)
//   - If account_id is not found, keeps the original account = 'xxx' condition
//
// For non-system accounts:
//   - No conversion is performed because account_id filter is already added in tablescan during plan building. QueryBuiler::buildTable pkg/sql/plan/query_builder.go:4889
//
// tableAliasMap is a map of table names/aliases that refer to statement_info or metric table. If nil, only checks for unqualified column names
// or table name "statement_info"/"metric". This map is used to verify if table-qualified column names (e.g., s.account, m.account) refer to statement_info or metric.
//
// This allows mo-cloud to query statement_info or metric table using account names (e.g., WHERE account = 'sys' or WHERE s.account = 'sys')
// instead of account_ids, providing a more intuitive interface while maintaining compatibility with the underlying account_id-based storage and access control.
//
// Returns the converted AST expression and a boolean indicating if any conversion was made.
func ConvertAccountToAccountIdWithTableCheck(astExpr tree.Expr, isSystemAccount bool, currentAccountName string, currentAccountID uint32, tableAliasMap map[string]bool, accountIdResolver AccountIdResolver) (tree.Expr, bool) {
	switch expr := astExpr.(type) {
	case *tree.ComparisonExpr:
		// Check if Left is account column from statement_info table
		if isAccountColumnFromStatementInfoOrMetric(expr.Left, tableAliasMap) {
			// For non-system account, do nothing because account_id filter is already added in tablescan
			if !isSystemAccount {
				return astExpr, false
			}
			// Only handle EQUAL operation for account column
			// For other operations (IN, LIKE, etc.), keep original condition unchanged
			if expr.Op != tree.EQUAL {
				return astExpr, false
			}
			// Optimization: if account = 'sys', directly convert to account_id = 0 without query
			if accountValue, ok := extractAccountValue(expr.Right); ok {
				if strings.EqualFold(accountValue, "sys") {
					accountIdColName := tree.NewUnresolvedColName("account_id")
					accountIdConst := tree.NewNumVal(uint64(0), "0", false, tree.P_uint64)
					return tree.NewComparisonExpr(tree.EQUAL, accountIdColName, accountIdConst), true
				}
				if accountIdResolver != nil {
					accountId, err := accountIdResolver(accountValue)
					if err == nil && accountId != 0 {
						// Account found, replace with account_id = <id>
						accountIdColName := tree.NewUnresolvedColName("account_id")
						accountIdConst := tree.NewNumVal(uint64(accountId), strconv.Itoa(int(accountId)), false, tree.P_uint64)
						return tree.NewComparisonExpr(tree.EQUAL, accountIdColName, accountIdConst), true
					}
					// Account not found or error, keep original account = 'xxx' condition
					return astExpr, false
				}
			}
			// If resolver is not available, keep original condition
			return astExpr, false
		}
		// Recursively process Left and Right
		newLeft, leftConverted := ConvertAccountToAccountIdWithTableCheck(expr.Left, isSystemAccount, currentAccountName, currentAccountID, tableAliasMap, accountIdResolver)
		newRight, rightConverted := ConvertAccountToAccountIdWithTableCheck(expr.Right, isSystemAccount, currentAccountName, currentAccountID, tableAliasMap, accountIdResolver)
		if leftConverted || rightConverted {
			return &tree.ComparisonExpr{
				Op:     expr.Op,
				SubOp:  expr.SubOp,
				Left:   newLeft,
				Right:  newRight,
				Escape: expr.Escape,
			}, true
		}

	case *tree.AndExpr:
		newLeft, leftConverted := ConvertAccountToAccountIdWithTableCheck(expr.Left, isSystemAccount, currentAccountName, currentAccountID, tableAliasMap, accountIdResolver)
		newRight, rightConverted := ConvertAccountToAccountIdWithTableCheck(expr.Right, isSystemAccount, currentAccountName, currentAccountID, tableAliasMap, accountIdResolver)
		if leftConverted || rightConverted {
			return &tree.AndExpr{Left: newLeft, Right: newRight}, true
		}

	case *tree.OrExpr:
		newLeft, leftConverted := ConvertAccountToAccountIdWithTableCheck(expr.Left, isSystemAccount, currentAccountName, currentAccountID, tableAliasMap, accountIdResolver)
		newRight, rightConverted := ConvertAccountToAccountIdWithTableCheck(expr.Right, isSystemAccount, currentAccountName, currentAccountID, tableAliasMap, accountIdResolver)
		if leftConverted || rightConverted {
			return &tree.OrExpr{Left: newLeft, Right: newRight}, true
		}

	case *tree.NotExpr:
		newExpr, converted := ConvertAccountToAccountIdWithTableCheck(expr.Expr, isSystemAccount, currentAccountName, currentAccountID, tableAliasMap, accountIdResolver)
		if converted {
			return &tree.NotExpr{Expr: newExpr}, true
		}

	case *tree.ParenExpr:
		newExpr, converted := ConvertAccountToAccountIdWithTableCheck(expr.Expr, isSystemAccount, currentAccountName, currentAccountID, tableAliasMap, accountIdResolver)
		if converted {
			return &tree.ParenExpr{Expr: newExpr}, true
		}
	}

	return astExpr, false
}

// isAccountColumnFromStatementInfoOrMetric checks if the expression is an account column reference from statement_info or metric table.
// This is used to identify account column comparisons that need to be converted to account_id comparisons
// for compatibility with mo-cloud's business-level usage of the account field.
//
// For table-qualified column names (e.g., s.account or statement_info.account), it checks if the table name/alias
// refers to statement_info or metric table using tableAliasMap. If tableAliasMap is nil, it only checks if table name is "statement_info" or "metric".
// For unqualified column names, it returns true (will be checked by hasStatementInfoOrMetricTable in caller).
func isAccountColumnFromStatementInfoOrMetric(expr tree.Expr, tableAliasMap map[string]bool) bool {
	if unresolvedName, ok := expr.(*tree.UnresolvedName); ok {
		colName := unresolvedName.ColName()
		if !strings.EqualFold(colName, "account") {
			return false
		}
		// If column name has table qualification, check if table refers to statement_info or metric
		if unresolvedName.NumParts >= 2 {
			tblName := unresolvedName.TblName()
			// Check if table name is "statement_info" (case-insensitive)
			if strings.EqualFold(tblName, catalog.MO_STATEMENT) {
				return true
			}
			// Check if table name is "metric" (case-insensitive)
			if strings.EqualFold(tblName, catalog.MO_METRIC) {
				return true
			}
			// If tableAliasMap is provided, check if the table alias refers to statement_info or metric
			if tableAliasMap != nil {
				return tableAliasMap[tblName]
			}
			// If no tableAliasMap and table name is not "statement_info" or "metric", don't convert
			return false
		}
		// For unqualified column names, return true (will be checked by hasStatementInfoOrMetricTable in caller)
		return true
	}
	return false
}

// extractAccountValue extracts the account value from an expression (for string literals).
// This helper function is used to extract account name values from AST expressions
// when converting account comparisons to account_id comparisons for mo-cloud compatibility.
func extractAccountValue(expr tree.Expr) (string, bool) {
	if numVal, ok := expr.(*tree.NumVal); ok {
		if numVal.ValType == tree.P_char {
			return numVal.String(), true
		}
	}
	return "", false
}

const partitionDelimiter = "%!%"

// IsValidNameForPartitionTable
// the name forms the partition table does not have the partitionDelimiter
func IsValidNameForPartitionTable(name string) bool {
	return !strings.Contains(name, partitionDelimiter)
}

// MakeNameOfPartitionTable
// !!!NOTE!!! With assumption: the partition name and the table name does not have partitionDelimiter.
// partition table name format : %!%partition_name%!%table_name
func MakeNameOfPartitionTable(partitionName, tableName string) (bool, string) {
	if strings.Contains(partitionName, partitionDelimiter) ||
		strings.Contains(tableName, partitionDelimiter) {
		return false, ""
	}
	if len(partitionName) == 0 ||
		len(tableName) == 0 {
		return false, ""
	}
	return true, fmt.Sprintf("%s%s%s%s", partitionDelimiter, partitionName, partitionDelimiter, tableName)
}

// SplitNameOfPartitionTable splits the partition table name into partition name and origin table name
func SplitNameOfPartitionTable(name string) (bool, string, string) {
	if !strings.HasPrefix(name, partitionDelimiter) {
		return false, "", ""
	}
	partNameIdx := len(partitionDelimiter)
	if partNameIdx >= len(name) {
		return false, "", ""
	}
	left := name[partNameIdx:]
	secondIdx := strings.Index(left, partitionDelimiter)
	if secondIdx < 0 {
		return false, "", ""
	}

	if secondIdx == 0 {
		return false, "", ""
	}
	partName := left[:secondIdx]

	tableNameIdx := secondIdx + len(partitionDelimiter)
	if tableNameIdx >= len(left) {
		return false, "", ""
	}
	tableName := left[tableNameIdx:]
	return true, partName, tableName
}
