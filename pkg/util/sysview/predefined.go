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

package sysview

import (
	"fmt"
	"strings"

	"github.com/matrixorigin/matrixone/pkg/catalog"
)

// `mysql` database system tables
// They are all Tenant level system tables
var (
	MysqlUserDDL = `CREATE TABLE mysql.user (
			Host char(255)  NOT NULL DEFAULT '',
			User char(32)  NOT NULL DEFAULT '',
			Select_priv varchar(10) NOT NULL DEFAULT 'N',
			Insert_priv varchar(10) NOT NULL DEFAULT 'N',
			Update_priv varchar(10) NOT NULL DEFAULT 'N',
			Delete_priv varchar(10) NOT NULL DEFAULT 'N',
			Create_priv varchar(10) NOT NULL DEFAULT 'N',
			Drop_priv varchar(10)  NOT NULL DEFAULT 'N',
			Reload_priv varchar(10)  NOT NULL DEFAULT 'N',
			Shutdown_priv varchar(10)  NOT NULL DEFAULT 'N',
			Process_priv varchar(10)  NOT NULL DEFAULT 'N',
			File_priv varchar(10)  NOT NULL DEFAULT 'N',
			Grant_priv varchar(10)  NOT NULL DEFAULT 'N',
			References_priv varchar(10)  NOT NULL DEFAULT 'N',
			Index_priv varchar(10)  NOT NULL DEFAULT 'N',
			Alter_priv varchar(10)  NOT NULL DEFAULT 'N',
			Show_db_priv varchar(10)  NOT NULL DEFAULT 'N',
			Super_priv varchar(10)  NOT NULL DEFAULT 'N',
			Create_tmp_table_priv varchar(10)  NOT NULL DEFAULT 'N',
			Lock_tables_priv varchar(10)  NOT NULL DEFAULT 'N',
			Execute_priv varchar(10)  NOT NULL DEFAULT 'N',
			Repl_slave_priv varchar(10)  NOT NULL DEFAULT 'N',
			Repl_client_priv varchar(10)  NOT NULL DEFAULT 'N',
			Create_view_priv varchar(10)  NOT NULL DEFAULT 'N',
			Show_view_priv varchar(10)  NOT NULL DEFAULT 'N',
			Create_routine_priv varchar(10)  NOT NULL DEFAULT 'N',
			Alter_routine_priv varchar(10)  NOT NULL DEFAULT 'N',
			Create_user_priv varchar(10)  NOT NULL DEFAULT 'N',
			Event_priv varchar(10)  NOT NULL DEFAULT 'N',
			Trigger_priv varchar(10)  NOT NULL DEFAULT 'N',
			Create_tablespace_priv varchar(10)  NOT NULL DEFAULT 'N',
			ssl_type varchar(10)  NOT NULL DEFAULT '',
			ssl_cipher blob NOT NULL,
			x509_issuer blob NOT NULL,
			x509_subject blob NOT NULL,
			max_questions int unsigned NOT NULL DEFAULT '0',
			max_updates int unsigned NOT NULL DEFAULT '0',
			max_connections int unsigned NOT NULL DEFAULT '0',
			max_user_connections int unsigned NOT NULL DEFAULT '0',
			plugin char(64)  NOT NULL DEFAULT 'caching_sha2_password',
			authentication_string text ,
			password_expired varchar(10)  NOT NULL DEFAULT 'N',
			password_last_changed timestamp NULL DEFAULT NULL,
			password_lifetime smallint unsigned DEFAULT NULL,
			account_locked varchar(10)  NOT NULL DEFAULT 'N',
			Create_role_priv varchar(10)  NOT NULL DEFAULT 'N',
			Drop_role_priv varchar(10)  NOT NULL DEFAULT 'N',
			Password_reuse_history smallint unsigned DEFAULT NULL,
			Password_reuse_time smallint unsigned DEFAULT NULL,
			Password_require_current varchar(10)  DEFAULT NULL,
			User_attributes json DEFAULT NULL,
			PRIMARY KEY (Host,User)
		  )`

	MysqlDbDDL = `CREATE TABLE mysql.db (
			Host char(255) NOT NULL DEFAULT '',
			Db char(64)  NOT NULL DEFAULT '',
			User char(32)  NOT NULL DEFAULT '',
			Select_priv varchar(10)  NOT NULL DEFAULT 'N',
			Insert_priv varchar(10)  NOT NULL DEFAULT 'N',
			Update_priv varchar(10)  NOT NULL DEFAULT 'N',
			Delete_priv varchar(10)  NOT NULL DEFAULT 'N',
			Create_priv varchar(10)  NOT NULL DEFAULT 'N',
			Drop_priv varchar(10)  NOT NULL DEFAULT 'N',
			Grant_priv varchar(10)  NOT NULL DEFAULT 'N',
			References_priv varchar(10)  NOT NULL DEFAULT 'N',
			Index_priv varchar(10)  NOT NULL DEFAULT 'N',
			Alter_priv varchar(10)  NOT NULL DEFAULT 'N',
			Create_tmp_table_priv varchar(10)  NOT NULL DEFAULT 'N',
			Lock_tables_priv varchar(10)  NOT NULL DEFAULT 'N',
			Create_view_priv varchar(10)  NOT NULL DEFAULT 'N',
			Show_view_priv varchar(10)  NOT NULL DEFAULT 'N',
			Create_routine_priv varchar(10)  NOT NULL DEFAULT 'N',
			Alter_routine_priv varchar(10)  NOT NULL DEFAULT 'N',
			Execute_priv varchar(10)  NOT NULL DEFAULT 'N',
			Event_priv varchar(10)  NOT NULL DEFAULT 'N',
			Trigger_priv varchar(10)  NOT NULL DEFAULT 'N',
			PRIMARY KEY (Host,Db,User),
			KEY User (User)
		  )`

	MysqlProcsPrivDDL = `CREATE TABLE mysql.procs_priv (
			Host char(255)  NOT NULL DEFAULT '',
			Db char(64)  NOT NULL DEFAULT '',
			User char(32)  NOT NULL DEFAULT '',
			Routine_name char(64)  NOT NULL DEFAULT '',
			Routine_type varchar(10)  NOT NULL,
			Grantor varchar(288)  NOT NULL DEFAULT '',
			Proc_priv varchar(10)  NOT NULL DEFAULT '',
			Timestamp timestamp NOT NULL DEFAULT CURRENT_TIMESTAMP ON UPDATE CURRENT_TIMESTAMP,
			PRIMARY KEY (Host,Db,User,Routine_name,Routine_type),
			KEY Grantor (Grantor)
		  )`

	MysqlColumnsPrivDDL = `CREATE TABLE mysql.columns_priv (
			Host char(255)  NOT NULL DEFAULT '',
			Db char(64)  NOT NULL DEFAULT '',
			User char(32)  NOT NULL DEFAULT '',
			Table_name char(64)  NOT NULL DEFAULT '',
			Column_name char(64)  NOT NULL DEFAULT '',
			Timestamp timestamp NOT NULL DEFAULT CURRENT_TIMESTAMP ON UPDATE CURRENT_TIMESTAMP,
			Column_priv varchar(10) NOT NULL DEFAULT '',
			PRIMARY KEY (Host,Db,User,Table_name,Column_name)
		  )`

	MysqlTablesPrivDDL = `CREATE TABLE mysql.tables_priv (
			Host char(255)  NOT NULL DEFAULT '',
			Db char(64)  NOT NULL DEFAULT '',
			User char(32)  NOT NULL DEFAULT '',
			Table_name char(64)  NOT NULL DEFAULT '',
			Grantor varchar(288)  NOT NULL DEFAULT '',
			Timestamp timestamp NOT NULL DEFAULT CURRENT_TIMESTAMP ON UPDATE CURRENT_TIMESTAMP,
			Table_priv varchar(10) NOT NULL DEFAULT '',
			Column_priv varchar(10) NOT NULL DEFAULT '',
			PRIMARY KEY (Host,Db,User,Table_name),
			KEY Grantor (Grantor)
		  )`

	MysqlRoleEdgesDDL = `CREATE TABLE mysql.role_edges (
			FROM_HOST char(255) NOT NULL DEFAULT '',
			FROM_USER char(32) NOT NULL DEFAULT '',
			TO_HOST char(255) NOT NULL DEFAULT '',
			TO_USER char(32) NOT NULL DEFAULT '',
			WITH_ADMIN_OPTION enum('N','Y') NOT NULL DEFAULT 'N',
			PRIMARY KEY (FROM_HOST,FROM_USER,TO_HOST,TO_USER)
		)`
)

// `information_schema` database
// They are all Tenant level system tables/system views
const (
	columnUTF8MB4CharacterSetCases = "WHEN 1 then 'utf8mb4' WHEN 2 then 'utf8mb4' WHEN 3 then 'utf8mb4' else NULL"
	columnUTF8MB4CollationCases    = "WHEN 1 then 'utf8mb4_bin' WHEN 2 then 'utf8mb4_bin' WHEN 3 then 'utf8mb4_general_ci' else NULL"
)

// historicalColumnsDataTypeSQL is the DATA_TYPE expression shipped in v4.2.9.
const historicalColumnsDataTypeSQL = "(case when length(mc.attr_enum) > 0 then " +
	"  (case when mo_show_visible_bin(mc.atttyp,2) = 'GEOMETRY' then " +
	"    upper(case when upper(split_part(mc.attr_enum, ';', 1)) like 'SRID=%' then 'GEOMETRY' else split_part(mc.attr_enum, ';', 1) end) " +
	"  else upper(split_part(mo_show_visible_bin_enum(mc.atttyp, mc.attr_enum), '(', 1)) end) " +
	" else mo_show_visible_bin(mc.atttyp,2) end)"

// InformationSchemaColumnDataTypeSQL reports the connector-visible base type
// for both ordinary and query publication columns. The enum/set formatter
// also consults the encoded type, distinguishing a SET with a single empty
// member from uint64 even when its stored member string is empty.
func InformationSchemaColumnDataTypeSQL(encodedType, members string) string {
	normal := "mo_show_visible_bin(" + encodedType + ",2)"
	declared := "coalesce(mo_show_visible_bin_enum(" + encodedType + "," + members + ")," + normal + ")"
	return "case when " + normal + " = 'BOOL' then 'tinyint' else lower(split_part(split_part(" + declared + ", '(', 1), ' ', 1)) end"
}

// InformationSchemaColumnsDataTypeDDL exposes lowercase base types in COLUMNS.
// Preserve the earlier migration definitions when refreshing DATA_TYPE.
func InformationSchemaColumnsDataTypeDDL() string {
	return strings.Replace(InformationSchemaColumnsDeclaredMetadataDDL(),
		historicalColumnsDataTypeSQL, InformationSchemaColumnDataTypeSQL("mc.atttyp", "mc.attr_enum"), 1)
}

// InformationSchemaColumnsUTF8MB4DDL projects the explicit selector while keeping
// the original view definition available to released catalog migrations.
func InformationSchemaColumnsUTF8MB4DDL() string {
	return strings.NewReplacer(
		"WHEN 1 then 'utf8' else NULL", columnUTF8MB4CharacterSetCases,
		"WHEN 1 then 'utf8_bin' else NULL", columnUTF8MB4CollationCases,
	).Replace(InformationSchemaColumnsDDL)
}

// InformationSchemaColumnCharacterSetSQL uses the same selectors as the 4.2 COLUMNS view.
func InformationSchemaColumnCharacterSetSQL(encodedType string) string {
	return "case internal_column_character_set(" + encodedType + ") WHEN 0 then 'utf8' " + columnUTF8MB4CharacterSetCases + " end"
}

// ColumnCollationSQL reports the legacy selector only for information_schema.
func ColumnCollationSQL(encodedType string, includeLegacy bool) string {
	sql := "case internal_column_character_set(" + encodedType + ") "
	if includeLegacy {
		sql += "WHEN 0 then 'utf8_bin' "
	}
	return sql + columnUTF8MB4CollationCases + " end"
}

// InformationSchemaColumnsDeclaredMetadataDDL publishes label-aware ENUM/SET
// metadata and unbounded generated expressions while keeping historical
// InformationSchemaColumnsDDL and InformationSchemaColumnsUTF8MB4DDL frozen (#31489).
func InformationSchemaColumnsDeclaredMetadataDDL() string {
	return strings.NewReplacer(
		"case internal_column_character_set(mc.atttyp) WHEN 0 then 'utf8' ", "case internal_column_character_set(mc.atttyp, mt.extra_info, mt.rel_createsql, mc.attname) WHEN 1003 then 'utf8' WHEN 1004 then 'utf8' WHEN 1002 then 'utf8mb4' WHEN 1001 then 'latin1' WHEN 0 then 'utf8' ",
		"case internal_column_character_set(mc.atttyp) WHEN 0 then 'utf8_bin' ", "case internal_column_character_set(mc.atttyp, mt.extra_info, mt.rel_createsql, mc.attname) WHEN 1003 then 'utf8_general_ci' WHEN 1004 then 'utf8_unicode_ci' WHEN 1002 then 'utf8mb4_0900_ai_ci' WHEN 1001 then 'latin1_swedish_ci' WHEN 0 then 'utf8_bin' ",
		"and mc.att_relname!=", "and mc.att_is_hidden = 0 and mc.att_relname!=",
		"internal_char_length(mc.atttyp) AS CHARACTER_MAXIMUM_LENGTH,",
		"internal_char_length(mc.atttyp, mc.attr_enum) AS CHARACTER_MAXIMUM_LENGTH,",
		"internal_char_size(mc.atttyp) AS CHARACTER_OCTET_LENGTH,",
		"internal_char_size(mc.atttyp, mc.attr_enum) AS CHARACTER_OCTET_LENGTH,",
		"internal_numeric_precision(mc.atttyp) AS NUMERIC_PRECISION,",
		"internal_numeric_precision(mc.atttyp, mc.attr_enum) AS NUMERIC_PRECISION,",
		"internal_numeric_scale(mc.atttyp) AS NUMERIC_SCALE,",
		"internal_numeric_scale(mc.atttyp, mc.attr_enum) AS NUMERIC_SCALE,",
		"cast(case when mc.attr_has_generated = 1 then ifnull(cast(mo_show_visible_bin(mc.attr_generated, 5) as varchar(500)), '') else '' end as varchar(500)) as GENERATION_EXPRESSION,",
		"case when mc.attr_has_generated = 1 then ifnull(mo_show_visible_bin(mc.attr_generated, 5), '') else '' end as GENERATION_EXPRESSION,",
	).Replace(InformationSchemaColumnsUTF8MB4DDL())
}

var (
	InformationSchemaKeyColumnUsageDDL = fmt.Sprintf(`CREATE VIEW information_schema.KEY_COLUMN_USAGE AS
 SELECT 'def' AS CONSTRAINT_CATALOG, db_name AS CONSTRAINT_SCHEMA,
 constraint_name AS CONSTRAINT_NAME, 'def' AS TABLE_CATALOG,
 db_name AS TABLE_SCHEMA, table_name AS TABLE_NAME, column_name AS COLUMN_NAME,
 row_number() over (partition by db_name,table_name,constraint_name order by column_id) AS ORDINAL_POSITION,
 row_number() over (partition by db_name,table_name,constraint_name order by column_id) AS POSITION_IN_UNIQUE_CONSTRAINT,
 refer_db_name AS REFERENCED_TABLE_SCHEMA, refer_table_name AS REFERENCED_TABLE_NAME,
 refer_column_name AS REFERENCED_COLUMN_NAME FROM mo_catalog.mo_foreign_keys
 UNION ALL
 SELECT 'def', t.reldatabase, i.name, 'def', t.reldatabase, t.relname, i.column_name,
 i.ordinal_position, CAST(NULL AS SIGNED), CAST(NULL AS CHAR(64)),
 CAST(NULL AS CHAR(64)), CAST(NULL AS CHAR(64))
 FROM mo_catalog.mo_indexes i
 JOIN mo_catalog.mo_tables t ON i.table_id = t.rel_id
 JOIN mo_catalog.mo_columns c ON c.att_relname_id = t.rel_id AND c.account_id = t.account_id
  AND c.att_database = t.reldatabase AND c.att_relname = t.relname AND c.attname = i.column_name
 WHERE t.account_id = current_account_id() AND i.type IN ('PRIMARY', 'UNIQUE')
  AND c.att_is_hidden = 0 AND left(t.relname, %d) <> '%s' AND %s
  AND t.relname != '%s' AND t.relkind != '%s'`,
		len(catalog.IndexTableNamePrefix), catalog.IndexTableNamePrefix, catalog.NonTemporaryTableSQLPredicate("t"),
		catalog.MO_ACCOUNT_LOCK, catalog.SystemPartitionRel)

	InformationSchemaColumnsDDL = fmt.Sprintf("CREATE VIEW information_schema.COLUMNS AS select "+
		"'def' as TABLE_CATALOG,"+
		"mc.att_database as TABLE_SCHEMA,"+
		"mc.att_relname AS TABLE_NAME,"+
		"mc.attname AS COLUMN_NAME,"+
		"mc.attnum AS ORDINAL_POSITION,"+
		"mo_show_visible_bin(mc.att_default,1) as COLUMN_DEFAULT,"+
		"(case when mc.attnotnull != 0 then 'NO' else 'YES' end) as IS_NULLABLE,"+
		"(case when length(mc.attr_enum) > 0 then "+
		"  (case when mo_show_visible_bin(mc.atttyp,2) = 'GEOMETRY' then "+
		"    upper(case when upper(split_part(mc.attr_enum, ';', 1)) like 'SRID=%%' then 'GEOMETRY' else split_part(mc.attr_enum, ';', 1) end) "+
		"  else upper(split_part(mo_show_visible_bin_enum(mc.atttyp, mc.attr_enum), '(', 1)) end) "+
		" else mo_show_visible_bin(mc.atttyp,2) end) as DATA_TYPE,"+
		"internal_char_length(mc.atttyp) AS CHARACTER_MAXIMUM_LENGTH,"+
		"internal_char_size(mc.atttyp) AS CHARACTER_OCTET_LENGTH,"+
		"internal_numeric_precision(mc.atttyp) AS NUMERIC_PRECISION,"+
		"internal_numeric_scale(mc.atttyp) AS NUMERIC_SCALE,"+
		"internal_datetime_scale(mc.atttyp) AS DATETIME_PRECISION,"+
		"(case internal_column_character_set(mc.atttyp) WHEN 0 then 'utf8' WHEN 1 then 'utf8' else NULL end) AS CHARACTER_SET_NAME,"+
		"(case internal_column_character_set(mc.atttyp) WHEN 0 then 'utf8_bin' WHEN 1 then 'utf8_bin' else NULL end) AS COLLATION_NAME,"+
		"(case when length(mc.attr_enum) > 0 then mo_show_visible_bin_enum(mc.atttyp, mc.attr_enum) else mo_show_visible_bin(mc.atttyp,3) end) as COLUMN_TYPE,"+
		"case when mc.att_constraint_type = 'p' then 'PRI' when mo_show_col_unique(mt.`constraint`, mc.attname) then 'UNI' else '' end as COLUMN_KEY,"+
		"cast(case when mc.att_is_auto_increment = 1 then 'auto_increment' when mc.attr_has_generated = 1 then ifnull(mo_show_visible_bin(mc.attr_generated, 6), '') else '' end as varchar(24)) as EXTRA,"+
		"'select,insert,update,references' as `PRIVILEGES`,"+
		"mc.att_comment as COLUMN_COMMENT,"+
		"cast(case when mc.attr_has_generated = 1 then ifnull(cast(mo_show_visible_bin(mc.attr_generated, 5) as varchar(500)), '') else '' end as varchar(500)) as GENERATION_EXPRESSION,"+
		"(case when upper(mo_show_visible_bin(mc.atttyp,3)) like '%% SRID %%' "+
		" then cast(split_part(upper(mo_show_visible_bin(mc.atttyp,3)), ' SRID ', 2) as bigint) else NULL end) as SRS_ID "+
		"from mo_catalog.mo_columns mc join mo_catalog.mo_tables mt ON mc.account_id = mt.account_id AND mc.att_database = mt.reldatabase AND mc.att_relname = mt.relname "+
		"where mc.account_id = current_account_id() "+
		"and mc.att_relname!='%s' and mc.att_relname not like '%s' and mc.attname != '%s' and mc.att_relname not like '%s' and mc.att_relname != '%s' and %s",
		catalog.MOAutoIncrTable, catalog.PrefixPriColName+"%", catalog.Row_ID, catalog.PartitionSubTableWildcard, catalog.MO_ACCOUNT_LOCK, catalog.NonTemporaryTableSQLPredicate("mt"))

	InformationSchemaProfilingDDL = "CREATE TABLE information_schema.PROFILING (" +
		"QUERY_ID int NOT NULL DEFAULT '0'," +
		"SEQ int NOT NULL DEFAULT '0'," +
		"STATE varchar(30) NOT NULL DEFAULT ''," +
		"DURATION decimal(9,6) NOT NULL DEFAULT '0.000000'," +
		"CPU_USER decimal(9,6) DEFAULT NULL," +
		"CPU_SYSTEM decimal(9,6) DEFAULT NULL," +
		"CONTEXT_VOLUNTARY int DEFAULT NULL," +
		"CONTEXT_INVOLUNTARY int DEFAULT NULL," +
		"BLOCK_OPS_IN int DEFAULT NULL," +
		"BLOCK_OPS_OUT int DEFAULT NULL," +
		"MESSAGES_SENT int DEFAULT NULL," +
		"MESSAGES_RECEIVED int DEFAULT NULL," +
		"PAGE_FAULTS_MAJOR int DEFAULT NULL," +
		"PAGE_FAULTS_MINOR int DEFAULT NULL," +
		"SWAPS int DEFAULT NULL," +
		"SOURCE_FUNCTION varchar(30) DEFAULT NULL," +
		"SOURCE_FILE varchar(20) DEFAULT NULL," +
		"SOURCE_LINE int DEFAULT NULL" +
		")"

	// InformationSchemaProcesslistDDL is the historical v1.2.0 definition.
	InformationSchemaProcesslistDDL = fmt.Sprintf("CREATE VIEW %s.PROCESSLIST AS "+
		"select node_id, conn_id, session_id, account, user, host, db, "+
		"session_start, command, info, txn_id, statement_id, statement_type, "+
		"query_type, sql_source_type, query_start, client_host, role, proxy_host "+
		"from PROCESSLIST() A", InformationDBConst)

	InformationSchemaProcesslistWithIDDDL = fmt.Sprintf("CREATE VIEW %s.PROCESSLIST AS "+
		"select node_id, conn_id, session_id, account, user, host, db, "+
		"session_start, command, info, txn_id, statement_id, statement_type, "+
		"query_type, sql_source_type, query_start, client_host, role, proxy_host, conn_id AS ID "+
		"from PROCESSLIST() A", InformationDBConst)

	InformationSchemaUserPrivilegesDDL = "CREATE TABLE information_schema.USER_PRIVILEGES (" +
		"GRANTEE varchar(292) NOT NULL DEFAULT ''," +
		"TABLE_CATALOG varchar(512) NOT NULL DEFAULT ''," +
		"PRIVILEGE_TYPE varchar(64) NOT NULL DEFAULT ''," +
		"IS_GRANTABLE varchar(3) NOT NULL DEFAULT ''" +
		")"

	// SCHEMATA reports the charset and collation declared in each database's
	// persisted CREATE DATABASE statement.
	InformationSchemaSchemataDDL = informationSchemaSchemataDDL()

	InformationSchemaCharacterSetsDDL = "CREATE TABLE information_schema.CHARACTER_SETS (" +
		"CHARACTER_SET_NAME varchar(64)," +
		"DEFAULT_COLLATE_NAME varchar(64)," +
		"DESCRIPTION varchar(2048)," +
		"MAXLEN int unsigned" +
		")"

	InformationSchemaCharacterSetsData = "INSERT INTO information_schema.CHARACTER_SETS VALUES " +
		"('binary','binary','Binary pseudo charset',1)," +
		"('utf8','utf8_bin','UTF-8 Unicode',4)," +
		"('utf8mb4','utf8mb4_0900_ai_ci','UTF-8 Unicode',4)"

	InformationSchemaTriggersDDL = "CREATE TABLE information_schema.TRIGGERS (" +
		"TRIGGER_CATALOG varchar(64)," +
		"TRIGGER_SCHEMA varchar(64)," +
		"TRIGGER_NAME varchar(64)," +
		"EVENT_MANIPULATION varchar(10)," +
		"EVENT_OBJECT_CATALOG varchar(64)," +
		"EVENT_OBJECT_SCHEMA varchar(64)," +
		"EVENT_OBJECT_TABLE varchar(64)," +
		"ACTION_ORDER int unsigned," +
		"ACTION_CONDITION binary(0)," +
		"ACTION_STATEMENT longtext," +
		"ACTION_ORIENTATION varchar(3)," +
		"ACTION_TIMING varchar(10)," +
		"ACTION_REFERENCE_OLD_TABLE binary(0)," +
		"ACTION_REFERENCE_NEW_TABLE binary(0)," +
		"ACTION_REFERENCE_OLD_ROW varchar(3)," +
		"ACTION_REFERENCE_NEW_ROW varchar(3)," +
		"CREATED timestamp(2)," +
		"SQL_MODE varchar(10)," +
		"DEFINER varchar(288)," +
		"CHARACTER_SET_CLIENT varchar(64)," +
		"COLLATION_CONNECTION varchar(64)," +
		"DATABASE_COLLATION varchar(64)" +
		")"

	InformationSchemaTablesDDL = fmt.Sprintf("CREATE VIEW information_schema.TABLES AS "+
		"SELECT 'def' AS TABLE_CATALOG,"+
		"reldatabase AS TABLE_SCHEMA,"+
		"relname AS TABLE_NAME,"+
		"(case when relkind = 'v' and (reldatabase='mo_catalog' or reldatabase='information_schema') then 'SYSTEM VIEW' "+
		"when relkind = 'v'  then 'VIEW' "+
		"when relkind = 'e' then 'EXTERNAL TABLE' "+
		"when relkind = 'r' then 'BASE TABLE' "+
		"else 'INTERNAL TABLE' end) AS TABLE_TYPE,"+
		"if(relkind = 'r','Tae',NULL) AS ENGINE,"+
		"if(relkind = 'v',NULL,10) AS VERSION,"+
		"'Compressed' AS ROW_FORMAT,"+
		"if(relkind = 'v', NULL, 0) AS TABLE_ROWS,"+
		"if(relkind = 'v', NULL, 0) AS AVG_ROW_LENGTH,"+
		"if(relkind = 'v', NULL, 0) AS DATA_LENGTH,"+
		"if(relkind = 'v', NULL, 0) AS MAX_DATA_LENGTH,"+
		"if(relkind = 'v', NULL, 0) AS INDEX_LENGTH,"+
		"if(relkind = 'v', NULL, 0) AS DATA_FREE,"+
		"if(relkind = 'v', NULL, internal_auto_increment(reldatabase, relname)) AS `AUTO_INCREMENT`,"+
		"created_time AS CREATE_TIME,"+
		"if(relkind = 'v', NULL, created_time) AS UPDATE_TIME,"+
		"if(relkind = 'v', NULL, created_time) AS CHECK_TIME,"+
		"if(relkind = 'v', NULL, 'utf8mb4_0900_ai_ci') AS TABLE_COLLATION,"+
		"if(relkind = 'v', NULL, 0) AS CHECKSUM,"+
		"if(relkind = 'v', NULL, if(partitioned = 0, '', cast('partitioned' as varchar(256)))) AS CREATE_OPTIONS,"+
		"cast(if(relkind = 'v', 'VIEW', rel_comment) as text) AS TABLE_COMMENT "+
		"FROM mo_catalog.mo_tables tbl "+
		"WHERE tbl.account_id = current_account_id() and tbl.relname not like '%s' and %s and tbl.relname != '%s' and tbl.relkind != '%s'",
		catalog.IndexTableNamePrefix+"%", catalog.NonTemporaryTableSQLPredicate("tbl"), catalog.MO_ACCOUNT_LOCK, catalog.SystemPartitionRel)

	InformationSchemaPartitionsDDL = "CREATE VIEW information_schema.`PARTITIONS` AS " +
		"SELECT " +
		"'def' AS `TABLE_CATALOG`," +
		"`tbl`.`reldatabase` AS `TABLE_SCHEMA`," +
		"`tbl`.`relname` AS `TABLE_NAME`," +
		"`pt`.`partition_name` AS `PARTITION_NAME`," +
		"NULL AS `SUBPARTITION_NAME`," +
		"(`pt`.`partition_ordinal_position` + 1) AS `PARTITION_ORDINAL_POSITION`," +
		"NULL AS `SUBPARTITION_ORDINAL_POSITION`," +
		"(case `meta`.`partition_method` " +
		"when 'Key' then NULL " +
		"when 'LinearKey' then 'LINEAR KEY' " +
		"when 'Hash' then 'HASH' " +
		"when 'LinearHash' then 'LINEAR HASH' " +
		"when 'Range' then (case when `meta`.`partition_description` like '%columns%' then 'RANGE COLUMNS' else 'RANGE' end) " +
		"when 'List' then 'LIST' " +
		"else NULL end) AS `PARTITION_METHOD`," +
		"NULL AS `SUBPARTITION_METHOD`," +
		"(case when `meta`.`partition_description` like '%(%' then " +
		"  replace( " +
		"    substring( " +
		"      `meta`.`partition_description`, " +
		"      locate('(', `meta`.`partition_description`) + 1, " +
		"      (length(`meta`.`partition_description`) - locate(')', reverse(`meta`.`partition_description`)) + 1) - locate('(', `meta`.`partition_description`) - 1 " +
		"    ), '`', '' " +
		"  ) " +
		"when `meta`.`partition_description` like '%)' then " +
		"  replace(`meta`.`partition_description`, '`', '') " +
		"else `meta`.`partition_description` end) AS `PARTITION_EXPRESSION`," +
		"NULL AS `SUBPARTITION_EXPRESSION`," +
		"(case when `pt`.`partition_expression_str` like 'values less than%' then " +
		"  substring(`pt`.`partition_expression_str`, locate('(', `pt`.`partition_expression_str`) + 1, " +
		"    locate(')', `pt`.`partition_expression_str`) - locate('(', `pt`.`partition_expression_str`) - 1" +
		"  ) " +
		"when `pt`.`partition_expression_str` like 'values in%' then " +
		"  `pt`.`partition_expression_str` " +
		"else `pt`.`partition_expression_str` end) AS `PARTITION_DESCRIPTION`," +
		"mo_table_rows(`tbl`.`reldatabase`, coalesce(`pt`.`partition_table_name`, `tbl`.`relname`)) AS `TABLE_ROWS`," +
		"0 AS `AVG_ROW_LENGTH`," +
		"mo_table_size(`tbl`.`reldatabase`, coalesce(`pt`.`partition_table_name`, `tbl`.`relname`)) AS `DATA_LENGTH`," +
		"0 AS `MAX_DATA_LENGTH`," +
		"0 AS `INDEX_LENGTH`," +
		"0 AS `DATA_FREE`," +
		"`tbl`.`created_time` AS `CREATE_TIME`," +
		"NULL AS `UPDATE_TIME`," +
		"NULL AS `CHECK_TIME`," +
		"NULL AS `CHECKSUM`," +
		"''  AS `PARTITION_COMMENT`," +
		"'default' AS `NODEGROUP`," +
		"NULL AS `TABLESPACE_NAME` " +
		"FROM `mo_catalog`.`mo_tables` `tbl` " +
		"LEFT JOIN `mo_catalog`.`mo_partition_metadata` `meta` ON `meta`.`table_id` = `tbl`.`rel_id` " +
		"LEFT JOIN `mo_catalog`.`mo_partition_tables` `pt` ON `pt`.`primary_table_id` = `tbl`.`rel_id` " +
		"WHERE `tbl`.`account_id` = current_account_id()" +
		" and tbl.relkind in ('r','v') and left(tbl.relname, " + fmt.Sprint(len(catalog.IndexTableNamePrefix)) + ") <> '" + catalog.IndexTableNamePrefix + "' " +
		"and tbl.relname != '" + catalog.MO_ACCOUNT_LOCK + "' and " + catalog.NonTemporaryTableSQLPredicate("tbl") +
		" and (tbl.partitioned = 0 or pt.primary_table_id is not null)"

	// AS and WITH may abut parentheses. Capture those delimiters so replacing
	// the header and trailing CHECK OPTION does not discard part of the SELECT.
	// A closing string or identifier quote is a token boundary even without whitespace.
	// Capture it like ')' so removing the suffix keeps the SELECT intact.
	viewQuotedIdentifier = "(?:`(?:[^`]|``)*`|\"(?:[^\"]|\"\")*\")"
	viewCheckBoundary    = "(?:[[:space:]]+|([)''`\"]))"
	viewCheckSuffix      = "[[:space:]]+check[[:space:]]+option[[:space:]]*;?[[:space:]]*$"
	viewCheckPattern     = viewCheckBoundary + "with(?:[[:space:]]+(?:local|cascaded))?" + viewCheckSuffix
	viewHeaderPattern    = "^[[:space:]]*(?:create|alter)[[:space:]]+(?:" + viewQuotedIdentifier + "|[^`\"])*?(?:[[:space:]]|[)]|" + viewQuotedIdentifier + ")as(?:[[:space:]]+|([(]))"

	viewSQLExpr = "_mo_view_sql(tbl.rel_createsql, coalesce(tbl.viewdef, ''))"

	InformationSchemaViewsDDL = "CREATE VIEW information_schema.VIEWS AS " +
		"SELECT 'def' AS `TABLE_CATALOG`," +
		"tbl.reldatabase AS `TABLE_SCHEMA`," +
		"tbl.relname AS `TABLE_NAME`," +
		"regexp_replace(nullif(" + viewSQLExpr + ", ''), '(?is)" + viewHeaderPattern + "|" + viewCheckPattern + "|;[[:space:]]*$', '$1$2') AS `VIEW_DEFINITION`," +
		"case when regexp_like(" + viewSQLExpr + ", '(?i)" + viewCheckBoundary + "with[[:space:]]+local" + viewCheckSuffix + "') then 'LOCAL' " +
		"when regexp_like(" + viewSQLExpr + ", '(?i)" + viewCheckPattern + "') then 'CASCADED' else 'NONE' end AS `CHECK_OPTION`," +
		"'YES' AS `IS_UPDATABLE`," +
		"usr.user_name + '@' + usr.user_host AS `DEFINER`," +
		"'DEFINER' AS `SECURITY_TYPE`," +
		"'utf8mb4' AS `CHARACTER_SET_CLIENT`," +
		"'utf8mb4_0900_ai_ci' AS `COLLATION_CONNECTION` " +
		"FROM mo_catalog.mo_tables tbl LEFT JOIN mo_catalog.mo_user usr ON tbl.creator = usr.user_id " +
		"WHERE tbl.account_id = current_account_id() and tbl.relkind = 'v' and tbl.reldatabase != 'information_schema'"

	// IndexCollationExpr is shared with SHOW INDEX. Old index definitions
	// have no key_part_order and retain the default ascending report.
	IndexCollationExpr = "case when substring(json_unquote(json_extract(nullif(`idx`.`algo_params`, ''), '$." + catalog.IndexAlgoParamKeyPartOrder +
		"')), `idx`.`ordinal_position`, 1) = 'D' then 'D' else 'A' end"

	InformationSchemaStatisticsDDL = fmt.Sprintf("CREATE VIEW information_schema.`STATISTICS` AS "+
		"select 'def' AS `TABLE_CATALOG`,"+
		"`tbl`.`reldatabase` AS `TABLE_SCHEMA`,"+
		"`tbl`.`relname` AS `TABLE_NAME`,"+
		"if(((`idx`.`type` = 'PRIMARY') or (`idx`.`type` = 'UNIQUE')),0,1) AS `NON_UNIQUE`,"+
		"`tbl`.`reldatabase` AS `INDEX_SCHEMA`,"+
		"`idx`.`name` AS `INDEX_NAME`,"+
		"`idx`.`ordinal_position` AS `SEQ_IN_INDEX`,"+
		"`idx`.`column_name` AS `COLUMN_NAME`,"+
		IndexCollationExpr+" AS `COLLATION`,"+
		"0 AS `CARDINALITY`,"+
		"NULL AS `SUB_PART`,"+
		"NULL AS `PACKED`,"+
		"if((`tcl`.`attnotnull` = 0),'YES','') AS `NULLABLE`,"+
		"`idx`.`algo` AS `INDEX_TYPE`,"+
		"if(((`idx`.`type` = 'PRIMARY') or (`idx`.`type` = 'UNIQUE')),'','') AS `COMMENT`,"+
		"`idx`.`comment` AS `INDEX_COMMENT`,"+
		"if(`idx`.`is_visible`,'YES','NO') AS `IS_VISIBLE`,"+
		"NULL AS `EXPRESSION` "+
		"from (`mo_catalog`.`mo_indexes` `idx` "+
		"join `mo_catalog`.`mo_tables` `tbl` on (`idx`.`table_id` = `tbl`.`rel_id`)) "+
		"join `mo_catalog`.`mo_columns` `tcl` on (`idx`.`table_id` = `tcl`.`att_relname_id` and `idx`.`column_name` = `tcl`.`attname` "+
		"and `tcl`.`account_id` = `tbl`.`account_id` and `tcl`.`att_database` = `tbl`.`reldatabase` and `tcl`.`att_relname` = `tbl`.`relname`) "+
		"where `tbl`.`account_id` = current_account_id() and %s", catalog.NonTemporaryTableSQLPredicate("tbl"))

	// InformationSchemaStatisticsPrefixSubPartDDL reports retained prefix lengths
	// from mo_indexes.algo_params while keeping InformationSchemaStatisticsDDL frozen (#31489).
	InformationSchemaStatisticsPrefixSubPartDDL = strings.NewReplacer(
		"NULL AS `SUB_PART`,",
		"mo_index_sub_part(`idx`.`algo_params`, `idx`.`column_name`) AS `SUB_PART`,",
	).Replace(InformationSchemaStatisticsDDL)

	InformationSchemaCheckConstraintsDDL = "CREATE VIEW information_schema.CHECK_CONSTRAINTS AS " +
		"SELECT cc.constraint_catalog AS CONSTRAINT_CATALOG, cc.constraint_schema AS CONSTRAINT_SCHEMA, " +
		"cc.constraint_name AS CONSTRAINT_NAME, concat('(',cc.check_clause,')') AS CHECK_CLAUSE FROM mo_check_constraints() cc"

		// Catalog FK rows carry names, but their object IDs may be zero.
	// Match the full key in the referenced table, not a same-named
	// column from another table. Prefer PRIMARY for equivalent keys.
	InformationSchemaReferentialConstraintsDDL = `CREATE VIEW information_schema.REFERENTIAL_CONSTRAINTS AS
WITH fk AS (
    SELECT db_name, table_name, constraint_name, refer_db_name, refer_table_name,
           on_update, on_delete, refer_column_name,
           count(*) OVER (PARTITION BY db_name, table_name, constraint_name) AS width_fk
    FROM mo_catalog.mo_foreign_keys
), key_cols AS (
    SELECT t.reldatabase, t.relname, i.name, i.column_name,
           count(*) OVER (PARTITION BY i.table_id, i.id) AS width_key
    FROM mo_catalog.mo_tables t JOIN mo_catalog.mo_indexes i ON t.rel_id = i.table_id
    WHERE t.account_id = current_account_id() AND i.type IN ('PRIMARY','UNIQUE')
), matches_fk AS (
    SELECT fk.db_name, fk.table_name, fk.constraint_name, fk.refer_db_name, fk.refer_table_name,
           fk.on_update, fk.on_delete, k.name,
           count(k.column_name) = fk.width_fk AND k.width_key = fk.width_fk AS exact_match
    FROM fk LEFT JOIN key_cols k ON k.reldatabase = fk.refer_db_name
        AND k.relname = fk.refer_table_name AND k.column_name = fk.refer_column_name
    GROUP BY fk.db_name, fk.table_name, fk.constraint_name, fk.refer_db_name, fk.refer_table_name,
             fk.on_update, fk.on_delete, k.name, fk.width_fk, k.width_key
)
SELECT 'def' AS CONSTRAINT_CATALOG, db_name AS CONSTRAINT_SCHEMA, constraint_name AS CONSTRAINT_NAME,
       'def' AS UNIQUE_CONSTRAINT_CATALOG, refer_db_name AS UNIQUE_CONSTRAINT_SCHEMA,
       coalesce(max(case when exact_match and name = 'PRIMARY' then name end),
                min(case when exact_match then name end)) AS UNIQUE_CONSTRAINT_NAME,
       'NONE' AS MATCH_OPTION, case when on_update = '' then 'NO ACTION' else replace(on_update, '_', ' ') end AS UPDATE_RULE,
       case when on_delete = '' then 'NO ACTION' else replace(on_delete, '_', ' ') end AS DELETE_RULE, table_name AS TABLE_NAME,
       refer_table_name AS REFERENCED_TABLE_NAME
FROM matches_fk
GROUP BY db_name, table_name, constraint_name, refer_db_name, refer_table_name, on_update, on_delete`

	InformationSchemaEnginesDDL = "CREATE TABLE information_schema.ENGINES (" +
		"ENGINE varchar(64)," +
		"SUPPORT varchar(8)," +
		"COMMENT varchar(160)," +
		"TRANSACTIONS varchar(3)," +
		"XA varchar(3)," +
		"SAVEPOINTS varchar(3)" +
		")"

	InformationSchemaRoutinesDDL = "CREATE TABLE information_schema.ROUTINES (" +
		"SPECIFIC_NAME varchar(64)," +
		"ROUTINE_CATALOG varchar(64)," +
		"ROUTINE_SCHEMA varchar(64)," +
		"ROUTINE_NAME varchar(64)," +
		"ROUTINE_TYPE varchar(10)," +
		"DATA_TYPE  longtext," +
		"CHARACTER_MAXIMUM_LENGTH bigint," +
		"CHARACTER_OCTET_LENGTH bigint," +
		"NUMERIC_PRECISION int unsigned," +
		"NUMERIC_SCALE int unsigned," +
		"DATETIME_PRECISION int unsigned," +
		"CHARACTER_SET_NAME varchar(64)," +
		"COLLATION_NAME varchar(64)," +
		"DTD_IDENTIFIER longtext," +
		"ROUTINE_BODY varchar(3)," +
		"ROUTINE_DEFINITION longtext," +
		"EXTERNAL_NAME binary(0)," +
		"EXTERNAL_LANGUAGE varchar(64)," +
		"PARAMETER_STYLE varchar(3)," +
		"IS_DETERMINISTIC varchar(3)," +
		"SQL_DATA_ACCESS varchar(10)," +
		"SQL_PATH varchar(1000)," +
		"SECURITY_TYPE varchar(10)," +
		"CREATED timestamp," +
		"LAST_ALTERED timestamp," +
		"SQL_MODE varchar(1000)," +
		"ROUTINE_COMMENT text," +
		"DEFINER varchar(288)," +
		"CHARACTER_SET_CLIENT varchar(64)," +
		"COLLATION_CONNECTION varchar(64)," +
		"DATABASE_COLLATION  varchar(64)" +
		")"

	InformationSchemaParametersDDL = "CREATE TABLE information_schema.PARAMETERS (" +
		"SPECIFIC_CATALOG varchar(64)," +
		"SPECIFIC_SCHEMA varchar(64)," +
		"SPECIFIC_NAME varchar(64)," +
		"ORDINAL_POSITION bigint unsigned," +
		"PARAMETER_MODE varchar(5)," +
		"PARAMETER_NAME varchar(64)," +
		"DATA_TYPE longtext," +
		"CHARACTER_MAXIMUM_LENGTH bigint," +
		"CHARACTER_OCTET_LENGTH bigint," +
		"NUMERIC_PRECISION int unsigned," +
		"NUMERIC_SCALE bigint," +
		"DATETIME_PRECISION int unsigned," +
		"CHARACTER_SET_NAME varchar(64)," +
		"COLLATION_NAME varchar(64)," +
		"DTD_IDENTIFIER mediumtext," +
		"ROUTINE_TYPE  varchar(64)" +
		")"

	InformationSchemaKeywordsDDL = "CREATE TABLE information_schema.KEYWORDS (" +
		"WORD varchar(64)," +
		"RESERVED int unsigned" +
		")"

	InformationSchemaSchemaPrivilegesDDL = "CREATE TABLE information_schema.`SCHEMA_PRIVILEGES` (" +
		"`GRANTEE` varchar(292) NOT NULL DEFAULT ''," +
		"`TABLE_CATALOG` varchar(512) NOT NULL DEFAULT ''," +
		"`TABLE_SCHEMA` varchar(64) NOT NULL DEFAULT ''," +
		"`PRIVILEGE_TYPE` varchar(64) NOT NULL DEFAULT ''," +
		"`IS_GRANTABLE` varchar(3) NOT NULL DEFAULT ''" +
		")"

	InformationSchemaTablePrivilegesDDL = "CREATE TABLE information_schema.`TABLE_PRIVILEGES` (" +
		"`GRANTEE` varchar(292) NOT NULL DEFAULT ''," +
		"`TABLE_CATALOG` varchar(512) NOT NULL DEFAULT ''," +
		"`TABLE_SCHEMA` varchar(64) NOT NULL DEFAULT ''," +
		"`TABLE_NAME` varchar(64) NOT NULL DEFAULT ''," +
		"`PRIVILEGE_TYPE` varchar(64) NOT NULL DEFAULT ''," +
		"`IS_GRANTABLE` varchar(3) NOT NULL DEFAULT ''" +
		")"

	InformationSchemaColumnPrivilegesDDL = "CREATE TABLE information_schema.`COLUMN_PRIVILEGES` (" +
		"`GRANTEE` varchar(292) NOT NULL DEFAULT ''," +
		"`TABLE_CATALOG` varchar(512) NOT NULL DEFAULT ''," +
		"`TABLE_SCHEMA` varchar(64) NOT NULL DEFAULT ''," +
		"`TABLE_NAME` varchar(64) NOT NULL DEFAULT ''," +
		"`COLUMN_NAME` varchar(64) NOT NULL DEFAULT ''," +
		"`PRIVILEGE_TYPE` varchar(64) NOT NULL DEFAULT ''," +
		"`IS_GRANTABLE` varchar(3) NOT NULL DEFAULT ''" +
		")"

	InformationSchemaCollationsDDL = "CREATE TABLE information_schema.COLLATIONS (" +
		"COLLATION_NAME varchar(64) NOT NULL," +
		"CHARACTER_SET_NAME varchar(64) NOT NULL," +
		"ID bigint unsigned NOT NULL DEFAULT 0," +
		"IS_DEFAULT varchar(3) NOT NULL DEFAULT ''," +
		"IS_COMPILED varchar(3) NOT NULL DEFAULT ''," +
		"SORTLEN int unsigned NOT NULL," +
		"PAD_ATTRIBUTE enum('PAD SPACE','NO PAD') NOT NULL" +
		")"

	InformationSchemaCollationsData = informationSchemaCollationsDataSQL()

	// MySQL exposes the collation-to-character-set mapping as a separate
	// information_schema object.  Keep it derived from COLLATIONS so the two
	// metadata surfaces cannot disagree when collation rows are populated.
	InformationSchemaCollationCharacterSetApplicabilityDDL = "CREATE VIEW information_schema.COLLATION_CHARACTER_SET_APPLICABILITY AS " +
		"SELECT COLLATION_NAME, CHARACTER_SET_NAME " +
		"FROM information_schema.COLLATIONS"

	// MatrixOne does not collect MySQL ANALYZE TABLE histograms. Exporters
	// enumerate this view to decide which histogram definitions to emit.
	InformationSchemaColumnStatisticsDDL = "CREATE VIEW information_schema.COLUMN_STATISTICS AS " +
		"SELECT CAST(NULL AS CHAR(64)) AS SCHEMA_NAME, CAST(NULL AS CHAR(64)) AS TABLE_NAME, " +
		"CAST(NULL AS CHAR(64)) AS COLUMN_NAME, CAST(NULL AS JSON) AS HISTOGRAM WHERE FALSE"

	InformationSchemaTableConstraintsDDL = fmt.Sprintf("CREATE VIEW information_schema.TABLE_CONSTRAINTS AS SELECT "+
		"'def' AS CONSTRAINT_CATALOG, "+
		"tbl.reldatabase AS CONSTRAINT_SCHEMA, "+
		"idx.name AS CONSTRAINT_NAME, "+
		"tbl.reldatabase AS TABLE_SCHEMA, "+
		"tbl.relname AS TABLE_NAME, "+
		"idx.type AS CONSTRAINT_TYPE, "+
		"'YES' AS ENFORCED "+
		"FROM mo_catalog.mo_indexes idx "+
		"join mo_catalog.mo_tables tbl on idx.table_id = tbl.rel_id "+
		"where %s UNION ALL "+
		"SELECT DISTINCT 'def', fk.db_name, fk.constraint_name, fk.db_name, fk.table_name, 'FOREIGN KEY', 'YES' "+
		"FROM mo_catalog.mo_foreign_keys fk JOIN mo_catalog.mo_tables tbl "+
		"ON tbl.reldatabase = fk.db_name AND tbl.relname = fk.table_name "+
		"WHERE tbl.account_id = current_account_id() AND %[1]s UNION ALL "+
		"SELECT cc.constraint_catalog, cc.constraint_schema, cc.constraint_name, cc.constraint_schema, "+
		"cc.table_name, cc.constraint_type, cc.enforced FROM mo_check_constraints() cc", catalog.NonTemporaryTableSQLPredicate("tbl"))

	InformationSchemaEventsDDL = "CREATE TABLE information_schema.EVENTS (" +
		"EVENT_CATALOG varchar(64)," +
		"EVENT_SCHEMA varchar(64)," +
		"EVENT_NAME varchar(64) NOT NULL," +
		"`DEFINER` varchar(288) NOT NULL," +
		"TIME_ZONE varchar(64) NOT NULL," +
		"EVENT_BODY varchar(3) NOT NULL DEFAULT ''," +
		"EVENT_DEFINITION longtext NOT NULL," +
		"EVENT_TYPE varchar(9) NOT NULL DEFAULT ''," +
		"EXECUTE_AT datetime," +
		"INTERVAL_VALUE varchar(256)," +
		"INTERVAL_FIELD enum('YEAR','QUARTER','MONTH','DAY','HOUR','MINUTE','WEEK','SECOND','MICROSECOND','YEAR_MONTH','DAY_HOUR','DAY_MINUTE','DAY_SECOND','HOUR_MINUTE','HOUR_SECOND','MINUTE_SECOND','DAY_MICROSECOND','HOUR_MICROSECOND','MINUTE_MICROSECOND','SECOND_MICROSECOND')," +
		"SQL_MODE varchar(64) NOT NULL," +
		"STARTS datetime," +
		"ENDS datetime," +
		"STATUS varchar(21) NOT NULL DEFAULT ''," +
		"ON_COMPLETION varchar(12) NOT NULL DEFAULT ''," +
		"CREATED timestamp NOT NULL," +
		"LAST_ALTERED timestamp NOT NULL," +
		"LAST_EXECUTED datetime," +
		"EVENT_COMMENT varchar(2048) NOT NULL," +
		"ORIGINATOR int unsigned NOT NULL," +
		"CHARACTER_SET_CLIENT varchar(64) NOT NULL," +
		"COLLATION_CONNECTION varchar(64) NOT NULL," +
		"DATABASE_COLLATION varchar(64) NOT NULL" +
		")"

	InformationSchemaFilesDDL = "CREATE TABLE information_schema.FILES (" +
		"FILE_ID  bigint NOT NULL," +
		"FILE_NAME  text NOT NULL," +
		"FILE_TYPE  varchar(256)," +
		"TABLESPACE_NAME  varchar(268) NOT NULL," +
		"TABLE_CATALOG  char(0) NOT NULL," +
		"TABLE_SCHEMA  binary(0)," +
		"TABLE_NAME  binary(0)," +
		"LOGFILE_GROUP_NAME  varchar(256)," +
		"LOGFILE_GROUP_NUMBER  bigint," +
		"ENGINE  varchar(64) NOT NULL," +
		"FULLTEXT_KEYS  binary(0)," +
		"DELETED_ROWS  binary(0)," +
		"UPDATE_COUNT  binary(0)," +
		"FREE_EXTENTS  bigint," +
		"TOTAL_EXTENTS  bigint," +
		"EXTENT_SIZE  bigint," +
		"INITIAL_SIZE  bigint," +
		"MAXIMUM_SIZE  bigint," +
		"AUTOEXTEND_SIZE  bigint," +
		"CREATION_TIME  binary(0)," +
		"LAST_UPDATE_TIME  binary(0)," +
		"LAST_ACCESS_TIME  binary(0)," +
		"RECOVER_TIME  binary(0)," +
		"TRANSACTION_COUNTER  binary(0)," +
		"VERSION  bigint," +
		"ROW_FORMAT  varchar(256)," +
		"TABLE_ROWS  binary(0)," +
		"AVG_ROW_LENGTH  binary(0)," +
		"DATA_LENGTH  binary(0)," +
		"MAX_DATA_LENGTH  binary(0)," +
		"INDEX_LENGTH  binary(0)," +
		"DATA_FREE  bigint," +
		"CREATE_TIME  binary(0)," +
		"UPDATE_TIME  binary(0)," +
		"CHECK_TIME  binary(0)," +
		"CHECKSUM  binary(0)," +
		"STATUS  varchar(256)," +
		"EXTRA  varchar(256)" +
		")"
)

func informationSchemaCollationsDataSQL() string {
	values := make([]string, 0, len(SupportedCollationDefinitions))
	for _, collation := range SupportedCollationDefinitions {
		values = append(values, fmt.Sprintf("('%s', '%s', %d, '%s', '%s', %d, '%s')",
			collation.Name,
			collation.Charset,
			collation.ID,
			collation.IsDefault,
			collation.IsCompiled,
			collation.SortLen,
			collation.PadAttribute,
		))
	}
	return "INSERT INTO information_schema.COLLATIONS VALUES " + strings.Join(values, ",")
}
