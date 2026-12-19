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
	"github.com/matrixorigin/matrixone/pkg/defines"
)

var (
	// VIEW_DEFINITION is parser-derived at CREATE/ALTER time. The internal
	// function returns that frozen field directly and parses only old ViewData
	// rows that predate it, avoiding a second SQL-level lexer or inactive
	// lifecycle dependency in this public metadata contract.
	informationSchemaViewDefinitionSQL  = "mo_view_definition(tbl.viewdef)"
	informationSchemaViewCheckOptionSQL = "mo_view_check_option(tbl.viewdef)"
	informationSchemaViewsSourceSQL     = "FROM mo_catalog.mo_tables tbl JOIN __mo_visible_tables visible_tbl ON " +
		"tbl.account_id = visible_tbl.account_id AND tbl.rel_id = visible_tbl.rel_id LEFT JOIN mo_catalog.mo_user usr ON tbl.creator = usr.user_id WHERE tbl.account_id = current_account_id() " +
		"and tbl.relkind = 'v' and tbl.reldatabase != 'information_schema'"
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

// MetadataVisibilityCTE returns the canonical local-object visibility policy for
// executable metadata queries, matching the persisted views during upgrades.
func MetadataVisibilityCTE(protocolVersion int64) string {
	if protocolVersion < defines.MORPCVersion41 {
		return informationSchemaMetadataVisibilityCompatibilityCTE()
	}
	return informationSchemaMetadataVisibilityCTE()
}

// informationSchemaMetadataVisibilityCTE limits user-object metadata to the
// objects visible to the session's active role and its full inherited-role
// closure. The closure is produced locally by mo_current_roles(), avoiding
// distributed recursive pipelines in every information_schema query. System
// schemas remain universally visible for MySQL/tooling compatibility.
func informationSchemaMetadataVisibilityCTE() string {
	return informationSchemaMetadataVisibilityCTEWithActiveRoles(
		"SELECT role_id FROM mo_current_roles() role_closure")
}

// informationSchemaMetadataVisibilityCompatibilityCTE is used only while a
// rolling deployment's common protocol is below the mo_current_roles()
// capability. It keeps tenant bootstrap executable on every CN and remains
// cycle-safe by limiting the compatibility closure to the active role and its
// directly inherited roles. The v35 same-version upgrade replaces these
// definitions with the complete canonical closure after all CNs support it.
func informationSchemaMetadataVisibilityCompatibilityCTE() string {
	return informationSchemaMetadataVisibilityCTEWithActiveRoles(
		"SELECT current_role_id() UNION " +
			"SELECT rg.granted_id FROM mo_catalog.mo_role_grant rg " +
			"WHERE rg.grantee_id = current_role_id()")
}

func informationSchemaMetadataVisibilityCTEWithActiveRoles(activeRolesSQL string) string {
	return informationSchemaMetadataVisibilityCTEWithTableFilter(activeRolesSQL, "")
}

func informationSchemaMetadataVisibilityCTEWithTableFilter(activeRolesSQL, tableFilter string) string {
	return "WITH __mo_active_roles(role_id) AS (" + activeRolesSQL + "), " +
		"__mo_visible_tables AS (" +
		"SELECT tbl.account_id, tbl.rel_id, tbl.relname, tbl.reldatabase, tbl.reldatabase_id, tbl.relkind, " +
		"tbl.rel_createsql, tbl.created_time, tbl.partitioned, tbl.rel_comment, tbl.extra_info, tbl.rel_logical_id, " +
		"tbl.owner, tbl.`constraint` FROM mo_catalog.mo_tables tbl " +
		"WHERE tbl.account_id = current_account_id()" + tableFilter + " AND (" +
		"tbl.reldatabase IN ('mo_catalog','information_schema','mysql','system','system_metrics','mo_task','mo_debug') " +
		"OR tbl.owner IN (SELECT role_id FROM __mo_active_roles) " +
		"OR EXISTS (SELECT 1 FROM mo_catalog.mo_database db JOIN __mo_active_roles ar ON db.owner = ar.role_id " +
		"WHERE db.dat_id = tbl.reldatabase_id) " +
		"OR EXISTS (SELECT 1 FROM mo_catalog.mo_role_privs rp JOIN __mo_active_roles ar ON rp.role_id = ar.role_id " +
		"WHERE (rp.obj_type IN ('table','view') AND (" +
		"(rp.privilege_level = '*.*' AND rp.obj_id = 0) " +
		"OR (rp.privilege_level IN ('d.*','*') AND rp.obj_id = tbl.reldatabase_id) " +
		"OR (rp.privilege_level IN ('d.t','t') AND rp.obj_id = tbl.rel_logical_id))) " +
		"OR (rp.obj_type = 'database' AND rp.privilege_name IN ('show tables','database all','database ownership') AND (" +
		"(rp.privilege_level IN ('*','*.*') AND rp.obj_id = 0) " +
		"OR (rp.privilege_level = 'd' AND rp.obj_id = tbl.reldatabase_id)))))), " +
		"__mo_visible_databases AS (" +
		"SELECT db.account_id, db.dat_id, db.datname, db.owner FROM mo_catalog.mo_database db " +
		"WHERE (db.account_id = current_account_id() AND (" +
		"db.datname IN ('mo_catalog','information_schema','mysql','system','system_metrics','mo_task','mo_debug') " +
		"OR db.owner IN (SELECT role_id FROM __mo_active_roles) " +
		"OR EXISTS (SELECT 1 FROM __mo_visible_tables tbl WHERE tbl.reldatabase_id = db.dat_id) " +
		"OR EXISTS (SELECT 1 FROM mo_catalog.mo_role_privs rp JOIN __mo_active_roles ar ON rp.role_id = ar.role_id " +
		"WHERE rp.obj_type = 'account' AND rp.privilege_name IN ('show databases','account all') " +
		"AND rp.privilege_level = '*' AND rp.obj_id = 0) " +
		"OR EXISTS (SELECT 1 FROM mo_catalog.mo_role_privs rp JOIN __mo_active_roles ar ON rp.role_id = ar.role_id " +
		"WHERE rp.obj_type = 'database' AND rp.privilege_name IN ('show tables','database all','database ownership') AND (" +
		"(rp.privilege_level IN ('*','*.*') AND rp.obj_id = 0) " +
		"OR (rp.privilege_level = 'd' AND rp.obj_id = db.dat_id))))) " +
		"OR (db.account_id = 0 AND db.datname = 'mo_catalog')) "
}

func informationSchemaSubscriptionTableAuthorizationPredicate() string {
	return "(" +
		"tbl.reldatabase IN ('mo_catalog','information_schema','mysql','system','system_metrics','mo_task','mo_debug') " +
		"OR tbl.owner IN (SELECT role_id FROM __mo_active_roles) " +
		"OR EXISTS (SELECT 1 FROM mo_catalog.mo_database db JOIN __mo_active_roles ar ON db.owner = ar.role_id " +
		"WHERE db.dat_id = tbl.reldatabase_id) " +
		"OR EXISTS (SELECT 1 FROM mo_catalog.mo_role_privs rp JOIN __mo_active_roles ar ON rp.role_id = ar.role_id " +
		"WHERE (rp.obj_type IN ('table','view') AND (" +
		"(rp.privilege_level = '*.*' AND rp.obj_id = 0) " +
		"OR (rp.privilege_level IN ('d.*','*') AND rp.obj_id = tbl.reldatabase_id) " +
		"OR (rp.privilege_level IN ('d.t','t') AND rp.obj_id = tbl.rel_logical_id))) " +
		"OR (rp.obj_type = 'database' AND rp.privilege_name IN ('show tables','database all','database ownership') AND (" +
		"(rp.privilege_level IN ('*','*.*') AND rp.obj_id = 0) " +
		"OR (rp.privilege_level = 'd' AND rp.obj_id = tbl.reldatabase_id)))))"
}

func informationSchemaQueryPublicationTables(ddl string) string {
	// Keep the private kind outside the physical VIEW APPLY branch. Only the
	// subscription projection labels a row without a catalog ID as a VIEW.
	const branch = " UNION ALL SELECT 'def' AS TABLE_CATALOG,"
	local, subscription, found := strings.Cut(ddl, branch)
	if !found {
		return ddl
	}
	subscription = strings.ReplaceAll(subscription, "relkind = 'v'", "relkind IN ('v','q')")
	indexFilter := catalog.NonIndexRelationSQLPredicate("tbl")
	subscription = strings.Replace(subscription, indexFilter,
		"((tbl.relkind = 'q' and tbl.rel_id is null) or "+indexFilter+")", 1)
	return local + branch + subscription
}
func informationSchemaSubscriptionTablesDDL() string {
	prefix := "CREATE VIEW information_schema.TABLES AS " + informationSchemaMetadataVisibilityCTE()
	localSelect := strings.TrimPrefix(InformationSchemaTablesV41DDL, prefix)
	subscriptionSelect := strings.Replace(
		localSelect,
		"if(relkind = 'v', NULL, internal_auto_increment(reldatabase, relname)) AS `AUTO_INCREMENT`,",
		"if(relkind = 'v', NULL, cast(0 as bigint unsigned)) AS `AUTO_INCREMENT`,",
		1,
	)
	subscriptionSelect = strings.Replace(
		subscriptionSelect,
		"FROM __mo_visible_tables tbl ",
		"FROM mo_subscription_tables() tbl ",
		1,
	)
	subscriptionSelect = strings.Replace(
		subscriptionSelect,
		"WHERE tbl.account_id = current_account_id() and",
		"WHERE tbl.account_id = current_account_id() AND "+
			informationSchemaSubscriptionTableAuthorizationPredicate()+" and",
		1,
	)
	return prefix + localSelect + " UNION ALL " + subscriptionSelect
}

func informationSchemaColumnsLocalFromSQL() string {
	return "from mo_catalog.mo_columns mc join __mo_visible_tables mt " +
		"ON mc.account_id = mt.account_id AND mc.att_database = mt.reldatabase AND mc.att_relname = mt.relname " +
		"left join (select ki.table_id, ki.column_name, " +
		"max(case when ki.type = 'PRIMARY' then 3 when ki.type = 'UNIQUE' and kp.part_count = 1 then 2 else 1 end) as key_priority " +
		"from mo_catalog.mo_indexes ki " +
		"join (select id, count(*) as part_count from mo_catalog.mo_indexes group by id) kp on ki.id = kp.id " +
		"where (ki.type = 'PRIMARY' or ki.ordinal_position = 1) and ki.type in ('PRIMARY', 'UNIQUE', 'MULTIPLE', 'FULLTEXT', 'SPATIAL') " +
		"group by ki.table_id, ki.column_name) mk ON mk.table_id = mt.rel_id AND mk.column_name = mc.attname "
}

func informationSchemaSubscriptionColumnAuthorizationPredicate() string {
	return "(" +
		"mc.att_database IN ('mo_catalog','information_schema','mysql','system','system_metrics','mo_task','mo_debug') " +
		"OR mc.table_owner IN (SELECT role_id FROM __mo_active_roles) " +
		"OR EXISTS (SELECT 1 FROM mo_catalog.mo_database db JOIN __mo_active_roles ar ON db.owner = ar.role_id " +
		"WHERE db.dat_id = mc.att_database_id) " +
		"OR EXISTS (SELECT 1 FROM mo_catalog.mo_role_privs rp JOIN __mo_active_roles ar ON rp.role_id = ar.role_id " +
		"WHERE (rp.obj_type IN ('table','view') AND (" +
		"(rp.privilege_level = '*.*' AND rp.obj_id = 0) " +
		"OR (rp.privilege_level IN ('d.*','*') AND rp.obj_id = mc.att_database_id) " +
		"OR (rp.privilege_level IN ('d.t','t') AND rp.obj_id = mc.rel_logical_id))) " +
		"OR (rp.obj_type = 'database' AND rp.privilege_name IN ('show tables','database all','database ownership') AND (" +
		"(rp.privilege_level IN ('*','*.*') AND rp.obj_id = 0) " +
		"OR (rp.privilege_level = 'd' AND rp.obj_id = mc.att_database_id)))))"
}

func informationSchemaCurrentColumnsDDL() string {
	// Binary-family types have no character set or collation under MySQL
	// parity (issue #31160): the current view renders NULL there instead of
	// the historical 'binary' literal, and the label-aware metadata
	// projections and the unbounded generated expression ride the same
	// current identity. Historical layers (V41/V58/V100/V109/V110) stay
	// byte-stable; only the current definition is adapted.
	return informationSchemaColumnsUnboundedGeneratedExpressionDDL(
		informationSchemaColumnsEnumSetDDL(InformationSchemaColumnsBinaryFamilyNullDDL()))
}

// informationSchemaColumnsUnboundedGeneratedExpressionDDL removes the
// 500-character rendering bound from the persisted current template.
// mo_columns.attr_generated is varchar(2048) and MySQL reports the full
// generated expression, so the casts silently removed valid trailing
// characters. The historical predecessor templates keep the bound, so every
// definition an older binary persisted stays byte-stable and recognized.
func informationSchemaColumnsUnboundedGeneratedExpressionDDL(definition string) string {
	return strings.NewReplacer(
		"cast(case when mc.attr_has_generated = 1 then ifnull(cast(mo_show_visible_bin(mc.attr_generated, 5) as varchar(500)), '') else '' end as varchar(500)) as GENERATION_EXPRESSION,",
		"case when mc.attr_has_generated = 1 then ifnull(mo_show_visible_bin(mc.attr_generated, 5), '') else '' end as GENERATION_EXPRESSION,",
	).Replace(definition)
}

// InformationSchemaColumnsV110DDL is the MEDIUMINT-aware template the
// previous binary generations persisted as their current COLUMNS
// definition. The historical readers recognize it byte-stably (design
// 5.5), so accounts and snapshots recorded under that generation keep
// binding after the current identity moves on.
func InformationSchemaColumnsV110DDL() string {
	return informationSchemaDerivedColumnsDDL(informationSchemaColumnsWithMediumIntDDL())
}

// InformationSchemaColumnsBinaryFamilyNullDDL is the previous current
// identity: the V110 template with the binary-family
// CHARACTER_SET_NAME/COLLATION_NAME selector rendered as SQL NULL
// (issue #31160) instead of the historical 'binary' literal. Base-era
// services published exactly this text as their current definition, so it
// is the definition their persisted snapshots and not-yet-refreshed
// accounts carry. Every historical reader recognizes it byte-stably
// (design 5.5, D9-1), and a stored live definition holding it refreshes
// to the current identity through the shared upgrade entry and the
// consolidated 4.0.7 entry. The V110 template itself stays byte-stable.
func InformationSchemaColumnsBinaryFamilyNullDDL() string {
	return strings.ReplaceAll(InformationSchemaColumnsV110DDL(),
		"WHEN 2 then 'binary'", "WHEN 2 then NULL")
}

// informationSchemaColumnsEnumSetDDL replaces the physical Type OID driven
// metadata projections with the declared label-aware overloads. Each of the
// four current branches feeds mo_catalog.mo_columns, mo_view_columns,
// mo_subscription_columns, or mo_subscription_view_columns, and all of them
// expose both atttyp and attr_enum.
func informationSchemaColumnsEnumSetDDL(definition string) string {
	return strings.NewReplacer(
		"internal_char_length(mc.atttyp) AS CHARACTER_MAXIMUM_LENGTH,",
		"internal_char_length(mc.atttyp, mc.attr_enum) AS CHARACTER_MAXIMUM_LENGTH,",
		"internal_char_size(mc.atttyp) AS CHARACTER_OCTET_LENGTH,",
		"internal_char_size(mc.atttyp, mc.attr_enum) AS CHARACTER_OCTET_LENGTH,",
		"internal_numeric_precision(mc.atttyp) AS NUMERIC_PRECISION,",
		"internal_numeric_precision(mc.atttyp, mc.attr_enum) AS NUMERIC_PRECISION,",
		"internal_numeric_scale(mc.atttyp) AS NUMERIC_SCALE,",
		"internal_numeric_scale(mc.atttyp, mc.attr_enum) AS NUMERIC_SCALE,",
	).Replace(definition)
}

// InformationSchemaViewDefinitionMatches compares initialization and replacement
// definitions without changing the SELECT body or accepting other SQL variants.
func InformationSchemaViewDefinitionMatches(actual, expected string) bool {
	return canonicalInformationSchemaViewDDL(actual) == canonicalInformationSchemaViewDDL(expected)
}

func canonicalInformationSchemaViewDDL(definition string) string {
	if body, ok := strings.CutPrefix(definition, "CREATE OR REPLACE VIEW information_schema."); ok {
		return "CREATE VIEW information_schema." + body
	}
	return definition
}

// informationSchemaColumnsWithUnsignedDecimalDDL layers the attributed-DECIMAL
// rendering onto the local mo_columns branch only. The derived View and
// subscription projections keep the plain decimal spelling this version: their
// producers expose att_is_unsigned code-only, and a later gated template
// generation references it there. The decoration uses only ancient constructs
// (concat, upper, like, case and the two-argument mo_show_visible_bin) so the
// persisted definition stays frozen-template safe; the guard on the rendered
// base type keeps legacy unsigned-integer rows (att_is_unsigned = 1) byte
// identical. The outer cast pins the decorated arm to varchar(65535): a bare
// concat of the varchar(65535) base with the suffix promotes to TEXT, and the
// UNION would then widen the public COLUMN_TYPE header away from main's.
// cast-as-varchar is itself an ancient construct already used by the
// historical templates (TABLE_SCHEMA/TABLE_NAME, EXTRA, GENERATION_EXPRESSION),
// so the frozen-template rule is preserved.
func informationSchemaColumnsUnsignedDecimalColumnsTypeOver(base string) string {
	const columnTypeExpr = "(case when length(mc.attr_enum) > 0 then " +
		"mo_show_visible_bin_enum(mc.atttyp, mc.attr_enum) else mo_show_visible_bin(mc.atttyp,3) end) as COLUMN_TYPE,"
	const decoratedColumnTypeExpr = "cast(concat((case when length(mc.attr_enum) > 0 then " +
		"mo_show_visible_bin_enum(mc.atttyp, mc.attr_enum) else mo_show_visible_bin(mc.atttyp,3) end), " +
		"case when upper(mo_show_visible_bin(mc.atttyp,2)) like 'DECIMAL%' then " +
		"case mc.att_is_unsigned when 3 then ' unsigned zerofill' when 1 then ' unsigned' else '' end " +
		"else '' end) as varchar(65535)) as COLUMN_TYPE,"
	branches := strings.SplitN(base, " UNION ALL ", 2)
	branches[0] = strings.Replace(branches[0], columnTypeExpr, decoratedColumnTypeExpr, 1)
	return strings.Join(branches, " UNION ALL ")
}

// The merged current identity composes upstream's decoration verbatim over
// the revision-12 current constructor, so the local mo_columns branch gains
// the label-aware metadata projections and the unbounded generated
// expression under the same attributed-DECIMAL COLUMN_TYPE.
func informationSchemaColumnsWithUnsignedDecimalDDL() string {
	return informationSchemaColumnsUnsignedDecimalColumnsTypeOver(informationSchemaCurrentColumnsDDL())
}

// columnsExtraDefaultGeneratedArm is the EXTRA arm publishing the
// expression-default attribute (issue #31161): the mode-7 classifier marks
// expression defaults DEFAULT_GENERATED while literal defaults keep empty
// EXTRA. The arm composes after the generated-column arm, so auto-increment
// and generated columns keep precedence, and the varchar(24) EXTRA cast
// still bounds the result (DEFAULT_GENERATED is 17 characters).
const columnsExtraDefaultGeneratedArm = "when length(mo_show_visible_bin(mc.att_default, 7)) > 0 then 'DEFAULT_GENERATED' "

// informationSchemaColumnsDefaultGeneratedExtraOver layers the
// expression-default EXTRA arm onto every branch of the given COLUMNS
// template. The generated-column EXTRA tail is identical in all four
// branches; mo_show_visible_bin with a two-argument mode is an ancient
// construct the historical templates already use, so the frozen-template
// rule is preserved.
func informationSchemaColumnsDefaultGeneratedExtraOver(base string) string {
	const extraTail = "when mc.attr_has_generated = 1 then ifnull(mo_show_visible_bin(mc.attr_generated, 6), '') else '' end as varchar(24)) as EXTRA,"
	return strings.ReplaceAll(base, extraTail,
		"when mc.attr_has_generated = 1 then ifnull(mo_show_visible_bin(mc.attr_generated, 6), '') "+
			columnsExtraDefaultGeneratedArm+"else '' end as varchar(24)) as EXTRA,")
}

// informationSchemaColumnsWithDefaultGeneratedExtraDDL is the current
// identity derivation: the expression-default EXTRA arm over the merged
// attributed-DECIMAL chain.
func informationSchemaColumnsWithDefaultGeneratedExtraDDL() string {
	return informationSchemaColumnsDefaultGeneratedExtraOver(informationSchemaColumnsWithUnsignedDecimalDDL())
}

// InformationSchemaColumnsPreDefaultGeneratedDDL is the frozen pre-change
// current identity for the DEFAULT_GENERATED revision: exactly what a
// pre-change binary persisted as its live information_schema.COLUMNS
// definition before the consolidated 4.0.7 entry recreates the view with
// the expression-default arm. It is built only from frozen templates and
// the fixed decoration/layer functions, never from the mutable current
// constructor, so later revisions of the current derivation cannot drift
// it; a test pins it byte-identical to the base derivation of the current
// template.
func InformationSchemaColumnsPreDefaultGeneratedDDL() string {
	return informationSchemaColumnsUnsignedDecimalColumnsTypeOver(
		informationSchemaColumnsUnboundedGeneratedExpressionDDL(
			informationSchemaColumnsEnumSetDDL(InformationSchemaColumnsBinaryFamilyNullDDL())))
}

// informationSchemaColumnsWithLocalPhysicalIndexFilter filters local sources
// before APPLY without changing the historical templates.
func informationSchemaColumnsWithLocalPhysicalIndexFilter(ddl string) string {
	local := informationSchemaMetadataVisibilityCTEWithTableFilter(
		"SELECT role_id FROM mo_current_roles() role_closure", " AND "+catalog.NonIndexRelationSQLPredicate("tbl"))
	return strings.Replace(ddl, informationSchemaMetadataVisibilityCTE(), local, 1)
}

// informationSchemaColumnsPhysicalIndexDDL applies the current listing policy
// without changing the historical templates from which this view is derived.
// Filter view sources before APPLY so an internal relation is never described.
func informationSchemaColumnsPhysicalIndexDDL() string {
	ddl := informationSchemaColumnsWithLocalPhysicalIndexFilter(informationSchemaColumnsWithDefaultGeneratedExtraDDL())
	subscription := informationSchemaSubscriptionColumnAuthorizationPredicate()
	ddl = strings.Replace(ddl, subscription, subscription+" AND "+catalog.NonIndexRelationSQLPredicateForColumns(
		"mc.att_relname", "mc.relkind", "mc.extra_info"), 1)
	subscriptionView := informationSchemaSubscriptionViewAuthorizationPredicate()
	return strings.Replace(ddl, subscriptionView, subscriptionView+" AND "+catalog.NonIndexRelationSQLPredicate("mt"), 1)
}

const (
	queryPublicationLabelPredicate   = "length(mc.attr_enum) > 0 OR (mc.relkind = 'q' AND upper(mo_show_visible_bin(mc.atttyp,2)) = 'ENUM')"
	queryPublicationColumnPrivileges = "case when mc.relkind <=> 'q' then 'select' else 'select,insert,update,references' end"
)

func informationSchemaQueryPublicationColumns(ddl string) string {
	subscription := informationSchemaSubscriptionColumnAuthorizationPredicate()
	indexFilter := catalog.NonIndexRelationSQLPredicateForColumns("mc.att_relname", "mc.relkind", "mc.extra_info")
	branches := strings.Split(ddl, " UNION ALL ")
	for i, branch := range branches {
		if !strings.Contains(branch, "from mo_subscription_columns() mc ") {
			continue
		}
		branch = strings.Replace(branch, subscription+" AND "+indexFilter,
			subscription+" AND ((mc.relkind = 'q' AND mc.rel_id IS NULL) OR "+indexFilter+")", 1)
		// An empty ENUM label is a declaration even when attr_enum has no bytes.
		branches[i] = strings.NewReplacer(
			"length(mc.attr_enum) > 0", queryPublicationLabelPredicate,
			"'select,insert,update,references' as `PRIVILEGES`", queryPublicationColumnPrivileges+" as `PRIVILEGES`",
		).Replace(branch)
		break
	}
	return strings.Join(branches, " UNION ALL ")
}

// informationSchemaColumnsBoolTinyIntOneColumnsTypeOver renders the
// physical-BOOL COLUMN_TYPE as MySQL's tinyint(1) (issue #31749) on every one
// of the four current branches: local mo_columns, derived mo_view_columns,
// mo_subscription_columns and mo_subscription_view_columns all describe the
// same physical BOOL value, and one left arm composes over the shared inner
// projection each branch already carries. The native-BOOL predicate is the
// two-argument mo_show_visible_bin mode-2 token the DATA_TYPE arm already
// trusts, checked before the enumerated/mode-3 arm so no other type changes
// rendering: DATA_TYPE keeps 'TINYINT', mode 3 keeps spelling bare physical
// types, and the wire OID, SHOW CREATE/dump renderers and every frozen
// historical template stay untouched (CDC gates the raw alias separately in
// the target verifier). Ancient constructs only (upper, case, string
// literals), so the persisted definition stays frozen-template safe; the
// replacement wraps the shared inner projection without changing the
// varchar(65535) header cast or the attributed-DECIMAL suffix of the local
// branch.
func informationSchemaColumnsBoolTinyIntOneColumnsTypeOver(base string) string {
	const enumOrVisibleColumnType = "(case when length(mc.attr_enum) > 0 then " +
		"mo_show_visible_bin_enum(mc.atttyp, mc.attr_enum) else mo_show_visible_bin(mc.atttyp,3) end)"
	return strings.ReplaceAll(base, enumOrVisibleColumnType,
		"case when upper(mo_show_visible_bin(mc.atttyp,2)) = 'BOOL' then 'tinyint(1)' else "+
			enumOrVisibleColumnType+" end")
}

// informationSchemaColumnsWithBoolTinyIntOneDDL independently derives the
// frozen COLUMNS identity immediately before query publications.
func informationSchemaColumnsWithBoolTinyIntOneDDL() string {
	return informationSchemaColumnsBoolTinyIntOneColumnsTypeOver(
		informationSchemaColumnsPhysicalIndexDDL())
}

// The MEDIUMINT DATA_TYPE arm distinguishes the pre-change current template
// from its frozen V109 lineage: the pre-change current text is exactly the
// V109 historical constructor with this arm layered into DATA_TYPE.
const (
	columnsV109DataTypeArm = "upper(mo_show_visible_bin(mc.atttyp,2)) = 'BOOL' then 'TINYINT' "
	columnsV110DataTypeArm = "when upper(mo_show_visible_bin(mc.atttyp,3)) like 'MEDIUMINT%' then 'MEDIUMINT' "
)

// informationSchemaColumnsPreAttributesDDL is the pre-change CURRENT template:
// what a pre-change binary persists in information_schema.COLUMNS before the
// consolidated 4.0.7 entry recreates it with the attributed-DECIMAL decoration.
// It is built from the frozen V109 historical constructor and literal
// replacements only, so this identity cannot drift with later revisions of
// the current derivation; a test pins it byte-identical to the base-era
// derivation of the current template, and integration adds each upstream
// current-template revision (e.g. #31461's selector rewrite) as its own
// frozen variant alongside this one.
func informationSchemaColumnsPreAttributesDDL() string {
	return strings.ReplaceAll(
		InformationSchemaColumnsV109DDL(),
		columnsV109DataTypeArm,
		columnsV109DataTypeArm+columnsV110DataTypeArm,
	)
}

// informationSchemaColumnsPreAttributesBinaryNullDDL is the second frozen
// pre-change variant: the #31461 selector revision of the pre-change current
// template (the T0 text with the binary-family charset selectors rendering
// NULL). A binary from the #31461 era persists exactly this text before the
// consolidated 4.0.7 entry recreates the view with the attributed-DECIMAL decoration.
// It is built from the frozen T0 text and a literal replacement only, so it
// cannot drift with later revisions of the current derivation; a test pins
// it byte-identical to the live pre-decoration derivation.
func informationSchemaColumnsPreAttributesBinaryNullDDL() string {
	return strings.ReplaceAll(
		informationSchemaColumnsPreAttributesDDL(),
		"WHEN 2 then 'binary'", "WHEN 2 then NULL")
}

// isPreAttributesColumnsDDL reports membership in the frozen pre-change
// identity set: every current-template variant a pre-change binary could
// have persisted.
func isPreAttributesColumnsDDL(definition string) bool {
	return definition == informationSchemaColumnsPreAttributesDDL() ||
		definition == informationSchemaColumnsPreAttributesBinaryNullDDL()
}

// InformationSchemaColumns4018DDL is the exact identity the upstream
// 4.0.18-era binaries published as their current information_schema.COLUMNS
// definition: the attributed-DECIMAL branch-0 decoration applied verbatim
// over the frozen binary-null pre-attributes template (design D14-1). It is
// built only from frozen templates and the literal decoration, never from
// the mutable current constructor, so later revisions of the merged current
// cannot drift it. Released main-era catalogs hold this text live before the
// 4.0.19 refresh, and snapshots recorded then keep it, so every historical
// reader recognizes it byte-stably; a test pins it.
func InformationSchemaColumns4018DDL() string {
	return informationSchemaColumnsUnsignedDecimalColumnsTypeOver(
		informationSchemaColumnsPreAttributesBinaryNullDDL())
}

// AdaptLegacyInformationSchemaColumnsDDL changes only the column authority of
// known historical templates. Keep their projection/formatting rules; reading
// a snapshot must not change its character-set selectors or add subscriptions
// to a template that did not expose them.
func AdaptLegacyInformationSchemaColumnsDDL(definition string) (string, bool) {
	definition = canonicalColumnsViewDDL(definition)
	// V100 already contains the subscription-derived branches. Keep it byte
	// stable when binding historical snapshots; re-deriving it would duplicate
	// those branches and could change the persisted legacy projection.
	if definition == InformationSchemaColumnsV100DDL() {
		return definition, true
	}
	// V109 already has the derived View-column branches and native Unicode
	// selectors. Keep this historical template byte-stable apart from the
	// authoring-form and lowercase view-name normalization above.
	if definition == InformationSchemaColumnsV109DDL() {
		return definition, true
	}
	// The pre-change CURRENT template is what a pre-upgrade cluster persists
	// as its live definition; once the decorated template becomes current,
	// pre-upgrade snapshots and backups hold exactly this text. It already
	// carries current column authority and projections, so it passes through
	// byte-stable under the same rule as V109: a snapshot read is never
	// re-derived against the decorated template, never injected with the
	// mask CASE, and never given different charset selectors.
	if isPreAttributesColumnsDDL(definition) {
		return definition, true
	}
	// The V110 MEDIUMINT template is already fully derived, including its
	// subscription branches. The previous binary generations persisted it
	// as their current definition; keep it byte-stable while binding
	// historical snapshots.
	if definition == InformationSchemaColumnsV110DDL() {
		return definition, true
	}
	// The NULL-selector MEDIUMINT identity is the current definition the
	// base-era binaries published (the V110 template with the #31160 NULL
	// selector). It is fully derived as well; recognize it byte-stably so
	// base-era snapshots keep binding (design 5.5, D9-1).
	if definition == InformationSchemaColumnsBinaryFamilyNullDDL() {
		return definition, true
	}
	// The upstream 4.0.18 published identity (design D14-1): the exact
	// attributed-DECIMAL decorated main-era current, frozen independently
	// of the mutable current constructor. Released catalogs hold it in
	// live rows and recorded snapshots, and it already carries current
	// column authority and projections, so it passes through byte-stable
	// under the same rule as its pre-attributes predecessor.
	if definition == InformationSchemaColumns4018DDL() {
		return definition, true
	}
	// The pre-change identity of the DEFAULT_GENERATED revision (issue
	// #31161, design D3): exactly what binaries between the merged current
	// and this revision persisted as their live definition. It is fully
	// derived and already carries current column authority and projections,
	// so it passes through byte-stable under the same rule as its 4.0.18
	// predecessor.
	if definition == InformationSchemaColumnsPreDefaultGeneratedDDL() || definition == InformationSchemaColumnsPreQueryPublicationDDL {
		return definition, true
	}
	for _, legacy := range []string{InformationSchemaColumnsV41DDL, InformationSchemaColumnsV46DDL, InformationSchemaColumnsV46UpgradeDDL, InformationSchemaColumnsV58DDL()} {
		if definition == legacy {
			return informationSchemaDerivedColumnsDDL(legacy), true
		}
	}
	return "", false
}

// ViewMetadataColumnsDDL adapts only known system templates for an explicitly
// owned derived-metadata statement. Pass subscriber-visible names, not a bare
// publisher ID, to the common request so authorization and root resolution use
// the caller's namespace. The persisted templates and projections do not change.
func ViewMetadataColumnsDDL(definition string) (string, bool) {
	definition = canonicalColumnsViewDDL(definition)
	known := definition == InformationSchemaColumnsDDL ||
		definition == InformationSchemaColumnsV100DDL() || definition == InformationSchemaColumnsV109DDL() ||
		isPreAttributesColumnsDDL(definition) ||
		definition == InformationSchemaColumnsV110DDL() || definition == InformationSchemaColumnsBinaryFamilyNullDDL() ||
		definition == InformationSchemaColumns4018DDL() ||
		definition == InformationSchemaColumnsPreDefaultGeneratedDDL() || definition == InformationSchemaColumnsPreQueryPublicationDDL
	if !known {
		for _, legacy := range []string{InformationSchemaColumnsV41DDL, InformationSchemaColumnsV46DDL, InformationSchemaColumnsV46UpgradeDDL, InformationSchemaColumnsV58DDL()} {
			derived := informationSchemaDerivedColumnsDDL(legacy)
			if definition == legacy || definition == derived {
				definition, known = derived, true
				break
			}
		}
	}
	if !known {
		return "", false
	}
	return strings.NewReplacer(
		"mo_view_columns(mt.rel_id)", "mo_view_columns(mt.reldatabase, mt.relname, mt.rel_id)",
		"mo_subscription_view_columns(mt.publisher_account_id, mt.rel_id)", "mo_subscription_view_columns(mt.reldatabase, mt.relname, mt.rel_id)",
	).Replace(definition), true
}

func IsCurrentInformationSchemaColumnsDDL(definition string) bool {
	canonical := canonicalColumnsViewDDL(definition)
	if canonical == InformationSchemaColumnsDDL {
		return true
	}
	// Issue #31160 replay compatibility: a CN that shut down with the
	// pre-fix binary selector and restarts on this version may have replayed
	// the historical 'binary' branch into the current shape. That definition
	// is one SELECT away from the current DDL and must converge, not rebuild;
	// tolerate exactly that selector drift and nothing else.
	return strings.ReplaceAll(canonical,
		"WHEN 2 then 'binary'", "WHEN 2 then NULL") == InformationSchemaColumnsDDL
}

// IsInformationSchemaColumnsMigrationDDL reports whether a persisted COLUMNS
// definition has the on-demand View-column migration needed by historical
// snapshot binding. The gates are the on-demand-format generations recent
// binaries persisted as their current definition: the protocol-100
// definition, the V110 MEDIUMINT template, its base-era NULL-selector
// variant, the upstream 4.0.18 published identity, the pre-change identity
// of the DEFAULT_GENERATED revision, and the current (merged) definition. The historical
// protocol-109 definition is an input to the adapter, not a migration gate.
func IsInformationSchemaColumnsMigrationDDL(definition string) bool {
	definition = canonicalColumnsViewDDL(definition)
	return definition == InformationSchemaColumnsV100DDL() ||
		definition == InformationSchemaColumnsV110DDL() ||
		definition == InformationSchemaColumnsBinaryFamilyNullDDL() ||
		definition == InformationSchemaColumns4018DDL() ||
		definition == InformationSchemaColumnsPreDefaultGeneratedDDL() ||
		definition == InformationSchemaColumnsDDL
}

func canonicalColumnsViewDDL(definition string) string {
	// Identity-preserving upgrades persist CREATE OR REPLACE. Readers and
	// reconciliation must recognize the same authored template.
	definition = canonicalInformationSchemaViewDDL(definition)
	// Older upgrades used the lowercase spelling of this identifier. Do not
	// case-fold literals or accept arbitrary lookalike system-view SQL.
	return strings.Replace(definition, "CREATE VIEW information_schema.columns AS ",
		"CREATE VIEW information_schema.COLUMNS AS ", 1)
}

func informationSchemaDerivedColumnsDDL(original string) string {
	prefix := "CREATE VIEW information_schema.COLUMNS AS " + informationSchemaMetadataVisibilityCTE()
	branches := strings.SplitN(strings.TrimPrefix(original, prefix), " UNION ALL ", 2)
	local := branches[0]
	viewRows := strings.Replace(local, informationSchemaColumnsLocalFromSQL(),
		"from __mo_visible_tables mt cross apply mo_view_columns(mt.rel_id) mc ", 1)
	viewRows = strings.NewReplacer(
		"mc.att_database", "mt.reldatabase",
		"mc.att_relname", "mt.relname",
		"mc.account_id", "mt.account_id",
		"mk.key_priority", "0",
	).Replace(viewRows)
	viewRows = castViewColumnNames(viewRows)
	userView := "mt.relkind = 'v' AND mt.reldatabase NOT IN ('mo_catalog','information_schema','mysql','system','system_metrics','mo_task','mo_debug')"
	if len(branches) == 1 {
		return prefix + local + " AND NOT (" + userView + ") UNION ALL " + viewRows + " AND (" + userView + ")"
	}
	// Restrict the left side of APPLY before describing publisher Views. A
	// post-APPLY WHERE cannot prevent invisible Views from consuming budget.
	// Keep this projection explicit: CREATE VIEW freezes projection stars and
	// reformats the entire definition. Upgrade readiness compares the persisted
	// SQL with this template exactly, so a star would make every retry rebuild it.
	prefix += ", __mo_visible_subscription_views AS (SELECT mt.account_id, mt.rel_id, mt.relname, " +
		"mt.reldatabase, mt.relkind, mt.rel_createsql, mt.extra_info, mt.publisher_account_id " +
		"FROM mo_subscription_tables() mt WHERE mt.relkind = 'v' AND (" +
		informationSchemaSubscriptionViewAuthorizationPredicate() + ")) "
	return prefix + local + " AND NOT (" + userView + ") UNION ALL " +
		viewRows + " AND (" + userView + ") UNION ALL " + branches[1] +
		" AND NOT (mc.relkind = 'v' AND mc.att_database NOT IN ('mo_catalog','information_schema','mysql','system','system_metrics','mo_task','mo_debug')) UNION ALL " +
		informationSchemaSubscriptionViewColumnsSelect(local)
}

func InformationSchemaColumnsV58DDL() string {
	return strings.NewReplacer(
		"(case internal_column_character_set(mc.atttyp) WHEN 0 then 'utf8' WHEN 1 then 'utf8' WHEN 2 then 'binary' WHEN 3 then 'utf8' else NULL end) AS CHARACTER_SET_NAME,",
		"(case internal_column_character_set(mc.atttyp) WHEN 0 then 'utf8' WHEN 1 then 'utf8mb4' WHEN 2 then 'binary' WHEN 3 then 'utf8mb4' else NULL end) AS CHARACTER_SET_NAME,",
		"(case internal_column_character_set(mc.atttyp) WHEN 0 then 'utf8_bin' WHEN 1 then 'utf8_bin' WHEN 2 then 'binary' WHEN 3 then 'utf8_bin' else NULL end) AS COLLATION_NAME,",
		"(case internal_column_character_set(mc.atttyp) WHEN 0 then 'utf8_general_ci' WHEN 1 then 'utf8mb4_bin' WHEN 2 then 'binary' WHEN 3 then 'utf8mb4_general_ci' else NULL end) AS COLLATION_NAME,",
	).Replace(InformationSchemaColumnsV46DDL)
}

// InformationSchemaColumnsV100DDL is the protocol-100 view definition. It
// preserves the V58 selector projection while adding the subscription-view
// branches introduced by the protocol-100 metadata migration. Keep this
// definition frozen: protocol 100 through 108 workers must not persist native
// Unicode selector identities during a rolling upgrade.
func InformationSchemaColumnsV100DDL() string {
	return informationSchemaDerivedColumnsDDL(InformationSchemaColumnsV58DDL())
}

// InformationSchemaColumnsV109DDL is the exact pre-MEDIUMINT COLUMNS view
// template. It includes native Unicode selectors and the derived View-column
// branches, but keeps the historical DATA_TYPE mapping.
func InformationSchemaColumnsV109DDL() string {
	return informationSchemaDerivedColumnsDDL(informationSchemaColumnsNativeUnicodeDDL())
}

// informationSchemaColumnsNativeUnicodeDDL extends the V58 selector
// projection with the native UCA 4.0.0 identities introduced after the
// historical protocol-100 view. This function remains the frozen protocol-109
// projection; newer DATA_TYPE mappings are layered on separately.
func informationSchemaColumnsNativeUnicodeDDL() string {
	return strings.NewReplacer(
		"(case internal_column_character_set(mc.atttyp) WHEN 0 then 'utf8' WHEN 1 then 'utf8mb4' WHEN 2 then 'binary' WHEN 3 then 'utf8mb4' else NULL end) AS CHARACTER_SET_NAME,",
		"(case internal_column_character_set(mc.atttyp) WHEN 0 then 'utf8' WHEN 1 then 'utf8mb4' WHEN 2 then 'binary' WHEN 3 then 'utf8mb4' WHEN 4 then 'utf8' WHEN 5 then 'utf8mb4' else NULL end) AS CHARACTER_SET_NAME,",
		"(case internal_column_character_set(mc.atttyp) WHEN 0 then 'utf8_general_ci' WHEN 1 then 'utf8mb4_bin' WHEN 2 then 'binary' WHEN 3 then 'utf8mb4_general_ci' else NULL end) AS COLLATION_NAME,",
		"(case internal_column_character_set(mc.atttyp) WHEN 0 then 'utf8_general_ci' WHEN 1 then 'utf8mb4_bin' WHEN 2 then 'binary' WHEN 3 then 'utf8mb4_general_ci' WHEN 4 then 'utf8_unicode_ci' WHEN 5 then 'utf8mb4_unicode_ci' else NULL end) AS COLLATION_NAME,",
	).Replace(InformationSchemaColumnsV58DDL())
}

func informationSchemaColumnsWithMediumIntDDL() string {
	return strings.NewReplacer(
		"upper(mo_show_visible_bin(mc.atttyp,2)) = 'BOOL' then 'TINYINT' ",
		"upper(mo_show_visible_bin(mc.atttyp,2)) = 'BOOL' then 'TINYINT' when upper(mo_show_visible_bin(mc.atttyp,3)) like 'MEDIUMINT%' then 'MEDIUMINT' ",
	).Replace(informationSchemaColumnsNativeUnicodeDDL())
}

func informationSchemaSubscriptionViewAuthorizationPredicate() string {
	return strings.NewReplacer(
		"mc.att_database", "mt.reldatabase",
		"mc.table_owner", "mt.owner",
		"mc.att_database_id", "mt.reldatabase_id",
		"mc.rel_logical_id", "mt.rel_logical_id",
	).Replace(informationSchemaSubscriptionColumnAuthorizationPredicate())
}

func informationSchemaSubscriptionColumnsDDL() string {
	prefix := "CREATE VIEW information_schema.COLUMNS AS " + informationSchemaMetadataVisibilityCTE()
	localSelect := strings.TrimPrefix(InformationSchemaColumnsV41DDL, prefix)
	subscriptionSelect := strings.Replace(
		localSelect,
		"case when mc.att_constraint_type = 'p' or mk.key_priority = 3 then 'PRI' when mk.key_priority = 2 then 'UNI' when mk.key_priority = 1 then 'MUL' else '' end as COLUMN_KEY,",
		"case when mc.att_constraint_type = 'p' or mc.key_priority = 3 then 'PRI' "+
			"when mc.key_priority = 2 then 'UNI' when mc.key_priority = 1 then 'MUL' else '' end as COLUMN_KEY,",
		1,
	)
	subscriptionSelect = strings.Replace(
		subscriptionSelect,
		informationSchemaColumnsLocalFromSQL(),
		"from mo_subscription_columns() mc ",
		1,
	)
	subscriptionSelect = strings.Replace(
		subscriptionSelect,
		"where mc.account_id = current_account_id() and",
		"where mc.account_id = current_account_id() and "+
			informationSchemaSubscriptionColumnAuthorizationPredicate()+" and",
		1,
	)
	subscriptionSelect = strings.NewReplacer(
		"mt.relkind", "mc.relkind",
		"mt.relname", "mc.att_relname",
		"mt.reldatabase", "mc.att_database",
		"mt.rel_createsql", "mc.rel_createsql",
		"mt.extra_info", "mc.extra_info",
	).Replace(subscriptionSelect)
	return "CREATE VIEW information_schema.COLUMNS AS " +
		informationSchemaMetadataVisibilityCTE() + localSelect + " UNION ALL " + subscriptionSelect
}

// The catalog name columns are varchar(256); without these casts the wider
// mo_tables names promote the public I_S.COLUMNS UNION output to varchar(5000).
func castViewColumnNames(selectSQL string) string {
	return strings.NewReplacer(
		"mt.reldatabase as TABLE_SCHEMA,", "cast(mt.reldatabase as varchar(256)) as TABLE_SCHEMA,",
		"mt.relname AS TABLE_NAME,", "cast(mt.relname as varchar(256)) AS TABLE_NAME,",
	).Replace(selectSQL)
}

func informationSchemaSubscriptionViewColumnsSelect(localSelect string) string {
	subscriptionViewSelect := strings.NewReplacer(
		informationSchemaColumnsLocalFromSQL(),
		"from __mo_visible_subscription_views mt "+
			"cross apply mo_subscription_view_columns(mt.publisher_account_id, mt.rel_id) mc ",
		"mc.att_database", "mt.reldatabase",
		"mc.att_relname", "mt.relname",
		"mc.account_id", "mt.account_id",
		"mk.key_priority", "0",
	).Replace(localSelect)
	subscriptionViewSelect = castViewColumnNames(subscriptionViewSelect)
	subscriptionViewSelect += " AND mt.relkind = 'v'"
	return subscriptionViewSelect
}

// `information_schema` database
// They are all Tenant level system tables/system views
var (
	InformationSchemaKeyColumnUsageDDL = fmt.Sprintf("CREATE VIEW information_schema.KEY_COLUMN_USAGE AS "+
		informationSchemaMetadataVisibilityCTE()+"SELECT "+
		"CAST('def' AS varchar(64)) AS CONSTRAINT_CATALOG, "+
		"CAST(coalesce(tbl.reldatabase, '') AS varchar(64)) AS CONSTRAINT_SCHEMA, "+
		"CAST(idx.name AS varchar(64)) AS CONSTRAINT_NAME, "+
		"CAST('def' AS varchar(64)) AS TABLE_CATALOG, "+
		"CAST(coalesce(tbl.reldatabase, '') AS varchar(64)) AS TABLE_SCHEMA, "+
		"CAST(coalesce(tbl.relname, '') AS varchar(64)) AS TABLE_NAME, "+
		"CAST(idx.column_name AS varchar(64)) AS COLUMN_NAME, "+
		"CAST(idx.ordinal_position AS int unsigned) AS ORDINAL_POSITION, "+
		"CAST(NULL AS int unsigned) AS POSITION_IN_UNIQUE_CONSTRAINT, "+
		"CAST(NULL AS varchar(64)) AS REFERENCED_TABLE_SCHEMA, "+
		"CAST(NULL AS varchar(64)) AS REFERENCED_TABLE_NAME, "+
		"CAST(NULL AS varchar(64)) AS REFERENCED_COLUMN_NAME "+
		"FROM mo_catalog.mo_indexes idx "+
		"JOIN __mo_visible_tables tbl ON idx.table_id = tbl.rel_id "+
		"WHERE tbl.account_id = current_account_id() "+
		"AND idx.type IN ('PRIMARY', 'UNIQUE') "+
		"AND NOT startswith(tbl.relname, '%s') AND %s "+
		"UNION ALL "+
		"SELECT "+
		"CAST('def' AS varchar(64)) AS CONSTRAINT_CATALOG, "+
		"CAST(fk.db_name AS varchar(64)) AS CONSTRAINT_SCHEMA, "+
		"CAST(fk.constraint_name AS varchar(64)) AS CONSTRAINT_NAME, "+
		"CAST('def' AS varchar(64)) AS TABLE_CATALOG, "+
		"CAST(fk.db_name AS varchar(64)) AS TABLE_SCHEMA, "+
		"CAST(fk.table_name AS varchar(64)) AS TABLE_NAME, "+
		"CAST(fk.column_name AS varchar(64)) AS COLUMN_NAME, "+
		"CAST(fk.constraint_id AS int unsigned) AS ORDINAL_POSITION, "+
		"CAST(fk.constraint_id AS int unsigned) AS POSITION_IN_UNIQUE_CONSTRAINT, "+
		"CAST(fk.refer_db_name AS varchar(64)) AS REFERENCED_TABLE_SCHEMA, "+
		"CAST(fk.refer_table_name AS varchar(64)) AS REFERENCED_TABLE_NAME, "+
		"CAST(fk.refer_column_name AS varchar(64)) AS REFERENCED_COLUMN_NAME "+
		"FROM mo_catalog.mo_foreign_keys fk "+
		"JOIN __mo_visible_tables fk_tbl "+
		"ON fk.db_name = fk_tbl.reldatabase AND fk.table_name = fk_tbl.relname",
		catalog.IndexTableNamePrefix, catalog.NonTemporaryTableSQLPredicate("tbl"))

	InformationSchemaColumnsV41DDL = fmt.Sprintf("CREATE VIEW information_schema.COLUMNS AS "+informationSchemaMetadataVisibilityCTE()+"select "+
		"'def' as TABLE_CATALOG,"+
		"mc.att_database as TABLE_SCHEMA,"+
		"mc.att_relname AS TABLE_NAME,"+
		"mc.attname AS COLUMN_NAME,"+
		"mc.attnum AS ORDINAL_POSITION,"+
		"mo_show_visible_bin(mc.att_default,1) as COLUMN_DEFAULT,"+
		"(case when mc.attnotnull != 0 then 'NO' else 'YES' end) as IS_NULLABLE,"+
		"lower(case when length(mc.attr_enum) > 0 then "+
		"  (case when mo_show_visible_bin(mc.atttyp,2) = 'GEOMETRY' then "+
		"    upper(case when upper(split_part(mc.attr_enum, ';', 1)) like 'SRID=%%' then 'GEOMETRY' else split_part(mc.attr_enum, ';', 1) end) "+
		"  else upper(split_part(mo_show_visible_bin_enum(mc.atttyp, mc.attr_enum), '(', 1)) end) "+
		" else (case when upper(mo_show_visible_bin(mc.atttyp,2)) = 'BOOL' then 'TINYINT' "+
		"  else split_part(mo_show_visible_bin(mc.atttyp,2), ' ', 1) end) end) as DATA_TYPE,"+
		"internal_char_length(mc.atttyp) AS CHARACTER_MAXIMUM_LENGTH,"+
		"internal_char_size(mc.atttyp) AS CHARACTER_OCTET_LENGTH,"+
		"internal_numeric_precision(mc.atttyp) AS NUMERIC_PRECISION,"+
		"internal_numeric_scale(mc.atttyp) AS NUMERIC_SCALE,"+
		"internal_datetime_scale(mc.atttyp) AS DATETIME_PRECISION,"+
		"(case internal_column_character_set(mc.atttyp) WHEN 0 then 'utf8' WHEN 1 then 'utf8' WHEN 2 then 'binary' WHEN 3 then 'utf8' else NULL end) AS CHARACTER_SET_NAME,"+
		"(case internal_column_character_set(mc.atttyp) WHEN 0 then 'utf8_bin' WHEN 1 then 'utf8_bin' WHEN 2 then 'binary' WHEN 3 then 'utf8_bin' else NULL end) AS COLLATION_NAME,"+
		"(case when length(mc.attr_enum) > 0 then mo_show_visible_bin_enum(mc.atttyp, mc.attr_enum) else mo_show_visible_bin(mc.atttyp,3) end) as COLUMN_TYPE,"+
		"case when mc.att_constraint_type = 'p' or mk.key_priority = 3 then 'PRI' when mk.key_priority = 2 then 'UNI' when mk.key_priority = 1 then 'MUL' else '' end as COLUMN_KEY,"+
		"cast(case when mc.att_is_auto_increment = 1 then 'auto_increment' when mc.attr_has_generated = 1 then ifnull(mo_show_visible_bin(mc.attr_generated, 6), '') else '' end as varchar(24)) as EXTRA,"+
		"'select,insert,update,references' as `PRIVILEGES`,"+
		"mc.att_comment as COLUMN_COMMENT,"+
		"cast(case when mc.attr_has_generated = 1 then ifnull(cast(mo_show_visible_bin(mc.attr_generated, 5) as varchar(500)), '') else '' end as varchar(500)) as GENERATION_EXPRESSION,"+
		"(case when upper(mo_show_visible_bin(mc.atttyp,3)) like '%% SRID %%' "+
		" then cast(split_part(upper(mo_show_visible_bin(mc.atttyp,3)), ' SRID ', 2) as bigint) else NULL end) as SRS_ID "+
		"from mo_catalog.mo_columns mc join __mo_visible_tables mt ON mc.account_id = mt.account_id AND mc.att_database = mt.reldatabase AND mc.att_relname = mt.relname "+
		"left join (select ki.table_id, ki.column_name, "+
		"max(case when ki.type = 'PRIMARY' then 3 when ki.type = 'UNIQUE' and kp.part_count = 1 then 2 else 1 end) as key_priority "+
		"from mo_catalog.mo_indexes ki "+
		"join (select id, count(*) as part_count from mo_catalog.mo_indexes group by id) kp on ki.id = kp.id "+
		"where (ki.type = 'PRIMARY' or ki.ordinal_position = 1) and ki.type in ('PRIMARY', 'UNIQUE', 'MULTIPLE', 'FULLTEXT', 'SPATIAL') "+
		"group by ki.table_id, ki.column_name) mk ON mk.table_id = mt.rel_id AND mk.column_name = mc.attname "+
		"where mc.account_id = current_account_id() "+
		"and mc.att_is_hidden = 0 and mc.att_relname!='%s' and mc.att_relname not like '%s' and mc.attname != '%s' and mc.att_relname not like '%s' and mc.att_relname != '%s' and not startswith(mc.att_relname, '%s') and %s",
		catalog.MOAutoIncrTable, catalog.PrefixPriColName+"%", catalog.Row_ID, catalog.PartitionSubTableWildcard, catalog.MO_ACCOUNT_LOCK, catalog.IndexTableNamePrefix, catalog.NonTemporaryTableSQLPredicate("mt"))

	InformationSchemaColumnsV46DDL = informationSchemaSubscriptionColumnsDDL()
	// Historical upgrade entries retain their original definition, independently
	// of the compatibility view used when initializing a new CN in a mixed cluster.
	InformationSchemaColumnsV46UpgradeDDL = strings.NewReplacer(
		" WHEN 3 then 'utf8'", "", " WHEN 3 then 'utf8_bin'", "",
	).Replace(InformationSchemaColumnsV46DDL)
	InformationSchemaColumnsPreQueryPublicationDDL = informationSchemaColumnsWithBoolTinyIntOneDDL()
	InformationSchemaColumnsDDL                    = informationSchemaQueryPublicationColumns(InformationSchemaColumnsPreQueryPublicationDDL)
	InformationSchemaColumnsLocalCurrentDDL        = informationSchemaColumnsWithLocalPhysicalIndexFilter(InformationSchemaColumnsV41DDL)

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

	InformationSchemaProcesslistDDL = fmt.Sprintf("CREATE VIEW %s.PROCESSLIST AS "+
		"select node_id, conn_id, session_id, account, user, host, db, "+
		"session_start, command, info, txn_id, statement_id, statement_type, "+
		"query_type, sql_source_type, query_start, client_host, role, proxy_host "+
		"from PROCESSLIST() A", InformationDBConst)

	InformationSchemaUserPrivilegesDDL = "CREATE TABLE information_schema.USER_PRIVILEGES (" +
		"GRANTEE varchar(292) NOT NULL DEFAULT ''," +
		"TABLE_CATALOG varchar(512) NOT NULL DEFAULT ''," +
		"PRIVILEGE_TYPE varchar(64) NOT NULL DEFAULT ''," +
		"IS_GRANTABLE varchar(3) NOT NULL DEFAULT ''" +
		")"

	InformationSchemaSchemataLegacyDDL = "CREATE VIEW information_schema.SCHEMATA AS " +
		informationSchemaMetadataVisibilityCTE() + "SELECT " +
		"'def' AS CATALOG_NAME," +
		"datname AS SCHEMA_NAME," +
		"'utf8mb4' AS DEFAULT_CHARACTER_SET_NAME," +
		"'" + DefaultCollationForCharset("utf8mb4") + "' AS DEFAULT_COLLATION_NAME," +
		"cast(NULL as char(0)) AS SQL_PATH," +
		"cast('NO' as varchar(3)) AS DEFAULT_ENCRYPTION " +
		"FROM __mo_visible_databases"

	InformationSchemaSchemataDDL = "CREATE VIEW information_schema.SCHEMATA AS " +
		informationSchemaMetadataVisibilityCTE() + "SELECT " +
		"'def' AS CATALOG_NAME, db.datname AS SCHEMA_NAME," +
		"case when dd.version is null then " + databaseServerMetadataSQL(true) + " else " + databaseDefaultsMetadataSQL(true) + " end AS DEFAULT_CHARACTER_SET_NAME," +
		"case when dd.version is null then " + databaseServerMetadataSQL(false) + " else " + databaseDefaultsMetadataSQL(false) + " end AS DEFAULT_COLLATION_NAME," +
		"cast(NULL as char(0)) AS SQL_PATH," +
		"cast('NO' as varchar(3)) AS DEFAULT_ENCRYPTION " +
		"FROM __mo_visible_databases db LEFT JOIN mo_catalog.mo_database_defaults dd " +
		"ON dd.account_id = db.account_id AND dd.database_id = db.dat_id"

	InformationSchemaCharacterSetsDDL = "CREATE TABLE information_schema.CHARACTER_SETS (" +
		"CHARACTER_SET_NAME varchar(64)," +
		"DEFAULT_COLLATE_NAME varchar(64)," +
		"DESCRIPTION varchar(2048)," +
		"MAXLEN int unsigned" +
		")"

	InformationSchemaCharacterSetsData = informationSchemaCharacterSetsDataSQL()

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

	InformationSchemaTablesV41DDL = fmt.Sprintf("CREATE VIEW information_schema.TABLES AS "+informationSchemaMetadataVisibilityCTE()+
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
		"'"+DefaultCollationForCharset("utf8mb4")+"' AS TABLE_COLLATION,"+
		"if(relkind = 'v', NULL, 0) AS CHECKSUM,"+
		"if(relkind = 'v', NULL, if(partitioned = 0, '', cast('partitioned' as varchar(256)))) AS CREATE_OPTIONS,"+
		"cast(rel_comment as text) AS TABLE_COMMENT "+
		"FROM __mo_visible_tables tbl "+
		"WHERE tbl.account_id = current_account_id() and tbl.relname not like '%s' and %s and tbl.relname != '%s' and tbl.relkind != '%s'",
		catalog.IndexTableNamePrefix+"%", catalog.NonTemporaryTableSQLPredicate("tbl"), catalog.MO_ACCOUNT_LOCK, catalog.SystemPartitionRel)

	InformationSchemaTablesDDL     = informationSchemaSubscriptionTablesDDL()
	InformationSchemaTablesV118DDL = strings.NewReplacer(
		"tbl.relname not like '"+catalog.IndexTableNamePrefix+"%'",
		"not startswith(tbl.relname, '"+catalog.IndexTableNamePrefix+"')",
		"'"+DefaultCollationForCharset("utf8mb4")+"' AS TABLE_COLLATION,",
		"internal_table_collation(tbl.extra_info) AS TABLE_COLLATION,",
		// A freshly created table has no UPDATE/CHECK time (issue #31163):
		// do not fabricate one from CREATE_TIME. Views were already NULL.
		"if(relkind = 'v', NULL, created_time) AS UPDATE_TIME,",
		"cast(null as timestamp) AS UPDATE_TIME,",
		"if(relkind = 'v', NULL, created_time) AS CHECK_TIME,",
		"cast(null as timestamp) AS CHECK_TIME,",
	).Replace(InformationSchemaTablesDDL)

	// The released definitions above remain stable. Only current listings add
	// the physical-index classifier, independently in each SELECT branch.
	InformationSchemaTablesPreQueryPublicationDDL = strings.ReplaceAll(InformationSchemaTablesV118DDL,
		catalog.NonTemporaryTableSQLPredicate("tbl"),
		catalog.NonTemporaryTableSQLPredicate("tbl")+" and "+catalog.NonIndexRelationSQLPredicate("tbl"))
	InformationSchemaTablesCurrentDDL      = informationSchemaQueryPublicationTables(InformationSchemaTablesPreQueryPublicationDDL)
	InformationSchemaTablesLocalCurrentDDL = strings.Replace(InformationSchemaTablesV41DDL,
		catalog.NonTemporaryTableSQLPredicate("tbl"),
		catalog.NonTemporaryTableSQLPredicate("tbl")+" and "+catalog.NonIndexRelationSQLPredicate("tbl"), 1)

	InformationSchemaPartitionsDDL = informationSchemaPartitionsCreate +
		informationSchemaMetadataVisibilityCTE() + "SELECT " +
		informationSchemaPartitionsProjection +
		"mo_table_rows(`tbl`.`reldatabase`, coalesce(`pt`.`partition_table_name`, `tbl`.`relname`)) AS `TABLE_ROWS`," +
		informationSchemaPartitionsAverageRowLength +
		"mo_table_size(`tbl`.`reldatabase`, coalesce(`pt`.`partition_table_name`, `tbl`.`relname`)) AS `DATA_LENGTH`," +
		informationSchemaPartitionsProjectionTail +
		"FROM `__mo_visible_tables` `tbl` " +
		"LEFT JOIN `mo_catalog`.`mo_partition_metadata` `meta` ON `meta`.`table_id` = `tbl`.`rel_id` " +
		"LEFT JOIN `mo_catalog`.`mo_partition_tables` `pt` ON `pt`.`primary_table_id` = `tbl`.`rel_id` " +
		"WHERE `tbl`.`account_id` = current_account_id() " +
		// With the outer joins every visible table yields the MySQL row
		// shape: ordinary base tables get exactly one row with NULL
		// partition fields while partitioned tables keep one row per
		// physical partition. Guard the joined rows so partition
		// sub-tables, views, sequences, temporary tables and internal
		// index tables do not leak in as ordinary-table rows; stats stay
		// one evaluation per row on the real base or physical partition
		// identity (coalesce above).
		" AND " + catalog.NonIndexRelationSQLPredicate("tbl") +
		" AND " + catalog.NonTemporaryTableSQLPredicate("tbl") +
		" AND `tbl`.`relname` != '" + catalog.MO_ACCOUNT_LOCK + "'" +
		" AND `tbl`.`relkind` NOT IN ('" + catalog.SystemPartitionRel + "', '" +
		catalog.SystemViewRel + "', '" + catalog.SystemSequenceRel + "')"

	InformationSchemaViewsDDL = "CREATE VIEW information_schema.VIEWS AS " +
		informationSchemaMetadataVisibilityCTE() + "SELECT 'def' AS `TABLE_CATALOG`," +
		"tbl.reldatabase AS `TABLE_SCHEMA`," +
		"tbl.relname AS `TABLE_NAME`," +
		informationSchemaViewDefinitionSQL + " AS `VIEW_DEFINITION`," +
		"cast(coalesce(" + informationSchemaViewCheckOptionSQL + ", 'NONE') as varchar(9)) AS `CHECK_OPTION`," +
		"cast('NO' as varchar(3)) AS `IS_UPDATABLE`," +
		"usr.user_name + '@' + usr.user_host AS `DEFINER`," +
		"'DEFINER' AS `SECURITY_TYPE`," +
		"'utf8mb4' AS `CHARACTER_SET_CLIENT`," +
		"'" + DefaultCollationForCharset("utf8mb4") + "' AS `COLLATION_CONNECTION` " +
		informationSchemaViewsSourceSQL

	// Legacy mo_indexes rows encode the default B-tree algorithm as either NULL
	// or an empty string. Normalize that representation at the MySQL-compatible
	// information_schema boundary so ORM filters on INDEX_TYPE remain effective.

	// InformationSchemaViewsLegacyDDL is installed until every CN supports the
	// parser-derived definition function. It must not reference a function ID an
	// older remote receiver cannot resolve.
	InformationSchemaViewsLegacyDDL = "CREATE VIEW information_schema.VIEWS AS " +
		informationSchemaMetadataVisibilityCTE() + "SELECT 'def' AS `TABLE_CATALOG`," +
		"tbl.reldatabase AS `TABLE_SCHEMA`," +
		"tbl.relname AS `TABLE_NAME`," +
		"tbl.rel_createsql AS `VIEW_DEFINITION`," +
		"cast('NONE' as varchar(9)) AS `CHECK_OPTION`," +
		"'YES' AS `IS_UPDATABLE`," +
		"usr.user_name + '@' + usr.user_host AS `DEFINER`," +
		"'DEFINER' AS `SECURITY_TYPE`," +
		"'utf8mb4' AS `CHARACTER_SET_CLIENT`," +
		"'" + DefaultCollationForCharset("utf8mb4") + "' AS `COLLATION_CONNECTION` " +
		informationSchemaViewsSourceSQL
	// InformationSchemaStatisticsDDL is the historical STATISTICS
	// template: SUB_PART is the unconditional SQL NULL persisted by every
	// pre-fix binary. Historical upgrade handlers keep publishing this
	// text, so its identity stays byte-stable.
	InformationSchemaStatisticsDDL = fmt.Sprintf("CREATE VIEW information_schema.`STATISTICS` AS "+informationSchemaMetadataVisibilityCTE()+
		"select 'def' AS `TABLE_CATALOG`,"+
		"`tbl`.`reldatabase` AS `TABLE_SCHEMA`,"+
		"`tbl`.`relname` AS `TABLE_NAME`,"+
		"if(((`idx`.`type` = 'PRIMARY') or (`idx`.`type` = 'UNIQUE')),0,1) AS `NON_UNIQUE`,"+
		"`tbl`.`reldatabase` AS `INDEX_SCHEMA`,"+
		"`idx`.`name` AS `INDEX_NAME`,"+
		"`idx`.`ordinal_position` AS `SEQ_IN_INDEX`,"+
		"if(`tcl`.`att_is_hidden` = 1 and `tcl`.`attr_has_generated` = 1, NULL, `idx`.`column_name`) AS `COLUMN_NAME`,"+
		"'A' AS `COLLATION`,"+
		"0 AS `CARDINALITY`,"+
		"NULL AS `SUB_PART`,"+
		"NULL AS `PACKED`,"+
		"if((`tcl`.`attnotnull` = 0),'YES','') AS `NULLABLE`,"+
		"coalesce(nullif(`idx`.`algo`, ''), 'BTREE') AS `INDEX_TYPE`,"+
		"if(((`idx`.`type` = 'PRIMARY') or (`idx`.`type` = 'UNIQUE')),'','') AS `COMMENT`,"+
		"`idx`.`comment` AS `INDEX_COMMENT`,"+
		"if(`idx`.`is_visible`,'YES','NO') AS `IS_VISIBLE`,"+
		"if(`tcl`.`att_is_hidden` = 1 and `tcl`.`attr_has_generated` = 1, mo_show_visible_bin(`tcl`.`attr_generated`, 5), NULL) AS `EXPRESSION` "+
		"from (`mo_catalog`.`mo_indexes` `idx` "+
		"join `__mo_visible_tables` `tbl` on (`idx`.`table_id` = `tbl`.`rel_id`)) "+
		"join `mo_catalog`.`mo_columns` `tcl` on (`idx`.`table_id` = `tcl`.`att_relname_id` and `idx`.`column_name` = `tcl`.`attname` "+
		"and `tcl`.`account_id` = `tbl`.`account_id` and `tcl`.`att_database` = `tbl`.`reldatabase` and `tcl`.`att_relname` = `tbl`.`relname`) "+
		"where `tbl`.`account_id` = current_account_id() and not startswith(`tbl`.`relname`, '%s') and %s "+
		"group by `tbl`.`reldatabase`, `tbl`.`relname`, `idx`.`type`, `idx`.`name`, "+
		"`idx`.`ordinal_position`, `idx`.`column_name`, `tcl`.`attnotnull`, `idx`.`algo`, "+
		"`idx`.`comment`, `idx`.`is_visible`, `tcl`.`att_is_hidden`, `tcl`.`attr_has_generated`, `tcl`.`attr_generated`",
		catalog.IndexTableNamePrefix, catalog.NonTemporaryTableSQLPredicate("tbl"))
	// IndexCollationExpr is shared with SHOW INDEX. Old index definitions
	// have no key_part_order and retain the default ascending report.
	// Read the text value and test the suffix starting at the 1-based ordinal.
	// Use the exact BIGINT argument type for SUBSTRING. Implicit integer
	// coercion, typed JSON rendering and bounded substring metadata require
	// admission protocols that are unavailable during fresh bootstrap.
	IndexCollationExpr = "case when startswith(substring(json_extract_string(nullif(`idx`.`algo_params`, ''), '$." + catalog.IndexAlgoParamKeyPartOrder +
		"'), cast(`idx`.`ordinal_position` as signed)), 'D') then 'D' else 'A' end"

	// The v4.0.7 definition reports the retained prefix length of each
	// index part from the canonical mo_indexes.algo_params metadata and
	// remains SQL NULL when the whole column is indexed (#30935).
	InformationSchemaStatisticsPrefixSubPartDDL = strings.NewReplacer(
		"NULL AS `SUB_PART`,",
		"mo_index_sub_part(`idx`.`algo_params`, `idx`.`column_name`) AS `SUB_PART`,",
		"`idx`.`ordinal_position`, `idx`.`column_name`, `tcl`.`attnotnull`,",
		"`idx`.`ordinal_position`, `idx`.`column_name`, `idx`.`algo_params`, `tcl`.`attnotnull`,",
	).Replace(InformationSchemaStatisticsDDL)

	// The current definition also reports the declared key part order.
	InformationSchemaStatisticsIndexOrderDDL = strings.Replace(
		InformationSchemaStatisticsPrefixSubPartDDL,
		"'A' AS `COLLATION`,",
		IndexCollationExpr+" AS `COLLATION`,",
		1,
	)

	InformationSchemaReferentialConstraintsDDL = "CREATE VIEW information_schema.REFERENTIAL_CONSTRAINTS AS " +
		informationSchemaMetadataVisibilityCTE() + "SELECT " +
		"'def' AS CONSTRAINT_CATALOG, " +
		"fk.db_name AS CONSTRAINT_SCHEMA, " +
		"fk.constraint_name AS CONSTRAINT_NAME, " +
		"'def' AS UNIQUE_CONSTRAINT_CATALOG, " +
		"fk.refer_db_name AS UNIQUE_CONSTRAINT_SCHEMA, " +
		"fk.referenced_index_name AS UNIQUE_CONSTRAINT_NAME," +
		"'NONE' AS MATCH_OPTION, " +
		"replace(fk.on_update, '_', ' ') AS UPDATE_RULE, " +
		"replace(fk.on_delete, '_', ' ') AS DELETE_RULE, " +
		"fk.table_name AS TABLE_NAME, " +
		"fk.refer_table_name AS REFERENCED_TABLE_NAME " +
		"FROM (" +
		"SELECT db_name, table_name, constraint_name, refer_db_name, refer_table_name, on_update, on_delete, referenced_index_name " +
		"FROM mo_catalog.mo_foreign_keys " +
		"GROUP BY db_name, table_name, constraint_name, refer_db_name, refer_table_name, on_update, on_delete, referenced_index_name" +
		") fk " +
		"JOIN __mo_visible_tables fk_tbl " +
		"ON fk.db_name = fk_tbl.reldatabase AND fk.table_name = fk_tbl.relname"

	// CHECK_CONSTRAINTS is backed by a table function because CHECK metadata is
	// stored in the serialized SchemaExtra of each table.  The function decodes
	// that metadata at query time and applies the current tenant's visibility.
	InformationSchemaCheckConstraintsDDL = "CREATE VIEW information_schema.CHECK_CONSTRAINTS AS " +
		informationSchemaMetadataVisibilityCTE() + "SELECT " +
		"cc.constraint_catalog AS CONSTRAINT_CATALOG, " +
		"cc.constraint_schema AS CONSTRAINT_SCHEMA, " +
		"cc.constraint_name AS CONSTRAINT_NAME, " +
		"cc.check_clause AS CHECK_CLAUSE " +
		"FROM mo_check_constraints() cc " +
		"JOIN __mo_visible_tables check_tbl " +
		"ON cc.constraint_schema = check_tbl.reldatabase AND cc.table_name = check_tbl.relname"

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

	InformationSchemaTablePrivilegesDDL = "CREATE VIEW information_schema.`TABLE_PRIVILEGES` AS " +
		informationSchemaMetadataVisibilityCTE() +
		", __mo_can_inspect_all_table_grants AS (" +
		"SELECT 1 FROM mo_catalog.mo_role_privs inspect_priv " +
		"JOIN __mo_active_roles inspect_role ON inspect_priv.role_id = inspect_role.role_id " +
		"WHERE inspect_priv.obj_type = 'account' AND inspect_priv.obj_id = 0 " +
		"AND inspect_priv.privilege_level = '*' " +
		"AND inspect_priv.privilege_name IN ('manage grants','account all','account ownership') LIMIT 1" +
		"), __mo_authorized_table_grants AS (" +
		"SELECT grant_priv.role_id, grant_priv.obj_id, grant_priv.privilege_name, grant_priv.with_grant_option " +
		"FROM mo_catalog.mo_role_privs grant_priv " +
		"JOIN __mo_active_roles grant_role ON grant_priv.role_id = grant_role.role_id " +
		"WHERE grant_priv.obj_type IN ('table','view') AND grant_priv.privilege_level IN ('d.t','t') " +
		"UNION ALL " +
		"SELECT grant_priv.role_id, grant_priv.obj_id, grant_priv.privilege_name, grant_priv.with_grant_option " +
		"FROM mo_catalog.mo_role_privs grant_priv " +
		"WHERE EXISTS (SELECT 1 FROM __mo_can_inspect_all_table_grants) " +
		"AND grant_priv.role_id NOT IN (SELECT role_id FROM __mo_active_roles) " +
		"AND grant_priv.obj_type IN ('table','view') AND grant_priv.privilege_level IN ('d.t','t')" +
		"), __mo_concrete_table_privileges(privilege_type) AS (" +
		"SELECT 'SELECT' UNION ALL SELECT 'INSERT' UNION ALL SELECT 'UPDATE' UNION ALL SELECT 'TRUNCATE' " +
		"UNION ALL SELECT 'DELETE' UNION ALL SELECT 'REFERENCE' UNION ALL SELECT 'INDEX' UNION ALL SELECT 'VALUES'" +
		"), __mo_expanded_table_grant_rows AS (" +
		"SELECT grant_priv.role_id, grant_priv.obj_id, upper(grant_priv.privilege_name) AS privilege_type, " +
		"grant_priv.with_grant_option FROM __mo_authorized_table_grants grant_priv " +
		"WHERE grant_priv.privilege_name <> 'table all' " +
		"UNION ALL " +
		"SELECT grant_priv.role_id, grant_priv.obj_id, concrete_priv.privilege_type, grant_priv.with_grant_option " +
		"FROM __mo_authorized_table_grants grant_priv CROSS JOIN __mo_concrete_table_privileges concrete_priv " +
		"WHERE grant_priv.privilege_name = 'table all'" +
		"), __mo_expanded_table_grants AS (" +
		"SELECT role_id, obj_id, privilege_type, " +
		"max(cast(with_grant_option AS int)) = 1 AS with_grant_option " +
		"FROM __mo_expanded_table_grant_rows GROUP BY role_id, obj_id, privilege_type" +
		") SELECT " +
		"CAST(coalesce(granted_role.role_name, '') AS varchar(292)) AS `GRANTEE`," +
		"CAST('def' AS varchar(512)) AS `TABLE_CATALOG`," +
		"CAST(coalesce(tbl.reldatabase, '') AS varchar(64)) AS `TABLE_SCHEMA`," +
		"CAST(coalesce(tbl.relname, '') AS varchar(64)) AS `TABLE_NAME`," +
		"CAST(coalesce(grant_priv.privilege_type, '') AS varchar(64)) AS `PRIVILEGE_TYPE`," +
		"CAST(coalesce(case when grant_priv.with_grant_option then 'YES' else 'NO' end, '') AS varchar(3)) AS `IS_GRANTABLE` " +
		"FROM __mo_expanded_table_grants grant_priv " +
		"JOIN mo_catalog.mo_role granted_role ON grant_priv.role_id = granted_role.role_id " +
		"JOIN __mo_visible_tables tbl ON grant_priv.obj_id = tbl.rel_logical_id " +
		"WHERE tbl.account_id = current_account_id()"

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

	InformationSchemaTableConstraintsDDL = fmt.Sprintf("CREATE VIEW information_schema.TABLE_CONSTRAINTS AS "+informationSchemaMetadataVisibilityCTE()+"SELECT "+
		"'def' AS CONSTRAINT_CATALOG, "+
		"tbl.reldatabase AS CONSTRAINT_SCHEMA, "+
		"idx.name AS CONSTRAINT_NAME, "+
		"tbl.reldatabase AS TABLE_SCHEMA, "+
		"tbl.relname AS TABLE_NAME, "+
		"case idx.type when 'PRIMARY' then 'PRIMARY KEY' else idx.type end AS CONSTRAINT_TYPE, "+
		"'YES' AS ENFORCED "+
		"FROM mo_catalog.mo_indexes idx "+
		"join __mo_visible_tables tbl on idx.table_id = tbl.rel_id "+
		"where tbl.account_id = current_account_id() and idx.type in ('PRIMARY', 'UNIQUE') and not startswith(tbl.relname, '%s') and %s "+
		"group by tbl.reldatabase, idx.name, tbl.relname, idx.type UNION ALL "+
		"SELECT 'def' AS CONSTRAINT_CATALOG, "+
		"fk.db_name AS CONSTRAINT_SCHEMA, "+
		"fk.constraint_name AS CONSTRAINT_NAME, "+
		"fk.db_name AS TABLE_SCHEMA, "+
		"fk.table_name AS TABLE_NAME, "+
		"'FOREIGN KEY' AS CONSTRAINT_TYPE, "+
		"'YES' AS ENFORCED "+
		"FROM mo_catalog.mo_foreign_keys fk "+
		"join __mo_visible_tables fk_tbl on fk.db_name = fk_tbl.reldatabase and fk.table_name = fk_tbl.relname "+
		"group by fk.db_name, fk.constraint_name, fk.table_name UNION ALL "+
		"SELECT cc.constraint_catalog AS CONSTRAINT_CATALOG, "+
		"cc.constraint_schema AS CONSTRAINT_SCHEMA, "+
		"cc.constraint_name AS CONSTRAINT_NAME, "+
		"cc.constraint_schema AS TABLE_SCHEMA, "+
		"cc.table_name AS TABLE_NAME, "+
		"cc.constraint_type AS CONSTRAINT_TYPE, "+
		"cc.enforced AS ENFORCED "+
		"FROM mo_check_constraints() cc "+
		"join __mo_visible_tables check_tbl on cc.constraint_schema = check_tbl.reldatabase and cc.table_name = check_tbl.relname", catalog.IndexTableNamePrefix, catalog.NonTemporaryTableSQLPredicate("tbl"))

	InformationSchemaTableConstraintsLegacyDDL = fmt.Sprintf("CREATE VIEW information_schema.TABLE_CONSTRAINTS AS "+informationSchemaMetadataVisibilityCTE()+"SELECT "+
		"'def' AS CONSTRAINT_CATALOG, "+
		"tbl.reldatabase AS CONSTRAINT_SCHEMA, "+
		"idx.name AS CONSTRAINT_NAME, "+
		"tbl.reldatabase AS TABLE_SCHEMA, "+
		"tbl.relname AS TABLE_NAME, "+
		"case idx.type when 'PRIMARY' then 'PRIMARY KEY' else idx.type end AS CONSTRAINT_TYPE, "+
		"'YES' AS ENFORCED "+
		"FROM mo_catalog.mo_indexes idx "+
		"join __mo_visible_tables tbl on idx.table_id = tbl.rel_id "+
		"where tbl.account_id = current_account_id() and idx.type in ('PRIMARY', 'UNIQUE') and not startswith(tbl.relname, '%s') and %s "+
		"group by tbl.reldatabase, idx.name, tbl.relname, idx.type UNION ALL "+
		"SELECT 'def' AS CONSTRAINT_CATALOG, "+
		"fk.db_name AS CONSTRAINT_SCHEMA, "+
		"fk.constraint_name AS CONSTRAINT_NAME, "+
		"fk.db_name AS TABLE_SCHEMA, "+
		"fk.table_name AS TABLE_NAME, "+
		"'FOREIGN KEY' AS CONSTRAINT_TYPE, "+
		"'YES' AS ENFORCED "+
		"FROM mo_catalog.mo_foreign_keys fk "+
		"join __mo_visible_tables fk_tbl on fk.db_name = fk_tbl.reldatabase and fk.table_name = fk_tbl.relname "+
		"group by fk.db_name, fk.constraint_name, fk.table_name",
		catalog.IndexTableNamePrefix, catalog.NonTemporaryTableSQLPredicate("tbl"))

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

func informationSchemaCharacterSetsDataSQL() string {
	values := []string{
		fmt.Sprintf("('binary','%s','Binary pseudo charset',1)", DefaultCollationForCharset("binary")),
		fmt.Sprintf("('utf8','%s','UTF-8 Unicode',%d)", DefaultCollationForCharset("utf8"), characterSetMaxBytes("utf8")),
		fmt.Sprintf("('utf8mb4','%s','UTF-8 Unicode',%d)", DefaultCollationForCharset("utf8mb4"), characterSetMaxBytes("utf8mb4")),
	}
	return "INSERT INTO information_schema.CHARACTER_SETS VALUES " + strings.Join(values, ",")
}

// SubscriptionMetadataVisibilitySQL mirrors the canonical
// information_schema table visibility rules using only subscriber-local
// objects. Subscription tables are virtual in the subscriber catalog, so the
// supported grant surface is database/global scope; exact table grants cannot
// be resolved there. Subscriber role IDs are never evaluated in the publisher
// account.
// subscriptionNames is a comma-separated list of already escaped SQL literals.
func SubscriptionMetadataVisibilitySQL(subscriptionNames string, protocolVersion int64) string {
	activeRolesSQL := "SELECT role_id FROM mo_current_roles() role_closure"
	if protocolVersion < defines.MORPCVersion41 {
		// Match the persisted information_schema compatibility view during a
		// rolling deployment. The full local table-function closure is available
		// only after every CN supports protocol v41.
		activeRolesSQL = "SELECT current_role_id() UNION " +
			"SELECT rg.granted_id FROM mo_catalog.mo_role_grant rg " +
			"WHERE rg.grantee_id = current_role_id()"
	}
	return fmt.Sprintf(`WITH __subscription_active_roles(role_id) AS (
    %s
), __subscription_databases AS (
    SELECT dat_id, datname, owner
    FROM mo_catalog.mo_database
    WHERE account_id = current_account_id() AND datname IN (%s)
), __subscription_broad_visibility AS (
    SELECT db.dat_id, db.datname
    FROM __subscription_databases db
    WHERE db.owner IN (SELECT role_id FROM __subscription_active_roles)
       OR EXISTS (
            SELECT 1
            FROM mo_catalog.mo_role_privs rp
            JOIN __subscription_active_roles ar ON rp.role_id = ar.role_id
            WHERE rp.obj_type IN ('table','view') AND (
                (rp.privilege_level = '*.*' AND rp.obj_id = 0)
                OR (rp.privilege_level IN ('d.*','*') AND rp.obj_id = db.dat_id)
            )
       )
       OR EXISTS (
            SELECT 1
            FROM mo_catalog.mo_role_privs rp
            JOIN __subscription_active_roles ar ON rp.role_id = ar.role_id
            WHERE rp.obj_type = 'database'
              AND rp.privilege_name IN ('show tables','database all','database ownership')
              AND ((rp.privilege_level IN ('*','*.*') AND rp.obj_id = 0)
                   OR (rp.privilege_level = 'd' AND rp.obj_id = db.dat_id))
       )
)
SELECT datname, 1 AS all_tables, 0 AS table_id
FROM __subscription_broad_visibility`, activeRolesSQL, subscriptionNames)
}

var trustedInformationSchemaViewTemplates = map[string][]string{
	"schemata": {
		InformationSchemaSchemataDDL,
		InformationSchemaSchemataLegacyDDL,
	},
	"tables": {
		InformationSchemaTablesCurrentDDL,
		InformationSchemaTablesV118DDL,
		InformationSchemaTablesDDL,
		InformationSchemaTablesV41DDL,
		InformationSchemaTablesLocalCurrentDDL,
	},
	"views": {
		InformationSchemaViewsDDL,
		InformationSchemaViewsLegacyDDL,
	},
	"statistics": {
		InformationSchemaStatisticsPrefixSubPartDDL,
		InformationSchemaStatisticsDDL,
	},
	"partitions": {
		InformationSchemaPartitionsDDL,
		InformationSchemaPartitionsRelease428DDL,
	},
	"key_column_usage": {
		InformationSchemaKeyColumnUsageDDL,
	},
	"processlist": {
		InformationSchemaProcesslistDDL,
	},
	"referential_constraints": {
		InformationSchemaReferentialConstraintsDDL,
	},
	"check_constraints": {
		InformationSchemaCheckConstraintsDDL,
	},
	"table_privileges": {
		InformationSchemaTablePrivilegesDDL,
	},
	"collation_character_set_applicability": {
		InformationSchemaCollationCharacterSetApplicabilityDDL,
	},
	"table_constraints": {
		InformationSchemaTableConstraintsDDL,
		InformationSchemaTableConstraintsLegacyDDL,
	},
	"property_graphs": {
		InformationSchemaPropertyGraphsDDL,
	},
	"pg_element_tables": {
		InformationSchemaPGElementTablesDDL,
	},
	"pg_element_table_key_columns": {
		InformationSchemaPGElementTableKeyColumnsDDL,
	},
	"pg_edge_table_components": {
		InformationSchemaPGEdgeTableComponentsDDL,
	},
	"pg_element_table_labels": {
		InformationSchemaPGElementTableLabelsDDL,
	},
	"pg_labels": {
		InformationSchemaPGLabelsDDL,
	},
	"pg_element_table_properties": {
		InformationSchemaPGElementTablePropertiesDDL,
	},
	"pg_label_properties": {
		InformationSchemaPGLabelPropertiesDDL,
	},
	"pg_property_data_types": {
		InformationSchemaPGPropertyDataTypesDDL,
	},
	"pg_property_graph_privileges": {
		InformationSchemaPGPropertyGraphPrivilegesDDL,
	},
}

// IsTrustedInformationSchemaViewName reports whether relName is a known
// system view template under information_schema (excluding COLUMNS, which is
// checked separately via ViewMetadataColumnsDDL).
func IsTrustedInformationSchemaViewName(relName string) bool {
	_, ok := trustedInformationSchemaViewTemplates[strings.ToLower(relName)]
	return ok
}

// IsTrustedInformationSchemaViewDefinition reports whether definition matches
// one of the trusted current or historical system templates for relName.
func IsTrustedInformationSchemaViewDefinition(relName, definition string) bool {
	templates, ok := trustedInformationSchemaViewTemplates[strings.ToLower(relName)]
	if !ok {
		return false
	}
	for _, expected := range templates {
		if InformationSchemaViewDefinitionMatches(definition, expected) {
			return true
		}
	}
	return false
}
