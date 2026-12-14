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

package sysview

import "strings"

// SQL/PGQ information schema views (ISO/IEC 9075-16, clause 15).
//
// A property graph is a mo_tables row with relkind 'g' that stores only its
// declaration. mo_property_graph_metadata expands a declaration into rows
// when the view is read, so these views describe a graph as it is now. A
// session sees the graphs it could see as tables: its own, those of its
// databases, and those it holds a privilege on.
//
// PROPERTY_GRAPHS has one column the standard does not: STATUS is VALID when
// the declaration still fits its base tables and INVALID otherwise.
//
// TODO: the standard's five label-set views are not provided, as in
// PostgreSQL 19: 15.2 PG_DEFINED_LABEL_SETS, 15.3 PG_DEFINED_LABEL_SET_LABELS,
// 15.4 PG_EDGE_DEFINED_LABEL_SETS, 15.6 PG_EDGE_TRIPLETS and 15.15
// PG_VERTEX_DEFINED_LABEL_SETS. They regroup, by the set of labels an element
// table carries, what the views below already report, and the published
// schema does not say how a label set's identifier is formed.

const (
	propertyGraphFunction = "mo_property_graph_metadata"
	propertyGraphKind     = "g"
)

// propertyGraphNameColumns are the three columns that identify a graph.
const propertyGraphNameColumns = "CAST('def' AS varchar(512)) AS `PROPERTY_GRAPH_CATALOG`, " +
	"CAST(g.reldatabase AS varchar(64)) AS `PROPERTY_GRAPH_SCHEMA`, " +
	"CAST(g.relname AS varchar(64)) AS `PROPERTY_GRAPH_NAME`"

// propertyGraphView defines information_schema.<name> over the metadata rows
// of one kind. columns follow the graph's name columns.
func propertyGraphView(name, columns, rowKind string, distinct bool) string {
	selectClause := "SELECT "
	if distinct {
		selectClause = "SELECT DISTINCT "
	}
	return "CREATE VIEW information_schema.`" + name + "` AS " +
		informationSchemaMetadataVisibilityCTE() + " " + selectClause +
		propertyGraphNameColumns + ", " + columns + " " + propertyGraphRows(rowKind)
}

// propertyGraphRows is the FROM clause of the metadata rows of one kind over
// the visible graphs.
func propertyGraphRows(rowKind string) string {
	return "FROM __mo_visible_tables g CROSS APPLY " + propertyGraphFunction + "(g.reldatabase, g.rel_createsql) m " +
		"WHERE g.relkind = '" + propertyGraphKind + "' AND m.row_kind = '" + rowKind + "'"
}

func propertyGraphNullColumns(names ...string) string {
	columns := make([]string, len(names))
	for i, name := range names {
		typ := "varchar(64)"
		if strings.HasSuffix(name, "!") {
			name, typ = strings.TrimSuffix(name, "!"), "bigint unsigned"
		}
		columns[i] = "CAST(NULL AS " + typ + ") AS `" + name + "`"
	}
	return strings.Join(columns, ", ")
}

var (
	// 15.16 PROPERTY_GRAPHS
	InformationSchemaPropertyGraphsDDL = propertyGraphView("PROPERTY_GRAPHS",
		"CAST(m.status AS varchar(7)) AS `STATUS`", "GRAPH", false)

	// 15.10 PG_ELEMENT_TABLES
	InformationSchemaPGElementTablesDDL = propertyGraphView("PG_ELEMENT_TABLES",
		"CAST(m.element_alias AS varchar(64)) AS `ELEMENT_TABLE_ALIAS`, "+
			"CAST(m.element_kind AS varchar(6)) AS `ELEMENT_TABLE_KIND`, "+
			"CAST('def' AS varchar(512)) AS `TABLE_CATALOG`, "+
			"CAST(g.reldatabase AS varchar(64)) AS `TABLE_SCHEMA`, "+
			"CAST(m.table_name AS varchar(64)) AS `TABLE_NAME`, "+
			"CAST(NULL AS varchar(64)) AS `ELEMENT_TABLE_DEFINITION`", "ELEMENT", false)

	// 15.7 PG_ELEMENT_TABLE_KEY_COLUMNS
	InformationSchemaPGElementTableKeyColumnsDDL = propertyGraphView("PG_ELEMENT_TABLE_KEY_COLUMNS",
		"CAST(m.element_alias AS varchar(64)) AS `ELEMENT_TABLE_ALIAS`, "+
			"CAST(m.column_name AS varchar(64)) AS `COLUMN_NAME`, "+
			"CAST(m.ordinal_position AS bigint unsigned) AS `ORDINAL_POSITION`", "KEY", false)

	// 15.5 PG_EDGE_TABLE_COMPONENTS
	InformationSchemaPGEdgeTableComponentsDDL = propertyGraphView("PG_EDGE_TABLE_COMPONENTS",
		"CAST(m.element_alias AS varchar(64)) AS `EDGE_TABLE_ALIAS`, "+
			"CAST(m.vertex_alias AS varchar(64)) AS `VERTEX_TABLE_ALIAS`, "+
			"CAST(m.edge_end AS varchar(11)) AS `EDGE_END`, "+
			"CAST(m.column_name AS varchar(64)) AS `EDGE_TABLE_COLUMN_NAME`, "+
			"CAST(m.vertex_column_name AS varchar(64)) AS `VERTEX_TABLE_COLUMN_NAME`, "+
			"CAST(m.ordinal_position AS bigint unsigned) AS `ORDINAL_POSITION`", "EDGE_END", false)

	// 15.8 PG_ELEMENT_TABLE_LABELS
	InformationSchemaPGElementTableLabelsDDL = propertyGraphView("PG_ELEMENT_TABLE_LABELS",
		"CAST(m.element_alias AS varchar(64)) AS `ELEMENT_TABLE_ALIAS`, "+
			"CAST(m.label_name AS varchar(64)) AS `LABEL_NAME`", "LABEL", false)

	// 15.12 PG_LABELS
	InformationSchemaPGLabelsDDL = propertyGraphView("PG_LABELS",
		"CAST(m.label_name AS varchar(64)) AS `LABEL_NAME`", "LABEL", true)

	// 15.9 PG_ELEMENT_TABLE_PROPERTIES. A property is a column of its element
	// table, so its expression is that column's quoted name.
	InformationSchemaPGElementTablePropertiesDDL = propertyGraphView("PG_ELEMENT_TABLE_PROPERTIES",
		"CAST(m.element_alias AS varchar(64)) AS `ELEMENT_TABLE_ALIAS`, "+
			"CAST(m.property_name AS varchar(64)) AS `PROPERTY_NAME`, "+
			"CAST(concat('`', replace(m.column_name, '`', '``'), '`') AS varchar(256)) AS `PROPERTY_EXPRESSION`", "PROPERTY", true)

	// 15.11 PG_LABEL_PROPERTIES
	InformationSchemaPGLabelPropertiesDDL = propertyGraphView("PG_LABEL_PROPERTIES",
		"CAST(m.label_name AS varchar(64)) AS `LABEL_NAME`, "+
			"CAST(m.property_name AS varchar(64)) AS `PROPERTY_NAME`", "PROPERTY", true)

	// 15.13 PG_PROPERTY_DATA_TYPES. The type of a property is the type of the
	// base column it exposes, as COLUMNS reports it; a property whose column
	// the session cannot see, or no longer exists, has a NULL type.
	InformationSchemaPGPropertyDataTypesDDL = "CREATE VIEW information_schema.`PG_PROPERTY_DATA_TYPES` AS " +
		informationSchemaMetadataVisibilityCTE() + " SELECT DISTINCT " + propertyGraphNameColumns + ", " +
		"CAST(m.property_name AS varchar(64)) AS `PROPERTY_NAME`, " +
		"c.DATA_TYPE AS `DATA_TYPE`, " +
		"c.CHARACTER_MAXIMUM_LENGTH AS `CHARACTER_MAXIMUM_LENGTH`, " +
		"c.CHARACTER_OCTET_LENGTH AS `CHARACTER_OCTET_LENGTH`, " +
		propertyGraphNullColumns("CHARACTER_SET_CATALOG", "CHARACTER_SET_SCHEMA") + ", " +
		"c.CHARACTER_SET_NAME AS `CHARACTER_SET_NAME`, " +
		propertyGraphNullColumns("COLLATION_CATALOG", "COLLATION_SCHEMA") + ", " +
		"c.COLLATION_NAME AS `COLLATION_NAME`, " +
		"c.NUMERIC_PRECISION AS `NUMERIC_PRECISION`, " +
		propertyGraphNullColumns("NUMERIC_PRECISION_RADIX!") + ", " +
		"c.NUMERIC_SCALE AS `NUMERIC_SCALE`, " +
		"c.DATETIME_PRECISION AS `DATETIME_PRECISION`, " +
		propertyGraphNullColumns("INTERVAL_TYPE", "INTERVAL_PRECISION!",
			"USER_DEFINED_TYPE_CATALOG", "USER_DEFINED_TYPE_SCHEMA", "USER_DEFINED_TYPE_NAME",
			"SCOPE_CATALOG", "SCOPE_SCHEMA", "SCOPE_NAME", "MAXIMUM_CARDINALITY!") + ", " +
		"CAST(m.property_name AS varchar(64)) AS `DTD_IDENTIFIER` " +
		"FROM __mo_visible_tables g CROSS APPLY " + propertyGraphFunction + "(g.reldatabase, g.rel_createsql) m " +
		"LEFT JOIN information_schema.`COLUMNS` c ON c.TABLE_SCHEMA = g.reldatabase " +
		"AND c.TABLE_NAME = m.table_name AND lower(c.COLUMN_NAME) = m.column_name " +
		"WHERE g.relkind = '" + propertyGraphKind + "' AND m.row_kind = 'PROPERTY'"

	// 15.14 PG_PROPERTY_GRAPH_PRIVILEGES. A graph's grants are the table
	// grants on its relation. A session sees the grants made to its roles,
	// and every grant when it may manage grants.
	InformationSchemaPGPropertyGraphPrivilegesDDL = "CREATE VIEW information_schema.`PG_PROPERTY_GRAPH_PRIVILEGES` AS " +
		informationSchemaMetadataVisibilityCTE() +
		", __mo_can_inspect_all_graph_grants AS (" +
		"SELECT 1 FROM mo_catalog.mo_role_privs inspect_priv " +
		"JOIN __mo_active_roles inspect_role ON inspect_priv.role_id = inspect_role.role_id " +
		"WHERE inspect_priv.obj_type = 'account' AND inspect_priv.obj_id = 0 " +
		"AND inspect_priv.privilege_level = '*' " +
		"AND inspect_priv.privilege_name IN ('manage grants','account all','account ownership') LIMIT 1" +
		") SELECT " +
		"CAST(coalesce(grantor.user_name, '') AS varchar(292)) AS `GRANTOR`, " +
		"CAST(p.role_name AS varchar(292)) AS `GRANTEE`, " +
		propertyGraphNameColumns + ", " +
		"CAST(upper(p.privilege_name) AS varchar(64)) AS `PRIVILEGE_TYPE`, " +
		"CAST(case when p.with_grant_option then 'YES' else 'NO' end AS varchar(3)) AS `IS_GRANTABLE` " +
		"FROM __mo_visible_tables g " +
		"JOIN mo_catalog.mo_role_privs p ON p.obj_type = 'table' AND p.privilege_level IN ('d.t','t') " +
		"AND p.obj_id = g.rel_logical_id " +
		"LEFT JOIN mo_catalog.mo_user grantor ON grantor.user_id = p.operation_user_id " +
		"WHERE g.relkind = '" + propertyGraphKind + "' AND (" +
		"p.role_id IN (SELECT role_id FROM __mo_active_roles) " +
		"OR EXISTS (SELECT 1 FROM __mo_can_inspect_all_graph_grants))"

	// PropertyGraphViews lists the views by name, in creation order.
	// PG_PROPERTY_DATA_TYPES reads COLUMNS and so comes after it.
	PropertyGraphViews = []struct{ Name, DDL string }{
		{"PROPERTY_GRAPHS", InformationSchemaPropertyGraphsDDL},
		{"PG_ELEMENT_TABLES", InformationSchemaPGElementTablesDDL},
		{"PG_ELEMENT_TABLE_KEY_COLUMNS", InformationSchemaPGElementTableKeyColumnsDDL},
		{"PG_EDGE_TABLE_COMPONENTS", InformationSchemaPGEdgeTableComponentsDDL},
		{"PG_ELEMENT_TABLE_LABELS", InformationSchemaPGElementTableLabelsDDL},
		{"PG_LABELS", InformationSchemaPGLabelsDDL},
		{"PG_ELEMENT_TABLE_PROPERTIES", InformationSchemaPGElementTablePropertiesDDL},
		{"PG_LABEL_PROPERTIES", InformationSchemaPGLabelPropertiesDDL},
		{"PG_PROPERTY_DATA_TYPES", InformationSchemaPGPropertyDataTypesDDL},
		{"PG_PROPERTY_GRAPH_PRIVILEGES", InformationSchemaPGPropertyGraphPrivilegesDDL},
	}
)
