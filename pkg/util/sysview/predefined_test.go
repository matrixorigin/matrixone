// Copyright 2025 Matrix Origin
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
	"strings"
	"testing"

	"github.com/stretchr/testify/assert"

	"github.com/matrixorigin/matrixone/pkg/catalog"
)

func TestInformationSchemaMetadataViewsHideTemporaryTables(t *testing.T) {
	tests := []struct {
		name       string
		ddl        string
		tableAlias string
	}{
		{name: "tables", ddl: InformationSchemaTablesDDL, tableAlias: "tbl"},
		{name: "columns", ddl: InformationSchemaColumnsDDL, tableAlias: "mt"},
		{name: "statistics", ddl: InformationSchemaStatisticsDDL, tableAlias: "tbl"},
		{name: "table constraints", ddl: InformationSchemaTableConstraintsDDL, tableAlias: "tbl"},
	}

	for _, test := range tests {
		t.Run(test.name, func(t *testing.T) {
			assert.Contains(t, test.ddl, catalog.NonTemporaryTableSQLPredicate(test.tableAlias))
			assert.Contains(t, test.ddl, catalog.SystemTemporaryTable)
			assert.Contains(t, test.ddl, catalog.SystemRelAttr_CreateSQL)
			assert.Contains(t, test.ddl, `[0-9a-f]{32}`)
			assert.NotContains(t, test.ddl, "relname not like '__mo_tmp_%'")
		})
	}
}

func TestInformationSchemaStatisticsDDL_ContainsIdxAlgo(t *testing.T) {
	assert.True(t, strings.Contains(InformationSchemaStatisticsDDL, "`idx`.`algo` AS `INDEX_TYPE`"))
	assert.False(t, strings.Contains(InformationSchemaStatisticsDDL, "NULL AS `INDEX_TYPE`"))
}

func TestInformationSchemaStatisticsDDL_RestrictsCatalogJoins(t *testing.T) {
	assert.True(t, strings.Contains(InformationSchemaStatisticsDDL, "`tcl`.`account_id` = `tbl`.`account_id`"))
	assert.True(t, strings.Contains(InformationSchemaStatisticsDDL, "`tcl`.`att_database` = `tbl`.`reldatabase`"))
	assert.True(t, strings.Contains(InformationSchemaStatisticsDDL, "`tcl`.`att_relname` = `tbl`.`relname`"))
	assert.True(t, strings.Contains(InformationSchemaStatisticsDDL, "`tbl`.`account_id` = current_account_id()"))
}

func TestInformationSchemaColumnsDDL_UsesConnectorCompatibleDataType(t *testing.T) {
	ddl := InformationSchemaColumnsDataTypeDDL()
	expr := "case when mo_show_visible_bin(mc.atttyp,2) = 'BOOL' then 'tinyint' else lower(split_part(split_part(coalesce(mo_show_visible_bin_enum(mc.atttyp,mc.attr_enum),mo_show_visible_bin(mc.atttyp,2)), '(', 1), ' ', 1)) end"
	assert.Contains(t, ddl, expr+" as DATA_TYPE,")
	assert.Equal(t, 2, strings.Count(ddl, "internal_column_character_set(mc.atttyp, mt.extra_info, mt.rel_createsql, mc.attname)"))
	assert.Contains(t, ddl, "WHEN 1002 then 'utf8mb4' WHEN 1001 then 'latin1'")
	assert.Contains(t, ddl, "WHEN 1002 then 'utf8mb4_0900_ai_ci' WHEN 1001 then 'latin1_swedish_ci'")
	assert.Equal(t, InformationSchemaColumnsDeclaredMetadataDDL(), strings.Replace(ddl, expr, historicalColumnsDataTypeSQL, 1))
	assert.Contains(t, InformationSchemaColumnsDDL, historicalColumnsDataTypeSQL+" as DATA_TYPE,")
	assert.Contains(t, InitInformationSchemaSysTables, ddl)
	assert.NotContains(t, InitInformationSchemaSysTables, InformationSchemaColumnsDeclaredMetadataDDL())
}

func TestInformationSchemaCharacterSetsData(t *testing.T) {
	for _, expected := range []string{
		"('binary','binary','Binary pseudo charset',1)",
		"('utf8','utf8_bin','UTF-8 Unicode',4)",
		"('utf8mb4','utf8mb4_0900_ai_ci','UTF-8 Unicode',4)",
	} {
		assert.Contains(t, InformationSchemaCharacterSetsData, expected)
	}

	ddlIndex := -1
	dataIndex := -1
	for i, sql := range InitInformationSchemaSysTables {
		switch sql {
		case InformationSchemaCharacterSetsDDL:
			ddlIndex = i
		case InformationSchemaCharacterSetsData:
			dataIndex = i
		}
	}
	assert.GreaterOrEqual(t, ddlIndex, 0)
	assert.Equal(t, ddlIndex+1, dataIndex)
}

func TestSysViewProcesslistConnectionID(t *testing.T) {
	assert.NotContains(t, InformationSchemaProcesslistDDL, "conn_id AS ID")
	assert.Equal(t, strings.Replace(InformationSchemaProcesslistDDL, "proxy_host from", "proxy_host, conn_id AS ID from", 1), InformationSchemaProcesslistWithIDDDL)
}

func TestInformationSchemaDeclaredMetadataAndSubPartDDLs(t *testing.T) {
	// Historical definitions remain frozen.
	assert.Contains(t, InformationSchemaColumnsUTF8MB4DDL(), "internal_char_length(mc.atttyp) AS CHARACTER_MAXIMUM_LENGTH,")
	assert.Contains(t, InformationSchemaColumnsUTF8MB4DDL(), "as varchar(500)) as GENERATION_EXPRESSION,")
	assert.Contains(t, InformationSchemaStatisticsDDL, "NULL AS `SUB_PART`,")

	// New definitions publish label-aware metadata, unbounded generated expressions, and numeric SUB_PART.
	colsDDL := InformationSchemaColumnsDeclaredMetadataDDL()
	assert.Contains(t, colsDDL, "and mc.att_is_hidden = 0 and mc.att_relname!=")
	assert.NotContains(t, InformationSchemaColumnsUTF8MB4DDL(), "and mc.att_is_hidden = 0")
	assert.Contains(t, colsDDL, "internal_char_length(mc.atttyp, mc.attr_enum) AS CHARACTER_MAXIMUM_LENGTH,")
	assert.Contains(t, colsDDL, "internal_char_size(mc.atttyp, mc.attr_enum) AS CHARACTER_OCTET_LENGTH,")
	assert.Contains(t, colsDDL, "internal_numeric_precision(mc.atttyp, mc.attr_enum) AS NUMERIC_PRECISION,")
	assert.Contains(t, colsDDL, "internal_numeric_scale(mc.atttyp, mc.attr_enum) AS NUMERIC_SCALE,")
	assert.Contains(t, colsDDL, "case when mc.attr_has_generated = 1 then ifnull(mo_show_visible_bin(mc.attr_generated, 5), '') else '' end as GENERATION_EXPRESSION,")
	assert.NotContains(t, colsDDL, "varchar(500)")

	assert.Contains(t, InformationSchemaStatisticsPrefixSubPartDDL, IndexCollationExpr+" AS `COLLATION`,")
	assert.Contains(t, InformationSchemaStatisticsPrefixSubPartDDL, "mo_index_sub_part(`idx`.`algo_params`, `idx`.`column_name`) AS `SUB_PART`,")
	assert.NotContains(t, InformationSchemaStatisticsPrefixSubPartDDL, "NULL AS `SUB_PART`,")

	assert.Contains(t, InitInformationSchemaSysTables, InformationSchemaColumnsDataTypeDDL())
	assert.Contains(t, InitInformationSchemaSysTables, InformationSchemaStatisticsPrefixSubPartDDL)
}
