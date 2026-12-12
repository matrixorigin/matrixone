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

// HistoricalStatisticsDDL is the shipped STATISTICS view used by versions
// 4.0.0, 4.0.1, and 4.0.5. Keep this definition frozen.
const HistoricalStatisticsDDL = "CREATE VIEW information_schema.`STATISTICS` AS " +
	"select 'def' AS `TABLE_CATALOG`," +
	"`tbl`.`reldatabase` AS `TABLE_SCHEMA`," +
	"`tbl`.`relname` AS `TABLE_NAME`," +
	"if(((`idx`.`type` = 'PRIMARY') or (`idx`.`type` = 'UNIQUE')),0,1) AS `NON_UNIQUE`," +
	"`tbl`.`reldatabase` AS `INDEX_SCHEMA`," +
	"`idx`.`name` AS `INDEX_NAME`," +
	"`idx`.`ordinal_position` AS `SEQ_IN_INDEX`," +
	"`idx`.`column_name` AS `COLUMN_NAME`," +
	"'A' AS `COLLATION`," +
	"0 AS `CARDINALITY`," +
	"NULL AS `SUB_PART`," +
	"NULL AS `PACKED`," +
	"if((`tcl`.`attnotnull` = 0),'YES','') AS `NULLABLE`," +
	"`idx`.`algo` AS `INDEX_TYPE`," +
	"if(((`idx`.`type` = 'PRIMARY') or (`idx`.`type` = 'UNIQUE')),'','') AS `COMMENT`," +
	"`idx`.`comment` AS `INDEX_COMMENT`," +
	"if(`idx`.`is_visible`,'YES','NO') AS `IS_VISIBLE`," +
	"NULL AS `EXPRESSION` " +
	"from (`mo_catalog`.`mo_indexes` `idx` " +
	"join `mo_catalog`.`mo_tables` `tbl` on (`idx`.`table_id` = `tbl`.`rel_id`)) " +
	"join `mo_catalog`.`mo_columns` `tcl` on (`idx`.`table_id` = `tcl`.`att_relname_id` and `idx`.`column_name` = `tcl`.`attname` " +
	"and `tcl`.`account_id` = `tbl`.`account_id` and `tcl`.`att_database` = `tbl`.`reldatabase` and `tcl`.`att_relname` = `tbl`.`relname`) " +
	"where `tbl`.`account_id` = current_account_id() and " +
	"not (tbl.relkind = 'temporary_table' or mo_is_legacy_temporary_table(coalesce(tbl.relkind, ''), " +
	"coalesce(tbl.relname, ''), coalesce(tbl.reldatabase, ''), coalesce(tbl.rel_createsql, ''), coalesce(tbl.extra_info, '')) " +
	"or (coalesce(tbl.relkind, '') not in ('r', 'v', 'e', 'm', 's', 'cluster', 'partition', 'S') " +
	"and regexp_like(tbl.relname, '^__mo_tmp_[0-9a-f]{32}_')))"
