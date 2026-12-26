// Copyright 2026 Matrix Origin
//
// Licensed under the Apache License, Version 2.0 (the "License");
// you may not use this file except in compliance with the License.
// You may obtain a copy of the License at
//
//     http://www.apache.org/licenses/LICENSE-2.0
//
// Unless required by applicable law or agreed to in writing, software
// distributed under the License is distributed on an "AS IS" BASIS,
// WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
// See the License for the specific language governing permissions and
// limitations under the License.

package sysview

import (
	"context"
	"strings"

	"github.com/matrixorigin/matrixone/pkg/sql/parsers"
	"github.com/matrixorigin/matrixone/pkg/sql/parsers/dialect"
	"github.com/matrixorigin/matrixone/pkg/sql/parsers/tree"
)

// DatabaseCollationCharsets maps each collation accepted in a persisted
// CREATE DATABASE statement to its character set. SHOW CREATE DATABASE and
// information_schema.SCHEMATA both read the declared pair from this map.
var DatabaseCollationCharsets = map[string]string{
	"utf8mb4_0900_ai_ci":       "utf8mb4",
	"utf8mb4_general_ci":       "utf8mb4",
	"utf8mb4_unicode_ci":       "utf8mb4",
	"utf8mb4_bin":              "utf8mb4",
	"utf8mb4_0900_bin":         "utf8mb4",
	"utf8mb4_de_pb_0900_ai_ci": "utf8mb4",
	"utf8mb4_is_0900_ai_ci":    "utf8mb4",
	"utf8mb4_lv_0900_ai_ci":    "utf8mb4",
	"utf8_general_ci":          "utf8",
	"utf8_unicode_ci":          "utf8",
	"utf8_bin":                 "utf8",
	"binary":                   "binary",
}

// DatabaseCharsetDefaultCollations gives the collation reported for a
// database that declares only a character set.
var DatabaseCharsetDefaultCollations = map[string]string{
	"utf8mb4": "utf8mb4_0900_ai_ci",
	"utf8":    "utf8_general_ci",
	"binary":  "binary",
}

// Databases without a supported declaration keep the historical SCHEMATA
// values.
const (
	schemataFallbackCharset   = "utf8mb4"
	schemataFallbackCollation = "utf8mb4_0900_ai_ci"
)

// ExtractDeclaredDatabaseCharsetCollation resolves the persisted DDL for both
// SHOW CREATE DATABASE and SCHEMATA. Let the parser handle quoted tokens,
// introducers, escapes and comments before applying the last nonblank options.
func ExtractDeclaredDatabaseCharsetCollation(ctx context.Context, createSQL string) (string, string, bool) {
	if strings.TrimSpace(createSQL) == "" {
		return "", "", false
	}
	stmt, err := parsers.ParseOne(ctx, dialect.MYSQL, createSQL, 1)
	if err != nil {
		return "", "", false
	}
	defer stmt.Free()
	cd, ok := stmt.(*tree.CreateDatabase)
	if !ok || len(cd.CreateOptions) == 0 {
		return "", "", false
	}

	var rawCharset, rawCollation string
	for _, opt := range cd.CreateOptions {
		switch o := opt.(type) {
		case *tree.CreateOptionCharset:
			if v := strings.ToLower(strings.TrimSpace(o.Charset)); v != "" {
				rawCharset = v
			}
		case *tree.CreateOptionCollate:
			if v := strings.ToLower(strings.TrimSpace(o.Collate)); v != "" {
				rawCollation = v
			}
		}
	}
	if rawCharset == "" && rawCollation == "" {
		return "", "", false
	}

	if rawCharset == "utf8mb3" {
		rawCharset = "utf8"
	}
	if strings.HasPrefix(rawCollation, "utf8mb3_") {
		rawCollation = "utf8_" + strings.TrimPrefix(rawCollation, "utf8mb3_")
	}

	if rawCollation != "" {
		collCharset, valid := DatabaseCollationCharsets[rawCollation]
		if !valid {
			return "", "", false
		}
		if rawCharset != "" && rawCharset != collCharset {
			return "", "", false
		}
		return collCharset, rawCollation, true
	}

	defaultCollation, valid := DatabaseCharsetDefaultCollations[rawCharset]
	if !valid {
		return "", "", false
	}
	return rawCharset, defaultCollation, true
}

// DatabaseDefaultCollation keeps SCHEMATA's historical default for catalog
// rows with no usable declaration. SHOW omits the options in this case.
func DatabaseDefaultCollation(ctx context.Context, createSQL string) string {
	_, coll, ok := ExtractDeclaredDatabaseCharsetCollation(ctx, createSQL)
	if !ok {
		return schemataFallbackCollation
	}
	return coll
}

func informationSchemaSchemataDDL() string {
	// All supported collation names start with their charset, including
	// "binary" which has no suffix. Keep both columns non-null for NULL DDL.
	return "CREATE VIEW information_schema.SCHEMATA AS SELECT " +
		"'def' AS CATALOG_NAME," +
		"datname AS SCHEMA_NAME," +
		"cast(coalesce(substring_index(coll, '_', 1), '" + schemataFallbackCharset + "') as varchar(64)) AS DEFAULT_CHARACTER_SET_NAME," +
		"cast(coalesce(coll, '" + schemataFallbackCollation + "') as varchar(64)) AS DEFAULT_COLLATION_NAME," +
		"if(true, NULL, '') AS SQL_PATH," +
		"cast('NO' as varchar(3)) AS DEFAULT_ENCRYPTION " +
		"FROM (SELECT datname, _mo_database_collation(dat_createsql) AS coll " +
		"FROM mo_catalog.mo_database where account_id = current_account_id() or (account_id = 0 and datname in ('mo_catalog'))) d"
}
