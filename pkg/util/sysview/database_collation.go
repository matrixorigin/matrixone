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
	"slices"
	"strings"

	"github.com/matrixorigin/matrixone/pkg/common/sqlquote"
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

// The view cannot call the SQL parser, so it reads the declared options from
// mo_database.dat_createsql with regular expressions.
//
// Comments are resolved first, as the lexer does. Executable comments such as
// mysqldump's /*!40100 ... */ keep their text, while ordinary block, #, //
// and "-- " comments become a space. The same left-to-right pass matches
// quoted tokens and keeps them, so comment markers inside a quoted name are
// not treated as comments. Match executable delimiters independently so ordinary
// comments inside them are consumed as a whole, just as in the scanner.
//
// The database name is removed next so that a name such as `collate x` is not
// read as an option. Each option then takes its last declaration, because a
// later option overrides an earlier one in the parser. POSIX classes keep
// backslashes out of the stored view text.
const (
	// The scanner verifies matching tags before storing the DDL. A dollar
	// string ends at the next dollar sign, including for a nonempty tag.
	schemataDollarDelimiter    = "[$][[:alnum:]_]*[$]"
	schemataDollarString       = schemataDollarDelimiter + "[^$]*" + schemataDollarDelimiter
	schemataQuotedPattern      = "(`(?:[^`]|``)*`|'(?:[^']|'')*'|\"(?:[^\"]|\"\")*\"|" + schemataDollarString + ")"
	schemataLineCommentPattern = "#.*|//.*|--(?:[[:blank:]].*|(?m:$))"
	schemataCommentPattern     = schemataQuotedPattern +
		// The scanner consumes the _utf8mb4 introducer before returning
		// the single-quoted string. Keep that string as one token.
		"|_utf8mb4[[:space:]]*('(?:[^']|'')*')" +
		"|/[*]!(?:[0-9]{5})?|[*]/" +
		"|/[*](?s:.*?)[*]/" +
		"|" + schemataLineCommentPattern
	// Only quoted tokens are retained.
	schemataCommentReplacement = " $1$2 "
	schemataNamePattern        = "^[[:space:]]*create[[:space:]]+(database|schema)[[:space:]]+" +
		"(if[[:space:]]+not[[:space:]]+exists[[:space:]]+)?(`([^`]|``)*`|[^[:space:]/]+)"

	// Consume quoted tokens as a unit so option-like text inside a value
	// cannot become a declaration. The greedy prefix selects the last option.
	schemataOptionPrefix = "^(?:" + schemataQuotedPattern + "|[^`'\"])*[[:space:]]"
	// SHOW ignores blank declarations. Keep every other value in full, even
	// when an unsupported suffix follows a known charset or collation.
	schemataValuePattern = "(?:" + schemataDollarDelimiter + "[[:space:]]*[^$[:space:]][^$]*" + schemataDollarDelimiter +
		"|'[[:space:]]*(?:[^'[:space:]]|'')(?:[^']|'')*'|" +
		"\"[[:space:]]*(?:[^\"[:space:]]|\"\")(?:[^\"]|\"\")*\"|" +
		"`[[:space:]]*(?:[^`[:space:]]|``)(?:[^`]|``)*`|[^$`'\";[:space:]=][^`'\";[:space:]=]*)"
	schemataOptionValue         = "(?:[[:space:]]*=[[:space:]]*|[[:space:]]+)" + schemataValuePattern
	schemataLastCollatePattern  = schemataOptionPrefix + "collate" + schemataOptionValue
	schemataLastCharsetPattern  = schemataOptionPrefix + "(charset|char(?:acter)?[[:space:]]+set)" + schemataOptionValue
	schemataTrailingNamePattern = schemataValuePattern + "$"
	schemataQuoteDelimiter      = "(?:[`'\"]|" + schemataDollarDelimiter + ")"
	schemataUnquotePattern      = "(?s)^" + schemataQuoteDelimiter + "[[:space:]]*(.*?)[[:space:]]*" + schemataQuoteDelimiter + "$"
)

var (
	schemataOptionsSQL = "regexp_replace(regexp_replace(concat(lower(dat_createsql), ' '), " +
		sqlquote.String(schemataCommentPattern) + ", " + sqlquote.String(schemataCommentReplacement) + "), " +
		sqlquote.String(schemataNamePattern) + ", ' ')"
	schemataCollateSQL = "regexp_replace(" + schemataOptionSQL(schemataLastCollatePattern) + ", '^utf8mb3_', 'utf8_')"
	schemataCharsetSQL = "regexp_replace(" + schemataOptionSQL(schemataLastCharsetPattern) + ", '^utf8mb3$', 'utf8')"
)

func schemataOptionSQL(pattern string) string {
	return "regexp_replace(regexp_substr(regexp_substr(opts, " + sqlquote.String(pattern) +
		"), " + sqlquote.String(schemataTrailingNamePattern) + "), " + sqlquote.String(schemataUnquotePattern) + ", '$1')"
}

// schemataDefaultsSQL follows extractDeclaredDatabaseCharsetCollation in
// SHOW CREATE DATABASE. A supported collation wins when the declared charset
// is absent or matches it. Otherwise a supported charset reports its default
// collation. Anything else reports the fallback pair.
func schemataDefaultsSQL(charset bool) string {
	collations := make([]string, 0, len(DatabaseCollationCharsets))
	for name := range DatabaseCollationCharsets {
		collations = append(collations, name)
	}
	slices.Sort(collations)
	charsets := make([]string, 0, len(DatabaseCharsetDefaultCollations))
	for name := range DatabaseCharsetDefaultCollations {
		charsets = append(charsets, name)
	}
	slices.Sort(charsets)

	fallback := schemataFallbackCollation
	if charset {
		fallback = schemataFallbackCharset
	}
	// coalesce keeps the column NOT NULL, as in MySQL; CASE alone is nullable.
	var sql strings.Builder
	sql.WriteString("cast(coalesce(case")
	for _, name := range collations {
		cs := DatabaseCollationCharsets[name]
		result := name
		if charset {
			result = cs
		}
		sql.WriteString(" when coll = " + sqlquote.String(name) +
			" and (cs is null or cs = " + sqlquote.String(cs) + ") then " + sqlquote.String(result))
	}
	sql.WriteString(" when coll is null then case cs")
	for _, cs := range charsets {
		result := DatabaseCharsetDefaultCollations[cs]
		if charset {
			result = cs
		}
		sql.WriteString(" when " + sqlquote.String(cs) + " then " + sqlquote.String(result))
	}
	sql.WriteString(" end end, " + sqlquote.String(fallback) + ") as varchar(64))")
	return sql.String()
}

func informationSchemaSchemataDDL() string {
	return "CREATE VIEW information_schema.SCHEMATA AS SELECT " +
		"'def' AS CATALOG_NAME," +
		"datname AS SCHEMA_NAME," +
		schemataDefaultsSQL(true) + " AS DEFAULT_CHARACTER_SET_NAME," +
		schemataDefaultsSQL(false) + " AS DEFAULT_COLLATION_NAME," +
		"if(true, NULL, '') AS SQL_PATH," +
		"cast('NO' as varchar(3)) AS DEFAULT_ENCRYPTION " +
		"FROM (SELECT datname, " + schemataCollateSQL + " AS coll, " + schemataCharsetSQL + " AS cs " +
		"FROM (SELECT datname, " + schemataOptionsSQL + " AS opts " +
		"FROM mo_catalog.mo_database where account_id = current_account_id() or (account_id = 0 and datname in ('mo_catalog'))) o) d"
}
