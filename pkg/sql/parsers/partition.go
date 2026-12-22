// Copyright 2021-2024 Matrix Origin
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

package parsers

import (
	"context"
	"slices"
	"strings"

	"github.com/matrixorigin/matrixone/pkg/common/moerr"
	"github.com/matrixorigin/matrixone/pkg/pb/plan"
	"github.com/matrixorigin/matrixone/pkg/sql/parsers/dialect"
	"github.com/matrixorigin/matrixone/pkg/sql/parsers/dialect/mysql"
	"github.com/matrixorigin/matrixone/pkg/sql/parsers/tree"
)

// ParsePartitionCreate reads the stored CREATE for both count planning and
// replay. Only bound catalog expressions permit legacy generated placeholders.
// Storage still validates the bindings and restores CHECKs before execution.
func ParsePartitionCreate(ctx context.Context, def *plan.TableDef, lower int64, mode string) (*tree.CreateTable, error) {
	parsed, err := ParseOneWithSQLMode(ctx, dialect.MYSQL, def.Createsql, lower, mode)
	var generatedSkeleton bool
	if err != nil && slices.ContainsFunc(def.Cols, func(col *plan.ColDef) bool {
		return col.GetGeneratedCol().GetExpr() != nil
	}) {
		if skeleton := partitionCreateGeneratedSkeleton(def.Createsql); skeleton != "" {
			parsed, err = ParseOneWithSQLMode(ctx, dialect.MYSQL, skeleton, lower, mode)
			generatedSkeleton = err == nil
		}
	}
	if err != nil {
		return nil, err
	}
	stmt, ok := parsed.(*tree.CreateTable)
	if !ok {
		parsed.Free()
		return nil, moerr.NewInternalError(ctx, "invalid partition table CREATE metadata")
	}
	if generatedSkeleton {
		stmt.InheritedGenerated = tree.InheritedGeneratedForReplay(def)
	}
	return stmt, nil
}

// Old rel_createsql can contain an unquoted keyword in a generated column.
// Parse a skeleton with the same partition and constraint clauses. CREATE
// obtains each generated expression from InheritedGenerated (the bound catalog).
func partitionCreateGeneratedSkeleton(sql string) string {
	scanner := mysql.NewScanner(dialect.MYSQL, sql)
	defer mysql.PutScanner(scanner)
	var skeleton strings.Builder
	depth, last, copied, start := 0, 0, 0, 0
	for {
		token, _ := scanner.Scan()
		switch token {
		case int('('):
			if depth == 1 && last == mysql.AS {
				start = scanner.Pos
			}
			depth++
		case int(')'):
			depth--
			if depth == 1 && start != 0 {
				skeleton.WriteString(sql[copied:start])
				skeleton.WriteString("NULL")
				copied, start = scanner.Pos-1, 0
			}
			if depth == 0 && copied != 0 {
				skeleton.WriteString(sql[copied:])
				return skeleton.String()
			}
		default:
			if token <= 0 || token == mysql.LEX_ERROR {
				return ""
			}
		}
		last = token
	}
}
