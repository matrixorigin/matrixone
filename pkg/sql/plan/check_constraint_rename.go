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

package plan

import (
	"context"
	"slices"
	"strconv"
	"strings"

	"github.com/matrixorigin/matrixone/pkg/common/moerr"
	"github.com/matrixorigin/matrixone/pkg/pb/plan"
)

// RecoverGeneratedCheckOrdinals preserves the origin of live CHECK names before
// ALTER or DUMP rewrites the CREATE statement. It shares the catalog definition
// unless an original anonymous declaration proves a missing ordinal.
func RecoverGeneratedCheckOrdinals(ctx context.Context, def *plan.TableDef) *plan.TableDef {
	result := def
	var declared []string
	for i, check := range def.Checks {
		if check == nil || check.GeneratedNameOrdinal != 0 {
			continue
		}
		ordinal := uint32(i + 1)
		if check.Name != AutoCheckConstraintName(def.Name, i+1) && check.Name != LegacyGeneratedCheckName(ordinal) {
			continue
		}
		if declared == nil {
			declared = TableCheckDeclarationNames(ctx, def.Createsql, def.DbName, def.Name)
			if len(declared) != len(def.Checks) {
				break
			}
		}
		if declared[i] != "" {
			continue
		}
		if result == def {
			copy := *def
			copy.Checks = slices.Clone(def.Checks)
			result = &copy
		}
		copy := *check
		copy.GeneratedNameOrdinal = ordinal
		result.Checks[i] = &copy
	}
	return result
}

// ValidateCheckConstraintNames checks the final authored identities, including
// names generated after the original SQL identifiers have been validated.
func ValidateCheckConstraintNames(ctx context.Context, checks []*plan.CheckDef) error {
	seen := make(map[string]struct{}, len(checks))
	for _, check := range checks {
		if check == nil {
			continue
		}
		if err := validateIdentifier(ctx, check.Name); err != nil {
			return err
		}
		name := strings.ToLower(check.Name)
		if _, exists := seen[name]; exists {
			return moerr.NewDuplicateCheckConstraintName(ctx, check.Name)
		}
		seen[name] = struct{}{}
	}
	return nil
}

// RenameGeneratedCheckConstraintNames renames every generated CHECK constraint
// name of the form <oldTable>_chk_<n> to <newTable>_chk_<n>, keeping the
// ordinal digits. Explicitly named CHECKs are returned unchanged.
//
// Unnamed CHECKs receive their name from the table at CREATE TABLE time and
// must stay unique per schema. When the table is renamed, the names have to
// follow it; otherwise the renamed table keeps owning <oldTable>_chk_<n> and
// recreating a table under the old name trips ER_CHECK_CONSTRAINT_DUP_NAME.
//
// The returned slice is a copy; the input slice and its entries are never
// modified. When no entry matches, the original slice is returned as is.
func RenameGeneratedCheckConstraintNames(checks []*plan.CheckDef, oldTable, newTable string) []*plan.CheckDef {
	if len(checks) == 0 {
		return checks
	}
	oldPrefix := strings.ToLower(oldTable) + "_chk_"
	var renamed []*plan.CheckDef
	for i, check := range checks {
		if check == nil {
			continue
		}
		name := check.GetName()
		lower := strings.ToLower(name)
		if !strings.HasPrefix(lower, oldPrefix) {
			continue
		}
		digits := lower[len(oldPrefix):]
		ordinal, err := strconv.Atoi(digits)
		if err != nil || ordinal < 1 || strconv.Itoa(ordinal) != digits {
			continue
		}
		if renamed == nil {
			renamed = make([]*plan.CheckDef, len(checks))
			copy(renamed, checks)
		}
		cloned := *check
		cloned.Name = newTable + "_chk_" + digits
		renamed[i] = &cloned
	}
	if renamed == nil {
		return checks
	}
	return renamed
}
