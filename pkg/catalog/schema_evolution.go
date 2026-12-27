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

package catalog

import (
	"github.com/matrixorigin/matrixone/pkg/pb/api"
	"github.com/matrixorigin/matrixone/pkg/sql/features"
)

// SchemaEvolutionAdmissionSQL selects the catalog identity of the publication
// registry. Source consumers lock this row FOR SHARE in the transaction that
// records their coverage. Schema layout writers use FOR UPDATE on the same row.
// This row is distinct from the SNAPSHOT and View lifecycle keys.
const SchemaEvolutionAdmissionSQL = "select rel_id from mo_catalog.mo_tables " +
	"where account_id = 0 and reldatabase = 'mo_catalog' and relname = 'mo_pubs'"

// ExtraInfoHasSchemaEvolved decodes a catalog extra_info payload and reports
// whether the table carries features.SchemaEvolved. Callers must fail closed
// when decoding returns an error.
func ExtraInfoHasSchemaEvolved(raw []byte) (bool, error) {
	if len(raw) == 0 {
		return false, nil
	}
	var extra api.SchemaExtra
	if err := extra.Unmarshal(raw); err != nil {
		return false, err
	}
	return features.IsSchemaEvolved(extra.FeatureFlag), nil
}
