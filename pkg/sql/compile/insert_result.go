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

package compile

import (
	"math"
	"sync/atomic"

	"github.com/matrixorigin/matrixone/pkg/common/moerr"
	"github.com/matrixorigin/matrixone/pkg/util"
)

// Optional counters distinguish an absent filter from one that rejected
// every row. Prepared executions retain their callbacks across Reset.
type insertRowCounts struct {
	source, afterChecks, afterFK   *atomic.Uint64
	replaceInserts, replaceDeletes *atomic.Uint64
}

func (r *insertRowCounts) reset() {
	for _, count := range []*atomic.Uint64{r.source, r.afterChecks, r.afterFK, r.replaceInserts, r.replaceDeletes} {
		if count != nil {
			count.Store(0)
		}
	}
}

// finishInsertRows consumes only the successful attempt's counters.
func (c *Compile) finishInsertRows(result *util.RunResult) error {
	r := &c.insertCounts
	records := r.source.Load()
	if r.replaceInserts != nil {
		// Each input inserts a row. Each input discarded by KeepLast also
		// contributes a deletion, in addition to the distinct stored rows.
		inserts := r.replaceInserts.Load()
		if inserts > records || inserts > result.AffectRows {
			return moerr.NewInternalErrorNoCtx("invalid REPLACE row counts")
		}
		deletes := result.AffectRows - inserts
		if r.replaceDeletes != nil {
			deletes = r.replaceDeletes.Load()
		}
		discarded := records - inserts
		if discarded > math.MaxUint64-records || deletes > math.MaxUint64-records-discarded {
			return moerr.NewInternalErrorNoCtx("REPLACE row count overflow")
		}
		result.Insert = &util.InsertRows{Records: records, Duplicates: discarded + deletes}
		result.AffectRows = records + result.Insert.Duplicates
		return nil
	}

	checked := records
	if r.afterChecks != nil {
		checked = r.afterChecks.Load()
	}
	referenced := checked
	if r.afterFK != nil {
		referenced = r.afterFK.Load()
	}
	if checked > records || referenced > checked || result.AffectRows > referenced {
		return moerr.NewInternalErrorNoCtx("invalid INSERT IGNORE row counts")
	}
	duplicates := referenced - result.AffectRows
	result.Insert = &util.InsertRows{Records: records, Duplicates: duplicates}
	c.addIgnoredRows(records-checked, moerr.ER_CHECK_CONSTRAINT_VIOLATED, "Check constraint is violated")
	c.addIgnoredRows(checked-referenced, moerr.ER_NO_REFERENCED_ROW_2, "Cannot add or update a child row: a foreign key constraint fails")
	c.addIgnoredRows(duplicates, moerr.ER_DUP_ENTRY, "Duplicate entry ignored")
	return nil
}

func (c *Compile) addIgnoredRows(n uint64, code uint16, message string) {
	if n == 0 {
		return
	}
	// Keep the condition count exact even when retention is capped.
	if batch := c.ensureWarningBatch(); batch != nil {
		retained := min(n, uint64(batch.RetentionLimit()))
		for range retained {
			batch.AddWarning(code, func() string { return message })
		}
		batch.AppendBatch(n-retained, nil)
	}
}
