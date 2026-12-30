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
	"encoding/json"

	"github.com/matrixorigin/matrixone/pkg/vm/process"
)

// The statement's diagnostic budget is shared across planned remote fragments.
// A fragment may retain no detail, but its total warning count is always sent.
func remoteWarningBudget(lim process.Limitation, counts map[string]uint32) uint64 {
	limit := uint64(process.WarningDiagnosticMaxBytes)
	if lim.Size > 0 && uint64(lim.Size) < limit {
		limit = uint64(lim.Size)
	}
	var fragments uint64
	for _, count := range counts {
		fragments += uint64(count)
		if fragments > limit {
			return 0
		}
	}
	if fragments > 1 {
		limit /= fragments
	}
	return limit
}

func (receiver *messageReceiverOnServer) releaseWarningBudget() {
	if receiver.warningBudget != nil && receiver.warningCharge != 0 {
		receiver.warningBudget.Release(receiver.warningCharge)
		receiver.warningCharge = 0
	}
	receiver.warningRecords = nil
	receiver.warningConstraintCutoff = nil
	receiver.warningExpressions = nil
}

// Keep the total even when the retained messages do not all fit in the RPC.
// Marshal the existing envelope first so JSON escaping cannot exceed maxBytes.
func marshalRemoteTerminalWithWarnings(envelope remoteTerminalEnvelope, maxBytes int) ([]byte, error) {
	if cutoff := envelope.WarningConstraintCutoff; cutoff != nil && cutoff.ConversionCutoff != 0 {
		envelope.WarningConversionCutoff = cutoff.ConversionCutoff
		if cutoff.Constraint {
			key := *cutoff
			key.ConversionCutoff = 0
			envelope.WarningConstraintCutoff = &key
		} else {
			envelope.WarningConstraintCutoff = nil
		}
	}
	records := envelope.WarningRecords
	envelope.WarningRecords = nil
	base, err := json.Marshal(envelope)
	if err != nil || len(records) == 0 || len(base) == 0 {
		return base, err
	}
	result := append([]byte(nil), base[:len(base)-1]...)
	const field = `"warning_records":[`
	started := false
	for _, record := range records {
		encoded, err := json.Marshal(record)
		if err != nil {
			return nil, err
		}
		extra := len(encoded) + 1 // comma between records, or before the field
		if !started {
			extra += len(field) + 1 // field and closing bracket
		}
		if len(result)+extra+1 > maxBytes { // closing object
			break
		}
		result = append(result, ',')
		if !started {
			result = append(result, field...)
			started = true
		}
		result = append(result, encoded...)
	}
	if started {
		result = append(result, ']')
	}
	return append(result, '}'), nil
}
