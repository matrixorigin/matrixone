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

package fulltext2

import (
	"context"
	"errors"
	"strings"

	"github.com/matrixorigin/matrixone/pkg/common/moerr"
	"github.com/matrixorigin/matrixone/pkg/fileservice"
)

// DatalinkError returns err, the failure to read the text of the datalink url, as the reason
// the index cannot store the row when reading it again cannot succeed: a missing or disabled
// stage, a missing file, an unsupported or invalid url, or text that cannot be extracted. An
// error that may pass, such as a timeout or a lost connection, and a source the index does not
// admit are returned unchanged.
func DatalinkError(url string, err error) error {
	if err == nil || !datalinkErrorPermanent(err) {
		return err
	}
	return moerr.NewIndexDatalinkNoCtx(url + ": " + err.Error())
}

func datalinkErrorPermanent(err error) bool {
	if err == nil {
		return false
	}
	// RunTxnWithSqlContext joins query and rollback errors via errors.Join. Classify a
	// joined error as permanent only if every constituent error is permanent so a
	// transient rollback/txn failure is never misclassified as a bad row.
	if multi, ok := err.(interface{ Unwrap() []error }); ok {
		subs := multi.Unwrap()
		if len(subs) == 0 {
			return false
		}
		hasNonNil := false
		for _, sub := range subs {
			if sub == nil {
				continue
			}
			hasNonNil = true
			if !datalinkErrorPermanent(sub) {
				return false
			}
		}
		return hasNonNil
	}
	if errors.Is(err, context.Canceled) || errors.Is(err, context.DeadlineExceeded) {
		return false
	}
	var moErr *moerr.Error
	if errors.As(err, &moErr) {
		switch moErr.ErrorCode() {
		case moerr.ErrBadConfig, moerr.ErrFileNotFound, moerr.ErrNYI,
			moerr.ErrInvalidInput, moerr.ErrInvalidArg, moerr.ErrInvalidPath,
			moerr.ErrDataTruncated, moerr.ErrEmptyRange:
			return true
		case moerr.ErrInternal:
			if fileservice.IsRetryableStartupError(err) {
				return false
			}
			msg := moErr.Error()
			// datalink.parseDatalinkRange keeps legacy ErrInternal wording for CAST/LOAD
			// BVT compatibility, while negative offset / size < -1 are deterministic row-URL
			// failures.
			switch msg {
			case "internal error: offset cannot be negative", "internal error: size cannot be less than -1":
				return true
			}
			// Third-party github.com/dslipak/pdf panics on malformed PDF streams (e.g.
			// invalid Tj operators or slice OOB) when pdftotext is absent; Compile/RunRecovered
			// converts that panic via moerr.ConvertPanicError with the live call stack.
			// Match ONLY stack frames inside github.com/dslipak/pdf so other internal
			// panics (including datalinkText resolve panics), SQL file access policy denials,
			// and transient storage/SQL/txn errors stay retryable.
			if strings.HasPrefix(msg, "internal error: panic ") && strings.Contains(msg, "\ngithub.com/dslipak/pdf.") {
				return true
			}
		}
		// a source the index does not admit, such as a local file for an asynchronous index, is a
		// setting of the table, not a value of the row
		return false
	}
	if fileservice.IsRetryableStartupError(err) {
		return false
	}
	// a url or document parser error
	return true
}

// JSONError returns err, the failure to parse the text of a row as JSON, as the reason the index
// cannot store the row.
func JSONError(err error) error {
	if err == nil {
		return nil
	}
	return moerr.NewIndexInvalidJSONNoCtx(err.Error())
}
