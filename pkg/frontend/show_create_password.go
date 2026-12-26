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

package frontend

import (
	"context"
	"crypto/rand"

	"github.com/matrixorigin/matrixone/pkg/common/moerr"
)

// showCreatePassword generates a fresh credential using the same account
// settings that InitUser consults. Never read the source user's verifier.
func showCreatePassword(ctx context.Context, ses *Session, username string) (string, error) {
	enabled, err := needValidatePwd(ses)
	if err != nil {
		return "", err
	}
	if !enabled {
		return rand.Text(), nil
	}

	var policy, length, percent, mixed, digits, special int64
	for _, setting := range []struct {
		name string
		dst  *int64
	}{
		{ValidatePasswordPolicy, &policy},
		{ValidatePasswordLength, &length},
		{ValidatePasswordCheckCasePercentage, &percent},
		{ValidatePasswordMixedCount, &mixed},
		{ValidatePasswordNumberCount, &digits},
		{ValidatePasswordSpecialCharCount, &special},
	} {
		value, err := ses.GetGlobalSysVar(setting.name)
		if err != nil {
			return "", err
		}
		// Enforce the system variable's bounds before sizing the buffer.
		n, ok := value.(int64)
		if _, err := gSysVarsDefs[setting.name].Type.Convert(n); err != nil || !ok {
			return "", moerr.NewInvalidInputf(ctx, "invalid password policy setting %s", setting.name)
		}
		*setting.dst = n
	}
	if policy == 0 {
		mixed, digits, special = 0, 0, 0
	}

	// Each ASCII letter contributes four random bits. Keep at least 128
	// bits even when no complexity or length requirements are configured.
	other := digits + special
	length = max(length, max(32, 2*mixed)+other)
	if other > 0 {
		// floor(100*letters/length) >= percent. With up to 128 digits
		// and 128 symbols, 99% letters requires at most 25,600 bytes.
		if percent == 100 {
			return "", moerr.NewInvalidInput(ctx, "password policy requires both 100% letters and nonletters")
		}
		length = max(length, (100*other+99-percent)/(100-percent))
	}
	buf := make([]byte, length)
	rand.Read(buf)
	for i, b := range buf {
		switch {
		case int64(i) < digits:
			buf[i] = '0' + b%8
		case int64(i) < other:
			buf[i] = "!#$%&*+-"[b%8]
		case i%2 == 0:
			buf[i] = 'a' + b%16
		default:
			buf[i] = 'A' + b%16
		}
	}
	pwd := string(buf)
	if err := validatePwd(ctx, pwd, ses, username, ses.GetUserName()); err != nil {
		// Validator messages can contain the candidate in cleartext.
		return "", moerr.NewInvalidInput(ctx, "cannot generate a password satisfying the current password policy")
	}
	return pwd, nil
}
