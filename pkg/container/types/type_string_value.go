// Copyright 2021 Matrix Origin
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

package types

import (
	"bytes"
	"encoding/hex"
	"strconv"
	"strings"
)

type typePrintOpts struct {
	isComposite bool
}

type TypePrintOpt interface {
	apply(*typePrintOpts)
}

// WithIsComposite says that the value is a composite key.
type WithIsComposite struct{}

func (w WithIsComposite) apply(o *typePrintOpts) { o.isComposite = true }

// TypeStringValue returns the text of v, a value of type t, for logs and error
// messages. It is ValueText, with these display rules for key and string bytes:
// a composite key is unpacked into its parts, a non-printable string is shown
// in hex, and a printable one is cut at 500 bytes.
func TypeStringValue(t Type, v any, isNull bool, opts ...TypePrintOpt) string {
	if isNull {
		return "null"
	}
	opt := &typePrintOpts{}
	for _, o := range opts {
		o.apply(opt)
	}
	if buf, ok := v.([]byte); ok && (t.Oid.IsMySQLString() || t.Oid.IsDatalink()) {
		if opt.isComposite {
			tuple, err := Unpack(buf)
			if err == nil {
				var w bytes.Buffer
				content := strings.Join(tuple.SQLStrings(nil), ",")
				if len(content) > 0 {
					w.WriteString("(")
					w.WriteString(content)
					w.WriteString(")")
				}
				return w.String()
			}
		}
		printable := true
		for _, c := range buf {
			if !strconv.IsPrint(rune(c)) {
				printable = false
				break
			}
		}
		if printable {
			if len(buf) > 500 {
				buf = buf[:500]
			}
			return string(buf)
		}
		return hex.EncodeToString(buf)
	}
	return ValueText(t, v)
}
