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

package native

import (
	"fmt"
	"strings"

	"github.com/matrixorigin/matrixone/pkg/common/xcall"
	"github.com/matrixorigin/matrixone/pkg/container/types"
)

// A SCALAR handler is called once per row by a wrapper generated for the
// classes of the batch's arguments (FLAT, CONST or DICT each), so that the
// loop reads every argument without a branch on its class:
//
//	/* CALLED ON NULL INPUT: each argument is followed by its NULL flag (a
//	 * NULL argument's value is 0); setting *r_null returns NULL */
//	int64_t add(int64_t a, bool a_null, int64_t b, bool b_null, bool *r_null);
//	/* RETURNS NULL ON NULL INPUT: values only; a row with a NULL argument
//	 * is NULL without a call */
//	int64_t add(int64_t a, int64_t b);
//
// The wrapper is an XCall function: it validates its inputs, sizes the output
// and runs the rows 64 at a time, the NULLs of a block first gathered in one
// word, so that a block without NULLs runs a loop with no NULL test.

// maxScalarArgs bounds a SCALAR function's arguments: a pattern takes two bits
// per argument.
const maxScalarArgs = 32

// wrapperName is the generated XCall function; handlerAlias the name a LIB
// handler is added to the unit under.
const (
	wrapperName  = reservedPrefix + "wrap"
	handlerAlias = reservedPrefix + "h"
)

// pattern packs the classes of a batch's arguments, two bits each.
type pattern uint64

// vectorPattern is the one pattern of a VECTOR function, which reads its
// inputs as they are.
const vectorPattern = ^pattern(0)

func (p pattern) class(i int) int64 { return int64(p>>(2*i)) & 3 }

// patternOf is the pattern of in.
func patternOf(in []xcall.Vector) pattern {
	var p pattern
	for i := range in {
		p |= pattern(in[i].Cls&3) << (2 * i)
	}
	return p
}

// prototype is the C declaration of a SCALAR handler named name.
func prototype(name string, strict bool, args []types.Type, ret types.Type) string {
	var b strings.Builder
	fmt.Fprintf(&b, "%s %s(", scalarCTypes[ret.Oid], name)
	for i, t := range args {
		if i > 0 {
			b.WriteString(", ")
		}
		fmt.Fprintf(&b, "%s a%d", scalarCTypes[t.Oid], i)
		if !strict {
			fmt.Fprintf(&b, ", bool a%d_null", i)
		}
	}
	if !strict {
		if len(args) > 0 {
			b.WriteString(", ")
		}
		b.WriteString("bool *r_null")
	} else if len(args) == 0 {
		b.WriteString("void")
	}
	b.WriteString(")")
	return b.String()
}

// scalarWrapper is the source of the wrapper of a SCALAR handler, callee,
// for the argument classes of p. The handler is declared first: for a C
// function, after its source, so a definition that does not match the
// declared signature fails to compile.
func scalarWrapper(callee string, strict bool, args []types.Type, ret types.Type, p pattern) string {
	var b strings.Builder
	w := func(format string, a ...any) { fmt.Fprintf(&b, format, a...) }
	rt := scalarCTypes[ret.Oid]

	w("\n#line 1 \"<wrapper>\"\n")
	w("%s;\n", prototype(callee, strict, args, ret))
	w(`static inline uint64_t xc__nulls(const uint64_t *w, uint64_t nbits, int64_t b) {
    if (w == NULL || (uint64_t)b >= nbits) return 0;
    uint64_t left = nbits - (uint64_t)b;
    return left >= 64 ? w[b >> 6] : w[b >> 6] & (((uint64_t)1 << left) - 1);
}
`)
	w("int32_t %s(XCContext *ctx, XCVector *in, int32_t nin, XCVector *out, int32_t nout) {\n", wrapperName)
	w("    if (nin != %d || nout != 1) return XC_ERR_NARGS;\n", len(args))
	w("    int32_t rc = xc_out_begin(&out[0]);\n    if (rc != XC_OK) return rc;\n")
	w("    int64_t n = out[0].length;\n    %s *o = (%s *)out[0].data;\n", rt, rt)
	constNulls := []string{}
	for i, t := range args {
		ct := scalarCTypes[t.Oid]
		w("    rc = xc_check_input(&in[%d], n);\n    if (rc != XC_OK) return rc;\n", i)
		switch p.class(i) {
		case xcall.ClassConst:
			w("    bool cn%d = xc_is_null(&in[%d], 0);\n", i, i)
			w("    %s c%d = cn%d ? 0 : *(const %s *)in[%d].data;\n", ct, i, i, ct, i)
			constNulls = append(constNulls, fmt.Sprintf("cn%d", i))
		case xcall.ClassDict:
			w("    const uint8_t *k%d = in[%d].data;\n", i, i)
			w("    const %s *e%d = (const %s *)(in[%d].area + XC_DICT_HDR_SIZE);\n", ct, i, ct, i)
			w("    const uint64_t *w%d = in[%d].nulls;\n    uint64_t nb%d = in[%d].nulls_len;\n", i, i, i, i)
		default:
			w("    const %s *v%d = (const %s *)in[%d].data;\n", ct, i, ct, i)
			w("    const uint64_t *w%d = in[%d].nulls;\n    uint64_t nb%d = in[%d].nulls_len;\n", i, i, i, i)
		}
	}
	if strict && len(constNulls) > 0 {
		w("    if (%s) {\n", strings.Join(constNulls, " || "))
		w("        for (int64_t i = 0; i < n; i++) {\n            o[i] = 0;\n")
		w("            if ((rc = xc_out_set_null(&out[0], i)) != XC_OK) return rc;\n        }\n        return XC_OK;\n    }\n")
	}
	w("    for (int64_t b = 0; b < n; b += 64) {\n")
	w("        if ((b & 4095) == 0 && xc_ctx_cancelled(ctx)) return XC_ERR_CANCELLED;\n")
	w("        int64_t e = n - b < 64 ? n : b + 64;\n")
	// m<i> holds the NULL rows of the block for argument i
	for i := range args {
		switch p.class(i) {
		case xcall.ClassConst:
		case xcall.ClassDict:
			w("        uint64_t m%d = xc__nulls(w%d, nb%d, b);\n", i, i, i)
			w("        for (int64_t i = b; i < e; i++) m%d |= (uint64_t)(k%d[i] == XC_DICT_NULL_CODE) << (i - b);\n", i, i)
		default:
			w("        uint64_t m%d = xc__nulls(w%d, nb%d, b);\n", i, i, i)
		}
	}
	value := func(i int) string {
		switch p.class(i) {
		case xcall.ClassConst:
			return fmt.Sprintf("c%d", i)
		case xcall.ClassDict:
			return fmt.Sprintf("e%d[k%d[i]]", i, i)
		}
		return fmt.Sprintf("v%d[i]", i)
	}
	if strict {
		var masks []string
		for i := range args {
			if p.class(i) != xcall.ClassConst {
				masks = append(masks, fmt.Sprintf("m%d", i))
			}
		}
		vals := make([]string, len(args))
		for i := range args {
			vals[i] = value(i)
		}
		call := fmt.Sprintf("%s(%s)", callee, strings.Join(vals, ", "))
		if len(masks) == 0 {
			w("        for (int64_t i = b; i < e; i++) o[i] = %s;\n", call)
		} else {
			w("        uint64_t m = %s;\n", strings.Join(masks, " | "))
			w("        if (m == 0) {\n            for (int64_t i = b; i < e; i++) o[i] = %s;\n            continue;\n        }\n", call)
			w("        for (int64_t i = b; i < e; i++) {\n")
			w("            if ((m >> (i - b)) & 1) {\n                o[i] = 0;\n")
			w("                if ((rc = xc_out_set_null(&out[0], i)) != XC_OK) return rc;\n                continue;\n            }\n")
			w("            o[i] = %s;\n        }\n", call)
		}
	} else {
		w("        for (int64_t i = b; i < e; i++) {\n")
		vals := make([]string, 0, 2*len(args)+1)
		for i, t := range args {
			if p.class(i) == xcall.ClassConst {
				vals = append(vals, fmt.Sprintf("c%d", i), fmt.Sprintf("cn%d", i))
				continue
			}
			w("            bool n%d = (m%d >> (i - b)) & 1;\n", i, i)
			w("            %s a%d = n%d ? 0 : %s;\n", scalarCTypes[t.Oid], i, i, value(i))
			vals = append(vals, fmt.Sprintf("a%d", i), fmt.Sprintf("n%d", i))
		}
		vals = append(vals, "&rn")
		w("            bool rn = false;\n            %s r = %s(%s);\n", rt, callee, strings.Join(vals, ", "))
		w("            if (rn) {\n                o[i] = 0;\n")
		w("                if ((rc = xc_out_set_null(&out[0], i)) != XC_OK) return rc;\n")
		w("            } else {\n                o[i] = r;\n            }\n        }\n")
	}
	w("    }\n    return XC_OK;\n}\n")
	return b.String()
}

// vectorPrototype is the declaration a VECTOR C handler must match.
func vectorPrototype(name string) string {
	return fmt.Sprintf("\n#line 1 \"<wrapper>\"\nint32_t %s(XCContext *ctx, XCVector *in, int32_t nin, XCVector *out, int32_t nout);\n"+
		"int32_t %s_init(XCContext *ctx);\nvoid %s_free(XCContext *ctx);\n", name, name, name)
}
