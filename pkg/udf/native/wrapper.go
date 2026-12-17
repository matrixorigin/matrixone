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

// prototype is the C declaration of a SCALAR handler named name. Its
// parameters have no names, so no macro of the source can change it.
func prototype(name string, strict bool, args []types.Type, ret types.Type) string {
	var b strings.Builder
	fmt.Fprintf(&b, "%s %s(", scalarCTypes[ret.Oid], name)
	for i, t := range args {
		if i > 0 {
			b.WriteString(", ")
		}
		b.WriteString(scalarCTypes[t.Oid])
		if !strict {
			b.WriteString(", bool")
		}
	}
	if !strict {
		if len(args) > 0 {
			b.WriteString(", ")
		}
		b.WriteString("bool *")
	} else if len(args) == 0 {
		b.WriteString("void")
	}
	b.WriteString(")")
	return b.String()
}

// scalarWrapper is the source of the wrapper of a SCALAR handler, callee,
// for the argument classes of p. The handler is declared first: for a C
// function, after its source, so a definition that does not match the
// declared signature fails to compile. Every name the wrapper declares has
// the reserved prefix xc__, which no handler and no name of the source may
// use, so none hides the handler or is changed by a macro, whatever the
// pattern.
func scalarWrapper(callee string, strict bool, args []types.Type, ret types.Type, p pattern) string {
	var b strings.Builder
	w := func(format string, a ...any) { fmt.Fprintf(&b, format, a...) }
	rt := scalarCTypes[ret.Oid]

	w("\n#line 1 \"<wrapper>\"\n")
	w("%s;\n", prototype(callee, strict, args, ret))
	w(`static inline uint64_t xc__nulls(const uint64_t *xc__w, uint64_t xc__nbits, int64_t xc__b) {
    if (xc__w == NULL || (uint64_t)xc__b >= xc__nbits) return 0;
    uint64_t xc__left = xc__nbits - (uint64_t)xc__b;
    return xc__left >= 64 ? xc__w[xc__b >> 6] : xc__w[xc__b >> 6] & (((uint64_t)1 << xc__left) - 1);
}
`)
	w("int32_t %s(XCContext *xc__ctx, XCVector *xc__in, int32_t xc__nin, XCVector *xc__out, int32_t xc__nout) {\n", wrapperName)
	w("    if (xc__nin != %d || xc__nout != 1) return XC_ERR_NARGS;\n", len(args))
	w("    int32_t xc__rc = xc_out_begin(&xc__out[0]);\n    if (xc__rc != XC_OK) return xc__rc;\n")
	w("    int64_t xc__n = xc__out[0].length;\n    %s *xc__o = (%s *)xc__out[0].data;\n", rt, rt)
	constNulls := []string{}
	for i, t := range args {
		ct := scalarCTypes[t.Oid]
		w("    xc__rc = xc_check_input(&xc__in[%d], xc__n);\n    if (xc__rc != XC_OK) return xc__rc;\n", i)
		switch p.class(i) {
		case xcall.ClassConst:
			w("    bool xc__cn%d = xc_is_null(&xc__in[%d], 0);\n", i, i)
			w("    %s xc__c%d = xc__cn%d ? 0 : *(const %s *)xc__in[%d].data;\n", ct, i, i, ct, i)
			constNulls = append(constNulls, fmt.Sprintf("xc__cn%d", i))
		case xcall.ClassDict:
			w("    const uint8_t *xc__k%d = xc__in[%d].data;\n", i, i)
			w("    const %s *xc__e%d = (const %s *)(xc__in[%d].area + XC_DICT_HDR_SIZE);\n", ct, i, ct, i)
			w("    const uint64_t *xc__w%d = xc__in[%d].nulls;\n    uint64_t xc__nb%d = xc__in[%d].nulls_len;\n", i, i, i, i)
		default:
			w("    const %s *xc__v%d = (const %s *)xc__in[%d].data;\n", ct, i, ct, i)
			w("    const uint64_t *xc__w%d = xc__in[%d].nulls;\n    uint64_t xc__nb%d = xc__in[%d].nulls_len;\n", i, i, i, i)
		}
	}
	if strict && len(constNulls) > 0 {
		w("    if (%s) {\n", strings.Join(constNulls, " || "))
		w("        for (int64_t xc__i = 0; xc__i < xc__n; xc__i++) {\n            xc__o[xc__i] = 0;\n")
		w("            if ((xc__rc = xc_out_set_null(&xc__out[0], xc__i)) != XC_OK) return xc__rc;\n        }\n        return XC_OK;\n    }\n")
	}
	w("    for (int64_t xc__b = 0; xc__b < xc__n; xc__b += 64) {\n")
	w("        if ((xc__b & 4095) == 0 && xc_ctx_cancelled(xc__ctx)) return XC_ERR_CANCELLED;\n")
	w("        int64_t xc__e = xc__n - xc__b < 64 ? xc__n : xc__b + 64;\n")
	// xc__m<i> holds the NULL rows of the block for argument i
	for i := range args {
		switch p.class(i) {
		case xcall.ClassConst:
		case xcall.ClassDict:
			w("        uint64_t xc__m%d = xc__nulls(xc__w%d, xc__nb%d, xc__b);\n", i, i, i)
			w("        for (int64_t xc__i = xc__b; xc__i < xc__e; xc__i++) xc__m%d |= (uint64_t)(xc__k%d[xc__i] == XC_DICT_NULL_CODE) << (xc__i - xc__b);\n", i, i)
		default:
			w("        uint64_t xc__m%d = xc__nulls(xc__w%d, xc__nb%d, xc__b);\n", i, i, i)
		}
	}
	value := func(i int) string {
		switch p.class(i) {
		case xcall.ClassConst:
			return fmt.Sprintf("xc__c%d", i)
		case xcall.ClassDict:
			return fmt.Sprintf("xc__e%d[xc__k%d[xc__i]]", i, i)
		}
		return fmt.Sprintf("xc__v%d[xc__i]", i)
	}
	if strict {
		var masks []string
		for i := range args {
			if p.class(i) != xcall.ClassConst {
				masks = append(masks, fmt.Sprintf("xc__m%d", i))
			}
		}
		vals := make([]string, len(args))
		for i := range args {
			vals[i] = value(i)
		}
		call := fmt.Sprintf("%s(%s)", callee, strings.Join(vals, ", "))
		if len(masks) == 0 {
			w("        for (int64_t xc__i = xc__b; xc__i < xc__e; xc__i++) xc__o[xc__i] = %s;\n", call)
		} else {
			w("        uint64_t xc__m = %s;\n", strings.Join(masks, " | "))
			w("        if (xc__m == 0) {\n            for (int64_t xc__i = xc__b; xc__i < xc__e; xc__i++) xc__o[xc__i] = %s;\n            continue;\n        }\n", call)
			w("        for (int64_t xc__i = xc__b; xc__i < xc__e; xc__i++) {\n")
			w("            if ((xc__m >> (xc__i - xc__b)) & 1) {\n                xc__o[xc__i] = 0;\n")
			w("                if ((xc__rc = xc_out_set_null(&xc__out[0], xc__i)) != XC_OK) return xc__rc;\n                continue;\n            }\n")
			w("            xc__o[xc__i] = %s;\n        }\n", call)
		}
	} else {
		w("        for (int64_t xc__i = xc__b; xc__i < xc__e; xc__i++) {\n")
		vals := make([]string, 0, 2*len(args)+1)
		for i, t := range args {
			if p.class(i) == xcall.ClassConst {
				vals = append(vals, fmt.Sprintf("xc__c%d", i), fmt.Sprintf("xc__cn%d", i))
				continue
			}
			w("            bool xc__n%d = (xc__m%d >> (xc__i - xc__b)) & 1;\n", i, i)
			w("            %s xc__a%d = xc__n%d ? 0 : %s;\n", scalarCTypes[t.Oid], i, i, value(i))
			vals = append(vals, fmt.Sprintf("xc__a%d", i), fmt.Sprintf("xc__n%d", i))
		}
		vals = append(vals, "&xc__rn")
		w("            bool xc__rn = false;\n            %s xc__r = %s(%s);\n", rt, callee, strings.Join(vals, ", "))
		w("            if (xc__rn) {\n                xc__o[xc__i] = 0;\n")
		w("                if ((xc__rc = xc_out_set_null(&xc__out[0], xc__i)) != XC_OK) return xc__rc;\n")
		w("            } else {\n                xc__o[xc__i] = xc__r;\n            }\n        }\n")
	}
	w("    }\n    return XC_OK;\n}\n")
	return b.String()
}

// vectorPrototype is the declaration a VECTOR C handler must match.
func vectorPrototype(name string) string {
	return fmt.Sprintf("\n#line 1 \"<wrapper>\"\nint32_t %s(XCContext *, XCVector *, int32_t, XCVector *, int32_t);\n"+
		"int32_t %s_init(XCContext *);\nvoid %s_free(XCContext *);\n", name, name, name)
}
