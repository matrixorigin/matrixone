/*
 * Copyright 2026 Matrix Origin
 *
 * Licensed under the Apache License, Version 2.0 (the "License");
 * you may not use this file except in compliance with the License.
 * You may obtain a copy of the License at
 *
 *      http://www.apache.org/licenses/LICENSE-2.0
 *
 * Unless required by applicable law or agreed to in writing, software
 * distributed under the License is distributed on an "AS IS" BASIS,
 * WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
 * See the License for the specific language governing permissions and
 * limitations under the License.
 */

/*
 * The JIT of LANGUAGE C and SCALAR LANGUAGE LIB functions, over libtcc.
 *
 * libtcc (TinyCC, LGPL) is not linked: it is opened at first use, from
 * beside this library (its run path), and a process without it runs on;
 * only the JIT reports it missing. A unit is compiled with -nostdlib and
 * -nostdinc: it sees no file of the host, only xcall_include/ beside this
 * library (the SDK's headers, and in jit/ the standard headers, which
 * declare the libc and libm functions of xc_jit_symbols). Every function it
 * may call is added by address, so nothing is resolved by name from the
 * process. libtcc is patched (thirdparties/tinycc-xcall.patch) so that the
 * source cannot include a file by absolute or relative path, nor add a
 * library or an option with #pragma comment.
 */

#define _GNU_SOURCE /* dladdr */

#include <dlfcn.h>
#include <math.h>
#include <pthread.h>
#include <stdio.h>
#include <stdlib.h>
#include <string.h>

#include <unistd.h>

#include "xcall_sdk.h"

#ifdef __APPLE__
#define XC_TCC_LIB "@rpath/libtcc.dylib"
#define XC_TCC_LIB_BARE "libtcc.dylib"
#else
#define XC_TCC_LIB "libtcc.so"
#define XC_TCC_LIB_BARE "libtcc.so"
#endif

typedef struct TCCState TCCState;
typedef void TCCErrorFunc(void *opaque, const char *msg);

#define TCC_OUTPUT_MEMORY 1

static struct {
    TCCState *(*new_state)(void);
    void (*delete_state)(TCCState *);
    void (*set_error_func)(TCCState *, void *, TCCErrorFunc *);
    int (*set_options)(TCCState *, const char *);
    int (*set_output_type)(TCCState *, int);
    int (*add_sysinclude_path)(TCCState *, const char *);
    int (*compile_string)(TCCState *, const char *);
    int (*add_symbol)(TCCState *, const char *, const void *);
    int (*relocate)(TCCState *);
    void *(*get_symbol)(TCCState *, const char *);
} tcc;

static pthread_once_t tcc_once = PTHREAD_ONCE_INIT;
static char tcc_error[512]; /* why libtcc is not usable; empty when it is */

/* xcall_include/ and xcall_include/jit beside this library */
static char xc_include[4096];
static char xc_include_jit[4096 + 8];

/* libtcc keeps global state while it compiles: one compile at a time. */
static pthread_mutex_t tcc_lock = PTHREAD_MUTEX_INITIALIZER;

/* The runtime helpers tcc's code generator may call (x86_64: unsigned
 * 64-bit conversions), defined here so that no libtcc1.a is needed. */
static double xc_floatundidf(uint64_t x) { return (double)x; }
static float xc_floatundisf(uint64_t x) { return (float)x; }
static uint64_t xc_fixunsdfdi(double x) { return (uint64_t)x; }
static uint64_t xc_fixunssfdi(float x) { return (uint64_t)x; }

/* The functions JIT code may call: the SDK's own, libc's and libm's, which
 * xcall_include/jit declares, and the helpers tcc's code calls. */
static const struct {
    const char *name;
    const void *addr;
} xc_jit_symbols[] = {
    {"xc_check_input", (const void *)xc_check_input},
    {"xc_out_begin", (const void *)xc_out_begin},
    {"xc_out_set_null", (const void *)xc_out_set_null},
    {"xc_out_set_bytes", (const void *)xc_out_set_bytes},
    {"xc_ctx_error", (const void *)xc_ctx_error},
    {"memcpy", (const void *)memcpy},
    {"memmove", (const void *)memmove},
    {"memset", (const void *)memset},
    {"memcmp", (const void *)memcmp},
    {"strlen", (const void *)strlen},
    {"strcmp", (const void *)strcmp},
    {"strncmp", (const void *)strncmp},
    {"malloc", (const void *)malloc},
    {"calloc", (const void *)calloc},
    {"realloc", (const void *)realloc},
    {"free", (const void *)free},
    {"abs", (const void *)abs},
    {"llabs", (const void *)llabs},
    {"sqrt", (const void *)sqrt},
    {"cbrt", (const void *)cbrt},
    {"exp", (const void *)exp},
    {"exp2", (const void *)exp2},
    {"expm1", (const void *)expm1},
    {"log", (const void *)log},
    {"log2", (const void *)log2},
    {"log10", (const void *)log10},
    {"log1p", (const void *)log1p},
    {"pow", (const void *)pow},
    {"fabs", (const void *)fabs},
    {"floor", (const void *)floor},
    {"ceil", (const void *)ceil},
    {"round", (const void *)round},
    {"trunc", (const void *)trunc},
    {"fmod", (const void *)fmod},
    {"hypot", (const void *)hypot},
    {"fmin", (const void *)fmin},
    {"fmax", (const void *)fmax},
    {"sin", (const void *)sin},
    {"cos", (const void *)cos},
    {"tan", (const void *)tan},
    {"asin", (const void *)asin},
    {"acos", (const void *)acos},
    {"atan", (const void *)atan},
    {"atan2", (const void *)atan2},
    {"sinh", (const void *)sinh},
    {"cosh", (const void *)cosh},
    {"tanh", (const void *)tanh},
    {"sqrtf", (const void *)sqrtf},
    {"expf", (const void *)expf},
    {"logf", (const void *)logf},
    {"powf", (const void *)powf},
    {"fabsf", (const void *)fabsf},
    {"floorf", (const void *)floorf},
    {"ceilf", (const void *)ceilf},
    {"__floatundidf", (const void *)xc_floatundidf},
    {"__floatundisf", (const void *)xc_floatundisf},
    {"__fixunsdfdi", (const void *)xc_fixunsdfdi},
    {"__fixunssfdi", (const void *)xc_fixunssfdi},
};

#define XC_JIT_NSYMS ((int)(sizeof(xc_jit_symbols) / sizeof(xc_jit_symbols[0])))

static void *tcc_sym(void *h, const char *name) {
    void *p = dlsym(h, name);
    if (p == NULL && tcc_error[0] == 0) {
        snprintf(tcc_error, sizeof(tcc_error), "%s has no %s", XC_TCC_LIB_BARE, name);
    }
    return p;
}

static void tcc_open(void) {
    void *h = dlopen(XC_TCC_LIB, RTLD_NOW | RTLD_LOCAL);
    if (h == NULL) {
        h = dlopen(XC_TCC_LIB_BARE, RTLD_NOW | RTLD_LOCAL);
    }
    if (h == NULL) {
        const char *why = dlerror();
        snprintf(tcc_error, sizeof(tcc_error), "the C compiler (%s) is not available: %s",
                 XC_TCC_LIB_BARE, why != NULL ? why : "not found");
        return;
    }
    tcc.new_state = (TCCState * (*)(void)) tcc_sym(h, "tcc_new");
    tcc.delete_state = (void (*)(TCCState *))tcc_sym(h, "tcc_delete");
    tcc.set_error_func = (void (*)(TCCState *, void *, TCCErrorFunc *))tcc_sym(h, "tcc_set_error_func");
    tcc.set_options = (int (*)(TCCState *, const char *))tcc_sym(h, "tcc_set_options");
    tcc.set_output_type = (int (*)(TCCState *, int))tcc_sym(h, "tcc_set_output_type");
    tcc.add_sysinclude_path = (int (*)(TCCState *, const char *))tcc_sym(h, "tcc_add_sysinclude_path");
    tcc.compile_string = (int (*)(TCCState *, const char *))tcc_sym(h, "tcc_compile_string");
    tcc.add_symbol = (int (*)(TCCState *, const char *, const void *))tcc_sym(h, "tcc_add_symbol");
    tcc.relocate = (int (*)(TCCState *))tcc_sym(h, "tcc_relocate");
    tcc.get_symbol = (void *(*)(TCCState *, const char *))tcc_sym(h, "tcc_get_symbol");
    if (tcc_error[0] != 0) {
        return;
    }

    /* the headers: xcall_include/ beside this library */
    Dl_info info;
    if (dladdr((void *)XCJit_Compile, &info) == 0 || info.dli_fname == NULL) {
        snprintf(tcc_error, sizeof(tcc_error), "cannot locate the XCall SDK library");
        return;
    }
    const char *slash = strrchr(info.dli_fname, '/');
    int dir = slash != NULL ? (int)(slash - info.dli_fname) : 1;
    const char *base = slash != NULL ? info.dli_fname : ".";
    int n = snprintf(xc_include, sizeof(xc_include), "%.*s/xcall_include", dir, base);
    if (n <= 0 || n >= (int)sizeof(xc_include)) {
        snprintf(tcc_error, sizeof(tcc_error), "the XCall SDK path is too long");
        return;
    }
    snprintf(xc_include_jit, sizeof(xc_include_jit), "%s/jit", xc_include);
    char probe[sizeof(xc_include_jit) + 16];
    snprintf(probe, sizeof(probe), "%s/xcall_c.h", xc_include_jit);
    if (access(probe, R_OK) != 0) {
        snprintf(tcc_error, sizeof(tcc_error), "the C function headers are missing: %.400s", probe);
        return;
    }
}

static void copy_error(char *err, uint64_t err_cap, const char *msg) {
    if (err != NULL && err_cap > 0) {
        snprintf(err, err_cap, "%s", msg);
    }
}

XC_EXPORT int32_t XCJit_Available(char *err, uint64_t err_cap) {
    pthread_once(&tcc_once, tcc_open);
    if (tcc_error[0] != 0) {
        copy_error(err, err_cap, tcc_error);
        return XC_ERR_RUNTIME;
    }
    copy_error(err, err_cap, "");
    return XC_OK;
}

/* A compile's messages, appended one per line and truncated to the
 * caller's buffer. */
typedef struct {
    char *buf;
    uint64_t cap;
    uint64_t len;
} errbuf;

static void on_error(void *opaque, const char *msg) {
    errbuf *e = (errbuf *)opaque;
    if (e->buf == NULL || e->cap == 0 || e->len + 1 >= e->cap) {
        return;
    }
    int n = snprintf(e->buf + e->len, e->cap - e->len, "%s%s", e->len > 0 ? "\n" : "", msg);
    if (n > 0) {
        e->len += (uint64_t)n;
        if (e->len >= e->cap) {
            e->len = e->cap - 1;
        }
    }
}

XC_EXPORT int32_t XCJit_Compile(const char *src, const char *names, const uint64_t *addrs,
                                char *err, XCJitArgs *args) {
    if (src == NULL || args == NULL || (args->nsyms > 0 && (names == NULL || addrs == NULL))) {
        return XC_ERR_NARGS;
    }
    args->unit = NULL;
    int32_t rc = XCJit_Available(err, args->err_cap);
    if (rc != XC_OK) {
        return rc;
    }
    errbuf e = {err, args->err_cap, 0};
    if (err != NULL && args->err_cap > 0) {
        err[0] = 0;
    }

    /* the implicit include and the source as one string, the source's own
     * line numbers kept by a #line */
    static const char head[] = "#include <xcall_c.h>\n#line 1 \"<source>\"\n";
    size_t hl = sizeof(head) - 1;
    char *text = (char *)malloc(hl + args->src_len + 1);
    if (text == NULL) {
        return XC_ERR_NOMEM;
    }
    memcpy(text, head, hl);
    memcpy(text + hl, src, args->src_len);
    text[hl + args->src_len] = 0;

    pthread_mutex_lock(&tcc_lock);
    TCCState *s = tcc.new_state();
    if (s == NULL) {
        pthread_mutex_unlock(&tcc_lock);
        free(text);
        return XC_ERR_NOMEM;
    }
    tcc.set_error_func(s, &e, on_error);
    tcc.set_options(s, "-nostdlib -nostdinc");
    tcc.add_sysinclude_path(s, xc_include_jit);
    tcc.add_sysinclude_path(s, xc_include);
    tcc.set_output_type(s, TCC_OUTPUT_MEMORY);
    rc = XC_OK;
    if (tcc.compile_string(s, text) < 0) {
        rc = XC_ERR_RUNTIME;
    }
    for (int i = 0; rc == XC_OK && i < XC_JIT_NSYMS; i++) {
        tcc.add_symbol(s, xc_jit_symbols[i].name, xc_jit_symbols[i].addr);
    }
    const char *name = names;
    for (int32_t i = 0; rc == XC_OK && i < args->nsyms; i++) {
        tcc.add_symbol(s, name, (const void *)(uintptr_t)addrs[i]);
        name += strlen(name) + 1;
    }
    if (rc == XC_OK && tcc.relocate(s) < 0) {
        rc = XC_ERR_RUNTIME;
    }
    /* e and the caller's err live only for this call */
    tcc.set_error_func(s, NULL, NULL);
    pthread_mutex_unlock(&tcc_lock);
    free(text);
    if (rc != XC_OK) {
        if (e.len == 0) {
            on_error(&e, "compilation failed");
        }
        pthread_mutex_lock(&tcc_lock);
        tcc.delete_state(s);
        pthread_mutex_unlock(&tcc_lock);
        return rc;
    }
    args->unit = s;
    return XC_OK;
}

XC_EXPORT void *XCJit_Symbol(void *unit, const char *name) {
    if (unit == NULL || name == NULL) {
        return NULL;
    }
    return tcc.get_symbol((TCCState *)unit, name);
}

XC_EXPORT void XCJit_Free(void *unit) {
    if (unit == NULL) {
        return;
    }
    pthread_mutex_lock(&tcc_lock);
    tcc.delete_state((TCCState *)unit);
    pthread_mutex_unlock(&tcc_lock);
}
