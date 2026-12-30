# XCall: a formal C call interface loaded with purego

Issue: #34224.

XCall is how MatrixOne runs a native (C, C++, CUDA) kernel over vectors. Before this
change it was a cgo call through `libmo` with an untyped argument array. This page fixes
the interface: one calling convention, one vector layout, one ownership rule. The kernels
are built into a separate shared library, `xcall_sdk.so`. mo-service loads it at startup
with [purego](https://github.com/ebitengine/purego), not cgo, through one Go package,
`pkg/common/xcall`.

This is not a performance change. A purego call costs about what a cgo call costs. The goal
is a simpler build and development loop, and a base for C UDFs and UDAs later.

## Problem

The old XCall (`pkg/sql/plan/function/cxcall.go`, `cgo/xcall.{h,c}`, `cgo/mo.c`):

- `XCall(runtimeId, funcId, errBuf, uint64_t *args, len)` passed each argument as six
  untyped `uintptr`s (null words, null bit count, data, data length, area, area length).
  There was no type, no row count per argument and no vector class. A kernel detected a
  constant argument by `dataSz == VARLENA_SZ`, which is wrong for a one-row flat vector, and
  a DICT vector had to be flattened first.
- Functions were found by an integer `funcId` that had to agree between `mo.c` and Go
  constants by hand.
- The result was always a Go-owned fixed-width vector that C wrote in place. C could not
  produce a varlena result, size its own output or keep state between calls, so an
  aggregate could not be written in C.
- `cl_host` had one legal value (`CGO`).
- The kernels were linked into mo-service through cgo, so every C change rebuilt and
  relinked mo-service.

The tree also carried dead C: `cgo/arith.c`, `cgo/compare.c`, `cgo/logic.c` and the
`Bitmap_*` exports in `cgo/mo.c` had no Go caller.

## Goals

1. One C signature for every XCall function, one vector struct, one ownership rule, written
   down in `cgo/xcall/xcall_include/xcall_sdk.h` and checked at load time.
2. The C side sees every vector class (FLAT, CONST, DICT) and every `types.T`, without Go
   converting anything first.
3. Kernels live in `xcall_sdk.so`, built by `make`, staged into `lib/` beside mo-service, and
   loaded with purego at startup.
4. A kernel can return varlena results and keep state across calls (an output vector that
   is also an input), which is what a UDA needs.
5. Delete the dead C, the cgo path of XCall and `cgo/lib.go`.
6. Direction, over several PRs: no cgo in MatrixOne except the allocator under mpool
   (`pkg/common/malloc`). Native code that stays native is reached through
   `pkg/common/xcall`.

Not goals: faster calls; sandboxing a crashing kernel (a C crash still kills the process);
`CREATE FUNCTION ... LANGUAGE C` (the interface is designed so it can be added later).

## The C interface

```c
int32_t XCall_<name>(XCContext *ctx,
                     XCVector *inArgs,  int32_t nInArgs,
                     XCVector *outArgs, int32_t nOutArgs);
int32_t XCall_<name>_init(XCContext *ctx);   /* optional */
void    XCall_<name>_free(XCContext *ctx);   /* optional */

void        XCall_FreeVec(XCVector *vecs, int32_t nVecs);
const char *XCall_StrError(int32_t rc);
int32_t     XCall_AbiInfo(XCAbiInfo *info);
XCContext  *XCall_CtxNew(uint64_t err_cap);
void        XCall_CtxFree(XCContext *ctx);
```

Every XCall function has the first signature. It returns 0 on success and an error code
otherwise (see [Errors](#errors)). It processes one batch: every input and output has the
same row count. The library is built with `-fvisibility=hidden`; only `XCall_*` symbols are
exported.

### Instances and XCContext

A function runs as instances: one per call site, per pipeline, per statement. Each instance
has its own `XCContext`, so a function never sees one context from two threads at once.

```c
typedef struct XCContext {             /* 80 bytes                                  */
    uint64_t struct_size;              /* sizeof(XCContext)                         */
    uint32_t abi_version;              /* XC_ABI_VERSION                            */
    uint32_t reserved0;
    void    *user;                     /* the function's own state, set by _init    */
    const volatile int32_t *cancelled; /* non-zero once the statement is cancelled  */
    char    *err;                      /* message of a failed call                  */
    uint64_t err_cap;                  /* bytes in err, its NUL included            */
    uint64_t reserved[4];
} XCContext;
```

- The first call of an instance opens it: Go allocates the context with `XCall_CtxNew`
  (C memory, so a function may keep pointers into it between calls) and runs
  `XCall_<name>_init` if the library exports it. A failed `_init` is the call's error;
  the context is freed and `_free` is not run.
- The statement's end (the executor's reset), its error or its cancel, or the executor's
  free closes the instance: `XCall_<name>_free` runs once if `_init` succeeded, then
  `XCall_CtxFree`. Neither runs during a call. Output buffers outlive a reset; free
  releases them.
- A cancel of the statement sets `*cancelled`. A long call may poll it with
  `xc_ctx_cancelled(ctx)` and return `XC_ERR_CANCELLED`; Go then reports the context's
  error. The flag is set from a `context.AfterFunc` registered once per instance; closing
  the instance stops it, and waits on a mutex for one that already started, before the
  context is freed.
- Go calls a function on whatever OS thread its goroutine runs on; nothing in the SDK is
  thread-local.

### XCVector

`XCVector` holds the fields of `pkg/container/vector.Vector` in the same order, each Go
slice turned into a pointer and a length, followed by the buffer owner's capacities.

```c
#define XC_ABI_VERSION 2

#define XC_FLAT  0                            /* vector.FLAT     */
#define XC_CONST 1                            /* vector.CONSTANT */
#define XC_DICT  2                            /* vector.DICT     */

#define XC_FLAG_SORTED     ((uint64_t)1 << 0)
#define XC_FLAG_CONST_NULL ((uint64_t)1 << 1) /* a CONST vector whose value is NULL */

typedef struct XCType {                       /* types.Type, 16 bytes, same layout */
    uint8_t  oid;                             /* XC_T_*                            */
    uint8_t  charset;
    uint8_t  notnull;
    uint8_t  collation_version;
    int32_t  size;                            /* bytes of one value in data        */
    int32_t  width;
    int32_t  scale;
} XCType;

typedef struct XCVector {                     /* 128 bytes */
    int64_t   cls;        /*   0  XC_FLAT, XC_CONST or XC_DICT                     */
    XCType    typ;        /*   8                                                  */
    uint8_t  *data;       /*  24  values, varlena headers, or DICT codes          */
    uint64_t  data_len;   /*  32  bytes                                           */
    uint8_t  *area;       /*  40  varlena payloads, or the DICT dictionary        */
    uint64_t  area_len;   /*  48  bytes                                           */
    int64_t   length;     /*  56  rows                                            */
    uint64_t *nulls;      /*  64  null bitmap, LSB first                          */
    uint64_t  nulls_len;  /*  72  bits; 0 means no row is null by the bitmap      */
    uint64_t  flags;      /*  80  XC_FLAG_*                                       */
    uint64_t  data_cap;   /*  88  bytes; the buffer owner's bookkeeping           */
    uint64_t  area_cap;   /*  96  bytes                                           */
    uint64_t  nulls_cap;  /* 104  bits, a multiple of 64                          */
    uint64_t  reserved[2];/* 112  zero                                            */
} XCVector;
```

The three classes, as the C side sees them:

| Class | `data` | `area` | NULL row |
|---|---|---|---|
| FLAT | `length` values of `typ.size` bytes | varlena payloads | bit set in `nulls` |
| CONST | one value | the value's payload, if long | the whole vector: `XC_FLAG_CONST_NULL`, `data == NULL` |
| DICT | `length` one-byte codes | 8-byte header (`uint32 ndv`, `uint32 flags`), then `ndv` entries in the FLAT encoding | code `0xFF`, and the bit in `nulls` |

- Varlena values use the 24-byte header of `types.Varlena`: inline when `hdr[0] <= 23`,
  otherwise `uint32` offset and length at bytes 4 and 8, into `area`. A DICT vector's long
  entries have offsets absolute within its `area`, so the same decoder works.
- `xcall_sdk.h` has the accessors a kernel reads inputs with, which hide the class:
  `xc_is_null(v, i)`, `xc_fixed(v, i)` / `XC_FIXED(T, v, i)`, `xc_bytes(v, i, &ptr)`, and
  `xc_check_input(v, length)`, which validates a vector's shape (sizes, DICT codes below
  `ndv`) before a kernel trusts it.
- The Go mirror (`pkg/common/xcall.Vector`) has the same layout; a Go test checks
  `unsafe.Sizeof` and every `unsafe.Offsetof`, and the C header has matching
  `_Static_assert`s.

### Types

Every `types.T` is in `cgo/xcall/xcall_include/xcall_types.h`: an `XC_T_<name>` macro with the Go
constant's name and value, `xc_type_len[256]` (`T.TypeLen`, 24 for varlena types) and
`xc_type_varlena[256]`. The header is generated from `pkg/container/types` by
`go test ./pkg/common/xcall -run TestTypesHeader -update`; the same test without `-update`
fails when a `T_` constant is added and the header is not regenerated.

### Ownership

Input vectors (`inArgs`):

- Go owns them: mpool memory, or memory another owner keeps alive for a reference vector.
  C reads them during the call only; it does not write, free or keep a pointer to them.
- Go keeps the source vectors and their `vector.NativeView`s reachable until the call
  returns, so Go-heap backing (for example the clean copy of a shifted read-only null
  bitmap) is not collected mid-call. The Go heap does not move objects.
- Nothing is converted: a DICT stays a DICT, a constant stays a constant.

Output vectors (`outArgs`):

- The SDK owns all three buffers of an output, `data`, `area` and `nulls`, and manages them
  alike: allocated with `malloc`, grown with `realloc`, capacity in `*_cap`, freed by
  `XCall_FreeVec`. None comes from mpool.
- Go creates each output once per function instance, zeroed, and before each call sets
  `cls = XC_FLAT`, `typ` and `length` (the batch row count). Go never writes the pointer,
  length or capacity fields of an output.
- A kernel starts an output with `xc_out_begin`, which makes room for `length` values in
  `data` (keeping its contents), restarts `area` at 0 and clears the null bitmap
  (`nulls_len = 0`, buffer kept). `xc_out_set_null` creates or reuses the bitmap, clears it
  for the batch on the first NULL and sets the bit; `xc_out_set_bytes` writes a varlena
  row, inline or appended to `area`. So every call rewrites the whole result and nothing
  from the previous batch leaks through.
- Go may read an output's buffers from the return of one call until the next call on the
  same vector, or until it frees the vector.
- When the query is done with the function, Go calls `XCall_FreeVec` on every output vector,
  once. It frees the three buffers and zeroes the struct; a zeroed struct is a no-op, so a
  second call is harmless.

Aliasing: the same `XCVector` may appear in both `inArgs` and `outArgs` (`*x = *x + 1`).
It is then an output of an earlier call (an aggregate's state, say), owned by the SDK,
never a Go mpool vector. A kernel reads an aliased value before it overwrites it, and
re-reads pointers after anything that may `realloc`. `xc_out_begin` keeps `data`'s
contents, so a fixed-width in-place update is safe; it restarts `area`, so a kernel whose
varlena output is also an input reads every long value it still needs before writing.
`XCall_test_inc_i64` shows the pattern, including saving the input's null bitmap before
`xc_out_begin` clears it.

### Errors

A non-zero return is an SDK error code (`XC_ERR_NARGS`, `XC_ERR_TYPE`, `XC_ERR_NOMEM`,
`XC_ERR_BAD_VEC`, `XC_ERR_DIM`, `XC_ERR_RUNTIME`, `XC_ERR_CANCELLED`). `XCall_StrError`
maps a code to a static string. A function may add its own message with
`xc_ctx_error(ctx, fmt, ...)`, truncated to `err_cap` (1024 bytes); Go reads it after the
failed call and clears it. Go reports `xcall XCall_<name> failed (<code>): <string>[: <message>]`,
and `xcall XCall_<name> init failed ...` for a failed `_init`. Domain checks the Go function
already does (for example `checkXCallDistanceDomain`) stay in Go.

### Load-time handshake

`XCall_AbiInfo` reports `XC_ABI_VERSION`, `sizeof(XCVector)`, `sizeof(XCType)`, the offsets of
`typ`, `data`, `area`, `length`, `nulls`, `flags` and `data_cap`, `sizeof(XCContext)` and the
offsets of its `user`, `cancelled`, `err` and `err_cap`, and the runtimes the
library was built with (`XC_RUNTIME_C`, `XC_RUNTIME_CUDA`). Go refuses a library whose
numbers differ from its own, so a stale `xcall_sdk.so` fails to load with a clear message
instead of corrupting memory in a query.

### Naming and runtimes

A function is found by symbol: `XCall_<name>`, for example `XCall_l2distance_f32`. A kernel
for another runtime has a suffix: `XCall_l2distance_f32_cuda`. Go builds the symbol from the
builtin and the session's `cl_runtime` (`C`, the default, or `CUDA`), looks it up with
`purego.Dlsym` once, with its `_init` and `_free` hooks, and caches it per process (a lock-free read after the first lookup). A missing symbol is an error at first use:
"xcall function l2distance_f32 is not available for runtime CUDA". Any other runtime is
"unsupported xcall runtime".

This replaces the integer `funcId`, the dispatch switch in `mo.c` and the runtime id passed
into every kernel. A CUDA symbol may still run the C loop for a batch the GPU path cannot
take (DICT, NULLs, both sides constant, under 256 rows, short vectors, or an area that is
not one contiguous run of values).

`cl_host` is removed.

## Go side

### `pkg/common/xcall`, the bridge

The one package that loads `xcall_sdk` and exposes its C functions to Go. Pure Go, no cgo;
it imports `github.com/ebitengine/purego`.

```go
func LoadAtStartup(cfg Config)              // once per process, from mo-service startup
func Load(path string) error                // open, check XCall_AbiInfo, bind FreeVec/StrError
func Loaded() bool
func Runtimes() uint64                      // RuntimeC | RuntimeCUDA
func Lookup(name, runtime string) (Func, error)
func NewNative(fn Func) *Native              // an instance of fn: a Callable
func (n *Native) Call(ctx context.Context, in, out []Vector) error
func (n *Native) Reset()                    // close the instance, keep the outputs
func (n *Native) Free()                     // close it and free the outputs
func FreeVecs(vs []Vector)
func RetainedBytes(vs []Vector) uint64      // sum of the SDK-held capacities

func (x *Vector) SetInput(src *vector.Vector) vector.NativeView // keep the view alive
func (x *Vector) SetOutput(typ types.Type, length int)
func (x *Vector) DataBytes() []byte         // reading an output
func (x *Vector) AreaBytes() []byte
func (x *Vector) IsNull(i int) bool
func (x *Vector) NullWords() ([]uint64, int)
```

`Callable` (`Call`, `Reset`, `Free`, `RetainedBytes`) is the interface a builtin runs an
instance through; `Native` implements it for the SDK's functions, and the remote UDF
runtimes of `docs/rfcs/20261215_xcall_remote_runtime.md` will implement it too.

#### How a call reaches C

purego is used only to open libraries and resolve symbols (`Dlopen`, `Dlsym`). Calls do not
go through `purego.SyscallN`. Each `SyscallN` call:

- allocates on the Go heap, because it is `//go:uintptrescapes` and variadic;
- copies its arguments into two 32-word arrays and a 75-word block taken from a
  `sync.Pool`;
- measured 131-140 ns for a malloc+free pair, against 63 ns through cgo.

Instead the bridge does what cgo does:

- `callC` builds a small frame on the caller's stack: the function, six integer slots, six
  pointer slots and the result.
- It passes the frame to `runtime.cgocall`, which it declares `//go:noescape`.
- A trampoline (`call_amd64.s`, `call_arm64.s`) on the system stack loads each argument
  register from its integer or pointer slot, calls the function and stores the result.

Go pointers travel in typed pointer slots. The GC therefore keeps what they point at
alive, and a stack move before the call updates them. Integers never pass for pointers.

The result:

- A call allocates nothing.
- It costs what cgo does: 65 ns per malloc+free pair (cgo: 63), 9.2 ns on 24 threads
  (cgo: 8.6).
- A running kernel releases its P, as a cgo call does.

No lookup or lock happens per call:

- The SDK's own functions (`XCall_AbiInfo`, `XCall_FreeVec`, `XCall_StrError`,
  `XCall_CtxNew`, `XCall_CtxFree`) are resolved
  at `Load` and published once through an atomic pointer.
- A `Func` carries its function pointer.
- `Lookup` reads a copy-on-write symbol map without a lock.
- The darwin libSystem functions are resolved in `init`.

The allocator stays on cgo.

`vector.NativeView` (`pkg/container/vector`) replaces `FillRawPtrLen`. It returns a vector's
class, `data`, `area`, null words and flags without flattening; for a shifted read-only
null bitmap it returns a clean copy. It adds no field to `Vector`.

### Where the SDK comes from

- Config: `[xcall] sdk-path` in a service's config. With no path, mo-service tries
  `<directory of the binary>/lib/xcall_sdk.so` (`.dylib` on macOS), where `make` stages it,
  then `xcall_sdk.so` on the dynamic loader's search path, where the images install it
  (`/usr/local/lib`).
- Loaded once per process in mo-service startup, before services start.
- At startup mo-service requires a compatible SDK with `XCUsearch_FilteredSearch`
  and `XCPBitmap_V1`. If either binding is unavailable, `xcall.Ready` reports
  the missing or incompatible symbol before the server starts. Deploy the
  SDK together with the binary. A standalone caller loads the SDK on first
  use and gets an error if the required operation is unavailable.
- No environment variable is read.

### Builtins over XCall

`l2_distance_xc` and `l2_distance_sq_xc` use `newCallableOp`: their op
(`function.CallableOp`) holds an `xcall.Native` instance and runs inside the builtin
executor (`colexec.FunctionExpressionExecutor`), so constant folding, partial selection and
everything else the executor does still apply.

- Output (every row selected): each argument becomes an input as is (FLAT, CONST or DICT),
  the output is set to float64 and the batch length, and the kernel runs; it computes the
  NULLs (a NULL in either argument) and rejects vectors of different dimensions. The op
  returns the kernel's output itself, as a read-only vector (`vector.ReferenceInto`, nil
  mp, no copy) valid until the next call, reset or free, after the distance domain check.
  A caller that takes the result (`EvalWithoutResultReusing`) gets a copy.
- Eval (constant folding, a partial selection): the same call, with the values copied
  into the executor's result vector.
- NULLs, a constant NULL argument included, are the kernel's: no row is removed before
  the call.
- reset: close the instance and forget the bound symbol (the next execution may run under
  another `cl_runtime`); keep the SDK buffers.
- free: close the instance and `xcall.FreeVecs` on the output.
- retained bytes: the output buffers and the open context, so the SDK-held memory shows in
  the operator's accounting though it is not in mpool.

The kernels are `XCall_l2distance_f32`, `_f64`, `_sq_f32`, `_sq_f64`, and the same with
`_cuda` in a CUDA build. They accumulate in double as before.

## Build

- `cgo/xcall/`: `xcall_sdk.h` (the interface, the only header a kernel author needs),
  `xcall_types.h` (generated), `xcall_sdk.c` (`XCall_AbiInfo`, `XCall_FreeVec`,
  `XCall_StrError`, `XCall_CtxNew`, `XCall_CtxFree`, `xc_ctx_error`, input check, output
helpers), `l2distance.c`, `l2distance_cuda.c` and
  `xcall_cuda.h` (CUDA builds), and `xcall_test_kernels.c` (`XCall_test_copy`,
  `XCall_test_inc_i64`, `XCall_test_fail`, `XCall_test_calls`, `XCall_test_badinit`,
  `XCall_test_wait_cancel`, used by the Go tests), and `usearch_search.c`
  with `xcall_usearch.h` (the usearch filtered search, below). Its Makefile builds
  `xcall_sdk.so`, linked with `libusearch_c`; with `MO_CL_CUDA=1` it also links
  `cgo/cuda/cuda.o`.
- `make -C cgo` builds it. The top `Makefile` stages it into `lib/`, and
  `build-with-prebuilt-native` requires it. The images copy it to `/usr/local/lib`; the CI
  native caches carry `cgo/xcall/xcall_sdk.so`.

## Removed

- `cgo/arith.c`, `cgo/compare.c`, `cgo/logic.c`, `cgo/mo.c`, `cgo/mo.h`, `cgo/mo_impl.h`,
  `cgo/xcall.c`, `cgo/xcall.h`, `cgo/test/test_add.c`, `cgo/test/test_xcall_cuda.c`.
- `cgo/lib.go`, the Go package that carried libmo's link flags. Its two remaining importers,
  `pkg/common/docfilter` and `pkg/common/bloomfilter`, state those flags in their own cgo
  preambles until phase 2 moves their C behind the bridge.
- The cgo block of `pkg/sql/plan/function/cxcall.go` (the package has no cgo left) and
  `vector.FillRawPtrLen`.
- The `cl_host` system variable.
- The cgo smoke fixture `optools/testdata/mo_cgo_native` called `Bitmap_Contains`. It went
  with libmo (below); the UT smoke step runs `pkg/vectorindex/usearchex` instead.

## The doc_id filters

`pkg/common/bloomfilter` and `pkg/common/docfilter` no longer use cgo. Benchmarked first
(8192-row blocks, C plus the cgo call vs Go over the same bits), Go won everywhere: cbitmap
about 5x (3 ns/row to 0.6), roaring and sorted64 about 1.6x, bloom 10 to 30%, and a
single-key `Test` 28 to 36 ns (one cgo call) to 1 to 7 ns.

- Go builds and probes the flat filters. Filters a vector-index search hands to C (usearch,
  cuVS) keep their probe structure in one native buffer from `malloc` (off the Go heap,
  so C may hold it across calls), laid out exactly as `cgo/membership.h` reads it:
  cbitmap `[base][nbits][words]`, sorted64 `[count][values]`, bloom the wire header and
  words. `CFilter.CBytes` returns that buffer; `docfilter/filter.go` is the one file that
  turns it into a pointer.
- Paged bitmaps use the SDK's copy of libpbitmap for both construction and reads.
  `XCPBitmap_V1` returns a versioned function table and checks the sizes of the table
  and the fixed-column descriptor. The descriptor carries only lengths. A call
  borrows the input, null and result buffers separately. The filter owns the native
  handle until its last reference is released. See the [paged bitmap binding](../design/20261210-paged-bitmap.md#go-binding-through-xcall)
  for the slot order, budget and compatibility rules.
- `cgo/membership.h` is header-only readers. usearch has its own bloom reader in
  `cgo/xcall/usearch_search.c`; cuVS reads only the exact kinds.
- The bloom wire format and hash are unchanged (seeded XXH3-128, 1/2/4-byte keys
  sign-extended to int64): a golden test holds payloads the C code produced.
- Native builders (`NewForC`) now pick cbitmap or sorted64; roaring is only read, from
  legacy `TagCRoaring` payloads, with the Go roaring64 library (same portable format).
- Deleted: `cgo/bloom.c`, `cbitmap.c`, `croaring.c`, `sorted64.c`, their headers,
  `bitmap.h`, `varlena.h`, `cgo/test`, and the vendored CRoaring build. That left libmo
  with `usearchex.o` alone, which then moved into the SDK (below).

## The usearch filtered search, and no libmo

An HNSW search with a doc_id filter runs usearch's `usearch_filtered_search`, which calls a
predicate for every candidate key while it walks the graph. The predicate tests the key
against the filter's native buffer (bloom, cbitmap or sorted64), so it is C, and Go is not
called back during a search.

The wide search entry point `XCUsearch_RankWithModes64` returns double scores. Its last
argument selects the SQL float64 L2 reduction. Bit 0 enables SIMD blocks and
bit 1 enables amd64 fused multiply-add for pairs and scalar tails. The two
choices are independent because a v3 build can run without AVX-512.
`XCUsearch_Get` reads one candidate in its stored scalar format for Go to rescore.
It checks the destination byte count against the index dimensions before writing.
Both operations return an error if the loaded SDK lacks the requested symbol.

It lives in the SDK: `cgo/xcall/usearch_search.c` exports `XCUsearch_FilteredSearch`. It is
not an XCall function (the SQL `_xc` builtins resolve only `XCall_*`), and its request,
`XCUsearchSearch` in `xcall_usearch.h`, is eight 8-byte fields with no Go pointers; the query
and the result slots are separate arguments. The caller passes its `sizeof(XCUsearchSearch)`;
an SDK built with another layout refuses the call without touching the request.
`pkg/common/xcall` resolves the symbol at `Load`, and `xcall.UsearchFilteredSearch` makes
one call per search.
`pkg/vectorindex/usearchex` builds the request and no longer uses cgo.

The SDK links `libusearch_c` with run path `$ORIGIN` (lib/ of an install) and the source
tree's thirdparties. A process that already loaded `libusearch_c` (mo-service, through
`usearch/golang`) shares that copy by soname, so the index handle Go holds is valid in the
SDK. A process that has not loaded the SDK when it first searches (an embedded service, a
test) loads it from the default places then; a test binary also tries the source tree's
copy.

With that, MatrixOne links no library of its own on a CPU build: `libmo`, `-lmo`, the
`mo-cgo-test` link-closure query and the `optools/testdata/mo_cgo_*` fixtures are gone. On a
GPU build `pkg/cuvs` links `cgo/cuvs/libmocuvs.so` itself (`#cgo LDFLAGS`), which `make`
stages into `lib/` and the GPU images ship. The native provenance stamp (format 8) binds the
SDK, and `libmocuvs.so` on GPU, in place of libmo.

## The rest of cgo

After phase 1 these still use cgo. Each gets its own PR; the target is the right column.

| Package | C it calls | Target |
|---|---|---|
| `pkg/common/malloc` | libc / jemalloc | stays cgo (the one exception) |
| `pkg/common/bloomfilter`, `pkg/common/docfilter` | none | done: pure Go (above) |
| `pkg/vectorindex/usearchex` | none | done: the filtered search is in the SDK (above) |
| `usearch/golang` dependency | `usearch_c` | purego binding over `libusearch_c.so` |
| `pkg/cuvs` (`gpu` tag) | `libmocuvs.so` | purego over the same C wrapper |
| `pkg/sql/compile/siriusbridge` (`sirius` tag) | `sirius_c.h` | purego |
| `pkg/common/system/memory_darwin.go` | none | done: `xcall.HostVMPages` (purego into libSystem) |
| `yalue/onnxruntime_go` dependency | onnxruntime | evaluate: purego binding or keep behind a build tag |

`libmo` and the `-lmo` link flags are gone already. When the last one is done, only
`pkg/common/malloc` needs `CGO_CFLAGS`/`CGO_LDFLAGS`.

`make static-check` enforces the rule on MatrixOne's own code with
`optools/check-native-boundary` (`make native-boundary-check`). It parses every Go file
regardless of build tags. `import "C"` is allowed only in `pkg/common/malloc`, and purego
only in `pkg/common/xcall`. The packages in the table above that still use cgo are listed
in the checker's `cgoPending`.
A new cgo user fails the check, and so does a listed package that no longer uses cgo, so
the list only shrinks. Third-party modules are out of its scope.

## Tests

`pkg/common/xcall`, against the SDK `make` built in the source tree (the tests fail, not
skip, when it is missing):

- `TestLayout`: the Go mirror's size and offsets; `XCType` is `types.Type` byte for byte.
- `TestTypesHeader`: `xcall_types.h` matches `pkg/container/types`.
- `TestLoad`, `TestABIMismatch`, `TestNotLoadedError`: a second `Load` is a no-op; missing
  symbol, missing CUDA symbol and unknown runtime give the documented errors;
  `XCall_test_fail`'s message comes from `XCall_StrError`.
- `TestDecodeClasses`: `XCall_test_copy` over int64, int32, decimal128, varchar (inline and
  long) and vecf32, each as FLAT, a window with a shifted null bitmap, DICT (checked not to
  be flattened), CONST and CONST NULL.
- `TestOutputReuse`: first call allocates; more rows and longer strings reallocate; fewer
  rows reuse; NULLs of one batch do not survive into the next; `FreeVecs` zeroes and is
  idempotent.
- `TestAliasing`: `XCall_test_inc_i64` with the output passed back as the input, four
  batches, NULLs kept.
- `TestBadInput`: row-count mismatch, wrong type, wrong argument count.
- `TestNativeInstanceLifecycle`: `_init` once per instance, its state kept across calls,
  `_free` once on reset and on free, a new instance after a reset, outputs kept by reset
  and released by free.
- `TestNativeInitFailure`: a failed `_init` is the error, and `_free` never runs.
- `TestNativeCancel`: a cancel reaches a running call through `cancelled`; a cancel after
  the instance closed touches nothing.
- `TestNativeMessage`: the message is truncated to the buffer and cleared once reported.

`pkg/container/vector`: `TestNativeViewShiftedWindowNulls`, `TestNativeViewClasses`,
`TestReferenceInto`. `pkg/common/bitmap`: `TestInitReadOnlyWords`.

`pkg/sql/colexec`: `TestCallableBuiltinInExecutor` runs `l2_distance_xc` through the
executor against `l2_distance`: every row (the kernel's read-only output), a partial
selection, `EvalWithoutResultReusing`, under CASE, folded constants, across two statements,
a constant NULL argument, and a parent folding over the folded call, with no mpool
memory left.

`pkg/sql/plan/function`: `TestXCallDistanceDomain`;
`TestXCallL2DistanceLifecycle` compares `l2_distance_xc` / `l2_distance_sq_xc` with the Go
`l2_distance` / `l2_distance_sq` over FLAT and CONST inputs with NULLs across batches of 10,
3000 and 7 rows, and checks retained bytes, reset and a double free;
`TestXCallL2DistanceDimMismatch`.

BVT: `test/distributed/cases/vector/vector_finite_extreme.sql` runs `l2_distance_xc` and
`l2_distance_sq_xc`; its result must not change.

Not yet tested: the CUDA symbols. They compile, but this needs a GPU build (`pixi run`) to
run.

## User functions in C: `LANGUAGE C` and `LANGUAGE LIB`

A user function can be native code on the same interface
(`docs/rfcs/20261215_xcall_remote_runtime.md`, section 9). Only the sys account's
`root` or `moadmin` creates one; `[xcall] c-udf = false` turns both languages off. The CNs
of one process must have the same `[xcall]` C function settings.

```sql
-- per row; NULL rows never reach it
CREATE FUNCTION c_add(a bigint, b bigint) RETURNS bigint
LANGUAGE C AS 'int64_t add(int64_t a, int64_t b) { return a + b; }'
HANDLER 'add' RETURNS NULL ON NULL INPUT;

-- per row, NULLs as flags: a NULL argument reads 0; NULL only when both are
CREATE FUNCTION c_sum(a bigint, b bigint) RETURNS bigint
LANGUAGE C AS 'int64_t sum(int64_t a, bool a_null, int64_t b, bool b_null, bool *r_null) {
  if (a_null && b_null) { *r_null = true; return 0; }
  return a + b;
}'
HANDLER 'sum';

-- per batch: an XCall function (and optional sum_init/sum_free hooks)
CREATE FUNCTION l_label(a bigint) RETURNS varchar(16)
LANGUAGE LIB AS 'labels.so' HANDLER 'label' MODE VECTOR;
```

- A `SCALAR` handler (the default mode) takes and returns `bool`, `int8_t` to `int64_t`,
  `uint8_t` to `uint64_t`, `float` or `double`. Unless the function is `RETURNS NULL ON NULL
  INPUT`, each argument is followed by a `bool` NULL flag (a NULL argument's value is 0) and
  the last parameter is `bool *r_null`, cleared before each row. A generated wrapper calls
  it per row, compiled per pattern of argument classes (FLAT, CONST, DICT).
- A `VECTOR` handler is an XCall function with the signature and hooks above; besides the
  `SCALAR` types it may take and return character and byte strings (`char`, `varchar`,
  `text`, `binary`, `varbinary`, `blob`) and vectors (`vecf32`, `vecf64`), and return
  several values (`RETURNS (q bigint, r bigint)`).
- The headers ship beside the SDK as `lib/xcall_include/` (`cgo/xcall/xcall_include/` in
  the source tree): `xcall_sdk.h` and `xcall_types.h`, which a `LIB` author compiles
  against, and in `jit/` the standard headers of `LANGUAGE C`.
- `LANGUAGE C` source is compiled in the CN by libtcc (`lib/libtcc.so` beside the SDK)
  against those headers only, never the host's. Each source starts with an implicit
  `#include <xcall_c.h>`, which includes `<stdint.h>`, `<stdbool.h>`, `<stddef.h>`,
  `<limits.h>`, `<string.h>`, `<stdlib.h>`, `<math.h>` and `<xcall_sdk.h>`; including
  them again is harmless, and no other header exists. It may call the functions they
  declare: `memcpy`, `memmove`, `memset`, `memcmp`, `strlen`, `strcmp`, `strncmp`,
  `malloc`, `calloc`, `realloc`, `free`, `abs`, `llabs` and the common `<math.h>`
  functions. Names starting with `xc__` are reserved.
- `LANGUAGE LIB` paths are relative to `[xcall] c-lib-dir` and must resolve inside it. A
  library stays loaded until the CN restarts. A `VECTOR` library that calls `xc_out_*`
  links `xcall_sdk.so`.
- These `[xcall]` settings are read from the CN's configuration (`cn.toml` of a launch
  configuration).
- `[xcall] jit-cache-idle` (10 minutes) and `jit-cache-max-units` (1024) bound the compiled
  code a CN keeps unused.

## Phases

1. This change: `pkg/common/xcall`, the `cgo/xcall/` SDK, load at startup, the l2 kernels,
   the `_xc` builtins, dead C, `cgo/lib.go` and `cl_host` removed.
2. Bloom filter and docfilter to pure Go (done in the same PR as phase 1; see "The
   doc_id filters").
3. usearch, cuvs, sirius, darwin memory, onnxruntime to purego, one PR each. `libmo` is
   already removed: the usearch filtered search moved into the SDK.

## Decisions

1. `XCVector` carries `data_cap`, `area_cap` and `nulls_cap`, read and written only by the
   owner of the buffers (the SDK for outputs), so it can choose between reuse and `realloc`.
   The null bitmap is managed exactly like `data` and `area`.
2. The SDK is `lib/xcall_sdk.so` (`.dylib` on macOS) beside mo-service.
3. A missing or unloadable SDK logs a warning at startup; mo-service still starts, and an
   XCall function returns an error when a query runs it.
4. `cl_host` is removed.
5. The C side decodes FLAT, CONST and DICT inputs; Go passes them as they are.
6. Every `types.T` is available to C, generated from the Go source and checked by a test.
7. `cgo/lib.go` is removed; `pkg/common/xcall` is the one bridge between Go and the SDK.
