MatrixOne native code
=====================

This directory holds MatrixOne's C, C++ and CUDA code. Running the top-level `make cgo`
(or `make` here) builds:

- `xcall/xcall_sdk.so` (`.dylib` on macOS): the XCall SDK. mo-service loads it with
  purego at startup; it is never linked into Go. Besides the XCall kernels it carries
  the usearch filtered search (`xcall/usearch_search.c`). See `docs/sql/xcall-sdk.md`.
- With `MO_CL_CUDA=1`, also `cuvs/libmocuvs.so`, the cuVS indexes `pkg/cuvs` links, and
  `cuda/`, the XCall CUDA launcher and kernels.

`membership.h` is the doc_id membership layout both the usearch search and cuVS read.

Functions Go calls take only standard types (integers, floats, pointers). Always specify
explicit integer sizes (e.g., `int32_t`, `uint64_t`) and avoid platform-dependent types like
`int` or `long`.

GPU Support (CUDA & cuVS)
-------------------------
The kernel supports GPU acceleration for certain operations (e.g., vector search) via NVIDIA CUDA and the cuVS library.

- **Build Flag:** GPU support is enabled by setting `MO_CL_CUDA=1` during the build.
- **Environment:** Requires a working CUDA installation and a Conda environment with `cuvs` and `rmm` installed.
- **Source Code:** GPU-specific code resides in the `cuda/` and `cuvs/` subdirectories.

Implementation Notes
--------------------

1. **Language:** Core kernel is Pure C. GPU extensions use C++ and CUDA, wrapped in a C-compatible interface.
2. **Memory Management:** Prefer using memory allocated and passed from Go. Minimize internal allocations in C/C++ code.
3. **Dependencies:** The XCall SDK depends only on `libc`, `libm`, and `libusearch_c`. GPU builds introduce dependencies on CUDA, `cuvs`, and `rmm`.
4. **Third-party Libraries:** If a third-party library is necessary, it should be built from source (see `thirdparties/` directory). C++ libraries must be fully wrapped in C before being exposed to Go.
