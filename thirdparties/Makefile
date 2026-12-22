# Copyright 2021 - 2022 Matrix Origin
#
# Licensed under the Apache License, Version 2.0 (the "License");
# you may not use this file except in compliance with the License.
# You may obtain a copy of the License at
#
#      http://www.apache.org/licenses/LICENSE-2.0
#
# Unless required by applicable law or agreed to in writing, software
# distributed under the License is distributed on an "AS IS" BASIS,
# WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
# See the License for the specific language governing permissions and
# limitations under the License.

PWD=$(shell dirname $(realpath $(lastword $(MAKEFILE_LIST))))
DOWNLOAD=$(PWD)/download
UNAME_S=$(shell uname -s | tr A-Z a-z)
UNAME_M=$(shell uname -m)
# Extracted third-party sources live in _-prefixed directories: go/build skips
# any directory whose name starts with _ or ., so `go list ./...` (and gopls,
# and `go test ./...`) never walk into them.
#
# Without the prefix, StringZilla-4.2.1/scripts/ breaks the top-level `config`
# target: it ships bench.go alongside bench_*.cpp, and a directory containing a
# .go file IS a package, so `go list` rejects its C++ sources with
#   C++ source files not allowed when not using cgo or SWIG: bench_container.cpp ...
# (a directory of .cpp with no .go is simply skipped, which is why this only
# bites on trees that carry Go bindings). The extracted tree exists only while
# this Makefile runs, so under `make -j` it fails a clean build and vanishes
# before anyone can look -- see the `config` target in ../Makefile.
USEARCH_DIR=_usearch_build
USEARCH_TAR=usearch-2.26.5-20261030.tar.gz
STRINGZILLA_DIR=_stringzilla
STRINGZILLA_TAR=StringZilla-4.2.1.tar.gz
FP16_DIR=_fp16
FP16_TAR=fp16.tar.gz
XXHASH_DIR=xxHash-0.8.3
XXHASH_TAR=$(XXHASH_DIR).tar.gz
XXHASH_TMP=_xxhash_build
PBITMAP_DIR=_pbitmap_build
PBITMAP_TAR=pbitmap-1.0.3.tar.gz
JEMALLOC_DIR=_jemalloc_build
JEMALLOC_TAR=jemalloc-5.3.1.tar.bz2
JEMALLOC_SHA256=3826bc80232f22ed5c4662f3034f799ca316e819103bdc7bb99018a421706f92
# TinyCC (repo.or.cz/tinycc.git, mob branch, the commit in the name) is the
# JIT of LANGUAGE C and SCALAR LANGUAGE LIB functions. It is LGPL, so it is
# never linked: the XCall SDK opens libtcc.so beside itself at run time
# (cgo/xcall/xcall_jit.c), and a build without it still runs. Only libtcc.so
# is installed: the SDK compiles with -nostdlib and its own preamble, so tcc
# needs no headers or libtcc1.a at run time. On macOS tcc maps the code
# writable, then executable (its CONFIG_RUNMEM_RO), as Apple's W^X requires,
# and its libtcc.dylib carries the install name @rpath/libtcc.dylib. The patch
# also links it with two-level namespaces, so that its globals cannot bind to
# symbols of other libraries in the process.
TINYCC_DIR=_tinycc_build
TINYCC_TAR=tinycc-6b8bc7fc.tar.gz
TINYCC_SHA256=80d09b0f99b5fecbccc90d819644b5730296260030594a276c8a3e1094ee61f4
JEMALLOC_CONFIGURE_FLAGS=--disable-shared --enable-static --enable-stats --with-jemalloc-prefix=mo_je_ --with-private-namespace=mo_je_

# Prebuilt onnxruntime shared library (CPU-only) from the MatrixOne thirdparty
# mirror. GPU (linux_x64_gpu_cuda12) is intentionally not fetched here.
# ONNX_LIB is the local filename our loader resolves; ONNX_SRC is the source path
# in the mirror (whose real files are versioned/symlinked).
#
# The download is pinned to an immutable mirror commit and verified against a
# per-platform SHA-256, so the same MatrixOne commit always produces the same
# native library and a changed mirror artifact fails the build instead of
# silently shipping different code.
ONNX_VERSION=1.26.0
ONNX_REPO_COMMIT=655365097e21c4df0f82337063f9a12b66700593
ONNX_BASE_URL=https://github.com/matrixorigin/thirdparty/raw/$(ONNX_REPO_COMMIT)/onnxrt/$(ONNX_VERSION)
# GitHub's media endpoint serves the same immutable Git LFS objects directly.
# It is used only after a primary timeout or HTTP failure and is still verified
# by the platform-specific SHA-256 below.
ONNX_FALLBACK_BASE_URL=https://media.githubusercontent.com/media/matrixorigin/thirdparty/$(ONNX_REPO_COMMIT)/onnxrt/$(ONNX_VERSION)
# The MatrixOne CI builder image ships these pinned artifacts. Keep this a
# versioned directory so a base-image update cannot accidentally satisfy a
# different ONNX Runtime version. A local build simply falls back to DOWNLOAD.
ONNX_PREBUILT_DIR ?= /opt/matrixone/onnxruntime/$(ONNX_VERSION)
ONNX_SUPPORTED=
ifeq ($(UNAME_S)_$(UNAME_M),darwin_arm64)
  ONNX_SUPPORTED=1
  ONNX_LIB=onnxruntime_arm64.dylib
  ONNX_SRC=osx_arm64/lib/libonnxruntime.$(ONNX_VERSION).dylib
  ONNX_SHA256=30afadcfc3c704f7671f8430d6252956651c1972373901d2be629da2e6a4d8ee
else ifeq ($(UNAME_S)_$(UNAME_M),darwin_aarch64)
  ONNX_SUPPORTED=1
  ONNX_LIB=onnxruntime_arm64.dylib
  ONNX_SRC=osx_arm64/lib/libonnxruntime.$(ONNX_VERSION).dylib
  ONNX_SHA256=30afadcfc3c704f7671f8430d6252956651c1972373901d2be629da2e6a4d8ee
else ifeq ($(UNAME_S)_$(UNAME_M),linux_x86_64)
  ONNX_SUPPORTED=1
  ONNX_LIB=onnxruntime.so
  ONNX_SRC=linux_x64/lib/libonnxruntime.so.$(ONNX_VERSION)
  ONNX_SHA256=5bd5bedf736fc501692435d0ec4f6e8b2bdf48cd30af8e6d00d61b3ddc9a7ab8
else ifeq ($(UNAME_S)_$(UNAME_M),linux_aarch64)
  ONNX_SUPPORTED=1
  ONNX_LIB=onnxruntime_arm64.so
  ONNX_SRC=linux_aarch64/lib/libonnxruntime.so.$(ONNX_VERSION)
  ONNX_SHA256=115ecb838e703d390262b8b4d07d5248e6693c67658d4c98c48f94905ab27af4
else ifeq ($(UNAME_S)_$(UNAME_M),linux_arm64)
  ONNX_SUPPORTED=1
  ONNX_LIB=onnxruntime_arm64.so
  ONNX_SRC=linux_aarch64/lib/libonnxruntime.so.$(ONNX_VERSION)
  ONNX_SHA256=115ecb838e703d390262b8b4d07d5248e6693c67658d4c98c48f94905ab27af4
endif

all: init usearch xxhash jemalloc pbitmap onnxruntime tinycc

# Everything below waits on init, so a missing tool is reported here, before any
# parallel job starts and buries the error in its output. Only the tools of the
# requested libraries that Make is going to build are required: an install/
# restored from a cache or another worktree needs none of them.
# A downloaded file that is there but outdated is left to the download script,
# which verifies it and names the missing curl itself.
# The compilers that can build usearch: CMake looks for one itself unless CC or
# CXX is set. A quoted command is not checked.
command=$(if $(findstring ",$(1))$(findstring ',$(1))$(findstring \,$(1)),,$(firstword $(1)))
CC_CANDIDATES=$(if $(filter default undefined,$(origin CC)),cc gcc clang,$(call command,$(CC)))
CXX_CANDIDATES=$(if $(filter default undefined,$(origin CXX)),c++ g++ clang++,$(call command,$(CXX)))
# The prerequisites that make Make rebuild a library, for its rule and the check.
USEARCH_DEPS=install/include/fp16.h install/include/stringzilla/stringzilla.h
PBITMAP_DEPS=$(PBITMAP_TAR)
TINYCC_DEPS=$(TINYCC_TAR) tinycc-xcall.patch
# $(call requested,names): not empty if this run was asked for one of the names.
requested=$(filter all check-tools $(1),$(or $(MAKECMDGOALS),all))
check-tools:
	@missing=; brew=; apt=; \
	have() { for c in "$$@"; do command -v "$$c" >/dev/null 2>&1 && return 0; done; return 1; }; \
	add() { \
		case " $$missing " in *" $$1 "*) return 0 ;; esac; \
		missing="$${missing:+$$missing }$$1"; brew="$$brew$${2:+ $$2}"; \
		case " $$apt " in *" $$3 "*) ;; *) apt="$$apt $$3" ;; esac; \
	}; \
	need() { have "$$1" || add "$$1" "$${2-$$1}" "$${3-$$1}"; }; \
	need_compiler() { [ $$# -eq 0 ] || have "$$@" || add "$$1" "" build-essential; }; \
	builds() { \
		[ -n "$$1" ] || return 1; \
		lib=$$2; shift 2; [ -e "$$lib" ] || return 0; \
		for dep in "$$@"; do [ -e "$$dep" ] && [ ! "$$dep" -nt "$$lib" ] || return 0; done; \
		return 1; \
	}; \
	if builds "$(call requested,usearch install/include/usearch.h)" install/include/usearch.h $(USEARCH_DEPS); then \
		need cmake; need_compiler $(CC_CANDIDATES); need_compiler $(CXX_CANDIDATES); \
	fi; \
	if builds "$(call requested,jemalloc install/lib/libjemalloc.a)" install/lib/libjemalloc.a; then \
		case "$$(tar --version 2>/dev/null)" in bsdtar*) ;; *) need bzip2 ;; esac; \
		need shasum perl perl; need_compiler $(call command,$(CC)); \
	fi; \
	if builds "$(call requested,tinycc install/lib/$(TINYCC_LIB))" install/lib/$(TINYCC_LIB) $(TINYCC_DEPS); then need patch; need shasum perl perl; need_compiler $(call command,$(CC)); fi; \
	if builds "$(call requested,pbitmap install/lib/libpbitmap.a)" install/lib/libpbitmap.a $(PBITMAP_DEPS); then need_compiler $(call command,$(CC)); fi; \
	if [ -n "$(call requested,onnxruntime)" ] && [ ! -f "install/lib/$(ONNX_LIB)" ] && [ ! -f "$(ONNX_PREBUILT_DIR)/$(ONNX_LIB)" ]; then \
		need "$${MO_DOWNLOAD_CURL_BIN:-curl}" curl curl; \
	fi; \
	[ -n "$$missing" ] || exit 0; \
	{ \
		echo "missing build tools: $$missing"; \
		if [ "$(UNAME_S)" = darwin ]; then \
			[ -z "$$brew" ] || echo "  install with: brew install$$brew"; \
			case "$$apt " in *" build-essential "*) echo "  install the compiler with: xcode-select --install" ;; esac; \
		else \
			echo "  on Debian/Ubuntu, install with: sudo apt install$$apt"; \
		fi; \
		echo '  see "Prerequisites" in BUILD.md'; \
	} >&2; \
	exit 1

init: check-tools
	mkdir -p install
	mkdir -p install/include install/lib

usearch: install/include/usearch.h

stringzilla: install/include/stringzilla/stringzilla.h

fp16: install/include/fp16.h

xxhash: install/include/xxhash.h

install/include/xxhash.h: | init
	mkdir -p $(XXHASH_TMP)
	tar zxf $(XXHASH_TAR) -C $(XXHASH_TMP) --strip-components=1
	cp $(XXHASH_TMP)/xxhash.h install/include
	rm -rf $(XXHASH_TMP)

install/include/fp16.h: | init
	rm -rf $(FP16_DIR)
	mkdir -p $(FP16_DIR)
	tar zxf $(FP16_TAR) -C $(FP16_DIR) --strip-components=1
	cp -r $(FP16_DIR)/include/* install/include

install/include/stringzilla/stringzilla.h: | init
	rm -rf $(STRINGZILLA_DIR)
	mkdir -p $(STRINGZILLA_DIR)
	tar zxf $(STRINGZILLA_TAR) -C $(STRINGZILLA_DIR) --strip-components=1
	cp -r $(STRINGZILLA_DIR)/include/* install/include

USEARCH_CMAKE_FLAG := -DUSEARCH_BUILD_BENCH_CPP=OFF -DUSEARCH_BUILD_TEST_C=OFF -DUSEARCH_BUILD_TEST_CPP=OFF -DUSEARCH_BUILD_LIB_C=ON -DCMAKE_CXX_FLAGS=-I$(PWD)/install/include -DCMAKE_POLICY_VERSION_MINIMUM=3.5
AVX512FP16 :=

ifeq ($(UNAME_S),linux)
	USEARCH_CMAKE_FLAG += -DUSEARCH_USE_OPENMP=1
endif

install/include/usearch.h: $(USEARCH_DEPS) | init
	rm -rf $(USEARCH_DIR)
	mkdir -p $(USEARCH_DIR)
	tar zxf $(USEARCH_TAR) -C $(USEARCH_DIR) --strip-components=1
	mkdir -p $(USEARCH_DIR)/fp16 $(USEARCH_DIR)/stringzilla
	cp -r $(FP16_DIR)/* $(USEARCH_DIR)/fp16
	cp -r $(STRINGZILLA_DIR)/* $(USEARCH_DIR)/stringzilla
# usearch compiles with -march=native, which tunes the artifact to the build
# host's CPU. On a release/CI builder that is not the deployment target this
# bakes in instructions the target may not implement. x86 is pinned to a haswell
# baseline; arm64 must likewise drop to the portable armv8-a baseline -- without
# this an arm64 image built on an SVE-capable host (modern Graviton/Ampere/
# Neoverse) emits SVE into libusearch_c and SIGILLs on any arm64 CPU without SVE,
# e.g. Apple Silicon under Docker (#30413). SVE on genuinely-SVE hardware belongs
# behind runtime dispatch, never a static -march.
	@if $(CC) -march=haswell -E - < /dev/null > /dev/null 2>&1; then \
		sed -i -e "s/march=native/march=haswell/g" $(USEARCH_DIR)/CMakeLists.txt; \
	elif $(CC) -march=armv8-a -E - < /dev/null > /dev/null 2>&1; then \
		sed -i -e "s/march=native/march=armv8-a/g" $(USEARCH_DIR)/CMakeLists.txt; \
	fi
	(cd $(USEARCH_DIR) && cmake -B build $(USEARCH_CMAKE_FLAG) && cmake --build build --config Release)
ifeq ($(UNAME_S),darwin)
	cp $(USEARCH_DIR)/build/*.dylib install/lib
endif
ifeq ($(UNAME_S),linux)
	cp $(USEARCH_DIR)/build/*.so install/lib
endif
	cp $(USEARCH_DIR)/build/libusearch_static_c.a install/lib/libusearch_c.a
	cp $(USEARCH_DIR)/c/usearch.h install/include
	rm -rf $(FP16_DIR)
	rm -rf $(STRINGZILLA_DIR)
	rm -rf $(USEARCH_DIR)

# pbitmap (github.com/cpegeric/pbitmap, release v1.0.3) is the paged bitmap of
# the exact integer membership, built by its own Makefile: -fPIC (the XCall SDK and
# libmocuvs link it into shared libraries), -march=haswell on x86_64 and
# -march=armv8-a on arm64.
pbitmap: install/lib/libpbitmap.a

install/lib/libpbitmap.a: $(PBITMAP_DEPS) | init
	rm -rf $(PBITMAP_DIR)
	mkdir -p $(PBITMAP_DIR)
	tar xzf $(PBITMAP_TAR) -C $(PBITMAP_DIR) --strip-components=1
	$(MAKE) -C $(PBITMAP_DIR) lib CC="$(CC)"
	cp $(PBITMAP_DIR)/build/libpbitmap.a install/lib/libpbitmap.a
	cp $(PBITMAP_DIR)/include/pbitmap.h install/include/pbitmap.h
	rm -rf $(PBITMAP_DIR)

jemalloc: install/lib/libjemalloc.a

# jemalloc is statically linked into mo-service and all public symbols are
# prefixed with mo_je_. This keeps Memory Cache's allocator independent from
# libc malloc and the C/C++ dependencies already linked into MatrixOne.
install/lib/libjemalloc.a: | init
	@actual="$$(shasum -a 256 $(JEMALLOC_TAR) | awk '{print $$1}')"; \
	if [ "$$actual" != "$(JEMALLOC_SHA256)" ]; then \
		echo "jemalloc tarball checksum mismatch: $$actual" >&2; \
		exit 1; \
	fi
	rm -rf $(JEMALLOC_DIR)
	mkdir -p $(JEMALLOC_DIR)
	tar xjf $(JEMALLOC_TAR) -C $(JEMALLOC_DIR) --strip-components=1
	(cd $(JEMALLOC_DIR) && CC="$(CC)" CFLAGS="$(CFLAGS) -fPIC" ./configure $(JEMALLOC_CONFIGURE_FLAGS))
	$(MAKE) -C $(JEMALLOC_DIR) build_lib
	cp $(JEMALLOC_DIR)/lib/libjemalloc.a install/lib/libjemalloc.a
	cp $(JEMALLOC_DIR)/include/jemalloc/jemalloc.h install/include/jemalloc.h
	rm -rf $(JEMALLOC_DIR)

ifeq ($(UNAME_S),darwin)
TINYCC_LIB=libtcc.dylib
else
TINYCC_LIB=libtcc.so
endif
tinycc: install/lib/$(TINYCC_LIB)

install/lib/$(TINYCC_LIB): $(TINYCC_DEPS) | init
	@actual="$$(shasum -a 256 $(TINYCC_TAR) | awk '{print $$1}')"; \
	if [ "$$actual" != "$(TINYCC_SHA256)" ]; then \
		echo "tinycc tarball checksum mismatch: $$actual" >&2; \
		exit 1; \
	fi
	rm -rf $(TINYCC_DIR)
	mkdir -p $(TINYCC_DIR)
	tar xzf $(TINYCC_TAR) -C $(TINYCC_DIR) --strip-components=1
	# a C function sees only its include paths and adds no library
	patch -d $(TINYCC_DIR) -p1 < tinycc-xcall.patch
	(cd $(TINYCC_DIR) && ./configure --cc="$(CC)" --disable-static --config-bcheck=no --config-backtrace=no)
	$(MAKE) -C $(TINYCC_DIR) $(TINYCC_LIB)
	cp $(TINYCC_DIR)/$(TINYCC_LIB) install/lib/$(TINYCC_LIB)
	rm -rf $(TINYCC_DIR)

# Download the prebuilt onnxruntime $(ONNX_VERSION) shared library (CPU) for the
# current platform, saved under the name our loader resolves:
#   linux amd64  -> onnxruntime.so
#   linux arm64  -> onnxruntime_arm64.so
#   macOS arm64  -> onnxruntime_arm64.dylib
ifeq ($(ONNX_SUPPORTED),1)
onnxruntime: | init
	MO_DOWNLOAD_PREBUILT_FILE="$(ONNX_PREBUILT_DIR)/$(ONNX_LIB)" \
		MO_DOWNLOAD_FALLBACK_URL="$(ONNX_FALLBACK_BASE_URL)/$(ONNX_SRC)" \
		$(DOWNLOAD) "$(ONNX_BASE_URL)/$(ONNX_SRC)" "$(ONNX_SHA256)" "install/lib/$(ONNX_LIB)"

.PHONY: onnxruntime-cache-path
onnxruntime-cache-path:
	@printf '%s\n' '$(ONNX_VERSION)/$(ONNX_LIB)'
else
onnxruntime:
	$(error unsupported ONNX Runtime platform: $(UNAME_S)/$(UNAME_M))
endif

test-download:
	$(PWD)/download_test

clean:
	rm -rf install $(USEARCH_DIR) $(STRINGZILLA_DIR) $(FP16_DIR) $(JEMALLOC_DIR) $(PBITMAP_DIR) $(TINYCC_DIR)

.PHONY: usearch stringzilla fp16 init check-tools jemalloc pbitmap onnxruntime tinycc test-download
