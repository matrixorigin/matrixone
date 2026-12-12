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

#
# Examples
#
# By default, make builds the mo-service
#
# make
#
# To re-build MO -
#
#	make clean
#	make build
#
# To re-build MO in debug mode also with race detector enabled -
#
# make clean
# make debug
#
# To run static checks -
#
# make install-static-check-tools
# make static-check
#
# To stage protobuf imports without changing Go package resolution -
#
# make proto-vendor
#
# To compile mo-service with GPU support, use the frozen Pixi profile described
# in optools/gpu/README.md. CPU-only builds do not require Pixi.

# Go toolchain (override with `make GO=/path/to/go ...`); defaults to `go`.
# Requires Go 1.27+ for the arch-specific SIMD kernels (built by default on x86_64 and arm64).
ifeq ($(GO),)
	GO=go
endif

# where am I
ROOT_DIR := $(shell dirname $(realpath $(lastword $(MAKEFILE_LIST))))
BIN_NAME := mo-service
# MatrixOne is a single-module repository. Official Make targets must not
# inherit a parent or user-selected go.work that can replace dependencies.
override GOWORK := off
export GOWORK
UNAME_S := $(shell uname -s | tr A-Z a-z)
UNAME_M := $(shell uname -m)
GOPATH := $(shell go env GOPATH)
GO_VERSION=$(shell go version)
BRANCH_NAME=$(shell git rev-parse --abbrev-ref HEAD)
LAST_COMMIT_ID=$(shell git rev-parse --short HEAD)
BUILD_TIME=$(shell date +%s)
MO_VERSION=$(shell git symbolic-ref -q --short HEAD || git describe --tags --exact-match)
# Resolve packages from the checksummed module graph. Generated vendor trees can
# omit non-Go assets such as C and C++ header-only dependencies.
GO_MODULE_MODE := -mod=readonly
GO_MODULE=$(shell go list $(GO_MODULE_MODE) -m)
PROTO_VENDOR_DIR := $(ROOT_DIR)/.proto-vendor

# check the MUSL_TARGET from https://musl.cc
# make MUSL_TARGET=aarch64-linux musl to cross make the aarch64 linux executable
ifeq ($(MUSL_TARGET),)
	MUSL_TARGET=$(UNAME_M)-$(UNAME_S)
	#MUSL_TARGET=x86_64-linux
endif
MUSL_NAME=$(MUSL_TARGET)-musl-cross
MUSL_DIR=$(ROOT_DIR)/$(MUSL_NAME)
MUSL_TAR=$(MUSL_NAME).tgz
MUSL_CC=$(MUSL_DIR)/bin/$(MUSL_TARGET)-musl-gcc
MUSL_CXX=$(MUSL_DIR)/bin/$(MUSL_TARGET)-musl-g++

# cross compilation has been disabled for now
ifneq ($(GOARCH)$(TARGET_ARCH)$(GOOS)$(TARGET_OS),)
$(error cross compilation has been disabled)
endif

###############################################################################
# default target
###############################################################################

all: build

###############################################################################
# help
###############################################################################

.PHONY: help
help:
	@echo "MatrixOne Makefile Commands"
	@echo "============================"
	@echo ""
	@echo "Build Commands:"
	@echo "  make build              - Build mo-service binary"
	@echo "  make build-typecheck    - Build with typecheck enabled (enables type checking)"
	@echo "  make build TYPECHECK=1  - Build with typecheck enabled (alternative)"
	@echo "  make debug              - Build with race detector and debug symbols"
	@echo "  make musl               - Build static binary with musl"
	@echo "  make mo-tool            - Build mo-tool utility"
	@echo "  make clean              - Clean build artifacts"
	@echo ""
	@echo "Testing:"
	@echo "  make ut                 - Run unit tests"
	@echo "  make ci                 - Run CI tests (BVT + optional UT)"
	@echo "  make compose            - Run docker compose BVT tests"
	@echo "  make test-iceberg-e2e-local - Run local Nessie/MinIO/MO Iceberg E2E smoke"
	@echo "  make test-iceberg-local - Run legacy local Iceberg CI gates"
	@echo "  make test-iceberg-nightly - Run enabled Iceberg external nightly gates"
	@echo "  make test-iceberg-golden-real - Run real-file Iceberg golden cross-engine scenarios"
	@echo "  make test-iceberg-external-templates - Validate external Iceberg scenario templates"
	@echo "  make test-iceberg-readiness - Generate external Iceberg test readiness report"
	@echo "  make test-iceberg-external-coverage - Verify external reports cover expected ICE-TEST ids"
	@echo ""
	@echo "Local Development with MinIO:"
	@echo "  make dev-up-minio-local     - Start MinIO service (local storage)"
	@echo "  make dev-down-minio-local   - Stop MinIO service"
	@echo "  make dev-restart-minio-local - Restart MinIO service"
	@echo "  make dev-status-minio-local - Show MinIO service status"
	@echo "  make dev-logs-minio-local   - Show MinIO logs"
	@echo "  make dev-clean-minio-local  - Clean MinIO data"
	@echo "  make dev-up-iceberg-tier-a  - Start MinIO + Nessie for Iceberg Tier A tests"
	@echo "  make dev-up-iceberg-tier-a-brew - Start Iceberg Tier A services via local brew binaries"
	@echo "  make dev-down-iceberg-tier-a-brew - Stop local brew Iceberg Tier A services"
	@echo "  make dev-status-iceberg-tier-a-brew - Show local brew Iceberg Tier A service status"
	@echo "  make dev-seed-iceberg-tier-a - Seed deterministic Iceberg Tier A tables"
	@echo "  make dev-test-iceberg-tier-a - Run Iceberg Tier A integration tests"
	@echo "  make dev-seed-iceberg-tier-b-nyc-tlc - Seed NYC TLC public dataset into local Iceberg"
	@echo "  make dev-test-iceberg-tier-b-nyc-tlc - Run NYC TLC Tier B public dataset checks"
	@echo "  make launch-minio           - Build and start MO with MinIO storage"
	@echo "  make launch-minio-debug     - Build (debug) and start MO with MinIO"
	@echo ""
	@echo "Development Environment (Local Multi-CN Cluster):"
	@echo "  make dev-help           - Show all dev-* commands (full list)"
	@echo "  make dev-build          - Build docker image (smart cache - rebuilds when code changes)"
	@echo "  make dev-build-force    - Build docker image (forces complete rebuild, no cache)"
	@echo "  make dev-up             - Start multi-CN cluster (default: local image)"
	@echo "  make dev-up-latest      - Start with official latest image"
	@echo "  make dev-up-test        - Start with test directory mounted"
	@echo "  make dev-up-grafana-local - Start Grafana dashboard (port 3001)"
	@echo "  make dev-down           - Stop cluster"
	@echo "  make dev-restart        - Restart all services"
	@echo "  make dev-restart-cn1    - Restart CN1 only (also: cn2, proxy, tn, log)"
	@echo "  make dev-edit-cn1       - Edit CN1 config interactively (also: cn2, proxy, tn, log, common)"
	@echo "  make dev-logs           - View all logs"
	@echo "  make dev-mysql          - Connect to database via proxy"
	@echo "  make dev-clean          - Stop and remove all data"
	@echo ""
	@echo "Code Quality:"
	@echo "  make fmt                - Format Go code"
	@echo "  make static-check       - Run static analysis"
	@echo ""
	@echo "Other:"
	@echo "  make config             - Verify the read-only production/test package graph"
	@echo "  make mod-tidy           - Synchronize go.mod and go.sum"
	@echo "  make proto-vendor       - Stage protobuf imports for code generation"
	@echo "  make vendor-build       - Alias for proto-vendor"
	@echo "  make pb                 - Generate protobuf files"
	@echo ""
	@echo "For more details:"
	@echo "  make dev-help           - Development environment commands"
	@echo "  See README.md and BUILD.md for full documentation"

###############################################################################
# stage protobuf imports outside the module's vendor directory
###############################################################################

.PHONY: proto-vendor vendor-build
proto-vendor: config
	$(info [Stage protobuf imports])
	rm -rf "$(PROTO_VENDOR_DIR)"
	@GOFLAGS="$(GOFLAGS) $(GO_MODULE_MODE)" GOPROXY="$(GOPROXY)" go mod vendor -o "$(PROTO_VENDOR_DIR)"

vendor-build: proto-vendor

###############################################################################
# code generation
###############################################################################

.PHONY: config
config:
	$(info [Verify Go package graph])
	@for i in 1 2 3; do \
		GOPROXY="$(GOPROXY)" go list $(GO_MODULE_MODE) -test ./... >/dev/null && exit 0; \
		echo "go package graph verification failed (attempt $$i/3), retrying..."; \
		sleep $$((i * 5)); \
	done; \
	echo "go package graph verification failed after 3 attempts"; \
	exit 1

.PHONY: mod-tidy
mod-tidy:
	$(info [Synchronize Go module metadata])
	@GOPROXY="$(GOPROXY)" go mod tidy

.PHONY: generate-pb
generate-pb: proto-vendor
	PROTO_VENDOR_DIR="$(PROTO_VENDOR_DIR)" "$(ROOT_DIR)/proto/gen.sh"

# Generate protobuf files
.PHONY: pb
pb: generate-pb
	@$(MAKE) fmt
	$(info all protos are generated)

###############################################################################
# build mo-service
###############################################################################

VERSION_INFO :=-X '$(GO_MODULE)/pkg/version.GoVersion=$(GO_VERSION)' -X '$(GO_MODULE)/pkg/version.BranchName=$(BRANCH_NAME)' -X '$(GO_MODULE)/pkg/version.CommitID=$(LAST_COMMIT_ID)' -X '$(GO_MODULE)/pkg/version.BuildTime=$(BUILD_TIME)' -X '$(GO_MODULE)/pkg/version.Version=$(MO_VERSION)'
THIRDPARTIES_INSTALL_DIR=$(ROOT_DIR)/thirdparties/install
CGO_DIR=$(ROOT_DIR)/cgo
# mo-service links libmo dynamically (-L$(CGO_DIR) -lmo picks the shared
# library over libmo.a), so libmo is a runtime dependency resolved through
# the binary's rpath -- $ORIGIN/lib on Linux, @executable_path/lib on macOS.
# cgo/ is not on that rpath, so libmo must be published into lib/ beside the
# thirdparty libraries or the built binary cannot start.
LIBMO_NAME := $(if $(filter darwin,$(UNAME_S)),libmo.dylib,libmo.so)
# The XCall SDK is not linked: mo-service loads lib/$(XCALL_SDK_NAME) with
# purego at startup (pkg/xcall). See docs/sql/xcall-sdk.md.
XCALL_SDK_NAME := $(if $(filter darwin,$(UNAME_S)),xcall_sdk.dylib,xcall_sdk.so)
JIEBA_DICT_SRC_DIR=$(ROOT_DIR)/pkg/monlp/tokenizer/dict
RACE_OPT :=
DEBUG_OPT :=
CGO_DEBUG_OPT :=
BUILD_TAGS :=
TAGS = $(if $(strip $(BUILD_TAGS)),-tags "$(strip $(BUILD_TAGS))")

# Native artifacts are reusable only when every semantic build input matches.
# Keep these dimensions independent so adding one feature cannot silently alias
# an existing artifact generation.
NATIVE_PROVENANCE_ACCELERATOR = $(if $(filter 1,$(MO_CL_CUDA)),gpu,cpu)
NATIVE_PROVENANCE_OPTIMIZATION = $(if $(filter debug,$(CGO_DEBUG_OPT)),debug,release)
NATIVE_PROVENANCE_SIMSIMD = $(if $(filter 1,$(MO_CL_SIMSIMD)),1,0)

# Env-var prefix for the build command. The arch-specific SIMD kernels in
# pkg/vectorindex/metric are compiled by default (ARCHSIMD=1) on both x86_64 and
# arm64; GOEXPERIMENT defaults to simd, which enables the goexperiment.simd build
# tag. On x86_64 GOAMD64 additionally defaults to v3 (Haswell baseline --
# AVX2/FMA/BMI, required by the Go simd experiment); arm64 needs no equivalent
# knob because NEON is ARMv8 baseline.
# Disable the SIMD kernels with:
#   make ARCHSIMD=0 build                       # plain build, no SIMD kernels
# Either default can still be overridden individually, e.g. `make GOAMD64=v4 build`.
#
# NOTE the kernels require Go 1.27+: simd/archsimd gained arm64 (NEON) types in
# 1.27, and the same release renamed the amd64 slice loaders, so the build tags
# on those files are `go1.27`, not `go1.26`.
GOEXPERIMENT_OPT ?=
ARCHSIMD_ARCH :=
ifeq ("$(UNAME_M)", "x86_64")
  ARCHSIMD_ARCH := amd64
endif
ifneq ($(filter arm64 aarch64,$(UNAME_M)),)
  ARCHSIMD_ARCH := arm64
endif

ifneq ($(ARCHSIMD_ARCH),)
  ARCHSIMD ?= 1
  ifeq ($(ARCHSIMD),1)
	ifeq ($(ARCHSIMD_ARCH),amd64)
	  # DECISION (owner: cpegeric): raising the default x86 baseline to v3 (Haswell:
	  # AVX2/FMA/BMI) is intentional. The narrow-vector (bf16/f16/int8/uint8) SIMD
	  # kernels in pkg/vectorindex/metric require it, and the Go simd experiment
	  # mandates a v3 baseline. Pre-Haswell CPUs must build with `make ARCHSIMD=0`.
	  GOAMD64 ?= v3
	endif
	GOEXPERIMENT_SIMD ?= simd
  endif
  ifneq ($(GOAMD64),)
	GOEXPERIMENT_OPT += GOAMD64=$(GOAMD64)
  endif
  ifneq ($(GOEXPERIMENT_SIMD),)
	GOEXPERIMENT_OPT += GOEXPERIMENT=$(GOEXPERIMENT_SIMD)
  endif
endif

# Keep unchanged amd64 hot loops at the same cache-line offset when other Go
# functions change size. Other architectures retain their existing alignment.
MO_GO_FUNCTION_ALIGNMENT_FLAG :=
ifeq ($(ARCHSIMD_ARCH),amd64)
  MO_GO_FUNCTION_ALIGNMENT_FLAG := -funcalign=64
endif

ifeq ($(MO_CL_CUDA),1)
	include $(ROOT_DIR)/cgo/gpu-toolchain.mk
	CUDA_CFLAGS := $(MO_GPU_CFLAGS)
	# -rpath-link resolves libmo.so's GPU dependencies (librmm, CUDA runtime) at
	# link time when a package's #cgo LDFLAGS places -lmo before these flags.
	CUDA_LDFLAGS := $(MO_GPU_LDFLAGS) $(foreach d,$(subst :, ,$(MO_GPU_RUNTIME_PATH)),-Wl,-rpath-link,$(d))
	BUILD_TAGS += gpu
endif

ifeq ($(TYPECHECK),1)
	BUILD_TAGS += typecheck
endif

# Native allocator behind the MPool and CAllocator: libc malloc (default) or
# jemalloc (MO_MALLOC=jemalloc). Fixed at build time.
MO_MALLOC ?= libc
ifeq ($(MO_MALLOC),jemalloc)
	BUILD_TAGS += mo_jemalloc
else ifneq ($(MO_MALLOC),libc)
$(error MO_MALLOC must be libc or jemalloc)
endif

SIRIUS_SDK ?=
SIRIUS_BUILD_MODE ?= release
SIRIUS_MERGED_REF ?=
SIRIUS_PREPARED := $(ROOT_DIR)/.sirius-sdk
ifeq ($(MO_SIRIUS),1)
ifeq ($(filter linux/x86_64 linux/aarch64 linux/arm64,$(UNAME_S)/$(UNAME_M)),)
$(error MO_SIRIUS=1 requires Linux amd64 or arm64)
endif
ifeq ($(strip $(SIRIUS_SDK)),)
$(error MO_SIRIUS=1 requires a generated SIRIUS_SDK directory)
endif
ifneq ($(PIXI_ENVIRONMENT_NAME),mo)
$(error MO_SIRIUS=1 requires pixi run --frozen -e mo)
endif
ifeq ($(strip $(PIXI_PROJECT_ROOT)),)
$(error MO_SIRIUS=1 requires an activated Sirius Pixi project)
endif
ifeq ($(strip $(CONDA_PREFIX)),)
$(error MO_SIRIUS=1 requires an activated Sirius Pixi prefix)
endif
ifneq ($(realpath $(CONDA_PREFIX)),$(realpath $(PIXI_PROJECT_ROOT)/.pixi/envs/mo))
$(error MO_SIRIUS=1 requires the Sirius mo Pixi prefix)
endif
	BUILD_TAGS += sirius
	# Go's cache does not track external headers/archives behind an unchanged
	# include path or response file. Bind CGo compilation to the verified SDK.
	SIRIUS_SDK_FINGERPRINT := $(shell python3 -c 'import hashlib; print(hashlib.sha256(open("$(SIRIUS_SDK)/link.json", "rb").read()).hexdigest())')
	SIRIUS_CFLAGS := -I$(abspath $(SIRIUS_SDK)) -DSIRIUS_SDK_BUILD_$(SIRIUS_SDK_FINGERPRINT)=1
	SIRIUS_LDFLAGS := @$(SIRIUS_PREPARED)/link.rsp
	SIRIUS_CC := $(shell python3 -c 'import json; print(json.load(open("$(SIRIUS_SDK)/link.json"))["c_compiler"])')
	SIRIUS_CXX := $(shell python3 -c 'import json; print(json.load(open("$(SIRIUS_SDK)/link.json"))["compiler"])')
	SIRIUS_CGO_ENV := CC="$(SIRIUS_CC)" CXX="$(SIRIUS_CXX)"
	SIRIUS_EXTLD := -extld=$(SIRIUS_CXX)
endif

CGO_OPTS :=$(SIRIUS_CGO_ENV) CGO_CFLAGS="-I$(CGO_DIR) -I$(THIRDPARTIES_INSTALL_DIR)/include $(CUDA_CFLAGS) $(SIRIUS_CFLAGS)"
GOLDFLAGS=-ldflags="$(MO_GO_FUNCTION_ALIGNMENT_FLAG) $(SIRIUS_EXTLD) -extldflags '$(CUDA_LDFLAGS) -L$(CGO_DIR) -lmo -L$(THIRDPARTIES_INSTALL_DIR)/lib $(SIRIUS_LDFLAGS) -Wl,-rpath,\$${ORIGIN}/lib -fopenmp' $(VERSION_INFO)"

ifeq ("$(UNAME_S)","darwin")
GOLDFLAGS:=-ldflags="$(MO_GO_FUNCTION_ALIGNMENT_FLAG) -extldflags '-L$(CGO_DIR) -lmo -L$(THIRDPARTIES_INSTALL_DIR)/lib -Wl,-rpath,@executable_path/lib' $(VERSION_INFO)"
endif

# Keep all mo-service build variants on one compiler/feature contract. Targets
# may differ in how native dependencies are produced, never in the Go binary
# they emit.
MO_SERVICE_BUILD=$(GOEXPERIMENT_OPT) $(CGO_OPTS) $(GO) build $(GO_MODULE_MODE) $(TAGS) $(RACE_OPT) $(GOLDFLAGS) $(DEBUG_OPT) $(GOBUILD_OPT) -o $(BIN_NAME) ./cmd/mo-service

define SIRIUS_PREPARE
$(if $(filter 1,$(MO_SIRIUS)),python3 "$(ROOT_DIR)/optools/sirius_sdk.py" prepare --sdk "$(SIRIUS_SDK)" --mode "$(SIRIUS_BUILD_MODE)" --merged-ref "$(SIRIUS_MERGED_REF)" --mo-root "$(ROOT_DIR)" --output "$(SIRIUS_PREPARED)")
endef

.PHONY: sirius-sdk-prepare
sirius-sdk-prepare:
	$(SIRIUS_PREPARE)

define SIRIUS_PACKAGE
$(if $(filter 1,$(MO_SIRIUS)),python3 "$(ROOT_DIR)/optools/sirius_sdk.py" package --prepared "$(SIRIUS_PREPARED)" --binary "$(ROOT_DIR)/$(BIN_NAME)" --output "$(ROOT_DIR)/lib")
endef

ifeq ($(GOBUILD_OPT),)
	GOBUILD_OPT :=
endif

define BUILD_THIRDPARTIES
@$(MAKE) -C thirdparties $(if $(NATIVE_BUILD_JOBS),-j$(NATIVE_BUILD_JOBS))
@"$(ROOT_DIR)/cgo/mo-stage-native-libs" "$(THIRDPARTIES_INSTALL_DIR)/lib" "$(ROOT_DIR)/lib"
endef

.PHONY: cgo cgo-native-prepare-internal cgo-native-thirdparties-internal
cgo: cgo-native-thirdparties-internal
	@(cd cgo; ${MAKE} $(if $(NATIVE_BUILD_JOBS),-j$(NATIVE_BUILD_JOBS)) ${CGO_DEBUG_OPT})
	@"$(ROOT_DIR)/cgo/mo-stage-native-libs" --file \
		"$(CGO_DIR)/$(LIBMO_NAME)" "$(ROOT_DIR)/lib/$(LIBMO_NAME)"
	@"$(ROOT_DIR)/cgo/mo-stage-native-libs" --file \
		"$(CGO_DIR)/xcall/$(XCALL_SDK_NAME)" "$(ROOT_DIR)/lib/$(XCALL_SDK_NAME)"
ifeq ($(MO_CL_CUDA),1)
	@"$(ROOT_DIR)/cgo/mo-stage-native-libs" --file \
		"$(ROOT_DIR)/cgo/cuda/mocl_kernel64.fatbin" \
		"$(ROOT_DIR)/mocl_kernel64.fatbin"
endif
	@GO="$(GO)" ./cgo/mo-native-provenance record "$(ROOT_DIR)" \
		"$(NATIVE_PROVENANCE_ACCELERATOR)" "$(NATIVE_PROVENANCE_OPTIMIZATION)" \
		"$(NATIVE_PROVENANCE_SIMSIMD)"

cgo-native-thirdparties-internal: cgo-native-prepare-internal
	$(BUILD_THIRDPARTIES)

# Keep preparation nonrecursive so Make itself skips it under -n, -t, and -q.
# Clean sub-makes use this alias; pipe-based jobservers run those cleans serially.
NATIVE_PREPARE_CLEAN_MAKE = $(MAKE)
cgo-native-prepare-internal:
	@set -eu; \
		action=$$(GO="$(GO)" ./cgo/mo-native-provenance prepare \
			"$(ROOT_DIR)" "$(NATIVE_PROVENANCE_ACCELERATOR)" \
			"$(NATIVE_PROVENANCE_OPTIMIZATION)" "$(NATIVE_PROVENANCE_SIMSIMD)"); \
		case "$$action" in \
			local|reuse) ;; \
			rebuild-cgo) \
				echo "native provenance: cleaning CGo outputs before rebuilding $(NATIVE_PROVENANCE_ACCELERATOR)/$(NATIVE_PROVENANCE_OPTIMIZATION)"; \
				$(NATIVE_PREPARE_CLEAN_MAKE) -C cgo clean; \
				rm -f "$(ROOT_DIR)/mocl_kernel64.fatbin" ;; \
			rebuild-all) \
				echo "native provenance: cleaning thirdparty and CGo outputs before rebuilding $(NATIVE_PROVENANCE_ACCELERATOR)/$(NATIVE_PROVENANCE_OPTIMIZATION), simsimd=$(NATIVE_PROVENANCE_SIMSIMD)"; \
				$(NATIVE_PREPARE_CLEAN_MAKE) -C cgo clean; \
				rm -f "$(ROOT_DIR)/mocl_kernel64.fatbin"; \
				$(NATIVE_PREPARE_CLEAN_MAKE) -C thirdparties clean ;; \
			*) echo "invalid native rebuild action: $$action" >&2; exit 1 ;; \
		esac; \
		GO="$(GO)" ./cgo/mo-native-provenance begin \
			"$(ROOT_DIR)" "$(NATIVE_PROVENANCE_ACCELERATOR)" \
			"$(NATIVE_PROVENANCE_OPTIMIZATION)" "$(NATIVE_PROVENANCE_SIMSIMD)"

.PHONY: thirdparties

# GNU/BSD make deduplicate a shared target, but not two different targets that
# expand the same recipe. When users explicitly request `thirdparties` beside a
# native consumer, make the public goal wait for that consumer instead of
# becoming a second thirdparty owner.
NATIVE_RELEASE_OWNER_GOALS := all cgo build build-typecheck mo-tool ut \
	dev-create-dashboard dev-list-dashboard dev-delete-dashboard launch-minio
NATIVE_DEBUG_OWNER_GOALS := debug launch-minio-debug
NATIVE_REQUESTED_RELEASE_OWNER := $(firstword $(filter $(NATIVE_RELEASE_OWNER_GOALS),$(MAKECMDGOALS)))
NATIVE_REQUESTED_DEBUG_OWNER := $(firstword $(filter $(NATIVE_DEBUG_OWNER_GOALS),$(MAKECMDGOALS)))

ifneq ($(NATIVE_REQUESTED_RELEASE_OWNER),)
ifneq ($(NATIVE_REQUESTED_DEBUG_OWNER),)
$(error release and debug native build goals cannot share one invocation)
endif
endif

ifneq ($(filter thirdparties,$(MAKECMDGOALS)),)
ifneq ($(NATIVE_REQUESTED_DEBUG_OWNER),)
thirdparties: $(NATIVE_REQUESTED_DEBUG_OWNER)
else ifneq ($(NATIVE_REQUESTED_RELEASE_OWNER),)
thirdparties: $(NATIVE_REQUESTED_RELEASE_OWNER)
else
thirdparties:
	$(BUILD_THIRDPARTIES)
endif
else
thirdparties:
	$(BUILD_THIRDPARTIES)
endif

# Stage the jieba dictionary next to the binary, the same way thirdparties/lib
# is staged. jiebaDictPaths() in pkg/monlp/tokenizer/jieba_dict.go searches
# <executable-dir>/dict at runtime, so a packaged tarball/RPM can ship the
# binary + dict/ + lib/ as a self-contained tree without requiring
# MO_JIEBA_DICT_DIR to be set.
.PHONY: jieba-dict
jieba-dict:
	$(info [Stage jieba dict])
	rm -rf $(ROOT_DIR)/dict
	cp -r $(JIEBA_DICT_SRC_DIR) $(ROOT_DIR)/dict

# build mo-service binary
.PHONY: build
build: config cgo jieba-dict
	$(SIRIUS_PREPARE)
	$(info [Build binary])
	$(MO_SERVICE_BUILD)
	$(SIRIUS_PACKAGE)

# Build with native libraries supplied by a prebuilt stage or image. This target
# is for CI image builds: unlike build, it must not rebuild cgo or thirdparties
# after the source tree has been copied into the builder.
.PHONY: build-with-prebuilt-native
build-with-prebuilt-native: config jieba-dict
	@test -f "$(CGO_DIR)/libmo.so" || test -f "$(CGO_DIR)/libmo.dylib"
	@test -f "$(CGO_DIR)/xcall/xcall_sdk.so" || test -f "$(CGO_DIR)/xcall/xcall_sdk.dylib"
	@test -f "$(THIRDPARTIES_INSTALL_DIR)/lib/libusearch_c.so" || test -f "$(THIRDPARTIES_INSTALL_DIR)/lib/libusearch_c.dylib"
	@"$(ROOT_DIR)/cgo/mo-stage-native-libs" "$(THIRDPARTIES_INSTALL_DIR)/lib" "$(ROOT_DIR)/lib"
	@"$(ROOT_DIR)/cgo/mo-stage-native-libs" --file \
		"$(CGO_DIR)/$(LIBMO_NAME)" "$(ROOT_DIR)/lib/$(LIBMO_NAME)"
	@"$(ROOT_DIR)/cgo/mo-stage-native-libs" --file \
		"$(CGO_DIR)/xcall/$(XCALL_SDK_NAME)" "$(ROOT_DIR)/lib/$(XCALL_SDK_NAME)"
ifeq ($(MO_CL_CUDA),1)
	@"$(ROOT_DIR)/cgo/mo-stage-native-libs" --file \
		"$(ROOT_DIR)/cgo/cuda/mocl_kernel64.fatbin" \
		"$(ROOT_DIR)/mocl_kernel64.fatbin"
endif
	$(SIRIUS_PREPARE)
	$(info [Build binary with prebuilt native libraries])
	$(MO_SERVICE_BUILD)
	$(SIRIUS_PACKAGE)

# https://wiki.musl-libc.org/getting-started.html
# https://musl.cc/
.PHONY: musl-install
musl-install:
ifeq ("$(UNAME_S)","linux")
 ifeq ("$(wildcard $(MUSL_CC))","")
	@rm -rf /tmp/$(MUSL_TAR)
	@echo "https://musl.cc/${MUSL_TAR}"
	@curl -SfL "https://musl.cc/$(MUSL_TAR)" -o /tmp/$(MUSL_TAR)
	@tar -zxf /tmp/$(MUSL_TAR) -C $(ROOT_DIR)
 endif
endif

.PHONY: musl-cgo
musl-cgo: musl-install
	@(cd $(ROOT_DIR)/cgo; CC=$(MUSL_CC) ${MAKE} ${CGO_DEBUG_OPT})


musl-thirdparties: musl-install
	@(cd $(ROOT_DIR)/thirdparties; MUSL=ON CC=$(MUSL_CC) CXX=$(MUSL_CXX) ${MAKE} ${CGO_DEBUG_OPT})
	
.PHONY: musl
musl: override CGO_OPTS += CC=$(MUSL_CC)
musl: override GOLDFLAGS:=-ldflags="$(MO_GO_FUNCTION_ALIGNMENT_FLAG) --linkmode 'external' --extldflags '-static -L$(THIRDPARTIES_INSTALL_DIR)/lib -lstdc++ -Wl,-rpath,\$${ORIGIN}/lib' $(VERSION_INFO)"
musl: override TAGS := -tags musl
musl: musl-install musl-cgo config musl-thirdparties jieba-dict
musl:
	$(info [Build binary(musl)])
	$(GOEXPERIMENT_OPT) $(CGO_OPTS) $(GO) build $(GO_MODULE_MODE) $(TAGS) $(RACE_OPT) $(GOLDFLAGS) $(DEBUG_OPT) $(GOBUILD_OPT) -o $(BIN_NAME) ./cmd/mo-service

# build mo-tool
.PHONY: mo-tool
mo-tool: config cgo
	$(info [Build mo-tool tool])
	$(GOEXPERIMENT_OPT) $(CGO_OPTS) $(GO) build $(GO_MODULE_MODE) $(GOLDFLAGS) -o mo-tool ./cmd/mo-tool

# Build the jstfu datastream gRPC server (xtool/jstfu/target/jstfu.jar), the
# reference server for ENGINE = DATASTREAM external tables.  Requires only a
# JDK: the build uses the committed Maven wrapper (xtool/jstfu/mvnw), which
# bootstraps its own Maven, so a missing system `mvn` does NOT silently skip
# the build.  Override with MVN=/path/to/mvn to use a preinstalled Maven.  The
# jar targets Java 8 bytecode so it runs on the BVT tester image's JDK 8.
MVN ?= ./mvnw
JSTFU_MVN_FLAGS ?= -B --no-transfer-progress -Dmaven.wagon.http.retryHandler.count=3
.PHONY: jstfu
jstfu:
	$(info [Build jstfu datastream server])
	@cd xtool/jstfu && $(MVN) $(JSTFU_MVN_FLAGS) -DskipTests package
	@echo "built xtool/jstfu/target/jstfu.jar"

.PHONY: jstfu-test
jstfu-test:
	$(info [Test and build jstfu datastream server])
	@cd xtool/jstfu && $(MVN) $(JSTFU_MVN_FLAGS) verify
	@test -s xtool/jstfu/target/jstfu.jar
	@echo "tested and built xtool/jstfu/target/jstfu.jar"

# The S0 Connector/J pool regression deliberately builds its Java fixture and
# fails when MatrixOne is unavailable; it must never report green by skipping
# either prerequisite.
.PHONY: test-connectorj-pool-reset-e2e-local
test-connectorj-pool-reset-e2e-local:
	@bash ./optools/connectorj_pool_reset_ci.bash

# build mo-service binary for debugging with go's race detector enabled
# produced executable is 10x slower and consumes much more memory
.PHONY: debug
debug: override BUILD_NAME := debug-binary
debug: override RACE_OPT := -race
debug: override DEBUG_OPT := -gcflags=all="-N -l"
debug: override CGO_DEBUG_OPT := debug
debug: build

# build mo-service binary with typecheck enabled
# enables type checking for ToSliceNoTypeCheck and ToSliceNoTypeCheck2
.PHONY: build-typecheck
build-typecheck: override TYPECHECK := 1
build-typecheck: build

###############################################################################
# run unit tests
###############################################################################
# Excluding frontend test cases temporarily
# Argument SKIP_TEST to skip a specific go test
.PHONY: ut
UT_PREREQUISITES := cgo
# CI times config separately to monitor module-proxy health. Let that caller
# attest that the exact checkout already passed config instead of verifying the
# same package graph twice; direct developer invocations retain the prerequisite.
ifneq ($(UT_CONFIGURED),1)
UT_PREREQUISITES += config
endif
ut: $(UT_PREREQUISITES)
	$(info [Unit testing])
ifeq ($(UNAME_S),darwin)
	@cd optools && UT_NATIVE_PREPARED="$(NATIVE_PROVENANCE_ACCELERATOR):$(NATIVE_PROVENANCE_OPTIMIZATION):$(NATIVE_PROVENANCE_SIMSIMD)" ./run_ut.sh UT $(SKIP_TEST)
else
	# The race suite is internally partitioned into light/HNSW, exclusive issues,
	# embedded-cluster, heavy/engine, and plan stages. Keep the outer budget above
	# the per-package timeout so an expanded main branch cannot be killed while a
	# selected stage is still making progress. GNU timeout sends TERM first so
	# run_ut.sh can preserve its checkpoint and active-case diagnostics.
	@cd optools && UT_NATIVE_PREPARED="$(NATIVE_PROVENANCE_ACCELERATOR):$(NATIVE_PROVENANCE_OPTIMIZATION):$(NATIVE_PROVENANCE_SIMSIMD)" timeout --signal=TERM --kill-after=120s $(UT_HARD_TIMEOUT) ./run_ut.sh UT $(SKIP_TEST)
endif

###############################################################################
# bvt and unit test
###############################################################################
UT_PARALLEL ?= 1
# Compile/test task and heavy-link budgets are independent. The runner falls
# back to three tasks if kernel link admission is unavailable.
UT_LIGHT_PARALLEL ?= 8
UT_LINK_PARALLEL ?= 3
UT_SHARD ?= all
# Optional root-cost profile for deterministic batching. Missing files keep
# the existing round-robin layouts; unprofiled roots are distributed evenly.
UT_RACE_COST_PROFILE ?= $(ROOT_DIR)/optools/testdata/ut_race_cost_profile.tsv
# The outer lifecycle budget covers every sequential UT stage, not one package.
# A cold race run can spend over an hour in light/issues/embedded before the
# heavy/engine/plan stages start. Keep per-package UT_TIMEOUT unchanged and
# leave enough time after TERM for checkpoint flushing and artifact upload.
UT_HARD_TIMEOUT ?= 120m
# Emit one bounded progress heartbeat per interval while UT is running.
UT_HEARTBEAT_INTERVAL ?= 60
# Optional: build embedded race binaries with one compiler while the issues
# fixture runs, then execute those exact binaries through the bounded embedded
# pool. High-footprint packages remain exclusive; build or admission failures
# fall back before any prebuilt binary executes.
UT_PREBUILD_MIN_FREE_KB ?= 6291456
UT_EMBEDDED_HARD_TIMEOUT_SECONDS ?= 0
# Split issues roots under one shared package deadline.
# Shorter process lifetimes bound catalog and race-detector retention. The
# eight-batch pool gives each process two Go execution cores. Linux runners
# requesting at least eight tasks use four complete clusters; smaller budgets
# and unmeasured platforms retain two. One/four batches retain serial rollback.
UT_ISSUES_BATCHES ?= 8
UT_ISSUES_BATCH_PARALLEL ?= $(if $(filter 8,$(UT_ISSUES_BATCHES)),$(if $(and $(filter linux,$(UNAME_S)),$(filter-out 1 2 3 4 5 6 7,$(UT_PARALLEL))),4,2),1)
# The audited embedded batches use the same two-core child budget. Enable four
# processes only for measured Linux eight-task runs; preserve smaller rollbacks.
UT_EMBEDDED_PACKAGE_PARALLEL ?= $(if $(filter 8:2 8:3 8:4,$(UT_ISSUES_BATCHES):$(UT_ISSUES_BATCH_PARALLEL)),$(if $(and $(filter linux,$(UNAME_S)),$(filter-out 1 2 3 4 5 6 7,$(UT_PARALLEL))),4,2),1)
# Audited batching mode applies only to the non-prebuild path. Four-worker
# pkg/embed uses eight process generations; other audited packages use four.
UT_EMBEDDED_BATCHES ?= 4
# A compiler overlapping cluster processes increases the memory peak. The new
# issues default prepares embedded packages on demand instead. Preserve
# the prebuild policy for rollback modes; overlapping compilation remains an
# explicit opt-in for the bounded issues pool.
UT_PREBUILD_EMBEDDED ?= $(if $(filter 8:2 8:3 8:4,$(UT_ISSUES_BATCHES):$(UT_ISSUES_BATCH_PARALLEL)),0,1)
# Reuse released engine slots for plan while resource-heavy work finishes.
# The heavy process budget is unchanged; set 0 for a sequential A/B baseline.
UT_OVERLAP_PLAN ?= 1
# Two independent plan processes shorten the long planner tail within the
# existing heavy-wave budget. Limit the default to the measured Linux 8-task
# runner; other budgets, a one-slot heavy cap, and a single requested shard
# stay serial. An explicit PLAN_RACE_PARALLEL remains an override.
PLAN_RACE_PARALLEL ?= $(if $(filter 1,$(HEAVY_RACE_PARALLEL) $(PLAN_RACE_SHARDS)),1,$(if $(and $(filter linux,$(UNAME_S)),$(filter 8,$(UT_PARALLEL))),2,1))
# The table-dump plan cases marked independent may run three at a time inside
# each fresh plan race process. Keep 1 or 2 as explicit rollbacks for
# constrained or diagnostic runs.
PLAN_TEST_PARALLEL ?= 3
# Keep light/issues overlap opt-in: the measured treatment was slower than the
# serial baseline and left insufficient cgroup memory headroom. Re-enable only
# when a new schedule has same-runner timing and memory evidence.
UT_OVERLAP_LIGHT ?= 0
UT_OVERLAP_LIGHT_PARALLEL ?= 2
# Parent cancellation waits long enough for helper-owned child process groups
# to receive TERM and bounded KILL cleanup in sequence.
UT_HELPER_TERM_GRACE_TICKS ?= 60
export UT_EMBEDDED_BATCHES
export UT_SHARD UT_HARD_TIMEOUT UT_HEARTBEAT_INTERVAL UT_PREBUILD_EMBEDDED UT_PREBUILD_MIN_FREE_KB UT_EMBEDDED_HARD_TIMEOUT_SECONDS UT_ISSUES_BATCHES UT_ISSUES_BATCH_PARALLEL UT_EMBEDDED_PACKAGE_PARALLEL UT_OVERLAP_PLAN PLAN_RACE_PARALLEL PLAN_TEST_PARALLEL UT_OVERLAP_LIGHT UT_OVERLAP_LIGHT_PARALLEL UT_LIGHT_PARALLEL UT_LINK_PARALLEL UT_HELPER_TERM_GRACE_TICKS UT_RACE_COST_PROFILE
# Native compilation runs before Go tests, so it can use an explicit UT CPU
# budget without increasing peak race-test memory. With the default UT value,
# omit -j and preserve recursive make's jobserver contract: a plain make stays
# serial while a developer's `make -jN` remains parallel.
NATIVE_BUILD_JOBS ?= $(if $(filter-out 1,$(UT_PARALLEL)),$(UT_PARALLEL))
ifeq ($(strip $(NATIVE_BUILD_JOBS)),0)
$(error NATIVE_BUILD_JOBS and UT_PARALLEL must be positive)
endif
ENABLE_UT ?= "false"
# These are public mirrors, not policy gatekeepers. Fall through on transient
# errors as well as 404/410 responses so one unhealthy mirror cannot block CI.
GOPROXY ?= https://proxy.golang.com.cn|https://goproxy.cn|https://proxy.golang.org
export GOPROXY
LAUNCH ?= "launch"

.PHONY: ci
ci:
	@rm -rf $(ROOT_DIR)/tester-log
	@docker image prune -f
	@docker build -f optools/bvt_ut/Dockerfile . -t matrixorigin/matrixone:local-ci --build-arg GOPROXY="$(GOPROXY)"
	@docker run --name tester -it \
			-e LAUNCH=$(LAUNCH) \
			-e UT_PARALLEL=$(UT_PARALLEL) \
			-e ENABLE_UT=$(ENABLE_UT)\
 			--rm -v $(ROOT_DIR)/tester-log:/matrixone-test/tester-log matrixorigin/matrixone:local-ci

.PHONY: ci-clean
ci-clean:
	@docker rmi matrixorigin/matrixone:local-ci
	@docker image prune -f

.PHONY: test-iceberg-core
test-iceberg-core:
	@optools/iceberg_ci.bash core

.PHONY: test-iceberg-embedded
test-iceberg-embedded:
	@optools/iceberg_ci.bash embedded

.PHONY: test-iceberg-adapter
test-iceberg-adapter:
	@optools/iceberg_ci.bash adapter

.PHONY: test-iceberg-golden
test-iceberg-golden:
	@optools/iceberg_ci.bash golden

.PHONY: test-iceberg-golden-real
test-iceberg-golden-real:
	@optools/iceberg_ci.bash golden-real

.PHONY: test-iceberg-external-templates
test-iceberg-external-templates:
	@optools/iceberg_ci.bash external-templates

.PHONY: test-iceberg-coverage
test-iceberg-coverage:
	@optools/iceberg_ci.bash coverage

.PHONY: test-iceberg-preflight
test-iceberg-preflight:
	@optools/iceberg_ci.bash preflight

.PHONY: test-iceberg-artifact
test-iceberg-artifact:
	@optools/iceberg_ci.bash artifact

.PHONY: test-iceberg-external-coverage
test-iceberg-external-coverage:
	@optools/iceberg_ci.bash external-coverage

.PHONY: test-iceberg-dashboard
test-iceberg-dashboard:
	@optools/iceberg_ci.bash dashboard

.PHONY: test-iceberg-readiness
test-iceberg-readiness:
	@optools/iceberg_ci.bash readiness

.PHONY: test-iceberg-e2e-local
test-iceberg-e2e-local:
	@optools/iceberg_ci.bash e2e-local

.PHONY: test-mongodb-e2e-local
test-mongodb-e2e-local:
	@optools/mongodb_ci.bash e2e-local

.PHONY: test-mongodb-unit
test-mongodb-unit:
	@optools/mongodb_ci.bash unit

.PHONY: test-esql-tvf-e2e-local
test-esql-tvf-e2e-local:
	@optools/esql_ci.bash e2e-local

.PHONY: test-kafka-exttab-e2e-local
test-kafka-exttab-e2e-local:
	@optools/kafka_ci.bash e2e-local

.PHONY: test-iceberg-local
test-iceberg-local:
	@optools/iceberg_ci.bash local

.PHONY: test-iceberg-nightly
test-iceberg-nightly:
	@optools/iceberg_ci.bash nightly


###############################################################################
# docker compose bvt test
###############################################################################

COMPOSE_LAUNCH := "launch"

.PHONY: compose
compose:
	@cd optools/compose_bvt && ./compose_bvt.sh $(ROOT_DIR) $(COMPOSE_LAUNCH)

.PHONY: compose-clean
compose-clean:
	@docker compose -f etc/launch-tae-compose/compose.yaml --profile $(COMPOSE_LAUNCH) down --remove-orphans
	@docker volume rm -f launch-tae-compose_minio_storage
	@docker image prune -f
	@cd $(ROOT_DIR) && rm -rf docker-compose-log && rm -rf test/distributed/resources/json/export*
	@cd $(ROOT_DIR) && rm -rf test/distributed/resources/into_outfile/*.csv
	@cd $(ROOT_DIR) && rm -rf test/distributed/resources/into_outfile_2/*.csv

###############################################################################
# Local Multi-CN Development Environment (docker-multi-cn-local-disk)
###############################################################################

DEV_DIR := etc/docker-multi-cn-local-disk
DEV_VERSION ?= local
DEV_MOUNT ?=

.PHONY: dev-help
dev-help:
	@echo "Local Multi-CN Development Environment Commands:"
	@echo "  make dev-build          - Build MatrixOne docker image (typecheck enabled by default)"
	@echo "  make dev-build TYPECHECK=0 - Build without typecheck (for performance testing)"
	@echo "  make dev-build-force    - Force rebuild (typecheck enabled by default)"
	@echo "  make dev-build-force TYPECHECK=0 - Force rebuild without typecheck"
	@echo "  make dev-up             - Start multi-CN cluster with local image (with NET_ADMIN for network chaos)"
	@echo "  make dev-up-latest      - Start multi-CN cluster with latest official image"
	@echo "  make dev-up-test        - Start with test directory mounted"
	@echo "  make dev-up-grafana-local - Start Grafana dashboard (port 3001)"
	@echo "  make dev-down           - Stop multi-CN cluster"
	@echo "  make dev-restart        - Restart multi-CN cluster (all services, preserves NET_ADMIN)"
	@echo "  make dev-restart-cn1    - Restart CN1 only"
	@echo "  make dev-restart-cn2    - Restart CN2 only"
	@echo "  make dev-restart-proxy  - Restart Proxy only"
	@echo "  make dev-restart-log    - Restart Log service only"
	@echo "  make dev-restart-tn     - Restart TN only"
	@echo "  make dev-up-grafana-local - Start Grafana dashboard (port 3001)"
	@echo "  make dev-down-grafana-local - Stop Grafana dashboard"
	@echo "  make dev-ps             - Show service status"
	@echo "  make dev-check-grafana - Check if Grafana is ready (port 3001)"
	@echo "  make dev-logs           - Show all logs (tail -f)"
	@echo "  make dev-logs-cn1       - Show CN1 logs"
	@echo "  make dev-logs-cn2       - Show CN2 logs"
	@echo "  make dev-logs-proxy     - Show proxy logs"
	@echo "  make dev-logs-grafana-local - Show Grafana logs"
	@echo "  make dev-clean          - Stop and remove all data (WARNING: destructive!)"
	@echo "  make dev-cleanup        - Interactive cleanup (stops containers, removes data directories)"
	@echo "  make dev-config         - Generate config from config.env (default: check-fraction=1000)"
	@echo "  make dev-config-example - Create config.env.example file"
	@echo "  make dev-setup-docker-mirror - Configure Docker registry mirror (for faster pulls)"
	@echo "  make dev-edit-cn1       - Edit CN1 configuration interactively"
	@echo "  make dev-edit-cn2       - Edit CN2 configuration interactively"
	@echo "  make dev-edit-proxy     - Edit Proxy configuration interactively"
	@echo "  make dev-edit-log       - Edit Log service configuration interactively"
	@echo "  make dev-edit-tn        - Edit TN configuration interactively"
	@echo "  make dev-edit-common    - Edit common configuration (all services)"
	@echo "  make dev-setup-docker-mirror - Configure Docker registry mirror (for faster pulls)"
	@echo ""
	@echo "Dashboard Management (via mo-tool):"
	@echo "  Dashboard commands (default: local mode, port 3001):"
	@echo "    make dev-create-dashboard        - Create dashboards"
	@echo "    make dev-list-dashboard          - List dashboards"
	@echo "    make dev-delete-dashboard        - Delete all dashboards in folder"
	@echo ""
	@echo "  Custom options:"
	@echo "    DASHBOARD_MODE=cloud DASHBOARD_PORT=3000 make dev-create-dashboard"
	@echo "    DASHBOARD_MODE=k8s DASHBOARD_PORT=3001 make dev-create-dashboard"
	@echo "    DASHBOARD_HOST=localhost DASHBOARD_PORT=3001 make dev-create-dashboard"
	@echo ""
	@echo "  Or use mo-tool directly:"
	@echo "    ./mo-tool dashboard create --mode local --port 3001"
	@echo "    ./mo-tool dashboard list --mode cloud --port 3000"
	@echo "    ./mo-tool dashboard delete --mode local --port 3001          # Delete all dashboards in folder"
	@echo "    ./mo-tool dashboard delete-dashboard --uid <uid>             # Delete single dashboard by UID"
	@echo "    ./mo-tool dashboard delete-folder --mode local --port 3001   # Delete entire folder and all dashboards"
	@echo ""
	@echo "Examples:"
	@echo "  make dev-build && make dev-up              # Build and start"
	@echo "  make dev-up-test                           # Start with test files"
	@echo "  make dev-up-grafana-local                  # Start Grafana dashboard (port 3001)"
	@echo "  make DEV_VERSION=latest dev-up             # Use official latest"
	@echo "  make DEV_VERSION=nightly dev-up            # Use nightly build"
	@echo "  make DEV_MOUNT='../../test:/test:ro' dev-up  # Custom mount"
	@echo ""
	@echo "Network Chaos Testing:"
	@echo "  Containers (mo-cn1, mo-cn2, mo-tn) are configured with NET_ADMIN capability"
	@echo "  This enables network chaos testing using tc (traffic control) tool"
	@echo ""
	@echo "  Network-only mode (containers keep running):"
	@echo "    make dev-chaos-light          - Light network chaos (10-30ms delay, 1-3% loss)"
	@echo "    make dev-chaos-moderate      - Moderate network chaos (50-150ms delay, 5-10% loss)"
	@echo "    make dev-chaos-severe        - Severe network chaos (200-400ms delay, 15-25% loss)"
	@echo "    make dev-chaos-inter-region  - Inter-region network (100-200ms delay, 2-5% loss)"
	@echo "    make dev-chaos-inter-continent - Inter-continent network (300-500ms delay, 5-10% loss)"
	@echo "    make dev-chaos-congestion     - Network congestion (50-100ms delay, 10-20% loss)"
	@echo "    make dev-chaos-bandwidth     - Bandwidth limitation (10Mbps)"
	@echo "    make dev-chaos-random        - Random delay or loss"
	@echo ""
	@echo "  Custom network chaos:"
	@echo "    make dev-chaos CN=cn1 TYPE=delay DELAY=100    # 100ms delay on cn1 (inject until Ctrl+C)"
	@echo "    make dev-chaos CN=cn2 TYPE=loss LOSS=20        # 20% loss on cn2 (inject until Ctrl+C)"
	@echo "    make dev-chaos CN=cn1,cn2 TYPE=delay DELAY=100  # 100ms delay on cn1 and cn2 (inject until Ctrl+C)"
	@echo "    make dev-chaos CN=cn1,tn TYPE=loss LOSS=20      # 20% loss on cn1 and tn (inject until Ctrl+C)"
	@echo "    make dev-chaos CN=cn1,cn2,tn TYPE=delay DELAY=150  # 150ms delay on all nodes (inject until Ctrl+C)"
	@echo ""
	@echo "  Combined network chaos (delay + loss + bandwidth):"
	@echo "    make dev-chaos CN=cn1 TYPE=combined DELAY=100 LOSS=20 BANDWIDTH=10  # All three effects"
	@echo "    make dev-chaos CN=cn1,cn2 TYPE=combined DELAY=150 LOSS=15 BANDWIDTH=5 DURATION=60  # For 60 seconds"
	@echo ""
	@echo "  Network chaos with duration (auto-restore after duration):"
	@echo "    make dev-chaos CN=cn1 TYPE=delay DELAY=100 DURATION=60    # 100ms delay for 60 seconds"
	@echo "    make dev-chaos CN=cn1,cn2 TYPE=loss LOSS=20 DURATION=120  # 20% loss for 120 seconds"
	@echo "    make dev-chaos CN=cn1,tn TYPE=delay DELAY=150 DURATION=300  # 150ms delay for 5 minutes"
	@echo ""
	@echo "  Use chaos-test.sh script directly for advanced options:"
	@echo "    cd $(DEV_DIR) && ./chaos-test.sh --network-only -c cn1 --scenario moderate"
	@echo ""
	@echo "Grafana Monitoring:"
	@echo "  Access Grafana UI at http://localhost:3000 (admin/admin)"
	@echo "  Note: Enable metrics in service configs (disableMetric = false)"
	@echo ""
	@echo "Configuration (Choose one method):"
	@echo "  Method 1 (Interactive - Recommended):"
	@echo "    make dev-edit-cn1                        # Edit CN1 config in editor"
	@echo "    (Remove # to enable settings, save to apply)"
	@echo "  Method 2 (Manual):"
	@echo "    1. Copy: cp $(DEV_DIR)/config.env.example $(DEV_DIR)/config.env"
	@echo "    2. Edit: vim $(DEV_DIR)/config.env (uncomment and modify)"
	@echo "    3. Generate: make dev-config (or auto-generated on dev-up)"
	@echo ""
	@echo "Memory Allocation Check (check-fraction):"
	@echo "  Default: 1000 (checks 1 in 1000 deallocations for double free/missing free)"
	@echo "  Lower values = more checks (better error detection, higher overhead)"
	@echo "  Higher values = fewer checks (better performance, may miss errors)"
	@echo "  Set CHECK_FRACTION=0 to disable (maximum performance, no error detection)"
	@echo "  Configure in config.env: CHECK_FRACTION=1000"

.PHONY: dev-build
dev-build:
	@echo "Building MatrixOne docker image (using smart cache - only rebuilds when code changes)..."
	@if [ "$(TYPECHECK)" = "0" ]; then \
		echo "Building WITHOUT typecheck (TYPECHECK=0)"; \
		cd $(DEV_DIR) && TYPECHECK=0 ./start.sh build mo-log; \
	else \
		echo "Building WITH typecheck (default, use TYPECHECK=0 to disable)"; \
		cd $(DEV_DIR) && TYPECHECK=1 ./start.sh build mo-log; \
	fi

.PHONY: dev-build-force
dev-build-force:
	@echo "Building MatrixOne docker image (forcing complete rebuild, no cache)..."
	@if [ "$(TYPECHECK)" = "0" ]; then \
		echo "Building WITHOUT typecheck (TYPECHECK=0)"; \
		cd $(DEV_DIR) && TYPECHECK=0 ./start.sh build --no-cache mo-log; \
	else \
		echo "Building WITH typecheck (default, use TYPECHECK=0 to disable)"; \
		cd $(DEV_DIR) && TYPECHECK=1 ./start.sh build --no-cache mo-log; \
	fi

.PHONY: dev-up
dev-up:
	@echo "Starting MatrixOne Multi-CN cluster (version: $(DEV_VERSION))..."
	@echo "Note: Containers (mo-cn1, mo-cn2, mo-tn) are configured with NET_ADMIN capability"
	@echo "      for network chaos testing using tc (traffic control) tool"
	@echo ""
	@echo "⚠️  IMPORTANT: If you added new profiling flags, you need to rebuild the image:"
	@echo "   make dev-build  # Rebuild with latest code changes"
	@echo ""
	@echo "💡 TIP: Customize profiling settings via environment variables:"
	@echo "   BLOCK_PROFILE_RATE=0 MUTEX_PROFILE_FRACTION=0 make dev-up  # Disable profiling"
	@echo "   BLOCK_PROFILE_RATE=1 MUTEX_PROFILE_FRACTION=1 make dev-up  # Max detail (debugging)"
ifeq ($(DEV_MOUNT),)
	@cd $(DEV_DIR) && ./start.sh -v $(DEV_VERSION) up -d
else
	@cd $(DEV_DIR) && ./start.sh -v $(DEV_VERSION) -m "$(DEV_MOUNT)" up -d
endif
	@echo ""
	@echo "Services started! Connect with:"
	@echo "  mysql -h 127.0.0.1 -P 6001 -u root -p111  # Via proxy (recommended)"
	@echo "  mysql -h 127.0.0.1 -P 16001 -u root -p111  # Direct to CN1"
	@echo "  mysql -h 127.0.0.1 -P 16002 -u root -p111  # Direct to CN2"
	@echo ""
	@echo "Performance Profiling (enabled by default):"
	@echo "  http://localhost:6061/debug/pprof/  # CN1 profiling endpoint"
	@echo "  http://localhost:6062/debug/pprof/  # CN2 profiling endpoint"
	@echo "  http://localhost:6063/debug/pprof/  # TN profiling endpoint"
	@echo ""
	@echo "Profiling features enabled:"
	@echo "  - Block profiling (rate=100)"
	@echo "  - Mutex profiling (fraction=100)"
	@echo ""
	@echo "Network chaos testing:"
	@echo "  cd $(DEV_DIR) && ./chaos-test.sh -c cn1 -n loss --loss 20"

.PHONY: dev-up-latest
dev-up-latest:
	@$(MAKE) DEV_VERSION=latest dev-up

.PHONY: dev-up-nightly
dev-up-nightly:
	@$(MAKE) DEV_VERSION=nightly dev-up

.PHONY: dev-up-test
dev-up-test:
	@echo "Starting with test directory mounted..."
	@cd $(DEV_DIR) && ./start.sh -v $(DEV_VERSION) -m "../../test:/test:ro" up -d
	@echo ""
	@echo "Test directory mounted at /test in containers"
	@echo "Run SQL files with: mysql> source /test/distributed/cases/your_test.sql;"

.PHONY: dev-up-grafana-local
dev-up-grafana-local:
	@echo "Starting Grafana dashboard for monitoring MatrixOne services..."
	@if [ -n "$(HOST_PROMETHEUS_PORT)" ]; then \
		echo "Using host Prometheus at port $(HOST_PROMETHEUS_PORT)"; \
	fi
	@echo ""
	@echo "Pre-creating directories with correct permissions..."
	@DOCKER_UID=$$(id -u) && \
		DOCKER_GID=$$(id -g) && \
		mkdir -p prometheus-local-data grafana-local-data grafana-local-data/dashboards && \
		chown -R $$DOCKER_UID:$$DOCKER_GID prometheus-local-data grafana-local-data 2>/dev/null || true
	@echo "Checking and fixing ownership for existing directories..."
	@DOCKER_UID=$$(id -u) && \
		DOCKER_GID=$$(id -g) && \
		if [ -d grafana-local-data ] && find grafana-local-data -user root 2>/dev/null | grep -q .; then \
			echo "Fixing ownership for grafana-local-data (found root-owned files)..." && \
			sudo chown -R $$DOCKER_UID:$$DOCKER_GID grafana-local-data 2>/dev/null || \
			echo "Warning: Could not fix ownership. You may need to run: sudo chown -R $$DOCKER_UID:$$DOCKER_GID grafana-local-data"; \
		fi && \
		if [ -d prometheus-local-data ] && find prometheus-local-data -user root 2>/dev/null | grep -q .; then \
			echo "Fixing ownership for prometheus-local-data (found root-owned files)..." && \
			sudo chown -R $$DOCKER_UID:$$DOCKER_GID prometheus-local-data 2>/dev/null || \
			echo "Warning: Could not fix ownership. You may need to run: sudo chown -R $$DOCKER_UID:$$DOCKER_GID prometheus-local-data"; \
		fi
	@cd $(DEV_DIR) && \
		export DOCKER_UID=$$(id -u) && \
		export DOCKER_GID=$$(id -g) && \
		export HOST_PROMETHEUS_PORT=$(HOST_PROMETHEUS_PORT) && \
		./start.sh --profile prometheus-local up -d || \
		(echo "" && \
		 echo "━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━" && \
		 echo "❌ Docker pull failed! Please configure Docker mirror:" && \
		 echo "━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━" && \
		 echo "" && \
		 echo "Quick fix (recommended):" && \
		 echo "  cd $(DEV_DIR)" && \
		 echo "  sudo ./setup-docker-mirror.sh" && \
		 echo "" && \
		 echo "Or use Makefile command:" && \
		 echo "  sudo make dev-setup-docker-mirror" && \
		 echo "" && \
		 echo "Then retry:" && \
		 echo "  make dev-up-grafana-local" && \
		 echo "" && \
		 exit 1)
	@echo ""
	@echo "✅ Monitoring dashboard started! Access at:"
	@echo "  http://localhost:3001  # Grafana UI (admin/admin)"
	@echo ""
	@if [ -n "$(HOST_PROMETHEUS_PORT)" ]; then \
		echo "Grafana is configured to use host Prometheus at port $(HOST_PROMETHEUS_PORT)"; \
	else \
		echo "Grafana is using internal Prometheus (prometheus-local)"; \
		echo "To use host Prometheus, set HOST_PROMETHEUS_PORT:"; \
		echo "  HOST_PROMETHEUS_PORT=9090 make dev-up-grafana-local"; \
	fi
	@echo ""
	@echo "Make sure your MatrixOne services have metrics enabled:"
	@echo "  [observability]"
	@echo "  disableMetric = false"
	@echo "  enable-metric-to-prom = true"
	@echo "  status-port = 7001"

.PHONY: dev-down
dev-down:
	@echo "Stopping MatrixOne Multi-CN cluster..."
	@cd $(DEV_DIR) && \
		export DOCKER_UID=$$(id -u) && \
		export DOCKER_GID=$$(id -g) && \
		./start.sh --profile matrixone down

.PHONY: dev-restart
dev-restart:
	@echo "Restarting MatrixOne Multi-CN cluster..."
	@echo "Note: NET_ADMIN capability is preserved for network chaos testing"
	@cd $(DEV_DIR) && ./start.sh restart

# Restart individual services
.PHONY: dev-restart-cn1
dev-restart-cn1:
	@echo "Restarting CN1..."
	@cd $(DEV_DIR) && ./start.sh up -d --force-recreate mo-cn1

.PHONY: dev-restart-cn2
dev-restart-cn2:
	@echo "Restarting CN2..."
	@cd $(DEV_DIR) && ./start.sh up -d --force-recreate mo-cn2

.PHONY: dev-restart-proxy
dev-restart-proxy:
	@echo "Restarting Proxy..."
	@cd $(DEV_DIR) && ./start.sh up -d --force-recreate mo-proxy

.PHONY: dev-restart-log
dev-restart-log:
	@echo "Restarting Log service..."
	@cd $(DEV_DIR) && ./start.sh up -d --force-recreate mo-log

.PHONY: dev-restart-tn
dev-restart-tn:
	@echo "Restarting TN..."
	@cd $(DEV_DIR) && ./start.sh up -d --force-recreate mo-tn

.PHONY: dev-down-grafana-local
dev-down-grafana-local:
	@echo "Stopping and removing local monitoring services (Grafana + Prometheus)..."
	@cd $(DEV_DIR) && docker compose --profile prometheus-local down
	@echo "✅ Monitoring services stopped and removed"

.PHONY: dev-ps
dev-ps:
	@cd $(DEV_DIR) && ./start.sh ps

.PHONY: dev-logs
dev-logs:
	@cd $(DEV_DIR) && ./start.sh logs -f

.PHONY: dev-logs-cn1
dev-logs-cn1:
	@cd $(DEV_DIR) && ./start.sh logs -f mo-cn1

.PHONY: dev-logs-cn2
dev-logs-cn2:
	@cd $(DEV_DIR) && ./start.sh logs -f mo-cn2

.PHONY: dev-logs-proxy
dev-logs-proxy:
	@cd $(DEV_DIR) && ./start.sh logs -f mo-proxy

.PHONY: dev-logs-tn
dev-logs-tn:
	@cd $(DEV_DIR) && ./start.sh logs -f mo-tn

.PHONY: dev-logs-log
dev-logs-log:
	@cd $(DEV_DIR) && ./start.sh logs -f mo-log

.PHONY: dev-logs-grafana-local
dev-logs-grafana-local:
	@cd $(DEV_DIR) && docker compose --profile prometheus-local logs -f grafana-local

.PHONY: dev-check-grafana
dev-check-grafana:
	@cd $(DEV_DIR) && ./start.sh check-grafana

# Network Chaos Testing Commands
.PHONY: dev-chaos dev-chaos-light dev-chaos-moderate dev-chaos-severe dev-chaos-inter-region dev-chaos-inter-continent dev-chaos-congestion dev-chaos-bandwidth dev-chaos-random
dev-chaos:
	@if [ -z "$(CN)" ]; then \
		echo "Error: CN is required. Use: make dev-chaos CN=cn1 TYPE=delay DELAY=100"; \
		echo "  For multiple nodes: make dev-chaos CN=cn1,cn2,tn TYPE=delay DELAY=100"; \
		exit 1; \
	fi
	@if [ -z "$(TYPE)" ]; then \
		echo "Error: TYPE is required. Use: make dev-chaos CN=cn1 TYPE=delay DELAY=100"; \
		echo "  For multiple nodes: make dev-chaos CN=cn1,cn2,tn TYPE=delay DELAY=100"; \
		exit 1; \
	fi
	@cd $(DEV_DIR) && ./chaos-test.sh --network-only -c $(CN) -n $(TYPE) \
		$$([ -n "$(DELAY)" ] && echo "--delay $(DELAY)") \
		$$([ -n "$(LOSS)" ] && echo "--loss $(LOSS)") \
		$$([ -n "$(BANDWIDTH)" ] && echo "--bandwidth $(BANDWIDTH)") \
		$$([ -n "$(DURATION)" ] && echo "--duration $(DURATION)")

dev-chaos-light:
	@cd $(DEV_DIR) && ./chaos-test.sh --network-only -c $(or $(CN),cn1) --scenario light

dev-chaos-moderate:
	@cd $(DEV_DIR) && ./chaos-test.sh --network-only -c $(or $(CN),cn1) --scenario moderate

dev-chaos-severe:
	@cd $(DEV_DIR) && ./chaos-test.sh --network-only -c $(or $(CN),cn1) --scenario severe

dev-chaos-inter-region:
	@cd $(DEV_DIR) && ./chaos-test.sh --network-only -c $(or $(CN),cn1) --scenario inter-region

dev-chaos-inter-continent:
	@cd $(DEV_DIR) && ./chaos-test.sh --network-only -c $(or $(CN),cn1) --scenario inter-continent

dev-chaos-congestion:
	@cd $(DEV_DIR) && ./chaos-test.sh --network-only -c $(or $(CN),cn1) --scenario congestion

dev-chaos-bandwidth:
	@cd $(DEV_DIR) && ./chaos-test.sh --network-only -c $(or $(CN),cn1) --scenario bandwidth

dev-chaos-random:
	@cd $(DEV_DIR) && ./chaos-test.sh --network-only -c $(or $(CN),cn1) --random

.PHONY: dev-setup-docker-mirror
dev-setup-docker-mirror:
	@echo "Setting up Docker registry mirror for faster image pulls..."
	@echo ""
	@if [ "$$(id -u)" -ne 0 ]; then \
		echo "This command needs to be run with sudo:"; \
		echo "  sudo make dev-setup-docker-mirror"; \
		exit 1; \
	fi
	@bash -c 'cd $(DEV_DIR) && ./setup-docker-mirror.sh'

.PHONY: dev-clean
dev-clean:
	@echo "WARNING: This will delete all data in mo-data/ and logs/!"
	@printf "Continue? [y/N] "; \
	read REPLY; \
	case "$$REPLY" in \
		[Yy]*) \
			echo "Stopping services..."; \
			cd $(DEV_DIR) && ./start.sh down; \
			echo "Removing data..."; \
			rm -rf mo-data logs; \
			echo "Clean completed!"; \
			;; \
		*) \
			echo "Cancelled."; \
			;; \
	esac

.PHONY: dev-cleanup
dev-cleanup:
	@echo "Running interactive cleanup script..."
	@cd $(DEV_DIR) && ./cleanup.sh

.PHONY: dev-shell-cn1
dev-shell-cn1:
	@docker exec -it mo-cn1 sh

.PHONY: dev-shell-cn2
dev-shell-cn2:
	@docker exec -it mo-cn2 sh

.PHONY: dev-mysql
dev-mysql:
	@echo "Connecting to MatrixOne via proxy..."
	@mysql -h 127.0.0.1 -P 6001 -u root -p111

.PHONY: dev-mysql-cn1
dev-mysql-cn1:
	@echo "Connecting to MatrixOne CN1..."
	@mysql -h 127.0.0.1 -P 16001 -u root -p111

.PHONY: dev-mysql-cn2
dev-mysql-cn2:
	@echo "Connecting to MatrixOne CN2..."
	@mysql -h 127.0.0.1 -P 16002 -u root -p111

.PHONY: dev-config
dev-config:
	@echo "Generating configuration files..."
	@cd $(DEV_DIR) && ./generate-config.sh

.PHONY: dev-config-example
dev-config-example:
	@echo "Creating example config.env file..."
	@if [ -f "$(DEV_DIR)/config.env" ]; then \
		echo "Warning: config.env already exists. Not overwriting."; \
		echo "To recreate, run: rm $(DEV_DIR)/config.env && make dev-config-example"; \
	else \
		cp $(DEV_DIR)/config.env.example $(DEV_DIR)/config.env; \
		echo "✓ Created $(DEV_DIR)/config.env"; \
		echo ""; \
		echo "Edit the file to customize configuration:"; \
		echo "  vim $(DEV_DIR)/config.env"; \
		echo ""; \
		echo "Then regenerate configs:"; \
		echo "  make dev-config"; \
		echo ""; \
		echo "Or just restart (auto-generates):"; \
		echo "  make dev-down && make dev-up"; \
	fi

# Interactive configuration editors for specific services
.PHONY: dev-edit-cn1
dev-edit-cn1:
	@cd $(DEV_DIR) && ./edit-config.sh cn1

.PHONY: dev-edit-cn2
dev-edit-cn2:
	@cd $(DEV_DIR) && ./edit-config.sh cn2

.PHONY: dev-edit-proxy
dev-edit-proxy:
	@cd $(DEV_DIR) && ./edit-config.sh proxy

.PHONY: dev-edit-log
dev-edit-log:
	@cd $(DEV_DIR) && ./edit-config.sh log

.PHONY: dev-edit-tn
dev-edit-tn:
	@cd $(DEV_DIR) && ./edit-config.sh tn

.PHONY: dev-edit-common
dev-edit-common:
	@cd $(DEV_DIR) && ./edit-config.sh common

.PHONY: dev-edit-cn1-docker
dev-edit-cn1-docker:
	@cd $(DEV_DIR) && ./edit-docker.sh cn1

.PHONY: dev-edit-cn2-docker
dev-edit-cn2-docker:
	@cd $(DEV_DIR) && ./edit-docker.sh cn2

.PHONY: dev-edit-tn-docker
dev-edit-tn-docker:
	@cd $(DEV_DIR) && ./edit-docker.sh tn

.PHONY: dev-edit-log-docker
dev-edit-log-docker:
	@cd $(DEV_DIR) && ./edit-docker.sh log

.PHONY: dev-edit-proxy-docker
dev-edit-proxy-docker:
	@cd $(DEV_DIR) && ./edit-docker.sh proxy

###############################################################################
# Dashboard Creation
###############################################################################

DASHBOARD_PORT ?= 3001
DASHBOARD_HOST ?= 127.0.0.1
DASHBOARD_MODE ?= local
DASHBOARD_USERNAME ?= admin
DASHBOARD_PASSWORD ?= admin
DASHBOARD_DATASOURCE ?= Prometheus

.PHONY: dev-create-dashboard
dev-create-dashboard: mo-tool
	@echo "Creating dashboard..."
	@echo "  Mode: $(DASHBOARD_MODE)"
	@echo "  Host: $(DASHBOARD_HOST):$(DASHBOARD_PORT)"
	@echo "  Username: $(DASHBOARD_USERNAME)"
	@./mo-tool dashboard \
		--host $(DASHBOARD_HOST) \
		--port $(DASHBOARD_PORT) \
		--mode $(DASHBOARD_MODE) \
		--username $(DASHBOARD_USERNAME) \
		--password $(DASHBOARD_PASSWORD) \
		--datasource $(DASHBOARD_DATASOURCE)


# List dashboards
.PHONY: dev-list-dashboard
dev-list-dashboard: mo-tool
	@echo "Listing dashboards..."
	@echo "  Mode: $(DASHBOARD_MODE)"
	@echo "  Host: $(DASHBOARD_HOST):$(DASHBOARD_PORT)"
	@echo "  Username: $(DASHBOARD_USERNAME)"
	@./mo-tool dashboard list \
		--host $(DASHBOARD_HOST) \
		--port $(DASHBOARD_PORT) \
		--mode $(DASHBOARD_MODE) \
		--username $(DASHBOARD_USERNAME) \
		--password $(DASHBOARD_PASSWORD) \
		--datasource $(DASHBOARD_DATASOURCE)

.PHONY: dev-list-dashboard-local
dev-list-dashboard-local:
	@$(MAKE) DASHBOARD_MODE=local DASHBOARD_PORT=3001 dev-list-dashboard

.PHONY: dev-list-dashboard-cluster
dev-list-dashboard-cluster:
	@$(MAKE) DASHBOARD_MODE=cloud DASHBOARD_PORT=3000 DASHBOARD_DATASOURCE=Prometheus dev-list-dashboard

.PHONY: dev-list-dashboard-k8s
dev-list-dashboard-k8s:
	@$(MAKE) DASHBOARD_MODE=k8s DASHBOARD_PORT=$(DASHBOARD_PORT) dev-list-dashboard

.PHONY: dev-list-dashboard-cloud-ctrl
dev-list-dashboard-cloud-ctrl:
	@$(MAKE) DASHBOARD_MODE=cloud-ctrl DASHBOARD_PORT=$(DASHBOARD_PORT) dev-list-dashboard

# Delete dashboards
.PHONY: dev-delete-dashboard
dev-delete-dashboard: mo-tool
	@echo "Deleting dashboards..."
	@echo "  Mode: $(DASHBOARD_MODE)"
	@echo "  Host: $(DASHBOARD_HOST):$(DASHBOARD_PORT)"
	@echo "  Username: $(DASHBOARD_USERNAME)"
	@./mo-tool dashboard delete \
		--host $(DASHBOARD_HOST) \
		--port $(DASHBOARD_PORT) \
		--mode $(DASHBOARD_MODE) \
		--username $(DASHBOARD_USERNAME) \
		--password $(DASHBOARD_PASSWORD) \
		--datasource $(DASHBOARD_DATASOURCE)


###############################################################################
# Local Development with MinIO Storage
###############################################################################

MINIO_DIR := etc/launch-minio-local
MINIO_DATA_DIR := $(MINIO_DIR)/mo-data/minio-data

.PHONY: dev-up-minio-local
dev-up-minio-local:
	@echo "Starting MinIO service for local MatrixOne..."
	@mkdir -p $(MINIO_DATA_DIR)
	@DOCKER_PLATFORM=$$(uname -m | sed 's/x86_64/linux\/amd64/; s/arm64/linux\/arm64/; s/aarch64/linux\/arm64/') && \
		echo "Detected platform: $$DOCKER_PLATFORM" && \
		cd $(MINIO_DIR) && \
		DOCKER_UID=$$(id -u) DOCKER_GID=$$(id -g) DOCKER_PLATFORM=$$DOCKER_PLATFORM docker compose up -d
	@echo ""
	@echo "✅ MinIO started!"
	@echo "  - API: http://127.0.0.1:9000"
	@echo "  - Console: http://127.0.0.1:9001"
	@echo "  - Nessie: http://127.0.0.1:19120"
	@echo "  - Access Key: minio"
	@echo "  - Secret Key: minio123"
	@echo "  - Data directory: $(MINIO_DATA_DIR)"

.PHONY: dev-down-minio-local
dev-down-minio-local:
	@echo "Stopping MinIO service..."
	@cd $(MINIO_DIR) && docker compose down
	@echo "✅ MinIO stopped"

.PHONY: dev-restart-minio-local
dev-restart-minio-local:
	@echo "Restarting MinIO service..."
	@cd $(MINIO_DIR) && docker compose restart minio
	@echo "✅ MinIO restarted"

.PHONY: dev-status-minio-local
dev-status-minio-local:
	@cd $(MINIO_DIR) && docker compose ps

.PHONY: dev-logs-minio-local
dev-logs-minio-local:
	@cd $(MINIO_DIR) && docker compose logs -f minio

.PHONY: dev-up-iceberg-tier-a
dev-up-iceberg-tier-a: dev-up-minio-local
	@echo "Waiting for Nessie Iceberg REST catalog..."
	@for i in $$(seq 1 60); do \
		if curl -fsS --max-time 5 http://127.0.0.1:19120/iceberg/v1/config >/dev/null 2>&1; then \
			break; \
		fi; \
		if [ "$$i" -eq 60 ]; then \
			echo "Timed out waiting for Nessie Iceberg REST catalog" >&2; \
			cd $(MINIO_DIR) && docker compose logs --tail=80 nessie >&2 || true; \
			exit 1; \
		fi; \
		sleep 1; \
	done
	@echo "✅ Iceberg Tier A services started"
	@echo "  - REST catalog: http://127.0.0.1:19120/iceberg"
	@echo "  - Warehouse: s3://mo-iceberg/warehouse"

.PHONY: dev-down-iceberg-tier-a
dev-down-iceberg-tier-a: dev-down-minio-local

.PHONY: dev-up-iceberg-tier-a-brew
dev-up-iceberg-tier-a-brew:
	@$(MINIO_DIR)/tier-a/start-brew-tier-a.sh

.PHONY: dev-down-iceberg-tier-a-brew
dev-down-iceberg-tier-a-brew:
	@$(MINIO_DIR)/tier-a/stop-brew-tier-a.sh

.PHONY: dev-status-iceberg-tier-a-brew
dev-status-iceberg-tier-a-brew:
	@printf "MinIO: "; curl -fsS http://127.0.0.1:9000/minio/health/live >/dev/null && echo up || echo down
	@printf "Nessie: "; curl -fsS http://127.0.0.1:19120/iceberg/v1/config >/dev/null && echo up || echo down

.PHONY: dev-logs-iceberg-tier-a-brew
dev-logs-iceberg-tier-a-brew:
	@tail -n 200 -f $(MINIO_DIR)/mo-data/logs/minio.log $(MINIO_DIR)/mo-data/logs/nessie.log

.PHONY: dev-status-iceberg-tier-a
dev-status-iceberg-tier-a:
	@cd $(MINIO_DIR) && docker compose ps

.PHONY: dev-logs-iceberg-tier-a
dev-logs-iceberg-tier-a:
	@cd $(MINIO_DIR) && docker compose logs -f minio nessie

.PHONY: dev-seed-iceberg-tier-a
dev-seed-iceberg-tier-a: dev-up-iceberg-tier-a
	@$(MINIO_DIR)/tier-a/seed-iceberg-tier-a.sh

.PHONY: dev-test-iceberg-tier-a
dev-test-iceberg-tier-a:
	@test -f $(MINIO_DIR)/tier-a/tier_a.generated.env || (echo "Missing $(MINIO_DIR)/tier-a/tier_a.generated.env. Run make dev-seed-iceberg-tier-a first."; exit 1)
	@. $(MINIO_DIR)/tier-a/tier_a.generated.env && \
		MO_ICEBERG_ALLOW_PLAIN_HTTP=1 \
		MO_ICEBERG_REPORT_DIR=$${MO_ICEBERG_REPORT_DIR:-test/iceberg/reports/run_$$(date -u +%Y%m%dT%H%M%SZ)} \
		go test ./pkg/sql/iceberg -run TestIcebergTierA -count=1

.PHONY: dev-seed-iceberg-tier-b-nyc-tlc
dev-seed-iceberg-tier-b-nyc-tlc: dev-up-iceberg-tier-a
	@$(MINIO_DIR)/tier-b/seed-nyc-tlc-iceberg.sh

.PHONY: dev-test-iceberg-tier-b-nyc-tlc
dev-test-iceberg-tier-b-nyc-tlc:
	@test -f $(MINIO_DIR)/tier-b/tier_b_nyc_tlc.generated.env || (echo "Missing $(MINIO_DIR)/tier-b/tier_b_nyc_tlc.generated.env. Run make dev-seed-iceberg-tier-b-nyc-tlc first."; exit 1)
	@. $(MINIO_DIR)/tier-b/tier_b_nyc_tlc.generated.env && \
		MO_ICEBERG_ALLOW_PLAIN_HTTP=1 \
		MO_ICEBERG_CI_PROFILE=tier-b \
		MO_ICEBERG_REPORT_DIR=$${MO_ICEBERG_REPORT_DIR:-test/iceberg/reports/nyc_tlc_$$(date -u +%Y%m%dT%H%M%SZ)} \
		$(MAKE) test-iceberg-nightly

.PHONY: dev-clean-minio-local
dev-clean-minio-local:
	@echo "WARNING: This will delete all MinIO data!"
	@printf "Continue? [y/N] "; \
	read REPLY; \
	case "$$REPLY" in \
		[Yy]*) \
			echo "Stopping MinIO..."; \
			cd $(MINIO_DIR) && docker compose down; \
			echo "Removing data..."; \
			rm -rf $(MINIO_DATA_DIR); \
			echo "✅ MinIO data cleaned!"; \
			;; \
		*) \
			echo "Cancelled."; \
			;; \
	esac

.PHONY: launch-minio
launch-minio: build dev-up-minio-local
	@echo ""
	@echo "Starting MatrixOne with MinIO storage..."
	@echo "  Launch config: $(MINIO_DIR)/launch.toml"
	@echo ""
	@MO_ICEBERG_ALLOW_PLAIN_HTTP=1 ./mo-service -launch $(MINIO_DIR)/launch.toml

.PHONY: launch-minio-debug
launch-minio-debug: debug dev-up-minio-local
	@echo ""
	@echo "Starting MatrixOne (debug mode) with MinIO storage..."
	@echo "  Launch config: $(MINIO_DIR)/launch.toml"
	@echo ""
	@MO_ICEBERG_ALLOW_PLAIN_HTTP=1 ./mo-service -launch $(MINIO_DIR)/launch.toml

###############################################################################
# clean
###############################################################################

.PHONY: clean
clean:
	$(info [Clean up])
	$(info Clean go test cache)
	@go clean -testcache
	rm -f $(BIN_NAME)
	rm -rf $(ROOT_DIR)/vendor
	rm -rf "$(PROTO_VENDOR_DIR)"
	rm -rf $(MUSL_DIR)
	rm -rf /tmp/$(MUSL_TAR)
	$(MAKE) -C cgo clean
	$(MAKE) -C thirdparties clean
	rm -rf $(ROOT_DIR)/lib
	rm -f $(ROOT_DIR)/mocl_kernel64.fatbin
	rm -rf $(ROOT_DIR)/dict

###############################################################################
# static checks
###############################################################################

.PHONY: fmt
fmt:
	gofmt -l -s -w .

# Official golangci-lint 2.14.0 binaries use Go 1.27. Prefer these verified
# releases on cold caches; retain source installation for other toolchains or
# unavailable artifacts.
.PHONY: install-static-check-tools
install-static-check-tools:
	@set -eu; \
	platform="$$(go env GOHOSTOS)-$$(go env GOHOSTARCH)"; \
	case "$$platform/$$(go env GOVERSION)" in \
	  linux-amd64/go1.27.*) sha=ab90aeb7b066f92a33415b638a50fe5344bbb75a0d32ad30cc248d88f81032ab ;; \
	  linux-arm64/go1.27.*) sha=ee7ec5f3453d15ddf106fae5a4d6c71737712348a979d1fe9cd52ec7ea299bae ;; \
	  darwin-amd64/go1.27.*) sha=a5667c1c3536be1740133213e1e822bfb8f0d98ea12903174d6d5f635e4ed68d ;; \
	  darwin-arm64/go1.27.*) sha=5ef5f36a7147e91dc58ef9ef4d11bb7bad5ead0c76eb6c01327a73c641d1dcc3 ;; \
	  *) sha= ;; \
	esac; \
	if [ -n "$$sha" ]; then \
	  mkdir -p "$(GOPATH)/bin"; \
	  stage=$$(mktemp -d "$(GOPATH)/bin/.golangci-lint.XXXXXX"); \
	  trap 'rm -rf "$$stage"' EXIT; \
	  trap 'exit 130' INT; trap 'exit 143' TERM; \
	  archive="golangci-lint-2.14.0-$$platform"; \
	  if MO_DOWNLOAD_ATTEMPTS=1 MO_DOWNLOAD_RETRY_ROUNDS=1 MO_DOWNLOAD_MAX_TIME_SECONDS=60 \
	     thirdparties/download "https://github.com/golangci/golangci-lint/releases/download/v2.14.0/$$archive.tar.gz" "$$sha" "$$stage/archive.tar.gz" && \
	     tar -xzf "$$stage/archive.tar.gz" -C "$$stage" "$$archive/golangci-lint"; then \
	    chmod 0755 "$$stage/$$archive/golangci-lint"; \
	    mv -f "$$stage/$$archive/golangci-lint" "$(GOPATH)/bin/golangci-lint"; \
	    exit 0; \
	  fi; \
	  echo 'Prebuilt golangci-lint unavailable; installing the pinned version from source' >&2; \
	fi; \
	GOBIN="$(GOPATH)/bin" go install github.com/golangci/golangci-lint/v2/cmd/golangci-lint@v2.14.0
	@GOBIN="$(GOPATH)/bin" go install github.com/matrixorigin/linter/cmd/molint@v0.0.0-20261210100828-691ad5e4849a
	@GOBIN="$(GOPATH)/bin" go install github.com/apache/skywalking-eyes/cmd/license-eye@v0.4.0

FRONTEND_MOCKGEN = $(CGO_OPTS) CGO_LDFLAGS="-L$(THIRDPARTIES_INSTALL_DIR)/lib -L$(CGO_DIR) -Wl,-rpath,$(CGO_DIR) -Wl,-rpath,$(THIRDPARTIES_INSTALL_DIR)/lib" GOWORK=off $(GOPATH)/bin/mockgen -build_flags="$(GO_MODULE_MODE)"

.PHONY: generate-frontend-mocks
# Reflection mode selects the interfaces actually used by these shared mocks.
generate-frontend-mocks: cgo
	@if [ "$$($(GOPATH)/bin/mockgen -version 2>/dev/null)" != v1.6.0 ]; then \
		GOBIN="$(GOPATH)/bin" go install github.com/golang/mock/mockgen@v1.6.0; \
	fi
	$(FRONTEND_MOCKGEN) -destination pkg/frontend/test/engine_mock.go -package mock_frontend github.com/matrixorigin/matrixone/pkg/vm/engine ChangesHandle,Relation,Reader,Database,Engine
	$(FRONTEND_MOCKGEN) -destination pkg/frontend/test/txn_mock.go -package mock_frontend github.com/matrixorigin/matrixone/pkg/txn/client TxnClient,TxnOperator,Workspace
	$(FRONTEND_MOCKGEN) -destination pkg/frontend/test/types_mock.go -package mock_frontend github.com/matrixorigin/matrixone/pkg/frontend ComputationRunner,ComputationWrapper,ExecResult,BackgroundExec
	$(FRONTEND_MOCKGEN) -destination pkg/frontend/test/incrservice_mock.go -package mock_frontend github.com/matrixorigin/matrixone/pkg/incrservice AutoIncrementService
	$(FRONTEND_MOCKGEN) -destination pkg/frontend/test/mock_lock/types.go -package mock_lock github.com/matrixorigin/matrixone/pkg/lockservice LockService
	$(FRONTEND_MOCKGEN) -destination pkg/frontend/test/mock_moserver/server_mock.go -package mock_moserver github.com/matrixorigin/matrixone/pkg/frontend Server
	$(FRONTEND_MOCKGEN) -destination pkg/frontend/test/mock_shard/types.go -package mock_shard github.com/matrixorigin/matrixone/pkg/shardservice ShardService
	$(FRONTEND_MOCKGEN) -destination pkg/frontend/test/mock_task/types.go -package mock_task github.com/matrixorigin/matrixone/pkg/taskservice TaskRunner

.PHONY: static-check static-check-analysis static-check-golangci
GOLANGCI_LINT_CONCURRENCY ?=
GOLANGCI_LINT_CONCURRENCY_FLAG := $(if $(strip $(GOLANGCI_LINT_CONCURRENCY)),--concurrency $(strip $(GOLANGCI_LINT_CONCURRENCY)))
STATIC_CHECK_ENV = $(CGO_OPTS)
STATIC_CHECK_GO_CONCURRENCY := $(strip $(GOLANGCI_LINT_CONCURRENCY))
ifneq ($(filter-out 0,$(strip $(GOLANGCI_LINT_CONCURRENCY))),)
ifeq ($(GITHUB_ACTIONS),true)
# Bound package builds independently of golangci-lint analysis workers.
STATIC_CHECK_GO_CONCURRENCY := 2
# molint and its compiler children inherit this per-process soft target.
STATIC_CHECK_MOLINT_ENV := GOMEMLIMIT=2GiB
# The analyzers read Go export data. CI can omit DWARF from MatrixOne archives.
STATIC_CHECK_CI_GCFLAGS := -gcflags=github.com/matrixorigin/matrixone/...=-dwarf=false
endif
STATIC_CHECK_ENV += GOFLAGS="$(strip $(STATIC_CHECK_CI_GCFLAGS) $$(go env GOFLAGS) -p=$(STATIC_CHECK_GO_CONCURRENCY))"
endif
STATIC_CHECK_PACKAGES ?= ./...
STATIC_CHECK_MOLINT = $(STATIC_CHECK_MOLINT_ENV) $(STATIC_CHECK_ENV) molint check $(GO_MODULE_MODE) $(STATIC_CHECK_PACKAGES)
STATIC_CHECK_GOLANGCI = $(STATIC_CHECK_ENV) golangci-lint run -v $(GOLANGCI_LINT_CONCURRENCY_FLAG) -c .golangci.yml $(STATIC_CHECK_PACKAGES)
static-check: override STATIC_CHECK_PACKAGES = ./...
static-check: config err-check native-boundary-check
	$(STATIC_CHECK_MOLINT)
	$(CGO_OPTS) license-eye -c .licenserc.yml header check
	$(CGO_OPTS) license-eye -c .licenserc.yml dep check
	$(STATIC_CHECK_GOLANGCI)

# PR CI selects complete affected packages using the verified Go test/import
# graph. Local use and CI hosts without Node retain the full checks.
# Both analyzers consume the same package list and their failures stay fatal.
static-check-analysis: err-check
	@set -e; packages='./...'; \
	if [ "$${GITHUB_ACTIONS:-}" = true ] && command -v node >/dev/null 2>&1; then \
		packages=$$($(STATIC_CHECK_ENV) node .github/ci/static-analysis.cjs); \
	else \
		if [ "$${GITHUB_ACTIONS:-}" = true ]; then \
			echo "SCA selection: full graph (Node unavailable on PATH in CI)" >&2; \
		else \
			echo "SCA selection: full graph (local invocation)" >&2; \
		fi; \
		$(MAKE) --no-print-directory config; \
	fi; \
	$(MAKE) --no-print-directory static-check-selected STATIC_CHECK_PACKAGES="$$packages"

.PHONY: static-check-selected
static-check-selected:
	$(STATIC_CHECK_MOLINT)
	$(STATIC_CHECK_GOLANGCI)

# Local fast path: analyze the packages affected by changes (committed, staged,
# unstaged and untracked) since the merge base with STATIC_CHECK_BASE, using the
# same selection as PR CI. Not a merge gate; run static-check for that.
STATIC_CHECK_BASE ?= $(shell git rev-parse --verify -q upstream/main >/dev/null && echo upstream/main || echo origin/main)
.PHONY: static-check-changed
static-check-changed: err-check
	@set -e; packages=$$(SCA_LOCAL_BASE='$(STATIC_CHECK_BASE)' $(STATIC_CHECK_ENV) node .github/ci/static-analysis.cjs); \
	$(MAKE) --no-print-directory static-check-selected STATIC_CHECK_PACKAGES="$$packages"

# Trusted cache producers only need to populate golangci-lint's analysis
# cache. This is not a reduced validation gate; PR and local SCA continue to
# use static-check-analysis or static-check above.
static-check-golangci: override STATIC_CHECK_PACKAGES = ./...
# The standalone cache producer builds the whole graph from an empty Go cache.
static-check-golangci: STATIC_CHECK_GO_CONCURRENCY = $(strip $(GOLANGCI_LINT_CONCURRENCY))
static-check-golangci:
	$(STATIC_CHECK_GOLANGCI)

fmtErrs = $(shell grep -onr 'fmt.Errorf' pkg/ --exclude-dir=.git --exclude-dir=vendor \
				--exclude=*.pb.go --exclude=*_test.go --exclude=system_vars.go --exclude=Makefile)
errNews = $(shell grep -onr 'errors.New' pkg/ --exclude-dir=.git --exclude-dir=vendor \
				--exclude=*.pb.go --exclude=*_test.go --exclude=system_vars.go --exclude=Makefile)
withTimeout = $(shell grep -onr 'context\.WithTimeout[^C]' pkg/ --exclude-dir=.git --exclude-dir=vendor \
				--exclude=*.pb.go --exclude=*_test.go --exclude=system_vars.go --exclude=Makefile)
withDeadline = $(shell grep -onr 'context\.WithDeadline[^C]' pkg/ --exclude-dir=.git --exclude-dir=vendor \
				--exclude=*.pb.go --exclude=*_test.go --exclude=system_vars.go --exclude=Makefile)


# Expand each scan only when err-check runs, not for every Make invocation.
# Passing the results to a function also evaluates each scan just once.
define report-err-check
$(if $(strip $(1)$(2)),\
  $(if $(strip $(1)),$(warning 'fmt.Errorf()' is found.)$(warning One of 'fmt.Errorf()' is called at: $(firstword $(1))))\
  $(if $(strip $(2)),$(warning 'errors.New()' is found.)$(warning One of 'errors.New()' is called at: $(firstword $(2))))\
  $(if $(strip $(3)),$(warning 'context.WithTimeout' is found.)$(warning One of 'context.WithTimeout' is called at: $(firstword $(3))))\
  $(if $(strip $(4)),$(warning 'context.WithDeadline' is found.)$(warning One of 'context.WithDeadline' is called at: $(firstword $(4))))\
  $(error Use moerr instead.),\
  $(info Does not find 'fmt.Errorf()', 'errors.New()','context.WithTimeout' and 'context.WithDeadline'))
endef

.PHONY: err-check
# Only pkg/common/malloc uses cgo; other native calls go through pkg/common/xcall (#34224).
.PHONY: native-boundary-check
native-boundary-check:
	go run ./optools/check-native-boundary

err-check:
	$(call report-err-check,$(fmtErrs),$(errNews),$(withTimeout),$(withDeadline))
