UNAME_M := $(shell uname -m)
UNAME_S := $(shell uname -s)

# The native code MatrixOne builds here, none of it linked into Go on a CPU
# build:
#   xcall/  the XCall SDK, xcall_sdk.so, loaded by mo-service with purego. It
#           also carries the usearch filtered search (xcall/usearch_search.c).
#   cuda/   (MO_CL_CUDA=1) the XCall CUDA launcher, linked into xcall_sdk.so.
#   cuvs/   (MO_CL_CUDA=1) libmocuvs.so, the cuVS indexes pkg/cuvs links.
# membership.h is the doc_id membership layout both usearch and cuVS read.

.PHONY: all clean debug cuda_objs cuvs_objs xcall_sdk

.DEFAULT_GOAL := all

ifeq ($(MO_CL_CUDA),1)
# Each sub-make owns its outputs and decides what to rebuild.
cuda_objs:
	$(MAKE) -C cuda $(if $(filter debug,$(DEBUG_OPT)),dbg=1)
cuvs_objs:
	$(MAKE) -C cuvs $(if $(filter debug,$(DEBUG_OPT)),debug)
XCALL_PREREQS := cuda_objs
all: cuvs_objs xcall_sdk
else
XCALL_PREREQS :=
all: xcall_sdk
endif

# The XCall SDK; see docs/sql/xcall-sdk.md.
xcall_sdk: $(XCALL_PREREQS)
	$(MAKE) -C xcall $(if $(filter debug,$(DEBUG_OPT)),debug)

debug: override DEBUG_OPT := debug
debug: all

clean:
	rm -f *.o *.a *.so *.dylib
	$(MAKE) -C xcall clean
# Accelerator transitions must clean the generation being left, not only the
# mode requested by the next build. Select by the supported GPU host platform,
# not MO_CL_CUDA: a CPU invocation may be leaving a GPU generation.
ifneq ($(filter Linux_x86_64 Linux_aarch64 Linux_arm64,$(UNAME_S)_$(UNAME_M)),)
	$(MAKE) -C cuda clean
	$(MAKE) -C cuvs clean
endif
