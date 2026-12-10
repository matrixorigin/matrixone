DEBUG_OPT :=
UNAME_M := $(shell uname -m)
UNAME_S := $(shell uname -s)
CC ?= gcc
MO_CGO_CC = $(CC)

# Fast math: these kernels do not depend on IEEE strictness. The XCall
# kernels live in xcall/ and build into xcall_sdk.so, not libmo.
OPT_LV := -O3 -ffast-math -ftree-vectorize -funroll-loops
# Keep these recursive so the debug target's target-specific OPT_LV reaches
# prerequisites. Immediate expansion here silently turned `make debug` back
# into an optimized -O3 build while provenance advertised cpu-debug.
COMMON_CFLAGS = -g $(OPT_LV) -Wall -Werror -fPIC -I../thirdparties/install/include
CFLAGS = -std=c11 $(COMMON_CFLAGS)
OBJS := usearchex.o bloom.o croaring.o cbitmap.o sorted64.o
CUDA_OBJS :=
LDFLAGS := -L../thirdparties/install/lib -lusearch_c -lroaring
TARGET_LIB := libmo.so

ifeq ($(UNAME_S),Darwin)
	TARGET_LIB := libmo.dylib
	LDFLAGS += -dynamiclib -undefined dynamic_lookup -install_name @rpath/$(TARGET_LIB)
else
	LDFLAGS += -shared
endif

ifeq ($(UNAME_M), x86_64)
	CFLAGS += -march=haswell
endif

ifeq ($(MO_CL_CUDA),1)
	include gpu-toolchain.mk
	MO_CGO_CC = $(MO_GPU_NVCC) -ccbin $(MO_GPU_CXX)
	CFLAGS = -m64 -Xcompiler -fPIC -gencode arch=compute_75,code=sm_75 -gencode arch=compute_80,code=sm_80 -gencode arch=compute_86,code=sm_86 -gencode arch=compute_89,code=sm_89 -gencode arch=compute_90,code=sm_90 -gencode arch=compute_90,code=compute_90
	CFLAGS += -I../thirdparties/install/include -DMO_CL_CUDA $(MO_GPU_CFLAGS)
	# cuda/cuda.o (the XCall l2 launcher) is built here but linked into
	# xcall/xcall_sdk.so, not libmo.
	CUDA_OBJS += cuda/cuda.o
	# Explicitly include all needed libraries for shared library linking
	CUDA_LDFLAGS := $(MO_GPU_LDFLAGS) -ldl -lrmm
	LDFLAGS += $(CUDA_LDFLAGS)
endif

.PHONY: all clean test debug cuda_objs cuvs_objs xcall_sdk

# Pin the default goal: the cuda_objs/cuvs_objs targets below are defined before
# `all`, so without this `make` (no explicit target) would build cuda_objs first
# and leave libmo.so/libmo.a unbuilt (-> the top build fails with "cannot find -lmo").
.DEFAULT_GOAL := all

ifeq ($(MO_CL_CUDA),1)
# Each sub-make owns its objects. Use its actual output timestamp to decide
# whether libmo needs relinking after the sub-make has checked its inputs.
cuda_objs:
	$(MAKE) -C cuda $(if $(filter debug,$(DEBUG_OPT)),dbg=1)
cuvs_objs:
	$(MAKE) -C cuvs $(if $(filter debug,$(DEBUG_OPT)),debug)
cuda/cuda.o: cuda_objs ;
cuvs/libmocuvs.so: cuvs_objs ;
LIB_PREREQS := $(OBJS) cuda/cuda.o cuvs/libmocuvs.so
else
LIB_PREREQS := $(OBJS)
endif

all: $(TARGET_LIB) libmo.a xcall_sdk

# The XCall SDK, loaded by mo-service with purego; see docs/sql/xcall-sdk.md.
xcall_sdk: $(LIB_PREREQS)
	$(MAKE) -C xcall $(if $(filter debug,$(DEBUG_OPT)),debug)

$(TARGET_LIB): $(LIB_PREREQS)
ifeq ($(MO_CL_CUDA),1)
	$(MO_CGO_CC) $(OBJS) cuvs/*.o $(LDFLAGS) -o $@
else
	$(MO_CGO_CC) $(OBJS) $(LDFLAGS) -o $@
endif

libmo.a: $(LIB_PREREQS)
ifeq ($(MO_CL_CUDA),1)
	ar -rcs $@ $(OBJS) cuvs/*.o
else
	ar -rcs $@ $(OBJS)
endif

%.o: %.c
	$(MO_CGO_CC) $(CFLAGS) -c $< -o $@

test: $(TARGET_LIB)
	$(MAKE) -C test

debug: override OPT_LV := -O0
debug: override CFLAGS := $(filter-out -O% -ffast-math -ftree-vectorize -funroll-loops,$(CFLAGS)) -O0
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
