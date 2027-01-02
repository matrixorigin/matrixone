# The XCall SDK: xcall_sdk.so, loaded by mo-service with purego.
# See docs/sql/xcall-sdk.md. Nothing here links into Go.
#
# It also carries the usearch filtered search (usearch_search.c), so it links
# libusearch_c. Its run path finds that library beside it (lib/ of an install)
# or in the source tree's thirdparties; a process that already loaded
# libusearch_c (mo-service does) shares that copy by soname.

UNAME_M := $(shell uname -m)
UNAME_S := $(shell uname -s)
CC ?= gcc
XC_CC = $(CC)

# The kernels' optimization; the result's domain is
# checked in Go, so IEEE strictness is not needed here.
OPT_LV := -O3 -ffast-math -ftree-vectorize -funroll-loops
THIRDPARTY_DIR := ../../thirdparties/install
# xcall_include/ holds the SDK's headers, shipped beside the library for
# LANGUAGE LIB authors and the JIT (xcall_jit.c).
CFLAGS = -std=c11 -g $(OPT_LV) -Wall -Werror -fPIC -fvisibility=hidden -Ixcall_include -I$(THIRDPARTY_DIR)/include
# Strict IEEE arithmetic, for the objects that need it.
IEEE_CFLAGS := -fno-fast-math -ffp-contract=off
OBJS := xcall_sdk.o l2distance.o xcall_test_kernels.o usearch_search.o pbitmap.o xcall_jit.o
LDFLAGS := -lm -ldl -lpthread -L$(THIRDPARTY_DIR)/lib -lusearch_c -lpbitmap
TARGET_LIB := xcall_sdk.so

ifeq ($(UNAME_S),Darwin)
	TARGET_LIB := xcall_sdk.dylib
	LDFLAGS += -dynamiclib -install_name @rpath/$(TARGET_LIB)
	RPATH_FLAGS := -Wl,-rpath,@loader_path -Wl,-rpath,@loader_path/$(THIRDPARTY_DIR)/lib
else
	LDFLAGS += -shared
	RPATH_FLAGS := -Wl,-rpath,'$$ORIGIN' -Wl,-rpath,'$$ORIGIN/$(THIRDPARTY_DIR)/lib'
endif

ifeq ($(UNAME_M), x86_64)
	CFLAGS += -march=haswell
endif

ifeq ($(MO_CL_CUDA),1)
	include ../gpu-toolchain.mk
	XC_CC = $(MO_GPU_NVCC) -ccbin $(MO_GPU_CXX)
	CFLAGS = -m64 -Xcompiler -fPIC -Xcompiler -fvisibility=hidden -DMO_CL_CUDA $(MO_GPU_CFLAGS) -O3 -Ixcall_include -I$(THIRDPARTY_DIR)/include
	# nvcc rejects the host compiler's options unless they follow -Xcompiler.
	IEEE_CFLAGS := $(addprefix -Xcompiler ,$(IEEE_CFLAGS))
	OBJS += l2distance_cuda.o
	CUDA_OBJS := ../cuda/cuda.o
	LDFLAGS += $(MO_GPU_LDFLAGS) -ldl
	RPATH_FLAGS := -Xlinker -rpath -Xlinker '$$ORIGIN' -Xlinker -rpath -Xlinker '$$ORIGIN/$(THIRDPARTY_DIR)/lib'
endif

.PHONY: all clean debug cuda_objs
.DEFAULT_GOAL := all

all: $(TARGET_LIB)

ifeq ($(MO_CL_CUDA),1)
cuda_objs:
	$(MAKE) -C ../cuda
../cuda/cuda.o: cuda_objs ;
endif

$(TARGET_LIB): $(OBJS) $(CUDA_OBJS)
	$(XC_CC) $(OBJS) $(CUDA_OBJS) $(LDFLAGS) $(RPATH_FLAGS) -o $@

# A clean recursive make -n enters xcall before thirdparties installs pbitmap.h.
# Track the installed header for pbitmap.c and for usearch_search.c via membership.h.
pbitmap.o usearch_search.o: $(wildcard $(THIRDPARTY_DIR)/include/pbitmap.h)
# Preserve subnormals and IEEE comparisons in the exact membership heap.
usearch_search.o: override CFLAGS += $(IEEE_CFLAGS)

%.o: %.c xcall_include/xcall_sdk.h xcall_include/xcall_types.h l2distance.h xcall_cuda.h xcall_usearch.h ../membership.h
	$(XC_CC) $(CFLAGS) -c $< -o $@

debug: override OPT_LV := -O0
# CFLAGS given on the command line (passed down from ../Makefile too) replace
# the default, so strip their optimization flags as ../Makefile does.
debug: override CFLAGS := $(filter-out -O% -ffast-math -ftree-vectorize -funroll-loops,$(CFLAGS)) -O0
debug: all

clean:
	rm -f *.o *.so *.dylib
