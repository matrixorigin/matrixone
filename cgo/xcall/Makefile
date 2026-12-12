# The XCall SDK: xcall_sdk.so, loaded by mo-service with purego.
# See docs/sql/xcall-sdk.md. Nothing here links into Go.

UNAME_M := $(shell uname -m)
UNAME_S := $(shell uname -s)
CC ?= gcc
XC_CC = $(CC)

# Same optimization as the kernels had in libmo; the result's domain is
# checked in Go, so IEEE strictness is not needed here.
OPT_LV := -O3 -ffast-math -ftree-vectorize -funroll-loops
CFLAGS = -std=c11 -g $(OPT_LV) -Wall -Werror -fPIC -fvisibility=hidden
OBJS := xcall_sdk.o l2distance.o xcall_test_kernels.o
LDFLAGS := -lm
TARGET_LIB := xcall_sdk.so

ifeq ($(UNAME_S),Darwin)
	TARGET_LIB := xcall_sdk.dylib
	LDFLAGS += -dynamiclib -install_name @rpath/$(TARGET_LIB)
else
	LDFLAGS += -shared
endif

ifeq ($(UNAME_M), x86_64)
	CFLAGS += -march=haswell
endif

ifeq ($(MO_CL_CUDA),1)
	include ../gpu-toolchain.mk
	XC_CC = $(MO_GPU_NVCC) -ccbin $(MO_GPU_CXX)
	CFLAGS = -m64 -Xcompiler -fPIC -Xcompiler -fvisibility=hidden -DMO_CL_CUDA $(MO_GPU_CFLAGS) -O3
	OBJS += l2distance_cuda.o
	CUDA_OBJS := ../cuda/cuda.o
	LDFLAGS += $(MO_GPU_LDFLAGS) -ldl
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
	$(XC_CC) $(OBJS) $(CUDA_OBJS) $(LDFLAGS) -o $@

%.o: %.c xcall_sdk.h xcall_types.h l2distance.h xcall_cuda.h
	$(XC_CC) $(CFLAGS) -c $< -o $@

debug: override OPT_LV := -O0
# CFLAGS given on the command line (passed down from ../Makefile too) replace
# the default, so strip their optimization flags as ../Makefile does.
debug: override CFLAGS := $(filter-out -O% -ffast-math -ftree-vectorize -funroll-loops,$(CFLAGS)) -O0
debug: all

clean:
	rm -f *.o *.so *.dylib
