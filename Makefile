# Host library, façades, tests and examples. The DOCA transport is
# `src/transport/` (its own Meson project, the authority on transport sources);
# the host library compiles the host-side subset listed in TRANSPORT_SRCS so it
# builds with plain make on any host that has the DOCA headers.
CC ?= cc
CXX ?= c++
PYTHON ?= python3
BUILD := build
LIBDIR := $(BUILD)/lib
BINDIR := $(BUILD)/bin
ABI_MAJOR := 6
TRANSPORT := src/transport
DOCA_INC := /opt/mellanox/doca/include
# The library runs no DPA: Comch and registered memory only.
LIB_DOCA_LIBS := $(shell pkg-config --libs doca-common doca-comch libcrypto)
HOST_CFLAGS := -std=gnu11 -O2 -g -Wall -Wextra -D_GNU_SOURCE -DDOCA_ALLOW_EXPERIMENTAL_API \
    -Iinclude -I. -I$(TRANSPORT)/common -I$(TRANSPORT)/control -I$(TRANSPORT)/dpu -I$(TRANSPORT)/host -I$(TRANSPORT)/peer -I$(DOCA_INC)
# The transport sources of the host library. Keep in step with
# src/transport/meson.build.
TRANSPORT_SRCS := $(TRANSPORT)/common/doca_util.c \
    $(addprefix $(TRANSPORT)/host/,comch_client.c channel.c registration_client.c)
TRANSPORT_HDRS := $(wildcard $(TRANSPORT)/common/*.h $(TRANSPORT)/control/*.h $(TRANSPORT)/host/*.h $(TRANSPORT)/dpu/*.h $(TRANSPORT)/peer/*.h)
CORE_SRCS := $(addprefix src/core/,dmesh_core.c send_stream.c flow.c service_resolve.c)
CORE_HDRS := $(wildcard include/dpumesh/*.h src/core/*.h) $(TRANSPORT)/host/channel.h
LIB_SRCS := $(CORE_SRCS) $(TRANSPORT_SRCS)
EXAMPLES := hello_dpumesh hello_dpumesh_server tcp_echo tcp_client

.PHONY: all lib examples clean
all: lib

lib: $(LIBDIR)/libdpumesh.so.$(ABI_MAJOR) $(LIBDIR)/libdpumesh_preload.so $(BINDIR)/dpumesh-functions

$(LIBDIR) $(BINDIR):
	mkdir -p $@

# Calls within the library bind directly and calls into libc and DOCA go
# through the GOT without a PLT stub; the exported symbols are unchanged.
LIB_CFLAGS := -fno-plt -fno-semantic-interposition
LIB_LDFLAGS := -Wl,-Bsymbolic-functions

$(LIBDIR)/libdpumesh.so.$(ABI_MAJOR): $(LIB_SRCS) $(CORE_HDRS) $(TRANSPORT_HDRS) | $(LIBDIR)
	$(CC) $(HOST_CFLAGS) $(LIB_CFLAGS) -fPIC -shared -Wl,-soname,libdpumesh.so.$(ABI_MAJOR) -Wl,--no-undefined \
	    $(LIB_LDFLAGS) $(LIB_SRCS) -pthread $(LIB_DOCA_LIBS) -o $@
	ln -sfn libdpumesh.so.$(ABI_MAJOR) $(LIBDIR)/libdpumesh.so

# The host functions and their vhca ids, for the node's DRA driver.
$(BINDIR)/dpumesh-functions: $(TRANSPORT)/host/function_list.c | $(BINDIR)
	$(CC) $(HOST_CFLAGS) $< $(LIB_DOCA_LIBS) -o $@

$(LIBDIR)/libdpumesh_preload.so: src/facade/dmesh_preload.c $(LIBDIR)/libdpumesh.so.$(ABI_MAJOR)
	$(CC) $(HOST_CFLAGS) -U_FILE_OFFSET_BITS -fPIC -shared $< -L$(LIBDIR) -ldpumesh -ldl -pthread -o $@

examples: lib $(addprefix $(BINDIR)/,$(EXAMPLES))

$(BINDIR)/hello_dpumesh $(BINDIR)/hello_dpumesh_server: $(BINDIR)/%: examples/native/%.c $(LIBDIR)/libdpumesh.so.$(ABI_MAJOR) | $(BINDIR)
	$(CC) $(HOST_CFLAGS) $< -L$(LIBDIR) -ldpumesh -Wl,-rpath,$(abspath $(LIBDIR)) -lpthread -o $@

$(BINDIR)/tcp_echo $(BINDIR)/tcp_client: $(BINDIR)/%: examples/preload/%.c | $(BINDIR)
	$(CC) $(HOST_CFLAGS) $< -lpthread -o $@

# The DMA benchmark (dpumesh_host over this library) is bench/dma_bench, a meson
# project that links build/lib/libdpumesh.so: run `make lib` first.

include tests/tests.mk

clean:
	rm -rf $(BUILD)
