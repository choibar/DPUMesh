# Host library, façades, tests and examples. The DOCA transport is
# `src/transport/` (its own Meson project, the authority on transport sources);
# the host library compiles the host-side subset listed in TRANSPORT_SRCS so it
# builds with plain make on any host that has the DOCA headers.
CC ?= cc
CXX ?= c++
PYTHON ?= python3
BUILD := build
LIBDIR := $(BUILD)/lib
TESTDIR := $(BUILD)/test
BINDIR := $(BUILD)/bin
ABI_MAJOR := 6
TRANSPORT := src/transport
DOCA_INC := /opt/mellanox/doca/include
# The library runs no DPA: Comch and registered memory only. Tests that
# compile DPU sources link the DPA libraries too.
LIB_DOCA_LIBS := $(shell pkg-config --libs doca-common doca-comch libcrypto)
DOCA_LIBS := $(shell pkg-config --libs doca-common doca-comch doca-dpa libflexio libcrypto libssl)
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
CONTROL_SRCS := $(addprefix $(TRANSPORT)/control/,peer_authority.c peer_topology.c peer_identity.c local_control_session.c)
PEER_LAYOUT_TESTS := peer_rdma_layout_test peer_rdma_layout_2_1_test peer_rdma_layout_8_8_test peer_rdma_layout_129_16_test
DPU_TESTS := dispatcher_test session_test worker_test forward_test reverse_test dpa_runtime_test
PEER_TESTS := peer_node_pool_multi_test peer_node_pool_test peer_imm_bootstrap_test peer_dpa_runtime_test \
    $(PEER_LAYOUT_TESTS) peer_write_completion_dpa_test peer_dmesh4_test peer_write_completion_test \
    peer_connection_test peer_channel_retire_test peer_authority_test peer_function_test
HOST_TESTS := flow_test service_resolve_test native_writable_test native_polling_test native_loss_test \
    native_core_transport_test native_listen_test native_api_contract_test preload_api_contract_test \
    session_protocol_test channel_session_test channel_flow_wake_test comch_client_test
C_TESTS := $(HOST_TESTS) $(DPU_TESTS) $(PEER_TESTS)
EXAMPLES := hello_dpumesh hello_dpumesh_server tcp_echo tcp_client

.PHONY: all lib test test-native-headers test-abi test-peer-config test-peer-node-pool test-peer-node-backend examples clean
all: lib

lib: $(LIBDIR)/libdpumesh.so.$(ABI_MAJOR) $(LIBDIR)/libdpumesh_preload.so $(BINDIR)/dpumesh-functions

$(LIBDIR) $(TESTDIR) $(BINDIR):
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

test: test-native-headers $(addprefix $(TESTDIR)/,$(C_TESTS)) test-peer-config test-abi
	@set -e; for test in $(C_TESTS); do $(TESTDIR)/$$test; done
	$(TESTDIR)/peer_node_pool_test --quarantine
	$(TESTDIR)/peer_node_pool_multi_test 1
	$(TESTDIR)/peer_node_pool_multi_test 4
	$(TESTDIR)/peer_node_pool_multi_test 16 --mismatch
	$(TESTDIR)/peer_node_pool_multi_test 15 --bidirectional
	CC="$(CC)" $(PYTHON) tests/forward_kernel_test.py
	$(PYTHON) tests/peer_fence_stats_test.py
	$(PYTHON) tests/controller_function_test.py
	PYTHONPATH=. $(PYTHON) tests/native_registration_test.py
	PYTHONPATH=. $(PYTHON) tests/node_pool_controller_test.py
	CC="$(CC)" $(PYTHON) tests/reverse_kernel_test.py

test-native-headers:
	CC="$(CC)" CXX="$(CXX)" $(PYTHON) tests/native_header_contract_test.py

# Independent node-H2 fixture; no DOCA device or transport archive is needed.
test-peer-node-pool:
	cd linkerd2-proxy && cargo test -p dmesh-node-pool --locked

# Local mock-only migration/failure isolation; no SSH or DOCA device access.
.PHONY: test-peer-migration
test-peer-migration: $(addprefix $(TESTDIR)/,peer_node_pool_multi_test peer_node_pool_test dispatcher_test peer_dmesh4_test)
	$(TESTDIR)/peer_node_pool_test
	$(TESTDIR)/peer_node_pool_test --quarantine
	$(TESTDIR)/peer_node_pool_multi_test 1
	$(TESTDIR)/peer_node_pool_multi_test 4
	$(TESTDIR)/peer_node_pool_multi_test 16
	$(TESTDIR)/dispatcher_test
	$(TESTDIR)/peer_dmesh4_test
	cd linkerd2-proxy && cargo test -p linkerd-proxy-http --lib --locked --offline migration_drains_rpc_without_closing_shared_h2

# Requires the DOCA SDK and prebuilt src/transport/build archives; opens no device.
test-peer-node-backend:
	cd linkerd2-proxy && cargo test -p dmesh-doca --lib --locked

test-abi: lib
	sh tests/abi_contract_test.sh $(LIBDIR)/libdpumesh.so.$(ABI_MAJOR) $(LIBDIR)/libdpumesh_preload.so $(ABI_MAJOR)

$(TESTDIR)/peer_rdma_layout_2_1_test: PEER_LAYOUT_FLAGS := -DPEER_RDMA_CLUSTER_NODES=2u -DPEER_RDMA_MAX_WORKERS=1u
$(TESTDIR)/peer_rdma_layout_8_8_test: PEER_LAYOUT_FLAGS := -DPEER_RDMA_CLUSTER_NODES=8u -DPEER_RDMA_MAX_WORKERS=8u
$(TESTDIR)/peer_rdma_layout_129_16_test: PEER_LAYOUT_FLAGS := -DPEER_RDMA_CLUSTER_NODES=129u -DPEER_RDMA_MAX_WORKERS=16u
$(addprefix $(TESTDIR)/,$(PEER_LAYOUT_TESTS)): tests/peer_rdma_layout_test.c $(TRANSPORT)/peer/peer_pair_transport.c $(TRANSPORT_HDRS) $(TRANSPORT)/peer/device/peer_write_imm_dpa_internal.h | $(TESTDIR)
	$(CC) $(HOST_CFLAGS) -U_GNU_SOURCE $(PEER_LAYOUT_FLAGS) -Werror -ffunction-sections -fdata-sections $< -Wl,--gc-sections -o $@

test-peer-config: $(TRANSPORT)/peer/peer_config.h | $(TESTDIR)
	$(CC) $(HOST_CFLAGS) -x c -fsyntax-only $<
	@set -e; for setting in PEER_RDMA_CLUSTER_NODES=1u PEER_RDMA_CLUSTER_NODES=130u PEER_RDMA_MAX_WORKERS=0u PEER_RDMA_MAX_WORKERS=17u; do \
	    if $(CC) $(HOST_CFLAGS) -D$$setting -x c -fsyntax-only $< >$(TESTDIR)/peer_config_invalid.log 2>&1; then \
	        echo "invalid peer configuration accepted: $$setting" >&2; exit 1; \
	    fi; \
	done

$(TESTDIR)/peer_imm_bootstrap_test: tests/peer_imm_bootstrap_test.c $(TRANSPORT)/peer/peer_carrier_write_imm.c $(TRANSPORT_HDRS) | $(TESTDIR)
	$(CC) $(HOST_CFLAGS) -U_GNU_SOURCE -Werror -ffunction-sections -fdata-sections $< -Wl,--gc-sections -libverbs -o $@

$(TESTDIR)/peer_dpa_runtime_test: tests/peer_dpa_runtime_test.c $(TRANSPORT)/peer/device/peer_runtime.c $(TRANSPORT_HDRS) $(wildcard tests/support/dpa_sdk/*.h) | $(TESTDIR)
	$(CC) -Itests/support/dpa_sdk $(HOST_CFLAGS) -Werror $< -o $@

$(TESTDIR)/peer_write_completion_dpa_test: tests/peer_write_completion_dpa_test.c $(TRANSPORT)/peer/device/peer_write_imm_dpa.c $(TRANSPORT)/peer/peer_write_imm_dpa.c $(TRANSPORT_HDRS) $(wildcard tests/support/dpa_sdk/*.h) $(TRANSPORT)/peer/device/peer_write_imm_dpa_internal.h | $(TESTDIR)
	$(CC) -Itests/support/dpa_sdk $(HOST_CFLAGS) $(WRITE_COMPLETION_TEST_CFLAGS) -Werror -ffunction-sections -fdata-sections $< -Wl,--gc-sections -o $@

$(TESTDIR)/peer_write_completion_test: tests/peer_write_completion_test.c $(TRANSPORT)/peer/peer_carrier_write_imm.c $(TRANSPORT)/peer/peer_write_imm_dpa.c $(TRANSPORT_HDRS) $(TRANSPORT)/peer/device/peer_write_imm_dpa_internal.h | $(TESTDIR)
	$(CC) $(HOST_CFLAGS) -ffunction-sections -fdata-sections $< -Wl,--gc-sections -pthread -o $@

$(TESTDIR)/session_protocol_test: tests/session_protocol_test.c $(TRANSPORT)/common/session_protocol.h | $(TESTDIR)
	$(CC) $(HOST_CFLAGS) $< -o $@

$(TESTDIR)/channel_session_test: tests/channel_session_test.c $(TRANSPORT)/host/channel.c $(TRANSPORT)/common/doca_util.c $(TRANSPORT_HDRS) $(TRANSPORT)/host/registration_client.c | $(TESTDIR)
	$(CC) $(HOST_CFLAGS) -DCHANNEL_REPLY_MS=20 -ffunction-sections -fdata-sections $< $(TRANSPORT)/common/doca_util.c $(TRANSPORT)/host/registration_client.c -Wl,--gc-sections -pthread $(DOCA_LIBS) -o $@

$(TESTDIR)/channel_flow_wake_test: tests/channel_flow_wake_test.c $(TRANSPORT)/host/channel.c $(TRANSPORT)/common/doca_util.c $(TRANSPORT_HDRS) $(TRANSPORT)/host/registration_client.c | $(TESTDIR)
	$(CC) $(HOST_CFLAGS) -ffunction-sections -fdata-sections $< $(TRANSPORT)/common/doca_util.c $(TRANSPORT)/host/registration_client.c -Wl,--gc-sections -pthread $(DOCA_LIBS) -o $@

$(TESTDIR)/comch_client_test: tests/comch_client_test.c $(TRANSPORT)/host/comch_client.c $(TRANSPORT)/common/doca_util.c $(TRANSPORT_HDRS) | $(TESTDIR)
	$(CC) $(HOST_CFLAGS) -ffunction-sections -fdata-sections $< $(TRANSPORT)/common/doca_util.c -Wl,--gc-sections $(DOCA_LIBS) -o $@

# The DPU side (src/transport/dpu). Each test includes the file it tests, links
# the sources named here, and plays the DOCA calls itself: no device is used.
DPU := $(TRANSPORT)/dpu
dispatcher_test_SRCS := $(addprefix $(DPU)/,listeners.c mailbox.c placement.c) $(TRANSPORT)/common/doca_util.c \
    $(addprefix $(TRANSPORT)/peer/,peer_load_balance.c peer_p2c.c) $(CONTROL_SRCS)
session_test_SRCS := $(TRANSPORT)/common/doca_util.c
worker_test_SRCS := $(addprefix $(DPU)/,mailbox.c dpa_runtime.c) $(TRANSPORT)/common/doca_util.c
forward_test_SRCS := $(addprefix $(DPU)/,dpa_thread.c dpa_runtime.c) $(TRANSPORT)/common/doca_util.c
reverse_test_SRCS := $(addprefix $(DPU)/,dpa_thread.c dpa_runtime.c)
$(addprefix $(TESTDIR)/,$(DPU_TESTS)): $(TESTDIR)/%: tests/%.c $(wildcard $(DPU)/*.c) $(TRANSPORT_HDRS) | $(TESTDIR)
	$(CC) $(HOST_CFLAGS) -ffunction-sections -fdata-sections $< $($*_SRCS) -Wl,--gc-sections -pthread $(DOCA_LIBS) -o $@

# These include the source they test and double what is under it: flow_test the
# channel, native_*_test the flows (tests/support/memory_flows.c).
$(TESTDIR)/flow_test: tests/flow_test.c $(CORE_SRCS) $(CORE_HDRS) | $(TESTDIR)
	$(CC) $(HOST_CFLAGS) -ffunction-sections -fdata-sections $< src/core/service_resolve.c -Wl,--gc-sections -pthread -o $@

$(TESTDIR)/native_writable_test: tests/native_writable_test.c tests/support/memory_flows.c $(CORE_SRCS) $(CORE_HDRS) | $(TESTDIR)
	$(CC) $(HOST_CFLAGS) $< src/core/service_resolve.c -pthread -o $@

$(addprefix $(TESTDIR)/,native_api_contract_test native_core_transport_test native_listen_test native_loss_test native_polling_test): \
    $(TESTDIR)/%: tests/%.c tests/support/memory_flows.c $(CORE_SRCS) $(CORE_HDRS) | $(TESTDIR)
	$(CC) $(HOST_CFLAGS) $< src/core/send_stream.c src/core/service_resolve.c -pthread -o $@

$(TESTDIR)/service_resolve_test: tests/service_resolve_test.c src/core/service_resolve.c src/core/service_resolve.h | $(TESTDIR)
	$(CC) $(HOST_CFLAGS) $< -pthread -o $@

$(TESTDIR)/preload_api_contract_test: tests/preload_api_contract_test.c src/facade/dmesh_preload.c $(CORE_HDRS) | $(TESTDIR)
	$(CC) $(HOST_CFLAGS) -ffunction-sections -fdata-sections -Wl,--gc-sections $< -ldl -lpthread -o $@

examples: lib $(addprefix $(BINDIR)/,$(EXAMPLES))

$(BINDIR)/hello_dpumesh $(BINDIR)/hello_dpumesh_server: $(BINDIR)/%: examples/native/%.c $(LIBDIR)/libdpumesh.so.$(ABI_MAJOR) | $(BINDIR)
	$(CC) $(HOST_CFLAGS) $< -L$(LIBDIR) -ldpumesh -Wl,-rpath,$(abspath $(LIBDIR)) -lpthread -o $@

$(BINDIR)/tcp_echo $(BINDIR)/tcp_client: $(BINDIR)/%: examples/preload/%.c | $(BINDIR)
	$(CC) $(HOST_CFLAGS) $< -lpthread -o $@

# The DMA benchmark (dpumesh_host over this library) is apps/dma_bench, a meson
# project that links build/lib/libdpumesh.so: run `make lib` first.

clean:
	rm -rf $(BUILD)

$(TESTDIR)/peer_connection_test: tests/peer_connection_test.c $(TRANSPORT)/peer/peer_connection_io.c $(TRANSPORT)/peer/peer_carrier_write_imm.c $(TRANSPORT)/peer/peer_pair_protocol.c $(TRANSPORT)/peer/peer_control_protocol.c $(TRANSPORT_HDRS) | $(TESTDIR)
	$(CC) $(HOST_CFLAGS) -ffunction-sections -fdata-sections $< $(TRANSPORT)/peer/peer_pair_protocol.c $(TRANSPORT)/peer/peer_control_protocol.c -Wl,--gc-sections -lcrypto -o $@

$(TESTDIR)/peer_dmesh4_test: tests/peer_dmesh4_test.c $(TRANSPORT)/peer/peer_channel.c $(TRANSPORT)/peer/peer_pair_protocol.c $(TRANSPORT)/peer/peer_control_protocol.c $(TRANSPORT_HDRS) | $(TESTDIR)
	$(CC) $(HOST_CFLAGS) -ffunction-sections -fdata-sections $< $(TRANSPORT)/peer/peer_pair_protocol.c $(TRANSPORT)/peer/peer_control_protocol.c -Wl,--gc-sections -lcrypto -o $@

$(TESTDIR)/peer_node_pool_test: tests/peer_node_pool_test.c tests/support/registration_seal.h $(CONTROL_SRCS) $(addprefix $(TRANSPORT)/peer/,peer_tls.c peer_control_protocol.c peer_control_session.c peer_association.c peer_load_balance.c peer_p2c.c) $(TRANSPORT_HDRS) $(TRANSPORT)/peer/peer_node_pool.c $(TRANSPORT)/peer/peer_carrier_tcp.c | $(TESTDIR)
	$(CC) $(HOST_CFLAGS) -Werror $< $(CONTROL_SRCS) $(addprefix $(TRANSPORT)/peer/,peer_tls.c peer_control_protocol.c peer_control_session.c peer_association.c peer_load_balance.c peer_p2c.c) -pthread -lssl -lcrypto -o $@

$(TESTDIR)/peer_authority_test: tests/peer_authority_test.c tests/support/registration_seal.h $(CONTROL_SRCS) $(TRANSPORT_HDRS) | $(TESTDIR)
	$(CC) $(HOST_CFLAGS) $(filter %.c,$^) -pthread -lssl -lcrypto -o $@

$(TESTDIR)/peer_function_test: tests/peer_function_test.c $(CONTROL_SRCS) $(TRANSPORT_HDRS) | $(TESTDIR)
	$(CC) $(HOST_CFLAGS) $(filter %.c,$^) -pthread -lssl -lcrypto -o $@

$(TESTDIR)/peer_channel_retire_test: tests/peer_channel_retire_test.c $(TRANSPORT)/peer/peer_channel.c $(TRANSPORT_HDRS) | $(TESTDIR)
	$(CC) $(HOST_CFLAGS) -ffunction-sections -fdata-sections $(filter %.c,$^) -Wl,--gc-sections -o $@

$(TESTDIR)/peer_node_pool_multi_test: tests/peer_node_pool_multi_test.c $(CONTROL_SRCS) $(addprefix $(TRANSPORT)/peer/,peer_tls.c peer_control_protocol.c peer_control_session.c peer_association.c peer_load_balance.c peer_p2c.c) $(TRANSPORT_HDRS) $(TRANSPORT)/peer/peer_node_pool.c $(TRANSPORT)/peer/peer_carrier_tcp.c | $(TESTDIR)
	$(CC) $(HOST_CFLAGS) -Werror $< $(CONTROL_SRCS) $(addprefix $(TRANSPORT)/peer/,peer_tls.c peer_control_protocol.c peer_control_session.c peer_association.c peer_load_balance.c peer_p2c.c) -pthread -lssl -lcrypto -o $@

# Local mock-only regression suite: signed topology/mTLS over loopback, fake
# NIC/crypto/worker measurements. Never contacts experiment nodes.
.PHONY: test-peer-load-balance
test-peer-load-balance: $(addprefix $(TESTDIR)/,dispatcher_test peer_node_pool_test peer_node_pool_multi_test peer_dmesh4_test)
	$(TESTDIR)/peer_node_pool_test
	$(TESTDIR)/peer_node_pool_test --quarantine
	$(TESTDIR)/peer_node_pool_multi_test 1
	$(TESTDIR)/peer_node_pool_multi_test 4
	$(TESTDIR)/peer_node_pool_multi_test 15
	$(TESTDIR)/peer_node_pool_multi_test 15 --bidirectional
	$(TESTDIR)/peer_node_pool_multi_test 16
	$(TESTDIR)/peer_node_pool_multi_test 16 --mismatch
	$(TESTDIR)/dispatcher_test
	$(TESTDIR)/peer_dmesh4_test
