# The rules of `make test` and `make test-rust`, included by the root Makefile.
#
# Every tests/<part>/*_test.c and *_test.py is built and run; a new file needs no
# rule. A C test includes the source it tests. What else a test needs is named
# below as <test>_SRCS (linked with it), <test>_LIBS and <test>_FLAGS.
TESTDIR := $(BUILD)/test
C_TESTS := $(basename $(notdir $(wildcard tests/*/*_test.c)))
PYTHON_TESTS := $(wildcard tests/*/*_test.py)
vpath %_test.c $(wildcard tests/*)

# Tests that compile DPU sources link the DPA libraries too.
DOCA_LIBS := $(shell pkg-config --libs doca-common doca-comch doca-dpa libflexio libcrypto libssl)
DOCA_UTIL := $(TRANSPORT)/common/doca_util.c
DPU := $(TRANSPORT)/dpu
PEER := $(TRANSPORT)/peer
CONTROL_SRCS := $(addprefix $(TRANSPORT)/control/,peer_authority.c peer_topology.c peer_identity.c \
    local_control_session.c)

# host
flow_test_SRCS := src/core/service_resolve.c
native_writable_test_SRCS := src/core/service_resolve.c
$(foreach test,api_contract core_transport listen loss polling,\
    $(eval native_$(test)_test_SRCS := src/core/send_stream.c src/core/service_resolve.c))
preload_api_contract_test_LIBS := -ldl
channel_session_test_SRCS := $(DOCA_UTIL) $(TRANSPORT)/host/registration_client.c
channel_session_test_LIBS := $(DOCA_LIBS)
channel_session_test_FLAGS := -DCHANNEL_REPLY_MS=20
channel_flow_wake_test_SRCS := $(channel_session_test_SRCS)
channel_flow_wake_test_LIBS := $(DOCA_LIBS)
comch_client_test_SRCS := $(DOCA_UTIL)
comch_client_test_LIBS := $(DOCA_LIBS)

# dpu
dispatcher_test_SRCS := $(addprefix $(DPU)/,listeners.c mailbox.c placement.c) $(DOCA_UTIL) \
    $(addprefix $(PEER)/,peer_load_balance.c peer_p2c.c) $(CONTROL_SRCS)
session_test_SRCS := $(DOCA_UTIL)
worker_test_SRCS := $(addprefix $(DPU)/,mailbox.c dpa_runtime.c) $(DOCA_UTIL)
forward_test_SRCS := $(addprefix $(DPU)/,dpa_thread.c dpa_runtime.c) $(DOCA_UTIL)
reverse_test_SRCS := $(addprefix $(DPU)/,dpa_thread.c dpa_runtime.c)
$(foreach test,dispatcher session worker forward reverse dpa_runtime,\
    $(eval $(test)_test_LIBS := $(DOCA_LIBS)))

# control
peer_authority_test_SRCS := $(CONTROL_SRCS)
peer_authority_test_LIBS := -lssl -lcrypto
peer_function_test_SRCS := $(CONTROL_SRCS)
peer_function_test_LIBS := -lssl -lcrypto
local_control_session_test_SRCS := $(CONTROL_SRCS)
local_control_session_test_LIBS := -lssl -lcrypto

# peer. The DPA sources are compiled against a stand-in SDK.
DPA_SDK := -Itests/peer/dpa-sdk
peer_dpa_runtime_test_FLAGS := $(DPA_SDK)
peer_write_completion_dpa_test_FLAGS := $(DPA_SDK)
peer_imm_bootstrap_test_LIBS := -libverbs
peer_channel_retire_test_SRCS := $(PEER)/peer_channel.c
peer_connection_test_SRCS := $(addprefix $(PEER)/,peer_pair_protocol.c peer_control_protocol.c)
peer_connection_test_LIBS := -lcrypto
peer_dmesh4_test_SRCS := $(peer_connection_test_SRCS)
peer_dmesh4_test_LIBS := -lcrypto
peer_node_pool_test_SRCS := $(CONTROL_SRCS) $(addprefix $(PEER)/,peer_tls.c peer_control_protocol.c \
    peer_control_session.c peer_association.c peer_load_balance.c peer_p2c.c)
peer_node_pool_test_LIBS := -lssl -lcrypto
peer_node_pool_multi_test_SRCS := $(peer_node_pool_test_SRCS)
peer_node_pool_multi_test_LIBS := -lssl -lcrypto

# The compiler lists what each test includes, so a change rebuilds its tests only.
define COMPILE_TEST
	$(CC) $(3) $(HOST_CFLAGS) -Itests -Werror -MMD -MP -MT $@ -ffunction-sections -fdata-sections \
	    $(1) -Wl,--gc-sections -pthread $(2) -o $@
endef
-include $(wildcard $(TESTDIR)/*.d)

$(TESTDIR):
	mkdir -p $@

.SECONDEXPANSION:
$(addprefix $(TESTDIR)/,$(C_TESTS)): $(TESTDIR)/%: %.c $$($$*_SRCS) | $(TESTDIR)
	$(call COMPILE_TEST,$< $($*_SRCS),$($*_LIBS),$($*_FLAGS))

# The shared-memory layout of the peer transport for other cluster sizes
# (<nodes>x<workers>), and the sizes it must refuse.
LAYOUTS := $(addprefix $(TESTDIR)/peer_rdma_layout_test_,2x1 8x8 129x16)
$(LAYOUTS): $(TESTDIR)/peer_rdma_layout_test_%: peer_rdma_layout_test.c | $(TESTDIR)
	$(call COMPILE_TEST,$<,,-DPEER_RDMA_CLUSTER_NODES=$(word 1,$(subst x, ,$*))u \
	    -DPEER_RDMA_MAX_WORKERS=$(word 2,$(subst x, ,$*))u)

RUN := tests/run.sh
.PHONY: test test-rust
test: lib $(addprefix $(TESTDIR)/,$(C_TESTS)) $(LAYOUTS)
	@for test in $(C_TESTS) $(notdir $(LAYOUTS)); do $(RUN) $$test $(TESTDIR)/$$test || exit 1; done
	@for case in "test --quarantine" "multi_test 1" "multi_test 4" "multi_test 15" \
	    "multi_test 16 --mismatch" "multi_test 15 --bidirectional"; do \
	    $(RUN) "peer_node_pool_$$case" $(TESTDIR)/peer_node_pool_$$case || exit 1; \
	done
	@for test in $(PYTHON_TESTS); do \
	    PYTHONPATH=. CC="$(CC)" CXX="$(CXX)" $(RUN) $$(basename $$test) $(PYTHON) $$test || exit 1; \
	done
	@$(RUN) peer_config_test.sh sh tests/peer/peer_config_test.sh $(CC) $(PEER)/peer_config.h
	@$(RUN) abi_contract_test.sh sh tests/host/abi_contract_test.sh $(LIBDIR)/libdpumesh.so.$(ABI_MAJOR) \
	    $(LIBDIR)/libdpumesh_preload.so $(ABI_MAJOR)

# The proxy's DPUMesh crates. Needs `ninja -C src/transport/build` first.
test-rust: export RUSTFLAGS := --cfg tokio_unstable
test-rust:
	cd linkerd2-proxy && cargo test --locked -p dmesh-doca -p dmesh-node-pool -p dmesh-router \
	    -p linkerd2-proxy -p linkerd-app -p linkerd-app-outbound
	cd linkerd2-proxy && cargo test --locked -p linkerd-app-inbound --lib policy::
	cd linkerd2-proxy && cargo test --locked -p linkerd-proxy-http --lib migration
