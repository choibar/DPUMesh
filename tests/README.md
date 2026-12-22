# Tests

`make test` runs every C and Python test below on any machine with the DOCA
headers; no device is opened. What only hardware can show (copies, wakes,
teardown with copies in flight) is checked by running `apps/dma_bench` and
`bench/` on the testbed.

A C test includes the source it tests and plays the functions below it, so it
reaches the `static` ones too.

## Host library

| Test | Covers |
|---|---|
| `native_api_contract_test` | The public calls' argument checks and errno values over the flows in memory |
| `native_core_transport_test` | Channel, accept, QP, send reservations and their space, held receive buffers, end of stream and teardown |
| `native_listen_test` | The channel as listening socket: accept returns a QP with its own fd, which drains and arms its own flow only and gets the DPU's PREPARE and SCALE requests |
| `native_writable_test` | Send units, their limit and what a failed submission leaves; the wait for send space: its own, a block of the shared pool, each waiting sender in its turn, and the wake from another QP's thread |
| `native_polling_test` | Idle wake: quiet sends, the timer from the fd's hand-out on, sleep with sends in flight, the early look while a sender waits for space, what arrives between the poll and the arm, and the channel's arm of the session |
| `native_loss_test` | A lost session ends the process with status 75 by default; with `DPUMESH_EXIT_ON_LOSS=0` accepts, polls and dials report the sticky errno and the channel's and QPs' fds stay readable |
| `flow_test` | Flows over a scripted channel: descriptors of a send and the DPU's copy rule, batches released in any order, open, close and failure of client and server flows, flow ids kept while batches are held, and the DPU's requests, each taken once |
| `service_resolve_test` | Service target grammar, DNS answer caching and invalidation, address ids, fail-closed `DPUMESH_TARGETS` membership |
| `preload_api_contract_test` | The preload shim against a scripted library: which descriptors it carries, blocking and nonblocking calls, vector I/O, `sendfile`, half close, options and timeouts, duplicates, fork, and everything else left to libc |
| `channel_session_test` | The session over a mock Comch: one connection for many flows, stale replies, a flow's close and errors apart from the others', a failed close that keeps its memory, a failed session |
| `channel_flow_wake_test` | Each flow's sync event over its own wake word: one armed wait at a time, completed by a new value, all flows or none, and destroyed in order |
| `comch_client_test` | The Comch connection: opening, its failures, and what a close must wait for |
| `native_header_contract_test.py`, `abi_contract_test.sh` | The public header compiles as C and C++; the exported symbols are those of `fixtures/native_abi_lp64.txt` |

`support/memory_flows.c` implements `src/core/flow.h` in memory for the `native_*`
tests: what one flow sends another receives, and a test decides when sends count as
copied.

## Session between host and DPU

| Test | Covers |
|---|---|
| `session_protocol_test` | Message lengths and versions, malformed and unaligned messages, flow identities |
| `session_test` | The DPU's end of the message channel: which messages a session takes, a host that disconnects with sends in flight, registration with the Comch connection |
| `dispatcher_test` | A flow from OPEN to CLOSED; listeners and the backend connections asked of them; placement by pair and load; SCALE and its answer; migration with its spare stream; relief of an overloaded worker; what a sample counts |

## DPU workers and DPA kernels

| Test | Covers |
|---|---|
| `worker_test` | A connection slot from open to free, failed opens and closes, flows waiting for a slot, copies counted and handed to the reader |
| `forward_test` | Copies host → DPU: what a finished copy hands over, the staging given back, a flow joining and leaving its Pod's thread, malformed messages, the end of a MsgQ consumer |
| `reverse_test` | Copies DPU → host: batches and the end of the stream, a failed copy, a close with copies still out |
| `forward_kernel_test.py` | The forward DPA kernel itself, with delayed copies: order of completion, a slow reader, the edges of the staging, several copies in flight, errors; many flows on one thread |
| `reverse_kernel_test.py` | The reverse DPA kernel itself, with delayed copies: a flow whose copy never completes holds back no other flow, the end of stream comes last, a queue left behind reaches no later flow, a full host window |
| `dpa_runtime_test` | The process's one DPA context and its lock |

## Control plane

| Test | Covers |
|---|---|
| `controller_function_test.py`, `node_pool_controller_test.py` | The controller's records: host SFs from DRA allocations; nodes, services and the node pool's directions |
| `native_registration_test.py` | The host daemon waits for a container the kubelet has not published yet, refuses a wrong identity at once, and issues nothing after a timeout |
| `peer_authority_test` | Signed topology adoption and rollback, sealed registrations, lookups, revocation and slot reuse |
| `peer_function_test` | Registration of a session by its host SF: bindings, release by the node's driver and the refusal of the released Pod |

The authorization of requests is tested in the proxy: `cargo test -p linkerd2-proxy
-p linkerd-app -p linkerd-app-outbound` (together, which turns the DMA feature on)
and `cargo test -p linkerd-app-inbound --lib policy::`.

## Between nodes

| Test | Covers |
|---|---|
| `peer_node_pool_test` and `--quarantine` | Signed no-Pod deployment; mandatory node-H2 ALPN, one pinned mTLS control independent of H2 direction, exact worker/revision contract and rollback rejection; matching directional exporter material, RX/TX barriers before QP activation, delayed bootstrap/H2 attach, single owner, raw bytes; immediate producer gate before BLOCK reaches worker, reader retirement and failed destroy retaining quarantine/NotReady. Uses real TLS/control/association with fake NIC/crypto. |
| `peer_node_pool_multi_test` | Three nodes at W=1/4/16, one pinned control session per peer, Wi-to-Wi QP maps and independent bytes, delayed/full peer isolation, all-worker activation/readiness/destruction barriers, constant QP count after 32 Pod additions, mismatched worker counts and shared driver-context rejection. Uses real signed authority/TLS/association and fake NIC/crypto. |
| `peer_imm_bootstrap_test` | Production IMM+DPA ARM adapter: exact 64B native HELLO, pair/raw mode and UID-version rejection, IPsec-before-connect, delayed local SEND readiness barrier, 128B scratch, headerless 1/2/3/65536B sources with guard canaries, byte leases/stale tokens, tiny RX prefix credit across ring wrap, retained-reader retirement barrier and source retention across failed descriptor publication/QP destruction |
| `peer_dpa_runtime_test` | Production peer scheduler: per-context work budgets, round-robin fairness, detached context skipping, last STOP and idle yield |
| `peer_dmesh4_test` | Control HELLO/PROPOSE headers accept the current protocol version and reject every other version; actual four-byte header and one-byte/max DATA, namespace isolation, delayed reader/NIC/RELEASE_ACK barriers, production handle-return gate, 65,537 complete slot reuses without stream generations |
| `peer_rdma_layout_test` and its 2/8/129-node builds; `test-peer-config` | Unified 64B command size/alignment/stride, type-specific union offsets, every I/O/lifecycle/pending entry's cacheline isolation, pending/FIFO bytes, shared D2D lane capacities, derived CQ/hash bounds, counter notification bounds, invalid settings and production per-peer admission including retained slots |
| `peer_write_completion_test` | Compact 8B DPA fences and 2B ARM WRITE lengths, cumulative completion and arena reference release, 1..3B fragments and 64KiB writes, independent byte/request caps with credit progress at DATA exhaustion, ID wrap, FIFO growth/reuse, failed-publication rollback and invalid completion rejection |
| `peer_connection_test` | Direct arena TX source addresses and exclusive header headroom, pressure retry, ACK-before-NIC completion, connection/token reuse with outstanding NIC holds, failed-post destroy fence, connection/worker arena caps, RX wrap and partial ACK |
| `peer_write_completion_dpa_test` | Production IMM+DPA: unified type/union commands, 64B FIFO wrap/publication, stale binding rejection, REMOVE control-union fence, 1..3B sources and DPA-derived WRITE positions across ring wrap, 64B bootstrap, zero-byte RQ reposts, DATA/credit counter wrap, WRITE coalescing, delayed CQEs, logical/physical/fence-ring wrap, SQ/fence backpressure, epoch wake retry/suppression and STOP writeback |
| `peer_fence_stats_test.py` | Batch-weighted fence summaries, duplicate log suppression, whole-window trimming and histogram percentile ranges |
| `test-peer-node-pool` | Canonical UUID/Base64url/port codec and header stripping; negotiated mode/version, fixed owners and one H2 permit per lane; required peers without Pods/RPCs, SETTINGS/ACK readiness with withheld ACK, setup timeout and carrier loss; stream-specific policy, cancellation, pinned registration, stale async completion, drain/quarantine caps; one real H2 over a fragmented memory carrier with multiple callers/backends, small HPACK tables, RST, policy denial and forged metadata |
| `test-peer-node-backend` | DOCA crate regressions plus bounded worker-specific BACKEND_REQUEST/publication waiting, exact UID/session/epoch/generation pinning, same-UID replacement rejection, registration revocation and setup timeout; queued RPC after lane close rejecting a retired native worker before FFI. DmeshIo fixtures rather than actual Host DMA. |

`peer_write_completion_dpa_test` and `peer_dpa_runtime_test` compile the DPA sources
against the stand-in SDK of `support/dpa_sdk/`. `make test-peer-migration` and
`make test-peer-load-balance` run the tests of one feature.

## Rust

After `ninja -C src/transport/build`:

```sh
cd linkerd2-proxy
RUSTFLAGS='--cfg tokio_unstable' cargo test -p dmesh-doca -p dmesh-router -p linkerd2-proxy -p linkerd-app -p linkerd-app-outbound
```

`dmesh-doca` covers what the C tests cannot: staging is acknowledged as detached only
after no Rust IO can reach it, published bytes are not free until their copies
completed, the end of a stream waits for them, and a handle of an earlier flow
cannot touch its successor's memory.
