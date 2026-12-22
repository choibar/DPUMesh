# Host library

`libdpumesh.so.6` gives a process sockets whose bytes the DPU carries. The process
opens one Comch session with the DPU's proxy and shares memory with it; DPA threads
of the DPU copy between that memory and the proxy's. The host runs no DPA and the
library starts no thread. [API.md](API.md) is the contract with applications.

## Layers

| Layer | Knows |
|---|---|
| `include/dpumesh/dmesh.h` | channels, QPs, events: the public API (ABI 6) |
| `src/core/dmesh_core.c` | which thread polls what, readiness fds, accept queue, inboxes |
| `src/core/send_stream.c` | the send memory: reservations, blocks, what the DPU has copied |
| `src/core/flow.c` | the flows of the channel: ids, opening and closing, held batches |
| `src/transport/host/channel.c` | the session: Comch messages, registered memory, rings and windows. The first file down from the API that knows DOCA |
| `src/facade/dmesh_preload.c` | POSIX sockets over the public API |

Each layer uses only the header of the one below, and the tests replace one layer to
test the one above it.

## A flow's memory

`src/transport/common/shared_memory.h` defines it, for both sides.

- **Sending.** The application writes into the channel's send memory (64 MiB, handed
  to connections in 512 KiB blocks). A post becomes descriptors in the flow's forward
  ring: a multiple of 128 bytes up to 8064, and a rest of at most 128, which are the
  lengths a DPA copy may have. The DPU advances the ring's head only after the copy
  finished, and only then does the library reuse the memory.
- **Receiving.** Each flow has a 4 MiB window. The DPU copies bytes into its data
  ring, then writes the batch's descriptor, then a new value into the flow's wake
  word. A batch becomes one `DMESH_EVENT_RECV` that points into the window: nothing
  is copied. The library advances the window's cursor over released batches in order,
  and the DPU reads the cursor before it writes more. A batch held for long stops only
  its own flow.
- **The session page** holds every flow's ring tail and wake word, so that a DPA
  thread can watch all flows of a process with few reads.

## A flow's life

| The application | The session |
|---|---|
| `dmesh_create_channel` | opens the device, exchanges HELLO, exports the session page; a server sends LISTEN |
| `dmesh_create_qp` | OPEN with the flow's identity and memory; waits for READY |
| `dmesh_accept` | returns a flow the DPU asked for (BACKEND_REQUEST, answered by OPEN) once its first bytes arrived |
| `dmesh_destroy_qp`, `dmesh_abort_qp` | CLOSE; the DPU answers CLOSED when it will not touch the flow's memory again |
| `shutdown(SHUT_WR)`, preload only | SHUTDOWN with the number of descriptors posted: the proxy reads end of stream after them |
| `dmesh_spare_ready`, `dmesh_scale_ack` | the answers to PREPARE and SCALE, which the DPU sends on the flow they concern |

`session_protocol.h` defines the messages. A message for an earlier flow of a slot is
recognized by its generation and dropped. Host and DPU must be built from the same
version of the protocol.

A lost session breaks every flow and never recovers. By default the process then
exits with status 75, so that Kubernetes restarts the container;
`DPUMESH_EXIT_ON_LOSS=0` reports the error on every call instead.

## Who polls, and what wakes it

There are two kinds of readiness fd, both epoll sets:

- **A QP's** (`dmesh_qp_fd`): the flow's fd, which a received batch raises; an eventfd
  for what other threads do to it; a timer. Its poller is `dmesh_poll_qp`.
- **The channel's** (`dmesh_channel_fd`): the control messages' fd; the fds of flows
  that no QP has yet or any more; a timer. Its poller is `dmesh_accept`, which also
  does the session's work and hands news of a flow to its QP.

An empty poll arms the fd: it asks for the next wake and polls once more, because what
arrived before the request raises nothing. Between two sleeps the poller makes one
such request, however many batches arrive.

A flow's fd comes from a DOCA sync event over its wake word, one per flow on a progress
engine of its own. The DPA's store completes the wait and raises the fd, so a received
batch wakes exactly the QP's poller, with no message and no work on the DPU's Arm cores.

The DPU raises nothing when it has copied sent bytes. A poller learns it on its next
wake; only while a sender waits for space, or a closing flow for its last copies, does
it look again every 100 µs. A 200 ms timer bounds the damage of a wake that got lost.

## Limits

- 32 flows per process, shared by its connections and the streams it serves.
- One message (`dmesh_alloc`) is at most 512 KiB, one received fragment at most 64 KiB.
- Opening a QP waits for the DPU, at most 15 seconds.

## Configuration

Everything comes from the environment; [`.env.example`](../.env.example) lists it.

| Variable | Default | Meaning |
|---|---|---|
| `DPUMESH_PCI_ADDR` or `DPUMESH_DEV` | | the host function: its PCI address, or its IB device name (a Pod's own SF) |
| `DPUMESH_SERVER` | `DPUMesh0` | the proxy's Comch server |
| `DPUMESH_POD_IP` | in a Pod, found | source address of its flows |
| `DPUMESH_PORT` | | the port it serves on its Pod IP |
| `DPUMESH_SERVICE` | | `<host>:<port>` it serves instead |
| `DPUMESH_TARGETS` | | what the preload shim carries |
| `DPUMESH_BACKEND_MAX` | 32 | streams it serves at a time |
| `DPUMESH_REGISTRATION_SOCKET` | | the host daemon's socket, which vouches for the Pod |
| `DPUMESH_EXIT_ON_LOSS` | 1 | see above |

A Pod needs the device's uverbs node and enough locked memory (`IPC_LOCK` or an
unlimited memlock).

## Build

```sh
make lib            # build/lib/libdpumesh.so.6 and libdpumesh_preload.so
make test           # tests/README.md
make examples       # examples/README.md
```
