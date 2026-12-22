# DPA threads

Every copy between host and DPU is started by a thread on the DPA, the BlueField's own
processor for this work. No Arm core and no host core takes part in a copy.

| Direction | Thread | Kernel | Arm side |
|---|---|---|---|
| forward, host → DPU | one per Pod | `src/transport/device/forward_kernel.c` | `src/transport/dpu/forward.c`, `forward_pod.c` |
| reverse, DPU → host | one per worker | `src/transport/device/reverse_kernel.c` | `src/transport/dpu/reverse.c` |

What a kernel shares with the Arm is in `src/transport/dpu/dpa_abi.h`, which also states
the rules of each structure. The memory shared with the host is in
[HOST.md](HOST.md#a-flows-memory).

## Forward: one thread per Pod

A thread serves all flows of one host session, which is the process of one Pod, on
whichever workers those flows are.

- **Not one per flow.** The DPA has 190 execution units for everybody, which would cap
  the number of flows. A process has at most 128 of these threads.
- **Not shared by Pods.** A Pod's copies wait only behind copies of the same Pod, and a
  copy that never completes stops only that Pod's flows.
- **Finding work is one read per 16 flows.** The thread reads the session's *tail table*
  (one `u32` per flow, 16 to a cache line) and visits only the rings whose tail moved.

### How it works

- **Rings.** Ring *r* of a thread is the session's flow *r* + 1 (flows are 1–32).
- **Tail table.** The first two cache lines of the session page, which the host library
  allocates and exports to the DPU with the `TAILS` message. After writing a descriptor a
  flow stores the low 32 bits of its tail there. A ring holds 1024 descriptors, so the
  difference is exact.
- **A pass** (`run_forward`) takes finished copies, looks at the Arm's commands, reads the
  tail table lines that have open rings, and copies at most 32 descriptors for each ring
  that moved. The next pass starts after the last ring served, or at the ring where the
  thread ran out of copies in flight. A thread runs for 20 ms and then asks to run again.
- **Messages.** The thread has one producer, and one consumer on each worker that owns one
  of its rings. A finished copy arrives there as `struct dmesh_copy_done`. A worker that
  has posted no receive holds back only its own rings; the whole pass stops only at 128
  copies in flight. The host sees the finished copies in the ring's `consumer_head`.
- **Returning staging.** The worker stores how far it has read into Arm memory that it
  shares with the thread (`struct dmesh_pod_shared`). The thread reads it only when a ring
  has run out of staging.
- **Status.** The thread writes `struct dmesh_pod_status` to the same Arm memory: the two
  header lines at the end of each run, a ring's line when that ring fails or closes. The
  Arm does not read a running thread's local storage, which would stall it for milliseconds.
- **Opening a ring.** The first flow starts the thread. The Arm fills the ring's line while
  its command is `DMESH_RING_NONE`, stores `DMESH_RING_OPEN`, then advances `command_count`,
  the only word the thread looks at in every pass.
- **Closing a ring.** After `DMESH_RING_CLOSE` the thread starts no more copies and reports
  `DMESH_RING_CLOSED` once the last one has finished. The Arm then waits until messages and
  failed copies add up to what was submitted, for at most 1 s. A worker's last ring takes
  its consumer with it, the session's last ring the thread.
- **Checks.** The thread checks that a descriptor's size and address lie in the flow's send
  memory, and that the tail neither goes back nor runs more than a ring ahead. A wrong
  descriptor or a failed copy stops that ring only; the reason goes to the host in
  `struct dmesh_forward_control.error`.
- **Watching the threads** (`dmesh_forward_watch`). About once a second one worker looks at
  each thread: it closes the flows of failed rings, and logs a thread that makes no passes or
  has a copy older than `DMESH_DPA_MUX_STALL_MS`.

### Settings

| Variable | Default | Meaning |
|---|---|---|
| `DMESH_DPA_MUX_STALL_MS` | 100 | a copy in flight for longer than this is logged as a stalled thread |
| `DMESH_DPA_MUX_STATS` | 0 | 1: one line per thread and second with passes, tail table reads, visits, copies, and what held it back |

### Limits

- **A copy from a host process that died blocks its thread for good.** It neither fails nor
  completes, and nothing behind it on the thread's producer runs. Only that process's flows
  stop.
- **A failed ring is found by the check,** so its flow stands still for up to a second.
- **One thread bounds a Pod's rate,** at about 210,000 copies per second for 64-byte messages
  ([measurement](../legacy/bench-results/2026-11-06_dpa-thread-per-pod.md)).

## Reverse: one thread per worker

The worker appends one entry per batch (at most 64 KiB) to the thread's ring in Arm memory.
The thread copies the batch into the host's window, writes its descriptor, and stores a new
value into the flow's wake word, which wakes the host. The worker takes no completion and
does not look at the host.

- **Room.** The thread reads the host's cursor itself, and only when the value it read last
  leaves too little room.
- **Queues.** Every flow has a queue of its own on the thread, because a copy into a dead
  process never completes and holds back what is behind it on its queue. A flow that ends
  with such copies leaves its queue behind, and the slot's next flow gets a new one.
