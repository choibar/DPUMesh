# Benchmarks

What needs the testbed: a host with a BlueField, DOCA on both, and for some of them Kubernetes. Checks
that need no device are in [`tests/`](../tests/README.md). The campaigns behind the paper's figures, with
their own scripts, are in [`measurement/`](../measurement/).

| Benchmark | Measures | Needs |
|---|---|---|
| [`apps/dma_bench`](../apps/dma_bench) | the DMA path alone: host library ↔ DPU, no proxy, no gRPC | one host and its DPU |
| [`grpc/`](grpc/README.md) | 64-byte gRPC echo through the proxy, or over kernel TCP, in any language | one host and its DPU |
| [`peer-e2e/`](peer-e2e/README.md) | gRPC between two nodes over RDMA | two hosts and DPUs, Kubernetes |
| [`sf-identity/`](sf-identity/README.md) | nothing; it shows that each Pod is recognized by its own host SF | one host and its DPU, Kubernetes |
| [`integrations/deathstarbench`](../integrations/deathstarbench/README.md) | DeathStarBench HotelReservation as plain processes | one host and its DPU |

The load programs are part of the gRPC integrations. `channel-bench` exists in every language with the
same flags and wire format, so any client can call any server
([Go](../integrations/grpc/go/cmd/channel-bench/README.md)). The other Go programs are listed in the
[Go README](../integrations/grpc/go/README.md#programs).

## On the DPU

`build-dpu.sh` builds what these benchmarks run on the DPU. `proxy-env.sh` is the part their start
scripts share: the proxy's environment with the **mock** Linkerd control plane (identity, destination and
policy servers of the proxy repository), and starting those mocks. Against a real Linkerd control plane
the proxy needs none of it: [`design/LINKERD.md`](../design/LINKERD.md).

## Recording a run

Write output to `bench-results/` in the repository root; Git ignores it. Name a report
`YYYY-MM-DD_<label>.md` and record with the result: the git commit, when the binaries were built, the DOCA
version, the nodes and PCI addresses, and the exact environment and commands. A run whose conditions were
not written down is not a result.
