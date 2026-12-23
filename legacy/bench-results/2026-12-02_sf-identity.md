# Pod identity by host SF: checks (2026-12-02)

On jet2 and its DPU, DOCA 3.5, Kubernetes 1.34.11, with the fixture of
[`bench/sf-identity`](../../bench/sf-identity/README.md).

| Check | Result |
|---|---|
| Comch + DMA echo over a host SF (dma_bench, 8 KiB, 5 s) | 27,743 msg/s, 1.82 Gbps, 0 failed (PF: 27,564) |
| Same over an SF with RoCE off | 27,778 msg/s, 0 failed |
| Server and client Pods, no privilege, no host path, `CAP_IPC_LOCK` only | each got one SF (305, 306) by DRA; the DPU registered each session as its Pod (namespace, Pod, ServiceAccount, Pod IP, Service from the binding) |
| gRPC (channel-bench, 8 concurrent, 5 s) | 16,575 RPCs, 0 errors (functional run; the proxy logged at debug) |
| Pod deleted | the driver released the SF; it returned to the ResourceSlice only after the DPU confirmed; the next Pods got the SFs again |
| Client container opens the server's SF | refused: only its own uverbs node exists (`DOCA_ERROR_NOT_FOUND`) |
| Pod serves at another Pod's address | refused by the DPU (`permission denied`) |
| Pod claims another Pod's IP (`DPUMESH_POD_IP`) | the DPU stamped its registered IP (10.244.0.24); the proxy saw that address |
| Container as non-root (uid 1002) with `IPC_LOCK` added, containerd memlock 8 MiB | fails: the process has no effective capability (CapEff 0) and the Comch client does not start (`DOCA_ERROR_INITIALIZATION`) |
| `--restricted` Pods (namespace enforces Pod Security restricted: uid 1002, no capability, RuntimeDefault seccomp), containerd `LimitMEMLOCK=infinity` | both registered by their SF; gRPC 17,233 RPCs in 5 s, 0 errors |
| Host-agent path, `--channel --restricted` Pods (`dpumesh.io/channel` from `dpumeshd --pci-addr 0b:00.1 --library-mount ...`, `MODE=agent` on the DPU) | the device plugin alone gave the PF's uverbs node, `DPUMESH_PCI_ADDR`, the registration socket and read-only runtime mounts (no volume in the Pod spec); dpumeshd sealed both Pods; gRPC 16,112 RPCs in 5 s, 0 errors |

Online Boutique (2026-12-02, `mesh-bench/overhead/run_dpucp.py D2-l7` with
`OB_SF=1`, results `mesh-bench/results/sf-identity-ob-20261202`): 26 pods,
the 25 DPUMesh pods each got one of 32 host SFs by DRA and the DPU registered
all 25 sessions by their SF; real Linkerd control plane (certificate, outbound
routes and per-request inbound authorization in use); proxy W=15 with
`DMESH_DPA_MUX=64`; node knobs left as they were (functional run).

| Load | Achieved | p50 / p99 | Failed |
|---|---|---|---|
| one request at a time | 55 req/s | 20.6 / 35.4 ms | 0 |
| 250 req/s | 248 req/s | 16.2 / 25.9 ms | 0 |
| 500 req/s | 500 req/s | 14.6 / 24.0 ms | 0 |

The proxy log shows 8 `DPA mux ... forward ring stopped, error 1` lines at the
end of the 500 req/s point; no request failed.

The native `hello_dpumesh` example (L4, no HTTP) was refused by the proxy
(`dmesh DMA backend gone`): no backend flow to the server was open when it
connected. The gRPC client (channel-bench) works.
