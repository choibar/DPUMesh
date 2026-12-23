# legacy

Old measurements, plans and benches, kept as records. Nothing in the build or the tests uses
this directory, and nothing here is updated: commands, paths and settings are those of the day a
file was written.

| Name | Contents | Moved from |
|---|---|---|
| `assign_dpa_eu.sh` | Gives groups of host SFs their own DPA execution units; from the design in which the host ran DPA threads | `scripts/` |
| `bench-results/` | Measurements of September to December 2026 | `bench-results/`, and the dated parts of design and benchmark documents |
| `docs/` | Plans, meeting notes and probe reports of September and October 2026 | `docs/` |
| `dmesh-router-cpp/` | An HTTP/2 router without a mesh over the DPU library, in C++: the baseline for the proxy's own cost, and the prototype of selective header decoding, which the proxy now has | `apps/dmesh-router-cpp/` |
| `hpack-h2-bench/` | HPACK and HTTP/2 library micro-benchmarks | `apps/hpack-h2-bench/` |
| `worker-backend-bench/` | The Go benchmark of the proxy's backend connections per worker | `integrations/grpc/go/cmd/`, `integrations/grpc/go/scripts/` |
| `two-node-ob-prev/` | The two-node Online Boutique scripts before `measurement/two_node/ob/scripts` | `measurement/two_node/ob_prev/` |

Current measurements are in [`measurement/`](../measurement/), current documents in
[`design/`](../design/).
