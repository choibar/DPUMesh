# raw

- `nodpa_points.csv`: one row per measured point (`../scripts/nodpa_intra.py` export). `run` 1 = the rate sweep, f = its points at the limit. `valid` / `invalid_reason`: no failed call, >= 90% of the offered rate completed, p99 < 1 s. `host_cores` = jet2 busy cores minus login sessions (`login_cores`); `server_cores` / `client_cores` = the pods' cgroups; `proxy_cores` = the DPU proxy process; `worker_cpu_busy` = DPU CPU 1's busy share; `source` = the point's folder under mesh-bench/results.
- `fig_nodpa_p50.csv`: the values drawn in `../fig/fig_nodpa_p50` (run 1, valid points at 500 and every 2,000 calls/s up to each curve's first invalid point).
- `fig_nodpa_host.csv`: the values drawn in `../fig/fig_nodpa_host` (the same points as `fig_nodpa_p50.csv`).
- `fig_nodpa_p99.csv`: the values drawn in `../fig/fig_nodpa_p99` (p99, the same points as `fig_nodpa_p50.csv`).
