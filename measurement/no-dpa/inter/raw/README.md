# raw

- `nodpa_points.csv`: one row per measured point (`../scripts/nodpa_inter.py` export). `valid` / `invalid_reason`: no failed call, >= 90% of the offered rate completed, p99 < 1 s. `pods_cores` = client + server pod cgroups; `host_<node>_cores` = the node's busy cores minus its login sessions (`login_<node>_cores`); `host_cores` = their sum; `proxy_<node>_cores` = that DPU's proxy process; `worker_<node>_cpu1_busy` = that DPU's CPU 1 busy share; `source` = the point's folder under mesh-bench/results.
- `fig_nodpa_p50.csv`, `fig_nodpa_p99.csv`, `fig_nodpa_host.csv`: the values drawn in `../fig/fig_nodpa_p50` (p50 ms), `../fig/fig_nodpa_p99` (p99 ms) and `../fig/fig_nodpa_host` (pods' cores), valid points up to each curve's first invalid one.
