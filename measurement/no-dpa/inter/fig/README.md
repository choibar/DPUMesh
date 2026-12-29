# fig

- `fig_nodpa_p50` (png, pdf): p50 latency against the offered load (500 calls/s and every 2,000) for DPUMesh (DPA), Host-driven forward, Arm transfers and DPU-to-DPU by Arm; client pod on jet1, server pod on jet2, one busy-polling worker per DPU. Each curve up to its last valid point.
- `fig_nodpa_p99` (png, pdf): p99 latency on the same points as `fig_nodpa_p50`.
- `fig_nodpa_host` (png, pdf): the client and server pods' CPU (cgroups) on the same points.

Drawn by `../scripts/nodpa_inter.py - ../raw ../fig`; values in `../raw/fig_nodpa_*.csv`.
