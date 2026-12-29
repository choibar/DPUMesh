# fig

`fig_nodpa_p50` (png, pdf): p50 latency against the offered load for DPUMesh (DPA), Host-driven forward and Arm transfers on one DPU core (busy-poll), both pods on jet2. Points at 500 calls/s and every 2,000 calls/s (the rate sweep, run 1), each curve up to its last valid point. Drawn by `../scripts/nodpa_intra.py - ../raw ../fig`; values in `../raw/fig_nodpa_p50.csv`.

`fig_nodpa_host` (png, pdf): host CPU (jet2 busy cores minus login sessions) on the same points as `fig_nodpa_p50`. Values in `../raw/fig_nodpa_host.csv`.

`fig_nodpa_p99` (png, pdf): p99 latency on the same points as `fig_nodpa_p50` (the paper's §6.2 figure). Values in `../raw/fig_nodpa_p99.csv`.
