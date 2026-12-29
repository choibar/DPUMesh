# fig

All figures: one DPU worker core (busy-poll), both pods on jet2, rpc-size 64 B unary echo over one connection, open loop; DPUMesh (ring + wake) against Descriptor events (the DPA stores each DPU -> host descriptor as the value of its own sync event). One sweep per configuration at 500 calls/s and every 2,000 calls/s. Drawn by `../scripts/desc_event.py - ../raw ../fig`; the drawn values are in `../raw/fig_desc_event_*.csv`. Every axis is linear and starts at 0.

`fig_desc_event_max` (png, pdf): the highest valid offered load of each configuration (no failed call, >= 90% of the offered rate completed, p99 < 1 s). The bars are single sweeps at 2,000 calls/s steps; near the limit the same load has passed and failed between runs by 250-500 calls/s in measurement/no-dpa, so a one-step difference is within what this measurement can separate (REPORT 3.1). The value above each bar is that load.

`fig_desc_event_p50` (png, pdf): p50 latency against the offered load, each curve up to its last valid point.

`fig_desc_event_p99` (png, pdf): p99 latency on the same points as `fig_desc_event_p50`.

`fig_desc_event_host` (png, pdf): host CPU (jet2 busy cores minus login sessions) on the same points as `fig_desc_event_p50`.

Left out on purpose: the DPU worker core's busy share (1.00 at every point for both: busy-poll), descriptors per wake (a REPORT table, 3.4), the sweep of the earlier binary (REPORT 4.2).
