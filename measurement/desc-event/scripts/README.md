# scripts

- `desc_event.py`: raw export and figures (`desc_event.py <sources> ../raw ../fig`, or `-` to redraw from raw/ only).
- `harness/`: as run. `descev.sh quick` = one sweep per mode (E, then Mbp); `chain-descev.sh` = the measurement/no-dpa intra chain (`chain-nodpa-fat.sh`) with this tree, binary and the E mode; `run_rpc1*.py`, `run_cap.py` = the runner; `push.sh` / `build-dpu.sh` = the tree to jet2's DPU and the fat-LTO build (`--profile perf`, cargo target in /dev/shm).
- `dpu/`: the DPU proxy start scripts as run (`~/descev/ob-bench` on jet2's DPU: a copy of `~/DPUMesh-nodpa/ob-bench-cpns-fat` with BIN = linkerd2-proxy.descev-fat).
