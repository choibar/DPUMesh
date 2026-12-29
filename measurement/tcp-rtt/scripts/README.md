# scripts

| 파일 | 무엇 |
|---|---|
| `rtt_export.py` | 원본(`mesh-bench/results/tcprtt-20261208-noc6`)에서 `raw/rtt_points.csv`, `raw/fig_rtt_size.csv`, `fig/fig_rtt_size`를 만든다: `python rtt_export.py <원본> ../raw ../fig` (matplotlib) |
| `chain-rtt.sh` | 측정을 돌린 chain: node 설정 확인, DPU `set_emu_param` 정지, 두 구성을 차례로, 끝나면 되돌림 |
| `run_rpc1_rtt.py` | 한 구성의 harness(`mesh-bench/overhead/run_rpc1.py`의 사본): 점마다 rpc-size의 latency phase를 한 크기로. TCP/IP 구성의 mock control plane과 Service → server pod 규칙 |
| `push.sh`, `build-dpu.sh` | tree를 DPU로 보내고 DPU proxy를 build(perf profile: fat LTO, codegen-units 1) |
| `dpu-tcp-path/` | TCP/IP 경로: DPU의 `net.sh`(namespace, SF, redirect, VF ↔ SF switch 규칙), `env.sh`·`start.sh`(TCP 입구 proxy와 mock), jet2의 `host-vf.sh`(pod마다 VF) |
