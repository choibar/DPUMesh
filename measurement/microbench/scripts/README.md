# scripts: 데이터를 만든 스크립트

측정에 쓴 그대로의 사본이다. 원본은 `~/microservices-demo/mesh-bench/overhead`(하네스)와 `mesh-bench/goal-20261120`(chain)에 있다.

| 파일 | 하는 일 |
|---|---|
| `rpc1vf.py` | 결과 폴더에서 `../raw`의 CSV를 만들고 `../fig`의 그림을 그린다 (`python3 rpc1vf.py rpc1vf-asis-20261125-noc6:L1-l7+L1p-l7+L1d-l7+L1pd-l7,rpc1vf-load-s2-20261122-noc6:S2-l7,rpc1vf-aligned-20261123-noc6:D3-l7,rpc1vf-20261120-noc6:N0 ../raw ../fig`; 폴더는 `mesh-bench/results/` 기준; 그림만 다시 그릴 때 `python3 rpc1vf.py - ../raw ../fig`; matplotlib) |
| `overhead/run_rpc1.py` | 하네스: 구성 하나의 DPU proxy 시작(CPU 1 고정, 인터럽트를 CPU 1로), Go gRPC 앱 배포, 요청률 sweep(점마다 새 client process), host·DPU CPU 기록, 멈춤 규칙, 정리 |
| `overhead/run_cap.py` | `run_rpc1.py`가 불러 쓰는 pod·서비스 정의와 확인 함수 |
| `overhead/vfpath.py`, `vfinit.py` | pod마다 전용 VF를 넣고(init container) route와 NIC switch 규칙을 거는 것, 그리고 VF 경로 확인 |
| `chain/chain-rpc1-vf.sh` | 순서: jet2 CPU 고정과 확인, DPU `set_emu_param` 정지, control plane 연결, 구성 다섯 개(no sidecar, Linkerd as is per-node, per-pod, Optimized proxy, Optimized transport), 끝나면 복구 |
| `chain/capenv.sh` | chain이 읽는 환경: HTTP/2 reset 한도, 구성별 DPU 설정과 binary 설명 |
| `dpu-scripts/` | DPU와 jet2 쪽 경로·proxy 스크립트(`host-vf.sh`, `host-net.sh`, `net.sh`, per-pod의 `pods.sh`, `pod-identity.sh`, `start.sh`, `env.sh`) |

chain의 helper 경로(`$S/helpers`, 비밀번호 파일)는 측정 세션의 폴더를 가리킨다. 다시 돌릴 때는 그 경로를 바꾼다.

결과 폴더: `~/microservices-demo/mesh-bench/results/rpc1vf-20261120-noc6` (`chain-rpc1-vf.sh`, `REPS=1`, 요청률 500 간격).
