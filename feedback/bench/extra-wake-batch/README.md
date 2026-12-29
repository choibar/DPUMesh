# extra-wake-batch

worker가 한 번 돌 때 기다리는 completion을 모두 처리하는 것(DPUMesh)과 하나씩만 처리하는 것의 지연.
64 B echo를 연결 하나로 정한 속도만큼 보낸다. 쉬지 않는 worker 하나(Arm core 하나).

| 스크립트 | 경우 |
|---|---|
| `run-dpumesh.sh` | 기다리는 completion을 모두 |
| `run-one-per-pass.sh` | 하나씩 (`DMESH_WAKE_EACH=pass`) |

```sh
TREE=~/DPUMesh-wake DPU_DIR=dpumesh-wake PARTS="crates transport proxy" build/build-dpu.sh   # branch test/wake-pr
TREE=~/DPUMesh-wake build/build-host.sh
RATES="1000 8000" extra-wake-batch/run-dpumesh.sh
```

## 확인 (2026-12-28, 한 번)

p50 / p99 (ms):

| RPS | 기다리는 것 모두 | 하나씩 |
|---|---|---|
| 1,000 | 0.93 / 1.67 | 0.90 / 1.63 |
| 4,000 | 0.67 / 1.04 | 0.61 / 1.99 |
| 8,000 | 1.35 / 1.88 | **넘침: 2.2K RPS만 처리** |
| 12,000 | 1.95 / 2.90 | 넘침 |
| 16,000 | 2.83 / 3.50 | 넘침 |
| 20,000 | 4.75 / 5.93 | 넘침 |
