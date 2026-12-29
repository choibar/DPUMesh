# fig08-load-metric

부하를 최대의 5 %에서 100 %까지 올리며, 부하 지표 두 개가 어떻게 변하는지 본다: Arm core의 CPU 사용률과 초당 instruction 수.
Arm core 하나, 64 B echo, 연결 네 개.

| 스크립트 | 경우 |
|---|---|
| `run-dpumesh.sh` | DPUMesh의 proxy (DMA) |
| `run-envoy.sh` | Envoy 1.36.2 (TCP 경로). 먼저 `get-envoy.sh`로 바이너리를 DPU에 둔다 |

- **Build:** DPUMesh는 `build-dpu.sh`, Envoy는 공식 arm64 이미지의 바이너리 그대로
- **Proxy:** DPUMesh는 worker 하나, `DMESH_BUSY_POLL=0`. Envoy는 `--concurrency 1`, 설정은 `envoy.yaml`
- 스크립트가 먼저 최대 처리량을 재고, 그 값의 비율로 부하를 준다.

## 확인 (2026-12-28, 한 번)

최대일 때를 100 %로 본 값. 최대는 DPUMesh 19.0K RPS, Envoy 3.2K RPS였다.

| 부하 | DPUMesh CPU | DPUMesh instruction | Envoy CPU | Envoy instruction |
|---|---|---|---|---|
| 5 % | 55 % | 14 % | 16 % | 9 % |
| 10 % | 90 | 23 | 34 | 18 |
| 20 % | **94** (논문 100) | 29 | **62** (논문 60) | 34 |
| 40 % | 100 | 44 | 100 | 62 |
| 60 % | 100 | 62 | 100 | 73 |
| 80 % | 100 | 81 | 100 | 89 |

## 주의할 점

- Envoy의 TCP 경로에는 PF1의 SF 32개가 있어야 한다(`deploy/scripts/create-sfs.sh`).
