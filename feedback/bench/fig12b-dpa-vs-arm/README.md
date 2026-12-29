# fig12b-dpa-vs-arm

host와 DPU 사이의 전송을 누가 시키느냐에 따른 지연. 64 B echo를 연결 하나로 정한 속도만큼 보낸다. Arm core 하나.

| 스크립트 | 경우 |
|---|---|
| `run-dpumesh.sh` | 양방향 모두 DPA thread |
| `run-arm-driven.sh` | 양방향 모두 proxy의 Arm core |
| `run-sender-driven.sh` | 보내는 쪽: host → DPU는 host, DPU → host는 Arm core |

```sh
TREE=~/DPUMesh-armdma DPU_DIR=dpumesh-armdma build/build-dpu.sh        # branch test/arm-dma-pr
TREE=~/DPUMesh-armdma build/build-host.sh
RATES="16000 18000" fig12b-dpa-vs-arm/run-dpumesh.sh                   # 기본은 500, 2,000–22,000
```

- **Proxy:** worker 하나(CPU 1), `DMESH_BUSY_POLL=1 DMESH_DPA_MUX=64`. Arm-driven은 `DMESH_ARM_DMA=both`,
  sender-driven은 `DMESH_HOST_FWD=1 DMESH_ARM_DMA=rev`와 Pod의 `DPUMESH_HOST_FWD=1`

## 확인 (2026-12-28, 한 번)

속도마다의 p99 (ms). 굵은 것이 5 ms 안에서 버틴 가장 높은 속도다.

| RPS | DPUMesh | Arm-driven | Sender-driven |
|---|---|---|---|
| 10,000 | 2.0 | 2.9 | 4.1 |
| 12,000 | 2.3 | **3.4** | **4.0** |
| 14,000 | 2.8 | 5.4 | 5.04 |
| 16,000 | **4.6** | 8.1 | 6.2 |
| 18,000 | 7.7 | 7.0 | 8.3 |
| 20,000 | 5.7 | 25.2 | 10.7 |
| 논문의 가장 높은 속도 | 18,000 | 14,000 | 10,000 |

## 주의할 점

- DPUMesh가 가장 높은 것은 논문과 같다. 나머지 둘의 차이는 이번에는 나오지 않았다.
- 한 번 잰 p99는 많이 흔들린다(18,000이 20,000보다 크다). 경계의 속도는 한 단계쯤 달라질 수 있다.
