# appa3-tail-table

DPA thread가 ring들을 한 바퀴 도는 시간. tail table은 host가 ring 16개의 tail을 cache line 하나에 모아 둔 것이라,
한 바퀴에 읽는 횟수가 줄어든다. ring 1, 4, 16, 32개.

| 스크립트 | 경우 |
|---|---|
| `run-tail-table.sh` | DPUMesh: tail table을 읽는다 |
| `run-per-ring-reads.sh` | ring마다 tail을 따로 읽는다 (`DMESH_MUX_TAILS=each`) |

```sh
TREE=~/DPUMesh-armdma DPU_DIR=dpumesh-armdma PARTS="transport dma" build/build-dpu.sh fat     # branch test/arm-dma-pr
TREE=~/DPUMesh-armdma build/build-host.sh
```

- **부하:** 그 branch의 `apps/dma_bench` echo, 64 B. 시간은 DPA thread 자신의 counter(`DMESH_DPA_MUX_STATS=1`)에서 온다

## 확인 (2026-12-28, 한 번)

| ring 수 | tail table | ring마다 읽기 |
|---|---|---|
| 1 | 2.6 µs | 3.0 µs |
| 4 | 2.5 | 5.9 |
| 16 | 3.2 | 17.3 |
| 32 | **5.5** (논문 5.4) | **34.3** (논문 34.3) |

## 주의할 점

- `DMESH_MUX_TAILS`는 이 branch에만 있다. main은 언제나 tail table을 읽는다.
