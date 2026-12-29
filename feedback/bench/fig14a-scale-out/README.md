# fig14a-scale-out

연결 하나의 요청을 worker 네 개로 나눌 때(dynamic)와 한 worker에 둘 때(static)의 최대 처리량. 연결 하나에 호출 256개.

| 스크립트 | 경우 |
|---|---|
| `run-static.sh` | 연결이 처음 받은 worker에 머문다 |
| `run-dynamic.sh` | 바쁘면 다른 worker로 넓힌다 |

- **Build:** `build-host.sh`, `build-dpu.sh`
- **Proxy:** `DMESH_NUM_WORKERS=4 DMESH_BUSY_POLL=0`, dynamic은
  `DMESH_AUTOSCALE=1 DMESH_FLOW_PLACEMENT=least-instr DMESH_SATURATION_INSTR_PS=800000000`

## 확인 (2026-12-28, 한 번씩)

| | 논문 | 이번 |
|---|---|---|
| static | 18.6K RPS, p99 16.6 ms | 22.7K, 16.1 ms |
| dynamic | 61.6K RPS, p99 5.6 ms | 76.3K, 6.2 ms |
| 배율 | 3.3배 | 3.4배 |

## 주의할 점

- **절대값은 논문보다 22–24 % 높다.** thin LTO 빌드로 재면 20.7K와 68.1K다. 나머지 차이는 재지 않았다.
