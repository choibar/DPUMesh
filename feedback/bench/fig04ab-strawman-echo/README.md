# fig04ab-strawman-echo

고치지 않은 Linkerd를 그대로 DPU로 옮겼을 때(strawman) echo의 지연과, 그 proxy가 Arm cycle을 쓰는 곳.
64 B echo, 연결 하나, 2,000 RPS.

| 스크립트 | 경우 |
|---|---|
| `run-per-pod.sh` | Pod마다 proxy 하나: 요청이 proxy 두 개를 지나고, 그 사이는 mTLS |
| `run-per-node.sh` | 노드에 proxy 하나 |

- **Build:** `build-dpu.sh linkerd` (Linkerd의 release profile: fat LTO)
- **배포:** Arm core 16개를 모두 쓴다. host와 DPU 사이는 TCP(Pod마다 PF1의 SF 하나)
- 스크립트가 Arm cycle의 비율을 `perf`로 나눈다(`breakdown.py`). 커널은 모두 kernel로 센다.

## 확인 (2026-12-28, 한 번)

| | p50 | p99 | Arm core | kernel | L7 protocol | runtime | telemetry | policy | mTLS |
|---|---|---|---|---|---|---|---|---|---|
| per-pod | 1,489 µs | 2,417 µs | 2.67 | 44 % | 26 % | 21 % | 4 % | 1 % | 3 % |
| per-node | 890 µs | 1,481 µs | 1.29 | 41 % | 29 % | 23 % | 4 % | 2 % | 0 % |

논문은 kernel과 L7 protocol이 Arm cycle의 약 3분의 2라고 쓴다. 이번은 둘 다 70 %다.

## 주의할 점

- **논문의 배율(per-pod 4.5배, per-node 3배)은 확인하지 못했다.** 기준이 host sidecar의 지연인데, 이 directory에는 host sidecar를 재는 스크립트가 없다.
- 논문은 이 그림의 속도를 적지 않았다. 2,000 RPS는 이 스크립트가 고른 값이다(`RATE`).
