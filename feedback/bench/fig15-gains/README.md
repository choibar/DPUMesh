# fig15-gains

strawman에서 시작해 기법을 하나씩 켤 때의 최대 처리량. echo Pod 32쌍, 쌍마다 연결 하나에 호출 256개, Arm core 16개.
요청마다 trace id와 687 B짜리 JWT가 붙는다.

| 스크립트 | 앞 단계에 더한 것 |
|---|---|
| `run-1-strawman.sh` | 노드에 고치지 않은 Linkerd 하나, TCP |
| `run-2-dma.sh` | TCP 대신 DMA |
| `run-3-per-worker-runtime.sh` | worker마다 single-threaded runtime |
| `run-4-task-merging.sh` | 연결 하나의 요청을 그 연결의 task에서 처리 |
| `run-5-selective-decoding.sh` | 필요한 header만 풀기 (DPUMesh 전체) |

- **Build:** `build-dpu.sh`; 1단계는 `build-dpu.sh linkerd`
- **단계를 끄는 설정:** 2단계는 `dpu.sh`의 `PLAIN=1`(runtime 하나), 2–3단계는 `DMESH_INLINE_STREAMS=0 DMESH_H2_CLIENT_DIRECT=0
  DMESH_QUEUE_DIRECT=0 DMESH_POOL_DIRECT=0`, 5단계만 `DMESH_SELECTIVE_H2=1`

## 확인 (2026-12-28, 한 번씩)

| 단계 | 논문 | 이번 |
|---|---|---|
| 1 strawman | 66K RPS, p99 246 ms | **49K**, 323 ms |
| 2 | 96K, 149 ms | 114K, 143 ms |
| 3 | 157K, 88 ms | 181K, 55 ms |
| 4 | 206K, 61 ms | 257K, 71 ms |
| 5 | 215K, 59 ms | 260K, 77 ms |

## 주의할 점

- **strawman은 논문보다 26 % 낮고, 2–5단계는 15–25 % 높다.** 원인은 찾지 못했다. 논문 값을 잰 빌드 옵션과 스크립트의 기록이 없다.
- strawman은 CPU가 모자라 느린 것이 아니다. 최대일 때 Arm core는 59–64 %, host CPU는 20 %만 썼다.
- strawman에서 SF는 32개뿐이라 Pod 두 개가 하나를 같이 쓴다. Pod마다 하나씩 준 16쌍에서도 48–50K로 같았다.
- `LINKERD2_PROXY_OUTBOUND_HTTP_FAILFAST_TIMEOUT=60s`를 준다. 없으면 앞 단계에서 3초 넘게 밀린 요청이 실패한다.
