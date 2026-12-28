# extra-message-size

64 B에서 256 KiB까지 gRPC echo의 지연과 최대 처리량. Arm core 하나.

| 스크립트 | 경우 |
|---|---|
| `run-dpumesh.sh` | DPUMesh, 쉬지 않는 worker 하나 |
| `run-strawman.sh` | 고치지 않은 Linkerd 하나, TCP 경로 |

- **Build:** `build-dpu.sh`; strawman은 `build-dpu.sh linkerd`
- **지연:** 연결 하나에 호출 하나. **최대:** 연결 네 개에 호출 64개씩

## 확인 (2026-12-28, 한 번)

| 메시지 | p50 DPUMesh | p50 strawman | 최대 DPUMesh | 최대 strawman |
|---|---|---|---|---|
| 64 B | 343 µs | 895 µs | 21.2K RPS | 13.0K |
| 1 KiB | 362 | 926 | 17.4K | 7.2K |
| 8 KiB | 434 | 1,006 | 8.3K | 2.6K |
| 64 KiB | 815 | 2,200 | 2.5K | 0.67K |
| 256 KiB | 1,906 | 5,301 | 1.1K | 0.24K |

실패한 호출은 없었다.

## 주의할 점

- strawman은 전송(TCP)과 proxy가 모두 다르다. 전송만 바꾼 비교는 [fig12a-dma-vs-tcp](../fig12a-dma-vs-tcp)다.
