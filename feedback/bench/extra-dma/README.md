# extra-dma

proxy와 gRPC 없이 DMA 경로만: `bench/dma`. host library에서 DPU worker 하나(Arm core 하나)까지, 연결 네 개.

| 스크립트 | 경우 |
|---|---|
| `run-sink.sh` | host → DPU |
| `run-echo.sh` | DPU가 받은 것을 그대로 돌려준다 |

- **Build:** `build-host.sh`, `build-dpu.sh`가 `bench/dma`도 만든다
- **변수:** `SIZES`(기본 `64 1024 8064`), `THREADS`(연결 수, 기본 4)

## 확인 (2026-12-28, 한 번)

| 메시지 | sink | echo | echo RTT p50 |
|---|---|---|---|
| 64 B | 224.5K msg/s | 223.1K msg/s | 11.8 ms |
| 1 KiB | 223.1K | 222.6K | 4.3 ms |
| 8,064 B | 219.7K (14.2 Gbit/s) | 144.2K (9.3 Gbit/s) | 1.0 ms |

## 주의할 점

- **RTT는 지연 측정값이 아니다.** 클라이언트가 window를 가득 채워 보내므로 대부분 줄 서는 시간이다.
- DPU 쪽 초당 값(`recv_dma_per_sec`)은 켜고 끄는 시간까지 나누어 host 쪽보다 10 %쯤 작다.
