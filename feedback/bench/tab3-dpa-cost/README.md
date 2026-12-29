# tab3-dpa-cost

DPA thread 하나가 연산 하나를 되풀이할 때 걸리는 시간.

| 스크립트 | 재는 것 |
|---|---|
| `build.sh` | 먼저 한 번. host와 DPU의 probe(`probe/`)를 만든다 |
| `run-memory.sh` | host·Arm·DPU 메모리 읽기와 쓰기 |
| `run-submission.sh` | DMA 제출 한 번의 시간과, thread 하나의 최대 처리량 |

- **Build:** DPA 코드는 `dpacc -mcpu=nv-dpa-bf3 -O2`, host와 Arm 코드는 `gcc -O2`

## 확인 (2026-12-28, 한 번)

| | 논문 (µs) | 이번 |
|---|---|---|
| host 메모리 읽기 | 0.784 | 0.783 |
| host 메모리 쓰기 + writeback | 0.134 | 0.134 |
| Arm 메모리 읽기 | 0.368 | 0.361 |
| Arm 메모리 쓰기 + writeback | 0.227 | 0.227 |
| fused copy 제출 (64 B) | 2.36 | 2.36 |
| `post_memcpy` 제출 (64 B) | 4.36 | 4.36 |
| thread 하나, 64 KiB copy | 66 Gbit/s | 66.2 Gbit/s |
| thread 하나, 8,064 B copy | 13 Gbit/s | 13.3 Gbit/s |

## 주의할 점

- 논문은 여러 번 잰 값의 중앙값이고, 이번은 한 번 잰 값(접근 1,000번의 평균)이다.
- DPA process를 하나 쓴다. 다른 proxy나 bench가 돌고 있지 않을 때 돌린다.
