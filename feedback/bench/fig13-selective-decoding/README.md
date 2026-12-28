# fig13-selective-decoding

proxy가 정책에 필요한 header만 풀 때(on)와 모두 풀 때(off)의 최대 처리량. worker 하나, 연결 4개에 호출 64개씩.

| 스크립트 | 바꾸는 것 |
|---|---|
| `run-count-{on,off}.sh` | 16 B field의 수 1–32개, indexing 함/안 함 (13a) |
| `run-size-{on,off}.sh` | field 하나의 크기 16 B–2 KB (13b) |
| `run-real-{on,off}.sh` | 실제 header: request id, W3C, Jaeger, B3, JWT, 셋을 합친 것 (13c) |

- **Build:** `build-host.sh`, `build-dpu.sh`
- **Proxy:** `DMESH_NUM_WORKERS=1 DMESH_BUSY_POLL=1`, on은 `DMESH_SELECTIVE_H2=1`

## 확인 (2026-12-28, 한 번씩)

| off → on | 논문 | 이번 |
|---|---|---|
| 32개, indexing 함 | +23 % | +19 % (16,481 → 19,610 RPS) |
| 32개, indexing 안 함 | +36 % | +32 % (13,478 → 17,780) |
| 16 B 하나 | +6 % | −3 % (21,628 → 20,992) |
| 2 KB 하나 | +55 % | +25 % (14,630 → 18,342) |
| JWT | +22 % | +15 % (17,485 → 20,147) |
| 합친 것 | +24 % | +15 % (16,883 → 19,481) |

## 주의할 점

- **작은 header에서 얻는 것은 논문보다 작다.** 추적 header 하나는 논문이 +4–8 %, 이번은 −1–+3 %다.
- 끌 때는 `DMESH_SELECTIVE_H2`를 없앤다. `=0`이어도 켜진다.
- 부하 프로그램과 스크립트는 논문의 조건을 보고 새로 만든 것이다. 원본은 저장소에 없다.
