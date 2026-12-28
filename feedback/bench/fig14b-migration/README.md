# fig14b-migration

한 worker에 연결이 몰렸을 때, 연결을 옮기는 것(dynamic)과 그대로 두는 것(static)의 지연. worker 두 개, 연결 세 개.
연결 하나가 요청의 절반을, 나머지 둘이 4분의 1씩 보낸다. 첫 배치는 75:25다.

| 스크립트 | 경우 |
|---|---|
| `run-static.sh` | 연결이 처음 받은 worker에 머문다 |
| `run-dynamic.sh` | 덜 바쁜 worker로 옮긴다 |

- **Build:** `build-host.sh`, `build-dpu.sh`
- **Proxy:** `DMESH_NUM_WORKERS=2`, dynamic은 `DMESH_AUTOSCALE=1 DMESH_AUTOSCALE_SCALE=0 DMESH_SATURATION_INSTR_PS=1560000000`
- **부하:** `RATE`는 요청 절반의 속도다. 기본 13,000(합 26K RPS, 논문과 같다)

## 확인 (2026-12-28, 한 번씩)

p99, 연결 하나 쪽 / 연결 둘 쪽 (ms):

| 합 | 논문 | static | dynamic |
|---|---|---|---|
| 26K RPS | 184 → 5.1 | 5.0 / 4.1 | 1.7 / 3.3 |
| 30K | – | 7.1 / 6.4 | 4.4 / 4.3 |
| 34K (`RATE=17000`) | – | 넘침: 요청이 실패한다 | 넘침 |

## 주의할 점

- **논문의 184 ms는 재현되지 않았다.** 논문의 속도(26K RPS)에서 바쁜 worker가 받는 것은 19.5K RPS인데, 이 빌드의 worker 하나는
  22.7K까지 처리한다([fig14a](../fig14a-scale-out)의 static). 논문에서는 18.6K였다.
- 큰 차이를 보려면 static만 넘치는 속도를 30K와 34K 사이에서 찾아야 한다. 찾지 않았다.
