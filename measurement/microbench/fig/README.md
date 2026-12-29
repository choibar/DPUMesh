# fig: 그림마다 말하는 것과 원소의 이유

그림은 `../scripts/rpc1vf.py`가 `../raw`에서 그린다(png, pdf; 그림만 다시 그릴 때는 `python3 rpc1vf.py - ../raw ../fig`). 그림 안에는 설명 글을 두지 않는다. 이 파일이 논문 caption의 바탕이다. 그림마다 그린 값은 `../raw/fig_<그림>.csv`에 있다.

## 공통 조건

- Go gRPC unary echo(64 B), 연결 4개, open loop다. 요청률은 500 calls/s부터 500 간격이고, 점마다 5 s warm-up 뒤 10 s를 쟀다.
- 각 구성의 proxy와 그 경로의 인터럽트를 모두 DPU CPU 1에 두었다(per-pod는 proxy 두 개 모두).
- TCP 구성은 client pod와 server pod가 각자 전용 VF로 DPU에 닿는다.

## 공통 표기

- **색:** `measurement/strawman-cores`와 같다.
  - Linkerd as is(TCP)는 초록이다. per-node는 진하게, per-pod는 옅게 칠한다.
  - Linkerd as is over DMA는 주황이고, 진하고 옅은 규칙이 같다.
  - Optimized proxy는 보라, Optimized transport는 자홍이다.
- **유효한 점만 그린다.** 유효는 실패한 호출이 없고, 요청의 90% 이상을 끝내고, p99가 1 s 미만인 점이다. 곡선은 처음 실패한 부하 바로 앞에서 끝난다.
- **지연 축:** 선형이다.

## `fig_rpc1vf_max`

**말하는 것:** DPU core 하나로 처리하는 최대 호출 수는 Linkerd as is per-pod 4,500, per-node 7,500, Optimized proxy 10,000, Optimized transport 14,000 calls/s다.

| 원소 | 이유 |
|---|---|
| 막대 | 최대 처리량(유효한 가장 높은 요청률)이다. 그 점에서 끝낸 호출/s는 요청률과 0.2% 안에서 같다 |
| 막대 안 숫자 | 막대 값 그대로다. 본문 표와 같은 수를 읽게 한다 |

**뺀 것:**
- **"처음 실패한 부하" 표시:** 모든 막대에서 막대 + 500(요청률 간격)이라 새 정보가 없다.
- **Linkerd as is over DMA:** 다른 질문이라 `fig_rpc1vf_dma_asis_max`에 그렸다.

## `fig_rpc1vf_dma_asis_max`

**말하는 것:** Linkerd as is에서 host–DPU만 DMA로 바꾸면 최대 호출 수가 per-node 7,500 → 9,500(1.27배), per-pod 4,500 → 5,500(1.22배)이 된다.

| 원소 | 이유 |
|---|---|
| 막대 네 개 | per-node와 per-pod마다 TCP와 DMA 한 쌍이다. 색은 transport, 진하기는 배치다 |
| 막대 안 숫자 | 막대 값 그대로다 |

## `fig_rpc1vf_load`

**말하는 것:** 네 구성 모두 DPU core 하나가 한계다. TCP 구성은 그 core의 20–43%를 kernel에 쓰고, DMA는 1–7%만 쓴다. 같은 부하의 p99는 DMA가 가장 낮다.

| 원소 | 이유 |
|---|---|
| (a) p99 지연 | 같은 부하의 지연 순서와, 곡선이 끝나는 곳(최대)을 보인다 |
| (b) DPU core의 busy 비율 | 네 구성 모두 최대에서 0.95–0.96이다. 한계가 DPU core다. 500–1,500 calls/s부터 이미 차 있어서, busy를 일의 양으로 읽으면 안 된다는 것도 보인다(REPORT 4.1) |
| (c) 그 core의 kernel 비율(system + irq + softirq) | TCP와 DMA의 차이가 transport에서 난다는 것을 보인다 |
| (d) host CPU, 축 위끝 16 | 어느 구성도 1.9 core에 닿지 않는다. host는 한계가 아니다 |

**뺀 것:**
- **p50:** 순서와 모양이 p99와 같다. 값은 `../raw/rpc1vf_points.csv`와 REPORT 3.2의 표에 있다.
- **no sidecar:** DPU를 쓰지 않는다. 지연(p99 0.8 ms 이하)은 (a)의 바닥에 붙어 보이지 않는다. 같은 부하에서 no sidecar의 host CPU는 mesh 구성보다 높게 나와(8,000 calls/s에서 2.5 대 1.2–1.3 core), 이 그림이 답하지 않는 질문을 만든다. 값(32,000 calls/s, host 6.8 core)은 raw와 REPORT에 있다.

## `fig_rpc1vf_dma_asis_load`

**말하는 것:** Linkerd as is over DMA도 DPU core 하나가 한계다. Linkerd as is over DMA per-node는 kernel 비율이 0.01–0.07로 TCP(0.20–0.43)보다 작다. Linkerd as is over DMA per-pod는 proxy 사이의 TCP 연결 때문에 0.05–0.26이 남는다.

원소와 칸은 `fig_rpc1vf_load`와 같다. 곡선은 Linkerd as is의 TCP와 DMA, per-node와 per-pod다.

## 1,000 calls/s를 뺀 칸

(b)와 (c)에는 1,000 calls/s 점이 없다.
- DPU kernel은 `/proc/stat`을 1 ms tick 표본으로 센다. 1,000 calls/s에서는 호출 주기가 tick 주기와 같아서, CPU 1의 busy가 점마다 0.48–0.64로 달랐다. 같은 점에서 proxy 프로세스 자신의 CPU는 0.55–0.58로 일정했다.
- 999·1,001 calls/s에서는 두 값이 0.03 안에서 맞았다(`../raw/tick_check.csv`, REPORT 6절).
- (a)와 (d)는 이 문제와 상관없어서 1,000 calls/s 점을 그대로 그린다.
