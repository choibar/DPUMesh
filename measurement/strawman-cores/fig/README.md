# fig: 그림마다 말하는 것과 원소의 이유

그림은 `../scripts/`가 `../raw/`에서 그린다(png, pdf). 그림 안에는 설명 글을 두지 않는다. 이 파일이 caption의 바탕이다.

**공통 표기:**
- **색:** 구성마다 하나다.
  - Linkerd as is(TCP)는 초록이다. per-node는 진하게, per-pod는 옅게 칠한다.
  - Linkerd as is over DMA는 주황이고, 진하고 옅은 규칙이 같다.
  - Optimized proxy는 보라, Optimized transport(DPUMesh)는 자홍이다.
  - 같은 proxy를 다르게 배치한 두 구성은 같은 색의 진하기로만 나눈다.
- **x축:** 달성한 처리량이다(drop되지 않고 끝난 요청/s).
- **지연 축:** 선형이다.

## `dpu4/fig_steps_ob`, `dpu4/fig_steps_dsb`

**말하는 것:** DPU core를 4개로 묶으면 네 설계 모두 DPU에서 막힌다. 최대 처리량은 Linkerd as is per-pod < per-node < Optimized proxy < Optimized transport 순이다. OB는 500 / 750 / 1,000 / 3,250, DSB는 1,500 / 2,500 / 5,000 / 10,500 req/s다.

| 원소 | 이유 |
|---|---|
| (a) p99 지연 | 최대 처리량을 정하는 값이다. 곡선이 p99 1 s를 처음 넘는 점까지 그린다. 최대는 그 앞의 drop 없는 점이다 |
| (b) DPU CPU, 축 위끝 4 | 모든 곡선이 4 core에 닿는다. 한계가 DPU라는 것을 보인다 |
| (c) host CPU, 축 위끝 16 | 어느 곡선도 16에 닿지 않는다. host는 한계가 아니다 |
| (b)·(c)의 곡선 끝 | p99 1 s 아래의 마지막 점에서 끝난다. 그 뒤의 점은 과부하 상태의 CPU다 |
| 빈 원 | drop이 난 점이다. 그 점이 최대에 들지 않는 이유가 보이게 한다 |

**뺀 것:**
- **p50:** 최대를 정하는 것은 p99와 drop이다. p50 칸은 같은 무릎을 한 번 더 보여 줄 뿐이다. 값은 `../raw/dpu4/points.csv`와 REPORT 2.2에 있다.
- **Linkerd as is over DMA:** transport만 바꾸면 무엇이 되느냐는 다른 질문이라 `fig_dma_asis`에 따로 그렸다.
- **host의 Linkerd sidecar 곡선:** 2026-11-20 결정으로 뺐다.
- **no sidecar:** DPU를 쓰지 않는다.

## `dpu4/fig_dma_asis_ob`, `dpu4/fig_dma_asis_dsb`

**말하는 것:** Linkerd as is에서 host↔DPU transport만 TCP에서 DMA로 바꿨을 때의 최대 처리량이다.
- per-node는 오른다: OB 750 → 1,250, DSB 2,500 → 4,000 req/s.
- per-pod는 오르지 않는다: OB 500 → 500, DSB 1,500 → 1,500 req/s.

| 원소 | 이유 |
|---|---|
| 곡선 네 개 | per-node와 per-pod마다 TCP와 DMA 한 쌍이다. 진하기는 배치, 색은 transport다 |
| (a) p99 지연 | 최대가 어디서 갈리는지 보인다 |
| (b) DPU CPU | DMA로 바꿔도 한계는 DPU 4 core다 |
| (c) host CPU | host가 한계가 아니다. 같은 부하에서 DMA 쪽 host CPU가 조금 적다(REPORT 2.2) |
| 빈 원 | drop이 난 점이다. 곡선이 어디서 깨지는지 보인다 |
| OB per-pod 곡선 | 세 번 배포한 것 중 두 번째 배포(TCP와 DMA를 같은 chain에서 잰 것)다. 첫 배포에서만 DMA가 500 req/s에서 drop 6개가 나서 최대가 250이었고, 그 값은 raw(`run` repeat1)와 REPORT 2.1절에 있다 |

## `dpu4/fig_dpu_split`

**말하는 것:** DPU CPU 0–3이 무엇에 쓰이는지를 구성마다 나눴다.
- TCP 구성은 DPU CPU의 37–45%를 kernel에 쓴다. 그중 절반 이상이 네트워킹이다.
- DMA 구성은 kernel 네트워킹 대신 DMA transport를 쓴다.
- per-pod는 per-node보다 runtime, L7 파싱, mTLS가 더 든다.

| 원소 | 이유 |
|---|---|
| 구성 여섯 개 | 이 측정에서 잰 설계 전부의 CPU 구성을 한 축(같은 부하, core 수)에서 비교한다 |
| x축: offered load | 막대마다 보낸 부하(req/s)다. perf 점은 부하 하나씩 쟀다 |
| 구성마다 부하 두 개 | 부하가 오를 때 나뉜 모양이 어떻게 움직이는지 보인다. DMA 구성의 DMA transport는 요청당 크게 준다(OB per-pod 1,217 → 436 µs/요청, REPORT 3.1) |
| 쌓인 항목 | 막대 높이 = CPU 0–3의 busy core(`/proc/stat`)다. 항목은 perf 샘플 비율로 나눴다 |
| 항목 색 | host 분해 그림(`measurement/policy-split`)과 같은 일은 같은 색이다(L7 분홍, policy 진초록, telemetry 연초록, mTLS 보라, runtime 빨강, 네트워킹 주황). DMA transport(청록)만 DPU 그림에만 있다 |
| Not split | symbol이 없는 proxy frame과 CPU 0–3의 다른 프로세스(0.00–0.03 core)를 합친 것이다. 막대 높이를 busy core에 맞추려고 둔다 |
| y축 위끝 4 | CPU 0–3의 용량이다. OB per-pod 500 req/s 두 막대는 이 끝에 닿는다(포화) |

## `dpu4/fig_load_mechanism`

**말하는 것:** 같은 부하에서는 두 최적화 구성의 요청당 DPU CPU가 비슷하다(OB 500 req/s, 6,213 대 5,615 µs). 그런데 부하가 오를 때 줄어드는 항목이 다르다.
- Optimized transport는 DMA transport가 잠듦과 함께 거의 없어진다(1,488 → 48 µs/요청).
- Optimized proxy는 kernel 네트워킹이 packet 수만큼 남는다.
- 그래서 최대 처리량이 3.3배 차이 난다.

| 원소 | 이유 |
|---|---|
| (a)·(b) 요청당 DPU CPU, 항목별 | 부하가 오를 때 어느 항목이 줄어드는지 보인다. 두 칸은 같은 x·y 축이라 길이를 바로 비교할 수 있다 |
| (a)의 빈 오른쪽 | Optimized proxy는 1,000 req/s에서 끝난다. (b)와 같은 축을 쓰기 때문에 생긴다 |
| (c) 요청당 worker 잠듦 | DMA transport는 이 값과 함께 준다. TCP 쪽은 잠듦이 0이 되어도 kernel 네트워킹이 남는다 |
| (d) DPU 포트의 요청당 packet | kernel 네트워킹이 packet 수를 따른다(packet당 16–19 µs). DMA 선은 이 경로에 packet이 없다(요청당 0.004개 미만)는 대조다 |

**mTLS:** 두 구성 모두 proxy 사이를 암호화하지 않는다. 그래도 perf에서 mTLS로 분류된 샘플이 요청당 1–6 µs(합계의 0.1% 이하) 있어서 범례에 남는다. 막대에서는 보이지 않는다. 분류 기준은 `../raw/CLASSIFICATION.md`에 있다.

**뺀 것:**
- **drop이 난 점:** 끝내지 못한 요청이 있어 요청당 값을 비교할 수 없다. 값은 raw에 있다.

## `workloads/fig_gap_by_workload`

**말하는 것:** TCP 쪽 요청당 packet이 부하에 따라 많이 줄어드는 workload일수록 DMA와의 최대 처리량 차이가 작다. OB 3.3, DSB 2.1, microbench 1.4, closed loop(k = 64) 1.18배이고, 네 workload에서 순서가 같다.

| 원소 | 이유 |
|---|---|
| 열 네 개 | workload마다 하나다. 제목에는 그 측정의 DPU core 수만 적는다. microbench만 1 core라서다 |
| 1행: 요청당 DPU CPU | TCP 곡선이 끝나는 곳이 TCP의 최대다. DMA 곡선이 어디까지 가는지가 차이다. 같은 처리량에서 두 곡선이 얼마나 붙어 있는지도 보인다 |
| 2행: TCP의 요청당 packet | 부하에 따라 얼마나 줄어드는지 보인다. OB 1.5배, DSB 3.2배, microbench 7.6배, closed loop 17배다 |
| 2행의 DMA 선 | 이 경로에 packet이 없다는 대조다 |
| (d)·(h)의 x축 = k | closed loop는 연결당 동시 요청 수만 바꾼 측정이다 |

**뺀 것:**
- **제목의 연결 수:** 연결 수(116, 38, 4, 60)의 순서가 차이의 순서와 맞지 않는다(closed loop는 연결 60개인데 차이가 가장 작다). open loop에서는 연결 수를 바꿔 재지 않았다. 그래서 관계를 암시하는 표시를 두지 않는다. 연결 수는 REPORT 4.3의 표에 있다.

**뺀 점:** (c)의 microbench 1행에는 1,000 calls/s 점이 없다. 정확히 1,000 calls/s에서는 DPU의 `/proc/stat` busy(1 ms tick 표본)를 쓸 수 없다는 것을 확인 측정으로 보였다(`measurement/microbench` REPORT 6절). 2행(packet)은 NIC 카운터라 그대로 둔다.
