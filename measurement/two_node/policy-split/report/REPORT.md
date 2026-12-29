# 두 노드 정책 비용 분해: host CPU를 하는 일별로 나누기

## 1. 무엇을 쟀나

`measurement/two_node/ob`와 `measurement/two_node/dsb-patch`의 `fig_policy_all` 구성을 같은 설정으로 다시 쟀다. 막대 하나하나의 host CPU를 **하는 일별로**, **서버마다** 나눴다. 부하는 500, 1,000, 2,000 req/s다. 노드 하나에서 같은 분해를 한 것이 `measurement/policy-split`이고, 항목과 방법은 그것과 같다.

- **배치 (원래 두 노드 측정과 같음):**
  - frontend 서버(jet1)에는 frontend pod가 모두 있다(OB 10개, DSB 10개). mesh control plane도 jet1에 있다.
  - backend 서버(jet2)에는 나머지 앱 pod가 모두 있다.
    - OB: 22개(catalog 4, currency 3, recommendation 8, 나머지 1개씩).
    - DSB: 25개(search 4, profile 3, reservation 2, rate 2, 나머지와 DB·memcached 1개씩).
  - 부하 생성기는 rapids4다. OB는 k6, DSB는 DeathStarBench의 wrk2와 `mixed-workload_type_1.lua`를 쓴다.
- **구성:** no sidecar(mesh를 쓰지 않는 구성, 그림과 표의 No sidecar)와, mesh 네 개(Linkerd, Istio sidecar, Istio ambient, Cilium)마다 두 개씩이다.
  - **L7 경로만**(그림과 표의 L7): L7 proxy 경로만 켠 구성이다.
  - **정책 모두**(그림과 표의 All): 그 mesh가 지원하는 정책(인가, header 조작, rate limit, access log, metrics, tracing 등)을 모두 켠 구성이다. manifest는 원래와 같다.
- **ambient waypoint (두 노드 규칙, `../../DESIGN.md` 4절):**
  - 500 req/s: 1 × 8. OB는 jet1에, DSB는 jet2에 둔다.
  - 1,000 req/s: 2 × 4. 노드마다 하나씩 둔다.
  - 2,000 req/s: 4 × 4. 노드마다 반씩 둔다.
- **나눈 항목:** `measurement/policy-split`과 같다.

| 항목 | 내용 |
|---|---|
| Host application | 앱 container의 user 시간 중 서비스 자신의 코드. 언어 runtime(Go scheduler·GC, interpreter, JIT 코드)과 redis·DB를 포함한다 |
| RPC library | 앱 container의 user 시간 중 gRPC·HTTP/2·protobuf 라이브러리(생성된 `*.pb` 코드 포함) |
| Host kernel (networking) | 앱 container의 kernel 시간: syscall, TCP/IP, loopback·veth, netfilter, scheduler |
| Mesh networking + kernel | mesh proxy(sidecar, ztunnel, waypoint, cilium-envoy)의 kernel 시간 |
| L7 protocol parsing | proxy의 HTTP/2·HTTP codec, stream·body 처리 |
| Policy enforcement | proxy의 routing, 부하 분산, retry·timeout, rate limit, 인가 |
| Telemetry | proxy의 metrics, tracing, access log. 정책을 걸지 않은 L7 경로만 구성에도 mesh의 기본 metrics가 있다 |
| mTLS | proxy의 TLS handshake와 record 암복호화 |
| Proxy runtime | proxy의 event loop, buffer, 메모리 할당, 그 밖의 모든 것 |
| Proxy, not split | cilium-envoy의 user 시간. binary에 symbol이 없어 나눌 수 없다 |
| Kernel outside processes | 어느 cgroup에도 잡히지 않은 kernel 일(idle CPU의 network softirq, ksoftirqd) |
| Management | mesh agent(cilium-agent, istio-cni), mesh control plane(jet1), containerd, kubelet, Kubernetes control plane(jet2), container log 처리 |

host CPU는 두 서버의 합이다. 원래 두 노드 그림과 같다.

## 2. 결과

그림은 `../fig/fig_policy_split_ob`, `../fig/fig_policy_split_dsb`다. 막대는 두 서버의 합이고, 막대 위 숫자는 no sidecar 대비 host CPU 배율이다. policy enforcement(진한 초록)와 telemetry(연한 초록)는 다른 색이다. 서버별 값은 `../raw/split_*.csv`의 `server` 열(jet1, jet2)에 있다.

### 2.1 막대 높이는 원래 두 노드 측정과 같다

500 req/s의 host CPU(core, 두 서버 합)다. 괄호 안은 `two_node/{ob,dsb-patch}/raw/host_policy_all_r500.csv`의 값이다.

| | no sidecar | Linkerd L7 / All | Istio sidecar L7 / All | Istio ambient L7 / All | Cilium L7 / All |
|---|---|---|---|---|---|
| OB | 4.46 (4.30) | 6.20 (6.32) / 7.69 (7.69) | 7.50 (7.50) / 8.41 (8.33) | 6.97 (6.91) / 7.64 (7.76) | 5.77 (5.88) / 7.19 (7.11) |
| DSB | 1.65 (1.72) | 2.51 (2.48) / 3.00 (3.05) | 2.91 (2.91) / 3.22 (3.14) | 2.86 (2.90) / 3.02 (3.06) | 2.23 (2.20) / 2.75 (2.81) |

- **mesh 막대:** 원래와 −2.4%에서 +2.6% 차이다.
- **no sidecar 막대:** OB는 +3.6%, DSB는 −3.9%다. 그래서 막대 위 배율도 원래와 조금 다르다.
  - OB All: 이번 1.73/1.89/1.72/1.61x, 원래 1.79/1.94/1.80/1.65x.
  - DSB All: 이번 1.82/1.95/1.83/1.66x, 원래 1.78/1.83/1.78/1.64x.
  - DSB no sidecar 500 req/s는 이날 따로 배포한 두 번에서 1.66, 1.65 core였다. 구성마다 한 번씩 쟀으므로, 그림끼리 배율이 0.1x 안팎 다른 것은 이 변동 안이다.
- **1,000·2,000 req/s 점은 원래 부하 곡선 위에 있다.** 18점이 원래 두 노드 부하 곡선의 같은 부하와 host CPU −2.5%에서 +2.1% 차이이고, p50도 같다. 원래 곡선은 `two_node/{ob,dsb-patch}/raw/load_curve.csv`다.
  - 예외는 OB Cilium All 2,000 req/s다. host CPU는 같지만(19.59 vs 19.50 core), p50이 128 ms로 원래 곡선의 92 ms보다 길다. 이 부하가 그 곡선의 무릎이다(2.5절).

### 2.2 proxy CPU는 어디에 쓰이나

proxy CPU 안에서 각 항목이 차지하는 비율이다(OB, 1,000 req/s, 두 서버 합). 괄호 안은 노드 하나 측정(`measurement/policy-split`)의 같은 점이다.

| | proxy CPU (core) | networking + kernel | L7 parsing | policy | telemetry | mTLS | runtime |
|---|---|---|---|---|---|---|---|
| Linkerd, L7 | 4.51 | 32% (30) | 27% (28) | 5% (5) | 9% (10) | 3% (4) | 23% (24) |
| Linkerd, All | 5.75 | 28% (27) | 25% (26) | 7% (8) | 15% (15) | 3% (3) | 22% (22) |
| Istio sidecar, L7 | 6.77 | 20% (20) | 34% (33) | 10% (10) | 10% (9) | 5% (5) | 22% (23) |
| Istio sidecar, All | 7.69 | 19% (18) | 32% (32) | 10% (11) | 12% (13) | 4% (4) | 22% (22) |
| Istio ambient, L7 | 5.76 | 41% (37) | 20% (22) | 6% (7) | 5% (6) | 5% (6) | 23% (23) |
| Istio ambient, All | 6.22 | 38% (34) | 21% (22) | 7% (7) | 7% (8) | 5% (5) | 22% (23) |
| Cilium, L7 | 2.88 | 26% (25) | user 74% (나눌 수 없음) | | | | |
| Cilium, All | 3.36 | 26% (27) | user 74% (나눌 수 없음) | | | | |

- **노드 하나와 같은 점:** 비율은 대부분 노드 하나와 ±3%p 안에서 같다. 이는 DSB와 다른 부하(500, 2,000 req/s)에도 해당한다.
- **노드 하나와 다른 점:** ambient의 networking + kernel만 4–5%p 높다(OB 41, 38%; DSB 44, 41%).
- **정책을 걸지 않은 L7 경로만 구성에도 policy와 telemetry가 있다.**
  - policy는 routing과 부하 분산이다: Linkerd 4–5%, Istio sidecar 10–11%, ambient 5–6%.
  - telemetry는 mesh의 기본 metrics다: Linkerd 9–10%, Istio sidecar 9–10%, ambient 5–6%.
  - 둘을 합친 몫에서 telemetry가 차지하는 비율은 Linkerd 64–69%, Istio sidecar 47–48%, ambient 45–50%다.
- **두 앱, 세 부하에 걸친 범위:**
  - L7 파싱: Linkerd 25–27%, Istio sidecar 31–34%, ambient 19–22%.
  - 정책을 모두 켰을 때:
    - policy: Linkerd 6–8%, Istio sidecar 10–11%, ambient 6–7%.
    - telemetry: Linkerd 14–15%, Istio sidecar 12–13%, ambient 7–8%.
    - Linkerd(OB, 1,000 req/s)에서 policy와 telemetry의 합은 0.64에서 1.31 core로 늘고, 그중 telemetry는 0.42에서 0.89 core로 는다.
  - mTLS: 3–5%.
  - networking + kernel: Linkerd 28–35%, Istio sidecar 19–23%, ambient 37–44%, Cilium 25–28%.
  - runtime: 21–23%.
- **Cilium:** 정책을 모두 켜면 cilium-agent가 0.93 core(OB, 500 req/s), 1.61 core(1,000), 2.16 core(2,000)를 쓴다. 이 몫은 management에 들어간다. L7 경로만 구성의 agent는 0.04–0.06 core다.

### 2.3 앱 쪽: RPC 라이브러리와 kernel

no sidecar에서 host CPU(두 서버 합) 중 각 항목의 몫이다.

| | Host application | RPC library | Host kernel (networking) | Kernel outside processes | Management |
|---|---|---|---|---|---|
| OB, 500 / 1,000 / 2,000 req/s | 29 / 30 / 30% | 15 / 16 / 17% | 24 / 26 / 29% | 19 / 17 / 14% | 12 / 11 / 10% |
| DSB, 500 / 1,000 / 2,000 req/s | 21 / 23 / 24% | 16 / 17 / 20% | 25 / 29 / 31% | 23 / 21 / 19% | 15 / 10 / 5% |

- **mesh를 켜도 앱 쪽 세 항목의 합은 거의 그대로다.** 세 항목은 host application, RPC, host kernel이다. no sidecar와의 차이는 다음과 같다.
  - 500 req/s: OB −0.35~+0.08 core, DSB −0.10~0.00 core.
  - 1,000 req/s: OB −0.31~+0.44 core, DSB −0.18~+0.04 core.
  - DSB 2,000 req/s: −0.32~+0.15 core.
- **OB 2,000 req/s만 다르다.** mesh 구성의 앱 쪽 합이 no sidecar보다 1.2–2.6 core 작다.
  - 줄어든 몫은 대부분 backend 서버(jet2)에서 나온다.
  - 항목별로 보면 host kernel이 −0.6~−1.5 core, host application이 −0.4~−0.8 core 줄었다.
  - 이때 어느 서버도 다 차지 않았다. 가장 높은 값이 jet2 13.55, jet1 11.76 core(16 core 중)다.
- **그래서 OB 2,000 req/s의 막대 배율은 proxy CPU를 다 보여주지 않는다.** 아래 표는 no sidecar보다 늘어난 host CPU를 나눈 것이다(OB, core). 늘어난 host = proxy CPU + 앱 쪽 변화 + kernel outside processes 변화 + management 변화.

| OB | 1,000 req/s: 늘어난 host | proxy CPU | 앱 쪽 변화 | 2,000 req/s: 늘어난 host | proxy CPU | 앱 쪽 변화 |
|---|---|---|---|---|---|---|
| Linkerd L7 / All | +4.46 / +7.18 | 4.51 / 5.75 | −0.31 / +0.16 | +6.37 / +8.27 | 8.60 / 10.01 | −1.92 / −1.96 |
| Istio sidecar L7 / All | +6.80 / +8.09 | 6.77 / 7.69 | −0.17 / +0.08 | +8.24 / +9.44 | 11.62 / 12.75 | −2.57 / −2.37 |
| Istio ambient L7 / All | +6.21 / +7.20 | 5.76 / 6.22 | +0.04 / +0.44 | +8.11 / +8.93 | 10.60 / 11.07 | −2.00 / −1.53 |
| Cilium L7 | +3.02 | 2.88 | −0.07 | +3.74 | 5.29 | −1.17 |

  - 1,000 req/s에서는 늘어난 host가 proxy CPU와 같거나 크다.
    - L7 경로만 구성은 −0.05~+0.45 core 차이다.
    - All 구성은 +0.40~+2.09 core 크다. 가장 큰 두 경우는 management가 는 것이다: Cilium All +1.74 core(그중 cilium-agent 1.61 core), Linkerd All +0.99 core. Cilium All은 표에서 뺐다(2,000 req/s 점이 2.5절 규칙으로 빠짐). 1,000 req/s는 늘어난 host +5.45, proxy 3.36, 앱 쪽 +0.15 core다.
  - 2,000 req/s에서는 늘어난 host가 proxy CPU보다 1.6–3.4 core 작다. 같은 점에서 앱 쪽과 kernel outside processes(−0.2~−0.9 core)가 줄었다.
  - 그래서 Linkerd L7의 배율이 1.53x(1,000)에서 1.40x(2,000)로 내려가도, proxy CPU는 no sidecar 대비 0.54배(4.51/8.41)에서 0.54배(8.60/15.87)로 그대로다.

### 2.4 두 서버에 어떻게 나뉘나

1,000 req/s에서 frontend 서버(jet1)가 차지하는 몫이다. 나머지는 backend 서버(jet2)에 떨어진다.

| | host CPU | proxy CPU | 그중 L7 파싱 | 그중 policy + telemetry | 앱 (application / RPC / kernel) |
|---|---|---|---|---|---|
| OB no sidecar | 37% | – | – | – | 31 / 39 / 37% |
| OB Linkerd L7 / All | 39 / 37% | 42 / 43% | 41 / 41% | 45 / 45% | 31 / 41 / 39%, 29 / 43 / 39% |
| OB Istio sidecar L7 / All | 39 / 40% | 42 / 43% | 43 / 44% | 44 / 45% | 30 / 40 / 41%, 29 / 42 / 42% |
| OB Istio ambient L7 / All | 42 / 43% | 47 / 50% | 47 / 50% | 47 / 52% | 31 / 41 / 41%, 28 / 41 / 42% |
| OB Cilium L7 / All | 30 / 27% | 10 / 10% | – | – | 31 / 38 / 40%, 30 / 37 / 39% |
| DSB no sidecar | 34% | – | – | – | 35 / 29 / 32% |
| DSB Linkerd L7 / All | 34 / 32% | 34 / 34% | 35 / 36% | 39 / 39% | 34 / 28 / 31%, 34 / 26 / 30% |
| DSB Istio sidecar L7 / All | 34 / 34% | 33 / 34% | 35 / 36% | 37 / 37% | 35 / 27 / 31%, 34 / 27 / 31% |
| DSB Istio ambient L7 / All | 37 / 39% | 41 / 45% | 44 / 54% | 47 / 55% | 32 / 27 / 32%, 32 / 26 / 32% |
| DSB Cilium L7 / All | 30 / 28% | 17 / 18% | – | – | 34 / 27 / 33%, 34 / 27 / 33% |

- **sidecar mesh(Linkerd, Istio sidecar):** proxy CPU가 앱 CPU와 비슷한 비율로 두 서버에 나뉜다.
- **ambient:** proxy CPU의 jet1 몫이 sidecar보다 크다(OB 47–50%, DSB 41–45%). waypoint는 1,000 req/s에서 노드마다 하나다.
- **Cilium:** proxy CPU의 82–90%가 jet2에 떨어진다. cilium-envoy가 받는 쪽 노드에서 L7을 처리하고, frontend가 부르는 서비스는 모두 jet2에 있다.
- **mesh control plane:** jet1에서 모든 점이 0.03 core 이하다. 가장 큰 점은 OB Istio sidecar All 2,000 req/s이고, 그중 OpenTelemetry collector가 0.024 core다.

### 2.5 그림에서 뺀 점

- **drop과 실패:** drop은 부하 생성기가 정해진 때 보내지 못한 요청이다(OB k6의 dropped iterations. DSB의 wrk2는 연결을 유지해서 drop이 없다). 실패는 응답이 오류인 요청이다. DSB의 실패는 wrk2 출력의 2xx·3xx가 아닌 응답과 소켓 오류 connect·read·write다. `Socket errors`의 `timeout` 수는 실패가 아니다(wrk2는 2 s마다 마지막 요청을 쓴 지 2 s가 지난 연결을 셀 뿐, 연결을 닫거나 요청을 실패로 돌리지 않는다).
- **규칙:** 요청이 drop·실패했거나, container가 재시작했거나, p99가 200 ms 이상인 점은 그림에서 뺀다. p99 200 ms는 두 노드 측정이 부하 곡선의 무릎을 잰 범위의 시작이다(`../../DESIGN.md` 6절). 이 범위에서는 부하가 조금만 늘어도 지연이 급하게 늘고, 같은 부하라도 배포마다 지연이 다르다(OB Cilium All 2,000 req/s: 원래 p50 92 ms, 이번 128 ms). 그래서 막대 그림의 비교에서 뺀다.
- **뺀 점은 하나다: OB Cilium All, 2,000 req/s.** p50 128 ms, p99 719 ms이고, drop은 없다. 다른 71개 점은 p99가 61.3 ms 이하이고, drop·실패·재시작이 없다.
  - 원래 두 노드 부하 곡선에서도 이 부하가 무릎이었다(p50 92 ms, p99 233 ms, 여러 배포의 평균).
  - host CPU는 19.59 core로 L7(19.61 core)과 같다. 원래 곡선의 같은 부하는 19.50 core였다.
  - 같은 부하의 L7과 비교하면 proxy CPU는 더 작고(4.95 vs 5.29 core), 앱 쪽이 1.3 core 더 줄었으며, cilium-agent가 2.10 core 더 쓴다.
  - 두 서버는 다 차지 않았고(jet2 12.99, jet1 6.59 core), 이 점의 가장 바쁜 cilium-envoy thread는 0.35 core다.
  - 값은 `../raw/split_ob.csv`에 있다.

## 3. 어떻게 쟀나

### 측정

- **배포:** 구성마다 새로 배포하고 정책이 걸렸는지 읽어서 확인했다. 첫 부하는 250 req/s(배포의 데움)다. 이어서 500, 1,000, 2,000 req/s를 쟀다.
- **ambient 배포:** waypoint 설정마다 따로 배포했다. 각 배포는 한 단계 낮은 부하로 먼저 데웠다.
  - 1 × 8: 250, 500 req/s.
  - 2 × 4: 500(데움), 1,000 req/s.
  - 4 × 4: 1,000(데움), 2,000 req/s.
  - 그림과 표에는 각 부하의 규칙 설정 점만 쓴다. 250 req/s 점과 데움 점은 `raw`에만 있다.
- **CPU 창과 perf:**
  - 점마다 CPU 창(profiler 없음)에서 두 서버의 host CPU를 같은 시각에 쟀다. 시각은 서버마다 시계 차를 보정했다.
  - CPU 창이 끝나고 0.3 s 뒤부터 두 서버에서 같은 4.5 s 동안 모든 CPU의 perf record를 했다(cycles, 499 Hz, call graph LBR, 모든 cgroup).
  - OB는 CPU 창이 2.5–10 s, perf가 10.3–14.8 s다.
  - DSB는 wrk2 보정이 끝난 뒤라 CPU 창이 10.6–18.1 s, perf가 18.4–22.9 s다.
  - perf script는 점이 끝난 직후 각 서버에서 돌렸다. container와 그 binary가 아직 있을 때다.
- **분해:** 서버마다 노드 하나 측정과 같은 방식으로 나눴다(`pcost_split.py`).
  - 각 그룹(앱 container, proxy, 그 밖)의 CPU 창 core를 같은 서버, 같은 그룹의 perf 비율로 나눴다.
  - 두 서버의 값을 더한 것이 그림의 막대다.
  - perf가 잡은 core와 CPU 창 core의 비율은 서버별로 앱 0.83–1.00, proxy 0.88–1.09다(500–2,000 req/s). 노드 하나 측정은 0.85–1.07이었다.
- **host CPU:** 서버마다 `/proc/stat` busy에서 로그인 세션(user.slice)을 뺀 값이다. 1절의 항목을 모두 더하면 host CPU가 된다.
- **perf 분류에 쓰는 container:** 서버마다 앱 container와 mesh proxy만 쓴다. 노드 하나 측정에서 쓴 목록과 같다.
  - 두 노드 측정은 점마다 mesh agent(cilium-agent, istio-cni), control plane, 다른 사용자의 pod도 기록한다.
  - 이것들을 분류에 넣으면 앱으로 세게 된다. 그래서 분류에서 빼고, management(`hostdp.py`)로 보냈다.
- **proxy 쪽 분류:** leaf에서 call chain을 따라 올라가며, 공통 frame을 건너뛰고 처음 규칙에 맞는 frame이 정한다. Linkerd와 ztunnel은 Rust 이름, Envoy는 C++ 이름으로 나눈다. 규칙 전부는 `../raw/CLASSIFICATION.md`에 있다.
  - jet1에는 Linkerd proxy의 debug symbol이 없었다. 그래서 jet2와 같은 파일을 jet1의 perf symbol cache에 넣었다. build id는 8a215ca9로 같고, 모든 Linkerd frame이 이름을 얻었다.
- **앱 쪽 RPC 분류:** 노드 하나 측정과 같다. leaf에서 위로 올라가며 공통 함수(언어 runtime, 표준 라이브러리, libc)가 아닌 첫 함수로 정한다.
- **DSB 서비스의 함수 이름:** hotelReservation의 Go binary에는 symbol table이 없다. 그래서 binary의 `.gopclntab`에서 이름을 찾았다(`../scripts/gosym.py`).
  - 쓴 binary는 jet2 containerd에 있는 `hotel-reservation:choibar-0c51ca2` 이미지 layer의 파일과 md5가 같다.
  - 측정한 Go frame은 모두 이름을 얻었다.

### 조건

- **원래 두 노드 측정과 같다고 확인한 것:**
  - 원래 측정 때 harness 사본과 지금 코드로 만든 manifest가 바이트 단위로 같다. OB 37개, DSB 28개이고, 9개 구성의 기본 배포와 정책 step을 모두 포함한다.
  - DSB 실행 이미지 digest가 원래와 모두 같다. OB Go 서비스 binary의 md5도 원래와 같다.
  - 두 서버의 앱 트리가 같다(`prep2n.sh check`).
- **CPU 설정:** jet1과 jet2 모두 core 2.3 GHz 고정, turbo off, uncore 고정, SMT off, C6·C6P 끔이다. 측정이 끝나면 원래대로 되돌렸다.
- **jet2 kernel은 6.8.0-149다.** 원래 두 노드 측정은 6.8.0-146이었다. jet1은 6.8.0-147로 같다.
- **rapids4 (부하 생성기):**
  - 2.2 GHz 고정, turbo off이고, frontend로 가는 route는 jet1을 거친다.
  - `tcp_tw_reuse`는 원래 측정과 같게 했다. OB는 rapids4 기본값 2를 그대로 두었고, DSB는 1로 바꿨다.
- **다른 사용:**
  - 점의 CPU 창에 로그인 세션과 다른 사용자 pod가 어느 서버에서든 0.3 core 이상이면 그 점을 다시 재는 규칙을 걸었다. 이번에는 다시 잰 점이 없다.
  - 측정 동안 같은 rig을 쓰는 다른 작업 세션은 rig을 쓰지 않았다.
- **측정 시각:** 2026-11-23, OB 15:33–16:25, DSB 16:26–17:28.

## 4. 한계

- **Cilium의 proxy user 시간은 나눌 수 없다.** 배포된 `cilium-envoy`에 symbol이 없다. kernel 시간만 따로 나온다.
- **OB의 RPC 몫은 실제보다 작다.** RPC로 잡히는 것은 Go 서비스와 Python의 gRPC C core뿐이다. C#(cart), Node(currency, payment), Java(ad)의 gRPC는 JIT 코드라 앱에 들어간다.
- **공통 함수의 비용은 부른 쪽으로 간다.** memcpy, 메모리 할당 같은 공통 함수는 proxy에서도 앱에서도 건너뛰고, 그 함수를 부른 쪽 frame의 항목으로 센다. 기록된 call chain 안에서 규칙에 맞는 frame이 없으면 proxy는 runtime, 앱은 Host application이다.
- **점마다 한 번 쟀다.**
- **OB ambient All, 2,000 req/s:** 이 배포에서 waypoint worker 하나가 0.81 core에 닿았다. 원래 규칙의 기준은 0.8 core다. 이 부하의 설정(4 × 4)은 원래 두 노드 측정이 정한 대로 썼다. 다른 점의 가장 바쁜 proxy thread는 0.63 core 이하다.

### 측정하지 않은 것

- **OB 2,000 req/s에서 mesh를 켜면 앱 쪽 CPU가 1.2–2.6 core 주는 이유(2.3절).** 이번 측정은 앱의 wakeup이나 scheduler 이벤트를 세지 않았다.
- **OB Cilium All이 2,000 req/s에서 무릎에 드는 이유(2.5절).** 두 서버와 cilium-envoy thread는 차지 않았다. 다른 무엇이 막는지는 재지 않았다.
- **ambient의 networking + kernel 몫이 노드 하나보다 4–5%p 높은 이유(2.2절).** proxy kernel 시간을 경로별로 나누지 않았다.

## 5. 파일

| 위치 | 내용 |
|---|---|
| `../raw/split_ob.csv`, `split_dsb.csv` | 점마다 서버별(`server` = jet2, jet1) 행과 두 서버 합(`both`) 행. 열은 1절의 항목별 core(telemetry 따로), p50·p99, drop, 재시작, waypoint 설정, perf 검증 값(`perf_app_cores`, `perf_proxy_cores`), mesh control plane core, 원본 폴더다. 값은 반올림하지 않았다 |
| `../raw/fig_policy_split_ob.csv`, `fig_policy_split_dsb.csv` | 그림이 그린 막대 하나에 한 줄(항목별 높이, host, 배율) |
| `../raw/CLASSIFICATION.md` | 분류 기준 |
| `../fig/fig_policy_split_ob`, `fig_policy_split_dsb` | 그림(두 서버 합) |
| `../scripts/pcost_split_2n.py` | 분해. 예: `python3 pcost_split_2n.py <결과 폴더>/ob ob out.csv`. DSB는 `GOSYM_BIN=<서비스 binary 폴더>`를 준다 |
| `../scripts/pcost_split.py`, `gosym.py` | 서버 하나의 분해(노드 하나 측정과 같은 파일), Go 함수 이름 |
| `../scripts/classify.py`, `hostdp.py` | proxy 이름 규칙과 kernel/user 구분, management 계산(`mesh-bench/overhead/`의 사본, 측정 때와 같은 파일) |
| `../scripts/plot_pcost.py` | 그림(`SERVER=both`, 기본값; `jet1`·`jet2`면 서버 하나). 2.5절의 규칙으로 점을 뺀다 |
| `../scripts/harness/` | 측정 스크립트: `master-2n.sh`(OB, DSB 순서), `pcost-2n.sh`(구성·부하 계획), `run_2n.sh`·`run_2n.py`(두 노드 harness, `PERF2N=1`로 perf, `LG_TW=keep`) |
| 원본 | `mesh-bench/results/twonode-pcost-20261123-noc6/{ob,dsb}`(점마다 summary, 서버별 snap·perf, CPU 창). 15:20에 사용자 지시로 멈춘 첫 시도는 `twonode-pcost-20261123-noc6-aborted1520`에 있고, 쓰지 않았다 |
