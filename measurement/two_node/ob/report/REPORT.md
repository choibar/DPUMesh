# Baseline 측정: Online Boutique, 두 노드 (frontend 서버(jet1), backend 서버(jet2))

Online Boutique(OB) v0.10.7을 두 서버에 나눠 띄우고, no sidecar와 Linkerd, Istio sidecar, Istio ambient, Cilium에서 host CPU와 지연을 쟀다. frontend는 jet1, 나머지 pod는 jet2, 부하 생성기는 rapids4에 두었다. 노드 하나 측정(`measurement/ob`)과 같은 설정으로 쟀고, 정책 하나하나의 비용(노드 하나 측정의 Fig. B)은 재지 않았다. 2026-11-13 22:45부터 11-14 09:47까지 쟀다. 그림은 `measurement/plot_figs_2n.py`로 그렸다. 실험 조건은 `raw/conditions.csv`에도 같은 내용이 있다. 설계는 `../../DESIGN.md`에 있다.

**용어** (괄호는 그림의 영어 이름)
- **no sidecar**(No sidecar): mesh를 쓰지 않는 구성이다. 구성 키는 `N0-nosidecar`다.
- **L7 경로만**(L7 proxy path only, 짧게 L7): mesh의 L7 proxy 경로만 켠 구성이다. "L7 경로가 더하는 CPU"는 이 구성의 host CPU − no sidecar의 host CPU다.
- **정책 모두**(Every supported policy, 짧게 All): 그 mesh가 지원하는 정책(인가, header 조작, rate limit, access log, metrics, tracing 등)을 모두 켠 구성이다.
- **frontend 서버(jet1), backend 서버(jet2)**(frontend server (jet1), backend server (jet2)): frontend pod를 둔 서버와 나머지 pod를 둔 서버다.
- **drop, 실패:** drop은 부하 생성기가 정해진 때 보내지 못한 요청(k6 dropped iterations), 실패는 응답이 오류인 요청이다.
- **보낸 부하**(offered load, req/s), **성공한 처리량**(achieved throughput, req/s): k6에 정한 초당 요청 수와, 그중 성공으로 끝난 요청/s다.
- **최대 처리량:** drop·실패가 없고 p99가 1 s 아래인 가장 높은 부하다.

## 1. 설정

**기계**

| | frontend 서버(jet1) | backend 서버(jet2) | rapids4 (부하 생성) |
|---|---|---|---|
| CPU | Intel Xeon 6515P, 16 core | 같음 | Intel Xeon Gold 6554S, 36 core (core마다 thread 하나) |
| OS | Ubuntu 24.04, kernel 6.8.0-147 | Ubuntu 24.04, kernel 6.8.0-146 | Ubuntu 22.04, kernel 5.15.0-194 |
| 하는 일 | frontend pod 10개, 이 노드의 mesh data plane, mesh control plane(Linkerd, istiod, cilium-operator, OpenTelemetry collector) | 나머지 앱 pod 22개, 이 노드의 mesh data plane, Kubernetes control plane | k6 (CPU 0–35) |

- **CPU 설정:**
  - jet1·jet2: core 2.3 GHz 고정(performance governor, turbo off), uncore 2.2 / 2.5 GHz 고정, SMT off, C6·C6P 끔(C1·C1E 켬), THP madvise, irqbalance 끔. 단계마다 두 서버의 설정을 읽어 `chain.log`에 남겼다.
  - rapids4: core 2.2 GHz 고정(turbo off), core마다 thread 하나(SMT 없음). 끝나면 원래대로 돌렸다.
- **부하 경로:** rapids4 → jet1(kube-proxy가 frontend Service의 ClusterIP를 jet1의 frontend pod로 보냄, 1 Gbit/s) → frontend → jet2의 backend(flannel host-gw, BlueField PF0 200 Gbit/s). rapids4의 링크는 가장 높은 부하에서도 0.45 Gbit/s 아래였다.
- **Kubernetes:** 1.34.11, flannel(host-gw). Cilium 구성에서는 두 서버 모두 Cilium을 flannel 뒤에 이어 붙인다.

**mesh** (버전과 proxy 설정은 노드 하나 측정과 같다. 노드마다 공유하는 proxy는 두 서버에 하나씩 있다)

| | 버전 | 설정 |
|---|---|---|
| Linkerd | edge-26.8.4 | sidecar proxy worker 1 |
| Istio sidecar | 1.31.1 | concurrency 1 |
| Istio ambient | 1.31.1 | ztunnel worker 8(서버마다). waypoint(replica × worker, 위치)는 250 req/s 이하 1 × 2와 500 req/s 1 × 8을 jet1에, 1,000 req/s 2 × 4와 그 위 4 × 4를 서버마다 반씩 |
| Cilium | 1.20.4 | cilium-envoy worker 16(서버마다). L7 경로만 구성은 Envoy access log 끔 |

- Linkerd, Istio sidecar, ambient는 mTLS가 켜져 있다.

**앱 (pod 32개)**

| 서비스 | pod | 서버 |
|---|---|---|
| frontend | 10 | jet1 |
| productcatalog | 4 | jet2 |
| recommendation | 8 | jet2 |
| currency | 3 | jet2 |
| cart, ad, checkout, shipping, email, payment, redis | 1개씩 | jet2 |

- 노드 하나 측정과 같은 바이너리와 설정이다(Go 서비스 `.build-cw`, CPU request 100m(redis 70m), limit 없음, recommendation `MAX_WORKERS` 40). 구성마다 앱을 새로 배포했다.
- pod 수는 이 배치에서 다시 찾았다(2절).

**부하:** rapids4의 k6, 고정 도착률(open loop). 요청 비율, VU 수, 한 점의 구간(2 s 데우기 + 13 s 측정, CPU 2.5–10 s)은 노드 하나 측정과 같다. k6와 스크립트도 md5가 같다.

**host CPU:** 서버마다 `/proc/stat` busy core에서 로그인 세션(`user.slice`)을 뺀 값이다. 그림의 host는 두 서버의 합이다. 관리 프로세스(containerd, kubelet, control plane, mesh agent)는 들어 있다.

**경로 확인:** 모든 pod를 jet2에 두고(노드 하나 배치) no sidecar 500 req/s를 rapids4에서 보냈다. jet2 host 4.42 core(노드 하나 측정 4.25), p50 4.3 ms(3.83)였다. 지연 +0.4 ms는 rapids4 → jet1 구간(왕복 0.34 ms)이다.

## 2. pod 수 정하기

노드 하나에서 가장 좋던 배치(26 pod)가 두 서버에서도 가장 좋다는 보장이 없어서 다시 찾았다. `measurement/dsb-patch`와 같은 규칙이다.
- 모든 mesh가 같은 배치를 쓴다.
- 작은 배치에서 시작한다. no sidecar와 mesh마다 L7 경로만 구성을 1,000 req/s 간격으로 곡선 끝까지 잰다. 서비스마다 pod당 CPU, 가장 바쁜 thread, CPU를 기다린 시간도 기록한다.
- 곡선 끝보다 먼저 0.8 core에 닿은 thread가 있으면 그 서비스의 pod를 늘린다. 막힌 thread가 없는데 먼저 차는 서버(jet2)에 core가 남으면, 가장 바쁜 것을 늘린다.
- 모든 곡선이 jet2를 다 쓰고(idle 0.3 core 근처) 막힌 thread 없이 끝나면 멈춘다.
- frontend만 있는 jet1은 곡선 끝에서도 core가 남는다. 이 배치의 성질이라 막힘으로 세지 않는다.

recommendation은 Python이라 프로세스 하나가 core 하나 근처에서 멈춘다(GIL). thread 하나로는 드러나지 않아서 pod당 CPU로 본다.

| 후보 | frontend / catalog / currency / recommendation | pod | 막힌 것 (처음 0.8 core에 닿은 부하) | 늘린 것 |
|---|---|---|---|---|
| k1 | 4 / 2 / 1 / 4 | 18 | Istio catalog sidecar 0.83 (2,000), Linkerd frontend proxy 0.87 (3,000), currency 0.83 (3,000) | frontend, catalog, currency |
| k2 | 6 / 3 / 2 / 4 | 22 | Istio frontend sidecar 0.87 (3,000), Linkerd frontend proxy 0.82 (4,000); no sidecar: jet2 idle 1.7–2.0인데 recommendation pod당 0.97 core | frontend, recommendation |
| k3 | 8 / 3 / 2 / 6 | 26 | Istio frontend sidecar 0.80 (4,000), currency 0.80 (7,000); Linkerd: 막힘 없이 idle 0.63–0.68, 가장 바쁜 것 frontend proxy 0.74 | frontend, currency |
| k4 | 10 / 3 / 3 / 6 | 29 | 막힌 thread 없음. Istio: idle 0.39–0.40, catalog sidecar 0.77; no sidecar: idle 0.67–1.06, recommendation 0.73 | catalog, recommendation |
| **k5** | **10 / 4 / 3 / 8** | **32** | 막힌 thread 없음(가장 바쁜 것 0.75 core). 곡선 끝 jet2 idle: no sidecar 0.28–0.29, Linkerd 0.29–0.30, Istio 0.18–0.63, ambient 0.18–0.19, Cilium 0.39–0.43 | 멈춤 |

- k5는 앞서 노드 하나 배치(26 pod)에서 출발해 막힌 것을 늘려 간 길(26 → 29 → 32)의 끝과 같은 배치다. 두 길이 같은 곳에서 멈췄다. 표의 k5 줄은 그때 잰 값이다(`layout/s2`).
- **Cilium은 어느 후보에서도 곡선 끝에 jet2 core가 0.4 core 넘게 남았다**(k1 0.71–0.75, k3 0.46–0.51, k4 0.45–0.46, k5 0.39–0.43). 막힌 thread는 없다. cilium-envoy worker는 0.5 core 아래이고, cilium-envoy는 서버마다 하나라 늘릴 수 없다. 본 측정의 곡선(4.3, 세 번 평균)에서는 최대 처리량에서 jet2 idle이 0.32 core였다.
- **배치마다 최대 처리량은 크게 다르지 않다.** 최대 처리량(1,000 req/s 간격)은 no sidecar 5,000–8,000, Linkerd 5,000–6,000, Istio 4,000–5,000, ambient 5,000–6,000, Cilium 5,000–6,000 req/s였다. pod를 늘리면 막힌 thread는 풀리지만 같은 부하의 CPU도 는다.
- 원본: `mesh-bench/results/twonode-ob-20261113-noc6/layout/k1`–`k4`, `s1`, `s2`, 사전 측정 `pilot/`(26 pod). 표는 `overhead/cap2n.py`가 만든다.

**ambient waypoint.** waypoint는 Deployment라 크기와 위치를 정해야 한다. 노드 하나 측정처럼 부하마다 가장 바쁜 thread가 0.8 core 아래인 가장 싼 설정을 쓰고, 위치는 사전 측정(26·29 pod)으로 정했다.

| 부하 | 설정 | 위치 | 잰 것 |
|---|---|---|---|
| 250 req/s 이하 | 1 × 2 | jet1 | jet2에 둘 때보다 host 0.03–0.11 core, p50 0.2–0.4 ms 낮다 |
| 500 req/s | 1 × 8 | jet1 | host 0.49 core, p50 0.6 ms 낮다 |
| 1,000 req/s | 2 × 4 | 서버마다 1 | thread 0.70 core. 둘 다 jet2에 두면 host가 0.28 core 많다 |
| 1,250–3,500 req/s | 4 × 4 | 서버마다 2 | 2 × 4는 2,000 req/s부터 worker 8개가 모두 0.8–0.99 core다. 4 × 4를 jet1에만 두면 jet1이 먼저 찬다(waypoint만 7.6 core). 반씩 두면 jet2가 차서 끝난다 |
| 3,750 req/s 이상 | 6 × 4 | 서버마다 3 | 4 × 4는 정책 모두의 반복 한 번에서 worker 하나가 3,750–5,000 req/s에 0.81–0.87 core였다(4.3) |

## 3. 무엇을 쟀나

결과 폴더는 `mesh-bench/results/twonode-ob-20261113-noc6/`다.

| 단계 | 결과 폴더 | 시간 (11-13 → 11-14) |
|---|---|---|
| 경로 확인: 노드 하나 배치, no sidecar 500 req/s | `check/one` | 22:45–22:47 |
| 사전 측정: 26 pod, L7 경로만 곡선, waypoint 크기·위치 비교 | `pilot/split` | 22:52–23:47 |
| 배치 찾기 (2절) | `layout/s1`, `s2`, `k1`–`k4` | 23:47–00:55, 01:02–02:47 |
| 1. 그림의 모든 구성(13개) × 요청 하나씩, 100, 250, 500, 1,000 req/s | `part1` | 02:48–03:46 |
| 2. 부하 곡선: no sidecar, mesh마다 L7 경로만·정책 모두. 1,000 req/s부터 250 간격, 곡선 끝까지 | `load` | 03:47–05:32 |
| 3. 무릎 반복: 곡선마다 p99 약 200 ms부터 1초를 넘는 부하까지 새 배포로 두 번 더 | `knee/r1`, `knee/r2` | 05:32–07:17 |
| 4. ambient 정책 모두의 곡선과 무릎 반복 (2단계에서 배포가 실패해 다시) | `load/amb-hi`, `knee/r*/amb-hi` | 07:17–07:53 |
| 5. ambient 두 곡선을 waypoint 6 × 4로 3,500 req/s부터 세 번 (4.3) | `*/amb-6x4` | 08:09–09:47 |

- **곡선의 끝:** p50이 500 ms, p99가 1초에 둘 다 닿거나 5% 넘게 실패하면 그 구성을 끝냈다(노드 하나 측정과 같다).
- **무릎 반복:** 배포마다 1,000 req/s부터 2,000 간격으로 먼저 데웠다. 그림의 점은 부하마다 세 번(곡선, 반복 두 번)의 평균이다.
- **4단계:** 2단계의 ambient 정책 모두는 waypoint 배치 뒤 pod를 기다리는 단계에서 실패했다. 이전 ReplicaSet의 pod가 사라지는 사이 대기 명령이 끝나 버리는 스크립트 문제였다. 사라지는 pod를 빼고 기다리도록 고쳐 곡선과 무릎 반복을 다시 쟀다.

## 4. 결과

### 4.1 L7 경로만, 정책 모두 (Fig. A, Fig. E, 500 req/s)

host는 두 서버의 합이다. 괄호는 노드 하나 측정(26 pod, 서버 하나)의 값이다. no sidecar는 4.30 core(4.25)다.

| | Linkerd | Istio sidecar | Istio ambient | Cilium |
|---|---|---|---|---|
| L7 경로가 더하는 host CPU | +2.02 core, +47% (+2.72, +64%) | +3.20, +75% (+4.00, +94%) | +2.61, +61% (+3.46, +81%) | +1.58, +37% (+1.58, +37%) |
| 그중 frontend 서버(jet1) / backend 서버(jet2) | +0.78 / +1.25 | +1.19 / +2.01 | +2.08 / +0.53 | +0.20 / +1.38 |
| 정책 모두 켠 host | 7.69 core, 1.79× (2.02×) | 8.33, 1.94× (2.17×) | 7.76, 1.80× (1.99×) | 7.11, 1.65× (1.75×) |

- **순서는 노드 하나와 같다:** L7 경로는 Istio sidecar > ambient > Linkerd > Cilium 순으로 더한다.
- **sidecar mesh(Linkerd, Istio):** 더한 CPU가 pod 수대로 나뉜다. pod 22개가 있는 jet2가 60%를, frontend 10개만 있는 jet1이 40%를 쓴다.
- **ambient:** 500 req/s의 waypoint(1 × 8)가 jet1에 있어서 L7 경로가 더하는 CPU의 80%가 jet1에 떨어진다. waypoint pod 1.40 core, ztunnel(경로에서 waypoint를 뺀 나머지) 1.21 core이고, ztunnel pod 자체는 1.04 core다.
- **Cilium:** cilium-envoy가 받는 쪽 노드에서 L7 정책을 적용해서, 87%가 backend가 있는 jet2에 떨어진다.
- **노드 하나와의 차이:** 두 서버에서 L7 경로가 더하는 비율이 낮다(Cilium은 같다). 다만 이 측정은 pod 수(32 대 26)와 부하 경로(rapids4 → jet1)도 달라서, 서버가 둘이 된 효과만 떼어 낼 수 없다.
- 정책 모두는 L7 경로만보다 앱 container CPU가 0.07–0.32 core 많다(새 배포마다 다르고, 정책 모두에는 OB 자체의 1% tracing이 켜진다).

### 4.2 대안이 줄인 것 (Fig. D, 500 req/s, proxy container CPU, 두 서버 합)

| core | Istio sidecar | Linkerd | Istio ambient | Cilium |
|---|---|---|---|---|
| user / 커널 | 2.53 / 0.61 | 1.36 / 0.66 | 1.39 / 1.05 (ztunnel 0.32 / 0.72, waypoint 1.07 / 0.33) | 1.05 / 0.32 |
| 합계 (Istio sidecar 대비) | 3.14 | 2.02 (−36%) | 2.44 (−22%) | 1.37 (−56%) |

노드 하나 측정(−34%, −16%, −59%)과 같은 순서다. ambient의 ztunnel은 커널 시간이 user보다 크다. 두 서버에서는 frontend → backend 호출이 모두 ztunnel 두 개를 지나 노드를 넘는다.

### 4.3 부하 곡선 (Fig. C, fig_added)

가로축은 성공한 요청의 처리량이다. 무릎 부근의 점은 세 번 측정의 평균이다. 위 줄은 L7 경로만, 아래 줄은 정책 모두다. (a)·(b)와 (e)·(f)는 서버마다의 host CPU다.

| 구성 | 최대 처리량 (req/s) | 그때 p50 / p99 (ms) | 그때 host jet2 / jet1 | 그때 jet2 idle | 곡선 끝: 부하 (성공한 처리량, p99 ms) |
|---|---|---|---|---|---|
| no sidecar | 7,500 | 139 / 697 | 15.52 / 13.00 | 0.31 | 8,000 (7,763, 1,273) |
| Linkerd, L7 경로만 | 6,500 | 425 / 566 | 15.51 / 14.61 | 0.32 | 7,750 (7,174, 1,104) |
| Istio sidecar, L7 경로만 | 5,000 | 262 / 485 | 15.62 / 14.42 | 0.23 | 5,500 (5,394, 1,129) |
| Istio ambient, L7 경로만 | 6,750 | 315 / 850 | 15.70 / 15.18 | 0.15 | 7,000 (6,884, 1,607) |
| Cilium, L7 경로만 | 5,000 | 181 / 645 | 15.55 / 10.83 | 0.32 | 5,250 (5,245, 1,465) |
| Linkerd, 정책 모두 | 4,500 | 349 / 478 | 15.48 / 14.25 | 0.37 | 5,500 (5,130, 1,139) |
| Istio sidecar, 정책 모두 | 4,000 | 235 / 466 | 15.59 / 14.21 | 0.26 | 4,750 (3,110, 704) |
| Istio ambient, 정책 모두 | 5,250 | 292 / 652 | 15.71 / 14.97 | 0.16 | 5,500 (5,495, 1,071) |
| Cilium, 정책 모두 | 2,250 | 190 / 489 | 12.99 / 6.71 | 2.85 | 2,500 (2,489, 1,523) |

- **Cilium 정책 모두를 뺀 모든 곡선은 backend 서버(jet2)가 다 찬 상태에서 끝난다.** 최대 처리량에서 jet2 idle은 0.15–0.37 core다(배치를 고른 규칙). frontend 서버(jet1)는 위 줄(no sidecar, L7 경로만) 곡선에서 sidecar mesh와 ambient 14–15 core, no sidecar 13 core, Cilium 11 core까지 쓴다.
- **최대 처리량은 노드 하나보다 높다:** no sidecar 7,500(노드 하나 7,000), Linkerd 6,500(3,000), Istio sidecar 5,000(2,500), ambient 6,750(3,250), Cilium 5,000(3,500) req/s다. mesh는 1.4–2.2배, no sidecar는 1.07배다. 서버가 하나 더 생기면서 proxy의 CPU를 frontend 서버가 나눠 진다(4.1: sidecar mesh는 더한 CPU의 40%가 jet1). pod 수(32 대 26)와 부하 경로도 달라서 이 배수를 서버 수만의 효과로 읽을 수는 없다.
- **같은 부하의 CPU는 노드 하나보다 크다:** no sidecar 두 서버 합이 1,000 req/s 8.50 core(노드 하나 8.45), 2,000 req/s 15.93(12.23), 3,000 req/s 20.54(14.23)다. 1,000 req/s에서는 같고 부하가 오를수록 차이가 커진다. 원인은 확인하지 않았다. 후보는 세 가지다: 노드 하나는 core가 차 갈수록 깨어남이 묶여 요청당 CPU가 줄어드는데 두 서버는 각자 덜 차 있다, frontend → backend 호출이 노드를 넘으며 커널·NIC 비용이 든다, pod 수가 다르다(32 대 26).
- **Cilium 정책 모두는 jet2에 2.85 core가 남은 채 2,250 req/s에서 끝난다.** 노드 하나 측정에서 원인을 찾은 Envoy access log의 lock과 같은 모양이다(cilium-envoy가 모든 worker의 요청 로그를 lock 하나 아래에서 cilium-agent로 보낸다, `measurement/dsb-patch` 3.3.1). 두 서버에서는 따로 진단하지 않았다.
- **Istio sidecar 정책 모두는 4,750 req/s에서 무릎 반복 두 번 모두 요청의 42–56%를 곧바로 실패로 돌려보냈다**(p50 9.8–24 ms). 곡선은 그 앞에서 끝난다. 처음 곡선에서는 실패 없이 drop만 났다. 정책 모두 중 요청을 곧바로 거절할 수 있는 것은 outlier detection(연속 5xx 5번이면 그 backend를 30초 빼고, 100%까지 뺄 수 있다)뿐이다. 연결 수·요청 수 한도(100,000)와 rate limit(초당 1,000,000)은 부하보다 훨씬 높다. Envoy 통계를 남기지 않아 응답 코드로 확인하지는 않았다. 부하 생성기의 문제는 아니다: 같은 rapids4에서 연결을 2.7배(10,633개) 연 Linkerd 7,750 req/s는 실패가 0이다.
- **ambient의 1,000 req/s 위:** waypoint는 부하마다 thread가 0.8 core 아래인 가장 싼 설정을 썼다. 1,250–3,500 req/s는 4 × 4, 3,750 req/s부터는 6 × 4다(서버마다 반씩). 처음 곡선은 1,000 req/s 위를 4 × 4로 쟀다. 그런데 정책 모두의 무릎 반복 한 번에서 worker 하나가 3,750–5,000 req/s에서 0.81–0.87 core에 닿았다. 그래서 두 ambient 곡선을 6 × 4로 3,500 req/s부터 세 번 더 쟀다(`*/amb-6x4`). 6 × 4의 가장 바쁜 thread는 0.73 core 이하다. 6 × 4는 4 × 4보다 정책 모두의 최대 처리량이 높다(5,250 대 4,750 req/s). 4 × 4에서는 waypoint가 일부 막고 있었다. 그림의 곡선에는 waypoint가 바뀌는 1,250과 3,750 req/s에 단이 있다.

### 4.4 저부하 지연 (p50, ms)

| 구성 | 요청 하나씩 | 100 req/s | 250 req/s | 500 req/s |
|---|---|---|---|---|
| no sidecar | 4.26 (4) | 4.49 | 4.27 | 4.28 |
| Cilium L4 | 4.48 (1) | 4.75 | 4.54 | 4.49 |
| Linkerd L4 | 5.47 (1) | 5.71 | 5.57 | 5.68 |
| Istio ambient L4 | 5.67 (1) | 5.74 | 5.75 | 5.95 |
| Istio sidecar L4 | 5.82 (1) | 6.04 | 5.93 | 5.99 |
| Cilium L7 | 7.10 (4) | 7.78 | 7.49 | 7.60 |
| Linkerd L7 | 7.76 (4) | 8.15 | 8.11 | 8.41 |
| Istio ambient L7 | 8.29 (1) | 8.58 | 9.00 | 9.75 |
| Istio sidecar L7 | 10.53 (4) | 11.03 | 11.21 | 12.06 |

- L4는 mesh의 L4 proxy 경로만 켠 구성(1단계에서만 쟀다), L7은 L7 경로만이다.
- "요청 하나씩"은 그 구성의 모든 배포에서 잰 값의 평균이다(괄호는 측정 수). ambient L7은 아래와 같이 1 × 2 배포 하나다.
- no sidecar의 요청 하나씩 4.26 ms는 노드 하나(3.54 ms)보다 0.7 ms 길다. rapids4 → jet1 구간(왕복 0.34 ms)과 frontend → backend 호출이 노드를 넘는 몫이다.
- mesh가 더하는 지연(L7, 요청 하나씩)은 Cilium +2.84, Linkerd +3.50, ambient +4.03, Istio sidecar +6.27 ms다. 노드 하나(+2.7, +3.6, +4.4, +6.4 ms)와 거의 같다.
- **ambient의 요청 하나씩은 낮은 부하의 waypoint(1 × 2, jet1)로 잰 값이다.** waypoint가 클수록 길다: 1 × 8(jet1) 8.36, 2 × 4 8.69, 4 × 4 8.74–8.92, 6 × 4 9.09–9.19 ms(서버마다 반씩). replica가 두 서버에 퍼지면 waypoint를 지나는 호출이 노드를 더 넘는다.

## 5. 간섭과 처리

- **다른 CPU 사용:** 점마다 두 서버의 로그인 세션(`user.slice`)과 다른 사용자의 pod CPU를 CPU 구간에서 쟀다. 어느 서버든 합이 0.3 core 이상이면 그 점을 곧바로 다시 쟀다. 다시 잰 점은 2개다(I1-l4 1,000 req/s, jet2 로그인 세션 0.30; L2-l7 무릎 반복 7,000 req/s, 0.57). 그림에 쓴 점에서 로그인 세션은 jet2 최대 0.26 core, jet1 최대 0.04 core, 다른 사용자 pod는 0.02 core 이하다.
- **배포 사이 차이:** 500 req/s 값(Fig. A, D, E)은 구성마다 배포 한 번이다. 같은 구성을 배포 3–4번에서 잰 1,000 req/s로 보면 두 서버 host의 표준편차는 0.08–0.18 core(최대–최소 0.40 core 이하)이고, 대부분 앱 container에서 온다(proxy는 0.18 core 이하). L7 경로가 더하는 CPU의 mesh 사이 차이(500 req/s에서 0.44 core 이상)보다 작아서 순서는 바뀌지 않는다.
- **조건 유지:** 단계가 시작할 때마다 두 서버의 SMT off와 C6·C6P 끔을 확인한 뒤 시작했다. 세 기계의 설정은 단계마다 `chain.log`에 남아 있다.
- **부하 생성기:** rapids4의 링크는 최대 412 Mbit/s(1 Gbit/s), k6는 최대 2.4 core, rapids4 전체는 최대 3.0 core(36 core 중)였다.
- **가장 바쁜 proxy thread:** 그림에 쓴 점에서 0.8 core 이상인 proxy thread는 Istio sidecar 정책 모두의 4,750 req/s 한 점뿐이다(무릎 반복 1회차의 frontend sidecar 0.86 core). 그 부하는 요청의 42–56%가 실패해서 곡선이 그 앞에서 끝나므로 그림에 그려지지 않는다.

## 6. 파일

- **`../fig/`:** 그림 다섯 장(png, pdf). Fig. A `fig_policy_all`, Fig. C `fig_load`, `fig_added`, Fig. D `fig_alternatives`, Fig. E `fig_nodes`.
- **`../raw/`:** 점마다 잰 값(`points.csv`, container마다의 CPU는 `cpu.csv`), 그림의 입력(`load_curve.csv`, `host_policy_all_r500.csv`, `host_added_over_no_sidecar.csv`, `proxy_cpu_r500.csv`, `plot_settings.csv`), 그림마다 그린 값(`fig_<그림>.csv`), 실험 조건(`conditions.csv`). 값은 반올림하지 않았다. 파일과 열의 뜻은 `raw/README.md`에 있다.
- **`../scripts/`:** 측정과 계산에 쓴 스크립트의 사본. 실행 순서는 `scripts/README.md`에 있다.
- **그림 다시 그리기:** `python3 measurement/plot_figs_2n.py measurement/two_node/ob/raw measurement/two_node/ob/fig`
