# Baseline 측정: Online Boutique 26 pod, 노드 하나

Online Boutique(OB) v0.10.7을 pod 26개로 jet2 한 대에 띄우고, no sidecar(mesh를 쓰지 않는 구성)와 Linkerd, Istio sidecar, Istio ambient, Cilium에서 host CPU와 지연을 쟀다. 2026-11-11 13:27–20:01과 20:52–22:46에 jet2(측정 대상)와 jet1(부하 생성)에서 쟀다. 그림은 `measurement/plot_figs.py`로 그렸고, 그림의 설명은 `fig/README.md`에 있다. 실험 조건은 `raw/conditions.csv`에도 같은 내용이 있다.

## 1. 설정

**노드**

| | jet2 (측정 대상) | jet1 (부하 생성) |
|---|---|---|
| CPU | Intel Xeon 6515P, 1 socket, 16 core | 같음 |
| OS | Ubuntu 24.04, kernel 6.8.0-146 | Ubuntu 24.04, kernel 6.8.0-147 |
| 하는 일 | 모든 앱 pod, mesh의 노드별 부분(sidecar, ztunnel, istio-cni, waypoint, cilium agent, cilium-envoy), Kubernetes control plane | k6(core 4–15), mesh control plane(Linkerd, istiod, cilium-operator, OpenTelemetry collector) |

- **CPU 설정 (두 대 모두):**
  - core 2.3 GHz 고정(performance governor, turbo off), uncore 2.2 / 2.5 GHz 고정, SMT off
  - C6·C6P 끔(C1·C1E 켬), THP madvise, irqbalance 끔
  - 측정 단계마다 두 대의 설정을 읽어 `chain.log`에 남겼고, jet2의 C6·C6P 진입은 `cpuidle.jsonl`에 1초마다 기록했다.
- **Kubernetes:** 1.34.11, flannel(host-gw). Cilium 구성에서는 Cilium을 flannel 뒤에 이어 붙인다.

**mesh**

| | 버전 | 설정 |
|---|---|---|
| Linkerd | edge-26.8.4 | sidecar proxy worker 1 |
| Istio sidecar | 1.31.1 | concurrency 1 |
| Istio ambient | 1.31.1 | ztunnel 기본값(worker 8). waypoint(replica × worker)는 250 req/s 이하 1 × 2, 500 req/s 1 × 8, 1,000 req/s 이상 2 × 4 |
| Cilium | 1.20.4 | cilium-envoy 기본값(worker 16). L7 경로만 구성은 Envoy access log 끔 |

- Linkerd, Istio sidecar, ambient는 mTLS가 켜져 있다.
- worker 설정은 이 서버에서 host CPU와 지연이 가장 낮은 값이다. 모든 점에서 가장 바쁜 proxy thread가 0.8 core 아래다(4절).
- **구성:** no sidecar(mesh를 쓰지 않는 구성)와 mesh마다 여러 구성을 쟀다. 구성 이름(`N0-nosidecar`, `L2-l7` 등)은 `raw/README.md`에 있다.
  - **L7 경로만**(그림의 L7 proxy path only): L7 proxy 경로만 켠 구성이다.
  - **정책 모두**(그림의 Every supported policy): 그 mesh가 지원하는 정책(인가, header 조작, rate limit, access log, metrics, tracing 등)을 모두 켠 구성이다.
  - 그 밖에 L4 경로만 켠 구성과 정책을 하나씩 켠 구성이 있다(3.2).

**앱 (pod 26개, 모두 jet2)**

| 서비스 | pod |
|---|---|
| frontend | 6 |
| productcatalog | 3 |
| recommendation | 8 |
| currency | 2 |
| cart, ad, checkout, shipping, email, payment, redis | 1개씩 |

- 모든 서비스를 소스에서 pod 안에 띄웠다(Go, Python, Node.js, .NET, Java).
- CPU request는 pod마다 100m(redis 70m)이고 CPU limit은 없다. recommendation의 `MAX_WORKERS`는 40이다.
- 구성마다 앱을 새로 배포했다.
- **이 배치를 고른 이유:** 같은 날 잰 배치 비교(`mesh-bench/results/podlayout-20261111-noc6`)에서 가장 높은 부하를 받았다.
  - host가 꽉 차면 Python인 recommendation pod는 깨어날 때마다 CPU를 0.2–0.3 ms 기다린다. 요청 하나에 17번 깨어나서, pod 하나가 0.57 core 근처에서 멈춘다. 그래서 8개가 필요하다.
  - currency(Node.js)는 요청당 1–2번만 깨어나서 2개로 충분하다. currency와 productcatalog는 늘려도 CPU만 더 쓴다.

**부하:** jet1의 k6, 고정 도착률(open loop)이다.
- 요청은 upstream locustfile의 비율이다. 작업 19개가 요청 23개다: `/` 1, `/setCurrency` 2, `/product` 13, `POST /cart` 3, `GET /cart` 3, checkout 1.
- VU마다 frontend 하나에 붙고, VU는 시나리오마다 max(64, 부하 × 0.5)개를 미리 만든다.
- 한 점은 2 s 데우기 + 13 s 측정이다. CPU는 시작 후 2.5–10 s, 지연은 13 s 구간이다.
- "요청 하나씩"(latency1)은 요청을 하나씩 13 s 동안 보낸 측정이다.
- **보낸 부하와 성공 처리량:** 보낸 부하(offered load, req/s)는 k6가 고정 도착률로 보낸 frontend 요청 수다. 성공 처리량은 성공으로 끝난 요청의 처리량(req/s)이고, 그림의 achieved throughput이다.
- **drop과 실패:** drop은 부하 생성기가 정해진 때 보내지 못한 요청이다(k6의 dropped iterations). 실패는 응답이 오류인 요청이다.

**host CPU:** jet2의 `/proc/stat` busy core에서 로그인 세션(cgroup `user.slice`)을 뺀 값이다. 관리 프로세스(containerd, kubelet, Kubernetes control plane, mesh agent)는 들어 있다.

## 2. 무엇을 쟀나

| 단계 | 원본 폴더 (`mesh-bench/results/`) | 시간 |
|---|---|---|
| 1. 모든 구성(63개) × 250 (warm-up), 500, 1,000 req/s + 요청 하나씩 | `p26-20261111-noc6` | 13:27–16:31 |
| 2. 부하 곡선: no sidecar, mesh마다 L7 경로만·정책 모두. 250 req/s 간격, p99가 1초를 넘을 때까지 | `p26-20261111-noc6/load` | 16:32–18:29 |
| 3. 500 req/s perf (proxy CPU의 쓰임새) | `p26-20261111-noc6/perf` | 18:29–19:01 |
| 4. 100, 250 req/s, perf 없음 | `p26-20261111-noc6-lowload-noperf` | 19:01–19:24 |
| 5. 100, 250 req/s, perf 켬 (perf가 지연에 주는 영향 비교용) | `p26-20261111-noc6-lowload-perf` | 19:24–19:49 |
| 6. 로그인 세션이 겹친 그림 점 다시 재기 | `p26-20261111-noc6-redo` | 19:49–20:01 |
| 7. 부하 곡선의 무릎 두 번 더 | `p26-20261111-noc6-knee/r1`, `r2` | 20:52–22:46 |

- **부하 곡선의 범위:** no sidecar는 1,000–8,500 req/s(31점), mesh는 1,000–4,500 req/s(15점)다.
- **무릎 반복(7단계):** 곡선마다 p99 약 200 ms부터 1초를 넘는 부하까지를 새 배포로 다시 쟀다. 배포마다 1,000, 2,000 req/s 같은 낮은 부하로 먼저 데웠다. 그림의 점은 부하마다 모든 측정의 평균이고, 무릎 부근은 2–3번이다.
- **실행 스크립트:** `chain-p26.sh`(1단계), `chain-p26b.sh`(2–5단계), `chain-p26r.sh`(6단계), `chain-p26k.sh`(7단계)다. 사본과 감시 로그는 원본 폴더의 `chain.log`에 있다.

## 3. 결과

### 3.1 L7 경로와 정책 모두 (Fig. A, 500 req/s)

| | Linkerd | Istio sidecar | Istio ambient | Cilium |
|---|---|---|---|---|
| L7 경로가 더하는 host CPU (no sidecar 4.25 core) | +2.72 core (+64%) | +4.00 (+94%) | +3.46 (+81%) | +1.58 (+37%) |
| 정책 모두 켠 host | 8.57 core (2.02×) | 9.22 (2.17×) | 8.47 (1.99×) | 7.44 (1.75×) |

- L7 경로는 Istio sidecar > ambient > Linkerd > Cilium 순으로 더한다.
- ambient의 막대는 waypoint 1.86 core(+44%)와 ztunnel 1.60 core(+38%)다.

### 3.2 정책 하나의 비용 (Fig. B, 500 req/s)

칸의 값은 no sidecar host CPU(4.25 core) 대비 %다. 정책 줄은 (host − 앱 container CPU)의 차이다. 잡음(일이 거의 없는 정책 칸의 2 표준편차)은 ±0.15 core(±3.6%)다.

| 정책 | Linkerd | Istio sidecar | Istio ambient | Cilium |
|---|---|---|---|---|
| L4 경로 | +41 | +47 | +43 | +9 |
| L7 경로 | +64 | +94 | +81 | +37 |
| access log | +20 | +4 | +6 | +29 |
| tracing 1% | +3 | +7 | +4 | – |
| route regex 50개 | +17 | +11 | +4 | +9 |
| mTLS | 항상 켬 | +5 | 항상 켬 | – |
| 규칙만 확인하는 정책 7종 (범위) | −2 – +2 | 0 – +5 | −3 – +2 | +2 – +3 |
| 정책 모두 | +32 | +16 | +10 | +33 |

- 비용은 정책보다 경로에서 나온다.
- 크게 더하는 정책은 요청마다 일을 하는 것이다(access log, regex 50개, tracing, mTLS).
- 규칙만 확인하는 정책(인가, retry, regex 하나, split, header, circuit breaking, rate limit)은 잡음 안이다.

### 3.3 부하 곡선 (Fig. C)

위 줄 (a)–(c)는 L7 경로만, 아래 줄 (d)–(f)는 정책 모두다. 칸은 host CPU, p50, p99 순이다. 가로축은 성공 처리량이다. 무릎 부근의 점은 2–3번 측정의 평균이다. 곡선은 패널마다 다른 곳에서 끝난다.
- (b)·(e)는 p50이 처음 500 ms에 닿는 부하에서 끝난다(끝점의 p50은 514–652 ms). 축도 500 ms에서 자르므로 모든 곡선이 위 가장자리로 나간다.
- (c)·(f)는 p99가 처음 1,000 ms에 닿는 부하에서 끝나고, 축도 1,000 ms에서 자른다.
- 두 패널 모두, 그 전에 곡선을 멈추는 부하가 있으면 그 직전 부하에서 끝난다.
  - 요청이 5% 이상 실패한 부하(Istio sidecar 정책 모두)
  - 성공 처리량이 바로 아래 부하보다 5% 이상 준 부하(Linkerd L7 경로만 3,750 req/s, 3.3.1). 그래서 Linkerd는 (c)에서 위로 나가지 않고 3,500 req/s, p99 887 ms에서 멈춘다.
- **최대 처리량:** drop·실패가 없고 p99가 1초 아래인 가장 높은 부하다(250 req/s 간격). 이 측정에서는 곡선마다 drop이 없는 가장 높은 부하와 같고, 그 부하의 p99는 모두 1초 아래다.

| 구성 | 최대 처리량 (req/s) | 그때 p50 / p99 (ms) | 그때 host | (b)·(e)의 끝: 부하 (성공 처리량, p50 ms) | (c)·(f)의 끝: 부하 (성공 처리량, p99 ms) |
|---|---|---|---|---|---|
| no sidecar | 7,000 | 247 / 602 | 15.85 | 7,750 (7,374, 567) | 7,750 (7,374, 1,380) |
| Linkerd, L7 경로만 | 3,000 | 281 / 427 | 15.54 | 3,500 (3,406, 612) | 3,500 (3,406, 887) |
| Istio sidecar, L7 경로만 | 2,500 | 278 / 445 | 15.62 | 3,000 (2,924, 565) | 3,250 (3,037, 1,213) |
| Istio ambient, L7 경로만 | 3,250 | 291 / 585 | 15.41 | 3,750 (3,671, 514) | 3,750 (3,671, 1,019) |
| Cilium, L7 경로만 | 3,500 | 243 / 554 | 15.60 | 4,250 (4,074, 566) | 4,000 (3,858, 1,956) |
| Linkerd, 정책 모두 | 2,250 | 361 / 522 | 15.54 | 2,500 (2,439, 601) | 2,750 (2,520, 4,948) |
| Istio sidecar, 정책 모두 | 2,000 | 272 / 423 | 15.63 | 2,500 (2,371, 652) | 2,500 (2,371, 1,018) |
| Istio ambient, 정책 모두 | 2,500 | 277 / 570 | 15.32 | 3,000 (2,927, 532) | 3,000 (2,927, 1,066) |
| Cilium, 정책 모두 | 1,750 | 292 / 841 | 13.07 | 2,000 (1,926, 569) | 2,000 (1,926, 1,720) |

- **mesh 사이의 순서:** Cilium > ambient > Linkerd > Istio sidecar다. 정책을 모두 켜면 500–1,750 req/s 내려간다. L7 경로만의 최대 처리량은 no sidecar의 36–50%다.
- **drop은 host가 15.3–15.9 core로 찼을 때 난다.** 예외는 Cilium 정책 모두로, host가 13 core에서 멈추고 2,000 req/s에서 drop이 난다.
  - 원인은 Cilium의 access log다. cilium-envoy가 모든 worker의 요청 로그를 mutex 하나 아래에서 cilium-agent로 보내고, worker는 그 lock을 기다리며 잠든다(CPU가 남는다). Hubble을 켜면 agent도 늦어지지만, 꺼도 한계는 같다. access log를 끈 Cilium L7 경로만 곡선은 host를 다 쓴다. 같은 Cilium 1.20.4로 잰 `measurement/dsb-patch`에서 직접 기록했다(그 report 3.3.1). cilium-envoy와 cilium-agent는 노드마다 하나라 replica로 늘릴 수 없다.
- **Istio sidecar 정책 모두는 과부하에서 요청의 76–81%를 곧바로 실패로 돌려보낸다**(2,750, 3,250, 4,250 req/s). circuit breaking과 rate limit이 정책에 들어 있다. k6가 완료로 세는 요청에는 이 실패가 들어 있어, 그림의 가로축은 성공한 요청만 센다.
- **Linkerd L7 경로만은 3,750 req/s에서 무너진다.** 그래서 그림에서 뺐다(곡선은 3,500 req/s, p99 887 ms에서 끝난다). 3.3.1에 원인이 있다.
  - 정책 모두는 4,000·4,250 req/s에서 frontend 4개의 proxy가 재시작했다. 곡선이 끝난 뒤의 부하다.
- **no sidecar 곡선도 7,750 req/s에서 조금 꺾인다.** 성공 처리량이 7,384에서 7,374 req/s로 10 req/s 줄었다(5% 기준에 걸리지 않아 그림에 남아 있다).

#### 3.3.1 Linkerd가 3,750 req/s에서 무너지는 이유

**무엇이 일어나나:** 따로 배포한 세 번의 측정이 모두 같다.
- 성공 처리량은 2,908, 3,095, 2,993 req/s로, 3,500 req/s(3,398–3,417)보다 낮다.
- p50은 0.70–0.71 s로 3,500(0.61 s)과 비슷한데, p99는 12.1–13.6 s다(3,500에서 0.88–0.90 s).
- k6가 보내지 못한 작업이 13–17%(3,500에서 3%)이고, 4–6%는 측정 구간이 끝나고 10초가 지나도 끝나지 않았다.
- 첫 측정에서만 frontend 하나의 proxy가 재시작했다. 나머지 두 번은 재시작이 없었으므로 재시작은 원인이 아니다.

**확인 측정** (`mesh-bench/results/p26-20261111-noc6-l5dcollapse`): Linkerd를 한 번 배포해 1,000 → 2,000 → 3,000 → 3,500 → 3,750 req/s로 쟀다. 조건은 본 측정과 같다. 함께 기록한 것은 다음과 같다.
- k6의 요청별 기록(연결을 맺는 시간과 첫 응답을 기다린 시간이 따로 나온다)
- frontend pod마다 TCP 카운터와 listen 대기열(1초마다), frontend proxy의 metric(10초마다), jet1의 TCP 카운터

3,750 req/s는 다시 같은 값이었다(성공 2,805 req/s, p99 13.5 s, drop 7,414개).

| 부하 (req/s) | 1,000–3,000 | 3,500 | 3,750 |
|---|---|---|---|
| k6가 새로 연 연결 (VU 수 증가) | 0 | 2,042 | 5,821 |
| frontend proxy의 listen 대기열이 꽉 찬 시간 (1초 샘플) | 0 | 4 / 27 | 12 / 21 |
| 대기열이 넘쳐 버려진 연결 (6개 frontend 합) | 0 | 1,722 | 33,291 |
| 2초 넘게 걸린 요청 | 0% | 0.4% | 2.6% |
| p99.9 | 0.03–0.65 s | 7.0 s | 15.0 s |

**원인의 사슬:**
1. **Linkerd proxy의 inbound listen 대기열은 128개다.** 연결을 받는(accept) 대기열의 길이로, Linkerd가 따로 정하지 않아 Rust 기본값을 쓴다. 같은 pod의 앱(frontend, Go)은 4096이다.
2. **응답이 늦어지면 k6가 새 연결을 연다.** k6의 VU(가상 사용자)는 응답을 받을 때까지 다음 요청을 못 보낸다. 그래서 정해진 시각에 쉬는 VU가 없으면 VU를 새로 만들고, VU마다 새 TCP 연결을 연다. 3,000 req/s까지는 미리 만든 VU로 충분해서 새 연결이 없다.
3. **새 연결이 Linkerd가 받는 속도보다 빨리 오면 대기열이 찬다.** 3,750에서는 6개 frontend 모두 대기열이 128/128로 10–20초 동안 꽉 찼다.
   - 이때 Linkerd proxy의 worker thread(1개)는 0.54 core를 썼다. 요청 처리와 연결 수락을 같은 thread가 한다.
   - host가 꽉 찬 상태에서 이 thread가 연결을 늦게 받는 것으로 보이지만, proxy 안의 원인까지는 재지 않았다.
4. **넘친 연결의 요청은 수 초에서 15초까지 멈춘다.**
   - 대기열이 차 있으면 kernel은 연결을 마무리하는 패킷을 버리고, 서버 쪽에서 SYN·SYN-ACK 재전송이 549번 있었다.
   - 클라이언트는 연결이 됐다고 보고 요청을 보내는데, 그 요청은 대기열에 자리가 나고 재전송이 닿을 때까지 처리되지 않는다.
   - 2초 넘게 걸린 요청의 89–100%가 새 연결의 첫 요청이었다. 연결을 맺는 시간은 짧고(p50 0.1 ms) 첫 응답을 기다린 시간이 3–13초였다.
5. **멈춘 요청이 VU를 붙잡아 악순환이 된다.** VU가 묶이면 k6는 VU를 더 만들고(3,098 → 8,919개), 새 연결은 대기열을 더 넘치게 한다. VU를 만드는 속도가 못 따라가면 k6는 그 작업을 보내지 않는다(drop).
6. **그래서 성공 처리량이 준다.**
   - k6가 덜 보내고(drop), 멈춘 요청은 측정 구간 안에 끝나지 않는다.
   - 앱에 닿는 요청도 줄어서 앱 CPU가 0.4–0.7 core 줄었다(본 측정 세 번). 앱이 요청 하나에 쓰는 CPU는 거의 일정하므로 앱이 처리한 요청이 줄었다는 뜻이다.

**3,500 req/s에서도 시작은 보인다.** 확인 측정에서 대기열이 1,722번 넘쳤고 p99.9가 7초였다. 다만 짧게 끝나서 처리량은 거의 줄지 않았다.

**다른 mesh에서 안 나는 이유는 재지 않았다.** no sidecar는 앱이 직접 연결을 받고 대기열이 4096이다. Istio sidecar와 ambient의 대기열 길이는 확인하지 않았다.

**Linkerd 쪽 조정 값:** proxy 소스에 `LINKERD2_PROXY_INBOUND_TCP_LISTEN_BACKLOG`가 있다. 이 값을 키우면 무너지는 부하가 올라가는지는 재지 않았다.

### 3.4 대안이 줄인 것 (Fig. D, 500 req/s, proxy container CPU)

| core | Istio sidecar | Linkerd | Istio ambient | Cilium |
|---|---|---|---|---|
| user / kernel | 3.05 / 0.61 | 1.75 / 0.67 | 1.94 / 1.14 (ztunnel 0.45 / 0.77, waypoint 1.49 / 0.37) | 1.14 / 0.35 |
| 합계 (Istio sidecar 대비) | 3.66 | 2.42 (−34%) | 3.08 (−16%) | 1.49 (−59%) |

- Linkerd는 같은 sidecar 구조에서 proxy가 가벼워 34% 적다.
- ambient는 L7 처리를 waypoint 한 번으로 줄였지만, ztunnel이 L4를 두 번 지나며 kernel 시간이 늘어 16%만 적다.
- Cilium은 L7 proxy를 한 번만 지나서 59% 적다.

### 3.5 proxy CPU가 쓰이는 곳 (perf, 500 req/s)

| 구성 | networking + kernel | L7 parsing | runtime | policy | telemetry | mTLS |
|---|---|---|---|---|---|---|
| Istio sidecar L7 | 19% | 33% | 24% | 11% | 9% | 5% |
| Linkerd L7 | 31% | 27% | 24% | 5% | 9% | 3% |
| Istio ambient L7 (waypoint + ztunnel) | 38% | 22% | 23% | 6% | 5% | 5% |
| Linkerd L4 | 71% | – | 18% | 1% | 3% | 8% |
| Istio ambient L4 (ztunnel) | 69% | 6% | 21% | – | – | 5% |

항목은 `measurement/policy-split`의 proxy 항목과 같은 이름이고 같은 `classify.py` 규칙으로 나눴다: networking + kernel은 proxy의 kernel 시간(그 그림의 Mesh networking + kernel), L7 parsing은 HTTP/2·HTTP codec과 stream 처리(L7 protocol parsing), runtime은 event loop(tokio, libevent)와 어느 규칙에도 맞지 않은 나머지(Proxy runtime), policy는 routing, 부하 분산, retry·timeout, rate limit, 인가(Policy enforcement), telemetry는 metrics, tracing, access log다. 표의 L7은 L7 경로만, L4는 L4 경로만 켠 구성이다.

L7 proxy CPU의 75–83%가 networking + kernel, L7 parsing, runtime이다. 표 전체(정책 모두, regex 50개, Istio sidecar L4 포함)는 `raw/perf_split.csv`에, 샘플을 항목으로 나눈 기준(`overhead/classify.py`의 규칙)은 `raw/CLASSIFICATION.md`에 있다.

### 3.6 저부하 지연 (p50, ms)

| 구성 | 요청 하나씩 | 100 req/s | 250 req/s | 500 req/s |
|---|---|---|---|---|
| no sidecar | 3.54 | 3.76 | 3.70 | 3.83 |
| Cilium L4 | 3.80 | 4.13 | 3.98 | 4.12 |
| Linkerd L4 | 4.79 | 5.09 | 5.02 | 5.41 |
| Istio ambient L4 | 4.93 | 5.24 | 5.23 | 5.69 |
| Istio sidecar L4 | 5.04 | 5.43 | 5.40 | 5.79 |
| Cilium L7 | 6.24 | 6.94 | 6.96 | 7.45 |
| Linkerd L7 | 7.18 | 7.70 | 8.12 | 9.28 |
| Istio ambient L7 | 7.90 | 8.29 | 9.22 | 11.24 |
| Istio sidecar L7 | 9.90 | 10.61 | 11.70 | 13.97 |

- "요청 하나씩"은 같은 구성의 모든 측정 평균이다(3–6번).
- mesh가 더하는 지연(L7, 요청 하나씩)은 Cilium +2.7, Linkerd +3.6, ambient +4.4, Istio sidecar +6.4 ms다.

## 4. 간섭과 처리

**다른 CPU 사용 감시:**
- 측정 내내 20초마다 jet2의 로그인 세션 CPU, pod 밖 프로세스, jihoon의 프로세스를 기록했고, 3분마다 jet1의 부하도 기록했다.
- 점마다 CPU 구간(2.5–10 s)의 로그인 세션 CPU를 확인했다.

**CPU 구간에 로그인 세션이 0.3 core 이상 겹친 점** (host 값은 로그인 세션을 빼지만, core를 나눠 쓰므로 지연에 영향이 있을 수 있다)

| 점 | 로그인 세션 | 원인 | 처리 |
|---|---|---|---|
| Linkerd L7 부하 곡선 2,250 req/s | 0.93 core | jukebox 계정의 VS Code 서버가 새로 뜸 | 다시 잼: p50 98.2 → 81.9 ms. 다시 잰 값을 씀 |
| ambient L7 2 × 4 부하 곡선 2,500 req/s | 0.84 | 다른 Claude 세션의 명령 | 다시 잼: 134.9 → 121.7 ms. 다시 잰 값을 씀 |
| ambient L7 2 × 4 부하 곡선 3,250 req/s | 0.50 | 같음 | 다시 잼: 328.0 → 281.8 ms. 다시 잰 값을 씀 |
| ambient L7 2 × 4 다시 재기의 2,250 req/s | 4.08 | jihoon의 VS Code와 Codex | 원래 점(0.09 core)을 씀 |
| Istio sidecar traffic split 1,000 req/s | 0.55 | Claude 세션 | 그림에 없는 점. 그대로 둠 |
| Istio sidecar 정책 모두, ambient L4 인가의 250 req/s | 0.36, 0.43 | 같음 | warm-up 점. 쓰지 않음 |
| ambient 정책 모두 3 × 4의 3,750 – 4,500 req/s | 0.47–0.61 | 같음 | 이 부하에서는 2 × 4를 써서 그림에 없음 |

- 1–6단계의 나머지 점(약 500개)은 로그인 세션이 0.3 core 아래였다.
- **무릎 반복(7단계):** 로그인 세션이 0.3 core 이상 겹친 점이 첫 반복 80점 중 28점, 두 번째 80점 중 11점이었다(최대 0.71 core). 주로 jihoon 세션의 VS Code 서버(node)였다. 이 점들은 다시 재지 않고 평균에서 뺐다.
- jet1에서는 측정 내내 k6 말고 다른 사용자의 큰 CPU 사용이 없었다. youngmin의 DeathStarBench 컨테이너 14개가 7일째 떠 있지만, 합쳐서 0.05 core 이하다.

**조건 유지:** 단계가 시작할 때마다 SMT off와 jet2 C6 끔을 확인한 뒤 시작했다. jet2와 jet1의 설정은 단계마다 `chain.log`에 남아 있다.

**전체 점 사후 점검** (`raw/points.csv`의 점 574개. 요청 하나씩 잰 줄은 빼고 셌다)
- **로그인 세션 0.3 core 이상:** 49점이다. 1–6단계의 10점은 위 표의 점이고, 39점은 무릎 반복의 점이다.
- **가장 바쁜 proxy thread 0.8 core 이상:** 없다.

## 5. 파일

- **`../fig/`:** 그림 다섯 장(png, pdf)과 `README.md`다. 그림 안에는 설명 글이 없고, 그림마다 말하는 것, 원소마다 있는 이유, 일부러 뺀 것은 `fig/README.md`에 있다. Fig. C는 가로축이 성공 처리량이고, p50 0.5초·p99 1초까지 그리며, drop 점을 빈 원으로 표시한다(Canal Mesh Fig. 11 방식). `fig_added`는 가로축이 보낸 부하이고 drop 점과 5% 이상 실패한 점을 뺀다(요청 몇 개만 실패하고 drop이 없는 점은 빈 원으로 그리는데, OB에는 없다).
- **`../raw/`:** 점마다 잰 값(`points.csv`, container마다의 CPU는 `cpu.csv`), 그것으로 계산한 그림의 입력 CSV, 그림마다 그린 값(`fig_<그림>.csv`, 그림을 그릴 때 `plot_figs.py`가 쓴다), 실험 조건(`conditions.csv`)이다. 값은 반올림하지 않았다. 파일마다 왜 있는지, 열의 뜻, 그림 C가 그리는 점의 규칙은 `raw/README.md`에, `perf_split.csv`(3.5절)의 분류 기준은 `raw/CLASSIFICATION.md`에 있다.
- **`../scripts/`:** 측정과 계산에 쓴 스크립트의 사본이다. 실행 순서와 결과 폴더는 `scripts/README.md`에 있다.
- **그림 다시 그리기:** `python3 measurement/plot_figs.py measurement/ob/raw measurement/ob/fig`
- **원본과 계산:**
  - 원본은 `mesh-bench/results/p26-20261111-noc6*`(Linkerd 확인 측정은 `p26-20261111-noc6-l5dcollapse`)다.
  - 정책 비용 계산은 `p26-20261111-noc6/ana/policy_cost.py`, perf 표는 `p26-20261111-noc6/perf/ana/perf_split.py`다.
  - 배치 비교 측정은 `podlayout-20261111-noc6`(README 있음)이다.
