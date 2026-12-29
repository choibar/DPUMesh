# 정책 비용 분해: host CPU를 하는 일별로 나누기

## 1. 무엇을 쟀나

`measurement/ob/fig/fig_policy_all`과 `measurement/dsb-patch/fig/fig_policy_all`의 구성을 같은 설정으로 다시 재고, 막대 하나하나의 host CPU를 **하는 일별로** 나눴다. 부하는 500, 1,000, 2,000 req/s다.

- **구성:** no sidecar(mesh를 쓰지 않는 구성), 그리고 mesh 네 개(Linkerd, Istio sidecar, Istio ambient, Cilium)마다 두 개씩이다.
  - **L7 경로만**(그림과 표의 L7): L7 proxy 경로만 켠 구성이다.
  - **정책 모두**(그림과 표의 All): 그 mesh가 지원하는 정책(인가, header 조작, rate limit, access log, metrics, tracing 등, 원래 측정과 같은 manifest)을 모두 켠 구성이다.
  - ambient는 원래처럼 waypoint를 500 req/s까지는 1개 × worker 8, 그 위로는 2개 × worker 4로 쓴다.
- **host CPU:** 측정 대상 서버 jet2의 `/proc/stat` busy core에서 로그인 세션(user.slice)을 뺀 값이다.
- **나눈 항목:**

| 항목 | 내용 |
|---|---|
| Host application | 앱 container의 user 시간 중 서비스 자신의 코드. 언어 runtime(Go scheduler·GC, interpreter, JIT 코드 포함), redis·DB 포함 |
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
| Management | mesh agent(cilium-agent, istio-cni), containerd, kubelet, Kubernetes·mesh control plane, container log 처리 |

## 2. 결과

그림: `../fig/fig_policy_split_ob`, `../fig/fig_policy_split_dsb`. 막대 위 숫자는 no sidecar 대비 host CPU 배율이다. policy enforcement(진한 초록)와 telemetry(연한 초록)는 다른 색이다.

### 2.1 막대 높이는 원래 측정과 같다

정책 모두(All)의 host CPU (core, 500 req/s):

| | Linkerd | Istio sidecar | Istio ambient | Cilium |
|---|---|---|---|---|
| OB, 이번 | 8.38 | 9.27 | 8.11 | 7.36 |
| OB, `measurement/ob` | 8.57 | 9.22 | 8.47 | 7.44 |
| DSB, 이번 | 3.08 | 3.26 | 2.99 | 2.67 |
| DSB, `measurement/dsb-patch` | 3.09 | 3.28 | 3.00 | 2.64 |

### 2.2 proxy CPU는 어디에 쓰이나

proxy CPU 안에서 각 항목이 차지하는 비율이다(OB, 1,000 req/s). DSB와 다른 부하(500, 2,000 req/s)에서도 비율이 ±5%p 안에서 같다.

| | proxy CPU (core) | networking + kernel | L7 parsing | policy | telemetry | mTLS | runtime |
|---|---|---|---|---|---|---|---|
| Linkerd, L7 | 4.58 | 30% | 28% | 5% | 10% | 4% | 24% |
| Linkerd, All | 5.26 | 27% | 26% | 8% | 15% | 3% | 22% |
| Istio sidecar, L7 | 6.26 | 20% | 33% | 10% | 9% | 5% | 23% |
| Istio sidecar, All | 6.84 | 18% | 32% | 11% | 13% | 4% | 22% |
| Istio ambient, L7 | 5.00 | 37% | 22% | 7% | 6% | 6% | 23% |
| Istio ambient, All | 5.42 | 34% | 22% | 7% | 8% | 5% | 23% |
| Cilium, L7 | 3.16 | 25% | user 75% (나눌 수 없음) | | | | |
| Cilium, All | 3.40 | 27% | user 73% (나눌 수 없음) | | | | |

- **L7 파싱이 user 쪽에서 가장 크다.** Linkerd 25–29%, Istio sidecar 31–37%다(두 앱, 세 부하).
- **정책을 걸지 않은 L7 경로만 구성에도 policy와 telemetry가 있다(두 앱, 세 부하).**
  - policy(routing, 부하 분산): Linkerd 4–5%, Istio sidecar 10–11%, ambient 5–7%.
  - telemetry(기본 metrics): Linkerd 9–10%, Istio sidecar 9–11%, ambient 5–7%.
  - 둘을 합친 몫에서 telemetry는 Linkerd 65–70%, Istio sidecar 46–50%, ambient 46–53%다.
- **정책을 모두 켰을 때:**
  - policy: Linkerd 7–9%, Istio sidecar 10–11%, ambient 6–8%.
  - telemetry: Linkerd 15–17%, Istio sidecar 12–14%, ambient 7–11%.
  - Linkerd(OB, 1,000 req/s)에서 policy와 telemetry의 합은 0.67에서 1.19 core로 늘고, 그중 telemetry는 0.45에서 0.79 core로 는다.
- **mTLS는 2–6%다.** 연결이 오래 유지되어 handshake가 드물고, record 암복호화만 남는다.
- **networking + kernel은 Linkerd 23–31%, Istio sidecar 14–21%, ambient 29–41%다.** ambient는 ztunnel과 waypoint를 거치는 hop이 하나 더 있다.
- **runtime은 모든 mesh에서 22–24%다.**
- **Cilium:** 정책을 모두 켜면 cilium-agent가 0.93 core(OB, 500 req/s)에서 1.32 core(1,000 req/s)를 쓴다. 이 몫은 management에 들어간다.

### 2.3 앱 쪽: RPC 라이브러리와 kernel

no sidecar에서 host CPU 중 앱이 쓰는 몫:

| | Host application | RPC library | Host kernel (networking) | Kernel outside processes | Management |
|---|---|---|---|---|---|
| OB, 500 / 1,000 / 2,000 req/s | 32 / 33 / 34% | 19 / 19 / 21% | 26 / 27 / 30% | 12 / 10 / 7% | 12 / 10 / 9% |
| DSB, 500 / 1,000 / 2,000 req/s | 24 / 26 / 27% | 20 / 21 / 24% | 28 / 32 / 33% | 15 / 14 / 12% | 12 / 7 / 4% |

- mesh가 없어도 host CPU의 약 1/5이 RPC 라이브러리이고, 1/4–1/3이 앱의 kernel 네트워킹이다.
- **500 req/s에서는 mesh를 켜도 앱 쪽 세 항목의 합이 거의 그대로다.** 세 항목은 host application, RPC, host kernel이고, no sidecar와의 차이는 OB −0.01~+0.36 core, DSB −0.10~+0.03 core다. mesh가 더하는 것은 대부분 proxy CPU와 management다.
- **부하가 높으면 mesh를 켰을 때 앱 쪽이 준다.**
  - OB 1,000 req/s: −0.2~−1.3 core. 이때 mesh 구성의 host는 11.2–13.4 core로, 16 core가 다 차지 않았다.
  - OB 2,000 req/s: −1.4~−3.5 core. host는 14.6–15.7 core이고, p50은 39–291 ms다(no sidecar 4.8 ms).
  - DSB 2,000 req/s: −0.2~−0.7 core. host는 11.1 core 이하다.
- **그래서 OB 1,000·2,000 req/s의 막대 배율은 proxy CPU를 다 보여주지 않는다.** 아래 표는 no sidecar보다 늘어난 host CPU를 proxy CPU와 앱 쪽 변화로 나눈 것이다(OB, core). 늘어난 host = proxy CPU + 앱 쪽 변화 + kernel outside processes 변화 + management 변화.

| OB | 1,000 req/s: 늘어난 host | proxy CPU | 앱 쪽 변화 | 2,000 req/s: 늘어난 host | proxy CPU | 앱 쪽 변화 |
|---|---|---|---|---|---|---|
| Linkerd L7 / All | +3.62 / +4.55 | 4.58 / 5.26 | −0.90 / −0.97 | +2.68 / +3.30 | 5.72 / 6.57 | −2.35 / −2.75 |
| Istio sidecar L7 / All | +4.69 / +5.25 | 6.26 / 6.84 | −1.28 / −1.17 | +3.40 / +3.62 | 7.54 / 7.95 | −3.24 / −3.51 |
| Istio ambient L7 / All | +4.00 / +4.63 | 5.00 / 5.42 | −0.93 / −0.62 | +2.45 / +3.02 | 5.67 / 5.90 | −2.58 / −2.16 |
| Cilium L7 / All | +3.00 / +4.03 | 3.16 / 3.40 | −0.24 / −0.57 | +2.53 / (2.4절) | 4.57 / – | −1.41 / – |

  - 500 req/s에서는 늘어난 host가 proxy CPU와 같거나 크다.
  - 1,000 req/s에서는 늘어난 host가 proxy CPU보다 0.2–1.6 core 작다. 예외는 Cilium All로, cilium-agent(1.32 core)를 더해 0.63 core 크다.
  - 2,000 req/s에서는 늘어난 host가 proxy CPU보다 2.0–4.3 core 작다.

### 2.4 그림에서 뺀 점

- **drop과 실패:** drop은 부하 생성기가 정해진 때 보내지 못한 요청이다(OB k6의 dropped iterations). 실패는 응답이 오류인 요청이다.
- **규칙:** 요청이 drop된 점과 p99가 200 ms 이상인 점은 그림에서 뺀다. p99 200 ms는 `measurement/ob`가 부하 곡선의 무릎을 다시 잰 범위의 시작이다. 두 노드 측정(`two_node/policy-split`)도 같은 규칙이다. 빠진 점의 값은 `../raw/split_ob.csv`에 남아 있다.
- **빠진 점은 모두 OB 2,000 req/s의 All이다.**
  - Cilium All: 요청 1,537개가 drop됐다(달성 1,857 req/s, p99 5.9 s). 원래 측정에서도 같은 부하에서 640–996개가 drop됐다.
  - Linkerd All: p99 268 ms. Istio sidecar All: p99 472 ms. Istio ambient All: p99 217 ms.
  - 같은 부하의 L7 막대는 남는다: Linkerd 109 ms, Istio sidecar 198 ms, ambient 110 ms, Cilium 83 ms. Istio sidecar L7은 기준 바로 아래다.
- DSB는 모든 점이 p99 19 ms 이하라 빠진 점이 없다.

## 3. 어떻게 쟀나

- **측정:** 점마다 CPU 창(2.5–10 s, profiler 없음)에서 host CPU를 재고, 이어서 모든 CPU의 perf record를 했다(10–14.5 s, cycles 499 Hz, call graph). 각 그룹(앱 container, proxy, 그 밖)의 CPU 창 core를 같은 그룹의 perf 비율로 나눴다. perf가 잡은 core와 CPU 창 core의 비율은 0.85–1.07이다(`perf_app_cores`, `perf_proxy_cores`).
- **host CPU(1.의 정의):** 1.의 항목을 모두 더하면 host CPU가 된다.
- **proxy 쪽 분류:** leaf에서 call chain을 따라 올라가며, 공통 frame(메모리 할당, memcpy, 표준 라이브러리 등)을 건너뛰고 처음 규칙에 맞는 frame이 정한다. Linkerd와 ztunnel은 Rust 이름(h2, hyper, linkerd_*, rustls 등), Envoy는 C++ 이름(Http2, filter, RBAC, ssl 등)으로 나눴다. 규칙 전부는 `../raw/CLASSIFICATION.md`에 있다.
- **앱 쪽 RPC 분류:** leaf에서 위로 올라가며 공통 함수가 아닌 첫 함수로 정한다.
  - 공통 함수는 언어 runtime, 표준 라이브러리, libc다.
  - 그 함수가 gRPC·HTTP/2·protobuf이면 RPC이고, 아니면 앱이다.
  - gRPC 서버에서는 앱 코드 전체가 `grpc.(*Server).processUnaryRPC` 아래에서 실행되므로, 호출 경로 어딘가에 gRPC가 있다고 RPC로 세면 앱 일 전체가 RPC가 된다. 그래서 이 방식을 쓴다.
- **DSB 서비스의 함수 이름:** hotelReservation의 Go binary에는 symbol table이 없어 perf가 `[unknown]`으로 찍는다. Go binary에 항상 들어 있는 함수 표(`.gopclntab`)로 주소를 함수 이름으로 바꿨다(`../scripts/gosym.py`). 측정한 모든 Go frame이 이름을 얻었다.
- **조건:** jet2(측정 대상)와 jet1(부하 생성, Linkerd control plane) 모두 core 2.3 GHz 고정, uncore 고정, SMT 끔, C6·C6P 끔이다. 구성마다 새로 배포했고 점마다 한 번 쟀다. CPU 창에 다른 프로세스가 0.3 core 넘게 끼면 그 점을 다시 쟀다(이번에 한 번, DSB Istio All 1,000 req/s). 부하 생성기(OB k6, DSB wrk2)와 manifest는 원래 측정과 같다.
- **jet2 kernel은 6.8.0-149다.** 원래 측정은 6.8.0-146이었다. 2.1의 막대 높이는 원래와 −4.3%에서 +1.1% 차이다.

## 4. 한계

- **Cilium의 proxy user 시간은 나눌 수 없다.** 배포된 `cilium-envoy`에 symbol이 없다. 그래서 L7 파싱, 정책, mTLS, runtime이 한 덩어리(proxy, not split)다. kernel 시간만 따로 나온다.
- **OB의 RPC 몫은 Go 서비스(frontend, checkout, productcatalog, shipping)와 Python의 gRPC C core만 잡는다.** C#(cart), Node(currency, payment), Java(ad)의 gRPC는 JIT 코드라 함수 이름이 없어 앱에 들어간다. 그래서 OB의 RPC 몫은 실제보다 작다.
- **공통 함수의 비용은 부른 쪽으로 간다.** memcpy, 메모리 할당 같은 공통 함수는 proxy에서도 앱에서도 건너뛰고, 그 함수를 부른 쪽 frame의 항목으로 센다. 기록된 call chain 안에서 규칙에 맞는 frame이 없으면 proxy는 runtime, 앱은 Host application이다.
- **2,000 req/s:** OB의 mesh 구성은 host가 거의 찬 상태다(2.3절).

### 측정하지 않은 것

- **부하가 높을 때 mesh를 켜면 앱 쪽 CPU가 주는 이유(2.3절).** 이 측정은 앱의 wakeup이나 scheduler 이벤트를 세지 않았다. 두 노드 측정(`two_node/policy-split`)에서도 OB 2,000 req/s에서 같은 감소(−1.2~−2.6 core)가 있고, 그때 두 서버는 다 차지 않았다.

## 5. 파일

| 위치 | 내용 |
|---|---|
| `../raw/split_ob.csv`, `split_dsb.csv` | 점마다 항목별 core(1.의 항목, telemetry는 따로), p50·p99, drop, perf 검증 값, 원본 폴더. 값은 반올림하지 않았다 |
| `../raw/fig_policy_split_ob.csv`, `fig_policy_split_dsb.csv` | 그림이 그린 막대 하나에 한 줄(항목별 높이, host, 배율) |
| `../raw/CLASSIFICATION.md` | 분류 기준 |
| `../fig/fig_policy_split_ob`, `fig_policy_split_dsb` | 그림 |
| `../scripts/pcost_split.py` | 분해(`python3 pcost_split.py <결과 폴더>/ob ob out.csv`; DSB는 `GOSYM_BIN=<서비스 binary 폴더>`) |
| `../scripts/gosym.py` | Go binary의 `.gopclntab`에서 함수 이름 찾기 |
| `../scripts/classify.py`, `hostdp.py` | proxy 이름 규칙과 kernel/user 구분, management 계산(`mesh-bench/overhead/`의 사본, 측정 때와 같은 파일) |
| `../scripts/plot_pcost.py` | 그림과 그림 데이터(2.4절의 규칙으로 점을 뺀다) |
| 원본 | `mesh-bench/results/pcost-20261120-noc6/{ob,dsb}` (점마다 summary, perf, CPU 창) |
