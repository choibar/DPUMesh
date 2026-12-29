# Baseline 측정: DeathStarBench hotelReservation (choibar fork), 두 노드 (frontend 서버(jet1), backend 서버(jet2))

DeathStarBench(DSB) hotelReservation(choibar fork)을 두 서버에 나눠 띄우고, no sidecar와 Linkerd, Istio sidecar, Istio ambient, Cilium에서 host CPU와 지연을 쟀다. frontend는 jet1, 나머지 pod는 jet2, 부하 생성기는 rapids4에 두었다. 노드 하나 측정(`measurement/dsb-patch`)과 같은 설정으로 쟀고, 정책 하나하나의 비용(노드 하나 측정의 Fig. B)과 perf는 재지 않았다. 2026-11-14 00:56부터 11-15 22:41까지 쟀다. 그림은 `measurement/plot_figs_2n.py`로 그렸다. 실험 조건은 `raw/conditions.csv`에도 같은 내용이 있다. 설계는 `../../DESIGN.md`에 있다.

**용어** (괄호는 그림의 영어 이름)
- **no sidecar**(No sidecar): mesh를 쓰지 않는 구성이다. 구성 키는 `N0-nosidecar`다.
- **L7 경로만**(L7 proxy path only, 짧게 L7): mesh의 L7 proxy 경로만 켠 구성이다. "L7 경로가 더하는 CPU"는 이 구성의 host CPU − no sidecar의 host CPU다.
- **정책 모두**(Every supported policy, 짧게 All): 그 mesh가 지원하는 정책(인가, header 조작, rate limit, access log, metrics, tracing 등)을 모두 켠 구성이다.
- **frontend 서버(jet1), backend 서버(jet2)**(frontend server (jet1), backend server (jet2)): frontend pod를 둔 서버와 나머지 pod를 둔 서버다.
- **drop, 실패:** drop은 부하 생성기가 정해진 때 보내지 못한 요청, 실패는 응답이 오류인 요청이다. wrk2는 연결을 유지해서 drop이 없다(늦게 보낸 시간은 지연에 들어간다). 실패는 wrk2 출력의 2xx·3xx가 아닌 응답과 소켓 오류 connect·read·write를 센 것이고, `Socket errors`의 `timeout` 수는 실패가 아니다(`raw/README.md`).
- **보낸 부하**(offered load, req/s), **성공한 처리량**(achieved throughput, req/s): wrk2에 정한 초당 요청 수와, 그중 성공으로 끝난 요청/s다.
- **최대 처리량:** 실패가 없고 p99가 1 s 아래인 가장 높은 부하다. 다만 실패가 wrk2 소켓 오류(connect·read·write)뿐인 부하는 넣는다(그런 부하에서 실패 비율은 가장 많아야 7.86 × 10⁻⁵ = 0.008%). 이런 부하는 `fig_load`와 `fig_added`에서 빈 원으로 그린다(빈 원은 모든 그림에서 같은 뜻이다: drop·실패가 있거나 성공이 보낸 부하의 95% 미만인 부하).

## 1. 설정

**기계**

| | frontend 서버(jet1) | backend 서버(jet2) | rapids4 (부하 생성) |
|---|---|---|---|
| CPU | Intel Xeon 6515P, 16 core | 같음 | Intel Xeon Gold 6554S, 36 core (core마다 thread 하나) |
| OS | Ubuntu 24.04, kernel 6.8.0-147 | Ubuntu 24.04, kernel 6.8.0-146 | Ubuntu 22.04, kernel 5.15.0-194 |
| 하는 일 | frontend pod 10개, 이 노드의 mesh data plane, mesh control plane(Linkerd, istiod, cilium-operator, OpenTelemetry collector) | 나머지 pod 25개, 이 노드의 mesh data plane, Kubernetes control plane | wrk2 (CPU 4–15) |

- **CPU 설정:**
  - jet1·jet2: core 2.3 GHz 고정(performance governor, turbo off), uncore 2.2 / 2.5 GHz 고정, SMT off, C6·C6P 끔(C1·C1E 켬), THP madvise, irqbalance 끔. 단계마다 두 서버의 설정을 읽어 `chain.log`에 남겼다.
  - rapids4: core 2.2 GHz 고정(turbo off), core마다 thread 하나(SMT 없음), `tcp_tw_reuse` 1. 끝나면 원래대로 돌렸다.
- **부하 경로:** rapids4 → jet1(kube-proxy가 frontend Service의 ClusterIP를 jet1의 frontend pod로 보냄, 1 Gbit/s) → frontend → jet2의 backend(flannel host-gw, BlueField PF0 200 Gbit/s). rapids4의 링크는 가장 높은 부하에서도 수신 146 Mbit/s였다.
- **Kubernetes:** 1.34.11, flannel(host-gw). Cilium 구성에서는 두 서버 모두 Cilium을 flannel 뒤에 이어 붙인다.

**mesh** (버전과 proxy 설정은 노드 하나 측정과 같다. 노드마다 공유하는 proxy는 두 서버에 하나씩 있다)

| | 버전 | 설정 |
|---|---|---|
| Linkerd | edge-26.8.4 | sidecar proxy worker 1, proxy CPU request 100m |
| Istio sidecar | 1.31.1 | concurrency 1 |
| Istio ambient | 1.31.1 | ztunnel worker 8(서버마다). waypoint(replica × worker, 위치)는 250 req/s 이하 1 × 2와 500 req/s 1 × 8을 jet2에, 1,000 req/s 2 × 4, 1,500–5,500 req/s 4 × 4, 6,000–8,500 req/s 8 × 4, 9,000 req/s 이상 12 × 4를 서버마다 반씩 (2절) |
| Cilium | 1.20.4 | cilium-envoy worker 16(기본값, 서버마다), CPU request 4 core. L7 경로만 구성은 Envoy access log 끔 |

- Linkerd, Istio sidecar, ambient는 mTLS가 켜져 있다.

**앱 (pod 35개)**

| 서비스 | pod | 서버 |
|---|---|---|
| frontend | 10 | jet1 |
| search | 4 | jet2 |
| profile | 3 | jet2 |
| reservation, rate | 2개씩 | jet2 |
| geo, recommendation, user | 1개씩 | jet2 |
| memcached 3개, MongoDB 6개, consul, jaeger | 1개씩 | jet2 |

- 노드 하나 측정과 같은 이미지와 배포 변경이다(choibar fork 0c51ca2, 그 Dockerfile과 helm chart; 앱 CPU request 100m, 열린 파일 수 524,288, memcached 제한 시간 60 s와 연결 수 65,536, gRPC `:authority`, Linkerd L7의 `appProtocol` 등 `measurement/dsb-patch` 1절의 표 전부). 구성마다 앱을 새로 배포했고, 정책은 서비스가 뜨기 전에 건다.
- frontend Deployment에만 jet1 `nodeSelector`를 건다(`dsb-choibar/mk.py`의 `HR_NODES`). 나머지는 jet2에 고정된다.
- pod 수는 이 배치에서 다시 찾았다(2절).

**부하:** rapids4의 wrk2와 DSB 공식 스크립트 `mixed-workload_type_1.lua`(수정 없음), 고정 도착률(open loop). wrk2 6개가 frontend Service로 부하의 1/6씩 보낸다(thread 모두 12개). 연결 수 max(64, 부하 × 0.5), 요청 간격 지수 분포(`-D exp`), 한 점의 구간(10초 calibration 뒤 약 13초 기록, CPU는 calibration이 끝나고 0.5초 뒤부터 7.5초)은 노드 하나 측정과 같다. wrk2는 jet1의 wrk2와 같은 소스로 rapids4에서 빌드했다. 요청 하나씩은 `-t1 -c1 -R20`, 30초다.

**host CPU:** 서버마다 `/proc/stat` busy core에서 로그인 세션(`user.slice`)을 뺀 값이다. 그림의 host는 두 서버의 합이다. 관리 프로세스(containerd, kubelet, control plane, mesh agent)는 들어 있다.

**경로 확인:** 모든 pod를 jet2에 두고(노드 하나 측정의 30 pod 배치) no sidecar 500 req/s를 rapids4에서 보냈다. jet2 host 1.62 core(노드 하나 측정 1.60), p50 1.55 ms(1.25)였다. 지연 +0.3 ms는 rapids4 → jet1 구간이다.

## 2. 배치와 proxy 설정 정하기

### 2.1 pod 수

`measurement/dsb-patch`와 OB 두 노드 측정과 같은 규칙이다.
- 모든 mesh가 같은 배치를 쓴다.
- 작은 배치에서 시작한다. no sidecar와 mesh마다 L7 경로만 구성을 1,000 req/s 간격으로 곡선 끝까지 잰다. 서비스마다 pod당 CPU, 가장 바쁜 thread, CPU를 기다린 시간도 기록한다.
- 곡선 끝보다 먼저 0.8 core에 닿은 앱·sidecar thread가 있으면 그 서비스의 pod를 늘린다.
- 막힌 앱·sidecar thread가 없으면 멈춘다. 노드마다 하나인 proxy(waypoint, cilium-envoy)의 thread는 pod 수가 아니라 그 proxy의 설정으로 푼다(2.2, 2.3).
- frontend만 있는 jet1은 곡선 끝에서도 core가 남는다. 이 배치의 성질이라 막힘으로 세지 않는다.

| 후보 | frontend / search / profile / reservation / rate (나머지 1개씩) | pod | 막힌 것 (처음 0.8 core에 닿은 부하) | 늘린 것 |
|---|---|---|---|---|
| d1 | 4 / 2 / 2 / 1 / 1 | 24 | Istio frontend sidecar 0.82 (6,000), Linkerd frontend proxy 0.80 (8,000); jet2 idle: Linkerd 2.4–2.5, Istio 2.8–3.1 | frontend, search, reservation |
| d2 | 6 / 3 / 2 / 2 / 1 | 28 | Istio frontend sidecar 0.82 (8,000), 곡선 끝에서 rate sidecar 0.88; jet2 idle 1.6–1.8 | frontend, rate |
| d3 | 8 / 3 / 2 / 2 / 2 | 31 | Istio frontend sidecar 0.82 (11,000), Linkerd frontend proxy 0.80 (18,000); jet2 idle: Istio 0.71–1.03, Linkerd 0.48–0.63 | frontend, search |
| d4 | 10 / 4 / 2 / 2 / 2 | 34 | Istio profile sidecar 0.81 (15,000) | profile |
| **d5** | **10 / 4 / 3 / 2 / 2** | **35** | 막힌 앱·sidecar thread 없음(가장 바쁜 것 Istio reservation sidecar 0.77). 곡선 끝 jet2 idle: no sidecar 0.16–0.18, Istio 0.38–0.44, ambient 0.12–0.16, Cilium 0.63–0.87(2.3). Linkerd는 10,000 req/s에서 서비스 재시작(4.3) | 멈춤 |
| d6 | d5 + geo 2 | 36 | 막힌 앱·sidecar thread 없음 | 쓰지 않음 |
| d7 | d5에서 search 6 | 37 | 막힌 앱·sidecar thread 없음. Istio는 성공한 처리량의 최댓값이 d5보다 낮음 | 쓰지 않음 |

- 원본: `mesh-bench/results/twonode-dsbp-20261114-noc6/layout/d1`–`d7`. 표는 `overhead/cap2n.py`가 만든다. 배치 찾기의 ambient waypoint는 d1이 4 × 4, d2부터 8 × 4다.
- **d6, d7은 Cilium 때문에 해 본 배치다.** d5의 Cilium은 cilium-envoy worker 하나가 17,000 req/s에서 0.81–0.89 core에 닿고 jet2에 0.6–0.9 core가 남았다.
  - d6은 geo pod를 늘려 search → geo 연결을 나누려 했다. 그런데 연결 수는 받는 쪽이 아니라 여는 쪽(search) pod 수로 정해져서 연결은 그대로 4개다. geo는 막혀 있지도 않았다(d5 geo sidecar thread는 Linkerd 0.48, Istio 0.71 core, 13,000 req/s). 그래서 규칙에 맞지 않는 배치로 보고 쓰지 않는다.
  - d7은 search를 6개로 늘려 연결 하나의 몫을 줄였다. Cilium은 두 배포 중 하나에서 worker 하나가 여전히 0.91 core에 닿았고, Istio sidecar는 성공한 처리량의 최댓값이 d5보다 낮았다(12,912 대 13,393 req/s; 12,000 req/s의 p99 550 대 290 ms).
  - 그래서 Cilium의 막힘은 배치가 아니라 cilium-envoy의 설정 문제로 보고 따로 쟀다(2.3).
- **Linkerd와 Istio는 d5에서 곡선 끝 jet2 idle이 0.36–0.47 core다**(본 측정, 4.3). 막힌 thread가 없어서 규칙상 늘릴 서비스가 없다. d6은 Istio idle이 0.22–0.27 core였지만, 막히지 않은 geo를 늘린 배치이고 성공한 처리량의 최댓값은 3% 차이였다(13,773 대 13,393 req/s).
- **배치마다 최대 처리량은 크게 다르지 않다.** 최대 처리량(1,000 req/s 간격)은 no sidecar 36,000(모든 후보), Istio 11,000–14,000, ambient 14,000–19,000, Cilium 11,000–19,000 req/s였다. pod를 늘리면 막힌 thread는 풀리지만 같은 부하의 CPU도 는다.
- **처음에는 d6으로 본 측정을 했다**(`twonode-dsbp-20261114-noc6`의 `part1`, `load`, `knee`, 11-14 16:06–23:44). 위의 이유로 d6을 버리고 d5로 다시 쟀다. 그 측정은 여기에 쓰지 않았다.

### 2.2 ambient waypoint

waypoint는 Deployment라 크기와 위치를 정해야 한다. 노드 하나 측정처럼 부하마다 가장 바쁜 thread가 0.8 core 아래인 가장 싼 설정을 쓴다. 한 부하는 그 아래 부하보다 작은 설정으로 돌아가지 않는다.

| 부하 | 설정 | 위치 | 잰 것 |
|---|---|---|---|
| 250 req/s 이하 | 1 × 2 | jet2 | 사전 측정(본 측정 0단계): 1 × 2(100, 250 req/s)와 1 × 8(250, 500 req/s) 네 점의 host 합이 jet2 7.25, jet1 7.26 core. 합이 낮은 쪽을 고르는 규칙대로 jet2. 차이는 0.01 core이고, p50은 jet1이 0.2–0.5 ms 짧았다 |
| 500 req/s | 1 × 8 | jet2 | 위와 같음 |
| 1,000 req/s | 2 × 4 | 서버마다 1 | OB와 같은 설정 |
| 1,500–5,500 req/s | 4 × 4 | 서버마다 2 | 4 × 4는 6,000 req/s에서 한 배포의 worker 하나가 0.81 core |
| 6,000–8,500 req/s | 8 × 4 | 서버마다 4 | 8 × 4는 9,000 req/s에서 한 배포의 worker 하나가 0.81 core, 그 위로 0.82–0.91 core |
| 9,000 req/s 이상 | 12 × 4 | 서버마다 6 | 12 × 4의 가장 바쁜 thread는 0.61 core 이하 |

- OB(1 × 2와 1 × 8을 jet1에 둠)와 위치가 다르다. DSB에서는 두 위치의 host가 같아서 규칙이 jet2를 골랐다.
- 이 앱은 client pod가 서비스마다 gRPC 연결 하나를 연다. waypoint worker는 연결 단위로 일을 받아서, 무거운 연결이 어느 worker에 몰리느냐가 배포마다 다르다. 8 × 4가 9,000 req/s에서 막힌 것도 한 배포다.

### 2.3 Cilium의 cilium-envoy worker 수

Cilium은 L7 처리를 받는 쪽 노드(jet2)의 cilium-envoy에서 한다. worker는 기본값 16개이고, 연결 하나는 끝까지 한 worker가 맡는다. 이 앱은 연결이 몇 개뿐이라(search → geo, search → rate는 search pod마다 하나, 4개) 무거운 연결이 한 worker에 몰릴 수 있다. 배치 찾기와 쓰지 않은 d6 본측정에서 16 worker로 배포한 7번 중 4번은 jet2가 다 차기 전에 worker 하나가 0.82–0.93 core에 닿았다.

그래서 d5에서 worker를 32개로 늘려 쟀다(`layout/c5`, 11-15 10:40–11:25, L7 경로만 세 배포와 정책 모두 한 배포). 1,000 req/s 간격이다.

| | 16 worker | 32 worker |
|---|---|---|
| L7 경로만: 최대 처리량 (성공한 처리량) | 18,000 (16,983) [d5 배치 찾기] | 17,000 (15,990–16,066) [세 배포] |
| host, 10,000 / 13,000 req/s | 22.9 / 24.6 core | 23.3–23.6 / 25.1–25.2 core (+0.4–0.6) |
| p50, 13,000 req/s | 17.8 ms | 21.8–25.4 ms |
| 곡선 끝 가장 바쁜 worker | 0.89–0.90 | 0.86 / 0.49 / 0.78 |
| 곡선 끝 jet2 idle | 0.63–0.87 | 0.29–0.37 |
| 정책 모두: 최대 처리량 (성공한 처리량) | 11,000 (10,483) [d6 본측정] | 11,000 (10,416) |

- worker를 늘려도 처리량은 오르지 않고(L7 경로만은 한 단계 낮다), host CPU가 2% 늘고 지연이 길어진다. 32 worker에서도 한 배포는 worker 하나가 0.86 core까지 갔다. 성공한 처리량은 각 점의 `summary.json` 값이다.
- 16 worker에서 0.8 core를 넘는 worker는 무릎 근처에서만 생기고, 그것이 처리량을 막지는 않는다. 그래서 Cilium은 노드 하나 측정과 같은 기본값 16 worker로 쟀다.
- 본 측정의 배포에서는 그림에 쓴 점의 가장 바쁜 worker가 0.76 core였고, 곡선 끝 jet2 idle은 0.31–0.34 core였다(4.3).

## 3. 무엇을 쟀나

본 측정의 결과 폴더는 `mesh-bench/results/twonode-dsbp-20261115-noc6/`다. 배치 찾기는 `twonode-dsbp-20261114-noc6/`에 있다.

| 단계 | 결과 폴더 | 시간 |
|---|---|---|
| 경로 확인: 노드 하나 배치, no sidecar 500 req/s | `…1114…/check/one` | 11-14 00:56–01:01 |
| 배치 찾기 (2.1) | `…1114…/layout/d1`–`d7` | 11-14 07:53–16:00, 23:48–11-15 00:58 |
| Cilium worker 32 (2.3) | `…1114…/layout/c5` | 11-15 10:40–11:25 |
| 0. 1-replica waypoint의 위치 (2.2) | `pilot/split` | 11-15 11:28–11:43 |
| 1. 그림의 모든 구성(13개) × 요청 하나씩, 100, 250, 500, 1,000 req/s | `part1` | 11:43–12:57 |
| 2. 부하 곡선: no sidecar, mesh마다 L7 경로만·정책 모두. 1,000 req/s부터 500 간격, 곡선 끝까지 | `load` | 12:57–16:32 |
| 3. 무릎 반복: 곡선마다 p99 약 200 ms부터 1초를 넘는 부하까지 새 배포로 두 번 더 | `knee/r1`, `knee/r2` | 16:32–20:42 |
| 4. Linkerd L7 경로만 곡선을 무릎까지 세 번 | `load-ext/r1`–`r3` | 20:43–21:47 |
| 5. ambient 두 곡선의 12 × 4를 9,000–11,500 req/s에서 세 번 | `load-ext/r*/amb-12x4` | 21:50–22:41 |

- **곡선의 끝:** p50이 500 ms, p99가 1초에 둘 다 닿거나, 5% 넘게 실패하거나, p99가 1초를 넘은 뒤 부하의 90% 미만을 처리하면 그 구성을 끝냈다(노드 하나 측정과 같다).
- **무릎 반복:** 배포마다 1,000 req/s부터 2,000 간격(Linkerd는 500 간격)으로 먼저 데웠다. 곡선의 마지막 부하보다 2,000 req/s 위까지 올라가고, 곡선의 끝 규칙으로 멈춘다(배포마다 무릎이 다르기 때문).
- **ambient:** 2단계에서 4 × 4는 6,000 req/s까지, 8 × 4는 곡선 끝까지, 12 × 4는 12,000 req/s부터(그 아래는 2,000 간격으로 데움) 쟀다. 무릎 반복도 8 × 4와 12 × 4로 둘 다 했다. 2.2의 규칙이 9,000 req/s부터 12 × 4를 골라서, 12 × 4가 없던 9,500–11,500 req/s를 5단계에서 채웠다.
- **4단계:** 2단계의 Linkerd L7 경로만 곡선은 10,000 req/s에서 profile 서비스 세 pod가 재시작해 요청의 86%가 실패하며 끝났다(그 앞 9,500 req/s의 p99는 30 ms). 무릎 반복 두 번은 12,000 req/s까지 가서 무릎에 닿지 않았다(p99 58–59 ms, 재시작 없음). 그래서 새 배포 세 번으로 1,000 req/s부터 500 간격으로 곡선 끝까지 다시 쟀다.
- **그림의 점:** 1,000 req/s까지는 1단계 값이고, 그 위는 그 부하를 잰 모든 곡선·반복의 평균이다. 무릎 근처는 세 번(ambient 정책 모두의 11,000 req/s는 여섯 번)이다.

## 4. 결과

### 4.1 L7 경로만, 정책 모두 (Fig. A, Fig. E, 500 req/s)

host는 두 서버의 합이다. 괄호는 노드 하나 측정(30 pod, 서버 하나)의 값이다. no sidecar는 1.72 core(1.60)다.

| | Linkerd | Istio sidecar | Istio ambient | Cilium |
|---|---|---|---|---|
| L7 경로가 더하는 host CPU | +0.76 core, +44% (+0.94, +59%) | +1.19, +69% (+1.40, +88%) | +1.19, +69% (+1.19, +74%) | +0.49, +28% (+0.48, +30%) |
| 그중 frontend 서버(jet1) / backend 서버(jet2) | +0.24 / +0.52 | +0.38 / +0.81 | +0.11 / +1.07 | +0.12 / +0.37 |
| 정책 모두 켠 host | 3.05 core, 1.78× (1.94×) | 3.14, 1.83× (2.06×) | 3.06, 1.78× (1.88×) | 2.81, 1.64× (1.65×) |

- **순서:** L7 경로는 Istio sidecar = ambient > Linkerd > Cilium 순으로 더한다. Istio sidecar와 ambient의 차이(0.005 core)는 배포 사이 차이(5절)보다 작다. 노드 하나에서는 Istio sidecar가 ambient보다 컸다.
- **sidecar mesh(Linkerd, Istio):** 더한 CPU의 68%가 pod 25개가 있는 jet2에, 32%가 frontend 10개만 있는 jet1에 떨어진다.
- **ambient:** 500 req/s의 waypoint(1 × 8)가 jet2에 있어서 L7 경로가 더하는 CPU의 90%가 jet2에 떨어진다(OB는 waypoint가 jet1이라 80%가 jet1). waypoint pod 0.70 core(+41%), ztunnel(경로에서 waypoint를 뺀 나머지) 0.49 core(+28%)이고, ztunnel pod 자체는 0.47 core다.
- **Cilium:** cilium-envoy가 받는 쪽 노드에서 L7 정책을 적용해서, 75%가 backend가 있는 jet2에 떨어진다.
- **노드 하나와의 차이:** 두 서버에서 L7 경로가 더하는 비율이 낮다(Cilium은 거의 같다). 다만 이 측정은 pod 수(35 대 30)와 부하 경로(rapids4 → jet1)도 달라서, 서버가 둘이 된 효과만 떼어 낼 수 없다.
- 정책 모두는 L7 경로만보다 앱 container CPU가 0.02–0.08 core 많다(새 배포마다 다르고, 정책 모두에는 앱 자체의 1% tracing이 켜진다).

### 4.2 대안이 줄인 것 (Fig. D, 500 req/s, proxy container CPU, 두 서버 합)

| core | Istio sidecar | Linkerd | Istio ambient | Cilium |
|---|---|---|---|---|
| user / 커널 | 0.95 / 0.26 | 0.54 / 0.28 | 0.67 / 0.49 (ztunnel 0.16 / 0.31, waypoint 0.52 / 0.18) | 0.40 / 0.13 |
| 합계 (Istio sidecar 대비) | 1.21 | 0.82 (−32%) | 1.17 (−4%) | 0.52 (−57%) |

노드 하나 측정(−31%, −12%, −59%)과 같은 순서다. ambient의 waypoint와 ztunnel은 노드 하나와 거의 같은데(waypoint 0.70, ztunnel 커널 0.31 core) Istio sidecar가 노드 하나(1.37)보다 작아서, ambient가 줄이는 몫이 −4%로 작다. ztunnel은 커널 시간이 user보다 크다.

### 4.3 부하 곡선 (Fig. C, fig_added)

가로축은 성공한 요청의 처리량이다. 위 줄은 L7 경로만, 아래 줄은 정책 모두다. (a)·(b)와 (e)·(f)는 서버마다의 host CPU다. wrk2는 연결을 유지해서 drop이 없다. 늦게 보낸 시간은 지연에 들어간다.

| 구성 | 최대 처리량 (req/s) | 그때 p50 / p99 (ms) | 그때 host jet2 / jet1 | p50 곡선의 끝 ((c), (g)): 부하 (성공한 처리량, p50 ms) | p99 곡선의 끝 ((d), (h)): 부하 (성공한 처리량, p99 ms) | 측정한 마지막 두 부하의 jet2 idle |
|---|---|---|---|---|---|---|
| no sidecar | 35,500 | 136 / 790 | 15.61 / 11.22 | 38,500 (37,760, 517) | 36,000 (36,109, 1,086) | 0.19, 0.16 |
| Linkerd, L7 경로만 | 17,500 | 221 / 821 | 15.37 / 12.88 | 19,000 (18,080, 665) | 18,000 (17,803, 1,160) | 0.44, 0.46 |
| Istio sidecar, L7 경로만 | 13,000 | 137 / 517 | 15.32 / 12.42 | 14,500 (12,925, 512) | 13,500 (13,189, 1,583) | 0.38, 0.47 |
| Istio ambient, L7 경로만 | 15,500 | 173 / 759 | 15.64 / 13.29 | 18,500 (17,514, 556) | 16,000 (15,731, 1,190) | 0.16, 0.17 |
| Cilium, L7 경로만 | 18,500 | 196 / 871 | 15.52 / 10.92 | 20,000 (19,310, 515) | 19,000 (18,892, 1,379) | 0.31, 0.34 |
| Linkerd, 정책 모두 | 13,000 | 221 / 774 | 15.50 / 13.31 | 14,000 (13,506, 600) | 13,500 (13,346, 1,588) | 0.36, 0.36 |
| Istio sidecar, 정책 모두 | 10,000 | 140 / 623 | 15.37 / 12.21 | 11,500 (10,769, 858) | 10,500 (10,422, 1,049) | 0.39, 0.36 |
| Istio ambient, 정책 모두 | 12,000 | 186 / 912 | 15.70 / 12.88 | 14,000 (13,496, 594) | 12,500 (12,315, 1,361) | 0.16, 0.16 |
| Cilium, 정책 모두 | 11,000 | 159 / 933 | 14.41 / 9.28 | 13,000 (12,177, 476) | 11,500 (11,022, 3,546) | **1.33, 1.44** |

- p50 곡선((c), (g))은 p50이 처음 500 ms에 닿는 부하에서, p99 곡선((d), (h))은 p99가 처음 1,000 ms에 닿는 부하에서 끝난다. Cilium 정책 모두는 측정한 마지막 부하(13,000 req/s)에서도 p50이 476 ms였다.
- **Cilium 정책 모두를 뺀 모든 곡선이 backend 서버(jet2)가 거의 다 찬 상태에서 끝난다.** 마지막 두 부하의 jet2 idle은 0.16–0.47 core다. 그림에 쓴 점에서 0.8 core에 닿은 proxy thread는 없다(가장 바쁜 것: Cilium 정책 모두 0.79, ambient 정책 모두 0.78, Istio 0.77, Cilium 0.76, ambient 0.75, Linkerd 정책 모두 0.75, Linkerd 0.72). Linkerd와 Istio의 idle 0.36–0.47 core는 2.1의 배치에서 막힌 thread 없이 남는 몫이다.
- **최대 처리량은 Cilium 18,500 > Linkerd 17,500 > ambient 15,500 > Istio sidecar 13,000 req/s다.** 노드 하나(12,000, 11,000, 10,000, 8,000)와 같은 순서다. no sidecar는 35,500(25,000)이다.
  - 정책을 모두 켜면 Linkerd 13,000 > ambient 12,000 > Cilium 11,000 > Istio sidecar 10,000 req/s다(노드 하나: ambient 8,000 > Linkerd = Cilium 7,500 > Istio sidecar 6,000).
  - 노드 하나 대비 mesh는 1.5–1.7배, no sidecar는 1.4배다. proxy의 CPU를 frontend 서버가 나눠 진다(4.1). pod 수(35 대 30)와 부하 경로도 달라서 이 배수를 서버 수만의 효과로 읽을 수는 없다.
- **같은 부하의 CPU는 노드 하나보다 크다:** no sidecar 두 서버 합이 1,000 req/s 3.03 core(노드 하나 2.94), 2,000 req/s 5.48(5.47), 5,000 req/s 12.42(10.76), 10,000 req/s 19.39(13.87)다. OB 두 노드 측정과 같은 모양이다(낮은 부하에서는 같고 부하가 오를수록 차이가 커진다). 원인은 확인하지 않았다(OB 보고서 4.3의 후보와 같다).
- **Cilium 정책 모두는 jet2에 1.3–1.4 core가 남은 채 11,000 req/s에서 끝난다.** 노드 하나 측정에서 원인을 찾은 Envoy access log의 lock과 같은 모양이다(cilium-envoy가 모든 worker의 요청 로그를 lock 하나 아래에서 cilium-agent로 보낸다, `measurement/dsb-patch` 3.3.1). worker를 32개로 늘려도 무릎은 같았다(2.3). 두 서버에서는 따로 진단하지 않았다.
- **Linkerd 서비스 재시작:** Linkerd에서만 앱 서비스가 부하를 올리는 중에 종료·재시작했다. 2단계 L7 경로만 곡선의 10,000 req/s(profile 세 pod, 무릎 한참 아래)와 4단계의 19,000 req/s 두 번(reservation, p99가 이미 1초를 넘은 곡선 끝)이다. 배치 찾기에서도 d2(11,000), d4(19,000), d5(10,000), d7(15,000)에서 같은 일이 있었다. DSB 서비스는 memcached 오류에서 종료한다(노드 하나 측정에서 본 동작). 두 서버에서는 종료 로그를 남기지 않아 오류의 종류는 확인하지 않았다. 재시작한 점은 그림에 쓰지 않았다(`points.csv`의 `restarted_containers`).
- **속 빈 점:** wrk2 소켓 오류로 요청 몇 개(점마다 대략 1–15개)가 실패한 부하다. 그림에 쓴 부하 96개가 그렇고, 많아야 부하의 0.008%다. no sidecar(무릎 반복 한 번), Linkerd L7(4단계), ambient, Cilium에 있다. 노드 하나 측정에서도 Cilium과 ambient에 있던 것이다. 지연과 CPU에는 영향이 없는 크기라 `fig_added`에도 쓴다. 곡선 끝에서는 성공이 부하의 95% 미만인 점도 속이 비어 있다.
  - **오류는 부하가 아니라 배포에 따라 갈린다.** Linkerd L7은 2단계 곡선과 무릎 반복 두 번(배포 3개)에서 0/65점, 4단계 추가 부하(배포 3개)에서 77/110점이다. no sidecar는 배포 3개에서 0/126점, 무릎 반복 두 번째(배포 1개)에서 1,000 req/s부터 10/22점이다. ambient는 14:48 뒤의 모든 배포, Cilium은 2단계 정책 모두를 뺀 모든 배포에서 났다. 다른 구성(L2all-all, I2-l7, I2all-all)은 0이다.
  - **값에는 영향이 없다.** 곡선의 무릎(p99 200 ms) 아래에서, 이웃 두 점을 잇는 직선에서 벗어난 정도가 소켓 오류가 난 점(58개)과 나지 않은 점(199개)이 같다. host CPU는 0.2 %와 0.5 %, p99는 4.5 %와 5.1 %(중앙값)다.
  - **원인은 두 서버에서 확인하지 않았다.** 노드 하나 측정의 원인 확인(11-25, `measurement/dsb-patch` 3.3)에서는 ambient에서만 오류가 다시 났고, wrk2와 ztunnel 사이 구간이 RST로 끊겼다.
- **ambient의 1,000 req/s 위:** 2.2의 waypoint를 쓴다. 그림의 곡선에는 waypoint가 바뀌는 1,500, 6,000, 9,000 req/s에 단이 있다.

### 4.4 저부하 지연 (p50, ms)

| 구성 | 요청 하나씩 | 100 req/s | 250 req/s | 500 req/s |
|---|---|---|---|---|
| no sidecar | 1.64 (4) | 1.62 | 1.54 | 1.46 |
| Cilium L4 | 1.68 (1) | 1.74 | 1.62 | 1.55 |
| Linkerd L4 | 2.10 (1) | 2.18 | 2.04 | 1.99 |
| Istio ambient L4 | 2.15 (1) | 2.35 | 2.20 | 2.19 |
| Istio sidecar L4 | 2.23 (1) | 2.40 | 2.20 | 2.09 |
| Cilium L7 | 2.88 (4) | 3.13 | 2.99 | 2.87 |
| Linkerd L7 | 3.43 (7) | 3.73 | 3.45 | 3.33 |
| Istio ambient L7 | 3.54 (1) | 4.59 | 3.98 | 3.95 |
| Istio sidecar L7 | 4.80 (4) | 4.87 | 4.84 | 4.77 |

- L4는 mesh의 L4 proxy 경로만 켠 구성(1단계에서만 쟀다), L7은 L7 경로만이다.
- "요청 하나씩"은 그 구성의 모든 배포에서 잰 값의 평균이다(괄호는 측정 수). ambient L7은 waypoint 1 × 2(jet2) 배포 하나다.
- no sidecar의 요청 하나씩 1.64 ms는 노드 하나(1.23 ms)보다 0.4 ms 길다. rapids4 → jet1 구간과 frontend → backend 호출이 노드를 넘는 몫이다.
- mesh가 더하는 지연(L7, 요청 하나씩)은 Cilium +1.24, Linkerd +1.79, ambient +1.90, Istio sidecar +3.16 ms다. 노드 하나(+1.4, +1.9, +2.0, +3.2 ms)와 거의 같다.

## 5. 간섭과 처리

- **다른 CPU 사용:** 점마다 두 서버의 로그인 세션(`user.slice`)과 다른 사용자의 pod CPU를 CPU 구간에서 쟀다. 어느 서버든 합이 0.3 core 이상이면 그 점을 곧바로 다시 쟀다. 다시 잰 점은 5개다(1단계 I1-l4 500 req/s 1.18 core, I2-l7 1,000 req/s 0.45, L1-opaque 500 req/s 0.41; ambient 12 × 4의 3,000과 9,000 req/s 0.33–0.37). 그림에 쓴 점에서 로그인 세션은 jet2 최대 0.27 core, jet1 최대 0.14 core, 다른 사용자 pod는 0.02 core 이하다.
- **배포 사이 차이:** 500 req/s 값(Fig. A, D, E)은 구성마다 배포 한 번이다. 같은 구성을 배포 3–7번에서 잰 1,000 req/s로 보면 두 서버 host의 표준편차는 0.07 core 이하(최대–최소 0.19 core 이하)이고, proxy는 0.15 core 이하로 차이 난다. L7 경로가 더하는 CPU의 mesh 사이 차이는 Istio sidecar와 ambient(0.005 core)를 빼면 0.27 core 이상이다.
- **배포마다 다른 proxy:** 노드마다 하나인 proxy(waypoint, cilium-envoy)는 무거운 연결이 어느 worker에 가느냐가 배포마다 달라서, 같은 설정이라도 가장 바쁜 worker가 배포마다 다르다(2.2, 2.3). 그림의 무릎 근처 점은 세 배포의 평균이다.
- **조건 유지:** 단계가 시작할 때마다 두 서버의 SMT off와 C6·C6P 끔을 확인한 뒤 시작했다. 세 기계의 설정은 단계마다 `chain.log`에 남아 있다.
- **부하 생성기:** rapids4의 링크는 최대 146 Mbit/s(1 Gbit/s), wrk2는 최대 4.8 core, rapids4 전체는 최대 5.4 core(36 core 중)였다.

## 6. 파일

- **`../fig/`:** 그림 다섯 장(png, pdf). Fig. A `fig_policy_all`, Fig. C `fig_load`, `fig_added`, Fig. D `fig_alternatives`, Fig. E `fig_nodes`.
- **`../raw/`:** 점마다 잰 값(`points.csv`, container마다의 CPU는 `cpu.csv`), 그림의 입력(`load_curve.csv`, `host_policy_all_r500.csv`, `host_added_over_no_sidecar.csv`, `proxy_cpu_r500.csv`, `plot_settings.csv`), 그림마다 그린 값(`fig_<그림>.csv`), 실험 조건(`conditions.csv`). 값은 반올림하지 않았다. 파일과 열의 뜻은 `raw/README.md`에 있다.
- **`../scripts/`:** 측정과 계산에 쓴 스크립트의 사본. 실행 순서는 `scripts/README.md`에 있다.
- **그림 다시 그리기:** `python3 measurement/plot_figs_2n.py measurement/two_node/dsb-patch/raw measurement/two_node/dsb-patch/fig`
- **원본:** `mesh-bench/results/twonode-dsbp-20261115-noc6`(본 측정), `twonode-dsbp-20261114-noc6`(경로 확인, 배치 찾기, Cilium worker 32, 쓰지 않은 d6 본측정; `layout/d1-fd1024`는 rapids4의 wrk2가 열린 파일 수 1,024로 시작해 12,000 req/s 위에서 연결을 못 연 무효 측정, `layout/d1/N0-nosidecar-tw2`는 rapids4의 `tcp_tw_reuse`가 기본값 2일 때의 no sidecar로 20,000 req/s 부근에서 막힌 측정, `pilot-aborted-1606`은 waypoint pod를 기다리다 멈춘 사전 측정).
