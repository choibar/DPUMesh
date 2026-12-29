# Baseline 측정: DeathStarBench hotelReservation (choibar fork) 30 pod, 노드 하나

choibar fork(youngmin, commit 0c51ca2)의 DeathStarBench(DSB) hotelReservation을 그 fork의 Dockerfile과 helm chart로 pod 30개로 jet2 한 대에 띄우고, no sidecar(mesh를 쓰지 않는 구성)와 Linkerd, Istio sidecar, Istio ambient, Cilium에서 host CPU와 지연을 쟀다. 2026-11-13에 jet2(측정 대상)와 jet1(부하 생성)에서 쟀다. 그림은 `measurement/plot_figs.py`로 그렸고, 그림의 설명은 `fig/README.md`에 있다. 실험 조건은 `raw/conditions.csv`에도 같은 내용이 있다.

## 1. 설정

**노드**

| | jet2 (측정 대상) | jet1 (부하 생성) |
|---|---|---|
| CPU | Intel Xeon 6515P, 1 socket, 16 core | 같음 |
| OS | Ubuntu 24.04, kernel 6.8.0-146 | Ubuntu 24.04, kernel 6.8.0-147 |
| 하는 일 | 모든 앱 pod, mesh의 노드별 부분(sidecar, ztunnel, istio-cni, waypoint, cilium agent, cilium-envoy), Kubernetes control plane | 부하 생성기(core 4–15), mesh control plane(Linkerd, istiod, cilium-operator) |

- **CPU 설정 (두 대 모두):**
  - core 2.3 GHz 고정(performance governor, turbo off), uncore 2.2 / 2.5 GHz 고정, SMT off
  - C6·C6P 끔(C1·C1E 켬), THP madvise, irqbalance 끔
  - 측정 단계마다 두 대의 설정을 읽어 `chain.log`에 남겼고, jet2의 C-state 진입과 CPU별 `/proc/stat`은 `cpuidle.jsonl`에 1초마다 기록했다.
- **Kubernetes:** 1.34.11, flannel(host-gw). Cilium 구성에서는 Cilium을 flannel 뒤에 이어 붙인다.

**mesh**

| | 버전 | 설정 |
|---|---|---|
| Linkerd | edge-26.8.4 | sidecar proxy worker 1, proxy CPU request 100m |
| Istio sidecar | 1.31.1 | concurrency 1 |
| Istio ambient | 1.31.1 | ztunnel 기본값(worker 8). waypoint(replica × worker)는 250 req/s 이하 1 × 2, 500 req/s 1 × 8, 1,000 req/s 2 × 4, 1,500 req/s 이상 4 × 4 |
| Cilium | 1.20.4 | cilium-envoy 기본값(worker 16), CPU request 4 core. L7 경로만 구성은 Envoy access log 끔 |

- Linkerd, Istio sidecar, ambient는 mTLS가 켜져 있다.
- **구성:** no sidecar(mesh를 쓰지 않는 구성)와 mesh마다 여러 구성을 쟀다. 구성 이름(`N0-nosidecar`, `L2-l7` 등)은 `raw/README.md`에 있다.
  - **L7 경로만**(그림의 L7 proxy path only): L7 proxy 경로만 켠 구성이다.
  - **정책 모두**(그림의 Every supported policy): 그 mesh가 지원하는 정책(인가, header 조작, rate limit, access log, metrics, tracing 등)을 모두 켠 구성이다.
  - 그 밖에 L4 경로만 켠 구성과 정책을 하나씩 켠 구성이 있다(3.2).
- 가장 바쁜 proxy thread는 그림에 쓴 모든 부하 곡선에서 0.8 core 아래다(최대: Cilium 0.78, ambient 4 × 4 0.65, Istio sidecar 0.64, Linkerd 0.61).
- **waypoint 1,500 req/s 이상 4 × 4:** 부하 곡선을 2 × 4와 4 × 4로 둘 다 쟀다. 2 × 4는 waypoint thread가 0.73–0.79 core에서 멈추고 곡선 끝에 core 0.46개가 남았다(waypoint가 먼저 막힘). 4 × 4는 끝에서 host를 다 썼다(idle 0.21 core). 둘의 최대 처리량은 같다(A2-l7). 그림은 "모든 부하에서 thread가 0.8 core 아래이고 곡선 끝에서 host를 다 쓰는 가장 싼 설정"인 4 × 4를 쓴다.

**앱:** choibar fork의 hotelReservation이다. 그 fork의 `PATCHES.md`가 적은 변경이 들어 있다.
1. rate: 캐시 미스 때 MongoDB 쿼리가 필터 없이 모든 호텔의 요금을 읽던 버그 수정(upstream에는 아직 있음)
2. 서비스가 SIGTERM에서 consul 등록을 지움
3. DB 초기 데이터를 unique index로 한 번만 넣음
4. helm chart가 서비스를 consul에 pod IP 대신 Service DNS 이름으로 등록하고, gRPC 포트에 `appProtocol: grpc`를 붙임
5–6. 벤치마크 편의(포트, wrk2 스크립트 정리)

- 서비스 8개가 모두 Go다. frontend는 HTTP/1.1이고, 서비스 사이 호출은 모두 gRPC다(frontend → search, profile, recommendation, reservation, user; search → geo, rate).
- consul resolver는 같은 주소를 하나로 합친다. 서비스가 Service DNS 이름으로 등록되므로 client pod는 서비스마다 gRPC 연결 하나를 연다. no sidecar와 L4 구성에서는 부하가 연결 단위로만 나뉜다.
- memcached 3개, MongoDB 6개, consul, jaeger는 TCP라 모든 mesh에서 L4로 지난다.

**fork의 배포에서 바꾼 것** (`mesh-bench/dsb-choibar/mk.py`, `patch_hotel.py`; 사용자와 정한 것)

| 항목 | fork chart | 이 측정 | 이유 |
|---|---|---|---|
| 서비스 실행 | `./rate` 등, 작업 폴더 chart 기본 | `rate` 등, 작업 폴더 `/` | chart가 upstream의 옛 이미지 기준이라 fork Dockerfile 이미지에서 실행 파일·설정 파일 경로가 맞지 않음 |
| gRPC `:authority` | consul 이름(`srv-search`) | Service DNS 이름(`HR_AUTHORITY_SRV_*`, 모든 구성) | Istio sidecar가 `srv-search`를 모르는 이름으로 보고 passthrough로 보냄: mTLS, 라우팅, 인가가 걸리지 않음 |
| Linkerd L7 구성의 `appProtocol` | `grpc` | `kubernetes.io/h2c` | Linkerd edge-26.8.4는 `grpc`를 opaque(L4)로 다룸. L4 구성(`L1-*`)은 그대로 둠 |
| tracing 구성의 trace 전파 | Jaeger 헤더 | B3 헤더(`HR_TRACE_B3=1`) | Linkerd proxy가 trace를 이어 붙일 수 있게 |
| 앱 CPU request | 없음(BestEffort) | 100m, limit 없음 | request가 있는 proxy pod보다 CPU 몫이 작아 host가 다 차기 전에 앱이 밀림 |
| Linkerd proxy / cilium-envoy CPU request | 없음 | 100m / 4 core | 앱보다 CPU 몫이 작아 proxy가 밀림 |
| 열린 파일 수 | containerd 2.x 기본 soft 1,024 | 모든 측정 프로세스 524,288(hard 값) | Linkerd proxy가 1,024에서 연결을 못 받음(EMFILE). Go는 스스로 올림 |
| memcached 제한 시간 | 2 s | 60 s | 과부하에서 2 s를 넘으면 서비스가 `log.Panic`으로 종료 |
| memcached 연결 수 | 기본 1,024 | `-c 65536` | 1,024에서 새 연결을 거절해 서비스가 종료 |

- 위의 앱·proxy CPU request, 파일 수, memcached 두 항목은 모든 mesh의 부하 곡선이 host core를 다 쓰고 끝나도록 고친 것이다. 고치기 전에는 ambient가 host 13.9 core, Cilium이 14.6 core에서 막혔다.
- 구성마다 앱을 새로 배포했다. 정책은 서비스가 뜨기 전에 건다.

**pod (30개, 모두 jet2, 모든 mesh가 같은 배치)**

| 서비스 | pod |
|---|---|
| frontend | 6 |
| search | 4 |
| profile, reservation, rate | 2개씩 |
| geo, recommendation, user | 1개씩 |
| memcached (profile, rate, reserve) | 1개씩 |
| MongoDB | 6 (서비스마다 1) |
| consul, jaeger | 1개씩 |

**배치를 고른 규칙:** 부하를 올려 처리량이 더 늘지 않는 지점(곡선 끝)에서 host core가 남으면, 막힌 것의 replica를 하나씩 늘린다. 모든 mesh가 곡선 끝에서 host를 다 쓸 때까지 하고, 모든 mesh가 같은 배치를 쓴다(11-13 회의: mesh마다 가장 좋은 배치보다 성능이 낮아도 받아들임). "host를 다 씀" = 곡선 끝에서 jet2의 idle이 0.3 core 이하(CPU별 `/proc/stat`).

| 배치 | pod | 곡선 끝의 idle core (no sidecar / Linkerd / Istio sidecar / ambient / Cilium) | 막힌 것 |
|---|---|---|---|
| frontend 4, search 2, profile 2, 나머지 1 | 24 | 0.15 / 0.51 / **1.03** / 0.36 / 0.30 | Istio frontend sidecar 4개 0.80, reservation sidecar 0.83 core; Linkerd frontend proxy 0.80 |
| + frontend 6, reservation 2 | 27 | 0.08 / 0.32 / **0.47** / 0.33 / 0.48 | Istio search·rate sidecar 0.71–0.74 core |
| + search 3, rate 2 | 29 | 0.08 / 0.28 / 0.16 / 0.21 / **0.31–0.33** | Cilium: cilium-envoy worker 하나만 0.85–0.88 core(나머지 0.16–0.62). 가장 무거운 연결(search → geo, search → rate, search pod마다 하나)이 한 worker에 몰림 |
| + search 4 (이 측정) | 30 | (본 측정에서 확인, 3.3) | Cilium worker 최대 0.77, idle 0.20 |

- 원본: `mesh-bench/results/dsb-choibar-layout2-20261112-noc6`(24 pod), `dsb-choibar-layout3/4/5-20261113-noc6`(27, 29, 30 pod). ambient waypoint는 4 × 4로 쟀다.
- 이 규칙으로 늘린 pod는 막힌 곳을 풀어도 성공 처리량의 최댓값을 거의 바꾸지 않았다. pod가 늘면 같은 부하에서 host CPU가 는다(Istio 6,000 req/s: 24 pod 13.99, 27 pod 14.73, 29 pod 15.24 core). 24 pod 대비 30 pod의 성공 처리량의 최댓값(p99가 1초 아래인 점 중)은 no sidecar·Linkerd·Istio sidecar·Cilium이 같은 수준이고 ambient는 약 9% 낮다(24 pod 10,179, 29 pod 9,304 req/s, 배치 비교의 1,000 req/s 간격 측정).
- 처음에는 서비스를 고르게 늘린 후보(24, 30, 35 pod) 중 곡선 끝 host가 15.7 core를 넘는 35 pod로 본 측정을 시작했다. 35 pod는 30 pod보다 같은 부하에서 CPU를 더 쓰고, 성공 처리량의 최댓값이 낮았다(같은 계산으로 Istio sidecar 12%, ambient 9% 낮음). 그래서 정책 단계와 부하 곡선 일부까지 잰 뒤 멈추고 위 규칙으로 다시 골랐다. 그 측정은 `mesh-bench/results/dsb-choibar-20261113-noc6`에 남아 있고 여기에는 쓰지 않았다.

**부하** (모든 점이 DSB의 wrk2와 공식 workload 스크립트 `mixed-workload_type_1.lua`, 수정 없음)
- **요청:** 검색 60%, 추천 39%, 로그인 0.5%, 예약 0.5%이고, 고정 도착률(open loop)이다. 공식 스크립트는 사용자 이름 `Cornell_<숫자>`를 보낸다.
- wrk2 6개가 frontend Service로 부하의 1/6씩 보낸다(thread 2개씩, jet1 core 4–15). 연결은 모두 max(64, 부하 × 0.5)개, 요청 간격은 지수 분포(`-D exp`)다.
- 지연은 요청을 보내려던 시각부터 잰다. wrk2는 처음 10초를 calibration으로 쓰고 기록하지 않는다. 지연과 성공 처리량은 그 뒤 약 13초, CPU는 calibration이 끝나고 0.5초 뒤부터 7.5초 구간이다.
- **보낸 부하와 성공 처리량:** 보낸 부하(offered load, req/s)는 wrk2가 고정 도착률로 보낸 frontend 요청 수다. 성공 처리량은 성공으로 끝난 요청의 처리량(req/s)이고, 그림의 achieved throughput이다.
- **drop과 실패:** drop은 부하 생성기가 정해진 때 보내지 못한 요청이다. wrk2는 연결 수를 고정하고 늦게 보낸 시간을 지연에 넣으므로 drop이 없다. 실패는 응답이 2xx·3xx가 아닌 요청과 wrk2의 소켓 오류(connect, read, write)다. wrk2가 함께 적는 `timeout` 수는 실패가 아니다: 2초마다 마지막 요청을 2초보다 전에 쓴 연결을 셀 뿐, 연결을 닫거나 요청을 실패로 돌리지 않는다(코드 위치는 `raw/README.md`의 `fail`).
- **요청 하나씩:** wrk2 `-t1 -c1 -R20`, 30초.
- **부하 곡선 (Fig. C, `fig_added`의 1,500 req/s 이상):** 1,000 req/s부터 500 req/s 간격으로 올린다. 한 배포에서 연속으로 올린다(Linkerd는 2,000 → 6,000처럼 갑자기 올리면 memcached 연결 오류로 서비스가 종료한다. 500 간격에서는 생기지 않았다).

**host CPU:** jet2의 `/proc/stat` busy core에서 로그인 세션(cgroup `user.slice`)을 뺀 값이다. 관리 프로세스(containerd, kubelet, Kubernetes control plane, mesh agent)는 들어 있다.

## 2. 무엇을 쟀나

| 단계 | 원본 폴더 (`mesh-bench/results/`) | 시간 |
|---|---|---|
| 1. 모든 구성(61개) × 250 (warm-up), 500, 1,000 req/s + 요청 하나씩 | `dsb-choibar-l30-20261113-noc6` | 12:00–15:55 |
| 2. 부하 곡선: no sidecar, mesh마다 L7 경로만·정책 모두. 1,000 req/s부터 500 간격, p50 500 ms와 p99 1초에 둘 다 닿거나 5% 실패할 때까지. ambient는 waypoint 2 × 4 | `…/load` | 15:55–17:56 |
| 3. 500 req/s perf (proxy CPU의 쓰임새) | `…/perf` | 17:56–18:40 |
| 4. 100, 250 req/s, perf 없음 | `…/lowload` | 18:40–19:08 |
| 5. 2에서 빠진 Istio sidecar `I2all-all` 곡선, ambient waypoint 4 × 4 곡선 | `…/load` | 19:09–19:45 |
| 6. Cilium access log 진단 (3.3.1) | `dsb-choibar-diag8/9/10/11-20261113-noc6` | 19:46–21:46 |

- **5단계:**
  - `I2all-all`: 2단계의 배포 확인이 잘못 실패했다. 확인은 frontend sidecar 하나의 통계에서 search 요청을 찾는데, 확인용 요청이 frontend 6개에 나뉘어 그 pod에 0개가 갔다(1단계에서도 pod 하나에 1–4개). frontend sidecar 전부를 합쳐 보게 고친 뒤 다시 쟀다.
  - ambient 4 × 4: 2단계는 waypoint thread가 0.8 core에 닿을 때만 다음 설정을 쟀다. 2 × 4는 0.79에서 멈췄지만 곡선 끝에 core가 남았다. "곡선 끝 idle 0.3 core 초과"도 다음 설정을 재는 조건에 넣고 4 × 4를 쟀다.
- **실행 스크립트:** `mesh-bench/dsb-choibar/chain-dsb.sh`(`policy load perf lowload`, `sideload=…`, `ambload=…`, `layout=FILE`)이고, 목록은 `layout/*.txt`에 있다.

## 3. 결과

### 3.1 L7 경로와 정책 모두 (Fig. A, 500 req/s)

| | Linkerd | Istio sidecar | Istio ambient | Cilium |
|---|---|---|---|---|
| L7 경로가 더하는 host CPU (no sidecar 1.60 core) | +0.94 core (+59%) | +1.40 (+88%) | +1.19 (+74%) | +0.48 (+30%) |
| 정책 모두 켠 host | 3.09 core (1.94×) | 3.28 (2.06×) | 3.00 (1.88×) | 2.64 (1.65×) |

- L7 경로는 Istio sidecar > ambient > Linkerd > Cilium 순으로 더한다.
- ambient의 막대는 waypoint 0.71 core(+45%)와 ztunnel 0.48 core(+30%)다. ztunnel pod만은 0.49 core다.

### 3.2 정책 하나의 비용 (Fig. B, 500 req/s)

칸의 값은 no sidecar host CPU(1.60 core) 대비 %다. 정책 줄은 (host − 앱 container CPU)의 차이다. 잡음(일이 거의 없는 정책 칸의 2 표준편차)은 ±0.06 core(±4%)다.

| 정책 | Linkerd | Istio sidecar | Istio ambient | Cilium |
|---|---|---|---|---|
| L4 경로 | +42 | +55 | +44 | +4 |
| L7 경로 | +59 | +88 | +74 | +30 |
| access log | +24 | +2 | +8 | +30 |
| tracing 1% | +3 | +4 | +3 | – |
| request metrics | 항상 켬 | +6 | +3 | −1 |
| route regex 50개 | +2 | +0 | +5 | +6 |
| mTLS | 항상 켬 | +7 | 항상 켬 | – |
| 규칙만 확인하는 정책 7종 (범위) | −3 – +1 | −3 – +1 | −0 – +4 | +1 – +2 |
| 정책 모두 | +32 | +15 | +11 | +32 |

- 비용은 정책보다 경로에서 나온다.
- 정책 중 크게 더하는 것은 요청마다 로그를 쓰는 access log(Linkerd, Cilium)와 정책 모두다.
- ambient의 L7 인가(+4%)는 잡음 경계에 있다. 한 번 측정이다.
- 250, 1,000 req/s의 같은 표는 `mesh-bench/results/dsb-choibar-l30-20261113-noc6/ana/policy_cost.py`가 출력한다.

### 3.3 부하 곡선 (Fig. C)

위 줄 (a)–(c)는 L7 경로만, 아래 줄 (d)–(f)는 정책 모두다. 칸은 host CPU, p50, p99 순이다. 가로축은 성공 처리량이다. 1,500 req/s부터는 부하 곡선이고, 그 아래(100, 250 req/s는 저부하, 500, 1,000 req/s는 정책 측정)도 같은 wrk2로 쟀다. 부하마다 한 번 쟀다.
- (b)·(e)는 p50이 처음 500 ms에 닿는 부하에서, (c)·(f)는 p99가 처음 1,000 ms에 닿는 부하에서 끝나고, 축도 그 값에서 자른다.
- 그 전에 요청이 5% 이상 실패한 부하가 있으면 그 직전에서 끝난다. 그런 곡선은 없었다.
- wrk2는 연결 수를 고정해서 drop이 없다. 늦게 보낸 시간은 지연에 들어간다.
- **최대 처리량:** 실패가 없고 p99가 1초 아래인 가장 높은 부하다(500 req/s 간격). 다만 실패가 wrk2 소켓 오류(connect·read·write)뿐인 부하는 넣는다. `two_node/dsb-patch`와 같은 규칙이다. 소켓 오류로 실패한 부하를 빼는 엄격한 규칙(`measurement/ob`와 같음)과는 Cilium L7 경로만 하나가 다르다: 12,000 req/s에서 요청 272,490개 중 1개가 실패했고, 실패가 없는 가장 높은 부하는 11,500 req/s다. 나머지 여덟 곡선은 두 규칙의 값이 같다.

| 구성 | 최대 처리량 | 그때 p50 / p99 (ms) | 그때 host | (b)·(e)의 끝: 부하 (성공 처리량, p50 ms) | (c)·(f)의 끝: 부하 (성공 처리량, p99 ms) | 곡선 끝의 idle core |
|---|---|---|---|---|---|---|
| no sidecar | 25,000 | 148 / 686 | 15.81 | 27,000 (26,119, 628) | 25,500 (25,450, 1,653) | 0.05 |
| Linkerd, L7 경로만 | 11,000 | 249 / 992 | 15.64 | 12,000 (11,605, 693) | 11,500 (11,269, 2,044) | 0.18 |
| Istio sidecar, L7 경로만 | 8,000 | 231 / 941 | 15.65 | 9,000 (8,841, 665) | 8,500 (8,390, 1,380) | 0.18 |
| Istio ambient, L7 경로만 | 10,000 | 185 / 886 | 15.65 | 11,500 (11,028, 502) | 10,500 (10,203, 2,273) | 0.21 |
| Cilium, L7 경로만 | 12,000 | 155 / 601 | 15.61 | 13,000 (12,739, 531) | 12,500 (12,454, 1,214) | 0.21 |
| Linkerd, 정책 모두 | 7,500 | 180 / 617 | 15.71 | 8,500 (8,311, 599) | 8,000 (7,929, 1,275) | 0.17 |
| Istio sidecar, 정책 모두 | 6,000 | 168 / 697 | 15.63 | 7,000 (6,752, 691) | 6,500 (6,413, 1,601) | 0.17 |
| Istio ambient, 정책 모두 | 8,000 | 165 / 617 | 15.62 | 9,500 (9,318, 604) | 8,500 (8,362, 1,042) | 0.15 |
| Cilium, 정책 모두 | 7,500 | 63 / 247 | 14.90 | 8,500 (7,949, 816) | 8,000 (7,816, 2,359) | **1.27–1.44** |

- idle core는 곡선 마지막 두 점의 jet2 idle(CPU별 `/proc/stat`, 로그인 세션이 쓴 CPU는 busy)이다.
- **Cilium 정책 모두를 뺀 모든 곡선이 host core를 다 쓰고 끝난다**(idle 0.05–0.21 core). 가장 바쁜 proxy thread는 모두 0.8 core 아래다.
- **최대 처리량은 Cilium 12,000 > Linkerd 11,000 > ambient 10,000 > Istio sidecar 8,000 req/s다.** no sidecar는 25,000이다. L7 경로만 구성은 no sidecar의 32–48%를 받는다.
  - 정책을 모두 켜면 ambient 8,000 > Linkerd = Cilium 7,500 > Istio sidecar 6,000 순이다.
- 성공 처리량은 wrk2가 기록한 요청 수 ÷ 기록 구간이라 보낸 부하보다 1% 안팎 클 수 있다(Cilium 12,000 → 12,091; `raw/README.md`의 `rps`).
- Cilium과 ambient의 일부 점은 속이 비어 있다. 점 하나에 요청 2만 3천–27만 개 중 1–7개가 wrk2의 소켓 오류였다(`raw/README.md`). 지연과 CPU에는 영향이 없는 크기지만 그림의 규칙대로 표시했다. `fig_added`에도 같은 16개 부하를 빈 원으로 그린다(Cilium L7 9개, Cilium 정책 모두 2개, ambient 정책 모두 5개; `fig/README.md`).
  - **값에는 영향이 없다.** 곡선의 무릎(p99 200 ms) 아래에서, 이웃 두 점을 잇는 직선에서 벗어난 정도가 소켓 오류가 난 점(12개)과 나지 않은 점(139개)이 같다. host CPU는 0.5 %와 0.6 %, p99는 4.3 %와 5.4 %(중앙값)다.
  - **원인 확인 측정(11-25).** Cilium L7 경로만·정책 모두와 Istio ambient(waypoint 4×4) L7 경로만·정책 모두를 이 캠페인과 같은 배포 순서와 부하로 다시 쟀다. 점마다 wrk2 쪽(jet1)과 frontend pod 안의 FIN·RST, proxy·ztunnel·kernel·conntrack 카운터, 로그를 기록했다(`mesh-bench/results/dsb-closer-20261125-noc6`, `dsb-closer2-20261125-noc6`, 점별 요약 `closer_sum.csv`). jet2 kernel은 6.8.0-149다(이 캠페인 146). 기록 도구가 같이 돌아서 이 점들의 CPU는 쓰지 않는다.
    - **Cilium:** 새 배포 46점에서 소켓 오류가 0개였다. frontend 주소에서 wrk2로 온 RST는 wrk2가 끝난 뒤(30.9 s)에만 있었다. 이 캠페인의 Cilium 오류는 재현되지 않았고, 원인은 확인하지 못했다.
    - **ambient:** 44점 중 10점에서 소켓 오류가 났다(L7 경로만 22점 중 7점 read 9개, 정책 모두 17점 중 3점 read 2개·write 2개). 2,000 req/s부터 모든 점에서 wrk2가 도는 동안 frontend 주소가 wrk2 연결에 RST를 보냈다(점마다 1개에서 11,000 req/s의 46개로, 부하와 함께 는다). 오류는 그중 일부에서만 났다(점마다 0–3개).
    - 이 RST는 ACK 없는 RST이고 frontend pod의 바깥 interface에만 있다. 같은 연결의 pod 안 loopback 구간(ztunnel → frontend 앱)에는 packet이 없다. 그러니 끊긴 것은 wrk2와 ztunnel 사이 구간이다. frontend 앱은 wrk2가 도는 동안 오류를 남기지 않았다(오류 줄 335개가 모두 wrk2가 연결을 닫은 31.0 s에 있다).
    - frontend pod 안에서는 SYN 재전송이 부하와 함께 늘고(점마다 0–45개), 6,000 req/s부터 일부 점에서 accept queue 넘침(`ListenOverflows` 0–360)이 있었다. 오류가 난 점과 하나씩 맞지는 않는다.
    - **측정하지 않은 것:** ztunnel 쪽에서 이 연결이 왜 없어졌는지(ztunnel 내부 상태는 기록하지 않았다), 넘친 accept queue가 어느 listener의 것인지.

#### 3.3.1 Cilium 정책 모두가 host core를 다 쓰기 전에 멈추는 이유

Cilium 정책 모두는 7,500 req/s(성공 7,474) 뒤로 처리량이 거의 늘지 않고, 그때 host는 14.5–14.9 core에서 멈춘다(idle 1.27–1.44 core). 0.8 core에 닿은 thread도 없다(cilium-envoy worker 최대 0.72 core).

**access log가 원인이다.** 같은 30 pod에서 L7 경로만, L7 + access log, 정책 모두를 나란히 쟀다(`dsb-choibar-diag8-20261113-noc6`).

| 구성 | 7,500 req/s p50 | 8,000 req/s p50 / p99 | 8,000 req/s idle core | cilium-agent |
|---|---|---|---|---|
| L7 경로만 (access log 끔) | 13.5 ms | 17.0 / 55 ms | 1.29 (아직 여유) | 0.04 core |
| L7 + access log (`C2l-log`, Cilium 기본값) | 58.7 ms | 274 / 1,437 ms | 1.20 | 2.4 core |
| 정책 모두 (access log 포함) | 48.1 ms | 95 / 536 ms | 0.62 | 2.3 core |

- access log만 켜도 같은 곳에서 멈춘다. 다른 정책은 이 한계를 바꾸지 않는다. L7 경로만은 8,500 req/s에서도 p50 21 ms다.
- cilium-agent는 2.2–2.5 core를 쓰지만 Go thread 25개에 0.1 core씩 고르게 퍼져 있다. CPU가 모자란 thread는 없다.

**막히는 곳은 lock이다.** 각 점의 측정 구간 안에서 cilium-envoy와 cilium-agent를 직접 기록했다(`dsb-choibar-diag9-20261113-noc6`, `dsb-choibar/diag_live.sh`).
- **cilium-envoy:** access log를 켜면 worker thread가 user 공간 lock(futex)에서 잠든다.

  | 8,000 req/s, worker thread | access log 끔 | access log 켬 |
  |---|---|---|
  | CPU를 놓은 곳: 일을 기다림(`epoll_wait`) | 73% | 36% |
  | CPU를 놓은 곳: lock 대기(`futex_wait`) | 0% | 29% |
  | CPU를 놓은 곳: 다른 thread에 밀림(runnable) | 27% | 35% |
  | 상태 샘플(20 ms마다 100번) 중 lock에서 잠든 비율 | 0% | 17% |

  5,000 req/s에서도 lock 대기가 9%다(끄면 0%). cilium-envoy는 symbol이 없는 binary라 어느 함수의 lock인지는 이름을 댈 수 없다. access log를 켤 때만 생기므로 access log 경로 안의 lock이다.
- **cilium-agent:** envoy의 access log 연결마다 goroutine(`AccessLogServer.handleConn`)이 하나씩 12개 있고, 모든 기록을 monitor agent(Hubble로 보내는 곳)로 넘긴다. 그 monitor agent의 mutex(`notifyAgentEvent`, `hasListeners`)에서 goroutine이 기다리고 있었다. agent 쪽 socket 수신 큐는 0–20 KB로, envoy가 보내다 막힐 만큼은 차지 않았다.
- **코드 (실제로 쓴 버전: cilium-envoy commit `8c73b28`, Cilium 1.20.4):**
  - cilium-envoy(`cilium/uds_client.cc`, `cilium/accesslog.h`): access log 객체는 socket 경로마다 하나이고 envoy 전체가 agent와의 연결 하나를 같이 쓴다. 로그 한 줄마다 mutex 하나(`fd_mutex_`)를 잡고 그 안에서 `send()`를 부른다. `send()`가 실패하면 같은 lock 안에서 연결을 닫고 새로 연결해 한 번 더 보낸다. 그래서 worker 16개의 요청 로그가 모두 이 mutex 하나를 지난다.
  - cilium-agent(`pkg/envoy/accesslog_server.go`, `pkg/monitor/agent/agent.go`): 연결마다 goroutine 하나가 메시지를 읽고, 해석하고(protobuf), 기록을 만들어 monitor agent로 넘긴다(`SendEvent`). monitor agent는 기록 하나마다 mutex 하나를 두 번 잡는다(`notifyAgentEvent`, `hasListeners`). Hubble은 그 lock 안에서 기록을 받는다.
  - chart의 설정은 access log 켜기·끄기와 agent가 메시지 하나를 받는 버퍼 크기(`envoy.log.accessLogBufferSize`)뿐이다. lock이나 연결 수를 바꾸는 설정은 없다.
- **Hubble을 끄고 쟀다** (`dsb-choibar-diag10-20261113-noc6`, access log 켬, 같은 세션에 Cilium 기본값 대조군):

  | | 7,500 req/s p50 | 8,000 req/s 성공 처리량 / p50 | 곡선 끝 (성공 처리량) | 7,500–9,000 req/s idle core | cilium-agent |
  |---|---|---|---|---|---|
  | Hubble 켬 (기본값) | 48.3 ms | 7,569 / 126 ms | 8,500 req/s (7,775) | 0.68–0.98 | 2.2–2.4 core |
  | Hubble 끔 | 35.4 ms | 7,520 / 285 ms | 9,000 req/s (7,859) | 1.00–1.82 | 1.4–1.6 core |

  - Hubble을 끄면 agent CPU가 0.8 core 줄지만 한계는 그대로다(7,500–7,900 req/s, core가 남음). monitor agent의 mutex와 Hubble은 한계를 정하지 않는다.
  - Hubble을 꺼도 envoy worker는 lock(futex)에서 잠들고(8,000 req/s, CPU를 놓은 곳의 24%), agent 쪽 socket 수신 큐가 쌓이고(최대 30 KB), 연결이 새로 열린다(agent 쪽 fd가 계속 바뀜).
  - Hubble 끔의 8,000 req/s 점은 측정 구간 안에서 perf로 기록한 점이라 그 지연에는 기록의 부담이 들어 있다.
- **cilium-agent의 pprof** (`dsb-choibar-diag11-20261113-noc6`, 측정 구간 안의 4초, 8,000 req/s):

  | | Hubble 켬 (기본값) | Hubble 끔 |
  |---|---|---|
  | agent CPU / 그중 access log 처리(`AccessLogServer.handleConn`) | 2.31 / 1.37 core | 1.60 / 1.16 core |
  | access log 연결 수 (agent의 읽기 goroutine) | 16 | 5–6 |
  | 연결마다 쌓인 수신 큐 | 0–53 KB | 0–2.5 KB |
  | mutex에서 기다리는 goroutine (평균, mutex 경합 profile) | 16.9 | 3.7 |
  | 그중 monitor agent(`notifyAgentEvent`, `hasListeners`) | 56% | 1% |
  | 처리량 / p50 | 7,665 req/s / 120 ms | 7,624 req/s / 92 ms |

  - Hubble을 켜면 agent가 늦다. 읽기 goroutine 16개 중 14개가 mutex를 기다리고(경합 시간의 56%가 monitor agent의 mutex), 연결마다 수신 큐가 쌓인다. envoy는 `send()`가 실패하면 연결을 새로 열므로 연결이 16개로 는다.
  - Hubble을 끄면 agent는 제때 읽는다(수신 큐 거의 0, monitor agent 경합 1%). 그래도 처리량은 같은 곳에서 멈춘다.
- **결론:** 한계는 cilium-envoy가 모든 worker의 로그를 mutex 하나(`fd_mutex_`) 아래에서 보내는 곳이다. agent는 Hubble을 켜면 따로 늦어지지만(monitor agent의 mutex) 한계를 정하지는 않는다. Hubble을 끈 측정에서 agent는 따라오는데 envoy worker는 lock에서 잠들었다(CPU를 놓은 곳의 24%). cilium-envoy는 symbol이 없는 binary라 그 lock이 `fd_mutex_`라는 것은 코드에서 확인한 구조와 "access log를 켤 때만 생기는 futex 대기"로 판단했다. lock을 기다리는 thread는 CPU를 쓰지 않고 잠들기 때문에, host core가 남는데도 처리량이 늘지 않는다.
- cilium-envoy와 cilium-agent는 노드마다 하나라 replica로 늘릴 수 없다. 그래서 이 곡선은 host를 다 쓰지 않은 채로 둔다. 정책 비용(250–1,000 req/s)에는 영향이 없다.

### 3.4 대안이 줄인 것 (Fig. D, 500 req/s, proxy container CPU)

| core | Istio sidecar | Linkerd | Istio ambient | Cilium |
|---|---|---|---|---|
| user / kernel | 1.10 / 0.27 | 0.67 / 0.28 | 0.73 / 0.48 (ztunnel 0.17 / 0.32, waypoint 0.56 / 0.15) | 0.44 / 0.13 |
| 합계 (Istio sidecar 대비) | 1.37 | 0.95 (−31%) | 1.21 (−12%) | 0.56 (−59%) |

- Linkerd는 같은 sidecar 구조에서 proxy가 가벼워 31% 적다.
- ambient는 L7 처리를 waypoint 한 번으로 줄였지만, ztunnel이 L4를 두 번 지나는 kernel 시간(0.32 core)이 커서 12%만 적다.
- Cilium은 L7 proxy를 한 번만 지나서 59% 적다.

### 3.5 proxy CPU가 쓰이는 곳 (perf, 500 req/s)

| 구성 | networking + kernel | L7 parsing | runtime | policy | telemetry | mTLS |
|---|---|---|---|---|---|---|
| Istio sidecar L7 | 21% | 32% | 22% | 10% | 9% | 5% |
| Linkerd L7 | 33% | 27% | 23% | 5% | 10% | 3% |
| Istio ambient L7 (waypoint + ztunnel) | 41% | 20% | 23% | 6% | 5% | 5% |
| Linkerd L4 | 70% | – | 18% | 1% | 3% | 8% |
| Istio ambient L4 (ztunnel) | 68% | 6% | 21% | – | – | 5% |

항목은 `measurement/policy-split`의 proxy 항목과 같은 이름이고 같은 `classify.py` 규칙으로 나눴다: networking + kernel은 proxy의 kernel 시간(그 그림의 Mesh networking + kernel), L7 parsing은 HTTP/2·HTTP codec과 stream 처리(L7 protocol parsing), runtime은 event loop(tokio, libevent)와 어느 규칙에도 맞지 않은 나머지(Proxy runtime), policy는 routing, 부하 분산, retry·timeout, rate limit, 인가(Policy enforcement), telemetry는 metrics, tracing, access log다. 표의 L7은 L7 경로만, L4는 L4 경로만 켠 구성이다.

L7 proxy CPU의 75–84%가 networking + kernel, L7 parsing, runtime이다. 표 전체(정책 모두, regex 50개, Istio sidecar L4 포함)는 `raw/perf_split.csv`에, 샘플을 항목으로 나눈 기준(`overhead/classify.py`의 규칙)은 `raw/CLASSIFICATION.md`에 있다.

### 3.6 저부하 지연 (p50, ms)

| 구성 | 요청 하나씩 | 100 req/s | 250 req/s | 500 req/s |
|---|---|---|---|---|
| no sidecar | 1.23 | 1.28 | 1.20 | 1.25 |
| Cilium L4 | 1.29 | 1.47 | 1.35 | 1.31 |
| Linkerd L4 | 1.72 | 1.94 | 1.78 | 1.82 |
| Istio ambient L4 | 1.78 | 2.06 | 1.93 | 1.97 |
| Istio sidecar L4 | 1.84 | 2.23 | 2.03 | 2.03 |
| Cilium L7 | 2.61 | 3.00 | 2.64 | 2.74 |
| Linkerd L7 | 3.08 | 3.67 | 3.37 | 3.44 |
| Istio ambient L7 | 3.22 | 4.66 | 3.71 | 3.85 |
| Istio sidecar L7 | 4.45 | 5.37 | 4.91 | 4.91 |

- "요청 하나씩"은 같은 구성의 모든 측정 평균이다(2–4번).
- mesh가 더하는 지연(L7, 요청 하나씩)은 Cilium +1.4, Linkerd +1.9, ambient +2.0, Istio sidecar +3.2 ms다.
- ambient L7의 100 req/s는 waypoint 1 × 2이고, 500 req/s는 1 × 8이다.

## 4. 간섭과 처리

**다른 프로세스의 CPU:** 측정 내내 jet2와 jet1의 모든 프로세스 CPU를 10초마다 기록했다(`othercpu.py`, 측정에 속하지 않는 것 = 다른 프로세스).

| | 표본 | 평균 | p95 | 최대 | 큰 것 |
|---|---|---|---|---|---|
| jet2 | 2,764 | 0.51 core | 1.98 | 4.63 | kube-apiserver 0.07, containerd(-shim) 0.10, kubelet 0.05, 로그인 세션의 htop 0.05, etcd 0.03 |
| jet1 | 2,769 | 0.11 core | 0.21 | 2.03 | 로그인 세션의 htop 0.02, MongoDB(시스템 서비스) 0.02 |

- 큰 값은 구성마다 앱을 다시 배포하는 동안(Kubernetes control plane, containerd)이고, 측정 구간 밖이다.
- **점마다:** 측정 구간에 jet2의 로그인 세션 + 측정 밖 pod가 0.3 core 이상이거나 jet1의 다른 프로세스가 1.0 core 이상이면 그 점을 바로 다시 잰다(`run_mi.py`, `MI_REDO_CORES`). 점 488개 중 하나를 다시 쟀다(`load/L2all-all` 2,000 req/s, 로그인 세션 0.44 core). 남은 488개 점의 측정 구간에서 다른 프로세스는 jet2 평균 0.11 core, 최대 0.21 core이고, jet1은 최대 0.11 core다.
- wrk2가 연결을 못 연 점 하나를 다시 쟀다(`load/amb-wp-2x4/A2all-all` 1,000 req/s).
- 다시 잰 점의 첫 측정은 `r<rate>.busy1`, `r<rate>.connfail1`로 남아 있다.

**조건 유지:** 측정 단계마다 SMT off와 jet2 C6 끔을 확인한 뒤 시작했다. 두 대의 설정은 단계마다 `chain.log`에 있고, 체인이 끝날 때마다 두 대의 설정을 되돌렸다.

## 5. 파일

- **`../fig/`:** 그림 다섯 장(png, pdf)과 `README.md`다. `measurement/ob/fig`와 같은 그림이다. 그림 안에는 설명 글이 없고, 그림마다 말하는 것, 원소마다 있는 이유, 일부러 뺀 것은 `fig/README.md`에 있다.
- **`../raw/`:** 점마다 잰 값(`points.csv`, container마다의 CPU는 `cpu.csv`), 그것으로 계산한 그림의 입력 CSV, 그림마다 그린 값(`fig_<그림>.csv`, 그림을 그릴 때 `plot_figs.py`가 쓴다), 실험 조건(`conditions.csv`)이다. 값은 반올림하지 않았다. 파일마다 왜 있는지, 열의 뜻, 그림 C가 그리는 점의 규칙은 `raw/README.md`에, `perf_split.csv`(3.5절)의 분류 기준은 `raw/CLASSIFICATION.md`에 있다.
- **`../scripts/`:** 측정과 계산에 쓴 스크립트의 사본이다. 실행 순서와 결과 폴더는 `scripts/README.md`에 있다.
- **그림 다시 그리기:** `python3 measurement/plot_figs.py measurement/dsb-patch/raw measurement/dsb-patch/fig` (matplotlib 필요)
- **원본과 계산:**
  - 원본은 `mesh-bench/results/dsb-choibar-l30-20261113-noc6`(하위 폴더는 `raw/README.md`의 `src` 표)다.
  - 정책 비용은 `dsb-choibar-l30-20261113-noc6/ana/policy_cost.py`, perf 표는 `dsb-choibar-l30-20261113-noc6/perf/ana/perf_split.py`다.
  - 배치 고르기는 `mesh-bench/results/dsb-choibar-layout2-20261112-noc6`, `dsb-choibar-layout3/4/5-20261113-noc6`이다.
- **측정 코드:** `mesh-bench/dsb-choibar/`
  - `chain-dsb.sh`: 단계 실행. 부하 곡선 자동 멈춤은 `overhead/run_mi.py`의 `MI_STOP_P50_MS`·`MI_STOP_P99_MS`다.
  - `run_dsb.py`: OB 하네스에 fork의 hotelReservation을 끼우는 부분(배포, 확인, 파일 수 올리기).
  - `mk.py`: fork의 helm chart를 렌더링하고 위 표의 변경과 정책을 붙인다. 배치는 `HR_LAYOUT`이다.
  - `patch_hotel.py`, `build.sh`: B3 tracing과 gRPC authority 패치, 빌드.
  - wrk2: `overhead/run.py`의 `LOADGEN=wrk2 WRK2_ALL=1`이 jet1의 `~/wrk2bin`(wrk2와 fork의 공식 스크립트)을 6개 띄운다.
