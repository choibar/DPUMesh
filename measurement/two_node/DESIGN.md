# 두 노드 baseline 측정: 설계

노드 하나 측정(`measurement/ob`, `measurement/dsb-patch`)의 두 앱을 jet1과 jet2 두 서버에 나눠 놓고, 같은 방식으로 mesh가 host에 더하는 CPU와 지연을 잰다. 결과는 DPUMesh 두 노드 실험의 baseline이다. 결과와 그림은 앱마다 `two_node/ob/`, `two_node/dsb-patch/`(raw, fig, report, scripts)에 둔다.

**용어:**
- **no sidecar:** mesh를 쓰지 않는 구성(그림 No sidecar, 구성 키 `N0-nosidecar`).
- **L7 경로만:** mesh의 L7 proxy 경로만 켠 구성(그림 L7 proxy path only, 짧게 L7).
- **정책 모두:** 그 mesh가 지원하는 정책(인가, header 조작, rate limit, access log, metrics, tracing 등)을 모두 켠 구성(그림 Every supported policy, 짧게 All).
- **frontend 서버(jet1), backend 서버(jet2):** frontend pod를 둔 서버와 나머지 pod를 둔 서버.
- **L7 경로가 더하는 CPU:** L7 경로만 구성의 host CPU − no sidecar의 host CPU(같은 부하).
- **drop, 실패:** drop은 부하 생성기가 정해진 때 보내지 못한 요청(k6 dropped iterations; wrk2는 연결을 유지해서 drop이 없다), 실패는 응답이 오류인 요청.
- **최대 처리량:** drop·실패가 없고 p99가 1 s 아래인 가장 높은 부하. DSB는 실패가 wrk2 소켓 오류(connect·read·write)뿐인 부하도 넣는다(그런 부하에서 실패 비율은 가장 많아야 7.86 × 10⁻⁵ = 0.008%; 그런 부하는 빈 원으로 그린다, `dsb-patch/report/REPORT.md` 용어).

## 1. 왜 재나

- 노드 하나 측정에서는 모든 호출이 노드 하나 안에서 끝난다.
- Istio ambient(ztunnel, waypoint)와 Cilium(cilium-envoy)은 proxy를 노드 단위로 공유한다. 그래서 pod와 proxy가 어느 노드에 있느냐에 따라 호출 하나가 지나는 proxy와 노드가 달라진다.
- 두 노드에서는 호출이 노드를 넘고, mesh가 더하는 CPU가 노드마다 다르게 떨어진다. 이것을 노드 하나 측정과 같은 그림으로 잰다.

## 2. 배치

| 서버 | 하는 일 |
|---|---|
| frontend 서버(jet1) | frontend pod 전부, 그 노드의 mesh data plane(sidecar, ztunnel, waypoint 일부, cilium agent·envoy), mesh control plane(Linkerd, istiod, cilium-operator, OpenTelemetry collector: 노드 하나 측정 때와 같은 자리) |
| backend 서버(jet2) | frontend를 뺀 모든 앱 pod, 그 노드의 mesh data plane, Kubernetes control plane |
| rapids4 (부하 생성) | k6(OB), wrk2(DSB). core clock 2.2 GHz 고정, turbo off. CPU는 core마다 thread 하나라 SMT가 없다. jet1과 1 Gbit/s로 연결 |

- **pod의 노드는 고정이다.** OB는 pod마다 `nodeSelector`(`mk2n.py split`), DSB는 frontend Deployment에만 jet1 `nodeSelector`(`dsb-choibar/mk.py HR_NODES`)를 건다. scheduler가 정하는 것은 없다.
- **부하 경로:** rapids4 → jet1(kube-proxy가 frontend Service의 ClusterIP를 frontend pod로 넘김) → jet1의 frontend → jet2의 backend(flannel host-gw, BlueField PF0 200 Gbit/s).
- **노드 하나 측정과 다른 점:** 부하 생성기가 jet1이 아니라 rapids4에 있다. jet1이 측정 대상이 되었기 때문이다. 노드 하나 배치(모든 pod를 jet2에)로 rapids4에서 다시 재서 차이를 확인했다(5절).

## 3. 그대로 두는 것

| 항목 | 값 |
|---|---|
| 앱 | OB: v0.10.7, 노드 하나 측정과 같은 바이너리(Go 서비스 `.build-cw`), CPU request 100m, recommendation `MAX_WORKERS` 40. DSB: choibar fork 0c51ca2와 그 chart·이미지, `measurement/dsb-patch`의 모든 변경(CPU request, 파일 수, memcached) |
| mesh | Linkerd edge-26.8.4(worker 1, DSB는 proxy CPU request 100m), Istio 1.31.1(sidecar concurrency 1; ambient ztunnel worker 8, 노드마다), Cilium 1.20.4(cilium-envoy worker 16, 노드마다, L7 경로만 구성은 access log 끔, DSB는 CPU request 4 core) |
| CPU 조건 | jet1·jet2 모두 core 2.3 GHz 고정, turbo off, uncore 고정, SMT off, C6·C6P 끔 |
| 부하 | OB: k6 open loop, locustfile 비율, 한 점 2 s + 13 s. DSB: DSB의 wrk2와 `mixed-workload_type_1.lua`(수정 없음), 6개 프로세스, 연결 max(64, 부하 × 0.5), `-D exp`, latency1도 wrk2 |
| 점 | 구성마다 새로 배포. 정책이 걸렸는지 읽어서 확인. host CPU = 노드마다 `/proc/stat` busy − `user.slice`, 두 노드 합 |
| 부하 곡선 | 1,000 req/s부터 OB 250, DSB 500 간격. p50 500 ms와 p99 1 s에 둘 다 닿거나 5% 넘게 실패하면 끝낸다(DSB는 p99 1 s에서 부하의 90% 미만을 처리해도 끝낸다) |
| 다른 사용 | 점의 CPU 구간에 로그인 세션과 다른 사용자 pod가 어느 노드에서든 0.3 core 이상이면 그 점을 다시 잰다 |

## 4. 두 노드라서 정하는 것

**pod 수.** 노드 하나에서 최적이던 배치가 두 노드에서도 최적이라는 보장이 없다. `measurement/dsb-patch`의 규칙으로 다시 찾는다.
- 모든 mesh가 같은 배치를 쓴다.
- no sidecar와 mesh마다 L7 경로만 구성을 1,000 req/s 간격으로 곡선 끝까지 잰다. 서비스마다 pod당 CPU, 가장 바쁜 thread, CPU 대기 시간도 기록한다.
- 곡선 끝보다 먼저 0.8 core에 닿은 앱·sidecar thread가 있으면 그 서비스의 replica를 늘린다. 모든 mesh의 곡선이 먼저 차는 노드가 다 찬 상태(idle 0.3 core 근처)에서 끝나거나 막힌 앱·sidecar thread가 없으면 멈춘다. 같은 부하의 host CPU와 최대 처리량도 함께 본다.
- 노드마다 하나인 proxy(ambient waypoint, cilium-envoy)의 thread가 막히면 pod 수가 아니라 그 proxy의 설정으로 푼다(아래).
- 이 배치에서는 jet2가 먼저 찬다. frontend만 있는 jet1은 곡선 끝에서도 core가 남는다. 이 남는 core는 막힘으로 세지 않는다.
- 결과: OB 32 pod(frontend 10, catalog 4, currency 3, recommendation 8), DSB 35 pod(frontend 10, search 4, profile 3, reservation 2, rate 2, 나머지 1개씩).

**ambient waypoint의 크기와 위치.** waypoint는 Deployment라 어느 노드에 둘지 정해야 한다. 노드 하나 측정처럼 부하마다 thread가 0.8 core 아래인 가장 싼 설정을 쓰고, 한 부하는 그 아래 부하보다 작은 설정으로 돌아가지 않는다. 1-replica waypoint의 위치는 본 측정의 0단계에서 정한다: 1 × 2(100, 250 req/s)와 1 × 8(250, 500 req/s)을 jet2와 jet1에 두고 재서, 네 점의 host 합이 낮은 쪽을 쓴다.

| 부하 | 설정 | 위치 | 이유 |
|---|---|---|---|
| 250 req/s 이하 | 1 × 2 | 0단계: OB jet1, DSB jet2 | OB는 jet1이 host 0.1 core, p50 0.2–0.4 ms 낮음. DSB는 두 위치의 host 합이 0.01 core 차이(jet2 7.25, jet1 7.26) |
| 500 req/s | 1 × 8 | 위와 같음 | OB는 jet1이 host 0.5 core, p50 0.6 ms 낮음 |
| 1,000 req/s | 2 × 4 | 노드마다 1개 | thread 0.70 core(OB). jet2에만 두면 host가 0.3 core 많음 |
| 1,000 req/s 초과 | 부하마다 thread가 0.8 core 아래인 가장 싼 것. OB: 1,250–3,500 req/s 4 × 4, 3,750부터 6 × 4. DSB: 1,500–5,500 req/s 4 × 4, 6,000–8,500 req/s 8 × 4, 9,000부터 12 × 4 | 노드마다 반씩 | 2 × 4는 OB 2,000 req/s부터 worker 8개가 모두 0.8–0.99 core. 4 × 4를 jet1에만 두면 jet1이 먼저 참(waypoint만 7.6 core). 반반이면 다른 mesh처럼 jet2가 차서 끝남. 더 큰 설정으로 넘어가는 부하는 worker 하나가 0.8 core를 넘은 부하(OB 정책 모두 3,750; DSB 6,000, 9,000) |

- 앱의 client pod가 서비스마다 연결을 몇 개만 오래 열고(DSB: 서비스마다 하나), worker는 연결 단위로 일을 받는다. 무거운 연결이 어느 worker에 몰리느냐가 배포마다 달라서, 큰 설정으로 넘어가는 부하는 여러 배포(곡선, 무릎 반복) 중 하나에서 정해진다.

**Cilium의 cilium-envoy worker 수.** Cilium의 L7 처리는 받는 쪽 노드의 cilium-envoy가 하고, 연결 하나는 끝까지 한 worker가 맡는다. DSB에서 16 worker(기본값)는 7번 배포 중 4번 worker 하나가 jet2가 다 차기 전에 0.82–0.93 core에 닿았다. 32 worker로 재면(d5, 세 배포) 처리량은 그대로이고 host CPU가 2% 늘었다(DSB 보고서 2.3). 그래서 두 앱 모두 노드 하나 측정과 같은 16 worker를 쓴다.

## 5. 확인한 것 (측정 전)

- **빌드:** 두 서버의 앱 트리(`opt`, `microservices-demo/src`, `dpumesh/.build`)와 Go 서비스, 그 서비스가 링크하는 `libdpumesh.so.6`이 같다(`prep2n.sh check`). 이 라이브러리는 `DPUMESH_ENABLE=0`이라 쓰이지 않지만, 바이너리가 실행할 때 필요로 한다. 이미지(Istio distroless, DSB hotel-reservation)는 jet2의 것을 jet1에 넣어 digest가 같다.
- **부하 생성기:** rapids4의 k6와 스크립트는 노드 하나 측정 때의 것과 md5가 같다. wrk2는 jet1의 wrk2와 같은 소스로 rapids4에서 빌드했다(jet1 바이너리는 glibc 2.38이 필요해 rapids4에서 돌지 않는다).
- **경로 확인(노드 하나 배치, no sidecar, 500 req/s):** OB jet2 host 4.42 core(노드 하나 측정 4.25), p50 4.3 ms(3.83). DSB host 1.62 core(1.60), p50 1.55 ms(1.25). 지연 +0.3–0.4 ms는 rapids4 → jet1 구간(왕복 0.34 ms)이다.
- **링크:** OB 응답은 요청당 약 6.8 KB다. 1 Gbit/s를 다 쓰려면 약 18,000 req/s가 필요해서 이 측정의 부하(최대 약 9,000 req/s)에서는 링크가 먼저 차지 않는다. DSB는 가장 높은 부하(약 39,000 req/s)에서도 146 Mbit/s다. 점마다 rapids4의 수신 Mbit/s를 기록한다.
- **rapids4 설정:** wrk2는 열린 파일 수 524,288로 시작한다(1,024에서는 프로세스마다 연결 약 1,020개에서 막혔다). `tcp_tw_reuse`는 측정 동안 1이다(기본값 2에서는 no sidecar가 20,000 req/s 부근에서 막혔다).

## 6. 무엇을 재나

노드 하나 측정과 같은 단계에서 정책별 비용(Fig. B)과 perf를 뺐다. Fig. A의 구성을 하는 일별(networking + kernel, L7 파싱, policy, mTLS, RPC, 앱과 kernel)로 서버마다 나눈 것은 `policy-split/`에 있다(500, 1,000, 2,000 req/s, 두 서버 perf).

| 단계 | 구성 | 부하 |
|---|---|---|
| 1 | no sidecar, mesh마다 L4·L7 경로만·정책 모두 (13개) | 요청 하나씩, 100, 250, 500, 1,000 req/s |
| 2 | no sidecar, mesh마다 L7 경로만·정책 모두 (9개) | 1,000 req/s부터 곡선 끝까지 |
| 3 | 2단계의 곡선 9개 | 무릎(p99 약 200 ms부터 1 s를 넘을 때까지)을 새 배포로 두 번 더. 낮은 부하로 먼저 데움 |

- DSB 0단계: 1-replica waypoint의 위치(4절).
- DSB 3단계: 배포마다 무릎이 다르므로(최대 3,000 req/s), 곡선의 마지막 부하보다 2,000 req/s 위까지 올라가고 곡선 끝 규칙으로 멈춘다. Linkerd는 500 간격으로 데운다(2,000 간격으로 건너뛰면 Linkerd 구성에서 앱 서비스가 종료·재시작했다).
- 곡선이 무릎에 닿기 전에 끝났거나(서비스 재시작) waypoint 규칙이 고른 설정이 없는 부하가 있으면, 그 곡선을 새 배포로 세 번 이어 잰다(`load-ext`). 앱 container가 재시작한 점은 그림에 쓰지 않는다.

## 7. 그림

| 그림 | 질문 | 노드 하나 그림과 다른 점 |
|---|---|---|
| Fig. A `fig_policy_all` | 500 req/s에서 L7 경로만과 정책 모두가 두 서버에 더하는 CPU | host = 두 서버 합 |
| Fig. C `fig_load` | 부하를 올리면 어디까지 받고 지연이 어떻게 되나 | host 패널을 서버마다 둘로 나눔: 곡선이 끝나는 이유(어느 서버가 찼나)를 보이려고 |
| `fig_added` | mesh가 no sidecar보다 더 쓰는 비율이 부하마다 어떻게 변하나 | 속 빈 점 = drop·실패가 있는 부하(다른 그림과 같은 뜻). 어느 서버든 15 core 이상인 부하는 `raw/host_added_over_no_sidecar.csv`의 `a_node_15_cores_or_more` 열에만 있고 그리지 않는다 |
| Fig. D `fig_alternatives` | 500 req/s에서 proxy CPU를 종류별로(user/kernel) | 두 서버의 proxy 합 |
| Fig. E `fig_nodes` | L7 경로가 더하는 CPU가 어느 서버에 떨어지나 | 새 그림. 두 노드 측정의 질문(1절)을 직접 보인다 |

## 8. 스크립트 (`microservices-demo/mesh-bench/overhead/`)

| 파일 | 하는 일 |
|---|---|
| `run_2n.sh` | 두 서버와 rapids4의 설정, 빌드·이미지 확인, 단계 실행, 끝나면 모두 되돌림 |
| `run_2n.py` | 배포(배치 확인), 점마다 세 기계의 CPU 기록, 바쁜 점 다시 재기, 곡선 멈춤 |
| `nodesnap.py` | 한 기계의 CPU 기록(노드마다, rapids4) |
| `mk2n.py`, `dsb-choibar/mk.py` (`HR_NODES`) | pod의 노드 |
| `mesh2n.sh`, `node2n.sh`, `lg2n.sh` | 두 서버의 mesh 설치·복원, 노드 설정, rapids4 설정 |
| `run_2n-plans/` | 사전 측정, 배치 후보, 본 측정, 무릎 반복(`knee2n_plan.py`가 만든다), 곡선 잇기(`dsbp-lext.sh`, `dsbp-aext.sh`), Cilium worker 비교(`dsbp-ciltest.sh`) |
| `knee2n.py`, `layout2n.py` | 곡선 끝과 서비스별 표 |
| `export_2n.py`, `measurement/plot_figs_2n.py` | raw CSV(측정값과 그림의 입력), 그림과 그림마다 그린 값(`raw/fig_<그림>.csv`) |
