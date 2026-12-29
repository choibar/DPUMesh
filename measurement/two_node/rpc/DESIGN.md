# 두 노드 client–server 측정: 설계

client pod는 jet1, server pod는 jet2에 둔다. 그래서 호출 하나가 노드를 한 번 넘는다. 이 배치에서 mesh 구조마다 두 서버의 CPU를 잰다. 앱은 Istio의 공식 성능 benchmark에 쓰는 client·server pod 두 종류(Fortio)다. CPU 조건, mesh 버전과 설정, host CPU 정의, 다시 재는 규칙은 `measurement/ob`, `measurement/two_node`와 같다. 결과와 그림은 이 폴더(`two_node/rpc/`)의 raw, fig, report, scripts에 둔다.

## 1. 무엇을 답하나

- mesh 구조마다, 같은 호출 수를 처리할 때 client pod 서버(jet1)와 server pod 서버(jet2)가 CPU를 얼마나 더 쓰나.
- 그 CPU는 어느 부분에 떨어지나: 앱, proxy, 노드 agent와 관리 프로세스, 그 밖(커널).
- 메시지가 작을 때, 중간일 때, 클 때 그 답이 어떻게 달라지나.

## 2. 앱: Istio의 공식 benchmark (Fortio)

- **무엇:** `istio/tools`의 `perf/benchmark`다. Istio가 성능 수치(istio.io "Performance and Scalability")를 낼 때 쓰는 구성이다.
  - pod 두 종류를 띄운다: `fortioclient`와 `fortioserver`(manifest `templates/fortio.yaml`).
  - client pod 안에서 `fortio load`를 돌린다. 명령은 `runner/runner.py`가 만든다.
  - 두 pod는 서로 다른 노드에 놓이게 되어 있다(`podAntiAffinity`, `topologyKey: kubernetes.io/hostname`).
  - Fortio는 Istio의 부하 도구로 시작해 2018년에 독립한 프로젝트다(`fortio/fortio`).
- **RPC:** `runner.py`의 gRPC 모드를 쓴다(`--protocol_mode grpc`). 이 모드는 `fortio load -grpc -ping -payload-size <크기>`를 실행한다.
  - server는 받은 메시지를 payload까지 그대로 돌려준다(`fgrpc/pingsrv.go`의 `out := *in`). 그래서 응답 크기는 요청 크기와 같다.
- **고정 부하:** `-qps`는 모든 연결을 합친 초당 호출 수다.
  - 연결 하나는 한 번에 호출 하나만 보낸다. 다음 호출은 시작 시각부터 정해진 일정에 맞춰 보낸다.
  - 늦어지면 기다리지 않고 바로 보내서 따라잡는다(`-nocatchup=False`, runner.py 기본값).
  - 연결마다 시작 시각을 1/q × (연결 번호/c)만큼 밀어(`-uniform=True`, q = 연결 하나의 부하, c = 연결 수), 한 pod의 호출이 1/(pod 부하) 간격으로 고르게 나간다. 공식 flag(`-uniform=False`)로는 한 pod의 모든 연결이 같은 순간에 보낸다(5절).
  - 지연은 실제로 보낸 시각부터 잰다. 그래서 연결이 충분해야 일정이 지켜진다(5절). 점마다 결과의 `ActualQPS`가 보낸 부하(offered load)를 따라갔는지 확인한다.
- **gRPC 공식 benchmark를 쓰지 않는 이유:** gRPC 프로젝트의 benchmark(qps worker와 C++ driver)에도 고정 부하가 있다(Poisson). 하지만 아래 이유로 이 측정의 공식 도구로는 Istio 구성이 맞다.
  - C++ driver를 따로 빌드해야 한다.
  - 실패한 호출을 세지 않는다.
  - mesh 측정용 구성이 아니다.
  - 따로 도는 Go client(`benchmark/client`)는 부하를 고정할 수 없고, localhost에만 붙는다.

## 3. 배치

| 서버 | 하는 일 |
|---|---|
| client pod 서버(jet1) | `fortioclient` pod 전부(부하를 만든다), 이 노드의 mesh data plane(client 쪽 sidecar, ztunnel, waypoint 일부, cilium agent·envoy), mesh control plane(Linkerd, istiod, cilium-operator, OpenTelemetry collector: 지금까지와 같은 자리) |
| server pod 서버(jet2) | `fortioserver` pod 전부, 이 노드의 mesh data plane, Kubernetes control plane |

- **부하 생성기를 따로 두지 않는다.** client pod가 곧 부하 생성기이고, rapids4는 쓰지 않는다.
  - 그래서 client의 CPU는 jet1 host에 들어간다.
  - 이 몫은 모든 구성에 같이 있어서, mesh가 더한 몫(구성 − no sidecar)을 볼 때는 빠진다.
- **노드 고정:** 공식 manifest의 `podAntiAffinity`에 더해, client는 jet1, server는 jet2로 `nodeSelector`를 건다.
- **경로:** jet1의 client → flannel host-gw(BlueField PF0, 200 Gbit/s) → jet2의 server.

**mesh 구조마다 호출이 지나는 길** (응답은 같은 길을 거꾸로 돈다)

| 구성 | 길 | proxy가 일하는 서버 |
|---|---|---|
| no sidecar | client → server (TCP) | 없음 |
| Linkerd, Istio sidecar | client → client 쪽 sidecar → mTLS → server 쪽 sidecar → server | jet1, jet2 |
| Istio ambient | client → ztunnel(jet1) → waypoint → ztunnel(jet2) → server | ztunnel은 두 서버, waypoint는 놓인 서버 |
| Cilium | client → cilium-envoy(jet2) → server | jet2만 (L7 정책이 server 쪽 ingress에 걸린다) |

## 4. 그대로 두는 것

| 항목 | 값 |
|---|---|
| CPU 조건 | jet1·jet2: core 2.3 GHz 고정(performance, turbo off), uncore 2.2 / 2.5 GHz 고정, SMT off, C6·C6P 끔(C1·C1E 켬), THP madvise, irqbalance 끔. 단계마다 두 서버의 설정을 읽어 기록 |
| Kubernetes | 1.34.11, flannel host-gw. Cilium 구성에서는 두 서버 모두 Cilium을 flannel 뒤에 이어 붙임 |
| mesh | Linkerd edge-26.8.4(proxy worker 1), Istio 1.31.1(sidecar concurrency 1; ambient ztunnel worker 8, 서버마다), Cilium 1.20.4(cilium-envoy worker 16, 서버마다; L7 경로만 구성은 access log 끔). Linkerd, Istio sidecar, ambient는 mTLS 켬. 설치와 되돌리기는 지금까지의 스크립트로 한다 |
| 구성 (9개) | no sidecar(mesh를 쓰지 않는 구성, 기준). mesh마다 L7 경로만(`L2-l7`, `I2-l7`, `A2-l7`, `C2-l7`: L7 proxy 경로만 켠 구성)과 정책 모두(`L2all-all`, `I2all-all`, `A2all-all`, `C2all-all`: 그 mesh가 지원하는 정책을 모두 켠 구성) |
| 정책 | `overhead/mk.py`의 정책 단계를 그대로 쓰고, 대상만 `fortioserver` Service의 gRPC port(8079, 공식 이름 `grpc-ping`)와 ping 메서드 path(`/fgrpc.PingServer/Ping`, `fgrpc/ping.proto`)로 바꾼다. split 90/10용 canary Service(같은 pod)도 OB처럼 만든다 |
| L7 확인 | 구성마다 정책이 걸렸는지 읽어서 확인한다. 호출이 정말 L7로 처리되는지도 본다(Linkerd는 HTTP/2로 감지, Istio는 gRPC route, waypoint 경유, cilium-envoy 경유) |
| 배포 | 구성마다 새로 배포 |
| 한 점 | 2 s 데우기 + 13 s 측정. CPU는 측정 시작 후 2.5–10 s 구간 |
| host CPU | 서버마다 `/proc/stat` busy − `user.slice`(관리 프로세스 포함). host = 두 서버 합 |
| 다시 재기 | 어느 서버든 CPU 구간에 로그인 세션과 다른 사용자 pod가 합쳐 0.3 core 이상이면 다시 잰다. 앱 container가 재시작한 점은 그림에서 뺀다 |
| proxy 설정 | 부하마다 가장 바쁜 proxy thread가 0.8 core 아래. waypoint는 그 조건을 지키는 가장 싼 설정을 쓰고, 한 부하가 그 아래 부하보다 작은 설정으로 돌아가지 않는다 |

## 5. 공식 구성과 다른 점

| 항목 | 공식 (`istio/tools` `perf/benchmark`) | 이 측정 | 이유 |
|---|---|---|---|
| 프로토콜 | 기본 HTTP(공개 수치는 HTTP/1.1) | gRPC 모드(`-grpc -ping`) | RPC를 잰다 |
| 메시지 | 1 KB | 64 B, 1 KiB, 16 KiB | 작은 것·중간·큰 것. 6절 |
| 부하 | 1,000 qps(공개 수치 500–1,500) | 1,000, 2,500, 5,000, 10,000 calls/s | 6절 |
| client pod | 1개 | 4개 | 6절 |
| 연결 | 16(공개 수치 4) | client pod마다 32, 합 128 | 6절 |
| server pod | 1개 | 1개. 가장 바쁜 proxy thread가 0.8 core를 넘으면 늘린다 | 4절 proxy 설정 |
| 한 점의 길이 | 240 s(최소 92 s). CPU는 앞 62 s, 뒤 30 s를 빼고 최대 180 s | 2 s + 13 s, CPU 2.5–10 s | `measurement/`와 같은 길이 |
| CPU를 재는 것 | Prometheus(cAdvisor)로 `istio-proxy` container만 | 서버마다 `/proc/stat`, container마다 cgroup | `measurement/`와 같은 정의. 노드 공용 proxy와 커널도 센다 |
| CPU request | 앱 container 1500m, Istio proxy 1000m, limit 없음 | 앱 container마다 100m, Istio proxy 100m(Istio 기본값), Linkerd proxy는 기본값(request 없음), limit 없음. memory request는 공식 그대로 | `measurement/`와 같다 |
| Istio proxy 설정 | concurrency를 정하지 않음 | concurrency 1 | `measurement/`와 같다 |
| 이미지 | `fortio/fortio:latest_release`(바뀌는 tag) | 한 release로 고정하고 두 서버에서 digest를 맞춘다 | 측정 중에 바뀌지 않게 |
| mesh | Istio sidecar, Linkerd(`linkerd/setup_linkerd.sh`, 기본 stable-2.6.0, `runner.py --mesh=linkerd`) | 4개 mesh 모두 지금까지의 설치. pod에 mesh를 붙이는 방법만 다르다(아래 표) | ambient와 Cilium은 공식 구성에 없다. Fortio pod는 mesh와 무관해서 그대로 쓴다 |
| Istio 전용 객체 | `fortio.yaml`: `fortioserver`·`fortioclient`의 VirtualService(ingress gateway에만 묶임)와 Gateway. `mtls.yaml`: PeerAuthentication PERMISSIVE(기본값과 같다), port 8080·8077에만 TLS를 정한 `fortioserver` DestinationRule | 모든 구성에서 뺀다 | 모두 gRPC port 8079의 pod 사이 호출에 쓰이지 않는다. DestinationRule은 정책 모두 구성의 circuit breaking DestinationRule(같은 host)과 겹친다 |
| client sidecar가 잡는 범위 | `setup_test.sh`: `includeOutboundIPRanges` = kube-dns Service IP의 /16(10.96.0.0/16) | 클러스터의 Service 범위 10.96.0.0/12 | ClusterIP가 10.96.0.0/12 어디에나 잡힌다(첫 배포에서 10.105.203.55). /16이면 Istio client sidecar가 호출을 건너뛸 수 있다. `excludeOutboundIPRanges`(pod 범위 /16)는 공식 그대로 |
| Linkerd 주입 | `linkerd.io/inject: enabled`(webhook) | 같은 annotation을 두고 `linkerd inject --manual`로 넣는다 | 지금까지의 측정(`mk.py`)과 같은 방법. 정책 모두 구성은 proxy env(tracing, access log)를 더한다 |
| 결과 받기 | `-a`(client의 data 폴더에 JSON) | `-json -`(JSON을 stdout으로) | 측정에는 차이가 없다 |
| no sidecar 기준 | `--baseline`: 같은 pod의 `uncaptured` container port(gRPC 8076)로 바로 보낸다 | mesh 없이 새로 배포한 구성(no sidecar) | 노드 전체 CPU를 비교하므로 node agent와 노드 공용 proxy가 없는 상태가 기준이어야 한다 |
| 실행 | `runner.py`가 client pod 하나에서 `fortio load` | client pod 4개에서 동시에, 부하를 4로 나눠 실행. 아래 두 줄 말고는 같은 flag(`-jitter=False -nocatchup=False -keepalive=True`) | client pod 4개 |
| 호출이 나가는 방식 | `-uniform=False`: 모든 연결이 같은 시작 시각과 목표 시각을 써서, 한 pod의 연결 32개가 같은 순간에 함께 보낸다(10,000 calls/s에서 12.8 ms마다, 1,000에서 128 ms마다 32개) | `-uniform=True`: 연결마다 시작을 밀어 호출이 고르게 나간다 | 한꺼번에 몰리는 묶음은 부하 도구가 만든 모양이지 mesh의 성질이 아니다 |
| 지연 histogram | `-r 0.000001`(1 µs 단위). 칸 경계가 0.9, 1, 2, 3 ms…라 1–2 ms가 칸 하나이고 p50·p99는 칸 안에서 선형 보간 | `-r 0.00001`(10 µs 단위). 칸 폭 0.6–1 ms 100 µs, 1.2–2 ms 200 µs, 2.5–5 ms 500 µs | 이 측정의 지연 범위(0.3–5 ms)를 구분한다. 최소·최대·평균은 어느 쪽이든 정확 |
| 지연 집계 | client 하나의 결과 | client pod마다 낸 histogram을 합쳐 p50, p99 | |

manifest의 다른 부분(pod 구성, port, annotation, container `captured`·`uncaptured`·`shell`)은 그대로 둔다. 공식 runner의 CPU 수집(Prometheus로 `istio-proxy`만; Linkerd는 README에 "not yet implemented")은 쓰지 않으므로 mesh마다 다를 것이 없다.

**mesh를 pod에 붙이는 방법** (Fortio pod와 명령은 모든 구성에서 같다)

| 구성 | client·server pod | L7 정책이 걸리는 곳 |
|---|---|---|
| no sidecar | 공식 기본값 그대로: `sidecar.istio.io/inject: "false"`, `linkerd.io/inject: disabled` | 없음 |
| Linkerd | 공식 그대로: `linkerd.io/inject: enabled`(공식의 `config.linkerd.io/skip-*-ports: "8077"`도 그대로) | 양쪽 sidecar |
| Istio sidecar | 공식 그대로: `sidecar.istio.io/inject: "true"` | 양쪽 sidecar |
| Istio ambient | inject는 끄고, namespace에 `istio.io/dataplane-mode=ambient`, `fortioserver` Service에 `istio.io/use-waypoint` | waypoint |
| Cilium | annotation 없음(Cilium agent가 노드의 모든 pod를 잡는다) | port 8079에 L7 규칙이 있는 CiliumNetworkPolicy → jet2의 cilium-envoy |

## 6. 크기, 부하, pod와 연결

- **메시지 크기:** 요청과 응답이 같은 크기다.
  - 작은 것 64 B: 11-03–11-05 호출 하나 측정의 크기
  - 중간 1 KiB: Istio 공식 크기
  - 큰 것 16 KiB: HTTP/2의 기본 frame 하나(16,384 B)를 채운다
- **고정 부하:** 1,000, 2,500, 5,000, 10,000 calls/s. 대표 부하(Fig. A)는 5,000 calls/s다.
  - 근거(추정): OB 요청 하나는 내부 gRPC 호출을 약 8번 만든다. 그래서 OB 1단계의 100–1,000 req/s가 대략 1,000–10,000 calls/s다.
  - 이 값은 11-03에 DPU proxy가 센 URL별 호출 수(home 13, product 12, cart 2, setCurrency 0)를 locustfile 비율로 평균한 것이다. POST /cart와 checkout은 그때 세지 않아 몇 번으로 가정했다.
- **호출 하나씩:** client pod 하나, 연결 하나로 호출을 하나씩 보낸다(`-c 1 -qps 0`). 크기마다 잰다.
- **client pod 4개, 연결 128개:**
  - 10,000 calls/s에서 연결 하나는 초당 78번 보낸다. 다음 호출까지 12.8 ms 여유가 있다.
  - 이는 호출 하나의 지연(1 ms 안팎)보다 훨씬 길어서 일정이 밀리지 않는다.
  - 연결이 많으면 노드 공용 proxy(ztunnel 8, cilium-envoy 16, waypoint)의 worker 사이에도 일이 고르게 나뉜다.
  - client pod를 4개로 나누면 client 쪽 sidecar 하나가 맡는 부하가 1/4이 된다.
- **충분한지 확인(0단계):** 가장 무거운 점(10,000 calls/s, 16 KiB, 정책 모두)에서 모든 mesh에 대해 다음을 본다.
  - `ActualQPS`가 보낸 부하의 99% 이상인가
  - client pod와 client 쪽 proxy의 가장 바쁜 thread가 0.8 core 아래인가
  - 모자라면 client pod나 연결을 늘린다.

## 7. 무엇을 재나

| 단계 | 구성 | 부하 | 예상 시간 |
|---|---|---|---|
| 0a. 경로 확인 | no sidecar | 5,000 calls/s, 1 KiB | 10분 |
| 0b. pod·연결 확인 | 정책 모두 4개 | 10,000 calls/s, 16 KiB | 30분 |
| 0c. waypoint 크기·위치 | ambient 2개 | 부하 4개 × 크기 3개 | 30–60분 |
| 1 | 9개 | 크기마다: 호출 하나씩, 1,000, 2,500, 5,000, 10,000 calls/s | 약 1.5 h |

- **0a에서 보는 것:** pod가 정한 노드에 있는지, 연결이 정말 노드를 넘는지(서버 NIC의 호출당 패킷), `ActualQPS`.
- **0c:** 부하와 크기마다 가장 바쁜 waypoint thread가 0.8 core 아래인 가장 싼 설정(replica × worker)을 찾는다. 위치는 replica가 하나면 jet1과 jet2 중 host 합이 낮은 쪽, 여럿이면 서버마다 반씩이다(OB 두 노드의 근거). 반씩이 이 배치에서도 맞는지 한 번 확인한다.
- **1단계 순서:** 구성마다 한 번 배포한다. 그 안에서 크기마다 호출 하나씩을 먼저 재고, 낮은 부하부터 차례로 잰다.
- **시간:** 1단계는 135점 × 약 20 s에 배포와 mesh 설치를 더한 값이다. 0단계까지 합쳐 3–3.5 h다.

## 8. 점마다 기록하는 것

`two_node`의 OB·DSB 측정과 같은 `points.csv`, `cpu.csv` 열에 메시지 크기 열(`size_bytes`)을 더한다. 열의 뜻은 `raw/README.md`에 있다.
- **서버마다:** host, busy, idle, 로그인 세션, 다른 사용자 pod. container마다 core(전체, user, 커널)를 client, server, proxy(종류별), 노드 agent, control plane으로 나눈다.
- **호출:** 보낸 부하, `ActualQPS`, 실패, p50, p99(client pod들의 histogram을 합쳐서).
- **proxy:** 가장 바쁜 thread와 그 위치(pod/thread@서버). waypoint의 크기와 위치.
- **네트워크:** 서버 NIC(PF0)의 호출당 패킷, Mbit/s.

## 9. 그림

| 그림 | 질문 |
|---|---|
| Fig. A | 5,000 calls/s에서 L7 경로만과 정책 모두가 두 서버에 더하는 CPU. 줄은 구성 묶음(L7 경로만 (a)–(c), 정책 모두 (d)–(f)), 칸은 크기, 막대를 서버별로 쌓는다(옅은 jet1 / 진한 jet2) |
| Fig. E | L7 경로가 더한 CPU가 서버마다 어느 부분에 떨어지나: 앱, proxy, 노드 agent·관리, 그 밖. 칸마다 서버 하나와 크기 하나 |
| Fig. L | 부하(1,000–10,000 calls/s)에 따라 mesh가 더하는 CPU가 어떻게 느나. 줄은 구성 묶음(L7 경로만 (a)–(c), 정책 모두 (d)–(f)), 칸은 크기 |

- mesh 색과 막대 모양은 다른 그림(`plot_figs_2n.py`)과 같다. 글자는 영어로 쓰고, 축은 linear로 둔다.
- 그림 안에는 설명 글을 두지 않는다. 원소마다의 뜻과 caption의 바탕은 `fig/README.md`에 둔다.
- 그림을 그리는 script(`measurement/plot_figs_cs2n.py`)가 그림마다 그린 값을 `raw/fig_<그림>.csv`로 쓴다.
- 실패가 있거나 `ActualQPS`가 99%에 못 미친 점은 그림에서 빼고, 뺀 점을 `fig/README.md`와 `raw/README.md`에 적는다.

## 10. 측정 전 확인 (go를 받은 뒤)

- **두 서버의 설정:** core·uncore clock, turbo, C-state, SMT, THP, irqbalance, 열린 파일 수 같은 limit를 읽어 4절과 맞는지 본다.
- **경로:** 두 서버에서 `ip route | grep 10.244`로 flannel route를 확인한다. jet1의 10.200.0.1과 flannel annotation도 본다.
- **이미지:** Fortio 이미지를 한 release로 받아 두 서버의 digest를 맞춘다. `shell` container의 이미지(`cfmanteiga/alpine-bash-curl-jq`)도 받는다. mesh 이미지는 OB 두 노드 때 jet1에 넣었는데, 남아 있는지 본다.
- **manifest:** `istio/tools`를 한 commit으로 고정해 `templates/fortio.yaml`과 `values.yaml`을 받고, 5절의 차이만 바꿔 render한다.
- **다른 사용:** jihoon, youngmin, 같은 rig를 쓰는 다른 세션(`pgrep -fa 'chain|run_'`), 가장 최근 결과 폴더.

**스크립트** (`microservices-demo/mesh-bench/overhead/`, 새로 쓰는 것)

| 파일 | 하는 일 |
|---|---|
| `mk_fortio.py` | 공식 manifest를 5절대로 render(노드, replica, CPU request, inject 설정) |
| `run_cs2n.py` | 구성마다 배포(배치 확인, L7 확인), 모든 client pod에서 `fortio load`를 동시에 시작, 점마다 두 서버의 CPU 기록(`nodesnap.py`), histogram 합치기, 바쁜 점 다시 재기 |
| `mk.py` | 정책 단계의 대상을 인자로 받게 한다(OB의 기본값은 그대로) |
| `export_cs2n.py` | raw CSV(측정값과 그림의 입력) |

## 11. DPUMesh (나중에)

- baseline(no sidecar와 mesh 4개)을 먼저 재고, DPUMesh는 나중에 잰다.
- **지금 코드로는 잴 수 없다.** bench/all에는 노드 사이 DPU↔DPU 경로가 없다. 최종 설계는 `~/DPUmesh`의 RDMA + inline IPsec이다.
- **그때 할 일:**
  - Fortio의 gRPC client와 server에 DPUMesh Go adapter(`dmeshgrpc`)를 붙인다.
  - jet1 DPU는 PF1만 쓰고, PF0과 jihoon의 것은 건드리지 않는다.
  - 두 DPU의 Arm busy와 DPU proxy CPU를 더 기록한다.
