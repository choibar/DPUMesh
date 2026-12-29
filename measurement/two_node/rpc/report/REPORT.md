# 두 노드 client/server: mesh 구조마다 두 서버의 CPU (Fortio gRPC)

Istio의 공식 benchmark pod(Fortio)로 client pod는 jet1, server pod는 jet2에 두고, no sidecar와 Linkerd, Istio sidecar, Istio ambient, Cilium에서 두 서버의 host CPU를 쟀다. 호출은 gRPC 하나(server가 받은 메시지를 그대로 돌려주는 ping)이고, 메시지 크기 세 가지(64 B, 1 KiB, 16 KiB)와 부하 네 가지(1,000–10,000 calls/s), 호출 하나씩을 쟀다. mesh마다 L7 경로만과 정책 모두를 쟀다. 2026-11-17 13:55부터 17:37까지 쟀다. 설계는 `../DESIGN.md`, 데이터는 `../raw`(조건은 `raw/conditions.csv`), 그림은 `../fig`(`measurement/plot_figs_cs2n.py`)에 있고, 그림의 원소마다의 뜻과 caption의 바탕은 `../fig/README.md`에 있다.

**용어** (괄호는 그림의 영어 이름)
- **no sidecar**(No sidecar): mesh를 쓰지 않는 구성이다(구성 키 `N0-nosidecar`). 그림의 "added over no sidecar"는 같은 크기·부하에서 잰 구성의 host CPU − no sidecar의 host CPU다.
- **L7 경로만**(L7 proxy path only, 짧게 L7): mesh의 L7 proxy 경로만 켠 구성이다. "L7 경로가 더하는 CPU"는 이 구성이 no sidecar보다 더 쓰는 CPU다.
- **정책 모두**(Every supported policy, 짧게 All): 그 mesh가 지원하는 정책을 모두 켠 구성이다(1절 표).
- **client pod 서버(jet1), server pod 서버(jet2)**(jet1 (client pods), jet2 (server pods)): `fortioclient` pod를 둔 서버와 `fortioserver` pod를 둔 서버다.
- **보낸 부하**(offered load, calls/s): Fortio에 정한 초당 호출 수(`-qps`의 합)다. `ActualQPS`는 Fortio가 실제로 낸 calls/s다.
- **실패:** 오류로 끝난 호출이다.

## 요약

- **5,000 calls/s에서 mesh가 두 서버에 더하는 CPU**는 0.7–3.7 core다. 같은 부하의 no sidecar는 2.7–4.4 core다(Fig. A).
  - **L7 경로만:** 1 KiB·16 KiB에서는 Cilium(+0.89, +1.06)이 가장 적고, Linkerd(+1.12, +1.30), Istio sidecar(+1.24, +1.70), Istio ambient(+1.58, +3.23) 순이다. 64 B에서는 Linkerd(+0.71)가 Cilium(+0.92)보다 적다(1,000–10,000 calls/s 모두에서, Fig. L (a)).
  - **정책 모두:** Linkerd, Istio sidecar, Cilium이 비슷하다(+1.55–2.19). ambient는 64 B·1 KiB에서 +1.93·+1.94, 16 KiB에서 +3.66이다.
- **어느 서버에 떨어지나:** mesh 구조가 정한다(Fig. A의 옅은 칸 jet1 / 진한 칸 jet2, Fig. E).
  - **Linkerd·Istio sidecar:** 양쪽 서버에 나뉜다.
    - L7 경로만에서는 client pod 서버(jet1)가 더 쓴다(Linkerd 1 KiB: +0.74 / +0.38).
    - Linkerd 정책 모두에서는 server pod 서버(jet2)가 더 쓴다(+0.88 / +1.00, 16 KiB +0.85 / +1.28). 인가와 rate limit이 server sidecar에서 돈다.
  - **ambient:** waypoint를 둔 jet1이 대부분을 쓴다(L7 +1.37–2.67). jet2에는 ztunnel 몫만 남는다(+0.15–0.56).
  - **Cilium:** jet2에만 더한다(L7 +0.97–1.19, 정책 모두 +2.00–2.33). L7 정책이 server 쪽 ingress의 cilium-envoy에서 돌고, client pod 서버(jet1)는 그대로다(−0.06 – −0.15).
- **더한 CPU의 대부분은 proxy다:** sidecar, ztunnel, waypoint, cilium-envoy가 여기에 든다.
  - 앱 container의 CPU는 오히려 0.01–0.41 core 준다. no sidecar에서 앱이 하던 서버 사이 TCP 처리를 proxy가 맡는 몫으로 보인다(따로 재지는 않았다).
  - 노드 agent·control plane과 그 밖(커널, containerd, kubelet)은 ±0.12 core 안이다.
- **메시지 크기:** 클수록 더하는 core가 는다.
  - no sidecar도 함께 늘기 때문에, no sidecar 대비 %는 sidecar에서 오히려 준다(Istio sidecar L7 +46% → +39%).
  - ambient는 16 KiB에서 크게 는다(5,000 calls/s L7 +3.23 core). 1 × 2 waypoint가 막혀 1 × 4를 써야 하기 때문이다.
- **부하:** 더하는 CPU는 부하에 거의 비례한다. ambient만 waypoint가 커지는 부하에서 꺾인다(Fig. L).
  - 10,000 calls/s 정책 모두: Linkerd +3.04–4.22, Istio sidecar +3.30–3.65, Cilium +3.78–4.33, ambient +4.68–7.84 core.
- **지연(호출 하나씩, p50):** no sidecar 0.14–0.24 ms다. L7 경로가 더하는 지연은 Cilium +0.11–0.17, Linkerd +0.16–0.22, ambient +0.25–0.41, Istio sidecar +0.30–0.42 ms다(3.4절).

**그림**

| 그림 | 파일 | 질문 |
|---|---|---|
| Fig. A | `../fig/fig_policy_all.png` | 5,000 calls/s에서 L7 경로만((a)–(c))과 정책 모두((d)–(f))가 두 서버에 더하는 CPU, 서버별로. 칸마다 메시지 크기 하나 |
| Fig. E | `../fig/fig_nodes.png` | L7 경로가 더한 CPU가 서버마다 앱, proxy, 노드 agent·control plane, 그 밖 중 어디에 떨어지나. 칸마다 서버 하나((a)(c)(e) jet1, (b)(d)(f) jet2)와 크기 하나 |
| Fig. L | `../fig/fig_load.png` | 1,000–10,000 calls/s에서 L7 경로만((a)–(c))과 정책 모두((d)–(f))가 더하는 CPU. 칸마다 메시지 크기 하나 |

- 모든 점에서 `ActualQPS`가 보낸 부하의 99% 이상(99.2–99.9%)이었고, 실패한 호출은 0이다. 그림에서 뺀 점은 없다.
- 1,000 calls/s의 99.2%는 Fortio의 `ActualQPS`가 호출 수를 실제로 걸린 시간으로 나누기 때문이다. 호출 수는 요청한 수의 99.8%(client pod 하나에 3,750 중 3,744)이고, 15 s를 요청했을 때 실제 시간이 15.10 s로 재진다. 부하가 높을수록 이 차이가 작아진다(10,000 calls/s 99.9%).
- **% 기준:** Fortio의 Go gRPC client와 server가 무거운 앱이다. no sidecar의 host CPU가 5,000 calls/s에서 539–884 core-µs/호출(두 서버 합)이다. 그래서 %는 더 가벼운 앱에서는 커진다. core 값이 비교의 기준이다.

## 1. 설정

**기계와 배치**

```
            jet1  (client pods)                              jet2  (server pods)
 ┌────────────────────────────────────────┐        ┌────────────────────────────────────────┐
 │ fortioclient x 4 pods                  │        │ fortioserver x 3 pods                  │
 │   fortio load -grpc -ping, 32 conns    │  200G  │   gRPC ping :8079, echoes the message  │
 │   each, qps/4 per pod                  │  PF0   │                                        │
 │ mesh data plane of this node           │───────>│ mesh data plane of this node           │
 │ mesh control planes (Linkerd, istiod,  │flannel │ Kubernetes control plane               │
 │   cilium-operator, OTel collector)     │host-gw │                                        │
 └────────────────────────────────────────┘        └────────────────────────────────────────┘
```

| | client pod 서버(jet1) | server pod 서버(jet2) |
|---|---|---|
| CPU | Intel Xeon 6515P, 16 core | 같음 |
| OS | Ubuntu 24.04, kernel 6.8.0-147 | Ubuntu 24.04, kernel 6.8.0-146 |
| 하는 일 | `fortioclient` pod 4개(부하를 만든다), 이 노드의 mesh data plane, mesh control plane | `fortioserver` pod 3개, 이 노드의 mesh data plane, Kubernetes control plane |

- **CPU 설정(두 서버):** core 2.3 GHz 고정(performance, turbo off), uncore 2.2 / 2.5 GHz 고정, SMT off, C6·C6P 끔(C1·C1E 켬), THP madvise, irqbalance 끔. 단계마다 launcher가 설정하고 읽어서 `chain.log`에 남겼고, 끝나면 원래대로 돌렸다.
- **경로:** jet1의 client pod → flannel host-gw(BlueField PF0, 200 Gbit/s, 10.200.0.1 ↔ 10.200.0.2) → jet2의 server pod. 부하 생성기를 따로 두지 않는다. client pod가 부하를 만들고, 그 CPU는 jet1 host에 들어간다. 모든 구성에 같이 있으므로 mesh가 더한 몫(구성 − no sidecar)에서는 빠진다.
- **Kubernetes:** 1.34.11, flannel host-gw. Cilium 구성에서는 두 서버 모두 Cilium을 flannel 뒤에 이어 붙인다.

**mesh 구조마다 호출이 지나는 길과 설정** (응답은 같은 길을 거꾸로)

```
                     jet1                                        jet2
No sidecar     client ──────────────── TCP ──────────────────────> server
Linkerd /      client ─> [sidecar] ════════ mTLS ════════> [sidecar] ─> server
Istio sidecar
Istio ambient  client ─> [ztunnel] ═ HBONE ═> [waypoint] ═══ HBONE ═══> [ztunnel] ─> server
                                              (on jet1; 2 x 4: one replica per server)
Cilium         client ── eBPF ─────────────────────────> [cilium-envoy] ─> server
                                                          (L7 policy on the server port)
```

| | 버전 | 설정 |
|---|---|---|
| Linkerd | edge-26.8.4 | sidecar proxy worker 1, mTLS |
| Istio sidecar | 1.31.1 | concurrency 1, mTLS |
| Istio ambient | 1.31.1 | ztunnel worker 8(서버마다), mTLS(HBONE). waypoint는 부하마다 2.2절 |
| Cilium | 1.20.4 | cilium-envoy worker 16(서버마다). L7 경로만은 Envoy access log 끔, 정책 모두는 access log와 Hubble metrics 켬 |

**구성 (9개)**

| 구성 | 뜻 |
|---|---|
| no sidecar | mesh를 쓰지 않는 구성(기준) |
| L7 경로만 (`L2-l7`, `I2-l7`, `A2-l7`, `C2-l7`) | L7 proxy 경로만 켠 구성이다. 호출이 mesh의 L7 proxy를 지나지만 정책은 없다. ambient는 waypoint를 지나고, Cilium은 server port에 L7 규칙(아무 요청이나 허용)을 건다 |
| 정책 모두 (`L2all-all`, `I2all-all`, `A2all-all`, `C2all-all`) | 지금까지의 측정(`measurement/`)의 정책 단계를 fortioserver에 건다: HTTPRoute(path regex + header match, header 추가, 같은 pod의 canary Service로 90/10 split, 10 s timeout), 인가(client identity와 gRPC path), Linkerd retry·timeout, circuit breaking, 부하보다 훨씬 큰 local rate limit, access log와 tracing 1%. mesh가 지원하는 것만 건다(Cilium: L7 인가와 header 추가, access log, Hubble metrics) |

- 구성마다 앱을 새로 배포하고, 정책이 각 mesh의 data plane에 실제로 들어갔는지 읽어서 확인한 뒤 쟀다(`evidence.json`).
- **tracing 1%:** Istio sidecar와 waypoint의 Envoy는 1%를 스스로 고른다. Linkerd proxy는 trace를 스스로 시작하지 않고, Fortio도 trace를 시작하지 않는다. 그래서 Linkerd 정책 모두 구성에서는 설정은 켜져 있지만 span이 나오지 않았다(OpenTelemetry collector가 그 시간에 받은 span 0개, Istio 정책 모두 구성의 시간에는 분당 수백 개).

**앱과 부하**

- **앱:** `istio/tools` `perf/benchmark`(commit 110966d0)의 `fortioclient`·`fortioserver` pod. Fortio 1.76.0(digest 고정). server는 받은 메시지를 payload까지 그대로 돌려준다.
- **한 점:** 모든 client pod에서 동시에 `fortio load -grpc -ping -payload-size <크기> -c 32 -qps <부하/4> -t 15s`. 지연은 15 s 전체(연결마다 첫 호출 제외), CPU는 시작 후 2.5–10 s.
- **호출 하나씩:** client pod 하나, 연결 하나, `-qps 0`(앞 호출이 끝나면 바로 다음 호출).
- **공식 구성과 다른 점:** `../DESIGN.md` 5절에 모두 있다. 큰 것만 적으면: gRPC 모드, 메시지 크기 셋, client pod 4개 × 연결 32개, server pod 3개, 한 점 15 s, `-uniform=true`(호출을 고르게), histogram 10 µs 단위, CPU request 100m, Istio concurrency 1, ingress용 Istio 객체 제거, client sidecar가 잡는 범위를 클러스터의 Service 범위(/12)로.

**host CPU:** 서버마다 `/proc/stat` busy core에서 로그인 세션(`user.slice`)을 뺀 값이다. 관리 프로세스(containerd, kubelet, Kubernetes control plane, mesh agent와 control plane)는 들어 있다. 어느 서버든 CPU 구간에 로그인 세션과 다른 사용자 pod가 0.3 core 이상이면 그 점을 다시 쟀다.

## 2. 측정 전에 정한 것

### 2.1 server pod 수 (0b)

가장 무거운 점(10,000 calls/s, 16 KiB, 정책 모두)에서 sidecar thread가 0.8 core 아래가 되는 가장 작은 server pod 수를 찾았다. 모든 구성이 같은 수를 쓴다.

| server pod | Linkerd 정책 모두 | Istio 정책 모두 |
|---|---|---|
| 1 | 93.8%의 부하만 냄, p50 15.0 ms, server sidecar 1.00 core | 61.5%, p50 22.3 ms, 1.00 core |
| 2 | 99.9%, server sidecar 0.85 core | 99.9%, 0.97 core |
| 3 | 99.9%, 0.67 core | 99.9%, 0.792 core(같은 점을 두 번 더 새로 배포해 0.796, 0.792) |

- 3개로 정했다. Istio의 여유는 0.004–0.008 core이고, 본 측정의 같은 점에서는 0.7987 core였다.
- client sidecar(pod 4개)는 같은 점에서 0.72 core 아래, client Fortio의 가장 바쁜 thread는 0.2 core 아래였다. 그래서 client pod 4개 × 연결 32개를 그대로 썼다.
- ambient(waypoint 4 × 4)와 Cilium은 server pod 1개에서도 10,000 calls/s를 냈다(thread 0.48, 0.28 core).

### 2.2 ambient waypoint (0c)

`measurement/`와 같은 규칙: 부하마다, 두 ambient 구성 모두에서 가장 바쁜 waypoint thread가 0.8 core 아래인 가장 싼 설정을 쓰고, 높은 부하가 낮은 부하보다 작은 설정으로 돌아가지 않는다. replica 하나는 더 싼 서버에 두고, 여럿이면 서버마다 반씩 둔다.

- **replica 하나의 위치:** 1 × 2를 jet2와 jet1에 두고 같은 점들을 쟀다. 둘 다 0.8 core 아래였던 17개 점의 host 합이 jet1 52.05, jet2 52.71 core였다. 17개 중 15개에서 jet1이 같거나 쌌다. jet1에 둔다.
- **크기:** 1 × 2 → 1 × 4 → 2 × 4 순서로, 앞 설정이 막힌 점만 다음 설정으로 쟀다. 둘 다 통과한 점에서 1 × 4가 2 × 4보다 0.26–0.91 core 쌌다.

| 크기 | 호출 하나씩 | 1,000 | 2,500 | 5,000 | 10,000 calls/s |
|---|---|---|---|---|---|
| 64 B, 1 KiB | 1 × 2 | 1 × 2 | 1 × 2 | 1 × 2 | 1 × 4 (1 × 2: 0.94–1.00 core) |
| 16 KiB | 1 × 2 | 1 × 2 | 1 × 2 | 1 × 4 (1 × 2: 0.88) | 2 × 4 (1 × 4: 0.85–0.91) |

waypoint가 커지면 같은 부하에서도 CPU가 는다. 같은 점에서 1 × 4는 1 × 2보다 0.67–1.85 core 더 썼다(1 × 2가 0.8 core 아래였던 16 KiB 5,000 calls/s L7 경로만에서 +0.67). 그래서 ambient의 곡선은 waypoint가 바뀌는 부하에서 꺾인다(Fig. L에서 ambient 점의 모양이 바뀌는 곳).

## 3. 결과

### 3.1 5,000 calls/s: 얼마나, 어느 서버에 (Fig. A)

**Fig. A의 값** (5,000 calls/s, no sidecar보다 더한 host CPU, core; 괄호는 jet1 / jet2; L7은 Fig. A (a)–(c), 정책 모두는 (d)–(f))

| 크기 | no sidecar host | Linkerd L7 | Linkerd 정책 모두 | Istio sidecar L7 | Istio sidecar 정책 모두 | Istio ambient L7 | Istio ambient 정책 모두 | Cilium L7 | Cilium 정책 모두 |
|---|---|---|---|---|---|---|---|---|---|
| 64 B | 2.69 | +0.71 (+26%; +0.44 / +0.27) | +1.55 (+58%; +0.60 / +0.95) | +1.25 (+46%; +0.71 / +0.53) | +1.78 (+66%; +0.92 / +0.86) | +1.52 (+57%; +1.37 / +0.16) | +1.93 (+72%; +1.64 / +0.30) | +0.92 (+34%; -0.06 / +0.97) | +1.97 (+73%; -0.06 / +2.02) |
| 1 KiB | 2.83 | +1.12 (+40%; +0.74 / +0.38) | +1.88 (+66%; +0.88 / +1.00) | +1.24 (+44%; +0.76 / +0.49) | +1.78 (+63%; +0.96 / +0.81) | +1.58 (+56%; +1.43 / +0.15) | +1.94 (+69%; +1.67 / +0.27) | +0.89 (+32%; -0.07 / +0.97) | +1.91 (+68%; -0.08 / +2.00) |
| 16 KiB | 4.41 | +1.30 (+29%; +0.70 / +0.59) | +2.13 (+48%; +0.85 / +1.28) | +1.70 (+39%; +1.04 / +0.66) | +2.19 (+50%; +1.27 / +0.92) | +3.23 (+73%; +2.67 / +0.56) | +3.66 (+83%; +3.05 / +0.61) | +1.06 (+24%; -0.13 / +1.19) | +2.18 (+49%; -0.15 / +2.33) |

- 괄호 안은 서버마다 더한 core다. jet1이 client pod 서버, jet2가 server pod 서버다.
- ambient의 waypoint는 64 B·1 KiB에서 1 × 2, 16 KiB에서 1 × 4다(둘 다 jet1).

### 3.2 더한 CPU가 떨어지는 곳 (Fig. E)

**Fig. E의 값** (5,000 calls/s, L7 경로가 더한 core: 앱 / proxy / 노드 agent·control plane / 그 밖 = 합)

| 크기 | 서버 | Linkerd | Istio sidecar | Istio ambient | Cilium |
|---|---|---|---|---|---|
| 64 B | jet1 | -0.13 / +0.60 / -0.00 / -0.04 = **+0.44** | -0.14 / +0.92 / -0.00 / -0.07 = **+0.71** | -0.11 / +1.49 / -0.00 / -0.01 = **+1.37** | -0.05 / +0.00 / +0.01 / -0.02 = **-0.06** |
| 64 B | jet2 | -0.21 / +0.52 / +0.00 / -0.04 = **+0.27** | -0.21 / +0.81 / +0.00 / -0.06 = **+0.53** | -0.19 / +0.34 / +0.00 / +0.01 = **+0.16** | -0.04 / +0.95 / +0.01 / +0.05 = **+0.97** |
| 1 KiB | jet1 | -0.01 / +0.73 / +0.00 / +0.02 = **+0.74** | -0.15 / +0.97 / -0.00 / -0.07 = **+0.76** | -0.11 / +1.56 / +0.00 / -0.01 = **+1.43** | -0.07 / +0.00 / +0.02 / -0.03 = **-0.07** |
| 1 KiB | jet2 | -0.20 / +0.60 / +0.00 / -0.02 = **+0.38** | -0.24 / +0.82 / +0.00 / -0.09 = **+0.49** | -0.19 / +0.38 / +0.00 / -0.04 = **+0.15** | -0.04 / +0.99 / +0.01 / +0.00 = **+0.97** |
| 16 KiB | jet1 | -0.22 / +1.03 / +0.00 / -0.11 = **+0.70** | -0.26 / +1.42 / +0.00 / -0.12 = **+1.04** | -0.12 / +2.79 / +0.00 / +0.00 = **+2.67** | -0.09 / +0.00 / +0.02 / -0.06 = **-0.13** |
| 16 KiB | jet2 | -0.24 / +0.88 / +0.00 / -0.05 = **+0.59** | -0.41 / +1.18 / +0.00 / -0.11 = **+0.66** | -0.21 / +0.79 / +0.00 / -0.02 = **+0.56** | -0.11 / +1.32 / +0.02 / -0.04 = **+1.19** |

- **앱:** 앱 container의 CPU가 줄어든다. 재지는 않았지만, sidecar 구성에서는 앱의 연결이 같은 pod의 sidecar로 가는 loopback이 되므로 서버 사이 TCP 처리를 sidecar가 맡는 몫으로 보인다. ambient와 Cilium에서도 조금 준다.
- **ambient:** jet2 몫(+0.15–0.56)은 server 쪽 ztunnel이고, jet1 몫은 client 쪽 ztunnel과 waypoint다. waypoint를 jet2에 두면 1 core 안팎이 jet1에서 jet2로 옮겨 간다. 0c의 1 × 2, 1 KiB, 5,000 calls/s에서 jet1에 두면 jet1 2.99 / jet2 1.43 core, jet2에 두면 1.89 / 2.61 core였다. 두 서버 합은 jet2에 둘 때 점마다 평균 0.04 core 많았다(2.2절).
- **Cilium:** jet1에서 Cilium이 하는 일은 eBPF datapath뿐이다(client pod에 정책 없음). 그래서 jet1 host가 no sidecar와 같거나 조금 적다.

### 3.3 부하에 따라 (Fig. L)

**Fig. L의 값** (no sidecar보다 더한 host CPU, core, 두 서버 합; L7 / 정책 모두 = Fig. L (a)–(c) / (d)–(f))

| 크기 | mesh | 1,000 | 2,500 | 5,000 | 10,000 |
|---|---|---|---|---|---|
| 64 B | no sidecar host | 0.87 | 1.73 | 2.69 | 4.49 |
| 64 B | Linkerd | +0.18 / +0.30 | +0.28 / +0.70 | +0.71 / +1.55 | +1.63 / +3.04 |
| 64 B | Istio sidecar | +0.30 / +0.45 | +0.61 / +0.92 | +1.25 / +1.78 | +2.53 / +3.30 |
| 64 B | Istio ambient | +0.31 / +0.43 | +0.73 / +0.91 | +1.52 / +1.93 | +4.08 / +4.68 |
| 64 B | Cilium | +0.25 / +0.50 | +0.43 / +1.01 | +0.92 / +1.97 | +1.91 / +3.78 |
| 1 KiB | no sidecar host | 0.91 | 1.73 | 2.83 | 4.66 |
| 1 KiB | Linkerd | +0.23 / +0.38 | +0.55 / +0.94 | +1.12 / +1.88 | +2.44 / +3.87 |
| 1 KiB | Istio sidecar | +0.32 / +0.41 | +0.66 / +0.97 | +1.24 / +1.78 | +2.71 / +3.47 |
| 1 KiB | Istio ambient | +0.37 / +0.54 | +0.92 / +0.99 | +1.58 / +1.94 | +4.25 / +4.91 |
| 1 KiB | Cilium | +0.25 / +0.49 | +0.49 / +1.10 | +0.89 / +1.91 | +2.00 / +3.85 |
| 16 KiB | no sidecar host | 1.24 | 2.63 | 4.41 | 7.85 |
| 16 KiB | Linkerd | +0.28 / +0.42 | +0.61 / +0.99 | +1.30 / +2.13 | +2.73 / +4.22 |
| 16 KiB | Istio sidecar | +0.40 / +0.58 | +0.85 / +1.08 | +1.70 / +2.19 | +2.96 / +3.65 |
| 16 KiB | Istio ambient | +0.57 / +0.66 | +1.29 / +1.44 | +3.23 / +3.66 | +7.21 / +7.84 |
| 16 KiB | Cilium | +0.26 / +0.52 | +0.47 / +1.09 | +1.06 / +2.18 | +2.42 / +4.33 |

- **ambient의 꺾임:** 64 B·1 KiB는 5,000에서 10,000으로 갈 때 waypoint가 1 × 2에서 1 × 4로 바뀐다(+1.5 → +4.1 core). 16 KiB는 5,000에서 1 × 4, 10,000에서 2 × 4다. 같은 점에서 1 × 4는 1 × 2보다 0.67–1.85 core 더 쓴다(2.2절). thread 하나가 0.8 core를 넘지 않게 하는 대가다.
- **Linkerd와 Istio sidecar:** 정책 모두의 비용은 Linkerd가 크기와 함께 더 빨리 는다. 10,000 calls/s, 16 KiB에서 Linkerd +4.22, Istio +3.65 core다. L7 경로만으로는 Linkerd가 Istio sidecar보다 적다(+2.73, +2.96).
- **Linkerd의 64 B → 1 KiB:** 다른 mesh와 달리 Linkerd는 64 B에서 1 KiB로 갈 때 더한 CPU가 크게 는다(5,000 calls/s L7 +0.71 → +1.12, Istio sidecar +1.25 → +1.24). 서버 사이 NIC의 호출당 패킷도 4.0에서 6.0으로 는다(모든 부하에서; Istio sidecar 1.9–2.2 → 2.1–2.3, Cilium은 같은 부하에서 두 크기가 같다). 이유는 재지 않았다. Linkerd proxy의 HTTP/2 library(h2)는 일정 크기(256 B 또는 1,024 B)보다 큰 DATA payload를 버퍼에 복사하지 않고 따로 쓰므로, 요청과 응답마다 쓰기가 하나씩 는 것으로 보인다.

### 3.4 호출 하나씩

**호출 하나씩** (client pod 하나, 연결 하나; calls/s, p50 ms, host CPU core-µs/호출)

| 크기 | no sidecar | Linkerd L7 | Linkerd 정책 모두 | Istio sidecar L7 | Istio sidecar 정책 모두 | Istio ambient L7 | Istio ambient 정책 모두 | Cilium L7 | Cilium 정책 모두 |
|---|---|---|---|---|---|---|---|---|---|
| 64 B | 7,022, 0.138, 357 | 3,223, 0.299, 613 | 2,794, 0.344, 771 | 2,161, 0.442, 812 | 1,885, 0.521, 913 | 2,519, 0.386, 799 | 2,259, 0.433, 876 | 3,876, 0.246, 558 | 3,682, 0.271, 758 |
| 1 KiB | 6,946, 0.139, 364 | 3,051, 0.322, 705 | 2,595, 0.379, 882 | 2,124, 0.449, 817 | 1,838, 0.542, 932 | 2,426, 0.407, 821 | 2,199, 0.440, 900 | 3,638, 0.272, 577 | 3,480, 0.280, 776 |
| 16 KiB | 3,917, 0.241, 694 | 2,110, 0.465, 1,068 | 1,874, 0.530, 1,310 | 1,508, 0.656, 1,258 | 1,312, 0.752, 1,406 | 1,550, 0.646, 1,409 | 1,425, 0.680, 1,528 | 2,349, 0.412, 906 | 2,314, 0.418, 1,124 |

- 연결 하나로 앞 호출이 끝나면 바로 다음을 보낸다. 그래서 낸 부하는 지연에 반비례한다. 호출당 host CPU는 두 서버 합이다.
- no sidecar에서 64 B와 1 KiB는 거의 같고, 16 KiB는 호출당 CPU가 두 배쯤이다.

### 3.5 지연 (5,000 calls/s)

**지연** (5,000 calls/s, p50 / p99 ms)

| 크기 | no sidecar | Linkerd L7 | Linkerd 정책 모두 | Istio sidecar L7 | Istio sidecar 정책 모두 | Istio ambient L7 | Istio ambient 정책 모두 | Cilium L7 | Cilium 정책 모두 |
|---|---|---|---|---|---|---|---|---|---|
| 64 B | 0.147 / 0.267 | 0.350 / 0.607 | 0.427 / 0.753 | 0.587 / 1.031 | 0.690 / 1.226 | 0.670 / 1.149 | 0.706 / 1.285 | 0.332 / 0.575 | 0.382 / 0.794 |
| 1 KiB | 0.156 / 0.283 | 0.395 / 0.680 | 0.471 / 0.795 | 0.633 / 1.083 | 0.714 / 1.279 | 0.682 / 1.164 | 0.727 / 1.294 | 0.342 / 0.588 | 0.406 / 0.780 |
| 16 KiB | 0.285 / 0.568 | 0.634 / 1.099 | 0.698 / 1.196 | 0.866 / 1.550 | 1.052 / 1.872 | 0.833 / 1.364 | 0.918 / 1.567 | 0.551 / 0.901 | 0.606 / 1.146 |

- 지연은 client pod 4개의 histogram을 합친 값이다(10 µs 단위, Fortio의 방식으로 percentile 계산).
- 호출이 지나는 proxy: Cilium은 Envoy 하나(jet2의 cilium-envoy), Linkerd는 Rust sidecar 둘, Istio sidecar는 Envoy sidecar 둘, ambient는 ztunnel 둘과 waypoint(Envoy) 하나다. 64 B·1 KiB의 지연은 대략 이 순서로 길어지고, 16 KiB에서는 ambient가 Istio sidecar보다 짧다.

## 4. 주의할 점

- **tracing:** Linkerd 정책 모두에는 tracing 비용이 없다. Fortio가 trace를 시작하지 않아 Linkerd proxy가 span을 내지 않았다(1절). Istio sidecar·ambient의 Envoy는 1%를 스스로 골라 보냈다.
- **thread 여유:** server pod 3개는 Istio 정책 모두의 10,000 calls/s·16 KiB에서 server sidecar가 0.7987 core였다(규칙 0.8 core). 다른 모든 proxy thread는 0.75 core 아래였다(다음으로 바쁜 것: ambient 정책 모두 1 KiB 10,000 calls/s의 waypoint 0.744).
- **ambient의 크기·위치:** waypoint는 부하마다 다르다. 그래서 부하가 바뀌면 같은 mesh 안에서도 설정이 바뀐다(2.2절). waypoint의 위치가 서버별 나눔을 정한다.
- **client의 CPU:** client pod(부하를 만드는 Fortio)의 CPU는 jet1 host에 들어 있다. 모든 구성에 같이 있으므로 "더한 CPU"에서는 빠진다. 다만 no sidecar 대비 %의 분모에는 들어 있다.
- **한 번씩:** 본 측정은 점마다 한 번 쟀다. 0b의 같은 점 세 번 반복(Istio 정책 모두, 10,000 calls/s, 16 KiB)에서 두 서버 host 합은 11.35–11.40 core였다.

## 데이터

- **원본:** `microservices-demo/mesh-bench/results/cs2n-20261117-noc6/` (`check` 0a, `cap` 0b, `wp` 0c, `main` 본 측정; 점마다 Fortio 결과, 두 서버의 CPU snapshot, 요약).
- **raw:** `../raw/points.csv`(점마다), `cpu.csv`(container마다), 그림의 입력(`host_policy_all_r5000.csv`, `host_added_by_node_r5000.csv`, `load_curve.csv`), 그림마다 그린 값(`fig_<그림>.csv`), `conditions.csv`. 열의 뜻은 `../raw/README.md`.
- **스크립트:** `../scripts/` (사본, 측정 순서와 다시 그리는 법).
- **본 측정의 순서:** sidecar 쪽 5개 구성(15:41–16:15), ambient(16:36–16:56), Cilium 정책 모두(17:00–17:06), Cilium L7 경로만(17:29–17:36). 사이에 다른 세션이 rig를 썼다(16:16–16:33, 17:09–17:26). 부분마다 launcher가 두 서버의 설정을 다시 걸고 읽었다(`chain.log`).
- **Cilium L7 경로만을 다시 잰 이유:** 첫 배포(16:58)는 정책 확인 단계에서 멈췄다. 확인 코드가 `kubectl exec ds/cilium`으로 두 서버 중 아무 agent나 읽었는데, jet1의 agent가 골라졌다(L7 정책은 jet2의 server pod에 걸리므로 jet1에는 redirect가 없다). 확인은 이제 server pod 서버(jet2)의 agent를 읽는다. 그 배포에서는 점을 하나도 재지 않았다(`main/C2-l7.evidence-read-on-jet1/evidence.json`).
