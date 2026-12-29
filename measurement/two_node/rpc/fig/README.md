# fig: 그림마다 말하는 것과 원소의 이유

그림은 `measurement/plot_figs_cs2n.py`가 `../raw/`의 CSV에서 그린다(png, pdf; `../raw`에서 `python3 ../../../plot_figs_cs2n.py . ../fig`). 그림 안에는 설명 글을 두지 않는다. 이 파일이 caption의 바탕이다. 측정 방법과 표는 `../report/REPORT.md`, 그림이 읽는 열은 `../raw/README.md`에 있고, 그림마다 그린 값은 `../raw/fig_<그림>.csv`에 있다.

**공통:**
- **측정 환경:** Istio의 공식 benchmark pod(Fortio 1.76.0)로 gRPC ping을 보낸다. server는 받은 메시지를 그대로 돌려준다. 16-core 서버 두 대에 나눠 띄웠다.
  - client pod 서버(jet1): `fortioclient` pod 4개(pod마다 연결 32개, 부하를 4로 나눠 낸다), 이 노드의 mesh data plane, mesh control plane(Linkerd, istiod, cilium-operator, OpenTelemetry collector).
  - server pod 서버(jet2): `fortioserver` pod 3개, 이 노드의 mesh data plane, Kubernetes control plane.
  - 부하 생성기를 따로 두지 않는다. client pod의 Fortio가 부하를 내고, 그 CPU는 jet1 host에 들어 있다.
  - 두 서버 모두 SMT off, core 2.3 GHz 고정(turbo off), uncore 고정, C6·C6P 끔이다.
- **host CPU:** 서버마다 `/proc/stat`의 busy core에서 로그인 세션(`user.slice`)을 뺀 값이다. "both servers"는 두 서버의 합(32 core 중)이다.
- **"added over no sidecar":** 같은 크기·부하에서 잰 구성의 host CPU − no sidecar의 host CPU다. client Fortio의 CPU는 모든 구성에 같이 있어서 이 차이에서 빠진다.
- **구성:**
  - "No sidecar"(no sidecar)는 mesh를 쓰지 않는 구성이다.
  - "L7 proxy path only"(L7 경로만)는 mesh마다 L7 proxy 경로만 켜고 정책은 없는 구성이다. Linkerd, Istio sidecar, Istio ambient는 mTLS가 켜져 있고, ambient는 waypoint를 지난다. Cilium은 server port에 모든 요청을 허용하는 L7 규칙을 걸고 Envoy access log를 끈다.
  - "Every supported policy"(정책 모두)는 그 mesh가 지원하는 정책을 모두 켠 구성이다(REPORT 1절).
- **Istio ambient의 waypoint(replica × worker):** 부하마다 가장 바쁜 waypoint thread가 0.8 core 아래인 가장 싼 설정이다(REPORT 2.2절).
  - 1 × 2(jet1): 64 B·1 KiB는 1,000–5,000 calls/s, 16 KiB는 1,000–2,500 calls/s.
  - 1 × 4(jet1): 64 B·1 KiB는 10,000 calls/s, 16 KiB는 5,000 calls/s.
  - 2 × 4(서버마다 replica 하나): 16 KiB 10,000 calls/s.
- **mesh 색:** Linkerd 파랑, Istio sidecar 주황, Istio ambient 초록, Cilium 노랑이다. 세 그림과 `measurement/`의 다른 그림에서 같다. no sidecar는 기준이라 세 그림 모두 계열로 그리지 않는다.
- **빈 원:** `measurement/`의 모든 그림에서 빈 원은 drop·실패가 있거나 성공이 보낸 부하의 95% 미만인 부하다. 이 측정의 모든 점은 실패한 호출이 0이고 `ActualQPS`가 보낸 부하의 99.2–99.9%였다. 그래서 세 그림에 빈 원이 없고, 그림에서 뺀 점도 없다.
- **축:** 모두 선형이다. 지연을 그린 그림은 없다(지연은 REPORT 3.4·3.5절 표).

## fig_policy_all (Fig. A)

**말하는 것:** 5,000 calls/s에서 mesh가 두 서버에 더하는 host CPU는 L7 경로만 +0.71 – +3.23 core, 정책 모두 +1.55 – +3.66 core다. no sidecar host는 64 B 2.69, 1 KiB 2.83, 16 KiB 4.41 core다.
- L7 경로만: 1 KiB·16 KiB에서는 Cilium(+0.89, +1.06)이 가장 적고 ambient(+1.58, +3.23)가 가장 많다. 64 B에서는 Linkerd(+0.71)가 가장 적다.
- 정책 모두: Linkerd, Istio sidecar, Cilium은 +1.55 – +2.19 core로 비슷하다. ambient는 64 B·1 KiB +1.93·+1.94, 16 KiB +3.66 core다.
- 서버별: Linkerd·Istio sidecar는 두 서버에 나뉜다. ambient는 waypoint를 둔 jet1이 대부분을 쓴다(L7 +1.37 – +2.67). Cilium은 jet2에만 더한다(jet1은 −0.06 – −0.15 core).

| 원소 | 이유 |
|---|---|
| 두 줄: 위 (a)–(c) L7 proxy path only(L7 경로만), 아래 (d)–(f) Every supported policy(정책 모두) | 한 칸이 한 구성 묶음만 보인다. 두 줄은 y축을 같이 써서, 정책이 더하는 몫을 같은 열의 위아래로 비교한다 |
| 칸마다 메시지 크기 하나 | 크기마다 no sidecar 기준이 달라서(2.69, 2.83, 4.41 core) 크기를 한 칸에 섞지 않는다 |
| 칸 제목의 "no sidecar: 2.69 cores = 100%" | 그 칸의 no sidecar host(두 서버 합)이고, 막대 위 %의 기준이다 |
| 막대 하나 = mesh 하나 | |
| 옅은 칸 = jet1 (client pods), 진한 칸 = jet2 (server pods) | 더한 CPU가 어느 서버에 떨어지는지 막대 안에서 나눈다. 칸 높이는 그 서버의 구성 host − 그 서버의 no sidecar host다. 색은 mesh, 진하기는 서버다(`two_node/ob`의 fig_nodes와 같이 옅은 쪽이 jet1) |
| 0 아래의 옅은 칸 (Cilium) | Cilium 구성의 jet1 host는 no sidecar보다 조금 적다(−0.06 – −0.15 core). 음수 칸은 0에서 아래로 쌓는다 |
| 0의 가로선 | 칸이 쌓이는 바닥이다. 음수 칸이 있어 축 바닥이 0보다 아래라서 따로 긋는다 |
| 막대 위 두 줄 숫자 (예: +0.71, +26%) | 위: 두 서버 합의 더한 host CPU(core) = 두 칸의 합. 아래: 그 값을 칸 제목의 no sidecar host로 나눈 %. REPORT 요약과 3.1절 표가 인용한다. Cilium은 음수 칸이 있어 위 숫자가 진한 칸 꼭대기보다 작다 |
| 범례의 네 색 견본 | 칸의 뜻(서버)은 진하기가 정하고 색은 mesh다. 그래서 견본에 네 mesh 색을 나란히 둔다 |
| y축 (cores, both servers) | 두 서버의 합이다. 여섯 칸이 같은 축을 쓴다 |

**뺀 것:**
- **ambient의 waypoint 설정:** 5,000 calls/s에서 64 B·1 KiB는 1 × 2, 16 KiB는 1 × 4이고 둘 다 jet1에 있다. 막대 하나에 설정 하나라 표시하지 않는다(값은 `../raw/host_policy_all_r5000.csv`의 `l7_waypoint`, `all_waypoint`). 같은 점에서 1 × 4는 1 × 2보다 0.67–1.85 core 더 썼다(REPORT 2.2절).
- **더한 CPU가 서버 안에서 떨어지는 곳(proxy, 앱 등):** `fig_nodes`에 있다(L7 경로만).
- **부하에 따른 변화:** `fig_load`에 있다.

## fig_nodes (Fig. E)

**말하는 것:** 5,000 calls/s에서 L7 경로가 서버마다 더한 host CPU는 거의 모두 proxy container에 떨어진다(+0.00 – +2.79 core).
- 앱 container의 CPU는 오히려 준다(−0.01 – −0.41 core).
- mesh node agent·control plane(−0.00 – +0.02 core)과 그 밖(−0.12 – +0.05 core)은 작다.
- jet1: ambient가 가장 많다(+1.37, +1.43, +2.67; client 쪽 ztunnel과 waypoint). Cilium은 proxy가 +0.00이고 합이 −0.06 – −0.13이다.
- jet2: Cilium이 가장 많다(+0.97, +0.97, +1.19; cilium-envoy). ambient는 server 쪽 ztunnel만 있어 +0.15 – +0.56이다.

| 원소 | 이유 |
|---|---|
| 여섯 칸: 줄 = 메시지 크기, 왼쪽 열 jet1 (client pods) (a)(c)(e), 오른쪽 열 jet2 (server pods) (b)(d)(f) | 한 칸이 한 서버·한 크기의 나눔만 보인다. 같은 줄의 두 칸이 같은 구성의 두 서버다 |
| 막대 하나 = mesh 하나의 L7 경로만 | 그 서버에서 L7 경로만 구성의 값 − no sidecar의 값을 부분마다 쌓는다. 양수는 0에서 위로, 음수는 0에서 아래로 쌓는다 |
| mesh 색 칸: proxies | proxy container의 CPU다: Fortio pod의 sidecar(`linkerd-proxy`, `istio-proxy`), ztunnel, waypoint, cilium-envoy |
| 옅은 회색 칸: application containers | Fortio pod의 container(`captured`, `uncaptured`, `shell`)다. jet1은 client, jet2는 server다 |
| 진한 회색 칸: mesh node agents and control plane | istio-cni, cilium-agent와, 그 서버의 mesh control plane pod(istiod, Linkerd control plane, cilium-operator, OpenTelemetry collector; 이 pod들의 `linkerd-proxy` 포함)다. 모두 ±0.02 core 안이라 거의 보이지 않는다 |
| 아주 옅은 회색 칸: rest of the host | host − 위 셋이다. cgroup에 잡히지 않는 커널 일, containerd·kubelet, Kubernetes control plane과 kube-system·kube-flannel pod, 다른 사용자 pod(두 서버 합 0.013 core 이하)가 들어 있다(`../raw/README.md`) |
| 회색 단계 | proxy가 아닌 부분은 mesh에 속하지 않는 host 쪽 항목이라 mesh 색을 쓰지 않는다. `measurement/policy-split`의 host 쪽 항목과 같은 방식이다 |
| 검은 가로선 | 부분을 모두 더한 값, 곧 그 서버의 host CPU가 더한 값이다. 음수 칸이 있어 막대 꼭대기와 다르므로 선으로 위치를 보인다 |
| 막대 위 숫자 | 검은 선의 값이다. REPORT 3.2절 표의 굵은 값이고, fig_policy_all (a)–(c)의 서버별 칸과 같은 값이다 |
| 0의 가로선 | 칸이 쌓이는 바닥이다. 축 바닥이 0보다 아래라 따로 긋는다 |
| 범례의 네 색 견본 | proxy 칸의 색이 mesh라는 것을 보인다 |
| 여섯 칸이 같은 y축 | 서버와 크기를 바로 비교한다 |

**뺀 것:**
- **정책 모두의 나눔:** 이 그림은 L7 경로만 다룬다. 정책 모두의 서버별 합은 `fig_policy_all` (d)–(f)에 있고, container별 값은 `../raw/cpu.csv`에 있다.
- **두 서버의 합:** `fig_policy_all` (a)–(c)에 있다.
- **부분의 user·커널 나눔:** `../raw/cpu.csv`의 `user_cores`, `kernel_cores`에 있다. 이 그림의 질문(어디에 떨어지나)에는 쓰지 않는다.

## fig_load (Fig. L)

**말하는 것:** mesh가 더하는 host CPU는 1,000–10,000 calls/s에서 부하에 거의 비례해 는다. ambient만 waypoint 설정이 커지는 부하에서 꺾인다.
- 10,000 calls/s 정책 모두: Linkerd +3.04 – +4.22, Istio sidecar +3.30 – +3.65, Cilium +3.78 – +4.33, ambient +4.68 – +7.84 core.
- L7 경로만, 64 B에서는 네 부하 모두 Linkerd가 Cilium보다 적다(5,000 calls/s +0.71, +0.92).

| 원소 | 이유 |
|---|---|
| 두 줄: 위 (a)–(c) L7 proxy path only(L7 경로만), 아래 (d)–(f) Every supported policy(정책 모두) | 한 칸이 한 구성 묶음만 보인다. 그래서 선 모양으로 구성을 나누지 않는다 |
| 칸마다 메시지 크기 하나 | |
| x축: offered load (calls/s), 1,000, 2,500, 5,000, 10,000 | 두 구성을 같은 부하에서 빼므로 보낸 부하를 쓴다. `ActualQPS`는 모든 점에서 보낸 부하의 99.2–99.9%다(`../raw/load_curve.csv`의 `rate_ratio`). 눈금은 잰 네 부하다 |
| y축: added over no sidecar (cores, both servers), 0부터, 여섯 칸 공통 | 크기와 구성을 바로 비교한다. 위끝은 가장 큰 값(16 KiB 정책 모두의 ambient, 7.84 core)에 맞춘다 |
| 점 | 잰 점 하나다. 부하마다 한 번 쟀다 |
| ambient의 점 모양: 원 1 × 2, 네모 1 × 4, 마름모 2 × 4 | 그 점의 waypoint 설정(replica × worker)이다. 범례에 이름이 있다. 곡선은 모양이 바뀌는 부하에서 꺾인다. 같은 점에서 1 × 4는 1 × 2보다 0.67–1.85 core 더 썼다(REPORT 2.2절) |
| 범례 | 선 색 넷과 ambient 점 모양 셋이 그림의 모든 표시다 |

**겹치는 점:** 같은 부하에서 두 mesh의 값이 0.08 core 안이면 점이 겹친다. 나중에 그린 mesh가 위에 온다(그리는 순서: Linkerd, Istio sidecar, Istio ambient, Cilium). 예: (e) 10,000 calls/s Linkerd +3.87 / Cilium +3.85, (f) 5,000 calls/s Linkerd +2.13 / Cilium +2.18 / Istio sidecar +2.19, (d) 5,000 calls/s ambient +1.93 / Cilium +1.97. 값은 `../raw/fig_load.csv`에 있다.

**뺀 것:**
- **호출 하나씩의 점(`rate_cps = one`):** 처리량(`ActualQPS`)이 지연으로 정해져 구성마다 달라서, 같은 부하에서 빼는 이 그림에 놓을 수 없다. 값은 REPORT 3.4절 표에 있다.
- **no sidecar:** 기준이라 y = 0이다. no sidecar host 자체는 REPORT 3.3절 표의 "no sidecar host" 줄에 있다.
- **0의 가로선:** y축이 0에서 시작해 축과 겹치므로 긋지 않는다.
- **서버별 값:** `../raw/load_curve.csv`의 `added_jet2`, `added_jet1`에 있다. 5,000 calls/s는 `fig_policy_all`에 있다.
- **지연(p50, p99):** 이 그림은 CPU만 다룬다. 5,000 calls/s의 값은 REPORT 3.5절 표에 있다.
