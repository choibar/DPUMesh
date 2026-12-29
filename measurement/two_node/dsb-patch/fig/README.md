# fig: 그림마다 말하는 것과 원소의 이유

그림은 `measurement/plot_figs_2n.py`가 `../raw/`의 CSV에서 그린다(png, pdf; `../raw`에서 `python3 ../../../plot_figs_2n.py . ../fig`). 그림마다 그린 값은 `../raw/fig_<그림>.csv`에 있다. 그림 안에는 설명 글을 두지 않는다. 이 파일이 caption의 바탕이다. 측정 방법과 표는 `../report/REPORT.md`에 있다.

**공통:**
- **측정 환경:** DeathStarBench hotelReservation(choibar fork 0c51ca2), pod 35개. 16-core 서버 두 대에 나눠 띄웠다.
  - frontend 서버(jet1): frontend pod 10개, mesh control plane(Linkerd, istiod, cilium-operator, OpenTelemetry collector).
  - backend 서버(jet2): 나머지 pod 25개(memcached 3개, MongoDB 6개 포함), Kubernetes control plane.
  - 부하는 세 번째 기계(rapids4)의 wrk2가 DSB 공식 스크립트 `mixed-workload_type_1.lua`로 보냈다.
  - 두 서버 모두 SMT off, core 2.3 GHz 고정(turbo off), uncore 고정, C6·C6P 끔이다.
- **host CPU:** 서버마다 `/proc/stat`의 busy core에서 로그인 세션(`user.slice`)을 뺀 값이다. "both servers"는 두 서버의 합(32 core 중)이다.
- **구성:**
  - "No sidecar"(no sidecar)는 mesh를 쓰지 않는 구성이다.
  - "L7 proxy path only"(L7 경로만)는 mesh마다 L7 proxy 경로만 켠 구성이다. Linkerd, Istio sidecar, Istio ambient는 mTLS가 켜져 있고, Cilium은 Envoy access log를 끈다.
  - "Every supported policy"(정책 모두)는 그 mesh가 지원하는 정책(인가, header 조작, rate limit, access log, metrics, tracing 등)을 모두 켠 구성이다.
  - mesh마다 가장 좋은 worker 설정을 쓴다(REPORT 1절 표, Cilium은 cilium-envoy worker 16개, 2.3절).
- **Istio ambient의 waypoint(replica × worker):** 250 req/s 이하 1 × 2, 500 req/s 1 × 8은 backend 서버(jet2)에 둔다. 1,000 req/s 2 × 4, 1,500–5,500 req/s 4 × 4, 6,000–8,500 req/s 8 × 4, 9,000 req/s부터 12 × 4는 서버마다 반씩 둔다.
- **mesh 색:** Linkerd 파랑, Istio sidecar 주황, Istio ambient 초록, Cilium 노랑, no sidecar 회색이다. 다섯 그림에서 같다.
- **drop, 실패:** drop은 부하 생성기가 정해진 때 보내지 못한 요청, 실패는 응답이 오류인 요청이다. wrk2 출력의 `Socket errors` 중 `timeout` 수는 실패로 세지 않는다(`../raw/README.md`).
- **빈 원:** 요청이 drop됐거나 실패했거나, 성공이 보낸 부하의 95% 미만인 부하다(`../raw/load_curve.csv`의 `status`가 `clean`이 아닌 것). 다섯 그림에서 이 뜻 하나만 쓴다.
  - wrk2는 연결을 유지해서 drop이 없다. 그래서 이 측정의 빈 원은 대부분 wrk2 소켓 오류로 요청 몇 개(점마다 대략 1–15개, 많아야 부하의 0.008%)가 실패한 부하다.
  - 나머지는 곡선 끝에서 성공이 부하의 95% 미만인 부하다. 그린 점 가운데 Istio sidecar L7 14,000–14,500, Istio sidecar 정책 모두 11,500, Cilium 정책 모두 13,000 req/s가 그렇다.
- **최대 처리량:** 실패가 없고 p99가 1 s 아래인 가장 높은 부하다. 다만 실패가 wrk2 소켓 오류(connect·read·write)뿐인 부하는 넣는다(그런 부하에서 실패 비율은 가장 많아야 7.86 × 10⁻⁵ = 0.008%). 이런 부하는 `fig_load`와 `fig_added`에서 빈 원으로 그린다(빈 원은 모든 그림에서 같은 뜻이다: drop·실패가 있거나 성공이 보낸 부하의 95% 미만인 부하).
- **지연 축:** 선형이고 0에서 시작한다. 지연을 재는 동안 profiler는 돌지 않았다.
- **재시작한 점:** 앱 container가 재시작한 점은 어느 그림에도 쓰지 않는다. Linkerd에서만 있었다(REPORT 4.3).

## fig_policy_all

**말하는 것:** 500 req/s에서 no sidecar host는 1.72 core다. L7 경로가 Linkerd +0.76(+44%), Istio sidecar +1.19(+69%), ambient +1.19(+69%), Cilium +0.49 core(+28%)를 더한다. 지원하는 정책을 모두 켜면 host는 no sidecar의 1.78, 1.83, 1.78, 1.64배다.

| 원소 | 이유 |
|---|---|
| 회색 아래 칸 (no sidecar) | 네 막대가 같은 no sidecar host(1.72 core) 위에 쌓인다. 그 위의 칸이 mesh가 더한 몫이다 |
| mesh 색 칸 (+ L7 proxy path) | mesh의 L7 경로만 구성 host에서 no sidecar host를 뺀 값이다. L7 경로가 더하는 CPU의 순서(Istio sidecar = ambient > Linkerd > Cilium)를 보인다. Istio sidecar와 ambient의 차이(0.005 core)는 배포 사이 차이보다 작다(REPORT 4.1) |
| ambient의 ztunnel / waypoint 칸과 % | ambient의 L7 경로가 더하는 CPU를 waypoint pod의 CPU(0.70 core, +41%)와 나머지(0.49 core, +28%)로 나눈다. %는 no sidecar host 대비다(REPORT 4.1). "ztunnel" 칸에는 ztunnel pod(0.47 core, 27%), cgroup에 잡히지 않는 커널 일, 나머지 host CPU의 변화가 들어 있다 |
| 빗금 칸 (+ every supported policy) | 정책을 모두 켠 host에서 L7 경로만 host를 뺀 값이다. 빗금만 써서 채운 L7 칸과 나눈다 |
| 막대 위 1.78x 등 | 정책을 모두 켠 host를 no sidecar host로 나눈 값이다(REPORT 4.1 표) |
| 범례의 네 색 견본 | 칸의 뜻은 채움 모양(회색, 채움, 빗금)이 정하고 색은 mesh다. 그래서 견본에 네 mesh 색을 나란히 둔다 |
| y축 (both servers) | 두 서버의 합이다. 32 core 중의 값이다 |

**뺀 것:**
- **서버별 나눔:** `fig_nodes`에 따로 그렸다.
- **앱 container의 차이:** 막대 위끝은 잰 host 전체라 앱 container를 포함한다. 정책 모두 구성의 앱 container CPU는 L7 경로만보다 +0.02 – +0.08 core 많다. 구성마다 새로 배포했고, 정책 모두에서는 앱 자체의 1% tracing이 켜진다. 따로 칸을 두지 않았다.
- **정책 하나하나의 비용(노드 하나 측정의 Fig. B):** 두 노드에서는 재지 않았다.

## fig_load

**말하는 것:** Cilium 정책 모두를 뺀 모든 곡선은 backend 서버(jet2)가 거의 다 차서 끝난다(측정한 마지막 두 부하의 jet2 idle 0.16–0.47 core, Cilium 정책 모두는 1.33–1.44 core). 최대 처리량은 다음과 같다.
- 위 줄(no sidecar, L7 경로만): no sidecar 35,500, Cilium 18,500, Linkerd 17,500, ambient 15,500, Istio sidecar 13,000 req/s.
- 정책 모두: Linkerd 13,000, ambient 12,000, Cilium 11,000, Istio sidecar 10,000 req/s.

| 원소 | 이유 |
|---|---|
| 두 줄: 위 L7 proxy path only(L7 경로만), 아래 Every supported policy(정책 모두) | 한 칸이 한 구성 묶음의 한 값만 보인다. 아래 줄의 CPU 칸 (e)·(f)는 REPORT 4.3 표의 정책 모두 줄(jet2 / jet1 host, Cilium 정책 모두의 jet2 idle 1.33–1.44 core)을 보인다 |
| (a)·(e) backend server, 축 위끝 16 | 축 끝이 서버의 core 수다. 곡선이 위끝에 붙는 것으로 jet2가 찬 것을 보인다 |
| (b)·(f) frontend server, 축 위끝 16 | jet1은 L7 경로만 곡선에서 13.6 core를 넘지 않는다. jet1이 한계가 아니라는 것을 보인다 |
| (c)·(g) p50, 축 위끝 500 ms | 곡선은 p50이 처음 500 ms에 닿는 부하까지 그린다. 축을 그 높이에서 자르므로 곡선이 위끝으로 나간다. Cilium 정책 모두는 측정한 마지막 부하(13,000 req/s)에서도 p50이 476 ms라, (g)의 곡선이 그 부하에서 축 안에서 끝난다 |
| (d)·(h) p99, 축 위끝 1,000 ms | 같은 규칙이다. 곡선은 p99가 처음 1,000 ms에 닿는 부하까지 그린다 |
| CPU 칸의 곡선 끝 | 그 구성의 p50 칸과 p99 칸 끝 가운데 늦은 부하까지 그린다 |
| x축: 성공한 처리량 | 보낸 부하(500 req/s 간격)마다 wrk2가 성공으로 끝낸 요청/s다. 과부하에서 성공이 보낸 부하보다 처지는 것이 보인다 |
| 여덟 칸이 같은 x축 | 위아래 칸을 바로 비교해, 정책이 최대 처리량을 얼마나 줄이는지 본다. 축은 no sidecar(37,760 req/s)까지라 다른 곡선은 왼쪽 절반에 모이고, 아래 줄 오른쪽은 빈다 |
| 점 | 보낸 부하 하나다. 1,000 req/s 이하는 배포 뒤 낮은 부하부터 차례로 잰 점이다. 그 위는 그 부하를 잰 곡선과 반복의 평균이고, 무릎 근처는 세 번(ambient 정책 모두의 11,000 req/s는 여섯 번)의 평균이다 |
| 빈 원 | 공통의 정의를 따른다. 소켓 오류 부하는 no sidecar(무릎 반복 한 번), Linkerd L7(4단계), ambient, Cilium에 있다. 그래서 Linkerd L7은 1,500 req/s부터 대부분의 점이 빈 원이다 |
| ambient 곡선의 단 | waypoint 설정이 바뀌는 1,500, 6,000, 9,000 req/s에 있다 |
| 범례 | 색 다섯 개와 빈 원 하나가 그림의 모든 표시다 |

**뺀 것:**
- **곡선 끝 뒤의 부하:** 그리지 않는다. `../raw/load_curve.csv`에 모든 부하가 있다.
  - 곡선을 멈추는 규칙은 둘 더 있다. 5% 이상 실패한 부하의 앞, 그리고 바로 아래 부하보다 성공한 요청이 5% 이상 적은 부하(붕괴)의 앞에서 멈춘다. 이 측정에는 둘 다 없다.
- **아래 줄의 no sidecar:** no sidecar에는 정책이 없다. x축이 같아서 위 줄의 no sidecar와 비교한다.

## fig_added

**말하는 것:** mesh가 no sidecar보다 더 쓰는 host CPU(두 서버 합)는 500 req/s에서 다음과 같다.
- L7 경로만: Linkerd +44%, Istio sidecar +69%, ambient +69%, Cilium +28%.
- 정책 모두: Linkerd +78%, Istio sidecar +83%, ambient +78%, Cilium +64%.
- 2,000 req/s 근처(Cilium 정책 모두는 1,500 req/s)에서 가장 크다. L7 경로만 +42 – +98%, 정책 모두 +78 – +113%다.
- 그 위로 줄어서 곡선 끝에서는 L7 경로만 +6 – +24%, 정책 모두 +9 – +34%다.

| 원소 | 이유 |
|---|---|
| y축: 더한 host CPU (%) | (mesh host − no sidecar host) / no sidecar host다. 두 값 모두 같은 보낸 부하에서 잰 두 서버의 합이다. 같은 부하의 no sidecar host는 500 req/s 1.72, 1,000 req/s 3.03, 2,000 req/s 5.48, 3,000 req/s 7.94 core다 |
| x축: 보낸 부하 | 두 구성을 같은 부하에서 빼기 때문에 성공한 처리량이 아니라 보낸 부하를 쓴다 |
| 500 req/s부터 | `../raw/host_added_over_no_sidecar.csv`의 첫 부하이고, `fig_policy_all`과 같은 부하다 |
| (a) L7 경로만, (b) 정책 모두 | 한 칸에 한 구성 묶음을 그린다. 두 칸은 y축을 같이 써서 바로 비교한다 |
| 점 | `fig_load`와 같은 점(같은 평균)이다 |
| 빈 원 | `fig_load`와 같은 뜻이다. 여기서는 모두 wrk2 소켓 오류로 요청 몇 개가 실패한 부하다(그린 점 246개 중 87개). 많아야 부하의 0.008%라 CPU에 영향이 없는 크기여서 남긴다 |
| ambient 곡선의 단 | waypoint 설정이 바뀌는 부하다. 500 req/s는 1 × 8, 1,000 req/s는 2 × 4, 1,500–5,500 req/s는 4 × 4, 6,000–8,500 req/s는 8 × 4, 9,000 req/s부터는 12 × 4다 |

**뺀 것:**
- **5% 이상 실패했거나 성공이 부하의 95% 미만인 부하:** 그 부하에서 mesh는 보낸 요청을 다 처리하지 못해서, 같은 부하의 no sidecar와 같은 일을 한 CPU가 아니다. 이 측정에서는 성공 95% 미만인 부하만 해당한다(공통의 빈 원 항목).
- **서버가 다 찬 부하의 표시:** 한 서버가 15 core 이상(16 core 중)인 부하에서는 그 서버가 더 쓸 수 있는 CPU가 1 core 아래다. 빈 원과 뜻이 섞이지 않도록 그림에는 표시하지 않는다(`../raw/host_added_over_no_sidecar.csv`의 `a_node_15_cores_or_more`). 그런 첫 부하는 아래와 같다.
  - L7 경로만: Linkerd 13,000, Istio sidecar 10,500, ambient 9,500, Cilium 14,000 req/s.
  - 정책 모두: Linkerd 9,000, Istio sidecar 8,500, ambient 8,500, Cilium 10,000 req/s.
- **no sidecar 선:** 기준이라 y = 0이다.

## fig_alternatives

**말하는 것:** 500 req/s에서 proxy container의 CPU(두 서버 합)는 Istio sidecar가 1.21 core다. Linkerd는 0.82(−32%), ambient는 1.17(−4%), Cilium은 0.52 core(−57%)다.

| 원소 | 이유 |
|---|---|
| 줄 = mesh, Istio sidecar가 맨 위 | 기준은 모든 pod에 Envoy sidecar를 두는 Istio sidecar다. 아래 줄은 그것을 줄이는 대안이다. Linkerd는 더 가벼운 sidecar proxy, ambient는 공유 proxy(L4 ztunnel, L7 waypoint), Cilium은 L4를 eBPF로 하고 L7은 노드마다 공유하는 proxy 하나로 한다 |
| 진한 칸 / 옅은 칸 | proxy container의 user 시간과 커널 시간이다. REPORT 4.2 표가 둘을 나눠 인용한다(ztunnel은 커널 시간이 user보다 크다) |
| 칸 위의 이름 (sidecars, ztunnel, waypoint, cilium-envoy) | 막대가 세는 proxy container의 종류다. ambient는 두 종류라 칸이 둘이다 |
| 칸 안의 숫자 | user와 커널의 core다(REPORT 4.2 표) |
| 줄 끝의 굵은 숫자와 (%) | 그 mesh의 모든 proxy container의 합이다. 괄호는 Istio sidecar 대비 변화다. ambient가 −4%로 작은 것은 REPORT 4.2가 노드 하나 측정과 비교해 설명한다 |
| 범례의 네 색 견본 | 칸의 뜻은 진하기가 정하고 색은 mesh다 |
| x축 0–2 core | 막대와 줄 끝 숫자, 범례가 한 축에 들어가는 폭이다(`../raw/plot_settings.csv`의 `fig_alternatives_xmax`) |

**뺀 것:**
- **호출 하나가 지나는 proxy 수:** sidecar 2개(보내는 쪽과 받는 쪽), ztunnel 2개, waypoint 1개, cilium-envoy 1개다(`../raw/proxy_cpu_r500.csv`의 `passes_per_call`). 그림의 막대 길이를 읽는 데는 필요 없어서 여기에만 둔다.
- **서버별 값:** `../raw/proxy_cpu_r500.csv`의 `*_jet2`, `*_jet1` 열에 있다.
- **proxy container 밖의 CPU:** mesh node agent, control plane, Cilium의 eBPF datapath는 proxy container가 아니다. 이것들은 host CPU(`fig_policy_all`)에는 들어 있다.

## fig_nodes

**말하는 것:** 500 req/s에서 L7 경로가 더하는 host CPU는 네 mesh 모두에서 대부분 jet2에 떨어진다.
- sidecar mesh: 68%가 jet2(pod 25개)에 떨어진다. Linkerd는 jet1 0.24 / jet2 0.52, Istio sidecar는 0.38 / 0.81 core다.
- ambient: waypoint(1 × 8)가 jet2에 있어서 90%가 jet2다(0.11 / 1.07).
- Cilium: 75%가 jet2다(0.12 / 0.37).

| 원소 | 이유 |
|---|---|
| mesh마다 막대 두 개: 옅은 = frontend server (jet1), 진한 = backend server (jet2) | 한 mesh의 L7 경로가 더하는 CPU가 어느 서버에 떨어지는지 한 쌍 안에서 비교한다 |
| 막대 높이 | 그 서버의 L7 경로만 host CPU에서 그 서버의 no sidecar host CPU를 뺀 값이다. 같은 부하다 |
| 막대 위 숫자 | REPORT 4.1 표의 jet1 / jet2 값이다 |
| 범례의 네 색 견본 | 막대의 뜻(서버)은 진하기가 정하고 색은 mesh다 |

**뺀 것:**
- **두 서버의 합:** `fig_policy_all`에 있다.
- **정책 모두의 서버별 값:** 이 그림은 L7 경로만 다룬다. 값은 `../raw/host_policy_all_r500.csv`의 `all_policies_host_cores_jet*`에 있다.
