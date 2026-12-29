# fig: 그림마다 말하는 것과 원소의 이유

그림은 `measurement/plot_figs.py`가 `../raw/`의 CSV에서 그린다(png, pdf; `../raw`에서 `python3 ../../plot_figs.py . ../fig`). 그림 안에는 설명 글을 두지 않는다. 이 파일이 caption의 바탕이다. 측정 방법과 표는 `../report/REPORT.md`에 있다. 그림마다 그린 값은 `../raw/fig_<그림>.csv`(그림을 그릴 때 `plot_figs.py`가 쓴다), 그림의 입력과 점을 고르는 규칙은 `../raw/README.md`에 있다.

**공통:**
- **측정 환경:** Online Boutique v0.10.7, pod 26개를 16-core 서버 한 대(jet2)에 띄웠다.
  - pod: frontend 6, productcatalog 3, recommendation 8, currency 2, cart·ad·checkout·shipping·email·payment·redis 1개씩
  - 부하 생성기 k6(고정 도착률)와 mesh control plane은 jet1에 있다.
  - 두 서버 모두 SMT off, core 2.3 GHz 고정(turbo off), uncore 고정, C6·C6P 끔이다.
- **host CPU:** jet2의 `/proc/stat` busy core에서 로그인 세션(`user.slice`)을 뺀 값이다(16 core 중). 관리 프로세스(containerd, kubelet, Kubernetes control plane, mesh agent)도 들어 있다. 점마다 부하를 건 뒤 2.5–10 s의 평균이다.
- **구성:**
  - "No sidecar"(보고서의 no sidecar)는 mesh를 쓰지 않는 구성이다.
  - "L7 proxy path only"(보고서의 L7 경로만)는 mesh마다 L7 proxy 경로만 켠 구성이다. Linkerd, Istio sidecar, Istio ambient는 mTLS가 켜져 있고, Cilium은 Envoy access log를 끈다.
  - "Every supported policy"(보고서의 정책 모두)는 그 mesh가 지원하는 정책(인가, header 조작, rate limit, access log, metrics, tracing 등)을 모두 켠 구성이다.
  - mesh마다 가장 좋은 worker 설정을 쓴다: Linkerd proxy worker 1, Istio sidecar concurrency 1, ztunnel worker 8, cilium-envoy worker 16(REPORT 1절).
- **Istio ambient의 waypoint(replica × worker):** 250 req/s 이하 1 × 2, 500 req/s 1 × 8, 1,000 req/s 이상 2 × 4.
- **mesh 색:** Linkerd 파랑, Istio sidecar 주황, Istio ambient 초록, Cilium 노랑, no sidecar 회색이다. 다섯 그림에서 같다.
- **drop과 실패, 부하와 처리량:** drop은 k6가 정해진 때 보내지 못한 요청(dropped iterations), 실패는 응답이 오류인 요청이다. 보낸 부하(offered load)는 k6가 보낸 frontend 요청의 req/s, 성공 처리량(achieved throughput)은 성공으로 끝난 요청의 req/s다.
- **빈 원:** 요청이 drop됐거나 실패했거나, 성공이 보낸 부하의 95% 미만인 부하다(`../raw/load_curve.csv`의 `status`가 `clean`이 아닌 것). 다섯 그림에서 이 뜻 하나만 쓴다. OB에서 그린 빈 원은 모두 k6가 요청을 보내지 못한(drop) 부하다.
- **지연 축:** 선형이고 0에서 시작한다. 지연은 k6가 잰 frontend 요청의 응답 시간이고(실패한 요청 포함), 지연을 재는 동안 profiler는 돌지 않았다.

## fig_policy_all

**말하는 것:** 500 req/s에서 no sidecar host는 4.25 core다. L7 경로가 Linkerd +2.72(+64%), Istio sidecar +4.00(+94%), ambient +3.46(+81%), Cilium +1.58 core(+37%)를 더한다. 지원하는 정책을 모두 켜면 host는 no sidecar의 2.02, 2.17, 1.99, 1.75배다(REPORT 3.1).

| 원소 | 이유 |
|---|---|
| 회색 아래 칸 (No sidecar) | 네 막대가 같은 no sidecar host(4.25 core) 위에 쌓인다. 그 위의 칸이 mesh가 더한 몫이다 |
| mesh 색 칸 (+ L7 proxy path) | mesh의 L7 경로만 구성의 host에서 no sidecar host를 뺀 값이다. L7 경로 비용의 순서(Istio sidecar > ambient > Linkerd > Cilium)를 보인다 |
| ambient의 ztunnel / waypoint 칸과 % | ambient의 L7 경로를 waypoint pod의 CPU(1.86 core, +44%)와 나머지(1.60 core, +38%)로 나눈다. %는 no sidecar host 대비다(REPORT 3.1). "ztunnel" 칸에는 ztunnel pod(1.22 core, 29%), cgroup에 잡히지 않는 kernel 일, 나머지 host CPU의 변화가 들어 있다 |
| 빗금 칸 (+ every supported policy) | 정책을 모두 켠 host에서 L7 경로만 구성의 host를 뺀 값이다. 빗금만 써서 채운 L7 칸과 나눈다 |
| 막대 위 2.02x 등 | 정책을 모두 켠 host를 no sidecar host로 나눈 값이다(REPORT 3.1 표) |
| 범례의 네 색 견본 | 칸의 뜻은 채움 모양(회색, 채움, 빗금)이 정하고 색은 mesh다. 그래서 견본에 네 mesh 색을 나란히 둔다 |
| y축 위끝 | 가장 높은 막대의 1.12배다. 범례 아래에 배수 글자가 들어갈 자리다 |

**뺀 것:**
- **앱 container의 차이:** 막대 위끝은 잰 host 전체라 앱 container를 포함한다. 정책 모두 구성의 앱 container CPU는 L7 경로만 구성보다 +0.23 – +0.32 core 많다(`host_policy_all_r500.csv`의 `all_policies_app_change_cores`). 구성마다 새로 배포했고, 정책 모두에서는 OB 자체의 1% tracing이 켜진다. 따로 칸을 두지 않았다.
- **정책 하나하나의 비용:** `fig_policy_cost_r500`에 있다.

## fig_policy_cost_r500

**말하는 것:** 500 req/s에서 비용은 정책보다 경로에서 나온다(REPORT 3.2).
- 경로: L4 경로가 no sidecar host의 +9%(Cilium) – +47%, L7 경로가 +37 – +94%를 더한다.
- 정책 하나로 잡음보다 크게 더하는 것은 대부분 요청마다 일을 하는 정책이다: access log(+4 – +29%, Linkerd +20%, Cilium +29%), route regex 50개(+4 – +17%), tracing(Istio sidecar +7%, ambient +4%), Istio sidecar의 mTLS(+5%). L4 정책은 모두 잡음 안이다.
- 규칙만 확인하는 L7 정책 일곱 가지는 대부분 잡음 안이다. 잡음을 넘는 것은 Istio sidecar의 L7 인가(+5%), route regex 하나(+4%), retry(+4%)다.
- 정책을 모두 켜면 Linkerd +32%, Istio sidecar +16%, ambient +10%, Cilium +33%다.

| 원소 | 이유 |
|---|---|
| 열 = mesh | 같은 정책의 비용을 mesh끼리 나란히 본다 |
| L4 proxy path, L7 proxy path 줄 | 그 mesh의 L4 경로만 켠 구성 또는 L7 경로만 구성의 host에서 no sidecar host를 뺀 값이다. 정책 줄과 같은 단위로 두어 경로와 정책의 크기를 비교한다. Cilium에는 L4 proxy가 없어서 L4 경로는 eBPF datapath뿐이다 |
| 묶음 제목 "L4 policies" | L4 경로 위에 정책 하나를 켠 비용이다 |
| 묶음 제목 "L7 policies that work on every request" | 요청마다 일을 하는 정책이다(로그 쓰기, trace, 요청 수 세기, 패턴 50개 맞추기, 암호화). REPORT 3.2의 "크게 더하는 정책"이 이 묶음이다 |
| 묶음 제목 "L7 policies that only check a rule" | 요청마다 규칙 하나만 확인하는 정책이다. 잡음의 폭을 이 묶음의 칸에서 구한다 |
| "L7: every supported policy" 줄 | 지원하는 L7 정책을 모두 한 번에 켠 비용이다 |
| 칸의 숫자 | 더한 core ÷ no sidecar host(4.25 core) × 100이다. 위의 단위 줄이 이 분모를 적는다. 정책 줄은 그 정책을 켠 구성과 끈 구성의 (host − 앱 container) 차이다. 앱 자신의 일과 OB 자체 tracing은 세지 않는다. Cilium의 request metrics 줄은 access log를 켠 설치에 metrics를 더한 차이다 |
| 칠한 칸 / 칠하지 않은 칸 | 칠한 칸은 잡음보다 큰 비용이다. 칠한 색은 어느 mesh의 색도 아닌 회색이다. 열이 mesh라 mesh 색(옅게 한 것도)은 그 mesh로 읽힌다. 잡음은 규칙만 확인하는 L7 정책 칸들의 2 표준편차, 0.15 core(3.6%)다(범례). 0 아래 값도 칠하지 않는다. 정책을 켜서 CPU가 줄 까닭이 없어서 잡음으로 본다 |
| 칸 안의 글자 | 숫자가 없는 까닭이다. `always on`은 끌 수 없어서 따로 재지 못한 것, `none`은 그 mesh에 그 정책이 없는 것, `no API`는 ambient에 local rate limit API가 없는 것, `node-wide only`는 Cilium의 retry가 노드 전체 설정뿐인 것이다. `its authz rule is a regex`: Cilium의 L7 인가 규칙이 이미 path를 regex로 맞춰서, regex 하나짜리 구성이 인가 구성과 같다 |
| 범례 두 칸 | 칠한 칸과 칠하지 않은 칸의 뜻이다 |

**뺀 것:**
- **칸 색의 진하기:** 칸의 숫자와 같은 정보라 한 색만 쓴다. 칠함은 "잡음보다 큼" 하나만 뜻한다.
- **Cilium의 mTLS:** Cilium에는 mTLS가 없어서 `none`이다.
- **250, 1,000 req/s의 같은 표:** `../scripts/ana/policy_cost.py`가 출력한다.

## fig_load

**말하는 것:** 모든 곡선은 host가 다 차서 drop이 난다(host 15.3–15.9 core). 예외는 Cilium 정책 모두로, host가 13 core에서 멈추고 2,000 req/s에서 drop이 난다(REPORT 3.3). 최대 처리량(drop·실패가 없고 p99가 1초 아래인 가장 높은 부하; 이 측정에서는 drop이 없는 가장 높은 부하와 같다)은 다음과 같다.
- L7 경로만: no sidecar 7,000, Cilium 3,500, ambient 3,250, Linkerd 3,000, Istio sidecar 2,500 req/s. mesh는 no sidecar의 36–50%다.
- 정책 모두: ambient 2,500, Linkerd 2,250, Istio sidecar 2,000, Cilium 1,750 req/s.

| 원소 | 이유 |
|---|---|
| 두 줄: 위 L7 경로만, 아래 정책 모두 | 한 칸이 한 구성 묶음의 한 값만 보인다. 아래 줄의 CPU 칸 (d)는 REPORT 3.3 표의 정책 모두 줄(최대 처리량에서 host 15.32–15.63, Cilium 13.07 core)을 보인다 |
| (a)·(d) host CPU, 축 위끝 16 | 축 끝이 서버의 core 수다. 곡선이 위끝에 붙는 것으로 host가 찬 것을 보인다. (d)의 Cilium 곡선은 13 core 근처에서 평평하다 |
| (b)·(e) p50, 축 위끝 500 ms | 곡선은 p50이 처음 500 ms에 닿는 부하까지 그린다. 축을 그 높이에서 자르므로 모든 곡선이 위끝으로 나간다 |
| (c)·(f) p99, 축 위끝 1,000 ms | 같은 규칙이다. 곡선은 p99가 처음 1,000 ms에 닿는 부하까지 그린다. Linkerd L7만 3,500 req/s(p99 887 ms)에서 위끝 아래로 끝난다(아래 "뺀 것") |
| CPU 칸의 곡선 끝 | 그 구성의 p50 칸과 p99 칸 끝 가운데 늦은 부하까지 그린다 |
| x축: 성공 처리량 | 보낸 부하(250 req/s 간격)마다 성공으로 끝난 요청/s다. 과부하에서 성공이 보낸 부하보다 처지는 것이 보인다. Istio sidecar 정책 모두는 과부하에서 요청을 곧바로 실패로 돌려보내므로, 완료한 요청으로 세면 처리량이 커 보인다 |
| 여섯 칸이 같은 x축 | 위아래 칸을 바로 비교해, 정책이 최대 처리량을 얼마나 줄이는지 본다. 아래 줄 오른쪽이 비는 것은 그 때문이다 |
| 점 | 보낸 부하 하나다. 1,000 req/s 이하는 배포 뒤 낮은 부하부터 차례로 잰 점이다(1,000 req/s는 정책 측정, 100·250 req/s는 저부하 측정). 그 위는 그 부하를 잰 곡선과 무릎 반복의 평균이고, 무릎 근처는 2–3번의 평균이다 |
| 빈 원 | 처음 drop이 난 부하는 L7 경로만에서 no sidecar 7,250, Linkerd 3,250, Istio sidecar 2,750, ambient 3,500, Cilium 3,750 req/s다. 정책 모두는 Linkerd 2,500, Istio sidecar 2,250, ambient 2,750, Cilium 2,000 req/s다 |
| 줄 제목 | 그 줄의 구성 묶음이다 |
| 범례 | 색 다섯 개와 빈 원 하나가 그림의 모든 표시다 |

**뺀 것:**
- **Linkerd L7의 3,750 req/s와 그 위:** 3,750 req/s에서 성공 처리량이 3,500 req/s보다 12% 적다(2,983 대 3,406 req/s; 따로 배포한 세 번 모두). 곡선을 멈추는 규칙(바로 아래 부하보다 성공이 5% 이상 적은 부하)에 걸려 3,500 req/s에서 끝난다. 그 부하의 p99는 12.9 s다. 원인은 REPORT 3.3.1에 있다.
- **5% 이상 실패한 부하와 그 위:** Istio sidecar 정책 모두의 2,750 req/s부터다(`load_curve.csv`의 `status` `failed`. 그 부하의 첫 측정에서는 요청의 81%가 실패했다). 그 지연은 대부분 오류 응답의 지연이다. 이 곡선은 p50, p99 모두 2,500 req/s에서 이미 끝값에 닿아 그림은 같다.
- **곡선 끝 뒤의 부하:** 그리지 않는다. `../raw/load_curve.csv`에 잰 모든 부하가 있고, 그린 점은 `../raw/fig_load.csv`에 있다.
- **아래 줄의 no sidecar:** no sidecar에는 정책이 없다. x축이 같아서 위 줄의 no sidecar와 비교한다.
- **CPU 칸의 16 core 기준선:** 축 위끝이 16이라 따로 긋지 않는다.

## fig_added

**말하는 것:** mesh가 no sidecar보다 더 쓰는 host CPU는 500 req/s에서 다음과 같다.
- L7 경로만: Linkerd +64%, Istio sidecar +94%, ambient +81%, Cilium +37%.
- 정책 모두: Linkerd +102%, Istio sidecar +117%, ambient +99%, Cilium +75%.
- 부하가 오를수록 줄어서, 마지막 clean 부하에서는 L7 경로만 +4 – +18%, 정책 모두 +12 – +28%다. 그동안 mesh의 host는 16 core 가까이에서 멈추고 no sidecar host는 계속 는다(같은 부하의 no sidecar host는 500 req/s 4.25, 1,000 req/s 8.45, 2,000 req/s 12.23, 3,000 req/s 14.23 core).

| 원소 | 이유 |
|---|---|
| y축: 더한 host CPU (%) | (mesh host − no sidecar host) / no sidecar host다. 두 값 모두 같은 보낸 부하에서 잰 값이다 |
| x축: 보낸 부하 | 두 구성을 같은 부하에서 빼기 때문에 성공 처리량이 아니라 보낸 부하를 쓴다 |
| 500 req/s부터 | `host_added_over_no_sidecar.csv`의 첫 부하이고, `fig_policy_all`과 같은 부하다. 정책 모두 구성은 500 req/s부터만 쟀다 |
| (a) L7 경로만, (b) 정책 모두 | 한 칸에 한 구성 묶음을 그린다. 두 칸은 y축을 같이 써서 바로 비교한다 |
| 점 | `fig_load`와 같은 점(같은 평균)의 host CPU다 |
| 범례 | 색 네 개가 그림의 모든 표시다. 그린 점이 모두 clean이라 빈 원은 없다 |

**뺀 것:**
- **drop된 부하와 5% 이상 실패한 부하:** 그 부하에서 mesh는 보낸 요청을 다 처리하지 못해서, 같은 부하의 no sidecar와 같은 일을 한 CPU가 아니다. 그래서 곡선은 처음 drop이 난 부하(`fig_load`의 빈 원 항목과 같은 부하) 바로 아래에서 끝난다. 요청 몇 개(5% 미만)만 실패하고 drop이 없는 부하는 빈 원으로 그리는데(`measurement/dsb-patch`), OB에는 그런 부하가 없다. drop 없이 요청이 실패한 부하는 Istio sidecar 정책 모두의 3,250, 4,250 req/s 둘이고, 실패가 78%, 77%다.
- **host가 다 찬 부하의 표시:** mesh의 host가 15 core 이상(16 core 중)인 부하에서는 mesh가 더 쓸 수 있는 CPU가 1 core 아래다. 빈 원과 뜻이 섞이지 않도록 그림에는 표시하지 않는다(`host_added_over_no_sidecar.csv`의 `mesh_host_15_cores_or_more`). 그런 첫 부하는 아래와 같다.
  - L7 경로만: Linkerd 2,250, Istio sidecar 1,750, ambient 2,500, Cilium 2,500 req/s.
  - 정책 모두: Linkerd 1,750, Istio sidecar 1,500, ambient 2,000 req/s. Cilium 정책 모두는 13 core 근처에서 멈춰 그런 부하가 없다.
- **no sidecar 선:** 기준이라 y = 0이다.

## fig_alternatives

**말하는 것:** 500 req/s에서 proxy container의 CPU는 Istio sidecar가 3.66 core다. Linkerd는 2.42(−34%), ambient는 3.08(−16%), Cilium은 1.49 core(−59%)다(REPORT 3.4).

| 원소 | 이유 |
|---|---|
| 줄 = mesh, Istio sidecar가 맨 위 | 기준은 모든 pod에 Envoy sidecar를 두는 Istio sidecar다. 아래 줄은 그것을 줄이는 대안이다. Linkerd는 더 가벼운 sidecar proxy, ambient는 공유 proxy(L4 ztunnel, L7 waypoint), Cilium은 L4를 eBPF로 하고 L7은 per-node proxy(노드마다 하나인 cilium-envoy)로 한다 |
| 진한 칸 / 옅은 칸 | proxy container의 user 시간과 kernel 시간이다. REPORT 3.4 표가 둘을 나눠 인용한다(ztunnel은 kernel 시간이 user보다 크다) |
| 칸 위의 이름 (sidecars, ztunnel, waypoint, cilium-envoy) | 막대가 세는 proxy container의 종류다. ambient는 두 종류라 칸이 둘이다 |
| 칸 안의 숫자 | user와 kernel의 core다(REPORT 3.4 표) |
| 줄 끝의 굵은 숫자와 (%) | 그 mesh의 모든 proxy container의 합이다. 괄호는 Istio sidecar 대비 변화다 |
| 범례의 네 색 견본 | 칸의 뜻은 진하기가 정하고 색은 mesh다 |
| x축 0–5 core | 막대와 줄 끝 숫자, 범례가 한 축에 들어가는 폭이다(`../raw/plot_settings.csv`의 `fig_alternatives_xmax`) |

**뺀 것:**
- **호출 하나가 지나는 proxy 수:** sidecar 2개(보내는 쪽과 받는 쪽), ztunnel 2개, waypoint 1개, cilium-envoy 1개다(`proxy_cpu_r500.csv`의 `passes_per_call`). REPORT 3.4가 ambient와 Cilium의 차이를 설명할 때 쓴다. 막대 길이를 읽는 데는 필요 없어서 여기에만 둔다.
- **proxy container 밖의 CPU:** mesh node agent, control plane, Cilium의 eBPF datapath는 proxy container가 아니다. 이것들은 host CPU(`fig_policy_all`)에는 들어 있다.
