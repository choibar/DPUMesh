# raw: 두 노드 client/server 측정 데이터

Istio의 공식 benchmark pod(Fortio)로 client pod는 jet1, server pod는 jet2에 두고, mesh 구조마다 두 서버의 CPU를 잰 데이터다(설계 `../DESIGN.md`). 이 폴더의 CSV만으로 `../fig`의 그림을 다시 그린다.

```
python3 ../../../plot_figs_cs2n.py . ../fig      # matplotlib 필요
```

그림을 그리면 그림마다 그린 값이 이 폴더의 `fig_<그림>.csv`로 써진다.

- **실험 조건:** `conditions.csv`에 모두 있다. 서버 두 대와 각자 맡은 일, 경로, CPU 설정(측정 시작 때 읽은 값), Kubernetes와 mesh 버전·설정, 부하 크기마다 쓴 ambient waypoint, 앱과 pod 수, Fortio 명령, 점 하나의 측정 구간, host CPU의 정의.
- **host CPU:** 서버마다 `/proc/stat`의 busy core에서 로그인 세션(`user.slice`)을 뺀 값이다. 그림의 host는 두 서버의 합이다.
- **다시 잰 점:** 어느 서버든 점의 CPU 구간에 로그인 세션과 다른 사용자 pod가 0.3 core 이상이면 그 점을 다시 쟀다. 처음 것은 `busy_attempt = yes`로 남아 있고 그림에는 쓰지 않는다.
- **그림에 쓰는 점:** 본 측정(`part`가 `main`으로 시작)에서 `busy_attempt = no`이고 CPU 구간이 조용한 점 가운데, 실패한 호출이 없고, `ActualQPS`가 보낸 부하의 99% 이상이고, container가 재시작하지 않은 점이다(`export_cs2n.py`의 `usable`). 그림의 입력(`host_policy_all_r5000.csv`, `host_added_by_node_r5000.csv`, `load_curve.csv`의 더한 값)은 이 점들로만 만든다. 이 측정에서는 본 측정의 135점이 모두 이 조건을 지킨다(`load_curve.csv`의 `in_figures`가 모두 `yes`, 실패 0, 보낸 부하의 99.2–99.9%). 그래서 그림에서 빠진 점이 없고, 그림에 빈 원(실패하거나 95% 미만을 낸 부하)이 없다.

## 파일

값은 모두 잰 값, 또는 잰 값에서 계산한 값을 반올림 없이 그대로 적었다. `export_cs2n.py`(`../scripts/overhead/`)가 결과 폴더에서 `fig_*.csv`가 아닌 파일들을 만들고, `fig_*.csv`는 `plot_figs_cs2n.py`가 그림을 그리면서 쓴다.

| 파일 | 왜 있나 |
|---|---|
| `README.md` | 이 파일. 파일과 열의 뜻, 그림이 무엇을 읽는지 |
| `conditions.csv` | 실험 조건(서버, 경로, CPU 설정, 버전, 부하 명령, 측정 구간). 그림과 보고서의 조건 문장의 출처 |
| `points.csv` | 측정 점마다 잰 값 전부(0a, 0b, 0c, 본 측정, 다시 재기 전의 점 포함). 보고서 2절(0b, 0c의 결정)과 3절의 출처이고, 그림의 입력을 다시 계산할 수 있는 원본 |
| `cpu.csv` | 측정 점 × container 하나의 CPU. `points.csv`의 앱·proxy·노드 agent·control plane 합이 어느 container에서 왔는지 보인다 |
| `host_policy_all_r5000.csv` | `fig_policy_all`(Fig. A)의 입력: 5,000 calls/s의 no sidecar, L7 경로만, 정책 모두의 host |
| `host_added_by_node_r5000.csv` | `fig_nodes`(Fig. E)의 입력: 5,000 calls/s에서 L7 경로가 서버마다 더한 host와 그 부분 |
| `load_curve.csv` | `fig_load`(Fig. L)의 입력과, 보고서 3.3–3.5절 표(no sidecar host, 호출 하나씩, 5,000 calls/s 지연)의 값 |
| `fig_policy_all.csv`, `fig_nodes.csv`, `fig_load.csv` | 그림마다 그린 값(아래 "그림이 그린 값") |

`export_cs2n.py`는 그림에서 뺀 점의 목록 `excluded.txt`도 쓴다. 이 측정에서는 비어 있고, 같은 내용이 `load_curve.csv`의 `in_figures` 열에 있어 두지 않는다.

## 측정값

**`points.csv`** (측정 점 하나에 한 줄)

| 열 | 뜻 |
|---|---|
| `part` | 단계와 결과 하위 폴더: `check`(0a, 경로 확인), `cap/s<N>`(0b, server pod N개로 가장 무거운 점), `cap/s3-r2`, `cap/s3-r3`(0b, server pod 3개를 새로 배포해 다시 잰 것), `cap/s1/amb-ab-4x4`(0b, ambient, waypoint 4 × 4 서버마다 반씩), `wp/amb-<위치>-<R>x<W>`(0c, waypoint 크기·위치), `main`(본 측정; ambient는 `main/amb-<위치>-<R>x<W>`) |
| `config`, `mesh` | 구성 키(이름과 달라도 그대로 둔다): `N0-nosidecar` no sidecar(mesh를 쓰지 않는 구성), `L2-l7`·`I2-l7`·`A2-l7`·`C2-l7` Linkerd·Istio sidecar·Istio ambient·Cilium의 L7 경로만(L7 proxy path only: L7 proxy 경로만 켠 구성, 짧게 L7), `L2all-all`·`I2all-all`·`A2all-all`·`C2all-all` 같은 mesh의 정책 모두(Every supported policy: 그 mesh가 지원하는 정책을 모두 켠 구성, 짧게 All). mesh: 그림의 이름(`No sidecar`, `Linkerd`, `Istio sidecar`, `Istio ambient`, `Cilium`) |
| `size_bytes`, `rate_cps` | 메시지 크기(요청 = 응답, payload byte), 보낸 부하(offered load, calls/s; `one`은 호출 하나씩: client pod 하나, 연결 하나, `-qps 0`) |
| `busy_attempt`, `quiet` | 다시 재기 전의 점인가, CPU 구간이 조용했나(두 서버 모두 로그인 세션+다른 사용자 pod < 0.3 core) |
| `restarted_containers` | 점을 재는 동안 `fortio` namespace(Fortio pod와 그 sidecar, waypoint)에서 재시작한 container 수. 모든 점에서 0 |
| `servers`, `clients`, `conns_per_client` | server pod 수, client pod 수, client pod마다의 연결 수 |
| `waypoint`, `waypoint_place` | ambient waypoint(replica × worker)와 위치(`a` jet2, `b` jet1, `ab` 서버마다 하나씩) |
| `achieved_cps`, `rate_ratio` | Fortio가 실제로 낸 calls/s(client pod들의 `ActualQPS` 합), 보낸 부하 대비 비율 |
| `calls`, `errors`, `fail_rate` | 호출 수, 실패한 호출 수, 실패 비율 |
| `p50_ms` … `max_ms` | 지연(client pod들의 histogram을 합쳐 Fortio의 방식으로 계산; 10 µs 단위 histogram) |
| `host_both`, `app_both`, `proxy_both` | 두 서버 합: host, 앱 container, proxy container(sidecar, ztunnel, waypoint, cilium-envoy) |
| `<값>_jet2`, `<값>_jet1` | 서버마다: `host`(busy − 로그인 세션), `busy`(`/proc/stat` busy core, 로그인 세션 포함), `idle`(온라인 CPU − busy), `login`(`user.slice`), `other_pods`(다른 사용자 pod), `app`, `proxy`, `node_agents`(istio-cni, cilium-agent), `control_plane`(그 서버의 mesh control plane pod) |
| `proxy_cores_by_kind_node` | `{종류@서버: core}` |
| `proxy_thread_max`, `proxy_thread_where` | 가장 바쁜 proxy thread(core)와 그 pod/thread@서버 |
| `app_thread_max`, `app_thread_where` | 가장 바쁜 앱 thread(Fortio client·server) |
| `nic_pkts_per_call_<서버>`, `nic_rx_mbps_<서버>`, `nic_tx_mbps_<서버>` | 서버 사이 NIC(BlueField PF0)의 호출당 패킷, 수신·송신 Mbit/s |
| `path` | 원본 점 폴더(`microservices-demo/mesh-bench/results/` 아래) |

**`cpu.csv`** (측정 점 × 서버 × container 하나에 한 줄; 점 열은 `points.csv`와 같다)

| 열 | 뜻 |
|---|---|
| `part`, `config`, `size_bytes`, `rate_cps`, `busy_attempt` | 어느 점인가 |
| `node`, `pod`, `container` | 서버, pod, container 이름 |
| `role` | `app`: `fortio` namespace의 Fortio pod container(`captured`, `uncaptured`, `shell`). `sidecar`: proxy container(Fortio pod의 `linkerd-proxy`·`istio-proxy`, waypoint pod, ztunnel, cilium-envoy). `meshctl`: 노드 agent(istio-cni, cilium-agent). `meshcp`: mesh control plane pod의 container(istiod, Linkerd control plane, cilium-operator, OpenTelemetry collector; 이 pod들에 주입된 `linkerd-proxy`도 여기). `other`: 다른 사용자 pod |
| `kind` | proxy의 종류(`sidecar`, `waypoint`, `ztunnel`, `cilium-envoy`), agent·control plane의 이름, 다른 사용자 pod의 namespace/pod |
| `cores`, `user_cores`, `kernel_cores` | CPU 구간(시작 후 2.5–10 s)의 cgroup CPU 사용량(core): 전체, user, 커널 |

`points.csv`의 서버별 `app`, `proxy`, `node_agents`, `control_plane`은 이 표의 `role`이 `app`, `sidecar`, `meshctl`, `meshcp`인 줄의 `cores` 합이다.

## 그림의 입력

모두 위 "그림에 쓰는 점"에서 만든다. "더한 값"은 같은 크기·부하에서 잰 구성의 값 − no sidecar(`N0-nosidecar`)의 값이다.

**`host_policy_all_r5000.csv`** (크기 × mesh 하나에 한 줄, 5,000 calls/s): `fig_policy_all`이 모든 줄을 그린다.

| 열 | 그림에서 |
|---|---|
| `size_bytes`, `mesh`, `rate_cps` | 칸(크기)과 막대(mesh). `rate_cps`는 그림 제목의 부하 |
| `no_sidecar_host_both` | 칸 제목의 no sidecar 값과 % 라벨의 분모 |
| `l7_added_jet1`, `l7_added_jet2` | 위 줄 (a)–(c) 막대의 옅은 칸(jet1), 진한 칸(jet2) |
| `all_added_jet1`, `all_added_jet2` | 아래 줄 (d)–(f) 막대의 옅은 칸, 진한 칸 |
| `l7_host_both`, `all_host_both` | 막대 위 라벨: `<구성>_host_both − no_sidecar_host_both`(core)와 그것을 `no_sidecar_host_both`로 나눈 % |
| `no_sidecar_host_jet2`, `no_sidecar_host_jet1` | 그리지 않는다. 서버별 더한 값의 기준(`<구성>_added_<서버>` = 그 서버의 구성 host − 이 값) |
| `l7_waypoint`, `all_waypoint` | 그리지 않는다. ambient 막대를 잰 waypoint(`../fig/README.md`에 적었다) |

**`host_added_by_node_r5000.csv`** (크기 × mesh × 서버 하나에 한 줄, 5,000 calls/s, L7 경로만): `fig_nodes`가 모든 줄을 그린다. 부분은 `export_cs2n.py`의 `comp`가 서버마다 나눈다(L7 경로만 구성의 값 − no sidecar의 값).

| 열 | 그림에서 | 무엇인가 |
|---|---|---|
| `size_bytes`, `node` | 칸(줄 = 크기, 열 = 서버) | |
| `mesh`, `rate_cps` | 막대, 그림 제목의 부하 | |
| `added_proxy` | mesh 색 칸 | `cpu.csv`의 `role = sidecar` container 합 |
| `added_app` | 옅은 회색 칸 | `role = app` container 합(Fortio client 또는 server) |
| `added_agents_control_plane` | 진한 회색 칸 | `role = meshctl`과 `meshcp` container 합 |
| `added_rest` | 아주 옅은 회색 칸 | host − 위 셋. cgroup에 잡히지 않는 커널 일, `system.slice`(containerd, kubelet), Kubernetes control plane과 kube-system·kube-flannel pod, 다른 사용자 pod(`role = other`; 본 측정에서 두 서버 합 0.013 core 이하) |
| `added_host` | 검은 가로선과 막대 위 숫자 | 그 서버의 host − no sidecar의 host(= 네 부분의 합) |
| `no_sidecar_host` | 그리지 않는다 | 그 서버의 no sidecar host. 더한 값의 기준 |

**`load_curve.csv`** (구성 × 크기 × 부하 하나에 한 줄): `fig_load`는 이 가운데 `config`가 `N0-nosidecar`가 아니고, `rate_cps`가 `one`이 아니고, `in_figures`가 `yes`인 줄(96줄: mesh 구성 8개 × 크기 3개 × 부하 4개)만 그린다. 나머지 줄은 보고서의 표가 쓴다: `N0-nosidecar` 줄은 3.3절 표의 no sidecar host, `rate_cps = one` 줄은 3.4절의 호출 하나씩, 5,000 calls/s의 `p50_ms`·`p99_ms`는 3.5절(`../scripts/overhead/tables_cs2n.py`).

| 열 | 그림에서 |
|---|---|
| `config`, `mesh` | 줄(L7 경로만 `*-l7` 위, 정책 모두 `*all-all` 아래)과 선(mesh) |
| `size_bytes` | 칸 |
| `rate_cps` | x |
| `added_both` | y |
| `waypoint` | ambient 점의 모양(1x2 원, 1x4 네모, 2x4 마름모) |
| `in_figures` | 위 필터(`export_cs2n.py`의 `usable`: 실패 0, 보낸 부하의 99% 이상, 재시작 없음) |
| `achieved_cps`, `rate_ratio`, `errors`, `p50_ms`, `p99_ms`, `host_both`, `host_jet2`, `host_jet1`, `added_jet2`, `added_jet1`, `host_us_per_call`(두 서버 host ÷ `achieved_cps`, core-µs/호출), `waypoint_place`, `path` | 그리지 않는다. 점의 확인과 보고서 표 |

## 그림이 그린 값

`plot_figs_cs2n.py`가 그림을 그리면서 쓴다. 그림에 그린 값만, 그린 순서로, 반올림 없이 둔다. 막대 위나 칸 제목에 쓴 글자는 그 글자가 붙은 줄에 글자 그대로와 반올림 없는 값으로 둔다.

**`fig_policy_all.csv`** (Fig. A, 막대의 칸 하나에 한 줄)

| 열 | 뜻 |
|---|---|
| `panel`, `row`, `size_bytes` | 칸 (a)–(f), 줄 제목(위 `L7 proxy path only`, 아래 `Every supported policy`), 메시지 크기 |
| `panel_title`, `panel_title_no_sidecar_host_both_cores` | 칸 제목과 그 안의 no sidecar host(core, 두 서버 합; % 라벨의 분모) |
| `mesh`, `rate_cps` | 막대, 그림 제목의 부하 |
| `segment`, `fill` | `jet1 (client pods)`(옅은 칸), `jet2 (server pods)`(진한 칸)와 그 채움 색 |
| `bottom_cores`, `height_cores`, `top_cores` | 칸의 바닥, 높이, 꼭대기(core). 양수 칸은 0에서 위로, 음수 칸은 0에서 아래로 쌓는다 |
| `label_above_bar`, `label_above_bar_added_both_cores`, `label_above_bar_added_pct_of_no_sidecar` | 막대 위 두 줄 글자(한 줄로 적었다)와 그 값: 두 서버 합의 더한 host CPU(core), 그것 ÷ no sidecar host(%). 막대의 마지막 칸(jet2) 줄에 있다 |

**`fig_nodes.csv`** (Fig. E, 막대의 부분 하나와 막대의 검은 선 하나에 한 줄씩)

| 열 | 뜻 |
|---|---|
| `panel`, `size_bytes`, `node`, `server` | 칸 (a)–(f): 줄은 크기, 왼쪽 열 jet1 (client pods), 오른쪽 열 jet2 (server pods) |
| `mesh`, `rate_cps` | 막대, 그림 제목의 부하 |
| `segment`, `fill` | 막대의 부분 넷(proxies, application containers, mesh node agents and control plane, rest of the host; 이름은 범례 그대로)과 그 채움 색. `host CPU added: all parts summed (black line)` 줄(`line #0b0b0b`)은 검은 가로선이다 |
| `bottom_cores`, `height_cores`, `top_cores` | 부분의 바닥, 높이, 꼭대기(core). 양수 부분은 0에서 위로, 음수 부분은 0에서 아래로 쌓는다. 검은 선 줄은 `top_cores`만 있고 선의 높이다 |
| `label_above_bar` | 막대 위 숫자(검은 선 줄에; 값은 그 줄의 `top_cores`) |

**`fig_load.csv`** (Fig. L, 점 하나에 한 줄; 같은 칸·`mesh`의 점을 선이 잇는다)

| 열 | 뜻 |
|---|---|
| `panel`, `row`, `size_bytes` | 칸 (a)–(f), 줄 제목, 메시지 크기 |
| `mesh`, `config` | 선 |
| `x_rate_cps` | x: 보낸 부하(offered load, calls/s) |
| `y_added_both_cores` | y: no sidecar보다 더한 host CPU(core, 두 서버 합) |
| `marker`, `waypoint` | 점 모양(`circle`, `square`, `diamond`)과 Istio ambient 점의 waypoint(replica × worker). 모양은 ambient만 waypoint를 따라 바뀐다 |
