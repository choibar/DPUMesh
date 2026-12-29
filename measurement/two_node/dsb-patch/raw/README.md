# raw: 두 노드 측정 데이터

앱 하나(OB 또는 DeathStarBench hotelReservation)를 두 서버에 나눠 띄우고 잰 데이터다: frontend pod는 frontend 서버(jet1), 나머지 pod는 backend 서버(jet2), 부하 생성기는 rapids4. 이 폴더의 CSV만으로 `../fig`의 그림을 다시 그린다.

```
python3 ../../../plot_figs_2n.py . ../fig      # matplotlib 필요
```

그림을 그리면 그림마다 그린 값이 이 폴더의 `fig_<그림>.csv`로 써진다.

- **실험 조건:** `conditions.csv`에 모두 있다. 세 기계, CPU 설정, 부하 경로, Kubernetes와 mesh 버전·설정(waypoint의 크기와 위치 포함), 앱 설정, 부하 생성기, 점 하나의 측정 구간, host CPU의 정의, 서버마다 서비스별 pod 수(`pods_<서비스>_<서버>`)다.
- **host CPU:** 서버마다 `/proc/stat`의 busy core에서 로그인 세션(`user.slice`)을 뺀 값이다. 그림의 host는 두 서버의 합이다.
- **다시 잰 점:** 어느 서버든 점의 CPU 구간에 로그인 세션과 다른 사용자 pod가 0.3 core 이상이면 그 점을 다시 쟀다. 처음 것은 `busy_attempt = yes`로 남아 있고 그림에는 쓰지 않는다.
- **재시작한 점:** 점을 재는 동안 앱 container가 재시작했으면(`restarted_containers` > 0) 그림에 쓰지 않는다. DSB에서는 서비스가 memcached 오류로 종료해 재시작한다.
- **키와 이름 열:** 키는 이름과 달라도 그대로 둔다.
  - `config`(구성 키):
    - `N0-nosidecar`: no sidecar(mesh를 쓰지 않는 구성)
    - `L2-l7`, `I2-l7`, `A2-l7`, `C2-l7`: Linkerd, Istio sidecar, Istio ambient, Cilium의 L7 경로만(L7 proxy path only: L7 proxy 경로만 켠 구성, 짧게 L7)
    - `L2all-all`, `I2all-all`, `A2all-all`, `C2all-all`: 같은 mesh의 정책 모두(Every supported policy: 그 mesh가 지원하는 정책을 모두 켠 구성, 짧게 All)
    - `L1-opaque`, `I1-l4`, `A1-l4`, `C0-base`: 같은 mesh의 L4 proxy 경로만(보고서 4.4의 L4: Linkerd는 앱 port를 opaque로, Istio sidecar는 port 이름을 `tcp-`로, ambient는 waypoint 없이 ztunnel만, Cilium은 L7 정책 없이). 1단계에서만 쟀다
  - `mesh`(이름 열): 그림의 이름 `No sidecar`, `Linkerd`, `Istio sidecar`, `Istio ambient`, `Cilium`
  - `policies`(키): `base` = L7 경로만(no sidecar 줄도 `base`), `all` = 정책 모두
  - `rate_rps`: 보낸 부하(offered load, req/s)
- **drop과 실패:** drop은 부하 생성기가 정해진 때 보내지 못한 요청(OB k6의 dropped iterations. DSB의 wrk2는 연결을 유지해서 drop이 없다), 실패는 응답이 오류인 요청이다.
  - DSB의 실패: 두 노드 harness는 rapids4의 wrk2 출력을 `run.py`의 `wrk2_one`(사본 `../scripts/overhead/run.py`)으로 읽고, `Non-2xx or 3xx responses`와 `Socket errors`의 connect·read·write를 더한 수를 실패로 센다(`fail_rate` = 그 수 ÷ 요청 수). `Socket errors`의 `timeout` 수는 실패가 아니다. wrk2(`src/wrk.c`의 `check_timeouts`)는 2 s마다 마지막 요청을 쓴 지 2 s가 지난 연결을 하나씩 셀 뿐, 연결을 닫거나 요청을 실패로 돌리지 않는다. harness는 이 수를 따로 두고(원본 점 폴더의 `k6.json`, `failed.wrk_timeouts`) 이 폴더의 CSV에는 넣지 않는다.

## 파일

값은 모두 잰 값, 또는 잰 값에서 계산한 값을 반올림 없이 그대로 적었다.

**측정값** (점마다 잰 값 그대로)

| 파일 | 한 줄 | 내용 |
|---|---|---|
| `points.csv` | 측정 점 하나 | 처리량, 실패, drop, 지연, 서버마다 host·busy·idle·로그인 세션·다른 사용자 pod·앱·proxy CPU, proxy 종류×서버별 CPU, 가장 바쁜 proxy thread와 앱 thread, 부하 생성기의 CPU와 링크(Mbit/s), 서버 NIC의 요청당 패킷 |
| `cpu.csv` | 측정 점 × container 하나 | container마다 core(전체, user, 커널). 앱, proxy, mesh node agent, mesh control plane, 다른 사용자 pod |

`points.csv`의 열:

| 열 | 뜻 |
|---|---|
| `part` | 단계: `part1`(요청 하나씩과 100–1,000 req/s; ambient는 `part1/amb-*`), `load`(부하 곡선), `knee/r1`, `knee/r2`(무릎 반복), `load-ext/r<k>`(DSB: 곡선을 새 배포로 이어 잰 것, 보고서 3절). ambient는 그 아래 `amb-<waypoint>` |
| `config`, `mesh`, `rate_rps` | 구성, mesh, 보낸 부하(req/s) |
| `busy_attempt`, `quiet` | 다시 재기 전의 점인가, CPU 구간이 조용했나(두 서버 모두 로그인 세션+다른 pod < 0.3 core) |
| `restarted_containers` | 점을 재는 동안 재시작한 앱 container 수 |
| `waypoint`, `waypoint_place` | ambient waypoint(replica × worker)와 위치(`a` jet2, `b` jet1, `ab` 반반) |
| `completed_rps`, `achieved_rps` | 완료된 요청/s(실패 포함), 성공한 요청/s |
| `dropped`, `fail_rate` | 부하 생성기가 보내지 못한 요청 수, 실패 비율 |
| `p50_ms`, `p99_ms` | 지연 |
| `host_both`, `app_both`, `proxy_both` | 두 서버 합: host, 앱 container, proxy container(sidecar, ztunnel, waypoint, cilium-envoy) |
| `<값>_jet2`, `<값>_jet1` | 서버마다: `host`, `busy`(로그인 세션 포함), `idle`(온라인 CPU − busy), `login`, `other_pods`, `app`, `proxy` |
| `proxy_cores_by_kind_node` | `{종류@서버: core}` |
| `proxy_thread_max`, `proxy_thread_where` | 가장 바쁜 proxy thread(core)와 그 pod/thread@서버 |
| `app_thread_max`, `app_thread_where` | 가장 바쁜 앱 thread. 앱 thread는 배치 찾기 측정에서만 기록했고(`OB_APP_THREADS=1`), 이 폴더의 점에서는 비어 있다 |
| `loadgen_cores`, `loadgen_busy`, `loadgen_rx_mbps`, `loadgen_tx_mbps` | 부하 생성기 프로세스의 core, rapids4 전체 busy core, rapids4 링크 수신·송신 |
| `nic_pkts_per_req_jet2`, `nic_pkts_per_req_jet1` | 서버 사이 NIC(BlueField PF0)의 요청당 패킷 |
| `path` | 원본 점 폴더(`mesh-bench/results/` 아래) |

**그림의 입력** (위 측정값에서 계산한 값. `../scripts/overhead/export_2n.py`가 만들고 `plot_figs_2n.py`가 읽는다)

| 파일 | 한 줄 | 읽는 그림 | 내용 |
|---|---|---|---|
| `host_policy_all_r500.csv` | mesh 하나 | `fig_policy_all` (Fig. A), `fig_nodes` (Fig. E) | 500 req/s의 host CPU: no sidecar, L7 경로가 더한 값, 정책 모두. 두 서버 합과 서버마다 |
| `load_curve.csv` | 구성 × 부하 | `fig_load` (Fig. C), `fig_added`(빈 원의 상태) | 부하마다 host CPU(합, 서버마다), idle, p50, p99, 성공한 처리량, drop, 실패, 상태, 평균한 측정 수 |
| `host_added_over_no_sidecar.csv` | 구성 × 부하 | `fig_added` | mesh가 no sidecar보다 더 쓰는 host CPU(%). 그림에 쓰는 부하만 있다 |
| `proxy_cpu_r500.csv` | mesh × proxy 종류 | `fig_alternatives` (Fig. D) | 500 req/s의 proxy container CPU, user·커널, 서버마다 |
| `plot_settings.csv` | 항목 하나 | 모든 그림 | 그림을 그릴 때 읽는 설정: 앱 이름(`app_name`), 지연 칸을 자르는 p50·p99(`load_curve_p50_end_ms`, `load_curve_p99_end_ms`), `fig_alternatives`의 x축 끝(`fig_alternatives_xmax`) |
| `load_curve_overload.csv` | 구성 하나 | 없음(그리지 않는다) | 곡선마다 처음 clean이 아닌 부하, 가장 높은 clean 부하 |

**그림이 쓰는 점:** 1,000 req/s까지는 1단계(배포 뒤 낮은 부하부터 차례로 잰 점), 그 위는 그 부하를 잰 모든 부하 곡선과 무릎 반복의 평균이다(`load_curve.csv`의 `runs`). ambient의 waypoint는 부하마다 `conditions.csv`의 설정을 쓴 점만 쓴다. `status`(앞에서부터 처음 맞는 것; `measurement/`의 모든 측정이 같은 값을 쓴다): `failed`(5% 이상 실패), `dropped`(drop이 있고 실패는 5% 미만), `some_failed`(drop 없이 실패가 0보다 크고 5% 미만), `low_rps`(drop·실패 없이 성공이 보낸 부하의 95% 미만), `clean`(drop·실패가 없고 성공이 보낸 부하의 95% 이상). DSB의 wrk2는 연결을 유지해서 drop이 없고, `some_failed`는 wrk2 소켓 오류로 요청 몇 개가 실패한 부하다(`two_node/dsb-patch/report/REPORT.md` 4.3절). 그래서 DSB의 `fig_added`는 그 부하도 쓴다.

그림의 입력의 열 (`mesh`, `config`, `policies`, `rate_rps`는 위 "키와 이름 열"과 같다. core는 두 서버 합이고, `_jet2`, `_jet1`로 끝나는 열은 그 서버의 값이다):

| 파일 | 열 | 뜻 |
|---|---|---|
| `host_policy_all_r500.csv` | `no_sidecar_host_cores` | no sidecar의 host CPU(core) |
| | `l7_path_added_cores` | L7 경로가 더한 host CPU: L7 경로만의 host − no sidecar의 host |
| | `all_policies_host_cores`, `all_policies_host_x_no_sidecar` | 정책 모두의 host CPU, 그것 ÷ no sidecar의 host |
| | `all_policies_app_change_cores` | 정책 모두의 앱 container CPU − L7 경로만의 앱 container CPU |
| | `ambient_waypoint_cores`, `ambient_ztunnel_cores`, `ambient_ztunnel_pod_cores` | Istio ambient만: L7 경로만의 waypoint pod CPU, L7 경로가 더한 값 − waypoint, ztunnel pod CPU |
| | `no_sidecar_host_cores_<서버>`, `l7_path_added_cores_<서버>`, `all_policies_host_cores_<서버>` | 위 셋의 서버별 값 |
| `load_curve.csv` | `host_cores`, `host_cores_<서버>`, `idle_cores_<서버>` | host CPU, 서버별 host CPU와 idle core |
| | `proxy_ms_per_request` | proxy container CPU ÷ 완료된 요청/s × 1,000: 요청당 proxy CPU를 ms 단위로 적은 값(1 = 1,000 core-µs/요청). 그리지 않는다 |
| | `p50_ms`, `p99_ms`, `achieved_rps`, `completed_rps`, `dropped`, `fail_rate` | 지연, 성공한 처리량(achieved throughput, req/s), 완료된 요청/s(실패 포함), drop된 요청 수, 실패 비율. 여러 측정의 평균이다 |
| | `status`, `runs` | 위 "그림이 쓰는 점"의 상태, 평균한 측정 수 |
| `host_added_over_no_sidecar.csv` | `mesh_host_cores`, `no_sidecar_host_cores` | 그 구성과 no sidecar의 같은 부하의 host CPU |
| | `added_pct_of_no_sidecar` | (그 구성 − no sidecar) ÷ no sidecar × 100 |
| | `a_node_15_cores_or_more` | `yes`: 어느 서버든 idle이 1 core 이하(16 core 중 15 core 이상 바쁨). 그리지 않는다 |
| `proxy_cpu_r500.csv` | `proxy`, `passes_per_call` | proxy 종류(`sidecar`, `ztunnel`, `waypoint`, `cilium-envoy`), 호출 하나가 지나는 그 proxy 수 |
| | `user_cores`, `kernel_cores` (`_<서버>`) | proxy container의 user, 커널 CPU |
| `load_curve_overload.csv` | `first_not_clean_rps`, `highest_clean_rps` | 처음 clean이 아닌 부하, 가장 높은 clean 부하 |

**그림이 그린 값** (`plot_figs_2n.py`가 그림을 그리면서 쓴다. 그림에 그린 값만, 그린 순서로, 반올림 없이 둔다. 막대나 칸 위·안·끝에 쓴 글자는 그 글자가 붙은 칸의 줄에 글자 그대로와 반올림 없는 값으로 둔다)

`fig_policy_all.csv` (Fig. A, 막대의 칸 하나에 한 줄)

| 열 | 뜻 |
|---|---|
| `mesh`, `rate_rps` | 막대, 그림 제목의 부하 |
| `segment` | 칸(범례 이름 그대로): `No sidecar`, `+ L7 proxy path`(ambient는 `+ L7 proxy path: ztunnel`, `+ L7 proxy path: waypoint` 두 칸), `+ every supported policy` |
| `fill` | 채움: `grey`(no sidecar), `solid <색>`, `hatch <색>`(빗금) |
| `bottom_cores`, `height_cores`, `top_cores` | 칸의 바닥, 높이, 꼭대기(core, 두 서버 합) |
| `label_in_segment`, `label_in_segment_pct_of_no_sidecar` | 칸 안의 글자(ambient의 두 칸)와 그 값: 칸 높이 ÷ no sidecar host(%) |
| `label_above_bar`, `label_above_bar_x_no_sidecar` | 막대 위 글자와 그 값: 막대 꼭대기 ÷ no sidecar host. 맨 위 칸(`+ every supported policy`)의 줄에 있다 |

`fig_load.csv` (Fig. C, 칸 하나의 점 하나에 한 줄; 같은 칸·`mesh`의 점을 선이 잇는다)

| 열 | 뜻 |
|---|---|
| `panel`, `row`, `quantity` | 칸 (a)–(h), 줄 제목(위 `L7 proxy path only`, 아래 `Every supported policy`), 칸이 그리는 값: `host CPU, backend server (jet2)`, `host CPU, frontend server (jet1)`, `p50`, `p99` |
| `mesh`, `policies`, `config` | 선 |
| `offered_rps` | 그 점의 보낸 부하. 그리지 않고, 점을 `load_curve.csv`의 줄과 잇는다 |
| `x_achieved_rps` | x: 성공한 처리량(req/s) |
| `y`, `y_unit` | y와 단위(`cores`, `ms`) |
| `hollow` | `yes`: 빈 원으로 그린 점 |
| `beyond_axis_top` | `yes`: y가 칸의 위끝(p50 500 ms, p99 1,000 ms)보다 커서 점 표시는 칸 밖에 있고 선만 위끝으로 나가는 점. 지연 곡선의 마지막 점이다 |

`fig_added.csv` (`fig_added`, 점 하나에 한 줄; 같은 칸·`mesh`의 점을 선이 잇는다)

| 열 | 뜻 |
|---|---|
| `panel`, `row` | (a) `L7 proxy path only`, (b) `Every supported policy` |
| `mesh`, `policies`, `config` | 선 |
| `x_offered_rps` | x: 보낸 부하(req/s) |
| `y_added_pct_of_no_sidecar` | y: mesh가 no sidecar보다 더 쓰는 host CPU(%, 두 서버 합) |
| `hollow` | `yes`: 빈 원으로 그린 점 |

`fig_alternatives.csv` (Fig. D, 막대의 칸 하나에 한 줄)

| 열 | 뜻 |
|---|---|
| `mesh`, `rate_rps` | 줄(가로 막대), 그림 제목의 부하 |
| `proxy`, `label_above_part` | proxy 종류와 그 부분 위에 쓴 이름(`sidecars`, `ztunnel`, `waypoint`, `cilium-envoy`) |
| `segment`, `fill` | `user space`(`solid <색>`), `kernel`(`solid <색> alpha 0.45`, 옅게) |
| `left_cores`, `width_cores`, `right_cores` | 칸의 왼끝, 길이, 오른끝(core, 두 서버의 proxy container 합) |
| `label_in_segment` | 칸 안에 쓴 숫자. 칸이 x축 폭의 6% 미만이면 쓰지 않아서 비어 있다 |
| `label_at_bar_end`, `label_at_bar_end_total_cores`, `label_at_bar_end_change_pct_vs_istio_sidecar` | 줄 끝의 굵은 글자와 그 값: 그 mesh의 proxy container 합(core), Istio sidecar 대비 변화(%; Istio sidecar 줄은 비어 있다). mesh의 마지막 칸 줄에 있다 |

`fig_nodes.csv` (Fig. E, 막대 하나에 한 줄)

| 열 | 뜻 |
|---|---|
| `mesh`, `rate_rps` | 막대 쌍, 그림 제목의 부하 |
| `server` | 쌍의 왼쪽 `frontend server (jet1)`, 오른쪽 `backend server (jet2)` |
| `fill` | jet1 `solid <색> alpha 0.55`(옅게), jet2 `solid <색>` |
| `height_cores` | 막대 높이: 그 서버의 L7 경로만 host − 그 서버의 no sidecar host(core) |
| `label_above_bar` | 막대 위 글자(`height_cores`) |
