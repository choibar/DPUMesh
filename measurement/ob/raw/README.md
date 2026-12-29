# raw: 측정 데이터 (OB 26 pod, jet2·jet1의 C6·C6P 끔)

Online Boutique(OB)를 pod 26개로 띄우고 잰 데이터다. 이 폴더의 CSV만으로 `../fig`의 그림 다섯 장을 다시 그릴 수 있다. 그림마다 무엇을 말하고 원소가 왜 있는지는 `../fig/README.md`에 있다.

```
python3 ../../plot_figs.py . ../fig      # matplotlib 필요
```

- **실험 조건:** `conditions.csv`에 모두 있다. 노드(jet2 측정 대상, jet1 부하 생성; 둘 다 Intel Xeon 6515P 16 core), CPU 설정(2.3 GHz 고정, uncore 고정, SMT off, C6·C6P 끔), Kubernetes와 mesh 버전·설정, 앱 설정, 부하 생성기, 점 하나의 측정 구간, host CPU의 정의, 서비스별 pod 수(`pods_*`)다.
- **pod 구성:** frontend 6, productcatalog 3, recommendation 8, currency 2, cart·ad·checkout·shipping·email·payment·redis 1개씩(26 pod), 모두 jet2.
- **부하 곡선(Fig. C):** 250 req/s 간격이다. 구성마다 drop이 난 뒤 p99가 1초를 넘을 때까지 쟀다(no sidecar 1,000–8,500, mesh 1,000–4,500 req/s).
  - 무릎 부근(p99 약 200 ms부터 1초를 넘는 부하까지)은 새 배포로 두 번 더 쟀다(`src` `knee1`, `knee2`). 그림의 점은 부하마다 모든 측정의 평균이다(아래 `load_curve.csv`).
  - 그림 C의 가로축은 성공 처리량(`achieved_rps`, 성공으로 끝난 요청의 처리량)이다.

## 파일

값은 모두 잰 값, 또는 잰 값에서 계산한 값을 반올림 없이 그대로 적었다.

**측정값** (점마다 잰 값 그대로. 고르거나 평균하거나 나누지 않았다)

| 파일 | 한 줄 | 왜 있나 |
|---|---|---|
| `points.csv` | 측정 점 하나 (686줄) | 점마다 잰 값이다(요청 수, 처리량, 실패, 지연 분포, CPU: jet2 전체, 로그인 세션, pod 전체, system.slice, 앱, proxy, 가장 바쁜 proxy thread). 그림과 REPORT의 표는 모두 이 값에서 나온다 |
| `cpu.csv` | 측정 점 × container 하나 (23,428줄) | container마다의 core(전체, user, kernel)다. `points.csv`의 앱·proxy CPU와 Fig. D의 user·kernel이 이 값의 합이다 |
| `conditions.csv` | 항목 하나 | 실험 조건이다. REPORT 1절과 같은 내용을 기계가 읽을 수 있게 둔다 |

**그림과 표의 입력** (`export_figdata.py`, `perf_split.py`가 측정값에서 계산해 쓴다)

| 파일 | 한 줄 | 왜 있나 |
|---|---|---|
| `host_policy_all_r500.csv` | mesh 하나 | Fig. A (`fig_policy_all`)의 입력: 500 req/s의 host CPU, no sidecar·L7 경로·정책 모두 |
| `policy_cost_r500.csv` | 정책 × mesh 한 칸 | Fig. B (`fig_policy_cost_r500`)의 입력: 500 req/s에서 정책 하나가 더하는 host CPU |
| `load_curve.csv` | 구성 × 부하 | Fig. C (`fig_load`)의 입력이다. 곡선 끝 뒤의 부하까지 잰 모든 부하가 있고, 그림은 아래 "그림 C가 그리는 점"의 규칙으로 그중 일부를 그린다. `fig_added`의 빈 원도 이 파일의 `status`로 정한다 |
| `load_curve_overload.csv` | 구성 하나 | REPORT 3.3 표의 "최대 처리량" 열(`highest_clean_rps_latency_points`)과 처음 drop이 난 부하다. 그림은 이 파일을 읽지 않는다 |
| `host_added_over_no_sidecar.csv` | 구성 × 부하 | `fig_added`의 입력: mesh가 no sidecar보다 더 쓰는 host CPU |
| `proxy_cpu_r500.csv` | mesh × proxy 종류 | Fig. D (`fig_alternatives`)의 입력: 500 req/s의 proxy CPU, user·kernel |
| `perf_split.csv` | 구성 하나 | REPORT 3.5 표: 500 req/s의 proxy CPU가 쓰이는 곳(perf). 그림에는 쓰지 않는다 |
| `plot_settings.csv` | 항목 하나 | 그림을 그릴 때 읽는 설정: 앱 이름, 그림 C의 곡선과 축이 끝나는 p50·p99, Fig. D의 가로축 끝 |

**그림이 그린 값** (`plot_figs.py`가 그림을 그릴 때 쓴다. 그림 하나에 파일 하나, 그린 원소 하나에 한 줄, 그린 순서)

| 파일 | 한 줄 | 왜 있나 |
|---|---|---|
| `fig_policy_all.csv` | 막대 칸 하나 | `../fig/fig_policy_all`이 그린 칸의 아래끝·높이·위끝과 칸 안팎의 글자 |
| `fig_policy_cost_r500.csv` | 표 칸 하나 | `../fig/fig_policy_cost_r500`의 칸마다 적은 글자, 그 값, 칠했는지, 단위 줄과 범례의 값 |
| `fig_load.csv` | 점 하나 | `../fig/fig_load`의 패널마다 그린 점(x, y, 빈 원) |
| `fig_added.csv` | 점 하나 | `../fig/fig_added`의 패널마다 그린 점(x, y, 빈 원) |
| `fig_alternatives.csv` | 막대 칸 하나 | `../fig/fig_alternatives`가 그린 칸의 시작·폭, 칸 안의 숫자, 줄 끝 글자 |

**설명**

| 파일 | 왜 있나 |
|---|---|
| `CLASSIFICATION.md` | `perf_split.csv`의 항목을 어떻게 나눴는지(코드, perf 명령, 샘플 → 항목 규칙, 열 대응, 한계) |
| `README.md` | 이 파일: 파일마다 왜 있는지, 열의 뜻, 그림이 그리는 점의 규칙 |

## 공통 정의

- **core:** 쓰인 CPU core 수다(1.0 = core 하나를 계속 씀). 한 점의 CPU는 부하를 건 뒤 2.5–10 s 구간의 평균이다.
- **host CPU:** jet2의 `/proc/stat` busy core에서 로그인 세션(`user.slice`)을 뺀 값이다.
- **지연:** k6가 잰 frontend 요청의 응답 시간이다(부하를 건 뒤 2–15 s 구간). 실패한 요청도 들어 있다.
- **보낸 부하(`rate`, `rate_rps`, offered load):** k6가 고정 도착률로 보낸 frontend 요청 수(req/s)다.
- **성공 처리량(`achieved_rps`, 그림의 achieved throughput):** 성공으로 끝난 요청의 처리량(req/s)이다.
- **drop과 실패:** drop은 부하 생성기가 정해진 때 보내지 못한 요청이다(k6의 dropped iterations, `drop`, `dropped`). 실패는 응답이 오류인 요청이다(`fail`, `fail_rate`).
- **최대 처리량:** drop·실패가 없고 p99가 1초 아래인 가장 높은 부하다(REPORT 3.3).
- **mesh(이름 열 `mesh`):** `No sidecar`, `Linkerd`, `Istio sidecar`, `Istio ambient`, `Cilium`. `No sidecar`는 mesh를 쓰지 않는 구성이다(보고서의 no sidecar).
- **구성 묶음:** L7 경로만(그림의 L7 proxy path only, `policies` `base`)은 L7 proxy 경로만 켠 구성, 정책 모두(그림의 Every supported policy, `policies` `all`)는 그 mesh가 지원하는 정책(인가, header 조작, rate limit, access log, metrics, tracing 등)을 모두 켠 구성이다.
- **빈 칸:** 그 값이 없다는 뜻이다(재지 않았거나, 그 그림에 쓰지 않은 점).

**구성 이름(`config`)**. 이름이 아니라 키라서 위의 이름과 달라도 그대로 둔다.
- 그림에 쓰는 구성: `N0-nosidecar` no sidecar, `L2-l7`·`I2-l7`·`A2-l7`·`C2-l7` 각 mesh의 L7 경로만, `L2all-all`·`I2all-all`·`A2all-all`·`C2all-all` 각 mesh의 정책 모두.
- 첫 글자가 mesh다: `N` no sidecar, `L` Linkerd, `I` Istio sidecar, `A` Istio ambient, `C` Cilium.
- 숫자가 경로다: `0`·`1` L4 경로, `2` L7 경로(L7 경로만 구성은 `L2-l7`, `I2-l7`, `A2-l7`, `C2-l7`), `3` L7 인가.
- 숫자 뒤 글자가 켜거나 끈 정책이다.

| 글자 | 정책 | 글자 | 정책 |
|---|---|---|---|
| `all` | 지원하는 정책 모두 | `s` | traffic split 90/10 |
| `l` | access log (L4 구성은 연결 로그) | `h` | header 추가 |
| `t` | tracing 1% | `r` | retry + timeout |
| `m` | metrics (`nometrics`는 끔, Cilium은 켬) | `c` | circuit breaking |
| `x` / `x50` | route regex 하나 / 50개 | `q` | rate limit |
| `a` | L4 인가 | `n` | 끈 구성: `notls` mTLS 끔, `nolog` 연결 로그 끔, `nohubble` Hubble 끔 |

`N0t-nosidecar-trace`는 no sidecar에 OB 자체 tracing 1%를 켠 구성이다.

## 열

**`points.csv`** (지연 ms, CPU core)

| 열 | 뜻 |
|---|---|
| `src` | 어느 측정인지. 아래 표 |
| `config` | 구성 이름 |
| `wp` | ambient의 waypoint 수 × worker 수(예: `2x4`). 다른 구성은 빈 칸 |
| `rate` | 보낸 부하(req/s). `lat1`은 요청을 하나씩 보낸 측정(CPU 열 없음) |
| `reqs` | 지연 구간(13 s)에 끝난 요청 수(실패 포함) |
| `rps` | `reqs ÷ 13 s` |
| `fail` | 실패한 요청의 비율(0–1) |
| `drop` | k6가 못 보낸 요청 수 |
| `avg`, `p50`, `p90`, `p99`, `p999`, `max` | 지연의 평균, 백분위(p999 = 99.9%), 최댓값 |
| `cpu_s` | CPU 구간의 길이(s) |
| `busy` | jet2의 busy core(`/proc/stat`) |
| `login` | 로그인 세션(`user.slice`)의 core |
| `pods` | jet2의 pod 전체(`kubepods`)의 core |
| `system` | `system.slice`(containerd, kubelet 등)의 core |
| `app` | OB container(redis 포함)의 core |
| `proxy` | mesh proxy container(sidecar, ztunnel, waypoint, cilium-envoy)의 core |
| `thr` | 가장 바쁜 proxy thread의 core |

| `src` | 원본(`mesh-bench/results/` 아래) | 내용 |
|---|---|---|
| `policy` | `p26-20261111-noc6` | 모든 구성의 250 (warm-up), 500, 1,000 req/s와 요청 하나씩 |
| `load` | `p26-20261111-noc6/load` | 부하 곡선. ambient는 waypoint 2 × 4와 3 × 4 두 설정 모두(`wp` 열) |
| `perf` | `p26-20261111-noc6/perf` | 500 req/s, perf 측정(250은 warm-up) |
| `low` | `p26-20261111-noc6-lowload-noperf` | 100, 250 req/s와 요청 하나씩, perf 없음 |
| `lowperf` | `p26-20261111-noc6-lowload-perf` | 같은 부하를 perf와 함께. perf가 지연에 준 영향을 비교하는 데만 쓴다 |
| `redo` | `p26-20261111-noc6-redo` | 그림의 점 중 CPU 구간에 로그인 세션이 0.3 core 이상 겹친 점을 다시 잰 것. 그 구성을 새로 배포해 같은 낮은 부하부터 다시 올렸다 |
| `knee1`, `knee2` | `p26-20261111-noc6-knee/r1`, `r2` | 부하 곡선의 무릎을 두 번 더 잰 것. 구성마다 새로 배포해 낮은 부하(1,000, 2,000 등)로 데운 뒤 무릎 부근을 250 간격으로 올렸다. ambient는 2 × 4 |

**`cpu.csv`**

| 열 | 뜻 |
|---|---|
| `src`, `config`, `wp`, `rate` | 측정 점(`points.csv`와 같다) |
| `pod`, `container` | pod와 container 이름. node agent와 node cgroup은 `pod`가 `-` |
| `kind` | `app`(OB, redis), `sidecar`, `ztunnel`, `waypoint`, `cilium-envoy`, `agent`(`cilium-agent`, `istio-cni`), `node`(`system.slice`, `user.slice`) |
| `cores`, `user`, `sys` | CPU 구간의 core: 전체, user, kernel(cgroup `cpu.stat`의 `usage_usec`, `user_usec`, `system_usec`) |

**측정값에서 그림 데이터로**
- **host CPU** = `busy − login`. 관리 프로세스(containerd, kubelet, Kubernetes control plane, mesh agent 등)도 들어 있다.
- **완료 처리량** `completed_rps` = `rps`, **성공 처리량** `achieved_rps` = `rps × (1 − fail)`.
- **앱 CPU, proxy CPU** = `app`, `proxy`(= `cpu.csv`의 `app` 줄, proxy 줄의 `cores` 합).
- **Fig. D:** `cpu.csv`에서 그 구성의 500 req/s 점(`src` `policy`, ambient는 `wp` `1x8`)의 proxy 줄을 종류별로 더한 `user`, `sys`다.
- 점을 고르고 평균하는 규칙은 아래 `load_curve.csv`에 있다.

**`host_policy_all_r500.csv`** (core). 모든 줄을 그린다.

| 열 | 뜻 |
|---|---|
| `no_sidecar_host_cores` | no sidecar의 host CPU. 막대의 회색 칸 |
| `l7_path_added_cores` | L7 경로만 구성의 host − no sidecar의 host. 막대의 mesh 색 칸(ambient는 ztunnel 칸 + waypoint 칸) |
| `all_policies_host_cores` | 정책을 모두 켠 구성의 host. 막대의 위끝. 빗금 칸 = 이 값 − `no_sidecar_host_cores` − `l7_path_added_cores` |
| `all_policies_host_x_no_sidecar` | 위 값 ÷ no sidecar. 막대 위의 배수 |
| `all_policies_app_change_cores` | 정책 모두 구성의 앱 CPU − L7 경로만 구성의 앱 CPU. 그림에는 없고, `../fig/README.md`의 "뺀 것"이 범위를 인용한다 |
| `ambient_waypoint_cores` | ambient의 waypoint pod CPU. 막대의 waypoint 칸. 칸의 % = 이 값 ÷ `no_sidecar_host_cores` × 100 |
| `ambient_ztunnel_cores` | `l7_path_added_cores − ambient_waypoint_cores`. 막대의 ztunnel 칸. %는 같은 방법 |
| `ambient_ztunnel_pod_cores` | ztunnel pod만의 CPU. 그림에는 없고, `../fig/README.md`가 ztunnel 칸에 무엇이 드는지 적을 때 인용한다 |

**`policy_cost_r500.csv`**. 모든 칸을 그린다.

| 열 | 뜻 |
|---|---|
| `row`, `layer`, `policy` | 줄의 이름, L4/L7, 그림에 적는 정책 이름. 줄의 묶음(L4 정책, 요청마다 일하는 L7 정책, 규칙만 확인하는 L7 정책)과 순서는 `plot_figs.py`의 `ORDER`가 정한다 |
| `added_cores` | 경로 줄: 그 mesh의 L4 경로만 켠 구성 또는 L7 경로만 구성의 host − no sidecar의 host. 정책 줄: 그 정책을 켠 구성의 (host − app) − 끈 구성의 (host − app) |
| `added_pct_of_no_sidecar` | `added_cores ÷ no_sidecar_host_cores × 100`. 칸의 숫자 |
| `no_value_reason` | 값이 없는 이유(`always on`, `none` 등). 숫자 대신 칸에 적는 글자 |
| `within_noise` | 잡음 안인지. `no`면 칠한 칸, `yes`면 칠하지 않은 칸이다. `added_pct_of_no_sidecar`가 잡음 폭(`noise_cores ÷ no_sidecar_host_cores × 100`) 이하이면 `yes`다(0 아래 포함) |
| `no_sidecar_host_cores`, `noise_cores` | 분모와 잡음 폭. 모든 줄에 같은 값이고, 그림 위의 단위 줄과 범례에 적는다 |

**`load_curve.csv`** (`policies`: `base` = L7 경로만, `all` = 정책 모두)

| 열 | 뜻 |
|---|---|
| `host_cores` | host CPU. (a)·(d)의 점 |
| `p50_ms`, `p99_ms` | 지연. (b)·(e), (c)·(f)의 점 |
| `achieved_rps` | 성공 처리량 = `completed_rps × (1 − fail_rate)`. 그림 C의 가로축 |
| `completed_rps` | k6가 완료한 요청 수 ÷ 13 s. 실패한 요청을 포함한다 |
| `dropped`, `fail_rate` | k6가 못 보낸 요청 수, 실패한 요청의 비율 |
| `status` | 그 부하의 상태: `clean`(drop·실패 없음), `low_rps`(drop·실패는 없지만 성공 처리량이 보낸 부하의 95% 미만), `dropped`(drop이 있고 실패는 5% 미만), `some_failed`(drop 없이 요청 몇 개가 실패: 0 < 실패 < 5%), `failed`(실패 5% 이상). `measurement/`의 모든 set이 이 값들을 같은 뜻으로 쓴다. `clean`이 아니면 그림 C와 `fig_added`에서 빈 원이다 |

- 부하마다 한 줄이다. 1,000 req/s보다 높은 부하의 값은 그 부하를 잰 모든 측정(`src` `load`, `redo`, `knee1`, `knee2`)의 평균이다. 1,000 req/s의 CPU와 지연은 낮은 부하를 먼저 지나간 `policy`에서 가져온다(배포 직후 첫 부하에는 앱 warm-up이 섞인다).
- CPU 구간에 로그인 세션이 0.3 core 이상 겹친 측정은 평균에서 뺀다.
- 평균한 측정 수는 무릎 부근이 2–3번(Linkerd 2,000 req/s는 4번)이고, 그 아래 부하와 Cilium 2,750·4,250 req/s는 1번이다.
- `status`는 평균값으로 정한다. 평균한 측정 중 하나라도 drop이 나면 `dropped`다(평균 실패가 5% 이상이면 `failed`).
- ambient는 부하마다 waypoint 설정을 규칙으로 골랐다: 가장 바쁜 waypoint thread가 0.8 core 아래인 가장 싼 설정이다. 2 × 4가 어느 부하에서도 0.8 core에 닿지 않아(최대 0.78), 1,000 req/s 이상 모두 2 × 4다.

**그림 C가 그리는 점.** `plot_figs.py`의 `load_series()`가 아래 규칙으로 `load_curve.csv`에서 고른다. 고른 점은 `fig_load.csv`에 있다.
- 곡선 하나가 구성(`mesh`, `policies`) 하나다. 위 줄 (a)–(c)는 `base`, 아래 줄 (d)–(f)는 `all`이다.
- 점의 x는 `achieved_rps`, y는 (a)·(d) `host_cores`, (b)·(e) `p50_ms`, (c)·(f) `p99_ms`다. `status`가 `clean`이 아닌 점은 빈 원이다.
- 곡선은 그 구성의 첫 부하(`base` 100, `all` 500 req/s)부터 그리고, 끝은 패널마다 정한다.
  1. **p50 패널:** `p50_ms`가 처음 `load_curve_p50_end_ms`(`plot_settings.csv`, 500 ms) 이상인 부하까지. **p99 패널:** `p99_ms`가 처음 `load_curve_p99_end_ms`(1,000 ms) 이상인 부하까지.
  2. 그보다 먼저 곡선을 멈추는 부하가 있으면, 그 바로 아래 부하까지다(1과 둘 중 낮은 쪽).
     - `status`가 `failed`인 첫 부하
     - 붕괴: `achieved_rps`가 바로 아래 부하의 0.95배 이하인 첫 부하. 1에서 정한 두 끝 중 높은 쪽 이하이고, `failed`인 첫 부하보다 낮은 부하만 본다.
  3. **CPU 패널:** 두 지연 패널의 끝 중 높은 부하까지.
- 축: CPU 0–16 core, p50 0–500 ms, p99 0–1,000 ms. 여섯 패널이 x축을 같이 쓴다.
- 붕괴 규칙에 걸린 곡선은 Linkerd L7 하나다(3,750 req/s). 그래서 세 패널 모두 3,500 req/s에서 끝난다.

**`load_curve_overload.csv`** (req/s). 그림은 읽지 않는다.

| 열 | 뜻 |
|---|---|
| `first_dropped_rps_cpu_points`, `first_dropped_rps_latency_points` | 이 부하부터 모든 점이 drop 또는 실패. 빈 칸이면 잰 가장 높은 부하까지 없음 |
| `highest_clean_rps_latency_points`, `highest_clean_rps_cpu_points` | drop·실패 없이 받은 가장 높은 부하. 이 데이터에서는 그 부하의 p99가 모두 1초 아래라 REPORT 3.3 표의 "최대 처리량"과 같다 |
| `single_points_left_out_cpu`, `single_points_left_out_latency` | 그 아래에서 따로 뺀 점(이 데이터에는 없다) |

**`host_added_over_no_sidecar.csv`** (drop이 없고, 실패가 없거나 5% 미만인 점). 모든 줄을 그린다.

| 열 | 뜻 |
|---|---|
| `rate_rps` | 보낸 부하. 그림의 x |
| `mesh_host_cores`, `no_sidecar_host_cores` | 같은 부하에서 mesh와 no sidecar의 host CPU(`load_curve.csv`의 `host_cores`와 같은 값) |
| `added_pct_of_no_sidecar` | `(mesh − no sidecar) ÷ no sidecar × 100`. 그림의 y |
| `mesh_host_15_cores_or_more` | mesh의 host가 15 core 이상인지. 그림에는 표시하지 않고, `../fig/README.md`의 "뺀 것"이 그런 첫 부하를 인용한다 |
| `status` | `load_curve.csv`의 `status`와 같은 값과 뜻이다. 이 파일에는 `clean`, `low_rps`, `some_failed`만 있다(`dropped`, `failed`인 부하는 넣지 않는다). `clean`이 아니면 빈 원이다 |

- 빈 원은 같은 (`mesh`, `policies`, `rate_rps`)의 `load_curve.csv` `status`가 `clean`이 아닌 점이고, 이 파일의 `status`가 `clean`이 아닌 줄과 같다(`plot_figs.py`가 확인한다). 이 파일의 줄은 모두 `clean`이라 OB의 `fig_added`에는 빈 원이 없다.
- drop된 부하와 5% 이상 실패한 부하는 이 파일에 넣지 않는다. OB에는 `some_failed`인 부하가 없다. drop 없이 요청이 실패한 부하는 Istio sidecar 정책 모두의 3,250, 4,250 req/s 둘인데, 실패가 78%, 77%(`failed`)라 넣지 않는다.

**`proxy_cpu_r500.csv`** (core). 모든 줄을 그린다.

| 열 | 뜻 |
|---|---|
| `proxy` | proxy 종류: `sidecar`(모든 pod의 sidecar 합, 그림에는 "sidecars"), `ztunnel`, `waypoint`, `cilium-envoy`. 칸 위의 이름 |
| `passes_per_call` | 서비스 사이 호출 하나가 그 proxy를 지나는 횟수. 그림에는 없고 `../fig/README.md`의 "뺀 것"에 있다 |
| `user_cores`, `kernel_cores` | 그 proxy container들의 user 시간과 kernel 시간(cgroup). 진한 칸과 옅은 칸, 칸 안의 숫자. 줄 끝 숫자는 그 mesh의 모든 줄의 합이고, 괄호는 Istio sidecar 줄의 합 대비 변화다 |

**`perf_split.csv`** (proxy의 perf cycle 중 비율, 0–1). 분류 기준은 `CLASSIFICATION.md`에 있다.

| 열 | 뜻 |
|---|---|
| `kernel` | networking + kernel: proxy의 kernel 시간(TCP, 깨어남, syscall) |
| `l7_parsing` | L7 parsing: HTTP/2·HTTP codec과 stream 처리 |
| `other` | runtime: event loop 등(어느 규칙에도 맞지 않은 proxy 코드 포함) |
| `l7_policy`, `telemetry`, `mtls` | policy(routing, 부하 분산, retry·timeout, rate limit, 인가), telemetry, mTLS |
| `outside_of_all` | host 전체 cycle 중 앱과 proxy 어느 쪽에도 넣지 못한 비율 |

**`plot_settings.csv`**

| 항목 | 뜻 |
|---|---|
| `app_name` | 그림 제목의 앱 이름 |
| `load_curve_p99_end_ms`, `load_curve_p50_end_ms` | 그림 C의 p99·p50 곡선이 끝나는 값이자 그 축의 끝(1,000, 500 ms) |
| `fig_alternatives_xmax` | Fig. D의 가로축 끝(core) |

- `export_figdata.py`는 그림 아래 설명 문구도 이 파일에 쓴다. 그림 안에 설명 글을 두지 않으므로 이 파일에는 그림이 읽는 항목만 둔다.

### 그림이 그린 값 (`fig_<그림>.csv`)

모두 `plot_figs.py`가 그림을 그리면서 쓴다. 그린 원소 하나에 한 줄이고, 그린 순서다. 숫자는 반올림하지 않았고, 그림에 적힌 글자는 `label`·`text` 열에 그대로 있다.

**`fig_policy_all.csv`** (core, 막대 칸 하나에 한 줄)

| 열 | 뜻 |
|---|---|
| `mesh`, `rate_rps` | 막대(x축의 이름), 부하 |
| `segment` | 칸: `No sidecar`(회색), `+ L7 proxy path`(mesh 색; ambient는 `+ L7 proxy path: ztunnel`, `+ L7 proxy path: waypoint` 두 칸), `+ every supported policy`(빗금) |
| `fill` | 칸의 채움: `grey`, `solid <색>`, `hatch <색>` |
| `bottom_cores`, `height_cores`, `top_cores` | 칸의 아래끝, 높이, 위끝 |
| `label_in_segment`, `label_in_segment_pct_of_no_sidecar` | ambient 칸 안의 글자와 그 % 값 |
| `label_above_bar`, `label_above_bar_x_no_sidecar` | 막대 위의 배수 글자와 그 값(빗금 칸의 줄에 적는다) |

**`fig_policy_cost_r500.csv`** (표 칸 하나에 한 줄, 그림의 위에서 아래, 왼쪽에서 오른쪽 순)

| 열 | 뜻 |
|---|---|
| `row` | 입력(`policy_cost_r500.csv`)의 줄 이름 |
| `group_heading` | 그 줄이 속한 묶음 제목. 묶음 밖의 줄(경로 두 줄, 정책 모두)은 빈 칸 |
| `row_label` | 왼쪽에 적은 줄 이름 |
| `mesh` | 열 |
| `cell_text` | 칸에 적은 글자(`+41%`, `always on` 등) |
| `cell_pct_of_no_sidecar` | 칸 숫자의 값. 글자만 있는 칸은 빈 칸 |
| `shaded_above_noise` | 칠했는지(`yes`, `no`). 글자만 있는 칸은 빈 칸 |
| `unit_line_no_sidecar_host_cores` | 그림 위 단위 줄의 no sidecar host |
| `legend_noise_pct`, `legend_noise_cores` | 범례의 잡음 폭 |

**`fig_load.csv`** (그린 점 하나에 한 줄)

| 열 | 뜻 |
|---|---|
| `panel` | `(a)`–`(f)` |
| `row` | 줄 제목: `L7 proxy path only`(a–c), `Every supported policy`(d–f) |
| `quantity` | `host CPU`, `p50`, `p99` |
| `mesh`, `policies`, `config` | 곡선 |
| `offered_rps` | 그 점의 보낸 부하 |
| `x_achieved_rps` | x: 성공 처리량 |
| `y`, `y_unit` | y와 그 단위(`cores`, `ms`) |
| `hollow` | `yes`면 빈 원 |

**`fig_added.csv`** (그린 점 하나에 한 줄)

| 열 | 뜻 |
|---|---|
| `panel`, `row` | `(a)` L7 경로만(`L7 proxy path only`), `(b)` 정책 모두(`Every supported policy`) |
| `mesh`, `policies`, `config` | 곡선 |
| `x_offered_rps` | x: 보낸 부하 |
| `y_added_pct_of_no_sidecar` | y: mesh가 no sidecar보다 더 쓰는 host CPU(%) |
| `hollow` | `yes`면 빈 원 |
| `status` | 그 점의 `host_added_over_no_sidecar.csv` `status`(`clean`, `low_rps`, `some_failed`): 빈 원인 까닭 |

**`fig_alternatives.csv`** (core, 막대 칸 하나에 한 줄)

| 열 | 뜻 |
|---|---|
| `mesh`, `rate_rps` | 줄(y축의 이름), 부하 |
| `proxy_label` | 칸 위의 이름(`sidecars`, `ztunnel`, `waypoint`, `cilium-envoy`) |
| `part` | `user space`(진한 칸), `kernel`(옅은 칸) |
| `left_cores`, `width_cores` | 칸의 시작과 폭 |
| `label_in_segment` | 칸 안의 숫자. 칸이 x축 폭의 6%보다 좁으면 적지 않아 빈 칸 |
| `mesh_total_cores`, `mesh_total_change_pct_vs_istio_sidecar`, `row_end_label` | 줄 끝의 합계, Istio sidecar 대비 변화(Istio sidecar 줄은 빈 칸), 줄 끝에 적은 글자 |

## 출처

- 원본 측정: `microservices-demo/mesh-bench/results/` 아래 `p26-20261111-noc6`(+ `load/`, `perf/`), `p26-20261111-noc6-lowload-noperf`, `p26-20261111-noc6-lowload-perf`, `p26-20261111-noc6-redo`, `p26-20261111-noc6-knee`(`r1`, `r2`). 점마다 `summary.json`, `snap.json`(CPU 시작·끝), `meta.json`(container 목록), `k6.json`이 있다.
- `points.csv`, `cpu.csv`: `mesh-bench/overhead/export_raw.py p26 <이 폴더>`
- 그림의 입력 CSV, `plot_settings.csv`, `conditions.csv`: `mesh-bench/overhead/export_figdata.py p26 <이 폴더>`. 원본은 입력을 `fig_<그림>.csv`, `fig_text.csv`라는 이름으로 쓴다. 이 폴더의 이름으로 쓰는 사본이 `../scripts/overhead/export_figdata.py`이고, 그림의 입력 CSV와 `conditions.csv`는 그 사본이 썼다. 사본은 원본과 네 가지가 다르다: 파일 이름, `host_added_over_no_sidecar.csv`의 `status` 열(요청 몇 개가 실패하고 drop이 없는 점도 쓰지만 OB에는 없다), 이름 열의 값과 열 이름(`No sidecar`, `every supported policy`, `*_no_sidecar`, `conditions.csv`의 `L7 proxy path only`, `load_curve.csv` `status`의 `some_failed`), 그리고 `load_curve.csv`에 요청당 proxy CPU(`proxy_ms_per_request`, 그림과 REPORT가 읽지 않음)를 쓰지 않는 것이다. 점마다 host CPU 등을 계산한 중간 표 `mesh-bench/results/p26-20261111-noc6/ana/points.csv`(`results/policy-20261108-smtoff/ana/export_points.py`)를 읽는다.
- `perf_split.csv`: `mesh-bench/results/p26-20261111-noc6/perf/ana/perf_split.py`(`overhead/classify.py`로 만든 점마다의 `buckets.json`). 두 script의 사본은 `../scripts/`에 있다(`CLASSIFICATION.md`).
- `fig_<그림>.csv`: `measurement/plot_figs.py . ../fig`(이 폴더에서)가 그림과 함께 쓴다.
