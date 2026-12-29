# raw: 측정 데이터 (DeathStarBench hotelReservation, choibar fork, 30 pod, jet2·jet1의 C6·C6P 끔)

choibar fork(0c51ca2)의 DeathStarBench hotelReservation을 그 fork의 Dockerfile과 helm chart로 pod 30개로 jet2 한 대에 띄우고, no sidecar(mesh를 쓰지 않는 구성)와 Linkerd, Istio sidecar, Istio ambient, Cilium에서 잰 데이터다. 2026-11-13에 쟀다. 이 폴더의 CSV만으로 `../fig`의 그림 다섯 장을 다시 그릴 수 있다. 그림마다 무엇을 말하고 원소가 왜 있는지는 `../fig/README.md`에 있다.

```
python3 ../../plot_figs.py . ../fig      # matplotlib 필요
```

- **실험 조건:** `conditions.csv`에 모두 있다.
  - 노드: jet2 측정 대상, jet1 부하 생성. 둘 다 Intel Xeon 6515P 16 core다.
  - CPU 설정: 2.3 GHz 고정, uncore 고정, SMT off, C6·C6P 끔
  - Kubernetes와 mesh의 버전·설정, 앱과 chart에서 바꾼 것, memcached 설정과 제한 시간
  - 부하 생성기, 점 하나의 측정 구간, host CPU의 정의, 다시 잰 점의 기준
  - 서비스별 pod 수(`pods_*`)
- **pod 구성:** frontend 6, search 4, profile 2, reservation 2, rate 2, geo·recommendation·user 1개씩, memcached 3개(profile, rate, reserve), MongoDB 6개(서비스마다 1), consul 1, jaeger 1. 모두 jet2에 있다. 모든 mesh가 같은 배치를 쓴다(고른 과정은 `../report/REPORT.md` 1절).
- **부하 생성기:** 모든 점이 DeathStarBench의 wrk2와 공식 workload 스크립트 `mixed-workload_type_1.lua`(수정 없음)다.
  - wrk2 6개가 frontend Service로 보낸다(thread 12개, 연결 max(64, 부하 × 0.5)개, 요청 간격은 지수 분포).
  - 지연은 요청을 보내려던 시각부터 잰다.
  - 요청 하나씩(`lat1`): wrk2 `-t1 -c1 -R20`, 30 s.
  - 부하 곡선: 1,000 req/s부터 500 req/s 간격으로, p50 500 ms와 p99 1초에 둘 다 닿거나 요청이 5% 이상 실패할 때까지 부하마다 한 번 쟀다.
- 그림 C의 가로축은 성공 처리량(`achieved_rps`, 성공으로 끝난 요청의 처리량)이다.

## 파일

값은 모두 잰 값, 또는 잰 값에서 계산한 값을 반올림 없이 그대로 적었다.

**측정값** (점마다 잰 값 그대로. 고르거나 평균하거나 나누지 않았다)

| 파일 | 한 줄 | 왜 있나 |
|---|---|---|
| `points.csv` | 측정 점 하나 (529줄) | 점마다 잰 값이다(요청 수, 처리량, 실패, 지연 분포, CPU: jet2 전체, 로그인 세션, pod 전체, system.slice, 앱, proxy, 가장 바쁜 proxy thread). 그림과 REPORT의 표는 모두 이 값에서 나온다 |
| `cpu.csv` | 측정 점 × container 하나 (20,506줄) | container마다의 core(전체, user, kernel)다. `points.csv`의 앱·proxy CPU와 Fig. D의 user·kernel이 이 값의 합이다 |
| `conditions.csv` | 항목 하나 | 실험 조건이다. REPORT 1절과 같은 내용을 기계가 읽을 수 있게 둔다 |

**그림과 표의 입력** (`export_figdata.py`, `perf_split.py`가 측정값에서 계산해 쓴다)

| 파일 | 한 줄 | 왜 있나 |
|---|---|---|
| `host_policy_all_r500.csv` | mesh 하나 | Fig. A (`fig_policy_all`)의 입력: 500 req/s의 host CPU, no sidecar·L7 경로·정책 모두 |
| `policy_cost_r500.csv` | 정책 × mesh 한 칸 | Fig. B (`fig_policy_cost_r500`)의 입력: 500 req/s에서 정책 하나가 더하는 host CPU |
| `load_curve.csv` | 구성 × 부하 | Fig. C (`fig_load`)의 입력: 부하별 host CPU, p50, p99, 성공 처리량. 이 측정에서는 모든 부하를 그린다(아래 "그림 C가 그리는 점"). `fig_added`의 빈 원도 이 파일의 `status`로 정한다 |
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

- `export_figdata.py`가 함께 쓰는 `load_curve_overload.csv`(구성마다 처음 drop이 난 부하, 가장 높은 clean 부하, 따로 뺀 점)는 두지 않았다. 그림과 REPORT가 읽지 않고, 같은 내용이 `load_curve.csv`의 `status`에 있다. 이 측정에서는 drop이 난 부하가 없다.

## 공통 정의

- **core:** 쓰인 CPU core 수다(1.0 = core 하나를 계속 씀).
- **CPU 구간:** wrk2의 calibration(10 s)이 끝나고 0.5 s 뒤부터 7.5 s의 평균이다.
- **host CPU:** jet2의 `/proc/stat` busy core에서 로그인 세션(`user.slice`)을 뺀 값이다.
- **지연:** frontend 요청의 응답 시간이다(실패한 요청 포함). calibration 뒤 약 13 s의 값이고, 보내려던 시각부터 잰다.
- **보낸 부하(`rate`, `rate_rps`, offered load):** wrk2가 고정 도착률로 보낸 frontend 요청 수(req/s)다.
- **성공 처리량(`achieved_rps`, 그림의 achieved throughput):** 성공으로 끝난 요청의 처리량(req/s)이다.
- **drop과 실패:** drop은 부하 생성기가 정해진 때 보내지 못한 요청이다(`drop`, `dropped`). wrk2는 연결 수를 고정하고 늦게 보낸 시간을 지연에 넣으므로 이 측정에는 drop이 없다. 실패는 응답이 2xx·3xx가 아닌 요청과 wrk2의 소켓 오류(connect, read, write)다(`fail`, `fail_rate`; wrk2의 `timeout` 수는 실패가 아니다. 아래 `points.csv`의 `fail`).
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

`N0t-nosidecar-trace`는 no sidecar에 hotelReservation 자체 tracing 1%를 켠 구성이다(Jaeger 클라이언트, B3 헤더).

## 열

**`points.csv`** (지연 ms, CPU core)

| 열 | 뜻 |
|---|---|
| `src` | 어느 측정인지. 아래 표 |
| `config` | 구성 이름 |
| `wp` | ambient의 waypoint 수 × worker 수(예: `4x4`). 다른 구성은 빈 칸 |
| `rate` | 보낸 부하(req/s). `lat1`은 요청을 하나씩 보낸 측정(CPU 열 없음) |
| `reqs` | 지연 구간에 끝난 요청 수(실패 포함). wrk2 6개 각각 calibration 뒤 지연을 기록한 요청 수의 합 |
| `rps` | 완료된 요청의 처리량. wrk2 6개 각각 (기록한 요청 수 ÷ 기록 구간)의 합. 기록 구간 = wrk2가 적은 실행 시간 − 10 s − thread당 연결 수 × 1 ms |
| `fail` | 실패한 요청의 비율(0–1). 실패는 2xx·3xx가 아닌 응답과 wrk2의 소켓 오류 connect, read, write다(`../scripts/overhead/run.py`의 `wrk2_one()`, 811–818행, 측정 때 판의 사본; 지금의 `mesh-bench/overhead/run.py`에서는 826–834행. wrk2의 `timeout` 수는 `timeouts`로 따로 두고 실패에 넣지 않는다). wrk2 출력 `Socket errors: … timeout N`의 N은 실패가 아니다: wrk2(`DeathStarBench-choibar/wrk2/src/wrk.c`의 `check_timeouts()`, 526–543행)는 2 s마다 마지막 요청을 2 s(`-T` 기본값)보다 전에 쓴 연결을 하나씩 셀 뿐, 연결을 닫거나 요청을 실패로 돌리지 않는다. 같은 부하에서 no sidecar도 mesh 구성과 비슷한 수를 센다(2,000 req/s, wrk2 6개 합: `load/N0-nosidecar` 209개, 그 점의 가장 느린 요청은 6.2 ms; `load/L2-l7` 224개) |
| `drop` | 못 보낸 요청 수(wrk2는 늦은 송신을 지연으로 세므로 0) |
| `avg`, `p50`, `p90`, `p99`, `p999`, `max` | 지연의 평균, 백분위(p999 = 99.9%), 최댓값. wrk2 6개의 분포를 합친 값이다 |
| `cpu_s` | CPU 구간의 길이(s) |
| `busy` | jet2의 busy core(`/proc/stat`) |
| `login` | 로그인 세션(`user.slice`)의 core |
| `pods` | jet2의 pod 전체(`kubepods`)의 core |
| `system` | `system.slice`(containerd, kubelet 등)의 core |
| `app` | hotelReservation container(서비스, memcached, MongoDB, consul, jaeger)의 core |
| `proxy` | mesh proxy container(sidecar, ztunnel, waypoint, cilium-envoy)의 core |
| `thr` | 가장 바쁜 proxy thread의 core |

- 부하 곡선의 20개 점(Cilium `C2-l7` 9개, `C2all-all` 2개, ambient `A2-l7` 1개, `A2all-all` 8개)은 `fail`이 0이 아니다. 모두 wrk2가 센 소켓 오류(connect·read·write)로, 점 하나에 2만 3천–27만 개 요청 중 1–7개다(비율 3.7 × 10⁻⁶ – 1.0 × 10⁻⁴). 2xx·3xx가 아닌 응답은 없었다. 그림이 쓰는 16개(목록은 아래 `host_added_over_no_sidecar.csv` 항목)는 그림의 규칙대로 그림 C와 `fig_added`에서 모두 빈 원이다. 나머지 4개는 그림이 쓰지 않는 점이다: ambient waypoint 2 × 4 곡선의 `A2-l7` 10,500, `A2all-all` 1,500, 3,000 req/s와 4 × 4 곡선의 `A2all-all` 1,000 req/s(그림은 1,000 req/s를 `policy` 측정에서 쓴다).

| `src` | 원본(`mesh-bench/results/` 아래) | 내용 |
|---|---|---|
| `policy` | `dsb-choibar-l30-20261113-noc6` | 모든 구성(61개)의 250 (warm-up), 500, 1,000 req/s와 요청 하나씩 |
| `perf` | `dsb-choibar-l30-20261113-noc6/perf` | 500 req/s, perf 측정(250은 warm-up) |
| `low` | `dsb-choibar-l30-20261113-noc6/lowload` | 100, 250 req/s와 요청 하나씩, perf 없음 |
| `load` | `dsb-choibar-l30-20261113-noc6/load` | 부하 곡선. 1,000 req/s부터 500 간격. ambient는 waypoint 2 × 4와 4 × 4 두 곡선 |

**`cpu.csv`**

| 열 | 뜻 |
|---|---|
| `src`, `config`, `wp`, `rate` | 측정 점(`points.csv`와 같다) |
| `pod`, `container` | pod와 container 이름. node agent와 node cgroup은 `pod`가 `-` |
| `kind` | `app`(서비스, memcached, MongoDB, consul, jaeger), `sidecar`, `ztunnel`, `waypoint`, `cilium-envoy`, `agent`(`cilium-agent`, `istio-cni`), `node`(`system.slice`, `user.slice`) |
| `cores`, `user`, `sys` | CPU 구간의 core: 전체, user, kernel(cgroup `cpu.stat`의 `usage_usec`, `user_usec`, `system_usec`) |

**측정값에서 그림 데이터로**
- **host CPU** = `busy − login`. 관리 프로세스(containerd, kubelet, Kubernetes control plane, mesh agent 등)도 들어 있다.
- **완료 처리량** `completed_rps` = `rps`, **성공 처리량** `achieved_rps` = `rps × (1 − fail)`.
- **앱 CPU, proxy CPU** = `app`, `proxy`(= `cpu.csv`의 `app` 줄, proxy 줄의 `cores` 합).
- **Fig. D:** `cpu.csv`에서 그 구성의 500 req/s 점(`src` `policy`, ambient는 `wp` `1x8`)의 proxy 줄을 종류별로 더한 `user`, `sys`다.
- **그림이 쓰는 점:**
  - **정책 비용(Fig. A, B):** `policy`의 점. 다시 잰 구성은 없다(다른 프로세스가 CPU 구간에 0.3 core 이상 쓴 점은 그 자리에서 다시 쟀고, 이 파일에는 다시 잰 값만 있다).
  - **Fig. C와 `fig_added`:**
    - 100·250 req/s: `low`
    - 500, 1,000 req/s: `policy` (1,000은 250과 500을 지난 뒤라 배포 직후의 warm-up이 없다)
    - 1,500 req/s 이상: `load`
- **waypoint:** 250 req/s 이하 1 × 2, 500 req/s 1 × 8, 1,000 req/s 2 × 4, 1,500 req/s 이상 4 × 4. 4 × 4는 "A2-l7 곡선의 모든 부하에서 가장 바쁜 thread가 0.8 core 아래이고, 곡선 끝에서 jet2의 idle이 0.3 core 이하(host를 다 씀)"인 가장 싼 설정이다. 2 × 4는 thread가 0.73–0.79 core에서 멈추고 곡선 끝에 0.46 core가 남았다. 2 × 4 곡선도 `points.csv`에 남아 있다.

**`load_curve.csv`** (`policies`: `base` = L7 경로만, `all` = 정책 모두)

| 열 | 뜻 |
|---|---|
| `host_cores` | host CPU. (a)·(d)의 점 |
| `p50_ms`, `p99_ms` | 지연. (b)·(e), (c)·(f)의 점 |
| `achieved_rps` | 성공 처리량 = `completed_rps × (1 − fail_rate)`. 그림 C의 가로축 |
| `completed_rps` | 완료된 요청의 처리량(`points.csv`의 `rps`) |
| `dropped`, `fail_rate` | 못 보낸 요청 수, 실패한 요청의 비율 |
| `status` | 그 부하의 상태: `clean`(drop·실패 없음), `low_rps`(drop·실패는 없지만 성공 처리량이 보낸 부하의 95% 미만), `dropped`(drop이 있고 실패는 5% 미만), `some_failed`(drop 없이 요청 몇 개가 실패: 0 < 실패 < 5%), `failed`(실패 5% 이상). `measurement/`의 모든 set이 이 값들을 같은 뜻으로 쓴다. `clean`이 아니면 그림 C와 `fig_added`에서 빈 원이다 |

**그림 C가 그리는 점.** `plot_figs.py`의 `load_series()`가 `load_curve.csv`에서 고르는 규칙은 `measurement/ob/raw/README.md`의 "그림 C가 그리는 점"과 같다(p50 500 ms, p99 1,000 ms, `plot_settings.csv`). 이 측정에서는 그 규칙이 모든 줄을 남긴다.
- 곡선 하나가 구성(`mesh`, `policies`) 하나다. 위 줄 (a)–(c)는 `base`, 아래 줄 (d)–(f)는 `all`이다. 점의 x는 `achieved_rps`, y는 (a)·(d) `host_cores`, (b)·(e) `p50_ms`, (c)·(f) `p99_ms`다. `status`가 `clean`이 아닌 점은 빈 원이다.
- 부하 곡선은 p50 500 ms와 p99 1,000 ms에 둘 다 닿은 부하에서 측정을 멈췄다. 그래서 CPU 패널과 p50 패널은 그 구성의 모든 줄을 그리고, p99 패널은 p99가 처음 1,000 ms 이상인 부하까지 그린다.
- 5% 이상 실패한 부하(`failed`)와 붕괴(성공 처리량이 바로 아래 부하의 0.95배 이하)는 없다.
- 축: CPU 0–16 core, p50 0–500 ms, p99 0–1,000 ms. 여섯 패널이 x축을 같이 쓴다.
- 그린 점은 `fig_load.csv`에 있다.

**`host_added_over_no_sidecar.csv`** (drop이 없고, 실패가 없거나 5% 미만인 점). 모든 줄을 그린다.

| 열 | 뜻 |
|---|---|
| `rate_rps` | 보낸 부하. 그림의 x |
| `mesh_host_cores`, `no_sidecar_host_cores` | 같은 부하에서 mesh와 no sidecar의 host CPU(`load_curve.csv`의 `host_cores`와 같은 값) |
| `added_pct_of_no_sidecar` | `(mesh − no sidecar) ÷ no sidecar × 100`. 그림의 y |
| `mesh_host_15_cores_or_more` | mesh의 host가 15 core 이상인지. 그림에는 표시하지 않고, `../fig/README.md`의 "뺀 것"이 그런 첫 부하를 인용한다 |
| `status` | `load_curve.csv`의 `status`와 같은 값과 뜻이다. 이 파일에는 `clean`, `low_rps`, `some_failed`만 있다(`dropped`, `failed`인 부하는 넣지 않는다). `clean`이 아니면 빈 원이다 |

- `some_failed`인 16개 줄은 wrk2 소켓 오류로 요청 몇 개가 실패한 부하다: Cilium L7 9개(2,000, 2,500, 3,000, 5,500, 7,500, 8,000, 9,500, 10,500, 12,000 req/s), Cilium 정책 모두 2개(2,000, 8,000 req/s), ambient 정책 모두 5개(2,000, 3,000, 3,500, 5,000, 6,500 req/s).
- drop된 부하와 5% 이상 실패한 부하는 이 파일에 넣지 않는다. 이 측정에는 그런 부하가 없다.
- 빈 원은 같은 (`mesh`, `policies`, `rate_rps`)의 `load_curve.csv` `status`가 `clean`이 아닌 점이고, 이 파일의 `status`가 `clean`이 아닌 줄과 같다(`plot_figs.py`가 확인한다). 이 파일에서는 17개다: Cilium L7 9개, Cilium 정책 모두 3개(`some_failed` 2,000, 8,000과 `low_rps` 8,500 req/s: 성공 7,949 req/s), ambient 정책 모두 5개. Linkerd와 Istio sidecar(두 줄 모두), Istio ambient L7 경로만은 0개다.

`host_policy_all_r500.csv`, `policy_cost_r500.csv`, `proxy_cpu_r500.csv`, `perf_split.csv`, `plot_settings.csv`의 열과 그림 원소의 대응, 그리고 그림이 그린 값 `fig_<그림>.csv` 다섯 개의 열은 `measurement/ob/raw/README.md`와 같다. `perf_split.csv`의 분류 기준은 `CLASSIFICATION.md`에 있다.

## 출처

- 원본 측정: `microservices-demo/mesh-bench/results/dsb-choibar-l30-20261113-noc6`(+ `perf/`, `lowload/`, `load/`). 점마다 `summary.json`, `snap.json`(CPU 시작·끝), `meta.json`(container 목록), `wrk2-<i>.txt` 6개(요청 하나씩은 `wrk2.json`)가 있다.
  - `load/I2all-all`과 `load/amb-wp-4x4`는 본 측정 뒤(19:09–19:45) 같은 배치로 이어서 쟀다(`../report/REPORT.md` 4절).
  - 다시 잰 점의 첫 측정은 `r<rate>.busy<k>`(다른 프로세스), `r<rate>.connfail<k>`(wrk2 연결 실패)로 남아 있다: `load/L2all-all/rep1/r2000.busy1`, `load/amb-wp-2x4/A2all-all/rep1/r1000.connfail1`.
  - 다른 프로세스의 CPU: `othercpu-jet2.jsonl`(본 측정과 이어서 잰 것), `othercpu-jet1.main.jsonl`(본 측정), `othercpu-jet1.redo3.jsonl`(이어서 잰 것)
- 배치 고르기: `dsb-choibar-layout2-20261112-noc6`(24·30·35 pod), `dsb-choibar-layout3-20261113-noc6`(27·29 pod), `dsb-choibar-layout4-20261113-noc6`(29 pod, 모든 mesh), `dsb-choibar-layout5-20261113-noc6`(30 pod, Cilium)
- Cilium access log 진단: `dsb-choibar-diag8-20261113-noc6`(L7, L7 + access log, 정책 모두), `dsb-choibar-diag9-20261113-noc6`(측정 구간 안의 envoy·agent 기록), `dsb-choibar-diag10-20261113-noc6`(Hubble 끔과 기본값), `dsb-choibar-diag11-20261113-noc6`(agent pprof)
- `points.csv`, `cpu.csv`: `mesh-bench/overhead/export_raw.py dsbp <이 폴더>`
- 그림의 입력 CSV, `plot_settings.csv`, `conditions.csv`: `mesh-bench/overhead/export_figdata.py dsbp <이 폴더>`. 원본은 입력을 `fig_<그림>.csv`, `fig_text.csv`라는 이름으로 쓴다. 이 폴더의 이름으로 쓰는 사본이 `../scripts/overhead/export_figdata.py`이고, 그림의 입력 CSV와 `conditions.csv`는 그 사본이 썼다. 사본은 원본과 네 가지가 다르다: 파일 이름, `host_added_over_no_sidecar.csv`의 요청 몇 개가 실패하고 drop이 없는 점(`some_failed`)과 `status` 열, 이름 열의 값과 열 이름(`No sidecar`, `every supported policy`, `*_no_sidecar`, `conditions.csv`의 `L7 proxy path only`, `load_curve.csv` `status`의 `some_failed`), 그리고 `load_curve.csv`에 요청당 proxy CPU(`proxy_ms_per_request`, 그림과 REPORT가 읽지 않음)를 쓰지 않는 것이다. 점마다 host CPU 등을 계산한 중간 표 `mesh-bench/results/dsb-choibar-l30-20261113-noc6/ana/points.csv`(`results/policy-20261108-smtoff/ana/export_points.py`)와 정책 비용(`ana/policy_cost.py`)을 읽는다.
- `perf_split.csv`: `mesh-bench/results/dsb-choibar-l30-20261113-noc6/perf/ana/perf_split.py`(`overhead/classify.py`로 만든 점마다의 `buckets.json`)
- `fig_<그림>.csv`: `measurement/plot_figs.py . ../fig`(이 폴더에서)가 그림과 함께 쓴다.
- 측정 스크립트: `mesh-bench/dsb-choibar/`(`chain-dsb.sh`, `run_dsb.py`, `mk.py`, `patch_hotel.py`, `build.sh`)와 `mesh-bench/overhead/run.py`, `run_mi.py`(`LOADGEN=wrk2`, `WRK2_ALL=1`)
