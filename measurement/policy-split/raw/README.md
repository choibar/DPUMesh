# raw: 노드 하나 정책 비용 분해의 값

값은 모두 잰 값이거나 잰 값에서 계산한 값이고, 반올림하지 않았다.

| 파일 | 한 줄 | 왜 있나 |
|---|---|---|
| `split_ob.csv`, `split_dsb.csv` | 점(구성 × 부하) 하나 | 잰 점 전부와 그 분해. 그림에서 뺀 점(OB 2,000 req/s의 All 네 개)과 250 req/s 데움 점도 있다 |
| `fig_policy_split_ob.csv`, `fig_policy_split_dsb.csv` | 그림의 막대 하나 | 그림이 그린 값 그대로: 막대의 항목별 높이(core), 막대 꼭대기(host), 막대 위 배율 |
| `CLASSIFICATION.md` | — | 항목을 어떻게 나눴는지(그룹, perf, 이름 규칙, 한계) |

## `split_*.csv`의 열

- **키와 이름 열:**
  - `app`: `ob`(Online Boutique), `dsb`(DeathStarBench hotelReservation)
  - `mesh`: 그림의 mesh 이름(No sidecar, Linkerd, Istio sidecar, Istio ambient, Cilium)
  - `config`: 구성 키. 키이므로 이름과 달라도 그대로 둔다.
    - `N0-nosidecar`: no sidecar(mesh를 쓰지 않는 구성)
    - `L2-l7`, `I2-l7`, `A2-l7`, `C2-l7`: Linkerd, Istio sidecar, Istio ambient, Cilium의 L7 경로만(L7 proxy 경로만 켠 구성, 그림의 L7)
    - `L2all-all`, `I2all-all`, `A2all-all`, `C2all-all`: 같은 mesh의 정책 모두(그 mesh가 지원하는 정책을 모두 켠 구성, 그림의 All)
  - `rate_rps`: 보낸 부하(offered load, req/s)
  - `host`: host CPU(core). jet2 `/proc/stat` busy core에서 로그인 세션(user.slice)을 뺀 값
- **항목 열(core):** `host_app`, `rpc`, `host_kernel`, `mesh_kernel`, `l7_parsing`, `policy`, `telemetry`, `mtls`, `proxy_runtime`, `proxy_nosym`, `kernel_nocg`, `mesh_agents`, `mgmt_other`. 모두 더하면 `host`다. 그림 항목과의 대응은 `CLASSIFICATION.md` 5절에 있다.
- **측정 열:**
  - `app_cores`, `proxy_cores`: CPU 창의 앱, proxy core
  - `perf_app_cores`, `perf_proxy_cores`: perf 창에서 같은 그룹의 core. 검증용이다
  - `perf_nocg_net_cores`: perf 창에서 cgroup 밖 network softirq
  - `perf_samples`: perf 샘플 수
  - `user_slice`: 로그인 세션. host에서 뺀 값이다
  - `p50_ms`, `p99_ms`: 지연
  - `rps`: 점의 `summary.json`이 적은 달성 처리량(req/s)
  - `dropped`: drop된 요청 수. drop은 부하 생성기가 정해진 때 보내지 못한 요청이다(OB k6의 dropped iterations)
  - `fail_rate`: 실패(응답이 오류인 요청)의 비율. DSB(wrk2)에서 실패는 2xx·3xx가 아닌 응답과 소켓 오류 connect·read·write이고, wrk2 출력 `Socket errors`의 `timeout` 수는 실패가 아니다(`mesh-bench/overhead/run.py` 826–834행이 실패에서 빼고 따로 두며, wrk2는 `DeathStarBench-choibar/wrk2/src/wrk.c`의 `check_timeouts()`, 526–543행에서 2 s마다 마지막 요청을 2 s보다 전에 쓴 연결을 셀 뿐 연결을 닫거나 요청을 실패로 돌리지 않는다).
  - `dir`: 원본 점 폴더
- **보조 열:**
  - `app_ksub`, `proxy_ksub`: kernel 샘플을 다시 나눈 비율(net stack, scheduler, syscall, memory 등). 그림에는 쓰지 않는다
  - `go_frames_named`: DSB에서 이름을 얻은 Go frame / 전체 Go frame

## `fig_policy_split_*.csv`의 열

- `rate_rps`: 칸의 보낸 부하(req/s). `mesh`, `config`: 위와 같다. `bar`: 막대 아래 라벨(No sidecar, L7, All)
- 항목 이름 열(Host application부터 Management까지): 막대 안 그 항목의 높이(core). 그림 범례의 이름 그대로다
- `host_cores (bar top)`: 막대 꼭대기 = host CPU(core)
- `label above the bar (host / no sidecar host)`: 막대 위 배율. 같은 부하의 no sidecar host CPU로 나눈 값이다(no sidecar 막대는 비어 있다)
