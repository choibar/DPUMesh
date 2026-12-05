# scripts: DSB hotelReservation(choibar fork) 측정에 쓴 스크립트

`../raw`의 데이터와 `../fig`의 그림을 다시 만드는 데 필요한 스크립트다(65개). 폴더 이름은 원래 위치와 같다. 스크립트가 서로를 `../overhead/` 같은 상대 경로로 부르기 때문이다.

| 폴더 | 원래 위치 | 내용 |
|---|---|---|
| `dsb-choibar/` | `microservices-demo/mesh-bench/dsb-choibar/` | 단계 실행(`chain-dsb.sh`, `node.sh`), hotelReservation 배포(`mk.py`, `run_dsb.py`, `run_dsb_baselines.sh`), 빌드와 패치(`build.sh`, `patch_hotel.py`, `hotel-src/`), 배치 고르기와 진단 목록(`layout/`), 다른 프로세스 CPU 기록(`othercpu.py`, `othercpu_sum.py`), 병목 진단(`diag_hook.sh`, `diag_sum.py`, `diag_live.sh`, `switch_sum.py`, `percpu_idle.py`), cilium-envoy의 CPU request(`cilium-envoy-req4.yaml`), 진단용 Cilium 설정(`cilium-hubbleoff-log.yaml`, `cilium-log-on.yaml`) |
| `overhead/` | `microservices-demo/mesh-bench/overhead/` | OB와 같이 쓰는 측정기(`run_mi.py`, `run.py`, mesh 설치)와 그림 데이터 계산 |
| `wrk2/` | choibar fork `hotelReservation/wrk2/scripts/hotel-reservation/` | 모든 점에 쓴 공식 workload 스크립트 `mixed-workload_type_1.lua`. 수정하지 않았다. md5는 jet1에서 쓴 파일과 같다(`6fb87fb3f3dcc3756604e00071a4cf5d`, `chain.log`에 기록) |
| `helpers/` | 측정 세션의 작업 폴더 | `sudo2`(jet2 root), `j1`(jet1 ssh), `askpass` |
| `ana/` | `mesh-bench/results/` 아래 각 `ana/` | 점 표(`export_points.py`), 정책 비용(`policy_cost.py`), perf 분해(`perf_split.py`) |

그림 그리기는 `measurement/plot_figs.py`(맨 위)다.

## 측정

모두 `dsb-choibar/chain-dsb.sh PART...`로 실행했다. 결과 폴더(`P_OUT`)는 `microservices-demo/mesh-bench/results/` 아래다. 배치는 `HR_LAYOUT=frontend=6,search=4,profile=2,reservation=2,rate=2`(나머지 서비스 1)이다.

| 순서 | PART | 결과 | 내용 |
|---|---|---|---|
| 1 | `layout=layout/sel3.txt` | `dsb-choibar-layout2-20261112-noc6` | 배치 후보 24·30·35 pod(k4, k6, k8)에서 mesh마다 L7 경로만 구성의 부하 곡선 |
| 2 | `layout=layout/sel4.txt` | `dsb-choibar-layout3-20261113-noc6` | 막힌 서비스만 늘린 27 pod(frontend 6, reservation 2), 29 pod(+ search 3, rate 2, Istio) |
| 3 | `layout=layout/sel5.txt` | `dsb-choibar-layout4-20261113-noc6` | 29 pod에서 모든 mesh |
| 4 | `layout=layout/sel6.txt` | `dsb-choibar-layout5-20261113-noc6` | 30 pod(search 4)에서 Cilium |
| 5 | `policy load perf lowload` (`R_TOP=20000 R_N0_TOP=30000`) | `dsb-choibar-l30-20261113-noc6` (+ `load/`, `perf/`, `lowload/`) | 본 측정: 모든 구성의 250, 500, 1,000 req/s와 요청 하나씩, 부하 곡선(1,000 req/s부터 500 간격), 500 req/s perf, 100·250 req/s |
| 6 | `sideload=I2all-all ambload=2x4` (같은 환경 변수) | `dsb-choibar-l30-20261113-noc6/load` | 5에서 빠진 Istio sidecar `I2all-all` 곡선과 Istio ambient waypoint 4 × 4 곡선 |
| 7 | `layout=layout/diag8.txt` | `dsb-choibar-diag8-20261113-noc6` | Cilium `C2-l7`, `C2l-log`, `C2all-all`을 진단 기록과 함께 5,000–8,500 req/s |
| 8 | `layout=layout/diag9.txt` | `dsb-choibar-diag9-20261113-noc6` | Cilium `C2-l7`, `C2l-log`의 5,000, 8,000 req/s. 측정 구간 안에서 cilium-envoy·cilium-agent의 sched_switch 스택, agent CPU 스택과 goroutine, socket 큐, thread 상태(`diag_live.sh`) |
| 9 | `layout=layout/diag10.txt` | `dsb-choibar-diag10-20261113-noc6` | Cilium `C2l-log`를 Hubble 끔(`cilium-hubbleoff-log.yaml`, access log는 켬)과 기본값(`cilium-log-on.yaml`)으로 6,000 req/s부터. 8,000 req/s는 `diag_live.sh`로 기록 |
| 10 | `layout=layout/diag11.txt` | `dsb-choibar-diag11-20261113-noc6` | Cilium `C2l-log`를 Hubble 켬·끔으로 7,000, 8,000 req/s. cilium-agent의 pprof(CPU, mutex 경합, blocking, goroutine; `cilium-log-hubble*-pprof.yaml`, `diag_live.sh`의 `LIVE_PPROF=1`) |

`chain-dsb.sh`가 같이 쓰는 것:
- `node.sh`: jet2·jet1의 클럭, uncore, SMT, C6·C6P를 설정하고 끝날 때 되돌린다.
- `merge_parts.py`: 부하 구간마다 다른 waypoint 설정으로 잰 ambient를 한 구성으로 묶는다.
- `wp_hot.py`: ambient 부하 곡선에서 다음 waypoint 설정(2 × 4 → 4 × 4 → 6 × 4)을 잴지 정한다. A2-l7의 waypoint thread가 0.8 core에 닿았거나, 곡선 끝에서 jet2의 idle이 0.3 core보다 많으면 잰다.
- `othercpu.py`: 측정 내내 jet2·jet1의 프로세스별 CPU를 10 s마다 기록한다(`othercpu-jet*.jsonl`). `run_mi.py`는 점마다 그 CPU 구간의 다른 프로세스 CPU를 보고, 0.3 core 이상이면 그 점을 바로 다시 잰다(`MI_REDO_CORES`).
- 진단 분석: `percpu_idle.py CPUIDLE POINT...`(점의 CPU 구간에서 CPU별 idle), `switch_sum.py PERF_DATA`(thread가 CPU를 놓은 곳), `pprof_sum.py PROFILE.pb.gz [PATTERN...]`(Go pprof를 Go 도구 없이 읽음)
- 기록용: `cpuidle_log.py`(C-state 체류와 CPU별 `/proc/stat`, 1 s마다), `layout_dsb.py`·`sum_dsb.py`(단계 끝의 요약표), `diag_hook.sh`(`MI_POINT_HOOK`: 점 앞뒤의 PSI, run-queue, Envoy·cilium-agent 통계와 thread CPU)

## 측정값에서 그림까지

```
python3 ana/export_points.py <results>/dsb-choibar-l30-20261113-noc6/ana dsbp   # 점 표 (host CPU 등)
python3 overhead/classify.py <results>/dsb-choibar-l30-20261113-noc6/perf/*/rep1/r500   # perf -> buckets.json
python3 ana/perf_split.py                                                       # perf 분해 (perf/ana/에서)
python3 overhead/export_raw.py dsbp ../raw                                      # raw/points.csv, raw/cpu.csv
python3 overhead/export_figdata.py dsbp ../raw                                  # 그림의 입력: raw/host_policy_all_r500.csv 등(raw/README.md), plot_settings.csv, conditions.csv
python3 ../../plot_figs.py ../raw ../fig                            # fig/*.png, pdf와 raw/fig_<그림>.csv(그린 값)
```

- 정책 비용은 `ana/policy_cost.py`가 계산하고, `export_figdata.py`가 읽는다.
- `raw/perf_split.csv`는 `perf_split.py`가 쓴 `perf_split.json`을 열 그대로 옮긴 것이다.
- `export_figdata.py`는 `overhead/load_points.py`(부하 곡선의 점 고르기, ambient의 waypoint 규칙)와 `overhead/cpu_split.py`(Fig. D)를 쓴다.
- `overhead/export_figdata.py`는 원본(`mesh-bench/overhead/export_figdata.py`)과 네 가지가 다르다.
  - 쓰는 파일 이름: 원본은 그림의 입력을 `fig_<그림>.csv`, `fig_text.csv`라는 이름으로 쓰고, 이 사본은 `../raw/`의 이름(`host_policy_all_r500.csv`, `policy_cost_r500.csv`, `load_curve.csv`, `load_curve_overload.csv`, `host_added_over_no_sidecar.csv`, `proxy_cpu_r500.csv`, `plot_settings.csv`)으로 쓴다.
  - `host_added_over_no_sidecar.csv`: 원본은 drop·실패가 없는 점만 쓰고, 이 사본은 요청 몇 개(5% 미만)가 실패하고 drop이 없는 점도 쓰며 점의 상태 열 `status`를 더한다(`../raw/README.md`).
  - 이름: 이름 열의 값과 열 이름이 `measurement/`의 용어를 따른다(구성 `No sidecar`, 정책 줄 `every supported policy`, 열 `*_no_sidecar`, `conditions.csv`의 `L7 proxy path only`). 원본과 `load_points.py`, `ana/policy_cost.py`는 예전 이름(`No mesh` 등)을 쓰고, 사본이 쓸 때 바꾼다. 구성 키(`N0-nosidecar` 등)는 그대로다. 부하의 상태 `status`도 `measurement/`의 한 가지 값(`clean`, `low_rps`, `dropped`, `some_failed`, `failed`)으로 쓴다: `load_points.py`는 drop 없이 요청 몇 개가 실패한 부하도 `dropped`라 부르고, 사본은 그 부하를 `some_failed`로 쓴다.
  - `load_curve.csv`에 `proxy_ms_per_request`(요청당 proxy CPU)를 쓰지 않는다. 그림과 REPORT가 읽지 않는 열이다.
  - 지금 `../raw/`의 그림 입력 CSV와 `conditions.csv`는 이 사본이 썼다(`overhead/` 옆에 `mesh-bench/results`를 가리키는 `results` 링크를 두고 실행했다. 스크립트가 `../results/<결과>/ana`를 읽기 때문이다). `raw/fig_<그림>.csv`는 `plot_figs.py`가 그림을 그릴 때 그린 값으로 쓴다.
- `export_figdata.py`는 `plot_settings.csv`에 그림 아래 설명 문구도 쓰고, `load_curve_overload.csv`도 쓴다. `../raw/`에는 그림과 REPORT가 읽는 것만 남겼다: `plot_settings.csv`는 `plot_figs.py`가 읽는 항목만, `load_curve_overload.csv`는 두지 않았다(`../raw/README.md`).

## 주의

- **경로:** 스크립트 안의 경로는 원래 위치를 가리킨다(`mesh-bench/...`). `chain-dsb.sh`의 `HELPERS` 기본값은 측정 세션의 작업 폴더다. 다시 돌리려면 `HELPERS`를 `helpers/`가 있는 곳으로 주면 된다.
- **비밀번호:** sudo·ssh 비밀번호 파일(`helpers/.pw`)은 넣지 않았다. `chain-dsb.sh`는 그 파일이 있어야 시작하고, 끝날 때 지운다.
- **넣지 않은 것:**
  - choibar fork 소스(commit 0c51ca2). `dsb-choibar/build.sh`가 jet2의 `~/DeathStarBench-choibar` 체크아웃을 복사하고 `patch_hotel.py`를 적용해 이미지(`hotel-reservation:choibar-0c51ca2`)를 빌드한다.
  - jet1의 wrk2 실행 파일
  - Cilium chart(`cilium-1.20.4.tgz`, 공식 배포본)
  - 다른 배치에서 쓴 진단 목록(`layout/diag1–7.txt`, `sel1–2.txt`): 35 pod를 고를 때 쓴 것으로 이 데이터에는 쓰지 않았다.
- **이 측정 뒤에 고친 것:** `run_dsb.py`의 Istio L7 확인은 frontend sidecar 전부를 합쳐 본다(5에서 `I2all-all` 배포가 이 확인 때문에 떨어졌다). `wp_hot.py`의 host idle 조건은 5의 ambient 단계가 지난 뒤에 넣었고, 6에서 4 × 4를 쟀다. 여기 있는 것은 고친 판이다.
