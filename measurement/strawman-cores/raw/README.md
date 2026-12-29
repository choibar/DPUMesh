# raw: DPU core 4개 strawman 측정의 값

값은 모두 잰 값이거나 잰 값에서 계산한 값이고, 반올림하지 않았다. 각 파일을 만든 script와 원본 결과 폴더는 `../report/REPORT.md` 7절에 있다.

## 잰 값

| 파일 | 한 줄 | 왜 있나 |
|---|---|---|
| `dpu4/points.csv` | 측정 점 하나 | 잰 점 전부: 곡선(`run` final), OB per-pod의 다른 두 배포(repeat1 = 첫 배포, repeat3; 그림의 OB per-pod 곡선은 두 번째 배포다), DPU perf 점(diag-perf, perf-load), no sidecar 확인(`config` no_mesh_check). 처리량, drop, 지연, host, DPU core(CPU 0–3, 나머지 CPU), user/system/softirq, 가장 바쁜 CPU와 worker, 원본 폴더 |
| `dpu4/dpu_cpu.csv` | 점 하나 | DPU CPU 16개 각각의 busy 비율. REPORT 2.4절(worker마다 busy가 다름) |
| `dpu4/dpu_cpu_split.csv` | 점 × CPU | CPU마다 user / system / softirq core. REPORT 2.5절 |
| `dpu4/dpu_perf_split.csv` | perf 점 하나 | 구성 여섯 개의 DPU CPU 분해(REPORT 3절). 항목별 core, 샘플 비율, perf·stat busy |
| `dpu4/dpu_perf_split_load.csv` | perf 점 하나 | 두 최적화 구성의 같은 분해를 OB 부하마다(REPORT 4절) |
| `dpu4/load_mechanism.csv` | 점 하나 | 위 분해를 요청당 값으로 바꾸고, worker 잠듦과 DPU 포트 packet을 더한 것(REPORT 4절) |
| `dpu4/asis_wake_trend.csv` | 곡선 점 하나 | Linkerd as is 네 구성의 요청당 DPU CPU, 잠듦, packet, flow 수(REPORT 3.2절) |
| `workloads/gap_by_workload.csv` | 점 하나 | 네 workload에서 두 최적화 구성의 요청당 DPU CPU, packet, 잠듦(REPORT 4.3절) |
| `workloads/dpu_perf_split_load_dsb.csv` | perf 점 하나 | DSB 두 최적화 구성의 부하별 분해(REPORT 4.3절의 DMA transport 409 → 15 µs) |

## 그림의 입력과 그림이 그린 값

| 파일 | 그림 | 한 줄 |
|---|---|---|
| `dpu4/curves_ob.csv`, `curves_dsb.csv` | 곡선 그림의 입력 | 구성마다 유효한 곡선 점과 그 상태(clean / dropped / failed) |
| `dpu4/fig_steps_ob.csv`, `fig_steps_dsb.csv` | `fig_steps_*` | 그린 점 하나. (a) p99는 p99 1 s를 처음 넘는 점까지, (b) DPU와 (c) host는 최대까지 그린다. 그리지 않은 칸은 비어 있다 |
| `dpu4/fig_dma_asis_ob.csv`, `fig_dma_asis_dsb.csv` | `fig_dma_asis_*` | 위와 같다 |
| `dpu4/fig_dpu_split.csv` | `fig_dpu_split` | 막대 하나. 항목별 높이(core)와 합 |
| `dpu4/fig_load_mechanism.csv` | `fig_load_mechanism` | 점 하나. (a)·(b) 막대의 항목별 요청당 core-µs, (c) 요청당 잠듦, (d) 요청당 packet |
| `workloads/fig_gap_by_workload.csv` | `fig_gap_by_workload` | 그린 점 하나. 1행 요청당 DPU CPU, 2행 요청당 packet |

## 키와 이름 열

키는 측정 도구와 script가 쓰는 값이라 이름과 달라도 그대로 둔다. 이름 열은 그림의 범례와 같다.

| 키 | 구성 |
|---|---|
| `config` `stock_linkerd`, `cfg` `L2-l7` | Linkerd as is per-node |
| `config` `stock_linkerd_pod`, `cfg` `L2p-l7` | Linkerd as is per-pod |
| `config` `stock_linkerd_dma`, `cfg` `L2d-l7` | Linkerd as is over DMA per-node |
| `config` `stock_linkerd_pod_dma`, `cfg` `L2pd-l7` | Linkerd as is over DMA per-pod |
| `config` `strawman`, `cfg`·`config` `S2-l7` | Optimized proxy |
| `config` `dpumesh`, `cfg`·`config` `D2-l7` (microbench와 closed loop는 `D3-l7`) | Optimized transport (DPUMesh) |
| `config` `no_mesh_check` (`points.csv`) | no sidecar(mesh를 쓰지 않는 구성), 5절의 확인 측정 |

- **`step`** (`points.csv`): 회의 자료에서 설계에 붙인 번호다(1 = Linkerd as is 네 구성, 2 = Optimized proxy, 3 = Optimized transport). 키로만 남긴다.
- **`run`**: `final` = 그림의 곡선, `repeat1`·`repeat3` = OB per-pod의 다른 두 배포, `diag-perf` = REPORT 3절의 perf 점, `perf-load` = REPORT 4절의 perf 점.
- **`side`** (`workloads/gap_by_workload.csv`): `tcp` = Optimized proxy, `dma` = Optimized transport.
- **`mesh`** (`curves_*.csv`)와 **`configuration`** (`fig_*.csv`): 그림이 보이는 구성 이름(예: Strawman: Linkerd as is (per-node), DPUMesh: optimized transport). `fig_dpu_split.csv`는 막대 아래 이름(예: Linkerd as is over DMA per-node)이다.
- **`stock_frames_named`** (`dpu_perf_split*.csv`): 공식 release binary로 잰 11-20 기록을 debug 파일로 이름 붙일 때(`CLASSIFICATION.md` 7절) 이름을 얻은 샘플 / 이름이 없던 샘플이다. 이 폴더의 점은 symbol이 있는 직접 빌드 binary라 비어 있다.
- **열 이름의 단위:** `_cores` = core, `_ms` = ms, `core_us`·`us_per_req`·`(core-us per request)` = core-µs/요청, `rate`·`rate_rps` = 보낸 부하(offered load, req/s; `points.csv`의 `lat1`은 요청을 하나씩 보낸 지연 측정), `achieved_rps` = 달성 처리량(req/s), `dropped` = drop된 요청 수, `fail_rate` = 실패(응답이 오류인 요청)의 비율. DSB(wrk2)에서 실패는 2xx·3xx가 아닌 응답과 소켓 오류 connect·read·write이고, wrk2 출력 `Socket errors`의 `timeout` 수는 실패가 아니다(`mesh-bench/overhead/run.py` 826–834행이 실패에서 빼고 따로 두며, wrk2는 `DeathStarBench-choibar/wrk2/src/wrk.c`의 `check_timeouts()`, 526–543행에서 2 s마다 마지막 요청을 2 s보다 전에 쓴 연결을 셀 뿐 연결을 닫거나 요청을 실패로 돌리지 않는다).

## 분류 기준

`CLASSIFICATION.md`: DPU CPU를 항목으로 나눈 방법(perf, 샘플 규칙, 열과 그림 항목의 대응, 알려진 한계와 그 크기).
