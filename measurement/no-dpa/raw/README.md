# raw: 측정 데이터

DPU core 하나(와 둘)에서 Go gRPC echo를 아홉 구성으로 잰 데이터다. jet2 한 대와 그 BlueField-3에서 2026-12-06에 쟀다. 조건은 `measurement/microbench`의 Optimized transport 행과 같고, 모든 조건은 `conditions.csv`에 있다.

DPUMesh의 worker는 busy-poll을 쓰지 않는다(`DMESH_BUSY_POLL=0`). busy-poll을 켠 구성은 이름에 ", busy-poll"이 붙는다.

| `mode` | 구성 (`configuration`) | 무엇이 전송하나 | worker |
|---|---|---|---|
| `M` | DPUMesh (DPA): main + PR, measurement/microbench와 같은 설정 | 양방향 DPA thread | 1 |
| `As` | Arm transfers: M에 `DMESH_ARM_DMA=both DMESH_ARM_SLEEP=1`. DPA thread가 하던 전송을 worker의 Arm core가 하고, tail이 50 µs 동안 그대로면 poller가 잠들며, 그것을 본 host의 post가 깨운다. 그림의 Arm 구성이다 | 양방향 worker의 Arm core | 1 |
| `A0` | Arm transfers, always polling: M에 `DMESH_ARM_DMA=both`만 더했다. As에서 잠들기를 뺀 것이고, poller가 쉬지 않는다 | 양방향 worker의 Arm core | 1 |
| `Mbp` | DPUMesh (DPA), busy-poll: M에 `DMESH_BUSY_POLL=1` | 양방향 DPA thread | 1 |
| `A` | Arm transfers, busy-poll: A0에 `DMESH_BUSY_POLL=1` | 양방향 worker의 Arm core | 1 |
| `B` | Host-driven forward: M에 `DMESH_HOST_FWD=1 DMESH_ARM_DMA=rev`, pod에 `DPUMESH_HOST_FWD=1` | host → DPU는 host CPU, DPU → host는 Arm core | 1 |
| `M2`, `A02`, `A2` | M, A0, A(busy-poll)를 worker 2개(DPU CPU 1–2)로. 이름은 각각 DPUMesh (DPA), Arm transfers, always polling, Arm transfers, busy-poll | M, A0, A와 같다 | 2 |

| `run` | 뜻 | 원본 (`mesh-bench/results/`) |
|---|---|---|
| `1` | 1회차: M Mbp A B M2 A2 순서 | `nodpa-20261206-noc6/<mode>-1` |
| `2` | 2회차: 거꾸로 A2 M2 B A Mbp M | `nodpa-20261206-noc6/<mode>-2` |
| `2b` | M2 2회차를 다시 잰 것. 첫 시도(`superseded = yes`)는 2,000 calls/s에서 부하 생성기 rpc-size가 panic으로 결과 없이 끝났다(`sync: WaitGroup is reused before previous Wait has returned`, 측정 구간을 닫은 뒤 부하를 멈추는 코드의 race). 같은 binary로 다시 쟀다 | `nodpa-20261206-noc6/m2-2b` |
| `i` | instruction 측정: 고정 부하 여섯 점(500, 1,000, 2,000, 4,000, 8,000, 12,000). 점마다 잰 뒤 같은 부하의 두 번째 client 동안 worker core의 instructions와 cycles를 셌다 | `nodpa-inst-20261206-noc6/<mode>-i`, As는 `nodpa-sleep-inst-20261206-noc6/as-i` |
| As의 `1`, `2` | As 1회차와 2회차. As, M 확인(`c`), As 순서로 쟀다 | `nodpa-sleep-20261206-noc6/as-1`, `as-2` |
| A0의 `1`, `2`, `i` | A0의 sweep 두 회차와 instruction 측정. As, M 확인과 같은 binary다 | `nodpa-a0-20261206-noc6/a0-1`, `a0-2`, `nodpa-a0-inst-20261206-noc6/a0-i` |
| A02의 `1`, `2` | A02의 sweep 두 회차. A0와 같은 binary다 | `nodpa-a02-20261206-noc6/a02-1`, `a02-2` |
| `c` | M을 As와 같은 binary(proxy b93c1ca60f62, host library 792daf0df494)로 다시 잰 것. binary를 바꾼 것이 M을 바꾸지 않았는지 보는 확인이다. 그림에는 쓰지 않는다 | `nodpa-sleep-20261206-noc6/m-c` |
| `ci` | `c`의 instruction 측정. 그림에는 쓰지 않는다 | `nodpa-sleep-inst-20261206-noc6/m-ci` |

이 폴더의 CSV만으로 `../fig`의 그림을 다시 그릴 수 있다(`../scripts/nodpa.py`).

- **값:** 잰 값, 또는 잰 값에서 계산한 값(kernel = system + irq + softirq, instructions/s = 센 수 ÷ 5 s)을 반올림 없이 그대로 적었다.
- **무효 점:** 행은 남기고 `valid = no`와 사유를 적었다. 곡선을 끝낸 과부하 점이다. 그림에는 `valid = yes`이고 `superseded`가 비어 있고 `run`이 `c`, `ci`가 아닌 점만 쓴다.

## `nodpa_points.csv`

점 하나(요청률 하나)에 한 줄.

| 열 | 뜻 |
|---|---|
| `mode`, `configuration`, `workers`, `run`, `superseded` | 위 표 |
| `offered` | 보낸 부하(calls/s) |
| `valid`, `invalid_reason` | 무효 사유: 실패한 호출, 요청의 90% 미만 완료, p99 1 s 이상, 부하 생성기가 결과 없이 끝남 |
| `achieved`, `errors` | rpc-size가 측정 구간 10 s에 끝낸 호출/s, 실패한 호출 수 |
| `p50_ms`, `p90_ms`, `p99_ms` | 지연(호출의 예정 시각부터, rpc-size) |
| `host_cores`, `login_cores` | jet2 `/proc/stat` busy − `user.slice`(로그인 세션), 그 로그인 세션 |
| `server_cores`, `client_cores` | server pod, client pod의 cgroup CPU |
| `dpu_busy_cores` | DPU 16 CPU의 busy 합 |
| `proxy_cores` | DPU proxy process의 CPU(`/proc/<pid>/stat`) |
| `worker_cpus`, `worker_cpus_busy_cores`, `worker_cpus_kernel_cores` | worker를 둔 DPU CPU, 그 CPU들의 busy 합과 kernel 몫 |
| `worker_sleeps_per_s` | worker thread가 잠든 횟수/s(voluntary context switch) |
| `cpu0_busy_share` | DPU CPU 0(main runtime, dispatcher, DPU 쪽 기록기)의 busy 비율 |
| `inst_client_calls_per_s`, `inst_client_errors` | instruction 측정의 두 번째 client가 끝낸 호출/s와 실패 수(`run = i`만) |
| `inst_count_s` | instructions를 센 구간 길이(5 s, 두 번째 client의 warm-up 1.5 s 뒤부터) |
| `worker_instructions_per_s`, `worker_cycles_per_s` | worker CPU의 retired instructions와 cycles(`perf stat`, 세기 모드), 초당 |
| `worker_instructions_per_call` | `worker_instructions_per_s` ÷ `inst_client_calls_per_s` |
| `dpu_window_s`, `host_window_s` | CPU를 잰 구간의 길이 |
| `dpu_proxy_env` | 그 run의 DPU proxy 환경 |
| `evidence` | 배포 확인(pod, Service, DPU proxy 상태) |
| `source` | 원래 결과 폴더 |

## `nodpa_dpu_cpu.csv`

점마다 DPU CPU마다 한 줄: `busy_share`와 user / system / irq / softirq core. 측정 구간의 `/proc/stat` 차이다.

## `fig_<그림>.csv`

그림마다 그린 값 그대로다. 한 줄이 그림의 값 하나다.

| 열 | 뜻 |
|---|---|
| `panel` | 그 값이 있는 panel |
| `configuration` | 구성 |
| `value` | 무엇의 값인가: worker core busy 비율, 최대 처리량, p50, host CPU(`fig_nodpa_transport`의 (d)), p99(`fig_nodpa_p99`; 빈 점은 `p99 (ms), failed calls`, 그 성공 비율은 `share of offered calls completed` = 성공한 호출/s ÷ 보낸 부하) |
| `over` | 회차 평균(`mean of runs`) 또는 회차 하나(`run 1`, `run 2`; 최대 처리량과 `fig_nodpa_p99`의 빈 점) |
| `offered_calls_per_s` | 그 값의 부하(busy, p50, host CPU, p99) |
| `y` | 값 |

## `conditions.csv`

측정 조건 전부: 날짜, 기준(measurement/microbench), 노드 설정, DPU, Kubernetes(12-06에 같은 파일로 다시 만든 클러스터), control plane, 코드와 binary md5, 구성별 환경, 앱, 부하, DPU core 배치, instruction 측정 방법.
