# raw: 측정 데이터

DPU worker가 event loop의 한 iteration(1회 반복)에 completion을 모두 처리하는지, 하나만 처리하는지를 바꾼 core 1개 gRPC microbench의 데이터다. jet2 한 대와 그 BlueField-3에서 2026-12-07에 공유 클러스터로 쟀다. 모든 조건은 `conditions.csv`에 있다.

## 구성

| `configuration` | `mode` | 바꾼 것 |
|---|---|---|
| DPUMesh | W | 없음 |
| DPU worker: one completion per pass, no sleep | WP | DPU worker가 event loop의 한 iteration에 completion 하나만 처리하고, 바로 다음 iteration으로 넘어간다(`DMESH_WAKE_EACH=pass`) |

`mode`는 스크립트가 쓰는 키다. 측정용 스위치는 DPUMesh의 모드가 아니다(DPUMesh tree `test/wake-pr`의 629f9be).

같은 chain에서 잰 Host: one event per wake(WH), DPU worker: one completion per wake(WD)와 모든 구성의 instruction 측정은 이 폴더에 넣지 않았다(REPORT 7절). 그 데이터는 `mesh-bench/results/measurement-legacy-20261208/wake-batch/raw`에 있다.

## `grpc_points.csv`, `grpc_dpu_cpu.csv`

`measurement/no-dpa/intra`의 `nodpa_points.csv`, `nodpa_dpu_cpu.csv`와 같은 열이다(그 `raw/README.md`). instruction 측정의 열(`inst_*`, `worker_instructions_*`, `worker_cycles_per_s`)은 이 폴더에서는 비어 있다.

| `run` | 뜻 | 원본 (`mesh-bench/results/`) |
|---|---|---|
| `1`, `2` (DPUMesh) | sweep 두 번 | `wake-20261207-noc6/w-<run>` |
| `1` (one completion per pass) | sweep 한 번, 다시 빌드한 뒤 | `wake-20261207-noc6/wp-1` |

유효 규칙은 no-dpa와 같다: 실패한 호출이 없고, 요청의 90% 이상을 끝내고, p99가 1 s 미만이고, 로그인 세션이 1 core 미만인 점. 곡선을 끝낸 과부하 점은 `valid = no`와 사유를 적어 남겼다.

## `loop_points.csv` (profile 측정)

두 구성을 한 번씩, worker loop의 counter와 perf를 켜고 쟀다(`mesh-bench/results/wake-prof-20261207/<lw-p|lp-p>`). 한 줄이 한 점이다.

| 열 | 뜻 |
|---|---|
| `achieved`, `errors`, `p50_ms` | 측정 창의 처리량, 실패한 호출, p50 |
| `worker_cpu_busy` | 측정 창의 worker core(CPU 1) busy 비율(`/proc/stat`) |
| `loop_seconds` | counter 줄로 덮은 시간(측정 창 안에 통째로 든 1초 줄들; DPU 시계는 하네스가 잰 차이 `dpu_clock_offset_s`로 맞췄다) |
| `passes_per_s` | worker loop가 돈 iteration 수/s |
| `empty_passes_per_s` | completion을 하나도 꺼내지 않은 iteration 수/s |
| `completions_per_s` | 꺼낸 completion 수/s(DPA가 보낸 copy 완료) |
| `passes_on_at_once_per_s` | 꺼낼 수 있는 만큼 꺼내 잠들지 않고 바로 다음 iteration으로 간 수/s(DPUMesh는 8,192개, one completion per pass는 1개) |
| `passes_into_wait_per_s` | iteration 끝에 대기(select)로 들어간 수/s |
| `woken_by_completion_per_s` | 대기에서 completion 알림으로 깬 수/s |
| `woken_by_response_ready_per_s` | Linkerd가 연결에 응답을 써서 보낼 것이 생겨 깬 수/s |
| `woken_by_timer_per_s` | 1 ms 안전망 타이머로 깬 수/s |
| `woken_by_own_eventfd_per_s` | worker가 스스로 올린 eventfd로 깬 수/s(두 구성 모두 0이다) |
| `passes_per_call`, `completions_per_call`, `completions_per_pass` | 위 값을 처리량 또는 iteration 수로 나눈 값 |
| `worker_us_per_call`, `worker_us_per_pass` | `worker_cpu_busy`를 처리량 또는 초당 iteration 수로 나눈 core 시간(µs) |
| `<갈래>_cycles`, `<갈래>_share` | perf가 worker core에서 센 갈래별 cycle과 그 비율(쉬는 시간 제외). 갈래: `linkerd`(Linkerd L7), `tokio`(tokio scheduling), `dma`(DMA driver + DOCA), `kernel` |
| `<갈래>_us_per_call`, `<갈래>_us_per_pass` | `worker_us_per_call`, `worker_us_per_pass`를 그 비율로 나눈 값 |
| `perf_source` | perf 원본(`dpu_perf.txt.gz`, `perf script` 출력) |

perf는 측정 창 뒤에, 같은 부하의 client를 하나 더 띄우고 4.5 s 동안 모든 DPU CPU를 999 Hz로 sampling했다(하네스의 `DPU_PERF=1`). 측정 창에는 profiler가 없다.

## `stage_points.csv`, `stage_by_stage.csv` (단계 profile)

DPUMesh(1,000–12,000 calls/s 여섯 점)와 one completion per pass(1,000, 1,500)를 한 번씩, 점마다 측정 창 뒤에 같은 부하의 client를 하나 더 띄우고 worker core(CPU 1)에서 쟀다(`mesh-bench/results/wake-stage-20261207/<ls-w|ls-p>`, `dpu_prof.json`과 `dpu_prof_*.txt.gz`). 순서: instruction 기준 `perf record` 4.5 s, cycle 기준 `perf record` 4.5 s, `perf stat` 4 s.

`stage_points.csv` (한 줄이 한 점):

| 열 | 뜻 |
|---|---|
| `profile_client_calls_per_s`, `profile_client_errors` | 두 번째 client의 처리량과 실패한 호출 |
| `<event>_per_call` | `perf stat`이 4 s 동안 센 횟수 ÷ 그동안의 호출 수. event: `cycles`, `instructions`, `l1i_cache_refill`(L1 명령어 cache refill), `l1d_cache_refill`(L1 데이터 cache refill), `l2d_cache_refill`(L2 cache refill), `stall_frontend`(명령어를 가져오지 못해 멈춘 cycle), `stall_backend`(데이터나 실행 자원을 기다린 cycle) |
| `ipc` | instructions ÷ cycles |
| `frontend_stall_share`, `backend_stall_share` | 각 stall cycle ÷ cycles |
| `source` | 원본 점 폴더 |

`stage_by_stage.csv` (한 줄이 한 점의 한 단계):

| 열 | 뜻 |
|---|---|
| `stage` | HTTP/2(h2와 HPACK), Linkerd stack(그 밖의 proxy 코드와 allocator, libc), tokio scheduling, DMA driver + DOCA, kernel. 쉬는 시간은 뺐다 |
| `instruction_share`, `cycle_share` | 두 sampling에서 그 단계가 차지한 비율(sample의 period 합 기준) |
| `instructions_per_call`, `cycles_per_call` | 점의 호출당 instructions, cycles × 그 비율 |
| `ipc` | 위 둘의 비 |

## `fig_wake_max.csv`

그림에 그린 값 그대로다. 한 줄이 값 하나다.

| 열 | 뜻 |
|---|---|
| `panel` | 비어 있다(panel이 하나) |
| `configuration` | 구성 |
| `value` | 최대 처리량(calls/s) |
| `over` | 회차 평균(`mean of runs`) 또는 회차 하나(`run 1`, `run 2`) |
| `offered_calls_per_s` | 비어 있다 |
| `y` | 값 |

## `conditions.csv`

측정 조건 전부: 날짜, 질문, 구성, 코드와 binary md5, 클러스터, 노드 설정, DPU(PF0 probe 포함), 부하, 유효 규칙, profile 측정과 분석 방법.
