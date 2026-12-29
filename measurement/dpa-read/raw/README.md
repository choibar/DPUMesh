# raw: 측정 데이터

DPA가 host 메모리를 언제, 몇 번 읽는지를 바꾼 두 실험의 데이터다. jet2 한 대와 그 BlueField-3에서 2026-12-06에 DMA benchmark(`apps/dma_bench`)로 쟀다. DPU core는 1개(CPU 1)다. 모든 조건은 `conditions.csv`에 있다.

## 구성

| 키 (`variant`) | 이름 (`configuration`) | 무엇을 바꾸나 |
|---|---|---|
| `T` | Tail table (DPUMesh) | 바꾸지 않는다. host→DPU: pod mux DPA thread가 pass마다 session의 tail table을 64 B 줄 단위로 읽는다(ring 16개당 한 번). DPU→host: reverse DPA thread가 host cursor를 기억해 두고, 자리가 모자랄 때만 다시 읽는다 |
| `E` | Per-ring tail reads | `DMESH_MUX_TAILS=each`: pass마다 열린 ring마다 그 ring의 `producer_tail`을 따로 읽는다(ring 수만큼 host read) |
| `C` | Cursor read every batch | `DMESH_EC_CURSOR=each`: reverse DPA thread가 batch마다 host cursor를 읽는다 |

E와 C는 DPUMesh의 모드가 아니라 측정을 위한 스위치다(DPUMesh tree `test/arm-dma-pr`의 9c623b2, b85208a).

## `dma_runs.csv`, `cursor_runs.csv`

회차마다 한 줄이다. `dma_runs.csv`는 실험 1(T와 E), `cursor_runs.csv`는 실험 3(T와 C)이다. `cursor_runs.csv`의 T는 실험 3과 같은 binary로 다시 잰 것이다.

결론에 쓰는 열은 `mux_*`(DPA pass와 host tail read)와 `rev_*`(cursor read)다. host의 왕복(`rtt_*`)과 처리량(`host_msgs_per_s`, `dpu_recv_per_s`)은 잰 그대로 두었지만 쓰지 않는다. 이 benchmark의 DPU 쪽 대기에 묶였는지 가리지 않았기 때문이다(REPORT 7절).

| 열 | 뜻 |
|---|---|
| `connections` | host process 하나의 연결 수 = DPA thread 하나가 보는 ring 수 |
| `window_bytes`, `in_flight_per_connection` | 연결마다 기다리지 않고 보낸 바이트(64 B 메시지라 64 = 1개, 4096 = 64개) |
| `repeat` | 회차(1–3). 회차마다 `dpumesh_dpu`를 새로 띄웠다 |
| `duration_s`, `failed` | host가 돈 시간, 실패한 메시지 수(모두 0) |
| `host_msgs_per_s` | host가 받은 echo 수/s(`HOST_BENCH_DONE`의 `rx_msg_per_sec`, 20 s 평균) |
| `rtt_avg_us`, `rtt_p50_us`, `rtt_p99_us`, `rtt_max_us` | 메시지 왕복(host가 보낸 시각부터 echo를 받을 때까지) |
| `dpu_recv_per_s` | DPU가 받은 forward DMA 수/s(초당 줄의 평균, 앞 2줄과 뒤 2줄 제외) |
| `mux_passes_per_s`, `mux_pass_us` | pod mux DPA thread의 초당 pass 수와 pass 한 번의 시간(1 s ÷ pass 수) |
| `mux_tail_reads_per_s`, `mux_reads_per_pass` | tail을 찾으려고 host를 읽은 수(T: 64 B 줄, E: ring의 `producer_tail`) |
| `mux_visits_per_pass` | pass마다 tail이 움직여 찾아간 ring 수 |
| `mux_copies_per_s` | host→DPU copy 수/s |
| `mux_credit_waits_per_s` | DPA가 Arm 쪽 수신 자리(consumer)가 비어 copy를 멈춘 수/s |
| `mux_samples` | 위 mux 값을 평균한 초당 줄 수(`DMESH_DPA_MUX_STATS=1`, 연결이 모두 열린 줄만, 처음과 끝 줄 제외) |
| `rev_batches`, `rev_cursor_reads`, `rev_cursor_reads_per_batch` | reverse DPA thread의 batch 수(연결을 닫을 때 flow마다 찍힌 값의 합), host cursor read 수(thread 누적), batch당 cursor read |
| `dpu_cpu1_busy`, `dpu_cpu0_busy` | DPU CPU 1(`dpumesh_dpu`), CPU 0의 busy 비율(`/proc/stat`, 1초 간격 표본의 4번째부터 뒤에서 3번째까지) |
| `jet2_busy_cores` | jet2 전체 busy core(같은 방식) |
| `stat_window_s` | 그 표본 구간 |
| `source` | 원본(`mesh-bench/results/` 기준) |

## `fig_dparead_pass.csv`

그림에 그린 값 그대로다. 한 줄이 점 하나다.

| 열 | 뜻 |
|---|---|
| `configuration` | 구성 |
| `value` | DPA pass 한 번의 시간(µs), 연결마다 메시지 하나 |
| `over` | 세 회차의 평균 |
| `connections` | 연결 수 |
| `y` | 값 |

## `conditions.csv`

측정 조건 전부: 날짜, 묻는 것, 구성, 코드와 binary md5, jet2, DPU, DMA benchmark 설정, 쓴 값과 쓰지 않은 값, 유효.

## 이 폴더에 없는 데이터

gRPC microbench(실험 2, 4)의 점들(`grpc_points.csv`, `grpc_dpu_cpu.csv`)은 `mesh-bench/results/measurement-legacy-20261208/dpa-read/raw`에 있다(REPORT 7절).
