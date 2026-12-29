# DPA의 host read: tail table과 cursor cache, DPU core 하나

2026-12-06, jet2와 그 BlueField-3. 그림은 `../fig`(설명은 `../fig/README.md`), 값은 `../raw`, 조건 전부는 `../raw/conditions.csv`에 있다.

## 1. 무엇을 보이려는가

DPA가 host 메모리를 읽으면 PCIe 왕복을 기다린다. 그래서 store보다 약 6배 비싸다(0.78 µs 대 0.13 µs, 논문 Table 3). 논문 §4.2.2("Rare reads")는 DPA가 host를 새 일과 빈자리를 알아야 할 때만 읽게 하는 두 장치를 말한다. 이 측정은 각 장치를 뺀 경우와 비교해, DPA가 host를 몇 번 읽고 그것이 DPA의 일을 얼마나 바꾸는지 본다.

| 장치 | 방향 | DPUMesh가 하는 일 | 비교한 것 (측정용 스위치) |
|---|---|---|---|
| tail table | host → DPU | pod mux DPA thread가 쉬지 않고 polling한다. 한 pass에 tail table을 64 B 줄 단위로 읽고(ring 16개가 한 줄), tail이 움직인 ring만 찾아간다 | `DMESH_MUX_TAILS=each`: pass마다 열린 ring의 `producer_tail`을 하나씩 읽는다 |
| cursor cache | DPU → host | reverse DPA thread가 host cursor를 기억해 두고, 자리가 모자랄 때만 다시 읽는다 | `DMESH_EC_CURSOR=each`: batch마다 cursor를 읽는다 |

- 두 스위치는 장치의 효과를 재려고 넣은 것이고 DPUMesh의 모드가 아니다. 그 밖의 설정은 모두 DPUMesh 그대로다.
- 측정은 DMA benchmark(`apps/dma_bench`, Linkerd 없이 전송만)이다. host process 하나(session 하나)가 연결 1·4·16·32개를 열고, DPU core는 1개다.

## 2. 결론

**1) tail table은 ring이 늘어도 DPA의 pass를 짧게 유지한다** (`fig_dparead_pass`).
- **pass 시간:** 연결마다 메시지 하나가 떠 있을 때, tail table은 연결 1–32개에서 2.5–5.4 µs다. ring마다 읽으면 3.0 µs에서 34.3 µs로, ring 하나에 약 1.0 µs씩 늘어난다(연결 32개에서 6.4배). 1.0 µs는 Table 3의 host read 한 번(0.78 µs)과 같은 크기다.
- **host read:** 연결 32개에서 tail table은 pass마다 2줄, 초당 37만 번을 읽는다. ring마다 읽으면 pass마다 32번, 초당 93만 번이다.

**2) cursor cache는 host cursor read를 batch 100개에 약 1번으로 줄인다.**
- **cache:** reverse batch 100개에 0.79번(연결마다 메시지 하나)에서 0.93–1.2번(연결마다 64개) 읽는다.
- **매번 읽기:** batch마다 한 번이다(정의).

**논문에 대해:** 두 장치는 §4.2.2가 말한 대로 DPA의 host read를 줄인다. tail table은 그만큼 pass를 짧게 해서, 한 session의 ring이 많을 때 DPA가 새 일을 빨리 보게 한다. 이 효과가 앱의 처리량이나 지연을 바꾸는지는 이 측정이 보이지 않는다(7절).

## 3. 결과

### 3.1 tail table 대 ring마다 읽기 (실험 1, `fig_dparead_pass`)

연결마다 메시지 하나가 떠 있을 때(in-flight 1)다. 세 회차의 범위다.

| 연결 | pass 시간 (µs) | pass당 host read | 초당 host read | pass당 찾아간 ring |
|---|---|---|---|---|
| | Tail table / Per-ring | Tail table / Per-ring | Tail table / Per-ring | Tail table / Per-ring |
| 1 | 2.54–2.57 / 3.02–3.03 | 1 / 1 | 39만 / 33만 | 0.06 / 0.07 |
| 4 | 2.47–2.51 / 6.00–6.08 | 1 / 4 | 40만 / 66만 | 0.03–0.04 / 0.10–0.11 |
| 16 | 3.12–3.15 / 17.0–17.1 | 1 / 16 | 32만 / 94만 | 0.06 / 0.30–0.31 |
| 32 | 5.39–5.40 / 34.3 | 2 / 32 | 37만 / 93만 | 0.16 / 1.00 |

- **이 조건을 쓴 이유:** 연결마다 메시지가 하나뿐이라 pass 대부분이 tail을 찾는 시간이다(pass당 찾아간 ring 0.03–1.0개).
- **pass 시간:** 1 s를 초당 pass 수로 나눈 값이다(mux 통계, 초당 한 줄).
- **회차 사이:** 같은 조건에서 pass 시간이 1.5% 안에서 맞았다.

### 3.2 cursor cache 대 batch마다 읽기 (실험 3)

batch당 host cursor read, 세 회차의 범위다.

| 연결 | 연결마다 메시지 1개 (cache / 매번) | 연결마다 메시지 64개 (cache / 매번) |
|---|---|---|
| 1 | 0.0079 / 1.000 | 0.0121–0.0124 / 1.000 |
| 4 | 0.0079 / 1.000 | 0.0101–0.0102 / 1.000 |
| 16 | 0.0079 / 1.000 | 0.0093 / 1.000 |
| 32 | 0.0079 / 1.000 | 0.0093 / 1.000 |

- **센 방법:** 연결을 닫을 때 찍힌 reverse batch 수(flow마다의 합)와 thread의 cursor read 누적 수다.
- **binary:** 실험 3의 cache 행(Tail table (DPUMesh))은 실험 3과 같은 binary(b85208a)로 다시 쟀다. 실험 1의 같은 설정과 pass 시간이 1% 안에서 같다.

## 4. 측정

| | |
|---|---|
| 코드 | DPUMesh `test/arm-dma-pr`(로컬): 9c623b2(`DMESH_MUX_TAILS`, 실험 1), b85208a(+ `DMESH_EC_CURSOR`, 실험 3). 둘 다 c525022(main 7f3b8a6 + PR `feature/sf-and-policy-order` 수정 포함 + no-dpa의 스위치, 모두 꺼짐) 위다 |
| DPU | `dpumesh_dpu`(echo, worker 하나) process 전체를 `taskset -c 1`로 CPU 1에 두었다. DOCA 장치의 인터럽트도 CPU 1이다. DPA pod mux 켬(64), busy-poll 끔(DPUMesh의 설정). 회차마다 새로 띄웠다. `set_emu_param` 정지 |
| host | `dpumesh_host` 하나(session 하나, 연결마다 thread 하나, `taskset -c 2-15`), 64 B echo, 연결마다 in-flight 1개(`BENCH_WINDOW=64`)와 64개(4096), 20 s |
| 반복 | 세 번. 회차마다 연결 수, 창, 구성 순서로 돌고 두 번째 회차는 순서를 뒤집었다 |
| 노드 | jet2 SMT off, core 2.3 GHz 고정, uncore 고정, C6·C6P off, THP madvise. kernel 6.8.0-149 |
| 기록 | DPU와 jet2의 `/proc/stat`을 1초마다 |
| 유효 | 실패한 메시지가 한 번도 없어 모든 회차를 썼다 |

**값의 출처.** pass와 tail read 수는 `DMESH_DPA_MUX_STATS=1`이 초당 한 번 찍는 mux 통계의 평균이다(연결이 모두 열린 줄만, 처음과 끝 줄은 뺐다). cursor read 수와 batch 수는 연결을 닫을 때 찍히는 reverse DPA thread의 누적값이다.

## 5. 측정 중에 일어난 일

- **smoke:** 첫 smoke는 DPU에서 `dpumesh_dpu`를 띄우는 ssh가 끝나지 않아 10분 동안 멈췄다. 띄우는 명령의 `cd … && nohup … &`가 ssh 출력을 붙잡은 탓이다. `;`로 고친 뒤 smoke를 다시 했다. smoke 결과는 raw에 넣지 않았다.
- **두 번째 빌드:** 빌드 스크립트의 마지막 `md5sum` 줄이 디렉터리를 잡아 오류로 끝나서, 실험 3이 한 번 시작되지 않았다. binary는 정상으로 만들어졌고(`dpumesh_dpu` d3d74d637ea0), 같은 binary로 실험 3을 시작했다.
- **DPU 시계:** DPU 시계가 jet2보다 약 11초 늦다. `/proc/stat` 표본은 각자의 시계로 찍었다. 구간은 회차마다 따로 잡았으므로 값에는 영향이 없다.
- **로그인:** 측정 내내 jet2에 다른 사용자가 로그인해 htop을 띄워 두었다(core의 약 2.5%). 장비는 쓰지 않았다.

## 6. 측정하지 않은 것

- **여러 session:** host process(pod) 하나만 쟀다. pod이 여럿이면 DPA thread도 여럿이다.
- **메시지 크기:** 64 B만 쟀다.
- **같은 칩의 다른 DPA process:** 측정 동안 DPA에 다른 process가 있었는지 기록하지 않았다.

## 7. 이 폴더에 넣지 않은 것

데이터와 그때의 보고서는 `mesh-bench/results/measurement-legacy-20261208/dpa-read`에 있다.

- **DMA benchmark의 왕복과 처리량:** 값은 `../raw`의 run 파일에 그대로 있지만 결론에 쓰지 않았다.
  - **쓰지 않은 이유:** busy-poll을 끈 `dpumesh_dpu`는 epoll에서 최대 1 ms 자고, echo 송신은 loop의 tick에서만 나간다(`apps/dma_bench/dpu/dpumesh_dpu.c`의 `IDLE_WAIT_MS`). 잰 값도 그런 모양이다.
    - 연결마다 메시지 64개일 때 처리량이 연결 4–32개 모두 초당 약 12.3만으로 같다. 그동안 DPU CPU 1은 4–5%만 바빴다.
    - 연결마다 메시지 1개일 때 왕복 p50이 연결 16개부터 두 방식 모두 약 1.1–1.3 ms로 뛴다(연결 1·4개에서는 40–51 µs).
  - **재지 않은 것:** 이 값이 그 대기에 묶였는지는 가리지 않았다(busy-poll을 켠 측정이 없다). 그래서 DPA 장치의 효과로 쓰지 않았다.
- **gRPC microbench (실험 2, 4):** core 1개 Go gRPC echo에서 tail table과 ring마다 읽기를 비교했다(연결 4개 두 번, 16·32개 한 번씩).
  - **결과:** 최대 처리량과 지연이 두 방식에서 회차 사이 흔들림 안이었다.
  - **넣지 않은 이유:** 보려는 차이(pass 시간 수–수십 µs)가 호출 지연(ms 단위)과 최대 처리량의 측정 간격(500 calls/s)보다 훨씬 작아서, 이 측정으로는 효과가 있는지 없는지 가릴 수 없다.
