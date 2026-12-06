# DPA 없는 DPUMesh: DPU core 하나, Go gRPC microbench

2026-12-06, jet2와 그 BlueField-3. 그림은 `../fig`(설명은 `../fig/README.md`), 값은 `../raw`, 조건 전부는 `../raw/conditions.csv`에 있다.

## 1. 무엇을 보이려는가

DPUMesh에서 host와 DPU 사이의 DMA는 양방향 모두 DPU proxy 프로세스가 가진 DPA thread가 낸다. DPA thread는 descriptor ring을 polling하고, DMA를 내고, 완료를 처리하고, 받는 쪽을 깨운다. 논문(DPUMesh.pdf)은 이 선택을 두 문장으로 설명한다.

- **§4.2.1:** 전송을 DPA에 맡겨 DPU의 Arm core는 L7 처리에 쓴다.
- **§4.2:** host 앱은 DMA engine을 직접 다루지 않고, 자기 메모리에 데이터와 descriptor를 쓰기만 한다.

이 측정은 DPA가 하던 전송을 host CPU나 Arm core로 옮기고, 나머지는 DPUMesh 그대로 둔다. DPUMesh의 worker는 busy-poll을 쓰지 않고 일이 없으면 잠든다(`DMESH_BUSY_POLL=0`). 그래서 아래 세 구성도 모두 그렇게 돈다.

| 구성 | host → DPU | DPU → host | 묻는 것 |
|---|---|---|---|
| **DPUMesh (DPA)** | DPA | DPA | 기준 (main + PR) |
| **Host-driven forward** | host CPU | Arm core | 보내는 쪽이 바로 DMA를 내면 비용이 어디로 가나 (§4.2) |
| **Arm transfers** | Arm core (idle이면 잠들고 host가 깨움) | Arm core | 전송을 Arm core로 옮기면 무엇이 달라지나 (§4.2.1) |

Arm transfers는 DPA thread의 단계를 Arm core가 그대로 하고, tail이 50 µs 동안 움직이지 않으면 poller가 잠든다. 잠들기 장치가 없는 구성(Arm transfers, always polling)도 쟀다. 그 구성은 worker가 한 번도 잠들지 않아 DPUMesh의 worker와 조건이 다르므로 3.2절에 따로 적었다. busy-poll을 켠 구성은 4절에 있다.

조건은 `measurement/microbench`의 Optimized transport 행과 같다. 앱이 가볍고(gRPC echo 하나) DPU core가 하나라서, 한계는 DPU core다(3.4절).

## 2. 결론

**1) DPA를 빼면 DPA가 하던 일의 비용이 host나 Arm core로 가고, 어느 쪽이든 처리량과 지연을 잃는다** (`fig_nodpa_transport`, `fig_nodpa_p99`).
- **Host-driven forward:**
  - **core:** Arm core는 잠들 수 있다. 500 calls/s에서 worker core가 0.61이다(DPUMesh (DPA) 0.38).
  - **host CPU:** 6,000 calls/s까지 DPUMesh (DPA)와 0.06 core 안에서 같다. 7,500 calls/s부터 0.09–0.24 core 많다(12,000에서 1.76 대 1.58).
  - **지연과 처리량:** p50이 1,000 calls/s부터 1.6–1.9배, p99가 1,500 calls/s부터 1.7–1.9배다. 최대 처리량은 12,750 calls/s(−4%)다.
- **Arm transfers:**
  - **core:** 500 calls/s에서 worker core가 0.67이다. 잠들기 장치가 있어도 DPUMesh (DPA)보다 많다.
  - **처리량:** 최대 처리량이 12,000 calls/s(두 회차 모두)로 9% 낮다.
  - **지연:** p50이 모든 부하에서 셋 중 가장 길다. DPUMesh (DPA)의 1.3–2.1배이고 1,500 calls/s부터 1.8–2.0배다. p99는 1.25–2.2배다.
  - **호출당 일:** 2,000 calls/s 이상에서 호출당 instructions가 DPUMesh (DPA)보다 13–84% 많다.
  - **host CPU:** 0.12 core 안에서 비슷하다.
- **최대를 넘으면:** 최대보다 500 calls/s 높은 점에서 실패한 회차는 p99가 2.5–3.0 s이고, 보낸 호출의 19–35%만 성공한다.

**2) Arm core가 잠들지 않으면(always polling) 처리량과 지연은 조금 덜 잃지만, core가 쉬지 못한다** (3.2절).
- **core:** worker core가 부하와 상관없이 늘 돈다. 500 calls/s에서 busy 1.00이고, 한 번도 잠들지 않았다.
- **처리량과 지연:** 최대 처리량이 12,500 calls/s(−6%)이고, p50은 1,500 calls/s부터 DPUMesh (DPA)의 1.4–1.8배다.
- **호출당 일:** 4,000 calls/s 이상에서 호출당 instructions가 DPUMesh (DPA)보다 2–3% 많을 뿐이다.
- 그래서 Arm이 전송을 맡으면 선택지가 둘이다. 잠들게 하면 처리량 9%와 지연 1.8–2.0배를 잃고, 잠들지 않게 하면 core가 쉬지 못하면서 처리량 6%와 지연 1.5배 안팎을 잃는다.

**3) 한계는 DPU core다.** worker를 2개로 늘리면 최대가 DPUMesh (DPA)는 2.4배(31,250 calls/s), Arm transfers, always polling도 2.4배(30,000 calls/s)가 된다. host는 그 최대에서도 16 core 중 3.7–3.8 core다. core 2개에서도 always polling은 최대가 4% 낮고, p50이 2,500 calls/s부터 1.4–1.6배이고, 두 core가 500 calls/s에서도 늘 돈다(busy 합 2.00, DPUMesh (DPA) 0.37). Arm transfers와 Host-driven forward는 core 2개로 재지 않았다.

**DPUMesh.pdf에 대해:** 이 microbench(64 B, 호출 하나에 L7 처리가 무거운 경우)에서 DPA는 다음 셋을 함께 준다.
- **쉬는 Arm core:** 낮은 부하에서 worker core가 0.38만 쓰고 잠든다.
- **처리량:** DPA를 뺀 구성은 모두 core 하나의 최대 처리량이 4–9% 낮다.
- **지연:** 같은 부하에서 p50과 p99가 가장 짧다.

DPA를 빼면 DPA가 하던 일의 비용이 host나 Arm core로 간다. 보내는 쪽이 바로 DMA를 내면 host CPU가 높은 부하에서 늘고 지연이 길어진다. §4.2의 "host 앱은 자기 메모리에 쓰기만 한다"가 이것을 아낀다. 전송을 Arm core로 옮기면 그 core는 L7 처리량을 6–9% 잃고, 일이 없을 때 쉬지 못하거나(always polling) 지연이 1.8–2.0배가 된다(잠들기). §4.2.1의 "Arm core는 L7에 쓴다"가 이 측정에서 이렇게 드러난다. 이 차이가 부하 종류, session(pod) 수, 메시지 크기에 따라 어떻게 바뀌는지는 재지 않았다(7절).

## 3. 결과

### 3.1 DPUMesh (DPA), Host-driven forward, Arm transfers (`fig_nodpa_transport`, `fig_nodpa_p99`)

**최대 처리량.** 유효한 가장 높은 요청률이다. 유효는 실패한 호출이 없고, 요청의 90% 이상을 끝내고, p99가 1 s 미만인 점이다.

| 구성 | 1회차 | 2회차 | 최대 점의 p50 / p99 (1회차, 2회차) | 다음 점(+500)에서 끝낸 요청 |
|---|---|---|---|---|
| DPUMesh (DPA) | 13,000 | 13,500 | 12.1 / 25.6 ms, 15.6 / 36.6 ms | 35%, 42% |
| Host-driven forward | 13,000 | 12,500 | 30.8 / 684 ms, 19.7 / 43.0 ms | 결과 없음 (DPU proxy가 끝남, 6절), 19% |
| Arm transfers | 12,000 | 12,000 | 19.8 / 43.2 ms, 20.1 / 40.2 ms | 23%, 28% |

다음 점에서는 결과가 있는 회차 모두 실패한 호출이 수만 개였고, p99가 2.5–3.0 s였다. Host-driven forward 1회차의 최대 점은 요청의 93%를 끝냈고 p99가 684 ms다. 규칙으로는 유효하지만 무너지기 직전이다.

**지연.** p50 / p99 (ms, 두 회차 평균). 3.2절의 Arm transfers, always polling도 같은 표에 넣었다.

| calls/s | DPUMesh (DPA) | Host-driven forward | Arm transfers | Arm transfers, always polling |
|---|---|---|---|---|
| 500 | 1.32 / 1.9 | 1.58 / 2.3 | 1.75 / 2.7 | 1.48 / 2.1 |
| 1,000 | 0.93 / 2.1 | 1.52 / 2.2 | 1.96 / 2.6 | 1.09 / 2.0 |
| 2,000 | 2.09 / 3.3 | 3.71 / 5.9 | 3.89 / 6.2 | 2.96 / 4.7 |
| 5,000 | 4.30 / 6.7 | 7.15 / 11.2 | 7.67 / 11.8 | 6.41 / 10.4 |
| 8,000 | 5.93 / 9.6 | 9.99 / 16.0 | 10.61 / 17.2 | 9.15 / 14.9 |
| 10,000 | 7.48 / 12.7 | 12.52 / 21.6 | 13.71 / 23.4 | 11.51 / 19.8 |
| 12,000 | 10.01 / 18.8 | 17.49 / 34.1 | 19.96 / 41.7 | 15.68 / 30.2 |

Arm transfers의 p50은 500 calls/s에서 DPUMesh (DPA)의 1.32배, 1,000에서 2.10배이고, 1,500 calls/s부터 1.77–1.99배다. 두 회차는 같은 점에서 p50이 2% 안으로 맞았다.

**DPU worker core.** 고정 부하 여섯 점의 instruction 측정이다. busy 비율 / 초당 instructions(억) / 호출당 instructions(천)이다. busy는 그 점의 측정 구간 값이고, instructions는 같은 부하로 다시 돌린 두 번째 client 동안 worker core에서 5 s 센 값이다.

| calls/s | DPUMesh (DPA) | Host-driven forward | Arm transfers | Arm transfers, always polling |
|---|---|---|---|---|
| 500 | 0.40 / 2.3 / 453 | 0.61 / 4.6 / 929 | 0.67 / 5.8 / 1,166 | 1.00 / 15.4 / 3,083 |
| 1,000 | 0.77 / 3.9 / 394 | 0.96 / 6.0 / 597 | 0.96 / 7.5 / 747 | 1.00 / 8.1 / 812 |
| 2,000 | 0.96 / 4.1 / 205 | 0.96 / 5.1 / 254 | 0.94 / 7.6 / 378 | 1.00 / 4.7 / 236 |
| 4,000 | 0.94 / 6.0 / 150 | 0.95 / 6.8 / 169 | 0.93 / 8.8 / 220 | 1.00 / 6.2 / 155 |
| 8,000 | 0.94 / 10.5 / 131 | 0.97 / 10.9 / 136 | 0.96 / 12.6 / 158 | 1.00 / 10.7 / 133 |
| 12,000 | 0.98 / 15.1 / 126 | 0.96 / 15.3 / 128 | 0.97 / 17.0 / 142 | 1.00 / 15.4 / 128 |

- **busy와 cycles:** busy가 1에 가까운 동안 cycles는 초당 21.3억(clock 2.134 GHz)이다. 그래서 busy가 찬 뒤의 일의 양은 instructions로 본다.
- **instructions에 들어 있는 것:** 쉬지 않는 loop가 retire한 instructions도 들어 있다. always polling의 낮은 부하 값이 큰 것이 그것이다.
- **Arm transfers의 호출당 instructions:** DPUMesh (DPA)보다 2,000 calls/s에서 84%, 4,000에서 47%, 8,000에서 21%, 12,000에서 13% 많다.
- **잠든 횟수:** worker thread가 잠든 횟수(초당, sweep 평균)는 다음과 같다.
  - 500 calls/s: DPUMesh (DPA) 1,492, Host-driven forward 1,035, Arm transfers 882, always polling 0.
  - 1,000 calls/s: 2,220, 872, 278, 0.
- **1,000 calls/s의 busy:** DPU의 1 ms tick과 호출 주기가 같아 흔들린다(measurement/microbench raw/tick_check.csv). 그림에서는 뺐다.

**Arm core가 낸 DMA 작업.** worker의 counter(flow가 끝날 때 proxy log에 찍힌 누적값)를 그 run이 보낸 호출 수로 나눴다. 호출 수는 점마다 warm-up 5 s × 요청률 + 측정 10 s × 달성 처리량의 합이다(Arm transfers 약 235만, always polling 두 회차 약 255만, 256만). prime 호출은 빠져 있어 근사값이다.

| 작업 (호출당) | Arm transfers (1회차, 2회차) | Arm transfers, always polling (1회차, 2회차) |
|---|---|---|
| tail 읽기 (forward polling) | 1.62, 1.58 | 7.84, 7.04 |
| 그중 tail이 움직인 것 | 0.57, 0.57 | 0.52, 0.51 |
| descriptor 읽기 | 1.37, 1.37 | 1.38, 1.38 |
| forward 복사 | 1.37, 1.37 | 1.38, 1.38 |
| ring 진행 쓰기 | 0.86, 0.86 | 0.83, 0.82 |
| reverse 복사 | 0.43, 0.42 | 0.48, 0.47 |
| reverse descriptor 쓰기 | 0.43, 0.42 | 0.48, 0.47 |
| wake word 쓰기 | 0.43, 0.42 | 0.48, 0.47 |
| host cursor 읽기 | 0.003, 0.003 | 0.004, 0.004 |
| poller가 잠든 횟수 | 0.12, 0.12 | – |
| host가 깨운 횟수 (slot event) | 0.25, 0.24 | – |
| 잔다는 표시 쓰기 | 0.41, 0.40 | – |

polling을 뺀 DMA는 호출당 약 5개다. 작업 하나가 DMA task 하나이고, task마다 buffer 두 개를 inventory에서 받아 완료 때 돌려준다(예전 DPUMesh의 Arm push 경로와 같은 방식). staging이 모자라 기다린 경우는 0이다. 잠들기 장치는 tail 읽기를 always polling의 약 21%로 줄이는 대신, 호출당 0.12번 잠들고, host가 0.25번 깨우고, 표시를 0.41번 쓴다.

### 3.2 Arm transfers, always polling

Arm transfers에서 잠들기 장치를 뺀 것이다. tail 읽기 하나가 늘 떠 있고, 끝나면 바로 다음 읽기를 낸다. DPA thread가 tail table을 쉬지 않고 읽는 것과 같은 방식이다.

| 구성 | 1회차 | 2회차 | 최대 점의 p50 / p99 (1회차, 2회차) | 다음 점(+500)에서 끝낸 요청 |
|---|---|---|---|---|
| Arm transfers, always polling | 12,500 | 12,500 | 17.4 / 36.4 ms, 18.0 / 35.9 ms | 37%, 44% |

- **core:** busy-poll이 꺼져 있어도 worker는 한 번도 잠들지 않았다. tail 읽기의 완료가 계속 오기 때문이다. 500 calls/s에서 busy 1.00이다(3.1절 표).
- **처리량:** 최대 처리량이 DPUMesh (DPA)보다 6% 낮고, Arm transfers보다 4% 높다.
- **지연:** p50은 1,000 calls/s까지 DPUMesh (DPA)의 1.1–1.2배이고, 1,500 calls/s부터 1.4–1.8배(4,500–12,000에서 1.49–1.57배)다. Arm transfers의 p50은 always polling의 1.1–1.8배다.
- **호출당 instructions:** 4,000 calls/s 이상에서 DPUMesh (DPA)보다 2–3% 많다.
- **host CPU:** 모든 부하에서 DPUMesh (DPA)와 0.08 core 안에서 같다.

### 3.3 Host-driven forward (`fig_nodpa_transport`)

최대 처리량과 지연은 3.1절 표에 있다.

host CPU (core, instruction 측정의 점):

| calls/s | DPUMesh (DPA) | Host-driven forward | Arm transfers | Arm transfers, always polling |
|---|---|---|---|---|
| 500 | 0.33 | 0.33 | 0.31 | 0.31 |
| 2,000 | 0.66 | 0.58 | 0.55 | 0.58 |
| 4,000 | 0.74 | 0.74 | 0.71 | 0.73 |
| 8,000 | 1.10 | 1.23 | 1.16 | 1.09 |
| 12,000 | 1.58 | 1.71 | 1.66 | 1.58 |

sweep 두 회차의 평균도 같은 모양이다.
- **Host-driven forward:** 8,000 calls/s에서 +0.10, 10,000에서 +0.12, 12,000에서 +0.18 core다. 늘어난 몫은 client pod(12,000에서 0.94 대 0.79 core)와 server pod(0.55 대 0.52)에 있다.
- **Arm transfers:** 12,000 calls/s에서 +0.10 core다(client 0.87, server 0.56).
- **Arm transfers, always polling:** 모든 부하에서 0.08 core 안에서 같다.

DPU worker core는 1,000 calls/s 이하에서 DPUMesh (DPA)보다 더 쓴다(500 calls/s에서 sweep 두 회차 평균 0.61 대 0.38, instruction 측정의 점 0.61 대 0.40). 그 위에서는 둘 다 차 있다. 호출당 instructions는 4,000 calls/s에서 13%, 8,000에서 4%, 12,000에서 1.6% 많다.

### 3.4 한계가 DPU core인 근거

| 구성 | 1회차 | 2회차 | 최대 점의 p50 / p99 (1회차, 2회차) | 다음 점(+500)에서 끝낸 요청 |
|---|---|---|---|---|
| DPUMesh (DPA), worker 2개 | 31,000 | 31,500 | 10.1 / 23.5 ms, 10.6 / 24.0 ms | 81%, 66% |
| Arm transfers, always polling, worker 2개 | 30,000 | 30,000 | 14.4 / 32.5 ms, 14.9 / 31.9 ms | 50%, 56% |

DPUMesh (DPA)의 2회차는 다시 잰 `2b`다(6절).

- **worker를 늘리면 최대가 따라 오른다:** DPUMesh (DPA)는 13,250 → 31,250(2.4배), Arm transfers, always polling은 12,500 → 30,000(2.4배)이다.
- **최대에서 worker core는 차 있다:** busy는 0.93–1.0이고, worker 2개면 두 CPU의 합이 1.90–2.00이다.
- **host는 남는다:** 최대에서 host CPU는 1.7–1.8 core(worker 1개), 3.7–3.8 core(worker 2개)다.
- **core 2개에서의 Arm transfers, always polling:**
  - 최대가 DPUMesh (DPA)보다 4% 낮다(30,000 대 31,250).
  - p50은 2,000 calls/s까지 0.9–1.1배이고, 2,500 calls/s부터 1.4–1.6배다(20,000 calls/s에서 6.22 대 4.16 ms).
  - 두 worker core는 500 calls/s에서도 busy 합이 2.00이다(DPUMesh (DPA) 0.37). core 1개일 때처럼 쉬지 않는다. 같은 앱의 no sidecar는 measurement/microbench에서 32,000 calls/s에 6.8 core를 썼다.
- **기존 값과의 차이:** 기존 measurement/microbench의 Optimized transport(test/all-prs, 11-23)는 14,000이었다. 이번 DPUMesh (DPA)는 main + PR 코드다. PR 수정 전후 A/B에서 수정본은 0c71f00b 앞보다 약 5% 낮았다(6절).

## 4. busy-poll을 켠 구성 (DPUMesh의 설정이 아니다)

Arm core가 전송하는 구성을 처음에는 busy-poll로만 쟀고, 그것과 같은 방식으로 DPUMesh도 쟀다. DPUMesh는 busy-poll을 쓰지 않으므로 결론과 그림에는 쓰지 않았다.

| 구성 | 1회차 | 2회차 | 최대 점의 p50 / p99 (1회차, 2회차) | 다음 점(+500)에서 끝낸 요청 |
|---|---|---|---|---|
| DPUMesh (DPA), busy-poll | 14,000 | 14,000 | 13.8 / 31.9 ms, 13.6 / 30.6 ms | 44%, 47% |
| Arm transfers, busy-poll | 13,000 | 13,500 | 22.3 / 265 ms, 22.5 / 47.4 ms | 53%, 37% |
| Arm transfers, busy-poll, worker 2개 | 32,000 | 31,500 | 15.3 / 32.9 ms, 14.8 / 40.4 ms | 47%, 78% |

- **busy-poll의 효과:** DPUMesh (DPA)는 busy-poll을 켜면 최대가 13,250에서 14,000(+5%)이 된다.
- **busy-poll끼리의 비교:** Arm transfers, busy-poll은 DPUMesh (DPA), busy-poll보다 최대가 5% 낮다. p50은 3,500 calls/s부터 1.4–2.0배다(8,000 calls/s에서 9.14 대 5.32 ms).
- **worker core:** 두 구성 모두 부하와 상관없이 busy 1.0이다. 500 calls/s의 초당 instructions는 DPUMesh (DPA), busy-poll 41억, Arm transfers, busy-poll 37억이다.
- **tail 읽기:** Arm transfers, busy-poll은 호출당 31.2, 29.1번이다(Arm transfers, always polling은 7.8, 7.0번). 나머지 DMA 작업은 always polling과 비슷하다(descriptor 읽기 1.42, reverse 복사 0.50).
- **worker 2개:** Arm transfers, busy-poll도 2.4배(31,750)가 된다.

## 5. 측정

조건은 `measurement/microbench`의 Optimized transport 행과 같다. 그 행의 chain(`mesh-bench/aligned-20261123/chain-rpc1-aligned.sh`)을 복사해 썼다.

| | |
|---|---|
| 앱 | DPUMesh의 rpc-size(grpc-go) unary echo, 요청과 응답 64 B. DPUMesh Go adapter |
| 배치 | server pod 1개, Service 1개(ClusterIP 10.99.7.1:9000), client pod 1개, 연결 4개. jet2 |
| 부하 | open loop. 500부터 500 간격, 점마다 5 s warm-up과 10 s 측정, 점마다 새 client process |
| 멈춤 | 실패한 호출, 요청의 90% 미만 완료, p99 1 s 이상 가운데 하나 |
| DPU | worker 하나를 CPU 1에 둔다(worker 2개면 CPU 1–2). main runtime, dispatcher, admin은 CPU 0. DOCA 장치의 인터럽트는 worker CPU. proxy는 namespace strawman에 있고 Linkerd control plane에는 ClusterIP로 PF1의 SF를 거쳐 닿는다. `set_emu_param` 정지. HTTP/2 reset 한도 |
| control plane | Linkerd edge-26.8.4, jet1 |
| 노드 | jet2 SMT off, core 2.3 GHz 고정, turbo off, uncore 고정, C6·C6P off, THP madvise, irqbalance off. kernel 6.8.0-149 |
| host CPU | jet2 `/proc/stat` busy core에서 로그인 세션(`user.slice`)을 뺀 값 |
| DPU CPU | CPU 0에 고정한 기록기가 0.5 s마다 `/proc/stat`. worker core의 busy와 proxy 프로세스 CPU |
| DPU instructions | 점을 잰 뒤 같은 부하로 두 번째 client(5 s warm-up + 8 s)를 돌리고, 그 warm-up 1.5 s 뒤부터 5 s 동안 `perf stat -e instructions,cycles -C <worker CPU>`(세기 모드). 측정 구간에는 손대지 않는다 |
| 반복 | 구성마다 sweep 두 번, instruction 측정 한 번. 순서는 6절 |

### 5.1 구성

모든 구성이 같은 DPUMesh tree를 쓴다.
- **tree:** `test/arm-dma-pr` = main + PR `feature/sf-and-policy-order`(수정 포함) + 아래 스위치 + `DMESH_NETNS`
- **binary:** DPU proxy, host library, rpc-size가 하나씩이다. 다만 Arm transfers(As)와 Arm transfers, always polling(A0, A02)은 잠들기 장치를 더한 tree(c525022)의 proxy(b93c1ca60f62)와 host library(792daf0df494)로 쟀다. 그 binary로 다시 잰 DPUMesh (DPA)는 이전과 같았다(6절).

다른 것은 DPU proxy의 환경 변수와 B의 pod 환경 하나다.

| 키 | 구성 | DPU proxy | pod |
|---|---|---|---|
| M | DPUMesh (DPA) | `DMESH_BUSY_POLL=0` (measurement/microbench와 같다) | – |
| As | Arm transfers | `DMESH_ARM_DMA=both DMESH_ARM_SLEEP=1 DMESH_BUSY_POLL=0` | – |
| A0 | Arm transfers, always polling | `DMESH_ARM_DMA=both DMESH_BUSY_POLL=0` | – |
| B | Host-driven forward | `DMESH_HOST_FWD=1 DMESH_ARM_DMA=rev DMESH_BUSY_POLL=0` | `DPUMESH_HOST_FWD=1` |
| M2 | DPUMesh (DPA), worker 2개 | M과 같고 `W=2` | – |
| A02 | Arm transfers, always polling, worker 2개 | A0와 같고 `W=2` | – |
| Mbp | DPUMesh (DPA), busy-poll | `DMESH_BUSY_POLL=1` | – |
| A | Arm transfers, busy-poll | `DMESH_ARM_DMA=both DMESH_BUSY_POLL=1` | – |
| A2 | Arm transfers, busy-poll, worker 2개 | A와 같고 `W=2` | – |

**Arm transfers, always polling (A0).** DPA thread가 host 메모리에 load나 store를 하던 자리마다, worker의 Arm core가 DMA task 하나를 낸다. 단계와 묶음 규칙은 DPA thread와 같고, DPUMesh에 없는 묶음이나 합치기는 넣지 않았다.
- **host → DPU** (pod mux DPA thread의 단계):
  - session의 tail table을 DMA로 읽는다. 읽기 하나가 늘 떠 있고, 끝나면 바로 다음 읽기를 낸다. DPA thread가 tail table을 쉬지 않고 읽는 것과 같다.
  - tail이 움직인 flow는 새 descriptor마다 DMA로 읽고, descriptor마다 staging으로 복사한다.
  - 복사가 끝날 때마다 host ring의 진행(consumer_head, completed_bytes)을 DMA로 쓴다. 같은 host word에 대한 쓰기는 한 번에 하나만 띄운다. 두 쓰기의 도착 순서가 뒤집힐 수 있어서다.
- **DPU → host** (reverse DPA thread의 단계):
  - batch(≤ 64 KiB)마다 host 수신 창으로 복사하고, 이어서 16 B descriptor와 wake word를 쓴다.
  - host cursor는 여유가 모자랄 때 읽는다.
- **completion:** 모든 completion은 worker의 data PE에서 worker의 core(CPU 1)가 처리한다.
- **잠들기:** busy-poll이 꺼져 있어도 worker는 잠들지 않았다. tail 읽기의 완료가 계속 오기 때문이다(3.1절).

**Arm transfers (As).** A0에 DPUMesh에 없는 장치 하나를 더했다(tree c525022). DPUMesh의 worker처럼 일이 없으면 잠들게 하는 장치다. 나머지는 A0과 같다.
- **잠들기:** session의 poller는 tail이 50 µs(`DMESH_ARM_IDLE_US`) 동안 움직이지 않으면 다음 순서를 밟는다.
  - worker의 "잔다" 표시를 그 session의 tail table page(512 B부터 worker마다 8 B)에 DMA로 쓴다.
  - 그 쓰기가 끝나면 tail을 한 번 더 읽는다.
  - 그래도 움직이지 않았으면 읽기를 멈춘다.
- **깨우기:** host library는 post마다 tail을 쓴 뒤 그 표시를 읽는다. 표시가 서 있으면 flow slot의 DOCA Sync Event를 새 값으로 바꾼다. 이 event는 B와 같은 방식이다.
- **깨어난 worker:** 표시를 지우고 다시 읽기 시작한다.
- **놓치는 post가 없는 이유:** host는 tail을 쓴 다음 표시를 읽고, worker는 표시를 쓴 다음 tail을 읽는다. 그래서 둘 중 하나는 반드시 상대가 쓴 것을 본다.
- **설정:** READY가 표시의 위치와 event를 host에 알린다. 그래서 pod 설정은 없다.

**Host-driven forward (B).**
- **host library:** post 하나마다 다음을 한다.
  - 데이터를 DPU의 그 flow staging으로 DMA 복사하고, 끝날 때까지 기다린다.
  - 자기 ring의 진행을 적는다.
  - DPU에 있는 slot의 DOCA Sync Event를 새 값(slot tag, post 수, 바이트 수)으로 바꾼다.
- **worker:** 그 event의 wait task로 깨어나 새 바이트를 넘긴다.
- **DPU → host:** A0와 같다.

## 6. 측정 중에 일어난 일

- **클러스터:** 기존 클러스터(jet2 control plane)는 12-03/04에 jet1과 jet2가 다른 클러스터로 옮겨 가면서 없어졌다. 12-06에 합의해 두 노드를 그 클러스터에서 빼고, 남아 있던 설정 파일(`~/k8s/kubeadm-init.yaml`, `~/k8s/kube-flannel.yml`)과 Linkerd edge-26.8.4로 다시 만들었다(`../scripts/cluster/rebuild.sh`).
- **PR의 proxy:** PR head(proxy 0c71f00b)는 DMA gRPC 경로의 proxy 처리량이 절반이었다. HTTP 요청마다 정책을 조회하고 서비스를 다시 만들었기 때문이다. PR branch에 수정(cebc1e15)을 올리고 그 코드로 쟀다. 같은 A/B 조건에서 수정본은 0c71f00b 앞(819fd0b4)보다 약 5% 낮았다(목적지가 meshed일 때 11.5k 대 12.1k RPC/s, 여섯 번 평균).
- **측정 순서:**
  - 03:37–06:45: M Mbp A B M2 A2 순서로 1회차, 그 반대 순서로 2회차를 쟀다.
  - 06:47 이후: M2 2회차를 다시 재고(아래), instruction 측정(M B A Mbp)을 했다.
  - 10:34–11:19: As 1회차, M 확인, As 2회차, instruction 측정(As, M) 순서로 쟀다.
  - 12:08–12:37: A0 두 회차와 instruction 측정을 쟀다.
  - 12:53–13:47: A02 두 회차를 쟀다.
- **M 확인:** As·A0의 binary로 잰 M은 최대 13,500 calls/s였다(이전 13,000, 13,500). p50은 같은 부하에서 이전 평균과 3% 안이었고(2,000 calls/s에서 2.10 대 2.09 ms, 12,000에서 9.79 대 10.01 ms), 호출당 instructions는 1% 안이었다. raw에 run `c`, `ci`로 있고 그림에는 쓰지 않았다.
- **Arm transfers(As) smoke:** 측정 전에 짧은 smoke(500, 2,000, 8,000 calls/s)로 잠들기와 깨우기가 실제로 일어나는지 확인했다. 결과는 `mesh-bench/results/nodpa-sleep-smoke-20261206`에 있고 raw에는 넣지 않았다.
- **M2 2회차:** 2,000 calls/s에서 부하 생성기(rpc-size)가 panic으로 결과 없이 끝났다(`sync: WaitGroup is reused before previous Wait has returned`). rpc-size가 측정 구간을 닫은 뒤 부하를 멈출 때 호출 생성과 `Wait`가 겹친 경우다. 도구는 그대로 두고 같은 binary로 M2 2회차를 다시 쟀다(`2b`). 첫 시도는 raw에 `superseded = yes`로 남겼다.
- **설계 B의 첫 smoke:** 세션 READY 메시지에 payload를 실을 수 없게 검사하고 있었다. B는 여기에 host 복사 위치를 싣는다. 이 검사를 고친 뒤 쟀다.
- **설계 B의 과부하 crash:** 1회차 B의 13,500 calls/s(최대 다음 점)에서 DPU proxy가 segmentation fault로 끝났다. core dump는 남지 않았다. 마지막 log는 그 점의 flow 정리 중이다. 2회차와 instruction 측정의 B에서는 일어나지 않았다. 최대값(그 앞 점)에는 영향이 없다.
- **다른 사용자:** 매 chain 전에 DPU에 다른 사용자의 login과 process가 없음을 확인했다. jet2에는 동료의 편집기 세션(VS Code)이 열려 있었다. 그 CPU는 `user.slice`에 들어가 host CPU에서 빠진다.

## 7. 측정하지 않은 것

- **session(pod) 수:** client pod와 server pod 두 개(session 2개)에서만 쟀다. Arm transfers는 session마다 tail table을 DMA로 읽는다. session이 늘 때의 비용은 재지 않았다.
- **메시지 크기:** 64 B만 쟀다.
- **DPU core 수:** 1개와 2개만 쟀다. Arm transfers와 Host-driven forward는 1개만 쟀다(2개는 DPUMesh (DPA)와 Arm transfers, always polling만).
- **workload:** Online Boutique와 DSB처럼 host가 먼저 차는 workload는 재지 않았다.
- **지연의 분해:** 같은 부하에서 Host-driven forward, Arm transfers, always polling의 지연이 어디서 늘어나는지는 나누지 않았다.
- **worker 시간의 분해:** worker core의 시간을 L7, DMA 발행, 완료 처리, polling으로 나누지 않았다. instructions는 메모리를 기다린 시간을 세지 않는다.
- **B의 crash 원인:** 재현하지 않았다.
- **instruction 측정:** 한 번만 쟀다.
- **Arm transfers의 잠드는 기준:** 50 µs 하나만 쟀다. 기준이 다르면 낮은 부하의 core 점유와 높은 부하의 처리량이 다르게 나눠질 수 있다.
