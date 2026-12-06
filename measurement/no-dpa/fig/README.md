# fig: 그림마다 말하는 것과 원소의 이유

그림은 `../scripts/nodpa.py`가 `../raw`에서 그린다(png, pdf; 그림만 다시 그릴 때는 `python3 nodpa.py - ../raw ../fig`). 그림 안에는 설명 글을 두지 않는다. 이 파일이 논문 caption의 바탕이다. 그림마다 그린 값은 `../raw/fig_<그림>.csv`에 있다.

## 무엇을 보이려는 그림인가 (DPUMesh.pdf의 맥락)

DPUMesh에서 host와 DPU 사이의 DMA는 양방향 모두 DPU proxy가 가진 DPA thread가 낸다. 논문은 이 선택을 두 문장으로 설명한다.
- **§4.2.1:** 전송(ring polling, DMA 발행, 완료 처리)을 DPA에 맡겨 DPU의 Arm core는 L7 처리에 쓴다.
- **§4.2:** host 앱은 DMA engine을 직접 다루지 않고, 자기 메모리에 데이터와 descriptor를 쓰기만 한다.

두 그림은 DPA가 하던 전송을 host CPU나 Arm core로 옮기면 무엇이 달라지는지 보인다. 전송 말고는 모두 DPUMesh 그대로다.
- **Host-driven forward:** 보내는 쪽이 보낼 것이 있을 때 바로 DMA를 낸다. host → DPU는 host CPU가, DPU → host는 Arm core가 낸다.
- **Arm transfers:** DPA thread가 하던 전송을 양방향 모두 worker의 Arm core가 한다. host는 DPUMesh처럼 자기 메모리에 쓰기만 하므로, host → DPU는 Arm core가 polling해서 가져온다. DPUMesh의 worker처럼 일이 없으면 잠든다(아래 표).

그림은 두 개다.
- **`fig_nodpa_transport`:** worker core, 최대 처리량, p50, host CPU.
- **`fig_nodpa_p99`:** p99와 최대를 넘은 점.

## 공통 조건

- 조건은 `measurement/microbench`의 Optimized transport 행과 같다.
  - Go gRPC unary echo(64 B), 연결 4개, open loop다.
  - 요청률은 500 calls/s부터 500 간격이고, 점마다 5 s warm-up 뒤 10 s를 쟀다.
  - DPU proxy의 worker 하나를 DPU CPU 1에 두었다. 두 그림 모두 이 DPU core 1개로 잰 값이다. worker 2개(DPU CPU 1–2)로 잰 값은 REPORT 3.4와 raw에만 있다.
- 코드는 main + PR(`feature/sf-and-policy-order`, 수정 포함)이다.
- 세 구성 모두 worker가 busy-poll을 하지 않는다(`DMESH_BUSY_POLL=0`). DPUMesh의 설정이다.
- 구성마다 다른 것은 환경 변수뿐이다(`../raw/conditions.csv`). DPU proxy의 환경 변수가 다르고, Host-driven forward는 pod의 환경 변수(`DPUMESH_HOST_FWD=1`)도 다르다.
  - DPUMesh (DPA)와 Host-driven forward는 같은 binary로 쟀다.
  - Arm transfers는 잠들기 장치를 넣은 binary로 쟀다. 같은 날 그 binary로 DPUMesh (DPA)를 다시 쟀고, 최대 처리량, 지연, 호출당 instructions가 그림의 값과 3% 안에서 같았다(`../raw`의 run `c`, `ci`).
- 구성마다 두 번 쟀다. 그림의 값은 두 회차의 평균이다(`fig_nodpa_p99`의 빈 점은 회차 하나).

## 공통 표기

- **색:** DPUMesh (DPA)는 measurement/의 DPUMesh 색인 자홍, Host-driven forward는 주황, Arm transfers는 파랑이다.
- **순서:** DPUMesh (DPA), 그다음 DPA를 빼는 두 방법이다. 비용이 host로 가는 쪽, Arm core로 가는 쪽 순이다.
- **이름:**

  | 이름 | 키 | 설정 |
  |---|---|---|
  | DPUMesh (DPA) | M | measurement/microbench와 같다 |
  | Host-driven forward | B | M에 `DMESH_HOST_FWD=1 DMESH_ARM_DMA=rev`, pod에 `DPUMESH_HOST_FWD=1`: host가 post마다 DPU 메모리로 DMA를 내고, 끝나면 DOCA Sync Event로 worker를 깨운다. DPU → host는 Arm core가 낸다 |
  | Arm transfers | As | M에 `DMESH_ARM_DMA=both DMESH_ARM_SLEEP=1`: DPA thread가 하던 전송 단계를 worker의 Arm core가 그대로 하고, tail이 50 µs 동안 움직이지 않으면 poller가 잠들며, 그것을 본 host의 post가 깨운다 |
- **잠들기 장치를 켠 Arm 구성을 그린 이유:** DPUMesh의 worker는 일이 없으면 잠든다. 잠들기 장치가 없으면 Arm core가 tail을 쉬지 않고 DMA로 읽어 worker가 한 번도 잠들지 않는다(Arm transfers, always polling: 500 calls/s에서 busy 1.00). 그래서 같은 조건(idle이면 잠듦)에서 비교하려고 이 구성을 그렸다. always polling은 REPORT 3.2와 raw에 있다.
- **유효한 점:** 실패한 호출이 없고, 요청의 90% 이상을 끝내고, p99가 1 s 미만인 점이다. 선은 유효한 점만 잇는다.
- **축:** `fig_nodpa_p99`의 y축만 로그이고, 나머지는 모두 선형이다.

## `fig_nodpa_transport`

**말하는 것:** DPA를 빼면 DPA가 하던 일의 비용이 host나 Arm core로 간다. 어느 쪽이든 처리량과 지연을 잃는다.
- **Host-driven forward (보내는 쪽이 바로 DMA를 냄):**
  - Arm core는 잠들 수 있다. 500 calls/s에서 0.61이다. 도착마다 worker가 깨어나므로 DPUMesh (DPA)(0.38)보다는 많다.
  - host CPU가 6,000 calls/s까지는 0.06 core 안에서 같고, 7,500 calls/s부터 0.09–0.24 core 많다(12,000에서 1.76 대 1.58).
  - p50이 1,000 calls/s부터 1.6–1.9배다.
  - 최대 처리량이 4% 낮다(12,750 대 13,250 calls/s).
- **Arm transfers (Arm core가 polling, idle이면 잠듦):**
  - 500 calls/s에서 worker core가 0.67이다. 잠들기 장치가 있어도 DPUMesh (DPA)(0.38)보다 많다.
  - 최대 처리량이 9% 낮다(12,000).
  - p50이 모든 부하에서 가장 길다. DPUMesh (DPA)의 1.3–2.1배이고, 1,500 calls/s부터 1.8–2.0배다(8,000 calls/s에서 10.6 대 5.9 ms).
  - host CPU는 0.12 core 안에서 비슷하다(12,000에서 1.68 대 1.58).

| 원소 | 이유 |
|---|---|
| (a) 500 calls/s의 worker core busy | 부하가 가장 낮아 쉬는 시간이 가장 많은 점이다. 전송을 맡은 core가 쉴 수 있는지를 보인다. 1,000 calls/s는 DPU의 1 ms tick과 호출 주기가 같아 busy가 흔들리고(measurement/microbench), 1,500 calls/s부터는 세 구성 모두 0.93 이상으로 차서 비교가 안 된다 |
| (b) 최대 처리량 | DPU core 하나가 처리하는 최대 호출 수다. 막대는 두 회차 최대의 평균이다(DPUMesh (DPA) 13,000·13,500, Host-driven forward 13,000·12,500, Arm transfers 12,000·12,000) |
| (c) 보낸 부하에 대한 p50 | 같은 부하의 지연이다. 두 회차가 모두 유효한 부하에서 평균을 그렸다. 그래서 선은 두 회차 중 낮은 최대에서 끝난다. 유효한 점은 보낸 부하의 99.8% 이상을 끝냈으므로 x축은 보낸 부하다 |
| (d) 보낸 부하에 대한 host CPU | Host-driven forward가 비용을 옮기는 곳이다. jet2 전체 CPU에서 로그인 세션(`user.slice`)을 뺀 값이다(measurement/의 host 정의). (c)와 같이 두 회차가 모두 유효한 부하의 평균이다. DPUMesh (DPA)와 Arm transfers는 host가 거의 같은 일(자기 메모리에 쓰기)을 하므로 선이 겹친다. 이 panel은 Host-driven forward가 그 위로 벌어지는 부하를 보인다 |
| 막대 위 숫자 | 막대 값 그대로다 |

**뺀 것:**
- **p99:** `fig_nodpa_p99`에 따로 그렸다.
- **instructions:** 4,000 calls/s부터 호출당 DPUMesh (DPA)보다 Host-driven forward가 1–13%, Arm transfers가 13–47% 많다. REPORT 3.1에 있다.
- **pod별 host CPU:** Host-driven forward에서 늘어난 몫은 대부분 client pod에 있다. REPORT 3.3에 있다.
- **회차마다의 값:** `../raw/fig_nodpa_transport.csv`(최대 처리량)와 `../raw/nodpa_points.csv`에 있다.
- **Arm transfers, always polling과 busy-poll을 켠 구성:** REPORT 3.2, 4절과 raw에 있다.

## `fig_nodpa_p99`

**말하는 것:** 꼬리 지연도 p50과 같은 모양이고, 최대를 한 단계 넘으면 세 구성 모두 무너진다.
- **최대까지:**
  - 1,000 calls/s까지는 DPUMesh (DPA) 1.9–2.1 ms, Host-driven forward 2.2–2.3 ms(1.05–1.17배), Arm transfers 2.6–2.7 ms(1.25–1.40배)다.
  - 1,500 calls/s부터 Host-driven forward가 1.7–1.9배, Arm transfers가 1.7–2.2배다(8,000 calls/s에서 16.0, 17.2 대 9.6 ms).
- **최대를 넘으면:** 최대보다 500 calls/s 높은 점에서 실패한 회차는 p99가 2.5–3.0 s로 뛰고, 보낸 호출의 19–35%만 성공한다.
  - DPUMesh (DPA): 13,500 calls/s, 1회차 35%.
  - Host-driven forward: 13,000 calls/s, 2회차 19%.
  - Arm transfers: 12,500 calls/s, 1회차 23%, 2회차 28%.

| 원소 | 이유 |
|---|---|
| 로그 y축 (1–5,000 ms) | 사용자가 정했다(12-06). 유효한 점(2–45 ms)과 무너진 점(2.5–3.0 s)이 한 축에 들어가고, 구성 사이의 배율이 일정한 간격으로 보인다. 이 그림만 로그이고 다른 축은 모두 선형이다 |
| 선 | 두 회차가 모두 유효한 부하에서 평균이다(`fig_nodpa_transport` (c)와 같은 점, 값만 p99). 그 끝에서 빈 점까지 같은 색 선으로 이었다 |
| 빈 점 | 구성마다 처음으로 실패한 회차가 나온 부하에서, 실패한 회차의 점이다. 그 부하는 평균 곡선 다음 점(+500 calls/s)이다. 평균을 낼 수 없어 회차 하나의 값이다. 두 회차가 다 실패한 Arm transfers는 둘 다 그렸다 |
| 빈 점의 숫자 | 보낸 호출 중 성공한 비율이다(성공한 호출/s ÷ 보낸 부하). Arm transfers의 두 빈 점은 12,500 calls/s에서 71 ms 차이라 겹쳐 보이므로, 숫자를 위아래로 나눴다 |

**뺀 것:**
- **그 부하에서 유효했던 회차:** DPUMesh (DPA) 2회차의 13,500 calls/s(36.6 ms)와 Host-driven forward 1회차의 13,000 calls/s(684 ms, 실패 0, 보낸 호출의 93% 완료)다. 같은 부하에서 선이 두 갈래로 갈라져 읽기 어려웠으므로, 선은 실패한 회차로만 잇고 이 점들은 그리지 않았다. 최대 처리량(`fig_nodpa_transport` (b))에는 들어 있다.
- **그 뒤의 점:** DPUMesh (DPA) 2회차의 14,000 calls/s(실패, 42%, 2.47 s)는 그리지 않았다. Host-driven forward 1회차의 13,500 calls/s는 DPU proxy가 끝나 결과가 없다(REPORT 6절).
- 모두 raw에 있다.
- **p90:** raw에 있다.
