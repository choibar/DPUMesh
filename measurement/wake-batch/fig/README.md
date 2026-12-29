# fig: 그림이 말하는 것과 원소의 이유

그림은 `../scripts/wake.py`가 `../raw`에서 그린다(png, pdf; 그림만 다시 그릴 때는 `python3 wake.py ../raw ../fig`). 그림 안에는 설명 글을 두지 않는다. 이 파일이 논문 caption의 바탕이다. 그린 값은 `../raw/fig_wake_max.csv`에 있다.

## 무엇을 보이려는 그림인가

DPUMesh의 DPU worker는 DPA가 보낸 completion을 event loop의 한 iteration(1회 반복)에 최대 8,192개까지 모두 처리하고, 남은 것이 없을 때만 잠든다. 그림은 이것을 한 iteration에 하나로 줄인 구성(측정용 스위치 `DMESH_WAKE_EACH=pass`)과 비교한다. 비교 구성은 일이 쌓여 있어도 하나만 처리하게 일부러 만든 최악의 경우이고, 실제로 만들 설계가 아니다.

## `fig_wake_max`

**말하는 것:** DPU worker가 한 iteration에 completion을 하나만 처리하면, DPU core 하나의 최대 처리량이 13,000에서 1,500 calls/s로 떨어진다.

**caption에 같이 적어야 하는 것** (그림만 보면 차이를 깨우기 비용으로 읽게 된다; REPORT 2절, 3.2–3.3절):
- **잠들지 않는다:** 비교 구성은 iteration 사이에 잠들지 않는다. 그러니 차이는 잠들고 깨는 비용에서 오지 않는다.
- **같은 부하의 비용은 같다:** 1,500 calls/s에서 호출당 worker core 시간은 두 구성 모두 638–651 µs이고, 72–75%가 Linkerd L7이다.
- **DPUMesh는 몰아서 처리한다:** 부하가 오르면 한 iteration에 completion을 30개까지 몰아 처리해 호출당 80 µs로 준다. 같은 Linkerd 코드를 연달아 실행해 front-end stall이 87%에서 57%로, IPC가 0.18에서 0.71로 바뀐다.

| 원소 | 이유 |
|---|---|
| 막대 두 개 | DPUMesh와 한 iteration에 하나 처리하는 worker다. 막대 위 숫자는 최대 처리량(실패 없이 처리한 가장 높은 부하)이다. DPUMesh는 두 회차(13,000·13,000)의 평균, 비교 구성은 한 번(1,500)이다 |
| 색 | DPUMesh는 measurement/의 DPUMesh 색인 자홍, 비교 구성은 파랑이다 |
| 축 | 선형, 0부터 16,000까지다(measurement/no-dpa의 최대 처리량 panel과 같다) |

**공통 조건:** `measurement/no-dpa`의 core 1개 gRPC microbench와 같다. rpc-size 64 B unary echo, 연결 4개, open loop, 500 calls/s 간격이다. DPU core는 1개(CPU 1)이고, busy-poll 끔, DPA pod mux 켬이다. jet2는 SMT off, core 2.3 GHz 고정, uncore 고정, C6·C6P off다. 다른 점은 DPU proxy가 strawman namespace 밖에서 돈 것이다(REPORT 1절).

**뺀 것 (값은 REPORT와 raw에 있다):**
- **같은 부하의 지연:** 1,000 calls/s까지 두 구성이 같다. REPORT 3.1.
- **worker loop와 IPC:** 호출당 시간, 갈래, front-end stall, 단계별 IPC는 REPORT 3.2–3.3의 표다.
