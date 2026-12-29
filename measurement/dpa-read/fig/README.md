# fig: 그림이 말하는 것과 원소의 이유

그림은 `../scripts/dparead.py`가 `../raw`에서 그린다(png, pdf; `python3 dparead.py ../raw ../fig`). 그림 안에는 설명 글을 두지 않는다. 이 파일이 논문 caption의 바탕이다. 그린 값은 `../raw/fig_dparead_pass.csv`에 있다.

## 무엇을 보이려는 그림인가 (논문의 맥락)

논문 §4.2.2("Rare reads")는 DPA가 host 메모리를 읽는 일을 줄이는 장치를 말한다. DPA가 host를 읽으면 PCIe 왕복을 기다려야 해서, store보다 약 6배 비싸다(Table 3). 그중 tail table(host → DPU)은 이렇게 한다.
- host는 ring 16개의 tail을 64 B 한 줄에 모아 둔다.
- DPA thread는 한 pass에 열린 ring이 있는 줄만 읽고, tail이 움직인 ring만 찾아간다.

그림은 tail table을 뺀 경우(pass마다 열린 ring의 tail을 하나씩 읽음, 측정용 스위치 `DMESH_MUX_TAILS=each`)와 비교한다. 나머지는 모두 DPUMesh 그대로다.

## `fig_dparead_pass`

**말하는 것:** ring마다 tail을 읽으면 DPA의 pass가 ring 하나에 약 1 µs씩 길어진다. tail table은 ring이 32개여도 pass를 5.4 µs로 유지한다(ring마다 읽으면 34.3 µs, 6.4배).

**조건:**
- DMA benchmark(`apps/dma_bench`, Linkerd 없이 전송만)이다. `dpumesh_dpu`(echo) 전체가 DPU CPU 1에 있고, DPA pod mux 켬, busy-poll 끔(DPUMesh의 설정)이다.
- host는 `dpumesh_host` process 하나(session 하나)가 연결 N개를 연다. 연결마다 64 B 메시지 하나가 떠 있다.
- 20 s씩 세 번 쟀고, 점은 세 회차의 평균이다(회차 사이 1.5% 안).
- jet2는 SMT off, core 2.3 GHz 고정, uncore 고정, C6·C6P off다.

| 원소 | 이유 |
|---|---|
| y: DPA pass 한 번의 시간 | 1 s를 pod mux DPA thread의 초당 pass 수로 나눈 값이다(`DMESH_DPA_MUX_STATS`, 초당 한 줄). pass가 길면 DPA가 새 메시지를 그만큼 늦게 본다 |
| 연결마다 메시지 하나 | pass 대부분이 tail을 찾는 시간이 된다(pass당 찾아간 ring 0.03–1.0개) |
| x: 연결 수 | 한 session(host process)의 ring 수다. DPA thread 하나가 이 ring들을 본다. 한 session의 ring은 최대 32개다 |
| 색 | Tail table (DPUMesh)는 measurement/의 DPUMesh 색인 자홍, Per-ring tail reads는 청록이다 |
| 축 | 선형이다 |

**뺀 것 (값은 REPORT와 raw에 있다):**
- **초당 host read 수:** 연결 32개에서 tail table 37만, ring마다 읽기 93만이다. pass당 read 수(1–2 대 N)에서 나오는 값이다. REPORT 3.1.
- **cursor cache:** reverse batch 100개에 0.79–1.2번만 cursor를 읽는다(매번 읽으면 batch마다 한 번). 한쪽이 정의상 1이라 그림 없이 숫자로 둔다. REPORT 3.2.
- **왕복과 처리량:** 이 benchmark의 DPU 쪽 대기에 묶였는지 가리지 않아 쓰지 않았다. REPORT 7절.
