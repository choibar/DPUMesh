# DPU worker가 한 iteration에 쌓인 completion을 모두 처리하는 것의 효과, DPU core 하나

2026-12-07, jet2와 그 BlueField-3, 공유 클러스터. 그림은 `../fig`(설명은 `../fig/README.md`), 값은 `../raw`, 조건 전부는 `../raw/conditions.csv`에 있다.

## 1. 무엇을 보이려는가

DPUMesh의 DPU worker는 DPA가 보낸 completion을 event loop의 한 iteration(1회 반복)에 최대 8,192개까지 처리하고, 남은 것이 없을 때만 잠든다. 이 측정은 그것을 한 iteration에 하나로 줄이면 무엇이 달라지는지 본다.

| 구성 | 바꾼 것 |
|---|---|
| **DPUMesh** | 없음 |
| **DPU worker: one completion per pass, no sleep** | 한 iteration에 completion 하나만 처리하고, 잠들지 않고 바로 다음 iteration으로 넘어간다(측정용 스위치 `DMESH_WAKE_EACH=pass`) |

- **비교 구성의 성격:** 일이 이미 쌓여 있어도 하나만 처리하게 일부러 만든 최악의 경우다. 실제로 만들 설계가 아니다. 그래서 두 구성의 차이는 설계 비교가 아니라 "한 iteration에 몰아서 처리하지 않으면 이만큼 잃는다"는 크기다.
- **조건:** `measurement/no-dpa`의 core 1개 gRPC microbench와 같다(64 B unary echo, 연결 4개, 500 calls/s 간격, DPU core 1개, busy-poll 끔).
- **no-dpa와 다른 점 하나:** DPU proxy가 strawman namespace에 들어가지 않고 DPU의 기본 network namespace에서 돌았다(proxy에 `DMESH_NETNS` commit 7a6bcb9c가 없었다). 같은 날 같은 코드 바탕(main + PR)과 같은 클러스터의 no-dpa DPUMesh (DPA)와 비교했다(두 sweep씩, 겹치는 부하 26개).
  - 최대 유효 부하: 네 sweep 모두 13,000 calls/s다.
  - p50 차이: 13,000 calls/s 미만에서 −4.3%~+2.3%다.
  - host core 차이 −0.07~+0.03, DPU worker core 차이 −0.04~+0.04다.

## 2. 결론

**1) 한 iteration에 completion을 하나만 처리하면 DPU core 하나의 최대 처리량이 13,000에서 1,500 calls/s로 떨어진다** (`fig_wake_max`).
- 비교 구성은 iteration 사이에 잠들지 않는다. 그러니 이 차이는 잠들고 깨는 비용에서 오지 않는다.
- 1,000 calls/s까지는 지연도 같다(p50 0.93–0.96 ms).

**2) 비용은 한 iteration이 Linkerd에 넘기는 일이다. DMA를 다루는 일은 작다** (3.2절).
- **같은 부하(1,500 calls/s):** 두 구성 모두 호출당 worker core 시간이 638–651 µs이고, 그중 Linkerd L7이 470–489 µs(72–75%), DMA driver + DOCA가 64–81 µs다.
- **DPUMesh:** 부하가 오르면 한 iteration에 실리는 completion이 1.2개(1,500 calls/s)에서 30개(12,000)로 는다. 그러면 호출당 worker core 시간이 638 µs에서 80 µs로, 그중 Linkerd L7이 470 µs에서 71 µs로 준다.
- **비교 구성:** 한 iteration에 하나라서 호출당 iteration 수가 호출당 completion 수(3.6)에서 내려가지 않는다. core는 초당 약 5,400 iteration에서 차고, 그것이 1,500 calls/s다.

**3) 호출당 시간이 주는 것은 대부분 같은 일을 더 빨리 해서다** (3.3절).
- **DPUMesh 1,500 → 12,000 calls/s:** 호출당 cycle은 7.9배 준다(127만 → 16만). 호출당 instruction은 2.0배(23만 → 11.5만)이고, IPC는 0.18에서 0.71로 3.9배다.
- **front-end stall:** 1,500 calls/s에서 worker core는 cycle의 87%를 명령어를 가져오지 못해 멈춰 보낸다. 12,000 calls/s에서는 57%다. 호출 하나에 L1 명령어 cache를 다시 채운 횟수는 25,515번에서 4,560번으로 준다.
- **Linkerd 처리:** 호출당 instruction이 HTTP/2 41%, Linkerd stack 25%만 준다. 같은 instruction을 4.8배, 4.5배 빨리 실행한다(IPC 0.17 → 0.82, 0.15 → 0.70).

**논문에 대해:**
- §4.5의 "낮은 부하에서는 i-cache miss와 낮은 IPC로 요청당 비용이 높고, 부하가 오르면 batch가 locality를 높인다"를 이 측정이 숫자로 보인다(3.3절).
- §3.1 C2의 "L7 proxy에서 Arm core는 cycle의 약 절반을 front end에서 멈춘다"는 부하가 높은 쪽(12,000 calls/s, 57%)과 맞는다. completion이 하나씩 오면 그 비율은 87%까지 오른다.
- 최대 처리량의 차이를 그림으로 쓸 때, 그 원인이 깨우기 비용이 아니라 Linkerd 코드의 IPC라는 것을 같이 적어야 이 데이터와 맞는다.

## 3. 결과

### 3.1 최대 처리량 (`fig_wake_max`)

실패 없이 처리한 가장 높은 부하다. 유효는 실패한 호출이 없고, 요청의 90% 이상을 끝내고, p99가 1 s 미만인 점이다.

| 구성 | 1회차 | 2회차 | 처음 무너진 부하 |
|---|---|---|---|
| DPUMesh | 13,000 | 13,000 | 13,500: 보낸 호출의 35% / 47% 처리, 실패한 호출 94,701 / 65,920 |
| one completion per pass, no sleep | 1,500 | (한 번) | 2,000: 1,779 calls/s만 처리(89%), 실패 0, p99 3.5 s |

같은 부하의 값 (DPUMesh는 두 회차 평균, 비교 구성은 한 번):

| calls/s | p50 / p99 (ms) | worker core busy | worker가 잠든 횟수/s |
|---|---|---|---|
| | DPUMesh / one per pass | DPUMesh / one per pass | DPUMesh / one per pass |
| 500 | 1.43 / 1.95, 1.41 / 2.00 | 0.39 / 0.42 | 1,493 / 1,459 |
| 1,000 | 0.94 / 2.10, 0.96 / 2.77 | 0.76 / 0.87 | 2,330 / 2,553 |
| 1,500 | 1.37 / 2.44, 1.81 / 6.72 | 0.94 / 0.95 | 974 / 197 |

- **busy:** 1,500 calls/s에서 DPUMesh worker core도 busy 0.94다. 일이 계속 오면 DPUMesh도 잠들지 않고 loop를 돌기 때문이다. busy는 처리 여력을 말해 주지 않는다.
- **host CPU:** 1,500 calls/s까지 두 구성이 0.06 core 안이다.

### 3.2 worker event loop의 iteration

worker loop의 counter(`DMESH_LOOP_STATS=1`, 1초에 한 줄)를 켜고 두 구성을 한 번씩 다시 쟀다. 점마다 측정 창 뒤에 같은 부하로 perf sampling을 했다. 처리량과 지연은 sweep과 같았다(DPUMesh 1,000 calls/s p50 0.95 ms, 12,000에서 10.3 ms).

**DPUMesh의 worker loop** (측정 창 평균)

| calls/s | iteration/s | 그중 빈 iteration | 한 iteration의 completion | 호출당 completion | 호출당 iteration | 호출당 core 시간 (µs) | 그중 Linkerd L7 | 한 iteration의 DMA driver + DOCA (µs) |
|---|---|---|---|---|---|---|---|---|
| 500 | 4,000 | 2,502 | 0.50 | 4.02 | 8.00 | 803 | 529 | 13 |
| 1,000 | 6,127 | 3,794 | 0.63 | 3.85 | 6.13 | 757 | 529 | 15 |
| 1,500 | 4,868 | 2,347 | 1.24 | 4.01 | 3.24 | 638 | 470 | 20 |
| 2,000 | 3,070 | 797 | 2.24 | 3.44 | 1.53 | 475 | 370 | 27 |
| 4,000 | 1,375 | 66 | 6.19 | 2.13 | 0.34 | 244 | 206 | 45 |
| 8,000 | 769 | 16 | 13.8 | 1.33 | 0.10 | 120 | 106 | 56 |
| 12,000 | 427 | 8 | 30.2 | 1.07 | 0.04 | 80 | 71 | 83 |

**같은 부하(1,500 calls/s)의 두 구성**

| 구성 | iteration/s | 호출당 iteration | 호출당 core 시간 (µs) | Linkerd L7 | tokio | DMA driver + DOCA | kernel |
|---|---|---|---|---|---|---|---|
| DPUMesh | 4,868 | 3.24 | 638 | 470 | 65 | 64 | 39 |
| one completion per pass, no sleep | 5,435 | 3.62 | 651 | 489 | 48 | 81 | 33 |

- **무엇이 worker를 깨우나:** DPUMesh 1,000 calls/s에서 대기에서 깬 것은 completion 도착이 초당 2,944번, Linkerd가 응답을 써서 보낼 것이 생긴 것이 3,183번, 1 ms 안전망 타이머가 0.1번이다.
- **one completion per pass는 거의 잠들지 않는다:** 1,500 calls/s에서 5,435 iteration 중 5,373 iteration이 꺼낸 뒤 바로 다음 iteration으로 갔다.
- **호출당 completion은 부하가 오르면 준다(4.0개에서 1.07개):** DPA가 보내는 completion은 host가 보낸 copy마다 하나다. 그러니 부하가 높을 때는 copy 하나가 호출 여러 개의 data를 싣는다. host library는 작은 post를 8,064 B 단위로 묶는다.
- **시간을 나눈 방법:** 호출당 core 시간은 측정 창의 `/proc/stat` busy ÷ 처리량이다. 네 갈래의 비율은 perf가 worker core에서 센 cycle에서 얻었다(쉬는 시간 제외). perf는 cycle 기준 sampling이라, 쉬는 동안의 sample 수로는 시간을 셀 수 없다.
- **갈래:** Linkerd L7(Linkerd stack, HTTP/2, hyper, 그 future, allocator, libc), tokio scheduling(runtime), DMA driver + DOCA(proxy의 DMA driver와 shim, DOCA·mlx5 library), kernel.

### 3.3 IPC와 front-end stall

DPUMesh(1,000–12,000 calls/s 여섯 점)와 one completion per pass(1,000, 1,500)를 한 번씩 다시 쟀다. 점마다 측정 창 뒤에 같은 부하의 client를 하나 더 띄우고, worker core에서 instruction 기준 sampling, cycle 기준 sampling, 그리고 PMU 횟수(`perf stat`, 4 s)를 차례로 쟀다.

**worker core, 호출당** (DPUMesh)

| calls/s | instruction | cycle | IPC | front-end stall | back-end stall | L1 명령어 refill |
|---|---|---|---|---|---|---|
| 1,000 | 419천 | 1,895천 | 0.22 | 85% | 7% | 41,090 |
| 1,500 | 230천 | 1,273천 | 0.18 | 87% | 6% | 25,515 |
| 2,000 | 203천 | 1,057천 | 0.19 | 86% | 7% | 21,563 |
| 4,000 | 149천 | 530천 | 0.28 | 82% | 8% | 11,587 |
| 8,000 | 132천 | 265천 | 0.50 | 70% | 14% | 6,835 |
| 12,000 | 115천 | 162천 | 0.71 | 57% | 20% | 4,560 |

- **one completion per pass:** 1,000 calls/s에서 374천 instruction, 1,802천 cycle(IPC 0.21, front-end stall 86%), 1,500 calls/s에서 263천, 1,412천(IPC 0.19, 87%, L1 명령어 refill 29,696번)이다. 같은 부하의 DPUMesh와 같은 모양이다.
- **1,000 calls/s의 instruction(419천)이 1,500보다 많은 것:** 빈 iteration과 타이머로 깬 iteration이 호출 수에 비해 많기 때문이다(3.2절: 호출당 6.1 iteration, 그중 3.8 iteration이 빈 iteration).

**단계별, 호출당** (DPUMesh, 1,500 → 12,000 calls/s)

| 단계 | instruction | cycle | IPC |
|---|---|---|---|
| HTTP/2 | 55.8천 → 32.7천 | 325천 → 40천 | 0.17 → 0.82 |
| Linkerd stack | 98.8천 → 74.2천 | 638천 → 106천 | 0.15 → 0.70 |
| tokio scheduling | 20.5천 → 4.3천 | 118천 → 9천 | 0.17 → 0.50 |
| DMA driver + DOCA | 33.9천 → 3.1천 | 135천 → 6천 | 0.25 → 0.55 |
| kernel | 20.9천 → 0.3천 | 57천 → 1천 | 0.36 → 0.21 |

- **단계:** HTTP/2는 h2와 HPACK 함수, Linkerd stack은 그 밖의 proxy 코드(Linkerd의 stack, hyper, future, metrics, allocator, libc)다. 함수 이름과 library로 나눴다.
- **iteration마다 드는 일**(tokio scheduling, DMA driver + DOCA, kernel)은 instruction 자체가 5–70배 준다.

## 4. 측정

- **gRPC microbench:** `measurement/no-dpa`의 core 1개 DPUMesh와 같다. rpc-size(grpc-go) unary echo 64 B, jet2의 server pod 1개(ClusterIP Service 뒤)와 client pod 1개, 연결 4개, open loop, 500 calls/s부터 500씩 올리고 점마다 5 s warm-up 뒤 10 s를 잰다. 실패한 호출이 나오거나 요청의 90% 미만을 끝내거나 p99가 1 s 이상이면 멈춘다.
- **DPU:** proxy worker 1개(CPU 1), main runtime CPU 0, DPA pod mux 켬, busy-poll 끔, `set_emu_param` 정지. proxy는 DPU의 기본 network namespace에서 돌았다(1절).
- **PF0:** proxy에 commit 220bc9f7이 없어서, 시작할 때마다(같은 날의 wake 측정 전체에서 21번) DOCA probe가 장치 목록의 첫 장치 03:00.0(PF0, 다른 사용자의 장치)도 열었다. probe는 거기에 DMA·AES-GCM·SHA·DPA context를 만들었다가 닫았고, 그다음 proxy가 03:00.1을 열었다.
- **jet2:** SMT off, core 2.3 GHz 고정, uncore 고정, C6·C6P off.
- **회차:** DPUMesh는 sweep 두 번, one completion per pass는 한 번(사용자 지시). profile 측정과 단계 profile은 구성마다 한 번이다.
- **profile 측정 (12-07 13:34–13:46):** worker loop의 counter(`DMESH_LOOP_STATS=1`, proxy 9a0f34f로 다시 빌드)와 perf sampling(`DPU_PERF=1`: 측정 창 뒤에 같은 부하의 client를 하나 더 띄우고 모든 DPU CPU를 999 Hz로 4.5 s)을 켰다. DPUMesh는 500–12,000 calls/s 일곱 점, one completion per pass는 500, 1,000, 1,500 calls/s다.
- **단계 profile (12-07 14:21–14:30):** counter는 profile 측정과 같다. 점마다 측정 창 뒤에 같은 부하의 client를 하나 더 띄워 worker core에서 instruction 기준 sampling 4.5 s, cycle 기준 sampling 4.5 s, `perf stat`(cycle, instruction, L1 명령어·L1 데이터·L2 refill, front-end·back-end stall) 4 s를 차례로 쟀다. 일곱 event는 번갈아 세지 않고 모두 셌다.
- **클러스터:** 공유 클러스터(control plane rapids4, worker jet1·jet2, Cilium)다. 우리 namespace `jukebox-rpc`(pod), `jukebox-cp`(DPU proxy의 ServiceAccount)를 썼다. Linkerd(edge-26.8.4)는 다른 사람이 설치해 같이 쓰고, destination은 jet2, identity는 jet1에 있다. 측정 중 jet2에 kube-system과 linkerd 밖의 pod는 없었다.
- **HW 사용 확인:** 각 sweep 전에 DPU와 jet2에서 다른 사용자의 process가 core 5%를 넘는지, jet2에 다른 namespace의 pod가 있는지 확인하고, 있으면 기다리게 했다. 기다린 적은 없다.

**값의 출처.**
- 점마다의 값(처리량, 지연, CPU): 하네스의 `summary.json`(`mesh-bench/results/wake-20261207-noc6/<run>/D3-l7/r<부하>/`).
- worker loop의 counter와 perf: `wake-prof-20261207/<run>/D3-l7/`의 proxy log(`[dmesh-loop]` 줄)와 점마다의 `dpu_perf.txt.gz`.
- 단계 profile: `wake-stage-20261207/<run>/D3-l7/r<부하>/`의 `dpu_prof.json`(`perf stat`)과 `dpu_prof_instructions.txt.gz`, `dpu_prof_cycles.txt.gz`.
- 코드: DPUMesh `test/wake-pr` = main 069f16b + PR `feature/sf-and-policy-order` merge + 스위치 commit 629f9be, 9a0f34f(proxy 924805ba, 1571c92b). commit은 로컬에만 있다.

## 5. 측정 중에 일어난 일

- **첫 시도가 control plane 확인에서 멈췄다(11:39).** 하네스가 DPU에서 trace collector 포트까지 열려 있는지 봤는데, 공유 클러스터에는 collector가 없다. 그 포트는 전달할 때만 보게 고치고 다시 시작했다. 그 시도는 측정 점이 없다(`results/wake-smoke-20261207-try1-cpcheck`).
- **smoke를 건너뛰었다.** smoke 통과 규칙("세 점 모두 유효")이 최대를 일찍 넘는 구성을 실패로 읽어 멈췄다. 경로는 확인됐으므로 smoke를 건너뛰고 본 측정을 시작했다.
- **one completion per pass는 다른 binary로 쟀다.** 스위치 값 하나를 더한 빌드(ba9e542c8b60)다. 바뀐 것은 환경 변수를 읽는 부분뿐이고, DPUMesh는 앞의 binary(4da30824168b)로 쟀다.
- **profile 측정의 한 점에서 perf용 client가 결과를 남기지 못했다.** one completion per pass 1,000 calls/s 점이다(rpc-size 종료 문제). sampling 동안 부하는 걸려 있었고, 갈래의 비율만 perf에서 쓰므로 그대로 썼다.
- **단계 profile의 첫 시도는 profile 없이 돌았다(14:11–14:17).** profile 단계를 wrapper 파일 끝에 붙였는데, 그 앞에서 하네스가 이미 시작되고 있었다. 순서를 고쳐 다시 쟀다. 첫 시도는 `results/wake-stage-20261207-try1-noprof`에 남겼다.

## 6. 측정하지 않은 것

- **front-end stall의 원인별 몫:** 명령어 cache miss, branch 예측 실패, 명령어 TLB miss 중 어느 것이 얼마인지는 나눠 재지 않았다. L1 명령어 cache refill이 stall과 함께 움직이는 것만 보였다.
- **단계 안의 함수:** 단계는 함수 이름으로 크게 나눴다. perf는 leaf sample만 모았고 call graph는 없다.
- **회차:** one completion per pass, profile 측정, 단계 profile은 한 번씩이다.
- **한 iteration의 상한을 1과 8,192 사이로 둔 구성:** 재지 않았다.
- **연결이 많거나 pod가 여럿인 경우, 64 B 외의 크기:** 재지 않았다.

## 7. 이 폴더에 넣지 않은 측정

같은 chain에서 쟀고, 데이터와 그때의 보고서는 `mesh-bench/results/measurement-legacy-20261208/wake-batch`에 있다.

- **DPU worker: one completion per wake:** 한 iteration에 completion 하나를 처리하면 잠들러 가게 한 구성이다.
  - **넣지 않은 이유:** 스스로 올린 eventfd가 이미 준비돼 있어 실제로는 거의 잠들지 않았다(1,500 calls/s에서 worker thread의 자발적 context switch가 초당 34번, DPUMesh 974번).
  - 그래서 one completion per pass와 같은 것을 쟀다. 최대도 같은 1,500 calls/s다.
- **Host: one event per wake:** host library가 앱 thread에 event를 하나씩만 넘기게 한 구성이다.
  - **넣지 않은 이유:** 비교하려던 상황이 거의 일어나지 않았다. event 하나를 넘긴 뒤 남은 event가 있었던 경우가 client process마다 0–26번이었다(process 하나가 약 7,500–19만 호출 처리).
  - 그래서 스위치가 바꾼 것이 없고, 결과(최대 13,000 대 12,750, host CPU 0.05 core 안)도 같다.
- **instruction 측정(고정 부하 여섯 점):** 위 두 구성과 함께 쟀다. DPUMesh와 one completion per pass의 호출당 instruction은 3.3절의 단계 profile이 같은 값을 준다.
