# DPA가 descriptor 하나하나를 event로 줄 때: DPU core 하나, Go gRPC microbench

2026-12-08, jet2와 그 BlueField-3. 그림은 `../fig`(설명은 `../fig/README.md`), 값은 `../raw`(열의 뜻은 `../raw/README.md`).

## 1. 무엇을 보이려는가

DPUMesh에서 DPA는 받는 쪽에 completion을 두 방식으로 알린다.

| 방향 | 받는 쪽 | 지금 방식 |
|---|---|---|
| host → DPU | DPU의 Arm worker | DPA가 copy마다 Comch MsgQ 메시지(ring, pos, len)를 보낸다. 메시지 하나가 descriptor 하나다 |
| DPU → host | host process | DPA가 descriptor(seq, pos, len)를 host의 slot ring에 쓰고, flow slot의 Sync Event word 하나에 새 값을 쓴다. host는 그 Sync Event로 깨어나 그동안 쌓인 descriptor를 모두 읽는다 |

host → DPU는 이미 descriptor마다 event다. 그래서 이 측정은 DPU → host 하나만 바꾼다(사용자 결정, 2026-12-08: "host 방향만 바꿈"). 바꾼 구성(**Descriptor events**)에서는 DPA가 descriptor 자체를 event로 준다. 여러 descriptor를 한 번 깨워 함께 처리하는 대신, descriptor 하나가 host가 처리할 event 하나가 된다. 그 밖에는 모두 DPUMesh 그대로다.

## 2. 결론

**이 microbench에서 descriptor event는 지연과 최대 처리량을 거의 바꾸지 않고, host CPU를 조금 더 쓴다** (`fig_desc_event_max`, `fig_desc_event_p50`).
- **최대 처리량:** DPUMesh (ring + wake) 22,000, Descriptor events 20,000 calls/s. 2,000 간격으로 한 번씩만 잰 값이라, 한 간격 차이는 이 측정으로 가를 수 없다(3.1절).
- **지연:** 500–20,000 calls/s에서 p50 차이는 0.12 ms 이하, p99 차이는 0.30 ms 이하이고, 어느 쪽이 짧은지가 부하마다 바뀐다.
- **host CPU:** 500–20,000 calls/s의 11점 모두에서 Descriptor events가 0.00–0.14 core 많다.
- **DPUMesh가 이미 descriptor마다 깬다:** DPUMesh에서 host가 한 번 깰 때 처리한 descriptor는 1.00–1.18개다(3.4절). 이 microbench에서는 "여러 descriptor를 한 번에"가 거의 일어나지 않아, 두 구성에서 host가 받는 event 수가 거의 같다.

## 3. 결과

### 3.1 최대 처리량 (`fig_desc_event_max`)

유효한 가장 높은 부하다. 유효는 실패한 호출이 없고, 요청의 90% 이상을 끝내고, p99가 1 s 미만인 점이다.

| 구성 | 최대 | 최대 점의 p50 / p99 | 다음 점(+2,000) |
|---|---|---|---|
| DPUMesh (ring + wake) | 22,000 | 6.26 / 8.38 ms | 24,000: 10,833 calls/s 완료, 실패 37,477건, p99 7.13 s |
| Descriptor events | 20,000 | 4.68 / 6.37 ms | 22,000: 12,561 calls/s 완료(57%), 실패 0건, p99 4.50 s |

- **반복과 간격:** 구성마다 sweep 한 번, 500 다음 2,000 간격이다(사용자 12-08). `measurement/no-dpa/intra`에서 같은 조건의 한계 근처는 같은 부하가 통과하기도 하고 무너지기도 했다(250–500 calls/s 폭). 그래서 22,000 대 20,000이 구성의 차이인지는 이 측정으로 가르지 못한다.
- **같은 binary의 다른 sweep:** 직전 binary(md5 32ae3acf06b9, 같은 DPUMesh 경로)로 잰 DPUMesh sweep도 22,000 통과, 24,000 무너짐이었다(4.2절).

### 3.2 지연 (`fig_desc_event_p50`, `fig_desc_event_p99`)

| calls/s | DPUMesh (ring + wake) p50 / p99 (ms) | Descriptor events p50 / p99 (ms) |
|---|---|---|
| 500 | 0.96 / 1.49 | 0.97 / 1.50 |
| 2,000 | 0.57 / 1.72 | 0.48 / 1.72 |
| 4,000 | 0.68 / 1.16 | 0.68 / 1.12 |
| 8,000 | 1.30 / 1.82 | 1.34 / 1.92 |
| 12,000 | 1.88 / 2.83 | 1.88 / 2.60 |
| 16,000 | 2.79 / 4.07 | 2.74 / 3.81 |
| 20,000 | 4.74 / 6.37 | 4.68 / 6.37 |
| 22,000 | 6.26 / 8.38 | – (최대를 넘음) |

### 3.3 host CPU (`fig_desc_event_host`)

jet2 busy core에서 로그인 세션(`user.slice`)을 뺀 값이다. 괄호는 server pod / client pod의 cgroup이다.

| calls/s | DPUMesh (ring + wake) | Descriptor events | 차이 |
|---|---|---|---|
| 500 | 0.26 (0.04 / 0.08) | 0.34 (0.06 / 0.09) | +0.08 |
| 2,000 | 0.61 (0.15 / 0.23) | 0.71 (0.22 / 0.28) | +0.10 |
| 4,000 | 1.03 (0.30 / 0.44) | 1.16 (0.40 / 0.47) | +0.13 |
| 6,000 | 1.10 (0.36 / 0.48) | 1.24 (0.43 / 0.54) | +0.14 |
| 10,000 | 1.42 (0.48 / 0.67) | 1.42 (0.50 / 0.67) | 0.00 |
| 14,000 | 1.63 (0.57 / 0.81) | 1.73 (0.62 / 0.87) | +0.10 |
| 20,000 | 2.39 (0.84 / 1.29) | 2.45 (0.87 / 1.31) | +0.06 |

- **pod별:** server pod는 모든 점에서 0.02–0.10 core, client pod는 0.00–0.06 core 많다.
- **DPU:** 두 구성 모두 worker core(CPU 1)가 busy-poll로 모든 점에서 1.00이고, proxy 프로세스는 1.00 core다.

### 3.4 descriptor와 host가 받은 event (client flow)

DPU proxy log의 flow별 batch 수(= descriptor 수)와 client process가 끝날 때 남긴 host log의 값이다. 호출 수는 5 s warm-up × 요청률 + 10 s × 달성 처리량으로 셌다.

| calls/s | 호출당 descriptor (DPUMesh) | DPUMesh: host가 깬 횟수, 한 번에 처리한 descriptor | Descriptor events: host가 받은 event |
|---|---|---|---|
| 500 | 2.32 | 16,676, 1.04 | 15,079 |
| 4,000 | 1.65 | 84,148, 1.18 | 90,015 |
| 8,000 | 0.43 | 51,108, 1.00 | 49,762 |
| 16,000 | 0.10 | 23,719, 1.00 | 24,025 |
| 20,000 | 0.05 | 13,637, 1.00 | 13,832 |

- **Descriptor events:** host가 받은 event는 DPU가 보낸 descriptor 수와 같다(500 calls/s: 15,079 대 15,079). 모든 점에서 버린 event 0, 다시 거는 데 실패한 wait 0이다.
- **호출당 descriptor:** 부하가 높을수록 DPU worker가 여러 응답을 batch 하나로 보내, 20,000 calls/s에서 descriptor 하나가 약 20개 호출의 응답을 담는다.
- **batch 크기 (DPUMesh, client로 가는 batch, DPU log의 batch 수와 바이트):** batch 한도는 64 KiB인데 실제 batch는 훨씬 작다. host → DPU 쪽의 8,064 B 단위와는 관계없다.

  | calls/s | batch | batch당 바이트 | batch당 호출 |
  |---|---|---|---|
  | 500 | 17,394 | 51 | 0.4 |
  | 4,000 | 99,114 | 68 | 0.6 |
  | 10,000 | 43,247 | 359 | 3.5 |
  | 16,000 | 23,752 | 1,029 | 10.1 |
  | 20,000 | 13,693 | 2,222 | 21.9 |
  | 22,000 | 9,437 | 3,541 | 35.0 |

- **descriptor 간격:** client flow에 descriptor가 4,000 calls/s에서 초당 약 6,600개, 20,000 calls/s에서 초당 약 900개 온다(batch 수 ÷ 15 s). host가 한 번 깨어 처리하는 시간은 재지 않았다.

## 4. 측정

조건은 `measurement/no-dpa/intra`(2026-12-08, mock control plane, busy-poll)와 같다. 그 chain(`chain-nodpa-fat.sh`)을 복사해 썼다(`../scripts/harness/chain-descev.sh`).

| | |
|---|---|
| 앱 | DPUMesh의 rpc-size(grpc-go) unary echo, 요청과 응답 64 B. DPUMesh Go adapter |
| 배치 | jet2에 server pod 1개(Service ClusterIP 10.99.7.1:9000)와 client pod 1개, 연결 1개, namespace `jukebox-rpc`. pod CPU 고정 없음 |
| 부하 | open loop, 500, 그다음 2,000 간격으로 곡선이 끝날 때까지. 점마다 5 s warm-up과 10 s 측정, 점마다 새 client process. 구성마다 한 번 |
| 멈춤 | 실패한 호출, 요청의 90% 미만 완료, p99 1 s 이상 가운데 하나 |
| DPU | worker 하나를 CPU 1, 나머지 thread는 CPU 0, DOCA 장치(03:00.1) 인터럽트는 CPU 1. 두 구성 모두 `DMESH_BUSY_POLL=1`, `DMESH_DPA_MUX=64`. `set_emu_param` 정지 |
| control plane | DPU 위 mock(`MOCK_POLICY_ECHO_TARGET=1`), proxy는 DPU 기본 namespace. server pod는 `DPUMESH_SERVICE=10.99.7.1:9000` |
| binary | 두 구성이 같은 binary를 쓴다. DPU proxy `linkerd2-proxy.descev-fat` md5 ac0084b942f2(fat LTO, codegen-units 1: `--profile perf`), host library 5888de27181d, rpc-size f032c9cc10cb |
| tree | `test/desc-event` 7985502 = main 08c7061 + proxy 385aa3d6(`DMESH_NETNS`, PF0을 열지 않는 startup probe) + rpc-size open loop 수정 + 아래 스위치 |
| 노드 | jet2 SMT off, core 2.3 GHz 고정, turbo off, uncore 2.2/2.5/2.5 GHz 고정, C6·C6P off, THP madvise, irqbalance off. kernel 6.8.0-149 |
| host CPU | jet2 `/proc/stat` busy core에서 로그인 세션(`user.slice`)을 뺀 값 |
| 측정 순서 | 22:15–22:21 Descriptor events, 22:22–22:28 DPUMesh (ring + wake) |

구성마다 다른 것:

| 구성 | DPU proxy | pod |
|---|---|---|
| DPUMesh (ring + wake) | `DMESH_BUSY_POLL=1` | – |
| Descriptor events | `DMESH_BUSY_POLL=1 DMESH_DESC_EVENT=1` | `DPUMESH_DESC_EVENT=1` |

DPU 쪽 `DMESH_DESC_EVENT=1`은 이 binary에서 아무것도 바꾸지 않는다. 경로는 host가 OPEN으로 고른다(아래).

### 4.1 Descriptor events의 구현

- **host 쪽 (`host/channel.c`):** flow slot의 첫 flow가 열릴 때 그 slot에 Sync Event 128개(`DMESH_EV_K`)를 만든다. 각 Sync Event의 값은 session tail table 할당 뒤쪽의 8 B word다(`DMESH_EV_WORD`, export 크기 36 KiB). 128개 각각에 wait task(wait_neq)를 늘 하나 걸어 둔다. OPEN payload 끝에 u32 1을 붙여 DPU에 알린다.
- **DPA 쪽 (`device/ec_rev_kernel.c`):** batch의 copy가 끝나 publish할 차례가 되면, descriptor를 64 bit에 담아(표시 1 bit, seq 하위 24 bit, pos 22 bit, len 17 bit) Sync Event `seq % 128`의 word에 쓴다. slot ring에 descriptor를 쓰지 않고, 깨우는 word 하나에도 쓰지 않는다. Arm worker가 받는 완료 줄(ARM 메모리)은 그대로다.
- **host가 event 하나를 받으면:** wait task 하나가 끝난다. host는 그 word를 읽어 descriptor를 풀고, 자기 메모리의 slot ring에 쓴 뒤, 그 Sync Event에 wait task를 다시 건다. 받는 쪽 코드(`channel_conn_rx_next`)는 그대로 그 ring을 읽는다.
- **덮어쓰지 않는 이유:** DPA는 host의 cursor보다 126개 넘게 앞서 publish하지 않는다(DPUMesh의 규칙 그대로). 그래서 Sync Event 하나는 host가 앞의 descriptor를 가져간 뒤에야 다시 쓰인다. flow control은 바뀌지 않았다.
- **준비 시간:** session의 첫 연결에서 Sync Event 128개를 만드는 데 381–396 ms가 걸렸다. 점마다 5 s warm-up 안이다.

### 4.2 측정 중에 일어난 일

- **Comch로는 할 수 없었다:** 처음에는 DPA가 descriptor를 Comch 메시지로 host의 flow consumer에 보내게 만들었다. DOCA 3.5에서 DPA 쪽 Comch producer는 MsgQ(DPA와 DPU Arm 사이)에만 있다. host 연결 위의 producer는 datapath를 DPA로 정해도 DPA handle이 0이었고, DPA thread가 그 handle을 쓰는 순간 device-side error로 멈췄다(DPA crash dump의 pc가 `ec_flush`). 그 시도의 결과는 쓰지 않았다(`mesh-bench/results/descev-intra-quick-20261208-noc6-aborted-*`).
- **그 시도의 DPUMesh sweep:** 그 binary(md5 32ae3acf06b9)로 DPUMesh (ring + wake) sweep 하나가 끝까지 돌았다. 22,000 통과(p50 6.36 ms), 24,000 무너짐으로 이 측정과 같다. 그림에는 넣지 않았다.
- **다른 사용자:** 측정 동안 jet2에 다른 namespace의 pod가 없었고, DPU에 다른 사용자의 1% 넘는 process가 없었다.

## 5. 측정하지 않은 것

- **병목:** 무엇이 최대 처리량을 정하는지 이 측정에서는 재지 않았다. busy-poll이라 DPU worker core가 모든 부하에서 1.00 busy로 보이고, host는 22,000 calls/s에서도 16 core 중 2.5 core만 쓴다. pod 안 thread별 CPU와 worker core의 호출당 cycle은 재지 않았다.
- **host core를 제한한 경우:** Descriptor events가 더 쓰는 host CPU(3.3절)가 host core가 모자랄 때 최대 처리량을 낮추는지는 재지 않았다.
- **한 번에 여러 descriptor를 깨우는 workload:** 이 microbench에서는 DPUMesh도 한 번 깰 때 descriptor가 1.00–1.18개다(3.4절). 깰 때마다 descriptor가 여러 개인 workload는 재지 않았다: 64 KiB를 넘는 응답(DPA가 batch 여러 개를 연달아 publish), host core 제한이나 요청마다 일하는 앱(host가 늦게 깸).
- **반복:** 구성마다 한 번씩만 쟀고, 2,000 간격이다.
- **busy-poll을 끈 경우, 다른 메시지 크기, DPU core 여럿:** 재지 않았다.
- **Arm이 중계하는 event:** DPA → Arm(MsgQ) → host(Comch)로 descriptor를 하나씩 보내는 방식은 만들지 않았다.
