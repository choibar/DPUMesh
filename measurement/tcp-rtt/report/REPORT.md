# gRPC 호출 하나의 RTT: host–DPU를 TCP/IP로 바꾼 DPUMesh와 DMA

2026-12-08 23:36–23:48, jet2와 그 BlueField-3. 그림은 `../fig/fig_rtt_size`, 값은 `../raw/rtt_points.csv`.

## 1. 무엇을 쟀나

지금 main 코드의 DPUMesh에서 host와 DPU 사이의 전송만 바꾼 두 구성의 RTT를 메시지 크기별로 쟀다. 나머지는 모두 같다.

| 구성 | host ↔ DPU | DPU proxy |
|---|---|---|
| **TCP/IP** (그림: Strawman: optimized proxy) | pod마다 BlueField PF1의 VF를 받는다. pod의 TCP/IP stack → VF → NIC switch → DPU의 SF → DPU의 TCP/IP stack → proxy의 TCP 입구. proxy가 server로 갈 때도 같은 길을 거꾸로 간다 | main의 proxy에 TCP 입구를 붙인 binary |
| **DMA** (그림: DPUMesh: optimized transport) | DPUMesh의 DMA. host library ↔ DPA thread ↔ proxy | 같은 binary(TCP 입구를 켜지 않으면 main과 같은 DMA 경로) |

- **RTT:** client가 gRPC unary 호출 하나를 보내고 응답을 받을 때까지의 시간이다. 호출을 하나씩만 보낸다(연결 1개, 동시 호출 1개, closed loop). 요청과 응답의 크기는 같다.
- **크기:** 64 B부터 2배씩 256 KiB까지 13점이다.

## 2. 결과 (`fig_rtt_size`)

RTT, µs:

| 크기 | TCP/IP p50 | DMA p50 | 차이 | TCP/IP ÷ DMA | TCP/IP p99 | DMA p99 |
|---|---|---|---|---|---|---|
| 64 B | 926 | 361 | 565 | 2.56x | 1,092 | 462 |
| 128 B | 930 | 350 | 580 | 2.66x | 1,097 | 472 |
| 256 B | 964 | 355 | 609 | 2.71x | 1,136 | 479 |
| 512 B | 981 | 356 | 625 | 2.75x | 1,158 | 480 |
| 1 KiB | 973 | 369 | 604 | 2.64x | 1,152 | 491 |
| 2 KiB | 941 | 385 | 556 | 2.44x | 1,136 | 507 |
| 4 KiB | 953 | 412 | 541 | 2.31x | 1,144 | 534 |
| 8 KiB | 1,033 | 439 | 594 | 2.35x | 1,229 | 565 |
| 16 KiB | 1,116 | 515 | 600 | 2.16x | 1,345 | 663 |
| 32 KiB | 1,410 | 617 | 793 | 2.29x | 1,655 | 802 |
| 64 KiB | 2,038 | 851 | 1,188 | 2.40x | 2,432 | 1,123 |
| 128 KiB | 3,244 | 1,212 | 2,031 | 2.68x | 3,753 | 1,671 |
| 256 KiB | 5,237 | 1,997 | 3,240 | 2.62x | 5,964 | 2,558 |

- **모든 크기에서 TCP/IP의 RTT가 DMA의 2.2–2.8배다.** p99는 2.0–2.4배다.
- **16 KiB까지는 차이가 호출마다 540–630 µs로 거의 일정하다.** 이 구간에서 TCP/IP의 p50은 926–1,116 µs, DMA는 350–515 µs다.
- **32 KiB부터는 차이가 크기를 따라 커진다.** 256 KiB에서 3,240 µs다. 32 KiB → 64 KiB → 128 KiB → 256 KiB에서 크기가 2배가 될 때 RTT는 TCP/IP가 1.45–1.61배, DMA가 1.38–1.65배 늘어, 배율은 2.3–2.7배로 비슷하게 남고 µs 차이가 커진다.
- 두 구성 모두 실패한 호출은 0이다. 점마다 호출 1,519–22,451개를 쟀다.

같은 점에서 잰 값(참고, `rtt_points.csv`):

| 크기 | host CPU / 호출 (core·µs), TCP/IP | DMA | TCP/IP의 DPU SF packet / 호출 | TCP/IP DPU CPU 1의 kernel 몫 |
|---|---|---|---|---|
| 64 B | 423 | 281 | 10.3 | 0.46 |
| 4 KiB | 485 | 371 | 20.9 | 0.49 |
| 64 KiB | 1,536 | 961 | 209 | 0.56 |
| 256 KiB | 5,196 | 3,659 | 770 | 0.60 |

- host CPU / 호출은 jet2의 busy core(로그인 세션 뺌)를 초당 호출 수로 나눈 값이다. 호출을 하나씩 보내므로 초당 호출 수는 1 / RTT이고 구성마다 다르다.
- DMA 구성의 DPU worker는 busy-poll이라 CPU 1이 부하와 관계없이 1.00 busy다. 그래서 DPU CPU는 두 구성을 비교하지 않는다.

## 3. 측정 조건

| | |
|---|---|
| 코드 | DPUMesh `test/strawman-rtt` 7aab9aa = main 08c7061 + proxy 포인터. proxy `test/strawman-rtt` 16049ed5 = main의 proxy c18f3f12 + startup DOCA probe가 설정된 장치를 여는 commit(220bc9f7과 같음) + TCP 입구. 둘 다 local branch다 |
| TCP 입구 | `DMESH_TCP_LISTEN`. 11-17 strawman의 TCP 입구(`feature/strawman`의 patch)를 main에 옮겼다. main의 DMA client flow와 같은 경로로 연결을 처리한다: 고른 endpoint의 inbound 정책을 요청마다, opaque 연결의 연결 단위 인가, 원래 목적지 scope, flow 통계. 켜면 DOCA 장치를 열지 않는다. DMA 경로의 코드는 바꾸지 않았다 |
| DPU proxy binary | `linkerd2-proxy.tcprtt-fat` md5 b6c8823b43bb, DPU에서 build. `--profile perf` = fat LTO, codegen-units 1, `RUSTFLAGS="--cfg tokio_unstable -C target-cpu=native"`(12-08 microbench와 같은 설정) |
| host | host library 09478c871fb1, rpc-size(grpc-go unary echo) 0b7a0148de6d, 둘 다 같은 tree에서 build(Go 1.26.9) |
| 배치 | jet2에 server pod 1개(Service ClusterIP 10.99.7.1:9000)와 client pod 1개, namespace `jukebox-rpc`(공유 클러스터, CNI Cilium). pod는 CPU 고정 없음 |
| 부하 | 크기마다 새 client process, rpc-size의 latency phase(연결 1개, 동시 호출 1개), warm-up 3 s + 측정 8 s(11-18 rpc-size와 같음) |
| control plane | 두 구성 모두 DPU 위 mock(`MOCK_POLICY_ECHO_TARGET=1`, 12-08 microbench와 같은 binary): 요청은 원래 목적지로 forward되고 Service balancer와 목적지 inbound 역할이 없다 |
| DPU 설정 | worker 1개를 CPU 1, main runtime과 mock을 CPU 0. 경로의 인터럽트도 CPU 1(TCP/IP: SF, DMA: DOCA 장치). `set_emu_param` 정지. HTTP/2 reset 한도 100,000 |
| DMA만 | `DMESH_BUSY_POLL=1`, `DMESH_DPA_MUX=64`. proxy는 DPU 기본 namespace. pod는 host PF1(`0b:00.1`)을 쓴다. 12-08 microbench(`../../no-dpa/intra`)와 같다 |
| TCP/IP만 | proxy와 mock은 DPU의 namespace `strawman`(PF1의 SF `enp3s0f1s0`, 10.201.0.2). DPU는 SF로 들어온 연결(목적지 10.99.0.0/16)을 TCP 입구 `:4140`으로 redirect한다. RFS on(32,768, microbench의 TCP 구성과 같음). jet2의 PF1 경로(host-net.sh)는 열지 않았다: pod는 VF로만 DPU에 닿는다 |
| 노드 | jet2 SMT off, core 2.3 GHz 고정, turbo off, uncore 2.2/2.5/2.5 GHz 고정, C6·C6P off, THP madvise, irqbalance off, kernel 6.8.0-149. 측정 전부터 이 상태였고 측정 뒤에도 그대로 두었다 |

### 3.1 12-08 microbench의 DMA 구성과 다른 점

- **TCP/IP에서 Service 주소를 server pod로 바꾸는 규칙:** mock control plane은 요청을 원래 목적지(Service 주소 10.99.7.1:9000)로 보낸다. DMA에서는 server가 이 주소로 DMA backend를 등록하므로 그대로 닿는다. TCP/IP에서는 DPU namespace의 nat OUTPUT 규칙 하나가 이 주소를 server pod의 IP로 바꾸고(kube-proxy가 하는 일), proxy의 연결이 server pod의 VF로 간다. 규칙은 연결마다 한 번 맞고(14개: 첫 확인 호출 1 + 크기 13), 그 뒤 packet은 conntrack이 바꾼다. 같은 namespace의 redirect 규칙 때문에 conntrack은 이 규칙이 없어도 돈다.
- **DMA proxy의 thread 배치:** 이름이 `dmesh-shard-0`인 thread 세 개 가운데 둘은 CPU 1, 하나는 CPU 0에 있었다(12-08: 셋 다 CPU 1). 첫 점이 돌던 23:43에 읽었을 때 CPU 0의 thread는 CPU를 0.0% 썼고, CPU 1의 worker가 97%였다. DPU CPU 0의 busy는 DMA의 모든 점에서 0.08이다(main runtime, mock 포함).
- **binary:** 12-08은 `test/nodpa-inter`(main + DPA 없는 전송 스위치, 꺼짐) build였고, 여기는 main + TCP 입구 build다. 둘 다 fat LTO, codegen-units 1이다.

### 3.2 측정 중에 본 것

- **TCP/IP 경로:** 두 pod 모두 자기 VF로 보냈다(VF로 나간 packet 366만, 들어온 packet 371만). client 연결 14개가 모두 DPU에서 TCP 입구로 redirect됐고, proxy → server 연결 14개가 모두 server pod의 VF로 갔다. jet2의 PF1에는 IPv4 주소가 없다(PF1 경로의 host-net.sh를 돌리지 않았다).
- **DPU CPU 12:** DMA의 128 KiB와 256 KiB 점(23:47:20–23:47:52)에서 DPU CPU 12가 1.00 busy였다(user 0.42, system 0.58 core). 우리 proxy(CPU 1)도 mock(CPU 0)도 아니고, 측정 뒤에는 없었다. 무엇이었는지는 확인하지 못했다. 그 두 점의 CPU 1은 다른 점과 같았다(1.00 busy, user 0.94).

## 4. 측정하지 않은 것

- no sidecar(pod끼리 TCP)의 RTT. 이번에는 재지 않았다(사용자 결정). 11-18 값은 `../../dpumesh` 2.3절에 있다(다른 build와 설정).
- DMA worker의 busy-poll off. DMA는 busy-poll on만 쟀다(사용자 결정). TCP 입구의 worker는 epoll로 잠들었다 깨어난다(호출당 0.25–2.7번).
- 반복. 점마다 한 번 쟀다.
- RTT의 구간별 분해(host, VF/DMA, DPU kernel, proxy).
- 256 KiB보다 큰 메시지.

## 5. 파일

- 원본: `mesh-bench/results/tcprtt-20261208-noc6/` (`chain.log`, `run.log`, 구성마다 `meta.json`, 점마다 `summary.json`과 `client.txt`, DPU sample, proxy log, `redirect.json`)
- harness 사본: `../scripts/` (`chain-rtt.sh`, `run_rpc1_rtt.py`, DPU의 TCP/IP 경로 스크립트, build와 push 스크립트, `rtt_export.py`)
