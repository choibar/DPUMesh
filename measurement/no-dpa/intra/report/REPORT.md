# DPA 없는 DPUMesh, 한 노드: DPU core 하나, busy-poll

2026-12-08, jet2와 그 BlueField-3. 그림은 `../fig/fig_nodpa_p50`, 값은 `../raw`.

## 1. 무엇을 보이려는가

DPUMesh에서 host와 DPU 사이의 DMA는 두 방향 모두 DPU proxy의 DPA thread가 낸다. 이 측정은 DPA 없이 전송하는 두 설계와 DPUMesh를 비교한다. 전송 말고는 모두 같다.

| 구성 | host → DPU | DPU → host |
|---|---|---|
| **DPUMesh (DPA)** | DPA thread | DPA thread |
| **Host-driven forward** (논문: Sender-driven) | host CPU | Arm core |
| **Arm transfers** (논문: Arm-driven) | Arm core | Arm core |

세 구성 모두 DPU worker 하나가 Arm core 하나(CPU 1)에서 busy-poll로 돈다.

## 2. 결과

### 2.1 지연과 SLO를 지키는 처리량 (`fig_nodpa_p50`)

같은 부하에서 p50은 DPUMesh (DPA)가 가장 짧다. 그림은 500 calls/s와 2,000 calls/s 간격의 점이다.

| calls/s | DPUMesh (DPA) p50 | Host-driven forward p50 | Arm transfers p50 |
|---|---|---|---|
| 4,000 | 0.67 ms | 1.33 ms | 0.96 ms |
| 10,000 | 1.48 ms | 2.75 ms | 1.73 ms |
| 16,000 | 2.62 ms | 4.98 ms | 3.21 ms |
| 20,000 | 4.27 ms | 7.90 ms | 6.33 ms |
| 22,000 | 5.58 ms | 11.07 ms | 9.38 ms |

SLO를 지키는 가장 높은 부하다. 측정한 유효 점(sweep 1,000 간격과 한계 근처 250 간격) 가운데 지연이 SLO 이하인 가장 높은 점이다.

| SLO | DPUMesh (DPA) | Host-driven forward | Arm transfers |
|---|---|---|---|
| p99 ≤ 3 ms | 14,000 | 6,000 (−57%) | 10,000 (−29%) |
| p99 ≤ 5 ms | 18,000 | 13,000 (−28%) | 15,000 (−17%) |
| p99 ≤ 10 ms | 22,000 | 19,000 (−14%) | 20,000 (−9%) |
| p50 ≤ 2 ms | 13,000 | 5,000 (−62%) | 11,000 (−15%) |
| p50 ≤ 5 ms | 20,000 | 16,000 (−20%) | 18,000 (−10%) |

### 2.2 최대 처리량 (참고)

유효한 가장 높은 부하는 세 구성이 21,500–23,000 calls/s로 비슷하다. 각 점을 한 번씩만 쟀고, 한계 근처에서 같은 부하가 통과하기도 하고 무너지기도 했다(DPUMesh (DPA): 22,000 통과, 21,500 무너짐; Host-driven forward: 22,000 통과, 22,250 무너짐; Arm transfers: 23,000 통과, 22,750 무너짐). busy-poll이라 세 구성 모두 worker core는 부하와 관계없이 1.00이다.

### 2.3 host CPU (`fig_nodpa_host`)

Host-driven forward는 host CPU가 host → DPU DMA를 낸다. host 전체(로그인 세션 뺌)는 DPUMesh (DPA)와 거의 같다.

| calls/s | DPUMesh (DPA) | Host-driven forward | Arm transfers |
|---|---|---|---|
| 2,000 | 0.57 core | 0.64 core | 0.58 core |
| 10,000 | 1.40 core | 1.46 core | 1.36 core |
| 16,000 | 1.85 core | 1.97 core | 1.92 core |
| 20,000 | 2.40 core | 2.50 core | 2.37 core |
| 22,000 | 2.60 core | 2.76 core | 2.66 core |

8,000–22,000 calls/s(2,000 간격)에서 Host-driven forward가 0.06–0.18 core 많다(그 사이 21,000 calls/s에서는 0.03 적다). 2,000–6,000 calls/s에서는 많을 때도 적을 때도 있다(−0.15 … +0.07 core). client pod와 server pod 각각은 0.00–0.12 core 많다.

## 3. 측정

| | |
|---|---|
| 앱 | DPUMesh rpc-size(grpc-go) unary echo, 요청·응답 64 B, DPUMesh Go adapter |
| 배치 | jet2에 server pod 1개(Service ClusterIP 10.99.7.1:9000)와 client pod 1개, 연결 1개, namespace `jukebox-rpc`. pod는 CPU 고정 없음 |
| 부하 | open loop, 점마다 5 s warm-up과 10 s 측정, 점마다 새 client process. 500, 그다음 1,000 간격으로 곡선이 끝날 때까지, 이어서 마지막 유효 점 L의 L−750…L+750을 250 간격 |
| 멈춤 | 실패한 호출, 요청의 90% 미만 완료, p99 1 s 이상 가운데 하나 |
| DPU | worker 하나를 CPU 1, 나머지 thread는 CPU 0, DOCA 장치(03:00.1) 인터럽트는 CPU 1. 세 구성 모두 `DMESH_BUSY_POLL=1`, `DMESH_DPA_MUX=64`. `set_emu_param` 정지 |
| control plane | DPU 위 mock(`MOCK_POLICY_ECHO_TARGET=1`): 요청은 Service 주소로 바로 forward되고 Service balancer와 목적지 inbound 역할이 없다. proxy는 DPU 기본 namespace. server pod는 `DPUMESH_SERVICE=10.99.7.1:9000` |
| binary | DPU proxy `linkerd2-proxy.nodpainter-fat` md5 19f8caaf7656(fat LTO, codegen-units 1), tree `test/nodpa-inter` 8af5c2c, host library 5c1e642a6a38, rpc-size f032c9cc10cb |
| 노드 | jet2 SMT off, core 2.3 GHz 고정, turbo off, uncore 2.2/2.5/2.5 GHz 고정, C6·C6P off, THP madvise, irqbalance off |
| host CPU | jet2 `/proc/stat` busy core에서 로그인 세션(`user.slice`)을 뺀 값 |

구성마다 DPU proxy 환경만 다르다: DPUMesh (DPA) `DMESH_BUSY_POLL=1`, Host-driven forward `DMESH_BUSY_POLL=1 DMESH_HOST_FWD=1 DMESH_ARM_DMA=rev`(pod `DPUMESH_HOST_FWD=1`), Arm transfers `DMESH_BUSY_POLL=1 DMESH_ARM_DMA=both`.

하네스: `../scripts/harness/`(chain과 runner, 돌린 그대로), `../scripts/dpu/`(DPU proxy 시작), `../scripts/nodpa_intra.py`(raw와 그림).

## 4. 측정하지 않은 것

- 반복: 구성마다 한 번씩 쟀다. 한계 근처의 흔들림(250–500 calls/s)을 구분하지 못한다.
- 실제 Linkerd control plane: 이 세트는 mock이다. 같은 binary로 실제 Linkerd(Service balancer, 목적지 inbound 역할)에서는 DPUMesh (DPA)가 12,000 calls/s에서 p50 3.07 ms였고 20,000 calls/s를 넘지 못했다.
- busy-poll을 끈 경우: 이 폴더에는 넣지 않았다(사용자 12-08).
