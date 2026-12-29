# DPA 없는 DPUMesh, 두 노드: DPU마다 core 하나, busy-poll

2026-12-08, client pod는 jet1, server pod는 jet2, 두 BlueField-3. 그림은 `../fig/`, 값은 `../raw/`. 한 노드 측정(`../../intra`)과 같은 앱, 같은 binary, 같은 DPU 설정이고, 다른 것은 두 pod가 다른 노드에 있다는 것뿐이다.

## 1. 무엇을 보이려는가

노드 사이 요청은 세 번 전송된다: client 노드의 host → DPU DMA, DPU → DPU RDMA, server 노드의 DPU → host DMA(응답은 반대로). DPUMesh는 셋 다 DPU proxy의 DPA thread가 낸다. 이 측정은 DPA 없이 전송하는 설계와 비교한다.

| 구성 | host → DPU | DPU → DPU (RDMA) | DPU → host |
|---|---|---|---|
| **DPUMesh (DPA)** | DPA thread | DPA thread | DPA thread |
| **Host-driven forward** (논문: Sender-driven) | host CPU | Arm core | Arm core |
| **Arm transfers** (논문: Arm-driven) | Arm core | Arm core | Arm core |
| **DPU-to-DPU by Arm** (논문: Arm-driven RDMA) | DPA thread | Arm core | DPA thread |

네 구성 모두 DPU마다 worker 하나가 Arm core 하나(CPU 1)에서 busy-poll로 돈다. RDMA를 Arm core가 낼 때는 그 worker가 RDMA 게시와 completion까지 처리한다.

## 2. 결과

### 2.1 지연과 SLO를 지키는 처리량 (`fig_nodpa_p50`)

부하는 500 calls/s와 2,000 calls/s 간격이고, 각 곡선은 마지막 유효 점까지다. 네 구성 모두 16,000까지 유효했고 18,000에서 무너졌다(요청의 40–47%만 끝남, 실패 96,724–108,049건).

| calls/s | DPUMesh (DPA) p50 / p99 | Host-driven forward | Arm transfers | DPU-to-DPU by Arm |
|---|---|---|---|---|
| 500 | 1.30 / 1.89 ms | 1.62 / 2.26 ms | 1.52 / 2.13 ms | 1.51 / 2.04 ms |
| 2,000 | 1.01 / 1.63 ms | 1.95 / 2.76 ms | 1.55 / 2.67 ms | 1.31 / 2.03 ms |
| 4,000 | 1.91 / 2.42 ms | 3.02 / 4.01 ms | 2.65 / 4.05 ms | 2.42 / 2.92 ms |
| 8,000 | 3.01 / 3.73 ms | 4.77 / 5.66 ms | 4.50 / 6.11 ms | 3.66 / 4.58 ms |
| 12,000 | 4.69 / 5.92 ms | 7.24 / 8.77 ms | 7.71 / 10.12 ms | 5.35 / 6.71 ms |
| 14,000 | 6.57 / 9.01 ms | 9.22 / 11.18 ms | 10.79 / 14.78 ms | 7.06 / 8.76 ms |
| 16,000 | 9.42 / 12.08 ms | 13.97 / 17.15 ms | 18.50 / 53.61 ms | 11.35 / 15.81 ms |

SLO를 지키는 가장 높은 부하(그림의 점 가운데 p50이 SLO 이하인 가장 높은 점):

| p50 SLO | DPUMesh (DPA) | Host-driven forward | Arm transfers | DPU-to-DPU by Arm |
|---|---|---|---|---|
| 3 ms | 6,000 | 2,000 (−67%) | 4,000 (−33%) | 6,000 (0%) |
| 4 ms | 10,000 | 6,000 (−40%) | 6,000 (−40%) | 8,000 (−20%) |
| 5 ms | 12,000 | 8,000 (−33%) | 8,000 (−33%) | 10,000 (−17%) |

4,000 calls/s 이상에서 p50은 DPUMesh (DPA)보다 Host-driven forward가 1.40–1.59배, Arm transfers가 1.39–1.96배, DPU-to-DPU by Arm이 1.07–1.26배 길다.

### 2.2 14,000 calls/s 반복 (DPUMesh (DPA)와 DPU-to-DPU by Arm)

sweep에서 14,000 calls/s의 p99만 DPU-to-DPU by Arm이 DPUMesh (DPA)보다 짧았다(8.76 대 9.01 ms). 이 점을 구성마다 세 번 더 쟀다(번갈아, run마다 proxy 다시 시작, 같은 설정).

| run | DPUMesh (DPA) p50 / p99 | DPU-to-DPU by Arm p50 / p99 |
|---|---|---|
| 1 (sweep) | 6.57 / 9.01 ms | 7.06 / 8.76 ms |
| 2 | 6.31 / 8.06 ms | 7.10 / 9.49 ms |
| 3 | 6.44 / 8.56 ms | 8.15 / 15.77 ms |
| 4 | 6.76 / 8.54 ms | 7.19 / 9.32 ms |

반복한 세 번은 모두 DPU-to-DPU by Arm의 p50과 p99가 더 길다(p50 1.06–1.27배, p99 1.09–1.85배). 네 번 가운데 DPUMesh (DPA)의 p99는 8.06–9.01 ms로 퍼졌다. 그림은 sweep(run 1)만 그린다.

### 2.3 pod CPU (`fig_nodpa_host`)

client pod와 server pod의 cgroup CPU 합이다. 네 구성이 16,000 calls/s에서 1.53–1.70 core로 비슷하고, Host-driven forward는 2,000–4,000 calls/s에서 0.14 core 많다.

host 전체(`/proc/stat`에서 로그인 세션을 뺀 값)는 그리지 않았다: 일부 점에서 jet1의 로그인 세션(`user.slice`)이 3.4–7.8 core를 써서(Host-driven forward 500–4,000, Arm transfers 500–4,000과 10,000–14,000, DPU-to-DPU by Arm 10,000–12,000 calls/s; DPUMesh (DPA) 16,000에서 2.85) 나머지 host CPU에도 번졌다. 측정 직후 jet1에서 가장 바쁜 process는 jukebox 로그인 세션의 snap, systemd, wireplumber였다. 값은 raw의 `host_jet1_cores`, `login_jet1_cores`에 남겼다.

## 3. 측정

| | |
|---|---|
| 앱 | DPUMesh rpc-size(grpc-go) unary echo, 요청·응답 64 B, DPUMesh Go adapter |
| 배치 | server pod 1개는 jet2(Service ClusterIP 10.99.7.1:9000), client pod 1개는 jet1, 연결 1개, namespace `jukebox-rpc`. pod는 CPU 고정 없음. pod마다 `dpumesh.io/channel` 1개, 등록은 host agent(dpumeshd) |
| 부하 | open loop, 점마다 5 s warm-up과 10 s 측정, 점마다 새 client process. 500, 그다음 2,000 간격으로 곡선이 끝날 때까지, 구성마다 한 번 |
| 멈춤 | 실패한 호출, 요청의 90% 미만 완료, p99 1 s 이상 가운데 하나 |
| DPU | 두 DPU 모두 worker 하나를 CPU 1, 나머지 thread는 CPU 0, DOCA 장치(03:00.1) 인터럽트는 CPU 1. `DMESH_BUSY_POLL=1`, `DMESH_DPA_MUX=64`. DPU 사이는 node-H2 lane 하나(PF0 SF, RDMA WRITE_WITH_IMM, inline IPsec), signed topology(controller는 rapids4) |
| control plane | 각 DPU 위 mock(`MOCK_POLICY_ECHO_TARGET=1`): flow를 원래 목적지로 forward한다. node-H2는 topology의 pod endpoint만 받으므로 client는 server pod 주소로 호출한다(실제 Linkerd에서는 Service를 부르고 Linkerd가 endpoint를 고른다) |
| binary | DPU proxy `linkerd2-proxy.nodpainter-fat` md5 19f8caaf7656(fat LTO, codegen-units 1, 두 DPU 같음), tree `test/nodpa-inter` 8af5c2c, rpc-size f032c9cc10cb |
| 노드 | jet1, jet2 SMT off, core 2.3 GHz 고정, turbo off, uncore 고정, C6·C6P off |

구성마다 DPU proxy 환경만 다르다: DPUMesh (DPA) `DMESH_BUSY_POLL=1`, Host-driven forward `DMESH_HOST_FWD=1 DMESH_ARM_DMA=rev`(pod `DPUMESH_HOST_FWD=1`), Arm transfers `DMESH_ARM_DMA=both`, DPU-to-DPU by Arm `DMESH_ARM_RDMA=1`. 앞의 둘도 RDMA는 Arm core가 낸다.

하네스: `../scripts/harness/`(chain과 runner, controller, dpumeshd, host 경로, 돌린 그대로), `../scripts/dpu/`(DPU proxy 시작, jet1 SF 경로), `../scripts/nodpa_inter.py`(raw와 그림). 열쇠와 인증서는 넣지 않았다.

## 4. 측정하지 않은 것

- 반복: 14,000 calls/s의 DPUMesh (DPA)와 DPU-to-DPU by Arm(각 네 번)말고는 구성마다 한 번씩 쟀다.
- 16,000과 18,000 사이: 2,000 간격이라 최대 처리량은 16,000–18,000 사이라는 것만 안다.
- 실제 Linkerd control plane: 이 세트는 mock이다.
- jet1 로그인 세션 부하가 있던 점의 지연에 그 부하가 준 영향.
