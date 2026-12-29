# Microbench: DPU core 하나, Go gRPC, 여섯 구성

## 1. 무엇을 보이려는가

OB와 DSB는 앱이 무거워서, DPU core를 넉넉히 주면 host가 먼저 찬다. 여기서는 앱을 가볍게(gRPC echo 하나) 하고 DPU core를 하나만 줘서 **DPU core가 먼저 차는** 조건을 만들었다. 이 조건에서 각 구성이 core 하나로 얼마나 처리하는지 쟀다. 구성과 binary는 `measurement/strawman-cores`와 같다.

| 구성 | DPU proxy | host–DPU | 호출 하나의 proxy 처리 |
|---|---|---|---|
| Linkerd as is per-node | Linkerd v2.366.0(= edge-26.8.4)를 소스에서 release 설정으로 빌드, 노드에 하나 | pod마다 전용 VF, TCP/IP | 한 번 (outbound만) |
| Linkerd as is per-pod | 같은 proxy를 pod마다 하나씩 | pod마다 전용 VF, TCP/IP | 두 번 (client pod의 proxy → DPU 안의 TCP 연결 → server pod의 proxy), 두 proxy 사이 mTLS |
| Linkerd as is over DMA per-node | 같은 소스에 DPUMesh의 DMA transport를 붙인 binary, 노드에 하나 | DMA | per-node와 같음 |
| Linkerd as is over DMA per-pod | 같은 binary를 pod마다 하나씩 | DMA (pod의 host library ↔ 자기 pod의 proxy) | per-pod와 같음 (proxy 사이는 DPU 안의 TCP 연결과 mTLS) |
| Optimized proxy | DPUMesh의 노드 proxy (worker 고정, 인가를 같은 pass에서) + TCP 입구 | pod마다 전용 VF, TCP/IP | 한 번 + 목적지 inbound 정책 |
| Optimized transport (DPUMesh) | 같은 노드 proxy | DMA | Optimized proxy와 같음 |

## 2. 측정

| | |
|---|---|
| 앱 | DPUMesh의 rpc-size (grpc-go). unary gRPC echo, 요청·응답 64 B |
| 배치 | server pod 1개, Service 1개, client pod 1개, 연결 4개 |
| 부하 | **open loop**: 초당 R개를 일정한 간격으로 보낸다. R = 500부터 500 간격, 점마다 5 s warm-up + 10 s 측정, 점마다 새 client process |
| DPU | 각 구성의 proxy와 그 경로의 인터럽트를 **DPU CPU 1 하나**에 두었다. per-pod는 proxy 두 개가 모두 CPU 1에서 돈다. Optimized proxy·transport의 main runtime·dispatcher는 CPU 0이다 |
| host–DPU (TCP 구성) | client pod와 server pod가 각자 BlueField PF1의 SR-IOV VF를 받아 DPU에 닿는다. jet2의 kernel 전달 경로(veth, bridge, netfilter, PF1)는 지나지 않는다 |
| 앱의 연결 (DMA 구성) | DPUMesh Go adapter. TCP 구성은 같은 binary를 adapter를 끄고 쓴다 |
| 정책 | 없음 |
| 측정일 | Linkerd as is 네 구성 11-25, Optimized proxy 11-22, Optimized transport 11-23, no sidecar 11-20. 구성마다 배포 한 번 |

- **노드 설정:** SMT 끔, 2.3 GHz 고정, uncore 고정, C6·C6P 끔.
- **DPU 설정과 binary:** `set_emu_param` 정지, HTTP/2 reset 한도. binary는 `measurement/strawman-cores`와 같다. jet2 kernel은 6.8.0-149다.
- 전체 조건은 `../raw/conditions.csv`에 있다.
- **host CPU:** 측정 대상 서버 jet2의 `/proc/stat` busy core에서 로그인 세션(`user.slice`)을 뺀 값이다.
- **DPU CPU:** DPU의 `/proc/stat` busy다. 이 측정에서는 proxy를 둔 CPU 1의 busy 비율(그 core 중 쓴 몫, 0–1)이다. 어떻게 기록했는지는 5절에 있다.

## 3. 결과

### 3.1 최대 처리량 (`fig_rpc1vf_max`, `fig_rpc1vf_dma_asis_max`)

**최대 처리량**은 실패한 호출이 없고, 요청의 90% 이상을 끝내고, p99가 1 s 아래인 가장 높은 요청률이다. 실패는 응답이 오류인 호출이다.

| 구성 | 최대 (calls/s) | 처음 실패한 부하 | 최대에서 p50 / p99 (ms) |
|---|---|---|---|
| Linkerd as is per-node | 7,500 | 8,000 (호출 55,742개 실패) | 93.3 / 110.7 |
| Linkerd as is per-pod | 4,500 | 5,000 (p99 1 s 이상, 요청의 88%) | 115.1 / 137.3 |
| Linkerd as is over DMA per-node | 9,500 | 10,000 (호출 33,741개 실패) | 43.3 / 50.2 |
| Linkerd as is over DMA per-pod | 5,500 | 6,000 (p99 1 s 이상, 요청의 89%) | 93.1 / 118.0 |
| Optimized proxy | 10,000 | 10,500 (호출 18,237개 실패) | 62.7 / 78.9 |
| Optimized transport | **14,000** | 14,500 (호출 67,979개 실패) | 32.8 / 44.0 |

- **한계는 DPU core다.** 여섯 구성 모두 최대 처리량에서 CPU 1이 0.95–0.96 busy였고, host는 1.9 core 아래였다.
- no sidecar는 32,000 calls/s에서 p99 0.79 ms, host 6.8 core였다.
- **세 설계 (`fig_rpc1vf_max`):**
  - Optimized proxy는 Linkerd as is per-node의 1.33배다.
  - Optimized transport는 Optimized proxy의 1.40배다.
  - per-pod는 per-node보다 40% 낮다.
- **transport만 DMA로 (`fig_rpc1vf_dma_asis_max`):** Linkerd as is에서 host–DPU만 DMA로 바꾸면 per-node는 1.27배, per-pod는 1.22배다.

### 3.2 같은 부하의 지연 (`fig_rpc1vf_load` (a))

p50 / p99 (ms):

| calls/s | Linkerd as is per-node | Linkerd as is per-pod | Optimized proxy | Optimized transport |
|---|---|---|---|---|
| 1,000 | 1.6 / 2.5 | 6.5 / 10.3 | 1.7 / 2.5 | **0.9 / 2.0** |
| 2,000 | 4.5 / 5.9 | 10.0 / 15.8 | 4.8 / 6.7 | **1.5 / 2.0** |
| 4,000 | 7.7 / 10.6 | 68.9 / 84.3 | 10.5 / 14.8 | **2.7 / 4.0** |

Linkerd as is over DMA(`fig_rpc1vf_dma_asis_load` (a), 같은 세 부하):
- per-node: 0.9 / 2.2, 1.9 / 3.0, 3.4 / 4.9 ms
- per-pod: 5.6 / 9.0, 8.1 / 13.1, 25.8 / 37.8 ms

### 3.3 DPU core의 쓰임 (`*_load` (b) busy, (c) kernel, (d) host)

- **busy는 일찍 찬다.** CPU 1은 대부분의 구성에서 500–1,500 calls/s부터 0.92–0.98 busy다. 그 뒤로도 처리량은 최대까지 몇 배 더 오른다(4.1절).
- **kernel 몫**(system + irq + softirq, core의 비율, 1,000 calls/s 이상):

| 구성 | kernel 몫 |
|---|---|
| Linkerd as is per-node | 0.20–0.43 |
| Linkerd as is per-pod | 0.20–0.38 |
| Optimized proxy | 0.24–0.43 |
| Linkerd as is over DMA per-pod | 0.05–0.26 |
| Linkerd as is over DMA per-node | 0.01–0.07 |
| Optimized transport | 0.01–0.07 |

  Linkerd as is over DMA per-pod에 남은 kernel 몫은 proxy 사이의 TCP 연결이다.

### 3.4 확인

- **TCP 구성:** 모든 배포에서 pod 2개가 모두 자기 VF로 보냈고, jet2 kernel 경로로 간 연결은 0개였다.
- **DMA 구성:**
  - pod의 연결이 모두 DMA flow로 열렸다(client flow 4개).
  - jet2의 TCP 경로로 간 연결은 0개였다.
  - proxy가 DPU 밖(control plane 제외)으로 낸 packet이나 연결도 0개였다.
- **인증서:** 모든 DPU proxy가 Linkerd identity에서 받았다.
- **per-pod 두 구성의 mTLS:** inbound 지표에 `tls="true"`와 client pod의 identity가 찍혔다. TLS가 아닌 연결(`no_identity`)도 함께 있었는데, 어디서 온 연결인지는 확인하지 않았다.

## 4. 해석

### 4.1 busy가 찬 뒤에도 처리량이 오른다

CPU 1이 0.92–0.98 busy인 채로 처리량이 몇 배 오른다. 그동안 호출 하나의 DPU CPU(busy ÷ 처리량)가 준다.

| calls/s | Optimized proxy: 호출당 DPU CPU (그중 kernel) | Optimized transport: 호출당 DPU CPU (그중 kernel) |
|---|---|---|
| 500 | 1,063 core-µs (466) | 807 core-µs (90) |
| 2,000 | 475 core-µs (215) | 466 core-µs (33) |
| 4,000 | 236 core-µs (97) | 236 core-µs (11) |
| 10,000 | 95 core-µs (24) | 96 core-µs (2) |
| 14,000 | – | 68 core-µs (1) |

- 2,000 calls/s 이상에서는 모든 구성의 호출당 값이 거의 같다. CPU 1이 이미 차 있어서 이 값은 약 0.95 ÷ 처리량이 되기 때문이다.
- 그래서 busy는 일의 양이 아니다. 이 측정의 비교는 최대 처리량과 지연으로 하고, busy는 "찼다"는 확인으로만 쓴다.
- 요청당 packet과 잠듦(proxy thread의 voluntary context switch 수)을 함께 본 비교는 `measurement/strawman-cores` 4.3절에 있다.

### 4.2 proxy 최적화 (Linkerd as is per-node → Optimized proxy): 1.33배

core 하나에서는 두 구성 모두 runtime thread가 하나다. 어느 몫에서 차이가 나는지는 이 측정에서 나누지 않았다.

### 4.3 transport 최적화 (Optimized proxy → Optimized transport): 1.40배, 같은 부하의 지연이 짧다

- TCP 구성은 core의 24–43%를 kernel에 쓴다. 이 측정에서는 NIC 인터럽트도 같은 core(CPU 1)에 두었다.
- DMA 구성은 그 몫이 1–7%다.
- 같은 부하의 p50: 1,000 calls/s 0.9 대 1.7 ms, 4,000 calls/s 2.7 대 10.5 ms.

### 4.4 per-pod (per-node → per-pod): −40%

per-pod는 호출마다 proxy를 두 번 지나고, 그 사이에 DPU 안의 TCP 연결과 mTLS가 더해진다. 어느 몫이 얼마인지는 이 측정에서 나누지 않았다. DPU core 4개의 OB·DSB에서 나눈 값은 `measurement/strawman-cores` 3절에 있다.

### 4.5 Linkerd as is의 transport만 DMA로: per-node 1.27배, per-pod 1.22배

- **per-node:** 최대 7,500 → 9,500, kernel 몫 0.20–0.43 → 0.01–0.07.
- **per-pod:** 최대 4,500 → 5,500, kernel 몫 0.20–0.38 → 0.05–0.26. proxy 사이 TCP 연결의 kernel 일은 남는다.
- **DPU core 4개의 OB·DSB와 다른 점:** OB·DSB에서는 per-pod가 DMA로 바꿔도 오르지 않았다(OB 500 → 500, DSB 1,500 → 1,500, `measurement/strawman-cores` 2.1절). 이 측정에서는 1.22배 올랐다. 두 측정의 차이(앱, 연결 수, core 수, pod 수)가 이것을 어떻게 만드는지는 재지 않았다.

## 5. 어떻게 쟀나

- **구성마다 새로 시작:** 새 namespace와 새 DPU proxy로 배포하고, 부하를 낮은 쪽부터 올렸다.
- **시작 확인:** 짧은 예열 run이 모두 성공한 뒤에 시작했다. DPU proxy가 control plane에서 인증서와 route를 받았는지, 연결이 VF 또는 DMA로 DPU에 닿았는지 읽어서 확인했다(3.4절).
- **DPU CPU:** DPU 안에서 CPU 0에 고정한 기록기로 0.5 s마다 `/proc/stat`을 남겼다. DPU 시각은 ssh 왕복으로 jet2 시각에 맞췄다. CPU 구간은 rpc-size가 낸 측정 구간의 시작·끝이다.

## 6. 주의할 점

- **busy는 일의 양이 아니다(4.1절).** busy-polling은 꺼져 있다(실행 중인 process에서 `DMESH_BUSY_POLL=0` 확인; DPU에는 cpufreq·cpuidle이 없고 `net.core.busy_poll`도 0).
- **정확히 1,000 calls/s에서는 DPU CPU 1의 `/proc/stat` 값을 쓸 수 없다.** 그래서 그림의 DPU CPU 칸((b), (c))과 `measurement/strawman-cores`의 workload 그림 (c)에서 이 부하의 점을 뺐다. 지연과 host CPU는 그대로 그린다.
  - **측정 방식:** DPU kernel은 CPU별 `/proc/stat` 시간을 1 ms 주기 tick의 표본으로 센다(`CONFIG_HZ=1000`, `nohz_full` 없음, `CONFIG_IRQ_TIME_ACCOUNTING` 꺼짐). proxy 프로세스의 CPU 시간은 scheduler가 실제 실행 시간으로 센다. 1,000 calls/s에서는 호출이 1 ms마다 하나씩 와서 호출 주기와 tick 주기가 같다.
  - **확인 측정(11-25, `../raw/tick_check.csv`):** Optimized transport 한 배포에서 1,000과 999 calls/s를 번갈아 쟀다(1,001도 한 번).
    - 1,000 calls/s 네 점의 CPU 1 busy는 0.48, 0.48, 0.61, 0.64로 점마다 달랐다. user + kernel 합도 busy와 맞지 않았다(예: 0.37 대 0.48).
    - 999·1,001 calls/s 네 점은 0.57–0.59였다.
    - proxy 프로세스 자신의 CPU는 여덟 점 모두 0.55–0.58 core였다. 999·1,001에서는 busy와 proxy CPU가 0.03 안에서 맞았다.
    - Linkerd as is over DMA per-node도 같은 모양이었다. 1,000에서 0.63과 0.49, 999에서 0.59(proxy CPU 0.58)였다.
  - **이 측정 전의 배포들:** 같은 점이 배포마다 다른 값(0.46, 0.53, 0.64, 0.53)으로 나온 것도 이것과 맞는다. 다른 요청률에서는 배포 사이 차이가 0.03 안이었다.
  - **재지 않은 것:** 1,000의 배수(2,000, 3,000, …)에서도 같은 일이 생기는지는 따로 재지 않았다.
  - **rpc-size client:** 1,000이 아닌 요청률(999 등)을 처음 쓴 이 측정에서 client가 두 번 panic했다(`sync: WaitGroup misuse`, rpc-size `main.go:231`, `:241`). 그래서 Linkerd as is over DMA는 세 점만 쟀다. proxy가 아니라 부하 생성기의 문제다.
- **binary:** 공식 release binary(11-20, `results/measurement-legacy-20261125/microbench`)로 잰 Linkerd as is per-node의 최대는 7,000 calls/s였다. 같은 버전을 소스에서 빌드한 이 측정은 7,500이다. per-pod는 둘 다 4,500이다. DPU core 4개의 OB·DSB에서는 두 binary의 최대가 같았다.
- **코드:** Optimized proxy·transport는 test/all-prs(+ TCP 입구) 빌드다. merge된 main(proxy 6f808e2b)이 아니다.
- **정책:** 없다. Linkerd as is per-node는 outbound만 처리한다(inbound pass가 없다).
- **teardown:** Linkerd as is over DMA는 마지막 점이 끝나고 proxy를 내릴 때 proxy마다 한 번 `DPA cleanup failed: DOCA_ERROR_IN_USE`를 남겼다. 측정 구간 밖이다.

## 7. 파일

| 위치 | 내용 |
|---|---|
| `../raw/rpc1vf_points.csv`, `rpc1vf_dpu_cpu.csv` | 잰 점 전부와 DPU CPU별 값(`../raw/README.md`) |
| `../raw/conditions.csv` | 조건 |
| `../raw/tick_check.csv` | 1,000 대 999·1,001 calls/s의 확인 측정(6절) |
| `../raw/fig_*.csv` | 그림마다 그린 값 그대로 |
| `../fig/` | 그림과 그림마다 말하는 것(`README.md`) |
| `../scripts/` | 하네스, chain, export·plot(`rpc1vf.py`) |
| 원본 (`mesh-bench/results/`) | `rpc1vf-tick-20261125-noc6`, `rpc1vf-tick-20261125-noc6-l1dretry`(6절의 확인 측정), `rpc1vf-asis-20261125-noc6`(Linkerd as is 네 구성), `rpc1vf-load-s2-20261122-noc6`(Optimized proxy), `rpc1vf-aligned-20261123-noc6`(Optimized transport), `rpc1vf-20261120-noc6`의 `n0`(no sidecar) |
