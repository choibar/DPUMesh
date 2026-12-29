# Strawman 측정: DPU core를 제한하고, pod마다 전용 VF로

## 1. 무엇을 쟀나

proxy를 DPU로 옮기는 구성 여섯 개를, **DPU core를 4개로 제한**한 상태에서 Online Boutique(OB)와 DeathStarBench hotelReservation(DSB)의 부하 곡선으로 쟀다. TCP를 쓰는 구성은 모두 **pod마다 전용 VF**로 DPU에 닿는다(jet2의 커널 전달 경로 없음). 목표는 모든 구성이 DPU core에서 막히는 조건에서 비교하는 것이다. Linkerd as is 두 구성은 host와 DPU 사이를 TCP로도, DPUMesh의 DMA로도 쟀다(DMA 쪽은 2026-11-23 측정).

| 구성 | DPU proxy | host → DPU | 호출 하나의 proxy 처리 |
|---|---|---|---|
| Linkerd as is per-node | Linkerd v2.366.0(= edge-26.8.4) 소스를 Linkerd release 설정으로 빌드한 binary(DMA 코드 없음), 노드에 하나, work-stealing runtime (CORES = DPU core 수) | pod마다 전용 VF, TCP/IP | 한 번 (outbound만, server pod로 평문) |
| Linkerd as is per-pod | 같은 binary를 pod마다 하나씩 (CORES=1, sidecar와 같음) | pod마다 전용 VF, TCP/IP | 두 번 (client pod의 proxy outbound → DPU 안의 TCP hop → server pod의 proxy inbound), proxy 사이 mTLS |
| Linkerd as is over DMA per-node | 같은 소스에 DPUMesh의 DMA transport만 붙인 binary, 노드에 하나, Linkerd의 work-stealing runtime (CORES=4) | DMA (DPUMesh와 같은 host library, DMA worker 4개, DPA mux) | per-node와 같음 (outbound만, server pod에는 DMA로) |
| Linkerd as is over DMA per-pod | 같은 binary를 pod마다 하나씩 (CORES=1, DMA worker 1개) | DMA (pod의 host library ↔ 자기 pod의 proxy) | per-pod와 같음 (proxy 사이는 DPU 안의 TCP hop과 mTLS, server pod의 proxy는 자기 앱에 DMA로) |
| Optimized proxy | DPUMesh의 노드 proxy (worker를 DPU core마다 하나씩 고정, 인가를 같은 pass에서) + TCP 입구 | pod마다 전용 VF, TCP/IP | 한 번 + 목적지 inbound 정책 |
| Optimized transport (DPUMesh) | 같은 노드 proxy | DMA | Optimized proxy와 같음 |

여섯 구성 모두 DPU core 4개 전부에서 요청을 처리한다. Linkerd as is는 TCP든 DMA든 runtime thread 4개(per-pod는 proxy마다 1개)이고, 두 최적화 구성은 worker 4개를 CPU 0–3에 하나씩 둔다.

- **host CPU:** 측정 대상 서버 jet2의 `/proc/stat` busy core에서 로그인 세션(user.slice)을 뺀 값이다.
- **DPU CPU:** DPU의 `/proc/stat` busy core다. 이 보고서에서는 mesh에 묶은 CPU 0–3의 합이다(5절; 4.3의 microbench만 CPU 1).

## 2. 결과

### 2.1 최대 처리량

**최대 처리량**은 요청의 drop과 실패가 없고 p99가 1 s 아래인 가장 높은 부하다(req/s). drop은 부하 생성기가 정해진 때 보내지 못한 요청(OB k6의 dropped iterations), 실패는 응답이 오류인 요청이다. 그림: 세 설계는 `../fig/dpu4/fig_steps_ob`, `fig_steps_dsb`, Linkerd as is의 TCP와 DMA는 `../fig/dpu4/fig_dma_asis_ob`, `fig_dma_asis_dsb`(칸마다 무엇을 보이는지는 `../fig/README.md`).

**DPU core 4개 (CPU 0–3)**

| | OB | DSB | 그때 host (OB / DSB, core) |
|---|---|---|---|
| Linkerd as is per-node | 750 | 2,500 | 5.0 / 4.7 |
| Linkerd as is per-pod | 500 † | 1,500 | 3.4–3.5 † / 3.3 |
| Linkerd as is over DMA per-node | 1,250 | 4,000 | 6.1 / 5.9 |
| Linkerd as is over DMA per-pod | 500 † | 1,500 | 3.2–3.4 † / 3.2 |
| Optimized proxy | 1,000 | 5,000 | 7.3 / 8.2 |
| Optimized transport | 3,250 | 10,500 | 11.9 / 10.5 |

† OB per-pod는 구성마다 배포 세 번의 값이다. 최대는 TCP 500, 500, 500, DMA 250, 500, 500 req/s이고(아래 글), host는 세 배포의 500 req/s 값의 범위다.

- **모든 구성이 DPU에서 막혔다.** 최대 처리량에서 DPU CPU 0–3이 3.9–4.0 core로 모두 찼고, host는 16 core에 못 미친다.
- **Optimized transport는** per-node의 OB 4.3배, DSB 4.2배이고, Optimized proxy의 OB 3.3배, DSB 2.1배다.
- **Optimized proxy는** per-node의 OB 1.3배, DSB 2.0배다.
- **per-pod는** per-node보다 OB 33%, DSB 40% 낮다. per-pod는 호출마다 proxy를 두 번 지나고(사이에 TCP hop) mTLS를 한다. 늘어난 DPU CPU의 항목은 3절에 있다.
- **Linkerd as is를 DMA로 바꾸면 per-node는 오르고 per-pod는 오르지 않는다.** per-node는 OB 750 → 1,250(1.7배), DSB 2,500 → 4,000(1.6배)이다. per-pod는 OB 500 → 500, DSB 1,500 → 1,500이다. 항목별 차이는 3.1절, 그 까닭은 3.2절에 있다.
- **OB per-pod는 구성마다 세 번 배포해 쟀다.** TCP는 세 번 모두 500 req/s, DMA는 250, 500, 500 req/s였다.
  - 250인 배포는 첫 배포(TCP 11-22, DMA 11-23; `run` repeat1)다. 500 req/s에서 drop 6개, p99 677 ms였다. 그 점의 CPU 창에 다른 부하는 없었다(로그인 세션 0.02 core, DPU의 다른 CPU 0.27 core로 다른 배포와 같은 수준).
  - 같은 구성의 perf 점 배포(3절)도 500 req/s에서 drop 0이었다.
  - 500 req/s에서는 네 배포 모두 DPU CPU 0–3이 3.997–4.000 core로 찼고, p99는 599–677 ms다.
  - **그림과 이 보고서의 OB per-pod 곡선 값은 두 번째 배포(11-25 rep2, `run` final)다.** TCP와 DMA를 같은 chain에서 번갈아 잰 첫 반복이다. 세 번째 배포는 `run` repeat3이다.
- Linkerd as is over DMA per-node의 최대는 Optimized proxy(TCP)보다 OB 1.25배, DSB 0.8배이고, Optimized transport의 OB 38%, DSB 38%다.
- 같은 부하의 DPU core 차이(2.2절, 10% 안팎)와 최대 처리량 차이(2–3배)가 왜 다른지는 4절에 측정으로 정리했다.

### 2.2 같은 부하에서 (DPU core 4개)

host core / DPU core (CPU 0–3) / p50 ms. "–"는 그 부하가 그 구성의 최대를 넘는다는 뜻이다.

| OB req/s | Linkerd as is per-node | Linkerd as is per-pod | Linkerd as is over DMA per-node | Linkerd as is over DMA per-pod | Optimized proxy | Optimized transport |
|---|---|---|---|---|---|---|
| 250 | 2.33 / 2.32 / 12.7 | 2.34 / 3.67 / 32.0 | 2.11 / 2.58 / 13.9 | 2.24 / 3.90 / 55.7 | 2.33 / 1.78 / 12.4 | 2.26 / 1.75 / 14.5 |
| 500 | 4.12 / 3.70 / 14.6 | 3.46 / 4.00 / 257 | 3.89 / 3.80 / 15.9 | 3.22 / 4.00 / 331 | 4.28 / 3.15 / 17.6 | 4.00 / 2.86 / 16.5 |
| 750 | 4.98 / 3.96 / 192 | – | 5.59 / 3.99 / 22.5 | – | 6.13 / 3.76 / 43.1 | 5.98 / 3.49 / 19.1 |

| DSB req/s | Linkerd as is per-node | Linkerd as is per-pod | Linkerd as is over DMA per-node | Linkerd as is over DMA per-pod | Optimized proxy | Optimized transport |
|---|---|---|---|---|---|---|
| 500 | 1.72 / 1.53 / 5.1 | 1.59 / 2.73 / 10.9 | 1.49 / 1.58 / 5.2 | 1.46 / 3.06 / 13.7 | 1.68 / 1.33 / 4.9 | 1.57 / 1.17 / 5.2 |
| 1,000 | 2.89 / 2.83 / 6.5 | 2.59 / 3.96 / 37.0 | 2.74 / 2.79 / 5.3 | 2.49 / 3.95 / 36.5 | 2.98 / 2.43 / 6.4 | 2.91 / 1.86 / 5.8 |
| 2,000 | 4.49 / 3.94 / 40.3 | – | 5.08 / 3.86 / 7.3 | – | 5.51 / 3.69 / 14.9 | 5.54 / 3.24 / 6.7 |

**요청 하나씩 보낼 때 p50 / p99 (ms):**

| | Linkerd as is per-node | Linkerd as is per-pod | Linkerd as is over DMA per-node | Linkerd as is over DMA per-pod | Optimized proxy | Optimized transport |
|---|---|---|---|---|---|---|
| OB | 11.6 / 18.6 | 19.7 / 30.6 | 13.3 / 21.3 | 24.1 / 37.7 | 11.0 / 17.7 | 13.3 / 21.5 |
| DSB | 4.5 / 6.7 | 8.1 / 14.8 | 4.9 / 8.1 | 9.6 / 18.4 | 4.5 / 7.7 | 5.0 / 8.9 |

- **DMA로 바꾼 Linkerd as is는 같은 부하에서 host CPU가 TCP보다 적다**(OB 250 req/s per-node 2.11 대 2.33, per-pod 2.24 대 2.34; OB 500 per-node 3.89 대 4.12).
- **DPU CPU는 낮은 부하에서 DMA 쪽이 같거나 많다**(OB 250 per-node 2.58 대 2.32, per-pod 3.90 대 3.67; DSB 500 per-pod 3.06 대 2.73). DSB 1,000 req/s per-node는 DMA가 1% 적다(2.79 대 2.83).
- **요청 하나의 지연은 DMA 쪽이 길다**: OB per-node +1.6 ms, per-pod +4.4 ms.

### 2.3 per-node와 per-pod

- 같은 부하에서 per-pod의 DPU CPU가 per-node의 1.58–1.78배다(OB 250 req/s 3.67 대 2.32, DSB 500 req/s 2.73 대 1.53). 호출마다 proxy를 두 번 지나고, 두 proxy 사이에 DPU 안의 TCP 연결(loopback)과 mTLS가 더해진다.
- per-pod는 pod 25개(OB) / 19개(DSB)의 proxy 프로세스가 CPU 0–3을 나눠 쓴다. 각 proxy는 worker 하나(CORES=1)라 한 pod의 proxy가 core 하나를 넘지 못한다.
- 요청 하나의 지연도 per-pod가 8 ms(OB), 3.6 ms(DSB) 더 길다.

### 2.4 worker를 CPU에 고정하는 두 최적화 구성

- 연결은 처음 놓인 worker에 끝까지 있다. 그래서 부하가 낮을 때는 worker마다 busy가 다르다(OB Optimized proxy 500 req/s: CPU 0–3이 0.87 / 0.72 / 0.88 / 0.66). 최대 처리량에서는 네 worker가 0.98–1.00이다.
- CPU 0의 worker는 main runtime(Optimized transport는 dispatcher도)과 인터럽트와 core를 나눈다.

### 2.5 DPU CPU가 어디에 드나 (`/proc/stat`, CPU 0–3)

OB 500 req/s, DPU core (user / system / softirq):

| Linkerd as is per-node | Linkerd as is per-pod | Linkerd as is over DMA per-node | Linkerd as is over DMA per-pod | Optimized proxy | Optimized transport |
|---|---|---|---|---|---|
| 2.12 / 0.85 / 0.63 | 2.52 / 0.87 / 0.61 | 3.23 / 0.41 / 0.00 | 2.90 / 0.84 / 0.26 | 1.70 / 0.70 / 0.71 | 2.47 / 0.28 / 0.00 |

- TCP 구성은 DPU CPU의 37–45%가 kernel(system + softirq: TCP/IP stack, NIC driver, syscall)이다. DMA는 10–11%(Optimized transport 10%, Linkerd as is over DMA per-node 11%)다.
- Linkerd as is over DMA per-pod는 27%가 kernel이다. proxy 사이의 TCP hop(DPU 안 loopback)이 남는다(3.1절: kernel 네트워킹 1,060 core-µs/요청).
- 같은 CPU를 하는 일별로 나눈 것은 3절에 있다.

## 3. DPU CPU는 어디에 쓰이나 (perf)

그림: `../fig/dpu4/fig_dpu_split`. 앱마다 부하 두 개에서 쟀다(OB 250, 500 req/s, DSB 500, 1,000 req/s). 막대는 DPU CPU 0–3(mesh가 쓰는 4 core)의 busy core를 하는 일별로 나눈 것이다.

**DSB 1,000 req/s, DPU core (CPU 0–3):**

| | Linkerd as is per-node | Linkerd as is per-pod | Linkerd as is over DMA per-node | Linkerd as is over DMA per-pod | Optimized proxy | Optimized transport |
|---|---|---|---|---|---|---|
| 합계 | 2.79 | 3.89 | 2.45 | 3.91 | 2.29 | 1.89 |
| core-µs/요청 | 2,815 | 3,916 | 2,460 | 3,942 | 2,306 | 1,898 |
| kernel: 네트워킹 | 0.70 | 0.88 | 0.00 | 0.50 | 0.68 | 0.00 |
| kernel: scheduling, syscall, 메모리, 기타 | 0.46 | 0.58 | 0.38 | 0.61 | 0.35 | 0.25 |
| L7 protocol parsing | 0.48 | 0.74 | 0.44 | 0.74 | 0.48 | 0.45 |
| policy enforcement | 0.07 | 0.08 | 0.07 | 0.08 | 0.08 | 0.08 |
| telemetry | 0.05 | 0.10 | 0.04 | 0.10 | 0.07 | 0.07 |
| mTLS | 0 | 0.11 | 0 | 0.12 | 0 | 0 |
| DMA transport | 0 | 0 | 0.32 | 0.23 | 0 | 0.32 |
| proxy runtime | 0.88 | 1.21 | 1.05 | 1.34 | 0.57 | 0.66 |
| 나누지 못함 (symbol 없음) | 0.11 | 0.17 | 0.12 | 0.18 | 0.03 | 0.04 |
| CPU 0–3의 다른 프로세스 | 0.03 | 0.02 | 0.00 | 0.00 | 0.02 | 0.00 |

OB 500 req/s의 합계는 3.74 / 4.00 / 3.78 / 4.00 / 3.16 / 2.85 core이고, 나뉜 모양은 같다(`../raw/dpu4/dpu_perf_split.csv`). OB per-pod 500 req/s는 TCP·DMA 모두 4 core가 찬 점이다.

- **TCP 구성에서는 DPU CPU의 37–45%가 kernel이다.** 그중 네트워킹(TCP/IP, NIC driver, softirq)이 절반 이상이다.
- **Optimized transport는 kernel 네트워킹이 0이다.** 대신 DMA 일(DOCA 라이브러리와 DPUMesh의 C datapath)이 0.21–0.58 core 들고, kernel은 12–15%만 남는다. DSB 1,000 req/s에서 Optimized proxy보다 18% 적게 쓴다(1.89 대 2.29 core).
- **Optimized proxy는 per-node보다 18% 적게 쓴다(DSB 1,000 req/s, 2.29 대 2.79 core).** runtime이 0.88 → 0.57 core, kernel의 scheduling·syscall·메모리·기타가 0.46 → 0.35 core로 준다. (두 구성의 runtime 설정: Linkerd as is는 work-stealing runtime의 thread 4개를 CPU 0–3에 묶고, Optimized proxy는 worker를 CPU 하나에 하나씩 고정한다. 이 설정 차이가 몫마다 얼마를 만드는지는 따로 재지 않았다.) L7 파싱은 0.48로 같고, 정책은 0.07 → 0.08(목적지 inbound 인가 포함), telemetry는 0.05 → 0.07 core다.
- **per-pod는 per-node보다 1.10 core(39%) 더 쓴다(DSB 1,000 req/s).** 늘어난 몫은 runtime +0.33, L7 파싱 +0.26, kernel 네트워킹 +0.18, kernel 기타 +0.12, mTLS +0.11, telemetry +0.04, 정책 +0.01이다. 같은 부하 500 req/s에서는 1.73배다(2.67 대 1.54 core).
- **mTLS는 작다.** per-pod에서 0.07–0.11 core(DPU CPU의 약 3%)다.
- Linkerd as is를 DMA로 바꾼 두 구성은 3.1절에 따로 정리했다.

**어떻게 나눴나:**
- **기록:** DPU 전체 CPU의 perf를 jet2의 perf와 같은 구간에 기록했다(cpu-clock, 999 Hz, 4.5 s, leaf 함수만, call graph 없음).
- **core 수:** `/proc/stat`의 CPU 0–3 busy에 perf 샘플 비율을 곱했다.
  - DPU에는 hardware PMU가 없어 cpu-clock으로 샘플을 뜬다. 이 방식은 idle에서 깨어나는 순간과 perf 자신의 일도 잡는다.
  - 그래서 perf만으로 세면 CPU가 반쯤 놀 때 busy가 더 크게 나온다(OB per-node 250 req/s: perf 3.27, stat 2.28 core).
  - DPU core가 거의 찬 점(Linkerd as is per-pod OB 500, DSB 1,000 req/s)에서는 두 값이 1.0% 안에서 같다.
- **분류:** leaf 함수 이름으로 한다. kernel 함수는 네트워킹과 나머지로 나눈다. proxy 함수는 host 분해(`measurement/policy-split`)와 같은 Linkerd 규칙으로 나눈다. DOCA, mlx5, DPUMesh datapath 함수는 DMA transport다.
- **Linkerd as is의 함수 이름:** TCP와 DMA 두 binary 모두 같은 소스를 debuginfo와 함께 빌드해 symbol이 있다. TCP binary의 샘플은 모두 이름을 얻었다(perf 8점, 64,534개).
- **Linkerd as is over DMA의 DMA driver:** Linkerd의 release 설정(fat LTO)으로 빌드해서 DMA driver 루프(`dmesh_doca::driver::Driver::run`)가 main의 closure(`linkerd2_proxy::main::{{closure}}::{{closure}}`)에 inline되었다. 그 함수가 `dmesh_doca_ctrl_arm`/`_drain`, `dmesh_doca_data_drain_only`, `dmesh_doca_conn_update_dpu_rx_consumed_pos`, `Driver::advance`를 부르는 것을 objdump로 확인했고, 그래서 DMA transport로 분류한다(Optimized transport의 binary는 thin LTO라 driver가 `dmesh_doca::driver` 함수로 남아 원래 DMA transport로 분류된다).

### 3.1 Linkerd as is를 TCP에서 DMA로 바꾸면 무엇이 바뀌나

이 절은 측정한 값만 쓴다. 같은 부하의 perf 점(OB 250, 500 req/s, DSB 500, 1,000 req/s)을 요청당 core-µs(CPU 0–3)로 나란히 놓았다. TCP는 3절의 점(11-22), DMA는 11-23 측정이다. 두 쪽의 proxy는 같은 network namespace에서 돈다(5절). **잠듦**은 proxy thread가 할 일이 없어 잠든 횟수(voluntary context switch 수)다.

**OB, core-µs/요청**

| | per-node TCP 250 | per-node DMA 250 | per-pod TCP 250 | per-pod DMA 250 | per-node TCP 500 | per-node DMA 500 | per-pod TCP 500 | per-pod DMA 500 |
|---|---|---|---|---|---|---|---|---|
| p50 (ms) | 12.7 | 14.1 | 32.9 | 54.8 | 15.1 | 16.0 | 269 | 310 |
| DPU core (CPU 0–3) | 2.28 | 2.64 | 3.70 | 3.93 | 3.74 | 3.78 | 4.00 | 4.00 |
| kernel: 네트워킹 | 2,210 | 19 | 3,478 | 1,977 | 1,980 | 10 | 1,830 | 1,060 |
| kernel: scheduling, syscall, 메모리, 기타 | 1,884 | 2,167 | 2,538 | 2,917 | 1,063 | 970 | 1,130 | 1,242 |
| L7 parsing | 1,513 | 1,584 | 2,761 | 2,740 | 1,294 | 1,400 | 1,490 | 1,423 |
| policy | 224 | 209 | 323 | 319 | 197 | 187 | 169 | 163 |
| telemetry | 158 | 163 | 388 | 356 | 145 | 134 | 188 | 165 |
| mTLS | 0 | 0 | 405 | 433 | 0 | 0 | 225 | 215 |
| DMA transport | 0 | 1,689 | 0 | 1,217 | 0 | 1,235 | 0 | 436 |
| proxy runtime | 2,860 | 4,239 | 4,420 | 5,106 | 2,497 | 3,344 | 2,526 | 2,800 |
| 나누지 못함 | 299 | 381 | 412 | 586 | 265 | 322 | 373 | 461 |
| CPU 0–3의 다른 프로세스 | 63 | 17 | 70 | 21 | 70 | 11 | 50 | 11 |
| **합** | **9,212** | **10,467** | **14,795** | **15,672** | **7,511** | **7,613** | **7,981** | **7,975** |
| 요청당 proxy thread 잠듦 | 72.9 | 118.5 | 30.2 | 56.9 | 14.4 | 24.2 | 7.1 | 16.8 |

**DSB, 합계 core-µs/요청** (TCP → DMA): per-node 500 req/s 3,114 → 3,404, 1,000 req/s 2,815 → 2,460; per-pod 500 req/s 5,394 → 6,103, 1,000 req/s 3,916 → 3,942.

**측정으로 확인한 것**
- **DMA는 host↔DPU 구간의 kernel 네트워킹을 없앤다.** per-node는 거의 전부(OB 250 req/s 2,210 → 19 core-µs/요청)를, per-pod는 43%(3,478 → 1,977)를 없앤다. per-pod에 남는 것은 DPU 안에서 proxy와 proxy를 잇는 TCP hop의 몫이다(DMA 구성에서도 proxy 사이는 TCP다).
- **DMA 쪽에는 새 항목이 생긴다.** DMA transport(OB 250 req/s per-node 1,689, per-pod 1,217 core-µs/요청), proxy runtime 증가(per-node +1,379, per-pod +686), kernel 기타 증가(per-node +283, per-pod +379)다.
  - runtime 증가에서 가장 큰 symbol은 per-node에서 lock의 atomic(`__aarch64_cas4_acq` +413, `__aarch64_swp4_rel` +307 core-µs/요청)이다. per-pod(runtime thread 하나)에서는 `__aarch64_cas4_acq`가 +43이다. DMA I/O(`DmeshIo`)는 연결마다 `Mutex`로 driver와 공유된다.
  - per-pod의 kernel 기타 증가(OB 250 req/s +379 core-µs/요청)는 scheduling +242(`finish_task_switch` +366, 표처럼 proxy와 idle thread의 샘플만; CPU 0–3의 다른 프로세스까지 세면 +353)와 syscall +394이고, 메모리 −155, 그 밖의 kernel −101이다. netfilter 규칙 평가(`nft_*`)는 TCP·DMA 모두 0이다.
- **요청당 합계:** per-node는 OB 250 req/s에서 DMA가 14% 많고(10,467 대 9,212), 500 req/s에서 1% 많다(7,613 대 7,511). DSB 1,000 req/s에서는 DMA가 13% 적다(2,460 대 2,815). per-pod는 OB 250 +5.9%, 500 −0.1%, DSB 500 +13%, 1,000 +0.7%로 DMA가 같거나 많다.
- **DMA 쪽 추가 항목은 부하가 오를수록 준다.** OB per-pod의 DMA transport 1,217 → 436, per-node 1,689 → 1,235 core-µs/요청(250 → 500 req/s).
- **요청당 proxy thread 잠듦은 DMA 쪽이 1.6–2.4배다**(OB 250 req/s per-node 119 대 73, per-pod 56.9 대 30.2; 500 req/s per-node 24.2 대 14.4, per-pod 16.8 대 7.1).
- **OB per-pod의 최대는 세 배포 중 두 번은 TCP·DMA 모두 500 req/s였고, 첫 배포에서만 DMA가 250이었다**(500 req/s에서 drop 6개, 2.1절). 250 req/s에서 CPU 0–3의 남은 몫은 TCP 0.33, DMA 0.10 core다(곡선 배포). 500 req/s에서는 모든 배포가 4.00 core다.

**측정하지 않은 것**
- **DMA 쪽 잠듦이 많은 이유**(어느 깨움이 늘었는지: DOCA progress engine의 eventfd, 채널, 연결 task). 깨움 원인별로 세려면 wakeup tracing이 필요하다.
- **Linkerd as is over DMA per-pod에서 DMA 비용이 부하가 낮은 proxy 25개(19개)에 나뉘는 것이 요청당 비용에 주는 영향.** proxy 수를 바꿔 재지 않았다.

### 3.2 DMA가 per-node의 최대는 올리고 per-pod의 최대는 올리지 못한 까닭

OB 곡선의 점마다 잰 값이다(`../raw/dpu4/asis_wake_trend.csv`).

**같은 부하의 요청당 DPU CPU (DMA ÷ TCP)**

| 부하 (req/s) | 250 | 500 | 750 | 1,000 |
|---|---|---|---|---|
| per-node | 1.11 | 1.02 | 1.00 † | 0.97 † (TCP는 drop 510) |
| per-pod | 1.06 | 1.00 † | 0.99 † (둘 다 drop) | – |

† 두 쪽 모두 CPU 0–3이 3.93–4.00 core인 점이다. 여기서 요청당 CPU는 약 4 core ÷ 처리량으로 정해지므로, 비율이 1 근처인 것은 이 상한에서 생긴다. 4 core에 닿지 않은 점은 per-node 250, 500 req/s(2.32 대 2.58, 3.70 대 3.80 core)와 per-pod 250 req/s(3.67 대 3.90 core)다.

DSB 곡선 점도 0.88–1.12다(per-node 500–3,000, per-pod 500–2,500 req/s). 3.1절의 perf 점은 곡선과 다른 run이다. DSB per-node 1,000 req/s는 perf 점에서 DMA가 13% 적고(2,460 대 2,815), 곡선 점에서 1.3% 적다(2,825 대 2,861).

**요청당 proxy thread 잠듦, TCP의 요청당 packet**

| 부하 (req/s) | 250 | 500 | 750 | 1,000 | 1,250 |
|---|---|---|---|---|---|
| per-node TCP: 잠듦 | 72 | 16 | 2.4 | 2.6 | – |
| per-node DMA: 잠듦 | 121 | 23 | 2.8 | 1.4 | 1.9 |
| per-pod TCP: 잠듦 | 30 | 6.9 | 4.6 | – | – |
| per-pod DMA: 잠듦 | 56 | 17 | 11 | – | – |
| per-node TCP: packet | 99 | 94 | 62 | 36 | – |
| per-pod TCP: packet | 96 | 60 | 39 | – | – |

**측정으로 확인한 것**
- **4 core에 닿지 않은 점에서 DMA의 요청당 DPU CPU는 TCP와 같거나 많다**(per-node 250, 500 req/s, per-pod 250 req/s: 1.11, 1.02, 1.06배). per-node 750 req/s에서 두 쪽 모두 CPU 0–3이 약 4 core이고 요청당 CPU도 같다(5,299 대 5,292 µs). p50은 TCP 192 ms, DMA 23 ms다. DMA는 부하를 더 받으면서 요청당 CPU가 계속 준다(1,000 req/s 4,018, 1,250 req/s 3,196 µs).
- **TCP도 부하가 오르면 요청당 packet이 준다**(per-node 99 → 62 → 36). 크게 준 것은 줄이 생긴 뒤다(750 req/s, p50 192 ms).
- **DMA 쪽 요청당 잠듦:** per-node는 750 req/s에서 TCP 수준까지 준다(2.8 대 2.4). per-pod는 DPU가 찬 500–750 req/s에서도 TCP의 2.4–2.5배다(16.5 대 6.9, 11.3 대 4.6).
- **worker 하나가 맡는 flow:** per-node는 DMA worker 4개가 flow 188개(client 116 + backend 72)를 나눠 맡는다. per-pod는 proxy 25개가 flow 135개(116 + 19)를 나눠 맡고, proxy마다 DMA worker가 하나다.
- **per-pod 500 req/s의 항목(3.1절):** DMA가 없앤 kernel 네트워킹은 770 core-µs/요청이다(proxy 사이 TCP hop의 1,060 µs는 남는다). 더한 몫은 910 core-µs/요청이다(transport 436, runtime +274, kernel 기타 +112, 기타).
- **host 쪽 비교** (다른 측정, 다른 지표: `dpumesh-dense-20261103-smtoff-w15m7`, test/cw-dpa-mux cabcd44 + proxy 329a706f, W=15, DPA mux 7, SMT off, C6 켜짐, 1,000 → 6,000 req/s): no sidecar의 host lo+veth 요청당 packet은 122 → 41, DPUMesh host library의 요청당 wait-stat arm(대기에 든 횟수)은 37 → 9.6이다. 이 절의 표(DPU의 proxy thread 잠듦, DPU SF packet)와 단위가 다르다.

**이 측정들과 맞는 설명(재지 않은 가정 위에 있다):**
- **설계(코드):** DPUMesh datapath에서 완료는 worker 단위로 모인다. forward는 host session마다 DPA mux thread 하나가 그 session의 ring을 모두 맡고, 복사 완료 메시지를 worker마다 있는 소비자 하나로 보낸다. reverse는 worker마다 DPA thread가 하나다. ARM worker는 한 번 깨어날 때 progress engine에서 맡은 flow의 완료를 함께 처리한다.
- **가정:** 깨어남 한 번에 여러 flow의 완료가 묶인다고 하자. 그러면 DMA가 packet 처리 대신 더한 일(완료 처리, progress, driver 루프, runtime)은 부하가 오를수록 요청당 줄고, worker당 flow가 많은 per-node에서 더 많이 준다. 이득은 DMA 복사 자체가 아니라 완료를 모으는 구조에서 나오는 셈이다.
- **이 가정이면 위 측정들과 맞는다:** per-node는 깨어남이 TCP 수준까지 줄고, packet 처리가 없는 만큼 더 높은 부하를 받는다. per-pod는 깨어남이 줄지 않아, 더한 DMA 일이 없앤 kernel 일을 상쇄한다.
- **단, 표의 잠듦은 proxy의 모든 thread를 합한 수이고 worker 단위가 아니다.**

**측정하지 않은 것**
- **깨어남 한 번에 처리한 완료 수와 worker 단위의 잠듦(부하마다).** 위 설명의 가정이고, 이 두 수로 확인해야 한다.
- **DSB의 Linkerd thread 잠듦.** DSB sampler는 DPUMesh의 dmesh-shard thread만 센다.
- **per-node DMA의 1,000 req/s 이상에서의 항목별 분해.** Linkerd as is의 perf는 250, 500 req/s에서만 떴다.

## 4. 같은 부하의 DPU core는 비슷한데, 최대 처리량은 왜 크게 다른가

이 절은 측정한 값만 쓴다. 측정하지 않은 것은 4.4에 따로 적었다.

그림: `../fig/dpu4/fig_load_mechanism`. OB, DPU core 4개. 두 최적화 구성을 부하마다 DPU perf로 떴다(Optimized proxy 250–1,250, Optimized transport 250–3,250 req/s, 배포 한 번). 점마다 worker thread의 잠듦(3.1절)과 DPU의 PF1 SF를 지난 packet 수도 기록했다.

**측정으로 확인한 것**
- **요청 하나의 DPU CPU는 부하가 오를수록 준다.** Optimized transport 7,027 core-µs/요청(250 req/s)에서 1,233(3,250 req/s), Optimized proxy 7,234(250)에서 3,975(1,000). 그래서 busy core는 부하에 비례하지 않는다.
- **같은 부하에서는 두 구성이 11% 다르다**(500 req/s 6,213 대 5,615 core-µs/요청).
- **부하가 오를 때 줄어드는 항목이 다르다**(4.1, 4.2).
  - Optimized transport의 DMA transport는 요청당 잠듦과 함께 줄어 거의 없어진다.
  - Optimized proxy의 kernel 네트워킹은 packet 하나에 16–19 µs로 비슷하다. 요청당 packet은 105(p50 13 ms)에서 96(p50 35 ms), 71(p50 211 ms)로 준다.
- **같은 지연(p50 약 220 ms)에서 요청당 3,975 대 1,605 µs(2.5배)다.** 최대 처리량의 비는 3.3배다(Optimized transport는 p50 405 ms의 3,250 req/s까지 간다).

### 4.1 요청 하나에 드는 DPU CPU

core-µs/요청(CPU 0–3).

| | (가) 같은 부하 500 req/s | | (나) 잠듦이 같을 때 | | (다) 지연이 같을 때 | |
|---|---|---|---|---|---|---|
| | Optimized proxy 500 | Optimized transport 500 | Optimized proxy 1,000 | Optimized transport 1,500 | Optimized proxy 1,000 | Optimized transport 2,500 |
| p50 (ms) | 17.2 | 16.3 | 211 | 39.2 | 211 | 222 |
| 요청당 잠듦 | 7.2 | 10.4 | 0.14 | 0.12 | 0.14 | 0.005 |
| 요청당 packet | 99 | 0 | 71 | 0 | 71 | 0 |
| kernel: 네트워킹 | 1,829 | 5 | 1,200 | 1 | 1,200 | 0 |
| kernel: scheduling, syscall, 메모리, 기타 | 934 | 660 | 515 | 129 | 515 | 35 |
| DMA transport | 7 | 1,139 | 6 | 340 | 6 | 99 |
| L7 parsing + policy + telemetry + mTLS | 1,682 | 1,715 | 1,095 | 987 | 1,095 | 681 |
| proxy runtime | 1,614 | 1,976 | 1,045 | 1,111 | 1,045 | 726 |
| 나누지 못함, 다른 프로세스 | 147 | 120 | 115 | 83 | 115 | 64 |
| **합** | **6,213** | **5,615** | **3,975** | **2,651** | **3,975** | **1,605** |

Optimized transport의 요청당 packet은 0.004개 아래다(표에는 0).

- **(가) 같은 부하:** 합이 11% 다르다. Optimized proxy는 kernel 네트워킹에 1,829 µs를 쓰고, Optimized transport는 DMA transport에 1,139 µs를 쓴다. Optimized transport는 요청당 잠듦이 더 많고(10.4 대 7.2), runtime은 더 쓰고(1,976 대 1,614), kernel 기타는 덜 쓴다(660 대 934).
- **(나) 요청당 잠듦이 같은 점끼리:** L7 + runtime이 2,140 대 2,098 µs로 같다. 차이는 kernel 전부 + DMA transport에 있다: 1,721 대 470 µs.
- **(다) p50이 비슷한 점끼리:** 3,975 대 1,605 µs, 2.5배다.

### 4.2 부하가 오를 때 각 항목

| 부하 (req/s) | 250 | 500 | 750 | 1,000 | 1,500 | 2,000 | 2,500 | 3,250 |
|---|---|---|---|---|---|---|---|---|
| Optimized proxy: 요청당 잠듦 | 17.6 | 7.2 | 1.5 | 0.14 | – | – | – | – |
| Optimized proxy: 요청당 packet | 105 | 99 | 96 | 71 | – | – | – | – |
| Optimized proxy: kernel 네트워킹 (core-µs/요청) | 1,890 | 1,829 | 1,551 | 1,200 | – | – | – | – |
| Optimized proxy: packet 하나의 kernel 네트워킹 (µs) | 18.0 | 18.5 | 16.2 | 16.8 | – | – | – | – |
| Optimized transport: 요청당 잠듦 | 20.9 | 10.4 | – | 2.09 | 0.12 | 0.004 | 0.005 | 0.003 |
| Optimized transport: DMA transport (core-µs/요청) | 1,488 | 1,139 | – | 671 | 340 | 165 | 99 | 48 |

- **DMA transport:** 요청당 1,488 µs(250 req/s)에서 48 µs(3,250 req/s)로 31분의 1이 된다. 같은 구간에서 요청당 잠듦은 20.9에서 0.003이 된다.
  - 이 항목의 샘플 중 가장 큰 것은 DOCA Comch·공통 라이브러리(symbol 없음, 250 req/s에서 34%, 3,250 req/s에서 39%)다. 250 req/s에서는 DPUMesh driver 함수들(`DmeshIoHandle::poll_driver_ready`, `Driver::pump_send`, `advance_completed`, `take_fin`, `get_dpu_rx_consumed_pos`)이 그다음이다.
- **kernel 네트워킹 (Optimized proxy):** packet 하나에 16.2–18.5 µs로 부하와 상관없이 비슷하다. 요청당 packet은 105(p50 12.5 ms)에서 71(p50 211 ms)로 준다. drop이 난 1,250 req/s(p50 438 ms)에서는 51이다.
- **L7 + runtime:** 두 구성 모두 준다. Optimized proxy 4,016 → 2,140 µs(250 → 1,000 req/s), Optimized transport 4,483 → 1,099 µs(250 → 3,250 req/s). 요청당 잠듦이 같은 점끼리는 같다((나)).
- Optimized transport의 요청당 packet은 모든 부하에서 0.004개 아래다(PF1 SF를 지나는 packet은 초당 0.8–1.9개).

### 4.3 workload마다 차이의 크기가 다르다

그림: `../fig/workloads/fig_gap_by_workload`. 네 workload에서 두 구성을 부하마다 다시 쟀다. 점마다 DPU의 mesh CPU busy, user, kernel(system + irq + softirq), DPU PF1 SF의 packet 수(proxy의 network namespace에서 읽음), worker 잠듦을 기록했다.

| workload | DPU core | 부하 | TCP 쪽 proxy로 들어오는 연결 | 측정 |
|---|---|---|---|---|
| OB | 4 (W=4) | open loop (k6) | 116 (DPU REDIRECT에 걸린 연결 수) | `strawman-aligned-pl-20261123-noc6` (4.1–4.2와 같은 측정) |
| DSB | 4 (W=4) | open loop (wrk2) | 38 (같은 방법) | `strawman-aligned-pl-dsb-20261123-noc6` |
| microbench (Go gRPC echo) | 1 (CPU 1) | open loop (rpc-size) | 4 (rpc-size 설정) | TCP `rpc1vf-load-s2-20261122-noc6`, DMA `rpc1vf-aligned-20261123-noc6` |
| closed loop (h2load → nghttpd, 64 B) | 4 (W=4) | closed loop, 연결마다 k개 동시 요청 | 60 (h2load 설정) | TCP `capvf-20261122-noc6`, DMA `capvf-aligned-20261123-noc6` |

네 측정 모두 TCP 구성의 pod는 전용 VF로 DPU에 닿는다. closed loop의 배치는 Service 15개 × server pod 1개, client pod 2개(h2load process 15개)다. microbench와 closed loop의 TCP 쪽은 다시 재지 않았다(두 구성이 같은 앱 binary를 쓰고, TCP 쪽 namespace와 경로는 처음부터 같았다).

**낮은 부하에서 가장 높은 유효 부하까지** (유효: drop·실패 없음, p99 1 s 미만; closed loop는 k = 1 → 64)

| | TCP: 요청당 packet | TCP: 요청당 kernel (µs) | TCP: 요청당 DPU CPU (µs) | TCP: 요청당 잠듦 | DMA: 요청당 DPU CPU (µs) | DMA: 요청당 잠듦 | 최대 처리량 비 (DMA ÷ TCP) |
|---|---|---|---|---|---|---|---|
| OB (250 → TCP 1,000 / DMA 3,250 req/s) | 105 → 71 (1.5배 줄어듦) | 2,969 → 1,733 | 7,236 → 3,976 | 17.6 → 0.14 | 7,029 → 1,233 | 20.9 → 0.003 | 3.3 (2.1절 곡선) |
| DSB (500 → TCP 5,000 / DMA 10,000 req/s) | 41.3 → 12.8 (3.2배) | 1,106 → 317 | 2,603 → 837 | 5.9 → 0.016 | 2,249 → 424 | 9.1 → 0.001 | 2.1 (2.1절 곡선) |
| microbench (500 → TCP 10,000 / DMA 14,000 calls/s) | 8.8 → 1.16 (7.6배) | 466 → 24 | 1,063 → 95 | 2.7 → 0.000 | 807 → 68 | 3.0 → 0.002 | 1.4 (`measurement/microbench` 곡선) |
| closed loop (k = 1 → 64) | 3.99 → 0.24 (17.0배) | 107 → 7 | 258 → 60 | 0.002 → 0.000 | 177 → 50 | 0.015 → 0.000 | k = 1: 1.45 → k = 64: 1.18 |

**측정으로 확인한 것**
- **TCP 쪽 요청당 packet은 네 workload 모두 부하(k)가 오를수록 준다.** 줄어드는 배율은 OB 1.5배, DSB 3.2배, microbench 7.6배, closed loop 17.0배다.
- **요청당 packet이 많이 줄수록 최대 처리량 차이가 작다.** 차이는 OB 3.3배, DSB 2.1배, microbench 1.4배, closed loop(k = 64) 1.18배다. 네 workload에서 순서가 같다.
- **DMA 쪽에는 경로 packet이 없다.** 네 workload 모두 요청당 0.004개 아래다.
- **closed loop는 연결당 동시 요청 수(k)만 바꾼 측정이다.** 모든 k에서 두 구성 모두 DPU 4 core가 찼다(3.87–4.00 core).
  - TCP 쪽 요청당 packet이 3.99(k = 1)에서 1.96, 1.00, 0.49, 0.50, 0.31, 0.24(k = 64)로 준다.
  - 처리량 비는 1.45, 1.54, 1.50, 1.44, 1.33, 1.21, 1.18배로, k = 2부터 계속 준다.
  - 연결 하나에 동시 요청이 많을수록 요청당 packet이 적고 처리량 차이가 작다는 것을 이 측정이 직접 보여 준다.
- **packet 하나당 kernel 비용**
  - TCP kernel 네트워킹(perf)만 세면 OB 16–19 µs(4.2), DSB 15–17 µs로 부하와 상관없이 비슷하다.
  - kernel 전부(/proc/stat; scheduling, syscall 포함)로 세면 OB 28 → 24 µs, DSB 27 → 25 µs(사이에서 22까지 내려감), microbench 53 → 20 µs, closed loop 27–48 µs로 부하에 따라 달라진다.
- **DMA 쪽 요청당 DPU CPU도 모든 workload에서 준다**(OB 5.7배, DSB 5.3배, microbench 11.8배, closed loop 3.5배).
  - DSB의 항목별 분해(perf)에서는 DMA transport가 요청당 409 µs(500 req/s, 잠듦 9.1)에서 15 µs(10,000 req/s, 잠듦 0.001)로 준다. OB(4.2)와 같은 모양이다.
- **최대 처리량 비는 각자 최대에서의 요청당 DPU CPU 비다.** 두 구성 모두 최대에서 DPU core가 다 찼기 때문이다.
  - 각자 최대 처리량에서의 요청당 DPU CPU(core-µs/요청) 비로 보면 OB 3,973 ÷ 1,231 = 3.2, DSB 806 ÷ 383 = 2.1, microbench 95 ÷ 68 = 1.4다.
  - closed loop는 k마다 두 구성 모두 DPU가 찬 점이라, 같은 k끼리 비교한다(k = 64: 60 ÷ 50 = 1.18).

### 4.4 측정하지 않은 것

- **open loop workload(OB, DSB, microbench)의 연결당 동시 요청 수는 재지 않았다.** 연결 수(116, 38, 4)와 요청당 packet이 줄어드는 정도(1.5, 3.2, 7.6배)가 같은 순서인 것은 관찰이다. 연결당 동시 요청을 바꿔서 확인한 것은 closed loop뿐이다.
- **항목별 분해(perf)는 OB와 DSB만 있다.** microbench와 closed loop는 `/proc/stat`의 user/kernel과 packet, 잠듦만 있다.
- **같은 부하의 반복:** 4.3의 점은 구성마다 배포 한 번이다.
- **곡선 끝에서 처리량이 오르는데 host CPU가 주는 이유.** Linkerd as is over DMA per-node는 OB 994 → 1,247 → 1,482 req/s에서 6.57 → 6.13 → 5.64 core, DSB 2,969 → 3,980 req/s에서 6.37 → 5.85 core다. Optimized transport도 DSB 9,951 → 10,445 req/s에서 10.94 → 10.53 core다. 모두 p99가 오르는 구간이다. host 쪽 wakeup이나 thread별 CPU는 이 측정에서 나누지 않았다.
- **microbench의 1,000 calls/s 점은 그림 (c)에서 뺐다.** 정확히 1,000 calls/s에서는 DPU CPU 1의 `/proc/stat` busy가 점마다 0.48–0.64로 달랐다. 같은 점에서 proxy 프로세스 자신의 CPU는 0.55–0.58 core로 일정했고, 999·1,001 calls/s에서는 두 값이 0.03 안에서 맞았다. DPU kernel이 `/proc/stat`을 1 ms tick 표본으로 세는데(`CONFIG_HZ=1000`, `nohz_full` 없음), 이 부하에서는 호출 주기가 tick 주기와 같기 때문이다(`measurement/microbench` REPORT 6절, `raw/tick_check.csv`). OB와 DSB는 요청이 여러 연결과 서비스에 흩어져 오고, 같은 점의 perf로 센 값과 `/proc/stat`이 DPU가 찬 점에서 1% 안에서 맞았다(3절).

**이 측정의 조건:** 곡선(2절)과 다른 배포에서 쟀다. 같은 부하의 DPU core는 곡선과 2% 안에서 같다(500 req/s: 3.11 대 3.15, 2.81 대 2.86 core). 높은 부하의 지연도 곡선과 비슷하다(Optimized transport 2,000 req/s p50 117 대 120 ms). 이 배포에서 drop이 난 점(Optimized proxy 1,250 req/s)은 그림에서 뺐고 값은 raw에 있다.

## 5. 어떻게 쟀나

- **노드:** jet2(측정 대상)·jet1(부하 생성, Linkerd control plane) 모두 core 2.3 GHz 고정, uncore 고정, SMT 끔, C6·C6P 끔.
- **jet2 kernel은 6.8.0-149다.** `measurement/ob`, `dsb-patch`, `strawman`은 6.8.0-146이었다. 같은 날 no sidecar를 다시 재서 비교했다.
  - OB host CPU: 250 / 500 / 1,000 req/s에서 −2.4 / −1.4 / −3.0%
  - DSB host CPU: 2,000 / 4,000 / 8,000 req/s에서 −1.6 / −7.2 / −1.1%
  - p50은 같았다.
- **DPU:** BlueField-3 16 Arm core, kernel 6.8.0-1030-bluefield-64k. `set_emu_param.service`를 측정 동안 멈췄다. 모든 DPU proxy의 HTTP/2 reset 한도를 올렸다(`LINKERD2_PROXY_OUTBOUND_SERVER_HTTP2_MAX_PENDING_ACCEPT_RESET_STREAMS=100000`).
- **DPU core 제한:** proxy의 모든 thread를 CPU 0–3에 묶었다(taskset). 경로의 인터럽트도 그 안이다.

| | 설정 |
|---|---|
| Linkerd as is per-node | CORES=4, CPU 0–3, SF 인터럽트 CPU 0, 2, RFS 끔 |
| Linkerd as is per-pod | proxy마다 CORES=1, 모두 CPU 0–3, 인터럽트 0, 2, RFS 끔 |
| Optimized proxy | worker 4개 CPU 0–3(worker i는 CPU i), main runtime도 CPU 0, 인터럽트 0, 2, RFS 켬 |
| Optimized transport | worker 4개 CPU 0–3, main·dispatcher도 CPU 0, DOCA 인터럽트 CPU 0, SF 인터럽트 0, 2, DPA mux 64, pod의 Comch alias를 worker 4개에 나눔 |
| Linkerd as is over DMA per-node | CORES=4, 프로세스 전체를 CPU 0–3에(고정 없음), DMA worker 4개(pod의 Comch alias DPUMesh0–3, Optimized transport와 같음), DPA mux 64, DOCA 인터럽트 CPU 0, SF 인터럽트 0, 2, RFS 끔 |
| Linkerd as is over DMA per-pod | proxy마다 CORES=1, DMA worker 1개(Comch server는 pod마다 하나), 모두 CPU 0–3, DPA mux 64, DOCA 인터럽트 CPU 0, SF 인터럽트 0, 2, RFS 끔 |

  DPU의 다른 프로세스(kubelet, OVS, 측정용 ssh·기록기)는 대부분 CPU 4–15에서 돌며 0.1–0.2 core를 쓴다. CPU 0–3에 오는 몫(0.00–0.03 core)은 3절 표에 있다. 표의 DPU 값은 CPU 0–3의 합이다.
- **전용 VF 경로:** jet2 BlueField PF1의 SR-IOV VF(펌웨어 `NUM_OF_VFS=32`)를 pod마다 하나씩 pod의 network namespace에 넣는다.
  - pod 안에서 backend Service의 ClusterIP마다 /32 route가 VF를 거쳐 DPU(10.201.0.2)로 간다. 소스는 pod IP다.
  - NIC switch에서 hardware 규칙(tc flower skip_sw)이 VF와 DPU proxy의 SF를 잇는다.
  - 앱 container는 VF가 준비된 뒤에 시작한다(init container). redis·DB 연결과 kubelet probe는 원래대로 eth0이다.
  - **확인:** 모든 배포에서 pod 전부(OB 25, DSB 19)가 자기 VF로 보냈다(OB 예열 중 VF로 약 40만 패킷, eth0은 수십 개). jet2의 커널 전달 경로에 걸린 연결은 0개였다.
- **per-pod Linkerd:**
  - pod마다 proxy를 자기 uid로 띄운다.
  - client pod의 연결은 출발지 IP로 골라 그 pod의 proxy(outbound)로 보낸다. DPU에서 다른 proxy가 pod IP로 연 연결은 그 pod의 proxy(inbound, 127.0.0.x:4143)로 보낸다. proxy-init과 같은 방식이고, uid로 자기 연결은 뺀다.
  - 각 proxy는 자기 pod의 service account identity로 Linkerd identity에서 인증서를 받는다(OB 25/25, DSB 19/19).
  - Linkerd discovery가 이 pod들을 meshed로 다루도록, pod에 아무 일도 하지 않는 `linkerd-proxy` container(포트 env만 가지고 `sleep`)를 넣었다. 실제 proxy는 DPU에 있다.
  - proxy 사이 연결은 mTLS였다. inbound 지표에 `tls="true"`와 client id `default.<ns>.serviceaccount...`가 찍혔고, DPU perf에 TLS 일(0.07–0.11 core)이 있다(3절).
  - TLS가 아닌 inbound 연결(`no_identity`)도 함께 있었다. 어디서 온 연결인지는 확인하지 않았다.
- **Linkerd as is (TCP) 두 구성의 binary와 앱:**
  - proxy는 Linkerd의 release v2.366.0 소스(= edge-26.8.4)를 Linkerd release와 같은 설정으로 빌드했다(`--release`, fat LTO, `--cfg tokio_unstable`). DMA 구성과 같은 소스 tree에서 `doca` feature만 끄고 빌드해, DMA 코드는 들어가지 않는다(DOCA symbol과 link 없음, 의존성 버전은 release의 Cargo.lock 그대로). `linkerd2-proxy.asis-tcp` md5 03f97902.
  - 앱은 여섯 구성 모두 같은 빌드다: OB는 같은 서비스 binary(Go 서비스 `.build-bench`), DSB는 DPUMesh adapter가 든 gRPC 1.71 빌드이고, TCP 구성은 `DPUMESH_ENABLE=0`으로 TCP를 쓴다.
  - 경로와 core 설정(전용 VF, CORES, 인터럽트, RFS)은 위 표와 같다.
- **Linkerd as is over DMA (2026-11-23):**
  - **binary:** TCP 구성과 같은 Linkerd release v2.366.0 소스에 Optimized transport와 같은 DMA transport(`linkerd/doca` crate, test/all-prs의 C datapath archive)를 붙였다. 더한 것은 DMA로 받은 연결을 Linkerd의 outbound stack에 넘기는 부분, DMA 서버로 가는 connector, DOCA 초기화와 그 뒤의 network namespace 진입(`DMESH_NETNS`)뿐이고 stack과 runtime은 Linkerd 그대로다. 빌드는 Linkerd release와 같은 설정이다(`--release`, fat LTO, `--cfg tokio_unstable`, arm64라 jemalloc 없음). `linkerd2-proxy.dmaasis` md5 d2c28fd1.
  - **pod:** Optimized transport와 같은 DPUMesh pod와 앱 빌드다(OB Go adapter 빌드, DSB gRPC 1.71 빌드). per-node는 Optimized transport의 manifest 그대로이고, per-pod는 L2p처럼 meshed로 만든다(label, `linkerd-proxy` 자리표시 container, skip-inbound-ports 없음). pod는 자기 proxy의 Comch server 이름(`P<pod 이름의 cksum>`, pod 이름은 downward API)을 쓴다.
  - **연결:** per-node의 outbound는 server pod에 DMA로 닿는다(DMA 서버가 아닌 곳은 TCP). per-pod의 inbound는 자기 앱에 DMA로만 닿고, outbound는 다른 pod의 proxy에 TCP로 닿는다.
  - **namespace와 control plane:** TCP 구성과 같은 `strawman` namespace다. 그 namespace는 TCP 구성의 `net.sh up`으로 똑같이 만든다(PF1 SF 10.201.0.2, jet2를 거쳐 cluster로 가는 route, SF 인터럽트 CPU 0, 2).
    - DOCA 장치는 PF1의 devlink와 netdev가 있는 DPU 기본 namespace에서만 열린다. 이 DPU의 RDMA는 netns exclusive이고, RDMA 장치(`mlx5_1`)만 `strawman`으로 옮기면 DOCA가 host PF1의 representor 목록을 만들지 못한다(시험으로 확인).
    - 그래서 proxy는 기본 namespace에서 DOCA를 연 뒤, runtime을 만들기 전에 main thread가 `strawman` namespace로 들어간다(`setns`). runtime thread, listener, control plane 연결, proxy 사이 TCP hop, 이 group의 netfilter 규칙은 모두 그 namespace에 있다. 92개 proxy log 모두에 진입이 찍혔다.
    - control plane은 TCP 구성처럼 PF1 SF로 ClusterIP(identity, destination)와 destination pod(policy)에 닿는다. listener는 loopback이다.
  - **TCP hop (per-pod):** proxy가 meshed pod IP로 연 연결은 그 pod의 proxy inbound(127.0.0.x:4143)로 간다(nat OUTPUT DNAT, proxy들의 group으로 고름).
  - **guard (per-node):** proxy들의 group이 DPU 밖으로 내는 packet은 control plane 주소로 가는 것만 빼고 막는다(OUTPUT REJECT). 모든 배포(곡선과 perf)에서 막힌 packet은 0개였다(예열 뒤와 마지막 점 뒤).
  - **per-pod는 guard 없이 쟀다**(user 2026-11-22: 이 규칙은 TCP hop의 packet마다 평가된다). 대신 nat OUTPUT의 DNAT 규칙 뒤에 카운터를 두어, proxy들이 DPU 밖 주소(control plane 제외)로 연 연결을 셌다(nat은 연결의 첫 packet만 본다). 모든 배포에서 0개였다.
  - jet2의 TCP 경로(host-net.sh capture)도 함정으로 두었고, 걸린 연결은 모든 배포에서 0개였다.
  - **확인:** 모든 배포에서 pod의 연결이 DMA flow로 열렸다(곡선 배포에서 client / backend flow: OB per-node 116 / 72, per-pod 116 / 19, DSB per-node 38 / 43, per-pod 38 / 13). proxy는 모두 인증서를 받았고(per-pod OB 25/25, DSB 19/19), per-pod의 proxy 사이는 mTLS였다(`tls="true"`; `no_identity`도 함께 있었다).
  - **시작:** 서버의 첫 DMA backend flow가 생기기 전(약 0.15 s)에 온 첫 요청은 실패할 수 있어서, 배포 뒤 smoke를 60 s까지 다시 했다(측정 구간 밖).
- **Optimized transport (2026-11-23):**
  - **namespace와 control plane:** Linkerd as is over DMA와 같다. DPUMesh의 proxy(test/all-prs의 proxy 2291fa80)에 같은 `DMESH_NETNS`를 넣어, DPU 기본 namespace에서 DOCA를 연 뒤 TCP 구성의 `strawman` namespace로 들어간다. control plane에는 TCP 구성처럼 PF1 SF로 ClusterIP에 닿는다. namespace는 TCP 구성의 `net.sh up`으로 만들고 SF 인터럽트는 CPU 0, 2다.
  - **admin:** 측정 harness가 DPU 기본 namespace에서 읽는 admin 포트(27191)는 relay(`nsrelay.py`, CPU 4–15)가 namespace 안으로 잇는다. relay는 배포마다 CPU를 3–5 tick(0.03–0.05 s) 썼다.
  - **확인:** 모든 배포에서 proxy의 namespace가 `strawman`이었고 인증서를 받았다(harness의 인증서 확인을 control plane 주소로 읽게 한 `run_dpucp_ns.py`, `run_cap_ns.py`, `run_rpc1_ns.py`; 그 밖의 harness는 그대로).
- **부하:** OB는 k6로 250 req/s 간격, p99 1 s까지 올렸다. DSB는 wrk2로 500 req/s부터 500 간격, p50 500 ms·p99 1 s까지 올렸다. 구성마다 새로 배포했다.
- **binary:** Linkerd as is(TCP) `linkerd2-proxy.asis-tcp` 03f97902, Linkerd as is over DMA `linkerd2-proxy.dmaasis` d2c28fd1, Optimized proxy `linkerd2-proxy.strawman` 2e10db49(test/strawman-tcp 107f2805 = bench/all proxy a884efeb + TCP 입구), Optimized transport `linkerd2-proxy.allpr-ns` 52c7acbe(test/all-prs a777e23 + proxy 2291fa80 + `DMESH_NETNS`).

## 6. 주의할 점

- **Optimized transport의 teardown:** 마지막 점이 끝난 뒤 pod를 지울 때 DPA mux ring 정지 오류가 남았다(OB 곡선 7번, 3절 perf 10번, 4절 측정 23번, DSB 0번). 모두 마지막 점이 끝난 뒤이고 측정 구간 밖이다. closed loop에서는 k마다 h2load 연결이 닫힐 때(각 점의 끝) 같은 오류가 모두 12번 남았다. Linkerd as is over DMA per-node도 OB에서 같은 오류가 남았다(곡선 7번, perf 2번, 모두 마지막 점 뒤). per-pod와 DSB는 0번이다.
- **배포 한 번:** 모든 곡선이 배포 한 번이다. 같은 구성·같은 부하를 따로 배포해 두 번 잰 점(곡선과 3절의 perf 측정)끼리는 DPU core가 −9%에서 +4% 다르다.
- **Linkerd as is TCP 두 구성은 11-22, DMA 두 구성과 두 최적화 구성은 11-23에 쟀다.** 같은 rig, 같은 knob이다. Linkerd as is의 binary는 공식 release 파일이 아니라 같은 소스를 release 설정으로 빌드한 것이다(5절).
- **공식 binary와의 비교:** 공식 binary(edge-26.8.4), OB Go 서비스 `.build-cw`, DSB gRPC 1.56 빌드로 잰 TCP 두 구성(11-20, `strawman-dpu4-20261120-noc6`)과 비교하면, 최대 처리량은 OB·DSB 모두 같다. 최대까지의 같은 부하에서 DPU core는 −3.6%에서 +2.6%, host core는 −4.2%에서 +12%(DSB per-node 500 req/s) 다르다.
- **두 최적화 구성의 이전 측정과의 비교:** 11-21에 다른 설정으로 잰 두 최적화 구성(Optimized proxy는 OB Go 서비스 `.build-cw`, DSB gRPC 1.56 빌드; Optimized transport는 DPU 기본 namespace와 loopback control plane, `strawman-dpu4w4-20261121-noc6`)과 비교하면, 최대 처리량은 네 값 모두 같다. 최대까지의 같은 부하에서 DPU core는 −4.8%에서 +6.7%, host core는 −3.1%에서 +6.7% 다르다.

## 7. 파일

| 위치 | 내용 |
|---|---|
| `../raw/dpu4/points.csv` | 잰 점 전부. `run`이 `final`인 것이 그림의 곡선, `repeat1`·`repeat3`은 OB per-pod의 다른 배포(2.1절; 그 곡선은 두 번째 배포), `diag-perf`는 3절, `perf-load`는 4절의 perf 측정, `config`가 `no_mesh_check`인 점은 5절의 no sidecar 확인. `dpu_busy_mesh_cpus` = CPU 0–3 합, `dpu_busy_other_cpus` = 나머지 |
| `../raw/dpu4/dpu_cpu.csv`, `dpu_cpu_split.csv` | 점마다 DPU CPU별 busy와 user/system/softirq |
| `../raw/dpu4/dpu_perf_split.csv` | 3절: 점마다 항목별 DPU core(CPU 0–3), 샘플 비율(`share_*`), perf·stat busy, 이름을 얻은 Linkerd 샘플 수 |
| `../raw/dpu4/dpu_perf_split_load.csv` | 4절: 같은 분해를 부하마다(두 최적화 구성, OB) |
| `../raw/dpu4/asis_wake_trend.csv` | 3.2절: Linkerd as is 네 구성의 OB 곡선 점마다 요청당 DPU CPU, 요청당 proxy thread 잠듦, 요청당 SF packet, flow 수, DMA worker 수 (`asis_wake_trend.py`) |
| `../raw/dpu4/load_mechanism.csv` | 4절: 점마다 달성 req/s, 지연, drop, DPU core, user/system/softirq, worker 수와 잠듦/s, SF packet/s, 항목별 core와 요청당 core-µs |
| `../raw/workloads/gap_by_workload.csv` | 4.3: 네 workload의 점마다 부하, 달성량, 지연, 실패, mesh CPU의 busy·user·kernel core, SF packet·byte/s, 잠듦/s, 연결 수, 요청당 값, 원본 폴더 |
| `../raw/workloads/dpu_perf_split_load_dsb.csv` | 4.3: DSB의 부하별 항목 분해(perf). OB의 같은 분해는 `../raw/dpu4/dpu_perf_split_load.csv` |
| `../fig/workloads/fig_gap_by_workload` | 4.3 그림: (a)–(d) 요청당 DPU CPU, (e)–(h) 요청당 DPU 포트 packet, workload마다 |
| `../raw/dpu4/curves_ob.csv`, `curves_dsb.csv` | 곡선 그림의 입력: 구성마다 유효한 곡선 점(`run` final, repeat*)과 그림이 표시하는 상태(clean / dropped / failed) |
| `../raw/dpu4/fig_*.csv`, `../raw/workloads/fig_gap_by_workload.csv` | 그림마다 그린 값 그대로(곡선 그림은 그린 점 하나에 한 줄, 막대 그림은 막대 하나에 한 줄) |
| `../raw/CLASSIFICATION.md` | DPU CPU 분류 기준 |
| `../raw/README.md` | raw 파일 목록과 열의 뜻 |
| `../fig/dpu4/fig_steps_ob`, `fig_steps_dsb` | 2.1: Linkerd as is(per-node, per-pod), Optimized proxy, Optimized transport의 (a) p99, (b) DPU CPU(CPU 0–3), (c) host CPU 대 처리량 |
| `../fig/dpu4/fig_dma_asis_ob`, `fig_dma_asis_dsb` | 2.1, 3.1: Linkerd as is의 TCP와 DMA(per-node, per-pod), 같은 세 칸 |
| `../fig/dpu4/fig_dpu_split` | 3절 그림 |
| `../fig/dpu4/fig_load_mechanism` | 4절 그림: (a) Optimized proxy, (b) Optimized transport의 요청당 DPU CPU를 항목별로, (c) 요청당 worker 잠듦, (d) 요청당 DPU port packet, 모두 달성 req/s에 대해. drop이 난 점은 뺐다 |
| `../scripts/` | export(`PERPOD_CURVE=2 REP_DIR=perpod-rep-20261125-noc6 N0_DIR=strawman-dpu8-20261120-noc6 DPU8_DIR=strawman-dpu4-20261120-noc6 W4_DIR=strawman-aligned-20261123-noc6 PL_DIR=strawman-aligned-pl-20261123-noc6 DMA_DIR=strawman-dmaasis-netns-20261123-noc6 DMA_POD_DIR=strawman-dmaasis-netns-20261123-noc6 TCPSRC_DIR=strawman-tcpsrc-20261122-noc6 DPU_NCPU=4 python3 export_dpu8.py ../raw/dpu4`), `plot_dpu8.py`(곡선: `DPU_NCPU=4 python3 plot_dpu8.py ../raw/dpu4 ../fig/dpu4`), `classify.py`(`mesh-bench/overhead/`의 사본, proxy 이름 규칙), `dpu_split.py`(perf 분해: `DPU_NCPU=4 python3 dpu_split.py out.csv <점 폴더>...`; 공식 binary로 잰 11-20 기록만 `L5D_DBG=<linkerd2-proxy.dbg>`가 필요하다), `plot_dpusplit.py`, `load_mechanism.py`(`python3 load_mechanism.py out.csv <dpu_split 결과> <점 폴더>...`), `plot_load_mechanism.py`, `gap_by_workload.py`(4.3: `python3 gap_by_workload.py ../raw/workloads/gap_by_workload.csv`), `plot_gap_by_workload.py`, `asis_wake_trend.py`(3.2: `python3 asis_wake_trend.py ../raw/dpu4/asis_wake_trend.csv`) |
| 원본 (`mesh-bench/results/`) | `perpod-rep-20261125-noc6`(OB per-pod의 반복 배포 `rep2`, `rep3`: TCP `ob-l2ps`, DMA `ob-l2pd`), `strawman-dmaasis-netns-20261123-noc6`(Linkerd as is over DMA 두 구성: 곡선 `ob-l2d`, `ob-l2pd`, `dsb-l2d`, `dsb-l2pd`, perf `ob-perf`, `dsb-perf`; 이 보고서에 쓰지 않은 DMA 측정은 `strawman-dmaasis-20261122-noc6`, `strawman-dmaasis-noguard-20261122-noc6`(proxy 전체가 DPU 기본 namespace), `strawman-dmaasis-netnstest-20261123-noc6`(namespace 시험 한 점)), `strawman-tcpsrc-20261122-noc6`(Linkerd as is TCP 두 구성: 곡선 `ob-l2s`, `ob-l2ps`, `dsb-l2s`, `dsb-l2ps`, perf `ob-perf-tcp`, `dsb-perf-tcp`; `invalid-stray-proxy/`는 쓰지 않은 무효 측정, 이유는 그 README), `strawman-dpu4-20261120-noc6`(공식 binary로 잰 Linkerd as is TCP 두 구성, 6절의 비교), `strawman-aligned-20261123-noc6`(두 최적화 구성: 곡선 `ob-s`, `ob-d`, `dsb-s`, `dsb-d`, perf `ob-perf`, `dsb-perf`), `strawman-aligned-pl-20261123-noc6`(4.1–4.2), `strawman-dpu4w4-20261121-noc6`(이전 설정의 두 최적화 구성, 6절의 비교), `strawman-dpu8-20261120-noc6`의 `ob-n0`, `dsb-n0`(5절의 no sidecar 확인), 4.3의 `strawman-aligned-pl-dsb-20261123-noc6`, `rpc1vf-aligned-20261123-noc6`(DMA; `invalid-cert-check/`는 부하 전에 멈춘 첫 시도, 이유는 그 README), `rpc1vf-load-s2-20261122-noc6`(TCP), `capvf-aligned-20261123-noc6`(DMA), `capvf-20261122-noc6`(TCP) |
