# DPUMesh: 최종 코드의 end-to-end 부하 곡선과 gRPC microbenchmark

## 1. 무엇을 쟀나

PR #13–#16을 모두 합친 DPUMesh(지금 main과 같은 datapath)를 노드 하나에서 쟀다. 측정은 세 가지다.

| 측정 | 앱과 배치 | 비교 대상 | 측정일 | 원본 폴더 (`mesh-bench/results/`) |
|---|---|---|---|---|
| OB 부하 곡선 | Online Boutique 26 pod (`measurement/ob`와 같은 배치) | `measurement/ob`의 no sidecar와 mesh 네 개 | 11-18 | `dpumesh-allpr-curve-20261118-noc6` |
| DSB 부하 곡선 | hotelReservation(choibar fork) 30 pod (`measurement/dsb-patch`와 같은 배치) | `measurement/dsb-patch`의 no sidecar와 mesh 네 개 | 11-18 | `dsb-dpu-20261118-noc6` (`D2-l7`) |
| rpc-size | grpc-go unary echo, client pod 1개와 server pod 1개, 메시지 64 B – 256 KiB | no sidecar(TCP), TCP로 닿는 DPU proxy | 11-18 | `rpcsize-allpr-20261118-noc6` |

- **DPUMesh build:** DPUMesh `test/all-prs` a777e23(main + PR #13–#16), proxy 2291fa80(proxy PR #2–#5)이다. 지금 main(DPUMesh c384214, proxy 6f808e2b)과 비교하면 proxy 쪽 PR #6(close-fixes)과 Youngmin의 proxy commit 7개(f435c206)가 빠져 있다.
  - 이 commit 7개를 더한 OB 곡선(`dpumesh-allpr-ym-curve-20261118-noc6`)도 쟀다. 최대 처리량은 같고(7,250 req/s) DPU CPU는 3–4% 적었다. 여기에는 a777e23 곡선만 넣었다. 그래야 DSB, rpc-size와 build가 같다.
- **DPU proxy 설정:** worker 15개를 DPU CPU 1–15에 하나씩 둔다. `DMESH_DPA_MUX=64`이고 event-driven이다. main runtime과 인터럽트는 CPU 0에 둔다. 부하 곡선은 실제 Linkerd control plane에 붙었고, rpc-size는 mock control plane을 썼다.
- **정책:** L7 경로만 켰다(baseline의 `base`와 같다). 정책 모두(`all`)는 이 build로 재지 않았다.
- **노드 조건:** `measurement/` 공통 조건과 같다. jet2와 jet1 모두 2.3 GHz 고정, uncore 고정, C6·C6P off이고 jet2는 SMT off다. jet2 kernel은 6.8.0-146이다(baseline과 같다).
- **DSB 앱 build:** DPUMesh 쪽 서비스는 Go adapter 때문에 grpc-go를 v1.71.0으로 올려 빌드했다(`scripts/build_dpumesh.sh`). baseline은 fork의 v1.56.3 그대로다.

## 2. 결과

### 2.1 최대 처리량 (req/s)

기준은 §2.2 그림과 같다: drop이 없고, p99가 1 s 아래이고, wrk2 소켓 오류(0.008% 이하) 말고는 실패가 없는 가장 높은 부하다.

| | OB | DSB |
|---|---|---|
| no sidecar | 7,000 | 25,000 |
| **DPUMesh** | **7,250** | **24,000** |
| Linkerd | 3,000 | 11,000 |
| Istio sidecar | 2,500 | 8,000 |
| Istio ambient | 3,250 | 10,000 |
| Cilium | 3,500 | 12,000 |

- OB의 no sidecar(11-11)와 DPUMesh(11-18)는 측정한 날이 다르다. no sidecar 곡선은 7,750 req/s까지 거의 꺾이지 않는다. 그래서 두 값의 차이(250 req/s, 한 단계)로 순서를 말하지 않는다.
- DPUMesh의 곡선은 OB에서 7,500 req/s(drop 501개), DSB에서 25,000 req/s(성공 처리량이 보낸 부하의 95% 미만)에 끝난다.

### 2.2 같은 부하에서 host CPU / p50 / p99 (core / ms / ms)

| 부하 | no sidecar | DPUMesh (DPU CPU) | Linkerd | Cilium |
|---|---|---|---|---|
| OB 500 | 4.25 / 3.8 / 6.9 | 3.97 / 13.7 / 22.0 (3.25) | 6.97 / 9.3 / 16.6 | 5.82 / 7.4 / 13.1 |
| OB 1,000 | 8.45 / 4.1 / 7.5 | 7.88 / 14.2 / 23.4 (5.76) | 11.72 / 12.3 / 23.0 | 11.13 / 9.0 / 17.4 |
| OB 2,000 | 12.23 / 4.9 / 9.9 | 11.75 / 16.6 / 28.4 (10.02) | 14.75 / 57.6 / 113.6 | 14.70 / 36.6 / 74.0 |
| DSB 2,000 | 5.47 / 1.2 / 2.2 | 5.25 / 4.3 / 8.4 (3.79) | 9.14 / 4.0 / 7.4 | 7.67 / 3.0 / 5.3 |
| DSB 5,000 | 10.76 / 1.4 / 3.8 | 10.57 / 4.7 / 7.7 (7.70) | 14.00 / 10.2 / 27.9 | 13.10 / 5.4 / 18.7 |
| DSB 10,000 | 13.87 / 2.7 / 11.5 | 13.86 / 6.7 / 16.8 (11.35) | 15.58 / 109.0 / 364.0 | 15.30 / 41.2 / 158.8 |

- **host CPU:** DPUMesh는 모든 부하에서 no sidecar와 같거나 조금 적다(OB 500에서 −7%).
- **지연:** 낮은 부하에서는 DPUMesh가 no sidecar보다 길고, OB에서는 mesh보다도 길다. OB 500 req/s의 p50은 13.7 ms로, no sidecar 3.8 ms와 Linkerd 9.3 ms보다 길다. 부하가 오르면 mesh들의 지연이 먼저 커진다.
- **DPU CPU:** OB는 3,500 req/s 근처부터 12–13 core에서 더 오르지 않는다. DSB는 11–12 core에서 그렇다.

### 2.3 rpc-size: 호출 하나의 지연 (p50, µs)

호출을 하나씩만 보낸다(연결 1개, 동시 호출 1개). 크기마다 3 s warm-up 뒤 8 s를 쟀다.

| 크기 | 64 B | 1 KiB | 4 KiB | 16 KiB | 64 KiB | 256 KiB |
|---|---|---|---|---|---|---|
| no sidecar | 84 | 90 | 114 | 155 | 323 | 788 |
| TCP로 닿는 DPU proxy | 695 | 743 | 801 | 935 | 1,227 | 2,927 |
| DPUMesh | 677 | 696 | 710 | 849 | 1,311 | 3,061 |

- **TCP로 닿는 DPU proxy:** DPUMesh와 같은 노드 proxy에 DMA 대신 TCP 입구로 닿는 구성이다. host PF1과 OVS를 거친다. `measurement/microbench`의 "Optimized proxy"와 같은 proxy이지만 host–DPU 경로가 다르다(거기서는 pod마다 VF를 쓴다).
- **원본의 다른 두 단계는 결과로 쓰지 않는다.**
  - `rate`(크기마다 고정 요청률): CPU는 있지만 요청률이 크기마다 다르다.
  - `max`(연결 4개 × 동시 호출 16개, closed loop): 처리량이 64 / 호출 시간으로 정해진다. 자원이 찬 상태가 아니어서 최대 처리량이 아니다. `raw/rpcsize.csv`에는 그대로 있다.

## 3. 측정하지 않은 것

- 최종 build로 잰 정책 모두(`all`) 곡선.
- 두 노드 배치. 노드 간 경로가 main에 없다.
- rpc-size에서 mesh(Linkerd 등)와 나란히 잰 값.
- 같은 날 다시 잰 no sidecar(OB 11-11, DSB 11-13 값을 그대로 쓴다).
- 반복. 점마다 한 번 쟀다.
