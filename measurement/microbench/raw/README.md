# raw: 측정 데이터

DPU core 하나에서 Go gRPC echo를 여섯 구성으로 잰 데이터다. jet2 한 대와 그 BlueField-3에서 쟀다. TCP 구성은 pod마다 전용 VF로 DPU에 닿는다. binary는 `measurement/strawman-cores`와 같다.

| `config` | 구성 | 측정일 (원본, `mesh-bench/results/`) |
|---|---|---|
| `L1-l7` | **Linkerd as is per-node**: Linkerd v2.366.0을 소스에서 빌드한 proxy 하나, TCP/IP | 11-25 (`rpc1vf-asis-20261125-noc6`) |
| `L1p-l7` | **Linkerd as is per-pod**: 같은 proxy를 pod마다 하나, 사이에 DPU 안의 TCP 연결과 mTLS | 11-25 (같은 폴더) |
| `L1d-l7` | **Linkerd as is over DMA per-node**: 같은 소스에 DMA transport를 붙인 proxy 하나 | 11-25 (같은 폴더) |
| `L1pd-l7` | **Linkerd as is over DMA per-pod**: 그 proxy를 pod마다 하나, 사이에 DPU 안의 TCP 연결과 mTLS | 11-25 (같은 폴더) |
| `S2-l7` | **Optimized proxy**: DPUMesh의 노드 proxy, TCP/IP | 11-22 (`rpc1vf-load-s2-20261122-noc6`) |
| `D3-l7` | **Optimized transport (DPUMesh)**: 같은 노드 proxy, DMA | 11-23 (`rpc1vf-aligned-20261123-noc6`) |
| `N0` | no sidecar (DPU를 쓰지 않음, 참고. 그림에는 없다) | 11-20 (`rpc1vf-20261120-noc6`) |

이 폴더의 CSV만으로 `../fig`의 그림을 다시 그릴 수 있다(`../scripts/rpc1vf.py`).

- **조건:** `conditions.csv`에 모두 있다.
- **값:** 잰 값, 또는 잰 값에서 계산한 값(DPU kernel = system + irq + softirq)을 반올림 없이 그대로 적었다.
- **무효 점:** 행은 남기고 `valid = no`와 사유를 적었다. 곡선을 끝낸 과부하 점이다. 그림에는 `valid = yes`인 점만 쓴다.

## `rpc1vf_points.csv`

점 하나(요청률 하나)에 한 줄.

| 열 | 뜻 |
|---|---|
| `config`, `configuration` | 구성 키(`L1-l7` 등, 위 표), 구성 이름(막대 아래 이름과 같다) |
| `offered` | 보낸 부하(offered load, calls/s) |
| `valid`, `invalid_reason` | 무효 사유: 실패한 호출, 요청의 90% 미만 완료, p99 1 s 이상 |
| `achieved`, `errors` | rpc-size가 측정 구간 10 s에 끝낸 호출/s(달성 처리량), 실패한 호출(응답이 오류인 호출) 수 |
| `p50_ms`, `p90_ms`, `p99_ms` | 지연(호출의 예정 시각부터, rpc-size) |
| `host_cores`, `login_cores` | jet2 `/proc/stat` busy − `user.slice`(로그인 세션), 그 로그인 세션 |
| `server_cores`, `client_cores` | server pod, client pod의 cgroup CPU |
| `dpu_busy_cores` | DPU 16 CPU의 busy 합 |
| `worker_cpu_*` | proxy를 고정한 DPU CPU 1의 busy 비율과 user / system / irq / softirq core, kernel = 그 셋의 합 |
| `cpu0_busy_share` | DPU CPU 0의 busy 비율(Optimized proxy·transport의 main runtime과 dispatcher, 그리고 DPU 쪽 기록기) |
| `dpu_window_s`, `host_window_s` | CPU를 잰 구간의 길이(측정 구간 10 s를 덮는 가장 가까운 표본 사이) |
| `evidence` | 배포 확인: pod마다 VF, jet2 커널 경로의 연결 0개, per-pod의 identity와 inbound 인가 |
| `source` | 원래 결과 폴더 |

## 확인 측정

| 파일 | 한 줄 | 왜 있나 |
|---|---|---|
| `tick_check.csv` | 점 하나(측정 순서대로) | 1,000 대 999·1,001 calls/s에서 DPU CPU 1 busy와 proxy 프로세스 CPU를 같은 배포에서 번갈아 잰 것. 그림의 DPU CPU 칸이 1,000 calls/s를 빼는 근거다(REPORT 6절) |

## 그림이 그린 값

| 파일 | 그림 | 한 줄 |
|---|---|---|
| `fig_rpc1vf_max.csv` | `fig_rpc1vf_max` | 막대 하나: 최대 처리량 = 유효한 가장 높은 요청률(막대 높이), 그때 끝낸 호출/s, p50, p99 |
| `fig_rpc1vf_load.csv` | `fig_rpc1vf_load` | 그린 점 하나: 끝낸 호출/s(x), p99 (a), DPU CPU 1의 busy 비율 (b), kernel 비율 (c), host core (d) |
| `fig_rpc1vf_dma_asis_max.csv`, `fig_rpc1vf_dma_asis_load.csv` | `fig_rpc1vf_dma_asis_*` | 위와 같은 형식, Linkerd as is의 TCP와 DMA 네 구성 |

## `rpc1vf_dpu_cpu.csv`

점과 DPU CPU마다(`cpu` = `all` 또는 0–15): busy 비율, user / system / irq / softirq core.

## `conditions.csv`

노드, DPU, 경로, proxy binary, 앱, 부하, CPU 배치의 조건 전부.
