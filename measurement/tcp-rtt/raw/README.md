# raw

| 파일 | 왜 있나 |
|---|---|
| `rtt_points.csv` | 잰 값. 구성과 메시지 크기마다 한 줄 |
| `fig_rtt_size.csv` | `fig_rtt_size`에 그린 값(`rtt_points.csv`의 p50, p99를 ms로) |

`rtt_points.csv`의 열:

| 열 | 뜻 |
|---|---|
| `config` | `tcp`: Strawman의 optimized proxy, host–DPU가 TCP/IP(pod마다 PF1의 VF). `dma`: DPUMesh, host–DPU가 DMA |
| `cfg` | harness의 구성 키(`S2-l7` = tcp, `D3-l7` = dma) |
| `size_bytes` | 요청과 응답의 gRPC 메시지 크기(byte). 둘이 같다 |
| `calls` | 측정 구간에 끝난 호출 수 |
| `calls_per_s` | 측정 구간의 초당 호출 수. 호출을 하나씩 보내므로 1 / 평균 RTT와 같다 |
| `p50_us`, `p90_us`, `p99_us` | 호출 하나의 RTT(client가 호출을 보내고 응답을 받을 때까지) 분위수, µs |
| `errors` | 실패한 호출 수 |
| `warm_s`, `measured_s` | 재지 않은 warm-up과 잰 구간의 길이, 초 |
| `host_cores` | jet2의 busy core(`/proc/stat`)에서 로그인 세션(`user.slice`)을 뺀 값 |
| `server_pod_cores`, `client_pod_cores` | server pod와 client pod의 cgroup CPU, core |
| `dpu_cpu1_busy` | DPU worker를 둔 CPU 1의 busy 비율(0–1). DMA 구성은 busy-poll이라 1에 가깝다 |
| `dpu_cpu1_user`, `dpu_cpu1_kernel` | CPU 1의 user와 kernel(system + irq + softirq) 시간, core |
| `dpu_cpu0_busy` | main runtime과 mock control plane을 둔 CPU 0의 busy 비율 |
| `dpu_proxy_cores` | DPU proxy process의 CPU, core |
| `dpu_sf_pkts_per_call` | tcp만: DPU SF가 주고받은 packet 수 / 호출 수 |

빈 칸은 그 구성에 없는 값이다.
