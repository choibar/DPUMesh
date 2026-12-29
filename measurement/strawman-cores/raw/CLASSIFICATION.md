# DPU CPU 분류 기준

이 폴더 데이터의 DPU CPU 항목이 어떻게 정해졌는지 적었다.

**대상 파일:**
- `dpu4/dpu_perf_split.csv`, `dpu4/dpu_perf_split_load.csv`, `dpu4/load_mechanism.csv`
- `dpu4/fig_dpu_split.csv`, `dpu4/fig_load_mechanism.csv`
- `workloads/dpu_perf_split_load_dsb.csv`

**코드** (모두 `../scripts/`):
- `dpu_split.py`: 분해
- `classify.py`: proxy 함수 이름 규칙. host 분해와 같은 파일이다.
- `load_mechanism.py`: 요청당 값

## 1. 두 단계로 나눈다

1. **mesh가 쓰는 core:** 점의 CPU 창(profiler 없음) 동안 DPU `/proc/stat`의 CPU 0–3 busy core를 더한다. CPU 0–3이 mesh에 묶어 둔 core다.
2. **그 안의 비율:** CPU 창 바로 뒤에 같은 부하로 뜬 DPU perf에서, CPU 0–3의 idle이 아닌 샘플을 항목별로 나눈 비율을 구한다.

**항목의 core = CPU 0–3 busy core × idle이 아닌 샘플 중 그 항목의 비율**

**왜 perf 샘플 수를 그대로 core로 쓰지 않나:**
- DPU에는 hardware PMU가 없어 perf를 cpu-clock으로 뜬다.
- cpu-clock은 idle에서 깨어나는 순간과 perf 자신의 일까지 잡는다. 그래서 CPU가 반쯤 놀 때 busy를 더 크게 센다. 예: Linkerd as is per-node OB 250 req/s에서 perf로는 3.27 core, `/proc/stat`으로는 2.28 core.
- CPU 0–3이 거의 찬 점에서는 두 값이 1% 안에서 같다.
- 그래서 core의 양은 `/proc/stat`으로 정하고, perf는 비율에만 쓴다.

**요청당 값:** `load_mechanism.csv`와 `fig_load_mechanism.csv`의 core-µs/요청은 항목의 core ÷ 그 점에서 처리한 요청/s × 10⁶이다.

## 2. perf 기록

`perf record -a -F 999` (cpu-clock), 4.5 s, 모든 DPU CPU.

- **call graph 없이 leaf(샘플이 찍힌 함수)만 기록했다.** host 분해와 가장 크게 다른 점이다(6절).
- 분해에는 CPU 0–3의 샘플만 쓴다. CPU 4–15는 kubelet, OVS, 측정 도구 등이 쓰는 core라 mesh 몫이 아니다.

## 3. 샘플 하나를 항목으로

샘플을 낸 프로세스(comm)로 먼저 가른다.

| 프로세스 | 처리 |
|---|---|
| idle task(`swapper`)가 idle 함수(`cpu_do_idle`, `do_idle`, `arch_cpu_idle`, `default_idle`, `cpuidle*`, `psci*`)에 있을 때 | idle이다. 분해에서 뺀다 |
| idle task가 그 밖의 kernel 함수에 있을 때(idle CPU가 처리한 인터럽트·softirq) | kernel 규칙(3.1) |
| proxy의 thread(comm이 `dmesh-`, `proxy`, `linkerd2-proxy`, `admin`, `tokio-runtime`, `identity`, `main`으로 시작) | kernel frame이면 kernel 규칙(3.1), 아니면 user 규칙(3.2) |
| 그 밖의 프로세스 | Not split(다른 프로세스) |

### 3.1 kernel 함수

함수 이름(소문자)에 아래 키워드가 **어디에든** 들어 있으면 그 항목이다. 위 줄부터 보고 처음 맞는 것을 쓴다.

| 항목 | 키워드 |
|---|---|
| Kernel: networking | `tcp`, `ip_`, `ipv4`, `inet`, `skb`, `sock`, `napi`, `netif`, `net_rx`, `net_tx`, `softirq`, `nf_`, `conntrack`, `iptable`, `ipt_`, `mlx5`, `gro`, `rps`, `neigh`, `qdisc`, `xmit`, `csum`, `dev_queue`, `backlog`, `page_pool`, `eth_`, `udp`, `fib`, `dst_`, `rt_`, `tso`, `raw_v4`, `loopback`, `veth` |
| Kernel: scheduling | `sched`, `futex`, `wake`, `switch`, `enqueue`, `dequeue`, `pick_next`, `update_curr`, `ttwu`, `select_task`, `task_tick`, `hrtimer`, `tick_`, `psi_`, `cpuacct`, `account`, `vtime`, `load_avg`, `idle_cpu`, `nohz`, `ipi`, `irqrestore`, `unlock_irq`, `local_irq` |
| Kernel: syscalls | `sys_`, `el0`, `syscall`, `ep_`, `epoll`, `fget`, `fdget`, `vfs_`, `writev`, `readv`, `rw_verify`, `ret_to_user`, `fpsimd`, `aa_`, `apparmor`, `security_` |
| Kernel: memory | `kmem`, `kmalloc`, `kfree`, `slab`, `memcg`, `page`, `memset`, `memcpy`, `copy`, `alloc`, `free` |
| Kernel: other | 위에 맞지 않는 kernel 함수 |

그림에서는 networking 하나를 "Kernel: networking"으로 두고, 나머지 넷(scheduling, syscalls, memory, other)을 "Kernel: scheduling, syscalls, memory, other" 한 항목으로 합친다.

### 3.2 proxy의 user 함수

위 순서대로 보고 처음 맞는 것을 쓴다.

1. **Linkerd as is over DMA binary의 DMA driver 루프.** 이 binary는 Linkerd release 설정(fat LTO)으로 빌드해서, DMA driver 루프가 main의 closure(`linkerd2_proxy::main::{{closure}}::{{closure}}`)에 inline되어 있다. objdump로 이 함수가 `dmesh_doca_ctrl_*`, `dmesh_doca_data_drain_only` 등을 부르는 것을 확인했다. 그래서 이 이름은 DMA transport로 둔다.
2. **이름이 없는 frame**(`[unknown]`, 주소만 있는 것)은 DOCA·mlx5·ibverbs 라이브러리 안이면 DMA transport, 아니면 Not split이다.
3. **DMA transport:** DOCA·`libmlx5`·ibverbs 라이브러리 안의 함수와, 이름이 `dmesh`, `doca_`, `_doca`, `priv_doca`, `mlx5dv`, `mlx5_`, `ibv_`, `dpa_`, `comch`, `shim_`, `ring_`, `dmesh_doca`로 시작하거나 `doca`를 포함하는 함수. DOCA 라이브러리, DPUMesh의 C datapath, Rust DMA driver가 여기 든다.
4. **Telemetry 우선 규칙:** `linkerd_io::sensor`, `linkerd_transport_metrics`.
5. **Rust `tracing` 기계**(`tracing_core`, `tracing_subscriber`, `tracing_log`, `tracing::`)는 Proxy runtime이다. call chain이 없어 그 위에 exporter가 있는지 볼 수 없다.
6. **host 분해와 같은 Rust 규칙**(`../../policy-split/raw/CLASSIFICATION.md`의 표 A)으로 mTLS, Telemetry, Policy enforcement, L7 protocol parsing을 정한다.
7. **나머지는 Proxy runtime이다.** 표 A의 runtime 규칙에 맞는 것과 아무 규칙에도 맞지 않는 것 모두다. 공통 함수(memcpy, 메모리 할당, `core`·`alloc`·`std`, `bytes`, `hashbrown`, `futures` 등)도 여기 든다.

## 4. 열과 그림 항목의 대응

| `dpu_perf_split*.csv` 열 | 그림의 항목 |
|---|---|
| `k_net` | Kernel: networking |
| `k_sched` + `k_syscall` + `k_mem` + `k_other` | Kernel: scheduling, syscalls, memory, other |
| `p_parsing` | L7 protocol parsing |
| `p_policy` | Policy enforcement |
| `p_telemetry` | Telemetry (metrics, tracing, access log) |
| `p_mtls` | mTLS |
| `p_transport` | DMA transport |
| `p_runtime` | Proxy runtime |
| `p_unknown` + `other_procs` | Not split (proxy frames without symbols, other processes) |

- 각 열의 값은 core다.
- `share_*` 열은 idle이 아닌 샘플 중 그 항목의 비율이다.
- `stat_mesh_cpus`는 `/proc/stat`의 CPU 0–3 busy core, `perf_mesh_cpus_busy`는 같은 core를 perf로 센 값이다.

## 5. perf를 쓰지 않는 값

아래 값은 perf가 아니라 `/proc/stat`이나 kernel 카운터에서 바로 읽는다.

| 값 | 쓰는 곳 | 어떻게 구하나 |
|---|---|---|
| user / kernel core | REPORT 2.5절, `workloads/gap_by_workload.csv`의 `mesh_user_cores`, `mesh_kernel_cores` | DPU `/proc/stat`의 CPU 0–3(microbench는 CPU 1). kernel = system + irq + softirq |
| packet 수 | `fig_load_mechanism` (d), `fig_gap_by_workload` 2행, `asis_wake_trend.csv` | DPU PF1 SF netdev의 rx + tx packet을 proxy의 network namespace에서 읽는다 |
| 잠듦 | `fig_load_mechanism` (c), `asis_wake_trend.csv`, `workloads/gap_by_workload.csv` | proxy worker thread의 voluntary context switch 수 |

## 6. 알려진 한계

**host 분해와 직접 비교하면 안 되는 점:**
- **DPU perf에는 call chain이 없다.** host 분해는 공통 함수(memcpy, 메모리 할당, `std`, `bytes` 등)의 비용을 부른 쪽 항목으로 보낸다. DPU 분해에서는 이것들이 leaf라서 Proxy runtime으로 간다.
- 그래서 같은 일이라도 DPU에서는 Proxy runtime이 더 크게, L7 파싱·정책·telemetry가 더 작게 나온다. 얼마나 차이 나는지는 재지 않았다.

**크기를 잰 것** (OB 500 req/s의 perf 점, Optimized proxy와 Optimized transport):
- **키워드가 이름 일부와 겹쳐 networking으로 잘못 들어가는 kernel 함수가 있다.** `mem_cgroup_*`와 `ext4_*group*`은 `gro`, `hrtimer_start_*`와 `start_this_handle`은 `rt_`에 걸렸다. Optimized transport에서 networking으로 분류된 샘플 21개 중 15개가 이것이었고, busy 샘플의 0.1%다. Optimized proxy(TCP)의 networking 샘플(busy의 30%)은 실제 네트워크 함수가 대부분이었다(`handle_softirqs`, conntrack, `tcp_*`, `ip_*`, `mlx5e_*`).
- **softirq 처리 함수 `handle_softirqs`는 networking으로 간다.** 네트워크가 아닌 softirq(timer, RCU)도 섞일 수 있다. Optimized proxy(TCP)에서는 networking 샘플의 18%(848개)였고, 같은 부하의 Optimized transport에서는 6개였다.
- **`linkerd_tls::server::ServerTls::labels`가 mTLS로 분류된다.** TLS 상태를 metrics label로 만드는 함수로, 암호화가 아니다. 두 최적화 구성은 proxy 사이를 암호화하지 않는데도 mTLS가 busy 샘플의 0.1%(요청당 1–6 µs)로 나오는 것이 이것이다.

**크기를 재지 않은 것:**
- **perf 자신의 일과 idle에서 깨어나는 순간의 샘플이 어느 항목에 얼마나 섞이는지.** core의 양은 `/proc/stat`으로 맞췄지만, 비율 자체는 이 샘플을 포함한다.

## 7. 11-20 측정의 공식 binary

공식 release binary(edge-26.8.4)로 잰 11-20 기록은 binary에 symbol이 없다. 그래서 Linkerd release에 함께 있는 debug 파일(`linkerd2-proxy.dbg`, build id 954b5197, binary와 바이트 단위로 같음)로 주소를 이름으로 바꾼다(`L5D_DBG=<파일>`). 이 폴더의 그림과 표는 symbol이 있는 직접 빌드 binary로 잰 값이라 이 단계가 필요 없다.
