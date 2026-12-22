# DPA pod 다중화: host → DPU 복사를 pod마다 DPA thread 하나로

host → DPU 복사는 DPA thread가 한다. thread 하나가 **한 host session(= pod 하나의 프로세스)의 모든 연결**을 맡는다. 코드는 `src/transport/dpu/forward_pod.c`(Arm), `src/transport/device/forward_kernel.c`(DPA), 둘이 함께 쓰는 구조는 `src/transport/dpu/dpa_abi.h`에 있다. 사전 측정은 [`2026-10-13_dpa-mux-probe.md`](../legacy/docs/2026-10-13_dpa-mux-probe.md).

- **연결마다 thread를 두지 않는 이유.** DPA의 실행 단위(EU)는 190개라 연결 수가 그 안에 묶인다.
- **여러 pod를 섞지 않는 이유.** 한 pod의 연결은 같은 pod의 복사 뒤에서만 기다린다. 다른 pod의 부하가 그 pod의 지연이나 처리량을 가져가지 않고, 끝나지 않는 복사가 thread를 막아도 멈추는 것은 그 pod의 연결뿐이다.
- **어떻게 싸게 확인하나.** thread는 연결마다 ring을 들여다보지 않고 session의 **tail 표**를 읽는다. 연결 칸마다 u32 하나이고 16칸이 cache line 하나이므로, PCIe 읽기 한 번으로 연결 16개에 새 descriptor가 있는지 안다.

## 설정

pod마다 thread 하나는 끌 수 없다. 프로세스 하나에 최대 128개다.

| 변수 | 뜻 |
|---|---|
| `DMESH_DPA_MUX_STALL_MS` | 가장 오래된 진행 중 복사가 이보다 오래되면 그 thread가 멈춘 것으로 보고 ERR 로그를 남긴다(기본 100) |
| `DMESH_DPA_MUX_STATS=1` | thread마다 초당 한 줄: 바퀴 수, 바퀴당 tail 표 읽기와 방문한 ring, 복사 수, receive 부족, FIFO 가득 참, 진행 중 복사, 실패한 복사 |

## 구조

- **ring.** session의 연결 번호는 1–32이고, thread의 ring r은 연결 r + 1이다. 한 pod의 연결은 여러 worker에 놓일 수 있지만 모두 같은 thread의 ring이다.
- **tail 표.** host 라이브러리가 session마다 만드는 session page(4 KiB)의 앞 두 cache line이다. session을 열 때 이 page의 export를 `TAILS` 메시지로 DPU에 보낸다. 연결은 descriptor를 쓴 뒤 자기 칸에 tail의 하위 32비트를 쓴다.
- **바퀴(`run_forward`).** 끝난 복사를 받고, Arm의 명령을 확인하고, 열린 ring이 있는 tail 표 line만 읽는다. tail이 움직인 ring마다 descriptor를 최대 32개 복사한다. ring은 1024칸이라 하위 32비트의 차이로 정확히 센다. 다음 바퀴는 마지막으로 처리한 ring의 다음부터, FIFO가 차서 멈췄으면 그 ring부터 시작한다. 20 ms 돌고 스스로 다시 실행을 요청한다.
- **메시지.** thread에는 producer 하나와, 자기 ring을 가진 worker마다 consumer 하나가 있다. 복사가 끝나면 `struct dmesh_copy_done`이 그 연결의 worker에 도착한다. receive를 걸어 두지 못한 worker의 ring만 건너뛰고, 바퀴 전체를 멈추는 것은 진행 중 복사가 128개로 찼을 때뿐이다. host에는 복사가 끝난 뒤 `consumer_head`로 알린다.
- **staging 돌려주기.** worker는 다 읽은 위치를 thread와 함께 쓰는 Arm 메모리(`struct dmesh_pod_shared`의 `staging_released`)에 쓴다. DPA는 staging이 모자랄 때만 그 값을 읽는다.
- **상태.** DPA가 `struct dmesh_pod_status`를 같은 Arm 메모리에 내보낸다. 실행이 끝날 때마다 앞의 두 line을, ring이 실패하거나 닫힐 때 그 ring의 line을 쓴다. Arm이 돌고 있는 thread의 local storage를 읽으면 몇 ms씩 멈추기 때문에 그쪽은 읽지 않는다.
- **ring 열기.** 첫 연결이 thread를 띄운다. Arm은 명령을 `DMESH_RING_NONE`으로 두고 ring의 line을 채운 뒤, `DMESH_RING_OPEN`을 쓰고 `command_count`를 올린다. DPA는 `command_count`가 움직였을 때만 명령을 본다.
- **ring 닫기.** Arm이 `DMESH_RING_CLOSE`를 쓰면 DPA는 새 복사를 멈추고, 진행 중 복사가 끝나면 그 ring을 `DMESH_RING_CLOSED`로 알린다. Arm은 받은 메시지와 실패한 복사의 합이 제출한 수와 같아지면 닫힌 것으로 본다. worker의 마지막 ring이면 consumer를, session의 마지막 ring이면 thread를 없앤다. 1초 안에 닫히지 않으면 시간 초과다.
- **검사.** descriptor의 크기와 주소가 그 연결의 송신 메모리 안인지, tail이 거꾸로 가거나 ring보다 앞서는지 본다. 어긋나거나 복사가 실패하면 그 ring만 멈추고, 이유를 host의 ring에도 쓴다(`struct dmesh_forward_control.error`).
- **점검(`dmesh_forward_watch`).** 때가 되면 worker 하나가 thread 하나를 확인한다. thread마다 약 1초에 한 번이다. 멈춘 ring의 연결은 오류로 닫고, 바퀴가 돌지 않거나 복사가 `DMESH_DPA_MUX_STALL_MS`를 넘으면 로그를 남긴다.

## 알려진 한계

- **죽은 프로세스의 메모리를 복사하면 thread가 영구히 막힌다.** 복사가 오류도 완료도 없이 끝나지 않고, 같은 producer의 뒤 작업도 모두 멈춘다. thread가 pod 하나만 맡으므로 함께 멈추는 것은 죽은 그 프로세스의 연결뿐이다.
- **ring 오류는 점검에서 처리한다.** 최대 1초 동안 그 연결은 멈춰 있고, 다른 ring은 계속 돈다.
- **한 pod의 처리량은 thread 하나로 묶인다**(아래 "측정").

## 측정

2026-11-06, jet2(SMT off) ↔ jet2-dpu PF1. 마이크로벤치는 `dpumesh_host` ↔ `dpumesh_dpu`(echo), 64 B 메시지, 연결마다 창 4 KiB(포화) 또는 64 B(한 번에 하나), 실행마다 DPU 쪽을 새로 띄우고 각 구성을 2번씩 번갈아 돌렸다. "worker마다 thread"는 같은 날의 4fc2153(worker마다 thread n개, 새 flow는 ring이 가장 적은 thread로)이다. DPU 지표는 `DMESH_DPA_MUX_STATS=1`의 초당 줄의 중앙값이다. `DMESH_DPA_MUX`는 이 측정을 한 버전에 있던 설정이다. 자료는 `microservices-demo/mesh-bench/results/podmux-20261106-micro-fix2`(OB는 `dpumesh-20261106-smtoff-podfix`).

**공정성.** pod B(연결 1개, 메시지 하나씩 왕복)를 혼자, 다음에 pod A(연결 7개, 창 4 KiB) 옆에서 돌린다. worker마다 thread는 `DMESH_DPA_MUX=1`이라 A와 B의 ring이 한 thread에 있다.

| | B 혼자: 처리량 / p50 / p99 | A 옆의 B: 처리량 / p50 / p99 | A의 처리량 |
|---|---|---|---|
| worker마다 thread | 22.2–22.4k msg/s / 39 µs / 158–163 µs | 856 msg/s / 485 µs / 3,446–3,449 µs | 218.8k msg/s |
| pod마다 thread | 22.9–23.0k / 38 / 161 | 21.4–21.6k / 34 / 201–204 | 206.1k |

- worker마다 thread에서 B는 처리량이 1/26, p99가 21배가 된다. A의 ring 7개가 바퀴마다 각각 32개씩 복사하는 동안 B의 ring이 차례를 기다린다.
- pod마다 thread에서 B는 p50이 그대로, p99 +40 µs, 처리량 −6%다. 남은 차이는 같은 DPU worker와 DMA 엔진을 나눠 쓰는 몫이다. A는 6% 낮다.

**polling.** 연결 8개(한 프로세스), 포화.

| | 처리량 | RTT p50 / p99 | 바퀴/s | ring 확인 읽기/바퀴 | ring 확인 읽기/s |
|---|---|---|---|---|---|
| worker마다 thread(thread 1개, ring 8개) | 219.8–219.9k msg/s | 2.22–2.25 / 3.86 ms | 1,717–1,719 | 8 | 13,736–13,752 |
| pod마다 thread | 209.7–209.8k | 2.44 / 2.61–2.62 ms | 1,679–1,680 | 1 | 1,679–1,680 (−88%) |

- 바퀴마다 일이 있던 ring은 5.1개다. 일이 없으면 바퀴마다 1번 읽고 초당 약 38만 바퀴를 돈다. ring 16개도 1번이다.
- 처리량은 5% 낮고 p99는 32% 낮다.

**한 pod의 처리량은 thread 하나로 묶인다.** 연결 16개(한 프로세스)에서 worker마다 thread(thread 2개, 각 ring 8개)는 434.6k msg/s, pod마다 thread는 209.7k msg/s다. 한 pod가 thread 하나의 copy 속도(64 B에서 약 21만 msg/s)를 넘게 보내면 pod마다 thread가 느리다.

**Online Boutique.** SMT off, 32 pod, 2.3 GHz, uncore 고정, DPU worker 15개, `DMESH_DPA_MUX=64`(thread 32개). 500–6,000 req/s에서 drop이 없다. host busy core는 같은 날 sidecar 없는 구성보다 2–4% 적다.

| req/s | host / DPU busy core | p50 |
|---|---|---|
| 500 | 5.04 / 4.83 | 17.0 ms |
| 1,000 | 8.41 / 7.65 | 16.9 ms |
| 1,500 | 10.74 / 10.36 | 18.2 ms |
| 2,000 | 12.00 / 11.69 | 20.1 ms |
| 3,000 | 13.98 / 14.00 | 28.2 ms |
| 6,000 | 15.94 / 14.58 | 201.2 ms |

- 같은 시각 PF0에서 다른 프로세스가 DPA thread 약 1,040개를 잡고 있었다. worker마다 thread는 시작 때 만드는 thread 105개 중 일부가 `DOCA_ERROR_DRIVER`로 실패했고(mux worker 15개 중 6개), pod마다 thread는 pod가 올 때 32개만 만들어 모두 떴다.
